//! 3FS `ChunkEngine`-inspired local NVMe L2 immutable ring-buffer block cache backed by a single
//! pre-allocated `O_DIRECT` data file (`arcio_l2_ring.dat`) + lock-free `DashMap` index + Linux `io_uring`.
//!
//! Eliminates per-object `open`/`close`/`unlink` ext4 metadata storms and host Page Cache pollution,
//! while supporting crash-safe startup index recovery with XXH3-64 integrity verification.

use arcio_common::{set_path_mode, uring_or_pread_exact, uring_or_pwrite_all, UringRing};
use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::Mutex;
use std::collections::VecDeque;
use std::ffi::CString;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::io::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use xxhash_rust::xxh3::xxh3_64;

const PAGE_ALIGN: u64 = 4096;
const RING_MAGIC: u32 = 0x4152_4C32; // "ARL2"
const RECORD_HDR_BYTES: usize = 32;
const MAX_KEY_BYTES: usize = 4096;
const MAX_RECORD_PAYLOAD_BYTES: u64 = 256 * 1024 * 1024; // 256 MiB hard cap (prevents OOM on corrupt header recovery)
const RING_FILE_NAME: &str = "arcio_l2_ring.dat";
const MAX_POOLED_URINGS: usize = 16;

#[inline]
fn align_up(v: u64, align: u64) -> u64 {
    (v.saturating_add(align - 1)) & !(align - 1)
}

#[inline]
fn align_down(v: u64, align: u64) -> u64 {
    v & !(align - 1)
}

/// 4096-byte page-aligned buffer for `O_DIRECT` / `io_uring` block I/O.
struct AlignedDirectBuf {
    raw: Vec<u8>,
    start: usize,
    len: usize,
}

impl AlignedDirectBuf {
    fn new(len: usize) -> Self {
        let aligned_len = align_up(len as u64, PAGE_ALIGN) as usize;
        let mut raw = vec![0u8; aligned_len + PAGE_ALIGN as usize];
        let addr = raw.as_mut_ptr() as usize;
        let start = ((PAGE_ALIGN as usize) - (addr & ((PAGE_ALIGN as usize) - 1)))
            & ((PAGE_ALIGN as usize) - 1);
        Self {
            raw,
            start,
            len: aligned_len,
        }
    }

    #[inline]
    fn as_slice(&self) -> &[u8] {
        &self.raw[self.start..self.start + self.len]
    }

    #[inline]
    fn as_mut_slice(&mut self) -> &mut [u8] {
        &mut self.raw[self.start..self.start + self.len]
    }
}

#[derive(Clone, Copy)]
struct RingSlotMeta {
    ring_off: u64,
    payload_off: u64,
    payload_len: u64,
    aligned_len: u64,
    seq_no: u64,
}

struct RingWriteState {
    write_head: u64,
    next_seq: u64,
    /// FIFO list of live entries `(key, ring_off, aligned_len, seq_no)` for wrap-around eviction
    live: VecDeque<(String, u64, u64, u64)>,
}

pub struct NvmeRingStore {
    fd: OwnedFd,
    capacity: u64,
    slots: DashMap<String, RingSlotMeta>,
    state: Mutex<RingWriteState>,
    write_io_lock: Mutex<()>,
    used_bytes: AtomicU64,
    uring_pool: Mutex<Vec<Option<UringRing>>>,
    uring_disabled: AtomicBool,
}

impl NvmeRingStore {
    /// Open or initialize the fixed-capacity L2 NVMe ring cache in `dir`, recovering intact slots on restart.
    pub fn open(dir: &Path, limit_bytes: u64) -> Option<Self> {
        let cap = align_down(limit_bytes, PAGE_ALIGN);
        if cap < PAGE_ALIGN * 2 {
            return None;
        }
        let _ = std::fs::create_dir_all(dir);
        let _ = set_path_mode(dir, 0o700);
        let ring_path = dir.join(RING_FILE_NAME);
        let cpath = CString::new(ring_path.as_os_str().as_bytes()).ok()?;

        // Prefer O_DIRECT on Linux so L2 NVMe cache never pollutes host Page Cache (falls back to buffered if unsupported)
        let raw_fd = open_ring_file(&cpath);
        if raw_fd < 0 {
            return None;
        }
        let fd = unsafe { OwnedFd::from_raw_fd(raw_fd) };

        let store = Self {
            fd,
            capacity: cap,
            slots: DashMap::with_shard_amount(32),
            state: Mutex::new(RingWriteState {
                write_head: 0,
                next_seq: 1,
                live: VecDeque::with_capacity(256),
            }),
            write_io_lock: Mutex::new(()),
            used_bytes: AtomicU64::new(0),
            uring_pool: Mutex::new(Vec::with_capacity(MAX_POOLED_URINGS)),
            uring_disabled: AtomicBool::new(false),
        };
        store.recover_existing_slots();
        // Reclaim excess disk space if an operator lowered `limit_bytes` across restarts
        let mut st: libc::stat = unsafe { std::mem::zeroed() };
        if unsafe { libc::fstat(store.fd.as_raw_fd(), &mut st) } == 0
            && (st.st_size.max(0) as u64) > cap
        {
            let _ = unsafe { libc::ftruncate(store.fd.as_raw_fd(), cap as libc::off_t) };
        }
        Some(store)
    }

    #[inline]
    fn borrow_uring(&self) -> Option<UringRing> {
        if self.uring_disabled.load(Ordering::Relaxed) {
            return None;
        }
        if let Some(opt) = self.uring_pool.lock().pop() {
            return opt;
        }
        match UringRing::new(16) {
            Ok(r) => Some(r),
            Err(libc::ENOSYS | libc::EPERM | libc::EOPNOTSUPP) => {
                self.uring_disabled.store(true, Ordering::Relaxed);
                None
            }
            Err(_) => None,
        }
    }

    #[inline]
    fn return_uring(&self, ring: Option<UringRing>) {
        if ring.is_none() {
            return;
        }
        let mut g = self.uring_pool.lock();
        if g.len() < MAX_POOLED_URINGS {
            g.push(ring);
        }
    }

    #[inline]
    pub fn used_bytes(&self) -> u64 {
        self.used_bytes.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn contains(&self, key: &str) -> bool {
        self.slots.contains_key(key)
    }

    /// Scan existing aligned records in `arcio_l2_ring.dat` on startup and restore valid entries by seq_no.
    fn recover_existing_slots(&self) {
        let mut st: libc::stat = unsafe { std::mem::zeroed() };
        if unsafe { libc::fstat(self.fd.as_raw_fd(), &mut st) } != 0 {
            return;
        }
        #[allow(clippy::unnecessary_cast)]
        let file_len = (st.st_size.max(0) as u64).min(self.capacity);
        if file_len < PAGE_ALIGN {
            return;
        }

        let mut ring = self.borrow_uring();
        let mut hdr_buf = AlignedDirectBuf::new(PAGE_ALIGN as usize);
        let mut recovered: Vec<(String, RingSlotMeta)> = Vec::new();
        let mut off = 0u64;

        while off + PAGE_ALIGN <= file_len {
            let got = match uring_or_pread_exact(&mut ring, self.fd.as_raw_fd(), hdr_buf.as_mut_slice(), off) {
                Ok(n) => n,
                Err(_) => break,
            };
            if got < RECORD_HDR_BYTES {
                break;
            }
            let h = hdr_buf.as_slice();
            let magic = u32::from_le_bytes(h[0..4].try_into().unwrap());
            if magic != RING_MAGIC {
                off += PAGE_ALIGN;
                continue;
            }
            let key_len = u32::from_le_bytes(h[4..8].try_into().unwrap()) as usize;
            let payload_len = u64::from_le_bytes(h[8..16].try_into().unwrap());
            let seq_no = u64::from_le_bytes(h[16..24].try_into().unwrap());
            let expected_hash = u64::from_le_bytes(h[24..32].try_into().unwrap());
            if key_len == 0
                || key_len > MAX_KEY_BYTES
                || seq_no == 0
                || payload_len > MAX_RECORD_PAYLOAD_BYTES
            {
                off += PAGE_ALIGN;
                continue;
            }
            let raw_total = (RECORD_HDR_BYTES as u64)
                .saturating_add(key_len as u64)
                .saturating_add(payload_len);
            let aligned_len = align_up(raw_total, PAGE_ALIGN);
            if aligned_len == 0 || off.saturating_add(aligned_len) > file_len || aligned_len > self.capacity {
                off += PAGE_ALIGN;
                continue;
            }
            let mut full_buf = AlignedDirectBuf::new(aligned_len as usize);
            let got_full = match uring_or_pread_exact(
                &mut ring,
                self.fd.as_raw_fd(),
                full_buf.as_mut_slice(),
                off,
            ) {
                Ok(n) => n,
                Err(_) => break,
            };
            if (got_full as u64) < raw_total {
                off += PAGE_ALIGN;
                continue;
            }
            let body = &full_buf.as_slice()[RECORD_HDR_BYTES..raw_total as usize];
            if xxh3_64(body) != expected_hash {
                off += PAGE_ALIGN;
                continue;
            }
            let Ok(key_str) = std::str::from_utf8(&body[..key_len]) else {
                off += PAGE_ALIGN;
                continue;
            };
            recovered.push((
                key_str.to_string(),
                RingSlotMeta {
                    ring_off: off,
                    payload_off: off + (RECORD_HDR_BYTES + key_len) as u64,
                    payload_len,
                    aligned_len,
                    seq_no,
                },
            ));
            off += aligned_len;
        }
        self.return_uring(ring);

        recovered.sort_by_key(|(_, m)| m.seq_no);
        let mut st_g = self.state.lock();
        let mut max_seq = 0u64;
        let mut next_head = 0u64;
        let mut total_bytes = 0u64;
        for (k, meta) in recovered {
            max_seq = max_seq.max(meta.seq_no);
            next_head = (meta.ring_off + meta.aligned_len) % self.capacity;
            if let Some(prev) = self.slots.insert(k.clone(), meta) {
                total_bytes = total_bytes.saturating_sub(prev.aligned_len);
            }
            total_bytes = total_bytes.saturating_add(meta.aligned_len);
            st_g.live
                .push_back((k, meta.ring_off, meta.aligned_len, meta.seq_no));
        }
        st_g.next_seq = max_seq.wrapping_add(1).max(1);
        st_g.write_head = next_head;
        self.used_bytes.store(total_bytes, Ordering::Relaxed);
    }

    /// Insert an immutable blob `(key, data)` into the ring file via 4096-aligned `O_DIRECT` + `io_uring`.
    pub fn put(&self, key: &str, data: &[u8]) {
        self.put_if(key, data, || true);
    }

    /// Insert `(key, data)` only if `should_write()` still returns `true` under `write_io_lock`
    /// (serialized against `evict()`, preventing stale async spills after corruption eviction).
    pub fn put_if<F: FnOnce() -> bool>(&self, key: &str, data: &[u8], should_write: F) {
        let key_bytes = key.as_bytes();
        if key_bytes.is_empty()
            || key_bytes.len() > MAX_KEY_BYTES
            || (data.len() as u64) > MAX_RECORD_PAYLOAD_BYTES
            || self.slots.contains_key(key)
        {
            return;
        }
        let raw_total = (RECORD_HDR_BYTES as u64)
            .saturating_add(key_bytes.len() as u64)
            .saturating_add(data.len() as u64);
        let aligned_len = align_up(raw_total, PAGE_ALIGN);
        if aligned_len > self.capacity {
            return;
        }

        // Compute checksum and stage into 4096-aligned buffer OUTSIDE the ring allocation lock
        let mut buf = AlignedDirectBuf::new(aligned_len as usize);
        let sl = buf.as_mut_slice();
        sl[RECORD_HDR_BYTES..RECORD_HDR_BYTES + key_bytes.len()].copy_from_slice(key_bytes);
        let p_start = RECORD_HDR_BYTES + key_bytes.len();
        sl[p_start..p_start + data.len()].copy_from_slice(data);
        let checksum = xxh3_64(&sl[RECORD_HDR_BYTES..p_start + data.len()]);

        // Serialize ring-append disk writes so wrap-around never clobbers an in-flight write,
        // while keeping `xxh3_64` + buffer staging outside the lock and keeping readers 100% lock-free.
        let _io_guard = self.write_io_lock.lock();
        if !should_write() {
            return;
        }

        // Reserve ring space and evict any entries whose byte range overlaps `[alloc_off, alloc_off + aligned_len)`
        let (alloc_off, seq_no) = {
            let mut st = self.state.lock();
            if self.slots.contains_key(key) {
                return;
            }
            let mut write_off = st.write_head;
            if write_off + aligned_len > self.capacity {
                // Evict tail entries between [write_off..capacity) and wrap cleanly to 0
                Self::evict_overlapping_locked(&self.slots, &self.used_bytes, &mut st.live, write_off, self.capacity);
                write_off = 0;
            }
            let write_end = write_off + aligned_len;
            Self::evict_overlapping_locked(&self.slots, &self.used_bytes, &mut st.live, write_off, write_end);
            // Also ensure live bytes stay strictly bounded by `self.capacity`
            while self.used_bytes.load(Ordering::Relaxed).saturating_add(aligned_len) > self.capacity {
                let Some((old_k, _, _, old_seq)) = st.live.pop_front() else {
                    break;
                };
                if let Some((_, removed)) = self
                    .slots
                    .remove_if(&old_k, |_, v| v.seq_no == old_seq)
                {
                    sub_u64_sat(&self.used_bytes, removed.aligned_len);
                }
            }
            let seq = st.next_seq;
            st.next_seq = st.next_seq.wrapping_add(1).max(1);
            st.write_head = if write_end >= self.capacity { 0 } else { write_end };
            (write_off, seq)
        };

        sl[0..4].copy_from_slice(&RING_MAGIC.to_le_bytes());
        sl[4..8].copy_from_slice(&(key_bytes.len() as u32).to_le_bytes());
        sl[8..16].copy_from_slice(&(data.len() as u64).to_le_bytes());
        sl[16..24].copy_from_slice(&seq_no.to_le_bytes());
        sl[24..32].copy_from_slice(&checksum.to_le_bytes());

        let mut ring = self.borrow_uring();
        let wres = uring_or_pwrite_all(&mut ring, self.fd.as_raw_fd(), buf.as_slice(), alloc_off);
        self.return_uring(ring);
        if wres.is_err() {
            return;
        }

        let meta = RingSlotMeta {
            ring_off: alloc_off,
            payload_off: alloc_off + p_start as u64,
            payload_len: data.len() as u64,
            aligned_len,
            seq_no,
        };
        let mut st = self.state.lock();
        if let Some(old) = self.slots.insert(key.to_string(), meta) {
            sub_u64_sat(&self.used_bytes, old.aligned_len);
        }
        self.used_bytes.fetch_add(aligned_len, Ordering::Relaxed);
        st.live
            .push_back((key.to_string(), alloc_off, aligned_len, seq_no));
    }

    fn evict_overlapping_locked(
        slots: &DashMap<String, RingSlotMeta>,
        used_bytes: &AtomicU64,
        live: &mut VecDeque<(String, u64, u64, u64)>,
        start: u64,
        end: u64,
    ) {
        live.retain(|(k, r_off, r_len, seq)| {
            let r_end = r_off.saturating_add(*r_len);
            let overlaps = *r_off < end && r_end > start;
            if overlaps {
                if let Some((_, removed)) = slots.remove_if(k, |_, v| v.seq_no == *seq) {
                    sub_u64_sat(used_bytes, removed.aligned_len);
                }
                false
            } else {
                true
            }
        });
    }

    /// Read `[off .. off + dst.len())` from the ring file via 4096-aligned `O_DIRECT` + `io_uring`,
    /// re-checking `seq_no` after I/O to guarantee zero torn reads under concurrent wrap-around.
    pub fn read_into(&self, key: &str, off: u64, dst: &mut [u8]) -> Option<usize> {
        if dst.is_empty() {
            return Some(0);
        }
        let meta = *self.slots.get(key)?;
        if off >= meta.payload_len {
            return Some(0);
        }
        let want = (meta.payload_len - off).min(dst.len() as u64) as usize;
        if want == 0 {
            return Some(0);
        }

        let abs_start = meta.payload_off.checked_add(off)?;
        let abs_end = abs_start.checked_add(want as u64)?;
        let aligned_start = align_down(abs_start, PAGE_ALIGN);
        let aligned_end = align_up(abs_end, PAGE_ALIGN);
        let read_len = (aligned_end - aligned_start) as usize;

        let mut buf = AlignedDirectBuf::new(read_len);
        let mut ring = self.borrow_uring();
        let got = uring_or_pread_exact(&mut ring, self.fd.as_raw_fd(), buf.as_mut_slice(), aligned_start).ok()?;
        self.return_uring(ring);

        let delta = (abs_start - aligned_start) as usize;
        if got < delta + want {
            return None;
        }
        // Optimistic lock-free verification: ensure this ring slot was NOT overwritten while reading!
        let still_valid = self
            .slots
            .get(key)
            .map(|cur| cur.seq_no == meta.seq_no)
            .unwrap_or(false);
        if !still_valid {
            return None;
        }

        dst[..want].copy_from_slice(&buf.as_slice()[delta..delta + want]);
        Some(want)
    }

    /// Read `[off .. off + len)` as owned `Bytes` without over-allocating beyond `payload_len`.
    pub fn read_slice(&self, key: &str, off: u64, len: u64) -> Option<Bytes> {
        let meta = *self.slots.get(key)?;
        if off >= meta.payload_len || len == 0 {
            return None;
        }
        let capped = (meta.payload_len - off).min(len);
        let alloc_len = usize::try_from(capped).ok()?;
        let mut buf = vec![0u8; alloc_len];
        let got = self.read_into(key, off, &mut buf)?;
        if got == 0 {
            return None;
        }
        buf.truncate(got);
        Some(Bytes::from(buf))
    }

    /// Evict a key from both the in-memory index and invalidate its header page on disk.
    pub fn evict(&self, key: &str) {
        let _io_guard = self.write_io_lock.lock();
        let Some((_, meta)) = self.slots.remove(key) else {
            return;
        };
        sub_u64_sat(&self.used_bytes, meta.aligned_len);
        {
            let mut st = self.state.lock();
            st.live.retain(|(k, _, _, seq)| !(k == key && *seq == meta.seq_no));
        }
        // Zero out the 4 KiB header page so a restart never resurrects an evicted/corrupt slot
        let zero_page = AlignedDirectBuf::new(PAGE_ALIGN as usize);
        let mut ring = self.borrow_uring();
        let _ = uring_or_pwrite_all(&mut ring, self.fd.as_raw_fd(), zero_page.as_slice(), meta.ring_off);
        self.return_uring(ring);
    }
}

#[cfg(target_os = "linux")]
fn open_ring_file(cpath: &CString) -> RawFd {
    let flags = libc::O_RDWR | libc::O_CREAT | libc::O_CLOEXEC;
    let fd = unsafe { libc::open(cpath.as_ptr(), flags | libc::O_DIRECT, 0o600) };
    if fd >= 0 {
        return fd;
    }
    // Fallback to buffered I/O if tmpfs/overlayfs rejects O_DIRECT
    unsafe { libc::open(cpath.as_ptr(), flags, 0o600) }
}

#[cfg(not(target_os = "linux"))]
fn open_ring_file(cpath: &CString) -> RawFd {
    unsafe { libc::open(cpath.as_ptr(), libc::O_RDWR | libc::O_CREAT | libc::O_CLOEXEC, 0o600) }
}

#[inline]
fn sub_u64_sat(atom: &AtomicU64, v: u64) {
    let mut cur = atom.load(Ordering::Relaxed);
    loop {
        let next = cur.saturating_sub(v);
        match atom.compare_exchange_weak(cur, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => break,
            Err(actual) => cur = actual,
        }
    }
}
