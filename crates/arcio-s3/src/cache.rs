use crate::client::{RangeStreamSink, S3Client};
use anyhow::Result;
use arcio_common::set_path_mode;
use bytes::Bytes;
use dashmap::{DashMap, DashSet};
use parking_lot::{Condvar, Mutex};
use sha2::{Digest, Sha256};
use std::collections::VecDeque;
use std::fs::OpenOptions;
use std::io::Write;
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicU8, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};
use tokio::sync::{Notify, Semaphore};
use uuid::Uuid;

const NVME_CACHE_MAGIC: u32 = 0x41434832; // "ACH2"
const MAX_SEQ_DETECTOR_ENTRIES: usize = 4096;
pub const LARGE_COLD_CHUNK_BYTES: u64 = 8 * 1024 * 1024; // 8 MiB pre-faulted sliding-window slab
pub const LARGE_PREFETCH_WINDOW_CHUNKS: u64 = 6; // 6 x 8 MiB = 48 MiB lookahead per stream
const DEFAULT_LARGE_PREFETCH_CONCURRENCY: usize = 24; // 4 streams x 6 lookahead within Ceph RGW sweet spot (~16-24 GETs)
const SLICE_TRACK_BYTES: usize = 128 * 1024; // 8 MiB / 128 KiB = 64 bits (exact u64 consumed mask)

const STATE_DOWNLOADING: u8 = 0;
const STATE_COMPLETE: u8 = 1;
const STATE_FAILED: u8 = 2;

pub type LargeChunkKey = (Arc<str>, u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColdReadSource {
    RamPack,
    NvmeL2,
    S3,
}

/// Lock-free elastic mmap-backed buffer for variable-sized `.tar` packs that returns physical pages
/// to the OS via `MADV_DONTNEED` / `munmap`.
struct MmapBlock {
    ptr: *mut u8,
    cap: usize,
    len: usize,
    last_access_ms: AtomicU64,
    reclaimed: AtomicBool,
}

unsafe impl Send for MmapBlock {}
unsafe impl Sync for MmapBlock {}

impl MmapBlock {
    fn from_bytes(data: &[u8], now_ms: u64) -> Result<Self> {
        let cap = data.len().max(4096).div_ceil(4096) * 4096;
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                cap,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        if ptr == libc::MAP_FAILED {
            return Err(std::io::Error::last_os_error().into());
        }
        if !data.is_empty() {
            unsafe {
                std::ptr::copy_nonoverlapping(data.as_ptr(), ptr as *mut u8, data.len());
            }
        }
        Ok(Self {
            ptr: ptr as *mut u8,
            cap,
            len: data.len(),
            last_access_ms: AtomicU64::new(now_ms),
            reclaimed: AtomicBool::new(false),
        })
    }

    #[inline]
    fn slice(&self, off: usize, len: usize, now_ms: u64) -> Option<Bytes> {
        if self.reclaimed.load(Ordering::Acquire) || off >= self.len {
            return None;
        }
        self.last_access_ms.store(now_ms, Ordering::Relaxed);
        let end = off.saturating_add(len).min(self.len);
        let slice = unsafe { std::slice::from_raw_parts(self.ptr.add(off), end - off) };
        Some(Bytes::copy_from_slice(slice))
    }

    /// Zero-allocation direct copy from mmap block into caller's destination buffer (e.g. `AlignedOutBuf`).
    #[inline]
    fn copy_into(&self, off: usize, dst: &mut [u8], now_ms: u64) -> Option<usize> {
        if self.reclaimed.load(Ordering::Acquire) || off >= self.len {
            return None;
        }
        self.last_access_ms.store(now_ms, Ordering::Relaxed);
        let avail = (self.len - off).min(dst.len());
        unsafe {
            std::ptr::copy_nonoverlapping(self.ptr.add(off), dst.as_mut_ptr(), avail);
        }
        Some(avail)
    }

    #[inline]
    fn mark_reclaimed(&self) -> bool {
        !self.reclaimed.swap(true, Ordering::AcqRel)
    }

    #[inline]
    fn advise_dontneed(&self) {
        unsafe {
            libc::madvise(self.ptr as *mut libc::c_void, self.cap, libc::MADV_DONTNEED);
        }
    }

    fn reclaim(&self) -> bool {
        if self.mark_reclaimed() {
            self.advise_dontneed();
            true
        } else {
            false
        }
    }
}

impl Drop for MmapBlock {
    fn drop(&mut self) {
        unsafe {
            libc::munmap(self.ptr as *mut libc::c_void, self.cap);
        }
    }
}

struct FreeSlab {
    ptr: *mut u8,
    cap: usize,
    freed_at_ms: u64,
}

unsafe impl Send for FreeSlab {}

/// Pre-faulted anonymous `8 MiB` `mmap` slab pool for `COLD_LARGE` streaming reads.
///
/// Eliminates the static-musl `mmap`/`munmap`/`MADV_DONTNEED` page-fault and TLB-shootdown storm
/// during sustained multi-GiB cold reads, while returning 100% of idle slabs to the OS after
/// `idle_reclaim_ms` so idle `arcio-node` RSS drops back to ~11-12 MiB.
struct ColdSlabPool {
    origin: Instant,
    slab_bytes: usize,
    max_warm_slabs: usize,
    idle_reclaim_ms: u64,
    free: Mutex<VecDeque<FreeSlab>>,
    allocated_bytes: AtomicUsize,
}

impl ColdSlabPool {
    fn new(origin: Instant, slab_bytes: usize, max_warm_slabs: usize, idle_reclaim_ms: u64) -> Arc<Self> {
        Arc::new(Self {
            origin,
            slab_bytes,
            max_warm_slabs: max_warm_slabs.max(4),
            idle_reclaim_ms,
            free: Mutex::new(VecDeque::with_capacity(max_warm_slabs.min(64))),
            allocated_bytes: AtomicUsize::new(0),
        })
    }

    #[inline]
    fn now_ms(&self) -> u64 {
        self.origin.elapsed().as_millis() as u64
    }

    fn acquire(self: &Arc<Self>) -> Result<PooledSlab> {
        if let Some(fs) = self.free.lock().pop_back() {
            return Ok(PooledSlab {
                ptr: fs.ptr,
                cap: fs.cap,
                pool: self.clone(),
                skip_recycle: AtomicBool::new(false),
            });
        }
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                self.slab_bytes,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        if ptr == libc::MAP_FAILED {
            return Err(std::io::Error::last_os_error().into());
        }
        #[cfg(target_os = "linux")]
        unsafe {
            // Hint 2 MiB Transparent Huge Pages for 8 MiB slabs (512x fewer cold-start page faults & dTLB misses)
            let _ = libc::madvise(ptr, self.slab_bytes, libc::MADV_HUGEPAGE);
        }
        self.allocated_bytes
            .fetch_add(self.slab_bytes, Ordering::Relaxed);
        Ok(PooledSlab {
            ptr: ptr as *mut u8,
            cap: self.slab_bytes,
            pool: self.clone(),
            skip_recycle: AtomicBool::new(false),
        })
    }

    fn recycle_or_unmap(&self, ptr: *mut u8, cap: usize) {
        if cap == self.slab_bytes {
            let now_ms = self.now_ms();
            let mut g = self.free.lock();
            if g.len() < self.max_warm_slabs {
                g.push_back(FreeSlab {
                    ptr,
                    cap,
                    freed_at_ms: now_ms,
                });
                return;
            }
        }
        unsafe {
            libc::munmap(ptr as *mut libc::c_void, cap);
        }
        self.allocated_bytes.fetch_sub(cap, Ordering::Relaxed);
    }

    fn reclaim_idle(&self) -> usize {
        let now_ms = self.now_ms();
        let mut to_unmap = Vec::new();
        {
            let mut g = self.free.lock();
            let mut kept = VecDeque::with_capacity(g.len());
            while let Some(fs) = g.pop_front() {
                if now_ms.saturating_sub(fs.freed_at_ms) >= self.idle_reclaim_ms {
                    to_unmap.push(fs);
                } else {
                    kept.push_back(fs);
                }
            }
            *g = kept;
        }
        let mut reclaimed = 0usize;
        for fs in to_unmap {
            unsafe {
                libc::munmap(fs.ptr as *mut libc::c_void, fs.cap);
            }
            self.allocated_bytes.fetch_sub(fs.cap, Ordering::Relaxed);
            reclaimed += fs.cap;
        }
        reclaimed
    }

    #[allow(dead_code)]
    fn warm_free_count(&self) -> usize {
        self.free.lock().len()
    }
}

impl Drop for ColdSlabPool {
    fn drop(&mut self) {
        let mut g = self.free.lock();
        while let Some(fs) = g.pop_front() {
            unsafe {
                libc::munmap(fs.ptr as *mut libc::c_void, fs.cap);
            }
        }
    }
}

/// RAII lease on an `8 MiB` pre-faulted slab; automatically recycles to `ColdSlabPool` on drop
/// unless `skip_recycle` is set by `reclaim_idle()` to return pages immediately to the OS.
struct PooledSlab {
    ptr: *mut u8,
    cap: usize,
    pool: Arc<ColdSlabPool>,
    skip_recycle: AtomicBool,
}

unsafe impl Send for PooledSlab {}
unsafe impl Sync for PooledSlab {}

impl Drop for PooledSlab {
    fn drop(&mut self) {
        let ptr = std::mem::replace(&mut self.ptr, std::ptr::null_mut());
        if !ptr.is_null() {
            if self.skip_recycle.load(Ordering::Acquire) {
                unsafe {
                    libc::munmap(ptr as *mut libc::c_void, self.cap);
                }
                self.pool
                    .allocated_bytes
                    .fetch_sub(self.cap, Ordering::Relaxed);
            } else {
                self.pool.recycle_or_unmap(ptr, self.cap);
            }
        }
    }
}

struct WaiterGuard<'a>(&'a AtomicU32);
impl Drop for WaiterGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Progressively-filled `8 MiB` cold chunk slot supporting lock-free sub-chunk reads as bytes arrive
/// from S3 without waiting for the entire `8 MiB` download to complete.
pub struct LargeChunkSlot {
    slab: PooledSlab,
    expected_len: usize,
    /// Monotonically increasing valid byte prefix `[0..filled]` visible to readers.
    filled: AtomicUsize,
    state: AtomicU8,
    waiters: AtomicU32,
    consumed_mask: AtomicU64,
    full_mask: u64,
    marked_consumed: AtomicBool,
    last_access_ms: AtomicU64,
    wait_mu: Mutex<()>,
    wait_cv: Condvar,
}

unsafe impl Send for LargeChunkSlot {}
unsafe impl Sync for LargeChunkSlot {}

impl LargeChunkSlot {
    fn new(slab: PooledSlab, expected_len: usize, now_ms: u64) -> Self {
        let slices = expected_len.div_ceil(SLICE_TRACK_BYTES).clamp(1, 64);
        let full_mask = if slices >= 64 {
            u64::MAX
        } else {
            (1u64 << slices) - 1
        };
        Self {
            slab,
            expected_len,
            filled: AtomicUsize::new(0),
            state: AtomicU8::new(STATE_DOWNLOADING),
            waiters: AtomicU32::new(0),
            consumed_mask: AtomicU64::new(0),
            full_mask,
            marked_consumed: AtomicBool::new(false),
            last_access_ms: AtomicU64::new(now_ms),
            wait_mu: Mutex::new(()),
            wait_cv: Condvar::new(),
        }
    }

    #[inline]
    pub fn expected_len(&self) -> usize {
        self.expected_len
    }

    #[inline]
    pub fn is_failed(&self) -> bool {
        self.state.load(Ordering::Acquire) == STATE_FAILED
    }

    #[inline]
    pub fn is_complete(&self) -> bool {
        self.state.load(Ordering::Acquire) == STATE_COMPLETE
    }

    #[inline]
    fn publish_progress(&self, new_filled: usize) {
        let clamped = new_filled.min(self.expected_len);
        self.filled.store(clamped, Ordering::SeqCst);
        if self.waiters.load(Ordering::SeqCst) > 0 {
            let _g = self.wait_mu.lock();
            self.wait_cv.notify_all();
        }
    }

    fn mark_complete(&self, final_len: usize) {
        let clamped = final_len.min(self.expected_len);
        self.filled.store(clamped, Ordering::SeqCst);
        self.state.store(STATE_COMPLETE, Ordering::SeqCst);
        let _g = self.wait_mu.lock();
        self.wait_cv.notify_all();
    }

    fn mark_failed(&self) {
        self.state.store(STATE_FAILED, Ordering::SeqCst);
        let _g = self.wait_mu.lock();
        self.wait_cv.notify_all();
    }

    #[inline]
    fn copy_ready_and_mark(
        &self,
        off: usize,
        dst: &mut [u8],
        avail: usize,
        now_ms: u64,
    ) -> (usize, bool) {
        let copied = avail.saturating_sub(off).min(dst.len());
        if copied > 0 {
            unsafe {
                std::ptr::copy_nonoverlapping(self.slab.ptr.add(off), dst.as_mut_ptr(), copied);
            }
        }
        self.last_access_ms.store(now_ms, Ordering::Relaxed);

        let mut just_consumed = false;
        if copied > 0 && !self.marked_consumed.load(Ordering::Relaxed) {
            let end = off + copied;
            let first_bit = off / SLICE_TRACK_BYTES;
            let last_bit = (end - 1) / SLICE_TRACK_BYTES;
            let mut bits = 0u64;
            for b in first_bit..=last_bit.min(63) {
                let b_start = b * SLICE_TRACK_BYTES;
                let b_end = ((b + 1) * SLICE_TRACK_BYTES).min(self.expected_len);
                if off <= b_start && end >= b_end {
                    bits |= 1u64 << b;
                }
            }
            if bits != 0 {
                let prev = self.consumed_mask.fetch_or(bits, Ordering::AcqRel);
                if (prev | bits) == self.full_mask
                    && !self.marked_consumed.swap(true, Ordering::AcqRel)
                {
                    just_consumed = true;
                }
            }
        }
        (copied, just_consumed)
    }

    /// Block FUSE worker via futex `Condvar` (zero `rt.block_on` hop!) ONLY until `[off..off+dst.len()]`
    /// has arrived in the pre-faulted slab, then copy directly into `dst` (e.g. `AlignedOutBuf`).
    /// Returns `(bytes_copied, just_became_fully_consumed)`.
    pub fn read_into_blocking(
        &self,
        off: usize,
        dst: &mut [u8],
        now_ms: u64,
        timeout: Duration,
    ) -> Result<(usize, bool), i32> {
        if off >= self.expected_len || dst.is_empty() {
            return Ok((0, false));
        }
        let need_end = off.saturating_add(dst.len()).min(self.expected_len);

        // Lock-free fast path (L3 cache hit or already-arrived progressive prefix).
        // Load `state` BEFORE `filled` (paired with `mark_complete`'s `filled` then `state` stores)
        // so observing `STATE_COMPLETE` guarantees `avail` reflects `final_len` (no spurious 0B EOF!).
        let st = self.state.load(Ordering::Acquire);
        if st == STATE_FAILED {
            return Err(libc::EIO);
        }
        let avail = self.filled.load(Ordering::Acquire);
        if avail >= need_end || st == STATE_COMPLETE {
            return Ok(self.copy_ready_and_mark(off, dst, avail, now_ms));
        }

        // Progressive wait path (Dekker/SeqCst prevents lost wakeup with zero mutex on uncontended publish)
        self.waiters.fetch_add(1, Ordering::SeqCst);
        let _wguard = WaiterGuard(&self.waiters);
        let deadline = Instant::now() + timeout;
        let mut g = self.wait_mu.lock();
        loop {
            let st = self.state.load(Ordering::SeqCst);
            if st == STATE_FAILED {
                return Err(libc::EIO);
            }
            let avail = self.filled.load(Ordering::SeqCst);
            if avail >= need_end || st == STATE_COMPLETE {
                drop(g);
                return Ok(self.copy_ready_and_mark(off, dst, avail, now_ms));
            }
            let wait_res = self.wait_cv.wait_until(&mut g, deadline);
            if wait_res.timed_out() {
                let st2 = self.state.load(Ordering::SeqCst);
                if st2 == STATE_FAILED {
                    return Err(libc::EIO);
                }
                let avail2 = self.filled.load(Ordering::SeqCst);
                if avail2 >= need_end || st2 == STATE_COMPLETE {
                    drop(g);
                    return Ok(self.copy_ready_and_mark(off, dst, avail2, now_ms));
                }
                return Err(libc::EIO);
            }
        }
    }

    fn snapshot_bytes(&self) -> Bytes {
        let len = self.filled.load(Ordering::Acquire).min(self.expected_len);
        let slice = unsafe { std::slice::from_raw_parts(self.slab.ptr, len) };
        Bytes::copy_from_slice(slice)
    }
}

struct LargeSlotSink {
    slot: Arc<LargeChunkSlot>,
}

impl RangeStreamSink for LargeSlotSink {
    fn capacity(&self) -> usize {
        self.slot.expected_len
    }

    unsafe fn slice_mut_from(&mut self, offset: usize) -> &mut [u8] {
        debug_assert!(offset <= self.slot.expected_len);
        std::slice::from_raw_parts_mut(
            self.slot.slab.ptr.add(offset),
            self.slot.expected_len - offset,
        )
    }

    fn publish(&self, new_filled: usize) {
        self.slot.publish_progress(new_filled);
    }
}

/// Sliding-window sequential detector per (vol_id, parent_ino) with strictly O(1) per-dir memory
pub struct SequentialDetector {
    windows: DashMap<(String, u64), Instant>,
}

impl Default for SequentialDetector {
    fn default() -> Self {
        Self::new()
    }
}

impl SequentialDetector {
    pub fn new() -> Self {
        Self {
            windows: DashMap::new(),
        }
    }

    pub fn remove_volume(&self, vol_id: &str) {
        self.windows.retain(|(v, _), _| v != vol_id);
    }

    /// Record a cold small-file read in `parent_ino`; returns true once `>= 2` hits occur within 10s
    /// (preserves isolated single-file fault-injection semantics while triggering immediately on multi-file reads!).
    pub fn record_hit(&self, vol_id: &str, parent_ino: u64) -> bool {
        let now = Instant::now();
        let cutoff_opt = now.checked_sub(Duration::from_secs(10));
        let key = (vol_id.to_string(), parent_ino);

        if let Some(mut existing) = self.windows.get_mut(&key) {
            let prev = *existing;
            *existing = now;
            return cutoff_opt.map(|c| prev >= c).unwrap_or(true);
        }

        if self.windows.len() >= MAX_SEQ_DETECTOR_ENTRIES {
            if let Some(cutoff) = cutoff_opt {
                self.windows.retain(|_, &mut t| t >= cutoff);
            }
            if self.windows.len() >= MAX_SEQ_DETECTOR_ENTRIES {
                // Hard cap prevents O(N^2) rescan storms during broad multi-thousand-dir scans
                self.windows.clear();
            }
        }
        match self.windows.entry(key) {
            dashmap::mapref::entry::Entry::Occupied(mut occ) => {
                let prev = *occ.get();
                *occ.get_mut() = now;
                cutoff_opt.map(|c| prev >= c).unwrap_or(true)
            }
            dashmap::mapref::entry::Entry::Vacant(vac) => {
                vac.insert(now);
                false
            }
        }
    }
}

/// RAII guard guaranteeing `inflight_prefetch` entry removal and waiter notification even on panic/abort.
struct InflightNotifyGuard {
    map: Arc<DashMap<String, Arc<Notify>>>,
    key: String,
    notify: Arc<Notify>,
}

impl Drop for InflightNotifyGuard {
    fn drop(&mut self) {
        self.map.remove(&self.key);
        self.notify.notify_waiters();
    }
}

/// L1 Lock-Free Elastic RAM Pack/Chunk Cache (`DashMap` + Pre-Faulted `ColdSlabPool` + `MADV_DONTNEED`)
/// + Optional L2 Local NVMe Cache.
pub struct ColdCache {
    origin: Instant,
    ram_limit_bytes: usize,
    idle_reclaim_secs: u64,
    ram_map: DashMap<String, Arc<MmapBlock>>,
    ram_order: Mutex<VecDeque<String>>,
    ram_bytes: AtomicUsize,
    inflight_prefetch: Arc<DashMap<String, Arc<Notify>>>,

    // Pre-faulted progressive streaming cache for `COLD_LARGE` chunks
    slab_pool: Arc<ColdSlabPool>,
    large_slots: DashMap<LargeChunkKey, Arc<LargeChunkSlot>>,
    large_consumed: Mutex<VecDeque<LargeChunkKey>>,
    large_order: Mutex<VecDeque<LargeChunkKey>>,
    large_bytes: AtomicUsize,
    large_limit_bytes: usize,
    large_prefetch_sem: Arc<Semaphore>,

    nvme_dir: Option<PathBuf>,
    nvme_limit_bytes: u64,
    nvme_bytes: AtomicU64,
    nvme_lru: Mutex<VecDeque<(PathBuf, u64)>>,
    nvme_paths: DashSet<PathBuf>,
    pub seq_detector: SequentialDetector,
}

impl ColdCache {
    pub fn new(
        ram_limit_bytes: usize,
        idle_reclaim_secs: u64,
        nvme_dir: Option<PathBuf>,
        nvme_limit_bytes: u64,
    ) -> Self {
        let mut initial_nvme_lru = VecDeque::new();
        let mut initial_nvme_bytes = 0u64;
        let initial_nvme_paths = DashSet::new();

        if let Some(ref d) = nvme_dir {
            let _ = std::fs::create_dir_all(d);
            let _ = set_path_mode(d, 0o700);
            let mut existing: Vec<(SystemTime, PathBuf, u64)> = Vec::new();
            if let Ok(rd) = std::fs::read_dir(d) {
                for ent in rd.flatten() {
                    let p = ent.path();
                    let name = ent.file_name().to_string_lossy().into_owned();
                    if name.contains(".tmp.") {
                        let _ = std::fs::remove_file(&p);
                        continue;
                    }
                    if name.starts_with("blob_") && name.ends_with(".cache") {
                        if let Ok(meta) = std::fs::metadata(&p) {
                            let mt = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
                            existing.push((mt, p, meta.len()));
                        }
                    }
                }
            }
            existing.sort_by_key(|(mt, _, _)| *mt);
            for (_, p, sz) in existing {
                initial_nvme_paths.insert(p.clone());
                initial_nvme_lru.push_back((p, sz));
                initial_nvme_bytes = initial_nvme_bytes.saturating_add(sz);
            }
            while initial_nvme_bytes > nvme_limit_bytes {
                if let Some((old_p, old_sz)) = initial_nvme_lru.pop_front() {
                    initial_nvme_paths.remove(&old_p);
                    let _ = std::fs::remove_file(old_p);
                    initial_nvme_bytes = initial_nvme_bytes.saturating_sub(old_sz);
                } else {
                    break;
                }
            }
        }

        let origin = Instant::now();
        let ram_limit = ram_limit_bytes.max(4096);
        let idle_secs = idle_reclaim_secs.max(5);
        // Cap `COLD_LARGE` streaming cache at min(ram_limit / 2, 384 MiB), without exceeding small `ram_limit`.
        let large_min = ram_limit.min(64 * 1024 * 1024);
        let large_limit_bytes = (ram_limit / 2).min(384 * 1024 * 1024).max(large_min);
        let max_warm_slabs = (large_limit_bytes / (LARGE_COLD_CHUNK_BYTES as usize)).max(1);
        let prefetch_conc = std::env::var("ARCIO_S3_LARGE_PREFETCH_CONCURRENCY")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(DEFAULT_LARGE_PREFETCH_CONCURRENCY)
            .clamp(4, 64);

        Self {
            origin,
            ram_limit_bytes: ram_limit,
            idle_reclaim_secs: idle_secs,
            ram_map: DashMap::with_shard_amount(64),
            ram_order: Mutex::new(VecDeque::new()),
            ram_bytes: AtomicUsize::new(0),
            inflight_prefetch: Arc::new(DashMap::with_shard_amount(32)),
            slab_pool: ColdSlabPool::new(
                origin,
                LARGE_COLD_CHUNK_BYTES as usize,
                max_warm_slabs,
                idle_secs.min(15).saturating_mul(1000),
            ),
            large_slots: DashMap::with_shard_amount(64),
            large_consumed: Mutex::new(VecDeque::with_capacity(64)),
            large_order: Mutex::new(VecDeque::with_capacity(64)),
            large_bytes: AtomicUsize::new(0),
            large_limit_bytes,
            large_prefetch_sem: Arc::new(Semaphore::new(prefetch_conc)),
            nvme_dir,
            nvme_limit_bytes,
            nvme_bytes: AtomicU64::new(initial_nvme_bytes),
            nvme_lru: Mutex::new(initial_nvme_lru),
            nvme_paths: initial_nvme_paths,
            seq_detector: SequentialDetector::new(),
        }
    }

    #[inline]
    pub fn now_ms(&self) -> u64 {
        self.origin.elapsed().as_millis() as u64
    }

    pub fn ram_used_bytes(&self) -> usize {
        self.ram_bytes.load(Ordering::Relaxed) + self.large_bytes.load(Ordering::Relaxed)
    }

    pub fn nvme_used_bytes(&self) -> u64 {
        self.nvme_bytes.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn is_cached_in_ram(&self, key: &str) -> bool {
        self.ram_map
            .get(key)
            .map(|b| !b.reclaimed.load(Ordering::Acquire))
            .unwrap_or(false)
    }

    #[inline]
    pub fn is_cached_on_nvme(&self, key: &str) -> bool {
        if let Some(ref dir) = self.nvme_dir {
            self.nvme_paths.contains(&nvme_key_path(dir, key))
        } else {
            false
        }
    }

    /// Evict a key from BOTH L1 RAM and L2 NVMe cache (e.g. on XXH3 corruption detection).
    pub fn evict_key(&self, cache_key: &str) {
        {
            let mut order = self.ram_order.lock();
            if let Some((_, blk)) = self.ram_map.remove(cache_key) {
                if blk.reclaim() {
                    self.ram_bytes.fetch_sub(blk.len, Ordering::Relaxed);
                }
            }
            order.retain(|k| k != cache_key);
        }
        if let Some(ref dir) = self.nvme_dir {
            let p = nvme_key_path(dir, cache_key);
            let mut q = self.nvme_lru.lock();
            self.nvme_paths.remove(&p);
            let _ = std::fs::remove_file(&p);
            let mut removed_bytes = 0u64;
            q.retain(|(ep, sz)| {
                if *ep == p {
                    removed_bytes = removed_bytes.saturating_add(*sz);
                    false
                } else {
                    true
                }
            });
            if removed_bytes > 0 {
                let _ = self
                    .nvme_bytes
                    .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                        Some(cur.saturating_sub(removed_bytes))
                    });
            }
        }
    }

    pub fn evict_large_chunk(&self, s3_key: &Arc<str>, chunk_idx: u64) {
        let key = (s3_key.clone(), chunk_idx);
        if let Some((_, slot)) = self.large_slots.remove(&key) {
            self.large_bytes
                .fetch_sub(slot.expected_len, Ordering::Relaxed);
        }
    }

    /// Record a `COLD_LARGE` chunk whose bytes have all been delivered to Linux VFS Page Cache so its
    /// pre-faulted `8 MiB` slab is recycled first (before ever touching unread prefetch chunks).
    #[inline]
    pub fn mark_large_chunk_consumed(&self, s3_key: &Arc<str>, chunk_idx: u64) {
        self.large_consumed
            .lock()
            .push_back((s3_key.clone(), chunk_idx));
    }

    /// Free room in `large_slots` by recycling consumed chunks first, then oldest completed chunks.
    /// Never evicts an actively downloading chunk! Dropped `PooledSlab`s return directly to `slab_pool.free`.
    fn make_room_for_large_slot(&self, needed: usize) {
        if self.large_bytes.load(Ordering::Relaxed) + needed <= self.large_limit_bytes {
            return;
        }
        // Phase 1: recycle fully-consumed sequential slabs FIRST (zero eviction of unread prefetches!)
        while self.large_bytes.load(Ordering::Relaxed) + needed > self.large_limit_bytes {
            let cand = self.large_consumed.lock().pop_front();
            let Some(k) = cand else {
                break;
            };
            if let Some((_, slot)) = self
                .large_slots
                .remove_if(&k, |_, s| s.marked_consumed.load(Ordering::Acquire))
            {
                self.large_bytes
                    .fetch_sub(slot.expected_len, Ordering::Relaxed);
            }
        }
        // Phase 2: fallback to oldest completed slots
        let mut scanned = 0usize;
        while self.large_bytes.load(Ordering::Relaxed) + needed > self.large_limit_bytes {
            let cand = {
                let mut g = self.large_order.lock();
                if scanned >= g.len() {
                    None
                } else {
                    scanned += 1;
                    g.pop_front()
                }
            };
            let Some(k) = cand else {
                break;
            };
            if let Some((_, slot)) = self.large_slots.remove_if(&k, |_, s| {
                s.state.load(Ordering::Acquire) != STATE_DOWNLOADING
            }) {
                self.large_bytes
                    .fetch_sub(slot.expected_len, Ordering::Relaxed);
            } else if self.large_slots.contains_key(&k) {
                self.large_order.lock().push_back(k);
            }
        }
    }

    /// Lock-free lookup of an existing `COLD_LARGE` streaming/cached slot (zero string formatting).
    #[inline]
    pub fn get_large_slot(
        &self,
        s3_key: &Arc<str>,
        chunk_idx: u64,
    ) -> Option<Arc<LargeChunkSlot>> {
        let key = (s3_key.clone(), chunk_idx);
        let slot = self.large_slots.get(&key)?.value().clone();
        if slot.is_failed() {
            None
        } else {
            Some(slot)
        }
    }

    /// Demand-first progressive fetch of one `8 MiB` `COLD_LARGE` chunk into a pre-faulted slab.
    ///
    /// Returns immediately with the `Arc<LargeChunkSlot>` (never blocks on `large_prefetch_sem` and
    /// never waits for all `8 MiB` to finish!) so the caller can progressively copy `[off..off+1MiB]`
    /// as soon as the first `1 MiB` arrives from S3.
    pub fn start_or_get_large_slot(
        self: &Arc<Self>,
        rt: &tokio::runtime::Handle,
        s3: &Arc<S3Client>,
        vol_id: &str,
        s3_key: &Arc<str>,
        chunk_idx: u64,
        total_size: u64,
    ) -> Result<(Arc<LargeChunkSlot>, ColdReadSource)> {
        let key = (s3_key.clone(), chunk_idx);
        if let Some(existing) = self.large_slots.get(&key) {
            let slot = existing.value().clone();
            if !slot.is_failed() {
                return Ok((slot, ColdReadSource::RamPack));
            }
        }

        let chunk_start = chunk_idx * LARGE_COLD_CHUNK_BYTES;
        let chunk_len =
            (total_size.saturating_sub(chunk_start)).min(LARGE_COLD_CHUNK_BYTES) as usize;
        if chunk_len == 0 {
            anyhow::bail!("empty large cold chunk requested for {}#c{}", s3_key, chunk_idx);
        }
        let now_ms = self.now_ms();

        // Optional NVMe L2 check before hitting S3
        if let Some(ref dir) = self.nvme_dir {
            let nvme_key = format!("{}#c{}", s3_key, chunk_idx);
            let p = nvme_key_path(dir, &nvme_key);
            if let Ok(f) = std::fs::File::open(&p) {
                if let Some(payload_start) = verify_nvme_header(&f, &nvme_key) {
                    self.make_room_for_large_slot(chunk_len);
                    let slab = self.slab_pool.acquire()?;
                    let dst = unsafe { std::slice::from_raw_parts_mut(slab.ptr, chunk_len) };
                    if let Ok(got) = read_all_at(&f, dst, payload_start) {
                        if got == chunk_len {
                            let slot = Arc::new(LargeChunkSlot::new(slab, chunk_len, now_ms));
                            slot.mark_complete(got);
                            let inserted = self.insert_large_slot(key, slot.clone());
                            return Ok((inserted, ColdReadSource::NvmeL2));
                        }
                    }
                }
                // Corrupt or truncated NVMe L2 entry: remove and fall back to S3
                let _ = std::fs::remove_file(&p);
            }
        }

        self.make_room_for_large_slot(chunk_len);
        let slab = self.slab_pool.acquire()?;
        let new_slot = Arc::new(LargeChunkSlot::new(slab, chunk_len, now_ms));

        let (slot, spawned) = match self.large_slots.entry(key.clone()) {
            dashmap::mapref::entry::Entry::Occupied(mut occ) => {
                if occ.get().is_failed() {
                    let old_len = occ.get().expected_len;
                    occ.insert(new_slot.clone());
                    self.large_bytes.fetch_sub(old_len, Ordering::Relaxed);
                    self.large_bytes.fetch_add(chunk_len, Ordering::Relaxed);
                    (new_slot, true)
                } else {
                    // Another worker/prefetch won the race; drop `new_slot` (auto-recycles warm slab!)
                    (occ.get().clone(), false)
                }
            }
            dashmap::mapref::entry::Entry::Vacant(vac) => {
                vac.insert(new_slot.clone());
                self.large_bytes.fetch_add(chunk_len, Ordering::Relaxed);
                (new_slot, true)
            }
        };

        if !spawned {
            return Ok((slot, ColdReadSource::RamPack));
        }
        self.large_order.lock().push_back(key.clone());

        let cache = self.clone();
        let s3_c = s3.clone();
        let vid = vol_id.to_string();
        let skey = s3_key.clone();
        let slot_c = slot.clone();
        rt.spawn(async move {
            let mut sink = LargeSlotSink {
                slot: slot_c.clone(),
            };
            match s3_c
                .stream_range_into(&vid, &skey, chunk_start, chunk_len as u64, &mut sink)
                .await
            {
                Ok(n) => {
                    slot_c.mark_complete(n);
                    cache.maybe_spill_large_slot_nvme(&skey, chunk_idx, &slot_c);
                }
                Err(e) => {
                    tracing::warn!(
                        vol_id = %vid,
                        key = %skey,
                        chunk_idx,
                        error = %e,
                        "large cold chunk streaming fetch failed"
                    );
                    slot_c.mark_failed();
                    if cache
                        .large_slots
                        .remove_if(&key, |_, v| Arc::ptr_eq(v, &slot_c))
                        .is_some()
                    {
                        cache
                            .large_bytes
                            .fetch_sub(slot_c.expected_len, Ordering::Relaxed);
                    }
                }
            }
        });

        Ok((slot, ColdReadSource::S3))
    }

    fn insert_large_slot(
        &self,
        key: LargeChunkKey,
        slot: Arc<LargeChunkSlot>,
    ) -> Arc<LargeChunkSlot> {
        let len = slot.expected_len;
        let (out, pushed) = match self.large_slots.entry(key.clone()) {
            dashmap::mapref::entry::Entry::Occupied(mut occ) => {
                if occ.get().is_failed() {
                    let old_len = occ.get().expected_len;
                    occ.insert(slot.clone());
                    self.large_bytes.fetch_sub(old_len, Ordering::Relaxed);
                    self.large_bytes.fetch_add(len, Ordering::Relaxed);
                    (slot, true)
                } else {
                    (occ.get().clone(), false)
                }
            }
            dashmap::mapref::entry::Entry::Vacant(vac) => {
                vac.insert(slot.clone());
                self.large_bytes.fetch_add(len, Ordering::Relaxed);
                (slot, true)
            }
        };
        if pushed {
            self.large_order.lock().push_back(key);
        }
        out
    }

    fn maybe_spill_large_slot_nvme(
        self: &Arc<Self>,
        s3_key: &Arc<str>,
        chunk_idx: u64,
        slot: &Arc<LargeChunkSlot>,
    ) {
        if self.nvme_dir.is_none() || self.nvme_limit_bytes == 0 {
            return;
        }
        let cache = self.clone();
        let nvme_key = format!("{}#c{}", s3_key, chunk_idx);
        let raw = slot.snapshot_bytes();
        tokio::task::spawn_blocking(move || {
            if let Some(ref dir) = cache.nvme_dir {
                cache.spill_to_nvme(dir, &nvme_key, &raw);
            }
        });
    }

    /// Spawn bounded sliding-window async prefetch of upcoming `8 MiB` chunks (`start_chunk .. +window`).
    /// Uses non-blocking `try_acquire_owned()` on `large_prefetch_sem` (default 20 permits) so total
    /// background S3 traffic stays locked in Ceph RGW's peak throughput zone without congestion collapse
    /// or demand-chunk priority inversion!
    #[allow(clippy::too_many_arguments)]
    pub fn spawn_large_window_prefetch(
        self: &Arc<Self>,
        rt: &tokio::runtime::Handle,
        s3: &Arc<S3Client>,
        vol_id: &str,
        s3_key: &Arc<str>,
        start_chunk: u64,
        window_chunks: u64,
        total_size: u64,
    ) {
        let total_chunks = total_size.div_ceil(LARGE_COLD_CHUNK_BYTES);
        let end_chunk = (start_chunk + window_chunks).min(total_chunks);
        let now_ms = self.now_ms();

        for cidx in start_chunk..end_chunk {
            let key = (s3_key.clone(), cidx);
            if self.large_slots.contains_key(&key) {
                continue;
            }
            let Ok(permit) = self.large_prefetch_sem.clone().try_acquire_owned() else {
                // Global prefetch concurrency ceiling reached — stop immediately without queuing!
                break;
            };

            let c_start = cidx * LARGE_COLD_CHUNK_BYTES;
            let c_len = (total_size.saturating_sub(c_start)).min(LARGE_COLD_CHUNK_BYTES) as usize;
            self.make_room_for_large_slot(c_len);
            let Ok(slab) = self.slab_pool.acquire() else {
                drop(permit);
                break;
            };
            let new_slot = Arc::new(LargeChunkSlot::new(slab, c_len, now_ms));

            let inserted = match self.large_slots.entry(key.clone()) {
                dashmap::mapref::entry::Entry::Occupied(_) => false,
                dashmap::mapref::entry::Entry::Vacant(vac) => {
                    vac.insert(new_slot.clone());
                    self.large_bytes.fetch_add(c_len, Ordering::Relaxed);
                    true
                }
            };
            if !inserted {
                drop(permit);
                continue;
            }
            self.large_order.lock().push_back(key.clone());

            let cache = self.clone();
            let s3_c = s3.clone();
            let vid = vol_id.to_string();
            let skey = s3_key.clone();
            let slot_c = new_slot;
            rt.spawn(async move {
                let _permit = permit;
                let mut sink = LargeSlotSink {
                    slot: slot_c.clone(),
                };
                match s3_c
                    .stream_range_into(&vid, &skey, c_start, c_len as u64, &mut sink)
                    .await
                {
                    Ok(n) => {
                        slot_c.mark_complete(n);
                        cache.maybe_spill_large_slot_nvme(&skey, cidx, &slot_c);
                    }
                    Err(_) => {
                        slot_c.mark_failed();
                        if cache
                            .large_slots
                            .remove_if(&key, |_, v| Arc::ptr_eq(v, &slot_c))
                            .is_some()
                        {
                            cache
                                .large_bytes
                                .fetch_sub(slot_c.expected_len, Ordering::Relaxed);
                        }
                    }
                }
            });
        }
    }

    /// Zero-allocation, lock-free read directly into caller's pre-allocated slice (e.g. `AlignedOutBuf`).
    pub fn copy_slice_into(
        &self,
        cache_key: &str,
        off: u64,
        dst: &mut [u8],
    ) -> Option<(usize, ColdReadSource)> {
        if dst.is_empty() {
            return Some((0, ColdReadSource::RamPack));
        }
        if let Some(blk) = self.ram_map.get(cache_key) {
            if let Some(n) = blk.copy_into(off as usize, dst, self.now_ms()) {
                return Some((n, ColdReadSource::RamPack));
            }
        }
        if let Some(ref dir) = self.nvme_dir {
            let p = nvme_key_path(dir, cache_key);
            if let Ok(f) = std::fs::File::open(&p) {
                if let Some(payload_start) = verify_nvme_header(&f, cache_key) {
                    let read_off = payload_start.checked_add(off)?;
                    let got = read_all_at(&f, dst, read_off).ok()?;
                    if got > 0 {
                        return Some((got, ColdReadSource::NvmeL2));
                    }
                }
            }
        }
        None
    }

    pub fn get_slice(
        &self,
        cache_key: &str,
        off: u64,
        len: u64,
    ) -> Option<(Bytes, ColdReadSource)> {
        if len == 0 {
            return Some((Bytes::new(), ColdReadSource::RamPack));
        }
        if let Some(blk) = self.ram_map.get(cache_key) {
            if let Some(data) = blk.slice(off as usize, len as usize, self.now_ms()) {
                return Some((data, ColdReadSource::RamPack));
            }
        }
        if let Some(ref dir) = self.nvme_dir {
            let p = nvme_key_path(dir, cache_key);
            if let Ok(f) = std::fs::File::open(&p) {
                if let Some(payload_start) = verify_nvme_header(&f, cache_key) {
                    let file_len = f.metadata().ok()?.len();
                    let read_off = payload_start.checked_add(off)?;
                    if read_off >= file_len {
                        return None;
                    }
                    let capped_len = (file_len - read_off).min(len);
                    let alloc_len = usize::try_from(capped_len).ok()?;
                    let mut buf = vec![0u8; alloc_len];
                    let got = read_all_at(&f, &mut buf, read_off).ok()?;
                    if got > 0 {
                        buf.truncate(got);
                        return Some((Bytes::from(buf), ColdReadSource::NvmeL2));
                    }
                }
            }
        }
        None
    }

    fn insert_ram_only(&self, cache_key: &str, data: &Bytes) -> (Vec<(String, Bytes)>, Vec<Arc<MmapBlock>>) {
        let sz = data.len();
        let now_ms = self.now_ms();
        let mut evicted_for_nvme: Vec<(String, Bytes)> = Vec::new();
        let mut evicted_blocks: Vec<Arc<MmapBlock>> = Vec::new();
        if sz == 0 || sz > self.ram_limit_bytes {
            return (evicted_for_nvme, evicted_blocks);
        }
        if let Ok(blk) = MmapBlock::from_bytes(data, now_ms) {
            let blk_arc = Arc::new(blk);
            let mut order = self.ram_order.lock();
            if let Some((_, old)) = self.ram_map.remove(cache_key) {
                if old.mark_reclaimed() {
                    self.ram_bytes.fetch_sub(old.len, Ordering::Relaxed);
                    evicted_blocks.push(old);
                }
                order.retain(|k| k != cache_key);
            }
            while self.ram_bytes.load(Ordering::Relaxed) + sz > self.ram_limit_bytes {
                let Some(cand_key) = order.pop_front() else {
                    break;
                };
                if let Some((_, evicted)) = self.ram_map.remove(&cand_key) {
                    if !evicted.reclaimed.load(Ordering::Acquire) {
                        if let Some(ref dir) = self.nvme_dir {
                            if !self.nvme_paths.contains(&nvme_key_path(dir, &cand_key)) {
                                if let Some(raw) = evicted.slice(0, evicted.len, now_ms) {
                                    evicted_for_nvme.push((cand_key, raw));
                                }
                            }
                        }
                        if evicted.mark_reclaimed() {
                            self.ram_bytes.fetch_sub(evicted.len, Ordering::Relaxed);
                            evicted_blocks.push(evicted);
                        }
                    }
                }
            }
            // Increment ram_bytes BEFORE publishing to ram_map to prevent transient underflow on concurrent evict
            self.ram_bytes.fetch_add(sz, Ordering::Relaxed);
            self.ram_map.insert(cache_key.to_string(), blk_arc);
            order.push_back(cache_key.to_string());
        }
        (evicted_for_nvme, evicted_blocks)
    }

    pub fn insert_pack(&self, cache_key: String, data: Bytes) {
        if data.is_empty() {
            return;
        }
        let (evicted_for_nvme, evicted_blocks) = self.insert_ram_only(&cache_key, &data);

        // Perform MADV_DONTNEED / munmap & disk I/O strictly OUTSIDE `ram_order` mutex!
        for blk in evicted_blocks {
            blk.advise_dontneed();
        }
        if let Some(ref dir) = self.nvme_dir {
            for (k, raw) in evicted_for_nvme {
                self.spill_to_nvme(dir, &k, &raw);
            }
            self.spill_to_nvme(dir, &cache_key, &data);
        }
    }

    /// Async-safe variant that inserts into L1 RAM immediately and offloads L2 NVMe spill to `spawn_blocking`.
    pub async fn insert_pack_async(self: &Arc<Self>, cache_key: String, data: Bytes) {
        if data.is_empty() {
            return;
        }
        let (evicted_for_nvme, evicted_blocks) = self.insert_ram_only(&cache_key, &data);
        for blk in evicted_blocks {
            blk.advise_dontneed();
        }
        if self.nvme_dir.is_some() {
            let cache = self.clone();
            let _ = tokio::task::spawn_blocking(move || {
                if let Some(ref dir) = cache.nvme_dir {
                    for (k, raw) in evicted_for_nvme {
                        cache.spill_to_nvme(dir, &k, &raw);
                    }
                    cache.spill_to_nvme(dir, &cache_key, &data);
                }
            })
            .await;
        }
    }

    fn spill_to_nvme(&self, dir: &Path, cache_key: &str, data: &[u8]) {
        if self.nvme_limit_bytes == 0 || data.is_empty() {
            return;
        }
        let p = nvme_key_path(dir, cache_key);
        if self.nvme_paths.contains(&p) && p.exists() {
            return;
        }
        let key_bytes = cache_key.as_bytes();
        let Ok(key_len) = u32::try_from(key_bytes.len()) else {
            return;
        };
        let total_sz = 8u64
            .saturating_add(key_bytes.len() as u64)
            .saturating_add(data.len() as u64);
        if total_sz > self.nvme_limit_bytes {
            return;
        }

        let fname = p
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("blob.cache");
        let tmp = dir.join(format!("{}.tmp.{}", fname, Uuid::new_v4().simple()));
        let write_ok = (|| -> std::io::Result<()> {
            let mut f = OpenOptions::new()
                .create_new(true)
                .write(true)
                .mode(0o600)
                .open(&tmp)?;
            f.write_all(&NVME_CACHE_MAGIC.to_le_bytes())?;
            f.write_all(&key_len.to_le_bytes())?;
            f.write_all(key_bytes)?;
            f.write_all(data)?;
            f.sync_data()?;
            Ok(())
        })();

        if write_ok.is_ok() {
            let mut q = self.nvme_lru.lock();
            if self.nvme_paths.contains(&p) && p.exists() {
                let _ = std::fs::remove_file(&tmp);
                return;
            }
            if std::fs::rename(&tmp, &p).is_ok() {
                // Deduplicate any stale entry for `p` before pushing
                let mut old_dup_sz = 0u64;
                q.retain(|(ep, sz)| {
                    if *ep == p {
                        old_dup_sz = old_dup_sz.saturating_add(*sz);
                        false
                    } else {
                        true
                    }
                });
                if old_dup_sz > 0 {
                    let _ = self.nvme_bytes.fetch_update(
                        Ordering::Relaxed,
                        Ordering::Relaxed,
                        |cur| Some(cur.saturating_sub(old_dup_sz)),
                    );
                }
                self.nvme_paths.insert(p.clone());
                q.push_back((p, total_sz));
                let mut total = self.nvme_bytes.fetch_add(total_sz, Ordering::Relaxed) + total_sz;
                while total > self.nvme_limit_bytes {
                    if let Some((old_p, old_sz)) = q.pop_front() {
                        self.nvme_paths.remove(&old_p);
                        let _ = std::fs::remove_file(old_p);
                        let _ = self.nvme_bytes.fetch_update(
                            Ordering::Relaxed,
                            Ordering::Relaxed,
                            |cur| Some(cur.saturating_sub(old_sz)),
                        );
                        total = total.saturating_sub(old_sz);
                    } else {
                        break;
                    }
                }
            } else {
                let _ = std::fs::remove_file(&tmp);
            }
        } else {
            let _ = std::fs::remove_file(&tmp);
        }
    }

    /// Reclaim idle L1 RAM `.tar` blocks, idle `COLD_LARGE` slots, AND idle warm slabs so idle RSS returns to ~0.
    pub fn reclaim_idle(&self) -> usize {
        let now_ms = self.now_ms();
        let idle_ms = self.idle_reclaim_secs.saturating_mul(1000);
        let mut reclaimed_bytes = 0usize;

        // 1. Reclaim idle `.tar` pack blocks
        let mut stale_keys = Vec::new();
        for entry in self.ram_map.iter() {
            let last = entry.value().last_access_ms.load(Ordering::Relaxed);
            if now_ms.saturating_sub(last) >= idle_ms {
                stale_keys.push(entry.key().clone());
            }
        }
        let mut stale_blocks = Vec::with_capacity(stale_keys.len());
        for k in stale_keys {
            if let Some((_, blk)) = self.ram_map.remove(&k) {
                if blk.mark_reclaimed() {
                    self.ram_bytes.fetch_sub(blk.len, Ordering::Relaxed);
                    reclaimed_bytes += blk.len;
                    stale_blocks.push(blk);
                }
            }
        }
        if !stale_blocks.is_empty() {
            self.ram_order.lock().retain(|k| self.ram_map.contains_key(k));
            for blk in stale_blocks {
                blk.advise_dontneed();
            }
        }

        // 2. Reclaim idle completed `COLD_LARGE` slots (dropped slabs go to free list)
        let mut stale_large = Vec::new();
        for entry in self.large_slots.iter() {
            let slot = entry.value();
            if slot.state.load(Ordering::Acquire) != STATE_DOWNLOADING {
                let last = slot.last_access_ms.load(Ordering::Relaxed);
                if now_ms.saturating_sub(last) >= idle_ms {
                    stale_large.push(entry.key().clone());
                }
            }
        }
        if !stale_large.is_empty() {
            for k in stale_large {
                if let Some((_, slot)) = self.large_slots.remove(&k) {
                    slot.slab.skip_recycle.store(true, Ordering::Release);
                    self.large_bytes
                        .fetch_sub(slot.expected_len, Ordering::Relaxed);
                    reclaimed_bytes += slot.expected_len;
                }
            }
            self.large_order
                .lock()
                .retain(|k| self.large_slots.contains_key(k));
            self.large_consumed
                .lock()
                .retain(|k| self.large_slots.contains_key(k));
        }

        // 3. Unmap idle warm slabs in `ColdSlabPool` back to OS
        reclaimed_bytes += self.slab_pool.reclaim_idle();
        reclaimed_bytes
    }

    /// Trigger async background prefetch of an entire 64MiB `.tar` pack if not already cached/inflight,
    /// returning its shared `Notify` handle so concurrent cold readers can coalesce instead of firing
    /// redundant small Range GETs!
    pub fn spawn_or_join_pack_prefetch(
        self: &Arc<Self>,
        rt: &tokio::runtime::Handle,
        s3: Arc<S3Client>,
        vol_id: String,
        s3_pack_key: String,
    ) -> Option<Arc<Notify>> {
        if self.is_cached_in_ram(&s3_pack_key) {
            return None;
        }
        if let Some(existing) = self.inflight_prefetch.get(&s3_pack_key) {
            return Some(existing.value().clone());
        }
        let notify = Arc::new(Notify::new());
        match self.inflight_prefetch.entry(s3_pack_key.clone()) {
            dashmap::mapref::entry::Entry::Occupied(occ) => Some(occ.get().clone()),
            dashmap::mapref::entry::Entry::Vacant(vac) => {
                vac.insert(notify.clone());
                let cache = self.clone();
                let guard = InflightNotifyGuard {
                    map: self.inflight_prefetch.clone(),
                    key: s3_pack_key.clone(),
                    notify: notify.clone(),
                };
                rt.spawn(async move {
                    let _guard = guard;
                    match s3.get_object(&vol_id, &s3_pack_key).await {
                        Ok(data) => {
                            tracing::debug!(
                                vol_id,
                                key = %s3_pack_key,
                                bytes = data.len(),
                                "prefetched cold .tar pack into L1 RAM"
                            );
                            cache.insert_pack_async(s3_pack_key, data).await;
                        }
                        Err(e) => {
                            tracing::warn!(
                                vol_id,
                                key = %s3_pack_key,
                                error = %e,
                                "pack prefetch failed"
                            );
                        }
                    }
                });
                Some(notify)
            }
        }
    }

    pub fn maybe_spawn_pack_prefetch(
        self: &Arc<Self>,
        rt: &tokio::runtime::Handle,
        s3: Arc<S3Client>,
        vol_id: String,
        s3_pack_key: String,
    ) {
        let _ = self.spawn_or_join_pack_prefetch(rt, s3, vol_id, s3_pack_key);
    }

    /// Wait briefly on an in-flight pack/chunk download so concurrent workers coalesce onto 1 fetch.
    pub async fn wait_inflight(&self, cache_key: &str, timeout: Duration) {
        let Some(n) = self
            .inflight_prefetch
            .get(cache_key)
            .map(|e| e.value().clone())
        else {
            return;
        };
        let mut notified = std::pin::pin!(n.notified());
        notified.as_mut().enable();
        // Re-check BOTH RAM cache and whether the exact same inflight leader is still registered
        // (eliminates Notify::notify_waiters lost-wakeup hang on leader error/eviction!)
        let still_inflight = self
            .inflight_prefetch
            .get(cache_key)
            .map(|e| Arc::ptr_eq(e.value(), &n))
            .unwrap_or(false);
        if !still_inflight || self.is_cached_in_ram(cache_key) {
            return;
        }
        let _ = tokio::time::timeout(timeout, notified).await;
    }
}

fn nvme_key_path(dir: &Path, cache_key: &str) -> PathBuf {
    let digest = Sha256::digest(cache_key.as_bytes());
    dir.join(format!("blob_{}.cache", hex::encode(digest)))
}

fn verify_nvme_header(f: &std::fs::File, expected_key: &str) -> Option<u64> {
    let mut hdr = [0u8; 8];
    if read_all_at(f, &mut hdr, 0).ok()? != 8 {
        return None;
    }
    let magic = u32::from_le_bytes(hdr[0..4].try_into().ok()?);
    if magic != NVME_CACHE_MAGIC {
        return None;
    }
    let key_len = u32::from_le_bytes(hdr[4..8].try_into().ok()?) as usize;
    if key_len != expected_key.len() || key_len > 8192 {
        return None;
    }
    let mut key_buf = vec![0u8; key_len];
    if read_all_at(f, &mut key_buf, 8).ok()? != key_len {
        return None;
    }
    if key_buf != expected_key.as_bytes() {
        return None;
    }
    Some(8u64 + key_len as u64)
}

fn read_all_at(f: &std::fs::File, buf: &mut [u8], mut off: u64) -> std::io::Result<usize> {
    let mut total = 0usize;
    while total < buf.len() {
        match f.read_at(&mut buf[total..], off) {
            Ok(0) => break,
            Ok(n) => {
                total += n;
                off = off.saturating_add(n as u64);
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(total)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_nvme_cache_verified_header_and_restart_recovery() {
        let dir = std::env::temp_dir().join(format!("arcio_nvme_test_{}", Uuid::new_v4()));
        {
            let c = ColdCache::new(64 * 1024 * 1024, 30, Some(dir.clone()), 10 * 1024 * 1024);
            c.insert_pack(
                "vol-a/packs/p1.tar".into(),
                Bytes::from_static(b"hello_nvme_data"),
            );
            let (got, src) = c.get_slice("vol-a/packs/p1.tar", 6, 4).unwrap();
            assert_eq!(&got[..], b"nvme");
            assert_eq!(src, ColdReadSource::RamPack);
        }
        // Simulate restart: RAM empty, NVMe L2 rebuilt from disk and verified
        {
            let c2 = ColdCache::new(64 * 1024 * 1024, 30, Some(dir.clone()), 10 * 1024 * 1024);
            assert!(c2.nvme_used_bytes() > 0);
            let (got, src) = c2.get_slice("vol-a/packs/p1.tar", 6, 4).unwrap();
            assert_eq!(&got[..], b"nvme");
            assert_eq!(src, ColdReadSource::NvmeL2);
            // Wrong key must never match
            assert!(c2.get_slice("vol-b/packs/p1.tar", 0, 4).is_none());
            // evict_key must purge BOTH RAM and NVMe L2
            assert!(c2.is_cached_on_nvme("vol-a/packs/p1.tar"));
            c2.evict_key("vol-a/packs/p1.tar");
            assert!(!c2.is_cached_on_nvme("vol-a/packs/p1.tar"));
            assert_eq!(c2.nvme_used_bytes(), 0);
            assert!(c2.get_slice("vol-a/packs/p1.tar", 0, 4).is_none());
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_cold_cache_concurrent_insert_and_nvme_spill() {
        let dir = std::env::temp_dir().join(format!("arcio_nvme_conc_{}", Uuid::new_v4()));
        let cache = Arc::new(ColdCache::new(16 * 1024, 30, Some(dir.clone()), 512 * 1024));

        let mut handles = Vec::new();
        for t in 0..6u8 {
            let c = cache.clone();
            handles.push(std::thread::spawn(move || {
                for i in 0..15u8 {
                    let key = format!("vol-{}/packs/p_{}.tar", t, i);
                    let byte = t.wrapping_mul(17).wrapping_add(i);
                    let payload = Bytes::from(vec![byte; 4096]);
                    c.insert_pack(key.clone(), payload);
                    if let Some((slice, _)) = c.get_slice(&key, 100, 32) {
                        assert_eq!(slice.len(), 32);
                        assert!(slice.iter().all(|&b| b == byte));
                    }
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        assert!(cache.nvme_used_bytes() <= 512 * 1024);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_large_chunk_slot_progressive_wakeup_and_slab_recycle() {
        let origin = Instant::now();
        let pool = ColdSlabPool::new(origin, LARGE_COLD_CHUNK_BYTES as usize, 4, 5_000);
        let slab = pool.acquire().unwrap();
        let slot = Arc::new(LargeChunkSlot::new(
            slab,
            LARGE_COLD_CHUNK_BYTES as usize,
            0,
        ));

        let writer_slot = slot.clone();
        let writer = std::thread::spawn(move || {
            let mut sink = LargeSlotSink { slot: writer_slot };
            // Stream 1 MiB at a time and publish progressively
            for mb in 0..8usize {
                let off = mb * 1024 * 1024;
                let dst = unsafe { sink.slice_mut_from(off) };
                dst[..1024 * 1024].fill((mb as u8).wrapping_add(1));
                sink.publish(off + 1024 * 1024);
                std::thread::sleep(Duration::from_millis(5));
            }
            sink.slot.mark_complete(LARGE_COLD_CHUNK_BYTES as usize);
        });

        let mut buf = vec![0u8; 1024 * 1024];
        let mut consumed_triggered = 0;
        for mb in 0..8usize {
            let (n, just_consumed) = slot
                .read_into_blocking(mb * 1024 * 1024, &mut buf, 1, Duration::from_secs(5))
                .unwrap();
            assert_eq!(n, 1024 * 1024);
            assert!(buf.iter().all(|&b| b == (mb as u8).wrapping_add(1)));
            if just_consumed {
                consumed_triggered += 1;
            }
        }
        writer.join().unwrap();
        assert_eq!(
            consumed_triggered, 1,
            "chunk must be marked fully consumed exactly once after all 8 MiB are read"
        );

        // Dropping the slot must recycle its warm slab back into `pool` without munmap!
        drop(slot);
        assert_eq!(pool.warm_free_count(), 1);
        assert_eq!(
            pool.allocated_bytes.load(Ordering::Relaxed),
            LARGE_COLD_CHUNK_BYTES as usize
        );

        // Idle slab pool reclaimer with 0ms TTL unmaps all warm slabs back to OS (0 leaked bytes)
        let pool_zero_idle = ColdSlabPool::new(origin, LARGE_COLD_CHUNK_BYTES as usize, 4, 0);
        let s2 = pool_zero_idle.acquire().unwrap();
        drop(s2);
        assert_eq!(pool_zero_idle.warm_free_count(), 1);
        let freed = pool_zero_idle.reclaim_idle();
        assert_eq!(freed, LARGE_COLD_CHUNK_BYTES as usize);
        assert_eq!(pool_zero_idle.warm_free_count(), 0);
        assert_eq!(pool_zero_idle.allocated_bytes.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn test_large_chunk_slot_concurrent_mark_complete_never_returns_spurious_eof() {
        let origin = Instant::now();
        let pool = ColdSlabPool::new(origin, LARGE_COLD_CHUNK_BYTES as usize, 4, 5_000);
        for iter in 0..500usize {
            let slab = pool.acquire().unwrap();
            let slot = Arc::new(LargeChunkSlot::new(slab, 65536, 0));
            let w_slot = slot.clone();
            let pattern = ((iter & 0xFF) as u8).wrapping_add(1);
            let writer = std::thread::spawn(move || {
                unsafe {
                    std::slice::from_raw_parts_mut(w_slot.slab.ptr, 65536).fill(pattern);
                }
                w_slot.mark_complete(65536);
            });
            let mut dst = vec![0u8; 65536];
            let (n, _) = slot
                .read_into_blocking(0, &mut dst, 1, Duration::from_secs(5))
                .unwrap();
            writer.join().unwrap();
            assert_eq!(n, 65536, "iteration {} observed truncated/EOF read", iter);
            assert!(dst.iter().all(|&b| b == pattern));
        }
    }

    #[test]
    fn test_large_consumed_stale_entry_does_not_evict_active_reinserted_slot() {
        let cache = ColdCache::new(16 * 1024 * 1024, 30, None, 0);
        // Small RAM limit must NOT exceed ram_limit_bytes in large_limit_bytes
        assert!(cache.large_limit_bytes <= cache.ram_limit_bytes);

        let key: Arc<str> = Arc::from("arcio/volumes/v/large/l_1");
        let slab1 = cache.slab_pool.acquire().unwrap();
        let active_slot = Arc::new(LargeChunkSlot::new(slab1, LARGE_COLD_CHUNK_BYTES as usize, 0));
        // Insert an actively downloading (unconsumed) slot
        cache.insert_large_slot((key.clone(), 0), active_slot.clone());
        // Simulate a stale entry remaining in `large_consumed` from an earlier eviction of the same key
        cache.mark_large_chunk_consumed(&key, 0);
        // Trigger room reclamation — MUST NOT evict `active_slot` because its `marked_consumed` is false!
        cache.make_room_for_large_slot(cache.large_limit_bytes);
        assert!(
            cache.get_large_slot(&key, 0).is_some(),
            "stale large_consumed entry must not evict actively downloading re-inserted slot"
        );
    }
}
