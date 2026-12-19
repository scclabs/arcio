use crate::client::S3Client;
use anyhow::Result;
use arcio_common::set_path_mode;
use bytes::Bytes;
use dashmap::{DashMap, DashSet};
use parking_lot::Mutex;
use sha2::{Digest, Sha256};
use std::collections::VecDeque;
use std::fs::OpenOptions;
use std::io::Write;
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};
use tokio::sync::Notify;
use uuid::Uuid;

const NVME_CACHE_MAGIC: u32 = 0x41434832; // "ACH2"
const MAX_SEQ_DETECTOR_ENTRIES: usize = 4096;
pub const LARGE_COLD_CHUNK_BYTES: u64 = 8 * 1024 * 1024; // 8 MiB sliding-window cache chunk
pub const LARGE_PREFETCH_WINDOW_CHUNKS: u64 = 14; // 14 x 8 MiB = 112 MiB async lookahead per stream

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColdReadSource {
    RamPack,
    NvmeL2,
    S3,
}

/// Lock-free elastic mmap-backed buffer that returns physical pages to the OS via MADV_DONTNEED.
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

    fn reclaim(&self) -> bool {
        if !self.reclaimed.swap(true, Ordering::AcqRel) {
            unsafe {
                libc::madvise(self.ptr as *mut libc::c_void, self.cap, libc::MADV_DONTNEED);
            }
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

/// L1 Lock-Free Elastic RAM Pack/Chunk Cache (`DashMap` + `MADV_DONTNEED`) + Optional L2 Local NVMe Cache
pub struct ColdCache {
    origin: Instant,
    ram_limit_bytes: usize,
    idle_reclaim_secs: u64,
    ram_map: DashMap<String, Arc<MmapBlock>>,
    ram_order: Mutex<VecDeque<String>>,
    ram_bytes: AtomicUsize,
    inflight_prefetch: Arc<DashMap<String, Arc<Notify>>>,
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

        Self {
            origin: Instant::now(),
            ram_limit_bytes: ram_limit_bytes.max(4096),
            idle_reclaim_secs: idle_reclaim_secs.max(5),
            ram_map: DashMap::with_shard_amount(64),
            ram_order: Mutex::new(VecDeque::new()),
            ram_bytes: AtomicUsize::new(0),
            inflight_prefetch: Arc::new(DashMap::with_shard_amount(32)),
            nvme_dir,
            nvme_limit_bytes,
            nvme_bytes: AtomicU64::new(initial_nvme_bytes),
            nvme_lru: Mutex::new(initial_nvme_lru),
            nvme_paths: initial_nvme_paths,
            seq_detector: SequentialDetector::new(),
        }
    }

    #[inline]
    fn now_ms(&self) -> u64 {
        self.origin.elapsed().as_millis() as u64
    }

    pub fn ram_used_bytes(&self) -> usize {
        self.ram_bytes.load(Ordering::Relaxed)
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

    fn insert_ram_only(&self, cache_key: &str, data: &Bytes) -> Vec<(String, Bytes)> {
        let sz = data.len();
        let now_ms = self.now_ms();
        let mut evicted_for_nvme: Vec<(String, Bytes)> = Vec::new();
        if sz == 0 || sz > self.ram_limit_bytes {
            return evicted_for_nvme;
        }
        if let Ok(blk) = MmapBlock::from_bytes(data, now_ms) {
            let blk_arc = Arc::new(blk);
            let mut order = self.ram_order.lock();
            if let Some((_, old)) = self.ram_map.remove(cache_key) {
                if old.reclaim() {
                    self.ram_bytes.fetch_sub(old.len, Ordering::Relaxed);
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
                        if evicted.reclaim() {
                            self.ram_bytes.fetch_sub(evicted.len, Ordering::Relaxed);
                        }
                    }
                }
            }
            // Increment ram_bytes BEFORE publishing to ram_map to prevent transient underflow on concurrent evict
            self.ram_bytes.fetch_add(sz, Ordering::Relaxed);
            self.ram_map.insert(cache_key.to_string(), blk_arc);
            order.push_back(cache_key.to_string());
        }
        evicted_for_nvme
    }

    pub fn insert_pack(&self, cache_key: String, data: Bytes) {
        if data.is_empty() {
            return;
        }
        let evicted_for_nvme = self.insert_ram_only(&cache_key, &data);

        // Perform all disk I/O strictly OUTSIDE the RAM order mutex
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
        let evicted_for_nvme = self.insert_ram_only(&cache_key, &data);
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

    /// Reclaim idle L1 RAM mmap blocks via MADV_DONTNEED so idle RSS returns to ~0
    pub fn reclaim_idle(&self) -> usize {
        let now_ms = self.now_ms();
        let idle_ms = self.idle_reclaim_secs.saturating_mul(1000);
        let mut order = self.ram_order.lock();
        let mut reclaimed_bytes = 0usize;
        let mut stale_keys = Vec::new();
        for entry in self.ram_map.iter() {
            let last = entry.value().last_access_ms.load(Ordering::Relaxed);
            if now_ms.saturating_sub(last) >= idle_ms {
                stale_keys.push(entry.key().clone());
            }
        }
        for k in stale_keys {
            if let Some((_, blk)) = self.ram_map.remove(&k) {
                if blk.reclaim() {
                    self.ram_bytes.fetch_sub(blk.len, Ordering::Relaxed);
                    reclaimed_bytes += blk.len;
                }
            }
        }
        order.retain(|k| self.ram_map.contains_key(k));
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

    /// Single-flight fetch of one `8 MiB` chunk (`{s3_key}#c{chunk_idx}`) of a large cold S3 object.
    pub async fn get_or_fetch_large_chunk(
        self: &Arc<Self>,
        s3: &Arc<S3Client>,
        vol_id: &str,
        s3_key: &str,
        chunk_idx: u64,
        total_size: u64,
    ) -> Result<(String, ColdReadSource)> {
        let chunk_start = chunk_idx
            .checked_mul(LARGE_COLD_CHUNK_BYTES)
            .ok_or_else(|| anyhow::anyhow!("large chunk offset overflow"))?;
        let chunk_len = (total_size.saturating_sub(chunk_start)).min(LARGE_COLD_CHUNK_BYTES);
        let chunk_key = format!("{}#c{}", s3_key, chunk_idx);

        if self.is_cached_in_ram(&chunk_key) {
            return Ok((chunk_key, ColdReadSource::RamPack));
        }
        if self.is_cached_on_nvme(&chunk_key) {
            return Ok((chunk_key, ColdReadSource::NvmeL2));
        }

        // Coalesce concurrent readers hitting the exact same 8 MiB chunk
        loop {
            if self.is_cached_in_ram(&chunk_key) {
                return Ok((chunk_key, ColdReadSource::RamPack));
            }
            if self.is_cached_on_nvme(&chunk_key) {
                return Ok((chunk_key, ColdReadSource::NvmeL2));
            }
            let wait_existing = match self.inflight_prefetch.entry(chunk_key.clone()) {
                dashmap::mapref::entry::Entry::Occupied(occ) => Err(occ.get().clone()),
                dashmap::mapref::entry::Entry::Vacant(vac) => {
                    let n = Arc::new(Notify::new());
                    vac.insert(n.clone());
                    Ok(n)
                }
            };
            let leader_notify = match wait_existing {
                Ok(n) => n,
                Err(n) => {
                    let mut waiter = std::pin::pin!(n.notified());
                    waiter.as_mut().enable();
                    if self.is_cached_in_ram(&chunk_key) {
                        return Ok((chunk_key, ColdReadSource::RamPack));
                    }
                    if self.is_cached_on_nvme(&chunk_key) {
                        return Ok((chunk_key, ColdReadSource::NvmeL2));
                    }
                    let still_same_leader = self
                        .inflight_prefetch
                        .get(&chunk_key)
                        .map(|e| Arc::ptr_eq(e.value(), &n))
                        .unwrap_or(false);
                    if !still_same_leader {
                        continue;
                    }
                    let _ = tokio::time::timeout(Duration::from_secs(10), waiter).await;
                    continue;
                }
            };

            let _guard = InflightNotifyGuard {
                map: self.inflight_prefetch.clone(),
                key: chunk_key.clone(),
                notify: leader_notify,
            };
            let data = s3.get_range(vol_id, s3_key, chunk_start, chunk_len).await?;
            self.insert_pack_async(chunk_key.clone(), data).await;
            return Ok((chunk_key, ColdReadSource::S3));
        }
    }

    /// Spawn sliding-window async prefetch of upcoming `8 MiB` chunks (`start_chunk .. start_chunk + window`).
    #[allow(clippy::too_many_arguments)]
    pub fn spawn_large_window_prefetch(
        self: &Arc<Self>,
        rt: &tokio::runtime::Handle,
        s3: &Arc<S3Client>,
        vol_id: &str,
        s3_key: &str,
        start_chunk: u64,
        window_chunks: u64,
        total_size: u64,
    ) {
        let total_chunks = total_size.div_ceil(LARGE_COLD_CHUNK_BYTES);
        let end_chunk = start_chunk.saturating_add(window_chunks).min(total_chunks);
        for cidx in start_chunk..end_chunk {
            let Some(c_start) = cidx.checked_mul(LARGE_COLD_CHUNK_BYTES) else {
                break;
            };
            let chunk_key = format!("{}#c{}", s3_key, cidx);
            if self.is_cached_in_ram(&chunk_key)
                || self.is_cached_on_nvme(&chunk_key)
                || self.inflight_prefetch.contains_key(&chunk_key)
            {
                continue;
            }
            let notify = Arc::new(Notify::new());
            if let dashmap::mapref::entry::Entry::Vacant(vac) =
                self.inflight_prefetch.entry(chunk_key.clone())
            {
                vac.insert(notify.clone());
                let cache = self.clone();
                let s3_c = s3.clone();
                let vid = vol_id.to_string();
                let skey = s3_key.to_string();
                let c_len = (total_size.saturating_sub(c_start)).min(LARGE_COLD_CHUNK_BYTES);
                let guard = InflightNotifyGuard {
                    map: self.inflight_prefetch.clone(),
                    key: chunk_key.clone(),
                    notify,
                };
                rt.spawn(async move {
                    let _guard = guard;
                    if let Ok(data) = s3_c.get_range(&vid, &skey, c_start, c_len).await {
                        cache.insert_pack_async(chunk_key, data).await;
                    }
                });
            }
        }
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
}
