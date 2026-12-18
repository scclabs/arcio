use crate::client::S3Client;
use anyhow::Result;
use arcio_common::set_path_mode;
use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::Mutex;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, VecDeque};
use std::fs::OpenOptions;
use std::io::Write;
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};
use uuid::Uuid;

const NVME_CACHE_MAGIC: u32 = 0x41434832; // "ACH2"
const MAX_SEQ_DETECTOR_ENTRIES: usize = 4096;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColdReadSource {
    RamPack,
    NvmeL2,
    S3,
}

/// Elastic mmap-backed buffer that returns physical pages to the OS via MADV_DONTNEED
struct MmapBlock {
    ptr: *mut u8,
    cap: usize,
    len: usize,
    last_access: Instant,
    reclaimed: bool,
}

unsafe impl Send for MmapBlock {}
unsafe impl Sync for MmapBlock {}

impl MmapBlock {
    fn from_bytes(data: &[u8]) -> Result<Self> {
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
            last_access: Instant::now(),
            reclaimed: false,
        })
    }

    fn slice(&self, off: usize, len: usize) -> Option<Bytes> {
        if self.reclaimed || off >= self.len {
            return None;
        }
        let end = off.saturating_add(len).min(self.len);
        let slice = unsafe { std::slice::from_raw_parts(self.ptr.add(off), end - off) };
        Some(Bytes::copy_from_slice(slice))
    }

    fn reclaim(&mut self) {
        if !self.reclaimed {
            unsafe {
                libc::madvise(self.ptr as *mut libc::c_void, self.cap, libc::MADV_DONTNEED);
            }
            self.reclaimed = true;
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

/// Sliding-window sequential detector per (vol_id, parent_ino) with bounded memory
pub struct SequentialDetector {
    windows: DashMap<(String, u64), VecDeque<Instant>>,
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

    /// Record a cold small-file read in parent_ino; returns true if >= 3 hits within 10s
    pub fn record_hit(&self, vol_id: &str, parent_ino: u64) -> bool {
        let now = Instant::now();
        let cutoff = now - Duration::from_secs(10);
        if self.windows.len() > MAX_SEQ_DETECTOR_ENTRIES {
            self.windows
                .retain(|_, q| q.back().map(|&t| t >= cutoff).unwrap_or(false));
        }
        let mut entry = self
            .windows
            .entry((vol_id.to_string(), parent_ino))
            .or_default();
        while let Some(&front) = entry.front() {
            if front < cutoff {
                entry.pop_front();
            } else {
                break;
            }
        }
        entry.push_back(now);
        entry.len() >= 3
    }
}

/// RAII guard to guarantee `inflight_prefetch` entry is removed even if task panics/aborts.
struct InflightGuard {
    map: Arc<DashMap<String, ()>>,
    key: String,
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.map.remove(&self.key);
    }
}

/// L1 Elastic RAM Pack Cache (MADV_DONTNEED) + Optional L2 Host Local NVMe Immutable Cache
pub struct ColdCache {
    ram_limit_bytes: usize,
    idle_reclaim_secs: u64,
    ram: Mutex<RamLru>,
    ram_bytes: AtomicUsize,
    inflight_prefetch: Arc<DashMap<String, ()>>,
    nvme_dir: Option<PathBuf>,
    nvme_limit_bytes: u64,
    nvme_bytes: AtomicU64,
    nvme_lru: Mutex<VecDeque<(PathBuf, u64)>>,
    pub seq_detector: SequentialDetector,
}

struct RamLru {
    map: HashMap<String, MmapBlock>,
    order: VecDeque<String>,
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

        if let Some(ref d) = nvme_dir {
            let _ = std::fs::create_dir_all(d);
            let _ = set_path_mode(d, 0o700);
            // Rebuild NVMe LRU across daemon restarts and purge orphan temp files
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
                initial_nvme_lru.push_back((p, sz));
                initial_nvme_bytes = initial_nvme_bytes.saturating_add(sz);
            }
            while initial_nvme_bytes > nvme_limit_bytes {
                if let Some((old_p, old_sz)) = initial_nvme_lru.pop_front() {
                    let _ = std::fs::remove_file(old_p);
                    initial_nvme_bytes = initial_nvme_bytes.saturating_sub(old_sz);
                } else {
                    break;
                }
            }
        }

        Self {
            ram_limit_bytes: ram_limit_bytes.max(64 * 1024 * 1024),
            idle_reclaim_secs: idle_reclaim_secs.max(5),
            ram: Mutex::new(RamLru {
                map: HashMap::new(),
                order: VecDeque::new(),
            }),
            ram_bytes: AtomicUsize::new(0),
            inflight_prefetch: Arc::new(DashMap::new()),
            nvme_dir,
            nvme_limit_bytes,
            nvme_bytes: AtomicU64::new(initial_nvme_bytes),
            nvme_lru: Mutex::new(initial_nvme_lru),
            seq_detector: SequentialDetector::new(),
        }
    }

    pub fn ram_used_bytes(&self) -> usize {
        self.ram_bytes.load(Ordering::Relaxed)
    }

    pub fn nvme_used_bytes(&self) -> u64 {
        self.nvme_bytes.load(Ordering::Relaxed)
    }

    pub fn is_cached_in_ram(&self, key: &str) -> bool {
        let g = self.ram.lock();
        g.map.get(key).map(|b| !b.reclaimed).unwrap_or(false)
    }

    pub fn get_slice(&self, cache_key: &str, off: u64, len: u64) -> Option<(Bytes, ColdReadSource)> {
        if len == 0 {
            return Some((Bytes::new(), ColdReadSource::RamPack));
        }
        // 1. Check L1 RAM mmap pool (true LRU touch)
        {
            let mut g = self.ram.lock();
            let hit = g.map.get_mut(cache_key).and_then(|blk| {
                if blk.reclaimed {
                    return None;
                }
                blk.last_access = Instant::now();
                blk.slice(off as usize, len as usize)
            });
            if let Some(data) = hit {
                if let Some(pos) = g.order.iter().position(|k| k == cache_key) {
                    g.order.remove(pos);
                    g.order.push_back(cache_key.to_string());
                }
                return Some((data, ColdReadSource::RamPack));
            }
        }

        // 2. Check optional L2 local NVMe immutable cache (SHA-256 filename + verified key header)
        if let Some(ref dir) = self.nvme_dir {
            let p = nvme_key_path(dir, cache_key);
            if let Ok(f) = std::fs::File::open(&p) {
                if let Some(payload_start) = verify_nvme_header(&f, cache_key) {
                    let read_off = payload_start.checked_add(off)?;
                    let mut buf = vec![0u8; len as usize];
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

    pub fn insert_pack(&self, cache_key: String, data: Bytes) {
        let sz = data.len();
        let mut evicted_for_nvme: Vec<(String, Bytes)> = Vec::new();

        // Only cache in L1 RAM if single entry fits within ram_limit_bytes
        if sz <= self.ram_limit_bytes {
            if let Ok(blk) = MmapBlock::from_bytes(&data) {
                let mut g = self.ram.lock();
                if let Some(old) = g.map.remove(&cache_key) {
                    if !old.reclaimed {
                        self.ram_bytes.fetch_sub(old.len, Ordering::Relaxed);
                    }
                    g.order.retain(|k| k != &cache_key);
                }
                while self.ram_bytes.load(Ordering::Relaxed) + sz > self.ram_limit_bytes {
                    if let Some(evict_key) = g.order.pop_front() {
                        if let Some(mut evicted) = g.map.remove(&evict_key) {
                            if !evicted.reclaimed {
                                self.ram_bytes.fetch_sub(evicted.len, Ordering::Relaxed);
                                if self.nvme_dir.is_some() {
                                    if let Some(raw) = evicted.slice(0, evicted.len) {
                                        evicted_for_nvme.push((evict_key, raw));
                                    }
                                }
                                evicted.reclaim();
                            }
                        }
                    } else {
                        break;
                    }
                }
                g.map.insert(cache_key.clone(), blk);
                g.order.push_back(cache_key.clone());
                self.ram_bytes.fetch_add(sz, Ordering::Relaxed);
            }
        }

        // Perform all disk I/O strictly OUTSIDE the global L1 RAM mutex
        if let Some(ref dir) = self.nvme_dir {
            for (k, raw) in evicted_for_nvme {
                self.spill_to_nvme(dir, &k, &raw);
            }
            self.spill_to_nvme(dir, &cache_key, &data);
        }
    }

    fn spill_to_nvme(&self, dir: &Path, cache_key: &str, data: &[u8]) {
        if self.nvme_limit_bytes == 0 {
            return;
        }
        let p = nvme_key_path(dir, cache_key);
        if p.exists() {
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

        if write_ok.is_ok() && std::fs::rename(&tmp, &p).is_ok() {
            let mut q = self.nvme_lru.lock();
            q.push_back((p, total_sz));
            let mut total = self.nvme_bytes.fetch_add(total_sz, Ordering::Relaxed) + total_sz;
            while total > self.nvme_limit_bytes {
                if let Some((old_p, old_sz)) = q.pop_front() {
                    let _ = std::fs::remove_file(old_p);
                    self.nvme_bytes.fetch_sub(old_sz, Ordering::Relaxed);
                    total = total.saturating_sub(old_sz);
                } else {
                    break;
                }
            }
        } else {
            let _ = std::fs::remove_file(&tmp);
        }
    }

    /// Reclaim idle L1 RAM mmap blocks via MADV_DONTNEED so idle RSS returns to ~0
    pub fn reclaim_idle(&self) -> usize {
        let mut g = self.ram.lock();
        let cutoff = Instant::now() - Duration::from_secs(self.idle_reclaim_secs);
        let mut reclaimed_bytes = 0usize;
        let keys: Vec<String> = g.map.keys().cloned().collect();
        for k in keys {
            if let Some(blk) = g.map.get_mut(&k) {
                if !blk.reclaimed && blk.last_access < cutoff {
                    let len = blk.len;
                    blk.reclaim();
                    self.ram_bytes.fetch_sub(len, Ordering::Relaxed);
                    reclaimed_bytes += len;
                }
            }
        }
        let RamLru { map, order } = &mut *g;
        map.retain(|_, b| !b.reclaimed);
        order.retain(|k| map.contains_key(k));
        reclaimed_bytes
    }

    /// Trigger async background prefetch of an entire 64MiB .tar pack if not already cached/inflight
    pub fn maybe_spawn_pack_prefetch(
        self: &Arc<Self>,
        rt: &tokio::runtime::Handle,
        s3: Arc<S3Client>,
        vol_id: String,
        s3_pack_key: String,
    ) {
        if self.is_cached_in_ram(&s3_pack_key) {
            return;
        }
        if self.inflight_prefetch.insert(s3_pack_key.clone(), ()).is_some() {
            return;
        }
        let cache = self.clone();
        let guard = InflightGuard {
            map: self.inflight_prefetch.clone(),
            key: s3_pack_key.clone(),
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
                    cache.insert_pack(s3_pack_key, data);
                }
                Err(e) => {
                    tracing::warn!(vol_id, key = %s3_pack_key, error = %e, "pack prefetch failed");
                }
            }
        });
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
            c.insert_pack("vol-a/packs/p1.tar".into(), Bytes::from_static(b"hello_nvme_data"));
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
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_cold_cache_concurrent_insert_and_nvme_spill() {
        let dir = std::env::temp_dir().join(format!("arcio_nvme_conc_{}", Uuid::new_v4()));
        // Tight RAM limit forces frequent L1 eviction & concurrent NVMe L2 spills outside RAM mutex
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
        // Verify NVMe bound is enforced
        assert!(cache.nvme_used_bytes() <= 512 * 1024);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
