use crate::client::S3Client;
use anyhow::Result;
use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::Mutex;
use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use xxhash_rust::xxh3::xxh3_64;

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
        let cap = ((data.len().max(4096) + 4095) / 4096) * 4096;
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
        unsafe {
            std::ptr::copy_nonoverlapping(data.as_ptr(), ptr as *mut u8, data.len());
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
        let end = (off + len).min(self.len);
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

/// Sliding-window sequential detector per (vol_id, parent_ino)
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

    /// Record a cold small-file read in parent_ino; returns true if >= 3 hits within 10s
    pub fn record_hit(&self, vol_id: &str, parent_ino: u64) -> bool {
        let mut entry = self
            .windows
            .entry((vol_id.to_string(), parent_ino))
            .or_default();
        let now = Instant::now();
        let cutoff = now - Duration::from_secs(10);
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

/// L1 Elastic RAM Pack Cache (MADV_DONTNEED) + Optional L2 Host Local NVMe Immutable Cache
pub struct ColdCache {
    ram_limit_bytes: usize,
    idle_reclaim_secs: u64,
    ram: Mutex<RamLru>,
    ram_bytes: AtomicUsize,
    inflight_prefetch: DashMap<String, ()>,
    nvme_dir: Option<PathBuf>,
    nvme_limit_bytes: u64,
    nvme_bytes: AtomicU64,
    nvme_lru: Mutex<VecDeque<(String, u64)>>,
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
        if let Some(ref d) = nvme_dir {
            let _ = std::fs::create_dir_all(d);
        }
        Self {
            ram_limit_bytes: ram_limit_bytes.max(64 * 1024 * 1024),
            idle_reclaim_secs: idle_reclaim_secs.max(5),
            ram: Mutex::new(RamLru {
                map: HashMap::new(),
                order: VecDeque::new(),
            }),
            ram_bytes: AtomicUsize::new(0),
            inflight_prefetch: DashMap::new(),
            nvme_dir,
            nvme_limit_bytes,
            nvme_bytes: AtomicU64::new(0),
            nvme_lru: Mutex::new(VecDeque::new()),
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
        // 1. Check L1 RAM mmap pool
        {
            let mut g = self.ram.lock();
            if let Some(blk) = g.map.get_mut(cache_key) {
                if !blk.reclaimed {
                    blk.last_access = Instant::now();
                    if let Some(data) = blk.slice(off as usize, len as usize) {
                        return Some((data, ColdReadSource::RamPack));
                    }
                }
            }
        }

        // 2. Check optional L2 local NVMe immutable cache
        if let Some(ref dir) = self.nvme_dir {
            let p = nvme_key_path(dir, cache_key);
            if let Ok(f) = std::fs::File::open(&p) {
                use std::os::unix::fs::FileExt;
                let mut buf = vec![0u8; len as usize];
                if let Ok(n) = f.read_at(&mut buf, off) {
                    buf.truncate(n);
                    return Some((Bytes::from(buf), ColdReadSource::NvmeL2));
                }
            }
        }
        None
    }

    pub fn insert_pack(&self, cache_key: String, data: Bytes) {
        let sz = data.len();
        if let Ok(blk) = MmapBlock::from_bytes(&data) {
            let mut g = self.ram.lock();
            if let Some(old) = g.map.remove(&cache_key) {
                if !old.reclaimed {
                    self.ram_bytes.fetch_sub(old.len, Ordering::Relaxed);
                }
            }
            while self.ram_bytes.load(Ordering::Relaxed) + sz > self.ram_limit_bytes {
                if let Some(evict_key) = g.order.pop_front() {
                    if let Some(mut evicted) = g.map.remove(&evict_key) {
                        if !evicted.reclaimed {
                            self.ram_bytes.fetch_sub(evicted.len, Ordering::Relaxed);
                            if let Some(ref dir) = self.nvme_dir {
                                if let Some(raw) = evicted.slice(0, evicted.len) {
                                    self.spill_to_nvme(dir, &evict_key, &raw);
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
        // Also warm L2 NVMe asynchronously if enabled and space allows
        if let Some(ref dir) = self.nvme_dir {
            self.spill_to_nvme(dir, &cache_key, &data);
        }
    }

    fn spill_to_nvme(&self, dir: &Path, cache_key: &str, data: &[u8]) {
        let p = nvme_key_path(dir, cache_key);
        if p.exists() {
            return;
        }
        let sz = data.len() as u64;
        let tmp = p.with_extension("tmp");
        if std::fs::write(&tmp, data).is_ok() && std::fs::rename(&tmp, &p).is_ok() {
            let mut q = self.nvme_lru.lock();
            q.push_back((cache_key.to_string(), sz));
            let cur = self.nvme_bytes.fetch_add(sz, Ordering::Relaxed) + sz;
            let mut total = cur;
            while total > self.nvme_limit_bytes {
                if let Some((old_k, old_sz)) = q.pop_front() {
                    let _ = std::fs::remove_file(nvme_key_path(dir, &old_k));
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
        rt.spawn(async move {
            match s3.get_object(&vol_id, &s3_pack_key).await {
                Ok(data) => {
                    tracing::debug!(vol_id, key = %s3_pack_key, bytes = data.len(), "prefetched cold .tar pack into L1 RAM");
                    cache.insert_pack(s3_pack_key.clone(), data);
                }
                Err(e) => {
                    tracing::warn!(vol_id, key = %s3_pack_key, error = %e, "pack prefetch failed");
                }
            }
            cache.inflight_prefetch.remove(&s3_pack_key);
        });
    }
}

fn nvme_key_path(dir: &Path, cache_key: &str) -> PathBuf {
    let h = xxh3_64(cache_key.as_bytes());
    dir.join(format!("blob_{:016x}.cache", h))
}
