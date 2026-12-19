//! Reactive bounded sliding-window directory small-file prefetcher (`HotDirPrefetcher`) with
//! ctime-validated bounded L1 direct-serve buffer.
//!
//! Why: When an AI DataLoader on Node B reads hot small files (`<= 128 KiB`) written on Node A,
//! 16 user threads are latency-bound by sequential cross-node GPFS distributed token revocations AND
//! per-file `open + F_OFD_SETLK + pread + close` RPCs.
//!
//! Design:
//! 1. **Zero-`fstatat` `getdents64` Scan (`< 0.3 ms`)**: Collects & sorts `DT_REG` names directly from
//!    `getdents64` without blocking on thousands of serial `fstatat` RPCs.
//! 2. **Bounded Sliding-Window Lookahead**: Prefetch cursor `next_idx` starts at `16` (ahead of initial
//!    user threads) and never runs past `(user_hits * 3 + 96).min(names.len())`.
//! 3. **Direct-Serve L1 Hot Small-File Buffer (`<= 32 MiB`, `5s` TTL, ctime-validated)**:
//!    - Hot regular files (`0 < size <= 128 KiB`): `pread`s payload into a compact `Arc<[u8]>` entry
//!      keyed by `(dev, ino)` with authoritative `ctime_ns`.
//!    - On `HotLazyRead` `op_read`, if `InodeEntry::last_stat_ctime_ns` matches `entry.ctime_ns` and
//!      the inode has no dirty `writebuf`, `ArcFs` serves directly from RAM with **0 GPFS `open`/
//!      `F_OFD_SETLK`/`pread`/`close` syscalls** and immediately evicts the entry once fully read.
//!    - All entries expire automatically after 5s so idle RSS returns to baseline (`~12 MiB`).

use crate::abi::AlignedOutBuf;
use crate::inode::{stat_ctime_key, DirStream};
use crate::sys;
use dashmap::DashMap;
use parking_lot::{Condvar, Mutex};
use std::ffi::CString;
use std::os::unix::io::{AsRawFd, OwnedFd};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

const MAX_SMALL_PREFETCH_BYTES: usize = 128 * 1024;
const MAX_HOT_CACHE_BYTES: usize = 32 * 1024 * 1024;
const HOT_CACHE_TTL_MS: u64 = 5_000;
const MAX_DIR_PREFETCH_FILES: usize = 4096;
const PREFETCH_TRIGGER_HITS: usize = 4;
const PREFETCH_COOLDOWN_MS: u64 = 20_000;
const PREFETCH_WINDOW_MS: u64 = 10_000;
const PREFETCH_LANES: usize = 16;
const MAX_TRACKED_DIRS: usize = 4096;

struct PrefetchedHotFile {
    ctime_ns: u64,
    size: u64,
    inserted_ms: u64,
    data: Arc<[u8]>,
}

struct DirPrefetchBatch {
    dir_opath: Arc<OwnedFd>,
    names: Vec<CString>,
    next_idx: AtomicUsize,
    user_hits: Arc<AtomicUsize>,
    last_hit_ms: Arc<AtomicU64>,
    done: AtomicBool,
}

impl DirPrefetchBatch {
    #[inline]
    fn allowed_limit(&self) -> usize {
        let h = self.user_hits.load(Ordering::Relaxed);
        (h.saturating_mul(3).saturating_add(96)).min(self.names.len())
    }
}

struct GlobalPrefetchPool {
    origin: std::time::Instant,
    active_batches: Mutex<Vec<Arc<DirPrefetchBatch>>>,
    cv: Condvar,
    hot_cache: DashMap<(u64, u64), PrefetchedHotFile>,
    hot_cache_bytes: AtomicUsize,
}

static PREFETCH_POOL: OnceLock<Arc<GlobalPrefetchPool>> = OnceLock::new();

impl GlobalPrefetchPool {
    fn get() -> &'static Arc<GlobalPrefetchPool> {
        PREFETCH_POOL.get_or_init(|| {
            let pool = Arc::new(Self {
                origin: std::time::Instant::now(),
                active_batches: Mutex::new(Vec::with_capacity(16)),
                cv: Condvar::new(),
                hot_cache: DashMap::with_shard_amount(32),
                hot_cache_bytes: AtomicUsize::new(0),
            });
            for idx in 0..PREFETCH_LANES {
                let p = pool.clone();
                let _ = std::thread::Builder::new()
                    .name(format!("arcio-pf-{}", idx))
                    .stack_size(384 * 1024)
                    .spawn(move || p.worker_loop());
            }
            let p_reap = pool.clone();
            let _ = std::thread::Builder::new()
                .name("arcio-pf-reap".into())
                .stack_size(256 * 1024)
                .spawn(move || p_reap.reaper_loop());
            pool
        })
    }

    #[inline]
    fn now_ms(&self) -> u64 {
        self.origin.elapsed().as_millis() as u64
    }

    fn sub_cache_bytes(&self, bytes: usize) {
        let mut cur = self.hot_cache_bytes.load(Ordering::Relaxed);
        loop {
            let next = cur.saturating_sub(bytes);
            match self.hot_cache_bytes.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(v) => cur = v,
            }
        }
    }

    fn insert_hot_cached(&self, dev: u64, ino: u64, ctime_ns: u64, payload: &[u8]) {
        if ctime_ns == 0 || payload.is_empty() || payload.len() > MAX_SMALL_PREFETCH_BYTES {
            return;
        }
        let sz = payload.len();
        // Atomically reserve budget BEFORE inserting into DashMap so concurrent removals never
        // clamp `sub_cache_bytes` at 0 and drift `hot_cache_bytes` upward forever!
        let mut cur = self.hot_cache_bytes.load(Ordering::Acquire);
        loop {
            if cur.saturating_add(sz) > MAX_HOT_CACHE_BYTES {
                return;
            }
            match self.hot_cache_bytes.compare_exchange_weak(
                cur,
                cur + sz,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(v) => cur = v,
            }
        }
        let now_ms = self.now_ms();
        let arc_data: Arc<[u8]> = Arc::from(payload);
        let prev = self.hot_cache.insert(
            (dev, ino),
            PrefetchedHotFile {
                ctime_ns,
                size: sz as u64,
                inserted_ms: now_ms,
                data: arc_data,
            },
        );
        if let Some(old) = prev {
            self.sub_cache_bytes(old.data.len());
        }
    }

    fn try_copy_hot_cached(
        &self,
        dev: u64,
        ino: u64,
        expected_ctime_ns: u64,
        offset: u64,
        want_len: usize,
        out_buf: &mut AlignedOutBuf,
    ) -> Option<usize> {
        if expected_ctime_ns == 0 || self.hot_cache_bytes.load(Ordering::Relaxed) == 0 {
            return None;
        }
        let now_ms = self.now_ms();
        let (copied, should_remove) = {
            let entry = self.hot_cache.get(&(dev, ino))?;
            if entry.ctime_ns != expected_ctime_ns
                || now_ms.saturating_sub(entry.inserted_ms) > HOT_CACHE_TTL_MS
            {
                (None, true)
            } else {
                let off = usize::try_from(offset).ok()?;
                if off >= entry.data.len() {
                    (Some(0), true)
                } else {
                    let end = off.saturating_add(want_len).min(entry.data.len());
                    out_buf.extend_from_slice(&entry.data[off..end]);
                    let n = end - off;
                    // One-shot consume: remove immediately once tail of small file is read!
                    let fully_consumed = (end as u64) >= entry.size;
                    (Some(n), fully_consumed)
                }
            }
        };
        if should_remove {
            if let Some((_, removed)) = self.hot_cache.remove(&(dev, ino)) {
                self.sub_cache_bytes(removed.data.len());
            }
        }
        copied
    }

    fn invalidate_hot_cached(&self, dev: u64, ino: u64) {
        if self.hot_cache_bytes.load(Ordering::Relaxed) == 0 {
            return;
        }
        if let Some((_, removed)) = self.hot_cache.remove(&(dev, ino)) {
            self.sub_cache_bytes(removed.data.len());
        }
    }

    fn reaper_loop(&self) {
        loop {
            std::thread::sleep(std::time::Duration::from_secs(3));
            if self.hot_cache_bytes.load(Ordering::Relaxed) == 0 {
                continue;
            }
            let now_ms = self.now_ms();
            let mut stale_keys = Vec::new();
            for item in self.hot_cache.iter() {
                if now_ms.saturating_sub(item.value().inserted_ms) > HOT_CACHE_TTL_MS {
                    stale_keys.push(*item.key());
                }
            }
            for k in stale_keys {
                if let Some((_, removed)) = self.hot_cache.remove(&k) {
                    self.sub_cache_bytes(removed.data.len());
                }
            }
        }
    }

    fn prune_locked(batches: &mut Vec<Arc<DirPrefetchBatch>>, now_ms: u64) {
        batches.retain(|b| {
            if b.done.load(Ordering::Acquire) {
                return false;
            }
            let last = b.last_hit_ms.load(Ordering::Acquire);
            if now_ms.saturating_sub(last) > PREFETCH_WINDOW_MS {
                b.done.store(true, Ordering::Release);
                return false;
            }
            true
        });
    }

    fn register_batch(&self, batch: Arc<DirPrefetchBatch>) -> bool {
        let now_ms = self.now_ms();
        batch.last_hit_ms.store(now_ms, Ordering::Release);
        let mut g = self.active_batches.lock();
        Self::prune_locked(&mut g, now_ms);
        if g.len() >= 32 {
            // Evict the stalest batch so partially-read directories never permanently exhaust slots or leak FDs
            if let Some((stale_idx, _)) = g
                .iter()
                .enumerate()
                .min_by_key(|(_, b)| b.last_hit_ms.load(Ordering::Acquire))
            {
                let old = g.swap_remove(stale_idx);
                old.done.store(true, Ordering::Release);
            }
        }
        g.push(batch);
        self.cv.notify_all();
        true
    }

    fn nudge(&self) {
        let _g = self.active_batches.lock();
        self.cv.notify_all();
    }

    fn claim_locked(
        batches: &mut Vec<Arc<DirPrefetchBatch>>,
        now_ms: u64,
    ) -> Option<(Arc<OwnedFd>, CString)> {
        Self::prune_locked(batches, now_ms);
        for b in batches.iter() {
            let total = b.names.len();
            let limit = b.allowed_limit();
            loop {
                let cur = b.next_idx.load(Ordering::Relaxed);
                if cur >= total {
                    b.done.store(true, Ordering::Release);
                    break;
                }
                if cur >= limit {
                    break;
                }
                if b.next_idx
                    .compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Relaxed)
                    .is_ok()
                {
                    if cur + 1 >= total {
                        b.done.store(true, Ordering::Release);
                    }
                    return Some((b.dir_opath.clone(), b.names[cur].clone()));
                }
            }
        }
        None
    }

    fn worker_loop(&self) {
        let mut scratch = vec![0u8; MAX_SMALL_PREFETCH_BYTES];
        loop {
            let item = {
                let mut g = self.active_batches.lock();
                loop {
                    let now_ms = self.now_ms();
                    if let Some(it) = Self::claim_locked(&mut g, now_ms) {
                        break it;
                    }
                    if g.is_empty() {
                        self.cv.wait(&mut g);
                    } else {
                        let _ = self
                            .cv
                            .wait_for(&mut g, std::time::Duration::from_millis(2000));
                    }
                }
            };

            let (dir_opath, cname) = item;
            let Ok(fd) = sys::openat2_no_symlinks_owned(
                dir_opath.as_raw_fd(),
                &cname,
                (libc::O_RDONLY | libc::O_NONBLOCK | libc::O_CLOEXEC) as u64,
                0,
            ) else {
                continue;
            };
            let raw_fd = fd.as_raw_fd();
            let Ok(st) = sys::fstat_empty_path(raw_fd) else {
                continue;
            };
            if (st.st_mode & libc::S_IFMT) != libc::S_IFREG {
                continue;
            }
            let sz = sys::stat_size(&st);
            if sz == 0 {
                // Warm GPFS inode + `user.arc.tier` xattr token on cold S3 stubs!
                let _ = sys::getxattr_fd(raw_fd, c"user.arc.tier");
            } else if sz > 0 && (sz as usize) <= MAX_SMALL_PREFETCH_BYTES {
                let want = sz as usize;
                let mut off = 0usize;
                while off < want {
                    let n = unsafe {
                        libc::pread(
                            raw_fd,
                            scratch[off..want].as_mut_ptr() as *mut libc::c_void,
                            want - off,
                            off as libc::off_t,
                        )
                    };
                    if n < 0 {
                        if sys::last_errno() == libc::EINTR {
                            continue;
                        }
                        break;
                    }
                    if n == 0 {
                        break;
                    }
                    off += n as usize;
                }
                if off == want {
                    // Re-stat after pread to verify the file did NOT change mid-read (eliminates TOCTOU torn cache!)
                    if let Ok(st2) = sys::fstat_empty_path(raw_fd) {
                        let ctime = stat_ctime_key(&st);
                        if stat_ctime_key(&st2) == ctime && sys::stat_size(&st2) == sz {
                            let dev = sys::stat_dev(&st);
                            let ino = sys::stat_ino(&st);
                            self.insert_hot_cached(dev, ino, ctime, &scratch[..want]);
                        }
                    }
                }
            }
        }
    }
}

struct DirHitState {
    window_start_ms: AtomicU64,
    hits: Arc<AtomicUsize>,
    last_hit_ms: Arc<AtomicU64>,
    last_prefetched_ms: AtomicU64,
    active_batch: Mutex<Option<Arc<DirPrefetchBatch>>>,
}

pub struct HotDirPrefetcher {
    enabled: bool,
    origin: std::time::Instant,
    dirs: Arc<DashMap<(u64, u64), DirHitState>>,
}

impl Default for HotDirPrefetcher {
    fn default() -> Self {
        Self::new()
    }
}

impl HotDirPrefetcher {
    pub fn new() -> Self {
        let enabled = std::env::var("ARCIO_DIR_PREFETCH")
            .map(|v| v.eq_ignore_ascii_case("true") || v == "1")
            .unwrap_or(false);
        Self {
            enabled,
            origin: std::time::Instant::now(),
            dirs: Arc::new(DashMap::new()),
        }
    }

    #[inline]
    pub fn try_copy_hot_cached(
        &self,
        dev: u64,
        ino: u64,
        expected_ctime_ns: u64,
        offset: u64,
        want_len: usize,
        out_buf: &mut AlignedOutBuf,
    ) -> Option<usize> {
        if !self.enabled {
            return None;
        }
        let pool = PREFETCH_POOL.get()?;
        pool.try_copy_hot_cached(dev, ino, expected_ctime_ns, offset, want_len, out_buf)
    }

    #[inline]
    pub fn invalidate_hot_cached(&self, dev: u64, ino: u64) {
        if !self.enabled {
            return;
        }
        if let Some(pool) = PREFETCH_POOL.get() {
            if pool.hot_cache_bytes.load(Ordering::Relaxed) > 0 {
                pool.invalidate_hot_cached(dev, ino);
            }
        }
    }

    #[inline]
    pub fn record_small_hot_read(
        &self,
        parent_dev: u64,
        parent_ino: u64,
        parent_opath: &Arc<OwnedFd>,
    ) {
        if !self.enabled {
            return;
        }
        let now_ms = self.origin.elapsed().as_millis() as u64;
        if self.dirs.len() > MAX_TRACKED_DIRS {
            self.dirs.clear();
        }

        let (should_spawn, hits_arc, last_hit_arc, should_nudge) = {
            let entry = self
                .dirs
                .entry((parent_dev, parent_ino))
                .or_insert_with(|| DirHitState {
                    window_start_ms: AtomicU64::new(now_ms),
                    hits: Arc::new(AtomicUsize::new(0)),
                    last_hit_ms: Arc::new(AtomicU64::new(0)),
                    last_prefetched_ms: AtomicU64::new(0),
                    active_batch: Mutex::new(None),
                });

            let win_ms = entry.window_start_ms.load(Ordering::Relaxed);
            let active_unfinished = entry
                .active_batch
                .lock()
                .as_ref()
                .map(|b| !b.done.load(Ordering::Acquire))
                .unwrap_or(false);

            if !active_unfinished && now_ms.saturating_sub(win_ms) > PREFETCH_WINDOW_MS {
                entry.window_start_ms.store(now_ms, Ordering::Relaxed);
                entry.hits.store(1, Ordering::Relaxed);
                (false, entry.hits.clone(), entry.last_hit_ms.clone(), false)
            } else {
                let h = entry.hits.fetch_add(1, Ordering::Relaxed) + 1;
                if active_unfinished {
                    entry
                        .last_hit_ms
                        .store(GlobalPrefetchPool::get().now_ms(), Ordering::Release);
                }
                let nudge = active_unfinished && (h & 7) == 0;
                let spawn = if h >= PREFETCH_TRIGGER_HITS && !active_unfinished {
                    let prev_ms = entry.last_prefetched_ms.load(Ordering::Acquire);
                    if prev_ms == 0 || now_ms.saturating_sub(prev_ms) > PREFETCH_COOLDOWN_MS {
                        entry
                            .last_prefetched_ms
                            .compare_exchange(
                                prev_ms,
                                now_ms.max(1),
                                Ordering::AcqRel,
                                Ordering::Acquire,
                            )
                            .is_ok()
                    } else {
                        false
                    }
                } else {
                    false
                };
                (spawn, entry.hits.clone(), entry.last_hit_ms.clone(), nudge)
            }
        };

        if should_nudge {
            GlobalPrefetchPool::get().nudge();
        }

        if should_spawn {
            let dir_fd = parent_opath.clone();
            let key = (parent_dev, parent_ino);
            let dirs_c = self.dirs.clone();
            let _ = std::thread::Builder::new()
                .name("arcio-pf-scan".into())
                .stack_size(256 * 1024)
                .spawn(move || {
                    if let Some(batch) = build_dir_batch(dir_fd, hits_arc, last_hit_arc) {
                        if GlobalPrefetchPool::get().register_batch(batch.clone()) {
                            if let Some(ent) = dirs_c.get(&key) {
                                *ent.active_batch.lock() = Some(batch);
                            }
                        }
                    }
                });
        }
    }
}

fn build_dir_batch(
    dir_opath: Arc<OwnedFd>,
    user_hits: Arc<AtomicUsize>,
    last_hit_ms: Arc<AtomicU64>,
) -> Option<Arc<DirPrefetchBatch>> {
    let mut stream = DirStream::open_from_opath(dir_opath.as_raw_fd()).ok()?;
    let mut raw_names: Vec<Vec<u8>> = Vec::with_capacity(512);
    while let Ok(Some((_, _, dtype, name))) = stream.next_entry() {
        if name == b"." || name == b".." || name.starts_with(b".arc_tmp.") {
            continue;
        }
        if dtype != 0 && dtype != libc::DT_REG {
            continue;
        }
        raw_names.push(name);
        if raw_names.len() >= MAX_DIR_PREFETCH_FILES {
            break;
        }
    }
    if raw_names.len() <= 20 {
        return None;
    }
    raw_names.sort();

    let mut names = Vec::with_capacity(raw_names.len());
    for n in raw_names {
        if let Ok(c) = CString::new(n) {
            names.push(c);
        }
    }
    if names.len() <= 20 {
        return None;
    }
    // Start cursor at 16 so prefetcher lanes work strictly AHEAD of the initial user reader threads!
    Some(Arc::new(DirPrefetchBatch {
        dir_opath,
        names,
        next_idx: AtomicUsize::new(16),
        user_hits,
        last_hit_ms,
        done: AtomicBool::new(false),
    }))
}
