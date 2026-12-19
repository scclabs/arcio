//! High-throughput, zero-page-fault userspace write-behind & 4 KiB page-coalescing engine.
//!
//! Key architectural invariants:
//! 1. **Zero Page-Fault Storm**: `4 MiB` `MmapSlab4M` buffers stay pre-faulted and warm in `free_slabs`
//!    during active I/O (`>30 GiB/s` L3 `memcpy`), and are only unmapped after `>= 15s` of write inactivity
//!    by a background reaper so idle `arcio-node` RSS stays ~10.6 MiB.
//! 2. **Per-Inode Single-Writer Sequential Queue (`InodeFlushQueue`)**: At most ONE background flusher
//!    thread executes `pwrite`/`pwritev` on a given inode at a time (eliminating GPFS kernel `i_rwsem`
//!    write-lock contention and preserving strict FIFO ordering), while multiple distinct files flush in
//!    parallel across 16 flusher threads.
//! 3. **Slab-Backed O(1) 4 KiB Random-Page Coalescer (`PageArena`)**: Packs up to `32,768` dirty `4 KiB`
//!    pages (`128 MiB` per file, bounded by global memory budget) directly inside `MmapSlab4M` slabs
//!    indexed by `HashMap<u64, u32>`, turning random overwrite storms into O(1) RAM hits and dense
//!    sorted `pwritev` spans.
//! 4. **Strict RWX Open-to-Close Consistency**: `flush_inode_sync` drains 100% of queued + active dirty
//!    bytes synchronously on `FUSE_FLUSH` (`close()`), `FUSE_FSYNC`, `FUSE_READ`, and `FUSE_SETATTR`.

use crate::sys;
use parking_lot::{Condvar, Mutex};
use std::collections::{HashMap, VecDeque};
use std::os::unix::io::{AsRawFd, OwnedFd, RawFd};
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

pub const SLAB_SIZE: usize = 4 * 1024 * 1024; // 4 MiB aligned GPFS stripe unit
const PAGE_SIZE: usize = 4096;
const PAGES_PER_SLAB: usize = SLAB_SIZE / PAGE_SIZE; // 1024 x 4 KiB slots per 4 MiB slab
const MAX_ARENA_PAGES_PER_INODE: usize = 32_768; // 128 MiB per file (4 x 128 MiB = 512 MiB working set)
const MAX_INODE_INFLIGHT_BYTES: usize = 64 * 1024 * 1024; // 64 MiB per-file pipeline depth (16 slabs)
const FLUSHER_THREADS: usize = 16;
const MAX_WARM_SLABS: usize = 64; // Up to 256 MiB warm pre-faulted pool while active; 0 MiB after 15s idle
const IDLE_RECLAIM_MS: u64 = 15_000;

/// 4096-byte page-aligned 4 MiB anonymous mmap slab; kept pre-faulted during active I/O.
pub struct MmapSlab4M {
    ptr: *mut u8,
    cap: usize,
}

unsafe impl Send for MmapSlab4M {}
unsafe impl Sync for MmapSlab4M {}

impl MmapSlab4M {
    fn alloc() -> Option<Self> {
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                SLAB_SIZE,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        if ptr == libc::MAP_FAILED {
            None
        } else {
            Some(Self {
                ptr: ptr as *mut u8,
                cap: SLAB_SIZE,
            })
        }
    }

    #[inline]
    fn as_slice(&self, len: usize) -> &[u8] {
        debug_assert!(len <= self.cap);
        unsafe { std::slice::from_raw_parts(self.ptr, len) }
    }

    #[inline]
    fn page_ptr(&self, page_in_slab: usize) -> *mut u8 {
        debug_assert!(page_in_slab < PAGES_PER_SLAB);
        unsafe { self.ptr.add(page_in_slab * PAGE_SIZE) }
    }

    #[inline]
    fn page_slice(&self, page_in_slab: usize) -> &[u8] {
        debug_assert!(page_in_slab < PAGES_PER_SLAB);
        unsafe { std::slice::from_raw_parts(self.ptr.add(page_in_slab * PAGE_SIZE), PAGE_SIZE) }
    }

    #[inline]
    fn copy_in(&mut self, dst_off: usize, src: &[u8]) {
        debug_assert!(dst_off + src.len() <= self.cap);
        unsafe {
            std::ptr::copy_nonoverlapping(src.as_ptr(), self.ptr.add(dst_off), src.len());
        }
    }
}

impl Drop for MmapSlab4M {
    fn drop(&mut self) {
        unsafe {
            let _ = libc::munmap(self.ptr as *mut libc::c_void, self.cap);
        }
    }
}

/// Zero-heap-Box 4 KiB dirty-page coalescer backed directly by `MmapSlab4M` slabs.
struct PageArena {
    slabs: Vec<MmapSlab4M>,
    /// Maps `page_idx (offset >> 12)` -> `slot_idx (0 .. next_slot)`.
    index: HashMap<u64, u32>,
    next_slot: u32,
    reserved_pool_bytes: usize,
}

impl PageArena {
    fn new() -> Self {
        Self {
            slabs: Vec::new(),
            index: HashMap::new(),
            next_slot: 0,
            reserved_pool_bytes: 0,
        }
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.next_slot == 0
    }

    #[inline]
    fn len(&self) -> usize {
        self.next_slot as usize
    }

    /// Returns `true` if `page_idx` is already dirty in this arena (0 new memory required).
    #[inline]
    fn contains_page(&self, page_idx: u64) -> bool {
        self.index.contains_key(&page_idx)
    }

    #[inline]
    fn needs_new_slab(&self) -> bool {
        (self.next_slot as usize) == self.slabs.len() * PAGES_PER_SLAB
    }

    /// Adopt a single-page (`len == 4096`) `ActiveSlab` directly as slot 0 with zero syscalls & zero copies!
    fn adopt_single_page_slab(&mut self, first_offset: i64, slab: MmapSlab4M) {
        debug_assert!(self.is_empty() && self.slabs.is_empty());
        if self.index.capacity() == 0 {
            self.index.reserve(1024);
        }
        let page_idx = (first_offset as u64) / (PAGE_SIZE as u64);
        self.slabs.push(slab);
        self.index.insert(page_idx, 0);
        self.next_slot = 1;
    }

    fn insert_or_overwrite(
        &mut self,
        pool: &GlobalWritePool,
        page_idx: u64,
        data: &[u8],
    ) -> Result<(), ()> {
        debug_assert_eq!(data.len(), PAGE_SIZE);
        if let Some(&slot) = self.index.get(&page_idx) {
            let s_idx = (slot as usize) / PAGES_PER_SLAB;
            let p_idx = (slot as usize) % PAGES_PER_SLAB;
            unsafe {
                std::ptr::copy_nonoverlapping(
                    data.as_ptr(),
                    self.slabs[s_idx].page_ptr(p_idx),
                    PAGE_SIZE,
                );
            }
            return Ok(());
        }

        if self.needs_new_slab() {
            if !pool.try_reserve_dirty_bytes(SLAB_SIZE) {
                return Err(());
            }
            let Some(new_slab) = pool.alloc_slab() else {
                pool.release_dirty_bytes(SLAB_SIZE, false);
                return Err(());
            };
            self.reserved_pool_bytes += SLAB_SIZE;
            self.slabs.push(new_slab);
            if self.index.capacity() < self.slabs.len() * PAGES_PER_SLAB {
                self.index.reserve(PAGES_PER_SLAB);
            }
        }

        let slot = self.next_slot;
        self.next_slot += 1;
        let s_idx = (slot as usize) / PAGES_PER_SLAB;
        let p_idx = (slot as usize) % PAGES_PER_SLAB;
        unsafe {
            std::ptr::copy_nonoverlapping(
                data.as_ptr(),
                self.slabs[s_idx].page_ptr(p_idx),
                PAGE_SIZE,
            );
        }
        self.index.insert(page_idx, slot);
        Ok(())
    }

    fn flush_to_fd_and_recycle(mut self, fd: RawFd, pool: &GlobalWritePool) -> Result<(), i32> {
        let mut res = Ok(());
        if !self.index.is_empty() {
            let mut entries: Vec<(u64, u32)> = self.index.drain().collect();
            entries.sort_unstable_by_key(|&(pidx, _)| pidx);
            res = flush_sorted_arena_pwritev(fd, &self.slabs, &entries);
        }
        let reserved = self.reserved_pool_bytes;
        self.reserved_pool_bytes = 0;
        for slab in self.slabs.drain(..) {
            pool.recycle_slab(slab);
        }
        if reserved > 0 {
            pool.release_dirty_bytes(reserved, false);
        }
        res
    }
}

impl Drop for PageArena {
    fn drop(&mut self) {
        if self.reserved_pool_bytes > 0 {
            let reserved = self.reserved_pool_bytes;
            self.reserved_pool_bytes = 0;
            GlobalWritePool::get().release_dirty_bytes(reserved, false);
        }
    }
}

enum InodeJob {
    Slab {
        fd: Arc<OwnedFd>,
        offset: i64,
        slab: MmapSlab4M,
        len: usize,
        reserved_pool_bytes: usize,
    },
    Arena {
        fd: Arc<OwnedFd>,
        arena: PageArena,
        charged_inode_bytes: usize,
    },
}

struct InodeQueueState {
    jobs: VecDeque<InodeJob>,
    flusher_active: bool,
    inflight_bytes: usize,
}

/// Per-inode FIFO sequential write queue (at most 1 background flusher thread active per inode).
pub struct InodeFlushQueue {
    state: Mutex<InodeQueueState>,
    space_cv: Condvar,
    done_cv: Condvar,
    last_errno: AtomicI32,
}

impl Default for InodeFlushQueue {
    fn default() -> Self {
        Self::new()
    }
}

impl InodeFlushQueue {
    pub fn new() -> Self {
        Self {
            state: Mutex::new(InodeQueueState {
                jobs: VecDeque::with_capacity(16),
                flusher_active: false,
                inflight_bytes: 0,
            }),
            space_cv: Condvar::new(),
            done_cv: Condvar::new(),
            last_errno: AtomicI32::new(0),
        }
    }

    #[inline]
    fn record_error(&self, errno: i32) {
        if errno != 0 {
            let _ = self.last_errno.compare_exchange(
                0,
                errno.abs(),
                Ordering::AcqRel,
                Ordering::Acquire,
            );
        }
    }

    #[inline]
    pub fn take_error(&self) -> Result<(), i32> {
        let e = self.last_errno.swap(0, Ordering::AcqRel);
        if e == 0 {
            Ok(())
        } else {
            Err(e)
        }
    }

    pub fn wait_all(&self) {
        let mut g = self.state.lock();
        while g.flusher_active || !g.jobs.is_empty() {
            self.done_cv.wait(&mut g);
        }
    }
}

struct GlobalQueueState {
    ready_inodes: VecDeque<Arc<InodeFlushQueue>>,
    /// Total reserved bytes across both idle arenas and queued flusher jobs.
    dirty_bytes: usize,
    /// Bytes currently queued/in-flight on background flusher threads (i.e. guaranteed to drain on their own).
    queued_inflight_bytes: usize,
}

struct GlobalWritePool {
    origin: Instant,
    last_activity_ms: AtomicU64,
    limit_bytes: usize,
    queue: Mutex<GlobalQueueState>,
    work_cv: Condvar,
    space_cv: Condvar,
    free_slabs: Mutex<Vec<MmapSlab4M>>,
}

static GLOBAL_POOL: OnceLock<Arc<GlobalWritePool>> = OnceLock::new();

impl GlobalWritePool {
    fn get() -> &'static Arc<GlobalWritePool> {
        GLOBAL_POOL.get_or_init(|| {
            let mb = std::env::var("ARCIO_WRITEBUF_MB")
                .ok()
                .and_then(|v| v.parse::<usize>().ok())
                .unwrap_or(576)
                .clamp(64, 4096);
            let pool = Arc::new(Self {
                origin: Instant::now(),
                last_activity_ms: AtomicU64::new(0),
                limit_bytes: mb * 1024 * 1024,
                queue: Mutex::new(GlobalQueueState {
                    ready_inodes: VecDeque::with_capacity(64),
                    dirty_bytes: 0,
                    queued_inflight_bytes: 0,
                }),
                work_cv: Condvar::new(),
                space_cv: Condvar::new(),
                free_slabs: Mutex::new(Vec::with_capacity(MAX_WARM_SLABS)),
            });
            for idx in 0..FLUSHER_THREADS {
                let p = pool.clone();
                let _ = std::thread::Builder::new()
                    .name(format!("arcio-wb-{}", idx))
                    .stack_size(512 * 1024)
                    .spawn(move || p.worker_loop());
            }
            let p_reap = pool.clone();
            let _ = std::thread::Builder::new()
                .name("arcio-wb-reap".into())
                .stack_size(256 * 1024)
                .spawn(move || p_reap.idle_reaper_loop());
            pool
        })
    }

    #[inline]
    fn touch_activity(&self) {
        let now_ms = self.origin.elapsed().as_millis() as u64;
        self.last_activity_ms.store(now_ms, Ordering::Relaxed);
    }

    fn alloc_slab(&self) -> Option<MmapSlab4M> {
        self.touch_activity();
        if let Some(s) = self.free_slabs.lock().pop() {
            return Some(s);
        }
        MmapSlab4M::alloc()
    }

    fn recycle_slab(&self, slab: MmapSlab4M) {
        self.touch_activity();
        // Keep physical pages warm & pre-faulted during active bursts (`0` page faults on reuse)!
        // Background `idle_reaper_loop` unmaps idle slabs after 15s of inactivity.
        let mut g = self.free_slabs.lock();
        if g.len() < MAX_WARM_SLABS {
            g.push(slab);
        }
    }

    fn idle_reaper_loop(&self) {
        loop {
            std::thread::sleep(Duration::from_secs(5));
            let now_ms = self.origin.elapsed().as_millis() as u64;
            let last_ms = self.last_activity_ms.load(Ordering::Relaxed);
            if now_ms.saturating_sub(last_ms) >= IDLE_RECLAIM_MS {
                let active_dirty = self.queue.lock().dirty_bytes;
                if active_dirty == 0 {
                    let mut slabs = self.free_slabs.lock();
                    if !slabs.is_empty() {
                        slabs.clear(); // Drops MmapSlab4M -> munmap returns 100% physical RSS to OS!
                    }
                }
            }
        }
    }

    fn try_reserve_dirty_bytes(&self, bytes: usize) -> bool {
        let mut g = self.queue.lock();
        if g.dirty_bytes + bytes <= self.limit_bytes {
            g.dirty_bytes += bytes;
            true
        } else {
            false
        }
    }

    /// Reserve dirty bytes for a queued background slab job, waiting ONLY while background flushers
    /// actually have in-flight work (`queued_inflight_bytes > 0`). If the entire budget is held by
    /// un-dispatched `PageArena`s on other open files (`queued_inflight_bytes == 0`), returns `false`
    /// so the caller falls back to synchronous `pwrite_all` instead of deadlocking forever!
    fn try_reserve_for_queued_job(&self, bytes: usize) -> bool {
        let mut g = self.queue.lock();
        while g.dirty_bytes + bytes > self.limit_bytes && g.queued_inflight_bytes > 0 {
            self.space_cv.wait(&mut g);
        }
        if g.dirty_bytes + bytes <= self.limit_bytes {
            g.dirty_bytes += bytes;
            g.queued_inflight_bytes += bytes;
            true
        } else {
            false
        }
    }

    fn note_arena_queued(&self, reserved_bytes: usize) {
        if reserved_bytes == 0 {
            return;
        }
        let mut g = self.queue.lock();
        g.queued_inflight_bytes = g.queued_inflight_bytes.saturating_add(reserved_bytes);
    }

    fn release_dirty_bytes(&self, bytes: usize, was_queued: bool) {
        if bytes == 0 {
            return;
        }
        let mut g = self.queue.lock();
        g.dirty_bytes = g.dirty_bytes.saturating_sub(bytes);
        if was_queued {
            g.queued_inflight_bytes = g.queued_inflight_bytes.saturating_sub(bytes);
        }
        self.space_cv.notify_all();
    }

    fn enqueue_inode_job_pre_reserved(
        &self,
        iq: &Arc<InodeFlushQueue>,
        job: InodeJob,
        inode_charge_bytes: usize,
    ) {
        let schedule_now = {
            let mut ig = iq.state.lock();
            while ig.inflight_bytes > 0
                && ig.inflight_bytes + inode_charge_bytes > MAX_INODE_INFLIGHT_BYTES
            {
                iq.space_cv.wait(&mut ig);
            }
            ig.inflight_bytes += inode_charge_bytes;
            ig.jobs.push_back(job);
            if !ig.flusher_active {
                ig.flusher_active = true;
                true
            } else {
                false
            }
        };
        if schedule_now {
            let mut g = self.queue.lock();
            g.ready_inodes.push_back(iq.clone());
            drop(g);
            self.work_cv.notify_one();
        }
    }

    fn worker_loop(&self) {
        loop {
            let iq = {
                let mut g = self.queue.lock();
                while g.ready_inodes.is_empty() {
                    self.work_cv.wait(&mut g);
                }
                g.ready_inodes.pop_front().unwrap()
            };

            // Drain this inode's FIFO jobs strictly sequentially on this 1 worker thread!
            loop {
                let next_job = {
                    let mut ig = iq.state.lock();
                    match ig.jobs.pop_front() {
                        Some(j) => Some(j),
                        None => {
                            ig.flusher_active = false;
                            iq.done_cv.notify_all();
                            iq.space_cv.notify_all();
                            None
                        }
                    }
                };
                let Some(job) = next_job else {
                    break;
                };

                let released_inode_bytes = match job {
                    InodeJob::Slab {
                        fd,
                        offset,
                        slab,
                        len,
                        reserved_pool_bytes,
                    } => {
                        if let Err(e) = pwrite_all(fd.as_raw_fd(), slab.as_slice(len), offset) {
                            iq.record_error(e);
                        }
                        self.recycle_slab(slab);
                        self.release_dirty_bytes(reserved_pool_bytes, true);
                        len
                    }
                    InodeJob::Arena {
                        fd,
                        arena,
                        charged_inode_bytes,
                    } => {
                        let queued_reserved = arena.reserved_pool_bytes;
                        if let Err(e) = arena.flush_to_fd_and_recycle(fd.as_raw_fd(), self) {
                            iq.record_error(e);
                        }
                        if queued_reserved > 0 {
                            let mut g = self.queue.lock();
                            g.queued_inflight_bytes =
                                g.queued_inflight_bytes.saturating_sub(queued_reserved);
                            self.space_cv.notify_all();
                        }
                        charged_inode_bytes
                    }
                };

                let mut ig = iq.state.lock();
                ig.inflight_bytes = ig.inflight_bytes.saturating_sub(released_inode_bytes);
                iq.space_cv.notify_all();
            }
        }
    }
}

pub fn pwrite_all(fd: RawFd, mut data: &[u8], mut offset: i64) -> Result<(), i32> {
    while !data.is_empty() {
        let n = unsafe {
            libc::pwrite(
                fd,
                data.as_ptr() as *const libc::c_void,
                data.len(),
                offset as libc::off_t,
            )
        };
        if n < 0 {
            let err = sys::last_errno();
            if err == libc::EINTR {
                continue;
            }
            return Err(err);
        }
        if n == 0 {
            return Err(libc::EIO);
        }
        data = &data[n as usize..];
        offset = offset.saturating_add(n as i64);
    }
    Ok(())
}

fn flush_sorted_arena_pwritev(
    fd: RawFd,
    slabs: &[MmapSlab4M],
    entries: &[(u64, u32)],
) -> Result<(), i32> {
    const MAX_IOVS: usize = 256; // Up to 1 MiB per pwritev vector
    let mut i = 0usize;
    let mut iovs: Vec<libc::iovec> = Vec::with_capacity(64);
    while i < entries.len() {
        iovs.clear();
        let start_pidx = entries[i].0;
        let run_start_off = (start_pidx * (PAGE_SIZE as u64)) as i64;
        let mut expected_pidx = start_pidx;
        let run_start_idx = i;

        while i < entries.len() && entries[i].0 == expected_pidx && iovs.len() < MAX_IOVS {
            let slot = entries[i].1 as usize;
            let page = slabs[slot / PAGES_PER_SLAB].page_slice(slot % PAGES_PER_SLAB);
            iovs.push(libc::iovec {
                iov_base: page.as_ptr() as *mut libc::c_void,
                iov_len: PAGE_SIZE,
            });
            expected_pidx += 1;
            i += 1;
        }

        if iovs.len() == 1 {
            let slot = entries[run_start_idx].1 as usize;
            let page = slabs[slot / PAGES_PER_SLAB].page_slice(slot % PAGES_PER_SLAB);
            pwrite_all(fd, page, run_start_off)?;
        } else {
            let total_bytes = iovs.len() * PAGE_SIZE;
            match sys::pwritev_at(fd, &iovs, run_start_off) {
                Ok(n) if n == total_bytes => {}
                Ok(partial) => {
                    let mut rem_idx = run_start_idx + (partial / PAGE_SIZE);
                    let in_page = partial % PAGE_SIZE;
                    if in_page != 0 && rem_idx < i {
                        let slot = entries[rem_idx].1 as usize;
                        let page = slabs[slot / PAGES_PER_SLAB].page_slice(slot % PAGES_PER_SLAB);
                        let off = (entries[rem_idx].0 * (PAGE_SIZE as u64)) as i64 + in_page as i64;
                        pwrite_all(fd, &page[in_page..], off)?;
                        rem_idx += 1;
                    }
                    while rem_idx < i {
                        let slot = entries[rem_idx].1 as usize;
                        let page = slabs[slot / PAGES_PER_SLAB].page_slice(slot % PAGES_PER_SLAB);
                        let off = (entries[rem_idx].0 * (PAGE_SIZE as u64)) as i64;
                        pwrite_all(fd, page, off)?;
                        rem_idx += 1;
                    }
                }
                Err(e) => return Err(e),
            }
        }
    }
    Ok(())
}

struct ActiveSlab {
    offset: i64,
    slab: MmapSlab4M,
    len: usize,
}

/// Per-inode write-behind buffer supporting both 4 MiB sequential pipelining and O(1) 4 KiB page coalescing.
pub struct InodeWriteBuf {
    /// Temporarily held ONLY while buffered writes are active; cleared (`None`) immediately after
    /// `flush_inode_sync_ex` drains so an idle `keep_box` buffer NEVER leaks an `OwnedFd` / OFD lock!
    fd: Option<Arc<OwnedFd>>,
    active: Option<ActiveSlab>,
    arena: PageArena,
    iq: Arc<InodeFlushQueue>,
}

impl InodeWriteBuf {
    fn new(fd: Arc<OwnedFd>) -> Self {
        Self {
            fd: Some(fd),
            active: None,
            arena: PageArena::new(),
            iq: Arc::new(InodeFlushQueue::new()),
        }
    }

    fn drain_arena_sync(&mut self, pool: &GlobalWritePool) -> Result<(), i32> {
        if self.arena.is_empty() {
            return Ok(());
        }
        let raw_fd = self.fd.as_ref().ok_or(libc::EBADF)?.as_raw_fd();
        let arena = std::mem::replace(&mut self.arena, PageArena::new());
        self.iq.wait_all();
        arena.flush_to_fd_and_recycle(raw_fd, pool)
    }

    fn dispatch_arena_async(&mut self, pool: &GlobalWritePool) {
        if self.arena.is_empty() {
            return;
        }
        let Some(fd) = self.fd.clone() else {
            return;
        };
        let arena = std::mem::replace(&mut self.arena, PageArena::new());
        let logical_bytes = arena.len() * PAGE_SIZE;
        let charged_inode_bytes = logical_bytes.min(MAX_INODE_INFLIGHT_BYTES / 2);
        // Note: `arena.reserved_pool_bytes` was already reserved incrementally when slabs were added;
        // mark those bytes as actively queued so waiting slab jobs know background flushers are draining.
        pool.note_arena_queued(arena.reserved_pool_bytes);
        pool.enqueue_inode_job_pre_reserved(
            &self.iq,
            InodeJob::Arena {
                fd,
                arena,
                charged_inode_bytes,
            },
            charged_inode_bytes,
        );
    }

    fn dispatch_active_slab(
        &mut self,
        pool: &GlobalWritePool,
        force_sync_small: bool,
    ) -> Result<(), i32> {
        let Some(act) = self.active.take() else {
            return Ok(());
        };
        if act.len == 0 {
            pool.recycle_slab(act.slab);
            return Ok(());
        }
        let Some(fd) = self.fd.clone() else {
            pool.recycle_slab(act.slab);
            return Err(libc::EBADF);
        };
        let len = act.len;
        if (force_sync_small && len < 256 * 1024) || !pool.try_reserve_for_queued_job(len) {
            self.iq.wait_all();
            let prev_err = self.iq.take_error();
            let res = pwrite_all(fd.as_raw_fd(), act.slab.as_slice(len), act.offset);
            pool.recycle_slab(act.slab);
            return prev_err.and(res);
        }
        pool.enqueue_inode_job_pre_reserved(
            &self.iq,
            InodeJob::Slab {
                fd,
                offset: act.offset,
                slab: act.slab,
                len,
                reserved_pool_bytes: len,
            },
            len,
        );
        Ok(())
    }
}

/// Append/coalesce a buffered write on `(write_buf_slot, has_dirty_flag)`.
pub fn buffered_write(
    slot: &Mutex<Option<Box<InodeWriteBuf>>>,
    has_dirty_flag: &AtomicBool,
    fd: &Arc<OwnedFd>,
    offset: i64,
    data: &[u8],
) -> Result<usize, i32> {
    if data.is_empty() {
        return Ok(0);
    }
    let pool = GlobalWritePool::get();
    let mut guard = slot.lock();
    let wb = guard.get_or_insert_with(|| Box::new(InodeWriteBuf::new(fd.clone())));
    wb.fd = Some(fd.clone());
    wb.iq.take_error()?;
    has_dirty_flag.store(true, Ordering::Release);

    let continues_active = wb
        .active
        .as_ref()
        .map(|a| a.offset + (a.len as i64) == offset)
        .unwrap_or(false);

    // Fast path for brand-new 4 KiB write at offset 0 when arena is empty:
    // Start in `ActiveSlab` so 1-page files ([3.1]) and sequential 4 KiB streams avoid HashMap overhead!
    let is_4k_aligned = data.len() == PAGE_SIZE && (offset & ((PAGE_SIZE as i64) - 1)) == 0;
    let start_seq_at_zero =
        is_4k_aligned && offset == 0 && wb.active.is_none() && wb.arena.is_empty();

    // Mode 1: Random / non-contiguous 4 KiB-aligned page write -> O(1) `PageArena` RAM coalescing!
    if is_4k_aligned && !continues_active && !start_seq_at_zero {
        if let Some(act) = wb.active.take() {
            if act.len == PAGE_SIZE
                && (act.offset & ((PAGE_SIZE as i64) - 1)) == 0
                && wb.arena.is_empty()
                && pool.try_reserve_dirty_bytes(SLAB_SIZE)
            {
                // Zero-syscall conversion from 1-page ActiveSlab -> PageArena slot 0!
                wb.arena.adopt_single_page_slab(act.offset, act.slab);
                wb.arena.reserved_pool_bytes = SLAB_SIZE;
            } else {
                wb.active = Some(act);
                wb.dispatch_active_slab(pool, true)?;
            }
        }

        let page_idx = (offset as u64) / (PAGE_SIZE as u64);
        if !wb.arena.contains_page(page_idx) && wb.arena.len() >= MAX_ARENA_PAGES_PER_INODE {
            wb.dispatch_arena_async(pool);
        }

        if wb.arena.insert_or_overwrite(pool, page_idx, data).is_err() {
            // Global pool reached budget: flush current arena asynchronously and retry once, or write directly
            wb.dispatch_arena_async(pool);
            if wb.arena.insert_or_overwrite(pool, page_idx, data).is_err() {
                wb.iq.wait_all();
                wb.iq.take_error()?;
                pwrite_all(fd.as_raw_fd(), data, offset)?;
            }
        }
        return Ok(PAGE_SIZE);
    }

    // Mode 2: Sequential or large streaming write
    if !wb.arena.is_empty() {
        wb.drain_arena_sync(pool)?;
    }

    if data.len() < 65536 && !continues_active && offset != 0 {
        wb.dispatch_active_slab(pool, true)?;
        wb.iq.wait_all();
        wb.iq.take_error()?;
        pwrite_all(fd.as_raw_fd(), data, offset)?;
        return Ok(data.len());
    }

    let mut cur_off = offset;
    let mut rem = data;
    while !rem.is_empty() {
        let need_new = match wb.active.as_ref() {
            Some(a) => a.offset + (a.len as i64) != cur_off || a.len == SLAB_SIZE,
            None => true,
        };
        if need_new {
            wb.dispatch_active_slab(pool, false)?;
            match pool.alloc_slab() {
                Some(slab) => {
                    wb.active = Some(ActiveSlab {
                        offset: cur_off,
                        slab,
                        len: 0,
                    });
                }
                None => {
                    wb.iq.wait_all();
                    wb.iq.take_error()?;
                    pwrite_all(fd.as_raw_fd(), rem, cur_off)?;
                    return Ok(data.len());
                }
            }
        }
        let act = wb.active.as_mut().unwrap();
        let space = SLAB_SIZE - act.len;
        let chunk = rem.len().min(space);
        act.slab.copy_in(act.len, &rem[..chunk]);
        act.len += chunk;
        cur_off += chunk as i64;
        rem = &rem[chunk..];

        if act.len == SLAB_SIZE {
            wb.dispatch_active_slab(pool, false)?;
        }
    }
    Ok(data.len())
}

/// Synchronously drain all in-flight and queued dirty bytes for an inode to GPFS and propagate any I/O error.
pub fn flush_inode_sync(
    slot: &Mutex<Option<Box<InodeWriteBuf>>>,
    has_dirty_flag: &AtomicBool,
) -> Result<(), i32> {
    flush_inode_sync_ex(slot, has_dirty_flag, false).map(|_| ())
}

/// Synchronously drain all dirty bytes, returning how many unqueued bytes were flushed synchronously.
/// When `keep_box == true` (`op_fsync`), retains the `InodeWriteBuf` allocation to avoid malloc/free churn.
pub fn flush_inode_sync_ex(
    slot: &Mutex<Option<Box<InodeWriteBuf>>>,
    has_dirty_flag: &AtomicBool,
    keep_box: bool,
) -> Result<usize, i32> {
    if !has_dirty_flag.load(Ordering::Acquire) {
        return Ok(0);
    }
    let pool = GlobalWritePool::get();
    let mut guard = slot.lock();
    let mut flushed_local_bytes = 0usize;

    let first_err = if keep_box {
        let Some(wb) = guard.as_mut() else {
            has_dirty_flag.store(false, Ordering::Release);
            return Ok(0);
        };
        wb.iq.wait_all();
        let mut err = wb.iq.take_error();
        // Take and release the fd handle at the end of flush so an idle keep_box buffer
        // NEVER holds onto an `OwnedFd` / OFD F_RDLCK lock after `fsync()` + `close()`!
        let fd_opt = wb.fd.take();
        if let Some(act) = wb.active.take() {
            if act.len > 0 {
                flushed_local_bytes += act.len;
                let res = match fd_opt.as_ref() {
                    Some(fd) => pwrite_all(fd.as_raw_fd(), act.slab.as_slice(act.len), act.offset),
                    None => Err(libc::EBADF),
                };
                if let Err(e) = res {
                    if err.is_ok() {
                        err = Err(e);
                    }
                }
            }
            pool.recycle_slab(act.slab);
        }
        if !wb.arena.is_empty() || wb.arena.reserved_pool_bytes > 0 {
            flushed_local_bytes += wb.arena.len() * PAGE_SIZE;
            let arena = std::mem::replace(&mut wb.arena, PageArena::new());
            let res = match fd_opt.as_ref() {
                Some(fd) => arena.flush_to_fd_and_recycle(fd.as_raw_fd(), pool),
                None => Err(libc::EBADF),
            };
            if let Err(e) = res {
                if err.is_ok() {
                    err = Err(e);
                }
            }
        }
        err
    } else {
        let Some(mut wb) = guard.take() else {
            has_dirty_flag.store(false, Ordering::Release);
            return Ok(0);
        };
        wb.iq.wait_all();
        let mut err = wb.iq.take_error();
        let fd_opt = wb.fd.take();
        if let Some(act) = wb.active.take() {
            if act.len > 0 {
                flushed_local_bytes += act.len;
                let res = match fd_opt.as_ref() {
                    Some(fd) => pwrite_all(fd.as_raw_fd(), act.slab.as_slice(act.len), act.offset),
                    None => Err(libc::EBADF),
                };
                if let Err(e) = res {
                    if err.is_ok() {
                        err = Err(e);
                    }
                }
            }
            pool.recycle_slab(act.slab);
        }
        if !wb.arena.is_empty() || wb.arena.reserved_pool_bytes > 0 {
            flushed_local_bytes += wb.arena.len() * PAGE_SIZE;
            let res = match fd_opt.as_ref() {
                Some(fd) => wb.arena.flush_to_fd_and_recycle(fd.as_raw_fd(), pool),
                None => Err(libc::EBADF),
            };
            if let Err(e) = res {
                if err.is_ok() {
                    err = Err(e);
                }
            }
        }
        err
    };

    has_dirty_flag.store(false, Ordering::Release);
    first_err.map(|_| flushed_local_bytes)
}

/// Drop any clean `keep_box`-retained `InodeWriteBuf` allocation on final handle release.
pub fn drop_clean_writebuf(slot: &Mutex<Option<Box<InodeWriteBuf>>>, has_dirty_flag: &AtomicBool) {
    if !has_dirty_flag.load(Ordering::Acquire) {
        let mut guard = slot.lock();
        if !has_dirty_flag.load(Ordering::Acquire) {
            let _ = guard.take();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::OpenOptions;

    #[test]
    fn test_writebuf_sequential_slabs_and_overlap_order() {
        let path = std::env::temp_dir().join(format!("arcio_wb_seq_{}", uuid::Uuid::new_v4()));
        let f = OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        let fd_arc: Arc<OwnedFd> = Arc::new(f.into());
        let slot: Mutex<Option<Box<InodeWriteBuf>>> = Mutex::new(None);
        let dirty = AtomicBool::new(false);

        let total = 10 * 1024 * 1024usize;
        let mut expected = vec![0u8; total];
        let chunk_sz = 256 * 1024usize;
        for (i, off) in (0..total).step_by(chunk_sz).enumerate() {
            let b = ((i * 37 + 11) & 0xFF) as u8;
            expected[off..off + chunk_sz].fill(b);
            let n = buffered_write(
                &slot,
                &dirty,
                &fd_arc,
                off as i64,
                &expected[off..off + chunk_sz],
            )
            .unwrap();
            assert_eq!(n, chunk_sz);
        }

        // Overwrite offset 0 & 8192 with 4KiB pages + 128KiB overwrite at 4MiB to exercise mode transitions
        expected[0..4096].fill(0xEE);
        buffered_write(&slot, &dirty, &fd_arc, 0, &expected[0..4096]).unwrap();
        expected[8192..12288].fill(0xAB);
        buffered_write(&slot, &dirty, &fd_arc, 8192, &expected[8192..12288]).unwrap();
        expected[SLAB_SIZE..SLAB_SIZE + 131_072].fill(0x77);
        buffered_write(
            &slot,
            &dirty,
            &fd_arc,
            SLAB_SIZE as i64,
            &expected[SLAB_SIZE..SLAB_SIZE + 131_072],
        )
        .unwrap();

        flush_inode_sync(&slot, &dirty).unwrap();
        assert!(!dirty.load(Ordering::Acquire));

        let on_disk = std::fs::read(&path).unwrap();
        assert_eq!(on_disk.len(), total);
        assert_eq!(on_disk, expected);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn test_writebuf_4k_random_page_coalescing_matches_oracle() {
        let path = std::env::temp_dir().join(format!("arcio_wb_4k_{}", uuid::Uuid::new_v4()));
        let f = OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        let fd_arc: Arc<OwnedFd> = Arc::new(f.into());
        let slot: Mutex<Option<Box<InodeWriteBuf>>> = Mutex::new(None);
        let dirty = AtomicBool::new(false);

        let num_pages = 2500usize; // Spans 3 x 4MiB slabs inside PageArena
        let mut oracle = vec![0u8; num_pages * PAGE_SIZE];
        // Start with offset 0 to test single-page ActiveSlab -> PageArena slot-0 adoption too!
        oracle[0..PAGE_SIZE].fill(0x11);
        buffered_write(&slot, &dirty, &fd_arc, 0, &[0x11; PAGE_SIZE]).unwrap();

        let mut rng_state = 0x1234_5678_9ABC_DEF0u64;
        for step in 0..5000u32 {
            rng_state ^= rng_state << 13;
            rng_state ^= rng_state >> 7;
            rng_state ^= rng_state << 17;
            let pidx = (rng_state as usize) % num_pages;
            let off = pidx * PAGE_SIZE;
            let pattern = ((step * 19 + 3) & 0xFF) as u8;
            oracle[off..off + PAGE_SIZE].fill(pattern);
            let page_data = [pattern; PAGE_SIZE];
            let n = buffered_write(&slot, &dirty, &fd_arc, off as i64, &page_data).unwrap();
            assert_eq!(n, PAGE_SIZE);
        }
        let last_off = (num_pages - 1) * PAGE_SIZE;
        oracle[last_off..last_off + PAGE_SIZE].fill(0xFE);
        buffered_write(&slot, &dirty, &fd_arc, last_off as i64, &[0xFE; PAGE_SIZE]).unwrap();

        flush_inode_sync(&slot, &dirty).unwrap();
        let on_disk = std::fs::read(&path).unwrap();
        assert_eq!(on_disk, oracle);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn test_writebuf_fsync_keep_box_releases_fd_immediately() {
        let path = std::env::temp_dir().join(format!("arcio_wb_fd_{}", uuid::Uuid::new_v4()));
        let f = OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        let fd_arc: Arc<OwnedFd> = Arc::new(f.into());
        let slot: Mutex<Option<Box<InodeWriteBuf>>> = Mutex::new(None);
        let dirty = AtomicBool::new(false);

        buffered_write(&slot, &dirty, &fd_arc, 0, b"hello-fsync-release").unwrap();
        assert!(Arc::strong_count(&fd_arc) >= 2);

        // `op_fsync` uses `keep_box = true`: must flush data AND release `fd_arc` immediately
        // so closed handles never leak OFD F_RDLCK locks and block S3 cold tiering!
        flush_inode_sync_ex(&slot, &dirty, true).unwrap();
        assert!(!dirty.load(Ordering::Acquire));
        assert_eq!(
            Arc::strong_count(&fd_arc),
            1,
            "keep_box fsync flush MUST drop OwnedFd reference immediately"
        );
        assert!(slot.lock().is_some(), "keep_box retains Box<InodeWriteBuf>");

        // `op_release` calls `drop_clean_writebuf` to free the retained Box allocation
        drop_clean_writebuf(&slot, &dirty);
        assert!(slot.lock().is_none());

        assert_eq!(std::fs::read(&path).unwrap(), b"hello-fsync-release");
        let _ = std::fs::remove_file(&path);
    }
}
