//! High-throughput, zero-page-fault userspace write-behind & 4 KiB page-coalescing engine.
//!
//! Key architectural invariants:
//! 1. **Zero Page-Fault Storm**: `4 MiB` `MmapSlab4M` and `1 MiB+64 KiB` `MmapInBuf` buffers stay
//!    pre-faulted and warm in LIFO free pools during active I/O (keeping CPU L3 caches hot), and are
//!    unmapped after `>= 15s` of write inactivity by a background reaper so idle RSS stays ~12 MiB.
//! 2. **Zero-Copy Large Write Handoff (`MmapInBuf` Swap + `4 MiB` `pwritev`)**: For large sequential
//!    writes (`>= 256 KiB`), `buffered_write_inbuf` swaps ownership of the FUSE worker's `MmapInBuf`
//!    directly into `InodeWriteBuf` with **0 bytes copied**, coalesces up to `4 MiB` chunks, and
//!    dispatches a single 4 MiB-aligned `pwritev` on the per-inode sequential background flusher.
//! 3. **Per-Inode Single-Writer Sequential Queue (`InodeFlushQueue`)**: At most ONE background flusher
//!    thread executes `pwrite`/`pwritev`/`io_uring` on a given inode at a time (eliminating GPFS kernel
//!    `i_rwsem` write-lock contention and preserving strict FIFO ordering), while multiple distinct
//!    files flush in parallel across 16 flusher threads.
//! 4. **Slab-Backed O(1) 4 KiB Random-Page Coalescer (`PageArena`) + `io_uring` Batch `WRITEV`**:
//!    Packs up to `32,768` dirty `4 KiB` pages (`128 MiB` per file) inside `MmapSlab4M` slabs indexed by
//!    `HashMap<u64, u32>`, flushing sorted runs in batched `IORING_OP_WRITEV` syscalls when supported.
//! 5. **3FS-Style `periodic_sync` Background Flushing**: Periodically dispatches long-lived dirty
//!    buffers (`>= 2s` idle, configurable via `ARCIO_WRITEBUF_PERIODIC_SYNC_MS`) asynchronously to smooth
//!    `close()`/`fsync()` tail latency and improve RWX freshness.
//! 6. **Strict RWX Open-to-Close Consistency**: `flush_inode_sync` drains 100% of queued + active dirty
//!    bytes synchronously on `FUSE_FLUSH` (`close()`), `FUSE_FSYNC`, `FUSE_READ`, and `FUSE_SETATTR`.

use crate::abi::{FuseInHeader, FuseWriteIn};
use crate::sys;
use arcio_common::UringRing;
use parking_lot::{Condvar, Mutex};
use std::collections::{HashMap, VecDeque};
use std::os::unix::io::{AsRawFd, OwnedFd, RawFd};
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant};

pub const SLAB_SIZE: usize = 4 * 1024 * 1024; // 4 MiB aligned GPFS stripe unit
const PAGE_SIZE: usize = 4096;
const PAGES_PER_SLAB: usize = SLAB_SIZE / PAGE_SIZE; // 1024 x 4 KiB slots per 4 MiB slab
const MAX_ARENA_PAGES_PER_INODE: usize = 32_768; // 128 MiB per file (4 x 128 MiB = 512 MiB working set)
const MAX_INODE_INFLIGHT_BYTES: usize = 64 * 1024 * 1024; // 64 MiB per-file pipeline depth (16 slabs)
const FLUSHER_THREADS: usize = 16;
const MAX_WARM_SLABS: usize = 64; // Up to 256 MiB warm pre-faulted 4M pool while active; 0 MiB after 15s idle
const MAX_WARM_IN_BUFS: usize = 128; // Up to ~136 MiB warm pre-faulted 1M in_buf pool; 0 MiB after 15s idle
const IDLE_RECLAIM_MS: u64 = 15_000;
const ZERO_COPY_CHUNK_MIN: usize = 256 * 1024; // Swap MmapInBuf directly for writes >= 256 KiB
const MAX_CHUNKS_PER_BATCH: usize = 16;

/// Reusable FUSE `/dev/fuse` request buffer capacity (`1 MiB + 64 KiB`).
pub const FUSE_IN_BUF_CAP: usize = 1024 * 1024 + 64 * 1024;
/// Exact start offset inside `MmapInBuf` so `FuseInHeader + FuseWriteIn` ends right at offset `4096`
/// (making `FUSE_WRITE` payload strictly 4096-byte page aligned for zero-copy `O_DIRECT` & `pwritev`).
pub const FUSE_IN_BUF_READ_START: usize =
    PAGE_SIZE - (std::mem::size_of::<FuseInHeader>() + std::mem::size_of::<FuseWriteIn>());
const IN_BUF_MMAP_BYTES: usize =
    (FUSE_IN_BUF_READ_START + FUSE_IN_BUF_CAP + PAGE_SIZE - 1) & !(PAGE_SIZE - 1);

/// Page-aligned anonymous `mmap` buffer for `/dev/fuse` `read()` that can be transferred zero-copy
/// straight into `InodeWriteBuf` and flushed via `pwritev` without any `memcpy`.
pub struct MmapInBuf {
    ptr: *mut u8,
    cap: usize,
}

unsafe impl Send for MmapInBuf {}
unsafe impl Sync for MmapInBuf {}

impl MmapInBuf {
    pub fn alloc() -> Option<Self> {
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                IN_BUF_MMAP_BYTES,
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
                cap: IN_BUF_MMAP_BYTES,
            })
        }
    }

    /// Writable slice passed to `libc::read(/dev/fuse, ...)` so `FUSE_WRITE` payload starts at offset 4096.
    #[inline]
    pub fn read_slice_mut(&mut self) -> &mut [u8] {
        debug_assert!(FUSE_IN_BUF_READ_START + FUSE_IN_BUF_CAP <= self.cap);
        unsafe { std::slice::from_raw_parts_mut(self.ptr.add(FUSE_IN_BUF_READ_START), FUSE_IN_BUF_CAP) }
    }

    /// Borrow the raw request slice (`n` bytes read from `/dev/fuse`).
    #[inline]
    pub fn request_slice(&self, n: usize) -> &[u8] {
        let len = n.min(FUSE_IN_BUF_CAP);
        unsafe { std::slice::from_raw_parts(self.ptr.add(FUSE_IN_BUF_READ_START), len) }
    }

    /// Borrow a payload slice by absolute byte offset inside the mapping.
    #[inline]
    fn abs_slice(&self, abs_off: usize, len: usize) -> &[u8] {
        debug_assert!(abs_off + len <= self.cap);
        unsafe { std::slice::from_raw_parts(self.ptr.add(abs_off), len) }
    }
}

impl Drop for MmapInBuf {
    fn drop(&mut self) {
        unsafe {
            let _ = libc::munmap(self.ptr as *mut libc::c_void, self.cap);
        }
    }
}

/// Allocate a warm LIFO-recycled `MmapInBuf` (falls back to fresh `mmap`).
pub fn alloc_in_buf() -> MmapInBuf {
    GlobalWritePool::get()
        .alloc_in_buf()
        .expect("mmap failed allocating FUSE MmapInBuf")
}

/// Recycle an `MmapInBuf` back into the warm LIFO pool (reclaimed after 15s idle).
pub fn recycle_in_buf(buf: MmapInBuf) {
    GlobalWritePool::get().recycle_in_buf(buf);
}

/// Per-inode write-buffer slot shared via `Arc` so `periodic_sync` can hold a safe `Weak` reference.
pub struct WriteBufSlot {
    pub inner: Mutex<Option<Box<InodeWriteBuf>>>,
    registered_periodic: AtomicBool,
}

impl Default for WriteBufSlot {
    fn default() -> Self {
        Self::new()
    }
}

impl WriteBufSlot {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(None),
            registered_periodic: AtomicBool::new(false),
        }
    }
}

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

    fn flush_to_fd_and_recycle(
        mut self,
        fd: RawFd,
        pool: &GlobalWritePool,
        ring: &mut Option<UringRing>,
    ) -> Result<(), i32> {
        let mut res = Ok(());
        if !self.index.is_empty() {
            let mut entries: Vec<(u64, u32)> = self.index.drain().collect();
            entries.sort_unstable_by_key(|&(pidx, _)| pidx);
            res = flush_sorted_arena_pwritev(fd, &self.slabs, &entries, ring);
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

struct OwnedChunk {
    buf: MmapInBuf,
    abs_off: usize,
    len: usize,
}

enum InodeJob {
    Slab {
        fd: Arc<OwnedFd>,
        offset: i64,
        slab: MmapSlab4M,
        len: usize,
        reserved_pool_bytes: usize,
    },
    ChunkVec {
        fd: Arc<OwnedFd>,
        offset: i64,
        chunks: Vec<OwnedChunk>,
        total_len: usize,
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
    periodic_sync_ms: u64,
    queue: Mutex<GlobalQueueState>,
    work_cv: Condvar,
    space_cv: Condvar,
    free_slabs: Mutex<Vec<MmapSlab4M>>,
    free_in_bufs: Mutex<Vec<MmapInBuf>>,
    dirty_slots: Mutex<Vec<Weak<WriteBufSlot>>>,
    sync_uring_pool: Mutex<Vec<UringRing>>,
    uring_disabled: AtomicBool,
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
            let periodic_sync_ms = std::env::var("ARCIO_WRITEBUF_PERIODIC_SYNC_MS")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(2_000);
            let pool = Arc::new(Self {
                origin: Instant::now(),
                last_activity_ms: AtomicU64::new(0),
                limit_bytes: mb * 1024 * 1024,
                periodic_sync_ms,
                queue: Mutex::new(GlobalQueueState {
                    ready_inodes: VecDeque::with_capacity(64),
                    dirty_bytes: 0,
                    queued_inflight_bytes: 0,
                }),
                work_cv: Condvar::new(),
                space_cv: Condvar::new(),
                free_slabs: Mutex::new(Vec::with_capacity(MAX_WARM_SLABS)),
                free_in_bufs: Mutex::new(Vec::with_capacity(MAX_WARM_IN_BUFS)),
                dirty_slots: Mutex::new(Vec::with_capacity(64)),
                sync_uring_pool: Mutex::new(Vec::with_capacity(16)),
                uring_disabled: AtomicBool::new(false),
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
    fn now_ms(&self) -> u64 {
        self.origin.elapsed().as_millis() as u64
    }

    #[inline]
    fn touch_activity(&self) -> u64 {
        let now_ms = self.now_ms();
        self.last_activity_ms.store(now_ms, Ordering::Relaxed);
        now_ms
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

    fn alloc_in_buf(&self) -> Option<MmapInBuf> {
        self.touch_activity();
        // LIFO pop keeps the hottest recently-used 1 MiB buffer resident in CPU L3 cache!
        if let Some(b) = self.free_in_bufs.lock().pop() {
            return Some(b);
        }
        MmapInBuf::alloc()
    }

    fn recycle_in_buf(&self, buf: MmapInBuf) {
        self.touch_activity();
        let mut g = self.free_in_bufs.lock();
        if g.len() < MAX_WARM_IN_BUFS {
            g.push(buf);
        }
    }

    fn borrow_sync_uring(&self) -> Option<UringRing> {
        if self.uring_disabled.load(Ordering::Relaxed) {
            return None;
        }
        if let Some(r) = self.sync_uring_pool.lock().pop() {
            return Some(r);
        }
        match UringRing::new(64) {
            Ok(r) => Some(r),
            Err(libc::ENOSYS | libc::EPERM | libc::EOPNOTSUPP) => {
                self.uring_disabled.store(true, Ordering::Relaxed);
                None
            }
            Err(_) => None,
        }
    }

    fn return_sync_uring(&self, ring: Option<UringRing>) {
        if let Some(r) = ring {
            if !r.is_poisoned() {
                let mut g = self.sync_uring_pool.lock();
                if g.len() < 16 {
                    g.push(r);
                }
            }
        }
    }

    fn register_dirty_slot(&self, slot: &Arc<WriteBufSlot>) {
        if self.periodic_sync_ms == 0 {
            return;
        }
        if !slot.registered_periodic.swap(true, Ordering::AcqRel) {
            self.dirty_slots.lock().push(Arc::downgrade(slot));
        }
    }

    /// 3FS-style periodic background dirty writebuf flusher: dispatches stale half-full slabs /
    /// chunk vectors / arenas asynchronously without blocking active writers.
    fn run_periodic_sync_pass(&self, max_age_ms: u64) -> usize {
        let now_ms = self.now_ms();
        let slots: Vec<Arc<WriteBufSlot>> = {
            let mut list = self.dirty_slots.lock();
            let mut live = Vec::with_capacity(list.len());
            list.retain(|w| {
                if let Some(arc) = w.upgrade() {
                    // Prune clean slots right here while holding `dirty_slots` so `dirty_slots`
                    // never accumulates duplicate Weak entries under continuous write workloads!
                    if let Some(g) = arc.inner.try_lock() {
                        let keep = g.as_ref().map(|wb| wb.has_local_dirty()).unwrap_or(false);
                        if !keep {
                            arc.registered_periodic.store(false, Ordering::Release);
                            return false;
                        }
                    }
                    live.push(arc);
                    true
                } else {
                    false
                }
            });
            live
        };

        let mut dispatched = 0usize;
        for slot in slots {
            // Non-blocking try_lock so active foreground writers are NEVER delayed!
            let Some(mut g) = slot.inner.try_lock() else {
                continue;
            };
            let Some(wb) = g.as_mut() else {
                continue;
            };
            if !wb.has_local_dirty() {
                continue;
            }
            if now_ms.saturating_sub(wb.last_write_ms) < max_age_ms {
                continue;
            }
            // Dispatch stale pending chunks / active slab / arena asynchronously!
            if !wb.owned_chunks.is_empty() && wb.try_dispatch_owned_chunks_nonblocking(self) {
                dispatched += 1;
            }
            if wb.active.is_some() && wb.try_dispatch_active_slab_nonblocking(self) {
                dispatched += 1;
            }
            if !wb.arena.is_empty() {
                wb.dispatch_arena_async(self);
                dispatched += 1;
            }
        }
        dispatched
    }

    fn idle_reaper_loop(&self) {
        loop {
            let has_registered = !self.dirty_slots.lock().is_empty();
            let sleep_dur = if self.periodic_sync_ms > 0 && has_registered {
                Duration::from_millis((self.periodic_sync_ms / 2).clamp(250, 2_000))
            } else {
                Duration::from_secs(5)
            };
            std::thread::sleep(sleep_dur);

            if self.periodic_sync_ms > 0 && has_registered {
                let _ = self.run_periodic_sync_pass(self.periodic_sync_ms);
            }

            let now_ms = self.now_ms();
            let last_ms = self.last_activity_ms.load(Ordering::Relaxed);
            if now_ms.saturating_sub(last_ms) >= IDLE_RECLAIM_MS {
                let active_dirty = self.queue.lock().dirty_bytes;
                if active_dirty == 0 {
                    {
                        let mut slabs = self.free_slabs.lock();
                        if !slabs.is_empty() {
                            slabs.clear(); // Drops MmapSlab4M -> munmap returns 100% physical RSS to OS!
                        }
                    }
                    {
                        let mut bufs = self.free_in_bufs.lock();
                        if !bufs.is_empty() {
                            bufs.clear(); // Drops MmapInBuf -> munmap returns 100% physical RSS to OS!
                        }
                    }
                    // Also prune clean/dead weak entries from dirty_slots when fully idle
                    let mut list = self.dirty_slots.lock();
                    list.retain(|w| {
                        w.upgrade()
                            .map(|s| {
                                let keep = s
                                    .inner
                                    .try_lock()
                                    .map(|g| g.as_ref().map(|wb| wb.has_local_dirty()).unwrap_or(false))
                                    .unwrap_or(true);
                                if !keep {
                                    s.registered_periodic.store(false, Ordering::Release);
                                }
                                keep
                            })
                            .unwrap_or(false)
                    });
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

    fn try_reserve_for_queued_job_nonblocking(&self, bytes: usize) -> bool {
        let mut g = self.queue.lock();
        if g.dirty_bytes + bytes <= self.limit_bytes {
            g.dirty_bytes += bytes;
            g.queued_inflight_bytes += bytes;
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
        // Per-flusher lightweight Linux io_uring (64 entries, ~16 KiB) for batched PageArena WRITEV
        let mut uring = UringRing::new(64).ok();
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
                    InodeJob::ChunkVec {
                        fd,
                        offset,
                        chunks,
                        total_len,
                        reserved_pool_bytes,
                    } => {
                        if let Err(e) = pwritev_owned_chunks(fd.as_raw_fd(), &chunks, offset) {
                            iq.record_error(e);
                        }
                        for c in chunks {
                            self.recycle_in_buf(c.buf);
                        }
                        self.release_dirty_bytes(reserved_pool_bytes, true);
                        total_len
                    }
                    InodeJob::Arena {
                        fd,
                        arena,
                        charged_inode_bytes,
                    } => {
                        let queued_reserved = arena.reserved_pool_bytes;
                        if let Err(e) =
                            arena.flush_to_fd_and_recycle(fd.as_raw_fd(), self, &mut uring)
                        {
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

fn pwritev_owned_chunks(fd: RawFd, chunks: &[OwnedChunk], offset: i64) -> Result<(), i32> {
    if chunks.is_empty() {
        return Ok(());
    }
    if chunks.len() == 1 {
        let c = &chunks[0];
        return pwrite_all(fd, c.buf.abs_slice(c.abs_off, c.len), offset);
    }
    let mut iovs = Vec::with_capacity(chunks.len());
    let mut total_bytes = 0usize;
    for c in chunks {
        let sl = c.buf.abs_slice(c.abs_off, c.len);
        iovs.push(libc::iovec {
            iov_base: sl.as_ptr() as *mut libc::c_void,
            iov_len: sl.len(),
        });
        total_bytes += sl.len();
    }
    match sys::pwritev_at(fd, &iovs, offset) {
        Ok(n) if n == total_bytes => Ok(()),
        Ok(partial) => {
            let mut skipped = 0usize;
            let mut cur_off = offset;
            for c in chunks {
                let sl = c.buf.abs_slice(c.abs_off, c.len);
                if skipped + sl.len() <= partial {
                    skipped += sl.len();
                    cur_off += sl.len() as i64;
                } else if skipped < partial {
                    let delta = partial - skipped;
                    pwrite_all(fd, &sl[delta..], cur_off + delta as i64)?;
                    skipped = partial;
                    cur_off += sl.len() as i64;
                } else {
                    pwrite_all(fd, sl, cur_off)?;
                    cur_off += sl.len() as i64;
                }
            }
            Ok(())
        }
        Err(e) => Err(e),
    }
}

fn finish_partial_run(
    fd: RawFd,
    slabs: &[MmapSlab4M],
    entries: &[(u64, u32)],
    run_start_idx: usize,
    run_end_idx: usize,
    partial: usize,
) -> Result<(), i32> {
    let mut rem_idx = run_start_idx + (partial / PAGE_SIZE);
    let in_page = partial % PAGE_SIZE;
    if in_page != 0 && rem_idx < run_end_idx {
        let slot = entries[rem_idx].1 as usize;
        let page = slabs[slot / PAGES_PER_SLAB].page_slice(slot % PAGES_PER_SLAB);
        let off = (entries[rem_idx].0 * (PAGE_SIZE as u64)) as i64 + in_page as i64;
        pwrite_all(fd, &page[in_page..], off)?;
        rem_idx += 1;
    }
    while rem_idx < run_end_idx {
        let slot = entries[rem_idx].1 as usize;
        let page = slabs[slot / PAGES_PER_SLAB].page_slice(slot % PAGES_PER_SLAB);
        let off = (entries[rem_idx].0 * (PAGE_SIZE as u64)) as i64;
        pwrite_all(fd, page, off)?;
        rem_idx += 1;
    }
    Ok(())
}

fn flush_sorted_arena_pwritev(
    fd: RawFd,
    slabs: &[MmapSlab4M],
    entries: &[(u64, u32)],
    ring: &mut Option<UringRing>,
) -> Result<(), i32> {
    const MAX_IOVS_PER_RUN: usize = 256; // Up to 1 MiB per pwritev vector
    const MAX_URING_BATCH_SPANS: usize = 32;

    // Build contiguous page runs first so multi-span flushes can batch into 1 io_uring_enter syscall!
    let mut all_iovs: Vec<libc::iovec> = Vec::with_capacity(entries.len().min(4096));
    // (iov_start, iov_cnt, file_off, entry_start_idx, entry_end_idx)
    let mut runs: Vec<(usize, usize, i64, usize, usize)> = Vec::with_capacity(64);

    let mut i = 0usize;
    while i < entries.len() {
        let run_start_idx = i;
        let iov_start = all_iovs.len();
        let start_pidx = entries[i].0;
        let run_start_off = (start_pidx * (PAGE_SIZE as u64)) as i64;
        let mut expected_pidx = start_pidx;

        while i < entries.len()
            && entries[i].0 == expected_pidx
            && (all_iovs.len() - iov_start) < MAX_IOVS_PER_RUN
        {
            let slot = entries[i].1 as usize;
            let page = slabs[slot / PAGES_PER_SLAB].page_slice(slot % PAGES_PER_SLAB);
            all_iovs.push(libc::iovec {
                iov_base: page.as_ptr() as *mut libc::c_void,
                iov_len: PAGE_SIZE,
            });
            expected_pidx += 1;
            i += 1;
        }
        runs.push((
            iov_start,
            all_iovs.len() - iov_start,
            run_start_off,
            run_start_idx,
            i,
        ));
    }

    // Fast batched io_uring path when flushing >= 2 disjoint spans (e.g. 4KB random overwrites)
    if runs.len() >= 2 && ring.is_some() {
        let mut disable_ring = false;
        let mut fallback_from: Option<usize> = None;
        let mut fatal_err: Option<i32> = None;
        if let Some(r) = ring.as_mut() {
            let max_batch = r.capacity().min(MAX_URING_BATCH_SPANS);
            let mut batch_spans: Vec<(usize, usize, i64)> = Vec::with_capacity(max_batch);
            let mut results: Vec<i32> = vec![0; max_batch];
            let mut idx = 0usize;
            while idx < runs.len() {
                let end = (idx + max_batch).min(runs.len());
                batch_spans.clear();
                for &(iov_s, iov_c, off, _, _) in &runs[idx..end] {
                    batch_spans.push((iov_s, iov_c, off));
                }
                let res_slice = &mut results[..batch_spans.len()];
                match unsafe { r.submit_writev_batch(fd, &batch_spans, &all_iovs, res_slice) } {
                    Ok(()) => {
                        for (k, &cqe_res) in res_slice.iter().enumerate() {
                            let (iov_s, iov_c, foff, es, ee) = runs[idx + k];
                            let expected = iov_c * PAGE_SIZE;
                            if cqe_res < 0 {
                                let err = -cqe_res;
                                if err == libc::EINTR || err == libc::EAGAIN {
                                    // Retry interrupted io_uring WRITEV synchronously via pwritev_at
                                    match sys::pwritev_at(fd, &all_iovs[iov_s..iov_s + iov_c], foff)
                                    {
                                        Ok(n) if n == expected => continue,
                                        Ok(p) => {
                                            if let Err(e2) =
                                                finish_partial_run(fd, slabs, entries, es, ee, p)
                                            {
                                                fatal_err = Some(e2);
                                                break;
                                            }
                                            continue;
                                        }
                                        Err(e2) => {
                                            fatal_err = Some(e2);
                                            break;
                                        }
                                    }
                                }
                                if err == libc::ENOSYS
                                    || err == libc::EPERM
                                    || err == libc::EOPNOTSUPP
                                {
                                    disable_ring = true;
                                    fallback_from = Some(idx + k);
                                    break;
                                }
                                fatal_err = Some(err);
                                break;
                            }
                            let written = cqe_res as usize;
                            if written < expected {
                                if let Err(e2) =
                                    finish_partial_run(fd, slabs, entries, es, ee, written)
                                {
                                    fatal_err = Some(e2);
                                    break;
                                }
                            }
                        }
                        if disable_ring || fatal_err.is_some() {
                            break;
                        }
                        idx = end;
                    }
                    Err(libc::ENOSYS | libc::EPERM | libc::EOPNOTSUPP) => {
                        disable_ring = true;
                        fallback_from = Some(idx);
                        break;
                    }
                    Err(e) => {
                        if r.is_poisoned() {
                            disable_ring = true;
                        }
                        fatal_err = Some(e);
                        break;
                    }
                }
            }
        }
        if disable_ring {
            *ring = None;
        }
        if let Some(e) = fatal_err {
            return Err(e);
        }
        if disable_ring {
            if let Some(start_k) = fallback_from {
                for &(fi_s, fi_c, foff, fes, fee) in &runs[start_k..] {
                    let ftot = fi_c * PAGE_SIZE;
                    match sys::pwritev_at(fd, &all_iovs[fi_s..fi_s + fi_c], foff) {
                        Ok(n) if n == ftot => {}
                        Ok(p) => finish_partial_run(fd, slabs, entries, fes, fee, p)?,
                        Err(e) => return Err(e),
                    }
                }
            }
        }
        return Ok(());
    }

    // Standard pwrite/pwritev path (single span or io_uring unavailable)
    for &(iov_s, iov_c, run_start_off, es, ee) in &runs {
        if iov_c == 1 {
            let slot = entries[es].1 as usize;
            let page = slabs[slot / PAGES_PER_SLAB].page_slice(slot % PAGES_PER_SLAB);
            pwrite_all(fd, page, run_start_off)?;
        } else {
            let total_bytes = iov_c * PAGE_SIZE;
            match sys::pwritev_at(fd, &all_iovs[iov_s..iov_s + iov_c], run_start_off) {
                Ok(n) if n == total_bytes => {}
                Ok(partial) => finish_partial_run(fd, slabs, entries, es, ee, partial)?,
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

/// Per-inode write-behind buffer supporting zero-copy `MmapInBuf` vector handoff, 4 MiB sequential
/// slab pipelining, O(1) 4 KiB page coalescing, and 3FS-style periodic background syncing.
pub struct InodeWriteBuf {
    /// Temporarily held ONLY while buffered writes are active; cleared (`None`) immediately after
    /// `flush_inode_sync_ex` drains so an idle `keep_box` buffer NEVER leaks an `OwnedFd` / OFD lock!
    fd: Option<Arc<OwnedFd>>,
    /// Zero-copy swapped `MmapInBuf` chunks for large (`>= 256 KiB`) sequential streaming writes
    owned_chunks: Vec<OwnedChunk>,
    owned_base_off: i64,
    owned_total_len: usize,
    active: Option<ActiveSlab>,
    arena: PageArena,
    iq: Arc<InodeFlushQueue>,
    last_write_ms: u64,
}

impl InodeWriteBuf {
    fn new(fd: Arc<OwnedFd>, now_ms: u64) -> Self {
        Self {
            fd: Some(fd),
            owned_chunks: Vec::new(),
            owned_base_off: 0,
            owned_total_len: 0,
            active: None,
            arena: PageArena::new(),
            iq: Arc::new(InodeFlushQueue::new()),
            last_write_ms: now_ms,
        }
    }

    #[inline]
    fn has_local_dirty(&self) -> bool {
        !self.owned_chunks.is_empty() || self.active.is_some() || !self.arena.is_empty()
    }

    fn drain_arena_sync(&mut self, pool: &GlobalWritePool) -> Result<(), i32> {
        if self.arena.is_empty() {
            return Ok(());
        }
        let raw_fd = self.fd.as_ref().ok_or(libc::EBADF)?.as_raw_fd();
        let arena = std::mem::replace(&mut self.arena, PageArena::new());
        self.iq.wait_all();
        let mut no_ring = None;
        arena.flush_to_fd_and_recycle(raw_fd, pool, &mut no_ring)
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

    fn dispatch_owned_chunks(&mut self, pool: &GlobalWritePool) -> Result<(), i32> {
        if self.owned_chunks.is_empty() {
            return Ok(());
        }
        let chunks = std::mem::take(&mut self.owned_chunks);
        let offset = self.owned_base_off;
        let total_len = self.owned_total_len;
        self.owned_total_len = 0;
        let Some(fd) = self.fd.clone() else {
            for c in chunks {
                pool.recycle_in_buf(c.buf);
            }
            return Err(libc::EBADF);
        };
        if !pool.try_reserve_for_queued_job(total_len) {
            self.iq.wait_all();
            let prev_err = self.iq.take_error();
            let res = pwritev_owned_chunks(fd.as_raw_fd(), &chunks, offset);
            for c in chunks {
                pool.recycle_in_buf(c.buf);
            }
            return prev_err.and(res);
        }
        pool.enqueue_inode_job_pre_reserved(
            &self.iq,
            InodeJob::ChunkVec {
                fd,
                offset,
                chunks,
                total_len,
                reserved_pool_bytes: total_len,
            },
            total_len,
        );
        Ok(())
    }

    fn try_dispatch_owned_chunks_nonblocking(&mut self, pool: &GlobalWritePool) -> bool {
        if self.owned_chunks.is_empty() {
            return false;
        }
        let Some(fd) = self.fd.clone() else {
            return false;
        };
        let total_len = self.owned_total_len;
        if !pool.try_reserve_for_queued_job_nonblocking(total_len) {
            return false;
        }
        let chunks = std::mem::take(&mut self.owned_chunks);
        let offset = self.owned_base_off;
        self.owned_total_len = 0;
        pool.enqueue_inode_job_pre_reserved(
            &self.iq,
            InodeJob::ChunkVec {
                fd,
                offset,
                chunks,
                total_len,
                reserved_pool_bytes: total_len,
            },
            total_len,
        );
        true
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

    fn try_dispatch_active_slab_nonblocking(&mut self, pool: &GlobalWritePool) -> bool {
        let Some(len) = self.active.as_ref().map(|a| a.len) else {
            return false;
        };
        if len == 0 {
            if let Some(act) = self.active.take() {
                pool.recycle_slab(act.slab);
            }
            return false;
        }
        let Some(fd) = self.fd.clone() else {
            return false;
        };
        if !pool.try_reserve_for_queued_job_nonblocking(len) {
            return false;
        }
        let act = self.active.take().unwrap();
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
        true
    }
}

/// Zero-copy fast path for FUSE worker `op_write`: for large writes (`>= 256 KiB`), transfers ownership
/// of `in_buf` straight into `InodeWriteBuf` (0-byte `memcpy`) and swaps a warm LIFO `MmapInBuf` back
/// into the FUSE worker. Smaller writes fall through cleanly to `ActiveSlab` / `PageArena`.
pub fn buffered_write_inbuf(
    slot: &Arc<WriteBufSlot>,
    has_dirty_flag: &AtomicBool,
    fd: &Arc<OwnedFd>,
    offset: i64,
    in_buf: &mut MmapInBuf,
    payload_off_in_req: usize,
    write_len: usize,
) -> Result<usize, i32> {
    if write_len == 0 {
        return Ok(0);
    }
    if write_len < ZERO_COPY_CHUNK_MIN {
        // Fast path for unaligned `FOPEN_DIRECT_IO` 1 MiB splits (e.g., Linux 5.15 `max_pages=256`
        // splitting an unaligned 1 MiB user buffer into ~1020 KiB + ~4 KiB): append the contiguous
        // small tail directly into the 64 KiB spare headroom of `owned_chunks.last_mut()` in ~1 us,
        // re-forming an exact 4096-aligned 1 MiB chunk with zero extra iovec and zero pipeline stall!
        if has_dirty_flag.load(Ordering::Acquire) && write_len <= 64 * 1024 {
            let pool = GlobalWritePool::get();
            let mut guard = slot.inner.lock();
            if let Some(wb) = guard.as_mut() {
                if !wb.owned_chunks.is_empty()
                    && wb.owned_base_off + (wb.owned_total_len as i64) == offset
                {
                    if let Some(last) = wb.owned_chunks.last_mut() {
                        if last.abs_off + last.len + write_len <= last.buf.cap {
                            wb.iq.take_error()?;
                            let src = &in_buf.request_slice(payload_off_in_req + write_len)
                                [payload_off_in_req..];
                            unsafe {
                                std::ptr::copy_nonoverlapping(
                                    src.as_ptr(),
                                    last.buf.ptr.add(last.abs_off + last.len),
                                    write_len,
                                );
                            }
                            last.len += write_len;
                            wb.owned_total_len += write_len;
                            wb.fd = Some(fd.clone());
                            wb.last_write_ms = pool.touch_activity();
                            if wb.owned_total_len >= SLAB_SIZE {
                                wb.dispatch_owned_chunks(pool)?;
                            }
                            return Ok(write_len);
                        }
                    }
                }
            }
        }
        let data = &in_buf.request_slice(payload_off_in_req + write_len)[payload_off_in_req..];
        return buffered_write(slot, has_dirty_flag, fd, offset, data);
    }

    let pool = GlobalWritePool::get();
    let now_ms = pool.touch_activity();
    let mut guard = slot.inner.lock();
    let wb = guard.get_or_insert_with(|| Box::new(InodeWriteBuf::new(fd.clone(), now_ms)));
    wb.fd = Some(fd.clone());
    wb.last_write_ms = now_ms;
    wb.iq.take_error()?;
    has_dirty_flag.store(true, Ordering::Release);
    pool.register_dirty_slot(slot);

    if !wb.arena.is_empty() {
        wb.drain_arena_sync(pool)?;
    }
    if wb.active.is_some() {
        wb.dispatch_active_slab(pool, false)?;
    }

    // If existing zero-copy chunks are not contiguous with `offset`, dispatch them first
    if !wb.owned_chunks.is_empty()
        && (wb.owned_base_off + (wb.owned_total_len as i64) != offset
            || wb.owned_chunks.len() >= MAX_CHUNKS_PER_BATCH)
    {
        wb.dispatch_owned_chunks(pool)?;
    }

    // Acquire a warm replacement buffer BEFORE swapping out the worker's `in_buf`
    let Some(replacement) = pool.alloc_in_buf() else {
        // OOM fallback: write directly from `in_buf` without swapping
        wb.dispatch_owned_chunks(pool)?;
        wb.iq.wait_all();
        wb.iq.take_error()?;
        let data = &in_buf.request_slice(payload_off_in_req + write_len)[payload_off_in_req..];
        pwrite_all(fd.as_raw_fd(), data, offset)?;
        return Ok(write_len);
    };

    let taken = std::mem::replace(in_buf, replacement);
    if wb.owned_chunks.is_empty() {
        wb.owned_base_off = offset;
        wb.owned_total_len = 0;
    }
    wb.owned_chunks.push(OwnedChunk {
        buf: taken,
        abs_off: FUSE_IN_BUF_READ_START + payload_off_in_req,
        len: write_len,
    });
    wb.owned_total_len += write_len;

    if wb.owned_total_len >= SLAB_SIZE || wb.owned_chunks.len() >= MAX_CHUNKS_PER_BATCH {
        wb.dispatch_owned_chunks(pool)?;
    }
    Ok(write_len)
}

/// Append/coalesce a buffered write on `(write_buf_slot, has_dirty_flag)`.
pub fn buffered_write(
    slot: &Arc<WriteBufSlot>,
    has_dirty_flag: &AtomicBool,
    fd: &Arc<OwnedFd>,
    offset: i64,
    data: &[u8],
) -> Result<usize, i32> {
    if data.is_empty() {
        return Ok(0);
    }
    let pool = GlobalWritePool::get();
    let now_ms = pool.touch_activity();
    let mut guard = slot.inner.lock();
    let wb = guard.get_or_insert_with(|| Box::new(InodeWriteBuf::new(fd.clone(), now_ms)));
    wb.fd = Some(fd.clone());
    wb.last_write_ms = now_ms;
    wb.iq.take_error()?;
    has_dirty_flag.store(true, Ordering::Release);
    pool.register_dirty_slot(slot);

    let continues_owned = !wb.owned_chunks.is_empty()
        && wb.owned_base_off + (wb.owned_total_len as i64) == offset;
    if !wb.owned_chunks.is_empty() {
        wb.dispatch_owned_chunks(pool)?;
    }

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
    if is_4k_aligned && !continues_active && !continues_owned && !start_seq_at_zero {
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

    if data.len() < 65536 && !continues_active && !continues_owned && offset != 0 {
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
    slot: &Arc<WriteBufSlot>,
    has_dirty_flag: &AtomicBool,
) -> Result<(), i32> {
    flush_inode_sync_ex(slot, has_dirty_flag, false).map(|_| ())
}

fn drain_local_wb(
    wb: &mut InodeWriteBuf,
    pool: &GlobalWritePool,
) -> (Result<(), i32>, usize) {
    wb.iq.wait_all();
    let mut err = wb.iq.take_error();
    let mut flushed_local_bytes = 0usize;
    // Take and release the fd handle at the end of flush so an idle keep_box buffer
    // NEVER holds onto an `OwnedFd` / OFD F_RDLCK lock after `fsync()` + `close()`!
    let fd_opt = wb.fd.take();

    if !wb.owned_chunks.is_empty() {
        let chunks = std::mem::take(&mut wb.owned_chunks);
        let offset = wb.owned_base_off;
        let total = wb.owned_total_len;
        wb.owned_total_len = 0;
        flushed_local_bytes += total;
        let res = match fd_opt.as_ref() {
            Some(fd) => pwritev_owned_chunks(fd.as_raw_fd(), &chunks, offset),
            None => Err(libc::EBADF),
        };
        for c in chunks {
            pool.recycle_in_buf(c.buf);
        }
        if let Err(e) = res {
            if err.is_ok() {
                err = Err(e);
            }
        }
    }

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
        let mut uring = if arena.len() >= 16 {
            pool.borrow_sync_uring()
        } else {
            None
        };
        let res = match fd_opt.as_ref() {
            Some(fd) => arena.flush_to_fd_and_recycle(fd.as_raw_fd(), pool, &mut uring),
            None => Err(libc::EBADF),
        };
        pool.return_sync_uring(uring);
        if let Err(e) = res {
            if err.is_ok() {
                err = Err(e);
            }
        }
    }
    (err, flushed_local_bytes)
}

/// Synchronously drain all dirty bytes, returning how many unqueued bytes were flushed synchronously.
/// When `keep_box == true` (`op_fsync`), retains the `InodeWriteBuf` allocation to avoid malloc/free churn.
pub fn flush_inode_sync_ex(
    slot: &Arc<WriteBufSlot>,
    has_dirty_flag: &AtomicBool,
    keep_box: bool,
) -> Result<usize, i32> {
    if !has_dirty_flag.load(Ordering::Acquire) {
        return Ok(0);
    }
    let pool = GlobalWritePool::get();
    let mut guard = slot.inner.lock();

    let (first_err, flushed_local_bytes) = if keep_box {
        let Some(wb) = guard.as_mut() else {
            has_dirty_flag.store(false, Ordering::Release);
            return Ok(0);
        };
        drain_local_wb(wb, pool)
    } else {
        let Some(mut wb) = guard.take() else {
            has_dirty_flag.store(false, Ordering::Release);
            return Ok(0);
        };
        drain_local_wb(&mut wb, pool)
    };

    has_dirty_flag.store(false, Ordering::Release);
    first_err.map(|_| flushed_local_bytes)
}

/// Drop any clean `keep_box`-retained `InodeWriteBuf` allocation on final handle release.
pub fn drop_clean_writebuf(slot: &Arc<WriteBufSlot>, has_dirty_flag: &AtomicBool) {
    if !has_dirty_flag.load(Ordering::Acquire) {
        let mut guard = slot.inner.lock();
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
        let slot = Arc::new(WriteBufSlot::new());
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
    fn test_writebuf_zero_copy_inbuf_swap_and_pwritev() {
        let path = std::env::temp_dir().join(format!("arcio_wb_zc_{}", uuid::Uuid::new_v4()));
        let f = OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        let fd_arc: Arc<OwnedFd> = Arc::new(f.into());
        let slot = Arc::new(WriteBufSlot::new());
        let dirty = AtomicBool::new(false);

        let mut in_buf = alloc_in_buf();
        let hdr_len = std::mem::size_of::<FuseInHeader>() + std::mem::size_of::<FuseWriteIn>();
        // Verify payload starts at exact 4096-byte page boundary
        assert_eq!((FUSE_IN_BUF_READ_START + hdr_len) % PAGE_SIZE, 0);

        let total = 6 * 1024 * 1024usize; // 6 x 1 MiB -> triggers 1 async 4 MiB pwritev + 2 MiB tail flush
        let mut expected = vec![0u8; total];
        for i in 0..6usize {
            let pat = ((i * 53 + 7) & 0xFF) as u8;
            let off = i * 1024 * 1024;
            expected[off..off + 1024 * 1024].fill(pat);
            let req = in_buf.read_slice_mut();
            req[hdr_len..hdr_len + 1024 * 1024].fill(pat);
            let old_ptr = in_buf.ptr;
            let n = buffered_write_inbuf(
                &slot,
                &dirty,
                &fd_arc,
                off as i64,
                &mut in_buf,
                hdr_len,
                1024 * 1024,
            )
            .unwrap();
            assert_eq!(n, 1024 * 1024);
            assert_ne!(in_buf.ptr, old_ptr, "in_buf must be zero-copy swapped");
        }
        recycle_in_buf(in_buf);

        flush_inode_sync(&slot, &dirty).unwrap();
        assert!(!dirty.load(Ordering::Acquire));
        let on_disk = std::fs::read(&path).unwrap();
        assert_eq!(on_disk, expected);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn test_writebuf_periodic_sync_flushes_stale_partial_buffer() {
        let path = std::env::temp_dir().join(format!("arcio_wb_psync_{}", uuid::Uuid::new_v4()));
        let f = OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        let fd_arc: Arc<OwnedFd> = Arc::new(f.into());
        let slot = Arc::new(WriteBufSlot::new());
        let dirty = AtomicBool::new(false);

        let payload = vec![0xCDu8; 128 * 1024];
        buffered_write(&slot, &dirty, &fd_arc, 0, &payload).unwrap();
        // Force a periodic_sync pass with 0ms max age -> must dispatch asynchronously to backing fd!
        let dispatched = GlobalWritePool::get().run_periodic_sync_pass(0);
        assert!(dispatched >= 1);
        // Wait for background flusher to finish, then verify data landed on disk even BEFORE close/fsync
        {
            let g = slot.inner.lock();
            if let Some(wb) = g.as_ref() {
                wb.iq.wait_all();
            }
        }
        assert_eq!(std::fs::read(&path).unwrap(), payload);
        flush_inode_sync(&slot, &dirty).unwrap();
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
        let slot = Arc::new(WriteBufSlot::new());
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
        let slot = Arc::new(WriteBufSlot::new());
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
        assert!(slot.inner.lock().is_some(), "keep_box retains Box<InodeWriteBuf>");

        // `op_release` calls `drop_clean_writebuf` to free the retained Box allocation
        drop_clean_writebuf(&slot, &dirty);
        assert!(slot.inner.lock().is_none());

        assert_eq!(std::fs::read(&path).unwrap(), b"hello-fsync-release");
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn test_writebuf_unaligned_split_tail_coalesces_in_place() {
        let path = std::env::temp_dir().join(format!("arcio_wb_split_{}", uuid::Uuid::new_v4()));
        let f = OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        let fd_arc: Arc<OwnedFd> = Arc::new(f.into());
        let slot = Arc::new(WriteBufSlot::new());
        let dirty = AtomicBool::new(false);

        let hdr_skip =
            std::mem::size_of::<FuseInHeader>() + std::mem::size_of::<FuseWriteIn>();
        let head_len = 1020 * 1024usize;
        let tail_len = 4 * 1024usize;
        let mut expected = Vec::with_capacity(6 * (head_len + tail_len));
        let mut in_buf = alloc_in_buf();
        let mut off = 0i64;

        for i in 0..6u8 {
            let b_head = i.wrapping_mul(13).wrapping_add(1);
            let b_tail = i.wrapping_mul(13).wrapping_add(2);
            in_buf.read_slice_mut()[hdr_skip..hdr_skip + head_len].fill(b_head);
            expected.extend(std::iter::repeat_n(b_head, head_len));
            assert_eq!(
                buffered_write_inbuf(&slot, &dirty, &fd_arc, off, &mut in_buf, hdr_skip, head_len)
                    .unwrap(),
                head_len
            );
            off += head_len as i64;

            in_buf.read_slice_mut()[hdr_skip..hdr_skip + tail_len].fill(b_tail);
            expected.extend(std::iter::repeat_n(b_tail, tail_len));
            assert_eq!(
                buffered_write_inbuf(&slot, &dirty, &fd_arc, off, &mut in_buf, hdr_skip, tail_len)
                    .unwrap(),
                tail_len
            );
            off += tail_len as i64;

            // After pair #0 (1 MiB total), verify the split tail merged in-place into 1 exact 1 MiB chunk!
            if i == 0 {
                let g = slot.inner.lock();
                let wb = g.as_ref().unwrap();
                assert_eq!(wb.owned_chunks.len(), 1);
                assert_eq!(wb.owned_chunks[0].len, head_len + tail_len);
                assert_eq!(wb.owned_total_len, head_len + tail_len);
                assert!(wb.active.is_none());
            }
        }
        recycle_in_buf(in_buf);
        flush_inode_sync(&slot, &dirty).unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), expected);
        let _ = std::fs::remove_file(&path);
    }
}
