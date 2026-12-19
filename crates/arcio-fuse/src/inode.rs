use arcio_common::TierSpec;
use dashmap::DashMap;
use parking_lot::{Condvar, Mutex, RwLock};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::ffi::CString;
use std::os::unix::io::{AsRawFd, IntoRawFd, OwnedFd, RawFd};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

pub type DirEntryTuple = (u64, i64, u8, Vec<u8>);

const INODE_INDEX_SHARDS: usize = 64;
const INODE_UNLINKED_BIT: u32 = 1u32 << 31;
const INODE_OPEN_COUNT_MASK: u32 = !INODE_UNLINKED_BIT;

#[inline]
fn dev_ino_shard(dev: u64, ino: u64) -> usize {
    let h = dev.rotate_left(17) ^ ino.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    ((h ^ (h >> 32)) as usize) & (INODE_INDEX_SHARDS - 1)
}

#[inline]
pub fn stat_ctime_key(st: &libc::stat) -> u64 {
    #[allow(clippy::unnecessary_cast)]
    let sec = (st.st_ctime as u64).wrapping_mul(1_000_000_000);
    #[allow(clippy::unnecessary_cast)]
    let nsec = st.st_ctime_nsec as u64;
    sec.wrapping_add(nsec).max(1)
}

/// Compact Inode entry tracked in memory while referenced by the kernel VFS (`lookup_cnt > 0`).
pub struct InodeEntry {
    pub nodeid: u64,
    pub dev: AtomicU64,
    pub ino: AtomicU64,
    /// Reference-counted `O_PATH | O_NOFOLLOW | O_CLOEXEC` backing fd (zero use-after-close / FD reuse)
    opath_fd: RwLock<Arc<OwnedFd>>,
    pub lookup_cnt: AtomicU64,
    pub is_trash_tree: AtomicBool,
    pub is_pinned: AtomicBool,
    /// Fast-path indicator synchronized inside `tier.write()`
    pub has_tier: AtomicBool,
    /// True when `(parent_nodeid, name)` is indexed in `InodeTable::special_parents` (symlinks & cold stubs only)
    pub is_special_parent: AtomicBool,
    /// Fast-path indicator set when `write_buf` holds un-flushed dirty data
    pub has_dirty_writebuf: AtomicBool,
    /// Adaptive hint set when `fsync()` flushes `<= 16 KiB`, routing tiny sync writes directly to `pwrite`
    pub sync_write_hint: AtomicBool,
    /// Per-inode authoritative size tracker (prevents multi-handle quota double-count / truncate drift)
    pub last_known_size: AtomicI64,
    /// Cached ctime key (`sec * 1e9 + nsec`, non-zero when valid) allowing 0-getxattr cold stub re-lookups
    pub cached_ctime_ns: AtomicU64,
    /// Per-inode serialization lock for cold hydration / truncation / tiering transitions
    pub hydrate_lock: Mutex<()>,
    /// Cached st_mode & st_gid (avoids extra parent fstat on create/mkdir/mknod/symlink)
    pub cached_mode: AtomicU32,
    pub cached_gid: AtomicU32,
    /// Active lazy read-only open handle count + shared lazily opened `(O_RDONLY fd, has_ofd_rdlock)`
    pub open_lazy_readers: AtomicU32,
    /// Active hot open handle count (bits 0..30) + deferred-unlink bit (bit 31) for exact open-unlinked quota release
    pub open_state: AtomicU32,
    pub cached_ro_fd: Mutex<Option<(Arc<OwnedFd>, bool)>>,
    /// Optional userspace coalescing write-behind buffer (`None` on idle / read-only inodes = 0 extra RAM)
    pub write_buf: Mutex<Option<Box<crate::writebuf::InodeWriteBuf>>>,
    /// Cached cold tier spec (None = hot file; Some = cold stub)
    pub tier: RwLock<Option<TierSpec>>,
    /// Cached last known (parent_nodeid, name) for symlink utimensat / hydration rename
    pub parent_name: RwLock<Option<(u64, CString)>>,
}

impl InodeEntry {
    /// Acquire a ref-counted handle to the current `O_PATH` fd; OS fd stays alive until all holders drop.
    #[inline]
    pub fn fd_guard(&self) -> Arc<OwnedFd> {
        self.opath_fd.read().clone()
    }

    #[inline]
    pub fn dev_val(&self) -> u64 {
        self.dev.load(Ordering::Acquire)
    }

    #[inline]
    pub fn ino_val(&self) -> u64 {
        self.ino.load(Ordering::Acquire)
    }

    #[inline]
    pub fn is_trash(&self) -> bool {
        self.is_trash_tree.load(Ordering::Acquire)
    }

    #[inline]
    pub fn set_trash(&self, v: bool) {
        self.is_trash_tree.store(v, Ordering::Release);
    }

    #[inline]
    pub fn pinned(&self) -> bool {
        self.is_pinned.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn set_pinned(&self, v: bool) {
        self.is_pinned.store(v, Ordering::Relaxed);
    }

    #[inline]
    pub fn update_mode_gid(&self, mode: u32, gid: u32) {
        self.cached_mode.store(mode, Ordering::Relaxed);
        self.cached_gid.store(gid, Ordering::Relaxed);
    }

    /// Update `tier` and `has_tier` atomically under the write lock (short-circuits in 0 locks when already hot).
    #[inline]
    pub fn set_tier(&self, tier: Option<TierSpec>) {
        if tier.is_none() && !self.has_tier.load(Ordering::Acquire) {
            return;
        }
        let is_some = tier.is_some();
        let mut g = self.tier.write();
        self.has_tier.store(is_some, Ordering::Release);
        *g = tier;
        self.cached_ctime_ns.store(0, Ordering::Release);
        if is_some {
            *self.cached_ro_fd.lock() = None;
        }
    }

    /// Safely swap the backing `O_PATH` fd; previous fd closes only after all in-flight holders drop.
    pub fn replace_fd(&self, new_fd: OwnedFd) {
        {
            let mut g = self.opath_fd.write();
            *g = Arc::new(new_fd);
        }
        // Clear cached_ro_fd AFTER swapping opath_fd so concurrent get_or_open_ro_fd checks detect the swap
        *self.cached_ro_fd.lock() = None;
    }

    /// Lazily open or reuse a shared `O_RDONLY` backing FD for `HotLazyRead` handles.
    pub fn get_or_open_ro_fd(&self, need_ofd_lock: bool) -> Result<Arc<OwnedFd>, i32> {
        {
            let mut g = self.cached_ro_fd.lock();
            if let Some((ref fd, ref mut has_lock)) = *g {
                if need_ofd_lock && !*has_lock {
                    #[allow(clippy::unnecessary_cast)]
                    if crate::sys::try_ofd_lock(fd.as_raw_fd(), libc::F_RDLCK as i16).is_ok() {
                        *has_lock = true;
                    }
                }
                return Ok(fd.clone());
            }
        }
        let opath = self.fd_guard();
        let opened = crate::sys::open_proc_fd_owned(opath.as_raw_fd(), libc::O_RDONLY)?;
        let mut got_lock = false;
        if need_ofd_lock {
            #[allow(clippy::unnecessary_cast)]
            if crate::sys::try_ofd_lock(opened.as_raw_fd(), libc::F_RDLCK as i16).is_ok() {
                got_lock = true;
            }
        }
        let arc_fd = Arc::new(opened);
        let mut g = self.cached_ro_fd.lock();
        if let Some((ref existing, ref mut has_lock)) = *g {
            if need_ofd_lock && !*has_lock {
                #[allow(clippy::unnecessary_cast)]
                if crate::sys::try_ofd_lock(existing.as_raw_fd(), libc::F_RDLCK as i16).is_ok() {
                    *has_lock = true;
                }
            }
            return Ok(existing.clone());
        }
        // Only cache if opath_fd was NOT replaced and inode was NOT tiered while open was in flight!
        let still_same_opath = Arc::ptr_eq(&opath, &*self.opath_fd.read());
        if still_same_opath
            && !self.has_tier.load(Ordering::Acquire)
            && self.open_lazy_readers.load(Ordering::Acquire) > 0
        {
            *g = Some((arc_fd.clone(), got_lock));
        }
        Ok(arc_fd)
    }

    /// Materialize the lazy `O_RDONLY` FD before `unlink` / overwrite `rename` so `open-unlinked` readers keep an active kernel `struct file`.
    #[inline]
    pub fn materialize_ro_before_unlink(&self) {
        if self.open_lazy_readers.load(Ordering::Acquire) > 0 {
            let _ = self.get_or_open_ro_fd(false);
        }
    }

    #[inline]
    pub fn release_lazy_reader(&self) {
        let prev = self
            .open_lazy_readers
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |c| {
                Some(c.saturating_sub(1))
            })
            .unwrap_or(0);
        if prev <= 1 {
            let mut g = self.cached_ro_fd.lock();
            if self.open_lazy_readers.load(Ordering::Acquire) == 0 {
                *g = None;
            }
        }
    }

    #[inline]
    pub fn inc_open_handle(&self) {
        self.open_state.fetch_add(1, Ordering::AcqRel);
    }

    /// Decrement open hot handle count; returns `true` iff this was the LAST open handle on an unlinked inode.
    #[inline]
    pub fn dec_open_handle_and_take_unlinked(&self) -> bool {
        let prev = self.open_state.fetch_sub(1, Ordering::AcqRel);
        prev == (INODE_UNLINKED_BIT | 1)
    }

    /// Mark inode unlinked (`st_nlink == 0`). Returns `true` iff quota should be credited immediately
    /// (no open hot handles exist and not already marked unlinked); returns `false` if an active open handle
    /// will release the authoritative final size when closed in `op_release`.
    #[inline]
    pub fn mark_unlinked_and_check_immediate_credit(&self) -> bool {
        let prev = self.open_state.fetch_or(INODE_UNLINKED_BIT, Ordering::AcqRel);
        (prev & INODE_UNLINKED_BIT) == 0 && (prev & INODE_OPEN_COUNT_MASK) == 0
    }
}

/// Active open file handle (`fh`)
pub struct FileHandle {
    pub fh: u64,
    pub nodeid: u64,
    pub inode: Option<Arc<InodeEntry>>,
    pub flags: u32,
    pub kind: FileHandleKind,
    pub is_writable_passthrough: bool,
    pub backing_id: Option<i32>,
    pub lock_owner: AtomicU64,
    pub last_read_end: AtomicU64,
    pub seq_hits: AtomicU32,
}

pub enum FileHandleKind {
    /// Real open backing fd on GPFS (shared via `Arc<OwnedFd>` so async write-behind flushers hold a live ref)
    Hot {
        fd: Arc<OwnedFd>,
        holds_ofd_rdlock: bool,
    },
    /// Zero-syscall lazy read-only handle for hot files (avoids `open`+`fstat`+`F_OFD_SETLK`+`close` on VFS page-cache hits!)
    HotLazyRead {
        inode: Arc<InodeEntry>,
        parent_nodeid: u64,
    },
    /// Cold stub opened read-only (holds ref-counted backing `O_PATH` fd + precomputed S3 key)
    ColdRead {
        spec: TierSpec,
        parent_ino: u64,
        backing_opath: Arc<OwnedFd>,
        s3_key: Option<Arc<str>>,
    },
    /// Virtual `/.arc_stats` live snapshot
    VirtualStats { snapshot: Vec<u8> },
}

/// Open directory stream handle (`dh`)
pub struct DirHandle {
    pub dh: u64,
    pub nodeid: u64,
    pub stream: Mutex<DirStream>,
}

pub struct DirStream {
    dir_ptr: *mut libc::DIR,
    last_off: i64,
}

unsafe impl Send for DirStream {}

impl DirStream {
    pub fn open_from_opath(opath_fd: RawFd) -> Result<Self, i32> {
        #[cfg(target_os = "linux")]
        let fd = crate::sys::open_proc_fd_owned(opath_fd, libc::O_RDONLY | libc::O_DIRECTORY)?;
        #[cfg(not(target_os = "linux"))]
        let fd = crate::sys::openat2_no_symlinks_owned(
            opath_fd,
            c".",
            (libc::O_RDONLY | libc::O_DIRECTORY) as u64,
            0,
        )?;
        let raw = fd.into_raw_fd();
        let ptr = unsafe { libc::fdopendir(raw) };
        if ptr.is_null() {
            let e = crate::sys::last_errno();
            unsafe { libc::close(raw) };
            return Err(e);
        }
        Ok(Self {
            dir_ptr: ptr,
            last_off: 0,
        })
    }

    pub fn fsync(&self) -> Result<(), i32> {
        let fd = unsafe { libc::dirfd(self.dir_ptr) };
        if fd < 0 {
            return Err(crate::sys::last_errno());
        }
        if unsafe { libc::fsync(fd) } == 0 {
            Ok(())
        } else {
            Err(crate::sys::last_errno())
        }
    }

    pub fn seek_if_needed(&mut self, offset: i64) {
        if offset == 0 {
            unsafe { libc::rewinddir(self.dir_ptr) };
            self.last_off = 0;
        } else if offset != self.last_off {
            unsafe { libc::seekdir(self.dir_ptr, offset as libc::c_long) };
            self.last_off = offset;
        }
    }

    pub fn next_entry(&mut self) -> Result<Option<DirEntryTuple>, i32> {
        unsafe {
            *errno_location() = 0;
            let ent = libc::readdir(self.dir_ptr);
            if ent.is_null() {
                let err = *errno_location();
                if err != 0 {
                    return Err(err);
                }
                return Ok(None);
            }
            let ino = (*ent).d_ino as u64;
            #[cfg(target_os = "linux")]
            let off = (*ent).d_off as i64;
            #[cfg(not(target_os = "linux"))]
            let off = (*ent).d_seekoff as i64;
            let dtype = (*ent).d_type;
            let name = std::ffi::CStr::from_ptr((*ent).d_name.as_ptr())
                .to_bytes()
                .to_vec();
            self.last_off = off;
            Ok(Some((ino, off, dtype, name)))
        }
    }
}

impl Drop for DirStream {
    fn drop(&mut self) {
        if !self.dir_ptr.is_null() {
            unsafe { libc::closedir(self.dir_ptr) };
            self.dir_ptr = std::ptr::null_mut();
        }
    }
}

#[cfg(target_os = "linux")]
unsafe fn errno_location() -> *mut libc::c_int {
    libc::__errno_location()
}

#[cfg(not(target_os = "linux"))]
unsafe fn errno_location() -> *mut libc::c_int {
    libc::__error()
}

/// Serializable inode record for SCM_RIGHTS / memfd hot upgrade handoff
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SerializedInode {
    pub nodeid: u64,
    pub dev: u64,
    pub ino: u64,
    pub lookup_cnt: u64,
    pub is_trash_tree: bool,
    pub rel_path: Option<String>,
    #[serde(default)]
    pub is_pinned: bool,
}

#[derive(Debug, Clone, Copy)]
pub struct LockReq {
    pub nodeid: u64,
    pub owner: u64,
    pub start: u64,
    pub end: u64,
    pub typ: u32,
    pub pid: u32,
    pub is_flock: bool,
}

#[derive(Debug, Clone)]
pub struct RangeLock {
    pub owner: u64,
    pub start: u64,
    pub end: u64,
    pub typ: u32,
    pub pid: u32,
}

#[derive(Default)]
struct LockState {
    posix: HashMap<u64, Vec<RangeLock>>,
    flock: HashMap<u64, Vec<RangeLock>>,
    interrupted: HashSet<u64>,
    shutting_down: bool,
}

/// Separate POSIX byte-range & BSD `flock` lock tables with interruptible Condvar wait (no busy-spin deadlock).
#[derive(Default)]
pub struct LockTable {
    active_count: AtomicUsize,
    state: Mutex<LockState>,
    cv: Condvar,
}

impl LockTable {
    pub fn getlk(&self, req: LockReq) -> Option<RangeLock> {
        if self.active_count.load(Ordering::Acquire) == 0 || req.start > req.end {
            return None;
        }
        let g = self.state.lock();
        let table = if req.is_flock { &g.flock } else { &g.posix };
        let list = table.get(&req.nodeid)?;
        for l in list {
            if l.owner == req.owner {
                continue;
            }
            if l.end >= req.start
                && req.end >= l.start
                && (req.typ == libc::F_WRLCK as u32 || l.typ == libc::F_WRLCK as u32)
            {
                return Some(l.clone());
            }
        }
        None
    }

    pub fn setlk(&self, req: LockReq) -> Result<(), i32> {
        if req.start > req.end {
            return Err(libc::EINVAL);
        }
        let mut g = self.state.lock();
        let res = Self::apply_setlk_locked(&mut g, req);
        if res.is_ok() {
            self.active_count
                .store(g.posix.len() + g.flock.len(), Ordering::Release);
            if req.typ == libc::F_UNLCK as u32 {
                self.cv.notify_all();
            }
        }
        res
    }

    /// Blocking `FUSE_SETLKW` with `FUSE_INTERRUPT` and graceful session shutdown support.
    pub fn setlk_blocking(&self, req: LockReq, unique: u64) -> Result<(), i32> {
        if req.start > req.end {
            return Err(libc::EINVAL);
        }
        let mut g = self.state.lock();
        loop {
            if g.interrupted.remove(&unique) || g.shutting_down {
                return Err(libc::EINTR);
            }
            match Self::apply_setlk_locked(&mut g, req) {
                Ok(()) => {
                    self.active_count
                        .store(g.posix.len() + g.flock.len(), Ordering::Release);
                    if req.typ == libc::F_UNLCK as u32 {
                        self.cv.notify_all();
                    }
                    return Ok(());
                }
                Err(libc::EAGAIN) => {
                    let _ = self.cv.wait_for(&mut g, Duration::from_millis(50));
                }
                Err(e) => return Err(e),
            }
        }
    }

    pub fn interrupt(&self, unique: u64) {
        let mut g = self.state.lock();
        if g.interrupted.len() > 8192 {
            g.interrupted.clear();
        }
        g.interrupted.insert(unique);
        self.cv.notify_all();
    }

    pub fn wake_for_shutdown(&self) {
        let mut g = self.state.lock();
        g.shutting_down = true;
        self.cv.notify_all();
    }

    pub fn reset_shutdown(&self) {
        let mut g = self.state.lock();
        g.shutting_down = false;
    }

    pub fn release_owner(&self, nodeid: u64, owner: u64) {
        if self.active_count.load(Ordering::Acquire) == 0 {
            return;
        }
        let mut g = self.state.lock();
        let mut released = false;
        if let Some(list) = g.posix.get_mut(&nodeid) {
            let before = list.len();
            list.retain(|l| l.owner != owner);
            if list.len() != before {
                released = true;
            }
            if list.is_empty() {
                g.posix.remove(&nodeid);
            }
        }
        if let Some(list) = g.flock.get_mut(&nodeid) {
            let before = list.len();
            list.retain(|l| l.owner != owner);
            if list.len() != before {
                released = true;
            }
            if list.is_empty() {
                g.flock.remove(&nodeid);
            }
        }
        if released {
            self.active_count
                .store(g.posix.len() + g.flock.len(), Ordering::Release);
            self.cv.notify_all();
        }
    }

    fn apply_setlk_locked(g: &mut LockState, req: LockReq) -> Result<(), i32> {
        let table = if req.is_flock {
            &mut g.flock
        } else {
            &mut g.posix
        };
        let list = table.entry(req.nodeid).or_default();

        if req.typ == libc::F_UNLCK as u32 {
            let mut next = Vec::with_capacity(list.len());
            for l in list.drain(..) {
                if l.owner != req.owner || l.end < req.start || l.start > req.end {
                    next.push(l);
                } else {
                    if l.start < req.start {
                        let mut left = l.clone();
                        left.end = req.start - 1;
                        next.push(left);
                    }
                    if l.end > req.end {
                        let mut right = l.clone();
                        right.start = req.end + 1;
                        next.push(right);
                    }
                }
            }
            *list = next;
            if list.is_empty() {
                table.remove(&req.nodeid);
            }
            return Ok(());
        }

        // Check conflict with other owners in the SAME lock domain (POSIX vs flock kept independent)
        for l in list.iter() {
            if l.owner == req.owner {
                continue;
            }
            if l.end >= req.start
                && req.end >= l.start
                && (req.typ == libc::F_WRLCK as u32 || l.typ == libc::F_WRLCK as u32)
            {
                return Err(libc::EAGAIN);
            }
        }

        let mut next = Vec::with_capacity(list.len() + 2);
        for l in list.drain(..) {
            if l.owner != req.owner || l.end < req.start || l.start > req.end {
                next.push(l);
            } else {
                if l.start < req.start {
                    let mut left = l.clone();
                    left.end = req.start - 1;
                    next.push(left);
                }
                if l.end > req.end {
                    let mut right = l.clone();
                    right.start = req.end + 1;
                    next.push(right);
                }
            }
        }
        next.push(RangeLock {
            owner: req.owner,
            start: req.start,
            end: req.end,
            typ: req.typ,
            pid: req.pid,
        });
        *list = next;
        Ok(())
    }
}

pub struct InodeInsertSpec {
    pub dev: u64,
    pub ino: u64,
    pub opath_fd: OwnedFd,
    pub size: i64,
    pub ctime_ns: u64,
    pub is_trash_tree: bool,
    pub is_pinned: bool,
    pub tier: Option<TierSpec>,
    pub parent_name: Option<(u64, CString)>,
}

/// Manages active FUSE Inodes, hardlink reverse lookup `(dev, ino) -> nodeid`, and open handles.
pub struct InodeTable {
    pub by_nodeid: DashMap<u64, Arc<InodeEntry>>,
    pub by_dev_ino: DashMap<(u64, u64), u64>,
    /// 64-way sharded mutation locks eliminating global serialization across 32 FUSE workers.
    shards: [Mutex<()>; INODE_INDEX_SHARDS],
    next_nodeid: AtomicU64,
    /// Reverse `(parent_nodeid, name) -> nodeid` index populated ONLY for symlinks & cold stubs
    /// (allows same-dir `op_rename` on hot files to skip post-rename `fstatat` with 0 syscalls & 0 DashMap overhead).
    special_parents: DashMap<(u64, Vec<u8>), u64>,
    special_parent_count: AtomicU64,
    pub files: DashMap<u64, Arc<FileHandle>>,
    pub dirs: DashMap<u64, Arc<DirHandle>>,
    next_fh: AtomicU64,
    pub locks: LockTable,
}

impl InodeTable {
    pub fn new(
        root_fd: OwnedFd,
        root_dev: u64,
        root_ino: u64,
        trash_fd: OwnedFd,
        trash_dev: u64,
        trash_ino: u64,
    ) -> Self {
        let tbl = Self {
            by_nodeid: DashMap::with_shard_amount(64),
            by_dev_ino: DashMap::with_shard_amount(64),
            shards: std::array::from_fn(|_| Mutex::new(())),
            next_nodeid: AtomicU64::new(crate::abi::ARC_FIRST_DYNAMIC_NODEID),
            special_parents: DashMap::with_shard_amount(16),
            special_parent_count: AtomicU64::new(0),
            files: DashMap::with_shard_amount(64),
            dirs: DashMap::with_shard_amount(32),
            next_fh: AtomicU64::new(1),
            locks: LockTable::default(),
        };
        let root = Arc::new(InodeEntry {
            nodeid: crate::abi::FUSE_ROOT_ID,
            dev: AtomicU64::new(root_dev),
            ino: AtomicU64::new(root_ino),
            opath_fd: RwLock::new(Arc::new(root_fd)),
            lookup_cnt: AtomicU64::new(1),
            is_trash_tree: AtomicBool::new(false),
            is_pinned: AtomicBool::new(false),
            has_tier: AtomicBool::new(false),
            is_special_parent: AtomicBool::new(false),
            has_dirty_writebuf: AtomicBool::new(false),
            sync_write_hint: AtomicBool::new(false),
            last_known_size: AtomicI64::new(0),
            cached_ctime_ns: AtomicU64::new(0),
            hydrate_lock: Mutex::new(()),
            cached_mode: AtomicU32::new(0),
            cached_gid: AtomicU32::new(0),
            open_lazy_readers: AtomicU32::new(0),
            open_state: AtomicU32::new(0),
            cached_ro_fd: Mutex::new(None),
            write_buf: Mutex::new(None),
            tier: RwLock::new(None),
            parent_name: RwLock::new(None),
        });
        tbl.by_nodeid.insert(crate::abi::FUSE_ROOT_ID, root);
        tbl.by_dev_ino
            .insert((root_dev, root_ino), crate::abi::FUSE_ROOT_ID);

        let trash = Arc::new(InodeEntry {
            nodeid: crate::abi::ARC_TRASH_NODEID,
            dev: AtomicU64::new(trash_dev),
            ino: AtomicU64::new(trash_ino),
            opath_fd: RwLock::new(Arc::new(trash_fd)),
            lookup_cnt: AtomicU64::new(1),
            is_trash_tree: AtomicBool::new(true),
            is_pinned: AtomicBool::new(false),
            has_tier: AtomicBool::new(false),
            is_special_parent: AtomicBool::new(false),
            has_dirty_writebuf: AtomicBool::new(false),
            sync_write_hint: AtomicBool::new(false),
            last_known_size: AtomicI64::new(0),
            cached_ctime_ns: AtomicU64::new(0),
            hydrate_lock: Mutex::new(()),
            cached_mode: AtomicU32::new(0),
            cached_gid: AtomicU32::new(0),
            open_lazy_readers: AtomicU32::new(0),
            open_state: AtomicU32::new(0),
            cached_ro_fd: Mutex::new(None),
            write_buf: Mutex::new(None),
            tier: RwLock::new(None),
            parent_name: RwLock::new(None),
        });
        tbl.by_nodeid.insert(crate::abi::ARC_TRASH_NODEID, trash);
        tbl.by_dev_ino
            .insert((trash_dev, trash_ino), crate::abi::ARC_TRASH_NODEID);

        tbl
    }

    #[inline]
    pub fn get(&self, nodeid: u64) -> Option<Arc<InodeEntry>> {
        self.by_nodeid.get(&nodeid).map(|e| e.value().clone())
    }

    #[inline]
    pub fn find_by_dev_ino(&self, dev: u64, ino: u64) -> Option<Arc<InodeEntry>> {
        let nid = self.by_dev_ino.get(&(dev, ino)).map(|v| *v)?;
        let ent = self.by_nodeid.get(&nid).map(|e| e.value().clone())?;
        if ent.lookup_cnt.load(Ordering::Acquire) > 0
            && ent.dev_val() == dev
            && ent.ino_val() == ino
        {
            Some(ent)
        } else {
            None
        }
    }

    /// Increment `lookup_cnt` on an already-fetched `InodeEntry` without resurrecting forgotten entries.
    #[inline]
    pub fn try_bump_lookup(&self, ent: &InodeEntry) -> bool {
        ent.lookup_cnt
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                if cur > 0 {
                    Some(cur + 1)
                } else {
                    None
                }
            })
            .is_ok()
    }

    /// Track a symlink or cold stub's `(parent_nodeid, name)` so same-dir `op_rename` updates it in 0 syscalls.
    pub fn track_special_parent(&self, ent: &InodeEntry, parent_id: u64, name: &[u8]) {
        {
            let mut pn_w = ent.parent_name.write();
            if ent.is_special_parent.load(Ordering::Acquire) {
                if let Some((old_pid, ref old_cname)) = *pn_w {
                    let old_bytes = old_cname.as_bytes();
                    if (old_pid != parent_id || old_bytes != name)
                        && self
                            .special_parents
                            .remove_if(&(old_pid, old_bytes.to_vec()), |_, &v| v == ent.nodeid)
                            .is_some()
                    {
                        self.special_parent_count.fetch_sub(1, Ordering::Relaxed);
                    }
                }
            }
            let same = pn_w
                .as_ref()
                .map(|(pid, c)| *pid == parent_id && c.as_bytes() == name)
                .unwrap_or(false);
            if !same {
                if let Ok(cname) = CString::new(name) {
                    *pn_w = Some((parent_id, cname));
                }
            }
        }
        if self
            .special_parents
            .insert((parent_id, name.to_vec()), ent.nodeid)
            .is_none()
        {
            self.special_parent_count.fetch_add(1, Ordering::Relaxed);
        }
        ent.is_special_parent.store(true, Ordering::Release);
    }

    /// Remove a tracked symlink or cold stub from `special_parents` (0 DashMap ops for normal hot files).
    #[inline]
    pub fn untrack_special_parent(&self, ent: &InodeEntry) {
        if !ent.is_special_parent.swap(false, Ordering::AcqRel) {
            return;
        }
        if let Some((pid, ref cname)) = *ent.parent_name.read() {
            if self
                .special_parents
                .remove_if(&(pid, cname.as_bytes().to_vec()), |_, &v| v == ent.nodeid)
                .is_some()
            {
                self.special_parent_count.fetch_sub(1, Ordering::Relaxed);
            }
        }
    }

    /// Update a tracked symlink or cold stub on `rename` in 0 syscalls (0 DashMap ops when no special inodes exist).
    #[inline]
    pub fn rename_special_parent(
        &self,
        old_pid: u64,
        old_name: &[u8],
        new_pid: u64,
        new_name: &[u8],
    ) {
        if self.special_parent_count.load(Ordering::Relaxed) == 0 {
            return;
        }
        if let Some((_, nid)) = self.special_parents.remove(&(old_pid, old_name.to_vec())) {
            self.special_parent_count.fetch_sub(1, Ordering::Relaxed);
            if let Some(ent) = self.get(nid) {
                if let Ok(c_new) = CString::new(new_name) {
                    *ent.parent_name.write() = Some((new_pid, c_new));
                    if self
                        .special_parents
                        .insert((new_pid, new_name.to_vec()), nid)
                        .is_none()
                    {
                        self.special_parent_count.fetch_add(1, Ordering::Relaxed);
                    }
                    ent.is_special_parent.store(true, Ordering::Release);
                }
            }
        }
    }

    /// 100% lock-free lookup for an inode already tracked by `(dev, ino)` without opening a new `O_PATH` fd.
    /// Uses `cur > 0` CAS on `lookup_cnt` so an entry racing with `forget()` to 0 is never resurrected!
    #[inline]
    pub fn lookup_existing_by_dev_ino(
        &self,
        dev: u64,
        ino: u64,
        mode: u32,
        gid: u32,
        size: i64,
        tier: Option<TierSpec>,
    ) -> Option<Arc<InodeEntry>> {
        let existing_id = self.by_dev_ino.get(&(dev, ino)).map(|v| *v)?;
        let ent = self.by_nodeid.get(&existing_id)?.value().clone();
        if ent.dev_val() != dev || ent.ino_val() != ino {
            return None;
        }
        ent.lookup_cnt
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                if cur > 0 {
                    Some(cur + 1)
                } else {
                    None
                }
            })
            .ok()?;
        ent.update_mode_gid(mode, gid);
        if !ent.has_dirty_writebuf.load(Ordering::Acquire) {
            ent.last_known_size.store(size, Ordering::Release);
        }
        ent.set_tier(tier);
        Some(ent)
    }

    /// Lock-free lookup for an already-tracked 0-byte regular file (cold stub or empty file) whose `ctime`
    /// has not changed — avoids BOTH `openat2(O_PATH)` AND `getxattr("user.arc.tier")`!
    #[inline]
    pub fn lookup_existing_zero_reg_by_ctime(
        &self,
        dev: u64,
        ino: u64,
        mode: u32,
        gid: u32,
        ctime_ns: u64,
    ) -> Option<(Arc<InodeEntry>, Option<TierSpec>)> {
        let existing_id = self.by_dev_ino.get(&(dev, ino)).map(|v| *v)?;
        let ent = self.by_nodeid.get(&existing_id)?.value().clone();
        if ent.dev_val() != dev
            || ent.ino_val() != ino
            || ent.cached_ctime_ns.load(Ordering::Acquire) != ctime_ns
        {
            return None;
        }
        ent.lookup_cnt
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                if cur > 0 {
                    Some(cur + 1)
                } else {
                    None
                }
            })
            .ok()?;
        ent.update_mode_gid(mode, gid);
        let tier = if ent.has_tier.load(Ordering::Acquire) {
            ent.tier.read().clone()
        } else {
            None
        };
        Some((ent, tier))
    }

    /// Atomically insert or reuse existing nodeid for `(dev, ino)` (guarantees hardlinks share identical nodeid).
    /// Increments `lookup_cnt` by 1. Takes ownership of `opath_fd` (automatically dropped if already present).
    pub fn get_or_insert(&self, spec: InodeInsertSpec) -> Arc<InodeEntry> {
        let s_idx = dev_ino_shard(spec.dev, spec.ino);
        let _g = self.shards[s_idx].lock();
        if let Some(existing_id) = self.by_dev_ino.get(&(spec.dev, spec.ino)).map(|v| *v) {
            if let Some(ent) = self.by_nodeid.get(&existing_id) {
                let revived = ent
                    .lookup_cnt
                    .fetch_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                        if cur > 0 {
                            Some(cur + 1)
                        } else {
                            None
                        }
                    })
                    .is_ok();
                if revived {
                    if !ent.has_dirty_writebuf.load(Ordering::Acquire) {
                        ent.last_known_size.store(spec.size, Ordering::Release);
                    }
                    // Publish `set_tier` BEFORE `cached_ctime_ns` (Release) so lock-free
                    // `lookup_existing_zero_reg_by_ctime` (Acquire) NEVER observes a new ctime with stale tier!
                    if spec.ctime_ns == 0 {
                        ent.cached_ctime_ns.store(0, Ordering::Release);
                    }
                    ent.set_tier(spec.tier);
                    if spec.ctime_ns != 0 {
                        ent.cached_ctime_ns.store(spec.ctime_ns, Ordering::Release);
                    }
                    if let Some(pn) = spec.parent_name {
                        if ent.is_special_parent.load(Ordering::Acquire) {
                            self.track_special_parent(ent.value(), pn.0, pn.1.as_bytes());
                        } else {
                            *ent.parent_name.write() = Some(pn);
                        }
                    }
                    return ent.value().clone();
                }
            }
        }
        let nodeid = self.next_nodeid.fetch_add(1, Ordering::Relaxed);
        let has_t = spec.tier.is_some();
        let ent = Arc::new(InodeEntry {
            nodeid,
            dev: AtomicU64::new(spec.dev),
            ino: AtomicU64::new(spec.ino),
            opath_fd: RwLock::new(Arc::new(spec.opath_fd)),
            lookup_cnt: AtomicU64::new(1),
            is_trash_tree: AtomicBool::new(spec.is_trash_tree),
            is_pinned: AtomicBool::new(spec.is_pinned),
            has_tier: AtomicBool::new(has_t),
            is_special_parent: AtomicBool::new(false),
            has_dirty_writebuf: AtomicBool::new(false),
            sync_write_hint: AtomicBool::new(false),
            last_known_size: AtomicI64::new(spec.size),
            cached_ctime_ns: AtomicU64::new(spec.ctime_ns),
            hydrate_lock: Mutex::new(()),
            cached_mode: AtomicU32::new(0),
            cached_gid: AtomicU32::new(0),
            open_lazy_readers: AtomicU32::new(0),
            open_state: AtomicU32::new(0),
            cached_ro_fd: Mutex::new(None),
            write_buf: Mutex::new(None),
            tier: RwLock::new(spec.tier),
            parent_name: RwLock::new(spec.parent_name),
        });
        self.by_nodeid.insert(nodeid, ent.clone());
        self.by_dev_ino.insert((spec.dev, spec.ino), nodeid);
        ent
    }

    /// Re-key `(dev, ino)` mapping when single-link atomic hydration replaces the underlying inode.
    pub fn rekey_dev_ino(&self, ent: &InodeEntry, new_dev: u64, new_ino: u64) {
        loop {
            let cur_dev = ent.dev_val();
            let cur_ino = ent.ino_val();
            let s1 = dev_ino_shard(cur_dev, cur_ino);
            let s2 = dev_ino_shard(new_dev, new_ino);
            // Lock shards in ascending index order for deadlock freedom
            let (_g1, _g2) = match s1.cmp(&s2) {
                std::cmp::Ordering::Equal => (Some(self.shards[s1].lock()), None),
                std::cmp::Ordering::Less => {
                    (Some(self.shards[s1].lock()), Some(self.shards[s2].lock()))
                }
                std::cmp::Ordering::Greater => {
                    (Some(self.shards[s2].lock()), Some(self.shards[s1].lock()))
                }
            };
            if ent.dev_val() != cur_dev || ent.ino_val() != cur_ino {
                continue;
            }
            let old_dev = ent.dev.swap(new_dev, Ordering::AcqRel);
            let old_ino = ent.ino.swap(new_ino, Ordering::AcqRel);
            self.by_dev_ino
                .remove_if(&(old_dev, old_ino), |_, &v| v == ent.nodeid);
            // Only insert new reverse mapping if inode is still alive (not concurrently forgotten to 0)
            if ent.lookup_cnt.load(Ordering::Acquire) > 0 {
                self.by_dev_ino.insert((new_dev, new_ino), ent.nodeid);
            }
            return;
        }
    }

    /// Lock-free fast-path `forget` when `lookup_cnt > nlookup`, falling back to per-shard lock on final removal.
    pub fn forget(&self, nodeid: u64, nlookup: u64) {
        if nodeid < crate::abi::ARC_FIRST_DYNAMIC_NODEID || nlookup == 0 {
            return;
        }
        let Some(ent) = self.by_nodeid.get(&nodeid).map(|e| e.value().clone()) else {
            return;
        };

        // Fast path: decrement without locking any shard if count stays > 0!
        let mut cur = ent.lookup_cnt.load(Ordering::Acquire);
        while cur > nlookup {
            match ent.lookup_cnt.compare_exchange_weak(
                cur,
                cur - nlookup,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(v) => cur = v,
            }
        }

        // Slow path: `lookup_cnt` may reach 0; serialize on this `(dev, ino)` shard
        loop {
            let dev = ent.dev_val();
            let ino = ent.ino_val();
            let s_idx = dev_ino_shard(dev, ino);
            let _g = self.shards[s_idx].lock();
            if ent.dev_val() != dev || ent.ino_val() != ino {
                // Concurrent rekey_dev_ino changed shard; retry on new shard
                continue;
            }
            let mut cur_locked = ent.lookup_cnt.load(Ordering::Acquire);
            let reached_zero = loop {
                if cur_locked == 0 {
                    break false;
                }
                let next = cur_locked.saturating_sub(nlookup);
                match ent.lookup_cnt.compare_exchange_weak(
                    cur_locked,
                    next,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => break next == 0,
                    Err(v) => cur_locked = v,
                }
            };
            if reached_zero {
                self.by_nodeid.remove(&nodeid);
                self.by_dev_ino.remove_if(&(dev, ino), |_, &v| v == nodeid);
            }
            drop(_g);
            if reached_zero {
                // Flush dirty writebuf strictly OUTSIDE the shard lock so disk I/O never stalls lookup/forget
                self.untrack_special_parent(&ent);
                let _ = crate::writebuf::flush_inode_sync(&ent.write_buf, &ent.has_dirty_writebuf);
                *ent.cached_ro_fd.lock() = None;
            }
            return;
        }
    }

    #[inline]
    pub fn alloc_fh(&self) -> u64 {
        self.next_fh.fetch_add(1, Ordering::Relaxed)
    }

    pub fn export_inodes(&self, data_root: &Path, trash_root: &Path) -> Vec<SerializedInode> {
        let _guards: Vec<_> = self.shards.iter().map(|m| m.lock()).collect();
        self.by_nodeid
            .iter()
            .filter(|e| *e.key() >= crate::abi::ARC_FIRST_DYNAMIC_NODEID)
            .map(|e| {
                let _ = crate::writebuf::flush_inode_sync(
                    &e.value().write_buf,
                    &e.value().has_dirty_writebuf,
                );
                let fd_arc = e.value().fd_guard();
                let is_trash = e.value().is_trash();
                let base = if is_trash { trash_root } else { data_root };
                let rel_path = std::fs::read_link(format!("/proc/self/fd/{}", fd_arc.as_raw_fd()))
                    .ok()
                    .and_then(|p| {
                        p.strip_prefix(base)
                            .ok()
                            .map(|r| r.to_string_lossy().into_owned())
                    });
                SerializedInode {
                    nodeid: *e.key(),
                    dev: e.value().dev_val(),
                    ino: e.value().ino_val(),
                    lookup_cnt: e.value().lookup_cnt.load(Ordering::Acquire),
                    is_trash_tree: is_trash,
                    rel_path,
                    is_pinned: e.value().pinned(),
                }
            })
            .collect()
    }

    /// Restore serialized kernel-referenced inodes after SCM_RIGHTS hot upgrade handoff.
    pub fn restore_inodes(
        &self,
        data_root: &Path,
        trash_root: &Path,
        serialized: &[SerializedInode],
    ) -> usize {
        let _guards: Vec<_> = self.shards.iter().map(|m| m.lock()).collect();
        let mut restored = 0usize;
        let mut max_nid = crate::abi::ARC_FIRST_DYNAMIC_NODEID;
        for rec in serialized {
            if rec.nodeid < crate::abi::ARC_FIRST_DYNAMIC_NODEID || rec.lookup_cnt == 0 {
                continue;
            }
            max_nid = max_nid.max(rec.nodeid.saturating_add(1));
            let Some(ref rel) = rec.rel_path else {
                continue;
            };
            let Ok(clean_rel) = arcio_common::validate_relative_subpath(rel) else {
                continue;
            };
            let base = if rec.is_trash_tree {
                trash_root
            } else {
                data_root
            };
            let Ok(opath) = crate::sys::open_subpath_confined(
                base,
                &clean_rel,
                crate::sys::O_PATH_FLAG | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            ) else {
                continue;
            };
            let Ok(st) = crate::sys::fstat_empty_path(opath.as_raw_fd()) else {
                continue;
            };
            let dev = crate::sys::stat_dev(&st);
            let ino = crate::sys::stat_ino(&st);
            // Verify exact (dev, ino) identity so a replaced/deleted file never aliases an existing kernel nodeid
            if dev != rec.dev || ino != rec.ino || self.by_dev_ino.contains_key(&(dev, ino)) {
                continue;
            }
            let pin_xattr_name = CString::new(arcio_common::XATTR_PIN).unwrap();
            let is_pinned = rec.is_pinned
                || crate::sys::getxattr_fd(opath.as_raw_fd(), &pin_xattr_name)
                    .map(|v| v == b"1" || v.eq_ignore_ascii_case(b"true"))
                    .unwrap_or(false);
            let ent = Arc::new(InodeEntry {
                nodeid: rec.nodeid,
                dev: AtomicU64::new(dev),
                ino: AtomicU64::new(ino),
                opath_fd: RwLock::new(Arc::new(opath)),
                lookup_cnt: AtomicU64::new(rec.lookup_cnt),
                is_trash_tree: AtomicBool::new(rec.is_trash_tree),
                is_pinned: AtomicBool::new(is_pinned),
                has_tier: AtomicBool::new(false),
                is_special_parent: AtomicBool::new(false),
                has_dirty_writebuf: AtomicBool::new(false),
                sync_write_hint: AtomicBool::new(false),
                last_known_size: AtomicI64::new(crate::sys::stat_size(&st)),
                cached_ctime_ns: AtomicU64::new(0),
                hydrate_lock: Mutex::new(()),
                cached_mode: AtomicU32::new(crate::sys::mode_u32(st.st_mode)),
                cached_gid: AtomicU32::new(st.st_gid),
                open_lazy_readers: AtomicU32::new(0),
                open_state: AtomicU32::new(0),
                cached_ro_fd: Mutex::new(None),
                write_buf: Mutex::new(None),
                tier: RwLock::new(None),
                parent_name: RwLock::new(None),
            });
            self.by_nodeid.insert(rec.nodeid, ent);
            self.by_dev_ino.insert((dev, ino), rec.nodeid);
            restored += 1;
        }
        self.next_nodeid.fetch_max(max_nid, Ordering::AcqRel);
        restored
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;

    #[test]
    fn test_lock_table_separates_posix_and_flock_and_handles_interrupt() {
        let lt = Arc::new(LockTable::default());
        let posix_wr = LockReq {
            nodeid: 100,
            owner: 1,
            start: 0,
            end: 100,
            typ: libc::F_WRLCK as u32,
            pid: 10,
            is_flock: false,
        };
        assert!(lt.setlk(posix_wr).is_ok());

        // flock from another owner must NOT conflict with POSIX fcntl lock
        let flock_wr = LockReq {
            owner: 2,
            is_flock: true,
            ..posix_wr
        };
        assert!(lt.setlk(flock_wr).is_ok());

        // Blocking POSIX lock from owner 2 wakes cleanly with EINTR on FUSE_INTERRUPT
        let lt2 = lt.clone();
        let h = std::thread::spawn(move || {
            lt2.setlk_blocking(
                LockReq {
                    owner: 2,
                    is_flock: false,
                    ..posix_wr
                },
                999,
            )
        });
        std::thread::sleep(Duration::from_millis(20));
        lt.interrupt(999);
        assert_eq!(h.join().unwrap(), Err(libc::EINTR));
    }

    #[test]
    fn test_inode_table_concurrent_insert_and_forget_no_aba_or_underflow() {
        let dir = std::env::temp_dir().join(format!("arcio_ino_test_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let f1 = std::fs::File::open(&dir).unwrap();
        let f2 = std::fs::File::open(&dir).unwrap();
        let tbl = Arc::new(InodeTable::new(f1.into(), 1, 1, f2.into(), 1, 2));

        let bar = Arc::new(Barrier::new(8));
        let mut handles = Vec::new();
        for _ in 0..8 {
            let t = tbl.clone();
            let b = bar.clone();
            let d = dir.clone();
            handles.push(std::thread::spawn(move || {
                let fd: OwnedFd = std::fs::File::open(&d).unwrap().into();
                b.wait();
                t.get_or_insert(InodeInsertSpec {
                    dev: 42,
                    ino: 9999,
                    opath_fd: fd,
                    size: 128,
                    ctime_ns: 0,
                    is_trash_tree: false,
                    is_pinned: false,
                    tier: None,
                    parent_name: None,
                })
                .nodeid
            }));
        }
        let ids: Vec<u64> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        // All 8 concurrent lookups MUST converge on the exact same nodeid
        assert!(ids.iter().all(|&id| id == ids[0]));
        let ent = tbl.get(ids[0]).unwrap();
        assert_eq!(ent.lookup_cnt.load(Ordering::Acquire), 8);

        // Oversized forget must saturate to 0 and cleanly remove without underflow
        tbl.forget(ids[0], 100);
        assert!(tbl.get(ids[0]).is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_special_parents_no_leak_on_parent_update_and_restore_preserves_pinned() {
        let dir = std::env::temp_dir().join(format!("arcio_sp_test_{}", uuid::Uuid::new_v4()));
        let trash = dir.join(".trash");
        std::fs::create_dir_all(&trash).unwrap();
        let file_p = dir.join("cold_a.bin");
        std::fs::write(&file_p, b"").unwrap();
        let f1 = std::fs::File::open(&dir).unwrap();
        let f2 = std::fs::File::open(&trash).unwrap();
        let tbl = InodeTable::new(f1.into(), 1, 1, f2.into(), 1, 2);

        let md = std::fs::metadata(&file_p).unwrap();
        use std::os::unix::fs::MetadataExt;
        let ent = tbl.get_or_insert(InodeInsertSpec {
            dev: md.dev(),
            ino: md.ino(),
            opath_fd: std::fs::File::open(&file_p).unwrap().into(),
            size: 0,
            ctime_ns: 0,
            is_trash_tree: false,
            is_pinned: true,
            tier: None,
            parent_name: Some((crate::abi::FUSE_ROOT_ID, CString::new("cold_a.bin").unwrap())),
        });
        tbl.track_special_parent(&ent, crate::abi::FUSE_ROOT_ID, b"cold_a.bin");
        assert_eq!(tbl.special_parents.len(), 1);

        // Re-inserting same (dev, ino) under a new parent_name must move special_parents without leaking!
        let _ = tbl.get_or_insert(InodeInsertSpec {
            dev: md.dev(),
            ino: md.ino(),
            opath_fd: std::fs::File::open(&file_p).unwrap().into(),
            size: 0,
            ctime_ns: 0,
            is_trash_tree: false,
            is_pinned: true,
            tier: None,
            parent_name: Some((crate::abi::FUSE_ROOT_ID, CString::new("cold_b.bin").unwrap())),
        });
        assert_eq!(tbl.special_parents.len(), 1);
        assert!(tbl
            .special_parents
            .contains_key(&(crate::abi::FUSE_ROOT_ID, b"cold_b.bin".to_vec())));
        tbl.untrack_special_parent(&ent);
        assert_eq!(tbl.special_parents.len(), 0);

        // Restore serialized pinned inode preserves `is_pinned`
        let tbl2 = InodeTable::new(
            std::fs::File::open(&dir).unwrap().into(),
            1,
            1,
            std::fs::File::open(&trash).unwrap().into(),
            1,
            2,
        );
        let restored = tbl2.restore_inodes(
            &dir,
            &trash,
            &[SerializedInode {
                nodeid: ent.nodeid,
                dev: md.dev(),
                ino: md.ino(),
                lookup_cnt: 1,
                is_trash_tree: false,
                rel_path: Some("cold_a.bin".into()),
                is_pinned: true,
            }],
        );
        assert_eq!(restored, 1);
        assert!(tbl2.get(ent.nodeid).unwrap().pinned());

        let _ = std::fs::remove_dir_all(&dir);
    }
}
