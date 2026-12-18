use arcio_common::TierSpec;
use dashmap::DashMap;
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::ffi::CString;
use std::os::unix::io::RawFd;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicI64, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

/// Compact Inode entry tracked in memory while referenced by the kernel VFS (`lookup_cnt > 0`).
pub struct InodeEntry {
    pub nodeid: u64,
    pub dev: u64,
    pub ino: u64,
    /// Backing O_PATH | O_NOFOLLOW | O_CLOEXEC fd on /mnt/flash (lock-free read on hot path)
    pub opath_fd: AtomicI32,
    pub lookup_cnt: AtomicU64,
    pub is_trash_tree: bool,
    pub is_pinned: AtomicBool,
    /// Lock-free fast-path indicator for whether `tier` holds `Some(...)`
    pub has_tier: AtomicBool,
    /// Cached st_mode & st_gid (avoids extra parent fstat on create/mkdir/mknod/symlink)
    pub cached_mode: AtomicU32,
    pub cached_gid: AtomicU32,
    /// Cached cold tier spec (None = hot file; Some = cold stub)
    pub tier: RwLock<Option<TierSpec>>,
    /// Cached last known (parent_nodeid, name) for symlink utimensat / hydration rename
    pub parent_name: RwLock<Option<(u64, CString)>>,
}

impl InodeEntry {
    #[inline]
    pub fn fd(&self) -> RawFd {
        self.opath_fd.load(Ordering::Acquire)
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

    #[inline]
    pub fn set_tier(&self, tier: Option<TierSpec>) {
        if tier.is_none() && !self.has_tier.load(Ordering::Relaxed) {
            return;
        }
        self.has_tier.store(tier.is_some(), Ordering::Release);
        *self.tier.write() = tier;
    }

    pub fn replace_fd(&self, new_fd: RawFd) {
        let old = self.opath_fd.swap(new_fd, Ordering::AcqRel);
        if old >= 0 {
            unsafe { libc::close(old) };
        }
    }
}

impl Drop for InodeEntry {
    fn drop(&mut self) {
        let fd = *self.opath_fd.get_mut();
        if fd >= 0 {
            unsafe { libc::close(fd) };
        }
    }
}

/// Active open file handle (`fh`)
pub struct FileHandle {
    pub fh: u64,
    pub nodeid: u64,
    pub flags: u32,
    pub kind: FileHandleKind,
    pub last_known_size: AtomicI64,
    pub is_writable_passthrough: bool,
    pub backing_id: Option<i32>,
    pub lock_owner: AtomicU64,
}

pub enum FileHandleKind {
    /// Real open backing fd on GPFS
    Hot { fd: RawFd, holds_ofd_rdlock: bool },
    /// Cold stub opened read-only (reads served from L1 RAM / L2 NVMe / S3)
    ColdRead {
        spec: TierSpec,
        parent_ino: u64,
        backing_opath_fd: RawFd,
    },
    /// Virtual `/.arc_stats` live snapshot
    VirtualStats { snapshot: Vec<u8> },
}

impl Drop for FileHandle {
    fn drop(&mut self) {
        if let FileHandleKind::Hot { fd, .. } = self.kind {
            if fd >= 0 {
                unsafe { libc::close(fd) };
            }
        }
    }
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
        let fd = crate::sys::open_proc_fd(opath_fd, libc::O_RDONLY | libc::O_DIRECTORY)?;
        let ptr = unsafe { libc::fdopendir(fd) };
        if ptr.is_null() {
            let e = crate::sys::last_errno();
            unsafe { libc::close(fd) };
            return Err(e);
        }
        Ok(Self {
            dir_ptr: ptr,
            last_off: 0,
        })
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

    pub fn next_entry(&mut self) -> Result<Option<(u64, i64, u8, Vec<u8>)>, i32> {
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
}

/// POSIX byte-range & flock lock table per inode (keyed by FUSE lock_owner)
#[derive(Default)]
pub struct LockTable {
    active_count: AtomicUsize,
    locks: Mutex<HashMap<u64, Vec<RangeLock>>>,
}

#[derive(Debug, Clone)]
pub struct RangeLock {
    pub owner: u64,
    pub start: u64,
    pub end: u64,
    pub typ: u32,
    pub pid: u32,
    pub is_flock: bool,
}

impl LockTable {
    pub fn getlk(&self, nodeid: u64, owner: u64, start: u64, end: u64, typ: u32) -> Option<RangeLock> {
        if self.active_count.load(Ordering::Relaxed) == 0 {
            return None;
        }
        let g = self.locks.lock();
        let list = g.get(&nodeid)?;
        for l in list {
            if l.owner == owner {
                continue;
            }
            if l.end >= start && end >= l.start {
                if typ == libc::F_WRLCK as u32 || l.typ == libc::F_WRLCK as u32 {
                    return Some(l.clone());
                }
            }
        }
        None
    }

    pub fn setlk(
        &self,
        nodeid: u64,
        owner: u64,
        start: u64,
        end: u64,
        typ: u32,
        pid: u32,
        is_flock: bool,
    ) -> Result<(), i32> {
        let mut g = self.locks.lock();
        let list = g.entry(nodeid).or_default();

        if typ == libc::F_UNLCK as u32 {
            // Split/remove overlapping locks belonging to this owner
            let mut next = Vec::with_capacity(list.len());
            for l in list.drain(..) {
                if l.owner != owner || l.end < start || l.start > end {
                    next.push(l);
                } else {
                    if l.start < start {
                        let mut left = l.clone();
                        left.end = start - 1;
                        next.push(left);
                    }
                    if l.end > end {
                        let mut right = l.clone();
                        right.start = end + 1;
                        next.push(right);
                    }
                }
            }
            *list = next;
            if list.is_empty() {
                g.remove(&nodeid);
            }
            self.active_count.store(g.len(), Ordering::Release);
            return Ok(());
        }

        // Check conflict with other owners
        for l in list.iter() {
            if l.owner == owner {
                continue;
            }
            if l.end >= start && end >= l.start {
                if typ == libc::F_WRLCK as u32 || l.typ == libc::F_WRLCK as u32 {
                    return Err(libc::EAGAIN);
                }
            }
        }

        // Replace overlapping range for this owner
        let mut next = Vec::with_capacity(list.len() + 2);
        for l in list.drain(..) {
            if l.owner != owner || l.end < start || l.start > end {
                next.push(l);
            } else {
                if l.start < start {
                    let mut left = l.clone();
                    left.end = start - 1;
                    next.push(left);
                }
                if l.end > end {
                    let mut right = l.clone();
                    right.start = end + 1;
                    next.push(right);
                }
            }
        }
        next.push(RangeLock {
            owner,
            start,
            end,
            typ,
            pid,
            is_flock,
        });
        *list = next;
        self.active_count.store(g.len(), Ordering::Release);
        Ok(())
    }

    pub fn release_owner(&self, nodeid: u64, owner: u64) {
        if self.active_count.load(Ordering::Acquire) == 0 {
            return;
        }
        let mut g = self.locks.lock();
        if let Some(list) = g.get_mut(&nodeid) {
            list.retain(|l| l.owner != owner);
            if list.is_empty() {
                g.remove(&nodeid);
            }
            self.active_count.store(g.len(), Ordering::Release);
        }
    }
}

/// Manages active FUSE Inodes, hardlink reverse lookup `(dev, ino) -> nodeid`, and open handles.
pub struct InodeTable {
    pub by_nodeid: DashMap<u64, Arc<InodeEntry>>,
    pub by_dev_ino: DashMap<(u64, u64), u64>,
    next_nodeid: AtomicU64,
    pub files: DashMap<u64, Arc<FileHandle>>,
    pub dirs: DashMap<u64, Arc<DirHandle>>,
    next_fh: AtomicU64,
    pub locks: LockTable,
}

impl InodeTable {
    pub fn new(root_fd: RawFd, root_dev: u64, root_ino: u64, trash_fd: RawFd, trash_dev: u64, trash_ino: u64) -> Self {
        let tbl = Self {
            by_nodeid: DashMap::new(),
            by_dev_ino: DashMap::new(),
            next_nodeid: AtomicU64::new(crate::abi::ARC_FIRST_DYNAMIC_NODEID),
            files: DashMap::new(),
            dirs: DashMap::new(),
            next_fh: AtomicU64::new(1),
            locks: LockTable::default(),
        };
        let root = Arc::new(InodeEntry {
            nodeid: crate::abi::FUSE_ROOT_ID,
            dev: root_dev,
            ino: root_ino,
            opath_fd: AtomicI32::new(root_fd),
            lookup_cnt: AtomicU64::new(1),
            is_trash_tree: false,
            is_pinned: AtomicBool::new(false),
            has_tier: AtomicBool::new(false),
            cached_mode: AtomicU32::new(0),
            cached_gid: AtomicU32::new(0),
            tier: RwLock::new(None),
            parent_name: RwLock::new(None),
        });
        tbl.by_nodeid.insert(crate::abi::FUSE_ROOT_ID, root);
        tbl.by_dev_ino
            .insert((root_dev, root_ino), crate::abi::FUSE_ROOT_ID);

        let trash = Arc::new(InodeEntry {
            nodeid: crate::abi::ARC_TRASH_NODEID,
            dev: trash_dev,
            ino: trash_ino,
            opath_fd: AtomicI32::new(trash_fd),
            lookup_cnt: AtomicU64::new(1),
            is_trash_tree: true,
            is_pinned: AtomicBool::new(false),
            has_tier: AtomicBool::new(false),
            cached_mode: AtomicU32::new(0),
            cached_gid: AtomicU32::new(0),
            tier: RwLock::new(None),
            parent_name: RwLock::new(None),
        });
        tbl.by_nodeid.insert(crate::abi::ARC_TRASH_NODEID, trash);
        tbl.by_dev_ino
            .insert((trash_dev, trash_ino), crate::abi::ARC_TRASH_NODEID);

        tbl
    }

    pub fn get(&self, nodeid: u64) -> Option<Arc<InodeEntry>> {
        self.by_nodeid.get(&nodeid).map(|e| e.value().clone())
    }

    /// Fast-path lookup for an inode already tracked by `(dev, ino)` without opening a new `O_PATH` fd.
    pub fn lookup_existing_by_dev_ino(
        &self,
        dev: u64,
        ino: u64,
        mode: u32,
        gid: u32,
        tier: Option<TierSpec>,
    ) -> Option<Arc<InodeEntry>> {
        let existing_id = self.by_dev_ino.get(&(dev, ino)).map(|v| *v)?;
        let ent = self.by_nodeid.get(&existing_id)?.value().clone();
        ent.lookup_cnt.fetch_add(1, Ordering::Relaxed);
        ent.update_mode_gid(mode, gid);
        ent.set_tier(tier);
        Some(ent)
    }

    /// Insert or reuse existing nodeid for `(dev, ino)` (guarantees hardlinks share identical nodeid & st_ino).
    /// Increments `lookup_cnt` by 1. Takes ownership of `opath_fd` (closes it if already present).
    pub fn get_or_insert(
        &self,
        dev: u64,
        ino: u64,
        opath_fd: RawFd,
        is_trash_tree: bool,
        is_pinned: bool,
        tier: Option<TierSpec>,
        parent_name: Option<(u64, CString)>,
    ) -> Arc<InodeEntry> {
        if let Some(existing_id) = self.by_dev_ino.get(&(dev, ino)).map(|v| *v) {
            if let Some(ent) = self.by_nodeid.get(&existing_id) {
                ent.lookup_cnt.fetch_add(1, Ordering::Relaxed);
                ent.set_tier(tier);
                if let Some(pn) = parent_name {
                    *ent.parent_name.write() = Some(pn);
                }
                if opath_fd >= 0 {
                    unsafe { libc::close(opath_fd) };
                }
                return ent.value().clone();
            }
        }
        let nodeid = self.next_nodeid.fetch_add(1, Ordering::Relaxed);
        let has_t = tier.is_some();
        let ent = Arc::new(InodeEntry {
            nodeid,
            dev,
            ino,
            opath_fd: AtomicI32::new(opath_fd),
            lookup_cnt: AtomicU64::new(1),
            is_trash_tree,
            is_pinned: AtomicBool::new(is_pinned),
            has_tier: AtomicBool::new(has_t),
            cached_mode: AtomicU32::new(0),
            cached_gid: AtomicU32::new(0),
            tier: RwLock::new(tier),
            parent_name: RwLock::new(parent_name),
        });
        self.by_nodeid.insert(nodeid, ent.clone());
        self.by_dev_ino.insert((dev, ino), nodeid);
        ent
    }

    pub fn forget(&self, nodeid: u64, nlookup: u64) {
        if nodeid < crate::abi::ARC_FIRST_DYNAMIC_NODEID {
            return;
        }
        let should_remove = if let Some(ent) = self.by_nodeid.get(&nodeid) {
            let prev = ent.lookup_cnt.fetch_sub(
                nlookup.min(ent.lookup_cnt.load(Ordering::Relaxed)),
                Ordering::AcqRel,
            );
            prev <= nlookup
        } else {
            false
        };
        if should_remove {
            if let Some((_, ent)) = self.by_nodeid.remove(&nodeid) {
                // Only remove reverse mapping if it still points to this nodeid
                self.by_dev_ino.remove_if(&(ent.dev, ent.ino), |_, &v| v == nodeid);
            }
        }
    }

    pub fn alloc_fh(&self) -> u64 {
        self.next_fh.fetch_add(1, Ordering::Relaxed)
    }

    pub fn export_inodes(&self) -> Vec<SerializedInode> {
        self.by_nodeid
            .iter()
            .filter(|e| *e.key() >= crate::abi::ARC_FIRST_DYNAMIC_NODEID)
            .map(|e| {
                let fd = e.value().fd();
                let rel_path = std::fs::read_link(format!("/proc/self/fd/{}", fd))
                    .ok()
                    .map(|p| p.to_string_lossy().into_owned());
                SerializedInode {
                    nodeid: *e.key(),
                    dev: e.value().dev,
                    ino: e.value().ino,
                    lookup_cnt: e.value().lookup_cnt.load(Ordering::Relaxed),
                    is_trash_tree: e.value().is_trash_tree,
                    rel_path,
                }
            })
            .collect()
    }
}
