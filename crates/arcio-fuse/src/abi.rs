//! Exact Linux FUSE kernel ABI (protocol 7.31 .. 7.40) definitions.
#![allow(dead_code, non_camel_case_types)]

pub const FUSE_KERNEL_VERSION: u32 = 7;
pub const FUSE_KERNEL_MINOR_VERSION: u32 = 40;

pub const FUSE_ROOT_ID: u64 = 1;
pub const ARC_STATS_NODEID: u64 = 2;
pub const ARC_TRASH_NODEID: u64 = 3;
pub const ARC_USRBIO_NODEID: u64 = 4;
pub const ARC_FIRST_DYNAMIC_NODEID: u64 = 100;

/// Maximum reply buffer allocation per FUSE worker (32 MiB hard cap against OOM/overflow)
const MAX_OUT_BUF_CAP: usize = 32 * 1024 * 1024;

// Opcodes
pub const FUSE_LOOKUP: u32 = 1;
pub const FUSE_FORGET: u32 = 2;
pub const FUSE_GETATTR: u32 = 3;
pub const FUSE_SETATTR: u32 = 4;
pub const FUSE_READLINK: u32 = 5;
pub const FUSE_SYMLINK: u32 = 6;
pub const FUSE_MKNOD: u32 = 8;
pub const FUSE_MKDIR: u32 = 9;
pub const FUSE_UNLINK: u32 = 10;
pub const FUSE_RMDIR: u32 = 11;
pub const FUSE_RENAME: u32 = 12;
pub const FUSE_LINK: u32 = 13;
pub const FUSE_OPEN: u32 = 14;
pub const FUSE_READ: u32 = 15;
pub const FUSE_WRITE: u32 = 16;
pub const FUSE_STATFS: u32 = 17;
pub const FUSE_RELEASE: u32 = 18;
pub const FUSE_FSYNC: u32 = 20;
pub const FUSE_SETXATTR: u32 = 21;
pub const FUSE_GETXATTR: u32 = 22;
pub const FUSE_LISTXATTR: u32 = 23;
pub const FUSE_REMOVEXATTR: u32 = 24;
pub const FUSE_FLUSH: u32 = 25;
pub const FUSE_INIT: u32 = 26;
pub const FUSE_OPENDIR: u32 = 27;
pub const FUSE_READDIR: u32 = 28;
pub const FUSE_RELEASEDIR: u32 = 29;
pub const FUSE_FSYNCDIR: u32 = 30;
pub const FUSE_GETLK: u32 = 31;
pub const FUSE_SETLK: u32 = 32;
pub const FUSE_SETLKW: u32 = 33;
pub const FUSE_ACCESS: u32 = 34;
pub const FUSE_CREATE: u32 = 35;
pub const FUSE_INTERRUPT: u32 = 36;
pub const FUSE_BMAP: u32 = 37;
pub const FUSE_DESTROY: u32 = 38;
pub const FUSE_IOCTL: u32 = 39;
pub const FUSE_POLL: u32 = 40;
pub const FUSE_NOTIFY_REPLY: u32 = 41;
pub const FUSE_BATCH_FORGET: u32 = 42;
pub const FUSE_FALLOCATE: u32 = 43;
pub const FUSE_READDIRPLUS: u32 = 44;
pub const FUSE_RENAME2: u32 = 45;
pub const FUSE_LSEEK: u32 = 46;
pub const FUSE_COPY_FILE_RANGE: u32 = 47;

// Kernel notification codes (sent via FuseOutHeader.error with unique == 0)
pub const FUSE_NOTIFY_INVAL_INODE: i32 = 2;

// INIT flags (flags)
pub const FUSE_ASYNC_READ: u32 = 1 << 0;
pub const FUSE_POSIX_LOCKS: u32 = 1 << 1;
pub const FUSE_FILE_OPS: u32 = 1 << 2;
pub const FUSE_ATOMIC_O_TRUNC: u32 = 1 << 3;
pub const FUSE_EXPORT_SUPPORT: u32 = 1 << 4;
pub const FUSE_BIG_WRITES: u32 = 1 << 5;
pub const FUSE_DONT_MASK: u32 = 1 << 6;
pub const FUSE_SPLICE_WRITE: u32 = 1 << 7;
pub const FUSE_SPLICE_MOVE: u32 = 1 << 8;
pub const FUSE_SPLICE_READ: u32 = 1 << 9;
pub const FUSE_FLOCK_LOCKS: u32 = 1 << 10;
pub const FUSE_HAS_IOCTL_DIR: u32 = 1 << 11;
pub const FUSE_AUTO_INVAL_DATA: u32 = 1 << 12;
pub const FUSE_DO_READDIRPLUS: u32 = 1 << 13;
pub const FUSE_READDIRPLUS_AUTO: u32 = 1 << 14;
pub const FUSE_ASYNC_DIO: u32 = 1 << 15;
pub const FUSE_WRITEBACK_CACHE: u32 = 1 << 16;
pub const FUSE_NO_OPEN_SUPPORT: u32 = 1 << 17;
pub const FUSE_PARALLEL_DIROPS: u32 = 1 << 18;
pub const FUSE_HANDLE_KILLPRIV: u32 = 1 << 19;
pub const FUSE_POSIX_ACL: u32 = 1 << 20;
pub const FUSE_ABORT_ERROR: u32 = 1 << 21;
pub const FUSE_MAX_PAGES: u32 = 1 << 22;
pub const FUSE_CACHE_SYMLINKS: u32 = 1 << 23;
pub const FUSE_NO_OPENDIR_SUPPORT: u32 = 1 << 24;
pub const FUSE_EXPLICIT_INVAL_DATA: u32 = 1 << 25;
pub const FUSE_INIT_EXT: u32 = 1 << 30;

// INIT flags2 (high 32 bits, mainline Linux include/uapi/linux/fuse.h)
pub const FUSE_PASSTHROUGH_FLAG2: u32 = 1 << (37 - 32); // FUSE_PASSTHROUGH = 1ULL << 37 (bit 5 of flags2)
pub const FUSE_OVER_IO_URING_FLAG2: u32 = 1 << (41 - 32); // FUSE_OVER_IO_URING = 1ULL << 41 (bit 9 of flags2)

// OPEN out flags
pub const FOPEN_DIRECT_IO: u32 = 1 << 0;
pub const FOPEN_KEEP_CACHE: u32 = 1 << 1;
pub const FOPEN_NONSEEKABLE: u32 = 1 << 2;
pub const FOPEN_CACHE_DIR: u32 = 1 << 3;
pub const FOPEN_STREAM: u32 = 1 << 4;
pub const FOPEN_NOFLUSH: u32 = 1 << 5;
pub const FOPEN_PARALLEL_DIRECT_WRITES: u32 = 1 << 6;
pub const FOPEN_PASSTHROUGH: u32 = 1 << 7;

// SETATTR valid bits
pub const FATTR_MODE: u32 = 1 << 0;
pub const FATTR_UID: u32 = 1 << 1;
pub const FATTR_GID: u32 = 1 << 2;
pub const FATTR_SIZE: u32 = 1 << 3;
pub const FATTR_ATIME: u32 = 1 << 4;
pub const FATTR_MTIME: u32 = 1 << 5;
pub const FATTR_FH: u32 = 1 << 6;
pub const FATTR_ATIME_NOW: u32 = 1 << 7;
pub const FATTR_MTIME_NOW: u32 = 1 << 8;
pub const FATTR_LOCKOWNER: u32 = 1 << 9;
pub const FATTR_CTIME: u32 = 1 << 10;
pub const FATTR_KILL_SUIDGID: u32 = 1 << 11;

// WRITE flags
pub const FUSE_WRITE_CACHE: u32 = 1 << 0;
pub const FUSE_WRITE_LOCKOWNER: u32 = 1 << 1;
pub const FUSE_WRITE_KILL_SUIDGID: u32 = 1 << 2;

// Lock flags
pub const FUSE_LK_FLOCK: u32 = 1 << 0;

// ioctl constants for /dev/fuse
pub const FUSE_DEV_IOC_CLONE: libc::c_ulong = 0x8004_e500;
pub const FUSE_DEV_IOC_BACKING_OPEN: libc::c_ulong = 0x4010_e501;
pub const FUSE_DEV_IOC_BACKING_CLOSE: libc::c_ulong = 0x4004_e502;

// Linux FICLONE ioctl
pub const FICLONE: libc::c_ulong = 0x4004_9409;

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseInHeader {
    pub len: u32,
    pub opcode: u32,
    pub unique: u64,
    pub nodeid: u64,
    pub uid: u32,
    pub gid: u32,
    pub pid: u32,
    pub total_extlen: u16,
    pub padding: u16,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseOutHeader {
    pub len: u32,
    pub error: i32,
    pub unique: u64,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseInterruptIn {
    pub unique: u64,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseNotifyInvalInodeOut {
    pub ino: u64,
    pub off: i64,
    pub len: i64,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseAttr {
    pub ino: u64,
    pub size: u64,
    pub blocks: u64,
    pub atime: u64,
    pub mtime: u64,
    pub ctime: u64,
    pub atimensec: u32,
    pub mtimensec: u32,
    pub ctimensec: u32,
    pub mode: u32,
    pub nlink: u32,
    pub uid: u32,
    pub gid: u32,
    pub rdev: u32,
    pub blksize: u32,
    pub flags: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseKstatfs {
    pub blocks: u64,
    pub bfree: u64,
    pub bavail: u64,
    pub files: u64,
    pub ffree: u64,
    pub bsize: u32,
    pub namelen: u32,
    pub frsize: u32,
    pub padding: u32,
    pub spare: [u32; 6],
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseEntryOut {
    pub nodeid: u64,
    pub generation: u64,
    pub entry_valid: u64,
    pub attr_valid: u64,
    pub entry_valid_nsec: u32,
    pub attr_valid_nsec: u32,
    pub attr: FuseAttr,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseAttrOut {
    pub attr_valid: u64,
    pub attr_valid_nsec: u32,
    pub dummy: u32,
    pub attr: FuseAttr,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseInitIn {
    pub major: u32,
    pub minor: u32,
    pub max_readahead: u32,
    pub flags: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseInitOut {
    pub major: u32,
    pub minor: u32,
    pub max_readahead: u32,
    pub flags: u32,
    pub max_background: u16,
    pub congestion_threshold: u16,
    pub max_write: u32,
    pub time_gran: u32,
    pub max_pages: u16,
    pub map_alignment: u16,
    pub flags2: u32,
    pub max_stack_depth: u32,
    pub request_timeout: u16,
    pub unused: [u16; 11],
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseOpenIn {
    pub flags: u32,
    pub open_flags: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseOpenOut {
    pub fh: u64,
    pub open_flags: u32,
    pub backing_id: i32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseCreateIn {
    pub flags: u32,
    pub mode: u32,
    pub umask: u32,
    pub open_flags: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseCreateOut {
    pub entry: FuseEntryOut,
    pub open: FuseOpenOut,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseMknodIn {
    pub mode: u32,
    pub rdev: u32,
    pub umask: u32,
    pub padding: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseMkdirIn {
    pub mode: u32,
    pub umask: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseRenameIn {
    pub newdir: u64,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseRename2In {
    pub newdir: u64,
    pub flags: u32,
    pub padding: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseLinkIn {
    pub oldnodeid: u64,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseGetattrIn {
    pub getattr_flags: u32,
    pub dummy: u32,
    pub fh: u64,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseSetattrIn {
    pub valid: u32,
    pub padding: u32,
    pub fh: u64,
    pub size: u64,
    pub lock_owner: u64,
    pub atime: u64,
    pub mtime: u64,
    pub ctime: u64,
    pub atimensec: u32,
    pub mtimensec: u32,
    pub ctimensec: u32,
    pub mode: u32,
    pub unused4: u32,
    pub uid: u32,
    pub gid: u32,
    pub unused5: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseReadIn {
    pub fh: u64,
    pub offset: u64,
    pub size: u32,
    pub read_flags: u32,
    pub lock_owner: u64,
    pub flags: u32,
    pub padding: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseWriteIn {
    pub fh: u64,
    pub offset: u64,
    pub size: u32,
    pub write_flags: u32,
    pub lock_owner: u64,
    pub flags: u32,
    pub padding: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseWriteOut {
    pub size: u32,
    pub padding: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseReleaseIn {
    pub fh: u64,
    pub flags: u32,
    pub release_flags: u32,
    pub lock_owner: u64,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseFlushIn {
    pub fh: u64,
    pub unused: u32,
    pub padding: u32,
    pub lock_owner: u64,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseFsyncIn {
    pub fh: u64,
    pub fsync_flags: u32,
    pub padding: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseForgetIn {
    pub nlookup: u64,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseBatchForgetIn {
    pub count: u32,
    pub dummy: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseForgetOne {
    pub nodeid: u64,
    pub nlookup: u64,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseSetxattrIn {
    pub size: u32,
    pub flags: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseGetxattrIn {
    pub size: u32,
    pub padding: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseGetxattrOut {
    pub size: u32,
    pub padding: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseAccessIn {
    pub mask: u32,
    pub padding: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseFallocateIn {
    pub fh: u64,
    pub offset: u64,
    pub length: u64,
    pub mode: u32,
    pub padding: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseLseekIn {
    pub fh: u64,
    pub offset: u64,
    pub whence: u32,
    pub padding: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseLseekOut {
    pub offset: u64,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseCopyFileRangeIn {
    pub fh_in: u64,
    pub off_in: u64,
    pub nodeid_out: u64,
    pub fh_out: u64,
    pub off_out: u64,
    pub len: u64,
    pub flags: u64,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseFileLock {
    pub start: u64,
    pub end: u64,
    pub typ: u32,
    pub pid: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseLkIn {
    pub fh: u64,
    pub owner: u64,
    pub lk: FuseFileLock,
    pub lk_flags: u32,
    pub padding: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseLkOut {
    pub lk: FuseFileLock,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseIoctlIn {
    pub fh: u64,
    pub flags: u32,
    pub cmd: u32,
    pub arg: u64,
    pub in_size: u32,
    pub out_size: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseIoctlOut {
    pub result: i32,
    pub flags: u32,
    pub in_iovs: u32,
    pub out_iovs: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseDirent {
    pub ino: u64,
    pub off: u64,
    pub namelen: u32,
    pub typ: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseDirentPlus {
    pub entry_out: FuseEntryOut,
    pub dirent: FuseDirent,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuseBackingMap {
    pub fd: i32,
    pub flags: u32,
    pub padding: u64,
}

#[inline]
pub fn dirent_align(x: usize) -> usize {
    (x + 7) & !7
}

mod sealed {
    pub trait Sealed {}
}

/// Marker trait for verified, zero-padding `#[repr(C)]` FUSE ABI plain-old-data structs
/// safe to serialize as raw bytes or deserialize from arbitrary kernel byte slices.
///
/// # Safety
/// Every implementing type must be `#[repr(C)]`, `Copy`, have no uninitialized padding bytes
/// (all padding represented as explicit integer fields), and accept any bit pattern.
pub unsafe trait FusePod: Copy + sealed::Sealed {}

macro_rules! impl_fuse_pod {
    ($($t:ty),* $(,)?) => {
        $(
            impl sealed::Sealed for $t {}
            unsafe impl FusePod for $t {}
        )*
    };
}

impl_fuse_pod!(
    FuseInHeader,
    FuseOutHeader,
    FuseInterruptIn,
    FuseNotifyInvalInodeOut,
    FuseAttr,
    FuseKstatfs,
    FuseEntryOut,
    FuseAttrOut,
    FuseInitIn,
    FuseInitOut,
    FuseOpenIn,
    FuseOpenOut,
    FuseCreateIn,
    FuseCreateOut,
    FuseMknodIn,
    FuseMkdirIn,
    FuseRenameIn,
    FuseRename2In,
    FuseLinkIn,
    FuseGetattrIn,
    FuseSetattrIn,
    FuseReadIn,
    FuseWriteIn,
    FuseWriteOut,
    FuseReleaseIn,
    FuseFlushIn,
    FuseFsyncIn,
    FuseForgetIn,
    FuseBatchForgetIn,
    FuseForgetOne,
    FuseSetxattrIn,
    FuseGetxattrIn,
    FuseGetxattrOut,
    FuseAccessIn,
    FuseFallocateIn,
    FuseLseekIn,
    FuseLseekOut,
    FuseCopyFileRangeIn,
    FuseFileLock,
    FuseLkIn,
    FuseLkOut,
    FuseIoctlIn,
    FuseIoctlOut,
    FuseDirent,
    FuseDirentPlus,
    FuseBackingMap,
);

#[inline]
pub fn as_bytes<T: FusePod>(val: &T) -> &[u8] {
    unsafe { std::slice::from_raw_parts((val as *const T) as *const u8, std::mem::size_of::<T>()) }
}

#[inline]
pub fn read_struct<T: FusePod>(buf: &[u8]) -> Option<T> {
    if buf.len() < std::mem::size_of::<T>() {
        return None;
    }
    Some(unsafe { std::ptr::read_unaligned(buf.as_ptr() as *const T) })
}

/// Pre-allocated FUSE reply buffer whose payload slice (at offset 16, right after `FuseOutHeader`)
/// is guaranteed to be 4096-byte page-aligned for zero-copy `O_DIRECT` `pread` and zero per-request `memset`.
pub struct AlignedOutBuf {
    raw: Vec<u8>,
    start: usize,
    cap: usize,
    len: usize,
}

impl AlignedOutBuf {
    pub fn with_capacity(cap: usize) -> Self {
        let cap = cap.clamp(4096, MAX_OUT_BUF_CAP);
        let mut raw = vec![0u8; cap + 8192];
        let addr = raw.as_mut_ptr() as usize;
        let align_off = (4096 - (addr & 4095)) & 4095;
        let start = align_off + 4096 - std::mem::size_of::<FuseOutHeader>();
        Self {
            raw,
            start,
            cap,
            len: 0,
        }
    }

    #[inline]
    pub fn clear(&mut self) {
        self.len = 0;
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    pub fn remaining(&self) -> usize {
        self.cap.saturating_sub(self.len)
    }

    #[inline]
    pub fn truncate(&mut self, new_len: usize) {
        if new_len < self.len {
            self.len = new_len;
        }
    }

    #[inline]
    pub fn reserve_header(&mut self) {
        let hlen = std::mem::size_of::<FuseOutHeader>();
        self.raw[self.start..self.start + hlen].fill(0);
        self.len = hlen;
    }

    #[inline]
    pub fn write_header(&mut self, hdr: &FuseOutHeader) {
        let hlen = std::mem::size_of::<FuseOutHeader>();
        self.raw[self.start..self.start + hlen].copy_from_slice(as_bytes(hdr));
    }

    #[inline]
    pub fn extend_from_slice(&mut self, data: &[u8]) {
        let end = self.len.checked_add(data.len()).expect("AlignedOutBuf overflow");
        if end > self.cap {
            self.grow(end);
        }
        self.raw[self.start + self.len..self.start + end].copy_from_slice(data);
        self.len = end;
    }

    #[inline]
    pub fn push_zeros(&mut self, n: usize) {
        if n == 0 {
            return;
        }
        let end = self.len.checked_add(n).expect("AlignedOutBuf overflow");
        if end > self.cap {
            self.grow(end);
        }
        self.raw[self.start + self.len..self.start + end].fill(0);
        self.len = end;
    }

    /// Checked writable pointer at the current end (4096-byte aligned when `len == 16`).
    /// Returns `Err(ENOMEM)` if `len + need` exceeds `MAX_OUT_BUF_CAP` or overflows.
    #[inline]
    pub fn try_spare_mut_ptr(&mut self, need: usize) -> Result<(*mut u8, usize), i32> {
        let end = self.len.checked_add(need).ok_or(libc::ENOMEM)?;
        if end > MAX_OUT_BUF_CAP {
            return Err(libc::ENOMEM);
        }
        if end > self.cap {
            self.grow(end);
        }
        let ptr = unsafe { self.raw.as_mut_ptr().add(self.start + self.len) };
        Ok((ptr, need))
    }

    #[inline]
    pub fn advance(&mut self, n: usize) {
        debug_assert!(self.len + n <= self.cap);
        self.len += n;
    }

    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        &self.raw[self.start..self.start + self.len]
    }

    #[inline]
    pub fn as_ptr(&self) -> *const u8 {
        unsafe { self.raw.as_ptr().add(self.start) }
    }

    fn grow(&mut self, min_cap: usize) {
        let target = min_cap.min(MAX_OUT_BUF_CAP);
        assert!(min_cap <= MAX_OUT_BUF_CAP, "AlignedOutBuf cap exceeded");
        let new_cap = target
            .checked_next_power_of_two()
            .unwrap_or(MAX_OUT_BUF_CAP)
            .max(self.cap.saturating_mul(2))
            .min(MAX_OUT_BUF_CAP);
        let mut new_raw = vec![0u8; new_cap + 8192];
        let addr = new_raw.as_mut_ptr() as usize;
        let align_off = (4096 - (addr & 4095)) & 4095;
        let new_start = align_off + 4096 - std::mem::size_of::<FuseOutHeader>();
        new_raw[new_start..new_start + self.len]
            .copy_from_slice(&self.raw[self.start..self.start + self.len]);
        self.raw = new_raw;
        self.start = new_start;
        self.cap = new_cap;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn verify_fuse_abi_sizes() {
        assert_eq!(std::mem::size_of::<FuseInHeader>(), 40);
        assert_eq!(std::mem::size_of::<FuseOutHeader>(), 16);
        assert_eq!(std::mem::size_of::<FuseAttr>(), 88);
        assert_eq!(std::mem::size_of::<FuseKstatfs>(), 80);
        assert_eq!(std::mem::size_of::<FuseEntryOut>(), 128);
        assert_eq!(std::mem::size_of::<FuseAttrOut>(), 104);
        assert_eq!(std::mem::size_of::<FuseInitOut>(), 64);
        assert_eq!(std::mem::size_of::<FuseOpenOut>(), 16);
        assert_eq!(std::mem::size_of::<FuseSetattrIn>(), 88);
        assert_eq!(std::mem::size_of::<FuseReadIn>(), 40);
        assert_eq!(std::mem::size_of::<FuseWriteIn>(), 40);
        assert_eq!(std::mem::size_of::<FuseCopyFileRangeIn>(), 56);
        assert_eq!(std::mem::size_of::<FuseDirent>(), 24);
        assert_eq!(std::mem::size_of::<FuseDirentPlus>(), 152);
        assert_eq!(std::mem::size_of::<FuseBackingMap>(), 16);
        assert_eq!(std::mem::size_of::<FuseInterruptIn>(), 8);
        assert_eq!(std::mem::size_of::<FuseNotifyInvalInodeOut>(), 24);

        let mut ob = AlignedOutBuf::with_capacity(65536);
        assert!(ob.is_empty());
        ob.reserve_header();
        let (ptr, _) = ob.try_spare_mut_ptr(4096).unwrap();
        assert_eq!((ptr as usize) % 4096, 0);
        assert_eq!(ob.try_spare_mut_ptr(usize::MAX), Err(libc::ENOMEM));
    }
}
