//! 3FS-inspired K8s-native USRBIO zero-FUSE shared-memory I/O ring (`<mountpoint>/.arc_usrbio`).
//!
//! Architecture:
//! - Each mounted ArcIO volume exposes a hidden node-local virtual Unix domain socket at
//!   `<mountpoint>/.arc_usrbio` (`ARC_USRBIO_NODEID`, never persisted on GPFS).
//! - Any Pod mounting the PVC connects to `<mountpoint>/.arc_usrbio`, negotiates a shared
//!   lock-free SQ/CQ ring (`ring_memfd`) + shared I/O buffer (`data_memfd`) + two wake FDs
//!   (`sq_eventfd`, `cq_eventfd`) via `SCM_RIGHTS`.
//! - Control ops (`OPEN`, `CLOSE`) flow over the Unix socket with `openat2(RESOLVE_IN_ROOT |
//!   RESOLVE_NO_SYMLINKS)` confinement and `SO_PEERCRED` POSIX permission checks.
//! - Data ops (`READ`, `WRITE`, `FSYNC`) flow 100% through the lock-free shared-memory ring
//!   straight to `arcio-node` (`io_uring` batched `IORING_OP_READ` / `IORING_OP_WRITE`), bypassing
//!   `/dev/fuse` and Linux FUSE Page Cache completely while preserving ArcIO quota, QoS, and
//!   hot/cold S3 tiering!

use crate::fs::ArcFs;
use crate::sys;
use anyhow::{anyhow, bail, Result};
use arcio_common::{
    uring_or_pread_exact, uring_or_pwrite_all, validate_relative_subpath, TierSpec, UringRing,
    UringRwOp,
};
use std::collections::HashMap;
use std::ffi::CString;
use std::io::{self, Read, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::io::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

pub const USRBIO_SOCKET_NAME: &str = ".arc_usrbio";
pub const USRBIO_MAGIC: u32 = 0x4155_5242; // "AURB"
pub const USRBIO_VERSION: u32 = 1;

pub const USRBIO_OP_READ: u16 = 1;
pub const USRBIO_OP_WRITE: u16 = 2;
pub const USRBIO_OP_FSYNC: u16 = 3;

pub const USRBIO_O_RDONLY: u32 = 0;
pub const USRBIO_O_WRONLY: u32 = 1;
pub const USRBIO_O_RDWR: u32 = 2;
pub const USRBIO_O_CREAT: u32 = 0x40;
pub const USRBIO_O_TRUNC: u32 = 0x200;

const CMD_OPEN: u32 = 1;
const CMD_CLOSE: u32 = 2;

const MAX_USRBIO_CONNS: usize = 64;
const MAX_HANDLES_PER_CONN: usize = 1024;
const MAX_RING_ENTRIES: u32 = 4096;
const MIN_RING_ENTRIES: u32 = 16;
const MAX_DATA_MEMFD_BYTES: usize = 256 * 1024 * 1024; // 256 MiB per connection hard cap
const MAX_PATH_BYTES: usize = 4096;
const USRBIO_WORKER_STACK_BYTES: usize = 2 * 1024 * 1024;
const ADAPTIVE_SPIN_ITERS: u32 = 1200;
const MAX_DRAIN_WAKE_ITERS: usize = 64;

#[inline]
fn align_up(v: usize, align: usize) -> usize {
    (v.saturating_add(align - 1)) & !(align - 1)
}

#[repr(C)]
#[derive(Clone, Copy)]
struct UsrbioInitReq {
    magic: u32,
    version: u32,
    ring_entries: u32,
    _pad: u32,
    data_size: u64,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct UsrbioInitResp {
    status: i32,
    max_inflight: u32,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct UsrbioCtrlReq {
    cmd: u32,
    flags: u32,
    mode: u32,
    path_len: u32,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct UsrbioCtrlResp {
    status: i32,
    handle_id: u32,
    file_size: u64,
}

/// Cacheline-separated lock-free ring header mapped at byte 0 of `ring_memfd`.
#[repr(C)]
pub struct UsrbioRingHeader {
    // Cacheline 0: immutable layout metadata
    pub magic: u32,
    pub version: u32,
    pub ring_entries: u32,
    pub ring_mask: u32,
    pub sq_offset: u32,
    pub cq_offset: u32,
    pub data_size: u64,
    _pad0: [u8; 32],
    // Cacheline 1: client-written cursors
    pub sq_tail: AtomicU32,
    pub cq_head: AtomicU32,
    pub client_sleeping: AtomicU32,
    _pad1: [u8; 52],
    // Cacheline 2: server-written cursors
    pub sq_head: AtomicU32,
    pub cq_tail: AtomicU32,
    pub server_sleeping: AtomicU32,
    _pad2: [u8; 52],
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct UsrbioSqe {
    pub user_data: u64,
    pub file_offset: u64,
    pub buf_offset: u64,
    pub len: u32,
    pub handle_id: u32,
    pub opcode: u16,
    pub flags: u16,
    pub reserved: [u32; 3],
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct UsrbioCqe {
    pub user_data: u64,
    pub res: i64,
    pub flags: u32,
    pub pad: u32,
}

const RING_HEADER_SIZE: usize = std::mem::size_of::<UsrbioRingHeader>();
const SQE_SIZE: usize = std::mem::size_of::<UsrbioSqe>();
const CQE_SIZE: usize = std::mem::size_of::<UsrbioCqe>();

fn ring_layout(entries: u32) -> (usize, usize, usize) {
    let sq_off = align_up(RING_HEADER_SIZE, 64);
    let cq_off = align_up(sq_off + (entries as usize) * SQE_SIZE, 64);
    let total = align_up(cq_off + (entries as usize) * CQE_SIZE, 4096);
    (sq_off, cq_off, total)
}

fn struct_as_bytes<T>(val: &T) -> &[u8] {
    unsafe { std::slice::from_raw_parts(val as *const T as *const u8, std::mem::size_of::<T>()) }
}

fn struct_as_bytes_mut<T>(val: &mut T) -> &mut [u8] {
    unsafe {
        std::slice::from_raw_parts_mut(val as *mut T as *mut u8, std::mem::size_of::<T>())
    }
}

struct MmapRegion {
    ptr: *mut u8,
    len: usize,
}

unsafe impl Send for MmapRegion {}
unsafe impl Sync for MmapRegion {}

impl MmapRegion {
    fn map_shared(fd: RawFd, len: usize) -> io::Result<Self> {
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                fd,
                0,
            )
        };
        if ptr == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        Ok(Self {
            ptr: ptr as *mut u8,
            len,
        })
    }

    #[inline]
    fn header(&self) -> &UsrbioRingHeader {
        unsafe { &*(self.ptr as *const UsrbioRingHeader) }
    }

    #[inline]
    fn sqe_at(&self, sq_off: usize, idx: usize) -> *mut UsrbioSqe {
        unsafe { (self.ptr.add(sq_off) as *mut UsrbioSqe).add(idx) }
    }

    #[inline]
    fn cqe_at(&self, cq_off: usize, idx: usize) -> *mut UsrbioCqe {
        unsafe { (self.ptr.add(cq_off) as *mut UsrbioCqe).add(idx) }
    }

    #[inline]
    unsafe fn data_slice(&self, off: usize, len: usize) -> &[u8] {
        std::slice::from_raw_parts(self.ptr.add(off), len)
    }

    #[inline]
    #[allow(clippy::mut_from_ref)]
    unsafe fn data_slice_mut(&self, off: usize, len: usize) -> &mut [u8] {
        std::slice::from_raw_parts_mut(self.ptr.add(off), len)
    }
}

impl Drop for MmapRegion {
    fn drop(&mut self) {
        if !self.ptr.is_null() && self.len > 0 {
            unsafe {
                libc::munmap(self.ptr as *mut libc::c_void, self.len);
            }
        }
    }
}

// ---------- Cross-platform shm & wakeup helpers (native memfd+eventfd on Linux) ----------

#[cfg(target_os = "linux")]
fn create_shm_fd(name: &str, size: usize) -> io::Result<OwnedFd> {
    sys::memfd_create_sized(name, size)
}

#[cfg(not(target_os = "linux"))]
fn create_shm_fd(name: &str, size: usize) -> io::Result<OwnedFd> {
    let p = std::env::temp_dir().join(format!(
        "arcio_usrbio_{}_{}_{}",
        name,
        std::process::id(),
        uuid::Uuid::new_v4().simple()
    ));
    let cpath = CString::new(p.as_os_str().as_bytes())
        .map_err(|_| io::Error::from_raw_os_error(libc::EINVAL))?;
    let fd = unsafe {
        libc::open(
            cpath.as_ptr(),
            libc::O_RDWR | libc::O_CREAT | libc::O_EXCL | libc::O_CLOEXEC,
            0o600,
        )
    };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    let _ = unsafe { libc::unlink(cpath.as_ptr()) };
    let owned = unsafe { OwnedFd::from_raw_fd(fd) };
    if unsafe { libc::ftruncate(fd, size as libc::off_t) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(owned)
}

fn set_nonblocking(fd: RawFd) {
    unsafe {
        let flags = libc::fcntl(fd, libc::F_GETFL);
        if flags >= 0 {
            let _ = libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK);
        }
    }
}

#[cfg(target_os = "linux")]
fn create_wake_pair() -> io::Result<(OwnedFd, OwnedFd)> {
    let a = sys::eventfd_create()?;
    set_nonblocking(a.as_raw_fd());
    let dup = unsafe { libc::fcntl(a.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 0) };
    if dup < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok((a, unsafe { OwnedFd::from_raw_fd(dup) }))
}

#[cfg(not(target_os = "linux"))]
fn create_wake_pair() -> io::Result<(OwnedFd, OwnedFd)> {
    let mut sv = [-1i32; 2];
    if unsafe { libc::socketpair(libc::AF_UNIX, libc::SOCK_STREAM, 0, sv.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    for &fd in &sv {
        unsafe {
            let _ = libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC);
        }
        set_nonblocking(fd);
    }
    Ok(unsafe { (OwnedFd::from_raw_fd(sv[0]), OwnedFd::from_raw_fd(sv[1])) })
}

#[inline]
fn signal_wake(fd: RawFd) {
    let val = 1u64.to_ne_bytes();
    unsafe {
        let _ = libc::write(fd, val.as_ptr() as *const libc::c_void, val.len());
    }
}

#[inline]
fn drain_wake(fd: RawFd) {
    let mut buf = [0u8; 64];
    for _ in 0..MAX_DRAIN_WAKE_ITERS {
        let n = unsafe { libc::read(fd, buf.as_mut_ptr() as *mut libc::c_void, buf.len()) };
        if n <= 0 {
            break;
        }
    }
}

fn is_valid_wake_fd(fd: RawFd) -> bool {
    let Ok(st) = sys::fstat_empty_path(fd) else {
        return false;
    };
    let ftype = st.st_mode & libc::S_IFMT;
    // Reject regular files, character/block devices (e.g. /dev/zero), and directories
    !matches!(
        ftype,
        libc::S_IFREG | libc::S_IFCHR | libc::S_IFBLK | libc::S_IFDIR
    )
}

fn send_with_fds(sock: RawFd, payload: &[u8], fds: &[RawFd]) -> io::Result<()> {
    let mut iov = libc::iovec {
        iov_base: payload.as_ptr() as *mut libc::c_void,
        iov_len: payload.len(),
    };
    let fds_bytes = std::mem::size_of_val(fds);
    let cmsg_space = unsafe { libc::CMSG_SPACE(fds_bytes as u32) as usize };
    let mut cmsg_buf = vec![0usize; cmsg_space.div_ceil(std::mem::size_of::<usize>())];

    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &mut iov;
    msg.msg_iovlen = 1;
    msg.msg_control = cmsg_buf.as_mut_ptr() as *mut libc::c_void;
    #[allow(clippy::unnecessary_cast)]
    {
        msg.msg_controllen = cmsg_space as _;
    }

    unsafe {
        let cmsg = libc::CMSG_FIRSTHDR(&msg);
        if cmsg.is_null() {
            return Err(io::Error::from_raw_os_error(libc::EINVAL));
        }
        (*cmsg).cmsg_level = libc::SOL_SOCKET;
        (*cmsg).cmsg_type = libc::SCM_RIGHTS;
        #[allow(clippy::unnecessary_cast)]
        {
            (*cmsg).cmsg_len = libc::CMSG_LEN(fds_bytes as u32) as _;
        }
        std::ptr::copy_nonoverlapping(
            fds.as_ptr() as *const u8,
            libc::CMSG_DATA(cmsg),
            fds_bytes,
        );
    }

    loop {
        let n = unsafe { libc::sendmsg(sock, &msg, 0) };
        if n < 0 {
            let e = io::Error::last_os_error();
            if e.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(e);
        }
        if (n as usize) != payload.len() {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "short sendmsg on USRBIO handshake",
            ));
        }
        return Ok(());
    }
}

fn recv_with_fds(
    sock: RawFd,
    payload: &mut [u8],
    min_fds: usize,
    max_fds: usize,
) -> io::Result<Vec<OwnedFd>> {
    let mut iov = libc::iovec {
        iov_base: payload.as_mut_ptr() as *mut libc::c_void,
        iov_len: payload.len(),
    };
    let fds_bytes = max_fds * std::mem::size_of::<RawFd>();
    let cmsg_space = unsafe { libc::CMSG_SPACE(fds_bytes as u32) as usize };
    let mut cmsg_buf = vec![0usize; cmsg_space.div_ceil(std::mem::size_of::<usize>())];

    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &mut iov;
    msg.msg_iovlen = 1;
    msg.msg_control = cmsg_buf.as_mut_ptr() as *mut libc::c_void;
    #[allow(clippy::unnecessary_cast)]
    {
        msg.msg_controllen = cmsg_space as _;
    }

    #[cfg(target_os = "linux")]
    let flags = libc::MSG_CMSG_CLOEXEC;
    #[cfg(not(target_os = "linux"))]
    let flags = 0;

    let n = loop {
        let r = unsafe { libc::recvmsg(sock, &mut msg, flags) };
        if r < 0 {
            let e = io::Error::last_os_error();
            if e.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(e);
        }
        break r as usize;
    };

    // ALWAYS extract and wrap received SCM_RIGHTS FDs BEFORE checking payload length / truncation flags,
    // so Rust's Drop closes every kernel-installed FD on any error path (prevents FD-exhaustion DoS)!
    let mut received = Vec::with_capacity(max_fds);
    unsafe {
        let mut cmsg = libc::CMSG_FIRSTHDR(&msg);
        while !cmsg.is_null() {
            if (*cmsg).cmsg_level == libc::SOL_SOCKET && (*cmsg).cmsg_type == libc::SCM_RIGHTS {
                let data_ptr = libc::CMSG_DATA(cmsg);
                let data_len = ((*cmsg).cmsg_len as usize)
                    .saturating_sub(data_ptr as usize - cmsg as usize);
                let count = data_len / std::mem::size_of::<RawFd>();
                for i in 0..count {
                    let mut raw: RawFd = -1;
                    std::ptr::copy_nonoverlapping(
                        data_ptr.add(i * std::mem::size_of::<RawFd>()),
                        &mut raw as *mut RawFd as *mut u8,
                        std::mem::size_of::<RawFd>(),
                    );
                    if raw >= 0 {
                        let _ = libc::fcntl(raw, libc::F_SETFD, libc::FD_CLOEXEC);
                        received.push(OwnedFd::from_raw_fd(raw));
                    }
                }
            }
            cmsg = libc::CMSG_NXTHDR(&msg, cmsg);
        }
    }

    if (msg.msg_flags & (libc::MSG_TRUNC | libc::MSG_CTRUNC)) != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "USRBIO handshake recvmsg truncated",
        ));
    }
    if n != payload.len() {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "truncated USRBIO handshake",
        ));
    }
    if received.len() < min_fds || received.len() > max_fds {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "expected {}..={} SCM_RIGHTS fds, got {}",
                min_fds,
                max_fds,
                received.len()
            ),
        ));
    }
    Ok(received)
}

#[cfg(target_os = "linux")]
fn peer_uid_gid(sock: RawFd) -> (u32, u32) {
    let mut cred: libc::ucred = unsafe { std::mem::zeroed() };
    let mut len = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
    let ret = unsafe {
        libc::getsockopt(
            sock,
            libc::SOL_SOCKET,
            libc::SO_PEERCRED,
            &mut cred as *mut libc::ucred as *mut libc::c_void,
            &mut len,
        )
    };
    if ret == 0 {
        (cred.uid, cred.gid)
    } else {
        (u32::MAX, u32::MAX)
    }
}

#[cfg(not(target_os = "linux"))]
fn peer_uid_gid(sock: RawFd) -> (u32, u32) {
    let mut uid: libc::uid_t = u32::MAX;
    let mut gid: libc::gid_t = u32::MAX;
    if unsafe { libc::getpeereid(sock, &mut uid, &mut gid) } == 0 {
        (uid, gid)
    } else {
        (u32::MAX, u32::MAX)
    }
}

fn dir_dev_ino(fd: RawFd) -> Option<(u64, u64)> {
    let st = sys::fstat_empty_path(fd).ok()?;
    if (st.st_mode & libc::S_IFMT) != libc::S_IFDIR {
        return None;
    }
    #[allow(clippy::unnecessary_cast)]
    Some((st.st_dev as u64, st.st_ino as u64))
}

/// Kernel-verified per-connection read-only enforcement for USRBIO:
/// A client is granted write capability ONLY if it passes a 5th `SCM_RIGHTS` FD pointing to the
/// exact same mounted volume root `(st_dev, st_ino)` AND the kernel reports `ST_RDONLY == 0`
/// on that `struct file`'s `vfsmount` (blocking writes for both CSI `readOnly: true` AND
/// container `volumeMounts[].readOnly: true` bind mounts while still allowing fast USRBIO reads).
fn verify_mount_fd_writable(fd: RawFd, expected_dev_ino: Option<(u64, u64)>) -> bool {
    let Some(expected) = expected_dev_ino else {
        return false;
    };
    let Some(actual) = dir_dev_ino(fd) else {
        return false;
    };
    if actual != expected {
        return false;
    }
    let mut stvfs: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::fstatvfs(fd, &mut stvfs) } != 0 {
        return false;
    }
    #[allow(clippy::unnecessary_cast)]
    let readonly = ((stvfs.f_flag as u64) & (libc::ST_RDONLY as u64)) != 0;
    !readonly
}

/// Bind `<mount_dir>/.arc_usrbio` cleanly even when `mount_dir` exceeds Linux's 108-byte `sun_path` limit
/// (e.g. Kubernetes CSI `/var/lib/kubelet/plugins/kubernetes.io/csi/arcio.csi.io/<sha256>/globalmount`).
/// Also returns the volume root `(st_dev, st_ino)` used to verify client write capability proofs.
fn bind_usrbio_socket(mount_dir: &Path) -> io::Result<(UnixListener, Option<(u64, u64)>)> {
    let cdir = CString::new(mount_dir.as_os_str().as_bytes())
        .map_err(|_| io::Error::from_raw_os_error(libc::EINVAL))?;
    let dir_fd = unsafe {
        libc::open(
            cdir.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
        )
    };
    if dir_fd < 0 {
        return Err(io::Error::last_os_error());
    }
    let dir_guard = unsafe { OwnedFd::from_raw_fd(dir_fd) };
    let dev_ino = dir_dev_ino(dir_guard.as_raw_fd());
    #[cfg(target_os = "linux")]
    {
        let cname = CString::new(USRBIO_SOCKET_NAME).unwrap();
        let _ = unsafe { libc::unlinkat(dir_guard.as_raw_fd(), cname.as_ptr(), 0) };
        let short_path = format!("/proc/self/fd/{}/{}", dir_guard.as_raw_fd(), USRBIO_SOCKET_NAME);
        let listener = UnixListener::bind(&short_path)?;
        Ok((listener, dev_ino))
    }
    #[cfg(not(target_os = "linux"))]
    {
        let sock_path = mount_dir.join(USRBIO_SOCKET_NAME);
        let _ = std::fs::remove_file(&sock_path);
        let listener = UnixListener::bind(&sock_path)?;
        Ok((listener, dev_ino))
    }
}

/// Connect to `<mount_dir>/.arc_usrbio` and return `(stream, mount_dir_fd)` so the client can
/// pass `mount_dir_fd` over `SCM_RIGHTS` as kernel-verifiable proof of mount writability.
fn connect_usrbio_socket(mount_dir: &Path) -> io::Result<(UnixStream, OwnedFd)> {
    let cdir = CString::new(mount_dir.as_os_str().as_bytes())
        .map_err(|_| io::Error::from_raw_os_error(libc::EINVAL))?;
    let dir_fd = unsafe {
        libc::open(
            cdir.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
        )
    };
    if dir_fd < 0 {
        return Err(io::Error::last_os_error());
    }
    let dir_guard = unsafe { OwnedFd::from_raw_fd(dir_fd) };
    #[cfg(target_os = "linux")]
    {
        let short_path = format!("/proc/self/fd/{}/{}", dir_guard.as_raw_fd(), USRBIO_SOCKET_NAME);
        let stream = UnixStream::connect(&short_path)?;
        Ok((stream, dir_guard))
    }
    #[cfg(not(target_os = "linux"))]
    {
        let stream = UnixStream::connect(mount_dir.join(USRBIO_SOCKET_NAME))?;
        Ok((stream, dir_guard))
    }
}

fn unlink_usrbio_socket(mount_dir: &Path) {
    let Ok(cdir) = CString::new(mount_dir.as_os_str().as_bytes()) else {
        return;
    };
    let dir_fd = unsafe {
        libc::open(
            cdir.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
        )
    };
    if dir_fd < 0 {
        return;
    }
    let _dir_guard = unsafe { OwnedFd::from_raw_fd(dir_fd) };
    let cname = CString::new(USRBIO_SOCKET_NAME).unwrap();
    let _ = unsafe { libc::unlinkat(dir_fd, cname.as_ptr(), 0) };
}

fn check_posix_perm_bits(
    st: &libc::stat,
    uid: u32,
    gid: u32,
    want_read: bool,
    want_write: bool,
    want_exec: bool,
) -> bool {
    if uid == 0 {
        return true;
    }
    let mode = sys::mode_u32(st.st_mode);
    let shift = if st.st_uid == uid {
        6
    } else if st.st_gid == gid {
        3
    } else {
        0
    };
    let perms = (mode >> shift) & 0o7;
    if want_read && (perms & 0o4) == 0 {
        return false;
    }
    if want_write && (perms & 0o2) == 0 {
        return false;
    }
    if want_exec && (perms & 0o1) == 0 {
        return false;
    }
    true
}

fn check_posix_perm(st: &libc::stat, uid: u32, gid: u32, want_read: bool, want_write: bool) -> bool {
    check_posix_perm_bits(st, uid, gid, want_read, want_write, false)
}

/// Walk intermediate directory components inside `root_dir` enforcing `RESOLVE_NO_SYMLINKS`
/// AND POSIX directory traverse (`+x`) permissions for `(peer_uid, peer_gid)` at every step!
fn open_parent_dir_confined_checked(
    root_dir: &Path,
    parent_rel: &Path,
    peer_uid: u32,
    peer_gid: u32,
) -> std::result::Result<OwnedFd, i32> {
    let croot = CString::new(root_dir.as_os_str().as_bytes()).map_err(|_| libc::EINVAL)?;
    let root_raw = unsafe {
        libc::open(
            croot.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
    };
    if root_raw < 0 {
        return Err(sys::last_errno());
    }
    let mut cur = unsafe { OwnedFd::from_raw_fd(root_raw) };
    for comp in parent_rel.components() {
        let seg = match comp {
            std::path::Component::Normal(s) => s,
            std::path::Component::CurDir => continue,
            _ => return Err(libc::EINVAL),
        };
        if peer_uid != 0 {
            let st = sys::fstat_empty_path(cur.as_raw_fd())?;
            if !check_posix_perm_bits(&st, peer_uid, peer_gid, false, false, true) {
                return Err(libc::EACCES);
            }
        }
        let cname = CString::new(seg.as_bytes()).map_err(|_| libc::EINVAL)?;
        cur = sys::openat2_no_symlinks_owned(
            cur.as_raw_fd(),
            &cname,
            (libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC) as u64,
            0,
        )?;
    }
    if peer_uid != 0 {
        let st = sys::fstat_empty_path(cur.as_raw_fd())?;
        if !check_posix_perm_bits(&st, peer_uid, peer_gid, false, false, true) {
            return Err(libc::EACCES);
        }
    }
    Ok(cur)
}

// ================================ SERVER SIDE ================================

enum UsrbioHandleKind {
    Hot {
        fd: OwnedFd,
        dev: u64,
        ino: u64,
        known_size: u64,
        readable: bool,
        writable: bool,
    },
    Cold {
        spec: TierSpec,
        readable: bool,
    },
}

pub struct UsrbioServer {
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl UsrbioServer {
    /// Start the mountpoint-local USRBIO listener on a background thread (safe to call immediately
    /// after FUSE workers are running; binds `<mountpoint>/.arc_usrbio` via FUSE virtual socket).
    pub fn spawn(mountpoint: PathBuf, fs: Arc<ArcFs>) -> Self {
        let enabled = std::env::var("ARCIO_USRBIO_ENABLED")
            .map(|v| !(v.eq_ignore_ascii_case("false") || v == "0"))
            .unwrap_or(true);
        let stop = Arc::new(AtomicBool::new(false));
        if !enabled {
            return Self { stop, handle: None };
        }
        let stop_c = stop.clone();
        let safe_prefix: String = fs
            .vol_id
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
            .take(8)
            .collect();
        let handle = std::thread::Builder::new()
            .name(format!("usrbio-{}", safe_prefix))
            .stack_size(USRBIO_WORKER_STACK_BYTES)
            .spawn(move || {
                usrbio_accept_loop(mountpoint, fs, stop_c);
            })
            .ok();
        Self { stop, handle }
    }

    pub fn stop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

impl Drop for UsrbioServer {
    fn drop(&mut self) {
        self.stop();
    }
}

fn usrbio_accept_loop(mountpoint: PathBuf, fs: Arc<ArcFs>, stop: Arc<AtomicBool>) {
    // Bind virtual socket `<mountpoint>/.arc_usrbio` (retry briefly in case FUSE_INIT is still settling)
    let mut listener_opt = None;
    for attempt in 0..20 {
        if stop.load(Ordering::Acquire) {
            return;
        }
        fs.usrbio_binding.store(true, Ordering::Release);
        let res = bind_usrbio_socket(&mountpoint);
        fs.usrbio_binding.store(false, Ordering::Release);
        match res {
            Ok(l) => {
                listener_opt = Some(l);
                break;
            }
            Err(e) => {
                if attempt == 19 {
                    tracing::warn!(
                        vol_id = %fs.vol_id,
                        mountpoint = %mountpoint.display(),
                        error = %e,
                        "USRBIO listener bind failed; continuing in pure FUSE mode"
                    );
                    return;
                }
                std::thread::sleep(Duration::from_millis(50));
            }
        }
    }
    let Some((listener, mount_dev_ino)) = listener_opt else {
        return;
    };
    let _ = listener.set_nonblocking(true);
    let active_conns = Arc::new(AtomicUsize::new(0));
    let mut conn_threads: Vec<JoinHandle<()>> = Vec::new();
    tracing::info!(
        vol_id = %fs.vol_id,
        mountpoint = %mountpoint.display(),
        "USRBIO shared-memory ring listener active"
    );

    let lfd = listener.as_raw_fd();
    while !stop.load(Ordering::Acquire) {
        // Reap finished connection thread handles so the vec stays strictly bounded
        if !conn_threads.is_empty() {
            let mut still_running = Vec::with_capacity(conn_threads.len());
            for h in conn_threads.drain(..) {
                if h.is_finished() {
                    let _ = h.join();
                } else {
                    still_running.push(h);
                }
            }
            conn_threads = still_running;
        }
        let mut pfd = libc::pollfd {
            fd: lfd,
            events: libc::POLLIN,
            revents: 0,
        };
        let pr = unsafe { libc::poll(&mut pfd, 1, 25) };
        if pr <= 0 {
            continue;
        }
        loop {
            match listener.accept() {
                Ok((stream, _)) => {
                    if active_conns.load(Ordering::Acquire) >= MAX_USRBIO_CONNS {
                        tracing::warn!(vol_id = %fs.vol_id, "USRBIO max connection limit reached");
                        drop(stream);
                        continue;
                    }
                    active_conns.fetch_add(1, Ordering::AcqRel);
                    let fs_c = fs.clone();
                    let stop_c = stop.clone();
                    let conns_c = active_conns.clone();
                    match std::thread::Builder::new()
                        .name(format!(
                            "usrbio-conn-{}",
                            fs.vol_id.chars().take(6).collect::<String>()
                        ))
                        .stack_size(USRBIO_WORKER_STACK_BYTES)
                        .spawn(move || {
                            let _ = serve_usrbio_connection(stream, fs_c, stop_c, mount_dev_ino);
                            conns_c.fetch_sub(1, Ordering::AcqRel);
                        }) {
                        Ok(h) => conn_threads.push(h),
                        Err(_) => {
                            active_conns.fetch_sub(1, Ordering::AcqRel);
                        }
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(_) => break,
            }
        }
    }

    drop(listener);
    // Join all active USRBIO connection threads BEFORE unlinking socket and returning from `stop()`
    // so no detached thread mutates `ArcFs`/quota after `drain_for_handoff_v2` or `unmount_in_place`!
    for h in conn_threads {
        let _ = h.join();
    }
    fs.usrbio_binding.store(true, Ordering::Release);
    unlink_usrbio_socket(&mountpoint);
    fs.usrbio_binding.store(false, Ordering::Release);
    fs.usrbio_bound.store(false, Ordering::Release);
}

fn serve_usrbio_connection(
    mut ctrl: UnixStream,
    fs: Arc<ArcFs>,
    stop: Arc<AtomicBool>,
    mount_dev_ino: Option<(u64, u64)>,
) -> Result<()> {
    let _ = ctrl.set_nonblocking(false);
    let _ = ctrl.set_read_timeout(Some(Duration::from_secs(5)));
    let (peer_uid, peer_gid) = peer_uid_gid(ctrl.as_raw_fd());

    let mut init_req = UsrbioInitReq {
        magic: 0,
        version: 0,
        ring_entries: 0,
        _pad: 0,
        data_size: 0,
    };
    let mut fd_iter =
        recv_with_fds(ctrl.as_raw_fd(), struct_as_bytes_mut(&mut init_req), 4, 5)?.into_iter();
    let ring_fd = fd_iter.next().unwrap();
    let data_fd = fd_iter.next().unwrap();
    let sq_wake_fd = fd_iter.next().unwrap();
    let cq_wake_fd = fd_iter.next().unwrap();
    // Immediately verify and drop the optional 5th mount_dir_fd so we never pin the client's mountpoint!
    let conn_writable = fd_iter
        .next()
        .map(|mfd| verify_mount_fd_writable(mfd.as_raw_fd(), mount_dev_ino))
        .unwrap_or(false);
    if !is_valid_wake_fd(sq_wake_fd.as_raw_fd()) || !is_valid_wake_fd(cq_wake_fd.as_raw_fd()) {
        let resp = UsrbioInitResp {
            status: -libc::EINVAL,
            max_inflight: 0,
        };
        let _ = ctrl.write_all(struct_as_bytes(&resp));
        bail!("invalid USRBIO wake fd type");
    }
    set_nonblocking(sq_wake_fd.as_raw_fd());
    set_nonblocking(cq_wake_fd.as_raw_fd());

    let valid = init_req.magic == USRBIO_MAGIC
        && init_req.version == USRBIO_VERSION
        && init_req.ring_entries.is_power_of_two()
        && (MIN_RING_ENTRIES..=MAX_RING_ENTRIES).contains(&init_req.ring_entries)
        && init_req.data_size >= 4096
        && (init_req.data_size as usize) <= MAX_DATA_MEMFD_BYTES;
    if !valid {
        let resp = UsrbioInitResp {
            status: -libc::EINVAL,
            max_inflight: 0,
        };
        let _ = ctrl.write_all(struct_as_bytes(&resp));
        bail!("invalid USRBIO init params");
    }

    // CRITICAL SECURITY CHECK: require Linux `F_SEAL_SHRINK` on both client-supplied memfds BEFORE
    // `fstat` and `mmap`, preventing any unprivileged Pod from calling `ftruncate(0)` to crash `arcio-node` with SIGBUS!
    if !sys::verify_memfd_sealed_no_shrink(ring_fd.as_raw_fd())
        || !sys::verify_memfd_sealed_no_shrink(data_fd.as_raw_fd())
    {
        let resp = UsrbioInitResp {
            status: -libc::EPERM,
            max_inflight: 0,
        };
        let _ = ctrl.write_all(struct_as_bytes(&resp));
        bail!("USRBIO shm fd missing F_SEAL_SHRINK seal");
    }

    let (sq_off, cq_off, expected_ring_len) = ring_layout(init_req.ring_entries);
    let ring_st = sys::fstat_empty_path(ring_fd.as_raw_fd())
        .map_err(|e| anyhow!("fstat ring_fd errno={}", e))?;
    let data_st = sys::fstat_empty_path(data_fd.as_raw_fd())
        .map_err(|e| anyhow!("fstat data_fd errno={}", e))?;
    if (ring_st.st_size.max(0) as usize) < expected_ring_len
        || (data_st.st_size.max(0) as u64) < init_req.data_size
    {
        let resp = UsrbioInitResp {
            status: -libc::EINVAL,
            max_inflight: 0,
        };
        let _ = ctrl.write_all(struct_as_bytes(&resp));
        bail!("USRBIO shm fd smaller than declared size");
    }

    let ring_map = MmapRegion::map_shared(ring_fd.as_raw_fd(), expected_ring_len)?;
    let data_map = MmapRegion::map_shared(data_fd.as_raw_fd(), init_req.data_size as usize)?;
    let ring_entries = init_req.ring_entries;
    let ring_mask = ring_entries - 1;
    let data_size = init_req.data_size as usize;

    let resp = UsrbioInitResp {
        status: 0,
        max_inflight: ring_entries,
    };
    ctrl.write_all(struct_as_bytes(&resp))?;
    // Keep a bounded socket read timeout so a stalled/malicious client can NEVER hang `UsrbioServer::stop()`!
    let _ = ctrl.set_read_timeout(Some(Duration::from_millis(500)));

    let mut handles: HashMap<u32, UsrbioHandleKind> = HashMap::new();
    let mut next_hid: u32 = 1;
    let mut uring = UringRing::new(64).ok();
    let mut batch: Vec<UsrbioSqe> = Vec::with_capacity(64);
    // Keep server-authoritative cursors locally (client can only corrupt its own SHM view, not our ring state!)
    let mut local_sq_head: u32 = 0;
    let mut local_cq_tail: u32 = 0;

    let hdr = ring_map.header();
    let ctrl_fd = ctrl.as_raw_fd();
    let sq_wfd = sq_wake_fd.as_raw_fd();
    let cq_wfd = cq_wake_fd.as_raw_fd();

    while !stop.load(Ordering::Acquire) {
        // 1. Drain any ready SQEs in batches (adaptive spin keeps QD=1 latency minimal with 0 wake syscalls)
        let mut did_work = false;
        for _ in 0..ADAPTIVE_SPIN_ITERS {
            let sq_tail = hdr.sq_tail.load(Ordering::Acquire);
            if local_sq_head != sq_tail {
                let cq_head = hdr.cq_head.load(Ordering::Acquire);
                let cq_in_use = local_cq_tail.wrapping_sub(cq_head);
                let cq_free = ring_entries.saturating_sub(cq_in_use);
                if cq_free == 0 {
                    // CQ is full: do NOT overwrite unconsumed CQEs; wake client and wait for it to drain CQ
                    if hdr.client_sleeping.load(Ordering::SeqCst) != 0 {
                        signal_wake(cq_wfd);
                    }
                    break;
                }
                did_work = true;
                let avail = sq_tail
                    .wrapping_sub(local_sq_head)
                    .min(ring_entries)
                    .min(cq_free)
                    .min(64) as usize;
                batch.clear();
                for i in 0..avail {
                    let slot = (local_sq_head.wrapping_add(i as u32) & ring_mask) as usize;
                    batch.push(unsafe { std::ptr::read_volatile(ring_map.sqe_at(sq_off, slot)) });
                }
                local_sq_head = local_sq_head.wrapping_add(avail as u32);
                hdr.sq_head.store(local_sq_head, Ordering::Release);

                execute_sqe_batch(
                    &fs,
                    &mut handles,
                    &mut uring,
                    &data_map,
                    data_size,
                    &batch,
                    &ring_map,
                    cq_off,
                    ring_mask,
                    &mut local_cq_tail,
                    cq_wfd,
                );
                // Keep looping immediately if more SQEs arrived
                continue;
            }
            if !did_work {
                break;
            }
            std::hint::spin_loop();
        }

        // 2. Check control socket non-blocking or sleep in poll([ctrl_fd, sq_wfd])
        hdr.server_sleeping.store(1, Ordering::SeqCst);
        // Re-check SQ after setting server_sleeping to avoid lost wakeup (Dekker barrier),
        // only skipping poll when CQ also has space so we never busy-spin on a full CQ!
        let cq_free = ring_entries
            .saturating_sub(local_cq_tail.wrapping_sub(hdr.cq_head.load(Ordering::Acquire)));
        if cq_free > 0 && local_sq_head != hdr.sq_tail.load(Ordering::SeqCst) {
            hdr.server_sleeping.store(0, Ordering::Release);
            continue;
        }

        let mut pfds = [
            libc::pollfd {
                fd: ctrl_fd,
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: sq_wfd,
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        let pr = unsafe { libc::poll(pfds.as_mut_ptr(), 2, 100) };
        hdr.server_sleeping.store(0, Ordering::Release);

        if pr < 0 {
            let e = sys::last_errno();
            if e == libc::EINTR {
                continue;
            }
            break;
        }
        if pr == 0 {
            continue;
        }
        if (pfds[1].revents & libc::POLLIN) != 0 {
            drain_wake(sq_wfd);
        }
        if (pfds[0].revents & (libc::POLLIN | libc::POLLHUP | libc::POLLERR)) != 0
            && !handle_ctrl_rpc(
                &mut ctrl,
                &fs,
                peer_uid,
                peer_gid,
                conn_writable,
                &mut handles,
                &mut next_hid,
                &stop,
            )
        {
            break;
        }
    }
    Ok(())
}

fn read_exact_stoppable(
    ctrl: &mut UnixStream,
    buf: &mut [u8],
    stop: &AtomicBool,
) -> bool {
    let mut off = 0usize;
    let deadline = Instant::now() + Duration::from_secs(5);
    while off < buf.len() {
        if stop.load(Ordering::Acquire) || Instant::now() >= deadline {
            return false;
        }
        match ctrl.read(&mut buf[off..]) {
            Ok(0) => return false,
            Ok(n) => off += n,
            Err(e)
                if e.kind() == io::ErrorKind::Interrupted
                    || e.kind() == io::ErrorKind::WouldBlock
                    || e.kind() == io::ErrorKind::TimedOut =>
            {
                continue;
            }
            Err(_) => return false,
        }
    }
    true
}

#[allow(clippy::too_many_arguments)]
fn handle_ctrl_rpc(
    ctrl: &mut UnixStream,
    fs: &Arc<ArcFs>,
    peer_uid: u32,
    peer_gid: u32,
    conn_writable: bool,
    handles: &mut HashMap<u32, UsrbioHandleKind>,
    next_hid: &mut u32,
    stop: &AtomicBool,
) -> bool {
    let mut req = UsrbioCtrlReq {
        cmd: 0,
        flags: 0,
        mode: 0,
        path_len: 0,
    };
    if !read_exact_stoppable(ctrl, struct_as_bytes_mut(&mut req), stop) {
        return false;
    }

    match req.cmd {
        CMD_OPEN => {
            if req.path_len == 0 || (req.path_len as usize) > MAX_PATH_BYTES {
                let resp = UsrbioCtrlResp {
                    status: -libc::EINVAL,
                    handle_id: 0,
                    file_size: 0,
                };
                return ctrl.write_all(struct_as_bytes(&resp)).is_ok();
            }
            let mut path_buf = vec![0u8; req.path_len as usize];
            if !read_exact_stoppable(ctrl, &mut path_buf, stop) {
                return false;
            }
            let resp = match std::str::from_utf8(&path_buf) {
                Ok(rel_str) => usrbio_open_file(
                    fs,
                    peer_uid,
                    peer_gid,
                    conn_writable,
                    rel_str,
                    req.flags,
                    req.mode,
                    handles,
                    next_hid,
                ),
                Err(_) => UsrbioCtrlResp {
                    status: -libc::EINVAL,
                    handle_id: 0,
                    file_size: 0,
                },
            };
            ctrl.write_all(struct_as_bytes(&resp)).is_ok()
        }
        CMD_CLOSE => {
            let hid = req.flags;
            handles.remove(&hid);
            let resp = UsrbioCtrlResp {
                status: 0,
                handle_id: hid,
                file_size: 0,
            };
            ctrl.write_all(struct_as_bytes(&resp)).is_ok()
        }
        _ => {
            let resp = UsrbioCtrlResp {
                status: -libc::EINVAL,
                handle_id: 0,
                file_size: 0,
            };
            ctrl.write_all(struct_as_bytes(&resp)).is_ok()
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn usrbio_open_file(
    fs: &Arc<ArcFs>,
    peer_uid: u32,
    peer_gid: u32,
    conn_writable: bool,
    rel_str: &str,
    flags: u32,
    mode: u32,
    handles: &mut HashMap<u32, UsrbioHandleKind>,
    next_hid: &mut u32,
) -> UsrbioCtrlResp {
    let err_resp = |errno: i32| UsrbioCtrlResp {
        status: -errno,
        handle_id: 0,
        file_size: 0,
    };

    if handles.len() >= MAX_HANDLES_PER_CONN {
        return err_resp(libc::EMFILE);
    }
    let Ok(clean) = validate_relative_subpath(rel_str) else {
        return err_resp(libc::EINVAL);
    };
    let Some(fname_os) = clean.file_name() else {
        return err_resp(libc::EINVAL);
    };
    let Ok(cname) = CString::new(fname_os.as_bytes()) else {
        return err_resp(libc::EINVAL);
    };
    // Reject reserved internal temp/virtual filenames
    if cname.as_bytes().starts_with(b".arc_tmp.")
        || (clean.parent().map(|p| p.as_os_str().is_empty()).unwrap_or(true)
            && matches!(
                cname.as_bytes(),
                b".arc_stats" | b".arc_usrbio" | b".trash"
            ))
    {
        return err_resp(libc::EPERM);
    }

    let acc = flags & 3;
    if acc > USRBIO_O_RDWR {
        return err_resp(libc::EINVAL);
    }
    let want_read = acc == USRBIO_O_RDONLY || acc == USRBIO_O_RDWR;
    let want_write = acc == USRBIO_O_WRONLY || acc == USRBIO_O_RDWR;
    let want_creat = (flags & USRBIO_O_CREAT) != 0;
    let want_trunc = (flags & USRBIO_O_TRUNC) != 0;

    if (want_write || want_creat || want_trunc) && !conn_writable {
        return err_resp(libc::EROFS);
    }

    let open_acc = match acc {
        USRBIO_O_WRONLY => libc::O_WRONLY,
        USRBIO_O_RDWR => libc::O_RDWR,
        _ => libc::O_RDONLY,
    };

    // Walk every ancestor directory enforcing RESOLVE_NO_SYMLINKS + POSIX `+x` traverse permission
    let parent_rel = clean.parent().unwrap_or_else(|| Path::new(""));
    let pfd = match open_parent_dir_confined_checked(&fs.data_root, parent_rel, peer_uid, peer_gid) {
        Ok(f) => f,
        Err(e) => return err_resp(e),
    };

    let mut newly_created = false;
    let fd = if want_creat {
        // Atomic O_CREAT | O_EXCL first eliminates TOCTOU fchown hijacking & double inode accounting!
        let pst = match sys::fstat_empty_path(pfd.as_raw_fd()) {
            Ok(s) => s,
            Err(e) => return err_resp(e),
        };
        let can_create = check_posix_perm_bits(&pst, peer_uid, peer_gid, false, true, true);
        let safe_mode = if mode == 0 { 0o644 } else { mode & 0o777 };

        let try_create = if can_create {
            if let Err(e) = fs.usrbio_ensure_quota(0, 1) {
                Err(e)
            } else {
                sys::openat2_no_symlinks_owned(
                    pfd.as_raw_fd(),
                    &cname,
                    (open_acc | libc::O_CREAT | libc::O_EXCL | libc::O_NONBLOCK | libc::O_CLOEXEC)
                        as u64,
                    safe_mode as u64,
                )
            }
        } else {
            Err(libc::EACCES)
        };

        match try_create {
            Ok(f) => {
                newly_created = true;
                if peer_uid != 0 || peer_gid != 0 {
                    let _ = unsafe { libc::fchown(f.as_raw_fd(), peer_uid, peer_gid) };
                }
                fs.quota.add_inodes(1);
                f
            }
            Err(libc::EEXIST) | Err(libc::EACCES) | Err(libc::EDQUOT) => {
                // If file already exists, open it without O_CREAT (valid even without dir +w or free inodes!)
                match sys::openat2_no_symlinks_owned(
                    pfd.as_raw_fd(),
                    &cname,
                    (open_acc | libc::O_NONBLOCK | libc::O_CLOEXEC) as u64,
                    0,
                ) {
                    Ok(f) => f,
                    Err(libc::ENOENT) => {
                        return err_resp(try_create.unwrap_err());
                    }
                    Err(e) => return err_resp(e),
                }
            }
            Err(e) => return err_resp(e),
        }
    } else {
        match sys::openat2_no_symlinks_owned(
            pfd.as_raw_fd(),
            &cname,
            (open_acc | libc::O_NONBLOCK | libc::O_CLOEXEC) as u64,
            0,
        ) {
            Ok(f) => f,
            Err(e) => return err_resp(e),
        }
    };

    let st = match sys::fstat_empty_path(fd.as_raw_fd()) {
        Ok(s) => s,
        Err(e) => return err_resp(e),
    };
    if (st.st_mode & libc::S_IFMT) != libc::S_IFREG {
        return err_resp(if (st.st_mode & libc::S_IFMT) == libc::S_IFDIR {
            libc::EISDIR
        } else {
            libc::EOPNOTSUPP
        });
    }
    sys::set_fd_nonblock(fd.as_raw_fd(), false);
    if !newly_created && !check_posix_perm(&st, peer_uid, peer_gid, want_read, want_write) {
        return err_resp(libc::EACCES);
    }

    #[allow(clippy::unnecessary_cast)]
    let (dev, ino) = (st.st_dev as u64, st.st_ino as u64);
    fs.usrbio_flush_tracked_inode(dev, ino);

    // Check cold stub
    if st.st_size == 0 {
        if let Some(spec) = fs.usrbio_detect_tier(fd.as_raw_fd(), &st) {
            if !want_write {
                let sz = spec.logical_size();
                let hid = *next_hid;
                *next_hid = next_hid.wrapping_add(1).max(1);
                handles.insert(
                    hid,
                    UsrbioHandleKind::Cold {
                        spec,
                        readable: want_read,
                    },
                );
                return UsrbioCtrlResp {
                    status: 0,
                    handle_id: hid,
                    file_size: sz,
                };
            }
            // Write to cold file: hydrate to flash first, then reopen
            drop(fd);
            if fs.hydrate_confined_file(&clean).is_err() {
                return err_resp(libc::EIO);
            }
            let reopened = match sys::openat2_no_symlinks_owned(
                pfd.as_raw_fd(),
                &cname,
                (open_acc | libc::O_NONBLOCK | libc::O_CLOEXEC) as u64,
                0,
            ) {
                Ok(f) => f,
                Err(e) => return err_resp(e),
            };
            let st2 = match sys::fstat_empty_path(reopened.as_raw_fd()) {
                Ok(s) => s,
                Err(e) => return err_resp(e),
            };
            if (st2.st_mode & libc::S_IFMT) != libc::S_IFREG {
                return err_resp(libc::EOPNOTSUPP);
            }
            sys::set_fd_nonblock(reopened.as_raw_fd(), false);
            #[allow(clippy::unnecessary_cast)]
            let (dev2, ino2) = (st2.st_dev as u64, st2.st_ino as u64);
            #[allow(clippy::unnecessary_cast)]
            let mut sz = st2.st_size.max(0) as u64;
            if want_trunc && sz > 0 {
                if unsafe { libc::ftruncate(reopened.as_raw_fd(), 0) } != 0 {
                    return err_resp(sys::last_errno());
                }
                fs.quota.add_logical(-(sz as i64));
                fs.quota.add_flash(-(sz as i64));
                fs.usrbio_on_truncate(dev2, ino2, 0);
                sz = 0;
            }
            let hid = *next_hid;
            *next_hid = next_hid.wrapping_add(1).max(1);
            handles.insert(
                hid,
                UsrbioHandleKind::Hot {
                    fd: reopened,
                    dev: dev2,
                    ino: ino2,
                    known_size: sz,
                    readable: want_read,
                    writable: want_write,
                },
            );
            return UsrbioCtrlResp {
                status: 0,
                handle_id: hid,
                file_size: sz,
            };
        }
    }

    #[allow(clippy::unnecessary_cast)]
    let mut file_size = st.st_size.max(0) as u64;
    if want_trunc && want_write && file_size > 0 {
        if unsafe { libc::ftruncate(fd.as_raw_fd(), 0) } != 0 {
            return err_resp(sys::last_errno());
        }
        fs.quota.add_logical(-(file_size as i64));
        fs.quota.add_flash(-(file_size as i64));
        fs.usrbio_on_truncate(dev, ino, 0);
        file_size = 0;
    }

    let hid = *next_hid;
    *next_hid = next_hid.wrapping_add(1).max(1);
    handles.insert(
        hid,
        UsrbioHandleKind::Hot {
            fd,
            dev,
            ino,
            known_size: file_size,
            readable: want_read,
            writable: want_write,
        },
    );
    UsrbioCtrlResp {
        status: 0,
        handle_id: hid,
        file_size,
    }
}

#[allow(clippy::too_many_arguments)]
fn execute_sqe_batch(
    fs: &Arc<ArcFs>,
    handles: &mut HashMap<u32, UsrbioHandleKind>,
    uring: &mut Option<UringRing>,
    data_map: &MmapRegion,
    data_size: usize,
    batch: &[UsrbioSqe],
    ring_map: &MmapRegion,
    cq_off: usize,
    ring_mask: u32,
    local_cq_tail: &mut u32,
    cq_wfd: RawFd,
) {
    if batch.is_empty() {
        return;
    }

    let mut cqes = Vec::with_capacity(batch.len());

    // Fast path: when >= 2 pure HOT READ/WRITE ops arrive together AND io_uring is available,
    // submit ALL of them in a single `io_uring_enter` syscall!
    let all_hot_rw = batch.len() >= 2
        && uring.is_some()
        && batch.iter().all(|s| {
            (s.opcode == USRBIO_OP_READ || s.opcode == USRBIO_OP_WRITE)
                && matches!(
                    handles.get(&s.handle_id),
                    Some(UsrbioHandleKind::Hot { .. })
                )
        });

    if all_hot_rw {
        let mut ops: Vec<UringRwOp> = Vec::with_capacity(batch.len());
        let mut op_meta: Vec<(usize, u32, u64, u32, bool)> = Vec::with_capacity(batch.len());
        let mut pre_results: Vec<Option<i64>> = vec![None; batch.len()];
        // Track cumulative projected growth across the entire batch so 64 concurrent writes can NEVER bypass quota!
        let mut projected_sizes: HashMap<u32, u64> = HashMap::new();
        let mut cumulative_growth: i64 = 0;

        for (i, sqe) in batch.iter().enumerate() {
            let Some(buf_off) = usize::try_from(sqe.buf_offset).ok() else {
                pre_results[i] = Some(-(libc::EINVAL as i64));
                continue;
            };
            let len = sqe.len as usize;
            if buf_off.checked_add(len).map(|e| e > data_size).unwrap_or(true) {
                pre_results[i] = Some(-(libc::EINVAL as i64));
                continue;
            }
            let Some(end_off) = sqe.file_offset.checked_add(len as u64) else {
                pre_results[i] = Some(-(libc::EFBIG as i64));
                continue;
            };
            if sqe.file_offset > i64::MAX as u64 || end_off > arcio_common::MAX_TIER_FILE_SIZE {
                pre_results[i] = Some(-(libc::EFBIG as i64));
                continue;
            }
            if len == 0 {
                pre_results[i] = Some(0);
                continue;
            }
            let Some(UsrbioHandleKind::Hot {
                fd,
                dev,
                ino,
                known_size,
                readable,
                writable,
            }) = handles.get(&sqe.handle_id)
            else {
                pre_results[i] = Some(-(libc::EBADF as i64));
                continue;
            };
            let is_write = sqe.opcode == USRBIO_OP_WRITE;
            if is_write && !*writable {
                pre_results[i] = Some(-(libc::EBADF as i64));
                continue;
            }
            if !is_write && !*readable {
                pre_results[i] = Some(-(libc::EBADF as i64));
                continue;
            }
            // Ensure FUSE writebuf coherence before USRBIO accesses a FUSE-tracked inode
            fs.usrbio_flush_tracked_inode(*dev, *ino);
            if is_write {
                let cur_proj = *projected_sizes.entry(sqe.handle_id).or_insert(*known_size);
                let delta = end_off.saturating_sub(cur_proj) as i64;
                if delta > 0 {
                    let next_total = cumulative_growth.saturating_add(delta);
                    if let Err(e) = fs.usrbio_ensure_quota(next_total, 0) {
                        pre_results[i] = Some(-(e as i64));
                        continue;
                    }
                    cumulative_growth = next_total;
                    projected_sizes.insert(sqe.handle_id, end_off);
                }
                fs.usrbio_throttle_write(len as u64);
            } else {
                fs.usrbio_throttle_read(len as u64);
            }
            ops.push(UringRwOp {
                fd: fd.as_raw_fd(),
                offset: sqe.file_offset,
                ptr: unsafe { data_map.ptr.add(buf_off) },
                len: sqe.len,
                is_write,
            });
            op_meta.push((i, sqe.handle_id, sqe.file_offset, sqe.len, is_write));
        }

        let mut uring_failed = false;
        if !ops.is_empty() {
            let mut res = vec![0i32; ops.len()];
            let submit_res = unsafe {
                uring
                    .as_mut()
                    .unwrap()
                    .submit_rw_batch(&ops, &mut res)
            };
            match submit_res {
                Ok(()) => {
                    for (k, &r) in res.iter().enumerate() {
                        let (orig_i, hid, foff, req_len, is_write) = op_meta[k];
                        let final_r = if r < 0 {
                            r as i64
                        } else {
                            let done = r as usize;
                            let want = req_len as usize;
                            if is_write && done < want {
                                // Finish short write synchronously
                                let op = &ops[k];
                                let rem = unsafe {
                                    std::slice::from_raw_parts(op.ptr.add(done), want - done)
                                };
                                match uring_or_pwrite_all(
                                    uring,
                                    op.fd,
                                    rem,
                                    foff.saturating_add(done as u64),
                                ) {
                                    Ok(()) => want as i64,
                                    Err(e) => -(e as i64),
                                }
                            } else {
                                done as i64
                            }
                        };
                        if final_r > 0 {
                            if let Some(UsrbioHandleKind::Hot {
                                dev,
                                ino,
                                known_size,
                                ..
                            }) = handles.get_mut(&hid)
                            {
                                if is_write {
                                    let end = foff.saturating_add(final_r as u64);
                                    if end > *known_size {
                                        let delta = (end - *known_size) as i64;
                                        *known_size = end;
                                        fs.quota.add_logical(delta);
                                        fs.quota.add_flash(delta);
                                    }
                                    fs.metrics
                                        .write_bytes
                                        .fetch_add(final_r as u64, Ordering::Relaxed);
                                    fs.usrbio_on_write_complete(*dev, *ino, *known_size);
                                } else {
                                    fs.metrics
                                        .read_flash_bytes
                                        .fetch_add(final_r as u64, Ordering::Relaxed);
                                }
                            }
                        }
                        pre_results[orig_i] = Some(final_r);
                    }
                }
                Err(libc::ENOSYS | libc::EPERM | libc::EOPNOTSUPP) => {
                    *uring = None;
                    uring_failed = true;
                }
                Err(_) => {
                    if uring.as_ref().is_some_and(|r| r.is_poisoned()) {
                        *uring = None;
                    }
                    uring_failed = true;
                }
            }
        }

        if !uring_failed {
            for (i, sqe) in batch.iter().enumerate() {
                cqes.push(UsrbioCqe {
                    user_data: sqe.user_data,
                    res: pre_results[i].unwrap_or(-(libc::EIO as i64)),
                    flags: 0,
                    pad: 0,
                });
            }
            publish_cqes(ring_map, cq_off, ring_mask, local_cq_tail, cq_wfd, &cqes);
            return;
        }
        // Fallback ONLY for entries that were not already finalized in pre_results
        for (i, sqe) in batch.iter().enumerate() {
            let res = match pre_results[i] {
                Some(r) => r,
                None => execute_single_sqe(fs, handles, uring, data_map, data_size, sqe),
            };
            cqes.push(UsrbioCqe {
                user_data: sqe.user_data,
                res,
                flags: 0,
                pad: 0,
            });
        }
        publish_cqes(ring_map, cq_off, ring_mask, local_cq_tail, cq_wfd, &cqes);
        return;
    }

    // Sequential / single-op / FSYNC / Cold / fallback path
    for sqe in batch {
        let res = execute_single_sqe(fs, handles, uring, data_map, data_size, sqe);
        cqes.push(UsrbioCqe {
            user_data: sqe.user_data,
            res,
            flags: 0,
            pad: 0,
        });
    }
    publish_cqes(ring_map, cq_off, ring_mask, local_cq_tail, cq_wfd, &cqes);
}

fn execute_single_sqe(
    fs: &Arc<ArcFs>,
    handles: &mut HashMap<u32, UsrbioHandleKind>,
    uring: &mut Option<UringRing>,
    data_map: &MmapRegion,
    data_size: usize,
    sqe: &UsrbioSqe,
) -> i64 {
    let Some(h) = handles.get_mut(&sqe.handle_id) else {
        return -(libc::EBADF as i64);
    };

    match sqe.opcode {
        USRBIO_OP_FSYNC => match h {
            UsrbioHandleKind::Hot { fd, dev, ino, .. } => {
                fs.usrbio_flush_tracked_inode(*dev, *ino);
                if sys::fdatasync_fd(fd.as_raw_fd()) == 0 {
                    0
                } else {
                    -(sys::last_errno() as i64)
                }
            }
            UsrbioHandleKind::Cold { .. } => 0,
        },
        USRBIO_OP_WRITE => {
            let Ok(buf_off) = usize::try_from(sqe.buf_offset) else {
                return -(libc::EINVAL as i64);
            };
            let len = sqe.len as usize;
            if buf_off.checked_add(len).map(|e| e > data_size).unwrap_or(true) {
                return -(libc::EINVAL as i64);
            }
            let Some(end) = sqe.file_offset.checked_add(len as u64) else {
                return -(libc::EFBIG as i64);
            };
            if sqe.file_offset > i64::MAX as u64 || end > arcio_common::MAX_TIER_FILE_SIZE {
                return -(libc::EFBIG as i64);
            }
            let UsrbioHandleKind::Hot {
                fd,
                dev,
                ino,
                known_size,
                writable,
                ..
            } = h
            else {
                return -(libc::EBADF as i64);
            };
            if !*writable {
                return -(libc::EBADF as i64);
            }
            if len == 0 {
                return 0;
            }
            fs.usrbio_flush_tracked_inode(*dev, *ino);
            let delta = end.saturating_sub(*known_size) as i64;
            if delta > 0 {
                if let Err(e) = fs.usrbio_ensure_quota(delta, 0) {
                    return -(e as i64);
                }
            }
            fs.usrbio_throttle_write(len as u64);
            let slice = unsafe { data_map.data_slice(buf_off, len) };
            match uring_or_pwrite_all(uring, fd.as_raw_fd(), slice, sqe.file_offset) {
                Ok(()) => {
                    if delta > 0 {
                        *known_size = end;
                        fs.quota.add_logical(delta);
                        fs.quota.add_flash(delta);
                    }
                    fs.metrics
                        .write_bytes
                        .fetch_add(len as u64, Ordering::Relaxed);
                    fs.usrbio_on_write_complete(*dev, *ino, *known_size);
                    len as i64
                }
                Err(e) => -(e as i64),
            }
        }
        USRBIO_OP_READ => {
            let Ok(buf_off) = usize::try_from(sqe.buf_offset) else {
                return -(libc::EINVAL as i64);
            };
            let len = sqe.len as usize;
            if buf_off.checked_add(len).map(|e| e > data_size).unwrap_or(true) {
                return -(libc::EINVAL as i64);
            }
            if sqe.file_offset > i64::MAX as u64 {
                return -(libc::EINVAL as i64);
            }
            if len == 0 {
                return 0;
            }
            fs.usrbio_throttle_read(len as u64);
            let dst = unsafe { data_map.data_slice_mut(buf_off, len) };
            match h {
                UsrbioHandleKind::Hot {
                    fd,
                    dev,
                    ino,
                    readable,
                    ..
                } => {
                    if !*readable {
                        return -(libc::EBADF as i64);
                    }
                    fs.usrbio_flush_tracked_inode(*dev, *ino);
                    match uring_or_pread_exact(uring, fd.as_raw_fd(), dst, sqe.file_offset) {
                        Ok(got) => {
                            fs.metrics
                                .read_flash_bytes
                                .fetch_add(got as u64, Ordering::Relaxed);
                            got as i64
                        }
                        Err(e) => -(e as i64),
                    }
                }
                UsrbioHandleKind::Cold { spec, readable } => {
                    if !*readable {
                        return -(libc::EBADF as i64);
                    }
                    match fs.usrbio_read_cold_into(spec, sqe.file_offset, dst) {
                        Ok(got) => got as i64,
                        Err(e) => -(e as i64),
                    }
                }
            }
        }
        _ => -(libc::EINVAL as i64),
    }
}

fn publish_cqes(
    ring_map: &MmapRegion,
    cq_off: usize,
    ring_mask: u32,
    local_cq_tail: &mut u32,
    cq_wfd: RawFd,
    cqes: &[UsrbioCqe],
) {
    if cqes.is_empty() {
        return;
    }
    let hdr = ring_map.header();
    let mut cq_tail = *local_cq_tail;
    for cqe in cqes {
        let slot = (cq_tail & ring_mask) as usize;
        unsafe {
            std::ptr::write_volatile(ring_map.cqe_at(cq_off, slot), *cqe);
        }
        cq_tail = cq_tail.wrapping_add(1);
    }
    *local_cq_tail = cq_tail;
    hdr.cq_tail.store(cq_tail, Ordering::SeqCst);
    if hdr.client_sleeping.load(Ordering::SeqCst) != 0 {
        signal_wake(cq_wfd);
    }
}

// ================================ CLIENT SIDE ================================

/// Zero-FUSE USRBIO client connecting to `<mountpoint>/.arc_usrbio` inside a Kubernetes Pod.
pub struct UsrbioClient {
    ctrl: UnixStream,
    _ring_fd: OwnedFd,
    _data_fd: OwnedFd,
    sq_wake_fd: OwnedFd,
    cq_wake_fd: OwnedFd,
    ring_map: MmapRegion,
    data_map: MmapRegion,
    sq_off: usize,
    cq_off: usize,
    ring_entries: u32,
    ring_mask: u32,
    data_size: usize,
}

impl UsrbioClient {
    /// Connect to `<mountpoint>/.arc_usrbio` and negotiate shared-memory SQ/CQ ring + data buffer.
    pub fn connect(mount_dir: &Path, ring_entries: u32, data_size: usize) -> Result<Self> {
        let entries = ring_entries
            .clamp(MIN_RING_ENTRIES, MAX_RING_ENTRIES)
            .next_power_of_two();
        let data_size = align_up(data_size.clamp(4096, MAX_DATA_MEMFD_BYTES), 4096);
        let (sq_off, cq_off, ring_bytes) = ring_layout(entries);

        let ring_fd = create_shm_fd("ring", ring_bytes)?;
        let data_fd = create_shm_fd("data", data_size)?;
        let (sq_client_fd, sq_server_fd) = create_wake_pair()?;
        let (cq_client_fd, cq_server_fd) = create_wake_pair()?;

        let ring_map = MmapRegion::map_shared(ring_fd.as_raw_fd(), ring_bytes)?;
        let data_map = MmapRegion::map_shared(data_fd.as_raw_fd(), data_size)?;

        // Initialize non-atomic header fields BEFORE creating `&UsrbioRingHeader` (avoids aliasing UB!)
        unsafe {
            let raw = ring_map.ptr as *mut UsrbioRingHeader;
            (*raw).magic = USRBIO_MAGIC;
            (*raw).version = USRBIO_VERSION;
            (*raw).ring_entries = entries;
            (*raw).ring_mask = entries - 1;
            (*raw).sq_offset = sq_off as u32;
            (*raw).cq_offset = cq_off as u32;
            (*raw).data_size = data_size as u64;
        }
        let hdr = ring_map.header();
        hdr.sq_head.store(0, Ordering::Relaxed);
        hdr.sq_tail.store(0, Ordering::Relaxed);
        hdr.cq_head.store(0, Ordering::Relaxed);
        hdr.cq_tail.store(0, Ordering::Relaxed);
        hdr.server_sleeping.store(0, Ordering::Relaxed);
        hdr.client_sleeping.store(0, Ordering::Relaxed);

        let (mut ctrl, mount_dir_fd) = connect_usrbio_socket(mount_dir).map_err(|e| {
            anyhow!(
                "failed to connect to {}/{}: {}",
                mount_dir.display(),
                USRBIO_SOCKET_NAME,
                e
            )
        })?;
        let req = UsrbioInitReq {
            magic: USRBIO_MAGIC,
            version: USRBIO_VERSION,
            ring_entries: entries,
            _pad: 0,
            data_size: data_size as u64,
        };
        send_with_fds(
            ctrl.as_raw_fd(),
            struct_as_bytes(&req),
            &[
                ring_fd.as_raw_fd(),
                data_fd.as_raw_fd(),
                sq_server_fd.as_raw_fd(),
                cq_server_fd.as_raw_fd(),
                mount_dir_fd.as_raw_fd(),
            ],
        )?;
        drop(sq_server_fd);
        drop(cq_server_fd);
        drop(mount_dir_fd);

        let mut resp = UsrbioInitResp {
            status: -libc::EIO,
            max_inflight: 0,
        };
        ctrl.read_exact(struct_as_bytes_mut(&mut resp))?;
        if resp.status != 0 {
            bail!("USRBIO handshake rejected errno={}", -resp.status);
        }

        Ok(Self {
            ctrl,
            _ring_fd: ring_fd,
            _data_fd: data_fd,
            sq_wake_fd: sq_client_fd,
            cq_wake_fd: cq_client_fd,
            ring_map,
            data_map,
            sq_off,
            cq_off,
            ring_entries: entries,
            ring_mask: entries - 1,
            data_size,
        })
    }

    #[inline]
    pub fn data_buf(&self) -> &[u8] {
        unsafe { self.data_map.data_slice(0, self.data_size) }
    }

    #[inline]
    pub fn data_buf_mut(&mut self) -> &mut [u8] {
        unsafe { self.data_map.data_slice_mut(0, self.data_size) }
    }

    #[inline]
    pub fn data_size(&self) -> usize {
        self.data_size
    }

    /// Open a relative path inside the ArcIO volume via USRBIO. Returns `(handle_id, file_size)`.
    pub fn open(&mut self, rel_path: &str, flags: u32, mode: u32) -> Result<(u32, u64)> {
        let pbytes = rel_path.as_bytes();
        let req = UsrbioCtrlReq {
            cmd: CMD_OPEN,
            flags,
            mode,
            path_len: pbytes.len() as u32,
        };
        self.ctrl.write_all(struct_as_bytes(&req))?;
        self.ctrl.write_all(pbytes)?;
        let mut resp = UsrbioCtrlResp {
            status: -libc::EIO,
            handle_id: 0,
            file_size: 0,
        };
        self.ctrl.read_exact(struct_as_bytes_mut(&mut resp))?;
        if resp.status != 0 {
            bail!(
                "USRBIO open '{}' failed: {} (errno={})",
                rel_path,
                io::Error::from_raw_os_error(-resp.status),
                -resp.status
            );
        }
        Ok((resp.handle_id, resp.file_size))
    }

    pub fn close(&mut self, handle_id: u32) -> Result<()> {
        let req = UsrbioCtrlReq {
            cmd: CMD_CLOSE,
            flags: handle_id,
            mode: 0,
            path_len: 0,
        };
        self.ctrl.write_all(struct_as_bytes(&req))?;
        let mut resp = UsrbioCtrlResp {
            status: -libc::EIO,
            handle_id: 0,
            file_size: 0,
        };
        self.ctrl.read_exact(struct_as_bytes_mut(&mut resp))?;
        if resp.status != 0 {
            bail!("USRBIO close failed errno={}", -resp.status);
        }
        Ok(())
    }

    /// Submit one or more SQEs into the shared ring (zero-syscall when server is actively polling!).
    pub fn submit(&mut self, sqes: &[UsrbioSqe]) -> Result<()> {
        if sqes.is_empty() {
            return Ok(());
        }
        let hdr = self.ring_map.header();
        let mut sq_tail = hdr.sq_tail.load(Ordering::Relaxed);
        let sq_head = hdr.sq_head.load(Ordering::Acquire);
        let free = self.ring_entries.saturating_sub(sq_tail.wrapping_sub(sq_head));
        if (sqes.len() as u32) > free {
            bail!("USRBIO SQ ring full (free={}, want={})", free, sqes.len());
        }
        for sqe in sqes {
            let slot = (sq_tail & self.ring_mask) as usize;
            unsafe {
                std::ptr::write_volatile(self.ring_map.sqe_at(self.sq_off, slot), *sqe);
            }
            sq_tail = sq_tail.wrapping_add(1);
        }
        hdr.sq_tail.store(sq_tail, Ordering::SeqCst);
        if hdr.server_sleeping.load(Ordering::SeqCst) != 0 {
            signal_wake(self.sq_wake_fd.as_raw_fd());
        }
        Ok(())
    }

    /// Wait until at least `min_complete` CQEs are available and drain them into `out`.
    pub fn wait_completions(
        &mut self,
        min_complete: usize,
        out: &mut Vec<UsrbioCqe>,
        timeout: Duration,
    ) -> Result<usize> {
        let deadline = Instant::now() + timeout;
        let hdr = self.ring_map.header();
        let mut total = 0usize;

        while total < min_complete {
            let mut cq_head = hdr.cq_head.load(Ordering::Relaxed);
            let cq_tail = hdr.cq_tail.load(Ordering::Acquire);
            if cq_head != cq_tail {
                while cq_head != cq_tail {
                    let slot = (cq_head & self.ring_mask) as usize;
                    out.push(unsafe { std::ptr::read_volatile(self.ring_map.cqe_at(self.cq_off, slot)) });
                    cq_head = cq_head.wrapping_add(1);
                    total += 1;
                }
                hdr.cq_head.store(cq_head, Ordering::Release);
                if total >= min_complete {
                    break;
                }
            }

            // Brief spin before sleeping on cq_wake_fd
            let mut spun = false;
            for _ in 0..400 {
                if hdr.cq_head.load(Ordering::Relaxed) != hdr.cq_tail.load(Ordering::Acquire) {
                    spun = true;
                    break;
                }
                std::hint::spin_loop();
            }
            if spun {
                continue;
            }

            let now = Instant::now();
            if now >= deadline {
                bail!("USRBIO wait_completions timed out");
            }
            let rem_ms = (deadline - now).as_millis().clamp(1, 5000) as i32;
            hdr.client_sleeping.store(1, Ordering::SeqCst);
            if hdr.cq_head.load(Ordering::Relaxed) != hdr.cq_tail.load(Ordering::SeqCst) {
                hdr.client_sleeping.store(0, Ordering::Release);
                continue;
            }
            let mut pfd = libc::pollfd {
                fd: self.cq_wake_fd.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            let pr = unsafe { libc::poll(&mut pfd, 1, rem_ms) };
            hdr.client_sleeping.store(0, Ordering::Release);
            if pr > 0 {
                drain_wake(self.cq_wake_fd.as_raw_fd());
            }
        }
        Ok(total)
    }

    /// Convenience helper: synchronous fsync over USRBIO ring.
    pub fn fsync(&mut self, handle_id: u32) -> Result<()> {
        self.submit(&[UsrbioSqe {
            user_data: 0,
            file_offset: 0,
            buf_offset: 0,
            len: 0,
            handle_id,
            opcode: USRBIO_OP_FSYNC,
            flags: 0,
            reserved: [0; 3],
        }])?;
        let mut cqes = Vec::with_capacity(1);
        self.wait_completions(1, &mut cqes, Duration::from_secs(60))?;
        if cqes[0].res < 0 {
            bail!("USRBIO fsync failed errno={}", -cqes[0].res);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arcio_common::{PoolPaths, VolumeMeta, VolumePolicy};
    use arcio_s3::ColdCache;

    #[test]
    fn test_usrbio_ring_write_read_fsync_and_quota() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let short_id = &uuid::Uuid::new_v4().simple().to_string()[..8];
        let base = PathBuf::from(format!("/tmp/au_{}", short_id));
        let flash = base.join("flash");
        let mount = base.join("mnt");
        std::fs::create_dir_all(&mount).unwrap();

        let paths = PoolPaths::new(&flash);
        let vol_id = "vol-usrbio-test".to_string();
        let meta = VolumeMeta::new(
            vol_id.clone(),
            "default".into(),
            "pvc-usrbio".into(),
            "pv-usrbio".into(),
            7,
            "arcio/".into(),
        );
        let policy = VolumePolicy {
            logical_quota: 4 * 1024 * 1024, // 4 MiB quota to test EDQUOT enforcement
            inode_quota: 1000,
            ..Default::default()
        };
        let cache = Arc::new(ColdCache::new(4 * 1024 * 1024, 30, None, 0));
        let fs = ArcFs::new(
            vol_id,
            meta,
            "node-test".into(),
            paths,
            policy,
            None,
            cache,
            rt.handle().clone(),
            None,
            None,
        )
        .unwrap();

        let mut server = UsrbioServer::spawn(mount.clone(), fs.clone());
        // Wait up to 2s for listener bind
        let mut client = None;
        for _ in 0..40 {
            if let Ok(c) = UsrbioClient::connect(&mount, 64, 4 * 1024 * 1024) {
                client = Some(c);
                break;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        let mut client = client.expect("USRBIO client should connect");

        // 1. Create & write 2 MiB via 2 batched 1 MiB SQEs
        let (hid, sz) = client
            .open(
                "ckpt.bin",
                USRBIO_O_RDWR | USRBIO_O_CREAT | USRBIO_O_TRUNC,
                0o644,
            )
            .unwrap();
        assert_eq!(sz, 0);

        let chunk = 1024 * 1024usize;
        client.data_buf_mut()[0..chunk].fill(0xAA);
        client.data_buf_mut()[chunk..2 * chunk].fill(0x55);

        client
            .submit(&[
                UsrbioSqe {
                    user_data: 101,
                    file_offset: 0,
                    buf_offset: 0,
                    len: chunk as u32,
                    handle_id: hid,
                    opcode: USRBIO_OP_WRITE,
                    flags: 0,
                    reserved: [0; 3],
                },
                UsrbioSqe {
                    user_data: 102,
                    file_offset: chunk as u64,
                    buf_offset: chunk as u64,
                    len: chunk as u32,
                    handle_id: hid,
                    opcode: USRBIO_OP_WRITE,
                    flags: 0,
                    reserved: [0; 3],
                },
            ])
            .unwrap();

        let mut cqes = Vec::new();
        client
            .wait_completions(2, &mut cqes, Duration::from_secs(5))
            .unwrap();
        assert_eq!(cqes.len(), 2);
        assert!(cqes.iter().all(|c| c.res == chunk as i64));

        // 2. Fsync
        client.fsync(hid).unwrap();

        // 3. Read back into offset 2 MiB of shared buffer and verify zero-copy contents
        client.data_buf_mut()[2 * chunk..4 * chunk].fill(0);
        client
            .submit(&[
                UsrbioSqe {
                    user_data: 201,
                    file_offset: 0,
                    buf_offset: (2 * chunk) as u64,
                    len: chunk as u32,
                    handle_id: hid,
                    opcode: USRBIO_OP_READ,
                    flags: 0,
                    reserved: [0; 3],
                },
                UsrbioSqe {
                    user_data: 202,
                    file_offset: chunk as u64,
                    buf_offset: (3 * chunk) as u64,
                    len: chunk as u32,
                    handle_id: hid,
                    opcode: USRBIO_OP_READ,
                    flags: 0,
                    reserved: [0; 3],
                },
            ])
            .unwrap();
        cqes.clear();
        client
            .wait_completions(2, &mut cqes, Duration::from_secs(5))
            .unwrap();
        assert!(cqes.iter().all(|c| c.res == chunk as i64));
        assert!(client.data_buf()[2 * chunk..3 * chunk]
            .iter()
            .all(|&b| b == 0xAA));
        assert!(client.data_buf()[3 * chunk..4 * chunk]
            .iter()
            .all(|&b| b == 0x55));

        // 4. Quota enforcement: attempting to extend to 5 MiB (> 4 MiB quota) MUST fail with -EDQUOT
        client
            .submit(&[UsrbioSqe {
                user_data: 301,
                file_offset: 4 * 1024 * 1024,
                buf_offset: 0,
                len: 1024 * 1024,
                handle_id: hid,
                opcode: USRBIO_OP_WRITE,
                flags: 0,
                reserved: [0; 3],
            }])
            .unwrap();
        cqes.clear();
        client
            .wait_completions(1, &mut cqes, Duration::from_secs(5))
            .unwrap();
        assert_eq!(cqes[0].res, -(libc::EDQUOT as i64));

        // 5. Verify quota accounting updated properly
        assert_eq!(fs.quota.logical_used(), 2 * 1024 * 1024);

        // 6. Invalid access mode (> USRBIO_O_RDWR) rejected
        assert!(client.open("bad_mode.bin", 3, 0o644).is_err());

        // 7. Kernel-verified per-connection write proof enforcement:
        //    (a) a client omitting the 5th mount_dir_fd gets read-only access (-EROFS on write/create)
        //    (b) a client passing a DIFFERENT writable directory FD also gets -EROFS on write/create
        //    while USRBIO_O_RDONLY reads still succeed in both cases!
        for spoof_dir in [None, Some(base.as_path())] {
            let (sq_off, _cq_off, ring_bytes) = ring_layout(64);
            let _ = sq_off;
            let rfd = create_shm_fd("ring-ro", ring_bytes).unwrap();
            let dfd = create_shm_fd("data-ro", 4096).unwrap();
            let (_sqc, sqs) = create_wake_pair().unwrap();
            let (_cqc, cqs) = create_wake_pair().unwrap();
            let (mut raw_ctrl, _real_mfd) = connect_usrbio_socket(&mount).unwrap();
            let req = UsrbioInitReq {
                magic: USRBIO_MAGIC,
                version: USRBIO_VERSION,
                ring_entries: 64,
                _pad: 0,
                data_size: 4096,
            };
            let spoof_fd_guard = spoof_dir.map(|d| {
                let cd = CString::new(d.as_os_str().as_bytes()).unwrap();
                let raw = unsafe {
                    libc::open(
                        cd.as_ptr(),
                        libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
                    )
                };
                assert!(raw >= 0);
                unsafe { OwnedFd::from_raw_fd(raw) }
            });
            let mut fds = vec![
                rfd.as_raw_fd(),
                dfd.as_raw_fd(),
                sqs.as_raw_fd(),
                cqs.as_raw_fd(),
            ];
            if let Some(ref sfd) = spoof_fd_guard {
                fds.push(sfd.as_raw_fd());
            }
            send_with_fds(raw_ctrl.as_raw_fd(), struct_as_bytes(&req), &fds).unwrap();
            let mut init_resp = UsrbioInitResp {
                status: -libc::EIO,
                max_inflight: 0,
            };
            raw_ctrl
                .read_exact(struct_as_bytes_mut(&mut init_resp))
                .unwrap();
            assert_eq!(init_resp.status, 0);

            // Attempt write open -> MUST fail with -EROFS
            let wpath = b"ro_blocked.bin";
            let wreq = UsrbioCtrlReq {
                cmd: CMD_OPEN,
                flags: USRBIO_O_RDWR | USRBIO_O_CREAT,
                mode: 0o644,
                path_len: wpath.len() as u32,
            };
            raw_ctrl.write_all(struct_as_bytes(&wreq)).unwrap();
            raw_ctrl.write_all(wpath).unwrap();
            let mut wresp = UsrbioCtrlResp {
                status: 0,
                handle_id: 0,
                file_size: 0,
            };
            raw_ctrl
                .read_exact(struct_as_bytes_mut(&mut wresp))
                .unwrap();
            assert_eq!(
                wresp.status, -libc::EROFS,
                "expected -EROFS for spoof_dir={:?}",
                spoof_dir
            );

            // Read-only open -> MUST still succeed!
            let rpath = b"ckpt.bin";
            let rreq = UsrbioCtrlReq {
                cmd: CMD_OPEN,
                flags: USRBIO_O_RDONLY,
                mode: 0o644,
                path_len: rpath.len() as u32,
            };
            raw_ctrl.write_all(struct_as_bytes(&rreq)).unwrap();
            raw_ctrl.write_all(rpath).unwrap();
            let mut rresp = UsrbioCtrlResp {
                status: -libc::EIO,
                handle_id: 0,
                file_size: 0,
            };
            raw_ctrl
                .read_exact(struct_as_bytes_mut(&mut rresp))
                .unwrap();
            assert_eq!(rresp.status, 0);
            assert_eq!(rresp.file_size, 2 * 1024 * 1024);
        }

        client.close(hid).unwrap();
        drop(client);
        server.stop();
        let _ = std::fs::remove_dir_all(&base);
    }
}
