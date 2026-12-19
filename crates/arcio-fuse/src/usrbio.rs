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
const MAX_RING_ENTRIES: u32 = 4096;
const MIN_RING_ENTRIES: u32 = 16;
const MAX_DATA_MEMFD_BYTES: usize = 256 * 1024 * 1024; // 256 MiB per connection hard cap
const MAX_PATH_BYTES: usize = 4096;
const USRBIO_WORKER_STACK_BYTES: usize = 2 * 1024 * 1024;
const ADAPTIVE_SPIN_ITERS: u32 = 1200;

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
    loop {
        let n = unsafe { libc::read(fd, buf.as_mut_ptr() as *mut libc::c_void, buf.len()) };
        if n <= 0 {
            break;
        }
    }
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

fn recv_with_fds(sock: RawFd, payload: &mut [u8], expected_fds: usize) -> io::Result<Vec<OwnedFd>> {
    let mut iov = libc::iovec {
        iov_base: payload.as_mut_ptr() as *mut libc::c_void,
        iov_len: payload.len(),
    };
    let fds_bytes = expected_fds * std::mem::size_of::<RawFd>();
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
    if n != payload.len() {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "truncated USRBIO handshake",
        ));
    }

    let mut received = Vec::with_capacity(expected_fds);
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

    if received.len() != expected_fds {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("expected {} SCM_RIGHTS fds, got {}", expected_fds, received.len()),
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

/// Bind `<mount_dir>/.arc_usrbio` cleanly even when `mount_dir` exceeds Linux's 108-byte `sun_path` limit
/// (e.g. Kubernetes CSI `/var/lib/kubelet/plugins/kubernetes.io/csi/arcio.csi.io/<sha256>/globalmount`).
fn bind_usrbio_socket(mount_dir: &Path) -> io::Result<UnixListener> {
    #[cfg(target_os = "linux")]
    {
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
        let _dir_guard = unsafe { OwnedFd::from_raw_fd(dir_fd) };
        let cname = CString::new(USRBIO_SOCKET_NAME).unwrap();
        let _ = unsafe { libc::unlinkat(dir_fd, cname.as_ptr(), 0) };
        let short_path = format!("/proc/self/fd/{}/{}", dir_fd, USRBIO_SOCKET_NAME);
        UnixListener::bind(&short_path)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let sock_path = mount_dir.join(USRBIO_SOCKET_NAME);
        let _ = std::fs::remove_file(&sock_path);
        UnixListener::bind(&sock_path)
    }
}

fn connect_usrbio_socket(mount_dir: &Path) -> io::Result<UnixStream> {
    #[cfg(target_os = "linux")]
    {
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
        let _dir_guard = unsafe { OwnedFd::from_raw_fd(dir_fd) };
        let short_path = format!("/proc/self/fd/{}/{}", dir_fd, USRBIO_SOCKET_NAME);
        UnixStream::connect(&short_path)
    }
    #[cfg(not(target_os = "linux"))]
    {
        UnixStream::connect(mount_dir.join(USRBIO_SOCKET_NAME))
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

fn check_posix_perm(st: &libc::stat, uid: u32, gid: u32, want_read: bool, want_write: bool) -> bool {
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
    true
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
    let Some(listener) = listener_opt else {
        return;
    };
    let _ = listener.set_nonblocking(true);
    let active_conns = Arc::new(AtomicUsize::new(0));
    tracing::info!(
        vol_id = %fs.vol_id,
        mountpoint = %mountpoint.display(),
        "USRBIO shared-memory ring listener active"
    );

    let lfd = listener.as_raw_fd();
    while !stop.load(Ordering::Acquire) {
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
                    let _ = std::thread::Builder::new()
                        .name(format!("usrbio-conn-{}", fs.vol_id.chars().take(6).collect::<String>()))
                        .stack_size(USRBIO_WORKER_STACK_BYTES)
                        .spawn(move || {
                            let _ = serve_usrbio_connection(stream, fs_c, stop_c);
                            conns_c.fetch_sub(1, Ordering::AcqRel);
                        });
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(_) => break,
            }
        }
    }

    drop(listener);
    fs.usrbio_binding.store(true, Ordering::Release);
    unlink_usrbio_socket(&mountpoint);
    fs.usrbio_binding.store(false, Ordering::Release);
    fs.usrbio_bound.store(false, Ordering::Release);
}

fn serve_usrbio_connection(
    mut ctrl: UnixStream,
    fs: Arc<ArcFs>,
    stop: Arc<AtomicBool>,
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
    let fds = recv_with_fds(ctrl.as_raw_fd(), struct_as_bytes_mut(&mut init_req), 4)?;
    let ring_fd = &fds[0];
    let data_fd = &fds[1];
    let sq_wake_fd = &fds[2];
    let cq_wake_fd = &fds[3];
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
    let ring_mask = init_req.ring_entries - 1;
    let data_size = init_req.data_size as usize;

    let resp = UsrbioInitResp {
        status: 0,
        max_inflight: init_req.ring_entries,
    };
    ctrl.write_all(struct_as_bytes(&resp))?;
    let _ = ctrl.set_read_timeout(None);

    let mut handles: HashMap<u32, UsrbioHandleKind> = HashMap::new();
    let mut next_hid: u32 = 1;
    let mut uring = UringRing::new(64).ok();
    let mut batch: Vec<UsrbioSqe> = Vec::with_capacity(64);

    let hdr = ring_map.header();
    let ctrl_fd = ctrl.as_raw_fd();
    let sq_wfd = sq_wake_fd.as_raw_fd();
    let cq_wfd = cq_wake_fd.as_raw_fd();

    while !stop.load(Ordering::Acquire) {
        // 1. Drain any ready SQEs in batches (adaptive spin keeps QD=1 latency minimal with 0 wake syscalls)
        let mut did_work = false;
        for _ in 0..ADAPTIVE_SPIN_ITERS {
            let sq_head = hdr.sq_head.load(Ordering::Relaxed);
            let sq_tail = hdr.sq_tail.load(Ordering::Acquire);
            if sq_head != sq_tail {
                did_work = true;
                let avail = sq_tail.wrapping_sub(sq_head).min(64) as usize;
                batch.clear();
                for i in 0..avail {
                    let slot = (sq_head.wrapping_add(i as u32) & ring_mask) as usize;
                    batch.push(unsafe { std::ptr::read(ring_map.sqe_at(sq_off, slot)) });
                }
                hdr.sq_head
                    .store(sq_head.wrapping_add(avail as u32), Ordering::Release);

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
        // Re-check SQ after setting server_sleeping to avoid lost wakeup (Dekker barrier)
        if hdr.sq_head.load(Ordering::Relaxed) != hdr.sq_tail.load(Ordering::SeqCst) {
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
            && !handle_ctrl_rpc(&mut ctrl, &fs, peer_uid, peer_gid, &mut handles, &mut next_hid)
        {
            break;
        }
    }
    Ok(())
}

fn handle_ctrl_rpc(
    ctrl: &mut UnixStream,
    fs: &Arc<ArcFs>,
    peer_uid: u32,
    peer_gid: u32,
    handles: &mut HashMap<u32, UsrbioHandleKind>,
    next_hid: &mut u32,
) -> bool {
    let mut req = UsrbioCtrlReq {
        cmd: 0,
        flags: 0,
        mode: 0,
        path_len: 0,
    };
    if ctrl.read_exact(struct_as_bytes_mut(&mut req)).is_err() {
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
            if ctrl.read_exact(&mut path_buf).is_err() {
                return false;
            }
            let resp = match std::str::from_utf8(&path_buf) {
                Ok(rel_str) => usrbio_open_file(
                    fs, peer_uid, peer_gid, rel_str, req.flags, req.mode, handles, next_hid,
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

    let Ok(clean) = validate_relative_subpath(rel_str) else {
        return err_resp(libc::EINVAL);
    };
    let acc = flags & 3;
    let want_read = acc == USRBIO_O_RDONLY || acc == USRBIO_O_RDWR;
    let want_write = acc == USRBIO_O_WRONLY || acc == USRBIO_O_RDWR;
    let want_creat = (flags & USRBIO_O_CREAT) != 0;
    let want_trunc = (flags & USRBIO_O_TRUNC) != 0;

    let open_acc = match acc {
        USRBIO_O_WRONLY => libc::O_WRONLY,
        USRBIO_O_RDWR => libc::O_RDWR,
        _ => libc::O_RDONLY,
    };

    let mut newly_created = false;
    let fd = if want_creat {
        let Some(fname_os) = clean.file_name() else {
            return err_resp(libc::EINVAL);
        };
        let Ok(cname) = CString::new(fname_os.as_bytes()) else {
            return err_resp(libc::EINVAL);
        };
        let parent_rel = clean.parent().unwrap_or_else(|| Path::new(""));
        let pfd = match sys::open_subpath_confined(
            &fs.data_root,
            parent_rel,
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
        ) {
            Ok(f) => f,
            Err(e) => return err_resp(e),
        };
        // Check if file already exists
        let existed = sys::fstatat_nofollow(pfd.as_raw_fd(), &cname).is_ok();
        if !existed {
            if let Ok(pst) = sys::fstat_empty_path(pfd.as_raw_fd()) {
                if !check_posix_perm(&pst, peer_uid, peer_gid, false, true) {
                    return err_resp(libc::EACCES);
                }
            }
            if let Err(e) = fs.usrbio_ensure_quota(0, 1) {
                return err_resp(e);
            }
        }
        let safe_mode = if mode == 0 { 0o644 } else { mode & 0o777 };
        match sys::openat2_no_symlinks_owned(
            pfd.as_raw_fd(),
            &cname,
            (open_acc | libc::O_CREAT | libc::O_CLOEXEC) as u64,
            safe_mode as u64,
        ) {
            Ok(f) => {
                if !existed {
                    newly_created = true;
                    if peer_uid != 0 || peer_gid != 0 {
                        let _ = unsafe { libc::fchown(f.as_raw_fd(), peer_uid, peer_gid) };
                    }
                    fs.quota.add_inodes(1);
                }
                f
            }
            Err(e) => return err_resp(e),
        }
    } else {
        match sys::open_subpath_confined(&fs.data_root, &clean, open_acc | libc::O_CLOEXEC) {
            Ok(f) => f,
            Err(e) => return err_resp(e),
        }
    };

    let st = match sys::fstat_empty_path(fd.as_raw_fd()) {
        Ok(s) => s,
        Err(e) => return err_resp(e),
    };
    if (st.st_mode & libc::S_IFMT) != libc::S_IFREG {
        return err_resp(libc::EISDIR);
    }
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
                handles.insert(hid, UsrbioHandleKind::Cold { spec });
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
            let reopened = match sys::open_subpath_confined(
                &fs.data_root,
                &clean,
                open_acc | libc::O_CLOEXEC,
            ) {
                Ok(f) => f,
                Err(e) => return err_resp(e),
            };
            let st2 = match sys::fstat_empty_path(reopened.as_raw_fd()) {
                Ok(s) => s,
                Err(e) => return err_resp(e),
            };
            #[allow(clippy::unnecessary_cast)]
            let mut sz = st2.st_size.max(0) as u64;
            if want_trunc && sz > 0 && unsafe { libc::ftruncate(reopened.as_raw_fd(), 0) } == 0 {
                fs.quota.add_logical(-(sz as i64));
                fs.quota.add_flash(-(sz as i64));
                sz = 0;
            }
            let hid = *next_hid;
            *next_hid = next_hid.wrapping_add(1).max(1);
            #[allow(clippy::unnecessary_cast)]
            handles.insert(
                hid,
                UsrbioHandleKind::Hot {
                    fd: reopened,
                    dev: st2.st_dev as u64,
                    ino: st2.st_ino as u64,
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
        fs.usrbio_on_write_complete(dev, ino, 0);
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
    cq_wfd: RawFd,
) {
    if batch.is_empty() {
        return;
    }

    let mut cqes = Vec::with_capacity(batch.len());

    // Fast path: when >= 2 pure hot READ/WRITE ops arrive together AND io_uring is available,
    // submit ALL of them in a single `io_uring_enter` syscall!
    let all_hot_rw = batch.len() >= 2
        && uring.is_some()
        && batch
            .iter()
            .all(|s| s.opcode == USRBIO_OP_READ || s.opcode == USRBIO_OP_WRITE);

    if all_hot_rw {
        let mut ops: Vec<UringRwOp> = Vec::with_capacity(batch.len());
        let mut op_meta: Vec<(usize, u32, u64, u32, bool)> = Vec::with_capacity(batch.len());
        let mut pre_results: Vec<Option<i64>> = vec![None; batch.len()];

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
            if len == 0 {
                pre_results[i] = Some(0);
                continue;
            }
            let Some(h) = handles.get(&sqe.handle_id) else {
                pre_results[i] = Some(-(libc::EBADF as i64));
                continue;
            };
            match h {
                UsrbioHandleKind::Hot {
                    fd,
                    known_size,
                    readable,
                    writable,
                    ..
                } => {
                    let is_write = sqe.opcode == USRBIO_OP_WRITE;
                    if is_write && !*writable {
                        pre_results[i] = Some(-(libc::EBADF as i64));
                        continue;
                    }
                    if !is_write && !*readable {
                        pre_results[i] = Some(-(libc::EBADF as i64));
                        continue;
                    }
                    if is_write {
                        let end = sqe.file_offset.saturating_add(len as u64);
                        let delta = end.saturating_sub(*known_size) as i64;
                        if delta > 0 {
                            if let Err(e) = fs.usrbio_ensure_quota(delta, 0) {
                                pre_results[i] = Some(-(e as i64));
                                continue;
                            }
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
                UsrbioHandleKind::Cold { spec } => {
                    if sqe.opcode == USRBIO_OP_READ {
                        fs.usrbio_throttle_read(len as u64);
                        let dst = unsafe { data_map.data_slice_mut(buf_off, len) };
                        let r = match fs.usrbio_read_cold_into(spec, sqe.file_offset, dst) {
                            Ok(n) => n as i64,
                            Err(e) => -(e as i64),
                        };
                        pre_results[i] = Some(r);
                    } else {
                        pre_results[i] = Some(-(libc::EBADF as i64));
                    }
                }
            }
        }

        let mut uring_failed = false;
        if !ops.is_empty() {
            let mut res = vec![0i32; ops.len()];
            let submit_res = uring
                .as_mut()
                .unwrap()
                .submit_rw_batch(&ops, &mut res);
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
                Err(libc::ENOSYS | libc::EPERM) => {
                    *uring = None;
                    uring_failed = true;
                }
                Err(_) => {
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
            publish_cqes(ring_map, cq_off, ring_mask, cq_wfd, &cqes);
            return;
        }
    }

    // Sequential / single-op / FSYNC / fallback path
    for sqe in batch {
        let res = execute_single_sqe(fs, handles, uring, data_map, data_size, sqe);
        cqes.push(UsrbioCqe {
            user_data: sqe.user_data,
            res,
            flags: 0,
            pad: 0,
        });
    }
    publish_cqes(ring_map, cq_off, ring_mask, cq_wfd, &cqes);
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
            let end = sqe.file_offset.saturating_add(len as u64);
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
            if len == 0 {
                return 0;
            }
            fs.usrbio_throttle_read(len as u64);
            let dst = unsafe { data_map.data_slice_mut(buf_off, len) };
            match h {
                UsrbioHandleKind::Hot { fd, readable, .. } => {
                    if !*readable {
                        return -(libc::EBADF as i64);
                    }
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
                UsrbioHandleKind::Cold { spec } => {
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
    cq_wfd: RawFd,
    cqes: &[UsrbioCqe],
) {
    if cqes.is_empty() {
        return;
    }
    let hdr = ring_map.header();
    let mut cq_tail = hdr.cq_tail.load(Ordering::Relaxed);
    for cqe in cqes {
        let slot = (cq_tail & ring_mask) as usize;
        unsafe {
            std::ptr::write(ring_map.cqe_at(cq_off, slot), *cqe);
        }
        cq_tail = cq_tail.wrapping_add(1);
    }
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

        // Initialize shared header before handshake
        let hdr = ring_map.header();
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
        hdr.sq_head.store(0, Ordering::Relaxed);
        hdr.sq_tail.store(0, Ordering::Relaxed);
        hdr.cq_head.store(0, Ordering::Relaxed);
        hdr.cq_tail.store(0, Ordering::Relaxed);
        hdr.server_sleeping.store(0, Ordering::Relaxed);
        hdr.client_sleeping.store(0, Ordering::Relaxed);

        let mut ctrl = connect_usrbio_socket(mount_dir).map_err(|e| {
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
            ],
        )?;
        drop(sq_server_fd);
        drop(cq_server_fd);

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
                std::ptr::write(self.ring_map.sqe_at(self.sq_off, slot), *sqe);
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
                    out.push(unsafe { std::ptr::read(self.ring_map.cqe_at(self.cq_off, slot)) });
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

        client.close(hid).unwrap();
        drop(client);
        server.stop();
        let _ = std::fs::remove_dir_all(&base);
    }
}
