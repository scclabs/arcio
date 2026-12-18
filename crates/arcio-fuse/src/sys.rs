//! Safe wrappers around modern Linux syscalls (`openat2`, `renameat2`, `copy_file_range`,
//! `FICLONE`, `F_OFD_SETLK`, `FUSE_DEV_IOC_*`, `memfd_create`, `SCM_RIGHTS`).
#![allow(dead_code)]

#[cfg(target_os = "linux")]
use std::ffi::{CStr, CString};
#[cfg(not(target_os = "linux"))]
use std::ffi::CStr;
use std::io;
use std::os::unix::io::RawFd;
use std::path::Path;

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct OpenHow {
    pub flags: u64,
    pub mode: u64,
    pub resolve: u64,
}

pub const RESOLVE_NO_MAGICLINKS: u64 = 0x02;
pub const RESOLVE_IN_ROOT: u64 = 0x10;

#[cfg(target_os = "linux")]
pub const O_PATH_FLAG: libc::c_int = libc::O_PATH;
#[cfg(not(target_os = "linux"))]
pub const O_PATH_FLAG: libc::c_int = libc::O_RDONLY;

#[cfg(target_os = "linux")]
pub const O_DIRECT_FLAG: libc::c_int = libc::O_DIRECT;
#[cfg(not(target_os = "linux"))]
pub const O_DIRECT_FLAG: libc::c_int = 0;

#[cfg(target_os = "linux")]
pub const AT_EMPTY_PATH_FLAG: libc::c_int = libc::AT_EMPTY_PATH;
#[cfg(not(target_os = "linux"))]
pub const AT_EMPTY_PATH_FLAG: libc::c_int = 0;

#[cfg(target_os = "linux")]
pub const FALLOC_FL_KEEP_SIZE_FLAG: u32 = libc::FALLOC_FL_KEEP_SIZE as u32;
#[cfg(not(target_os = "linux"))]
pub const FALLOC_FL_KEEP_SIZE_FLAG: u32 = 1;

#[cfg(target_os = "linux")]
pub fn fdatasync_fd(fd: RawFd) -> libc::c_int {
    unsafe { libc::fdatasync(fd) }
}

#[cfg(not(target_os = "linux"))]
pub fn fdatasync_fd(fd: RawFd) -> libc::c_int {
    unsafe { libc::fsync(fd) }
}

#[inline]
pub fn last_errno() -> i32 {
    io::Error::last_os_error()
        .raw_os_error()
        .unwrap_or(libc::EIO)
}

#[cfg(target_os = "linux")]
pub fn openat2_in_root(dirfd: RawFd, rel_path: &CStr, flags: u64, mode: u64) -> Result<RawFd, i32> {
    let how = OpenHow {
        flags,
        mode,
        resolve: RESOLVE_IN_ROOT | RESOLVE_NO_MAGICLINKS,
    };
    let ret = unsafe {
        libc::syscall(
            libc::SYS_openat2,
            dirfd,
            rel_path.as_ptr(),
            &how as *const OpenHow,
            std::mem::size_of::<OpenHow>(),
        )
    };
    if ret >= 0 {
        Ok(ret as RawFd)
    } else {
        let err = last_errno();
        // Fallback if kernel < 5.6 lacks openat2
        if err == libc::ENOSYS {
            let fd = unsafe {
                libc::openat(dirfd, rel_path.as_ptr(), flags as libc::c_int, mode as libc::c_uint)
            };
            if fd >= 0 {
                Ok(fd)
            } else {
                Err(last_errno())
            }
        } else {
            Err(err)
        }
    }
}

#[cfg(not(target_os = "linux"))]
pub fn openat2_in_root(dirfd: RawFd, rel_path: &CStr, flags: u64, mode: u64) -> Result<RawFd, i32> {
    let fd = unsafe {
        libc::openat(dirfd, rel_path.as_ptr(), flags as libc::c_int, mode as libc::c_uint)
    };
    if fd >= 0 {
        Ok(fd)
    } else {
        Err(last_errno())
    }
}

/// Format `/proc/self/fd/<fd>\0` onto a stack buffer with zero heap allocation.
#[inline]
pub fn fmt_proc_fd(fd: RawFd, buf: &mut [u8; 32]) -> *const libc::c_char {
    const PREFIX: &[u8] = b"/proc/self/fd/";
    buf[..PREFIX.len()].copy_from_slice(PREFIX);
    let mut pos = PREFIX.len();
    let mut n = fd as u32;
    if n == 0 {
        buf[pos] = b'0';
        pos += 1;
    } else {
        let mut digits = [0u8; 10];
        let mut d = 0usize;
        while n > 0 {
            digits[d] = b'0' + (n % 10) as u8;
            n /= 10;
            d += 1;
        }
        while d > 0 {
            d -= 1;
            buf[pos] = digits[d];
            pos += 1;
        }
    }
    buf[pos] = 0;
    buf.as_ptr() as *const libc::c_char
}

#[cfg(target_os = "linux")]
pub fn open_proc_fd(opath_fd: RawFd, flags: i32) -> Result<RawFd, i32> {
    let mut buf = [0u8; 32];
    let ptr = fmt_proc_fd(opath_fd, &mut buf);
    let fd = unsafe { libc::open(ptr, flags | libc::O_CLOEXEC) };
    if fd >= 0 {
        Ok(fd)
    } else {
        Err(last_errno())
    }
}

#[cfg(not(target_os = "linux"))]
pub fn open_proc_fd(_opath_fd: RawFd, _flags: i32) -> Result<RawFd, i32> {
    Err(libc::ENOSYS)
}

#[inline]
pub fn fstatat_nofollow(dirfd: RawFd, name: &CStr) -> Result<libc::stat, i32> {
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    let ret = unsafe { libc::fstatat(dirfd, name.as_ptr(), &mut st, libc::AT_SYMLINK_NOFOLLOW) };
    if ret == 0 {
        Ok(st)
    } else {
        Err(last_errno())
    }
}

#[cfg(target_os = "linux")]
pub fn fstat_empty_path(fd: RawFd) -> Result<libc::stat, i32> {
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    let empty = b"\0";
    let ret = unsafe {
        libc::fstatat(
            fd,
            empty.as_ptr() as *const libc::c_char,
            &mut st,
            libc::AT_EMPTY_PATH | libc::AT_SYMLINK_NOFOLLOW,
        )
    };
    if ret == 0 {
        Ok(st)
    } else {
        Err(last_errno())
    }
}

#[cfg(not(target_os = "linux"))]
pub fn fstat_empty_path(fd: RawFd) -> Result<libc::stat, i32> {
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    if unsafe { libc::fstat(fd, &mut st) } == 0 {
        Ok(st)
    } else {
        Err(last_errno())
    }
}

#[cfg(target_os = "linux")]
pub fn getxattr_fd(opath_fd: RawFd, name: &CStr) -> Result<Vec<u8>, i32> {
    let mut pbuf = [0u8; 32];
    let ptr = fmt_proc_fd(opath_fd, &mut pbuf);
    let sz = unsafe { libc::getxattr(ptr, name.as_ptr(), std::ptr::null_mut(), 0) };
    if sz < 0 {
        return Err(last_errno());
    }
    let mut buf = vec![0u8; sz as usize];
    if sz == 0 {
        return Ok(buf);
    }
    let got = unsafe {
        libc::getxattr(
            ptr,
            name.as_ptr(),
            buf.as_mut_ptr() as *mut libc::c_void,
            buf.len(),
        )
    };
    if got < 0 {
        Err(last_errno())
    } else {
        buf.truncate(got as usize);
        Ok(buf)
    }
}

#[cfg(not(target_os = "linux"))]
pub fn getxattr_fd(_opath_fd: RawFd, _name: &CStr) -> Result<Vec<u8>, i32> {
    Err(libc::ENODATA)
}

#[cfg(target_os = "linux")]
pub fn setxattr_fd(opath_fd: RawFd, name: &CStr, value: &[u8], flags: i32) -> Result<(), i32> {
    let mut pbuf = [0u8; 32];
    let ptr = fmt_proc_fd(opath_fd, &mut pbuf);
    let ret = unsafe {
        libc::setxattr(
            ptr,
            name.as_ptr(),
            value.as_ptr() as *const libc::c_void,
            value.len(),
            flags,
        )
    };
    if ret == 0 {
        Ok(())
    } else {
        Err(last_errno())
    }
}

#[cfg(not(target_os = "linux"))]
pub fn setxattr_fd(_opath_fd: RawFd, _name: &CStr, _value: &[u8], _flags: i32) -> Result<(), i32> {
    Err(libc::ENOSYS)
}

#[cfg(target_os = "linux")]
pub fn listxattr_fd(opath_fd: RawFd) -> Result<Vec<u8>, i32> {
    let mut pbuf = [0u8; 32];
    let ptr = fmt_proc_fd(opath_fd, &mut pbuf);
    let sz = unsafe { libc::listxattr(ptr, std::ptr::null_mut(), 0) };
    if sz < 0 {
        return Err(last_errno());
    }
    let mut buf = vec![0u8; sz as usize];
    if sz == 0 {
        return Ok(buf);
    }
    let got = unsafe {
        libc::listxattr(
            ptr,
            buf.as_mut_ptr() as *mut libc::c_char,
            buf.len(),
        )
    };
    if got < 0 {
        Err(last_errno())
    } else {
        buf.truncate(got as usize);
        Ok(buf)
    }
}

#[cfg(not(target_os = "linux"))]
pub fn listxattr_fd(_opath_fd: RawFd) -> Result<Vec<u8>, i32> {
    Ok(Vec::new())
}

#[cfg(target_os = "linux")]
pub fn removexattr_fd(opath_fd: RawFd, name: &CStr) -> Result<(), i32> {
    let mut pbuf = [0u8; 32];
    let ptr = fmt_proc_fd(opath_fd, &mut pbuf);
    let ret = unsafe { libc::removexattr(ptr, name.as_ptr()) };
    if ret == 0 {
        Ok(())
    } else {
        Err(last_errno())
    }
}

#[cfg(not(target_os = "linux"))]
pub fn removexattr_fd(_opath_fd: RawFd, _name: &CStr) -> Result<(), i32> {
    Err(libc::ENOSYS)
}

#[cfg(target_os = "linux")]
pub fn renameat2(
    olddir: RawFd,
    oldname: &CStr,
    newdir: RawFd,
    newname: &CStr,
    flags: u32,
) -> Result<(), i32> {
    let ret = unsafe {
        libc::syscall(
            libc::SYS_renameat2,
            olddir,
            oldname.as_ptr(),
            newdir,
            newname.as_ptr(),
            flags,
        )
    };
    if ret == 0 {
        Ok(())
    } else {
        Err(last_errno())
    }
}

#[cfg(not(target_os = "linux"))]
pub fn renameat2(
    olddir: RawFd,
    oldname: &CStr,
    newdir: RawFd,
    newname: &CStr,
    _flags: u32,
) -> Result<(), i32> {
    if unsafe { libc::renameat(olddir, oldname.as_ptr(), newdir, newname.as_ptr()) } == 0 {
        Ok(())
    } else {
        Err(last_errno())
    }
}

#[cfg(target_os = "linux")]
pub fn try_ofd_lock(fd: RawFd, lock_type: i16) -> Result<(), i32> {
    const F_OFD_SETLK: libc::c_int = 37;
    let fl = libc::flock {
        l_type: lock_type,
        l_whence: libc::SEEK_SET as i16,
        l_start: 0,
        l_len: 0,
        l_pid: 0,
    };
    let ret = unsafe { libc::fcntl(fd, F_OFD_SETLK, &fl) };
    if ret == 0 {
        Ok(())
    } else {
        Err(last_errno())
    }
}

#[cfg(not(target_os = "linux"))]
pub fn try_ofd_lock(_fd: RawFd, _lock_type: i16) -> Result<(), i32> {
    Ok(())
}

#[cfg(target_os = "linux")]
pub fn copy_file_range_fd(
    fd_in: RawFd,
    off_in: &mut i64,
    fd_out: RawFd,
    off_out: &mut i64,
    len: usize,
) -> Result<usize, i32> {
    let ret = unsafe {
        libc::syscall(
            libc::SYS_copy_file_range,
            fd_in,
            off_in as *mut i64,
            fd_out,
            off_out as *mut i64,
            len,
            0u32,
        )
    };
    if ret >= 0 {
        Ok(ret as usize)
    } else {
        Err(last_errno())
    }
}

#[cfg(not(target_os = "linux"))]
pub fn copy_file_range_fd(
    _fd_in: RawFd,
    _off_in: &mut i64,
    _fd_out: RawFd,
    _off_out: &mut i64,
    _len: usize,
) -> Result<usize, i32> {
    Err(libc::ENOSYS)
}

#[cfg(target_os = "linux")]
pub fn try_ficlone(dst_fd: RawFd, src_fd: RawFd) -> Result<(), i32> {
    let ret = unsafe { libc::ioctl(dst_fd, crate::abi::FICLONE as _, src_fd) };
    if ret == 0 {
        Ok(())
    } else {
        Err(last_errno())
    }
}

#[cfg(not(target_os = "linux"))]
pub fn try_ficlone(_dst_fd: RawFd, _src_fd: RawFd) -> Result<(), i32> {
    Err(libc::EOPNOTSUPP)
}

#[cfg(target_os = "linux")]
pub fn fuse_clone_fd(master_fd: RawFd) -> Result<RawFd, i32> {
    let cpath = CString::new("/dev/fuse").unwrap();
    let new_fd = unsafe { libc::open(cpath.as_ptr(), libc::O_RDWR | libc::O_CLOEXEC) };
    if new_fd < 0 {
        return Err(last_errno());
    }
    let mut mfd = master_fd as u32;
    let ret = unsafe { libc::ioctl(new_fd, crate::abi::FUSE_DEV_IOC_CLONE as _, &mut mfd) };
    if ret == 0 {
        Ok(new_fd)
    } else {
        let e = last_errno();
        unsafe { libc::close(new_fd) };
        Err(e)
    }
}

#[cfg(not(target_os = "linux"))]
pub fn fuse_clone_fd(_master_fd: RawFd) -> Result<RawFd, i32> {
    Err(libc::ENOSYS)
}

#[cfg(target_os = "linux")]
pub fn fuse_backing_open(fuse_fd: RawFd, backing_fd: RawFd) -> Result<i32, i32> {
    let map = crate::abi::FuseBackingMap {
        fd: backing_fd,
        flags: 0,
        padding: 0,
    };
    let ret = unsafe { libc::ioctl(fuse_fd, crate::abi::FUSE_DEV_IOC_BACKING_OPEN as _, &map) };
    if ret > 0 {
        Ok(ret as i32)
    } else {
        Err(last_errno())
    }
}

#[cfg(not(target_os = "linux"))]
pub fn fuse_backing_open(_fuse_fd: RawFd, _backing_fd: RawFd) -> Result<i32, i32> {
    Err(libc::ENOSYS)
}

#[cfg(target_os = "linux")]
pub fn fuse_backing_close(fuse_fd: RawFd, backing_id: i32) {
    let mut id = backing_id as u32;
    unsafe {
        let _ = libc::ioctl(fuse_fd, crate::abi::FUSE_DEV_IOC_BACKING_CLOSE as _, &mut id);
    }
}

#[cfg(not(target_os = "linux"))]
pub fn fuse_backing_close(_fuse_fd: RawFd, _backing_id: i32) {}

#[cfg(target_os = "linux")]
pub fn fadvise_dontneed(fd: RawFd, offset: i64, len: i64) {
    unsafe {
        let _ = libc::posix_fadvise(fd, offset, len, libc::POSIX_FADV_DONTNEED);
    }
}

#[cfg(not(target_os = "linux"))]
pub fn fadvise_dontneed(_fd: RawFd, _offset: i64, _len: i64) {}

#[cfg(target_os = "linux")]
pub fn mount_fuse(mountpoint: &Path, fuse_fd: RawFd, fsname: &str) -> io::Result<()> {
    let src = CString::new(fsname)?;
    let tgt = CString::new(mountpoint.to_string_lossy().as_bytes())?;
    let fstype = CString::new("fuse.arcio")?;
    let opts = CString::new(format!(
        "fd={},rootmode=40000,user_id=0,group_id=0,allow_other,default_permissions",
        fuse_fd
    ))?;
    let flags = libc::MS_NOSUID | libc::MS_NODEV;
    let ret = unsafe {
        libc::mount(
            src.as_ptr(),
            tgt.as_ptr(),
            fstype.as_ptr(),
            flags,
            opts.as_ptr() as *const libc::c_void,
        )
    };
    if ret == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(not(target_os = "linux"))]
pub fn mount_fuse(_mountpoint: &Path, _fuse_fd: RawFd, _fsname: &str) -> io::Result<()> {
    Err(io::Error::from_raw_os_error(libc::ENOSYS))
}

#[cfg(target_os = "linux")]
pub fn bind_mount(src: &Path, dst: &Path, readonly: bool) -> io::Result<()> {
    std::fs::create_dir_all(dst)?;
    let s = CString::new(src.to_string_lossy().as_bytes())?;
    let d = CString::new(dst.to_string_lossy().as_bytes())?;
    let ret = unsafe {
        libc::mount(
            s.as_ptr(),
            d.as_ptr(),
            std::ptr::null(),
            libc::MS_BIND,
            std::ptr::null(),
        )
    };
    if ret != 0 {
        return Err(io::Error::last_os_error());
    }
    if readonly {
        let ret2 = unsafe {
            libc::mount(
                std::ptr::null(),
                d.as_ptr(),
                std::ptr::null(),
                libc::MS_BIND | libc::MS_REMOUNT | libc::MS_RDONLY,
                std::ptr::null(),
            )
        };
        if ret2 != 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
pub fn bind_mount(_src: &Path, _dst: &Path, _readonly: bool) -> io::Result<()> {
    Err(io::Error::from_raw_os_error(libc::ENOSYS))
}

#[cfg(target_os = "linux")]
pub fn umount_lazy(target: &Path) -> io::Result<()> {
    let t = CString::new(target.to_string_lossy().as_bytes())?;
    let ret = unsafe { libc::umount2(t.as_ptr(), libc::MNT_DETACH) };
    if ret == 0 {
        Ok(())
    } else {
        let e = io::Error::last_os_error();
        if e.raw_os_error() == Some(libc::EINVAL) || e.raw_os_error() == Some(libc::ENOENT) {
            Ok(())
        } else {
            Err(e)
        }
    }
}

#[cfg(not(target_os = "linux"))]
pub fn umount_lazy(_target: &Path) -> io::Result<()> {
    Ok(())
}

#[cfg(target_os = "linux")]
pub fn tune_bdi_readahead(mountpoint: &Path, kb: u64) {
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    let Ok(p) = CString::new(mountpoint.to_string_lossy().as_bytes()) else {
        return;
    };
    if unsafe { libc::stat(p.as_ptr(), &mut st) } != 0 {
        return;
    }
    let major = libc::major(st.st_dev);
    let minor = libc::minor(st.st_dev);
    let bdi_path = format!("/sys/class/bdi/{}:{}/read_ahead_kb", major, minor);
    let _ = std::fs::write(&bdi_path, format!("{}\n", kb));
}

#[cfg(not(target_os = "linux"))]
pub fn tune_bdi_readahead(_mountpoint: &Path, _kb: u64) {}

/// Send data + file descriptors over a Unix domain socket via SCM_RIGHTS (for zero-downtime hot upgrade)
#[cfg(target_os = "linux")]
pub fn send_fds(sock: RawFd, payload: &[u8], fds: &[RawFd]) -> io::Result<()> {
    let iov = libc::iovec {
        iov_base: payload.as_ptr() as *mut libc::c_void,
        iov_len: payload.len(),
    };
    let cmsg_space = unsafe { libc::CMSG_SPACE((std::mem::size_of_val(fds)) as u32) as usize };
    let mut cbuf = vec![0u8; cmsg_space];
    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &iov as *const libc::iovec as *mut libc::iovec;
    msg.msg_iovlen = 1;
    if !fds.is_empty() {
        msg.msg_control = cbuf.as_mut_ptr() as *mut libc::c_void;
        msg.msg_controllen = cmsg_space as _;
        unsafe {
            let cmsg = libc::CMSG_FIRSTHDR(&msg);
            (*cmsg).cmsg_level = libc::SOL_SOCKET;
            (*cmsg).cmsg_type = libc::SCM_RIGHTS;
            (*cmsg).cmsg_len = libc::CMSG_LEN(std::mem::size_of_val(fds) as u32) as _;
            std::ptr::copy_nonoverlapping(
                fds.as_ptr() as *const u8,
                libc::CMSG_DATA(cmsg),
                std::mem::size_of_val(fds),
            );
        }
    }
    let n = unsafe { libc::sendmsg(sock, &msg, 0) };
    if n < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

#[cfg(not(target_os = "linux"))]
pub fn send_fds(_sock: RawFd, _payload: &[u8], _fds: &[RawFd]) -> io::Result<()> {
    Err(io::Error::from_raw_os_error(libc::ENOSYS))
}

#[cfg(target_os = "linux")]
pub fn recv_fds(sock: RawFd, max_fds: usize) -> io::Result<(Vec<u8>, Vec<RawFd>)> {
    let mut data = vec![0u8; 65536];
    let mut iov = libc::iovec {
        iov_base: data.as_mut_ptr() as *mut libc::c_void,
        iov_len: data.len(),
    };
    let cmsg_space =
        unsafe { libc::CMSG_SPACE((max_fds * std::mem::size_of::<RawFd>()) as u32) as usize };
    let mut cbuf = vec![0u8; cmsg_space];
    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &mut iov;
    msg.msg_iovlen = 1;
    msg.msg_control = cbuf.as_mut_ptr() as *mut libc::c_void;
    msg.msg_controllen = cmsg_space as _;

    let n = unsafe { libc::recvmsg(sock, &mut msg, 0) };
    if n < 0 {
        return Err(io::Error::last_os_error());
    }
    data.truncate(n as usize);
    let mut fds = Vec::new();
    unsafe {
        let mut cmsg = libc::CMSG_FIRSTHDR(&msg);
        while !cmsg.is_null() {
            if (*cmsg).cmsg_level == libc::SOL_SOCKET && (*cmsg).cmsg_type == libc::SCM_RIGHTS {
                let len = ((*cmsg).cmsg_len as usize).saturating_sub(libc::CMSG_LEN(0) as usize);
                let count = len / std::mem::size_of::<RawFd>();
                let ptr = libc::CMSG_DATA(cmsg) as *const RawFd;
                for i in 0..count {
                    fds.push(*ptr.add(i));
                }
            }
            cmsg = libc::CMSG_NXTHDR(&msg, cmsg);
        }
    }
    Ok((data, fds))
}

#[cfg(not(target_os = "linux"))]
pub fn recv_fds(_sock: RawFd, _max_fds: usize) -> io::Result<(Vec<u8>, Vec<RawFd>)> {
    Err(io::Error::from_raw_os_error(libc::ENOSYS))
}

#[cfg(target_os = "linux")]
pub fn memfd_write(name: &str, data: &[u8]) -> io::Result<RawFd> {
    let cname = CString::new(name)?;
    let fd = unsafe { libc::syscall(libc::SYS_memfd_create, cname.as_ptr(), 0u32) } as RawFd;
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    let mut off = 0;
    while off < data.len() {
        let n = unsafe {
            libc::write(
                fd,
                data[off..].as_ptr() as *const libc::c_void,
                data.len() - off,
            )
        };
        if n < 0 {
            unsafe { libc::close(fd) };
            return Err(io::Error::last_os_error());
        }
        off += n as usize;
    }
    unsafe { libc::lseek(fd, 0, libc::SEEK_SET) };
    Ok(fd)
}

#[cfg(not(target_os = "linux"))]
pub fn memfd_write(_name: &str, _data: &[u8]) -> io::Result<RawFd> {
    Err(io::Error::from_raw_os_error(libc::ENOSYS))
}
