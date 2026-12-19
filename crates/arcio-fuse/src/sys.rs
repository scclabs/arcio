//! Safe wrappers around modern Linux syscalls (`openat2`, `renameat2`, `copy_file_range`,
//! `FICLONE`, `F_OFD_SETLK`, `FUSE_DEV_IOC_*`, `memfd_create`, `SCM_RIGHTS`, `SO_PEERCRED`).
#![allow(dead_code)]

use std::ffi::{CStr, CString};
use std::io;
use std::os::unix::io::{FromRawFd, OwnedFd, RawFd};
use std::path::Path;

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct OpenHow {
    pub flags: u64,
    pub mode: u64,
    pub resolve: u64,
}

pub const RESOLVE_NO_MAGICLINKS: u64 = 0x02;
pub const RESOLVE_NO_SYMLINKS: u64 = 0x04;
pub const RESOLVE_IN_ROOT: u64 = 0x10;

#[cfg(target_os = "linux")]
pub const O_PATH_FLAG: libc::c_int = libc::O_PATH;
#[cfg(not(target_os = "linux"))]
pub const O_PATH_FLAG: libc::c_int = libc::O_RDONLY;

#[cfg(target_os = "linux")]
pub const AT_EMPTY_PATH_FLAG: libc::c_int = libc::AT_EMPTY_PATH;
#[cfg(not(target_os = "linux"))]
pub const AT_EMPTY_PATH_FLAG: libc::c_int = 0;

#[cfg(target_os = "linux")]
pub const FALLOC_FL_KEEP_SIZE_FLAG: u32 = libc::FALLOC_FL_KEEP_SIZE as u32;
#[cfg(not(target_os = "linux"))]
pub const FALLOC_FL_KEEP_SIZE_FLAG: u32 = 1;

#[cfg(target_os = "linux")]
pub const RENAME_NOREPLACE_FLAG: u32 = libc::RENAME_NOREPLACE;
#[cfg(not(target_os = "linux"))]
pub const RENAME_NOREPLACE_FLAG: u32 = 1;

#[cfg(target_os = "linux")]
#[inline]
pub fn is_o_direct(req_flags: u32) -> bool {
    (req_flags as libc::c_int & libc::O_DIRECT) != 0
}

#[cfg(not(target_os = "linux"))]
#[inline]
pub fn is_o_direct(_req_flags: u32) -> bool {
    false
}

#[cfg(target_os = "linux")]
pub fn fdatasync_fd(fd: RawFd) -> libc::c_int {
    unsafe { libc::fdatasync(fd) }
}

#[cfg(not(target_os = "linux"))]
pub fn fdatasync_fd(fd: RawFd) -> libc::c_int {
    unsafe { libc::fsync(fd) }
}

#[inline]
#[allow(clippy::unnecessary_cast)]
pub fn stat_dev(st: &libc::stat) -> u64 {
    st.st_dev as u64
}

#[inline]
#[allow(clippy::unnecessary_cast)]
pub fn stat_ino(st: &libc::stat) -> u64 {
    st.st_ino as u64
}

#[inline]
#[allow(clippy::unnecessary_cast)]
pub fn stat_size(st: &libc::stat) -> i64 {
    st.st_size as i64
}

#[inline]
#[allow(clippy::unnecessary_cast)]
pub fn mode_u32(m: libc::mode_t) -> u32 {
    m as u32
}

#[inline]
pub fn last_errno() -> i32 {
    io::Error::last_os_error()
        .raw_os_error()
        .unwrap_or(libc::EIO)
}

/// Open `rel_path` strictly inside `dirfd` with `RESOLVE_IN_ROOT | RESOLVE_NO_SYMLINKS | RESOLVE_NO_MAGICLINKS`.
/// On older kernels lacking `openat2` (`ENOSYS`), ONLY single-component paths fall back to `openat(..., O_NOFOLLOW | O_CLOEXEC)`.
#[cfg(target_os = "linux")]
pub fn openat2_strict_owned(
    dirfd: RawFd,
    rel_path: &CStr,
    flags: u64,
    mode: u64,
    resolve: u64,
) -> Result<OwnedFd, i32> {
    let how = OpenHow {
        flags: flags | (libc::O_CLOEXEC as u64),
        mode,
        resolve,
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
        return Ok(unsafe { OwnedFd::from_raw_fd(ret as RawFd) });
    }
    let err = last_errno();
    if err == libc::ENOSYS {
        // Security boundary: NEVER allow multi-component or '..' fallback without kernel openat2 containment
        let b = rel_path.to_bytes();
        if b.contains(&b'/') || b == b".." {
            return Err(libc::ENOSYS);
        }
        let safe_flags = (flags as libc::c_int) | libc::O_NOFOLLOW | libc::O_CLOEXEC;
        let fd =
            unsafe { libc::openat(dirfd, rel_path.as_ptr(), safe_flags, mode as libc::c_uint) };
        if fd >= 0 {
            Ok(unsafe { OwnedFd::from_raw_fd(fd) })
        } else {
            Err(last_errno())
        }
    } else {
        Err(err)
    }
}

#[cfg(not(target_os = "linux"))]
pub fn openat2_strict_owned(
    dirfd: RawFd,
    rel_path: &CStr,
    flags: u64,
    mode: u64,
    _resolve: u64,
) -> Result<OwnedFd, i32> {
    let b = rel_path.to_bytes();
    if b.contains(&b'/') || b == b".." {
        return Err(libc::EINVAL);
    }
    let safe_flags = (flags as libc::c_int) | libc::O_NOFOLLOW | libc::O_CLOEXEC;
    let fd = unsafe { libc::openat(dirfd, rel_path.as_ptr(), safe_flags, mode as libc::c_uint) };
    if fd >= 0 {
        Ok(unsafe { OwnedFd::from_raw_fd(fd) })
    } else {
        Err(last_errno())
    }
}

pub fn openat2_in_root_owned(
    dirfd: RawFd,
    rel_path: &CStr,
    flags: u64,
    mode: u64,
) -> Result<OwnedFd, i32> {
    openat2_strict_owned(
        dirfd,
        rel_path,
        flags,
        mode,
        RESOLVE_IN_ROOT | RESOLVE_NO_MAGICLINKS,
    )
}

pub fn openat2_no_symlinks_owned(
    dirfd: RawFd,
    rel_path: &CStr,
    flags: u64,
    mode: u64,
) -> Result<OwnedFd, i32> {
    openat2_strict_owned(
        dirfd,
        rel_path,
        flags | (libc::O_NOFOLLOW as u64),
        mode,
        RESOLVE_IN_ROOT | RESOLVE_NO_SYMLINKS | RESOLVE_NO_MAGICLINKS,
    )
}

/// Safely open a multi-component relative path strictly inside `root_dir`, refusing every symlink along the way.
pub fn open_subpath_confined(
    root_dir: &Path,
    rel_subpath: &Path,
    extra_flags: libc::c_int,
) -> Result<OwnedFd, i32> {
    use std::os::unix::ffi::OsStrExt;
    let croot = CString::new(root_dir.as_os_str().as_bytes()).map_err(|_| libc::EINVAL)?;
    let root_raw = unsafe {
        libc::open(
            croot.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
    };
    if root_raw < 0 {
        return Err(last_errno());
    }
    let mut cur = unsafe { OwnedFd::from_raw_fd(root_raw) };
    let comps: Vec<_> = rel_subpath.components().collect();
    for (idx, comp) in comps.iter().enumerate() {
        let seg = match comp {
            std::path::Component::Normal(s) => s,
            std::path::Component::CurDir => continue,
            _ => return Err(libc::EINVAL),
        };
        let cname = CString::new(seg.as_bytes()).map_err(|_| libc::EINVAL)?;
        let is_last = idx + 1 == comps.len();
        let flags = if is_last {
            (extra_flags | libc::O_NOFOLLOW | libc::O_CLOEXEC) as u64
        } else {
            (libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC) as u64
        };
        use std::os::unix::io::AsRawFd;
        cur = openat2_no_symlinks_owned(cur.as_raw_fd(), &cname, flags, 0)?;
    }
    Ok(cur)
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
pub fn open_proc_fd_owned(opath_fd: RawFd, flags: i32) -> Result<OwnedFd, i32> {
    if opath_fd < 0 {
        return Err(libc::EBADF);
    }
    let mut buf = [0u8; 32];
    let ptr = fmt_proc_fd(opath_fd, &mut buf);
    let fd = unsafe { libc::open(ptr, flags | libc::O_CLOEXEC) };
    if fd >= 0 {
        Ok(unsafe { OwnedFd::from_raw_fd(fd) })
    } else {
        Err(last_errno())
    }
}

#[cfg(target_os = "macos")]
pub fn open_proc_fd_owned(opath_fd: RawFd, flags: i32) -> Result<OwnedFd, i32> {
    use std::os::unix::io::AsRawFd;
    if opath_fd < 0 {
        return Err(libc::EBADF);
    }
    let orig_st = fstat_empty_path(opath_fd)?;
    let mut path_buf = [0u8; libc::PATH_MAX as usize];
    if unsafe { libc::fcntl(opath_fd, libc::F_GETPATH, path_buf.as_mut_ptr()) } != 0 {
        return Err(last_errno());
    }
    let fd = unsafe {
        libc::open(
            path_buf.as_ptr() as *const libc::c_char,
            flags | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
    };
    if fd < 0 {
        return Err(last_errno());
    }
    let owned = unsafe { OwnedFd::from_raw_fd(fd) };
    let new_st = fstat_empty_path(owned.as_raw_fd())?;
    if new_st.st_dev != orig_st.st_dev || new_st.st_ino != orig_st.st_ino {
        return Err(libc::ESTALE);
    }
    Ok(owned)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub fn open_proc_fd_owned(_opath_fd: RawFd, _flags: i32) -> Result<OwnedFd, i32> {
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
    // Fast single-syscall stack buffer path: user.arc.tier / user.arc.pin fit well under 256 bytes!
    let mut stack_buf = [0u8; 256];
    let first = unsafe {
        libc::getxattr(
            ptr,
            name.as_ptr(),
            stack_buf.as_mut_ptr() as *mut libc::c_void,
            stack_buf.len(),
        )
    };
    if first >= 0 {
        return Ok(stack_buf[..first as usize].to_vec());
    }
    let first_err = last_errno();
    if first_err != libc::ERANGE {
        return Err(first_err);
    }
    for _ in 0..4 {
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
        if got >= 0 {
            buf.truncate(got as usize);
            return Ok(buf);
        }
        let err = last_errno();
        if err != libc::ERANGE {
            return Err(err);
        }
    }
    Err(libc::ERANGE)
}

#[cfg(target_os = "macos")]
pub fn getxattr_fd(opath_fd: RawFd, name: &CStr) -> Result<Vec<u8>, i32> {
    for _ in 0..4 {
        let sz = unsafe { libc::fgetxattr(opath_fd, name.as_ptr(), std::ptr::null_mut(), 0, 0, 0) };
        if sz < 0 {
            let e = last_errno();
            return Err(if e == libc::ENOATTR { libc::ENODATA } else { e });
        }
        let mut buf = vec![0u8; sz as usize];
        if sz == 0 {
            return Ok(buf);
        }
        let got = unsafe {
            libc::fgetxattr(
                opath_fd,
                name.as_ptr(),
                buf.as_mut_ptr() as *mut libc::c_void,
                buf.len(),
                0,
                0,
            )
        };
        if got >= 0 {
            buf.truncate(got as usize);
            return Ok(buf);
        }
        let err = last_errno();
        if err != libc::ERANGE {
            return Err(if err == libc::ENOATTR {
                libc::ENODATA
            } else {
                err
            });
        }
    }
    Err(libc::ERANGE)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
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

#[cfg(target_os = "macos")]
pub fn setxattr_fd(opath_fd: RawFd, name: &CStr, value: &[u8], flags: i32) -> Result<(), i32> {
    let mut mac_flags = 0i32;
    if (flags & 1) != 0 {
        mac_flags |= libc::XATTR_CREATE;
    }
    if (flags & 2) != 0 {
        mac_flags |= libc::XATTR_REPLACE;
    }
    let ret = unsafe {
        libc::fsetxattr(
            opath_fd,
            name.as_ptr(),
            value.as_ptr() as *const libc::c_void,
            value.len(),
            0,
            mac_flags,
        )
    };
    if ret == 0 {
        Ok(())
    } else {
        Err(last_errno())
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub fn setxattr_fd(_opath_fd: RawFd, _name: &CStr, _value: &[u8], _flags: i32) -> Result<(), i32> {
    Err(libc::ENOSYS)
}

#[cfg(target_os = "linux")]
pub fn listxattr_fd(opath_fd: RawFd) -> Result<Vec<u8>, i32> {
    let mut pbuf = [0u8; 32];
    let ptr = fmt_proc_fd(opath_fd, &mut pbuf);
    for _ in 0..4 {
        let sz = unsafe { libc::listxattr(ptr, std::ptr::null_mut(), 0) };
        if sz < 0 {
            return Err(last_errno());
        }
        let mut buf = vec![0u8; sz as usize];
        if sz == 0 {
            return Ok(buf);
        }
        let got = unsafe { libc::listxattr(ptr, buf.as_mut_ptr() as *mut libc::c_char, buf.len()) };
        if got >= 0 {
            buf.truncate(got as usize);
            return Ok(buf);
        }
        let err = last_errno();
        if err != libc::ERANGE {
            return Err(err);
        }
    }
    Err(libc::ERANGE)
}

#[cfg(target_os = "macos")]
pub fn listxattr_fd(opath_fd: RawFd) -> Result<Vec<u8>, i32> {
    for _ in 0..4 {
        let sz = unsafe { libc::flistxattr(opath_fd, std::ptr::null_mut(), 0, 0) };
        if sz < 0 {
            return Err(last_errno());
        }
        let mut buf = vec![0u8; sz as usize];
        if sz == 0 {
            return Ok(buf);
        }
        let got = unsafe {
            libc::flistxattr(
                opath_fd,
                buf.as_mut_ptr() as *mut libc::c_char,
                buf.len(),
                0,
            )
        };
        if got >= 0 {
            buf.truncate(got as usize);
            return Ok(buf);
        }
        let err = last_errno();
        if err != libc::ERANGE {
            return Err(err);
        }
    }
    Err(libc::ERANGE)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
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

#[cfg(target_os = "macos")]
pub fn removexattr_fd(opath_fd: RawFd, name: &CStr) -> Result<(), i32> {
    let ret = unsafe { libc::fremovexattr(opath_fd, name.as_ptr(), 0) };
    if ret == 0 {
        Ok(())
    } else {
        let e = last_errno();
        Err(if e == libc::ENOATTR { libc::ENODATA } else { e })
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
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
    flags: u32,
) -> Result<(), i32> {
    if flags != 0 {
        return Err(libc::EINVAL);
    }
    if unsafe { libc::renameat(olddir, oldname.as_ptr(), newdir, newname.as_ptr()) } == 0 {
        Ok(())
    } else {
        Err(last_errno())
    }
}

/// Hard-link an open file descriptor into `(new_dirfd, new_name)`.
#[cfg(target_os = "linux")]
pub fn link_fd_at(old_fd: RawFd, new_dirfd: RawFd, new_name: &CStr) -> Result<(), i32> {
    let mut pbuf = [0u8; 32];
    let ptr = fmt_proc_fd(old_fd, &mut pbuf);
    let ret = unsafe {
        libc::linkat(
            libc::AT_FDCWD,
            ptr,
            new_dirfd,
            new_name.as_ptr(),
            libc::AT_SYMLINK_FOLLOW,
        )
    };
    if ret == 0 {
        return Ok(());
    }
    let first_err = last_errno();
    if first_err != libc::ENOENT && first_err != libc::EACCES {
        return Err(first_err);
    }
    let empty = b"\0";
    if unsafe {
        libc::linkat(
            old_fd,
            empty.as_ptr() as *const libc::c_char,
            new_dirfd,
            new_name.as_ptr(),
            AT_EMPTY_PATH_FLAG,
        )
    } == 0
    {
        Ok(())
    } else {
        Err(first_err)
    }
}

#[cfg(target_os = "macos")]
pub fn link_fd_at(old_fd: RawFd, new_dirfd: RawFd, new_name: &CStr) -> Result<(), i32> {
    let mut path_buf = [0u8; libc::PATH_MAX as usize];
    if unsafe { libc::fcntl(old_fd, libc::F_GETPATH, path_buf.as_mut_ptr()) } != 0 {
        return Err(last_errno());
    }
    if unsafe {
        libc::linkat(
            libc::AT_FDCWD,
            path_buf.as_ptr() as *const libc::c_char,
            new_dirfd,
            new_name.as_ptr(),
            0,
        )
    } == 0
    {
        Ok(())
    } else {
        Err(last_errno())
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub fn link_fd_at(_old_fd: RawFd, _new_dirfd: RawFd, _new_name: &CStr) -> Result<(), i32> {
    Err(libc::ENOSYS)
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

#[cfg(target_os = "macos")]
pub fn try_ofd_lock(fd: RawFd, lock_type: i16) -> Result<(), i32> {
    let op = match lock_type as libc::c_short {
        libc::F_RDLCK => libc::LOCK_SH | libc::LOCK_NB,
        libc::F_WRLCK => libc::LOCK_EX | libc::LOCK_NB,
        libc::F_UNLCK => libc::LOCK_UN | libc::LOCK_NB,
        _ => return Err(libc::EINVAL),
    };
    let ret = unsafe { libc::flock(fd, op) };
    if ret == 0 {
        Ok(())
    } else {
        Err(last_errno())
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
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
    fd_in: RawFd,
    off_in: &mut i64,
    fd_out: RawFd,
    off_out: &mut i64,
    len: usize,
) -> Result<usize, i32> {
    let mut buf = vec![0u8; len.min(1024 * 1024)];
    let mut total = 0usize;
    while total < len {
        let want = (len - total).min(buf.len());
        let n = unsafe {
            libc::pread(
                fd_in,
                buf.as_mut_ptr() as *mut libc::c_void,
                want,
                *off_in as libc::off_t,
            )
        };
        if n < 0 {
            let e = last_errno();
            if e == libc::EINTR {
                continue;
            }
            return Err(e);
        }
        if n == 0 {
            break;
        }
        let mut written = 0usize;
        while written < n as usize {
            let w = unsafe {
                libc::pwrite(
                    fd_out,
                    buf[written..n as usize].as_ptr() as *const libc::c_void,
                    n as usize - written,
                    (*off_out + written as i64) as libc::off_t,
                )
            };
            if w < 0 {
                let e = last_errno();
                if e == libc::EINTR {
                    continue;
                }
                return Err(e);
            }
            if w == 0 {
                return Err(libc::EIO);
            }
            written += w as usize;
        }
        *off_in += n as i64;
        *off_out += n as i64;
        total += n as usize;
    }
    Ok(total)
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
        let _ = libc::ioctl(
            fuse_fd,
            crate::abi::FUSE_DEV_IOC_BACKING_CLOSE as _,
            &mut id,
        );
    }
}

#[cfg(not(target_os = "linux"))]
pub fn fuse_backing_close(_fuse_fd: RawFd, _backing_id: i32) {}

/// Send `FUSE_NOTIFY_INVAL_INODE` to kernel so cached pages & attrs drop immediately after cold tiering.
#[cfg(target_os = "linux")]
pub fn fuse_notify_inval_inode(fuse_fd: RawFd, nodeid: u64, off: i64, len: i64) {
    if fuse_fd <= 0 || nodeid == 0 {
        return;
    }
    #[repr(C)]
    struct InvalMsg {
        hdr: crate::abi::FuseOutHeader,
        body: crate::abi::FuseNotifyInvalInodeOut,
    }
    let msg = InvalMsg {
        hdr: crate::abi::FuseOutHeader {
            len: std::mem::size_of::<InvalMsg>() as u32,
            error: crate::abi::FUSE_NOTIFY_INVAL_INODE,
            unique: 0,
        },
        body: crate::abi::FuseNotifyInvalInodeOut {
            ino: nodeid,
            off,
            len,
        },
    };
    unsafe {
        let _ = libc::write(
            fuse_fd,
            (&msg as *const InvalMsg) as *const libc::c_void,
            std::mem::size_of::<InvalMsg>(),
        );
    }
}

#[cfg(not(target_os = "linux"))]
pub fn fuse_notify_inval_inode(_fuse_fd: RawFd, _nodeid: u64, _off: i64, _len: i64) {}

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
    use std::os::unix::ffi::OsStrExt;
    let src = CString::new(fsname)?;
    let tgt = CString::new(mountpoint.as_os_str().as_bytes())?;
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
    use std::os::unix::ffi::OsStrExt;
    std::fs::create_dir_all(dst)?;
    let s = CString::new(src.as_os_str().as_bytes())?;
    let d = CString::new(dst.as_os_str().as_bytes())?;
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
        // Preserve MS_NOSUID | MS_NODEV on MS_BIND | MS_REMOUNT so read-only mounts never weaken security!
        let mut sv: libc::statvfs = unsafe { std::mem::zeroed() };
        let mut remount_flags =
            libc::MS_BIND | libc::MS_REMOUNT | libc::MS_RDONLY | libc::MS_NOSUID | libc::MS_NODEV;
        if unsafe { libc::statvfs(d.as_ptr(), &mut sv) } == 0 && (sv.f_flag & libc::ST_NOEXEC) != 0
        {
            remount_flags |= libc::MS_NOEXEC;
        }
        let ret2 = unsafe {
            libc::mount(
                std::ptr::null(),
                d.as_ptr(),
                std::ptr::null(),
                remount_flags,
                std::ptr::null(),
            )
        };
        if ret2 != 0 {
            let err = io::Error::last_os_error();
            // Security rollback: never leave a writable bind mount behind when readonly was requested
            let _ = umount_lazy(dst);
            return Err(err);
        }
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
pub fn bind_mount(_src: &Path, _dst: &Path, _readonly: bool) -> io::Result<()> {
    Err(io::Error::from_raw_os_error(libc::ENOSYS))
}

/// Bind-mount directly from an already-opened, symlink-free directory fd (`/proc/self/fd/<fd>`).
#[cfg(target_os = "linux")]
pub fn bind_mount_fd(src_fd: RawFd, dst: &Path, readonly: bool) -> io::Result<()> {
    let mut pbuf = [0u8; 32];
    let ptr = fmt_proc_fd(src_fd, &mut pbuf);
    let cstr = unsafe { CStr::from_ptr(ptr) };
    let src_path = Path::new(
        cstr.to_str()
            .map_err(|_| io::Error::from_raw_os_error(libc::EINVAL))?,
    );
    bind_mount(src_path, dst, readonly)
}

#[cfg(not(target_os = "linux"))]
pub fn bind_mount_fd(_src_fd: RawFd, _dst: &Path, _readonly: bool) -> io::Result<()> {
    Err(io::Error::from_raw_os_error(libc::ENOSYS))
}

#[cfg(target_os = "linux")]
pub fn umount_lazy(target: &Path) -> io::Result<()> {
    use std::os::unix::ffi::OsStrExt;
    let t = CString::new(target.as_os_str().as_bytes())?;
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

/// Query real available bytes on backing filesystem via `statvfs`.
pub fn statvfs_available_bytes(path: &Path) -> io::Result<i64> {
    use std::os::unix::ffi::OsStrExt;
    let cpath = CString::new(path.as_os_str().as_bytes())?;
    let mut sv: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statvfs(cpath.as_ptr(), &mut sv) } != 0 {
        return Err(io::Error::last_os_error());
    }
    let frsize = if sv.f_frsize > 0 {
        sv.f_frsize as u128
    } else {
        sv.f_bsize as u128
    };
    let avail = (sv.f_bavail as u128).saturating_mul(frsize);
    Ok(avail.min(i64::MAX as u128) as i64)
}

#[cfg(target_os = "linux")]
pub fn tune_bdi_params(mountpoint: &Path, readahead_kb: u64, max_ratio: u32) {
    use std::os::unix::ffi::OsStrExt;
    const FUSE_SUPER_MAGIC: i64 = 0x6573_5546;
    let Ok(p) = CString::new(mountpoint.as_os_str().as_bytes()) else {
        return;
    };
    let mut sfs: libc::statfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statfs(p.as_ptr(), &mut sfs) } != 0
        || (sfs.f_type as i64) != FUSE_SUPER_MAGIC
    {
        return;
    }
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    if unsafe { libc::stat(p.as_ptr(), &mut st) } != 0 {
        return;
    }
    let major = libc::major(st.st_dev);
    let minor = libc::minor(st.st_dev);
    if major != 0 {
        return;
    }
    let bdi_dir = format!("/sys/class/bdi/{}:{}", major, minor);
    let _ = std::fs::write(
        format!("{}/read_ahead_kb", bdi_dir),
        format!("{}\n", readahead_kb),
    );
    let _ = std::fs::write(
        format!("{}/max_ratio", bdi_dir),
        format!("{}\n", max_ratio.clamp(1, 100)),
    );
}

#[cfg(not(target_os = "linux"))]
pub fn tune_bdi_params(_mountpoint: &Path, _readahead_kb: u64, _max_ratio: u32) {}

pub fn tune_bdi_readahead(mountpoint: &Path, kb: u64) {
    tune_bdi_params(mountpoint, kb, 95);
}

pub fn set_fd_nonblock(fd: RawFd, nonblock: bool) {
    if fd < 0 {
        return;
    }
    unsafe {
        let flags = libc::fcntl(fd, libc::F_GETFL);
        if flags >= 0 {
            let next = if nonblock {
                flags | libc::O_NONBLOCK
            } else {
                flags & !libc::O_NONBLOCK
            };
            if next != flags {
                let _ = libc::fcntl(fd, libc::F_SETFL, next);
            }
        }
    }
}

#[cfg(target_os = "linux")]
pub fn advise_sequential_fd(fd: RawFd) {
    if fd >= 0 {
        unsafe {
            let _ = libc::posix_fadvise(fd, 0, 0, libc::POSIX_FADV_SEQUENTIAL);
        }
    }
}

#[cfg(not(target_os = "linux"))]
pub fn advise_sequential_fd(_fd: RawFd) {}

extern "C" fn noop_sigusr1_handler(_sig: libc::c_int) {}

/// Install a process-wide no-op `SIGUSR1` handler WITHOUT `SA_RESTART` so `pthread_kill(tid, SIGUSR1)`
/// cleanly interrupts blocking `read(/dev/fuse)` with `EINTR` during `drain_for_handoff`.
pub fn install_fuse_wake_signal_handler() {
    static INIT: std::sync::Once = std::sync::Once::new();
    INIT.call_once(|| unsafe {
        let mut sa: libc::sigaction = std::mem::zeroed();
        sa.sa_sigaction = noop_sigusr1_handler as *const () as usize;
        libc::sigemptyset(&mut sa.sa_mask);
        sa.sa_flags = 0; // Explicitly 0 (NO SA_RESTART) so blocking read() wakes with EINTR!
        let _ = libc::sigaction(libc::SIGUSR1, &sa, std::ptr::null_mut());
    });
}

#[inline]
pub fn current_pthread_id() -> usize {
    (unsafe { libc::pthread_self() }) as usize
}

#[inline]
pub fn wake_pthread_sigusr1(tid: usize) {
    if tid != 0 {
        unsafe {
            let _ = libc::pthread_kill(tid as libc::pthread_t, libc::SIGUSR1);
        }
    }
}

#[cfg(target_os = "linux")]
pub fn pwritev_at(fd: RawFd, iovs: &[libc::iovec], offset: i64) -> Result<usize, i32> {
    if iovs.is_empty() {
        return Ok(0);
    }
    loop {
        let ret = unsafe {
            libc::pwritev(
                fd,
                iovs.as_ptr(),
                iovs.len() as libc::c_int,
                offset as libc::off_t,
            )
        };
        if ret >= 0 {
            return Ok(ret as usize);
        }
        let err = last_errno();
        if err == libc::EINTR {
            continue;
        }
        return Err(err);
    }
}

#[cfg(not(target_os = "linux"))]
pub fn pwritev_at(fd: RawFd, iovs: &[libc::iovec], offset: i64) -> Result<usize, i32> {
    let mut cur_off = offset;
    let mut total = 0usize;
    for iov in iovs {
        if iov.iov_len == 0 {
            continue;
        }
        let mut done = 0usize;
        while done < iov.iov_len {
            let ptr = unsafe { (iov.iov_base as *const u8).add(done) };
            let n = unsafe {
                libc::pwrite(
                    fd,
                    ptr as *const libc::c_void,
                    iov.iov_len - done,
                    cur_off as libc::off_t,
                )
            };
            if n < 0 {
                let err = last_errno();
                if err == libc::EINTR {
                    continue;
                }
                return if total > 0 { Ok(total) } else { Err(err) };
            }
            if n == 0 {
                return Ok(total);
            }
            done += n as usize;
            cur_off += n as i64;
            total += n as usize;
        }
    }
    Ok(total)
}

/// Query peer UID on a Unix domain socket (`SO_PEERCRED` on Linux, `getpeereid` on macOS).
#[cfg(target_os = "linux")]
pub fn peer_cred_uid(sock: RawFd) -> io::Result<u32> {
    let mut cred: libc::ucred = unsafe { std::mem::zeroed() };
    let mut len = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
    let ret = unsafe {
        libc::getsockopt(
            sock,
            libc::SOL_SOCKET,
            libc::SO_PEERCRED,
            (&mut cred as *mut libc::ucred) as *mut libc::c_void,
            &mut len,
        )
    };
    if ret == 0 {
        Ok(cred.uid)
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(not(target_os = "linux"))]
pub fn peer_cred_uid(sock: RawFd) -> io::Result<u32> {
    let mut uid: libc::uid_t = u32::MAX;
    let mut gid: libc::gid_t = u32::MAX;
    let ret = unsafe { libc::getpeereid(sock, &mut uid, &mut gid) };
    if ret == 0 {
        Ok(uid)
    } else {
        Err(io::Error::last_os_error())
    }
}

/// Maximum FDs transferred per `sendmsg(SCM_RIGHTS)` batch (safely under Linux `SCM_MAX_FD` = 253).
pub const HANDOFF_FD_BATCH_SIZE: usize = 200;

/// Send data + file descriptors over a Unix domain socket via SCM_RIGHTS (for zero-downtime hot upgrade).
#[cfg(unix)]
pub fn send_fds(sock: RawFd, payload: &[u8], fds: &[RawFd]) -> io::Result<()> {
    let iov = libc::iovec {
        iov_base: payload.as_ptr() as *mut libc::c_void,
        iov_len: payload.len(),
    };
    let cmsg_space = unsafe { libc::CMSG_SPACE((std::mem::size_of_val(fds)) as u32) as usize };
    // 8-byte aligned control buffer (avoids unaligned libc::cmsghdr UB!)
    let mut cbuf = vec![0u64; cmsg_space.div_ceil(std::mem::size_of::<u64>())];
    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &iov as *const libc::iovec as *mut libc::iovec;
    msg.msg_iovlen = 1 as _;
    if !fds.is_empty() {
        msg.msg_control = cbuf.as_mut_ptr() as *mut libc::c_void;
        msg.msg_controllen = cmsg_space as _;
        unsafe {
            let cmsg = libc::CMSG_FIRSTHDR(&msg);
            if cmsg.is_null() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "CMSG_FIRSTHDR returned null",
                ));
            }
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
    #[cfg(target_os = "linux")]
    let send_flags = libc::MSG_NOSIGNAL;
    #[cfg(not(target_os = "linux"))]
    let send_flags = 0;

    let n = loop {
        let r = unsafe { libc::sendmsg(sock, &msg, send_flags) };
        if r < 0 && last_errno() == libc::EINTR {
            continue;
        }
        break r;
    };
    if n < 0 {
        Err(io::Error::last_os_error())
    } else if (n as usize) != payload.len() {
        Err(io::Error::new(
            io::ErrorKind::WriteZero,
            "short sendmsg while transferring SCM_RIGHTS",
        ))
    } else {
        Ok(())
    }
}

#[cfg(not(unix))]
pub fn send_fds(_sock: RawFd, _payload: &[u8], _fds: &[RawFd]) -> io::Result<()> {
    Err(io::Error::from_raw_os_error(libc::ENOSYS))
}

#[cfg(unix)]
pub fn recv_fds(sock: RawFd, max_fds: usize) -> io::Result<(Vec<u8>, Vec<RawFd>)> {
    let mut data = vec![0u8; 65536];
    let mut iov = libc::iovec {
        iov_base: data.as_mut_ptr() as *mut libc::c_void,
        iov_len: data.len(),
    };
    let cmsg_space =
        unsafe { libc::CMSG_SPACE((max_fds * std::mem::size_of::<RawFd>()) as u32) as usize };
    // 8-byte aligned control buffer (avoids unaligned libc::cmsghdr UB!)
    let mut cbuf = vec![0u64; cmsg_space.div_ceil(std::mem::size_of::<u64>())];
    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &mut iov;
    msg.msg_iovlen = 1 as _;
    msg.msg_control = cbuf.as_mut_ptr() as *mut libc::c_void;
    msg.msg_controllen = cmsg_space as _;

    #[cfg(target_os = "linux")]
    let recv_flags = libc::MSG_CMSG_CLOEXEC;
    #[cfg(not(target_os = "linux"))]
    let recv_flags = 0;

    let n = loop {
        let r = unsafe { libc::recvmsg(sock, &mut msg, recv_flags) };
        if r < 0 && last_errno() == libc::EINTR {
            continue;
        }
        break r;
    };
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
                    let fd = std::ptr::read_unaligned(ptr.add(i));
                    #[cfg(not(target_os = "linux"))]
                    {
                        let _ = libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC);
                    }
                    fds.push(fd);
                }
            }
            cmsg = libc::CMSG_NXTHDR(&msg, cmsg);
        }
    }
    if (msg.msg_flags & (libc::MSG_TRUNC | libc::MSG_CTRUNC)) != 0 {
        for fd in fds {
            unsafe { libc::close(fd) };
        }
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "recvmsg truncated handoff payload or SCM_RIGHTS descriptors",
        ));
    }
    Ok((data, fds))
}

#[cfg(not(unix))]
pub fn recv_fds(_sock: RawFd, _max_fds: usize) -> io::Result<(Vec<u8>, Vec<RawFd>)> {
    Err(io::Error::from_raw_os_error(libc::ENOSYS))
}

#[cfg(unix)]
fn write_exact_fd(sock: RawFd, buf: &[u8]) -> io::Result<()> {
    let mut off = 0;
    while off < buf.len() {
        #[cfg(target_os = "linux")]
        let n = unsafe {
            libc::send(
                sock,
                buf[off..].as_ptr() as *const libc::c_void,
                buf.len() - off,
                libc::MSG_NOSIGNAL,
            )
        };
        #[cfg(not(target_os = "linux"))]
        let n = unsafe {
            libc::write(
                sock,
                buf[off..].as_ptr() as *const libc::c_void,
                buf.len() - off,
            )
        };
        if n < 0 {
            let e = last_errno();
            if e == libc::EINTR {
                continue;
            }
            return Err(io::Error::from_raw_os_error(e));
        }
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "EOF writing handoff ack",
            ));
        }
        off += n as usize;
    }
    Ok(())
}

#[cfg(unix)]
fn read_exact_fd(sock: RawFd, buf: &mut [u8]) -> io::Result<()> {
    let mut off = 0;
    while off < buf.len() {
        let n = unsafe {
            libc::read(
                sock,
                buf[off..].as_mut_ptr() as *mut libc::c_void,
                buf.len() - off,
            )
        };
        if n < 0 {
            let e = last_errno();
            if e == libc::EINTR {
                continue;
            }
            return Err(io::Error::from_raw_os_error(e));
        }
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "EOF reading handoff ack",
            ));
        }
        off += n as usize;
    }
    Ok(())
}

/// Framed multi-batch V2 handoff sender: transfers arbitrarily large JSON metadata via memfd
/// followed by arbitrarily many FDs in `HANDOFF_FD_BATCH_SIZE` SCM_RIGHTS chunks with per-batch ACKs.
#[cfg(unix)]
pub fn send_handoff_v2(sock: RawFd, payload_json: &[u8], fds: &[RawFd]) -> io::Result<()> {
    use std::os::unix::io::AsRawFd;
    let mfd = memfd_write("arcio_handoff", payload_json)?;
    send_fds(sock, b"MEMFD_V2", &[mfd.as_raw_fd()])?;
    let mut ack = [0u8; 2];
    read_exact_fd(sock, &mut ack)?;
    if &ack != b"OK" {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "unexpected handoff metadata ack",
        ));
    }
    for chunk in fds.chunks(HANDOFF_FD_BATCH_SIZE) {
        send_fds(sock, b"FDS", chunk)?;
        read_exact_fd(sock, &mut ack)?;
        if &ack != b"OK" {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "unexpected handoff fd batch ack",
            ));
        }
    }
    Ok(())
}

/// Receive remaining V2 FD batches after receiving `MEMFD_V2` header frame.
#[cfg(unix)]
pub fn recv_handoff_fd_batches(sock: RawFd, total_fds: usize) -> io::Result<Vec<OwnedFd>> {
    write_exact_fd(sock, b"OK")?;
    let mut all_fds = Vec::with_capacity(total_fds);
    while all_fds.len() < total_fds {
        let want = (total_fds - all_fds.len()).min(HANDOFF_FD_BATCH_SIZE);
        let (tag, raw_fds) = recv_fds(sock, want.max(1) + 4)?;
        let owned_batch: Vec<OwnedFd> = raw_fds
            .into_iter()
            .map(|fd| unsafe { OwnedFd::from_raw_fd(fd) })
            .collect();
        if tag != b"FDS" || owned_batch.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid or empty SCM_RIGHTS fd batch frame",
            ));
        }
        all_fds.extend(owned_batch);
        if all_fds.len() > total_fds {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "received more FDs than declared in handoff payload",
            ));
        }
        write_exact_fd(sock, b"OK")?;
    }
    Ok(all_fds)
}

#[cfg(target_os = "linux")]
pub fn memfd_write(name: &str, data: &[u8]) -> io::Result<OwnedFd> {
    const MFD_CLOEXEC: u32 = 0x0001;
    let cname = CString::new(name)?;
    let fd = unsafe { libc::syscall(libc::SYS_memfd_create, cname.as_ptr(), MFD_CLOEXEC) } as RawFd;
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    let owned = unsafe { OwnedFd::from_raw_fd(fd) };
    write_all_and_rewind(&owned, data)?;
    Ok(owned)
}

#[cfg(all(unix, not(target_os = "linux")))]
pub fn memfd_write(name: &str, data: &[u8]) -> io::Result<OwnedFd> {
    use std::os::unix::ffi::OsStrExt;
    let tmp = std::env::temp_dir().join(format!(
        "{}_{}_{}",
        name,
        std::process::id(),
        uuid::Uuid::new_v4().simple()
    ));
    let cpath = CString::new(tmp.as_os_str().as_bytes())?;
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
    unsafe { libc::unlink(cpath.as_ptr()) };
    let owned = unsafe { OwnedFd::from_raw_fd(fd) };
    write_all_and_rewind(&owned, data)?;
    Ok(owned)
}

#[cfg(unix)]
fn write_all_and_rewind(owned: &OwnedFd, data: &[u8]) -> io::Result<()> {
    use std::os::unix::io::AsRawFd;
    let fd = owned.as_raw_fd();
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
            let e = last_errno();
            if e == libc::EINTR {
                continue;
            }
            return Err(io::Error::from_raw_os_error(e));
        }
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "zero-byte write to memfd",
            ));
        }
        off += n as usize;
    }
    unsafe { libc::lseek(fd, 0, libc::SEEK_SET) };
    Ok(())
}

#[cfg(not(unix))]
pub fn memfd_write(_name: &str, _data: &[u8]) -> io::Result<OwnedFd> {
    Err(io::Error::from_raw_os_error(libc::ENOSYS))
}

/// Outcome of attempting a zero-copy `splice(backing_fd -> pipe -> /dev/fuse)` FUSE read reply.
pub enum SpliceReadOutcome {
    /// Successfully spliced `n` payload bytes directly to `/dev/fuse` (reply already sent).
    Sent(usize),
    /// Backing file returned 0 bytes at requested offset (caller may check cold stub or send empty reply).
    Eof,
    /// Splice is unsupported or pipe could not be sized; caller should fall back to `pread` + `write`.
    Unsupported,
    /// Backing file I/O error before any bytes were sent to `/dev/fuse`.
    Error(i32),
}

#[cfg(target_os = "linux")]
pub struct SplicePipes {
    data_rd: OwnedFd,
    data_wr: OwnedFd,
    out_rd: OwnedFd,
    out_wr: OwnedFd,
    max_payload: usize,
    broken: bool,
}

#[cfg(target_os = "linux")]
impl SplicePipes {
    fn make_sized_pipe(target_bytes: usize) -> Option<(OwnedFd, OwnedFd, usize)> {
        let mut fds = [-1i32; 2];
        if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) } != 0 {
            return None;
        }
        let rd = unsafe { OwnedFd::from_raw_fd(fds[0]) };
        let wr = unsafe { OwnedFd::from_raw_fd(fds[1]) };
        let _ = unsafe { libc::fcntl(fds[1], libc::F_SETPIPE_SZ, target_bytes as libc::c_int) };
        let actual = unsafe { libc::fcntl(fds[1], libc::F_GETPIPE_SZ) };
        if actual < 256 * 1024 {
            return None;
        }
        Some((rd, wr, actual as usize))
    }

    pub fn new() -> Option<Self> {
        let target = 1024 * 1024 + 65536;
        let (data_rd, data_wr, cap1) = Self::make_sized_pipe(target)?;
        let (out_rd, out_wr, cap2) = Self::make_sized_pipe(target)?;
        // Reserve 16 KiB headroom for the 16-byte FuseOutHeader + page rounding so splice never blocks
        let max_payload = cap1.min(cap2).saturating_sub(16 * 1024);
        if max_payload < 128 * 1024 {
            return None;
        }
        Some(Self {
            data_rd,
            data_wr,
            out_rd,
            out_wr,
            max_payload,
            broken: false,
        })
    }

    fn reset(&mut self) {
        if let Some(fresh) = Self::new() {
            *self = fresh;
        } else {
            // Never reuse pipes that may hold unread bytes from an aborted splice!
            self.broken = true;
            self.max_payload = 0;
        }
    }

    pub fn try_splice_read_reply(
        &mut self,
        fuse_fd: RawFd,
        backing_fd: RawFd,
        offset: u64,
        want_len: usize,
        unique: u64,
    ) -> SpliceReadOutcome {
        use std::os::unix::io::AsRawFd;
        if self.broken || want_len == 0 || want_len > self.max_payload {
            return SpliceReadOutcome::Unsupported;
        }

        // Step 1: non-blocking splice backing_fd -> data_pipe (SPLICE_F_NONBLOCK prevents single-thread pipe self-deadlock)
        let mut file_off = offset as libc::loff_t;
        let mut total = 0usize;
        while total < want_len {
            let n = unsafe {
                libc::splice(
                    backing_fd,
                    &mut file_off,
                    self.data_wr.as_raw_fd(),
                    std::ptr::null_mut(),
                    want_len - total,
                    libc::SPLICE_F_MOVE | libc::SPLICE_F_NONBLOCK,
                )
            };
            if n < 0 {
                let err = last_errno();
                if err == libc::EINTR {
                    continue;
                }
                if err == libc::EAGAIN || err == libc::EWOULDBLOCK {
                    if total > 0 {
                        self.reset();
                    }
                    return SpliceReadOutcome::Unsupported;
                }
                if total == 0 {
                    if err == libc::EINVAL || err == libc::ENOSYS || err == libc::EOPNOTSUPP {
                        return SpliceReadOutcome::Unsupported;
                    }
                    return SpliceReadOutcome::Error(err);
                }
                self.reset();
                return SpliceReadOutcome::Unsupported;
            }
            if n == 0 {
                break;
            }
            total += n as usize;
        }

        if total == 0 {
            return SpliceReadOutcome::Eof;
        }

        // Step 2: write 16-byte FuseOutHeader into out_pipe, then zero-copy non-blocking move data_pipe -> out_pipe
        let hdr = crate::abi::FuseOutHeader {
            len: (std::mem::size_of::<crate::abi::FuseOutHeader>() + total) as u32,
            error: 0,
            unique,
        };
        let hdr_bytes = crate::abi::as_bytes(&hdr);
        let mut h_off = 0usize;
        while h_off < hdr_bytes.len() {
            let w = unsafe {
                libc::write(
                    self.out_wr.as_raw_fd(),
                    hdr_bytes[h_off..].as_ptr() as *const libc::c_void,
                    hdr_bytes.len() - h_off,
                )
            };
            if w < 0 {
                if last_errno() == libc::EINTR {
                    continue;
                }
                self.reset();
                return SpliceReadOutcome::Unsupported;
            }
            h_off += w as usize;
        }

        let mut moved = 0usize;
        while moved < total {
            let m = unsafe {
                libc::splice(
                    self.data_rd.as_raw_fd(),
                    std::ptr::null_mut(),
                    self.out_wr.as_raw_fd(),
                    std::ptr::null_mut(),
                    total - moved,
                    libc::SPLICE_F_MOVE | libc::SPLICE_F_NONBLOCK,
                )
            };
            if m < 0 {
                if last_errno() == libc::EINTR {
                    continue;
                }
                self.reset();
                return SpliceReadOutcome::Unsupported;
            }
            if m == 0 {
                self.reset();
                return SpliceReadOutcome::Unsupported;
            }
            moved += m as usize;
        }

        // Step 3: atomic single splice(out_pipe -> /dev/fuse) via kernel fuse_dev_splice_write
        let total_frame = hdr_bytes.len() + total;
        loop {
            let s = unsafe {
                libc::splice(
                    self.out_rd.as_raw_fd(),
                    std::ptr::null_mut(),
                    fuse_fd,
                    std::ptr::null_mut(),
                    total_frame,
                    libc::SPLICE_F_MOVE,
                )
            };
            if s < 0 {
                let err = last_errno();
                if err == libc::EINTR {
                    continue;
                }
                self.reset();
                if err == libc::ENOENT {
                    // Kernel request was interrupted while reading; reply already abandoned
                    return SpliceReadOutcome::Sent(total);
                }
                return SpliceReadOutcome::Unsupported;
            }
            if (s as usize) != total_frame {
                self.reset();
            }
            return SpliceReadOutcome::Sent(total);
        }
    }
}

#[cfg(not(target_os = "linux"))]
pub struct SplicePipes;

#[cfg(not(target_os = "linux"))]
impl SplicePipes {
    pub fn new() -> Option<Self> {
        None
    }

    pub fn try_splice_read_reply(
        &mut self,
        _fuse_fd: RawFd,
        _backing_fd: RawFd,
        _offset: u64,
        _want_len: usize,
        _unique: u64,
    ) -> SpliceReadOutcome {
        SpliceReadOutcome::Unsupported
    }
}

/// Create a Linux `eventfd` (`EFD_CLOEXEC`), used by USRBIO SQ/CQ notifications.
#[cfg(target_os = "linux")]
pub fn eventfd_create() -> io::Result<OwnedFd> {
    let fd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC) };
    if fd < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(unsafe { OwnedFd::from_raw_fd(fd) })
    }
}

/// Create a sized, shrink-sealed anonymous `memfd` (`MFD_CLOEXEC | MFD_ALLOW_SEALING`) truncated
/// to `size` bytes and sealed with `F_SEAL_SHRINK | F_SEAL_GROW | F_SEAL_SEAL` so the server can
/// `mmap` it safely without any possibility of client-triggered `SIGBUS`.
#[cfg(target_os = "linux")]
pub fn memfd_create_sized(name: &str, size: usize) -> io::Result<OwnedFd> {
    const MFD_CLOEXEC: u32 = 0x0001;
    const MFD_ALLOW_SEALING: u32 = 0x0002;
    const F_ADD_SEALS: libc::c_int = 1033;
    const F_SEAL_SEAL: libc::c_int = 0x0001;
    const F_SEAL_SHRINK: libc::c_int = 0x0002;
    const F_SEAL_GROW: libc::c_int = 0x0004;

    let cname = CString::new(name)?;
    let fd = unsafe {
        libc::syscall(
            libc::SYS_memfd_create,
            cname.as_ptr(),
            MFD_CLOEXEC | MFD_ALLOW_SEALING,
        )
    } as RawFd;
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    let owned = unsafe { OwnedFd::from_raw_fd(fd) };
    if unsafe { libc::ftruncate(fd, size as libc::off_t) } != 0 {
        return Err(io::Error::last_os_error());
    }
    if unsafe { libc::fcntl(fd, F_ADD_SEALS, F_SEAL_SHRINK | F_SEAL_GROW | F_SEAL_SEAL) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(owned)
}

/// Verify on Linux that a client-supplied shared-memory fd is a `memfd` sealed against shrinking
/// (`F_SEAL_SHRINK`), preventing unprivileged clients from crashing `arcio-node` with `SIGBUS`.
#[cfg(target_os = "linux")]
pub fn verify_memfd_sealed_no_shrink(fd: RawFd) -> bool {
    const F_GET_SEALS: libc::c_int = 1034;
    const F_SEAL_SHRINK: libc::c_int = 0x0002;
    let seals = unsafe { libc::fcntl(fd, F_GET_SEALS) };
    seals >= 0 && (seals & F_SEAL_SHRINK) != 0
}

#[cfg(not(target_os = "linux"))]
pub fn verify_memfd_sealed_no_shrink(_fd: RawFd) -> bool {
    true
}
