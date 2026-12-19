//! Lightweight, zero-dependency Linux `io_uring` batch I/O engine (`IORING_OP_WRITEV`, `IORING_OP_READ`,
//! `IORING_OP_WRITE`) inspired by DeepSeek 3FS `PioV` / `AioReadWorker`.
//!
//! Automatically falls back cleanly (`Err(ENOSYS)`) on non-Linux hosts or when blocked by seccomp.

use std::os::unix::io::RawFd;

/// Descriptor for a single read or write operation in a batched `UringRing::submit_rw_batch` call.
#[derive(Clone, Copy)]
pub struct UringRwOp {
    pub fd: RawFd,
    pub offset: u64,
    pub ptr: *mut u8,
    pub len: u32,
    pub is_write: bool,
}

#[cfg(target_os = "linux")]
mod linux_impl {
    use std::os::unix::io::RawFd;
    use std::sync::atomic::{AtomicU32, Ordering};

    const IORING_OFF_SQ_RING: libc::off_t = 0;
    const IORING_OFF_CQ_RING: libc::off_t = 0x8000000;
    const IORING_OFF_SQES: libc::off_t = 0x10000000;

    const IORING_FEAT_SINGLE_MMAP: u32 = 1 << 0;
    const IORING_ENTER_GETEVENTS: u32 = 1 << 0;

    pub const IORING_OP_WRITEV: u8 = 2;
    pub const IORING_OP_READ: u8 = 22;
    pub const IORING_OP_WRITE: u8 = 23;

    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    pub(super) struct IoSqringOffsets {
        pub head: u32,
        pub tail: u32,
        pub ring_mask: u32,
        pub ring_entries: u32,
        pub flags: u32,
        pub dropped: u32,
        pub array: u32,
        pub resv1: u32,
        pub resv2: u64,
    }

    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    pub(super) struct IoCqringOffsets {
        pub head: u32,
        pub tail: u32,
        pub ring_mask: u32,
        pub ring_entries: u32,
        pub overflow: u32,
        pub cqes: u32,
        pub flags: u32,
        pub resv1: u32,
        pub resv2: u64,
    }

    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    pub(super) struct IoUringParams {
        pub sq_entries: u32,
        pub cq_entries: u32,
        pub flags: u32,
        pub sq_thread_cpu: u32,
        pub sq_thread_idle: u32,
        pub features: u32,
        pub wq_fd: u32,
        pub resv: [u32; 3],
        pub sq_off: IoSqringOffsets,
        pub cq_off: IoCqringOffsets,
    }

    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    pub(super) struct IoUringSqe {
        pub opcode: u8,
        pub flags: u8,
        pub ioprio: u16,
        pub fd: i32,
        pub off: u64,
        pub addr: u64,
        pub len: u32,
        pub op_flags: u32,
        pub user_data: u64,
        pub buf_index: u16,
        pub personality: u16,
        pub splice_fd_in: i32,
        pub pad2: [u64; 2],
    }

    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    pub(super) struct IoUringCqe {
        pub user_data: u64,
        pub res: i32,
        pub flags: u32,
    }

    #[inline]
    fn last_errno() -> i32 {
        std::io::Error::last_os_error()
            .raw_os_error()
            .unwrap_or(libc::EIO)
    }

    pub struct UringRing {
        ring_fd: RawFd,
        sq_ptr: *mut u8,
        sq_map_len: usize,
        cq_ptr: *mut u8,
        cq_map_len: usize,
        single_mmap: bool,
        sqes_ptr: *mut IoUringSqe,
        sqes_map_len: usize,
        sq_head_off: usize,
        sq_tail_off: usize,
        sq_mask: u32,
        sq_entries: u32,
        sq_array_off: usize,
        cq_head_off: usize,
        cq_tail_off: usize,
        cq_mask: u32,
        cqes_off: usize,
        poisoned: bool,
    }

    unsafe impl Send for UringRing {}

    impl UringRing {
        pub fn new(entries: u32) -> Result<Self, i32> {
            let entries = entries.clamp(8, 256).next_power_of_two();
            let mut params = IoUringParams::default();
            let fd = unsafe {
                libc::syscall(
                    libc::SYS_io_uring_setup,
                    entries as libc::c_uint,
                    &mut params as *mut IoUringParams,
                )
            };
            if fd < 0 {
                return Err(last_errno());
            }
            let ring_fd = fd as RawFd;
            let sq_ring_sz =
                params.sq_off.array as usize + (params.sq_entries as usize) * std::mem::size_of::<u32>();
            let cq_ring_sz = params.cq_off.cqes as usize
                + (params.cq_entries as usize) * std::mem::size_of::<IoUringCqe>();
            let single_mmap = (params.features & IORING_FEAT_SINGLE_MMAP) != 0;
            let sq_map_len = if single_mmap {
                sq_ring_sz.max(cq_ring_sz)
            } else {
                sq_ring_sz
            };

            let sq_ptr = unsafe {
                libc::mmap(
                    std::ptr::null_mut(),
                    sq_map_len,
                    libc::PROT_READ | libc::PROT_WRITE,
                    libc::MAP_SHARED | libc::MAP_POPULATE,
                    ring_fd,
                    IORING_OFF_SQ_RING,
                )
            };
            if sq_ptr == libc::MAP_FAILED {
                let e = last_errno();
                unsafe { libc::close(ring_fd) };
                return Err(e);
            }

            let (cq_ptr, cq_map_len) = if single_mmap {
                (sq_ptr, sq_map_len)
            } else {
                let p = unsafe {
                    libc::mmap(
                        std::ptr::null_mut(),
                        cq_ring_sz,
                        libc::PROT_READ | libc::PROT_WRITE,
                        libc::MAP_SHARED | libc::MAP_POPULATE,
                        ring_fd,
                        IORING_OFF_CQ_RING,
                    )
                };
                if p == libc::MAP_FAILED {
                    let e = last_errno();
                    unsafe {
                        libc::munmap(sq_ptr, sq_map_len);
                        libc::close(ring_fd);
                    }
                    return Err(e);
                }
                (p, cq_ring_sz)
            };

            let sqes_map_len = (params.sq_entries as usize) * std::mem::size_of::<IoUringSqe>();
            let sqes_ptr = unsafe {
                libc::mmap(
                    std::ptr::null_mut(),
                    sqes_map_len,
                    libc::PROT_READ | libc::PROT_WRITE,
                    libc::MAP_SHARED | libc::MAP_POPULATE,
                    ring_fd,
                    IORING_OFF_SQES,
                )
            };
            if sqes_ptr == libc::MAP_FAILED {
                let e = last_errno();
                unsafe {
                    if !single_mmap {
                        libc::munmap(cq_ptr, cq_map_len);
                    }
                    libc::munmap(sq_ptr, sq_map_len);
                    libc::close(ring_fd);
                }
                return Err(e);
            }

            let sq_mask = unsafe { *(sq_ptr.cast::<u8>().add(params.sq_off.ring_mask as usize) as *const u32) };
            let cq_mask = unsafe { *(cq_ptr.cast::<u8>().add(params.cq_off.ring_mask as usize) as *const u32) };

            Ok(Self {
                ring_fd,
                sq_ptr: sq_ptr.cast::<u8>(),
                sq_map_len,
                cq_ptr: cq_ptr.cast::<u8>(),
                cq_map_len,
                single_mmap,
                sqes_ptr: sqes_ptr.cast::<IoUringSqe>(),
                sqes_map_len,
                sq_head_off: params.sq_off.head as usize,
                sq_tail_off: params.sq_off.tail as usize,
                sq_mask,
                sq_entries: params.sq_entries,
                sq_array_off: params.sq_off.array as usize,
                cq_head_off: params.cq_off.head as usize,
                cq_tail_off: params.cq_off.tail as usize,
                cq_mask,
                cqes_off: params.cq_off.cqes as usize,
                poisoned: false,
            })
        }

        #[inline]
        pub fn capacity(&self) -> usize {
            self.sq_entries as usize
        }

        #[inline]
        unsafe fn sq_head(&self) -> &AtomicU32 {
            &*(self.sq_ptr.add(self.sq_head_off) as *const AtomicU32)
        }

        #[inline]
        unsafe fn sq_tail(&self) -> &AtomicU32 {
            &*(self.sq_ptr.add(self.sq_tail_off) as *const AtomicU32)
        }

        #[inline]
        unsafe fn cq_head(&self) -> &AtomicU32 {
            &*(self.cq_ptr.add(self.cq_head_off) as *const AtomicU32)
        }

        #[inline]
        unsafe fn cq_tail(&self) -> &AtomicU32 {
            &*(self.cq_ptr.add(self.cq_tail_off) as *const AtomicU32)
        }

        #[inline]
        pub fn is_poisoned(&self) -> bool {
            self.poisoned
        }

        fn drain_ready_cqes(&self, results_out: &mut [i32], reaped: &mut u32) {
            unsafe {
                let head_atom = self.cq_head();
                let tail_atom = self.cq_tail();
                let mut head = head_atom.load(Ordering::Relaxed);
                let cq_tail = tail_atom.load(Ordering::Acquire);
                let cqes_base = self.cq_ptr.add(self.cqes_off) as *const IoUringCqe;
                while head != cq_tail {
                    let cqe = std::ptr::read(cqes_base.add((head & self.cq_mask) as usize));
                    let idx = cqe.user_data as usize;
                    if idx < results_out.len() {
                        results_out[idx] = cqe.res;
                    }
                    head = head.wrapping_add(1);
                    *reaped = reaped.saturating_add(1);
                }
                head_atom.store(head, Ordering::Release);
            }
        }

        fn submit_and_wait_all(
            &mut self,
            sqes: &[IoUringSqe],
            results_out: &mut [i32],
        ) -> Result<(), i32> {
            if self.poisoned {
                return Err(libc::EIO);
            }
            if sqes.len() > self.sq_entries as usize || sqes.len() != results_out.len() {
                return Err(libc::EINVAL);
            }
            if sqes.is_empty() {
                return Ok(());
            }
            let count = sqes.len() as u32;
            let final_tail = unsafe {
                let tail_atom = self.sq_tail();
                let head_atom = self.sq_head();
                let cur_tail = tail_atom.load(Ordering::Relaxed);
                let cur_head = head_atom.load(Ordering::Acquire);
                let free_sq = self.sq_entries.saturating_sub(cur_tail.wrapping_sub(cur_head));
                if free_sq < count {
                    self.poisoned = true;
                    return Err(libc::EBUSY);
                }
                let mut tail = cur_tail;
                let arr_base = self.sq_ptr.add(self.sq_array_off) as *mut u32;
                for sqe in sqes {
                    let slot = (tail & self.sq_mask) as usize;
                    std::ptr::write(self.sqes_ptr.add(slot), *sqe);
                    std::ptr::write(arr_base.add(slot), slot as u32);
                    tail = tail.wrapping_add(1);
                }
                tail_atom.store(tail, Ordering::Release);
                tail
            };

            let mut to_submit = count;
            let mut reaped = 0u32;
            while reaped < count {
                let min_complete = count - reaped;
                let ret = unsafe {
                    libc::syscall(
                        libc::SYS_io_uring_enter,
                        self.ring_fd,
                        to_submit,
                        min_complete,
                        IORING_ENTER_GETEVENTS,
                        std::ptr::null::<libc::sigset_t>(),
                        0usize,
                    )
                };
                if ret < 0 {
                    let e = last_errno();
                    if e == libc::EINTR {
                        // Recompute exact unconsumed SQEs from kernel `sq_head` (never blindly set to 0!)
                        let cur_sq_head = unsafe { self.sq_head().load(Ordering::Acquire) };
                        to_submit = final_tail.wrapping_sub(cur_sq_head).min(count);
                        self.drain_ready_cqes(results_out, &mut reaped);
                        continue;
                    }
                    // Fatal io_uring_enter error: MUST reap all SQEs already consumed by the kernel
                    // before returning so kernel async I/O never writes into freed caller buffers (UAF)!
                    let cur_sq_head = unsafe { self.sq_head().load(Ordering::Acquire) };
                    let unsubmitted = final_tail.wrapping_sub(cur_sq_head).min(count);
                    let submitted = count.saturating_sub(unsubmitted);
                    self.drain_ready_cqes(results_out, &mut reaped);
                    while reaped < submitted {
                        let wait_rem = submitted - reaped;
                        let r2 = unsafe {
                            libc::syscall(
                                libc::SYS_io_uring_enter,
                                self.ring_fd,
                                0u32,
                                wait_rem,
                                IORING_ENTER_GETEVENTS,
                                std::ptr::null::<libc::sigset_t>(),
                                0usize,
                            )
                        };
                        self.drain_ready_cqes(results_out, &mut reaped);
                        if r2 < 0 {
                            let e2 = last_errno();
                            if e2 == libc::EINTR {
                                continue;
                            }
                            break;
                        }
                    }
                    // Mark ring poisoned if any SQEs remain unsubmitted or unreaped so callers drop it
                    if unsubmitted > 0 || reaped < submitted {
                        self.poisoned = true;
                    }
                    return Err(e);
                }
                let cur_sq_head = unsafe { self.sq_head().load(Ordering::Acquire) };
                to_submit = final_tail.wrapping_sub(cur_sq_head).min(count);
                self.drain_ready_cqes(results_out, &mut reaped);
            }
            Ok(())
        }

        /// Submit a batch of `IORING_OP_WRITEV` operations on `fd` in a single `io_uring_enter` syscall.
        /// Populates `results_out` with each CQE's `res` (`>= 0` bytes written, `< 0` negated errno).
        ///
        /// # Safety
        /// Every `iovec` in `iovs` referenced by `spans` must point to valid readable memory for the
        /// entire duration of this call.
        pub unsafe fn submit_writev_batch(
            &mut self,
            fd: RawFd,
            spans: &[(usize, usize, i64)],
            iovs: &[libc::iovec],
            results_out: &mut [i32],
        ) -> Result<(), i32> {
            if spans.len() != results_out.len() || spans.len() > self.sq_entries as usize {
                return Err(libc::EINVAL);
            }
            let mut sqes = Vec::with_capacity(spans.len());
            for (idx, &(iov_start, iov_cnt, file_off)) in spans.iter().enumerate() {
                if file_off < 0 {
                    return Err(libc::EINVAL);
                }
                let end = iov_start.checked_add(iov_cnt).ok_or(libc::EINVAL)?;
                if end > iovs.len() {
                    return Err(libc::EINVAL);
                }
                let len_u32 = u32::try_from(iov_cnt).map_err(|_| libc::EINVAL)?;
                sqes.push(IoUringSqe {
                    opcode: IORING_OP_WRITEV,
                    flags: 0,
                    ioprio: 0,
                    fd,
                    off: file_off as u64,
                    addr: iovs.as_ptr().add(iov_start) as u64,
                    len: len_u32,
                    op_flags: 0,
                    user_data: idx as u64,
                    buf_index: 0,
                    personality: 0,
                    splice_fd_in: 0,
                    pad2: [0; 2],
                });
            }
            self.submit_and_wait_all(&sqes, results_out)
        }

        /// Execute a single synchronous `IORING_OP_READ` (e.g. for O_DIRECT NVMe L2 cache reads).
        pub fn read_at(&mut self, fd: RawFd, buf: &mut [u8], offset: u64) -> Result<usize, i32> {
            if offset > i64::MAX as u64 {
                return Err(libc::EINVAL);
            }
            let len_u32 = u32::try_from(buf.len()).map_err(|_| libc::EINVAL)?;
            let sqe = [IoUringSqe {
                opcode: IORING_OP_READ,
                fd,
                off: offset,
                addr: buf.as_mut_ptr() as u64,
                len: len_u32,
                user_data: 0,
                ..Default::default()
            }];
            let mut res = [0i32; 1];
            self.submit_and_wait_all(&sqe, &mut res)?;
            if res[0] < 0 {
                Err(-res[0])
            } else {
                Ok(res[0] as usize)
            }
        }

        /// Execute a single synchronous `IORING_OP_WRITE` (e.g. for O_DIRECT NVMe L2 cache writes).
        pub fn write_at(&mut self, fd: RawFd, buf: &[u8], offset: u64) -> Result<usize, i32> {
            if offset > i64::MAX as u64 {
                return Err(libc::EINVAL);
            }
            let len_u32 = u32::try_from(buf.len()).map_err(|_| libc::EINVAL)?;
            let sqe = [IoUringSqe {
                opcode: IORING_OP_WRITE,
                fd,
                off: offset,
                addr: buf.as_ptr() as u64,
                len: len_u32,
                user_data: 0,
                ..Default::default()
            }];
            let mut res = [0i32; 1];
            self.submit_and_wait_all(&sqe, &mut res)?;
            if res[0] < 0 {
                Err(-res[0])
            } else {
                Ok(res[0] as usize)
            }
        }

        /// Submit a mixed batch of `IORING_OP_READ` / `IORING_OP_WRITE` ops in ONE `io_uring_enter` syscall.
        ///
        /// # Safety
        /// Every `op.ptr` must point to valid memory of at least `op.len` bytes (readable for writes,
        /// writable for reads) for the entire duration of this call.
        pub unsafe fn submit_rw_batch(
            &mut self,
            ops: &[super::UringRwOp],
            results_out: &mut [i32],
        ) -> Result<(), i32> {
            if ops.len() != results_out.len() || ops.len() > self.sq_entries as usize {
                return Err(libc::EINVAL);
            }
            let mut sqes = Vec::with_capacity(ops.len());
            for (idx, op) in ops.iter().enumerate() {
                if op.offset > i64::MAX as u64 {
                    return Err(libc::EINVAL);
                }
                sqes.push(IoUringSqe {
                    opcode: if op.is_write {
                        IORING_OP_WRITE
                    } else {
                        IORING_OP_READ
                    },
                    fd: op.fd,
                    off: op.offset,
                    addr: op.ptr as u64,
                    len: op.len,
                    user_data: idx as u64,
                    ..Default::default()
                });
            }
            self.submit_and_wait_all(&sqes, results_out)
        }
    }

    impl Drop for UringRing {
        fn drop(&mut self) {
            unsafe {
                libc::munmap(self.sqes_ptr.cast::<libc::c_void>(), self.sqes_map_len);
                if !self.single_mmap {
                    libc::munmap(self.cq_ptr.cast::<libc::c_void>(), self.cq_map_len);
                }
                libc::munmap(self.sq_ptr.cast::<libc::c_void>(), self.sq_map_len);
                libc::close(self.ring_fd);
            }
        }
    }
}

#[cfg(not(target_os = "linux"))]
mod fallback_impl {
    use std::os::unix::io::RawFd;

    pub struct UringRing;

    impl UringRing {
        pub fn new(_entries: u32) -> Result<Self, i32> {
            Err(libc::ENOSYS)
        }

        pub fn capacity(&self) -> usize {
            0
        }

        pub fn is_poisoned(&self) -> bool {
            false
        }

        #[allow(clippy::missing_safety_doc)]
        pub unsafe fn submit_writev_batch(
            &mut self,
            _fd: RawFd,
            _spans: &[(usize, usize, i64)],
            _iovs: &[libc::iovec],
            _results_out: &mut [i32],
        ) -> Result<(), i32> {
            Err(libc::ENOSYS)
        }

        pub fn read_at(&mut self, _fd: RawFd, _buf: &mut [u8], _offset: u64) -> Result<usize, i32> {
            Err(libc::ENOSYS)
        }

        pub fn write_at(&mut self, _fd: RawFd, _buf: &[u8], _offset: u64) -> Result<usize, i32> {
            Err(libc::ENOSYS)
        }

        #[allow(clippy::missing_safety_doc)]
        pub unsafe fn submit_rw_batch(
            &mut self,
            _ops: &[super::UringRwOp],
            _results_out: &mut [i32],
        ) -> Result<(), i32> {
            Err(libc::ENOSYS)
        }
    }
}

#[cfg(target_os = "linux")]
pub use linux_impl::UringRing;
#[cfg(not(target_os = "linux"))]
pub use fallback_impl::UringRing;

/// Helper: execute `pwrite` via `UringRing` when available, otherwise fallback to `libc::pwrite`.
pub fn uring_or_pwrite_all(
    ring: &mut Option<UringRing>,
    fd: RawFd,
    mut data: &[u8],
    mut offset: u64,
) -> Result<(), i32> {
    if offset > i64::MAX as u64 {
        return Err(libc::EINVAL);
    }
    while !data.is_empty() {
        let chunk = data.len().min(i32::MAX as usize);
        let n = if let Some(r) = ring.as_mut() {
            match r.write_at(fd, &data[..chunk], offset) {
                Ok(n) => n,
                Err(libc::ENOSYS | libc::EPERM | libc::EOPNOTSUPP) => {
                    *ring = None;
                    continue;
                }
                Err(libc::EINTR) => continue,
                Err(e) => {
                    if r.is_poisoned() {
                        *ring = None;
                    }
                    return Err(e);
                }
            }
        } else {
            let ret = unsafe {
                libc::pwrite(
                    fd,
                    data.as_ptr() as *const libc::c_void,
                    chunk,
                    offset as libc::off_t,
                )
            };
            if ret < 0 {
                let e = std::io::Error::last_os_error()
                    .raw_os_error()
                    .unwrap_or(libc::EIO);
                if e == libc::EINTR {
                    continue;
                }
                return Err(e);
            }
            ret as usize
        };
        if n == 0 {
            return Err(libc::EIO);
        }
        data = &data[n..];
        offset = offset.checked_add(n as u64).ok_or(libc::EFBIG)?;
        if offset > i64::MAX as u64 && !data.is_empty() {
            return Err(libc::EFBIG);
        }
    }
    Ok(())
}

/// Helper: execute `pread` via `UringRing` when available, otherwise fallback to `libc::pread`.
pub fn uring_or_pread_exact(
    ring: &mut Option<UringRing>,
    fd: RawFd,
    mut dst: &mut [u8],
    mut offset: u64,
) -> Result<usize, i32> {
    if offset > i64::MAX as u64 {
        return Err(libc::EINVAL);
    }
    let mut total = 0usize;
    while !dst.is_empty() {
        let chunk = dst.len().min(i32::MAX as usize);
        let n = if let Some(r) = ring.as_mut() {
            match r.read_at(fd, &mut dst[..chunk], offset) {
                Ok(n) => n,
                Err(libc::ENOSYS | libc::EPERM | libc::EOPNOTSUPP) => {
                    *ring = None;
                    continue;
                }
                Err(libc::EINTR) => continue,
                Err(e) => {
                    if r.is_poisoned() {
                        *ring = None;
                    }
                    return Err(e);
                }
            }
        } else {
            let ret = unsafe {
                libc::pread(
                    fd,
                    dst.as_mut_ptr() as *mut libc::c_void,
                    chunk,
                    offset as libc::off_t,
                )
            };
            if ret < 0 {
                let e = std::io::Error::last_os_error()
                    .raw_os_error()
                    .unwrap_or(libc::EIO);
                if e == libc::EINTR {
                    continue;
                }
                return Err(e);
            }
            ret as usize
        };
        if n == 0 {
            break;
        }
        total += n;
        offset = offset.checked_add(n as u64).ok_or(libc::EFBIG)?;
        dst = &mut dst[n..];
        if offset > i64::MAX as u64 && !dst.is_empty() {
            return Err(libc::EFBIG);
        }
    }
    Ok(total)
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::linux_impl::*;
    use super::*;

    #[test]
    fn verify_io_uring_abi_sizes() {
        assert_eq!(std::mem::size_of::<IoSqringOffsets>(), 40);
        assert_eq!(std::mem::size_of::<IoCqringOffsets>(), 40);
        assert_eq!(std::mem::size_of::<IoUringParams>(), 120);
        assert_eq!(std::mem::size_of::<IoUringSqe>(), 64);
        assert_eq!(std::mem::size_of::<IoUringCqe>(), 16);
    }

    #[test]
    fn test_uring_or_fallback_roundtrip() {
        let path = std::env::temp_dir().join(format!("arcio_uring_test_{}", uuid::Uuid::new_v4()));
        let f = std::fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        use std::os::unix::io::AsRawFd;
        let mut ring = UringRing::new(16).ok();
        let payload = vec![0x5Au8; 8192];
        uring_or_pwrite_all(&mut ring, f.as_raw_fd(), &payload, 0).unwrap();
        let mut out = vec![0u8; 8192];
        let got = uring_or_pread_exact(&mut ring, f.as_raw_fd(), &mut out, 0).unwrap();
        assert_eq!(got, 8192);
        assert_eq!(out, payload);
        let _ = std::fs::remove_file(&path);
    }
}
