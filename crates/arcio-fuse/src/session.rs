use crate::fs::ArcFs;
use crate::inode::{
    HandoffFdPins, SerializedDirHandle, SerializedFileHandle, SerializedInode, SerializedLockTable,
};
use crate::sys;
use anyhow::{anyhow, Result};
use arcio_common::{VolumeMeta, VolumePolicy};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::ffi::CString;
use std::os::unix::io::RawFd;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

/// Explicit 2 MiB stack for every FUSE worker thread (avoids musl's 128 KiB default stack overflow).
const FUSE_WORKER_STACK_BYTES: usize = 2 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct FuseMountConfig {
    pub mountpoint: PathBuf,
    pub worker_threads: usize,
    pub readahead_kb: u64,
}

impl Default for FuseMountConfig {
    fn default() -> Self {
        let cpus = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4);
        Self {
            mountpoint: PathBuf::new(),
            worker_threads: cpus.clamp(8, 32),
            readahead_kb: 16384, // 16 MiB sequential readahead
        }
    }
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HandoffMountState {
    pub vol_id: String,
    pub mountpoint: PathBuf,
    pub vol_meta: VolumeMeta,
    pub policy: VolumePolicy,
    #[serde(default)]
    pub sc_params: HashMap<String, String>,
    #[serde(default)]
    pub published_targets: Vec<PathBuf>,
    #[serde(default)]
    pub baseline_epoch: u64,
    #[serde(default)]
    pub local_deltas: [i64; 5],
    #[serde(default)]
    pub metric_counters: [u64; 8],
    #[serde(default)]
    pub master_fd_idx: Option<usize>,
    #[serde(default)]
    pub passthrough_enabled: bool,
    #[serde(default)]
    pub writeback_enabled: bool,
    #[serde(default)]
    pub io_uring_supported: bool,
    #[serde(default = "default_true")]
    pub noreplace_supported: bool,
    #[serde(default)]
    pub next_fh: u64,
    pub inodes: Vec<SerializedInode>,
    #[serde(default)]
    pub files: Vec<SerializedFileHandle>,
    #[serde(default)]
    pub dirs: Vec<SerializedDirHandle>,
    #[serde(default)]
    pub locks: SerializedLockTable,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HandoffPayload {
    #[serde(default)]
    pub protocol_version: u32,
    #[serde(default)]
    pub total_fds: usize,
    pub mounts: Vec<HandoffMountState>,
}

pub struct FuseSession {
    pub vol_id: String,
    pub mountpoint: PathBuf,
    pub fs: Arc<ArcFs>,
    pub master_fd: RawFd,
    worker_threads: usize,
    stop: Arc<AtomicBool>,
    worker_tids: Arc<Vec<parking_lot::Mutex<Option<usize>>>>,
    workers: Vec<JoinHandle<()>>,
    usrbio: Option<crate::usrbio::UsrbioServer>,
    handed_off: AtomicBool,
}

impl FuseSession {
    /// Mount a fresh FUSE filesystem at `cfg.mountpoint` and spawn `FUSE_DEV_IOC_CLONE` worker threads.
    pub fn mount(fs: Arc<ArcFs>, cfg: FuseMountConfig) -> Result<Self> {
        std::fs::create_dir_all(&cfg.mountpoint)?;
        let cdev = CString::new("/dev/fuse")?;
        let master_fd = unsafe { libc::open(cdev.as_ptr(), libc::O_RDWR | libc::O_CLOEXEC) };
        if master_fd < 0 {
            return Err(anyhow!(
                "failed to open /dev/fuse: {}",
                std::io::Error::last_os_error()
            ));
        }

        let fsname = format!("arcio:{}", fs.vol_id);
        if let Err(e) = sys::mount_fuse(&cfg.mountpoint, master_fd, &fsname) {
            unsafe { libc::close(master_fd) };
            return Err(anyhow!(
                "mount_fuse at {} failed: {}",
                cfg.mountpoint.display(),
                e
            ));
        }
        fs.master_fuse_fd.store(master_fd as u64, Ordering::Release);

        let sess = match Self::spawn_workers(
            fs.clone(),
            cfg.mountpoint.clone(),
            master_fd,
            cfg.worker_threads,
        ) {
            Ok(s) => s,
            Err(e) => {
                fs.master_fuse_fd.store(0, Ordering::Release);
                let _ = sys::umount_lazy(&cfg.mountpoint);
                unsafe { libc::close(master_fd) };
                return Err(e);
            }
        };
        // Must tune BDI params AFTER worker threads are reading /dev/fuse, because stat() triggers FUSE_INIT!
        let mp_for_bdi = cfg.mountpoint.clone();
        let ra_kb = cfg.readahead_kb;
        std::thread::spawn(move || {
            sys::tune_bdi_params(&mp_for_bdi, ra_kb, 95);
        });
        Ok(sess)
    }

    /// Resume an already-mounted FUSE session inherited via SCM_RIGHTS hot upgrade (skips mount & FUSE_INIT!)
    pub fn resume_from_handoff(
        fs: Arc<ArcFs>,
        mountpoint: PathBuf,
        master_fd: RawFd,
        worker_threads: usize,
    ) -> Result<Self> {
        fs.master_fuse_fd.store(master_fd as u64, Ordering::Release);
        let mp_for_bdi = mountpoint.clone();
        let sess = Self::spawn_workers(fs, mountpoint, master_fd, worker_threads)?;
        std::thread::spawn(move || {
            sys::tune_bdi_params(&mp_for_bdi, 16384, 95);
        });
        Ok(sess)
    }

    fn spawn_worker_threads(
        fs: &Arc<ArcFs>,
        master_fd: RawFd,
        worker_threads: usize,
        stop: &Arc<AtomicBool>,
        worker_tids: &Arc<Vec<parking_lot::Mutex<Option<usize>>>>,
    ) -> Result<Vec<JoinHandle<()>>> {
        let mut workers = Vec::with_capacity(worker_threads);
        let safe_prefix: String = fs
            .vol_id
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
            .take(8)
            .collect();

        for idx in 0..worker_threads {
            let (fd, owns_fd) = if idx == 0 {
                (master_fd, false)
            } else {
                match sys::fuse_clone_fd(master_fd) {
                    Ok(cfd) => (cfd, true),
                    Err(_) => (master_fd, false),
                }
            };
            let fs_c = fs.clone();
            let stop_c = stop.clone();
            let tids_c = worker_tids.clone();
            let res = std::thread::Builder::new()
                .name(format!("fuse-{}-w{}", safe_prefix, idx))
                .stack_size(FUSE_WORKER_STACK_BYTES)
                .spawn(move || {
                    struct WorkerCleanup {
                        tids: Arc<Vec<parking_lot::Mutex<Option<usize>>>>,
                        idx: usize,
                        fd: RawFd,
                        owns_fd: bool,
                    }
                    impl Drop for WorkerCleanup {
                        fn drop(&mut self) {
                            *self.tids[self.idx].lock() = None;
                            if self.owns_fd {
                                unsafe { libc::close(self.fd) };
                            }
                        }
                    }
                    {
                        let mut slot = tids_c[idx].lock();
                        *slot = Some(sys::current_pthread_id());
                    }
                    let _cleanup = WorkerCleanup {
                        tids: tids_c,
                        idx,
                        fd,
                        owns_fd,
                    };
                    fuse_worker_loop(fd, fs_c, stop_c);
                });
            match res {
                Ok(handle) => workers.push(handle),
                Err(e) => {
                    if owns_fd {
                        unsafe { libc::close(fd) };
                    }
                    stop.store(true, Ordering::SeqCst);
                    Self::wake_and_join(worker_tids, &mut workers);
                    return Err(anyhow!("failed to spawn fuse worker thread {}: {}", idx, e));
                }
            }
        }
        Ok(workers)
    }

    fn spawn_workers(
        fs: Arc<ArcFs>,
        mountpoint: PathBuf,
        master_fd: RawFd,
        worker_threads: usize,
    ) -> Result<Self> {
        sys::install_fuse_wake_signal_handler();
        let worker_threads = worker_threads.max(1);
        let stop = Arc::new(AtomicBool::new(false));
        let worker_tids = Arc::new(
            (0..worker_threads)
                .map(|_| parking_lot::Mutex::new(None))
                .collect::<Vec<_>>(),
        );
        let workers =
            Self::spawn_worker_threads(&fs, master_fd, worker_threads, &stop, &worker_tids)?;
        let usrbio = Some(crate::usrbio::UsrbioServer::spawn(
            mountpoint.clone(),
            fs.clone(),
        ));

        Ok(Self {
            vol_id: fs.vol_id.clone(),
            mountpoint,
            fs,
            master_fd,
            worker_threads,
            stop,
            worker_tids,
            workers,
            usrbio,
            handed_off: AtomicBool::new(false),
        })
    }

    /// Synchronized periodic SIGUSR1 waker + join loop.
    /// Holds each worker's slot mutex while calling `pthread_kill`, preventing musl `pthread_t` UAF (`SIGSEGV`).
    fn wake_and_join(
        worker_tids: &Arc<Vec<parking_lot::Mutex<Option<usize>>>>,
        workers: &mut Vec<JoinHandle<()>>,
    ) {
        if workers.is_empty() {
            return;
        }
        let tids_waker = worker_tids.clone();
        let waker_done = Arc::new(AtomicBool::new(false));
        let waker_done_c = waker_done.clone();
        let waker = std::thread::spawn(move || {
            while !waker_done_c.load(Ordering::Acquire) {
                for slot in tids_waker.iter() {
                    let g = slot.lock();
                    if let Some(tid) = *g {
                        sys::wake_pthread_sigusr1(tid);
                    }
                }
                std::thread::sleep(Duration::from_millis(2));
            }
        });
        for slot in worker_tids.iter() {
            let g = slot.lock();
            if let Some(tid) = *g {
                sys::wake_pthread_sigusr1(tid);
            }
        }
        for w in workers.drain(..) {
            let _ = w.join();
        }
        waker_done.store(true, Ordering::Release);
        let _ = waker.join();
    }

    /// Gracefully stop & join ALL workers before SCM_RIGHTS hot upgrade without unmounting or dropping requests.
    /// Exports complete session state (master `/dev/fuse` fd, inodes, open file handles, open dir handles,
    /// POSIX/flock locks, negotiated FUSE_INIT flags, metrics, and published Pod targets).
    pub fn drain_for_handoff_v2(
        &mut self,
        sc_params: HashMap<String, String>,
        published_targets: Vec<PathBuf>,
        fds_out: &mut Vec<RawFd>,
        pins: &mut HandoffFdPins,
    ) -> HandoffMountState {
        // Stop USRBIO listener and unlink virtual socket WHILE FUSE workers are still serving
        if let Some(mut u) = self.usrbio.take() {
            u.stop();
        }
        self.handed_off.store(true, Ordering::SeqCst);
        self.stop.store(true, Ordering::SeqCst);
        self.fs.inodes.locks.wake_for_shutdown();

        // Keep `master_fuse_fd` intact until ALL in-flight workers finish so `op_release`
        // can cleanly close kernel passthrough `backing_id`s before shutdown!
        Self::wake_and_join(&self.worker_tids, &mut self.workers);
        self.fs.master_fuse_fd.store(0, Ordering::Release);
        // Flush all dirty userspace write-behind buffers before handoff so zero acknowledged writes are lost
        self.fs.flush_all_writebufs();

        let master_fd_idx = fds_out.len();
        fds_out.push(self.master_fd);

        let exported = self.fs.inodes.export_handoff_state(
            &self.fs.data_root,
            &self.fs.trash_root,
            fds_out,
            pins,
            true,
        );

        HandoffMountState {
            vol_id: self.vol_id.clone(),
            mountpoint: self.mountpoint.clone(),
            vol_meta: self.fs.vol_meta.clone(),
            policy: self.fs.policy.read().clone(),
            sc_params,
            published_targets,
            baseline_epoch: self.fs.quota.baseline_epoch(),
            local_deltas: [
                self.fs.quota.local_logical_delta.load(Ordering::Acquire),
                self.fs.quota.local_flash_delta.load(Ordering::Acquire),
                self.fs.quota.local_s3_delta.load(Ordering::Acquire),
                self.fs.quota.local_trash_delta.load(Ordering::Acquire),
                self.fs.quota.local_inode_delta.load(Ordering::Acquire),
            ],
            metric_counters: [
                self.fs.metrics.meta_ops.load(Ordering::Relaxed),
                self.fs.metrics.read_flash_bytes.load(Ordering::Relaxed),
                self.fs.metrics.read_ram_bytes.load(Ordering::Relaxed),
                self.fs.metrics.read_nvme_bytes.load(Ordering::Relaxed),
                self.fs.metrics.read_s3_bytes.load(Ordering::Relaxed),
                self.fs.metrics.write_bytes.load(Ordering::Relaxed),
                self.fs.metrics.throttled_meta_us.load(Ordering::Relaxed),
                self.fs.metrics.throttled_data_us.load(Ordering::Relaxed),
            ],
            master_fd_idx: Some(master_fd_idx),
            passthrough_enabled: self.fs.passthrough_enabled.load(Ordering::Relaxed),
            writeback_enabled: self.fs.writeback_enabled.load(Ordering::Relaxed),
            io_uring_supported: self.fs.io_uring_supported.load(Ordering::Relaxed),
            noreplace_supported: self.fs.noreplace_supported.load(Ordering::Relaxed),
            next_fh: exported.next_fh,
            inodes: exported.inodes,
            files: exported.files,
            dirs: exported.dirs,
            locks: exported.locks,
        }
    }

    /// Stop & join ALL workers without unmounting (used for handoff rollback cleanup on receiver side).
    /// Transfers raw ownership of `master_fd` to the caller (setting `self.master_fd = -1`).
    pub fn drain_for_handoff(
        &mut self,
        sc_params: HashMap<String, String>,
    ) -> (RawFd, HandoffMountState) {
        let mut fds = Vec::new();
        let mut pins = HandoffFdPins::default();
        let state = self.drain_for_handoff_v2(sc_params, Vec::new(), &mut fds, &mut pins);
        let fd = self.master_fd;
        self.master_fd = -1;
        (fd, state)
    }

    /// Close this process's copy of `master_fd` after the successor confirmed `HANDOFF_COMMIT`
    /// (does NOT unmount `/dev/fuse` because the successor now holds its transferred copy).
    pub fn close_handed_off_master_fd(&mut self) {
        if self.handed_off.load(Ordering::Acquire) && self.master_fd >= 0 {
            unsafe { libc::close(self.master_fd) };
            self.master_fd = -1;
        }
    }

    /// Respawn FUSE workers on `master_fd` if an attempted SCM_RIGHTS handoff failed before transfer completed.
    pub fn resume_workers_after_failed_handoff(&mut self) -> Result<()> {
        if self.master_fd < 0 || !self.workers.is_empty() {
            return Ok(());
        }
        self.handed_off.store(false, Ordering::SeqCst);
        self.stop.store(false, Ordering::SeqCst);
        self.fs.inodes.locks.reset_shutdown();
        self.fs
            .master_fuse_fd
            .store(self.master_fd as u64, Ordering::Release);
        self.workers = Self::spawn_worker_threads(
            &self.fs,
            self.master_fd,
            self.worker_threads,
            &self.stop,
            &self.worker_tids,
        )?;
        self.usrbio = Some(crate::usrbio::UsrbioServer::spawn(
            self.mountpoint.clone(),
            self.fs.clone(),
        ));
        Ok(())
    }

    /// Stop workers and unmount cleanly (usable via `&mut self` even while other Arcs exist).
    pub fn unmount_in_place(&mut self) -> Result<()> {
        if let Some(mut u) = self.usrbio.take() {
            u.stop();
        }
        self.stop.store(true, Ordering::SeqCst);
        self.fs.inodes.locks.wake_for_shutdown();
        let umount_res = sys::umount_lazy(&self.mountpoint);
        // MUST join all worker threads BEFORE clearing master_fuse_fd, flushing final writebufs, and closing master_fd
        Self::wake_and_join(&self.worker_tids, &mut self.workers);
        self.fs.master_fuse_fd.store(0, Ordering::Release);
        self.fs.flush_all_writebufs();
        if self.master_fd >= 0 {
            unsafe { libc::close(self.master_fd) };
            self.master_fd = -1;
        }
        umount_res?;
        Ok(())
    }

    pub fn unmount(mut self) -> Result<()> {
        self.unmount_in_place()
    }
}

impl Drop for FuseSession {
    fn drop(&mut self) {
        if let Some(mut u) = self.usrbio.take() {
            u.stop();
        }
        self.stop.store(true, Ordering::SeqCst);
        self.fs.inodes.locks.wake_for_shutdown();
        let handed_off = self.handed_off.load(Ordering::SeqCst);
        if !handed_off && self.master_fd >= 0 {
            let _ = sys::umount_lazy(&self.mountpoint);
        }
        Self::wake_and_join(&self.worker_tids, &mut self.workers);
        self.fs.master_fuse_fd.store(0, Ordering::Release);
        if !handed_off {
            self.fs.flush_all_writebufs();
        }
        if self.master_fd >= 0 {
            unsafe { libc::close(self.master_fd) };
            self.master_fd = -1;
        }
    }
}

fn fuse_worker_loop(fd: RawFd, fs: Arc<ArcFs>, stop: Arc<AtomicBool>) {
    // Reusable 1 MiB + 64 KiB page-aligned mmap read buffer (supports 0-copy ownership swap into writebuf!)
    let mut in_buf = crate::writebuf::alloc_in_buf();
    let mut out_buf = crate::abi::AlignedOutBuf::with_capacity(crate::writebuf::FUSE_IN_BUF_CAP);
    let mut splice_pipes = if fs.splice_read_enabled.load(Ordering::Relaxed) {
        sys::SplicePipes::new()
    } else {
        None
    };

    // CRITICAL PERFORMANCE INVARIANT:
    // Keep `/dev/fuse` FDs strictly BLOCKING and call `read()` directly WITHOUT `poll()`!
    // In Linux `fs/fuse/dev.c` (`fuse_dev_do_read`), blocking `read()` waits via
    // `wait_event_interruptible_exclusive(fiq->waitq)` (`WQ_FLAG_EXCLUSIVE`), waking ONLY ONE worker
    // thread per request in 1 syscall with zero 32-thread thundering herd!
    while !stop.load(Ordering::SeqCst) {
        let rbuf = in_buf.read_slice_mut();
        let n = unsafe { libc::read(fd, rbuf.as_mut_ptr() as *mut libc::c_void, rbuf.len()) };
        if n < 0 {
            let err = sys::last_errno();
            // ENOENT means the kernel request at head of queue was interrupted before read completed;
            // EINTR means SIGUSR1 woke us (re-check `stop.load(Acquire)` at top of loop!).
            if err == libc::EINTR || err == libc::ENOENT {
                continue;
            }
            if err == libc::ENODEV || err == libc::EBADF {
                break;
            }
            tracing::warn!(vol_id = %fs.vol_id, errno = err, "error reading /dev/fuse");
            break;
        }
        if n == 0 {
            break;
        }

        // CRITICAL: Once read from /dev/fuse, ALWAYS reply even if `stop` flips concurrently (prevents D-state hang).
        // Capture `req_unique` BEFORE `handle_request_with_inbuf` because zero-copy writebuf may swap `in_buf`!
        let n_bytes = n as usize;
        let req_unique =
            crate::abi::read_struct::<crate::abi::FuseInHeader>(in_buf.request_slice(n_bytes))
                .map(|h| h.unique);
        let reply = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            fs.handle_request_with_inbuf(fd, &mut in_buf, n_bytes, &mut out_buf, splice_pipes.as_mut())
        }));
        let reply_len_opt = match reply {
            Ok(opt) => opt,
            Err(_) => {
                tracing::error!(
                    vol_id = %fs.vol_id,
                    "FUSE worker caught panic; replying -EIO to prevent D-state hang"
                );
                req_unique.map(|unique| {
                    let err_hdr = crate::abi::FuseOutHeader {
                        len: std::mem::size_of::<crate::abi::FuseOutHeader>() as u32,
                        error: -libc::EIO,
                        unique,
                    };
                    out_buf.clear();
                    out_buf.extend_from_slice(crate::abi::as_bytes(&err_hdr));
                    out_buf.len()
                })
            }
        };
        if let Some(reply_len) = reply_len_opt {
            // Retry reply write on EINTR (SIGUSR1) so an already-read kernel request is NEVER left unreplied!
            loop {
                let w =
                    unsafe { libc::write(fd, out_buf.as_ptr() as *const libc::c_void, reply_len) };
                if w >= 0 {
                    break;
                }
                let err = sys::last_errno();
                if err == libc::EINTR {
                    continue;
                }
                if err != libc::ENOENT {
                    tracing::debug!(
                        vol_id = %fs.vol_id,
                        errno = err,
                        "write reply to /dev/fuse failed"
                    );
                }
                break;
            }
        }
    }
    crate::writebuf::recycle_in_buf(in_buf);
}

/// Detect stale ENOTCONN FUSE mountpoints left behind by an abrupt SIGKILL crash
pub fn is_stale_mountpoint(path: &Path) -> bool {
    match std::fs::metadata(path) {
        Ok(_) => false,
        Err(e) => e.raw_os_error() == Some(libc::ENOTCONN),
    }
}
