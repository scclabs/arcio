use crate::fs::ArcFs;
use crate::inode::SerializedInode;
use crate::sys;
use anyhow::{anyhow, Result};
use arcio_common::{VolumeMeta, VolumePolicy};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::ffi::CString;
use std::os::unix::io::RawFd;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HandoffMountState {
    pub vol_id: String,
    pub mountpoint: PathBuf,
    pub vol_meta: VolumeMeta,
    pub policy: VolumePolicy,
    #[serde(default)]
    pub sc_params: HashMap<String, String>,
    #[serde(default)]
    pub baseline_epoch: u64,
    #[serde(default)]
    pub local_deltas: [i64; 5],
    pub inodes: Vec<SerializedInode>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HandoffPayload {
    pub mounts: Vec<HandoffMountState>,
}

pub struct FuseSession {
    pub vol_id: String,
    pub mountpoint: PathBuf,
    pub fs: Arc<ArcFs>,
    pub master_fd: RawFd,
    stop: Arc<AtomicBool>,
    worker_tids: Arc<Vec<AtomicUsize>>,
    workers: Vec<JoinHandle<()>>,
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

        let sess = Self::spawn_workers(fs, cfg.mountpoint.clone(), master_fd, cfg.worker_threads);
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
    ) -> Self {
        fs.master_fuse_fd.store(master_fd as u64, Ordering::Release);
        let mp_for_bdi = mountpoint.clone();
        let sess = Self::spawn_workers(fs, mountpoint, master_fd, worker_threads);
        std::thread::spawn(move || {
            sys::tune_bdi_params(&mp_for_bdi, 16384, 95);
        });
        sess
    }

    fn spawn_workers(
        fs: Arc<ArcFs>,
        mountpoint: PathBuf,
        master_fd: RawFd,
        worker_threads: usize,
    ) -> Self {
        sys::install_fuse_wake_signal_handler();
        let stop = Arc::new(AtomicBool::new(false));
        let worker_tids = Arc::new(
            (0..worker_threads)
                .map(|_| AtomicUsize::new(0))
                .collect::<Vec<_>>(),
        );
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
            let handle = std::thread::Builder::new()
                .name(format!("fuse-{}-w{}", safe_prefix, idx))
                .stack_size(FUSE_WORKER_STACK_BYTES)
                .spawn(move || {
                    tids_c[idx].store(sys::current_pthread_id(), Ordering::Release);
                    fuse_worker_loop(fd, fs_c, stop_c);
                    tids_c[idx].store(0, Ordering::Release);
                    if owns_fd {
                        unsafe { libc::close(fd) };
                    }
                })
                .expect("failed to spawn fuse worker thread");
            workers.push(handle);
        }

        Self {
            vol_id: fs.vol_id.clone(),
            mountpoint,
            fs,
            master_fd,
            stop,
            worker_tids,
            workers,
            handed_off: AtomicBool::new(false),
        }
    }

    fn interrupt_blocking_workers(&self) {
        for slot in self.worker_tids.iter() {
            let tid = slot.load(Ordering::Acquire);
            if tid != 0 {
                sys::wake_pthread_sigusr1(tid);
            }
        }
    }

    /// Gracefully stop & join ALL workers before SCM_RIGHTS hot upgrade without unmounting or dropping requests.
    pub fn drain_for_handoff(
        &mut self,
        sc_params: HashMap<String, String>,
    ) -> (RawFd, HandoffMountState) {
        self.handed_off.store(true, Ordering::SeqCst);
        self.stop.store(true, Ordering::SeqCst);
        self.fs.inodes.locks.wake_for_shutdown();

        // Repeatedly nudge any worker entering/sleeping in blocking `read(/dev/fuse)` via SIGUSR1 (`EINTR`)
        let tids_waker = self.worker_tids.clone();
        let waker_done = Arc::new(AtomicBool::new(false));
        let waker_done_c = waker_done.clone();
        let waker = std::thread::spawn(move || {
            while !waker_done_c.load(Ordering::Acquire) {
                let mut any_alive = false;
                for slot in tids_waker.iter() {
                    let tid = slot.load(Ordering::Acquire);
                    if tid != 0 {
                        any_alive = true;
                        sys::wake_pthread_sigusr1(tid);
                    }
                }
                if !any_alive {
                    break;
                }
                std::thread::sleep(Duration::from_millis(2));
            }
        });
        self.interrupt_blocking_workers();

        // Join every worker so all in-flight replies finish, cloned fds close, and zero requests are lost
        for w in self.workers.drain(..) {
            let _ = w.join();
        }
        waker_done.store(true, Ordering::Release);
        let _ = waker.join();

        let state = HandoffMountState {
            vol_id: self.vol_id.clone(),
            mountpoint: self.mountpoint.clone(),
            vol_meta: self.fs.vol_meta.clone(),
            policy: self.fs.policy.read().clone(),
            sc_params,
            baseline_epoch: self.fs.quota.baseline_epoch(),
            local_deltas: [
                self.fs.quota.local_logical_delta.load(Ordering::Acquire),
                self.fs.quota.local_flash_delta.load(Ordering::Acquire),
                self.fs.quota.local_s3_delta.load(Ordering::Acquire),
                self.fs.quota.local_trash_delta.load(Ordering::Acquire),
                self.fs.quota.local_inode_delta.load(Ordering::Acquire),
            ],
            inodes: self
                .fs
                .inodes
                .export_inodes(&self.fs.data_root, &self.fs.trash_root),
        };
        (self.master_fd, state)
    }

    /// Stop workers and unmount cleanly (usable via `&mut self` even while other Arcs exist).
    pub fn unmount_in_place(&mut self) -> Result<()> {
        self.stop.store(true, Ordering::SeqCst);
        self.fs.inodes.locks.wake_for_shutdown();
        sys::umount_lazy(&self.mountpoint)?;
        if self.master_fd >= 0 {
            unsafe { libc::close(self.master_fd) };
            self.master_fd = -1;
            self.fs.master_fuse_fd.store(0, Ordering::Release);
        }
        self.interrupt_blocking_workers();
        for w in self.workers.drain(..) {
            let _ = w.join();
        }
        Ok(())
    }

    pub fn unmount(mut self) -> Result<()> {
        self.unmount_in_place()
    }
}

impl Drop for FuseSession {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        self.fs.inodes.locks.wake_for_shutdown();
        if !self.handed_off.load(Ordering::SeqCst) {
            let _ = sys::umount_lazy(&self.mountpoint);
            if self.master_fd >= 0 {
                unsafe { libc::close(self.master_fd) };
                self.master_fd = -1;
            }
        }
        self.interrupt_blocking_workers();
        for w in self.workers.drain(..) {
            let _ = w.join();
        }
    }
}

fn fuse_worker_loop(fd: RawFd, fs: Arc<ArcFs>, stop: Arc<AtomicBool>) {
    // Reusable 1 MiB + 64 KiB read/write buffers (zero per-request heap allocation, 4KB page-aligned payloads for O_DIRECT)
    let buf_cap = 1024 * 1024 + 64 * 1024;
    let mut raw_in = vec![0u8; buf_cap + 8192];
    let in_align = (4096 - ((raw_in.as_mut_ptr() as usize) & 4095)) & 4095;
    let write_hdr_bytes = std::mem::size_of::<crate::abi::FuseInHeader>()
        + std::mem::size_of::<crate::abi::FuseWriteIn>();
    let in_start = in_align + 4096 - write_hdr_bytes;
    let in_buf = &mut raw_in[in_start..in_start + buf_cap];
    let mut out_buf = crate::abi::AlignedOutBuf::with_capacity(buf_cap);

    // CRITICAL PERFORMANCE INVARIANT:
    // Keep `/dev/fuse` FDs strictly BLOCKING and call `read()` directly WITHOUT `poll()`!
    // In Linux `fs/fuse/dev.c` (`fuse_dev_do_read`), blocking `read()` waits via
    // `wait_event_interruptible_exclusive(fiq->waitq)` (`WQ_FLAG_EXCLUSIVE`), waking ONLY ONE worker
    // thread per request in 1 syscall with zero 32-thread thundering herd!
    while !stop.load(Ordering::Acquire) {
        let n = unsafe { libc::read(fd, in_buf.as_mut_ptr() as *mut libc::c_void, in_buf.len()) };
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

        // CRITICAL: Once read from /dev/fuse, ALWAYS reply even if `stop` flips concurrently (prevents D-state hang)
        let reply = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            fs.handle_request(&in_buf[..n as usize], &mut out_buf)
        }));
        let reply_len_opt = match reply {
            Ok(opt) => opt,
            Err(_) => {
                tracing::error!(
                    vol_id = %fs.vol_id,
                    "FUSE worker caught panic; replying -EIO to prevent D-state hang"
                );
                if let Some(hdr) =
                    crate::abi::read_struct::<crate::abi::FuseInHeader>(&in_buf[..n as usize])
                {
                    let err_hdr = crate::abi::FuseOutHeader {
                        len: std::mem::size_of::<crate::abi::FuseOutHeader>() as u32,
                        error: -libc::EIO,
                        unique: hdr.unique,
                    };
                    out_buf.clear();
                    out_buf.extend_from_slice(crate::abi::as_bytes(&err_hdr));
                    Some(out_buf.len())
                } else {
                    None
                }
            }
        };
        if let Some(reply_len) = reply_len_opt {
            let w = unsafe { libc::write(fd, out_buf.as_ptr() as *const libc::c_void, reply_len) };
            if w < 0 {
                let err = sys::last_errno();
                if err != libc::ENOENT && err != libc::EINTR {
                    tracing::debug!(
                        vol_id = %fs.vol_id,
                        errno = err,
                        "write reply to /dev/fuse failed"
                    );
                }
            }
        }
    }
}

/// Detect stale ENOTCONN FUSE mountpoints left behind by an abrupt SIGKILL crash
pub fn is_stale_mountpoint(path: &Path) -> bool {
    match std::fs::metadata(path) {
        Ok(_) => false,
        Err(e) => e.raw_os_error() == Some(libc::ENOTCONN),
    }
}
