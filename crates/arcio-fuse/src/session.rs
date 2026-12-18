use crate::fs::ArcFs;
use crate::inode::SerializedInode;
use crate::sys;
use anyhow::{anyhow, Result};
use arcio_common::{VolumeMeta, VolumePolicy};
use serde::{Deserialize, Serialize};
use std::ffi::CString;
use std::os::unix::io::RawFd;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;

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
            readahead_kb: 8192, // 8 MiB sequential readahead
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HandoffMountState {
    pub vol_id: String,
    pub mountpoint: PathBuf,
    pub vol_meta: VolumeMeta,
    pub policy: VolumePolicy,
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
        fs.master_fuse_fd.store(master_fd as u64, Ordering::Relaxed);

        let sess = Self::spawn_workers(fs, cfg.mountpoint.clone(), master_fd, cfg.worker_threads);
        // Must tune BDI readahead AFTER worker threads are reading /dev/fuse, because stat() triggers FUSE_INIT!
        let mp_for_bdi = cfg.mountpoint.clone();
        let ra_kb = cfg.readahead_kb;
        std::thread::spawn(move || {
            sys::tune_bdi_readahead(&mp_for_bdi, ra_kb);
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
        fs.master_fuse_fd.store(master_fd as u64, Ordering::Relaxed);
        Self::spawn_workers(fs, mountpoint, master_fd, worker_threads)
    }

    fn spawn_workers(
        fs: Arc<ArcFs>,
        mountpoint: PathBuf,
        master_fd: RawFd,
        worker_threads: usize,
    ) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let mut workers = Vec::with_capacity(worker_threads);

        for idx in 0..worker_threads {
            // Use FUSE_DEV_IOC_CLONE for worker 1..N so each worker has its own non-contending /dev/fuse fd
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
            let vol = fs.vol_id.clone();
            let handle = std::thread::Builder::new()
                .name(format!("fuse-{}-w{}", &vol[..vol.len().min(8)], idx))
                .spawn(move || {
                    fuse_worker_loop(fd, fs_c, stop_c);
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
            workers,
            handed_off: AtomicBool::new(false),
        }
    }

    /// Pause workers cleanly for SCM_RIGHTS hot upgrade without unmounting the filesystem
    pub fn drain_for_handoff(&mut self) -> (RawFd, HandoffMountState) {
        self.handed_off.store(true, Ordering::SeqCst);
        self.stop.store(true, Ordering::SeqCst);
        // Wait briefly for in-flight user-space requests to drain; unread kernel requests stay in fuse_iqueue
        std::thread::sleep(std::time::Duration::from_millis(20));
        let state = HandoffMountState {
            vol_id: self.vol_id.clone(),
            mountpoint: self.mountpoint.clone(),
            vol_meta: self.fs.vol_meta.clone(),
            policy: self.fs.policy.read().clone(),
            inodes: self.fs.inodes.export_inodes(),
        };
        (self.master_fd, state)
    }

    pub fn unmount(mut self) -> Result<()> {
        self.stop.store(true, Ordering::SeqCst);
        sys::umount_lazy(&self.mountpoint)?;
        if self.master_fd >= 0 {
            unsafe { libc::close(self.master_fd) };
            self.master_fd = -1;
        }
        for w in self.workers.drain(..) {
            let _ = w.join();
        }
        Ok(())
    }
}

impl Drop for FuseSession {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if !self.handed_off.load(Ordering::SeqCst) {
            let _ = sys::umount_lazy(&self.mountpoint);
            if self.master_fd >= 0 {
                unsafe { libc::close(self.master_fd) };
                self.master_fd = -1;
            }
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

    while !stop.load(Ordering::Relaxed) {
        let n = unsafe {
            libc::read(
                fd,
                in_buf.as_mut_ptr() as *mut libc::c_void,
                in_buf.len(),
            )
        };
        if n < 0 {
            let err = sys::last_errno();
            if err == libc::EINTR || err == libc::EAGAIN || err == libc::ENOENT {
                continue;
            }
            if err == libc::ENODEV {
                break;
            }
            tracing::warn!(vol_id = %fs.vol_id, errno = err, "error reading /dev/fuse");
            break;
        }
        if n == 0 {
            break;
        }
        if stop.load(Ordering::Relaxed) {
            break;
        }

        let reply = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            fs.handle_request(&in_buf[..n as usize], &mut out_buf)
        }));
        let reply_len_opt = match reply {
            Ok(opt) => opt,
            Err(_) => {
                tracing::error!(vol_id = %fs.vol_id, "FUSE worker caught panic; replying -EIO to prevent D-state hang");
                if let Some(hdr) = crate::abi::read_struct::<crate::abi::FuseInHeader>(&in_buf[..n as usize]) {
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
            let w = unsafe {
                libc::write(
                    fd,
                    out_buf.as_ptr() as *const libc::c_void,
                    reply_len,
                )
            };
            if w < 0 {
                let err = sys::last_errno();
                if err != libc::ENOENT && err != libc::EINTR {
                    tracing::debug!(vol_id = %fs.vol_id, errno = err, "write reply to /dev/fuse failed");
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
