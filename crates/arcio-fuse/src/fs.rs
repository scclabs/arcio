use crate::abi::*;
use crate::inode::{
    DirHandle, DirStream, FileHandle, FileHandleKind, InodeEntry, InodeInsertSpec, InodeTable,
    LockReq,
};
use crate::sys;
use crate::trace::{TraceBuffer, TraceRecord};
use anyhow::{anyhow, Result};
use arcio_common::{
    set_path_mode, validate_relative_subpath, BlobLedger, PoolPaths, QuotaTracker, TierSpec,
    TimeWheelBloom, TokenBucket, VolumeMeta, VolumeMetrics, VolumePolicy, XATTR_PIN, XATTR_STAT,
    XATTR_TIER, XATTR_WARMUP,
};
use arcio_s3::{
    ColdCache, ColdReadSource, S3Client, LARGE_COLD_CHUNK_BYTES, LARGE_PREFETCH_WINDOW_CHUNKS,
};
use chrono::Utc;
use parking_lot::RwLock;
use std::ffi::{CStr, CString};
use std::fs::File;
use std::os::unix::io::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use uuid::Uuid;

/// Stack-allocated NUL-terminated component buffer (eliminates per-op `CString` heap allocation on lookup/unlink/rmdir)
struct StackCStr {
    buf: [u8; 256],
    len: usize,
}

impl StackCStr {
    #[inline]
    fn from_component(name: &[u8]) -> Result<Self, i32> {
        if name.is_empty()
            || name == b"."
            || name == b".."
            || name.contains(&b'/')
            || name.contains(&0)
        {
            return Err(libc::EINVAL);
        }
        if name.len() > 255 {
            return Err(libc::ENAMETOOLONG);
        }
        let mut buf = [0u8; 256];
        buf[..name.len()].copy_from_slice(name);
        buf[name.len()] = 0;
        Ok(Self {
            buf,
            len: name.len(),
        })
    }

    #[inline]
    fn as_cstr(&self) -> &CStr {
        unsafe { CStr::from_bytes_with_nul_unchecked(&self.buf[..=self.len]) }
    }

    #[inline]
    fn to_cstring(&self) -> CString {
        self.as_cstr().to_owned()
    }
}

const MAX_PURGE_DEPTH: usize = 256;
const MAX_COLD_COPY_CHUNK: u64 = 16 * 1024 * 1024;
const WARMUP_COOLDOWN_MS: u64 = 10_000;

/// Lock-free atomic mirror of hot-path `VolumePolicy` fields (zero RwLock / zero heap clone per FUSE op)
pub struct HotPolicy {
    pub logical_quota: AtomicI64,
    pub flash_quota: AtomicI64,
    pub inode_quota: AtomicI64,
    pub passthrough_margin: AtomicI64,
    pub cool_after_secs: AtomicU64,
    pub pin_max_file_size: AtomicU64,
    pub trash_days: AtomicU64,
    pub trash_min_age_secs: AtomicU64,
    pub read_bw: AtomicU64,
    pub write_bw: AtomicU64,
    pub data_iops: AtomicU64,
    pub count_trash_in_quota: AtomicBool,
    pub is_rwo: AtomicBool,
    pub stream_direct: AtomicBool,
    pub want_writeback_cache: AtomicBool,
}

impl HotPolicy {
    fn from_policy(p: &VolumePolicy) -> Self {
        Self {
            logical_quota: AtomicI64::new(p.logical_quota),
            flash_quota: AtomicI64::new(p.flash_quota),
            inode_quota: AtomicI64::new(p.inode_quota),
            passthrough_margin: AtomicI64::new(p.passthrough_write_margin()),
            cool_after_secs: AtomicU64::new(p.cool_after_secs),
            pin_max_file_size: AtomicU64::new(p.pin_max_file_size),
            trash_days: AtomicU64::new(p.trash_days),
            trash_min_age_secs: AtomicU64::new(p.trash_min_age_secs),
            read_bw: AtomicU64::new(p.read_bw),
            write_bw: AtomicU64::new(p.write_bw),
            data_iops: AtomicU64::new(p.data_iops),
            count_trash_in_quota: AtomicBool::new(p.count_trash_in_quota),
            is_rwo: AtomicBool::new(p.is_rwo),
            stream_direct: AtomicBool::new(p.is_stream_direct()),
            want_writeback_cache: AtomicBool::new(p.writeback_cache),
        }
    }

    fn update(&self, p: &VolumePolicy) {
        self.logical_quota.store(p.logical_quota, Ordering::Relaxed);
        self.flash_quota.store(p.flash_quota, Ordering::Relaxed);
        self.inode_quota.store(p.inode_quota, Ordering::Relaxed);
        self.passthrough_margin
            .store(p.passthrough_write_margin(), Ordering::Relaxed);
        self.cool_after_secs
            .store(p.cool_after_secs, Ordering::Relaxed);
        self.pin_max_file_size
            .store(p.pin_max_file_size, Ordering::Relaxed);
        self.trash_days.store(p.trash_days, Ordering::Relaxed);
        self.trash_min_age_secs
            .store(p.trash_min_age_secs, Ordering::Relaxed);
        self.read_bw.store(p.read_bw, Ordering::Relaxed);
        self.write_bw.store(p.write_bw, Ordering::Relaxed);
        self.data_iops.store(p.data_iops, Ordering::Relaxed);
        self.count_trash_in_quota
            .store(p.count_trash_in_quota, Ordering::Relaxed);
        self.is_rwo.store(p.is_rwo, Ordering::Relaxed);
        self.stream_direct
            .store(p.is_stream_direct(), Ordering::Relaxed);
        self.want_writeback_cache
            .store(p.writeback_cache, Ordering::Relaxed);
    }
}

/// Callback invoked when RWX PVC enters >= 95% tightening zone to request an in-memory quota slice from Controller
pub type QuotaLeaseCallback = Arc<
    dyn Fn(
            String,
            i64,
            i64,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = (i64, i64)> + Send>>
        + Send
        + Sync,
>;

/// Callback invoked when a user triggers `user.arc.warmup` on a directory inside the container
pub type WarmupTriggerCallback = Arc<dyn Fn(String, String) + Send + Sync>;

pub struct ArcFs {
    pub vol_id: String,
    pub vol_meta: VolumeMeta,
    pub node_name: String,
    pub paths: PoolPaths,
    pub data_root: PathBuf,
    pub trash_root: PathBuf,
    pub policy: RwLock<VolumePolicy>,
    pub hot_policy: HotPolicy,
    pub quota: Arc<QuotaTracker>,
    pub metrics: Arc<VolumeMetrics>,
    pub meta_bucket: TokenBucket,
    pub read_bucket: TokenBucket,
    pub write_bucket: TokenBucket,
    pub iops_bucket: TokenBucket,
    pub bloom: Arc<TimeWheelBloom>,
    /// Fine-grained 30s-slot bloom ring (128 KiB/vol) giving accurate 60s hot-file protection during watermark tiering
    pub recent_bloom: Arc<TimeWheelBloom>,
    pub inodes: Arc<InodeTable>,
    pub s3: Option<Arc<S3Client>>,
    pub cache: Arc<ColdCache>,
    pub ledger: Arc<BlobLedger>,
    pub trace: Arc<TraceBuffer>,
    pub rt: tokio::runtime::Handle,
    pub quota_lease_cb: Option<QuotaLeaseCallback>,
    pub warmup_cb: Option<WarmupTriggerCallback>,
    pub passthrough_enabled: AtomicBool,
    pub io_uring_supported: AtomicBool,
    pub writeback_enabled: AtomicBool,
    /// When `false` (`ARCIO_WRITEBUF_ENABLED=false`), every `op_write` writes synchronously via `pwrite`
    /// directly to the backing flash FS so an abrupt `arcio-node` SIGKILL/OOM cannot lose acknowledged writes.
    pub writebuf_enabled: AtomicBool,
    /// When `true` (default; `ARCIO_WRONLY_DIRECT_IO`), `O_WRONLY` handles return FUSE-only
    /// `FOPEN_DIRECT_IO` (skipping kernel page-cache alloc + Copy #1) while backing GPFS stays buffered + writebuf.
    pub wronly_direct_io: AtomicBool,
    /// When `true` (`ARCIO_SPLICE_READ`, default `true` on Linux), large hot reads (`>= 128 KiB`) use
    /// zero-copy `splice(backing_fd -> pipe -> /dev/fuse)` with automatic fallback if unsupported.
    pub splice_read_enabled: AtomicBool,
    pub noreplace_supported: AtomicBool,
    pub master_fuse_fd: AtomicU64,
    pub warmup_progress_pct: AtomicU64,
    pub dir_prefetcher: crate::prefetch::HotDirPrefetcher,
    pub usrbio_bound: AtomicBool,
    pub usrbio_binding: AtomicBool,
    lease_refill_lock: parking_lot::Mutex<()>,
    last_warmup_ms: AtomicU64,
}

impl ArcFs {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        vol_id: String,
        vol_meta: VolumeMeta,
        node_name: String,
        paths: PoolPaths,
        policy: VolumePolicy,
        s3: Option<Arc<S3Client>>,
        cache: Arc<ColdCache>,
        rt: tokio::runtime::Handle,
        quota_lease_cb: Option<QuotaLeaseCallback>,
        warmup_cb: Option<WarmupTriggerCallback>,
    ) -> Result<Arc<Self>> {
        // NOTE: Do NOT call process-wide umask(0)! Keep default restrictive process umask for control-plane
        // files/sockets, and explicitly apply kernel-masked POSIX mode bits via fchmod on newly created FUSE entries.
        let data_root = paths.volume_data_dir(&vol_id)?;
        let trash_root = paths.volume_trash_dir(&vol_id)?;
        std::fs::create_dir_all(&data_root)?;
        std::fs::create_dir_all(&trash_root)?;
        let _ = set_path_mode(&trash_root, 0o755);

        let c_data = CString::new(data_root.to_string_lossy().as_bytes())?;
        let c_trash = CString::new(trash_root.to_string_lossy().as_bytes())?;

        let root_raw = unsafe {
            libc::open(
                c_data.as_ptr(),
                sys::O_PATH_FLAG | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            )
        };
        if root_raw < 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        let root_fd = unsafe { OwnedFd::from_raw_fd(root_raw) };

        let trash_raw = unsafe {
            libc::open(
                c_trash.as_ptr(),
                sys::O_PATH_FLAG | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            )
        };
        if trash_raw < 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        let trash_fd = unsafe { OwnedFd::from_raw_fd(trash_raw) };

        let root_st = sys::fstat_empty_path(root_fd.as_raw_fd())
            .map_err(std::io::Error::from_raw_os_error)?;
        let trash_st = sys::fstat_empty_path(trash_fd.as_raw_fd())
            .map_err(std::io::Error::from_raw_os_error)?;

        #[allow(clippy::unnecessary_cast)]
        let inodes = Arc::new(InodeTable::new(
            root_fd,
            root_st.st_dev as u64,
            root_st.st_ino as u64,
            trash_fd,
            trash_st.st_dev as u64,
            trash_st.st_ino as u64,
        ));

        let meta_bucket = TokenBucket::new(policy.meta_iops);
        let read_bucket = TokenBucket::new(policy.read_bw);
        let write_bucket = TokenBucket::new(policy.write_bw);
        let iops_bucket = TokenBucket::new(policy.data_iops);

        let slot_dur = (policy.cool_after_secs / 12).max(300);
        let bloom = Arc::new(TimeWheelBloom::new(12, 256 * 1024, slot_dur));
        let recent_bloom = Arc::new(TimeWheelBloom::new(4, 32 * 1024, 30));
        let ledger = Arc::new(BlobLedger::new(paths.clone()));

        let hot_policy = HotPolicy::from_policy(&policy);
        if let Some(root_ent) = inodes.get(FUSE_ROOT_ID) {
            root_ent.update_mode_gid(sys::mode_u32(root_st.st_mode), root_st.st_gid);
        }
        if let Some(trash_ent) = inodes.get(ARC_TRASH_NODEID) {
            trash_ent.update_mode_gid(sys::mode_u32(trash_st.st_mode), trash_st.st_gid);
        }

        let default_writebuf_enabled = std::env::var("ARCIO_WRITEBUF_ENABLED")
            .map(|v| !(v.eq_ignore_ascii_case("false") || v == "0"))
            .unwrap_or(true);
        let default_wronly_direct_io = std::env::var("ARCIO_WRONLY_DIRECT_IO")
            .map(|v| !(v.eq_ignore_ascii_case("false") || v == "0"))
            .unwrap_or(true);
        let default_splice_read = std::env::var("ARCIO_SPLICE_READ")
            .map(|v| v.eq_ignore_ascii_case("true") || v == "1")
            .unwrap_or(false);

        Ok(Arc::new(Self {
            vol_id,
            vol_meta,
            node_name,
            paths,
            data_root,
            trash_root,
            policy: RwLock::new(policy),
            hot_policy,
            quota: Arc::new(QuotaTracker::new()),
            metrics: Arc::new(VolumeMetrics::default()),
            meta_bucket,
            read_bucket,
            write_bucket,
            iops_bucket,
            bloom,
            recent_bloom,
            inodes,
            s3,
            cache,
            ledger,
            trace: Arc::new(TraceBuffer::new(1024)),
            rt,
            quota_lease_cb,
            warmup_cb,
            passthrough_enabled: AtomicBool::new(false),
            io_uring_supported: AtomicBool::new(false),
            writeback_enabled: AtomicBool::new(false),
            writebuf_enabled: AtomicBool::new(default_writebuf_enabled),
            wronly_direct_io: AtomicBool::new(default_wronly_direct_io),
            splice_read_enabled: AtomicBool::new(default_splice_read),
            noreplace_supported: AtomicBool::new(cfg!(target_os = "linux")),
            master_fuse_fd: AtomicU64::new(0),
            warmup_progress_pct: AtomicU64::new(100),
            dir_prefetcher: crate::prefetch::HotDirPrefetcher::new(),
            usrbio_bound: AtomicBool::new(false),
            usrbio_binding: AtomicBool::new(false),
            lease_refill_lock: parking_lot::Mutex::new(()),
            last_warmup_ms: AtomicU64::new(0),
        }))
    }

    pub fn set_writebuf_enabled(&self, enabled: bool) {
        self.writebuf_enabled.store(enabled, Ordering::Release);
    }

    /// Restore negotiated FUSE_INIT flags, monotonic metrics, inodes, open file/dir handles, and locks
    /// after an SCM_RIGHTS rolling-upgrade handoff. Returns `(restored_inodes, restored_files, restored_dirs)`.
    pub fn restore_from_handoff_state(
        &self,
        state: &crate::session::HandoffMountState,
        fds: &mut [Option<OwnedFd>],
    ) -> (usize, usize, usize) {
        self.passthrough_enabled
            .store(state.passthrough_enabled, Ordering::Release);
        self.writeback_enabled
            .store(state.writeback_enabled, Ordering::Release);
        self.io_uring_supported
            .store(state.io_uring_supported, Ordering::Release);
        self.noreplace_supported
            .store(state.noreplace_supported, Ordering::Release);

        let mc = state.metric_counters;
        if mc.iter().any(|&v| v > 0) {
            self.metrics.meta_ops.store(mc[0], Ordering::Relaxed);
            self.metrics.read_flash_bytes.store(mc[1], Ordering::Relaxed);
            self.metrics.read_ram_bytes.store(mc[2], Ordering::Relaxed);
            self.metrics.read_nvme_bytes.store(mc[3], Ordering::Relaxed);
            self.metrics.read_s3_bytes.store(mc[4], Ordering::Relaxed);
            self.metrics.write_bytes.store(mc[5], Ordering::Relaxed);
            self.metrics
                .throttled_meta_us
                .store(mc[6], Ordering::Relaxed);
            self.metrics
                .throttled_data_us
                .store(mc[7], Ordering::Relaxed);
        }

        self.inodes.restore_handoff_state(
            &self.data_root,
            &self.trash_root,
            &state.inodes,
            &state.files,
            &state.dirs,
            state.locks.clone(),
            state.next_fh,
            fds,
            |spec| self.precompute_cold_s3_key(spec),
        )
    }

    /// Authoritative identifier for S3 prefixes and `.arc_ctrl/blobs/<id>` (survives `pvc-restore --new-vol-id`).
    #[inline]
    pub fn storage_id(&self) -> &str {
        self.vol_meta.storage_id()
    }

    #[inline]
    fn mark_inode_accessed(&self, ino: u64) {
        self.bloom.mark_accessed(ino);
        self.recent_bloom.mark_accessed(ino);
    }

    /// Synchronously flush all dirty userspace write-behind buffers across tracked inodes (for clean shutdown / handoff).
    pub fn flush_all_writebufs(&self) {
        let entries: Vec<Arc<InodeEntry>> = self
            .inodes
            .by_nodeid
            .iter()
            .filter(|e| e.value().has_dirty_writebuf.load(Ordering::Acquire))
            .map(|e| e.value().clone())
            .collect();
        for ent in entries {
            let _ = self.flush_inode_writebuf(&ent);
        }
    }

    pub fn update_policy(&self, new_policy: VolumePolicy) {
        self.meta_bucket.set_rate(new_policy.meta_iops);
        self.read_bucket.set_rate(new_policy.read_bw);
        self.write_bucket.set_rate(new_policy.write_bw);
        self.iops_bucket.set_rate(new_policy.data_iops);
        self.hot_policy.update(&new_policy);
        *self.policy.write() = new_policy;
    }

    #[inline]
    fn add_hot_size_delta(&self, is_trash: bool, delta: i64) {
        if delta == 0 {
            return;
        }
        self.quota.add_flash(delta);
        if is_trash {
            self.quota.add_trash(delta);
            if self.policy.read().count_trash_in_quota {
                self.quota.add_logical(delta);
            }
        } else {
            self.quota.add_logical(delta);
        }
    }

    #[inline]
    fn add_cold_size_delta(&self, is_trash: bool, delta: i64) {
        if delta == 0 {
            return;
        }
        self.quota.add_s3(delta);
        if is_trash {
            self.quota.add_trash(delta);
            if self.policy.read().count_trash_in_quota {
                self.quota.add_logical(delta);
            }
        } else {
            self.quota.add_logical(delta);
        }
    }

    #[inline]
    fn track_inode_if_has_parent(&self, ent: &InodeEntry) {
        if !ent.is_special_parent.load(Ordering::Acquire) {
            let pn = ent.parent_name.read().clone();
            if let Some((pid, cname)) = pn {
                let verified = self
                    .inodes
                    .get(pid)
                    .and_then(|parent| {
                        let pfd = parent.fd_guard();
                        sys::fstatat_nofollow(pfd.as_raw_fd(), &cname).ok()
                    })
                    .map(|st| {
                        #[allow(clippy::unnecessary_cast)]
                        let matches =
                            st.st_dev as u64 == ent.dev_val() && st.st_ino as u64 == ent.ino_val();
                        matches
                    })
                    .unwrap_or(false);
                if verified {
                    self.inodes.track_special_parent(ent, pid, cname.as_bytes());
                } else {
                    *ent.parent_name.write() = None;
                }
            }
        }
    }

    /// Notify FUSE inode cache + Linux kernel VFS after background tiering stubs or hydrates a file.
    pub fn notify_inode_tier_changed(&self, dev: u64, ino: u64, new_tier: Option<TierSpec>) {
        if let Some(ent) = self.inodes.find_by_dev_ino(dev, ino) {
            let is_cold = new_tier.is_some();
            ent.set_tier(new_tier);
            if !is_cold {
                ent.clear_had_tier();
            }
            ent.cached_ctime_ns.store(0, Ordering::Release);
            if is_cold {
                self.track_inode_if_has_parent(&ent);
            } else {
                self.inodes.untrack_special_parent(&ent);
            }
            let mfd = self.master_fuse_fd.load(Ordering::Acquire) as RawFd;
            if mfd > 0 {
                sys::fuse_notify_inval_inode(mfd, ent.nodeid, 0, -1);
            }
        }
    }

    /// Re-bind a cached `InodeEntry` after a CoW rename hydration (`hydrate_confined_file`) replaced
    /// `(old_dev, old_ino)` with a fresh hot inode `(new_dev, new_ino)` so cached FUSE handles/nodeids
    /// never point at the retired 0-byte unlinked stub!
    fn notify_inode_cow_hydrated(
        &self,
        old_dev: u64,
        old_ino: u64,
        new_opath: OwnedFd,
        new_st: &libc::stat,
    ) {
        if let Some(ent) = self.inodes.find_by_dev_ino(old_dev, old_ino) {
            let _hg = ent.hydrate_lock.lock();
            #[allow(clippy::unnecessary_cast)]
            let (ndev, nino, nsz) = (new_st.st_dev as u64, new_st.st_ino as u64, new_st.st_size as i64);
            // Only re-key if no distinct live InodeEntry already claimed `(ndev, nino)`
            if self
                .inodes
                .find_by_dev_ino(ndev, nino)
                .map(|other| other.nodeid == ent.nodeid)
                .unwrap_or(true)
            {
                ent.replace_fd(new_opath);
                self.inodes.rekey_dev_ino(&ent, ndev, nino);
            }
            ent.set_tier(None);
            ent.clear_had_tier();
            ent.cached_ctime_ns.store(0, Ordering::Release);
            ent.last_stat_ctime_ns
                .store(crate::inode::stat_ctime_key(new_st), Ordering::Release);
            ent.last_known_size.store(nsz, Ordering::Release);
            self.inodes.untrack_special_parent(&ent);
            let mfd = self.master_fuse_fd.load(Ordering::Acquire) as RawFd;
            if mfd > 0 {
                sys::fuse_notify_inval_inode(mfd, ent.nodeid, 0, -1);
            }
        }
    }

    /// Background 200ms fstat sampler for active writable FUSE Passthrough FDs (reconciled per-inode).
    pub fn sample_writable_passthrough_fds(&self) {
        for entry in self.inodes.files.iter() {
            let fh = entry.value();
            if !fh.is_writable_passthrough {
                continue;
            }
            if let FileHandleKind::Hot { ref fd, .. } = fh.kind {
                if let (Some(ent), Ok(st)) = (
                    self.inodes.get(fh.nodeid),
                    sys::fstat_empty_path(fd.as_raw_fd()),
                ) {
                    #[allow(clippy::unnecessary_cast)]
                    let cur = st.st_size as i64;
                    let delta = Self::advance_inode_size(&ent, cur);
                    if delta > 0 {
                        self.add_hot_size_delta(ent.is_trash(), delta);
                        self.metrics
                            .write_bytes
                            .fetch_add(delta as u64, Ordering::Relaxed);
                    }
                }
            }
        }
    }

    #[inline]
    fn advance_inode_size(ent: &InodeEntry, new_end: i64) -> i64 {
        loop {
            let cur = ent.last_known_size.load(Ordering::Acquire);
            if new_end <= cur {
                return 0;
            }
            if ent
                .last_known_size
                .compare_exchange_weak(cur, new_end, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return new_end - cur;
            }
        }
    }

    #[inline]
    fn ttl_secs(&self, is_pinned: bool) -> (u64, u64) {
        if self.hot_policy.is_rwo.load(Ordering::Relaxed) || is_pinned {
            (60, 60)
        } else {
            (1, 1)
        }
    }

    /// Lock-free parent S_ISGID check using cached mode/gid (falls back to fstat once if uninitialized)
    #[inline]
    fn parent_inherit_gid(&self, parent: &InodeEntry, caller_gid: u32) -> Result<(u32, bool), i32> {
        let mut pmode = parent.cached_mode.load(Ordering::Relaxed);
        let mut pgid = parent.cached_gid.load(Ordering::Relaxed);
        if pmode == 0 {
            let pfd = parent.fd_guard();
            let st = sys::fstat_empty_path(pfd.as_raw_fd())?;
            pmode = sys::mode_u32(st.st_mode);
            pgid = st.st_gid;
            parent.update_mode_gid(pmode, pgid);
        }
        let inherit = (pmode & sys::mode_u32(libc::S_ISGID)) != 0;
        Ok((if inherit { pgid } else { caller_gid }, inherit))
    }

    /// Strip unauthorized SUID/SGID mode bits when an unprivileged caller creates files/dirs.
    #[inline]
    fn sanitize_create_mode(
        raw_mode: u32,
        caller_uid: u32,
        caller_gid: u32,
        effective_gid: u32,
    ) -> u32 {
        let mut m = raw_mode & 0o7777;
        if caller_uid != 0 {
            m &= !sys::mode_u32(libc::S_ISUID);
            if effective_gid != caller_gid {
                m &= !sys::mode_u32(libc::S_ISGID);
            }
        }
        m
    }

    #[inline]
    fn throttle_meta(&self, cost: u64) {
        self.metrics.meta_ops.fetch_add(1, Ordering::Relaxed);
        let w = self.meta_bucket.acquire_blocking(cost);
        if w > 0 {
            self.metrics
                .throttled_meta_us
                .fetch_add(w, Ordering::Relaxed);
        }
    }

    #[inline]
    fn throttle_read(&self, bytes: u64) {
        let w1 = self.read_bucket.acquire_blocking(bytes);
        let w2 = self.iops_bucket.acquire_blocking(1);
        let w = w1 + w2;
        if w > 0 {
            self.metrics
                .throttled_data_us
                .fetch_add(w, Ordering::Relaxed);
        }
    }

    #[inline]
    fn throttle_write(&self, bytes: u64) {
        let w1 = self.write_bucket.acquire_blocking(bytes);
        let w2 = self.iops_bucket.acquire_blocking(1);
        let w = w1 + w2;
        if w > 0 {
            self.metrics
                .throttled_data_us
                .fetch_add(w, Ordering::Relaxed);
        }
    }

    #[inline]
    fn is_tiering_active_for(&self, is_trash: bool) -> bool {
        if self.s3.is_none() {
            return false;
        }
        if is_trash || self.hot_policy.cool_after_secs.load(Ordering::Relaxed) > 0 {
            return true;
        }
        let fq = self.hot_policy.flash_quota.load(Ordering::Relaxed);
        fq > 0 && self.quota.flash_used() > fq
    }

    #[inline]
    fn apply_dirty_writebuf_size(ent: &InodeEntry, attr: &mut FuseAttr) {
        if ent.has_dirty_writebuf.load(Ordering::Acquire) {
            let known = ent.last_known_size.load(Ordering::Acquire).max(0) as u64;
            if known > attr.size {
                attr.size = known;
                attr.blocks = known.div_ceil(512);
            }
        }
    }

    /// Strip any stale `user.arc.tier` xattr left on a non-zero backing file (e.g. crash between setxattr and ftruncate)
    /// before truncating to 0 so an ancient cold stub can never silently resurrect.
    fn clear_stale_tier_xattr_if_nonzero(&self, fd: RawFd, cur_sz: i64) {
        if cur_sz > 0 {
            let _ = sys::removexattr_fd(fd, c"user.arc.tier");
        }
    }

    fn clear_cold_stub_on_truncate(
        &self,
        ent: &InodeEntry,
        fd: RawFd,
        spec: &TierSpec,
    ) -> Result<(), i32> {
        let old_sz = spec.logical_size() as i64;
        match sys::removexattr_fd(fd, c"user.arc.tier") {
            Ok(()) => {
                if let Some(bid) = spec.managed_blob_id() {
                    let _ = self.ledger.append_ref_delta(
                        self.storage_id(),
                        &self.node_name,
                        bid,
                        -(spec.ref_len() as i64),
                    );
                }
                self.quota.add_s3(-old_sz);
                if ent.is_trash() {
                    self.quota.add_trash(-old_sz);
                    if self.hot_policy.count_trash_in_quota.load(Ordering::Relaxed) {
                        self.quota.add_logical(-old_sz);
                    }
                } else {
                    self.quota.add_logical(-old_sz);
                }
            }
            Err(libc::ENODATA) => {}
            Err(e) => return Err(e),
        }
        ent.set_tier(None);
        ent.clear_had_tier();
        ent.truncate_epoch.fetch_add(1, Ordering::AcqRel);
        self.inodes.untrack_special_parent(ent);
        ent.cached_ctime_ns.store(0, Ordering::Release);
        ent.last_stat_ctime_ns.store(0, Ordering::Release);
        ent.last_known_size.store(0, Ordering::Release);
        Ok(())
    }

    #[inline]
    fn flush_inode_writebuf(&self, ent: &InodeEntry) -> Result<(), i32> {
        crate::writebuf::flush_inode_sync(&ent.write_buf, &ent.has_dirty_writebuf)
    }

    /// Zero-getxattr hot-path short-circuit:
    /// Only checks `user.arc.tier` when underlying `st_size == 0`!
    fn detect_tier(&self, opath_fd: RawFd, st: &libc::stat) -> Option<TierSpec> {
        let is_reg = (st.st_mode & libc::S_IFMT) == libc::S_IFREG;
        if !is_reg || st.st_size > 0 {
            return None;
        }
        match sys::getxattr_fd(opath_fd, c"user.arc.tier") {
            Ok(bytes) => {
                let s = String::from_utf8_lossy(&bytes);
                TierSpec::decode(&s).ok()
            }
            Err(_) => None,
        }
    }

    /// Cached 0-byte stub tier detection using `InodeEntry::cached_ctime_ns` (0 `getxattr` syscalls when ctime matches).
    #[inline]
    fn detect_tier_cached(
        &self,
        ent: &InodeEntry,
        opath_fd: RawFd,
        st: &libc::stat,
    ) -> Option<TierSpec> {
        let is_reg = (st.st_mode & libc::S_IFMT) == libc::S_IFREG;
        if !is_reg || st.st_size > 0 {
            return None;
        }
        let ck = crate::inode::stat_ctime_key(st);
        if ent.cached_ctime_ns.load(Ordering::Acquire) == ck {
            return if ent.has_tier.load(Ordering::Acquire) {
                ent.tier.read().clone()
            } else {
                None
            };
        }
        let tier = self.detect_tier(opath_fd, st);
        ent.set_tier(tier.clone());
        ent.cached_ctime_ns.store(ck, Ordering::Release);
        tier
    }

    fn detect_pin(&self, opath_fd: RawFd) -> bool {
        matches!(sys::getxattr_fd(opath_fd, c"user.arc.pin"), Ok(v) if v == b"1")
    }

    /// Prevent non-root tenants from bypassing `pin_max_file_size` by pinning a tiny file and growing it later.
    #[inline]
    fn maybe_unpin_non_root_growth(&self, ent: &InodeEntry, caller_uid: u32, new_size: i64) {
        if caller_uid != 0 && ent.pinned() {
            let max_pin = self.hot_policy.pin_max_file_size.load(Ordering::Relaxed);
            if max_pin > 0 && (new_size.max(0) as u64) > max_pin {
                let efd = ent.fd_guard();
                let _ = sys::removexattr_fd(efd.as_raw_fd(), c"user.arc.pin");
                ent.set_pinned(false);
            }
        }
    }

    fn stat_to_fuse_attr(&self, nodeid: u64, st: &libc::stat, tier: Option<&TierSpec>) -> FuseAttr {
        let (size, blocks) = match tier {
            Some(t) => {
                let sz = t.logical_size();
                // Virtual st_blocks prevents cp/tar/rsync from misinterpreting cold stubs as zero holes
                (sz, sz.div_ceil(512))
            }
            None => (st.st_size.max(0) as u64, st.st_blocks.max(0) as u64),
        };
        #[allow(clippy::unnecessary_cast)]
        let native_bs = (st.st_blksize.max(0) as u32).clamp(65_536, 1_048_576);
        FuseAttr {
            ino: nodeid,
            size,
            blocks,
            atime: st.st_atime as u64,
            mtime: st.st_mtime as u64,
            ctime: st.st_ctime as u64,
            atimensec: st.st_atime_nsec as u32,
            mtimensec: st.st_mtime_nsec as u32,
            ctimensec: st.st_ctime_nsec as u32,
            mode: sys::mode_u32(st.st_mode),
            nlink: st.st_nlink as u32,
            uid: st.st_uid,
            gid: st.st_gid,
            rdev: st.st_rdev as u32,
            blksize: native_bs,
            flags: 0,
        }
    }

    fn build_virtual_stats(&self) -> Vec<u8> {
        let p = self.policy.read().clone();
        let logical = self.quota.logical_used();
        let flash = self.quota.flash_used();
        let s3 = self.quota.s3_used();
        let trash = self.quota.trash_used();
        let inodes = self.quota.inodes_used();
        let r_flash = self.metrics.read_flash_bytes.load(Ordering::Relaxed);
        let r_ram = self.metrics.read_ram_bytes.load(Ordering::Relaxed);
        let r_nvme = self.metrics.read_nvme_bytes.load(Ordering::Relaxed);
        let r_s3 = self.metrics.read_s3_bytes.load(Ordering::Relaxed);
        let w_bytes = self.metrics.write_bytes.load(Ordering::Relaxed);
        let th_meta_ms = self.metrics.throttled_meta_us.load(Ordering::Relaxed) / 1000;
        let th_data_ms = self.metrics.throttled_data_us.load(Ordering::Relaxed) / 1000;

        let obj = serde_json::json!({
            "volume_id": self.vol_id,
            "namespace": self.vol_meta.namespace,
            "pvc_name": self.vol_meta.pvc_name,
            "node": self.node_name,
            "quota": {
                "logical_used_bytes": logical,
                "logical_limit_bytes": p.logical_quota,
                "flash_used_bytes": flash,
                "flash_watermark_bytes": p.flash_quota,
                "s3_cold_bytes": s3,
                "trash_bytes": trash,
                "inodes_used": inodes,
                "inodes_limit": p.inode_quota,
            },
            "io": {
                "meta_ops": self.metrics.meta_ops.load(Ordering::Relaxed),
                "read_flash_bytes": r_flash,
                "read_ram_pack_bytes": r_ram,
                "read_nvme_l2_bytes": r_nvme,
                "read_s3_bytes": r_s3,
                "write_bytes": w_bytes,
            },
            "qos": {
                "meta_iops_limit": p.meta_iops,
                "read_bw_limit": p.read_bw,
                "write_bw_limit": p.write_bw,
                "data_iops_limit": p.data_iops,
                "throttled_meta_ms": th_meta_ms,
                "throttled_data_ms": th_data_ms,
            },
            "engine": {
                "passthrough_active": self.passthrough_enabled.load(Ordering::Relaxed),
                "io_uring_supported": self.io_uring_supported.load(Ordering::Relaxed),
                "writeback_cache": self.writeback_enabled.load(Ordering::Relaxed),
                "writebuf_enabled": self.writebuf_enabled.load(Ordering::Relaxed),
                "wronly_direct_io": self.wronly_direct_io.load(Ordering::Relaxed),
                "splice_read_enabled": self.splice_read_enabled.load(Ordering::Relaxed),
                "usrbio_active": self.usrbio_bound.load(Ordering::Relaxed),
                "io_profile": if self.hot_policy.stream_direct.load(Ordering::Relaxed) { "stream-direct" } else { "default" },
                "node_ram_cache_bytes": self.cache.ram_used_bytes(),
                "node_nvme_l2_bytes": self.cache.nvme_used_bytes(),
                "warmup_progress_pct": self.warmup_progress_pct.load(Ordering::Relaxed),
            }
        });
        let mut s = serde_json::to_string_pretty(&obj).unwrap_or_default();
        s.push('\n');
        s.into_bytes()
    }

    fn virtual_stats_attr(&self) -> FuseAttr {
        let now = now_secs();
        let sz = self.build_virtual_stats().len() as u64;
        FuseAttr {
            ino: ARC_STATS_NODEID,
            size: sz,
            blocks: sz.div_ceil(512),
            atime: now,
            mtime: now,
            ctime: now,
            atimensec: 0,
            mtimensec: 0,
            ctimensec: 0,
            mode: sys::mode_u32(libc::S_IFREG | 0o444),
            nlink: 1,
            uid: 0,
            gid: 0,
            rdev: 0,
            blksize: 4096,
            flags: 0,
        }
    }

    fn virtual_usrbio_attr(&self) -> FuseAttr {
        let now = now_secs();
        FuseAttr {
            ino: ARC_USRBIO_NODEID,
            size: 0,
            blocks: 0,
            atime: now,
            mtime: now,
            ctime: now,
            atimensec: 0,
            mtimensec: 0,
            ctimensec: 0,
            mode: sys::mode_u32(libc::S_IFSOCK | 0o666),
            nlink: 1,
            uid: 0,
            gid: 0,
            rdev: 0,
            blksize: 4096,
            flags: 0,
        }
    }

    /// USRBIO helper: enforce quota check before extending a file over shared-memory ring.
    pub(crate) fn usrbio_ensure_quota(&self, add_bytes: i64, add_inodes: i64) -> Result<(), i32> {
        self.ensure_quota_ex(add_bytes, add_inodes, false)
    }

    /// USRBIO helper: enforce read/write QoS token buckets.
    pub(crate) fn usrbio_throttle_read(&self, bytes: u64) {
        self.throttle_read(bytes);
    }

    pub(crate) fn usrbio_throttle_write(&self, bytes: u64) {
        self.throttle_write(bytes);
    }

    /// USRBIO helper: detect cold tier xattr on a backing fd.
    pub(crate) fn usrbio_detect_tier(&self, fd: RawFd, st: &libc::stat) -> Option<TierSpec> {
        self.detect_tier(fd, st)
    }

    /// USRBIO helper: read a slice of a cold file directly into caller's shared-memory buffer.
    pub(crate) fn usrbio_read_cold_into(
        &self,
        spec: &TierSpec,
        offset: u64,
        dst: &mut [u8],
    ) -> Result<usize, i32> {
        if dst.is_empty() {
            return Ok(0);
        }
        let (data, src) = self.read_cold_range(spec, 0, offset, dst.len() as u64)?;
        let n = data.len().min(dst.len());
        dst[..n].copy_from_slice(&data[..n]);
        match src {
            ColdReadSource::RamPack => {
                self.metrics
                    .read_ram_bytes
                    .fetch_add(n as u64, Ordering::Relaxed);
            }
            ColdReadSource::NvmeL2 => {
                self.metrics
                    .read_nvme_bytes
                    .fetch_add(n as u64, Ordering::Relaxed);
            }
            ColdReadSource::S3 => {
                self.metrics
                    .read_s3_bytes
                    .fetch_add(n as u64, Ordering::Relaxed);
            }
        }
        Ok(n)
    }

    /// USRBIO helper: flush any FUSE userspace writebuf for a given backing `(dev, ino)` before direct USRBIO I/O.
    pub(crate) fn usrbio_flush_tracked_inode(&self, dev: u64, ino: u64) {
        if let Some(ent) = self.inodes.find_by_dev_ino(dev, ino) {
            if ent.has_dirty_writebuf.load(Ordering::Acquire) {
                let _ = self.flush_inode_writebuf(&ent);
            }
        }
    }

    /// USRBIO helper: notify FUSE metadata & kernel page caches after a USRBIO write extends or mutates `(dev, ino)`.
    pub(crate) fn usrbio_on_write_complete(&self, dev: u64, ino: u64, new_end: u64) {
        self.dir_prefetcher.invalidate_hot_cached(dev, ino);
        if let Some(ent) = self.inodes.find_by_dev_ino(dev, ino) {
            ent.last_known_size
                .fetch_max(new_end as i64, Ordering::Release);
            ent.last_stat_ctime_ns.store(0, Ordering::Release);
            self.bloom.mark_accessed(ino);
            self.recent_bloom.mark_accessed(ino);
            let mfd = self.master_fuse_fd.load(Ordering::Acquire) as RawFd;
            if mfd > 0 {
                sys::fuse_notify_inval_inode(mfd, ent.nodeid, 0, -1);
            }
        }
    }

    /// USRBIO helper: notify FUSE metadata & kernel page caches after a USRBIO `O_TRUNC` shrinks `(dev, ino)`.
    pub(crate) fn usrbio_on_truncate(&self, dev: u64, ino: u64, new_size: u64) {
        self.dir_prefetcher.invalidate_hot_cached(dev, ino);
        if let Some(ent) = self.inodes.find_by_dev_ino(dev, ino) {
            let _hg = ent.hydrate_lock.lock();
            ent.truncate_epoch.fetch_add(1, Ordering::AcqRel);
            ent.last_known_size
                .store(new_size as i64, Ordering::Release);
            ent.last_stat_ctime_ns.store(0, Ordering::Release);
            ent.cached_ctime_ns.store(0, Ordering::Release);
            let mfd = self.master_fuse_fd.load(Ordering::Acquire) as RawFd;
            if mfd > 0 {
                sys::fuse_notify_inval_inode(mfd, ent.nodeid, 0, -1);
            }
        }
    }

    /// Ensure logical/inode quota before write/create; auto-evicts oldest `/.trash` entries FIFO if needed
    fn ensure_quota(&self, add_bytes: i64, add_inodes: i64) -> Result<(), i32> {
        self.ensure_quota_ex(add_bytes, add_inodes, false)
    }

    fn ensure_quota_ex(
        &self,
        add_bytes: i64,
        add_inodes: i64,
        is_writeback_data: bool,
    ) -> Result<(), i32> {
        if add_bytes < 0 || add_inodes < 0 {
            return Err(libc::EINVAL);
        }
        let quota_err = if is_writeback_data && self.writeback_enabled.load(Ordering::Relaxed) {
            libc::ENOSPC
        } else {
            libc::EDQUOT
        };
        let logical_quota = self.hot_policy.logical_quota.load(Ordering::Relaxed);
        let inode_quota = self.hot_policy.inode_quota.load(Ordering::Relaxed);
        let is_rwo = self.hot_policy.is_rwo.load(Ordering::Relaxed);
        let margin = self.hot_policy.passthrough_margin.load(Ordering::Relaxed);
        let count_trash = self.hot_policy.count_trash_in_quota.load(Ordering::Relaxed);
        let mut ok_bytes = self.quota.check_logical(add_bytes, logical_quota);
        let mut ok_inodes = self.quota.check_inodes(add_inodes, inode_quota);

        // Trash Auto-Eviction (FIFO): never let /.trash starve active writes into -EDQUOT!
        // Only evict trash for byte quota when trash actually counts toward logical_quota;
        // always allow inode eviction when inode_quota is hit (even for 0-byte files/dirs in trash).
        let can_help_bytes = !ok_bytes && count_trash && self.quota.trash_used() > 0;
        let can_help_inodes = !ok_inodes;
        if can_help_bytes || can_help_inodes {
            let need_bytes = if can_help_bytes {
                self.quota
                    .logical_used()
                    .saturating_add(add_bytes)
                    .saturating_sub(logical_quota)
                    .max(16 * 1024 * 1024)
            } else {
                0
            };
            self.evict_trash_fifo(need_bytes, if can_help_inodes { 64 } else { 0 });
            ok_bytes = self.quota.check_logical(add_bytes, logical_quota);
            ok_inodes = self.quota.check_inodes(add_inodes, inode_quota);
        }

        if !ok_bytes || !ok_inodes {
            return Err(quota_err);
        }

        // RWX >= 95% tightening zone: request in-memory quota slice from Controller Leader via gRPC
        if !is_rwo
            && (add_bytes > 0 || add_inodes > 0)
            && self.quota.is_in_tightening_zone(logical_quota, margin)
        {
            let rem_b = if add_bytes > 0 {
                self.quota
                    .lease_bytes_remaining
                    .fetch_sub(add_bytes, Ordering::AcqRel)
                    - add_bytes
            } else {
                0
            };
            let rem_i = if add_inodes > 0 {
                self.quota
                    .lease_inodes_remaining
                    .fetch_sub(add_inodes, Ordering::AcqRel)
                    - add_inodes
            } else {
                0
            };
            if rem_b < 0 || rem_i < 0 {
                if let Some(ref cb) = self.quota_lease_cb {
                    // Serialize slow-path lease refill & re-check shared balance so concurrent writers
                    // share a peer's fresh 64 MiB slice instead of failing with a stale negative `rem_b`!
                    let _refill_guard = self.lease_refill_lock.lock();
                    let cur_b = self.quota.lease_bytes_remaining.load(Ordering::Acquire);
                    let cur_i = self.quota.lease_inodes_remaining.load(Ordering::Acquire);
                    let need_b = add_bytes > 0 && cur_b < 0;
                    let need_i = add_inodes > 0 && cur_i < 0;
                    if need_b || need_i {
                        let req_b = if need_b {
                            (-cur_b).max(add_bytes).max(64 * 1024 * 1024)
                        } else {
                            0
                        };
                        let req_i = if need_i {
                            (-cur_i).max(add_inodes).max(1000)
                        } else {
                            0
                        };
                        let (gb, gi) = self.rt.block_on(cb(self.vol_id.clone(), req_b, req_i));
                        if gb > 0 {
                            self.quota
                                .lease_bytes_remaining
                                .fetch_add(gb, Ordering::AcqRel);
                        }
                        if gi > 0 {
                            self.quota
                                .lease_inodes_remaining
                                .fetch_add(gi, Ordering::AcqRel);
                        }
                    }
                    let after_b = self.quota.lease_bytes_remaining.load(Ordering::Acquire);
                    let after_i = self.quota.lease_inodes_remaining.load(Ordering::Acquire);
                    if (add_bytes > 0 && after_b < 0) || (add_inodes > 0 && after_i < 0) {
                        if add_bytes > 0 {
                            self.quota
                                .lease_bytes_remaining
                                .fetch_add(add_bytes, Ordering::AcqRel);
                        }
                        if add_inodes > 0 {
                            self.quota
                                .lease_inodes_remaining
                                .fetch_add(add_inodes, Ordering::AcqRel);
                        }
                        return Err(quota_err);
                    }
                } else {
                    if add_bytes > 0 {
                        self.quota
                            .lease_bytes_remaining
                            .fetch_add(add_bytes, Ordering::AcqRel);
                    }
                    if add_inodes > 0 {
                        self.quota
                            .lease_inodes_remaining
                            .fetch_add(add_inodes, Ordering::AcqRel);
                    }
                }
            }
        }
        Ok(())
    }

    /// FIFO eviction of oldest entries inside `/.trash` using symlink-free iterative dirfd traversal
    /// (immune to both symlink-swap TOCTOU and musl 128KiB stack overflow).
    pub fn evict_trash_fifo(&self, target_bytes: i64, target_inodes: i64) {
        let Some(trash_ent) = self.inodes.get(ARC_TRASH_NODEID) else {
            return;
        };
        let trash_fd_arc = trash_ent.fd_guard();
        let Ok(mut root_stream) = DirStream::open_from_opath(trash_fd_arc.as_raw_fd()) else {
            return;
        };
        let mut buckets: Vec<Vec<u8>> = Vec::new();
        while let Ok(Some((_, _, _, name))) = root_stream.next_entry() {
            if name != b"." && name != b".." {
                buckets.push(name);
            }
        }
        buckets.sort();

        let mut freed_bytes = 0i64;
        let mut freed_inodes = 0i64;
        for bname in buckets {
            if freed_bytes >= target_bytes && freed_inodes >= target_inodes {
                break;
            }
            if let Ok(cname) = CString::new(bname) {
                let (fb, fi) = self.purge_entry_iterative(trash_fd_arc.as_raw_fd(), &cname);
                freed_bytes = freed_bytes.saturating_add(fb);
                freed_inodes = freed_inodes.saturating_add(fi);
            }
        }
    }

    /// Expire `/.trash/<YYYY-MM-DD-HH>` buckets older than `retention_secs` (called on Single Tiering Owner).
    pub fn evict_expired_trash_buckets(&self, retention_secs: u64) -> (i64, i64) {
        if retention_secs == 0 {
            return (0, 0);
        }
        let Some(trash_ent) = self.inodes.get(ARC_TRASH_NODEID) else {
            return (0, 0);
        };
        let trash_fd_arc = trash_ent.fd_guard();
        let Ok(mut root_stream) = DirStream::open_from_opath(trash_fd_arc.as_raw_fd()) else {
            return (0, 0);
        };
        let now = Utc::now().timestamp();
        let cutoff = now.saturating_sub(retention_secs as i64);
        let mut expired: Vec<CString> = Vec::new();
        while let Ok(Some((_, _, _, name))) = root_stream.next_entry() {
            if name == b"." || name == b".." {
                continue;
            }
            if let Ok(name_str) = std::str::from_utf8(&name) {
                let ts_str = format!("{}:00:00", name_str);
                if let Ok(ndt) = chrono::NaiveDateTime::parse_from_str(&ts_str, "%Y-%m-%d-%H:%M:%S")
                {
                    let bucket_end = ndt.and_utc().timestamp().saturating_add(3600);
                    if bucket_end <= cutoff {
                        if let Ok(cname) = CString::new(name) {
                            expired.push(cname);
                        }
                    }
                }
            }
        }
        let mut freed_bytes = 0i64;
        let mut freed_inodes = 0i64;
        for cname in expired {
            let (fb, fi) = self.purge_entry_iterative(trash_fd_arc.as_raw_fd(), &cname);
            freed_bytes = freed_bytes.saturating_add(fb);
            freed_inodes = freed_inodes.saturating_add(fi);
        }
        (freed_bytes, freed_inodes)
    }

    /// Iterative, dirfd-confined subtree deletion: NEVER follows symlinks and uses O(depth) heap stack.
    fn purge_entry_iterative(&self, root_parent_fd: RawFd, root_name: &CStr) -> (i64, i64) {
        let Ok(st) = sys::fstatat_nofollow(root_parent_fd, root_name) else {
            return (0, 0);
        };
        if (st.st_mode & libc::S_IFMT) != libc::S_IFDIR {
            return self.purge_non_dir_at(root_parent_fd, root_name, &st);
        }

        let Ok(first_dir_fd) = sys::openat2_no_symlinks_owned(
            root_parent_fd,
            root_name,
            (libc::O_RDONLY | libc::O_DIRECTORY) as u64,
            0,
        ) else {
            return (0, 0);
        };

        struct Frame {
            dir_fd: OwnedFd,
            children: Vec<CString>,
            parent_fd_raw: RawFd,
            name_in_parent: CString,
        }

        let read_children = |dfd: RawFd| -> Vec<CString> {
            let mut out = Vec::new();
            let dup_fd = unsafe { libc::fcntl(dfd, libc::F_DUPFD_CLOEXEC, 0) };
            if dup_fd < 0 {
                return out;
            }
            let dir_ptr = unsafe { libc::fdopendir(dup_fd) };
            if dir_ptr.is_null() {
                unsafe { libc::close(dup_fd) };
                return out;
            }
            loop {
                let ent = unsafe { libc::readdir(dir_ptr) };
                if ent.is_null() {
                    break;
                }
                let name = unsafe { CStr::from_ptr((*ent).d_name.as_ptr()) };
                let bytes = name.to_bytes();
                if bytes == b"." || bytes == b".." {
                    continue;
                }
                if let Ok(cs) = CString::new(bytes) {
                    out.push(cs);
                }
            }
            unsafe { libc::closedir(dir_ptr) };
            out
        };

        let mut stack: Vec<Frame> = Vec::new();
        let first_children = read_children(first_dir_fd.as_raw_fd());
        stack.push(Frame {
            dir_fd: first_dir_fd,
            children: first_children,
            parent_fd_raw: root_parent_fd,
            name_in_parent: root_name.to_owned(),
        });

        let mut freed_bytes = 0i64;
        let mut freed_inodes = 0i64;

        while let Some(top) = stack.last_mut() {
            if let Some(child_name) = top.children.pop() {
                let cur_dir_raw = top.dir_fd.as_raw_fd();
                let Ok(cst) = sys::fstatat_nofollow(cur_dir_raw, &child_name) else {
                    continue;
                };
                if (cst.st_mode & libc::S_IFMT) == libc::S_IFDIR {
                    if stack.len() >= MAX_PURGE_DEPTH {
                        continue;
                    }
                    if let Ok(sub_fd) = sys::openat2_no_symlinks_owned(
                        cur_dir_raw,
                        &child_name,
                        (libc::O_RDONLY | libc::O_DIRECTORY) as u64,
                        0,
                    ) {
                        let sub_children = read_children(sub_fd.as_raw_fd());
                        stack.push(Frame {
                            dir_fd: sub_fd,
                            children: sub_children,
                            parent_fd_raw: cur_dir_raw,
                            name_in_parent: child_name,
                        });
                    }
                } else {
                    let (b, i) = self.purge_non_dir_at(cur_dir_raw, &child_name, &cst);
                    freed_bytes = freed_bytes.saturating_add(b);
                    freed_inodes = freed_inodes.saturating_add(i);
                }
            } else {
                let done = stack.pop().unwrap();
                drop(done.dir_fd);
                if unsafe {
                    libc::unlinkat(
                        done.parent_fd_raw,
                        done.name_in_parent.as_ptr(),
                        libc::AT_REMOVEDIR,
                    )
                } == 0
                {
                    self.quota.add_inodes(-1);
                    freed_inodes = freed_inodes.saturating_add(1);
                }
            }
        }
        (freed_bytes, freed_inodes)
    }

    fn purge_non_dir_at(&self, dirfd: RawFd, cname: &CStr, st: &libc::stat) -> (i64, i64) {
        let is_reg = (st.st_mode & libc::S_IFMT) == libc::S_IFREG;
        #[allow(clippy::unnecessary_cast)]
        let tracked = self
            .inodes
            .find_by_dev_ino(st.st_dev as u64, st.st_ino as u64);
        let mut eff_st = *st;
        if let Some(ref ent) = tracked {
            self.dir_prefetcher
                .invalidate_hot_cached(ent.dev_val(), ent.ino_val());
            if ent.has_dirty_writebuf.load(Ordering::Acquire) {
                let _ = self.flush_inode_writebuf(ent);
                if let Ok(fresh_st) = sys::fstatat_nofollow(dirfd, cname) {
                    eff_st = fresh_st;
                }
            }
            ent.materialize_ro_before_unlink();
        }

        #[allow(clippy::unnecessary_cast)]
        let mut logical_sz = if is_reg {
            eff_st.st_size.max(0) as i64
        } else {
            0
        };
        let mut cold_spec = None;
        let child_opath = sys::openat2_no_symlinks_owned(
            dirfd,
            cname,
            (sys::O_PATH_FLAG | libc::O_NOFOLLOW) as u64,
            0,
        )
        .ok();
        if let Some(ref cfd) = child_opath {
            if is_reg && eff_st.st_size == 0 {
                if let Some(spec) = self.detect_tier(cfd.as_raw_fd(), &eff_st) {
                    logical_sz = spec.logical_size() as i64;
                    cold_spec = Some(spec);
                }
            }
        }
        if unsafe { libc::unlinkat(dirfd, cname.as_ptr(), 0) } != 0 {
            return (0, 0);
        }
        // Only decrement storage/S3 refcount if final link was actually removed
        let final_link = child_opath
            .as_ref()
            .and_then(|cfd| sys::fstat_empty_path(cfd.as_raw_fd()).ok())
            .map(|pst| pst.st_nlink == 0)
            .unwrap_or(eff_st.st_nlink <= 1);
        if final_link {
            if let Some(ref ent) = tracked {
                self.inodes.untrack_special_parent(ent);
            }
            let credit_now = !is_reg
                || tracked
                    .as_ref()
                    .map(|e| e.mark_unlinked_and_check_immediate_credit())
                    .unwrap_or(true);
            if credit_now {
                self.quota.add_inodes(-1);
                if logical_sz > 0 {
                    if let Some(spec) = cold_spec {
                        self.add_cold_size_delta(true, -logical_sz);
                        if let Some(bid) = spec.managed_blob_id() {
                            let _ = self.ledger.append_ref_delta(
                                self.storage_id(),
                                &self.node_name,
                                bid,
                                -(spec.ref_len() as i64),
                            );
                        }
                    } else {
                        self.add_hot_size_delta(true, -logical_sz);
                    }
                }
                return (logical_sz, 1);
            }
            (0, 0)
        } else {
            (0, 0)
        }
    }

    #[inline]
    fn is_reserved_name(parent_nodeid: u64, name: &[u8]) -> bool {
        name.starts_with(b".arc_tmp.")
            || (parent_nodeid == FUSE_ROOT_ID
                && (name == b".arc_stats" || name == b".trash" || name == b".arc_usrbio"))
    }

    fn validate_component(name: &[u8]) -> Result<CString, i32> {
        if name.is_empty() || name == b"." || name == b".." || name.contains(&b'/') {
            return Err(libc::EINVAL);
        }
        if name.len() > 255 {
            return Err(libc::ENAMETOOLONG);
        }
        CString::new(name).map_err(|_| libc::EINVAL)
    }

    fn open_child_opath(parent_fd: RawFd, cname: &CStr) -> Result<OwnedFd, i32> {
        let flags = (sys::O_PATH_FLAG | libc::O_NOFOLLOW | libc::O_CLOEXEC) as u64;
        sys::openat2_in_root_owned(parent_fd, cname, flags, 0)
    }

    fn maybe_record_trace(
        &self,
        t0: Instant,
        hdr: &FuseInHeader,
        op: &str,
        tier: &str,
        errno: i32,
    ) {
        if self.trace.is_enabled() {
            let us = t0.elapsed().as_micros() as u64;
            let path = format!("node:{}", hdr.nodeid);
            self.trace.record(TraceRecord {
                duration_us: us,
                uid: hdr.uid,
                pid: hdr.pid,
                op,
                path: &path,
                tier,
                errno,
            });
        }
    }

    /// Main FUSE opcode dispatcher for byte slices (used by unit/integration tests).
    pub fn handle_request(&self, in_buf: &[u8], out_buf: &mut AlignedOutBuf) -> Option<usize> {
        self.dispatch_request_inner(0, in_buf, None, out_buf, None)
    }

    /// Zero-copy FUSE worker opcode dispatcher: enables `MmapInBuf` ownership swap on large `FUSE_WRITE`
    /// and zero-copy `splice(backing_fd -> pipe -> /dev/fuse)` on large hot `FUSE_READ`.
    pub fn handle_request_with_inbuf(
        &self,
        fuse_fd: RawFd,
        in_buf: &mut crate::writebuf::MmapInBuf,
        n: usize,
        out_buf: &mut AlignedOutBuf,
        splice_pipes: Option<&mut sys::SplicePipes>,
    ) -> Option<usize> {
        // Fast-path check for FUSE_WRITE so we can pass `&mut MmapInBuf` for zero-copy swap!
        let req_slice = in_buf.request_slice(n);
        let hdr = read_struct::<FuseInHeader>(req_slice)?;
        if hdr.opcode == FUSE_WRITE {
            let t0 = if self.trace.is_enabled() {
                Some(Instant::now())
            } else {
                None
            };
            out_buf.reserve_header();
            let res = self.op_write_with_inbuf(&hdr, in_buf, n, out_buf);
            let err = match res {
                Ok(()) => 0,
                Err(e) => {
                    out_buf.truncate(std::mem::size_of::<FuseOutHeader>());
                    -e.abs()
                }
            };
            if let Some(t) = t0 {
                self.maybe_record_trace(t, &hdr, "WRITE", "flash", -err);
            }
            let out_hdr = FuseOutHeader {
                len: out_buf.len() as u32,
                error: err,
                unique: hdr.unique,
            };
            out_buf.write_header(&out_hdr);
            return Some(out_buf.len());
        }
        self.dispatch_request_inner(fuse_fd, req_slice, None, out_buf, splice_pipes)
    }

    fn dispatch_request_inner(
        &self,
        fuse_fd: RawFd,
        in_buf: &[u8],
        _unused: Option<()>,
        out_buf: &mut AlignedOutBuf,
        splice_pipes: Option<&mut sys::SplicePipes>,
    ) -> Option<usize> {
        let hdr = read_struct::<FuseInHeader>(in_buf)?;
        let body = &in_buf[std::mem::size_of::<FuseInHeader>()..];
        let t0 = if self.trace.is_enabled() {
            Some(Instant::now())
        } else {
            None
        };

        // Reserve 16 bytes for FuseOutHeader (payload immediately after is 4096-byte page aligned)
        out_buf.reserve_header();

        let mut already_replied = false;
        let (res, op_name, tier_lbl): (Result<(), i32>, &str, &str) = match hdr.opcode {
            FUSE_INIT => (self.op_init(body, out_buf), "INIT", "meta"),
            FUSE_LOOKUP => (self.op_lookup(&hdr, body, out_buf), "LOOKUP", "meta"),
            FUSE_FORGET => {
                if let Some(f) = read_struct::<FuseForgetIn>(body) {
                    self.inodes.forget(hdr.nodeid, f.nlookup);
                }
                return None;
            }
            FUSE_BATCH_FORGET => {
                if let Some(bf) = read_struct::<FuseBatchForgetIn>(body) {
                    let mut off = std::mem::size_of::<FuseBatchForgetIn>();
                    let step = std::mem::size_of::<FuseForgetOne>();
                    for _ in 0..bf.count {
                        if off + step <= body.len() {
                            if let Some(one) = read_struct::<FuseForgetOne>(&body[off..]) {
                                self.inodes.forget(one.nodeid, one.nlookup);
                            }
                            off += step;
                        }
                    }
                }
                return None;
            }
            FUSE_GETATTR => (self.op_getattr(&hdr, body, out_buf), "GETATTR", "meta"),
            FUSE_SETATTR => (self.op_setattr(&hdr, body, out_buf), "SETATTR", "meta"),
            FUSE_READLINK => (self.op_readlink(&hdr, out_buf), "READLINK", "meta"),
            FUSE_SYMLINK => (self.op_symlink(&hdr, body, out_buf), "SYMLINK", "meta"),
            FUSE_MKNOD => (self.op_mknod(&hdr, body, out_buf), "MKNOD", "meta"),
            FUSE_MKDIR => (self.op_mkdir(&hdr, body, out_buf), "MKDIR", "meta"),
            FUSE_UNLINK => (self.op_unlink(&hdr, body), "UNLINK", "meta"),
            FUSE_RMDIR => (self.op_rmdir(&hdr, body), "RMDIR", "meta"),
            FUSE_RENAME => (self.op_rename(&hdr, body, false), "RENAME", "meta"),
            FUSE_RENAME2 => (self.op_rename(&hdr, body, true), "RENAME2", "meta"),
            FUSE_LINK => (self.op_link(&hdr, body, out_buf), "LINK", "meta"),
            FUSE_OPEN => (self.op_open(&hdr, body, out_buf), "OPEN", "meta"),
            FUSE_CREATE => (self.op_create(&hdr, body, out_buf), "CREATE", "meta"),
            FUSE_READ => {
                let (r, t, spliced) = self.op_read(&hdr, body, out_buf, fuse_fd, splice_pipes);
                already_replied = spliced;
                (r, "READ", t)
            }
            FUSE_WRITE => (self.op_write(&hdr, body, out_buf), "WRITE", "flash"),
            FUSE_STATFS => (self.op_statfs(out_buf), "STATFS", "meta"),
            FUSE_RELEASE => (self.op_release(&hdr, body), "RELEASE", "meta"),
            FUSE_FLUSH => (self.op_flush(&hdr, body), "FLUSH", "meta"),
            FUSE_FSYNC => (self.op_fsync(&hdr, body), "FSYNC", "flash"),
            FUSE_OPENDIR => (self.op_opendir(&hdr, out_buf), "OPENDIR", "meta"),
            FUSE_READDIR => (
                self.op_readdir(&hdr, body, out_buf, false),
                "READDIR",
                "meta",
            ),
            FUSE_READDIRPLUS => (
                self.op_readdir(&hdr, body, out_buf, true),
                "READDIRPLUS",
                "meta",
            ),
            FUSE_RELEASEDIR => (self.op_releasedir(body), "RELEASEDIR", "meta"),
            FUSE_FSYNCDIR => (self.op_fsyncdir(body), "FSYNCDIR", "meta"),
            FUSE_GETXATTR => (self.op_getxattr(&hdr, body, out_buf), "GETXATTR", "meta"),
            FUSE_SETXATTR => (self.op_setxattr(&hdr, body), "SETXATTR", "meta"),
            FUSE_LISTXATTR => (self.op_listxattr(&hdr, body, out_buf), "LISTXATTR", "meta"),
            FUSE_REMOVEXATTR => (self.op_removexattr(&hdr, body), "REMOVEXATTR", "meta"),
            // Delegate ACCESS checks to kernel VFS (`default_permissions`), which evaluates full supplementary groups
            FUSE_ACCESS => (Err(libc::ENOSYS), "ACCESS", "meta"),
            FUSE_FALLOCATE => (self.op_fallocate(&hdr, body), "FALLOCATE", "flash"),
            FUSE_LSEEK => (self.op_lseek(&hdr, body, out_buf), "LSEEK", "meta"),
            FUSE_COPY_FILE_RANGE => (
                self.op_copy_file_range(&hdr, body, out_buf),
                "COPY_FILE_RANGE",
                "flash",
            ),
            FUSE_IOCTL => (self.op_ioctl(&hdr, body, out_buf), "IOCTL", "meta"),
            FUSE_GETLK => (self.op_getlk(&hdr, body, out_buf), "GETLK", "meta"),
            FUSE_SETLK | FUSE_SETLKW => (self.op_setlk(&hdr, body), "SETLK", "meta"),
            FUSE_INTERRUPT => {
                if let Some(intr) = read_struct::<FuseInterruptIn>(body) {
                    self.inodes.locks.interrupt(intr.unique);
                }
                return None;
            }
            FUSE_DESTROY => {
                self.inodes.locks.wake_for_shutdown();
                self.flush_all_writebufs();
                (Ok(()), "DESTROY", "meta")
            }
            _ => (Err(libc::ENOSYS), "UNKNOWN", "meta"),
        };

        if already_replied {
            if let Some(t) = t0 {
                self.maybe_record_trace(t, &hdr, op_name, tier_lbl, 0);
            }
            return None;
        }

        let err = match res {
            Ok(()) => 0,
            Err(e) => {
                out_buf.truncate(std::mem::size_of::<FuseOutHeader>());
                -e.abs()
            }
        };

        if let Some(t) = t0 {
            self.maybe_record_trace(t, &hdr, op_name, tier_lbl, -err);
        }

        let out_hdr = FuseOutHeader {
            len: out_buf.len() as u32,
            error: err,
            unique: hdr.unique,
        };
        out_buf.write_header(&out_hdr);
        Some(out_buf.len())
    }

    fn op_init(&self, body: &[u8], out_buf: &mut AlignedOutBuf) -> Result<(), i32> {
        let init_in = read_struct::<FuseInitIn>(body).ok_or(libc::EINVAL)?;
        let flags2_in = if body.len() >= 20 {
            u32::from_ne_bytes(body[16..20].try_into().unwrap_or([0; 4]))
        } else {
            0
        };

        let want_writeback = self.hot_policy.want_writeback_cache.load(Ordering::Relaxed)
            || std::env::var("ARCIO_WRITEBACK_CACHE")
                .map(|v| v.eq_ignore_ascii_case("true") || v == "1")
                .unwrap_or(false);

        let mut desired_flags = FUSE_ASYNC_READ
            | FUSE_POSIX_LOCKS
            | FUSE_ATOMIC_O_TRUNC
            | FUSE_BIG_WRITES
            | FUSE_SPLICE_WRITE
            | FUSE_SPLICE_MOVE
            | FUSE_SPLICE_READ
            | FUSE_FLOCK_LOCKS
            | FUSE_AUTO_INVAL_DATA
            | FUSE_DO_READDIRPLUS
            | FUSE_READDIRPLUS_AUTO
            | FUSE_ASYNC_DIO
            | FUSE_PARALLEL_DIROPS
            | FUSE_HANDLE_KILLPRIV
            | FUSE_MAX_PAGES
            | FUSE_CACHE_SYMLINKS
            | FUSE_INIT_EXT;
        if want_writeback {
            desired_flags |= FUSE_WRITEBACK_CACHE;
        }

        let granted_flags = init_in.flags & desired_flags;
        self.writeback_enabled.store(
            (granted_flags & FUSE_WRITEBACK_CACHE) != 0,
            Ordering::Relaxed,
        );

        let mut granted_flags2 = 0u32;
        if (granted_flags & FUSE_INIT_EXT) != 0 {
            if (flags2_in & FUSE_PASSTHROUGH_FLAG2) != 0 {
                granted_flags2 |= FUSE_PASSTHROUGH_FLAG2;
                self.passthrough_enabled.store(true, Ordering::Relaxed);
            }
            if (flags2_in & FUSE_OVER_IO_URING_FLAG2) != 0 {
                self.io_uring_supported.store(true, Ordering::Relaxed);
            }
        }

        let init_out = FuseInitOut {
            major: FUSE_KERNEL_VERSION,
            minor: init_in.minor.min(FUSE_KERNEL_MINOR_VERSION),
            max_readahead: init_in.max_readahead.max(16 * 1024 * 1024),
            flags: granted_flags,
            max_background: 256,
            congestion_threshold: 192,
            max_write: 1024 * 1024,
            time_gran: 1,
            max_pages: 256,
            map_alignment: 0,
            flags2: granted_flags2,
            max_stack_depth: if (granted_flags2 & FUSE_PASSTHROUGH_FLAG2) != 0 {
                1
            } else {
                0
            },
            request_timeout: 0,
            unused: [0; 11],
        };

        tracing::info!(
            vol_id = %self.vol_id,
            kernel_minor = init_in.minor,
            writeback = self.writeback_enabled.load(Ordering::Relaxed),
            passthrough = self.passthrough_enabled.load(Ordering::Relaxed),
            io_uring_avail = self.io_uring_supported.load(Ordering::Relaxed),
            max_write = init_out.max_write,
            "FUSE_INIT negotiated"
        );
        out_buf.extend_from_slice(as_bytes(&init_out));
        Ok(())
    }

    fn op_lookup(
        &self,
        hdr: &FuseInHeader,
        body: &[u8],
        out_buf: &mut AlignedOutBuf,
    ) -> Result<(), i32> {
        self.throttle_meta(1);
        let name = cstr_bytes(body);

        if hdr.nodeid == FUSE_ROOT_ID {
            if name == b".arc_stats" {
                let entry = FuseEntryOut {
                    nodeid: ARC_STATS_NODEID,
                    generation: 1,
                    entry_valid: 0,
                    attr_valid: 0,
                    entry_valid_nsec: 0,
                    attr_valid_nsec: 0,
                    attr: self.virtual_stats_attr(),
                };
                out_buf.extend_from_slice(as_bytes(&entry));
                return Ok(());
            }
            if name == b".arc_usrbio" {
                if self.usrbio_bound.load(Ordering::Acquire) {
                    let entry = FuseEntryOut {
                        nodeid: ARC_USRBIO_NODEID,
                        generation: 1,
                        entry_valid: 0,
                        attr_valid: 0,
                        entry_valid_nsec: 0,
                        attr_valid_nsec: 0,
                        attr: self.virtual_usrbio_attr(),
                    };
                    out_buf.extend_from_slice(as_bytes(&entry));
                    return Ok(());
                } else {
                    return Err(libc::ENOENT);
                }
            }
            if name == b".trash" {
                let trash = self.inodes.get(ARC_TRASH_NODEID).ok_or(libc::ENOENT)?;
                let tfd = trash.fd_guard();
                let st = sys::fstat_empty_path(tfd.as_raw_fd())?;
                trash.update_mode_gid(sys::mode_u32(st.st_mode), st.st_gid);
                let entry = FuseEntryOut {
                    nodeid: ARC_TRASH_NODEID,
                    generation: 1,
                    entry_valid: 5,
                    attr_valid: 5,
                    entry_valid_nsec: 0,
                    attr_valid_nsec: 0,
                    attr: self.stat_to_fuse_attr(ARC_TRASH_NODEID, &st, None),
                };
                out_buf.extend_from_slice(as_bytes(&entry));
                return Ok(());
            }
        }

        if name.starts_with(b".arc_tmp.") {
            return Err(libc::ENOENT);
        }

        let sname = StackCStr::from_component(name)?;
        let parent = self.inodes.get(hdr.nodeid).ok_or(libc::ENOENT)?;
        let pfd = parent.fd_guard();

        let st = match sys::fstatat_nofollow(pfd.as_raw_fd(), sname.as_cstr()) {
            Ok(s) => s,
            Err(libc::ENOENT) => {
                let (et, _) = self.ttl_secs(parent.pinned());
                let neg = FuseEntryOut {
                    nodeid: 0,
                    generation: 0,
                    entry_valid: et.min(2),
                    attr_valid: 0,
                    entry_valid_nsec: 0,
                    attr_valid_nsec: 0,
                    attr: FuseAttr::default(),
                };
                out_buf.extend_from_slice(as_bytes(&neg));
                return Ok(());
            }
            Err(e) => return Err(e),
        };

        let is_reg = (st.st_mode & libc::S_IFMT) == libc::S_IFREG;
        let is_zero_reg = is_reg && st.st_size == 0;
        let pinned = parent.pinned();
        let mode_u = sys::mode_u32(st.st_mode);

        #[allow(clippy::unnecessary_cast)]
        let (st_dev, st_ino, st_size) = (st.st_dev as u64, st.st_ino as u64, st.st_size as i64);

        if !is_zero_reg {
            if let Some(ent) = self
                .inodes
                .lookup_existing_by_dev_ino(st_dev, st_ino, mode_u, st.st_gid, st_size, None)
            {
                ent.last_stat_ctime_ns
                    .store(crate::inode::stat_ctime_key(&st), Ordering::Release);
                let (et, at) = self.ttl_secs(ent.pinned() || pinned);
                let mut attr = self.stat_to_fuse_attr(ent.nodeid, &st, None);
                if ent.has_dirty_writebuf.load(Ordering::Acquire) {
                    let known = ent.last_known_size.load(Ordering::Acquire).max(0) as u64;
                    if known > attr.size {
                        attr.size = known;
                        attr.blocks = known.div_ceil(512);
                    }
                }
                let out = FuseEntryOut {
                    nodeid: ent.nodeid,
                    generation: 1,
                    entry_valid: et,
                    attr_valid: at,
                    entry_valid_nsec: 0,
                    attr_valid_nsec: 0,
                    attr,
                };
                out_buf.extend_from_slice(as_bytes(&out));
                return Ok(());
            }
        } else {
            let ctime_key = crate::inode::stat_ctime_key(&st);
            if let Some((ent, cached_tier)) = self
                .inodes
                .lookup_existing_zero_reg_by_ctime(st_dev, st_ino, mode_u, st.st_gid, ctime_key)
            {
                let (et, at) = self.ttl_secs(ent.pinned() || pinned);
                let mut attr = self.stat_to_fuse_attr(ent.nodeid, &st, cached_tier.as_ref());
                Self::apply_dirty_writebuf_size(&ent, &mut attr);
                let out = FuseEntryOut {
                    nodeid: ent.nodeid,
                    generation: 1,
                    entry_valid: et,
                    attr_valid: at,
                    entry_valid_nsec: 0,
                    attr_valid_nsec: 0,
                    attr,
                };
                out_buf.extend_from_slice(as_bytes(&out));
                return Ok(());
            }
        }

        let child_fd = match Self::open_child_opath(pfd.as_raw_fd(), sname.as_cstr()) {
            Ok(fd) => fd,
            Err(libc::ENOENT) => {
                let (et, _) = self.ttl_secs(pinned);
                let neg = FuseEntryOut {
                    nodeid: 0,
                    generation: 0,
                    entry_valid: et.min(2),
                    attr_valid: 0,
                    entry_valid_nsec: 0,
                    attr_valid_nsec: 0,
                    attr: FuseAttr::default(),
                };
                out_buf.extend_from_slice(as_bytes(&neg));
                return Ok(());
            }
            Err(e) => return Err(e),
        };
        let (tier, ctime_ns) = if is_zero_reg {
            let detected = self.detect_tier(child_fd.as_raw_fd(), &st);
            (detected, crate::inode::stat_ctime_key(&st))
        } else {
            (None, 0)
        };
        let stat_ctime = crate::inode::stat_ctime_key(&st);
        let ent = self.inodes.get_or_insert(InodeInsertSpec {
            dev: st_dev,
            ino: st_ino,
            opath_fd: child_fd,
            size: st_size,
            ctime_ns,
            is_trash_tree: parent.is_trash(),
            is_pinned: pinned,
            tier: tier.clone(),
            parent_name: Some((hdr.nodeid, sname.to_cstring())),
        });
        ent.last_stat_ctime_ns.store(stat_ctime, Ordering::Release);
        ent.update_mode_gid(mode_u, st.st_gid);
        if tier.is_some() || (st.st_mode & libc::S_IFMT) == libc::S_IFLNK {
            self.inodes.track_special_parent(&ent, hdr.nodeid, name);
        }
        let (et, at) = self.ttl_secs(pinned);
        let mut attr = self.stat_to_fuse_attr(ent.nodeid, &st, tier.as_ref());
        Self::apply_dirty_writebuf_size(&ent, &mut attr);
        let out = FuseEntryOut {
            nodeid: ent.nodeid,
            generation: 1,
            entry_valid: et,
            attr_valid: at,
            entry_valid_nsec: 0,
            attr_valid_nsec: 0,
            attr,
        };
        out_buf.extend_from_slice(as_bytes(&out));
        Ok(())
    }

    fn op_getattr(
        &self,
        hdr: &FuseInHeader,
        body: &[u8],
        out_buf: &mut AlignedOutBuf,
    ) -> Result<(), i32> {
        self.throttle_meta(1);
        if hdr.nodeid == ARC_STATS_NODEID {
            let out = FuseAttrOut {
                attr_valid: 0,
                attr_valid_nsec: 0,
                dummy: 0,
                attr: self.virtual_stats_attr(),
            };
            out_buf.extend_from_slice(as_bytes(&out));
            return Ok(());
        }
        if hdr.nodeid == ARC_USRBIO_NODEID {
            if !self.usrbio_bound.load(Ordering::Acquire) {
                return Err(libc::ENOENT);
            }
            let out = FuseAttrOut {
                attr_valid: 0,
                attr_valid_nsec: 0,
                dummy: 0,
                attr: self.virtual_usrbio_attr(),
            };
            out_buf.extend_from_slice(as_bytes(&out));
            return Ok(());
        }

        let ga = read_struct::<FuseGetattrIn>(body);
        if let Some(g) = ga {
            if (g.getattr_flags & 1) != 0 {
                if let Some(fh) = self.inodes.files.get(&g.fh) {
                    if let FileHandleKind::Hot { ref fd, .. } = fh.kind {
                        let ent_opt = self.inodes.get(hdr.nodeid);
                        let st = sys::fstat_empty_path(fd.as_raw_fd())?;
                        // Check if this Hot handle's inode was zero-copy cloned into a cold stub
                        let tier = ent_opt.as_ref().and_then(|ent| {
                            if ent.has_tier.load(Ordering::Acquire) {
                                ent.tier.read().clone()
                            } else {
                                None
                            }
                        });
                        let mut attr = self.stat_to_fuse_attr(hdr.nodeid, &st, tier.as_ref());
                        if let Some(ref ent) = ent_opt {
                            if ent.has_dirty_writebuf.load(Ordering::Acquire) {
                                let known =
                                    ent.last_known_size.load(Ordering::Acquire).max(0) as u64;
                                if known > attr.size {
                                    attr.size = known;
                                    attr.blocks = known.div_ceil(512);
                                }
                            }
                        }
                        let (_, at) = self.ttl_secs(false);
                        let out = FuseAttrOut {
                            attr_valid: at,
                            attr_valid_nsec: 0,
                            dummy: 0,
                            attr,
                        };
                        out_buf.extend_from_slice(as_bytes(&out));
                        return Ok(());
                    }
                }
            }
        }

        let ent = self.inodes.get(hdr.nodeid).ok_or(libc::ENOENT)?;
        let mut efd = ent.fd_guard();
        let mut st = sys::fstat_empty_path(efd.as_raw_fd())?;
        // If a peer RWX node (or background warmup) CoW-hydrated this cold stub via renameat2,
        // adopt the live hot inode BEFORE clearing `has_tier` so getattr/open never see a 0B orphan!
        if (ent.has_tier.load(Ordering::Acquire) || ent.had_tier.load(Ordering::Acquire))
            && st.st_nlink == 0
            && !ent.is_unlinked()
        {
            let _hguard = ent.hydrate_lock.lock();
            let cur_efd = ent.fd_guard();
            if let Ok(cur_st) = sys::fstat_empty_path(cur_efd.as_raw_fd()) {
                if cur_st.st_nlink == 0 && self.try_adopt_peer_hydrated_inode(&ent, &cur_st) {
                    efd = ent.fd_guard();
                    st = sys::fstat_empty_path(efd.as_raw_fd())?;
                }
            }
        }
        ent.last_stat_ctime_ns
            .store(crate::inode::stat_ctime_key(&st), Ordering::Release);
        ent.update_mode_gid(sys::mode_u32(st.st_mode), st.st_gid);
        let dirty = ent.has_dirty_writebuf.load(Ordering::Acquire);
        if !dirty {
            #[allow(clippy::unnecessary_cast)]
            ent.last_known_size
                .store(st.st_size as i64, Ordering::Release);
        }
        let tier = if dirty {
            None
        } else {
            self.detect_tier_cached(&ent, efd.as_raw_fd(), &st)
        };
        if !dirty {
            ent.set_tier(tier.clone());
            if tier.is_some() {
                self.track_inode_if_has_parent(&ent);
            } else if (st.st_mode & libc::S_IFMT) != libc::S_IFLNK {
                self.inodes.untrack_special_parent(&ent);
            }
        }
        let (_, at) = self.ttl_secs(ent.pinned());
        let mut attr = self.stat_to_fuse_attr(ent.nodeid, &st, tier.as_ref());
        if dirty {
            let known = ent.last_known_size.load(Ordering::Acquire).max(0) as u64;
            if known > attr.size {
                attr.size = known;
                attr.blocks = known.div_ceil(512);
            }
        }
        let out = FuseAttrOut {
            attr_valid: at,
            attr_valid_nsec: 0,
            dummy: 0,
            attr,
        };
        out_buf.extend_from_slice(as_bytes(&out));
        Ok(())
    }

    fn op_setattr(
        &self,
        hdr: &FuseInHeader,
        body: &[u8],
        out_buf: &mut AlignedOutBuf,
    ) -> Result<(), i32> {
        self.throttle_meta(2);
        if hdr.nodeid == ARC_STATS_NODEID {
            return Err(libc::EACCES);
        }
        if hdr.nodeid == ARC_USRBIO_NODEID {
            if self.usrbio_bound.load(Ordering::Acquire) && hdr.uid == 0 {
                let out = FuseAttrOut {
                    attr_valid: 0,
                    attr_valid_nsec: 0,
                    dummy: 0,
                    attr: self.virtual_usrbio_attr(),
                };
                out_buf.extend_from_slice(as_bytes(&out));
                return Ok(());
            }
            return Err(libc::EACCES);
        }
        let sa = read_struct::<FuseSetattrIn>(body).ok_or(libc::EINVAL)?;
        let ent = self.inodes.get(hdr.nodeid).ok_or(libc::ENOENT)?;
        let mut efd = ent.fd_guard();
        let mut pre_st = sys::fstat_empty_path(efd.as_raw_fd())?;
        if (ent.has_tier.load(Ordering::Acquire) || ent.had_tier.load(Ordering::Acquire))
            && pre_st.st_nlink == 0
            && !ent.is_unlinked()
        {
            let _hguard = ent.hydrate_lock.lock();
            let cur_efd = ent.fd_guard();
            if let Ok(cur_st) = sys::fstat_empty_path(cur_efd.as_raw_fd()) {
                if cur_st.st_nlink == 0 && self.try_adopt_peer_hydrated_inode(&ent, &cur_st) {
                    efd = ent.fd_guard();
                    pre_st = sys::fstat_empty_path(efd.as_raw_fd())?;
                }
            }
        }
        let opath_fd = efd.as_raw_fd();
        let is_symlink = (pre_st.st_mode & libc::S_IFMT) == libc::S_IFLNK;

        // Flush any buffered userspace writes BEFORE mutating owner/mode/timestamps so:
        // 1. `cp -p` / `tar -xf` / `rsync` (`write` -> `futimens` -> `close`) never have their preserved
        //    mtime clobbered by a later `op_flush` pwrite;
        // 2. Returned `FuseAttrOut.attr.size` reflects the real written length instead of 0 (which would
        //    otherwise cause the kernel to truncate cached `i_size` to 0 for `attr_valid=1s`).
        if !is_symlink && ent.has_dirty_writebuf.load(Ordering::Acquire) {
            self.flush_inode_writebuf(&ent)?;
        }
        self.dir_prefetcher
            .invalidate_hot_cached(ent.dev_val(), ent.ino_val());

        // 1. UID / GID
        if (sa.valid & (FATTR_UID | FATTR_GID)) != 0 {
            let uid = if (sa.valid & FATTR_UID) != 0 {
                sa.uid
            } else {
                u32::MAX
            };
            let gid = if (sa.valid & FATTR_GID) != 0 {
                sa.gid
            } else {
                u32::MAX
            };
            let empty = b"\0";
            let ret = unsafe {
                libc::fchownat(
                    opath_fd,
                    empty.as_ptr() as *const libc::c_char,
                    uid,
                    gid,
                    sys::AT_EMPTY_PATH_FLAG | libc::AT_SYMLINK_NOFOLLOW,
                )
            };
            if ret != 0 {
                return Err(sys::last_errno());
            }
        }

        let fh_arc = if (sa.valid & FATTR_FH) != 0 {
            self.inodes.files.get(&sa.fh).map(|v| v.clone())
        } else {
            None
        };
        let fh_hot_fd = fh_arc.as_ref().and_then(|f| match f.kind {
            FileHandleKind::Hot { ref fd, .. } => Some(fd.as_raw_fd()),
            _ => None,
        });

        // 2. MODE (or FATTR_KILL_SUIDGID / POSIX chown SUID/SGID strip)
        if (sa.valid & FATTR_MODE) != 0 {
            if is_symlink {
                return Err(libc::EOPNOTSUPP);
            }
            // Kernel VFS (`default_permissions`) already validated supplementary groups (including K8s fsGroup)
            // for `S_ISGID`; strip only unprivileged `S_ISUID` here so `chmod g+s` works under fsGroup.
            let mut safe_mode = sa.mode & 0o7777;
            if hdr.uid != 0 {
                safe_mode &= !sys::mode_u32(libc::S_ISUID);
            }
            let ret = if let Some(fd) = fh_hot_fd {
                unsafe { libc::fchmod(fd, safe_mode as libc::mode_t) }
            } else {
                let mut pbuf = [0u8; 32];
                let ptr = sys::fmt_proc_fd(opath_fd, &mut pbuf);
                unsafe { libc::chmod(ptr, safe_mode as libc::mode_t) }
            };
            if ret != 0 {
                return Err(sys::last_errno());
            }
        } else if !is_symlink
            && ((sa.valid & FATTR_KILL_SUIDGID) != 0
                || ((sa.valid & (FATTR_UID | FATTR_GID)) != 0
                    && (pre_st.st_mode & libc::S_IFMT) == libc::S_IFREG
                    && (pre_st.st_mode & 0o111) != 0)
                || ((sa.valid & FATTR_SIZE) != 0
                    && hdr.uid != 0
                    && (pre_st.st_mode & libc::S_IFMT) == libc::S_IFREG))
        {
            let mut m = pre_st.st_mode;
            m &= !libc::S_ISUID;
            if (m & libc::S_IXGRP) != 0 {
                m &= !libc::S_ISGID;
            }
            if m != pre_st.st_mode {
                if let Some(fd) = fh_hot_fd {
                    let _ = unsafe { libc::fchmod(fd, m) };
                } else {
                    let mut pbuf = [0u8; 32];
                    let ptr = sys::fmt_proc_fd(opath_fd, &mut pbuf);
                    let _ = unsafe { libc::chmod(ptr, m) };
                }
            }
        }

        // 3. SIZE (truncate) - serialize under per-inode hydrate_lock and drain any buffered writes inside lock
        if (sa.valid & FATTR_SIZE) != 0 {
            if sa.size > (16u64 << 40) {
                return Err(libc::EFBIG);
            }
            let _hguard = ent.hydrate_lock.lock();
            self.flush_inode_writebuf(&ent)?;
            let cur_efd = ent.fd_guard();
            let cur_st = sys::fstat_empty_path(cur_efd.as_raw_fd())?;
            let tier = self.detect_tier(cur_efd.as_raw_fd(), &cur_st);
            #[allow(clippy::unnecessary_cast)]
            let old_size = tier
                .as_ref()
                .map(|t| t.logical_size() as i64)
                .unwrap_or(cur_st.st_size as i64);
            let new_size = sa.size as i64;
            if new_size > old_size {
                self.ensure_quota(new_size - old_size, 0)?;
            }
            if let Some(spec) = tier {
                if new_size == 0 {
                    // Instant zero-download cold truncate: propagate xattr errors & handle trash quota cleanly
                    self.clear_cold_stub_on_truncate(&ent, cur_efd.as_raw_fd(), &spec)?;
                } else {
                    if let Some(fd) = fh_hot_fd {
                        self.hydrate_cold_inode_in_place_locked(&ent, &spec, Some(fd))?;
                        if unsafe { libc::ftruncate(fd, new_size as libc::off_t) } != 0 {
                            return Err(sys::last_errno());
                        }
                    } else {
                        self.hydrate_cold_inode_locked(&ent, &spec)?;
                        let hydrated_efd = ent.fd_guard();
                        let rfd = sys::open_proc_fd_owned(hydrated_efd.as_raw_fd(), libc::O_RDWR)?;
                        if unsafe { libc::ftruncate(rfd.as_raw_fd(), new_size as libc::off_t) } != 0
                        {
                            return Err(sys::last_errno());
                        }
                    }
                    ent.truncate_epoch.fetch_add(1, Ordering::AcqRel);
                    ent.last_known_size.store(new_size, Ordering::Release);
                    let delta = new_size - old_size;
                    self.add_hot_size_delta(ent.is_trash(), delta);
                }
            } else {
                if new_size == 0 {
                    self.clear_stale_tier_xattr_if_nonzero(cur_efd.as_raw_fd(), old_size);
                }
                if let Some(fd) = fh_hot_fd {
                    if unsafe { libc::ftruncate(fd, new_size as libc::off_t) } != 0 {
                        return Err(sys::last_errno());
                    }
                } else {
                    let rfd = sys::open_proc_fd_owned(cur_efd.as_raw_fd(), libc::O_RDWR)?;
                    if unsafe { libc::ftruncate(rfd.as_raw_fd(), new_size as libc::off_t) } != 0 {
                        return Err(sys::last_errno());
                    }
                }
                ent.truncate_epoch.fetch_add(1, Ordering::AcqRel);
                ent.last_known_size.store(new_size, Ordering::Release);
                let delta = new_size - old_size;
                self.add_hot_size_delta(ent.is_trash(), delta);
                self.maybe_unpin_non_root_growth(&ent, hdr.uid, new_size);
            }
        }

        // 4. ATIME / MTIME
        if (sa.valid & (FATTR_ATIME | FATTR_MTIME | FATTR_ATIME_NOW | FATTR_MTIME_NOW)) != 0 {
            let atime = if (sa.valid & FATTR_ATIME_NOW) != 0 {
                libc::timespec {
                    tv_sec: 0,
                    tv_nsec: libc::UTIME_NOW,
                }
            } else if (sa.valid & FATTR_ATIME) != 0 {
                libc::timespec {
                    tv_sec: sa.atime as _,
                    tv_nsec: sa.atimensec as libc::c_long,
                }
            } else {
                libc::timespec {
                    tv_sec: 0,
                    tv_nsec: libc::UTIME_OMIT,
                }
            };
            let mtime = if (sa.valid & FATTR_MTIME_NOW) != 0 {
                libc::timespec {
                    tv_sec: 0,
                    tv_nsec: libc::UTIME_NOW,
                }
            } else if (sa.valid & FATTR_MTIME) != 0 {
                libc::timespec {
                    tv_sec: sa.mtime as _,
                    tv_nsec: sa.mtimensec as libc::c_long,
                }
            } else {
                libc::timespec {
                    tv_sec: 0,
                    tv_nsec: libc::UTIME_OMIT,
                }
            };
            let times = [atime, mtime];
            if is_symlink {
                let pn = ent.parent_name.read().clone();
                if let Some((pid, name)) = pn {
                    if let Some(p_ent) = self.inodes.get(pid) {
                        let pfd = p_ent.fd_guard();
                        // Verify `(pfd, name)` still points to this exact symlink inode before utimensat!
                        let same_ino = sys::fstatat_nofollow(pfd.as_raw_fd(), &name)
                            .map(|cst| {
                                sys::stat_dev(&cst) == ent.dev_val()
                                    && sys::stat_ino(&cst) == ent.ino_val()
                            })
                            .unwrap_or(false);
                        if same_ino {
                            let ret = unsafe {
                                libc::utimensat(
                                    pfd.as_raw_fd(),
                                    name.as_ptr(),
                                    times.as_ptr(),
                                    libc::AT_SYMLINK_NOFOLLOW,
                                )
                            };
                            if ret != 0 {
                                return Err(sys::last_errno());
                            }
                        }
                    }
                }
            } else if let Some(fd) = fh_hot_fd {
                if unsafe { libc::futimens(fd, times.as_ptr()) } != 0 {
                    return Err(sys::last_errno());
                }
            } else {
                let cur_efd = ent.fd_guard();
                let mut pbuf = [0u8; 32];
                let ptr = sys::fmt_proc_fd(cur_efd.as_raw_fd(), &mut pbuf);
                let ret = unsafe { libc::utimensat(libc::AT_FDCWD, ptr, times.as_ptr(), 0) };
                if ret != 0 {
                    return Err(sys::last_errno());
                }
            }
        }

        let final_efd = ent.fd_guard();
        let st = sys::fstat_empty_path(final_efd.as_raw_fd())?;
        ent.update_mode_gid(sys::mode_u32(st.st_mode), st.st_gid);
        let dirty = ent.has_dirty_writebuf.load(Ordering::Acquire);
        let tier = if dirty {
            None
        } else {
            self.detect_tier(final_efd.as_raw_fd(), &st)
        };
        let (_, at) = self.ttl_secs(ent.pinned());
        let mut attr = self.stat_to_fuse_attr(ent.nodeid, &st, tier.as_ref());
        if dirty {
            Self::apply_dirty_writebuf_size(&ent, &mut attr);
        }
        let out = FuseAttrOut {
            attr_valid: at,
            attr_valid_nsec: 0,
            dummy: 0,
            attr,
        };
        out_buf.extend_from_slice(as_bytes(&out));
        Ok(())
    }

    fn op_readlink(&self, hdr: &FuseInHeader, out_buf: &mut AlignedOutBuf) -> Result<(), i32> {
        self.throttle_meta(1);
        let ent = self.inodes.get(hdr.nodeid).ok_or(libc::ENOENT)?;
        let efd = ent.fd_guard();
        let mut buf = [0u8; 4096];
        let empty = b"\0";
        let n = unsafe {
            libc::readlinkat(
                efd.as_raw_fd(),
                empty.as_ptr() as *const libc::c_char,
                buf.as_mut_ptr() as *mut libc::c_char,
                buf.len(),
            )
        };
        if n < 0 {
            return Err(sys::last_errno());
        }
        out_buf.extend_from_slice(&buf[..n as usize]);
        Ok(())
    }

    fn op_symlink(
        &self,
        hdr: &FuseInHeader,
        body: &[u8],
        out_buf: &mut AlignedOutBuf,
    ) -> Result<(), i32> {
        self.throttle_meta(2);
        let (name_b, target_b) = split_two_cstrs(body).ok_or(libc::EINVAL)?;
        if Self::is_reserved_name(hdr.nodeid, name_b) {
            return Err(libc::EPERM);
        }
        let cname = Self::validate_component(name_b)?;
        let ctarget = CString::new(target_b).map_err(|_| libc::EINVAL)?;
        let parent = self.inodes.get(hdr.nodeid).ok_or(libc::ENOENT)?;
        if parent.is_trash() {
            return Err(libc::EPERM);
        }
        self.ensure_quota(0, 1)?;
        let pfd = parent.fd_guard();

        if unsafe { libc::symlinkat(ctarget.as_ptr(), pfd.as_raw_fd(), cname.as_ptr()) } != 0 {
            return Err(sys::last_errno());
        }
        let child_fd = match Self::open_child_opath(pfd.as_raw_fd(), &cname) {
            Ok(fd) => fd,
            Err(e) => {
                let _ = unsafe { libc::unlinkat(pfd.as_raw_fd(), cname.as_ptr(), 0) };
                return Err(e);
            }
        };
        let (gid, _) = self.parent_inherit_gid(&parent, hdr.gid)?;
        if hdr.uid != 0 || gid != 0 {
            let empty = b"\0";
            if unsafe {
                libc::fchownat(
                    child_fd.as_raw_fd(),
                    empty.as_ptr() as *const libc::c_char,
                    hdr.uid,
                    gid,
                    sys::AT_EMPTY_PATH_FLAG | libc::AT_SYMLINK_NOFOLLOW,
                )
            } != 0
            {
                let e = sys::last_errno();
                let _ = unsafe { libc::unlinkat(pfd.as_raw_fd(), cname.as_ptr(), 0) };
                return Err(e);
            }
        }
        let st = sys::fstat_empty_path(child_fd.as_raw_fd())?;
        self.quota.add_inodes(1);

        let pinned = parent.pinned();
        #[allow(clippy::unnecessary_cast)]
        let ent = self.inodes.get_or_insert(InodeInsertSpec {
            dev: st.st_dev as u64,
            ino: st.st_ino as u64,
            opath_fd: child_fd,
            size: st.st_size as i64,
            ctime_ns: 0,
            is_trash_tree: parent.is_trash(),
            is_pinned: pinned,
            tier: None,
            parent_name: Some((hdr.nodeid, cname)),
        });
        ent.update_mode_gid(sys::mode_u32(st.st_mode), st.st_gid);
        self.inodes.track_special_parent(&ent, hdr.nodeid, name_b);
        let (et, at) = self.ttl_secs(ent.pinned());
        let out = FuseEntryOut {
            nodeid: ent.nodeid,
            generation: 1,
            entry_valid: et,
            attr_valid: at,
            entry_valid_nsec: 0,
            attr_valid_nsec: 0,
            attr: self.stat_to_fuse_attr(ent.nodeid, &st, None),
        };
        out_buf.extend_from_slice(as_bytes(&out));
        Ok(())
    }

    fn op_mknod(
        &self,
        hdr: &FuseInHeader,
        body: &[u8],
        out_buf: &mut AlignedOutBuf,
    ) -> Result<(), i32> {
        self.throttle_meta(2);
        let m = read_struct::<FuseMknodIn>(body).ok_or(libc::EINVAL)?;
        let ftype = m.mode & sys::mode_u32(libc::S_IFMT);
        let name = cstr_bytes(&body[std::mem::size_of::<FuseMknodIn>()..]);
        if hdr.nodeid == FUSE_ROOT_ID && name == b".arc_usrbio" {
            if ftype == sys::mode_u32(libc::S_IFSOCK)
                && self.usrbio_binding.load(Ordering::Acquire)
            {
                self.usrbio_bound.store(true, Ordering::Release);
                let out = FuseEntryOut {
                    nodeid: ARC_USRBIO_NODEID,
                    generation: 1,
                    entry_valid: 0,
                    attr_valid: 0,
                    entry_valid_nsec: 0,
                    attr_valid_nsec: 0,
                    attr: self.virtual_usrbio_attr(),
                };
                out_buf.extend_from_slice(as_bytes(&out));
                return Ok(());
            }
            return Err(libc::EPERM);
        }
        if Self::is_reserved_name(hdr.nodeid, name) {
            return Err(libc::EPERM);
        }
        // Security boundary: block char/block device creation inside container PVCs
        if ftype == sys::mode_u32(libc::S_IFCHR) || ftype == sys::mode_u32(libc::S_IFBLK) {
            return Err(libc::EPERM);
        }
        let cname = Self::validate_component(name)?;
        let parent = self.inodes.get(hdr.nodeid).ok_or(libc::ENOENT)?;
        if parent.is_trash() {
            return Err(libc::EPERM);
        }
        self.ensure_quota(0, 1)?;
        let pfd = parent.fd_guard();
        let (gid, _) = self.parent_inherit_gid(&parent, hdr.gid)?;
        let safe_perm = Self::sanitize_create_mode(m.mode, hdr.uid, hdr.gid, gid);
        let create_mode = ftype | safe_perm;

        if unsafe {
            libc::mknodat(
                pfd.as_raw_fd(),
                cname.as_ptr(),
                create_mode as libc::mode_t,
                m.rdev as libc::dev_t,
            )
        } != 0
        {
            return Err(sys::last_errno());
        }

        // Open child via O_PATH|O_NOFOLLOW immediately to avoid path-based TOCTOU on chown/chmod
        let child_fd = match Self::open_child_opath(pfd.as_raw_fd(), &cname) {
            Ok(fd) => fd,
            Err(e) => {
                let _ = unsafe { libc::unlinkat(pfd.as_raw_fd(), cname.as_ptr(), 0) };
                return Err(e);
            }
        };
        let mut st = sys::fstat_empty_path(child_fd.as_raw_fd())?;
        if (st.st_mode & libc::S_IFMT) == libc::S_IFLNK {
            return Err(libc::ELOOP);
        }
        if hdr.uid != 0 || gid != 0 {
            let empty = b"\0";
            if unsafe {
                libc::fchownat(
                    child_fd.as_raw_fd(),
                    empty.as_ptr() as *const libc::c_char,
                    hdr.uid,
                    gid,
                    sys::AT_EMPTY_PATH_FLAG | libc::AT_SYMLINK_NOFOLLOW,
                )
            } != 0
            {
                let e = sys::last_errno();
                let _ = unsafe { libc::unlinkat(pfd.as_raw_fd(), cname.as_ptr(), 0) };
                return Err(e);
            }
        }
        // Apply exact kernel-masked permission bits via verified non-symlink fd (safe against umask & symlink TOCTOU)
        let mut pbuf = [0u8; 32];
        let ptr = sys::fmt_proc_fd(child_fd.as_raw_fd(), &mut pbuf);
        let _ = unsafe { libc::chmod(ptr, safe_perm as libc::mode_t) };
        if let Ok(st2) = sys::fstat_empty_path(child_fd.as_raw_fd()) {
            st = st2;
        }
        self.quota.add_inodes(1);

        let pinned = parent.pinned();
        #[allow(clippy::unnecessary_cast)]
        let ent = self.inodes.get_or_insert(InodeInsertSpec {
            dev: st.st_dev as u64,
            ino: st.st_ino as u64,
            opath_fd: child_fd,
            size: st.st_size as i64,
            ctime_ns: 0,
            is_trash_tree: parent.is_trash(),
            is_pinned: pinned,
            tier: None,
            parent_name: Some((hdr.nodeid, cname)),
        });
        ent.update_mode_gid(sys::mode_u32(st.st_mode), st.st_gid);
        let (et, at) = self.ttl_secs(ent.pinned());
        let out = FuseEntryOut {
            nodeid: ent.nodeid,
            generation: 1,
            entry_valid: et,
            attr_valid: at,
            entry_valid_nsec: 0,
            attr_valid_nsec: 0,
            attr: self.stat_to_fuse_attr(ent.nodeid, &st, None),
        };
        out_buf.extend_from_slice(as_bytes(&out));
        Ok(())
    }

    fn op_mkdir(
        &self,
        hdr: &FuseInHeader,
        body: &[u8],
        out_buf: &mut AlignedOutBuf,
    ) -> Result<(), i32> {
        self.throttle_meta(2);
        let mk = read_struct::<FuseMkdirIn>(body).ok_or(libc::EINVAL)?;
        let name = cstr_bytes(&body[std::mem::size_of::<FuseMkdirIn>()..]);
        if Self::is_reserved_name(hdr.nodeid, name) {
            return Err(libc::EPERM);
        }
        let sname = StackCStr::from_component(name)?;
        let parent = self.inodes.get(hdr.nodeid).ok_or(libc::ENOENT)?;
        if parent.is_trash() {
            return Err(libc::EPERM);
        }
        self.ensure_quota(0, 1)?;
        let pfd = parent.fd_guard();
        let (gid, inherit_sgid) = self.parent_inherit_gid(&parent, hdr.gid)?;
        let mut mode = Self::sanitize_create_mode(mk.mode, hdr.uid, hdr.gid, gid);
        if inherit_sgid {
            mode |= sys::mode_u32(libc::S_ISGID);
        }

        if unsafe {
            libc::mkdirat(
                pfd.as_raw_fd(),
                sname.as_cstr().as_ptr(),
                (mode & 0o777) as libc::mode_t,
            )
        } != 0
        {
            return Err(sys::last_errno());
        }

        // Open real directory fd with O_DIRECTORY | O_NOFOLLOW (completely eliminates symlink-swap chmod!)
        let dir_fd = match sys::openat2_no_symlinks_owned(
            pfd.as_raw_fd(),
            sname.as_cstr(),
            (libc::O_RDONLY | libc::O_DIRECTORY) as u64,
            0,
        ) {
            Ok(fd) => fd,
            Err(e) => {
                let _ = unsafe {
                    libc::unlinkat(
                        pfd.as_raw_fd(),
                        sname.as_cstr().as_ptr(),
                        libc::AT_REMOVEDIR,
                    )
                };
                return Err(e);
            }
        };
        let mut st = sys::fstat_empty_path(dir_fd.as_raw_fd())?;
        let mut need_chmod = (sys::mode_u32(st.st_mode) & 0o7777) != mode;
        if st.st_uid != hdr.uid || st.st_gid != gid {
            if unsafe { libc::fchown(dir_fd.as_raw_fd(), hdr.uid, gid) } != 0 {
                let e = sys::last_errno();
                let _ = unsafe {
                    libc::unlinkat(
                        pfd.as_raw_fd(),
                        sname.as_cstr().as_ptr(),
                        libc::AT_REMOVEDIR,
                    )
                };
                return Err(e);
            }
            st.st_uid = hdr.uid;
            st.st_gid = gid;
            if (mode & 0o6000) != 0 {
                need_chmod = true;
            }
        }
        if need_chmod {
            if unsafe { libc::fchmod(dir_fd.as_raw_fd(), mode as libc::mode_t) } != 0 {
                let e = sys::last_errno();
                let _ = unsafe {
                    libc::unlinkat(
                        pfd.as_raw_fd(),
                        sname.as_cstr().as_ptr(),
                        libc::AT_REMOVEDIR,
                    )
                };
                return Err(e);
            }
            st.st_mode = (st.st_mode & libc::S_IFMT) | (mode as libc::mode_t);
        }
        let child_opath =
            sys::open_proc_fd_owned(dir_fd.as_raw_fd(), sys::O_PATH_FLAG).unwrap_or(dir_fd);
        self.quota.add_inodes(1);

        let pinned = parent.pinned();
        #[allow(clippy::unnecessary_cast)]
        let ent = self.inodes.get_or_insert(InodeInsertSpec {
            dev: st.st_dev as u64,
            ino: st.st_ino as u64,
            opath_fd: child_opath,
            size: st.st_size as i64,
            ctime_ns: 0,
            is_trash_tree: parent.is_trash(),
            is_pinned: pinned,
            tier: None,
            parent_name: Some((hdr.nodeid, sname.to_cstring())),
        });
        ent.update_mode_gid(sys::mode_u32(st.st_mode), st.st_gid);
        let (et, at) = self.ttl_secs(ent.pinned());
        let out = FuseEntryOut {
            nodeid: ent.nodeid,
            generation: 1,
            entry_valid: et,
            attr_valid: at,
            entry_valid_nsec: 0,
            attr_valid_nsec: 0,
            attr: self.stat_to_fuse_attr(ent.nodeid, &st, None),
        };
        out_buf.extend_from_slice(as_bytes(&out));
        Ok(())
    }

    fn op_unlink(&self, hdr: &FuseInHeader, body: &[u8]) -> Result<(), i32> {
        self.throttle_meta(2);
        let name = cstr_bytes(body);
        if hdr.nodeid == FUSE_ROOT_ID && (name == b".arc_stats" || name == b".trash") {
            return Err(libc::EPERM);
        }
        if hdr.nodeid == FUSE_ROOT_ID && name == b".arc_usrbio" {
            if self.usrbio_binding.load(Ordering::Acquire) || hdr.uid == 0 {
                self.usrbio_bound.store(false, Ordering::Release);
                return Ok(());
            }
            return Err(libc::EPERM);
        }
        let sname = StackCStr::from_component(name)?;
        let parent = self.inodes.get(hdr.nodeid).ok_or(libc::ENOENT)?;
        let pfd = parent.fd_guard();

        let mut st = sys::fstatat_nofollow(pfd.as_raw_fd(), sname.as_cstr())?;
        if (st.st_mode & libc::S_IFMT) == libc::S_IFDIR {
            return Err(libc::EISDIR);
        }

        // Preserve POSIX open-unlinked semantics & drain any pending write-behind bytes on tracked inode
        #[allow(clippy::unnecessary_cast)]
        let tracked = self
            .inodes
            .find_by_dev_ino(st.st_dev as u64, st.st_ino as u64);
        if let Some(ref ent) = tracked {
            self.dir_prefetcher
                .invalidate_hot_cached(ent.dev_val(), ent.ino_val());
            if ent.has_dirty_writebuf.load(Ordering::Acquire) {
                let _ = self.flush_inode_writebuf(ent);
                // Re-stat AFTER flushing writebuf so st.st_size & is_zero_reg are authoritative (prevents quota leak!)
                if let Ok(fresh_st) = sys::fstatat_nofollow(pfd.as_raw_fd(), sname.as_cstr()) {
                    st = fresh_st;
                }
            }
            ent.materialize_ro_before_unlink();
        }

        let is_reg = (st.st_mode & libc::S_IFMT) == libc::S_IFREG;
        let is_zero_reg = is_reg && st.st_size == 0;
        // Authoritative ctime match on a tracked non-tiered 0B file guarantees no `user.arc.tier` xattr was set
        // (tiering always invokes fsetxattr which advances st_ctime), unlocking the 2-syscall hot unlink fast path!
        let known_hot_zero = is_zero_reg
            && tracked.as_ref().is_some_and(|e| {
                !e.has_tier.load(Ordering::Acquire)
                    && e.cached_ctime_ns.load(Ordering::Acquire)
                        == crate::inode::stat_ctime_key(&st)
            });
        let trash_days = self.hot_policy.trash_days.load(Ordering::Relaxed);
        let trash_min_age_secs = self.hot_policy.trash_min_age_secs.load(Ordering::Relaxed);
        let count_trash_in_quota = self.hot_policy.count_trash_in_quota.load(Ordering::Relaxed);

        let should_trash = if !parent.is_trash()
            && trash_days > 0
            && st.st_nlink == 1
            && (st.st_mode & libc::S_IFMT) == libc::S_IFREG
            && !tracked.as_ref().is_some_and(|e| e.has_open_handles())
        {
            let now = now_secs();
            let file_age = now.saturating_sub(st.st_mtime.max(0) as u64);
            file_age >= trash_min_age_secs
                && !name.ends_with(b".tmp")
                && !name.ends_with(b".lock")
                && !name.starts_with(b".arc_tmp.")
        } else {
            false
        };

        // Ultra-fast 2-syscall hot unlink path (fstatat + unlinkat) for single-link hot files & verified 0B hot files!
        if !should_trash && st.st_nlink == 1 && (!is_zero_reg || known_hot_zero) {
            if unsafe { libc::unlinkat(pfd.as_raw_fd(), sname.as_cstr().as_ptr(), 0) } != 0 {
                return Err(sys::last_errno());
            }
            // Verify post-unlink st_nlink == 0 on tracked inodes so a racing `link()` cannot trigger premature quota credit
            let final_link = tracked
                .as_ref()
                .and_then(|ent| {
                    let efd = ent.fd_guard();
                    sys::fstat_empty_path(efd.as_raw_fd()).ok()
                })
                .map(|pst| pst.st_nlink == 0)
                .unwrap_or(true);
            if !final_link {
                return Ok(());
            }
            if let Some(ref ent) = tracked {
                self.inodes.untrack_special_parent(ent);
            }
            let credit_now = !is_reg
                || tracked
                    .as_ref()
                    .map(|e| e.mark_unlinked_and_check_immediate_credit())
                    .unwrap_or(true);
            if credit_now {
                #[allow(clippy::unnecessary_cast)]
                let logical_sz = if is_reg { st.st_size.max(0) as i64 } else { 0 };
                self.quota.add_inodes(-1);
                if logical_sz > 0 {
                    self.add_hot_size_delta(parent.is_trash(), -logical_sz);
                }
            }
            return Ok(());
        }

        // Open child O_PATH fd BEFORE unlink for cold stubs, hardlinks (`st_nlink > 1`), or trash moves
        let child_fd = Self::open_child_opath(pfd.as_raw_fd(), sname.as_cstr())?;
        let tier = if is_zero_reg {
            self.detect_tier(child_fd.as_raw_fd(), &st)
        } else {
            None
        };

        #[allow(clippy::unnecessary_cast)]
        let logical_sz = if is_reg {
            tier.as_ref()
                .map(|t| t.logical_size() as i64)
                .unwrap_or(st.st_size.max(0) as i64)
        } else {
            0
        };

        if should_trash {
            if let Some(trash_ent) = self.inodes.get(ARC_TRASH_NODEID) {
                let trash_fd = trash_ent.fd_guard();
                let name_str = String::from_utf8_lossy(name);
                let bucket = Utc::now().format("%Y-%m-%d-%H").to_string();
                let owner_name = format!("u_{}", st.st_uid);
                if let (Ok(c_bucket), Ok(c_owner)) = (
                    CString::new(bucket.as_bytes()),
                    CString::new(owner_name.as_bytes()),
                ) {
                    // Strictly dirfd-confined mkdirat + O_DIRECTORY|O_NOFOLLOW openat2 (no path-based symlink TOCTOU)
                    if unsafe { libc::mkdirat(trash_fd.as_raw_fd(), c_bucket.as_ptr(), 0o755) } == 0
                    {
                        self.quota.add_inodes(1);
                    }
                    if let Ok(bucket_fd) = sys::openat2_no_symlinks_owned(
                        trash_fd.as_raw_fd(),
                        &c_bucket,
                        (libc::O_RDONLY | libc::O_DIRECTORY) as u64,
                        0,
                    ) {
                        unsafe {
                            let _ = libc::fchmod(bucket_fd.as_raw_fd(), 0o755);
                        }
                        if unsafe { libc::mkdirat(bucket_fd.as_raw_fd(), c_owner.as_ptr(), 0o700) }
                            == 0
                        {
                            self.quota.add_inodes(1);
                        }
                        if let Ok(owner_fd) = sys::openat2_no_symlinks_owned(
                            bucket_fd.as_raw_fd(),
                            &c_owner,
                            (libc::O_RDONLY | libc::O_DIRECTORY) as u64,
                            0,
                        ) {
                            // Apply ownership & 0o700 mode on verified O_NOFOLLOW dirfd
                            unsafe {
                                let _ = libc::fchown(owner_fd.as_raw_fd(), st.st_uid, st.st_gid);
                                let _ = libc::fchmod(owner_fd.as_raw_fd(), 0o700);
                            }
                            let short_id = &Uuid::new_v4().simple().to_string()[..8];
                            // Safe UTF-8 truncation so filenames > 246 bytes never fail ENAMETOOLONG into physical unlink
                            let base_trunc = truncate_utf8_bytes(&name_str, 240);
                            let dst_name = format!("{}.{}", base_trunc, short_id);
                            if let Ok(c_dst_name) = CString::new(dst_name.as_bytes()) {
                                if sys::renameat2(
                                    pfd.as_raw_fd(),
                                    sname.as_cstr(),
                                    owner_fd.as_raw_fd(),
                                    &c_dst_name,
                                    0,
                                )
                                .is_ok()
                                {
                                    #[allow(clippy::unnecessary_cast)]
                                    if let Some(ent) = self
                                        .inodes
                                        .find_by_dev_ino(st.st_dev as u64, st.st_ino as u64)
                                    {
                                        self.inodes.untrack_special_parent(&ent);
                                        *ent.parent_name.write() = None;
                                        ent.set_trash(true);
                                    }
                                    self.quota.add_trash(logical_sz);
                                    if !count_trash_in_quota {
                                        self.quota.add_logical(-logical_sz);
                                    }
                                    return Ok(());
                                }
                            }
                        }
                    }
                }
            }
        }

        // Physical unlink
        if unsafe { libc::unlinkat(pfd.as_raw_fd(), sname.as_cstr().as_ptr(), 0) } != 0 {
            return Err(sys::last_errno());
        }
        // Authoritative post-unlink st_nlink check via pre-unlink O_PATH fd
        let final_link = sys::fstat_empty_path(child_fd.as_raw_fd())
            .map(|pst| pst.st_nlink == 0)
            .unwrap_or(st.st_nlink <= 1);
        if final_link {
            if let Some(ref ent) = tracked {
                self.inodes.untrack_special_parent(ent);
            }
            // Defer quota & S3 blob refcount decrement until last open FD closes (including ColdRead!)
            let credit_now = !is_reg
                || tracked
                    .as_ref()
                    .map(|e| e.mark_unlinked_and_check_immediate_credit())
                    .unwrap_or(true);
            if credit_now {
                self.quota.add_inodes(-1);
                if let Some(spec) = tier {
                    self.add_cold_size_delta(parent.is_trash(), -logical_sz);
                    if let Some(bid) = spec.managed_blob_id() {
                        let _ = self.ledger.append_ref_delta(
                            self.storage_id(),
                            &self.node_name,
                            bid,
                            -(spec.ref_len() as i64),
                        );
                    }
                } else if logical_sz > 0 {
                    self.add_hot_size_delta(parent.is_trash(), -logical_sz);
                }
            }
        }
        Ok(())
    }

    fn op_rmdir(&self, hdr: &FuseInHeader, body: &[u8]) -> Result<(), i32> {
        self.throttle_meta(2);
        let name = cstr_bytes(body);
        if hdr.nodeid == FUSE_ROOT_ID && name == b".trash" {
            return Err(libc::EPERM);
        }
        let sname = StackCStr::from_component(name)?;
        let parent = self.inodes.get(hdr.nodeid).ok_or(libc::ENOENT)?;
        let pfd = parent.fd_guard();
        if unsafe {
            libc::unlinkat(
                pfd.as_raw_fd(),
                sname.as_cstr().as_ptr(),
                libc::AT_REMOVEDIR,
            )
        } != 0
        {
            return Err(sys::last_errno());
        }
        self.quota.add_inodes(-1);
        Ok(())
    }

    fn op_rename(&self, hdr: &FuseInHeader, body: &[u8], is_v2: bool) -> Result<(), i32> {
        self.throttle_meta(2);
        let (newdir_id, flags, names_slice) = if is_v2 {
            let r = read_struct::<FuseRename2In>(body).ok_or(libc::EINVAL)?;
            (
                r.newdir,
                r.flags,
                &body[std::mem::size_of::<FuseRename2In>()..],
            )
        } else {
            let r = read_struct::<FuseRenameIn>(body).ok_or(libc::EINVAL)?;
            (r.newdir, 0u32, &body[std::mem::size_of::<FuseRenameIn>()..])
        };

        let (old_b, new_b) = split_two_cstrs(names_slice).ok_or(libc::EINVAL)?;
        if Self::is_reserved_name(hdr.nodeid, old_b) || Self::is_reserved_name(newdir_id, new_b) {
            return Err(libc::EPERM);
        }
        let s_old = StackCStr::from_component(old_b)?;
        let s_new = StackCStr::from_component(new_b)?;
        let old_parent = self.inodes.get(hdr.nodeid).ok_or(libc::ENOENT)?;
        let new_parent = self.inodes.get(newdir_id).ok_or(libc::ENOENT)?;
        let old_pfd = old_parent.fd_guard();
        let new_pfd = new_parent.fd_guard();

        const RENAME_EXCHANGE_FLAG: u32 = 2;
        let is_exchange = (flags & RENAME_EXCHANGE_FLAG) != 0;
        let crossing_trash = old_parent.is_trash() != new_parent.is_trash();
        if crossing_trash && (flags & !sys::RENAME_NOREPLACE_FLAG) != 0 {
            // Allow plain rename (`flags == 0`) and `RENAME_NOREPLACE` (used by GNU `mv` for O(1) trash restore);
            // disallow `RENAME_EXCHANGE` / `RENAME_WHITEOUT` across `/.trash` boundary to prevent quota & subtree drift.
            return Err(libc::EXDEV);
        }
        let same_dir = hdr.nodeid == newdir_id;

        // Fast-path 1-syscall non-overwriting rename via RENAME_NOREPLACE (auto-disables if backing FS returns EINVAL/ENOSYS)
        if flags == 0 && !crossing_trash && self.noreplace_supported.load(Ordering::Relaxed) {
            match sys::renameat2(
                old_pfd.as_raw_fd(),
                s_old.as_cstr(),
                new_pfd.as_raw_fd(),
                s_new.as_cstr(),
                sys::RENAME_NOREPLACE_FLAG,
            ) {
                Ok(()) => {
                    if same_dir {
                        self.inodes
                            .rename_special_parent(hdr.nodeid, old_b, newdir_id, new_b);
                    } else if let Ok(st) = sys::fstatat_nofollow(new_pfd.as_raw_fd(), s_new.as_cstr())
                    {
                        #[allow(clippy::unnecessary_cast)]
                        if let Some(ent) = self
                            .inodes
                            .find_by_dev_ino(st.st_dev as u64, st.st_ino as u64)
                        {
                            if ent.is_special_parent.load(Ordering::Acquire) {
                                self.inodes.track_special_parent(&ent, newdir_id, new_b);
                            }
                            *ent.parent_name.write() = Some((newdir_id, s_new.to_cstring()));
                            ent.set_trash(new_parent.is_trash());
                        }
                    }
                    return Ok(());
                }
                Err(libc::EEXIST) => {}
                Err(libc::EINVAL | libc::ENOSYS | libc::EOPNOTSUPP) => {
                    self.noreplace_supported.store(false, Ordering::Relaxed);
                }
                Err(e) => return Err(e),
            }
        }

        let moving_src = if crossing_trash {
            let mut s = sys::fstatat_nofollow(old_pfd.as_raw_fd(), s_old.as_cstr())?;
            if (s.st_mode & libc::S_IFMT) == libc::S_IFDIR || s.st_nlink > 1 {
                // Disallow moving directory subtrees or hardlinked files across /.trash boundary
                // (prevents recursive or multi-link quota double-accounting drift)
                return Err(libc::EXDEV);
            }
            #[allow(clippy::unnecessary_cast)]
            if let Some(tracked) = self
                .inodes
                .find_by_dev_ino(s.st_dev as u64, s.st_ino as u64)
            {
                if tracked.has_dirty_writebuf.load(Ordering::Acquire) {
                    let _ = self.flush_inode_writebuf(&tracked);
                    if let Ok(fresh_s) = sys::fstatat_nofollow(old_pfd.as_raw_fd(), s_old.as_cstr())
                    {
                        s = fresh_s;
                    }
                }
            }
            let tier = if (s.st_mode & libc::S_IFMT) == libc::S_IFREG && s.st_size == 0 {
                Self::open_child_opath(old_pfd.as_raw_fd(), s_old.as_cstr())
                    .ok()
                    .and_then(|fd| self.detect_tier(fd.as_raw_fd(), &s))
            } else {
                None
            };
            // Restoring from /.trash back to live data when trash is excluded from logical quota
            // MUST enforce logical quota before moving!
            if old_parent.is_trash()
                && !new_parent.is_trash()
                && !self.hot_policy.count_trash_in_quota.load(Ordering::Relaxed)
                && (s.st_mode & libc::S_IFMT) == libc::S_IFREG
            {
                #[allow(clippy::unnecessary_cast)]
                let sz = tier
                    .as_ref()
                    .map(|t| t.logical_size() as i64)
                    .unwrap_or(s.st_size.max(0) as i64);
                if sz > 0 {
                    self.ensure_quota(sz, 0)?;
                }
            }
            Some((s, tier))
        } else {
            None
        };

        // Open overwritten target O_PATH before rename so we can verify post-rename st_nlink == 0
        let overwritten = if flags == 0 {
            Self::open_child_opath(new_pfd.as_raw_fd(), s_new.as_cstr())
                .ok()
                .and_then(|fd| {
                    let mut s = sys::fstat_empty_path(fd.as_raw_fd()).ok()?;
                    #[allow(clippy::unnecessary_cast)]
                    let tracked_ow = self
                        .inodes
                        .find_by_dev_ino(s.st_dev as u64, s.st_ino as u64);
                    if let Some(ref tracked) = tracked_ow {
                        if tracked.has_dirty_writebuf.load(Ordering::Acquire) {
                            let _ = self.flush_inode_writebuf(tracked);
                            if let Ok(fresh_s) = sys::fstat_empty_path(fd.as_raw_fd()) {
                                s = fresh_s;
                            }
                        }
                        tracked.materialize_ro_before_unlink();
                    }
                    let tier = if (s.st_mode & libc::S_IFMT) == libc::S_IFREG && s.st_size == 0 {
                        self.detect_tier(fd.as_raw_fd(), &s)
                    } else {
                        None
                    };
                    Some((fd, s, tier, tracked_ow))
                })
        } else {
            None
        };

        sys::renameat2(
            old_pfd.as_raw_fd(),
            s_old.as_cstr(),
            new_pfd.as_raw_fd(),
            s_new.as_cstr(),
            flags,
        )?;

        // Update cached parent_name & is_trash_tree on the moved (or exchanged) inodes if tracked.
        if is_exchange {
            for (dir_id, dir_fd, sname, bname, is_trash) in [
                (
                    newdir_id,
                    new_pfd.as_raw_fd(),
                    s_new.as_cstr(),
                    new_b,
                    new_parent.is_trash(),
                ),
                (
                    hdr.nodeid,
                    old_pfd.as_raw_fd(),
                    s_old.as_cstr(),
                    old_b,
                    old_parent.is_trash(),
                ),
            ] {
                if let Ok(st) = sys::fstatat_nofollow(dir_fd, sname) {
                    #[allow(clippy::unnecessary_cast)]
                    if let Some(ent) = self
                        .inodes
                        .find_by_dev_ino(st.st_dev as u64, st.st_ino as u64)
                    {
                        if ent.is_special_parent.load(Ordering::Acquire) {
                            self.inodes.track_special_parent(&ent, dir_id, bname);
                        } else {
                            *ent.parent_name.write() = Some((dir_id, sname.to_owned()));
                        }
                        ent.set_trash(is_trash);
                    }
                }
            }
        } else if same_dir && !crossing_trash {
            self.inodes
                .rename_special_parent(hdr.nodeid, old_b, newdir_id, new_b);
        } else if let Ok(st) = sys::fstatat_nofollow(new_pfd.as_raw_fd(), s_new.as_cstr()) {
            #[allow(clippy::unnecessary_cast)]
            if let Some(ent) = self
                .inodes
                .find_by_dev_ino(st.st_dev as u64, st.st_ino as u64)
            {
                if ent.is_special_parent.load(Ordering::Acquire) {
                    self.inodes.track_special_parent(&ent, newdir_id, new_b);
                } else {
                    *ent.parent_name.write() = Some((newdir_id, s_new.to_cstring()));
                }
                ent.set_trash(new_parent.is_trash());
            }
        }

        // Reconcile overwritten file or empty-directory quota/blob refcount only if final link vanished
        if let Some((ofd, ost, otier, tracked_ow)) = overwritten {
            let final_link = sys::fstat_empty_path(ofd.as_raw_fd())
                .map(|pst| pst.st_nlink == 0)
                .unwrap_or(ost.st_nlink <= 1);
            if final_link {
                if let Some(ref ow) = tracked_ow {
                    self.inodes.untrack_special_parent(ow);
                }
                if (ost.st_mode & libc::S_IFMT) == libc::S_IFDIR {
                    self.quota.add_inodes(-1);
                } else {
                    let is_reg = (ost.st_mode & libc::S_IFMT) == libc::S_IFREG;
                    let credit_now = !is_reg
                        || tracked_ow
                            .as_ref()
                            .map(|e| e.mark_unlinked_and_check_immediate_credit())
                            .unwrap_or(true);
                    if credit_now {
                        #[allow(clippy::unnecessary_cast)]
                        let sz = if is_reg {
                            otier
                                .as_ref()
                                .map(|t| t.logical_size() as i64)
                                .unwrap_or(ost.st_size.max(0) as i64)
                        } else {
                            0
                        };
                        self.quota.add_inodes(-1);
                        if let Some(spec) = otier {
                            self.add_cold_size_delta(new_parent.is_trash(), -sz);
                            if let Some(bid) = spec.managed_blob_id() {
                                let _ = self.ledger.append_ref_delta(
                                    self.storage_id(),
                                    &self.node_name,
                                    bid,
                                    -(spec.ref_len() as i64),
                                );
                            }
                        } else if sz > 0 {
                            self.add_hot_size_delta(new_parent.is_trash(), -sz);
                        }
                    }
                }
            }
        }

        // Reconcile trash restore/move delta
        if let Some((mst, mtier)) = moving_src {
            let is_reg = (mst.st_mode & libc::S_IFMT) == libc::S_IFREG;
            #[allow(clippy::unnecessary_cast)]
            let sz = if is_reg {
                mtier
                    .as_ref()
                    .map(|t| t.logical_size() as i64)
                    .unwrap_or(mst.st_size.max(0) as i64)
            } else {
                0
            };
            let count_trash = self.hot_policy.count_trash_in_quota.load(Ordering::Relaxed);
            if old_parent.is_trash() && !new_parent.is_trash() {
                self.quota.add_trash(-sz);
                if !count_trash {
                    self.quota.add_logical(sz);
                }
            } else if !old_parent.is_trash() && new_parent.is_trash() {
                self.quota.add_trash(sz);
                if !count_trash {
                    self.quota.add_logical(-sz);
                }
            }
        }
        Ok(())
    }

    fn op_link(
        &self,
        hdr: &FuseInHeader,
        body: &[u8],
        out_buf: &mut AlignedOutBuf,
    ) -> Result<(), i32> {
        self.throttle_meta(2);
        let l = read_struct::<FuseLinkIn>(body).ok_or(libc::EINVAL)?;
        let name = cstr_bytes(&body[std::mem::size_of::<FuseLinkIn>()..]);
        if Self::is_reserved_name(hdr.nodeid, name) {
            return Err(libc::EPERM);
        }
        let cname = Self::validate_component(name)?;
        let old_ent = self.inodes.get(l.oldnodeid).ok_or(libc::ENOENT)?;
        let new_parent = self.inodes.get(hdr.nodeid).ok_or(libc::ENOENT)?;
        if new_parent.is_trash() {
            return Err(libc::EPERM);
        }
        if old_ent.is_trash() != new_parent.is_trash() {
            return Err(libc::EXDEV);
        }
        let old_fd = old_ent.fd_guard();
        let new_pfd = new_parent.fd_guard();

        if !self.inodes.try_bump_lookup(&old_ent) {
            return Err(libc::ENOENT);
        }
        if let Err(e) = sys::link_fd_at(old_fd.as_raw_fd(), new_pfd.as_raw_fd(), &cname) {
            self.inodes.forget(old_ent.nodeid, 1);
            return Err(e);
        }

        let st = match sys::fstat_empty_path(old_fd.as_raw_fd()) {
            Ok(s) => s,
            Err(e) => {
                self.inodes.forget(old_ent.nodeid, 1);
                return Err(e);
            }
        };
        let dirty = old_ent.has_dirty_writebuf.load(Ordering::Acquire);
        let tier = if dirty {
            None
        } else {
            self.detect_tier(old_fd.as_raw_fd(), &st)
        };
        let (et, at) = self.ttl_secs(old_ent.pinned());
        let mut attr = self.stat_to_fuse_attr(old_ent.nodeid, &st, tier.as_ref());
        if dirty {
            Self::apply_dirty_writebuf_size(&old_ent, &mut attr);
        }
        let out = FuseEntryOut {
            nodeid: old_ent.nodeid,
            generation: 1,
            entry_valid: et,
            attr_valid: at,
            entry_valid_nsec: 0,
            attr_valid_nsec: 0,
            attr,
        };
        out_buf.extend_from_slice(as_bytes(&out));
        Ok(())
    }

    fn open_hot_backing_fd(&self, opath_fd: RawFd, req_flags: u32) -> Result<OwnedFd, i32> {
        let flags = (req_flags as i32)
            & !(libc::O_CREAT | libc::O_EXCL | libc::O_NOCTTY | libc::O_TRUNC | libc::O_APPEND);
        // Upgrade O_WRONLY to O_RDWR whenever writeback cache OR S3 tiering is enabled so:
        // 1. Kernel writeback RMW pages can read back;
        // 2. Linux `F_OFD_SETLK(F_RDLCK)` (which requires O_RDONLY or O_RDWR) never fails EBADF!
        if (self.writeback_enabled.load(Ordering::Relaxed) || self.s3.is_some())
            && (flags & libc::O_ACCMODE) == libc::O_WRONLY
        {
            if let Ok(fd) =
                sys::open_proc_fd_owned(opath_fd, (flags & !libc::O_ACCMODE) | libc::O_RDWR)
            {
                return Ok(fd);
            }
        }
        sys::open_proc_fd_owned(opath_fd, flags)
    }

    fn maybe_activate_passthrough(
        &self,
        ent: &InodeEntry,
        backing_fd: RawFd,
        is_write: bool,
        req_flags: u32,
    ) -> (u32, i32, bool) {
        let pt_avail = self.passthrough_enabled.load(Ordering::Relaxed);
        let wb_on = self.writeback_enabled.load(Ordering::Relaxed);
        let is_odirect = sys::is_o_direct(req_flags);
        let is_append = ((req_flags as i32) & libc::O_APPEND) != 0;
        let acc = (req_flags as i32) & libc::O_ACCMODE;
        let stream_direct = self.hot_policy.stream_direct.load(Ordering::Relaxed);
        let wronly_dio = self.wronly_direct_io.load(Ordering::Relaxed) && acc == libc::O_WRONLY;

        // Do NOT set FOPEN_NOFLUSH on regular file handles: suppressing FUSE_FLUSH prevents POSIX
        // `fcntl(F_SETLK, F_RDLCK)` locks from being released on `close()`!
        let mut open_flags = if is_write {
            if is_odirect {
                if is_append {
                    FOPEN_KEEP_CACHE
                } else {
                    FOPEN_KEEP_CACHE | FOPEN_PARALLEL_DIRECT_WRITES
                }
            } else if !pt_avail && !wb_on && (stream_direct || wronly_dio) {
                // 3FS-inspired FUSE page-cache bypass: skips `fuse_fill_write_pages` (256x 4KB alloc + Copy #1)
                // while backing GPFS fd stays buffered + async writebuf. Safe for O_WRONLY (Linux forbids mmap
                // on O_WRONLY with -EACCES) and per-PVC `io-profile: stream-direct` mounts.
                if is_append {
                    FOPEN_DIRECT_IO
                } else {
                    FOPEN_DIRECT_IO | FOPEN_PARALLEL_DIRECT_WRITES
                }
            } else {
                FOPEN_KEEP_CACHE
            }
        } else if !pt_avail && !wb_on && stream_direct && !is_odirect {
            FOPEN_DIRECT_IO
        } else {
            FOPEN_KEEP_CACHE
        };
        if !pt_avail {
            return (open_flags, 0, false);
        }
        // Flush any pending userspace writebuf BEFORE handing backing_fd directly to kernel passthrough
        if ent.has_dirty_writebuf.load(Ordering::Acquire)
            && (self.flush_inode_writebuf(ent).is_err()
                || ent.has_dirty_writebuf.load(Ordering::Acquire))
        {
            return (open_flags, 0, false);
        }
        // Only activate writable Passthrough when quota is unlimited OR comfortably below tightening zone
        // (prevents unthrottled single-fd quota bypass under strict quotas).
        let unthrottled = if is_write {
            self.hot_policy.write_bw.load(Ordering::Relaxed) == 0
                && self.hot_policy.data_iops.load(Ordering::Relaxed) == 0
        } else {
            self.hot_policy.read_bw.load(Ordering::Relaxed) == 0
                && self.hot_policy.data_iops.load(Ordering::Relaxed) == 0
        };
        let logical_quota = self.hot_policy.logical_quota.load(Ordering::Relaxed);
        let quota_headroom = !is_write
            || (logical_quota <= 0
                || !self.quota.is_in_tightening_zone(
                    logical_quota,
                    self.hot_policy.passthrough_margin.load(Ordering::Relaxed),
                ));
        if unthrottled && quota_headroom {
            let mfd = self.master_fuse_fd.load(Ordering::Acquire) as RawFd;
            if mfd > 0 {
                match sys::fuse_backing_open(mfd, backing_fd) {
                    Ok(bid) => {
                        open_flags |= FOPEN_PASSTHROUGH;
                        return (open_flags, bid, is_write);
                    }
                    Err(e) => {
                        if e == libc::ELOOP || e == libc::EINVAL || e == libc::EOPNOTSUPP {
                            self.passthrough_enabled.store(false, Ordering::Relaxed);
                        }
                    }
                }
            }
        }
        (open_flags, 0, false)
    }

    fn precompute_cold_s3_key(&self, spec: &TierSpec) -> Option<Arc<str>> {
        let s3 = self.s3.as_ref()?;
        match spec {
            TierSpec::Large { blob_id, .. } => s3
                .volume_large_key(self.storage_id(), blob_id)
                .ok()
                .map(Arc::<str>::from),
            TierSpec::Pack { pack_id, .. } => s3
                .volume_pack_key(self.storage_id(), pack_id)
                .ok()
                .map(Arc::<str>::from),
            TierSpec::External { .. } => None,
        }
    }

    fn op_open(
        &self,
        hdr: &FuseInHeader,
        body: &[u8],
        out_buf: &mut AlignedOutBuf,
    ) -> Result<(), i32> {
        self.throttle_meta(1);
        let open_in = read_struct::<FuseOpenIn>(body).ok_or(libc::EINVAL)?;

        if hdr.nodeid == ARC_STATS_NODEID {
            let acc = (open_in.flags as i32) & libc::O_ACCMODE;
            if acc != libc::O_RDONLY {
                return Err(libc::EACCES);
            }
            let snap = self.build_virtual_stats();
            let fh = self.inodes.alloc_fh();
            self.inodes.files.insert(
                fh,
                Arc::new(FileHandle {
                    fh,
                    nodeid: ARC_STATS_NODEID,
                    inode: None,
                    flags: open_in.flags,
                    kind: FileHandleKind::VirtualStats { snapshot: snap },
                    is_writable_passthrough: false,
                    backing_id: None,
                    lock_owner: AtomicU64::new(0),
                    last_read_end: AtomicU64::new(u64::MAX),
                    seq_hits: AtomicU32::new(0),
                }),
            );
            let out = FuseOpenOut {
                fh,
                open_flags: FOPEN_DIRECT_IO | FOPEN_NONSEEKABLE | FOPEN_NOFLUSH,
                backing_id: 0,
            };
            out_buf.extend_from_slice(as_bytes(&out));
            return Ok(());
        }

        let ent = self.inodes.get(hdr.nodeid).ok_or(libc::ENOENT)?;
        let acc = (open_in.flags as i32) & libc::O_ACCMODE;
        let is_trunc = (open_in.flags as i32 & libc::O_TRUNC) != 0;
        let is_write = acc == libc::O_WRONLY || acc == libc::O_RDWR || is_trunc;

        // Ultra-fast 0-syscall `ColdRead` open path when immutable S3 tier spec is already cached!
        if !is_write && ent.has_tier.load(Ordering::Acquire) {
            if let Some(spec) = ent.tier.read().clone() {
                if self.is_tiering_active_for(ent.is_trash()) {
                    self.mark_inode_accessed(ent.ino_val());
                }
                let parent_ino = ent
                    .parent_name
                    .read()
                    .as_ref()
                    .and_then(|(pid, _)| self.inodes.get(*pid).map(|p| p.ino_val()))
                    .unwrap_or(1);
                let efd = ent.fd_guard();
                let s3_key = self.precompute_cold_s3_key(&spec);
                let fh = self.inodes.alloc_fh();
                ent.inc_open_handle();
                self.inodes.files.insert(
                    fh,
                    Arc::new(FileHandle {
                        fh,
                        nodeid: ent.nodeid,
                        inode: Some(ent.clone()),
                        flags: open_in.flags,
                        kind: FileHandleKind::ColdRead {
                            spec,
                            parent_ino,
                            backing_opath: efd,
                            s3_key,
                        },
                        is_writable_passthrough: false,
                        backing_id: None,
                        lock_owner: AtomicU64::new(0),
                        last_read_end: AtomicU64::new(u64::MAX),
                        seq_hits: AtomicU32::new(0),
                    }),
                );
                let ro_open_flags = if self.hot_policy.stream_direct.load(Ordering::Relaxed)
                    && !self.writeback_enabled.load(Ordering::Relaxed)
                {
                    FOPEN_DIRECT_IO
                } else {
                    FOPEN_KEEP_CACHE
                };
                let out = FuseOpenOut {
                    fh,
                    open_flags: ro_open_flags,
                    backing_id: 0,
                };
                out_buf.extend_from_slice(as_bytes(&out));
                return Ok(());
            }
        }

        // Ultra-fast 0-syscall `HotLazyRead` open path for known-hot regular files!
        // Completely eliminates `fstat` + `open` + `fstat` + `F_OFD_SETLK` + `close` on GPFS during VFS page-cache hits!
        // Pairs `FOPEN_KEEP_CACHE` with `FUSE_AUTO_INVAL_DATA` (matching `maybe_activate_passthrough`):
        // avoids unconditional `invalidate_inode_pages2` on `open()` when unchanged, while `FUSE_AUTO_INVAL_DATA`
        // auto-invalidates stale pages whenever `LOOKUP`/`GETATTR` observes an updated `mtime` or `size`!
        if !is_write
            && !sys::is_o_direct(open_in.flags)
            && !self.passthrough_enabled.load(Ordering::Relaxed)
            && !ent.has_tier.load(Ordering::Acquire)
            && ent.last_known_size.load(Ordering::Acquire) > 0
        {
            let cmode = ent.cached_mode.load(Ordering::Relaxed);
            if cmode != 0 {
                if (cmode & sys::mode_u32(libc::S_IFMT)) != sys::mode_u32(libc::S_IFREG) {
                    return Err(libc::EOPNOTSUPP);
                }
                if self.is_tiering_active_for(ent.is_trash()) {
                    self.mark_inode_accessed(ent.ino_val());
                }
                ent.open_lazy_readers.fetch_add(1, Ordering::AcqRel);
                ent.inc_open_handle();
                let parent_nodeid = ent
                    .parent_name
                    .read()
                    .as_ref()
                    .map(|(pid, _)| *pid)
                    .unwrap_or(FUSE_ROOT_ID);
                let fh = self.inodes.alloc_fh();
                self.inodes.files.insert(
                    fh,
                    Arc::new(FileHandle {
                        fh,
                        nodeid: ent.nodeid,
                        inode: Some(ent.clone()),
                        flags: open_in.flags,
                        kind: FileHandleKind::HotLazyRead {
                            inode: ent,
                            parent_nodeid,
                        },
                        is_writable_passthrough: false,
                        backing_id: None,
                        lock_owner: AtomicU64::new(0),
                        last_read_end: AtomicU64::new(u64::MAX),
                        seq_hits: AtomicU32::new(0),
                    }),
                );
                let ro_open_flags = if self.hot_policy.stream_direct.load(Ordering::Relaxed)
                    && !self.writeback_enabled.load(Ordering::Relaxed)
                {
                    FOPEN_DIRECT_IO
                } else {
                    FOPEN_KEEP_CACHE
                };
                let out = FuseOpenOut {
                    fh,
                    open_flags: ro_open_flags,
                    backing_id: 0,
                };
                out_buf.extend_from_slice(as_bytes(&out));
                return Ok(());
            }
        }

        let was_cold =
            ent.has_tier.load(Ordering::Acquire) || ent.had_tier.load(Ordering::Acquire);
        let mut efd = ent.fd_guard();
        let mut st = sys::fstat_empty_path(efd.as_raw_fd())?;
        // If a peer RWX node already CoW-hydrated this cold stub via renameat2 (unlinking the old stub
        // and replacing the directory entry with a live hot inode), adopt the new hot inode immediately
        // instead of opening the retired 0-byte unlinked stub!
        if was_cold && st.st_nlink == 0 && !ent.is_unlinked() {
            let _hguard = ent.hydrate_lock.lock();
            let cur_efd = ent.fd_guard();
            if let Ok(cur_st) = sys::fstat_empty_path(cur_efd.as_raw_fd()) {
                if cur_st.st_nlink == 0 && self.try_adopt_peer_hydrated_inode(&ent, &cur_st) {
                    efd = ent.fd_guard();
                    st = sys::fstat_empty_path(efd.as_raw_fd())?;
                }
            }
        }
        // Security/DoS guard: never block FUSE worker thread opening a FIFO or special device
        let ftype = st.st_mode & libc::S_IFMT;
        if ftype != libc::S_IFREG {
            return Err(libc::EOPNOTSUPP);
        }
        ent.update_mode_gid(sys::mode_u32(st.st_mode), st.st_gid);
        if is_write && hdr.uid != 0 && !ent.pinned() && self.detect_pin(efd.as_raw_fd()) {
            ent.set_pinned(true);
        }
        if self.is_tiering_active_for(ent.is_trash()) {
            self.mark_inode_accessed(ent.ino_val());
        }

        let tier = self.detect_tier_cached(&ent, efd.as_raw_fd(), &st);
        ent.set_tier(tier.clone());
        if tier.is_some() {
            self.track_inode_if_has_parent(&ent);
        } else {
            self.inodes.untrack_special_parent(&ent);
        }

        if let Some(spec) = tier {
            if !is_write {
                let parent_ino = ent
                    .parent_name
                    .read()
                    .as_ref()
                    .and_then(|(pid, _)| self.inodes.get(*pid).map(|p| p.ino_val()))
                    .unwrap_or(1);
                let s3_key = self.precompute_cold_s3_key(&spec);
                let fh = self.inodes.alloc_fh();
                ent.inc_open_handle();
                self.inodes.files.insert(
                    fh,
                    Arc::new(FileHandle {
                        fh,
                        nodeid: ent.nodeid,
                        inode: Some(ent.clone()),
                        flags: open_in.flags,
                        kind: FileHandleKind::ColdRead {
                            spec,
                            parent_ino,
                            backing_opath: efd,
                            s3_key,
                        },
                        is_writable_passthrough: false,
                        backing_id: None,
                        lock_owner: AtomicU64::new(0),
                        last_read_end: AtomicU64::new(u64::MAX),
                        seq_hits: AtomicU32::new(0),
                    }),
                );
                let ro_open_flags = if self.hot_policy.stream_direct.load(Ordering::Relaxed)
                    && !self.writeback_enabled.load(Ordering::Relaxed)
                {
                    FOPEN_DIRECT_IO
                } else {
                    FOPEN_KEEP_CACHE
                };
                let out = FuseOpenOut {
                    fh,
                    open_flags: ro_open_flags,
                    backing_id: 0,
                };
                out_buf.extend_from_slice(as_bytes(&out));
                return Ok(());
            } else {
                // Serialize cold truncation / hydration per inode to prevent concurrent double ref_delta
                let _hguard = ent.hydrate_lock.lock();
                let cur_efd = ent.fd_guard();
                let cur_st = sys::fstat_empty_path(cur_efd.as_raw_fd())?;
                if cur_st.st_nlink == 0
                    && !ent.is_unlinked()
                    && self.try_adopt_peer_hydrated_inode(&ent, &cur_st)
                {
                    // Adopted peer-hydrated live hot inode; if `is_trunc` is set, the truncate path below will zero it.
                } else if let Some(cur_spec) = self.detect_tier(cur_efd.as_raw_fd(), &cur_st) {
                    if is_trunc {
                        self.clear_cold_stub_on_truncate(&ent, cur_efd.as_raw_fd(), &cur_spec)?;
                    } else {
                        self.hydrate_cold_inode_locked(&ent, &cur_spec)?;
                    }
                }
            }
        }

        // Open hot backing file using latest ref-counted O_PATH fd.
        // Acquire OFD F_RDLCK whenever S3 is configured (even if currently below flash_quota watermark!)
        // so background tiering can NEVER truncate an open handle out from under active readers or writers.
        let (backing_fd, holds_ofd_rdlock) = {
            let mut attempt = 0u32;
            loop {
                let latest_efd = ent.fd_guard();
                let bfd = match self.open_hot_backing_fd(latest_efd.as_raw_fd(), open_in.flags) {
                    Ok(fd) => fd,
                    Err(libc::ESTALE) if attempt < 3 => {
                        let _hg = ent.hydrate_lock.lock();
                        let cur_efd = ent.fd_guard();
                        if let Ok(cur_st) = sys::fstat_empty_path(cur_efd.as_raw_fd()) {
                            if self.try_adopt_peer_hydrated_inode(&ent, &cur_st) {
                                attempt += 1;
                                continue;
                            }
                        }
                        return Err(libc::ESTALE);
                    }
                    Err(e) => return Err(e),
                };
                if self.s3.is_some() {
                    #[allow(clippy::unnecessary_cast)]
                    match sys::try_ofd_lock(bfd.as_raw_fd(), libc::F_RDLCK as i16) {
                        Ok(()) => break (bfd, true),
                        Err(libc::EAGAIN | libc::EACCES) if attempt < 5 => {
                            // Tiering may be holding F_WRLCK right now while stubbing this file; wait briefly and re-check
                            drop(bfd);
                            std::thread::sleep(Duration::from_millis(5));
                            let _hg = ent.hydrate_lock.lock();
                            let cur_efd = ent.fd_guard();
                            if let Ok(cur_st) = sys::fstat_empty_path(cur_efd.as_raw_fd()) {
                                if let Some(cur_spec) =
                                    self.detect_tier(cur_efd.as_raw_fd(), &cur_st)
                                {
                                    if !is_write {
                                        ent.set_tier(Some(cur_spec.clone()));
                                        self.track_inode_if_has_parent(&ent);
                                        let parent_ino = ent
                                            .parent_name
                                            .read()
                                            .as_ref()
                                            .and_then(|(pid, _)| {
                                                self.inodes.get(*pid).map(|p| p.ino_val())
                                            })
                                            .unwrap_or(1);
                                        let s3_key = self.precompute_cold_s3_key(&cur_spec);
                                        let fh = self.inodes.alloc_fh();
                                        ent.inc_open_handle();
                                        self.inodes.files.insert(
                                            fh,
                                            Arc::new(FileHandle {
                                                fh,
                                                nodeid: ent.nodeid,
                                                inode: Some(ent.clone()),
                                                flags: open_in.flags,
                                                kind: FileHandleKind::ColdRead {
                                                    spec: cur_spec,
                                                    parent_ino,
                                                    backing_opath: cur_efd,
                                                    s3_key,
                                                },
                                                is_writable_passthrough: false,
                                                backing_id: None,
                                                lock_owner: AtomicU64::new(0),
                                                last_read_end: AtomicU64::new(u64::MAX),
                                                seq_hits: AtomicU32::new(0),
                                            }),
                                        );
                                        let ro_open_flags = if self
                                            .hot_policy
                                            .stream_direct
                                            .load(Ordering::Relaxed)
                                            && !self.writeback_enabled.load(Ordering::Relaxed)
                                        {
                                            FOPEN_DIRECT_IO
                                        } else {
                                            FOPEN_KEEP_CACHE
                                        };
                                        let out = FuseOpenOut {
                                            fh,
                                            open_flags: ro_open_flags,
                                            backing_id: 0,
                                        };
                                        out_buf.extend_from_slice(as_bytes(&out));
                                        return Ok(());
                                    } else if is_trunc {
                                        self.clear_cold_stub_on_truncate(
                                            &ent,
                                            cur_efd.as_raw_fd(),
                                            &cur_spec,
                                        )?;
                                    } else {
                                        self.hydrate_cold_inode_locked(&ent, &cur_spec)?;
                                    }
                                }
                            }
                            attempt += 1;
                            continue;
                        }
                        Err(_) => break (bfd, false),
                    }
                } else {
                    break (bfd, false);
                }
            }
        };

        if is_trunc {
            self.dir_prefetcher
                .invalidate_hot_cached(ent.dev_val(), ent.ino_val());
            // Serialize truncate with hydrate_lock, flush writebuf FIRST, then re-fstat backing_fd so
            // buffered writes are NEVER missed and ftruncate(0) is NEVER skipped on 0->N dirty files!
            let _hguard = ent.hydrate_lock.lock();
            self.flush_inode_writebuf(&ent)?;
            let post_flush_st = sys::fstat_empty_path(backing_fd.as_raw_fd())?;
            if let Some(cur_spec) = self.detect_tier(backing_fd.as_raw_fd(), &post_flush_st) {
                self.clear_cold_stub_on_truncate(&ent, backing_fd.as_raw_fd(), &cur_spec)?;
            } else {
                #[allow(clippy::unnecessary_cast)]
                let cur_sz = post_flush_st.st_size as i64;
                if cur_sz > 0 {
                    self.clear_stale_tier_xattr_if_nonzero(backing_fd.as_raw_fd(), cur_sz);
                    if acc == libc::O_RDONLY {
                        // O_RDONLY | O_TRUNC: open temporary O_RDWR fd for ftruncate(0)
                        let rw_tmp =
                            sys::open_proc_fd_owned(backing_fd.as_raw_fd(), libc::O_RDWR)?;
                        if unsafe { libc::ftruncate(rw_tmp.as_raw_fd(), 0) } != 0 {
                            return Err(sys::last_errno());
                        }
                    } else if unsafe { libc::ftruncate(backing_fd.as_raw_fd(), 0) } != 0 {
                        return Err(sys::last_errno());
                    }
                    self.add_hot_size_delta(ent.is_trash(), -cur_sz);
                }
                ent.truncate_epoch.fetch_add(1, Ordering::AcqRel);
                ent.last_stat_ctime_ns.store(0, Ordering::Release);
                ent.last_known_size.store(0, Ordering::Release);
            }
        } else if !ent.has_dirty_writebuf.load(Ordering::Acquire) {
            if let Ok(fresh_st) = sys::fstat_empty_path(backing_fd.as_raw_fd()) {
                #[allow(clippy::unnecessary_cast)]
                ent.last_known_size
                    .store(fresh_st.st_size as i64, Ordering::Release);
            }
        }
        let (open_flags, backing_id, is_wpt) = self.maybe_activate_passthrough(
            &ent,
            backing_fd.as_raw_fd(),
            is_write,
            open_in.flags,
        );

        let fh = self.inodes.alloc_fh();
        let ent_id = ent.nodeid;
        ent.inc_open_handle();
        if backing_id > 0 {
            ent.active_passthrough_handles
                .fetch_add(1, Ordering::AcqRel);
        }
        self.inodes.files.insert(
            fh,
            Arc::new(FileHandle {
                fh,
                nodeid: ent_id,
                inode: Some(ent),
                flags: open_in.flags,
                kind: FileHandleKind::Hot {
                    fd: Arc::new(backing_fd),
                    holds_ofd_rdlock,
                },
                is_writable_passthrough: is_wpt,
                backing_id: if backing_id > 0 {
                    Some(backing_id)
                } else {
                    None
                },
                lock_owner: AtomicU64::new(0),
                last_read_end: AtomicU64::new(u64::MAX),
                seq_hits: AtomicU32::new(0),
            }),
        );

        let out = FuseOpenOut {
            fh,
            open_flags,
            backing_id,
        };
        out_buf.extend_from_slice(as_bytes(&out));
        Ok(())
    }

    fn op_create(
        &self,
        hdr: &FuseInHeader,
        body: &[u8],
        out_buf: &mut AlignedOutBuf,
    ) -> Result<(), i32> {
        self.throttle_meta(2);
        let cr = read_struct::<FuseCreateIn>(body).ok_or(libc::EINVAL)?;
        let name = cstr_bytes(&body[std::mem::size_of::<FuseCreateIn>()..]);
        if Self::is_reserved_name(hdr.nodeid, name) {
            return Err(libc::EPERM);
        }
        let cname = Self::validate_component(name)?;
        let parent = self.inodes.get(hdr.nodeid).ok_or(libc::ENOENT)?;
        if parent.is_trash() {
            return Err(libc::EPERM);
        }
        let pfd = parent.fd_guard();
        let (gid, _) = self.parent_inherit_gid(&parent, hdr.gid)?;

        let mut flags = ((cr.flags as i32) & !(libc::O_APPEND | libc::O_TRUNC))
            | libc::O_CREAT
            | libc::O_CLOEXEC;
        let orig_acc = (cr.flags as i32) & libc::O_ACCMODE;
        if (self.writeback_enabled.load(Ordering::Relaxed) || self.s3.is_some())
            && (flags & libc::O_ACCMODE) == libc::O_WRONLY
        {
            flags = (flags & !libc::O_ACCMODE) | libc::O_RDWR;
        }
        let is_trunc = (cr.flags as i32 & libc::O_TRUNC) != 0;
        let mode = Self::sanitize_create_mode(cr.mode, hdr.uid, hdr.gid, gid);
        let caller_excl = (cr.flags as i32 & libc::O_EXCL) != 0;

        let quota_err = self.ensure_quota(0, 1).err();
        if let Some(qerr) = quota_err {
            if caller_excl {
                return Err(qerr);
            }
        }

        let mut created_fresh = false;
        let open_existing = |open_flags: i32| -> Result<OwnedFd, i32> {
            let no_creat = open_flags & !(libc::O_CREAT | libc::O_EXCL);
            match sys::openat2_no_symlinks_owned(pfd.as_raw_fd(), &cname, no_creat as u64, 0) {
                Ok(f) => Ok(f),
                Err(libc::EACCES)
                    if orig_acc == libc::O_WRONLY
                        && (no_creat & libc::O_ACCMODE) == libc::O_RDWR =>
                {
                    let fallback = (no_creat & !libc::O_ACCMODE) | libc::O_WRONLY;
                    sys::openat2_no_symlinks_owned(pfd.as_raw_fd(), &cname, fallback as u64, 0)
                }
                Err(e) => Err(e),
            }
        };

        // Security boundary: BOTH O_EXCL create AND EEXIST fallback strictly enforce RESOLVE_NO_SYMLINKS | O_NOFOLLOW!
        let mut fd = if let Some(qerr) = quota_err {
            // At 100% inode quota, O_CREAT without O_EXCL MUST still open an existing file (not fail -EDQUOT!)
            match open_existing(flags) {
                Ok(f) => f,
                Err(libc::ENOENT) => return Err(qerr),
                Err(e) => return Err(e),
            }
        } else {
            match sys::openat2_no_symlinks_owned(
                pfd.as_raw_fd(),
                &cname,
                (flags | libc::O_EXCL) as u64,
                (mode & 0o777) as u64,
            ) {
                Ok(f) => {
                    created_fresh = true;
                    f
                }
                Err(libc::EEXIST) if !caller_excl => open_existing(flags)?,
                Err(e) => return Err(e),
            }
        };

        let mut st = sys::fstat_empty_path(fd.as_raw_fd())?;
        if (st.st_mode & libc::S_IFMT) != libc::S_IFREG {
            return Err(libc::EOPNOTSUPP);
        }

        let mut did_meta_write = false;
        if created_fresh {
            let mut need_chmod = (sys::mode_u32(st.st_mode) & 0o7777) != mode;
            if st.st_uid != hdr.uid || st.st_gid != gid {
                if unsafe { libc::fchown(fd.as_raw_fd(), hdr.uid, gid) } != 0 {
                    let e = sys::last_errno();
                    let _ = unsafe { libc::unlinkat(pfd.as_raw_fd(), cname.as_ptr(), 0) };
                    return Err(e);
                }
                did_meta_write = true;
                st.st_uid = hdr.uid;
                st.st_gid = gid;
                // chown can strip setuid/setgid bits in kernel; re-apply if mode requested them
                if (mode & 0o6000) != 0 {
                    need_chmod = true;
                }
            }
            if need_chmod {
                if unsafe { libc::fchmod(fd.as_raw_fd(), mode as libc::mode_t) } != 0 {
                    let e = sys::last_errno();
                    let _ = unsafe { libc::unlinkat(pfd.as_raw_fd(), cname.as_ptr(), 0) };
                    return Err(e);
                }
                did_meta_write = true;
                st.st_mode = (st.st_mode & libc::S_IFMT) | (mode as libc::mode_t);
            }
            self.quota.add_inodes(1);
        }

        let child_opath = sys::open_proc_fd_owned(fd.as_raw_fd(), sys::O_PATH_FLAG)
            .or_else(|_| Self::open_child_opath(pfd.as_raw_fd(), &cname))?;

        // Cache authoritative ctime on freshly created 0B files so subsequent lookup/unlink skip getxattr!
        let init_ctime = if created_fresh && st.st_size == 0 && !did_meta_write {
            crate::inode::stat_ctime_key(&st)
        } else {
            0
        };
        let is_write = orig_acc != libc::O_RDONLY || is_trunc;
        let existing_tier = if !created_fresh {
            self.detect_tier(fd.as_raw_fd(), &st)
        } else {
            None
        };
        let pinned = parent.pinned();
        #[allow(clippy::unnecessary_cast)]
        let ent = self.inodes.get_or_insert(InodeInsertSpec {
            dev: st.st_dev as u64,
            ino: st.st_ino as u64,
            opath_fd: child_opath,
            size: st.st_size as i64,
            ctime_ns: init_ctime,
            is_trash_tree: parent.is_trash(),
            is_pinned: pinned,
            tier: existing_tier,
            parent_name: Some((hdr.nodeid, cname)),
        });

        struct InodeForgetGuard<'a> {
            inodes: &'a InodeTable,
            nodeid: u64,
            armed: bool,
        }
        impl Drop for InodeForgetGuard<'_> {
            fn drop(&mut self) {
                if self.armed {
                    self.inodes.forget(self.nodeid, 1);
                }
            }
        }
        let mut forget_guard = InodeForgetGuard {
            inodes: &self.inodes,
            nodeid: ent.nodeid,
            armed: true,
        };

        // Handle hitting an existing cold stub or O_TRUNC when !created_fresh
        let mut ro_cold_spec: Option<TierSpec> = None;
        if !created_fresh {
            let _hguard = ent.hydrate_lock.lock();
            if is_trunc {
                self.flush_inode_writebuf(&ent)?;
            }
            let cur_efd = ent.fd_guard();
            let cur_st = sys::fstat_empty_path(cur_efd.as_raw_fd())?;
            if let Some(spec) = self.detect_tier(cur_efd.as_raw_fd(), &cur_st) {
                if is_trunc {
                    self.clear_cold_stub_on_truncate(&ent, cur_efd.as_raw_fd(), &spec)?;
                    st.st_size = 0;
                    st.st_blocks = 0;
                } else if orig_acc != libc::O_RDONLY {
                    self.hydrate_cold_inode_locked(&ent, &spec)?;
                    let hydrated_efd = ent.fd_guard();
                    fd = self.open_hot_backing_fd(hydrated_efd.as_raw_fd(), cr.flags)?;
                    st = sys::fstat_empty_path(fd.as_raw_fd())?;
                } else {
                    // O_RDONLY | O_CREAT hitting an existing cold stub: serve ColdRead without hydrating!
                    ent.set_tier(Some(spec.clone()));
                    self.track_inode_if_has_parent(&ent);
                    ro_cold_spec = Some(spec);
                }
            } else if is_trunc {
                #[allow(clippy::unnecessary_cast)]
                let old_sz = cur_st.st_size as i64;
                if old_sz > 0 {
                    self.clear_stale_tier_xattr_if_nonzero(fd.as_raw_fd(), old_sz);
                    if orig_acc == libc::O_RDONLY {
                        let rw_tmp = sys::open_proc_fd_owned(fd.as_raw_fd(), libc::O_RDWR)?;
                        if unsafe { libc::ftruncate(rw_tmp.as_raw_fd(), 0) } != 0 {
                            return Err(sys::last_errno());
                        }
                    } else if unsafe { libc::ftruncate(fd.as_raw_fd(), 0) } != 0 {
                        return Err(sys::last_errno());
                    }
                    self.add_hot_size_delta(ent.is_trash(), -old_sz);
                }
                ent.truncate_epoch.fetch_add(1, Ordering::AcqRel);
                ent.last_stat_ctime_ns.store(0, Ordering::Release);
                ent.last_known_size.store(0, Ordering::Release);
                st.st_size = 0;
                st.st_blocks = 0;
            }
        }

        if let Some(spec) = ro_cold_spec {
            drop(fd);
            ent.update_mode_gid(sys::mode_u32(st.st_mode), st.st_gid);
            ent.last_known_size
                .store(spec.logical_size() as i64, Ordering::Release);
            let s3_key = self.precompute_cold_s3_key(&spec);
            let fh = self.inodes.alloc_fh();
            let ent_id = ent.nodeid;
            let backing_opath = ent.fd_guard();
            ent.inc_open_handle();
            self.inodes.files.insert(
                fh,
                Arc::new(FileHandle {
                    fh,
                    nodeid: ent_id,
                    inode: Some(ent.clone()),
                    flags: cr.flags,
                    kind: FileHandleKind::ColdRead {
                        spec: spec.clone(),
                        parent_ino: parent.ino_val(),
                        backing_opath,
                        s3_key,
                    },
                    is_writable_passthrough: false,
                    backing_id: None,
                    lock_owner: AtomicU64::new(0),
                    last_read_end: AtomicU64::new(u64::MAX),
                    seq_hits: AtomicU32::new(0),
                }),
            );
            let (et, at) = self.ttl_secs(ent.pinned());
            let out = FuseCreateOut {
                entry: FuseEntryOut {
                    nodeid: ent_id,
                    generation: 1,
                    entry_valid: et,
                    attr_valid: at,
                    entry_valid_nsec: 0,
                    attr_valid_nsec: 0,
                    attr: self.stat_to_fuse_attr(ent_id, &st, Some(&spec)),
                },
                open: FuseOpenOut {
                    fh,
                    open_flags: FOPEN_KEEP_CACHE,
                    backing_id: 0,
                },
            };
            forget_guard.armed = false;
            out_buf.extend_from_slice(as_bytes(&out));
            return Ok(());
        }

        ent.update_mode_gid(sys::mode_u32(st.st_mode), st.st_gid);
        if !ent.has_dirty_writebuf.load(Ordering::Acquire) {
            #[allow(clippy::unnecessary_cast)]
            ent.last_known_size
                .store(st.st_size as i64, Ordering::Release);
        }
        if self.is_tiering_active_for(parent.is_trash()) {
            self.mark_inode_accessed(ent.ino_val());
        }

        #[allow(clippy::unnecessary_cast)]
        let holds_ofd_rdlock = if self.s3.is_some() {
            let mut locked = false;
            for attempt in 0..5u32 {
                match sys::try_ofd_lock(fd.as_raw_fd(), libc::F_RDLCK as i16) {
                    Ok(()) => {
                        locked = true;
                        break;
                    }
                    Err(libc::EAGAIN | libc::EACCES) if attempt < 4 => {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
            locked
        } else {
            false
        };
        let (open_flags, backing_id, is_wpt) =
            self.maybe_activate_passthrough(&ent, fd.as_raw_fd(), is_write, cr.flags);
        let fh = self.inodes.alloc_fh();
        ent.inc_open_handle();
        if backing_id > 0 {
            ent.active_passthrough_handles
                .fetch_add(1, Ordering::AcqRel);
        }
        self.inodes.files.insert(
            fh,
            Arc::new(FileHandle {
                fh,
                nodeid: ent.nodeid,
                inode: Some(ent.clone()),
                flags: cr.flags,
                kind: FileHandleKind::Hot {
                    fd: Arc::new(fd),
                    holds_ofd_rdlock,
                },
                is_writable_passthrough: is_wpt,
                backing_id: if backing_id > 0 {
                    Some(backing_id)
                } else {
                    None
                },
                lock_owner: AtomicU64::new(0),
                last_read_end: AtomicU64::new(u64::MAX),
                seq_hits: AtomicU32::new(0),
            }),
        );

        let (et, at) = self.ttl_secs(ent.pinned());
        let mut attr = self.stat_to_fuse_attr(ent.nodeid, &st, None);
        Self::apply_dirty_writebuf_size(&ent, &mut attr);
        let out = FuseCreateOut {
            entry: FuseEntryOut {
                nodeid: ent.nodeid,
                generation: 1,
                entry_valid: et,
                attr_valid: at,
                entry_valid_nsec: 0,
                attr_valid_nsec: 0,
                attr,
            },
            open: FuseOpenOut {
                fh,
                open_flags,
                backing_id,
            },
        };
        forget_guard.armed = false;
        out_buf.extend_from_slice(as_bytes(&out));
        Ok(())
    }

    #[inline]
    fn maybe_advise_hot_seq_read(&self, fh: &FileHandle, raw_fd: RawFd, offset: u64, size: u32) {
        if sys::is_o_direct(fh.flags) || size < 65536 {
            return;
        }
        let next_end = offset.saturating_add(size as u64);
        let prev_end = fh.last_read_end.swap(next_end, Ordering::Relaxed);
        if offset == prev_end {
            let hits = fh.seq_hits.fetch_add(1, Ordering::Relaxed) + 1;
            if hits == 2 {
                // Non-blocking VFS ra_pages multiplier hint ONLY (never call synchronous sys_readahead on FUSE worker!)
                sys::advise_sequential_fd(raw_fd);
            }
        } else if offset == 0 && size >= 262_144 {
            sys::advise_sequential_fd(raw_fd);
        }
    }

    fn op_read(
        &self,
        hdr: &FuseInHeader,
        body: &[u8],
        out_buf: &mut AlignedOutBuf,
        fuse_fd: RawFd,
        splice_pipes: Option<&mut sys::SplicePipes>,
    ) -> (Result<(), i32>, &'static str, bool) {
        let Some(r) = read_struct::<FuseReadIn>(body) else {
            return (Err(libc::EINVAL), "meta", false);
        };
        let Some(fh) = self.inodes.files.get(&r.fh).map(|v| v.clone()) else {
            return (Err(libc::EBADF), "meta", false);
        };

        match &fh.kind {
            FileHandleKind::VirtualStats { snapshot } => {
                let off = usize::try_from(r.offset).unwrap_or(usize::MAX);
                if off < snapshot.len() {
                    let end = off.saturating_add(r.size as usize).min(snapshot.len());
                    out_buf.extend_from_slice(&snapshot[off..end]);
                }
                (Ok(()), "ram", false)
            }
            FileHandleKind::Hot { fd, .. } => {
                if let Some(ref ent) = fh.inode {
                    if ent.has_dirty_writebuf.load(Ordering::Acquire) {
                        if let Err(e) = self.flush_inode_writebuf(ent) {
                            return (Err(e), "flash", false);
                        }
                    }
                }
                self.throttle_read(r.size as u64);
                let raw_fd = fd.as_raw_fd();
                self.maybe_advise_hot_seq_read(&fh, raw_fd, r.offset, r.size);

                // Zero-copy splice fast path for large buffered hot reads (`>= 128 KiB`)
                if fuse_fd > 0
                    && r.size >= 128 * 1024
                    && !sys::is_o_direct(fh.flags)
                    && self.splice_read_enabled.load(Ordering::Relaxed)
                {
                    if let Some(pipes) = splice_pipes {
                        match pipes.try_splice_read_reply(
                            fuse_fd,
                            raw_fd,
                            r.offset,
                            r.size as usize,
                            hdr.unique,
                        ) {
                            sys::SpliceReadOutcome::Sent(n) => {
                                self.metrics
                                    .read_flash_bytes
                                    .fetch_add(n as u64, Ordering::Relaxed);
                                return (Ok(()), "flash", true);
                            }
                            sys::SpliceReadOutcome::Error(e) => {
                                return (Err(e), "flash", false);
                            }
                            sys::SpliceReadOutcome::Eof => {}
                            sys::SpliceReadOutcome::Unsupported => {
                                self.splice_read_enabled.store(false, Ordering::Relaxed);
                            }
                        }
                    }
                }

                let (ptr, cap) = match out_buf.try_spare_mut_ptr(r.size as usize) {
                    Ok(v) => v,
                    Err(e) => return (Err(e), "flash", false),
                };
                let n = unsafe {
                    libc::pread(
                        raw_fd,
                        ptr as *mut libc::c_void,
                        cap,
                        r.offset as libc::off_t,
                    )
                };
                if n < 0 {
                    return (Err(sys::last_errno()), "flash", false);
                }
                // Guard against reading a Hot handle whose inode was zero-copy stubbed or remotely tiered
                if n == 0 {
                    if let Some(ref ent) = fh.inode {
                        let cold_spec = if ent.has_tier.load(Ordering::Acquire) {
                            ent.tier.read().clone()
                        } else if (r.offset as i64) < ent.last_known_size.load(Ordering::Acquire) {
                            sys::fstat_empty_path(raw_fd)
                                .ok()
                                .and_then(|cur_st| self.detect_tier(raw_fd, &cur_st))
                                .inspect(|spec| ent.set_tier(Some(spec.clone())))
                        } else {
                            None
                        };
                        if let Some(spec) = cold_spec {
                            let p_ino = ent
                                .parent_name
                                .read()
                                .as_ref()
                                .and_then(|(pid, _)| self.inodes.get(*pid).map(|p| p.ino_val()))
                                .unwrap_or(1);
                            return match self.read_cold_into_outbuf(
                                &spec,
                                p_ino,
                                None,
                                Some(&fh),
                                r.offset,
                                r.size as u64,
                                out_buf,
                            ) {
                                Ok((got, src)) => {
                                    let lbl = self.record_cold_read_metrics(got as u64, src);
                                    (Ok(()), lbl, false)
                                }
                                Err(e) => (Err(e), "s3", false),
                            };
                        }
                    }
                }
                out_buf.advance(n as usize);
                self.metrics
                    .read_flash_bytes
                    .fetch_add(n as u64, Ordering::Relaxed);
                (Ok(()), "flash", false)
            }
            FileHandleKind::HotLazyRead {
                inode,
                parent_nodeid,
            } => {
                if inode.has_dirty_writebuf.load(Ordering::Acquire) {
                    if let Err(e) = self.flush_inode_writebuf(inode) {
                        return (Err(e), "flash", false);
                    }
                }
                self.throttle_read(r.size as u64);
                let known_sz = inode.last_known_size.load(Ordering::Acquire);
                if r.offset == 0 && known_sz > 0 && known_sz <= 131_072 {
                    if let Some(p_ent) = self.inodes.get(*parent_nodeid) {
                        let p_opath = p_ent.fd_guard();
                        self.dir_prefetcher.record_small_hot_read(
                            p_ent.dev_val(),
                            p_ent.ino_val(),
                            &p_opath,
                        );
                    }
                }

                // 3FS-style direct-serve L1 hot small-file prefetch cache (ctime-validated; 0 GPFS syscalls!)
                if known_sz > 0 && known_sz <= 131_072 {
                    let expected_ctime = inode.last_stat_ctime_ns.load(Ordering::Acquire);
                    if let Some(got) = self.dir_prefetcher.try_copy_hot_cached(
                        inode.dev_val(),
                        inode.ino_val(),
                        expected_ctime,
                        r.offset,
                        r.size as usize,
                        out_buf,
                    ) {
                        self.metrics
                            .read_flash_bytes
                            .fetch_add(got as u64, Ordering::Relaxed);
                        return (Ok(()), "flash", false);
                    }
                }

                let fd_arc = match inode.get_or_open_ro_fd(self.s3.is_some()) {
                    Ok(f) => f,
                    Err(e) => return (Err(e), "flash", false),
                };
                let raw_fd = fd_arc.as_raw_fd();
                self.maybe_advise_hot_seq_read(&fh, raw_fd, r.offset, r.size);

                // Zero-copy splice fast path for large buffered hot reads (`>= 128 KiB`)
                if fuse_fd > 0
                    && r.size >= 128 * 1024
                    && !sys::is_o_direct(fh.flags)
                    && self.splice_read_enabled.load(Ordering::Relaxed)
                {
                    if let Some(pipes) = splice_pipes {
                        match pipes.try_splice_read_reply(
                            fuse_fd,
                            raw_fd,
                            r.offset,
                            r.size as usize,
                            hdr.unique,
                        ) {
                            sys::SpliceReadOutcome::Sent(n) => {
                                self.metrics
                                    .read_flash_bytes
                                    .fetch_add(n as u64, Ordering::Relaxed);
                                return (Ok(()), "flash", true);
                            }
                            sys::SpliceReadOutcome::Error(e) => {
                                return (Err(e), "flash", false);
                            }
                            sys::SpliceReadOutcome::Eof => {}
                            sys::SpliceReadOutcome::Unsupported => {
                                self.splice_read_enabled.store(false, Ordering::Relaxed);
                            }
                        }
                    }
                }

                let (ptr, cap) = match out_buf.try_spare_mut_ptr(r.size as usize) {
                    Ok(v) => v,
                    Err(e) => return (Err(e), "flash", false),
                };
                let n = unsafe {
                    libc::pread(
                        raw_fd,
                        ptr as *mut libc::c_void,
                        cap,
                        r.offset as libc::off_t,
                    )
                };
                if n < 0 {
                    return (Err(sys::last_errno()), "flash", false);
                }
                // Guard against concurrent local/remote S3 tiering stubbing the file at ANY offset (< known_sz),
                // not just offset == 0 (prevents silent premature EOF on seeked/chunked reads!)
                if n == 0 && (r.offset as i64) < known_sz {
                    if let Ok(cur_st) = sys::fstat_empty_path(raw_fd) {
                        if let Some(spec) = self.detect_tier(raw_fd, &cur_st) {
                            inode.set_tier(Some(spec.clone()));
                            let p_ino = self
                                .inodes
                                .get(*parent_nodeid)
                                .map(|p| p.ino_val())
                                .unwrap_or(1);
                            return match self.read_cold_into_outbuf(
                                &spec,
                                p_ino,
                                None,
                                Some(&fh),
                                r.offset,
                                r.size as u64,
                                out_buf,
                            ) {
                                Ok((got, src)) => {
                                    let lbl = self.record_cold_read_metrics(got as u64, src);
                                    (Ok(()), lbl, false)
                                }
                                Err(e) => (Err(e), "s3", false),
                            };
                        }
                    }
                }
                out_buf.advance(n as usize);
                self.metrics
                    .read_flash_bytes
                    .fetch_add(n as u64, Ordering::Relaxed);
                (Ok(()), "flash", false)
            }
            FileHandleKind::ColdRead {
                spec,
                parent_ino,
                s3_key,
                ..
            } => {
                self.throttle_read(r.size as u64);
                // If this inode was hydrated to hot flash since the ColdRead handle opened,
                // read from the live hot inode instead of serving stale immutable S3 bytes!
                if let Some(ref ent) = fh.inode {
                    if !ent.has_tier.load(Ordering::Acquire) {
                        if ent.has_dirty_writebuf.load(Ordering::Acquire) {
                            if let Err(e) = self.flush_inode_writebuf(ent) {
                                return (Err(e), "flash", false);
                            }
                        }
                        if let Ok(fd_arc) = ent.get_or_open_ro_fd(self.s3.is_some()) {
                            let (ptr, cap) = match out_buf.try_spare_mut_ptr(r.size as usize) {
                                Ok(v) => v,
                                Err(e) => return (Err(e), "flash", false),
                            };
                            let n = unsafe {
                                libc::pread(
                                    fd_arc.as_raw_fd(),
                                    ptr as *mut libc::c_void,
                                    cap,
                                    r.offset as libc::off_t,
                                )
                            };
                            if n < 0 {
                                return (Err(sys::last_errno()), "flash", false);
                            }
                            out_buf.advance(n as usize);
                            self.metrics
                                .read_flash_bytes
                                .fetch_add(n as u64, Ordering::Relaxed);
                            return (Ok(()), "flash", false);
                        }
                    }
                }
                match self.read_cold_into_outbuf(
                    spec,
                    *parent_ino,
                    s3_key.as_ref(),
                    Some(&fh),
                    r.offset,
                    r.size as u64,
                    out_buf,
                ) {
                    Ok((got, src)) => {
                        let lbl = self.record_cold_read_metrics(got as u64, src);
                        (Ok(()), lbl, false)
                    }
                    Err(e) => (Err(e), "s3", false),
                }
            }
        }
    }

    #[inline]
    fn record_cold_read_metrics(&self, n: u64, src: ColdReadSource) -> &'static str {
        match src {
            ColdReadSource::RamPack => {
                self.metrics.read_ram_bytes.fetch_add(n, Ordering::Relaxed);
                "ram_pack"
            }
            ColdReadSource::NvmeL2 => {
                self.metrics.read_nvme_bytes.fetch_add(n, Ordering::Relaxed);
                "nvme_l2"
            }
            ColdReadSource::S3 => {
                self.metrics.read_s3_bytes.fetch_add(n, Ordering::Relaxed);
                "s3"
            }
        }
    }

    /// Zero-allocation cold read path writing directly into `out_buf` (with coalesced `.tar` pack prefetch
    /// and demand-first progressive `8 MiB` slab streaming + bounded concurrency prefetch for `COLD_LARGE`).
    #[allow(clippy::too_many_arguments)]
    fn read_cold_into_outbuf(
        &self,
        spec: &TierSpec,
        parent_ino: u64,
        precomputed_s3_key: Option<&Arc<str>>,
        fh_opt: Option<&FileHandle>,
        offset: u64,
        size: u64,
        out_buf: &mut AlignedOutBuf,
    ) -> Result<(usize, ColdReadSource), i32> {
        let total = spec.logical_size();
        if offset >= total || size == 0 {
            return Ok((0, ColdReadSource::RamPack));
        }
        let to_read = size.min(total - offset);
        let to_read_usize = usize::try_from(to_read).map_err(|_| libc::ENOMEM)?;
        let Some(ref s3) = self.s3 else {
            return Err(libc::EIO);
        };
        let start_out_len = out_buf.len();

        let (written, source) = match spec {
            TierSpec::Pack {
                pack_id, off, len, ..
            } => {
                let owned_key;
                let s3_key: &str = match precomputed_s3_key {
                    Some(k) => k.as_ref(),
                    None => {
                        owned_key = s3
                            .volume_pack_key(self.storage_id(), pack_id)
                            .map_err(|_| libc::EINVAL)?;
                        owned_key.as_str()
                    }
                };
                let abs_off = off.checked_add(offset).ok_or(libc::EOVERFLOW)?;
                let clamped = to_read.min(len.saturating_sub(offset)) as usize;
                let (dst_ptr, _) = out_buf.try_spare_mut_ptr(clamped)?;
                let dst_slice = unsafe { std::slice::from_raw_parts_mut(dst_ptr, clamped) };

                if let Some((got, src)) = self.cache.copy_slice_into(s3_key, abs_off, dst_slice) {
                    out_buf.advance(got);
                    (got, src)
                } else {
                    if self.cache.seq_detector.record_hit(&self.vol_id, parent_ino) {
                        let _ = self.cache.spawn_or_join_pack_prefetch(
                            &self.rt,
                            s3.clone(),
                            self.vol_id.clone(),
                            s3_key.to_string(),
                        );
                        // Coalesce onto the in-flight striped 64 MiB pack download instead of hammering S3 with small GETs!
                        self.rt.block_on(
                            self.cache
                                .wait_inflight(s3_key, Duration::from_millis(3500)),
                        );
                        if let Some((got, src)) =
                            self.cache.copy_slice_into(s3_key, abs_off, dst_slice)
                        {
                            out_buf.advance(got);
                            let written = got;
                            if offset == 0 && written as u64 == total {
                                if let Some(expected) = spec.xxh3() {
                                    let payload =
                                        &out_buf.as_slice()[start_out_len..start_out_len + written];
                                    if expected != 0
                                        && xxhash_rust::xxh3::xxh3_64(payload) != expected
                                    {
                                        self.cache.evict_key(s3_key);
                                        out_buf.truncate(start_out_len);
                                        return Err(libc::EIO);
                                    }
                                }
                            }
                            return Ok((written, src));
                        }
                    }
                    let data = self
                        .rt
                        .block_on(s3.get_range(&self.vol_id, s3_key, abs_off, clamped as u64))
                        .map_err(|e| {
                            tracing::error!(
                                vol_id = %self.vol_id,
                                key = %s3_key,
                                error = %e,
                                "cold pack S3 range read failed"
                            );
                            libc::EIO
                        })?;
                    out_buf.extend_from_slice(&data);
                    (data.len(), ColdReadSource::S3)
                }
            }
            TierSpec::Large { blob_id, .. } => {
                let s3_key: Arc<str> = match precomputed_s3_key {
                    Some(k) => k.clone(),
                    None => Arc::from(
                        s3.volume_large_key(self.storage_id(), blob_id)
                            .map_err(|_| libc::EINVAL)?,
                    ),
                };

                // Async-readahead-aware sequential stream detector (handles concurrent out-of-order FUSE_ASYNC_READs)
                let (is_seq, seq_hits) = if let Some(fh) = fh_opt {
                    let next_end = offset.saturating_add(to_read);
                    let prev_end = fh.last_read_end.swap(next_end, Ordering::Relaxed);
                    let near_seq = offset == 0
                        || (prev_end != u64::MAX
                            && offset <= prev_end.saturating_add(32 * 1024 * 1024)
                            && next_end.saturating_add(32 * 1024 * 1024) >= prev_end);
                    if near_seq {
                        let hits = fh.seq_hits.fetch_add(1, Ordering::Relaxed) + 1;
                        (true, hits)
                    } else {
                        fh.seq_hits.store(0, Ordering::Relaxed);
                        (false, 0)
                    }
                } else {
                    (offset == 0, 1)
                };
                let mut cur_pos = offset;
                let end_pos = offset + to_read;
                let mut dominant_src = ColdReadSource::RamPack;
                let mut total_copied = 0usize;

                while cur_pos < end_pos {
                    let chunk_idx = cur_pos / LARGE_COLD_CHUNK_BYTES;
                    let in_chunk_off = (cur_pos % LARGE_COLD_CHUNK_BYTES) as usize;
                    let chunk_avail = LARGE_COLD_CHUNK_BYTES - (in_chunk_off as u64);
                    let step = ((end_pos - cur_pos).min(chunk_avail)) as usize;

                    // 1. DEMAND-FIRST: grab cached/streaming slot or start progressive S3 fetch for `chunk_idx` FIRST
                    //    (never queued behind background prefetches!)
                    let (slot, src) = if let Some(existing) =
                        self.cache.get_large_slot(&s3_key, chunk_idx)
                    {
                        (existing, ColdReadSource::RamPack)
                    } else {
                        self.cache
                            .start_or_get_large_slot(
                                &self.rt,
                                s3,
                                &self.vol_id,
                                &s3_key,
                                chunk_idx,
                                total,
                            )
                            .map_err(|e| {
                                tracing::error!(
                                    vol_id = %self.vol_id,
                                    key = %s3_key,
                                    error = %e,
                                    "cold large S3 chunk start failed"
                                );
                                libc::EIO
                            })?
                    };

                    if src == ColdReadSource::S3 {
                        dominant_src = ColdReadSource::S3;
                    } else if src == ColdReadSource::NvmeL2
                        && dominant_src == ColdReadSource::RamPack
                    {
                        dominant_src = ColdReadSource::NvmeL2;
                    }

                    // 2. THEN spawn bounded concurrency lookahead (`3 -> 6` x 8 MiB chunks ahead)
                    if is_seq && total > LARGE_COLD_CHUNK_BYTES {
                        let window = if seq_hits < 4 {
                            3
                        } else {
                            LARGE_PREFETCH_WINDOW_CHUNKS
                        };
                        self.cache.spawn_large_window_prefetch(
                            &self.rt,
                            s3,
                            &self.vol_id,
                            &s3_key,
                            chunk_idx + 1,
                            window,
                            total,
                        );
                    }

                    // 3. Progressively copy `[in_chunk_off .. in_chunk_off + step]` directly into `AlignedOutBuf`
                    //    as soon as those bytes arrive in the pre-faulted slab (zero `rt.block_on` overhead!)
                    let (dst_ptr, _) = out_buf.try_spare_mut_ptr(step)?;
                    let dst_slice = unsafe { std::slice::from_raw_parts_mut(dst_ptr, step) };
                    let (got, just_consumed) = slot.read_into_blocking(
                        in_chunk_off,
                        dst_slice,
                        self.cache.now_ms(),
                        Duration::from_secs(60),
                    )?;
                    if just_consumed {
                        self.cache.mark_large_chunk_consumed(&s3_key, chunk_idx);
                    }
                    if got == 0 {
                        break;
                    }
                    out_buf.advance(got);
                    total_copied += got;
                    cur_pos += got as u64;
                }
                (total_copied, dominant_src)
            }
            TierSpec::External { bucket, key, .. } => {
                let cache_key = format!("ext://{}/{}", bucket, key);
                let (dst_ptr, _) = out_buf.try_spare_mut_ptr(to_read_usize)?;
                let dst_slice = unsafe { std::slice::from_raw_parts_mut(dst_ptr, to_read_usize) };
                if let Some((got, src)) = self.cache.copy_slice_into(&cache_key, offset, dst_slice)
                {
                    out_buf.advance(got);
                    (got, src)
                } else {
                    let data = self
                        .rt
                        .block_on(s3.get_range_external(&self.vol_id, bucket, key, offset, to_read))
                        .map_err(|e| {
                            tracing::error!(
                                vol_id = %self.vol_id,
                                bucket,
                                key,
                                error = %e,
                                "external S3 read failed"
                            );
                            libc::EIO
                        })?;
                    out_buf.extend_from_slice(&data);
                    (data.len(), ColdReadSource::S3)
                }
            }
        };

        // Verify full-file XXH3 integrity when reading an entire managed cold file in one shot
        if offset == 0 && written as u64 == total {
            if let Some(expected) = spec.xxh3() {
                let payload = &out_buf.as_slice()[start_out_len..start_out_len + written];
                if expected != 0 && xxhash_rust::xxh3::xxh3_64(payload) != expected {
                    tracing::error!(
                        vol_id = %self.vol_id,
                        "cold read XXH3 integrity mismatch detected"
                    );
                    match spec {
                        TierSpec::Pack { pack_id, .. } => {
                            if let Ok(k) = s3.volume_pack_key(self.storage_id(), pack_id) {
                                self.cache.evict_key(&k);
                            }
                        }
                        TierSpec::Large { blob_id, .. } => {
                            let key_arc: Option<Arc<str>> = precomputed_s3_key.cloned().or_else(|| {
                                s3.volume_large_key(self.storage_id(), blob_id)
                                    .ok()
                                    .map(Arc::<str>::from)
                            });
                            if let Some(k) = key_arc {
                                let num_chunks = total.div_ceil(LARGE_COLD_CHUNK_BYTES);
                                for cidx in 0..num_chunks {
                                    self.cache.evict_large_chunk(&k, cidx);
                                }
                            }
                        }
                        TierSpec::External { bucket, key, .. } => {
                            self.cache.evict_key(&format!("ext://{}/{}", bucket, key));
                        }
                    }
                    out_buf.truncate(start_out_len);
                    return Err(libc::EIO);
                }
            }
        }
        Ok((written, source))
    }

    fn read_cold_range(
        &self,
        spec: &TierSpec,
        parent_ino: u64,
        offset: u64,
        size: u64,
    ) -> Result<(bytes::Bytes, ColdReadSource), i32> {
        let cap = (size as usize).clamp(4096, 16 * 1024 * 1024 + 4096);
        let mut tmp = AlignedOutBuf::with_capacity(cap);
        let (n, src) =
            self.read_cold_into_outbuf(spec, parent_ino, None, None, offset, size, &mut tmp)?;
        Ok((bytes::Bytes::copy_from_slice(&tmp.as_slice()[..n]), src))
    }

    /// Stream a `TierSpec` directly into a file descriptor with constant memory (~16MiB) and verify XXH3.
    fn stream_spec_into_file(&self, spec: &TierSpec, dst_file: &mut File) -> Result<(), i32> {
        let Some(ref s3) = self.s3 else {
            return Err(libc::EIO);
        };
        let total = spec.logical_size();
        let computed_xxh3 = match spec {
            TierSpec::Pack {
                pack_id, off, len, ..
            } => {
                let s3_key = s3
                    .volume_pack_key(self.storage_id(), pack_id)
                    .map_err(|_| libc::EINVAL)?;
                if let Some((data, _)) = self.cache.get_slice(&s3_key, *off, *len) {
                    use std::io::Write;
                    dst_file.write_all(&data).map_err(|_| libc::EIO)?;
                    xxhash_rust::xxh3::xxh3_64(&data)
                } else {
                    self.rt
                        .block_on(s3.download_to_writer(
                            &self.vol_id,
                            None,
                            &s3_key,
                            *off,
                            *len,
                            dst_file,
                        ))
                        .map_err(|e| {
                            tracing::error!(vol_id = %self.vol_id, key = %s3_key, error = %e, "streaming pack hydrate failed");
                            libc::EIO
                        })?
                }
            }
            TierSpec::Large { blob_id, .. } => {
                let s3_key = s3
                    .volume_large_key(self.storage_id(), blob_id)
                    .map_err(|_| libc::EINVAL)?;
                self.rt
                    .block_on(s3.download_to_writer(
                        &self.vol_id,
                        None,
                        &s3_key,
                        0,
                        total,
                        dst_file,
                    ))
                    .map_err(|e| {
                        tracing::error!(vol_id = %self.vol_id, key = %s3_key, error = %e, "streaming large hydrate failed");
                        libc::EIO
                    })?
            }
            TierSpec::External { bucket, key, .. } => self
                .rt
                .block_on(s3.download_to_writer(
                    &self.vol_id,
                    Some(bucket.as_str()),
                    key,
                    0,
                    total,
                    dst_file,
                ))
                .map_err(|e| {
                    tracing::error!(vol_id = %self.vol_id, bucket, key, error = %e, "streaming external hydrate failed");
                    libc::EIO
                })?,
        };

        if let Some(expected) = spec.xxh3() {
            if expected != 0 && computed_xxh3 != expected {
                tracing::error!(
                    vol_id = %self.vol_id,
                    expected = format_args!("{:016x}", expected),
                    actual = format_args!("{:016x}", computed_xxh3),
                    "cold hydration XXH3 checksum mismatch"
                );
                return Err(libc::EIO);
            }
        }
        Ok(())
    }

    /// Crash-atomic, bounded-memory, hardlink-safe CoW hydration (caller MUST hold `ent.hydrate_lock`).
    fn hydrate_cold_inode_locked(&self, ent: &Arc<InodeEntry>, spec: &TierSpec) -> Result<(), i32> {
        self.hydrate_cold_inode_locked_ex(ent, spec, true, None)
    }

    /// In-place CoW hydration preserving the existing backing inode so already-open `FileHandleKind::Hot`
    /// descriptors (e.g. after zero-copy cold `copy_file_range`) remain attached to the live file!
    fn hydrate_cold_inode_in_place_locked(
        &self,
        ent: &Arc<InodeEntry>,
        spec: &TierSpec,
        existing_wfd: Option<RawFd>,
    ) -> Result<(), i32> {
        self.hydrate_cold_inode_locked_ex(ent, spec, false, existing_wfd)
    }

    /// If a peer RWX node atomically CoW-hydrated a cold stub via `renameat2`, our cached
    /// `O_PATH` fd still points to the retired, now-unlinked 0-byte stub (`st_nlink == 0`).
    /// Re-bind `ent` to the live hydrated inode at `parent/target_name` so reads/writes hit
    /// the shared hot file instead of an orphaned unlinked stub.
    fn try_adopt_peer_hydrated_inode(&self, ent: &Arc<InodeEntry>, cur_st: &libc::stat) -> bool {
        if ent.is_unlinked() {
            return false;
        }
        let Some((pid, target_name)) = ent.parent_name.read().clone() else {
            return false;
        };
        let Some(parent) = self.inodes.get(pid) else {
            return false;
        };
        let pfd = parent.fd_guard();
        let Ok(pst) = sys::fstatat_nofollow(pfd.as_raw_fd(), &target_name) else {
            return false;
        };
        if (pst.st_mode & libc::S_IFMT) != libc::S_IFREG {
            return false;
        }
        if pst.st_dev == cur_st.st_dev && pst.st_ino == cur_st.st_ino {
            return false;
        }
        let Ok(new_opath) = Self::open_child_opath(pfd.as_raw_fd(), &target_name) else {
            return false;
        };
        let Ok(nst) = sys::fstat_empty_path(new_opath.as_raw_fd()) else {
            return false;
        };
        if (nst.st_mode & libc::S_IFMT) != libc::S_IFREG {
            return false;
        }
        if self.detect_tier(new_opath.as_raw_fd(), &nst).is_some() {
            return false;
        }
        #[allow(clippy::unnecessary_cast)]
        let (ndev, nino) = (nst.st_dev as u64, nst.st_ino as u64);
        // Never overwrite another live InodeEntry's (dev, ino) mapping
        if self
            .inodes
            .find_by_dev_ino(ndev, nino)
            .is_some_and(|other| other.nodeid != ent.nodeid)
        {
            return false;
        }
        ent.replace_fd(new_opath);
        self.inodes.rekey_dev_ino(ent, ndev, nino);
        ent.set_tier(None);
        ent.clear_had_tier();
        self.inodes.untrack_special_parent(ent);
        #[allow(clippy::unnecessary_cast)]
        ent.last_known_size
            .store(nst.st_size as i64, Ordering::Release);
        true
    }

    fn hydrate_cold_inode_locked_ex(
        &self,
        ent: &Arc<InodeEntry>,
        spec: &TierSpec,
        allow_atomic_rename: bool,
        existing_wfd: Option<RawFd>,
    ) -> Result<(), i32> {
        let total = spec.logical_size();
        let efd = ent.fd_guard();
        let st = sys::fstat_empty_path(efd.as_raw_fd())?;
        let pn = ent.parent_name.read().clone();

        // If a peer RWX node already CoW-hydrated and unlinked our cached stub, adopt its live hot inode!
        if allow_atomic_rename
            && st.st_nlink == 0
            && !ent.is_unlinked()
            && self.try_adopt_peer_hydrated_inode(ent, &st)
        {
            return Ok(());
        }

        // Only use atomic temp-file + rename when permitted, single-linked, AND parent_name still points to the EXACT same (dev, ino)!
        if allow_atomic_rename && st.st_nlink == 1 {
            if let Some((pid, target_name)) = pn {
                if let Some(parent) = self.inodes.get(pid) {
                    let pfd = parent.fd_guard();
                    // Acquire cross-node exclusive OFD lock on the original cold stub inode before streaming
                    // so concurrent RWX writers serialize cleanly and never overwrite each other's hydrated data.
                    let old_rw_fd = sys::open_proc_fd_owned(efd.as_raw_fd(), libc::O_RDWR).ok();
                    let mut lock_acquired = false;
                    let mut lock_unsupported = false;
                    if let Some(ref rw_fd) = old_rw_fd {
                        #[allow(clippy::unnecessary_cast)]
                        for _ in 0..600 {
                            match sys::try_ofd_lock(rw_fd.as_raw_fd(), libc::F_WRLCK as i16) {
                                Ok(()) => {
                                    lock_acquired = true;
                                    break;
                                }
                                Err(libc::EAGAIN | libc::EACCES) => {
                                    // Fast-path exit as soon as peer finishes renaming `target_name`
                                    if let Ok(pst) =
                                        sys::fstatat_nofollow(pfd.as_raw_fd(), &target_name)
                                    {
                                        if pst.st_dev != st.st_dev || pst.st_ino != st.st_ino {
                                            break;
                                        }
                                    }
                                    std::thread::sleep(Duration::from_millis(5));
                                }
                                Err(_) => {
                                    lock_unsupported = true;
                                    break;
                                }
                            }
                        }
                    }

                    // Re-verify after acquiring cross-node lock whether a peer RWX node ALREADY hydrated `target_name`.
                    if self.try_adopt_peer_hydrated_inode(ent, &st) {
                        return Ok(());
                    }
                    if let Ok(re_st) = sys::fstat_empty_path(efd.as_raw_fd()) {
                        if self.detect_tier(efd.as_raw_fd(), &re_st).is_none() {
                            ent.set_tier(None);
                            ent.clear_had_tier();
                            self.inodes.untrack_special_parent(ent);
                            #[allow(clippy::unnecessary_cast)]
                            ent.last_known_size
                                .store(re_st.st_size as i64, Ordering::Release);
                            return Ok(());
                        }
                    }
                    // Fail closed with EAGAIN if another writer still holds F_WRLCK past 3s timeout
                    if old_rw_fd.is_some() && !lock_acquired && !lock_unsupported {
                        return Err(libc::EAGAIN);
                    }

                    let still_same = sys::fstatat_nofollow(pfd.as_raw_fd(), &target_name)
                        .map(|pst| pst.st_dev == st.st_dev && pst.st_ino == st.st_ino)
                        .unwrap_or(false);
                    if still_same {
                        let tmp_name =
                            CString::new(format!(".arc_tmp.{}", Uuid::new_v4().simple())).unwrap();
                        if let Ok(tfd) = sys::openat2_no_symlinks_owned(
                            pfd.as_raw_fd(),
                            &tmp_name,
                            (libc::O_CREAT | libc::O_EXCL | libc::O_RDWR) as u64,
                            0o600,
                        ) {
                            let mut tmp_file = File::from(tfd);
                            if let Err(e) = self.stream_spec_into_file(spec, &mut tmp_file) {
                                drop(tmp_file);
                                let _ = unsafe {
                                    libc::unlinkat(pfd.as_raw_fd(), tmp_name.as_ptr(), 0)
                                };
                                return Err(e);
                            }
                            let _ =
                                unsafe { libc::fchown(tmp_file.as_raw_fd(), st.st_uid, st.st_gid) };
                            let _ = unsafe {
                                libc::fchmod(
                                    tmp_file.as_raw_fd(),
                                    (st.st_mode & 0o7777) as libc::mode_t,
                                )
                            };
                            // Preserve allowed user xattrs (including user.arc.pin / POSIX ACLs) across CoW rename
                            if let Ok(raw_xattrs) = sys::listxattr_fd(efd.as_raw_fd()) {
                                for item in raw_xattrs.split(|&b| b == 0) {
                                    if item.is_empty() {
                                        continue;
                                    }
                                    let xname = String::from_utf8_lossy(item);
                                    if Self::is_allowed_user_xattr(&xname) {
                                        if let Ok(cname) = CString::new(item) {
                                            if let Ok(xval) =
                                                sys::getxattr_fd(efd.as_raw_fd(), &cname)
                                            {
                                                let _ = sys::setxattr_fd(
                                                    tmp_file.as_raw_fd(),
                                                    &cname,
                                                    &xval,
                                                    0,
                                                );
                                            }
                                        }
                                    }
                                }
                            }
                            // Preserve original atime/mtime across CoW hydration
                            let orig_times = [
                                libc::timespec {
                                    tv_sec: st.st_atime,
                                    tv_nsec: st.st_atime_nsec,
                                },
                                libc::timespec {
                                    tv_sec: st.st_mtime,
                                    tv_nsec: st.st_mtime_nsec,
                                },
                            ];
                            let _ = unsafe {
                                libc::futimens(tmp_file.as_raw_fd(), orig_times.as_ptr())
                            };
                            let _ = sys::fdatasync_fd(tmp_file.as_raw_fd());
                            let new_st = sys::fstat_empty_path(tmp_file.as_raw_fd())?;
                            // Capture stable O_PATH fd directly from tmp_file BEFORE rename (zero post-rename TOCTOU!)
                            let pre_opath = sys::open_proc_fd_owned(
                                tmp_file.as_raw_fd(),
                                sys::O_PATH_FLAG | libc::O_CLOEXEC,
                            )
                            .ok();
                            drop(tmp_file);

                            if let Err(e) = sys::renameat2(
                                pfd.as_raw_fd(),
                                &tmp_name,
                                pfd.as_raw_fd(),
                                &target_name,
                                0,
                            ) {
                                let _ = unsafe {
                                    libc::unlinkat(pfd.as_raw_fd(), tmp_name.as_ptr(), 0)
                                };
                                return Err(e);
                            }
                            // Persist directory entry rename
                            if let Ok(pdir_ro) = sys::open_proc_fd_owned(
                                pfd.as_raw_fd(),
                                libc::O_RDONLY | libc::O_DIRECTORY,
                            ) {
                                let _ = unsafe { libc::fsync(pdir_ro.as_raw_fd()) };
                            }
                            // Atomic single-winner stub retirement on the original cold inode:
                            // guarantees at most ONE node across an RWX cluster emits `-ref_len`
                            // even if the backing FS does not enforce cross-node OFD locks!
                            let retire_fd = old_rw_fd
                                .as_ref()
                                .map(|f| f.as_raw_fd())
                                .unwrap_or_else(|| efd.as_raw_fd());
                            let retired = sys::removexattr_fd(retire_fd, c"user.arc.tier").is_ok();
                            drop(old_rw_fd);

                            // If a racing peer without cross-node OFD locks replaced target_name after our rename,
                            // adopt the live on-disk inode rather than our now-unlinked pre_opath.
                            let adopted_live = self.try_adopt_peer_hydrated_inode(ent, &new_st);
                            if !adopted_live {
                                if let Some(new_opath) = pre_opath.or_else(|| {
                                    Self::open_child_opath(pfd.as_raw_fd(), &target_name).ok()
                                }) {
                                    ent.replace_fd(new_opath);
                                    #[allow(clippy::unnecessary_cast)]
                                    self.inodes.rekey_dev_ino(
                                        ent,
                                        new_st.st_dev as u64,
                                        new_st.st_ino as u64,
                                    );
                                }
                                ent.set_tier(None);
                                ent.clear_had_tier();
                                self.inodes.untrack_special_parent(ent);
                                ent.last_known_size.store(total as i64, Ordering::Release);
                            }
                            if retired {
                                if let Some(bid) = spec.managed_blob_id() {
                                    let _ = self.ledger.append_ref_delta(
                                        self.storage_id(),
                                        &self.node_name,
                                        bid,
                                        -(spec.ref_len() as i64),
                                    );
                                }
                                self.quota.add_s3(-(total as i64));
                                self.quota.add_flash(total as i64);
                            }
                            return Ok(());
                        }
                    }
                }
            }
        }

        // In-place hydration for hardlinked files (`st_nlink > 1`), already-open Hot handles, or unlinked/renamed inodes (preserves inode identity!)
        // When `existing_wfd` is provided, dup it FIRST so we share the caller's Open File Description
        // (allowing lock upgrade `F_RDLCK -> F_WRLCK` without self-conflicting with the caller's own OFD lock!).
        let (wfd, restore_rdlock_on_drop) = if let Some(raw_wfd) = existing_wfd {
            let duped = unsafe { libc::dup(raw_wfd) };
            if duped >= 0 {
                unsafe { libc::lseek(duped, 0, libc::SEEK_SET) };
                (unsafe { OwnedFd::from_raw_fd(duped) }, self.s3.is_some())
            } else {
                (sys::open_proc_fd_owned(efd.as_raw_fd(), libc::O_RDWR)?, false)
            }
        } else {
            (sys::open_proc_fd_owned(efd.as_raw_fd(), libc::O_RDWR)?, false)
        };
        struct RestoreRdlockGuard {
            fd: RawFd,
            restore: bool,
        }
        impl Drop for RestoreRdlockGuard {
            fn drop(&mut self) {
                if self.restore {
                    #[allow(clippy::unnecessary_cast)]
                    let _ = sys::try_ofd_lock(self.fd, libc::F_RDLCK as i16);
                }
            }
        }
        let mut rdlock_guard = RestoreRdlockGuard {
            fd: wfd.as_raw_fd(),
            restore: false,
        };
        // Serialize cross-node in-place hydration via exclusive OFD F_WRLCK before streaming
        let mut ip_lock_ok = false;
        let mut ip_lock_unsupported = false;
        #[allow(clippy::unnecessary_cast)]
        for _ in 0..600 {
            match sys::try_ofd_lock(wfd.as_raw_fd(), libc::F_WRLCK as i16) {
                Ok(()) => {
                    ip_lock_ok = true;
                    rdlock_guard.restore = restore_rdlock_on_drop;
                    break;
                }
                Err(libc::EAGAIN | libc::EACCES) => {
                    if let Ok(re_st) = sys::fstat_empty_path(wfd.as_raw_fd()) {
                        if re_st.st_size > 0 || self.detect_tier(wfd.as_raw_fd(), &re_st).is_none()
                        {
                            ent.set_tier(None);
                            ent.clear_had_tier();
                            self.inodes.untrack_special_parent(ent);
                            #[allow(clippy::unnecessary_cast)]
                            ent.last_known_size
                                .store(re_st.st_size as i64, Ordering::Release);
                            return Ok(());
                        }
                    }
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(_) => {
                    ip_lock_unsupported = true;
                    break;
                }
            }
        }
        if !ip_lock_ok && !ip_lock_unsupported {
            return Err(libc::EAGAIN);
        }
        // Re-verify under F_WRLCK that a peer didn't already hydrate this inode in place
        let locked_st = sys::fstat_empty_path(wfd.as_raw_fd())?;
        if locked_st.st_size > 0 || self.detect_tier(wfd.as_raw_fd(), &locked_st).is_none() {
            ent.set_tier(None);
            ent.clear_had_tier();
            self.inodes.untrack_special_parent(ent);
            #[allow(clippy::unnecessary_cast)]
            ent.last_known_size
                .store(locked_st.st_size as i64, Ordering::Release);
            return Ok(());
        }
        let mut wfile = File::from(wfd);
        if let Err(e) = self.stream_spec_into_file(spec, &mut wfile) {
            let _ = unsafe { libc::ftruncate(wfile.as_raw_fd(), 0) };
            return Err(e);
        }
        let orig_times = [
            libc::timespec {
                tv_sec: st.st_atime,
                tv_nsec: st.st_atime_nsec,
            },
            libc::timespec {
                tv_sec: st.st_mtime,
                tv_nsec: st.st_mtime_nsec,
            },
        ];
        let _ = unsafe { libc::futimens(wfile.as_raw_fd(), orig_times.as_ptr()) };
        let _ = sys::fdatasync_fd(wfile.as_raw_fd());
        let cname = CString::new(XATTR_TIER).unwrap();
        let removed = sys::removexattr_fd(efd.as_raw_fd(), &cname).is_ok();
        drop(rdlock_guard);
        drop(wfile);
        ent.set_tier(None);
        ent.clear_had_tier();
        self.inodes.untrack_special_parent(ent);
        ent.last_known_size.store(total as i64, Ordering::Release);
        if removed {
            if let Some(bid) = spec.managed_blob_id() {
                let _ = self.ledger.append_ref_delta(
                    self.storage_id(),
                    &self.node_name,
                    bid,
                    -(spec.ref_len() as i64),
                );
            }
            self.quota.add_s3(-(total as i64));
            self.quota.add_flash(total as i64);
        }
        Ok(())
    }

    /// Public safe hydration for background warmup (streams into existing inode or atomic rename with lock + xxh3 verify).
    pub fn hydrate_confined_file(&self, rel_path: &std::path::Path) -> Result<u64> {
        let clean = validate_relative_subpath(&rel_path.to_string_lossy())?;
        let opath = sys::open_subpath_confined(
            &self.data_root,
            &clean,
            sys::O_PATH_FLAG | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
        .map_err(|e| anyhow!("open_subpath_confined failed errno={}", e))?;
        let st = sys::fstat_empty_path(opath.as_raw_fd())
            .map_err(|e| anyhow!("fstat failed errno={}", e))?;
        if (st.st_mode & libc::S_IFMT) != libc::S_IFREG || st.st_size > 0 {
            return Ok(0);
        }
        let Some(spec) = self.detect_tier(opath.as_raw_fd(), &st) else {
            return Ok(0);
        };
        #[allow(clippy::unnecessary_cast)]
        let (dev, ino) = (st.st_dev as u64, st.st_ino as u64);
        let sz = spec.logical_size();

        // If inode is tracked in FUSE InodeTable, serialize through its hydrate_lock!
        if let Some(ent) = self.inodes.find_by_dev_ino(dev, ino) {
            let _hg = ent.hydrate_lock.lock();
            let efd = ent.fd_guard();
            let cur_st = sys::fstat_empty_path(efd.as_raw_fd())
                .map_err(|e| anyhow!("re-stat failed errno={}", e))?;
            if let Some(cur_spec) = self.detect_tier(efd.as_raw_fd(), &cur_st) {
                self.hydrate_cold_inode_locked(&ent, &cur_spec)
                    .map_err(|e| anyhow!("hydrate failed errno={}", e))?;
                return Ok(cur_spec.logical_size());
            }
            return Ok(0);
        }

        // Untracked by FUSE cache: prefer crash-atomic CoW `.arc_tmp` + `rename` for single-link files
        // so an abrupt crash mid-warmup NEVER leaves a half-written file misclassified as hot!
        let old_rw_fd = sys::open_proc_fd_owned(opath.as_raw_fd(), libc::O_RDWR).ok();
        if let Some(ref rw_fd) = old_rw_fd {
            #[allow(clippy::unnecessary_cast)]
            if sys::try_ofd_lock(rw_fd.as_raw_fd(), libc::F_WRLCK as i16).is_err() {
                return Ok(0);
            }
        }
        let cur_st = sys::fstat_empty_path(opath.as_raw_fd())
            .map_err(|e| anyhow!("fstat locked failed errno={}", e))?;
        if cur_st.st_size > 0 {
            return Ok(0);
        }
        let Some(cur_spec) = self.detect_tier(opath.as_raw_fd(), &cur_st) else {
            return Ok(0);
        };

        if cur_st.st_nlink == 1 {
            if let Some(fname_os) = clean.file_name() {
                use std::os::unix::ffi::OsStrExt;
                if let Ok(target_name) = CString::new(fname_os.as_bytes()) {
                    let parent_rel = clean.parent().unwrap_or_else(|| std::path::Path::new(""));
                    if let Ok(pfd) = sys::open_subpath_confined(
                        &self.data_root,
                        parent_rel,
                        libc::O_RDONLY | libc::O_DIRECTORY,
                    ) {
                        let still_same = sys::fstatat_nofollow(pfd.as_raw_fd(), &target_name)
                            .map(|pst| pst.st_dev == cur_st.st_dev && pst.st_ino == cur_st.st_ino)
                            .unwrap_or(false);
                        if still_same {
                            let tmp_name =
                                CString::new(format!(".arc_tmp.{}", Uuid::new_v4().simple()))
                                    .unwrap();
                            if let Ok(tfd) = sys::openat2_no_symlinks_owned(
                                pfd.as_raw_fd(),
                                &tmp_name,
                                (libc::O_CREAT | libc::O_EXCL | libc::O_RDWR) as u64,
                                0o600,
                            ) {
                                let mut tmp_file = File::from(tfd);
                                if let Err(e) = self.stream_spec_into_file(&cur_spec, &mut tmp_file)
                                {
                                    drop(tmp_file);
                                    let _ = unsafe {
                                        libc::unlinkat(pfd.as_raw_fd(), tmp_name.as_ptr(), 0)
                                    };
                                    return Err(anyhow!("stream hydrate failed errno={}", e));
                                }
                                let _ = unsafe {
                                    libc::fchown(
                                        tmp_file.as_raw_fd(),
                                        cur_st.st_uid,
                                        cur_st.st_gid,
                                    )
                                };
                                let _ = unsafe {
                                    libc::fchmod(
                                        tmp_file.as_raw_fd(),
                                        (cur_st.st_mode & 0o7777) as libc::mode_t,
                                    )
                                };
                                if let Ok(raw_xattrs) = sys::listxattr_fd(opath.as_raw_fd()) {
                                    for item in raw_xattrs.split(|&b| b == 0) {
                                        if item.is_empty() {
                                            continue;
                                        }
                                        let xname = String::from_utf8_lossy(item);
                                        if Self::is_allowed_user_xattr(&xname) {
                                            if let Ok(cname) = CString::new(item) {
                                                if let Ok(xval) =
                                                    sys::getxattr_fd(opath.as_raw_fd(), &cname)
                                                {
                                                    let _ = sys::setxattr_fd(
                                                        tmp_file.as_raw_fd(),
                                                        &cname,
                                                        &xval,
                                                        0,
                                                    );
                                                }
                                            }
                                        }
                                    }
                                }
                                let orig_times = [
                                    libc::timespec {
                                        tv_sec: cur_st.st_atime,
                                        tv_nsec: cur_st.st_atime_nsec,
                                    },
                                    libc::timespec {
                                        tv_sec: cur_st.st_mtime,
                                        tv_nsec: cur_st.st_mtime_nsec,
                                    },
                                ];
                                let _ = unsafe {
                                    libc::futimens(tmp_file.as_raw_fd(), orig_times.as_ptr())
                                };
                                let _ = sys::fdatasync_fd(tmp_file.as_raw_fd());
                                let new_st = sys::fstat_empty_path(tmp_file.as_raw_fd())
                                    .map_err(|e| anyhow!("fstat hydrated tmp failed errno={}", e))?;
                                let pre_opath = sys::open_proc_fd_owned(
                                    tmp_file.as_raw_fd(),
                                    sys::O_PATH_FLAG | libc::O_CLOEXEC,
                                )
                                .ok();
                                drop(tmp_file);

                                if let Err(e) = sys::renameat2(
                                    pfd.as_raw_fd(),
                                    &tmp_name,
                                    pfd.as_raw_fd(),
                                    &target_name,
                                    0,
                                ) {
                                    let _ = unsafe {
                                        libc::unlinkat(pfd.as_raw_fd(), tmp_name.as_ptr(), 0)
                                    };
                                    return Err(anyhow!("warmup CoW rename failed errno={}", e));
                                }
                                let _ = unsafe { libc::fsync(pfd.as_raw_fd()) };
                                let retire_fd = old_rw_fd
                                    .as_ref()
                                    .map(|f| f.as_raw_fd())
                                    .unwrap_or_else(|| opath.as_raw_fd());
                                if sys::removexattr_fd(retire_fd, c"user.arc.tier").is_ok() {
                                    if let Some(bid) = cur_spec.managed_blob_id() {
                                        let _ = self.ledger.append_ref_delta(
                                            self.storage_id(),
                                            &self.node_name,
                                            bid,
                                            -(cur_spec.ref_len() as i64),
                                        );
                                    }
                                    self.quota.add_s3(-(sz as i64));
                                    self.quota.add_flash(sz as i64);
                                }
                                drop(old_rw_fd);
                                if let Some(new_opath) = pre_opath {
                                    self.notify_inode_cow_hydrated(dev, ino, new_opath, &new_st);
                                } else {
                                    self.notify_inode_tier_changed(dev, ino, None);
                                }
                                return Ok(sz);
                            }
                        }
                    }
                }
            }
        }

        // Fallback in-place hydration for hardlinked files (`st_nlink > 1`)
        let wfd = match old_rw_fd {
            Some(f) => f,
            None => sys::open_proc_fd_owned(opath.as_raw_fd(), libc::O_RDWR)
                .map_err(|e| anyhow!("open_proc_fd failed errno={}", e))?,
        };
        let mut wfile = File::from(wfd);
        if let Err(e) = self.stream_spec_into_file(&cur_spec, &mut wfile) {
            let _ = unsafe { libc::ftruncate(wfile.as_raw_fd(), 0) };
            return Err(anyhow!("stream hydrate failed errno={}", e));
        }
        let orig_times = [
            libc::timespec {
                tv_sec: cur_st.st_atime,
                tv_nsec: cur_st.st_atime_nsec,
            },
            libc::timespec {
                tv_sec: cur_st.st_mtime,
                tv_nsec: cur_st.st_mtime_nsec,
            },
        ];
        let _ = unsafe { libc::futimens(wfile.as_raw_fd(), orig_times.as_ptr()) };
        let _ = sys::fdatasync_fd(wfile.as_raw_fd());
        let cname = CString::new(XATTR_TIER).unwrap();
        if sys::removexattr_fd(wfile.as_raw_fd(), &cname).is_ok() {
            if let Some(bid) = cur_spec.managed_blob_id() {
                let _ = self.ledger.append_ref_delta(
                    self.storage_id(),
                    &self.node_name,
                    bid,
                    -(cur_spec.ref_len() as i64),
                );
            }
            self.quota.add_s3(-(sz as i64));
            self.quota.add_flash(sz as i64);
        }
        self.notify_inode_tier_changed(dev, ino, None);
        Ok(sz)
    }

    fn op_write_with_inbuf(
        &self,
        hdr: &FuseInHeader,
        in_buf: &mut crate::writebuf::MmapInBuf,
        n: usize,
        out_buf: &mut AlignedOutBuf,
    ) -> Result<(), i32> {
        let hdr_len = std::mem::size_of::<FuseInHeader>();
        let write_in_len = std::mem::size_of::<FuseWriteIn>();
        let req_slice = in_buf.request_slice(n);
        if req_slice.len() < hdr_len + write_in_len {
            return Err(libc::EINVAL);
        }
        let body = &req_slice[hdr_len..];
        let w = read_struct::<FuseWriteIn>(body).ok_or(libc::EINVAL)?;
        let write_len = (w.size as usize).min(body.len().saturating_sub(write_in_len));
        let payload_off_in_req = hdr_len + write_in_len;

        let fh = self
            .inodes
            .files
            .get(&w.fh)
            .map(|v| v.clone())
            .ok_or(libc::EBADF)?;
        let fd_arc = match fh.kind {
            FileHandleKind::Hot { ref fd, .. } => fd,
            _ => return Err(libc::EBADF),
        };
        let fd = fd_arc.as_raw_fd();
        let ent = match fh.inode {
            Some(ref e) => e.clone(),
            None => self.inodes.get(fh.nodeid).ok_or(libc::ENOENT)?,
        };
        self.dir_prefetcher
            .invalidate_hot_cached(ent.dev_val(), ent.ino_val());

        if ent.has_tier.load(Ordering::Acquire) {
            let _hguard = ent.hydrate_lock.lock();
            let cur_efd = ent.fd_guard();
            if let Ok(cur_st) = sys::fstat_empty_path(cur_efd.as_raw_fd()) {
                if let Some(cur_spec) = self.detect_tier(cur_efd.as_raw_fd(), &cur_st) {
                    self.hydrate_cold_inode_in_place_locked(&ent, &cur_spec, Some(fd))?;
                }
            }
        }

        let off_i64 = i64::try_from(w.offset).map_err(|_| libc::EFBIG)?;
        let len_i64 = i64::try_from(write_len).map_err(|_| libc::EFBIG)?;
        let end_pos = off_i64.checked_add(len_i64).ok_or(libc::EFBIG)?;
        if end_pos > (16i64 << 40) {
            return Err(libc::EFBIG);
        }
        let prev_sz = ent.last_known_size.load(Ordering::Acquire);
        let growth = end_pos.saturating_sub(prev_sz).max(0);
        if growth > 0 {
            self.ensure_quota_ex(growth, 0, true)?;
        }
        self.throttle_write(write_len as u64);

        let is_sync_handle = ((fh.flags as i32) & (libc::O_SYNC | libc::O_DSYNC)) != 0;
        let kill_priv = (w.write_flags & FUSE_WRITE_KILL_SUIDGID) != 0
            || (hdr.uid != 0 && (ent.cached_mode.load(Ordering::Relaxed) & 0o6000) != 0);
        let sync_small_bypass = if ent.sync_write_hint.load(Ordering::Relaxed) {
            if write_len <= 16384 {
                true
            } else {
                ent.sync_write_hint.store(false, Ordering::Relaxed);
                false
            }
        } else {
            false
        };

        let trunc_ep = ent.truncate_epoch.load(Ordering::Acquire);
        let written = if self.writebuf_enabled.load(Ordering::Relaxed)
            && !fh.is_writable_passthrough
            && ent.active_passthrough_handles.load(Ordering::Acquire) == 0
            && !sys::is_o_direct(fh.flags)
            && !is_sync_handle
            && !kill_priv
            && !sync_small_bypass
        {
            crate::writebuf::buffered_write_inbuf(
                &ent.write_buf,
                &ent.has_dirty_writebuf,
                fd_arc,
                off_i64,
                in_buf,
                payload_off_in_req,
                write_len,
            )?
        } else {
            if ent.has_dirty_writebuf.load(Ordering::Acquire) {
                self.flush_inode_writebuf(&ent)?;
            }
            if kill_priv {
                if let Ok(st) = sys::fstat_empty_path(fd) {
                    let mut m = st.st_mode;
                    m &= !libc::S_ISUID;
                    if (m & libc::S_IXGRP) != 0 {
                        m &= !libc::S_ISGID;
                    }
                    if m != st.st_mode {
                        let _ = unsafe { libc::fchmod(fd, m) };
                        ent.update_mode_gid(sys::mode_u32(m), st.st_gid);
                    }
                }
            }
            let data = &in_buf.request_slice(payload_off_in_req + write_len)[payload_off_in_req..];
            let nw = unsafe {
                libc::pwrite(
                    fd,
                    data.as_ptr() as *const libc::c_void,
                    data.len(),
                    off_i64 as libc::off_t,
                )
            };
            if nw < 0 {
                return Err(sys::last_errno());
            }
            nw as usize
        };

        ent.last_stat_ctime_ns.store(0, Ordering::Release);
        let new_end = off_i64.saturating_add(written as i64);
        let actual_growth = if ent.truncate_epoch.load(Ordering::Acquire) == trunc_ep {
            Self::advance_inode_size(&ent, new_end)
        } else {
            let _hg = ent.hydrate_lock.lock();
            if let Ok(st) = sys::fstat_empty_path(fd) {
                #[allow(clippy::unnecessary_cast)]
                Self::advance_inode_size(&ent, st.st_size as i64)
            } else {
                0
            }
        };
        if actual_growth > 0 {
            self.add_hot_size_delta(ent.is_trash(), actual_growth);
            self.maybe_unpin_non_root_growth(&ent, hdr.uid, new_end);
        }
        self.metrics
            .write_bytes
            .fetch_add(written as u64, Ordering::Relaxed);

        let out = FuseWriteOut {
            size: written as u32,
            padding: 0,
        };
        out_buf.extend_from_slice(as_bytes(&out));
        Ok(())
    }

    fn op_write(
        &self,
        hdr: &FuseInHeader,
        body: &[u8],
        out_buf: &mut AlignedOutBuf,
    ) -> Result<(), i32> {
        let w = read_struct::<FuseWriteIn>(body).ok_or(libc::EINVAL)?;
        let data_off = std::mem::size_of::<FuseWriteIn>();
        let write_len = (w.size as usize).min(body.len().saturating_sub(data_off));
        let data = &body[data_off..data_off + write_len];

        let fh = self
            .inodes
            .files
            .get(&w.fh)
            .map(|v| v.clone())
            .ok_or(libc::EBADF)?;
        let fd_arc = match fh.kind {
            FileHandleKind::Hot { ref fd, .. } => fd,
            _ => return Err(libc::EBADF),
        };
        let fd = fd_arc.as_raw_fd();
        let ent = match fh.inode {
            Some(ref e) => e.clone(),
            None => self.inodes.get(fh.nodeid).ok_or(libc::ENOENT)?,
        };
        self.dir_prefetcher
            .invalidate_hot_cached(ent.dev_val(), ent.ino_val());

        // Guard against writing to a Hot handle whose inode was zero-copy stubbed via copy_file_range:
        // hydrate IN-PLACE so `fd` stays bound to the live inode (never rename-replace out from under `fd`!).
        if ent.has_tier.load(Ordering::Acquire) {
            let _hguard = ent.hydrate_lock.lock();
            let cur_efd = ent.fd_guard();
            if let Ok(cur_st) = sys::fstat_empty_path(cur_efd.as_raw_fd()) {
                if let Some(cur_spec) = self.detect_tier(cur_efd.as_raw_fd(), &cur_st) {
                    self.hydrate_cold_inode_in_place_locked(&ent, &cur_spec, Some(fd))?;
                }
            }
        }

        // Checked arithmetic prevents signed offset overflow quota bypass
        let off_i64 = i64::try_from(w.offset).map_err(|_| libc::EFBIG)?;
        let len_i64 = i64::try_from(write_len).map_err(|_| libc::EFBIG)?;
        let end_pos = off_i64.checked_add(len_i64).ok_or(libc::EFBIG)?;
        if end_pos > (16i64 << 40) {
            return Err(libc::EFBIG);
        }
        let prev_sz = ent.last_known_size.load(Ordering::Acquire);
        let growth = end_pos.saturating_sub(prev_sz).max(0);
        if growth > 0 {
            self.ensure_quota_ex(growth, 0, true)?;
        }
        self.throttle_write(write_len as u64);

        let is_sync_handle = ((fh.flags as i32) & (libc::O_SYNC | libc::O_DSYNC)) != 0;
        let kill_priv = (w.write_flags & FUSE_WRITE_KILL_SUIDGID) != 0
            || (hdr.uid != 0 && (ent.cached_mode.load(Ordering::Relaxed) & 0o6000) != 0);
        let sync_small_bypass = if ent.sync_write_hint.load(Ordering::Relaxed) {
            if write_len <= 16384 {
                true
            } else {
                ent.sync_write_hint.store(false, Ordering::Relaxed);
                false
            }
        } else {
            false
        };

        let trunc_ep = ent.truncate_epoch.load(Ordering::Acquire);
        let written = if self.writebuf_enabled.load(Ordering::Relaxed)
            && !fh.is_writable_passthrough
            && ent.active_passthrough_handles.load(Ordering::Acquire) == 0
            && !sys::is_o_direct(fh.flags)
            && !is_sync_handle
            && !kill_priv
            && !sync_small_bypass
        {
            crate::writebuf::buffered_write(
                &ent.write_buf,
                &ent.has_dirty_writebuf,
                fd_arc,
                off_i64,
                data,
            )?
        } else {
            if ent.has_dirty_writebuf.load(Ordering::Acquire) {
                self.flush_inode_writebuf(&ent)?;
            }
            if kill_priv {
                if let Ok(st) = sys::fstat_empty_path(fd) {
                    let mut m = st.st_mode;
                    m &= !libc::S_ISUID;
                    if (m & libc::S_IXGRP) != 0 {
                        m &= !libc::S_ISGID;
                    }
                    if m != st.st_mode {
                        let _ = unsafe { libc::fchmod(fd, m) };
                        ent.update_mode_gid(sys::mode_u32(m), st.st_gid);
                    }
                }
            }
            let n = unsafe {
                libc::pwrite(
                    fd,
                    data.as_ptr() as *const libc::c_void,
                    data.len(),
                    off_i64 as libc::off_t,
                )
            };
            if n < 0 {
                return Err(sys::last_errno());
            }
            n as usize
        };

        ent.last_stat_ctime_ns.store(0, Ordering::Release);
        let new_end = off_i64.saturating_add(written as i64);
        let actual_growth = if ent.truncate_epoch.load(Ordering::Acquire) == trunc_ep {
            Self::advance_inode_size(&ent, new_end)
        } else {
            let _hg = ent.hydrate_lock.lock();
            if let Ok(st) = sys::fstat_empty_path(fd) {
                #[allow(clippy::unnecessary_cast)]
                Self::advance_inode_size(&ent, st.st_size as i64)
            } else {
                0
            }
        };
        if actual_growth > 0 {
            self.add_hot_size_delta(ent.is_trash(), actual_growth);
            self.maybe_unpin_non_root_growth(&ent, hdr.uid, new_end);
        }
        self.metrics
            .write_bytes
            .fetch_add(written as u64, Ordering::Relaxed);

        let out = FuseWriteOut {
            size: written as u32,
            padding: 0,
        };
        out_buf.extend_from_slice(as_bytes(&out));
        Ok(())
    }

    fn op_statfs(&self, out_buf: &mut AlignedOutBuf) -> Result<(), i32> {
        let logical_quota = self.hot_policy.logical_quota.load(Ordering::Relaxed);
        let inode_quota = self.hot_policy.inode_quota.load(Ordering::Relaxed);
        let mut bsize = 4096u64;

        let backing_vfs = if logical_quota <= 0 || inode_quota <= 0 {
            use std::os::unix::ffi::OsStrExt;
            CString::new(self.data_root.as_os_str().as_bytes())
                .ok()
                .and_then(|cpath| {
                    let mut vfs: libc::statvfs = unsafe { std::mem::zeroed() };
                    if unsafe { libc::statvfs(cpath.as_ptr(), &mut vfs) } == 0 {
                        Some(vfs)
                    } else {
                        None
                    }
                })
        } else {
            None
        };

        #[allow(clippy::unnecessary_cast)]
        let (total_blocks, free_blocks, avail_blocks) = if logical_quota > 0 {
            let total = (logical_quota as u64) / bsize;
            let used_bytes = self.quota.logical_used().max(0) as u64;
            let used = used_bytes.div_ceil(bsize);
            let free = total.saturating_sub(used);
            (total, free, free)
        } else if let Some(vfs) = backing_vfs {
            let fr = (vfs.f_frsize as u64).max(vfs.f_bsize as u64).max(4096);
            bsize = fr;
            (vfs.f_blocks as u64, vfs.f_bfree as u64, vfs.f_bavail as u64)
        } else {
            (0, 0, 0)
        };

        #[allow(clippy::unnecessary_cast)]
        let (total_files, free_files) = if inode_quota > 0 {
            let total = inode_quota as u64;
            let used = self.quota.inodes_used().max(0) as u64;
            (total, total.saturating_sub(used))
        } else if let Some(vfs) = backing_vfs {
            (vfs.f_files as u64, vfs.f_ffree as u64)
        } else {
            (0, 0)
        };

        let st = FuseKstatfs {
            blocks: total_blocks,
            bfree: free_blocks,
            bavail: avail_blocks,
            files: total_files,
            ffree: free_files,
            bsize: bsize as u32,
            namelen: 255,
            frsize: bsize as u32,
            padding: 0,
            spare: [0; 6],
        };
        out_buf.extend_from_slice(as_bytes(&st));
        Ok(())
    }

    fn op_flush(&self, hdr: &FuseInHeader, body: &[u8]) -> Result<(), i32> {
        if let Some(fl) = read_struct::<FuseFlushIn>(body) {
            self.inodes.locks.release_owner(hdr.nodeid, fl.lock_owner);
            if let Some(fh) = self.inodes.files.get(&fl.fh) {
                let acc = (fh.flags as i32) & libc::O_ACCMODE;
                if acc != libc::O_RDONLY {
                    if let Some(ref ent) = fh.inode {
                        self.flush_inode_writebuf(ent)?;
                    } else if let Some(ent) = self.inodes.get(fh.nodeid) {
                        self.flush_inode_writebuf(&ent)?;
                    }
                }
            }
        }
        Ok(())
    }

    fn credit_unlinked_inode_on_last_close(&self, ent: &InodeEntry) {
        self.quota.add_inodes(-1);
        let cold_spec = if ent.has_tier.load(Ordering::Acquire) {
            ent.tier.read().clone()
        } else {
            None
        };
        if let Some(spec) = cold_spec {
            let sz = spec.logical_size() as i64;
            ent.last_known_size.store(0, Ordering::Release);
            self.add_cold_size_delta(ent.is_trash(), -sz);
            if let Some(bid) = spec.managed_blob_id() {
                let _ = self.ledger.append_ref_delta(
                    self.storage_id(),
                    &self.node_name,
                    bid,
                    -(spec.ref_len() as i64),
                );
            }
        } else {
            let final_sz = ent.last_known_size.swap(0, Ordering::AcqRel);
            if final_sz > 0 {
                self.add_hot_size_delta(ent.is_trash(), -final_sz);
            }
        }
    }

    fn op_release(&self, hdr: &FuseInHeader, body: &[u8]) -> Result<(), i32> {
        let rel = read_struct::<FuseReleaseIn>(body).ok_or(libc::EINVAL)?;
        self.inodes.locks.release_owner(hdr.nodeid, rel.lock_owner);
        if let Some((_, fh)) = self.inodes.files.remove(&rel.fh) {
            match fh.kind {
                FileHandleKind::HotLazyRead { ref inode, .. } => {
                    inode.release_lazy_reader();
                    if inode.dec_open_handle_and_take_unlinked() {
                        self.credit_unlinked_inode_on_last_close(inode);
                    }
                }
                FileHandleKind::ColdRead { .. } => {
                    if let Some(ent) = fh.inode.clone().or_else(|| self.inodes.get(fh.nodeid)) {
                        if ent.dec_open_handle_and_take_unlinked() {
                            self.credit_unlinked_inode_on_last_close(&ent);
                        }
                    }
                }
                FileHandleKind::Hot { ref fd, .. } => {
                    if let Some(ent) = fh.inode.clone().or_else(|| self.inodes.get(fh.nodeid)) {
                        ent.sync_write_hint.store(false, Ordering::Relaxed);
                        let _ = self.flush_inode_writebuf(&ent);
                        crate::writebuf::drop_clean_writebuf(&ent.write_buf, &ent.has_dirty_writebuf);
                        if fh.backing_id.is_some() {
                            ent.active_passthrough_handles
                                .fetch_sub(1, Ordering::AcqRel);
                        }
                        if fh.is_writable_passthrough {
                            if let Ok(st) = sys::fstat_empty_path(fd.as_raw_fd()) {
                                #[allow(clippy::unnecessary_cast)]
                                let cur = st.st_size as i64;
                                let delta = Self::advance_inode_size(&ent, cur);
                                if delta > 0 {
                                    self.add_hot_size_delta(ent.is_trash(), delta);
                                }
                            }
                        }
                        if ent.dec_open_handle_and_take_unlinked() {
                            self.credit_unlinked_inode_on_last_close(&ent);
                        }
                    }
                }
                _ => {}
            }
            if let Some(bid) = fh.backing_id {
                let mfd = self.master_fuse_fd.load(Ordering::Acquire) as RawFd;
                if mfd > 0 {
                    sys::fuse_backing_close(mfd, bid);
                }
            }
        }
        Ok(())
    }

    fn op_fsync(&self, _hdr: &FuseInHeader, body: &[u8]) -> Result<(), i32> {
        let fs = read_struct::<FuseFsyncIn>(body).ok_or(libc::EINVAL)?;
        let fh = self
            .inodes
            .files
            .get(&fs.fh)
            .map(|v| v.clone())
            .ok_or(libc::EBADF)?;
        match fh.kind {
            FileHandleKind::Hot { ref fd, .. } => {
                if let Some(ref ent) = fh.inode {
                    let flushed = crate::writebuf::flush_inode_sync_ex(
                        &ent.write_buf,
                        &ent.has_dirty_writebuf,
                        true,
                    )?;
                    if flushed > 0 && flushed <= 16384 {
                        ent.sync_write_hint.store(true, Ordering::Relaxed);
                    }
                } else if let Some(ent) = self.inodes.get(fh.nodeid) {
                    self.flush_inode_writebuf(&ent)?;
                }
                let ret = if (fs.fsync_flags & 1) != 0 {
                    sys::fdatasync_fd(fd.as_raw_fd())
                } else {
                    unsafe { libc::fsync(fd.as_raw_fd()) }
                };
                if ret != 0 {
                    return Err(sys::last_errno());
                }
            }
            FileHandleKind::HotLazyRead { ref inode, .. }
                if inode.has_dirty_writebuf.load(Ordering::Acquire) =>
            {
                self.flush_inode_writebuf(inode)?;
                let fd_arc = inode.get_or_open_ro_fd(false)?;
                let ret = if (fs.fsync_flags & 1) != 0 {
                    sys::fdatasync_fd(fd_arc.as_raw_fd())
                } else {
                    unsafe { libc::fsync(fd_arc.as_raw_fd()) }
                };
                if ret != 0 {
                    return Err(sys::last_errno());
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn op_opendir(&self, hdr: &FuseInHeader, out_buf: &mut AlignedOutBuf) -> Result<(), i32> {
        self.throttle_meta(1);
        let ent = self.inodes.get(hdr.nodeid).ok_or(libc::ENOENT)?;
        let efd = ent.fd_guard();
        let stream = DirStream::open_from_opath(efd.as_raw_fd())?;
        let dh = self.inodes.alloc_fh();
        self.inodes.dirs.insert(
            dh,
            Arc::new(DirHandle {
                dh,
                nodeid: ent.nodeid,
                stream: parking_lot::Mutex::new(stream),
            }),
        );
        let out = FuseOpenOut {
            fh: dh,
            open_flags: FOPEN_KEEP_CACHE | FOPEN_CACHE_DIR,
            backing_id: 0,
        };
        out_buf.extend_from_slice(as_bytes(&out));
        Ok(())
    }

    fn op_readdir(
        &self,
        hdr: &FuseInHeader,
        body: &[u8],
        out_buf: &mut AlignedOutBuf,
        plus: bool,
    ) -> Result<(), i32> {
        let r = read_struct::<FuseReadIn>(body).ok_or(libc::EINVAL)?;
        let dir_handle = self
            .inodes
            .dirs
            .get(&r.fh)
            .map(|v| v.clone())
            .ok_or(libc::EBADF)?;
        let parent = self.inodes.get(hdr.nodeid).ok_or(libc::ENOENT)?;
        let pfd = parent.fd_guard();
        let parent_dev = parent.dev_val();
        let pinned = parent.pinned();
        let max_bytes = r.size as usize;
        let start_len = out_buf.len();
        let mut count = 0u64;

        let mut stream = dir_handle.stream.lock();
        stream.seek_if_needed(r.offset as i64);

        while let Some((raw_ino, next_off, dtype, name)) = stream.next_entry()? {
            if name.starts_with(b".arc_tmp.") {
                continue;
            }
            if plus {
                let entry_size = dirent_align(std::mem::size_of::<FuseDirentPlus>() + name.len());
                if (out_buf.len() - start_len) + entry_size > max_bytes {
                    if count == 0 {
                        return Err(libc::EINVAL);
                    }
                    break;
                }
                let entry_out = if name == b"." || name == b".." {
                    FuseEntryOut {
                        nodeid: 0,
                        ..Default::default()
                    }
                } else if let Ok(sname) = StackCStr::from_component(name.as_slice()) {
                    let mut resolved: Option<FuseEntryOut> = None;
                    // Fast path: inode already tracked by `(parent_dev, raw_ino)` -> 0 path lookups (fd fstat only)!
                    if let Some(ent) = self.inodes.find_by_dev_ino(parent_dev, raw_ino) {
                        let efd = ent.fd_guard();
                        if let Ok(st) = sys::fstat_empty_path(efd.as_raw_fd()) {
                            #[allow(clippy::unnecessary_cast)]
                            let (st_dev, st_ino, st_size) =
                                (st.st_dev as u64, st.st_ino as u64, st.st_size as i64);
                            if st.st_nlink > 0
                                && st_dev == parent_dev
                                && st_ino == raw_ino
                                && self.inodes.try_bump_lookup(&ent)
                            {
                                let mode_u = sys::mode_u32(st.st_mode);
                                ent.last_stat_ctime_ns
                                    .store(crate::inode::stat_ctime_key(&st), Ordering::Release);
                                ent.update_mode_gid(mode_u, st.st_gid);
                                let is_zero_reg =
                                    (st.st_mode & libc::S_IFMT) == libc::S_IFREG && st.st_size == 0;
                                let tier = if !is_zero_reg {
                                    if !ent.has_dirty_writebuf.load(Ordering::Acquire) {
                                        ent.last_known_size.store(st_size, Ordering::Release);
                                    }
                                    ent.set_tier(None);
                                    if (st.st_mode & libc::S_IFMT) != libc::S_IFLNK {
                                        self.inodes.untrack_special_parent(&ent);
                                    }
                                    None
                                } else {
                                    let ck = crate::inode::stat_ctime_key(&st);
                                    if ent.cached_ctime_ns.load(Ordering::Acquire) == ck {
                                        if ent.has_tier.load(Ordering::Acquire) {
                                            ent.tier.read().clone()
                                        } else {
                                            None
                                        }
                                    } else {
                                        let detected = self.detect_tier(efd.as_raw_fd(), &st);
                                        ent.set_tier(detected.clone());
                                        ent.cached_ctime_ns.store(ck, Ordering::Release);
                                        if detected.is_some() {
                                            self.inodes
                                                .track_special_parent(&ent, hdr.nodeid, &name);
                                        } else {
                                            self.inodes.untrack_special_parent(&ent);
                                        }
                                        detected
                                    }
                                };
                                let (et, at) = self.ttl_secs(ent.pinned() || pinned);
                                let mut attr =
                                    self.stat_to_fuse_attr(ent.nodeid, &st, tier.as_ref());
                                Self::apply_dirty_writebuf_size(&ent, &mut attr);
                                resolved = Some(FuseEntryOut {
                                    nodeid: ent.nodeid,
                                    generation: 1,
                                    entry_valid: et,
                                    attr_valid: at,
                                    entry_valid_nsec: 0,
                                    attr_valid_nsec: 0,
                                    attr,
                                });
                            }
                        }
                    }

                    if let Some(entry) = resolved {
                        entry
                    } else {
                        // Cold miss: single openat(O_PATH) + fstat(fd) eliminates redundant fstatat path lookup!
                        // Never return Err after count > 0 in READDIRPLUS (that would leak lookup_cnt on emitted entries!)
                        let cfd = match Self::open_child_opath(pfd.as_raw_fd(), sname.as_cstr()) {
                            Ok(f) => f,
                            Err(libc::ENOENT) => continue,
                            Err(_) if count > 0 => break,
                            Err(e) => return Err(e),
                        };
                        let st = match sys::fstat_empty_path(cfd.as_raw_fd()) {
                            Ok(s) => s,
                            Err(libc::ENOENT) => continue,
                            Err(_) if count > 0 => break,
                            Err(e) => return Err(e),
                        };
                        let is_zero_reg =
                            (st.st_mode & libc::S_IFMT) == libc::S_IFREG && st.st_size == 0;
                        let mode_u = sys::mode_u32(st.st_mode);
                        #[allow(clippy::unnecessary_cast)]
                        let (st_dev, st_ino, st_size) =
                            (st.st_dev as u64, st.st_ino as u64, st.st_size as i64);
                        let (tier, ck) = if is_zero_reg {
                            (
                                self.detect_tier(cfd.as_raw_fd(), &st),
                                crate::inode::stat_ctime_key(&st),
                            )
                        } else {
                            (None, 0)
                        };
                        let ent = self.inodes.get_or_insert(InodeInsertSpec {
                            dev: st_dev,
                            ino: st_ino,
                            opath_fd: cfd,
                            size: st_size,
                            ctime_ns: ck,
                            is_trash_tree: parent.is_trash(),
                            is_pinned: pinned,
                            tier: tier.clone(),
                            parent_name: Some((hdr.nodeid, sname.to_cstring())),
                        });
                        ent.last_stat_ctime_ns
                            .store(crate::inode::stat_ctime_key(&st), Ordering::Release);
                        ent.update_mode_gid(mode_u, st.st_gid);
                        if tier.is_some() || (st.st_mode & libc::S_IFMT) == libc::S_IFLNK {
                            self.inodes.track_special_parent(&ent, hdr.nodeid, &name);
                        }
                        let (et, at) = self.ttl_secs(ent.pinned() || pinned);
                        let mut attr = self.stat_to_fuse_attr(ent.nodeid, &st, tier.as_ref());
                        Self::apply_dirty_writebuf_size(&ent, &mut attr);
                        FuseEntryOut {
                            nodeid: ent.nodeid,
                            generation: 1,
                            entry_valid: et,
                            attr_valid: at,
                            entry_valid_nsec: 0,
                            attr_valid_nsec: 0,
                            attr,
                        }
                    }
                } else {
                    continue;
                };

                let dirent_ino = if entry_out.nodeid != 0 {
                    entry_out.nodeid
                } else if name == b"." {
                    hdr.nodeid
                } else if name == b".." {
                    parent
                        .parent_name
                        .read()
                        .as_ref()
                        .map(|(pid, _)| *pid)
                        .unwrap_or(FUSE_ROOT_ID)
                } else {
                    u64::MAX
                };
                let dirent = FuseDirent {
                    ino: dirent_ino,
                    off: next_off as u64,
                    namelen: name.len() as u32,
                    typ: dtype as u32,
                };
                let dp = FuseDirentPlus { entry_out, dirent };
                out_buf.extend_from_slice(as_bytes(&dp));
                out_buf.extend_from_slice(&name);
                let pad = entry_size - (std::mem::size_of::<FuseDirentPlus>() + name.len());
                out_buf.push_zeros(pad);
            } else {
                let entry_size = dirent_align(std::mem::size_of::<FuseDirent>() + name.len());
                if (out_buf.len() - start_len) + entry_size > max_bytes {
                    if count == 0 {
                        return Err(libc::EINVAL);
                    }
                    break;
                }
                let dirent_ino = if name == b"." {
                    hdr.nodeid
                } else if name == b".." {
                    parent
                        .parent_name
                        .read()
                        .as_ref()
                        .map(|(pid, _)| *pid)
                        .unwrap_or(FUSE_ROOT_ID)
                } else {
                    self.inodes
                        .find_by_dev_ino(parent_dev, raw_ino)
                        .map(|e| e.nodeid)
                        .unwrap_or(u64::MAX)
                };
                let dirent = FuseDirent {
                    ino: dirent_ino,
                    off: next_off as u64,
                    namelen: name.len() as u32,
                    typ: dtype as u32,
                };
                out_buf.extend_from_slice(as_bytes(&dirent));
                out_buf.extend_from_slice(&name);
                let pad = entry_size - (std::mem::size_of::<FuseDirent>() + name.len());
                out_buf.push_zeros(pad);
            }
            count += 1;
        }
        self.throttle_meta((count / 32).max(1));
        Ok(())
    }

    fn op_releasedir(&self, body: &[u8]) -> Result<(), i32> {
        let rel = read_struct::<FuseReleaseIn>(body).ok_or(libc::EINVAL)?;
        self.inodes.dirs.remove(&rel.fh);
        Ok(())
    }

    fn op_fsyncdir(&self, body: &[u8]) -> Result<(), i32> {
        let fs = read_struct::<FuseFsyncIn>(body).ok_or(libc::EINVAL)?;
        let dh = self
            .inodes
            .dirs
            .get(&fs.fh)
            .map(|v| v.clone())
            .ok_or(libc::EBADF)?;
        dh.stream.lock().fsync()?;
        Ok(())
    }

    /// Strict xattr namespace whitelist: block `security.*`, `trusted.*`, and arbitrary `system.*`
    /// since `arcd` executes syscalls with privileged host credentials.
    fn is_allowed_user_xattr(name: &str) -> bool {
        if name == XATTR_TIER || name == XATTR_STAT {
            return false;
        }
        name.starts_with("user.")
            || name == "system.posix_acl_access"
            || name == "system.posix_acl_default"
    }

    fn op_getxattr(
        &self,
        hdr: &FuseInHeader,
        body: &[u8],
        out_buf: &mut AlignedOutBuf,
    ) -> Result<(), i32> {
        self.throttle_meta(1);
        let gx = read_struct::<FuseGetxattrIn>(body).ok_or(libc::EINVAL)?;
        let name = cstr_bytes(&body[std::mem::size_of::<FuseGetxattrIn>()..]);
        let name_str = String::from_utf8_lossy(name);

        if hdr.nodeid == ARC_STATS_NODEID
            || hdr.nodeid == ARC_USRBIO_NODEID
            || name_str == XATTR_TIER
        {
            return Err(libc::ENODATA);
        }

        let ent = self.inodes.get(hdr.nodeid).ok_or(libc::ENOENT)?;
        let efd = ent.fd_guard();
        let val = if name_str == XATTR_STAT {
            let st = sys::fstat_empty_path(efd.as_raw_fd())?;
            let tier = self.detect_tier(efd.as_raw_fd(), &st);
            let s = match tier {
                Some(TierSpec::Pack { pack_id, sz, .. }) => {
                    let cached = self
                        .s3
                        .as_ref()
                        .and_then(|s3| s3.volume_pack_key(self.storage_id(), &pack_id).ok())
                        .map(|k| self.cache.is_cached_in_ram(&k))
                        .unwrap_or(false);
                    format!("tier=COLD_PACK,size={},cached_in_ram={}", sz, cached)
                }
                Some(TierSpec::Large { blob_id, sz, .. }) => {
                    let cached = self
                        .s3
                        .as_ref()
                        .and_then(|s3| s3.volume_large_key(self.storage_id(), &blob_id).ok())
                        .map(|k| {
                            let ka: Arc<str> = Arc::from(k);
                            let n = sz.div_ceil(LARGE_COLD_CHUNK_BYTES);
                            (0..n.min(64)).any(|c| self.cache.get_large_slot(&ka, c).is_some())
                        })
                        .unwrap_or(false);
                    format!("tier=COLD_LARGE,size={},cached_in_ram={}", sz, cached)
                }
                Some(TierSpec::External { bucket, sz, .. }) => {
                    format!("tier=EXTERNAL_S3,bucket={},size={}", bucket, sz)
                }
                None => format!(
                    "tier=FLASH,size={},pinned={}",
                    st.st_size,
                    ent.pinned() || self.detect_pin(efd.as_raw_fd())
                ),
            };
            s.into_bytes()
        } else {
            if !Self::is_allowed_user_xattr(&name_str) {
                return Err(libc::ENODATA);
            }
            let cname = CString::new(name).map_err(|_| libc::EINVAL)?;
            sys::getxattr_fd(efd.as_raw_fd(), &cname)?
        };

        if gx.size == 0 {
            let out = FuseGetxattrOut {
                size: val.len() as u32,
                padding: 0,
            };
            out_buf.extend_from_slice(as_bytes(&out));
        } else if (gx.size as usize) < val.len() {
            return Err(libc::ERANGE);
        } else {
            out_buf.extend_from_slice(&val);
        }
        Ok(())
    }

    fn op_setxattr(&self, hdr: &FuseInHeader, body: &[u8]) -> Result<(), i32> {
        self.throttle_meta(2);
        let sx = read_struct::<FuseSetxattrIn>(body).ok_or(libc::EINVAL)?;
        let rest = &body[std::mem::size_of::<FuseSetxattrIn>()..];
        let nul = rest.iter().position(|&b| b == 0).ok_or(libc::EINVAL)?;
        let name = &rest[..nul];
        let value = &rest[nul + 1..];
        let value = &value[..value.len().min(sx.size as usize)];
        let name_str = String::from_utf8_lossy(name);

        if !Self::is_allowed_user_xattr(&name_str) {
            return Err(libc::EPERM);
        }

        let ent = self.inodes.get(hdr.nodeid).ok_or(libc::ENOENT)?;
        let efd = ent.fd_guard();

        if name_str == XATTR_WARMUP {
            if ent.is_trash() {
                return Err(libc::EPERM);
            }
            let now = now_millis();
            let prev = self.last_warmup_ms.load(Ordering::Acquire);
            if now.saturating_sub(prev) < WARMUP_COOLDOWN_MS {
                return Err(libc::EAGAIN);
            }
            let link_target = std::fs::read_link(format!("/proc/self/fd/{}", efd.as_raw_fd()))
                .map_err(|_| libc::EINVAL)?;
            let rel = link_target
                .strip_prefix(&self.data_root)
                .map_err(|_| libc::EPERM)?
                .to_string_lossy()
                .into_owned();
            validate_relative_subpath(&rel).map_err(|_| libc::EINVAL)?;
            self.last_warmup_ms.store(now, Ordering::Release);
            if let Some(ref cb) = self.warmup_cb {
                cb(self.vol_id.clone(), rel);
            }
            return Ok(());
        }

        // Enforce flash-pinning guardrails so tenants cannot pin unlimited GBs to hog shared flash
        if name_str == XATTR_PIN && value == b"1" {
            let st = sys::fstat_empty_path(efd.as_raw_fd())?;
            let max_pin = self.hot_policy.pin_max_file_size.load(Ordering::Relaxed);
            let flash_lim = self.hot_policy.flash_quota.load(Ordering::Relaxed);
            let active_flash = self
                .quota
                .flash_used()
                .saturating_sub(self.quota.trash_used().max(0));
            if flash_lim > 0 && active_flash >= flash_lim {
                return Err(libc::EDQUOT);
            }
            if hdr.uid != 0 {
                if (st.st_mode & libc::S_IFMT) == libc::S_IFDIR {
                    return Err(libc::EPERM);
                }
                // Check true logical size (including cold stubs whose st_size == 0 and dirty writebufs)
                let logical_sz = self
                    .detect_tier(efd.as_raw_fd(), &st)
                    .map(|t| t.logical_size())
                    .unwrap_or_else(|| {
                        let disk_sz = st.st_size.max(0) as u64;
                        if ent.has_dirty_writebuf.load(Ordering::Acquire) {
                            disk_sz.max(ent.last_known_size.load(Ordering::Acquire).max(0) as u64)
                        } else {
                            disk_sz
                        }
                    });
                if max_pin > 0 && logical_sz > max_pin {
                    return Err(libc::EPERM);
                }
            }
        }

        let cname = CString::new(name).map_err(|_| libc::EINVAL)?;
        sys::setxattr_fd(efd.as_raw_fd(), &cname, value, sx.flags as i32)?;
        if name_str == XATTR_PIN {
            ent.set_pinned(value == b"1");
        }
        Ok(())
    }

    fn op_listxattr(
        &self,
        hdr: &FuseInHeader,
        body: &[u8],
        out_buf: &mut AlignedOutBuf,
    ) -> Result<(), i32> {
        self.throttle_meta(1);
        let gx = read_struct::<FuseGetxattrIn>(body).ok_or(libc::EINVAL)?;
        if hdr.nodeid == ARC_STATS_NODEID || hdr.nodeid == ARC_USRBIO_NODEID {
            if gx.size == 0 {
                let out = FuseGetxattrOut {
                    size: 0,
                    padding: 0,
                };
                out_buf.extend_from_slice(as_bytes(&out));
            }
            return Ok(());
        }
        let ent = self.inodes.get(hdr.nodeid).ok_or(libc::ENOENT)?;
        let efd = ent.fd_guard();
        let raw = sys::listxattr_fd(efd.as_raw_fd())?;
        let mut filtered = Vec::with_capacity(raw.len());
        for item in raw.split(|&b| b == 0) {
            if item.is_empty() {
                continue;
            }
            let item_str = String::from_utf8_lossy(item);
            if !Self::is_allowed_user_xattr(&item_str) {
                continue;
            }
            filtered.extend_from_slice(item);
            filtered.push(0);
        }
        if gx.size == 0 {
            let out = FuseGetxattrOut {
                size: filtered.len() as u32,
                padding: 0,
            };
            out_buf.extend_from_slice(as_bytes(&out));
        } else if (gx.size as usize) < filtered.len() {
            return Err(libc::ERANGE);
        } else {
            out_buf.extend_from_slice(&filtered);
        }
        Ok(())
    }

    fn op_removexattr(&self, hdr: &FuseInHeader, body: &[u8]) -> Result<(), i32> {
        self.throttle_meta(2);
        let name = cstr_bytes(body);
        let name_str = String::from_utf8_lossy(name);
        if !Self::is_allowed_user_xattr(&name_str) {
            return Err(libc::EPERM);
        }
        let ent = self.inodes.get(hdr.nodeid).ok_or(libc::ENOENT)?;
        let efd = ent.fd_guard();
        let cname = CString::new(name).map_err(|_| libc::EINVAL)?;
        sys::removexattr_fd(efd.as_raw_fd(), &cname)?;
        if name_str == XATTR_PIN {
            ent.set_pinned(false);
        }
        Ok(())
    }

    fn op_fallocate(&self, hdr: &FuseInHeader, body: &[u8]) -> Result<(), i32> {
        let fa = read_struct::<FuseFallocateIn>(body).ok_or(libc::EINVAL)?;
        let fh = self
            .inodes
            .files
            .get(&fa.fh)
            .map(|v| v.clone())
            .ok_or(libc::EBADF)?;
        #[allow(unused_variables)]
        let fd = match fh.kind {
            FileHandleKind::Hot { ref fd, .. } => fd.as_raw_fd(),
            _ => return Err(libc::EOPNOTSUPP),
        };
        let ent = self.inodes.get(fh.nodeid).ok_or(libc::ENOENT)?;
        self.dir_prefetcher
            .invalidate_hot_cached(ent.dev_val(), ent.ino_val());
        let _hguard = ent.hydrate_lock.lock();
        self.flush_inode_writebuf(&ent)?;
        if ent.has_tier.load(Ordering::Acquire) {
            let cur_efd = ent.fd_guard();
            if let Ok(cur_st) = sys::fstat_empty_path(cur_efd.as_raw_fd()) {
                if let Some(cur_spec) = self.detect_tier(cur_efd.as_raw_fd(), &cur_st) {
                    self.hydrate_cold_inode_in_place_locked(&ent, &cur_spec, Some(fd))?;
                }
            }
        }

        let off_i64 = i64::try_from(fa.offset).map_err(|_| libc::EFBIG)?;
        let len_i64 = i64::try_from(fa.length).map_err(|_| libc::EFBIG)?;
        let end = off_i64.checked_add(len_i64).ok_or(libc::EFBIG)?;
        if end > (16i64 << 40) {
            return Err(libc::EFBIG);
        }
        const FALLOC_FL_PUNCH_HOLE_FLAG: u32 = 0x02;
        const FALLOC_FL_COLLAPSE_RANGE_FLAG: u32 = 0x08;
        const FALLOC_FL_INSERT_RANGE_FLAG: u32 = 0x20;
        let pre_st = sys::fstat_empty_path(fd).ok();
        let prev = ent.last_known_size.load(Ordering::Acquire);
        let keep_size = (fa.mode & sys::FALLOC_FL_KEEP_SIZE_FLAG) != 0;
        let is_dealloc = (fa.mode & (FALLOC_FL_PUNCH_HOLE_FLAG | FALLOC_FL_COLLAPSE_RANGE_FLAG)) != 0;
        let is_insert = (fa.mode & FALLOC_FL_INSERT_RANGE_FLAG) != 0;

        // Enforce quota for allocating modes (including KEEP_SIZE and INSERT_RANGE),
        // but NEVER charge quota or add flash bytes for hole-punching / collapsing!
        let charge = if is_dealloc {
            0
        } else if keep_size || is_insert {
            len_i64
        } else {
            end.saturating_sub(prev).max(0)
        };
        if charge > 0 {
            self.ensure_quota(charge, 0)?;
        }

        if hdr.uid != 0 && (ent.cached_mode.load(Ordering::Relaxed) & 0o6000) != 0 {
            if let Some(st) = pre_st {
                let mut m = st.st_mode;
                m &= !libc::S_ISUID;
                if (m & libc::S_IXGRP) != 0 {
                    m &= !libc::S_ISGID;
                }
                if m != st.st_mode {
                    let _ = unsafe { libc::fchmod(fd, m) };
                    ent.update_mode_gid(sys::mode_u32(m), st.st_gid);
                }
            }
        }

        #[cfg(target_os = "linux")]
        {
            if unsafe {
                libc::fallocate(
                    fd,
                    fa.mode as libc::c_int,
                    off_i64 as libc::off_t,
                    len_i64 as libc::off_t,
                )
            } != 0
            {
                return Err(sys::last_errno());
            }
        }
        ent.last_stat_ctime_ns.store(0, Ordering::Release);
        if !keep_size {
            if let Ok(st) = sys::fstat_empty_path(fd) {
                #[allow(clippy::unnecessary_cast)]
                let cur = st.st_size as i64;
                if cur < prev {
                    ent.truncate_epoch.fetch_add(1, Ordering::AcqRel);
                }
                let prev_stored = ent.last_known_size.swap(cur, Ordering::AcqRel);
                let delta = cur - prev_stored;
                if delta != 0 {
                    self.add_hot_size_delta(ent.is_trash(), delta);
                }
                self.maybe_unpin_non_root_growth(&ent, hdr.uid, cur);
            }
        } else if !is_dealloc {
            // Measure actual physical block growth for KEEP_SIZE preallocation (no unmatched over-counting)
            if let (Some(pst), Ok(nst)) = (pre_st, sys::fstat_empty_path(fd)) {
                #[allow(clippy::unnecessary_cast)]
                let pre_b = (pst.st_blocks.max(0) as i64).saturating_mul(512);
                #[allow(clippy::unnecessary_cast)]
                let post_b = (nst.st_blocks.max(0) as i64).saturating_mul(512);
                let blk_delta = post_b.saturating_sub(pre_b);
                if blk_delta > 0 {
                    self.quota.add_flash(blk_delta);
                }
            }
        }
        Ok(())
    }

    fn op_lseek(
        &self,
        _hdr: &FuseInHeader,
        body: &[u8],
        out_buf: &mut AlignedOutBuf,
    ) -> Result<(), i32> {
        let ls = read_struct::<FuseLseekIn>(body).ok_or(libc::EINVAL)?;
        let fh = self
            .inodes
            .files
            .get(&ls.fh)
            .map(|v| v.clone())
            .ok_or(libc::EBADF)?;
        let offset = match &fh.kind {
            FileHandleKind::ColdRead { spec, .. } => {
                // If hydrated to hot since ColdRead opened, seek the live hot inode!
                if let Some(ref ent) = fh.inode {
                    if !ent.has_tier.load(Ordering::Acquire) {
                        self.flush_inode_writebuf(ent)?;
                        if let Ok(fd_arc) = ent.get_or_open_ro_fd(false) {
                            let res = unsafe {
                                libc::lseek(
                                    fd_arc.as_raw_fd(),
                                    ls.offset as libc::off_t,
                                    ls.whence as i32,
                                )
                            };
                            if res < 0 {
                                return Err(sys::last_errno());
                            }
                            let out = FuseLseekOut { offset: res as u64 };
                            out_buf.extend_from_slice(as_bytes(&out));
                            return Ok(());
                        }
                    }
                }
                let sz = spec.logical_size();
                if ls.offset >= sz {
                    return Err(libc::ENXIO);
                }
                match ls.whence as i32 {
                    libc::SEEK_DATA => ls.offset,
                    libc::SEEK_HOLE => sz,
                    _ => return Err(libc::EINVAL),
                }
            }
            FileHandleKind::Hot { ref fd, .. } => {
                if let Some(ent) = self.inodes.get(fh.nodeid) {
                    self.flush_inode_writebuf(&ent)?;
                    if ent.has_tier.load(Ordering::Acquire) {
                        let efd = ent.fd_guard();
                        if let Ok(st) = sys::fstat_empty_path(efd.as_raw_fd()) {
                            if let Some(spec) = self.detect_tier(efd.as_raw_fd(), &st) {
                                let sz = spec.logical_size();
                                if ls.offset >= sz {
                                    return Err(libc::ENXIO);
                                }
                                let cold_off = match ls.whence as i32 {
                                    libc::SEEK_DATA => ls.offset,
                                    libc::SEEK_HOLE => sz,
                                    _ => return Err(libc::EINVAL),
                                };
                                let out = FuseLseekOut { offset: cold_off };
                                out_buf.extend_from_slice(as_bytes(&out));
                                return Ok(());
                            }
                        }
                    }
                }
                let res = unsafe {
                    libc::lseek(fd.as_raw_fd(), ls.offset as libc::off_t, ls.whence as i32)
                };
                if res < 0 {
                    return Err(sys::last_errno());
                }
                res as u64
            }
            FileHandleKind::HotLazyRead { ref inode, .. } => {
                self.flush_inode_writebuf(inode)?;
                let efd = inode.fd_guard();
                if let Ok(st) = sys::fstat_empty_path(efd.as_raw_fd()) {
                    if st.st_size == 0 {
                        if let Some(spec) = self.detect_tier(efd.as_raw_fd(), &st) {
                            inode.set_tier(Some(spec.clone()));
                            let sz = spec.logical_size();
                            if ls.offset >= sz {
                                return Err(libc::ENXIO);
                            }
                            let cold_off = match ls.whence as i32 {
                                libc::SEEK_DATA => ls.offset,
                                libc::SEEK_HOLE => sz,
                                _ => return Err(libc::EINVAL),
                            };
                            let out = FuseLseekOut { offset: cold_off };
                            out_buf.extend_from_slice(as_bytes(&out));
                            return Ok(());
                        }
                    }
                }
                let fd_arc = inode.get_or_open_ro_fd(false)?;
                let res = unsafe {
                    libc::lseek(
                        fd_arc.as_raw_fd(),
                        ls.offset as libc::off_t,
                        ls.whence as i32,
                    )
                };
                if res < 0 {
                    return Err(sys::last_errno());
                }
                res as u64
            }
            FileHandleKind::VirtualStats { .. } => return Err(libc::ESPIPE),
        };
        let out = FuseLseekOut { offset };
        out_buf.extend_from_slice(as_bytes(&out));
        Ok(())
    }

    fn op_copy_file_range(
        &self,
        hdr: &FuseInHeader,
        body: &[u8],
        out_buf: &mut AlignedOutBuf,
    ) -> Result<(), i32> {
        let cfr = read_struct::<FuseCopyFileRangeIn>(body).ok_or(libc::EINVAL)?;
        let src_fh = self
            .inodes
            .files
            .get(&cfr.fh_in)
            .map(|v| v.clone())
            .ok_or(libc::EBADF)?;
        let dst_fh = self
            .inodes
            .files
            .get(&cfr.fh_out)
            .map(|v| v.clone())
            .ok_or(libc::EBADF)?;

        let dst_acc = (dst_fh.flags as i32) & libc::O_ACCMODE;
        if dst_acc == libc::O_RDONLY {
            return Err(libc::EBADF);
        }
        let dst_fd = match dst_fh.kind {
            FileHandleKind::Hot { ref fd, .. } => fd.as_raw_fd(),
            _ => return Err(libc::EBADF),
        };
        let dst_ent = self.inodes.get(cfr.nodeid_out).ok_or(libc::ENOENT)?;
        self.dir_prefetcher
            .invalidate_hot_cached(dst_ent.dev_val(), dst_ent.ino_val());
        self.flush_inode_writebuf(&dst_ent)?;
        if let Some(src_ent) = self.inodes.get(src_fh.nodeid) {
            self.flush_inode_writebuf(&src_ent)?;
        }

        let kill_dst_priv = || {
            if hdr.uid != 0 && (dst_ent.cached_mode.load(Ordering::Relaxed) & 0o6000) != 0 {
                if let Ok(st) = sys::fstat_empty_path(dst_fd) {
                    let mut m = st.st_mode;
                    m &= !libc::S_ISUID;
                    if (m & libc::S_IXGRP) != 0 {
                        m &= !libc::S_ISGID;
                    }
                    if m != st.st_mode {
                        let _ = unsafe { libc::fchmod(dst_fd, m) };
                        dst_ent.update_mode_gid(sys::mode_u32(m), st.st_gid);
                    }
                }
            }
        };

        // Clamp length to u32::MAX (FUSE FuseWriteOut.size is u32; kernel retries remainder automatically)
        let req_len = cfr.len.min(u32::MAX as u64);

        let src_still_cold = match &src_fh.kind {
            FileHandleKind::ColdRead { spec, .. } => {
                if src_fh
                    .inode
                    .as_ref()
                    .is_some_and(|e| !e.has_tier.load(Ordering::Acquire))
                {
                    None
                } else {
                    Some(spec)
                }
            }
            _ => None,
        };

        if let Some(spec) = src_still_cold {
            let sz = spec.logical_size();
            // Zero-copy cold stub clone ONLY when entire file fits within FuseWriteOut.size (<= u32::MAX),
            // dst is not passthrough/unlinked, and BlobLedger +ref_len succeeds!
            if cfr.off_in == 0
                && cfr.off_out == 0
                && req_len >= sz
                && sz <= (u32::MAX as u64)
                && dst_fh.backing_id.is_none()
                && !dst_ent.is_unlinked()
            {
                let sz_i64 = i64::try_from(sz).map_err(|_| libc::EFBIG)?;
                self.ensure_quota(sz_i64, 0)?;
                let _hg = dst_ent.hydrate_lock.lock();
                self.flush_inode_writebuf(&dst_ent)?;
                let dst_efd = dst_ent.fd_guard();
                let dst_st = sys::fstat_empty_path(dst_fd)?;
                if dst_st.st_size == 0
                    && !dst_ent.is_unlinked()
                    && self.detect_tier(dst_efd.as_raw_fd(), &dst_st).is_none()
                {
                    let cname = CString::new(XATTR_TIER).unwrap();
                    let encoded = spec.encode();
                    // Append +ref_len to BlobLedger BEFORE setxattr; if ledger append fails,
                    // fall back to regular byte copy rather than creating an unrefcounted stub!
                    let ledger_ok = if let Some(bid) = spec.managed_blob_id() {
                        self.ledger
                            .append_ref_delta(
                                self.storage_id(),
                                &self.node_name,
                                bid,
                                spec.ref_len() as i64,
                            )
                            .is_ok()
                    } else {
                        true
                    };
                    if ledger_ok {
                        if let Err(e) =
                            sys::setxattr_fd(dst_efd.as_raw_fd(), &cname, encoded.as_bytes(), 0)
                        {
                            if let Some(bid) = spec.managed_blob_id() {
                                let _ = self.ledger.append_ref_delta(
                                    self.storage_id(),
                                    &self.node_name,
                                    bid,
                                    -(spec.ref_len() as i64),
                                );
                            }
                            return Err(e);
                        }
                        kill_dst_priv();
                        dst_ent.set_tier(Some(spec.clone()));
                        self.track_inode_if_has_parent(&dst_ent);
                        dst_ent.last_stat_ctime_ns.store(0, Ordering::Release);
                        dst_ent.last_known_size.store(sz_i64, Ordering::Release);
                        self.add_cold_size_delta(dst_ent.is_trash(), sz_i64);
                        let out = FuseWriteOut {
                            size: sz as u32,
                            padding: 0,
                        };
                        out_buf.extend_from_slice(as_bytes(&out));
                        return Ok(());
                    }
                }
            }
            if dst_ent.has_tier.load(Ordering::Acquire) {
                let _hg = dst_ent.hydrate_lock.lock();
                let dst_efd = dst_ent.fd_guard();
                if let Ok(dst_st) = sys::fstat_empty_path(dst_efd.as_raw_fd()) {
                    if let Some(dst_spec) = self.detect_tier(dst_efd.as_raw_fd(), &dst_st) {
                        self.hydrate_cold_inode_in_place_locked(&dst_ent, &dst_spec, Some(dst_fd))?;
                    }
                }
            }
            // Partial / large copy from cold file: bounded <= 16 MiB chunk prevents OOM (kernel loops next chunk)
            let chunk_len = req_len.min(MAX_COLD_COPY_CHUNK);
            let (data, _) = self.read_cold_range(spec, 1, cfr.off_in, chunk_len)?;
            let off_out_i64 = i64::try_from(cfr.off_out).map_err(|_| libc::EFBIG)?;
            let end_pos = off_out_i64
                .checked_add(data.len() as i64)
                .ok_or(libc::EFBIG)?;
            let prev = dst_ent.last_known_size.load(Ordering::Acquire);
            let growth = end_pos.saturating_sub(prev).max(0);
            if growth > 0 {
                self.ensure_quota(growth, 0)?;
            }
            kill_dst_priv();
            let n = unsafe {
                libc::pwrite(
                    dst_fd,
                    data.as_ptr() as *const libc::c_void,
                    data.len(),
                    off_out_i64 as libc::off_t,
                )
            };
            if n < 0 {
                return Err(sys::last_errno());
            }
            dst_ent.last_stat_ctime_ns.store(0, Ordering::Release);
            let actual_growth =
                Self::advance_inode_size(&dst_ent, off_out_i64.saturating_add(n as i64));
            if actual_growth > 0 {
                self.add_hot_size_delta(dst_ent.is_trash(), actual_growth);
            }
            let out = FuseWriteOut {
                size: n as u32,
                padding: 0,
            };
            out_buf.extend_from_slice(as_bytes(&out));
            return Ok(());
        }

        // Hydrate destination in-place if it was previously zero-copy cloned to a cold stub
        if dst_ent.has_tier.load(Ordering::Acquire) {
            let _hg = dst_ent.hydrate_lock.lock();
            let dst_efd = dst_ent.fd_guard();
            if let Ok(dst_st) = sys::fstat_empty_path(dst_efd.as_raw_fd()) {
                if let Some(dst_spec) = self.detect_tier(dst_efd.as_raw_fd(), &dst_st) {
                    self.hydrate_cold_inode_in_place_locked(&dst_ent, &dst_spec, Some(dst_fd))?;
                }
            }
        }

        // Hot -> Hot: offload directly to GPFS copy_file_range (also covers hydrated ColdRead source!)
        let lazy_src_fd;
        let src_fd = match src_fh.kind {
            FileHandleKind::Hot { ref fd, .. } => fd.as_raw_fd(),
            FileHandleKind::HotLazyRead { ref inode, .. } => {
                lazy_src_fd = inode.get_or_open_ro_fd(false)?;
                lazy_src_fd.as_raw_fd()
            }
            FileHandleKind::ColdRead { .. } => {
                let src_ent = src_fh.inode.as_ref().ok_or(libc::EBADF)?;
                lazy_src_fd = src_ent.get_or_open_ro_fd(false)?;
                lazy_src_fd.as_raw_fd()
            }
            _ => return Err(libc::EBADF),
        };
        let off_in_i64 = i64::try_from(cfr.off_in).map_err(|_| libc::EFBIG)?;
        let off_out_i64 = i64::try_from(cfr.off_out).map_err(|_| libc::EFBIG)?;
        // Clamp copy length against actual remaining source file size so `cp` / Go `io.Copy`
        // passing `len = 2 GiB` on a 4 KiB file NEVER triggers a false `-EDQUOT`!
        let src_st = sys::fstat_empty_path(src_fd)?;
        #[allow(clippy::unnecessary_cast)]
        let src_size = src_st.st_size.max(0) as i64;
        let effective_len = (req_len as i64).min(src_size.saturating_sub(off_in_i64).max(0));
        if effective_len == 0 {
            // Check if a HotLazyRead source was concurrently stubbed to cold S3
            if let Some(spec) = self.detect_tier(src_fd, &src_st) {
                if let FileHandleKind::HotLazyRead { ref inode, .. } = src_fh.kind {
                    inode.set_tier(Some(spec.clone()));
                }
                let chunk_len = req_len.min(MAX_COLD_COPY_CHUNK);
                let (data, _) = self.read_cold_range(&spec, 1, cfr.off_in, chunk_len)?;
                let end_pos = off_out_i64
                    .checked_add(data.len() as i64)
                    .ok_or(libc::EFBIG)?;
                let prev = dst_ent.last_known_size.load(Ordering::Acquire);
                let growth = end_pos.saturating_sub(prev).max(0);
                if growth > 0 {
                    self.ensure_quota(growth, 0)?;
                }
                let n = unsafe {
                    libc::pwrite(
                        dst_fd,
                        data.as_ptr() as *const libc::c_void,
                        data.len(),
                        off_out_i64 as libc::off_t,
                    )
                };
                if n < 0 {
                    return Err(sys::last_errno());
                }
                let actual_growth =
                    Self::advance_inode_size(&dst_ent, off_out_i64.saturating_add(n as i64));
                if actual_growth > 0 {
                    self.add_hot_size_delta(dst_ent.is_trash(), actual_growth);
                }
                let out = FuseWriteOut {
                    size: n as u32,
                    padding: 0,
                };
                out_buf.extend_from_slice(as_bytes(&out));
                return Ok(());
            }
            let out = FuseWriteOut {
                size: 0,
                padding: 0,
            };
            out_buf.extend_from_slice(as_bytes(&out));
            return Ok(());
        }
        let end_pos = off_out_i64
            .checked_add(effective_len)
            .ok_or(libc::EFBIG)?;
        let prev = dst_ent.last_known_size.load(Ordering::Acquire);
        let growth = end_pos.saturating_sub(prev).max(0);
        if growth > 0 {
            self.ensure_quota(growth, 0)?;
        }

        let mut off_in = off_in_i64;
        let mut off_out = off_out_i64;
        kill_dst_priv();
        let copied = sys::copy_file_range_fd(
            src_fd,
            &mut off_in,
            dst_fd,
            &mut off_out,
            effective_len as usize,
        )?;
        dst_ent.last_stat_ctime_ns.store(0, Ordering::Release);
        let actual_growth =
            Self::advance_inode_size(&dst_ent, off_out_i64.saturating_add(copied as i64));
        if actual_growth > 0 {
            self.add_hot_size_delta(dst_ent.is_trash(), actual_growth);
        }
        let out = FuseWriteOut {
            size: copied as u32,
            padding: 0,
        };
        out_buf.extend_from_slice(as_bytes(&out));
        Ok(())
    }

    fn op_ioctl(
        &self,
        _hdr: &FuseInHeader,
        body: &[u8],
        _out_buf: &mut AlignedOutBuf,
    ) -> Result<(), i32> {
        let _io = read_struct::<FuseIoctlIn>(body).ok_or(libc::EINVAL)?;
        Err(libc::ENOTTY)
    }

    fn op_getlk(
        &self,
        hdr: &FuseInHeader,
        body: &[u8],
        out_buf: &mut AlignedOutBuf,
    ) -> Result<(), i32> {
        let lk = read_struct::<FuseLkIn>(body).ok_or(libc::EINVAL)?;
        let req = LockReq {
            nodeid: hdr.nodeid,
            owner: lk.owner,
            start: lk.lk.start,
            end: lk.lk.end,
            typ: lk.lk.typ,
            pid: lk.lk.pid,
            is_flock: (lk.lk_flags & FUSE_LK_FLOCK) != 0,
        };
        let resp = match self.inodes.locks.getlk(req) {
            Some(conflict) => FuseLkOut {
                lk: FuseFileLock {
                    start: conflict.start,
                    end: conflict.end,
                    typ: conflict.typ,
                    pid: conflict.pid,
                },
            },
            None => FuseLkOut {
                lk: FuseFileLock {
                    start: lk.lk.start,
                    end: lk.lk.end,
                    typ: libc::F_UNLCK as u32,
                    pid: 0,
                },
            },
        };
        out_buf.extend_from_slice(as_bytes(&resp));
        Ok(())
    }

    fn op_setlk(&self, hdr: &FuseInHeader, body: &[u8]) -> Result<(), i32> {
        let lk = read_struct::<FuseLkIn>(body).ok_or(libc::EINVAL)?;
        let req = LockReq {
            nodeid: hdr.nodeid,
            owner: lk.owner,
            start: lk.lk.start,
            end: lk.lk.end,
            typ: lk.lk.typ,
            pid: lk.lk.pid,
            is_flock: (lk.lk_flags & FUSE_LK_FLOCK) != 0,
        };
        if hdr.opcode == FUSE_SETLKW {
            self.inodes.locks.setlk_blocking(req, hdr.unique)
        } else {
            self.inodes.locks.setlk(req)
        }
    }
}

fn truncate_utf8_bytes(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

fn cstr_bytes(buf: &[u8]) -> &[u8] {
    match buf.iter().position(|&b| b == 0) {
        Some(pos) => &buf[..pos],
        None => buf,
    }
}

fn split_two_cstrs(buf: &[u8]) -> Option<(&[u8], &[u8])> {
    let p1 = buf.iter().position(|&b| b == 0)?;
    let rest = &buf[p1 + 1..];
    let p2 = rest.iter().position(|&b| b == 0).unwrap_or(rest.len());
    Some((&buf[..p1], &rest[..p2]))
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_xattr_namespace_whitelist() {
        assert!(ArcFs::is_allowed_user_xattr("user.custom"));
        assert!(ArcFs::is_allowed_user_xattr("user.arc.pin"));
        assert!(ArcFs::is_allowed_user_xattr("system.posix_acl_access"));
        assert!(!ArcFs::is_allowed_user_xattr("user.arc.tier"));
        assert!(!ArcFs::is_allowed_user_xattr("user.arc.stat"));
        assert!(!ArcFs::is_allowed_user_xattr("trusted.overlay.opaque"));
        assert!(!ArcFs::is_allowed_user_xattr("security.capability"));
        assert!(!ArcFs::is_allowed_user_xattr("security.selinux"));
    }

    #[test]
    fn test_sanitize_create_mode_strips_unprivileged_suid() {
        assert_eq!(
            ArcFs::sanitize_create_mode(0o4755, 1000, 1000, 1000),
            0o0755
        );
        assert_eq!(
            ArcFs::sanitize_create_mode(0o2755, 1000, 1000, 2000),
            0o0755
        );
        assert_eq!(
            ArcFs::sanitize_create_mode(0o2755, 1000, 1000, 1000),
            0o2755
        );
        assert_eq!(ArcFs::sanitize_create_mode(0o4755, 0, 0, 0), 0o4755);
    }

    #[test]
    fn test_evict_trash_fifo_ignores_symlink_escape() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let root = std::env::temp_dir().join(format!("arcio_fs_test_{}", Uuid::new_v4()));
        let victim = root.join("victim_dir");
        std::fs::create_dir_all(&victim).unwrap();
        let victim_file = victim.join("important.txt");
        std::fs::write(&victim_file, b"do not delete").unwrap();

        let paths = PoolPaths::new(root.join("pool"));
        paths.ensure_base_dirs().unwrap();
        let vol_id = "test-vol-1".to_string();
        let meta = VolumeMeta::new(
            vol_id.clone(),
            "default".into(),
            "pvc".into(),
            "pv".into(),
            7,
            "arcio/".into(),
        );
        let cache = Arc::new(ColdCache::new(64 * 1024 * 1024, 30, None, 0));
        let fs = ArcFs::new(
            vol_id,
            meta,
            "node-1".into(),
            paths,
            VolumePolicy::default(),
            None,
            cache,
            rt.handle().clone(),
            None,
            None,
        )
        .unwrap();

        // Place a symlink inside /.trash pointing to victim_dir
        let bucket = fs.trash_root.join("2020-01-01-00");
        std::fs::create_dir_all(&bucket).unwrap();
        std::os::unix::fs::symlink(&victim, bucket.join("escape_link")).unwrap();
        std::fs::write(bucket.join("regular.txt"), b"hello").unwrap();

        fs.evict_trash_fifo(1024 * 1024, 100);

        // Victim file outside volume MUST remain untouched!
        assert!(victim_file.exists());
        assert_eq!(std::fs::read(&victim_file).unwrap(), b"do not delete");
        // Trash regular file & symlink itself were removed safely
        assert!(!bucket.join("regular.txt").exists());
        assert!(!bucket.join("escape_link").exists());

        let _ = std::fs::remove_dir_all(&root);
    }

    fn make_test_fs(rt: &tokio::runtime::Runtime, policy: VolumePolicy) -> (PathBuf, Arc<ArcFs>) {
        let root = std::env::temp_dir().join(format!("arcio_fuse_req_{}", Uuid::new_v4()));
        let paths = PoolPaths::new(root.join("pool"));
        paths.ensure_base_dirs().unwrap();
        let vol_id = "test-vol-req".to_string();
        let meta = VolumeMeta::new(
            vol_id.clone(),
            "default".into(),
            "pvc".into(),
            "pv".into(),
            7,
            "arcio/".into(),
        );
        let cache = Arc::new(ColdCache::new(64 * 1024 * 1024, 30, None, 0));
        let fs = ArcFs::new(
            vol_id,
            meta,
            "node-1".into(),
            paths,
            policy,
            None,
            cache,
            rt.handle().clone(),
            None,
            None,
        )
        .unwrap();
        (root, fs)
    }

    fn send_fuse_req(
        fs: &ArcFs,
        opcode: u32,
        nodeid: u64,
        uid: u32,
        gid: u32,
        body: &[u8],
    ) -> (FuseOutHeader, Vec<u8>) {
        let hdr = FuseInHeader {
            len: (std::mem::size_of::<FuseInHeader>() + body.len()) as u32,
            opcode,
            unique: 1,
            nodeid,
            uid,
            gid,
            pid: 1234,
            total_extlen: 0,
            padding: 0,
        };
        let mut req = Vec::with_capacity(hdr.len as usize);
        req.extend_from_slice(as_bytes(&hdr));
        req.extend_from_slice(body);
        let mut out = AlignedOutBuf::with_capacity(65536);
        fs.handle_request(&req, &mut out)
            .expect("expected FUSE reply");
        let raw = out.as_slice();
        let out_hdr = read_struct::<FuseOutHeader>(raw).unwrap();
        let payload = raw[std::mem::size_of::<FuseOutHeader>()..].to_vec();
        (out_hdr, payload)
    }

    #[test]
    fn test_fuse_create_eexist_blocks_symlink_escape() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let (root, fs) = make_test_fs(&rt, VolumePolicy::default());
        let uid = unsafe { libc::getuid() };
        let gid = unsafe { libc::getgid() };

        // External victim file outside the volume
        let victim = root.join("host_secret.txt");
        std::fs::write(&victim, b"TOP_SECRET").unwrap();
        // Attacker plants symlink inside volume pointing to host_secret.txt
        std::os::unix::fs::symlink(&victim, fs.data_root.join("pwn")).unwrap();

        let cr = FuseCreateIn {
            flags: (libc::O_RDWR | libc::O_CREAT | libc::O_TRUNC) as u32,
            mode: 0o644,
            umask: 0,
            open_flags: 0,
        };
        let mut body = Vec::new();
        body.extend_from_slice(as_bytes(&cr));
        body.extend_from_slice(b"pwn\0");

        let (hdr, _) = send_fuse_req(&fs, FUSE_CREATE, FUSE_ROOT_ID, uid, gid, &body);
        assert!(hdr.error < 0, "FUSE_CREATE over symlink must fail");
        // Victim file outside volume MUST NOT be truncated or modified
        assert_eq!(std::fs::read(&victim).unwrap(), b"TOP_SECRET");

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn test_fuse_access_returns_enosys_and_setxattr_blocks_privileged() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let (root, fs) = make_test_fs(&rt, VolumePolicy::default());
        let uid = unsafe { libc::getuid() };
        let gid = unsafe { libc::getgid() };

        // 1. FUSE_ACCESS returns ENOSYS so kernel default_permissions evaluates supplementary fsGroup
        let acc = FuseAccessIn {
            mask: libc::R_OK as u32,
            padding: 0,
        };
        let (hdr, _) = send_fuse_req(&fs, FUSE_ACCESS, FUSE_ROOT_ID, uid, gid, as_bytes(&acc));
        assert_eq!(hdr.error, -libc::ENOSYS);

        // 2. FUSE_SETXATTR rejects security.*, trusted.*, user.arc.tier, and warmup on /.trash
        for (nodeid, name, val) in [
            (
                FUSE_ROOT_ID,
                b"security.capability\0".as_slice(),
                b"x".as_slice(),
            ),
            (
                FUSE_ROOT_ID,
                b"trusted.overlay\0".as_slice(),
                b"y".as_slice(),
            ),
            (FUSE_ROOT_ID, b"user.arc.tier\0".as_slice(), b"z".as_slice()),
            (
                ARC_TRASH_NODEID,
                b"user.arc.warmup\0".as_slice(),
                b"1".as_slice(),
            ),
        ] {
            let sx = FuseSetxattrIn {
                size: val.len() as u32,
                flags: 0,
            };
            let mut body = Vec::new();
            body.extend_from_slice(as_bytes(&sx));
            body.extend_from_slice(name);
            body.extend_from_slice(val);
            let (shdr, _) = send_fuse_req(&fs, FUSE_SETXATTR, nodeid, uid, gid, &body);
            assert!(
                shdr.error == -libc::EACCES || shdr.error == -libc::EPERM,
                "expected EACCES/EPERM for xattr {:?}, got {}",
                String::from_utf8_lossy(name),
                shdr.error
            );
        }

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn test_fuse_write_and_fallocate_reject_signed_offset_overflow() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let (root, fs) = make_test_fs(&rt, VolumePolicy::default());
        let uid = unsafe { libc::getuid() };
        let gid = unsafe { libc::getgid() };

        // Create a regular file
        let cr = FuseCreateIn {
            flags: (libc::O_RDWR | libc::O_CREAT) as u32,
            mode: 0o644,
            umask: 0,
            open_flags: 0,
        };
        let mut cbody = Vec::new();
        cbody.extend_from_slice(as_bytes(&cr));
        cbody.extend_from_slice(b"overflow_test.bin\0");
        let (chdr, cpayload) = send_fuse_req(&fs, FUSE_CREATE, FUSE_ROOT_ID, uid, gid, &cbody);
        assert_eq!(chdr.error, 0);
        let cout = read_struct::<FuseCreateOut>(&cpayload).unwrap();

        // FUSE_WRITE with u64::MAX - 4 offset must return -EFBIG instead of wrapping negative
        let wr = FuseWriteIn {
            fh: cout.open.fh,
            offset: u64::MAX - 4,
            size: 16,
            ..Default::default()
        };
        let mut wbody = Vec::new();
        wbody.extend_from_slice(as_bytes(&wr));
        wbody.extend_from_slice(&[0xABu8; 16]);
        let (whdr, _) = send_fuse_req(&fs, FUSE_WRITE, cout.entry.nodeid, uid, gid, &wbody);
        assert_eq!(whdr.error, -libc::EFBIG);

        // FUSE_FALLOCATE with offset + length > i64::MAX must return -EFBIG
        let fa = FuseFallocateIn {
            fh: cout.open.fh,
            offset: i64::MAX as u64,
            length: 4096,
            mode: 0,
            padding: 0,
        };
        let (fhdr, _) = send_fuse_req(
            &fs,
            FUSE_FALLOCATE,
            cout.entry.nodeid,
            uid,
            gid,
            as_bytes(&fa),
        );
        assert_eq!(fhdr.error, -libc::EFBIG);

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn test_fuse_unlink_long_filename_to_per_uid_trash() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let policy = VolumePolicy {
            trash_days: 7,
            trash_min_age_secs: 0,
            ..Default::default()
        };
        let (root, fs) = make_test_fs(&rt, policy);
        let uid = unsafe { libc::getuid() };
        let gid = unsafe { libc::getgid() };

        // Create a 250-byte filename (previously failed with ENAMETOOLONG when adding UUID prefix!)
        let long_name = "a".repeat(250);
        std::fs::write(fs.data_root.join(&long_name), b"long file content").unwrap();

        let mut ubody = long_name.as_bytes().to_vec();
        ubody.push(0);
        let (uhdr, _) = send_fuse_req(&fs, FUSE_UNLINK, FUSE_ROOT_ID, uid, gid, &ubody);
        assert_eq!(
            uhdr.error, 0,
            "unlink of 250-byte file into trash must succeed"
        );
        assert!(!fs.data_root.join(&long_name).exists());

        // Must be placed under /.trash/<YYYY-MM-DD-HH>/u_<uid> with 0o700 mode and intact content
        let mut found_uid_dir = None;
        for bucket in std::fs::read_dir(&fs.trash_root).unwrap().flatten() {
            let candidate = bucket.path().join(format!("u_{}", uid));
            if candidate.exists() {
                found_uid_dir = Some(candidate);
                break;
            }
        }
        let uid_dir = found_uid_dir.expect("expected per-UID trash dir u_<uid>");
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&uid_dir).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o700);
        let entries: Vec<_> = std::fs::read_dir(&uid_dir).unwrap().flatten().collect();
        assert_eq!(entries.len(), 1);
        assert!(entries[0].file_name().len() <= 255);
        assert_eq!(
            std::fs::read(entries[0].path()).unwrap(),
            b"long file content"
        );

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn test_fuse_open_o_trunc_and_lookup_with_dirty_writebuf() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let (root, fs) = make_test_fs(
            &rt,
            VolumePolicy {
                trash_days: 0,
                ..Default::default()
            },
        );
        let uid = unsafe { libc::getuid() };
        let gid = unsafe { libc::getgid() };

        // 1. Create a new file and write 4 KiB into writebuf (disk size is still 0 before flush!)
        let cr = FuseCreateIn {
            flags: (libc::O_RDWR | libc::O_CREAT) as u32,
            mode: 0o644,
            umask: 0,
            open_flags: 0,
        };
        let mut cbody = as_bytes(&cr).to_vec();
        cbody.extend_from_slice(b"dirty_trunc.bin\0");
        let (chdr, cpay) = send_fuse_req(&fs, FUSE_CREATE, FUSE_ROOT_ID, uid, gid, &cbody);
        assert_eq!(chdr.error, 0);
        let cout = read_struct::<FuseCreateOut>(&cpay).unwrap();

        let wr = FuseWriteIn {
            fh: cout.open.fh,
            offset: 0,
            size: 4096,
            ..Default::default()
        };
        let mut wbody = as_bytes(&wr).to_vec();
        wbody.extend_from_slice(&[0x55u8; 4096]);
        let (whdr, _) = send_fuse_req(&fs, FUSE_WRITE, cout.entry.nodeid, uid, gid, &wbody);
        assert_eq!(whdr.error, 0);
        assert_eq!(fs.quota.logical_used(), 4096);

        // 2. LOOKUP while writebuf is dirty MUST report size == 4096 (NOT 0!)
        let (lhdr, lpay) = send_fuse_req(
            &fs,
            FUSE_LOOKUP,
            FUSE_ROOT_ID,
            uid,
            gid,
            b"dirty_trunc.bin\0",
        );
        assert_eq!(lhdr.error, 0);
        let lout = read_struct::<FuseEntryOut>(&lpay).unwrap();
        assert_eq!(lout.attr.size, 4096);

        // 3. FUSE_OPEN with O_TRUNC on the dirty-writebuf file MUST flush + ftruncate to 0 bytes!
        let oi = FuseOpenIn {
            flags: (libc::O_WRONLY | libc::O_TRUNC) as u32,
            open_flags: 0,
        };
        let (ohdr, opay) = send_fuse_req(&fs, FUSE_OPEN, cout.entry.nodeid, uid, gid, as_bytes(&oi));
        assert_eq!(ohdr.error, 0);
        let oout = read_struct::<FuseOpenOut>(&opay).unwrap();
        assert_eq!(
            std::fs::metadata(fs.data_root.join("dirty_trunc.bin"))
                .unwrap()
                .len(),
            0,
            "open(O_TRUNC) on dirty writebuf file MUST truncate backing file to 0"
        );
        assert_eq!(fs.quota.logical_used(), 0);
        let rel = FuseReleaseIn {
            fh: oout.fh,
            ..Default::default()
        };
        let _ = send_fuse_req(&fs, FUSE_RELEASE, cout.entry.nodeid, uid, gid, as_bytes(&rel));

        // 4. Write again to dirty writebuf, UNLINK while open, then RELEASE -> quota MUST return cleanly to 0!
        let (whdr2, _) = send_fuse_req(&fs, FUSE_WRITE, cout.entry.nodeid, uid, gid, &wbody);
        assert_eq!(whdr2.error, 0);
        assert_eq!(fs.quota.logical_used(), 4096);
        let (uhdr, _) = send_fuse_req(
            &fs,
            FUSE_UNLINK,
            FUSE_ROOT_ID,
            uid,
            gid,
            b"dirty_trunc.bin\0",
        );
        assert_eq!(uhdr.error, 0);
        // Open-unlinked file still occupies backing blocks until its last open FD is released
        assert_eq!(fs.quota.logical_used(), 4096);
        let rel_orig = FuseReleaseIn {
            fh: cout.open.fh,
            ..Default::default()
        };
        let (rel_hdr, _) =
            send_fuse_req(&fs, FUSE_RELEASE, cout.entry.nodeid, uid, gid, as_bytes(&rel_orig));
        assert_eq!(rel_hdr.error, 0);
        assert_eq!(
            fs.quota.logical_used(),
            0,
            "unlink + release of dirty writebuf file must not leak logical quota"
        );
        assert_eq!(fs.quota.flash_used(), 0);

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn test_fuse_copy_file_range_huge_len_respects_source_size_not_edquot() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        // Tight 1 MiB PVC quota: cp calling copy_file_range(..., len=2GiB) on a 4 KiB file MUST succeed!
        let (root, fs) = make_test_fs(
            &rt,
            VolumePolicy {
                logical_quota: 1024 * 1024,
                flash_quota: 1024 * 1024,
                ..Default::default()
            },
        );
        let uid = unsafe { libc::getuid() };
        let gid = unsafe { libc::getgid() };

        let cr = FuseCreateIn {
            flags: (libc::O_RDWR | libc::O_CREAT) as u32,
            mode: 0o644,
            umask: 0,
            open_flags: 0,
        };
        let mut sb = as_bytes(&cr).to_vec();
        sb.extend_from_slice(b"src.bin\0");
        let (_, sp) = send_fuse_req(&fs, FUSE_CREATE, FUSE_ROOT_ID, uid, gid, &sb);
        let src = read_struct::<FuseCreateOut>(&sp).unwrap();

        let wr = FuseWriteIn {
            fh: src.open.fh,
            offset: 0,
            size: 4096,
            ..Default::default()
        };
        let mut wb = as_bytes(&wr).to_vec();
        wb.extend_from_slice(&[0x42u8; 4096]);
        let (wh, _) = send_fuse_req(&fs, FUSE_WRITE, src.entry.nodeid, uid, gid, &wb);
        assert_eq!(wh.error, 0);

        let mut db = as_bytes(&cr).to_vec();
        db.extend_from_slice(b"dst.bin\0");
        let (_, dp) = send_fuse_req(&fs, FUSE_CREATE, FUSE_ROOT_ID, uid, gid, &db);
        let dst = read_struct::<FuseCreateOut>(&dp).unwrap();

        let cfr = FuseCopyFileRangeIn {
            fh_in: src.open.fh,
            off_in: 0,
            nodeid_out: dst.entry.nodeid,
            fh_out: dst.open.fh,
            off_out: 0,
            len: 0x7fff_f000, // ~2 GiB, as passed by GNU cp / Go io.Copy
            flags: 0,
        };
        let (ch, cp) = send_fuse_req(
            &fs,
            FUSE_COPY_FILE_RANGE,
            src.entry.nodeid,
            uid,
            gid,
            as_bytes(&cfr),
        );
        assert_eq!(ch.error, 0, "copy_file_range with 2GiB len on 4KiB file must not fail EDQUOT");
        assert_eq!(read_struct::<FuseWriteOut>(&cp).unwrap().size, 4096);
        assert_eq!(std::fs::read(fs.data_root.join("dst.bin")).unwrap(), vec![0x42u8; 4096]);

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn test_fuse_pin_xattr_blocks_oversized_cold_stub_for_non_root() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let (root, fs) = make_test_fs(
            &rt,
            VolumePolicy {
                pin_max_file_size: 16 * 1024,
                ..Default::default()
            },
        );
        // Plant a 0-byte backing stub with 1 MiB logical TierSpec (> 16 KiB limit)
        let stub_path = fs.data_root.join("cold_big.bin");
        std::fs::write(&stub_path, b"").unwrap();
        let spec = TierSpec::Large {
            blob_id: "l_bigstub".into(),
            sz: 1024 * 1024,
            xxh3: 0x1234,
        };
        let cpath = CString::new(stub_path.to_string_lossy().as_bytes()).unwrap();
        let fd = unsafe { libc::open(cpath.as_ptr(), libc::O_RDONLY | libc::O_CLOEXEC) };
        assert!(fd >= 0);
        let _ = sys::setxattr_fd(fd, c"user.arc.tier", spec.encode().as_bytes(), 0);
        unsafe { libc::close(fd) };

        let (lh, lp) = send_fuse_req(&fs, FUSE_LOOKUP, FUSE_ROOT_ID, 1000, 1000, b"cold_big.bin\0");
        assert_eq!(lh.error, 0);
        let ent = read_struct::<FuseEntryOut>(&lp).unwrap();

        let sx = FuseSetxattrIn { size: 1, flags: 0 };
        let mut body = as_bytes(&sx).to_vec();
        body.extend_from_slice(b"user.arc.pin\0");
        body.extend_from_slice(b"1");
        let (sh, _) = send_fuse_req(&fs, FUSE_SETXATTR, ent.nodeid, 1000, 1000, &body);
        assert_eq!(
            sh.error,
            -libc::EPERM,
            "non-root must not bypass pin_max_file_size via 0-byte cold stub"
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn test_fuse_metadata_fast_paths_mkdir_zero_unlink_rename_readdirplus() {
        use std::os::unix::fs::PermissionsExt;
        let rt = tokio::runtime::Runtime::new().unwrap();
        let policy = VolumePolicy {
            trash_days: 0,
            ..Default::default()
        };
        let (root, fs) = make_test_fs(&rt, policy);
        let uid = unsafe { libc::getuid() };
        let gid = unsafe { libc::getgid() };

        // 1. op_mkdir: default 0o755 (skips redundant fchmod) AND umask-wider 0o777 (still applies exact mode)
        for (name, req_mode) in [(b"dir_755\0".as_slice(), 0o755u32), (b"dir_777\0", 0o777u32)] {
            let mk = FuseMkdirIn {
                mode: req_mode,
                umask: 0,
            };
            let mut mbody = Vec::new();
            mbody.extend_from_slice(as_bytes(&mk));
            mbody.extend_from_slice(name);
            let (mhdr, _) = send_fuse_req(&fs, FUSE_MKDIR, FUSE_ROOT_ID, uid, gid, &mbody);
            assert_eq!(mhdr.error, 0);
            let fname = std::str::from_utf8(&name[..name.len() - 1]).unwrap();
            let actual = std::fs::metadata(fs.data_root.join(fname))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(actual, req_mode);
        }

        // 2. Fresh 0B op_create caches ctime_ns -> fast 2-syscall op_unlink
        let cr = FuseCreateIn {
            flags: (libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL) as u32,
            mode: 0o644,
            umask: 0,
            open_flags: 0,
        };
        let mut cbody = Vec::new();
        cbody.extend_from_slice(as_bytes(&cr));
        cbody.extend_from_slice(b"zero_fast.bin\0");
        let (chdr, cpayload) = send_fuse_req(&fs, FUSE_CREATE, FUSE_ROOT_ID, uid, gid, &cbody);
        assert_eq!(chdr.error, 0);
        let cout = read_struct::<FuseCreateOut>(&cpayload).unwrap();
        let ent = fs.inodes.get(cout.entry.nodeid).unwrap();
        assert_ne!(
            ent.cached_ctime_ns.load(Ordering::Acquire),
            0,
            "fresh 0B create should cache authoritative ctime_ns"
        );
        let rel = FuseReleaseIn {
            fh: cout.open.fh,
            flags: 0,
            release_flags: 0,
            lock_owner: 0,
        };
        let (rhdr, _) = send_fuse_req(
            &fs,
            FUSE_RELEASE,
            cout.entry.nodeid,
            uid,
            gid,
            as_bytes(&rel),
        );
        assert_eq!(rhdr.error, 0);

        // Same-dir rename (non-overwriting fast path) -> unlink fast path
        let rn = FuseRenameIn {
            newdir: FUSE_ROOT_ID,
        };
        let mut rbody = Vec::new();
        rbody.extend_from_slice(as_bytes(&rn));
        rbody.extend_from_slice(b"zero_fast.bin\0zero_moved.bin\0");
        let (rnhdr, _) = send_fuse_req(&fs, FUSE_RENAME, FUSE_ROOT_ID, uid, gid, &rbody);
        assert_eq!(rnhdr.error, 0);
        assert!(fs.data_root.join("zero_moved.bin").exists());
        assert!(!fs.data_root.join("zero_fast.bin").exists());

        // Overwriting rename must fall back cleanly from RENAME_NOREPLACE and reconcile overwritten quota
        std::fs::write(fs.data_root.join("src_ow.bin"), b"12345").unwrap();
        std::fs::write(fs.data_root.join("dst_ow.bin"), b"0123456789").unwrap();
        fs.quota.add_logical(15);
        fs.quota.add_flash(15);
        let mut owbody = Vec::new();
        owbody.extend_from_slice(as_bytes(&rn));
        owbody.extend_from_slice(b"src_ow.bin\0dst_ow.bin\0");
        let (owhdr, _) = send_fuse_req(&fs, FUSE_RENAME, FUSE_ROOT_ID, uid, gid, &owbody);
        assert_eq!(owhdr.error, 0);
        assert_eq!(std::fs::read(fs.data_root.join("dst_ow.bin")).unwrap(), b"12345");
        assert_eq!(fs.quota.flash_used(), 5);

        let (uhdr, _) = send_fuse_req(&fs, FUSE_UNLINK, FUSE_ROOT_ID, uid, gid, b"zero_moved.bin\0");
        assert_eq!(uhdr.error, 0);
        assert!(!fs.data_root.join("zero_moved.bin").exists());

        // 3. Same-dir symlink rename must update special_parents in 0 syscalls
        let mut sbody = Vec::new();
        sbody.extend_from_slice(b"sym_a\0dst_ow.bin\0");
        let (shdr, spayload) = send_fuse_req(&fs, FUSE_SYMLINK, FUSE_ROOT_ID, uid, gid, &sbody);
        if shdr.error == 0 {
            let sout = read_struct::<FuseEntryOut>(&spayload).unwrap();
            let sym_ent = fs.inodes.get(sout.nodeid).unwrap();
            let mut srbody = Vec::new();
            srbody.extend_from_slice(as_bytes(&rn));
            srbody.extend_from_slice(b"sym_a\0sym_b\0");
            let (srhdr, _) = send_fuse_req(&fs, FUSE_RENAME, FUSE_ROOT_ID, uid, gid, &srbody);
            assert_eq!(srhdr.error, 0);
            let pn = sym_ent.parent_name.read().clone().unwrap();
            assert_eq!(pn.0, FUSE_ROOT_ID);
            assert_eq!(pn.1.as_bytes(), b"sym_b");
        }

        // 4. READDIRPLUS cold miss followed by warm cached hit both succeed
        let open_dir = FuseOpenIn {
            flags: libc::O_RDONLY as u32,
            open_flags: 0,
        };
        for _ in 0..2 {
            let (odhdr, odpay) =
                send_fuse_req(&fs, FUSE_OPENDIR, FUSE_ROOT_ID, uid, gid, as_bytes(&open_dir));
            assert_eq!(odhdr.error, 0);
            let odout = read_struct::<FuseOpenOut>(&odpay).unwrap();
            let rd = FuseReadIn {
                fh: odout.fh,
                offset: 0,
                size: 65536,
                ..Default::default()
            };
            let (rdhdr, rdpay) =
                send_fuse_req(&fs, FUSE_READDIRPLUS, FUSE_ROOT_ID, uid, gid, as_bytes(&rd));
            assert_eq!(rdhdr.error, 0);
            assert!(!rdpay.is_empty());
            let rdir = FuseReleaseIn {
                fh: odout.fh,
                flags: 0,
                release_flags: 0,
                lock_owner: 0,
            };
            let (clhdr, _) =
                send_fuse_req(&fs, FUSE_RELEASEDIR, FUSE_ROOT_ID, uid, gid, as_bytes(&rdir));
            assert_eq!(clhdr.error, 0);
        }

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn test_quota_zero_drift_on_symlink_unlink_and_open_unlinked_ftruncate() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let policy = VolumePolicy {
            trash_days: 0,
            ..Default::default()
        };
        let (root, fs) = make_test_fs(&rt, policy);
        let uid = unsafe { libc::getuid() };
        let gid = unsafe { libc::getgid() };

        // 1. Symlink unlink must NOT subtract symlink target length from logical/flash quota!
        std::os::unix::fs::symlink("target_path_16b!", fs.data_root.join("my_sym")).unwrap();
        fs.quota.add_inodes(1);
        assert_eq!(fs.quota.inodes_used(), 1);
        assert_eq!(fs.quota.logical_used(), 0);
        let (suhdr, _) = send_fuse_req(&fs, FUSE_UNLINK, FUSE_ROOT_ID, uid, gid, b"my_sym\0");
        assert_eq!(suhdr.error, 0);
        assert_eq!(fs.quota.inodes_used(), 0);
        assert_eq!(fs.quota.local_logical_delta.load(Ordering::Acquire), 0);
        assert_eq!(fs.quota.local_flash_delta.load(Ordering::Acquire), 0);

        // 2. open -> write(20B) -> unlink -> ftruncate(5B) -> pwrite(6B at 5) -> close MUST have 0 drift!
        let cr = FuseCreateIn {
            flags: (libc::O_CREAT | libc::O_RDWR) as u32,
            mode: 0o644,
            umask: 0,
            open_flags: 0,
        };
        let mut cbody = as_bytes(&cr).to_vec();
        cbody.extend_from_slice(b"ephemeral.dat\0");
        let (chdr, cpay) = send_fuse_req(&fs, FUSE_CREATE, FUSE_ROOT_ID, uid, gid, &cbody);
        assert_eq!(chdr.error, 0);
        let cout = read_struct::<FuseCreateOut>(&cpay).unwrap();

        let wi1 = FuseWriteIn {
            fh: cout.open.fh,
            offset: 0,
            size: 20,
            ..Default::default()
        };
        let mut wbody1 = as_bytes(&wi1).to_vec();
        wbody1.extend_from_slice(b"hello-unlinked-world");
        let (wh1, _) = send_fuse_req(&fs, FUSE_WRITE, cout.entry.nodeid, uid, gid, &wbody1);
        assert_eq!(wh1.error, 0);
        assert_eq!(fs.quota.local_logical_delta.load(Ordering::Acquire), 20);

        // Unlink while FD is still open: quota stays 20 until ftruncate/close!
        let (uh, _) = send_fuse_req(&fs, FUSE_UNLINK, FUSE_ROOT_ID, uid, gid, b"ephemeral.dat\0");
        assert_eq!(uh.error, 0);
        assert_eq!(fs.quota.local_logical_delta.load(Ordering::Acquire), 20);
        assert_eq!(fs.quota.inodes_used(), 1);

        // ftruncate(5) on unlinked FD reduces quota 20 -> 5 (never negative!)
        let sa = FuseSetattrIn {
            valid: FATTR_SIZE | FATTR_FH,
            fh: cout.open.fh,
            size: 5,
            ..Default::default()
        };
        let (sah, _) = send_fuse_req(&fs, FUSE_SETATTR, cout.entry.nodeid, uid, gid, as_bytes(&sa));
        assert_eq!(sah.error, 0);
        assert_eq!(fs.quota.local_logical_delta.load(Ordering::Acquire), 5);

        // pwrite(6B at 5) grows quota 5 -> 11
        let wi2 = FuseWriteIn {
            fh: cout.open.fh,
            offset: 5,
            size: 6,
            ..Default::default()
        };
        let mut wbody2 = as_bytes(&wi2).to_vec();
        wbody2.extend_from_slice(b"-again");
        let (wh2, _) = send_fuse_req(&fs, FUSE_WRITE, cout.entry.nodeid, uid, gid, &wbody2);
        assert_eq!(wh2.error, 0);
        assert_eq!(fs.quota.local_logical_delta.load(Ordering::Acquire), 11);

        // Close releases final 11B + 1 inode -> exact 0 drift!
        let rel = FuseReleaseIn {
            fh: cout.open.fh,
            ..Default::default()
        };
        let (rh, _) = send_fuse_req(&fs, FUSE_RELEASE, cout.entry.nodeid, uid, gid, as_bytes(&rel));
        assert_eq!(rh.error, 0);
        assert_eq!(fs.quota.local_logical_delta.load(Ordering::Acquire), 0);
        assert_eq!(fs.quota.local_flash_delta.load(Ordering::Acquire), 0);
        assert_eq!(fs.quota.inodes_used(), 0);

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn test_setattr_utimens_flushes_writebuf_preserves_size_and_mtime() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let policy = VolumePolicy {
            trash_days: 0,
            ..Default::default()
        };
        let (root, fs) = make_test_fs(&rt, policy);
        let uid = unsafe { libc::getuid() };
        let gid = unsafe { libc::getgid() };

        // Simulate `cp -p` / `tar -xf`: create -> write (buffered in write_buf) -> futimens -> flush -> release
        let cr = FuseCreateIn {
            flags: (libc::O_CREAT | libc::O_WRONLY | libc::O_TRUNC) as u32,
            mode: 0o644,
            umask: 0,
            open_flags: 0,
        };
        let mut cbody = as_bytes(&cr).to_vec();
        cbody.extend_from_slice(b"preserved.txt\0");
        let (chdr, cpay) = send_fuse_req(&fs, FUSE_CREATE, FUSE_ROOT_ID, uid, gid, &cbody);
        assert_eq!(chdr.error, 0);
        let cout = read_struct::<FuseCreateOut>(&cpay).unwrap();

        let payload = b"precious-content-123\n";
        let wi = FuseWriteIn {
            fh: cout.open.fh,
            offset: 0,
            size: payload.len() as u32,
            ..Default::default()
        };
        let mut wbody = as_bytes(&wi).to_vec();
        wbody.extend_from_slice(payload);
        let (wh, _) = send_fuse_req(&fs, FUSE_WRITE, cout.entry.nodeid, uid, gid, &wbody);
        assert_eq!(wh.error, 0);

        // Set historical mtime BEFORE close/flush (exact `cp -p` / `tar -xf` sequence)
        let target_mtime = 1_700_000_123u64;
        let sa = FuseSetattrIn {
            valid: FATTR_ATIME | FATTR_MTIME | FATTR_FH,
            fh: cout.open.fh,
            atime: target_mtime,
            mtime: target_mtime,
            atimensec: 0,
            mtimensec: 0,
            ..Default::default()
        };
        let (sah, sapay) =
            send_fuse_req(&fs, FUSE_SETATTR, cout.entry.nodeid, uid, gid, as_bytes(&sa));
        assert_eq!(sah.error, 0);
        let aout = read_struct::<FuseAttrOut>(&sapay).unwrap();
        assert_eq!(
            aout.attr.size,
            payload.len() as u64,
            "op_setattr MUST report flushed size (never 0!)"
        );
        assert_eq!(aout.attr.mtime, target_mtime);

        // Close handle: op_flush + op_release must NOT clobber the preserved mtime
        let fl = FuseFlushIn {
            fh: cout.open.fh,
            ..Default::default()
        };
        let (fhdr, _) = send_fuse_req(&fs, FUSE_FLUSH, cout.entry.nodeid, uid, gid, as_bytes(&fl));
        assert_eq!(fhdr.error, 0);
        let rel = FuseReleaseIn {
            fh: cout.open.fh,
            ..Default::default()
        };
        let (rhdr, _) = send_fuse_req(
            &fs,
            FUSE_RELEASE,
            cout.entry.nodeid,
            uid,
            gid,
            as_bytes(&rel),
        );
        assert_eq!(rhdr.error, 0);

        let disk_path = fs.data_root.join("preserved.txt");
        assert_eq!(std::fs::read(&disk_path).unwrap(), payload);
        let md = std::fs::metadata(&disk_path).unwrap();
        let disk_mtime = md
            .modified()
            .unwrap()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        assert_eq!(
            disk_mtime, target_mtime,
            "preserved mtime must survive close/flush without being overwritten"
        );

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn test_rename2_across_trash_allows_noreplace_and_rejects_exchange() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let policy = VolumePolicy {
            trash_days: 7,
            count_trash_in_quota: false,
            ..Default::default()
        };
        let (root, fs) = make_test_fs(&rt, policy);
        let uid = unsafe { libc::getuid() };
        let gid = unsafe { libc::getgid() };

        // Lookup /.trash so its nodeid is registered with is_trash_tree = true
        let (thdr, tpay) = send_fuse_req(&fs, FUSE_LOOKUP, FUSE_ROOT_ID, uid, gid, b".trash\0");
        assert_eq!(thdr.error, 0);
        let tout = read_struct::<FuseEntryOut>(&tpay).unwrap();
        assert_eq!(tout.nodeid, ARC_TRASH_NODEID);

        std::fs::write(fs.trash_root.join("deleted.txt"), b"hello-trash").unwrap();
        fs.quota.add_trash(11);

        // RENAME_EXCHANGE (flag 2) across /.trash MUST still be rejected with -EXDEV
        let rn_ex = FuseRename2In {
            newdir: FUSE_ROOT_ID,
            flags: 2, // RENAME_EXCHANGE
            padding: 0,
        };
        let mut ex_body = as_bytes(&rn_ex).to_vec();
        ex_body.extend_from_slice(b"deleted.txt\0restored.txt\0");
        let (ex_hdr, _) = send_fuse_req(&fs, FUSE_RENAME2, ARC_TRASH_NODEID, uid, gid, &ex_body);
        assert_eq!(ex_hdr.error, -libc::EXDEV);

        // RENAME_NOREPLACE (flag 1) across /.trash must NOT return -EXDEV
        // (succeeds on Linux FSes supporting RENAME_NOREPLACE, or returns -EINVAL on macOS fallback so `mv` retries plain rename)
        let rn_nr = FuseRename2In {
            newdir: FUSE_ROOT_ID,
            flags: sys::RENAME_NOREPLACE_FLAG,
            padding: 0,
        };
        let mut nr_body = as_bytes(&rn_nr).to_vec();
        nr_body.extend_from_slice(b"deleted.txt\0restored.txt\0");
        let (nr_hdr, _) = send_fuse_req(&fs, FUSE_RENAME2, ARC_TRASH_NODEID, uid, gid, &nr_body);
        assert_ne!(
            nr_hdr.error,
            -libc::EXDEV,
            "RENAME_NOREPLACE across /.trash must never return EXDEV (would force GNU mv into slow copy+unlink)"
        );
        if nr_hdr.error == 0 {
            assert_eq!(
                std::fs::read(fs.data_root.join("restored.txt")).unwrap(),
                b"hello-trash"
            );
            assert_eq!(fs.quota.trash_used(), 0);
            assert_eq!(fs.quota.logical_used(), 11);
        }

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn test_trash_write_protection_quota_restore_inode_create_and_ttl_reaper() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let policy = VolumePolicy {
            logical_quota: 4096,
            flash_quota: 4096,
            inode_quota: 1,
            trash_days: 7,
            count_trash_in_quota: false,
            pin_max_file_size: 16,
            ..Default::default()
        };
        let (root, fs) = make_test_fs(&rt, policy);
        let uid = unsafe { libc::getuid() };
        let gid = unsafe { libc::getgid() };

        // 1. Direct creation inside /.trash MUST be rejected with -EPERM (create/mkdir/symlink/mknod)
        let cr = FuseCreateIn {
            flags: (libc::O_CREAT | libc::O_RDWR) as u32,
            mode: 0o644,
            umask: 0,
            open_flags: 0,
        };
        let mut cbody = as_bytes(&cr).to_vec();
        cbody.extend_from_slice(b"evil.txt\0");
        let (ch, _) = send_fuse_req(&fs, FUSE_CREATE, ARC_TRASH_NODEID, uid, gid, &cbody);
        assert_eq!(ch.error, -libc::EPERM);

        let mk = FuseMkdirIn {
            mode: 0o755,
            umask: 0,
        };
        let mut mbody = as_bytes(&mk).to_vec();
        mbody.extend_from_slice(b"evil_dir\0");
        let (mh, _) = send_fuse_req(&fs, FUSE_MKDIR, ARC_TRASH_NODEID, uid, gid, &mbody);
        assert_eq!(mh.error, -libc::EPERM);

        let (sh, _) = send_fuse_req(&fs, FUSE_SYMLINK, ARC_TRASH_NODEID, uid, gid, b"sym\0/etc\0");
        assert_eq!(sh.error, -libc::EPERM);

        // Reserved `.arc_tmp.*` name in root MUST be rejected with -EPERM
        let mut rbody = as_bytes(&cr).to_vec();
        rbody.extend_from_slice(b".arc_tmp.spoof\0");
        let (rh, _) = send_fuse_req(&fs, FUSE_CREATE, FUSE_ROOT_ID, uid, gid, &rbody);
        assert_eq!(rh.error, -libc::EPERM);

        // 2. Create 1 file (hits inode_quota == 1), then O_CREAT (without O_EXCL) on existing file MUST SUCCEED
        let mut f1body = as_bytes(&cr).to_vec();
        f1body.extend_from_slice(b"only.txt\0");
        let (f1h, f1p) = send_fuse_req(&fs, FUSE_CREATE, FUSE_ROOT_ID, uid, gid, &f1body);
        assert_eq!(f1h.error, 0);
        let f1out = read_struct::<FuseCreateOut>(&f1p).unwrap();
        let (f1h2, f1p2) = send_fuse_req(&fs, FUSE_CREATE, FUSE_ROOT_ID, uid, gid, &f1body);
        assert_eq!(
            f1h2.error, 0,
            "O_CREAT on existing file at 100% inode quota must open existing without -EDQUOT"
        );
        let f1out2 = read_struct::<FuseCreateOut>(&f1p2).unwrap();
        let rel1 = FuseReleaseIn {
            fh: f1out.open.fh,
            ..Default::default()
        };
        let rel2 = FuseReleaseIn {
            fh: f1out2.open.fh,
            ..Default::default()
        };
        let _ = send_fuse_req(&fs, FUSE_RELEASE, f1out.entry.nodeid, uid, gid, as_bytes(&rel1));
        let _ = send_fuse_req(&fs, FUSE_RELEASE, f1out2.entry.nodeid, uid, gid, as_bytes(&rel2));

        // 3. Restoring oversized file from /.trash when !count_trash_in_quota MUST enforce logical_quota (-EDQUOT)
        std::fs::write(fs.trash_root.join("huge_trashed.bin"), vec![1u8; 8192]).unwrap();
        fs.quota.add_trash(8192);
        let rn = FuseRenameIn {
            newdir: FUSE_ROOT_ID,
        };
        let mut mv_body = as_bytes(&rn).to_vec();
        mv_body.extend_from_slice(b"huge_trashed.bin\0restored_huge.bin\0");
        let (mvh, _) = send_fuse_req(&fs, FUSE_RENAME, ARC_TRASH_NODEID, uid, gid, &mv_body);
        assert_eq!(mvh.error, -libc::EDQUOT);

        // 4. evict_expired_trash_buckets removes aged buckets and preserves fresh bucket
        let old_b = fs.trash_root.join("2020-01-01-00");
        let fresh_b = fs.trash_root.join(Utc::now().format("%Y-%m-%d-%H").to_string());
        std::fs::create_dir_all(&old_b).unwrap();
        std::fs::create_dir_all(&fresh_b).unwrap();
        std::fs::write(old_b.join("old.dat"), vec![2u8; 1024]).unwrap();
        std::fs::write(fresh_b.join("new.dat"), vec![3u8; 1024]).unwrap();
        let (freed_b, freed_i) = fs.evict_expired_trash_buckets(86400);
        assert_eq!(freed_b, 1024);
        assert!(freed_i >= 2);
        assert!(!old_b.exists());
        assert!(fresh_b.join("new.dat").exists());

        // 5. Unlimited quota op_statfs falls back to backing statvfs (non-zero blocks)
        fs.hot_policy.logical_quota.store(0, Ordering::Relaxed);
        fs.hot_policy.inode_quota.store(0, Ordering::Relaxed);
        let (sfh, sfp) = send_fuse_req(&fs, FUSE_STATFS, FUSE_ROOT_ID, uid, gid, &[]);
        assert_eq!(sfh.error, 0);
        let stfs = read_struct::<FuseKstatfs>(&sfp).unwrap();
        assert!(stfs.blocks > 0);

        let _ = std::fs::remove_dir_all(&root);
    }
}
