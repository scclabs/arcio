use crate::abi::*;
use crate::inode::{DirHandle, DirStream, FileHandle, FileHandleKind, InodeEntry, InodeTable};
use crate::sys;
use crate::trace::TraceBuffer;
use arcio_common::{
    BlobLedger, PoolPaths, QuotaTracker, TierSpec, TimeWheelBloom, TokenBucket, VolumeMeta,
    VolumeMetrics, VolumePolicy, XATTR_PIN, XATTR_STAT, XATTR_TIER, XATTR_WARMUP,
};
use arcio_s3::{ColdCache, ColdReadSource, S3Client};
use anyhow::Result;
use chrono::Utc;
use parking_lot::RwLock;
use std::ffi::{CStr, CString};
use std::os::unix::io::RawFd;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};

/// Lock-free atomic mirror of hot-path `VolumePolicy` fields (zero RwLock / zero heap clone per FUSE op)
pub struct HotPolicy {
    pub logical_quota: AtomicI64,
    pub inode_quota: AtomicI64,
    pub passthrough_margin: AtomicI64,
    pub cool_after_secs: AtomicU64,
    pub trash_days: AtomicU64,
    pub trash_min_age_secs: AtomicU64,
    pub read_bw: AtomicU64,
    pub write_bw: AtomicU64,
    pub data_iops: AtomicU64,
    pub count_trash_in_quota: AtomicBool,
    pub is_rwo: AtomicBool,
}

impl HotPolicy {
    fn from_policy(p: &VolumePolicy) -> Self {
        Self {
            logical_quota: AtomicI64::new(p.logical_quota),
            inode_quota: AtomicI64::new(p.inode_quota),
            passthrough_margin: AtomicI64::new(p.passthrough_write_margin()),
            cool_after_secs: AtomicU64::new(p.cool_after_secs),
            trash_days: AtomicU64::new(p.trash_days),
            trash_min_age_secs: AtomicU64::new(p.trash_min_age_secs),
            read_bw: AtomicU64::new(p.read_bw),
            write_bw: AtomicU64::new(p.write_bw),
            data_iops: AtomicU64::new(p.data_iops),
            count_trash_in_quota: AtomicBool::new(p.count_trash_in_quota),
            is_rwo: AtomicBool::new(p.is_rwo),
        }
    }

    fn update(&self, p: &VolumePolicy) {
        self.logical_quota.store(p.logical_quota, Ordering::Relaxed);
        self.inode_quota.store(p.inode_quota, Ordering::Relaxed);
        self.passthrough_margin
            .store(p.passthrough_write_margin(), Ordering::Relaxed);
        self.cool_after_secs
            .store(p.cool_after_secs, Ordering::Relaxed);
        self.trash_days.store(p.trash_days, Ordering::Relaxed);
        self.trash_min_age_secs
            .store(p.trash_min_age_secs, Ordering::Relaxed);
        self.read_bw.store(p.read_bw, Ordering::Relaxed);
        self.write_bw.store(p.write_bw, Ordering::Relaxed);
        self.data_iops.store(p.data_iops, Ordering::Relaxed);
        self.count_trash_in_quota
            .store(p.count_trash_in_quota, Ordering::Relaxed);
        self.is_rwo.store(p.is_rwo, Ordering::Relaxed);
    }
}
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use uuid::Uuid;

/// Callback invoked when RWX PVC enters >= 95% tightening zone to request an in-memory quota slice from Controller
pub type QuotaLeaseCallback = Arc<
    dyn Fn(String, i64, i64) -> std::pin::Pin<Box<dyn std::future::Future<Output = (i64, i64)> + Send>>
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
    pub master_fuse_fd: AtomicU64,
    pub warmup_progress_pct: AtomicU64,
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
        // Ensure daemon umask never strips mode bits already masked by the kernel VFS
        unsafe { libc::umask(0) };

        let data_root = paths.volume_data_dir(&vol_id);
        let trash_root = paths.volume_trash_dir(&vol_id);
        std::fs::create_dir_all(&data_root)?;
        std::fs::create_dir_all(&trash_root)?;

        let c_data = CString::new(data_root.to_string_lossy().as_bytes())?;
        let c_trash = CString::new(trash_root.to_string_lossy().as_bytes())?;

        let root_fd = unsafe {
            libc::open(
                c_data.as_ptr(),
                sys::O_PATH_FLAG | libc::O_DIRECTORY | libc::O_CLOEXEC,
            )
        };
        if root_fd < 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        let trash_fd = unsafe {
            libc::open(
                c_trash.as_ptr(),
                sys::O_PATH_FLAG | libc::O_DIRECTORY | libc::O_CLOEXEC,
            )
        };
        if trash_fd < 0 {
            unsafe { libc::close(root_fd) };
            return Err(std::io::Error::last_os_error().into());
        }

        let root_st = sys::fstat_empty_path(root_fd)
            .map_err(|e| std::io::Error::from_raw_os_error(e))?;
        let trash_st = sys::fstat_empty_path(trash_fd)
            .map_err(|e| std::io::Error::from_raw_os_error(e))?;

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
        let ledger = Arc::new(BlobLedger::new(paths.clone()));

        let hot_policy = HotPolicy::from_policy(&policy);
        if let Some(root_ent) = inodes.get(FUSE_ROOT_ID) {
            root_ent.update_mode_gid(root_st.st_mode as u32, root_st.st_gid);
        }
        if let Some(trash_ent) = inodes.get(ARC_TRASH_NODEID) {
            trash_ent.update_mode_gid(trash_st.st_mode as u32, trash_st.st_gid);
        }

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
            master_fuse_fd: AtomicU64::new(0),
            warmup_progress_pct: AtomicU64::new(100),
        }))
    }

    pub fn update_policy(&self, new_policy: VolumePolicy) {
        self.meta_bucket.set_rate(new_policy.meta_iops);
        self.read_bucket.set_rate(new_policy.read_bw);
        self.write_bucket.set_rate(new_policy.write_bw);
        self.iops_bucket.set_rate(new_policy.data_iops);
        self.hot_policy.update(&new_policy);
        *self.policy.write() = new_policy;
    }

    /// Background 200ms fstat sampler for active writable FUSE Passthrough FDs
    pub fn sample_writable_passthrough_fds(&self) {
        for entry in self.inodes.files.iter() {
            let fh = entry.value();
            if !fh.is_writable_passthrough {
                continue;
            }
            if let FileHandleKind::Hot { fd, .. } = fh.kind {
                if let Ok(st) = sys::fstat_empty_path(fd) {
                    let cur = st.st_size as i64;
                    let prev = fh.last_known_size.swap(cur, Ordering::Relaxed);
                    let delta = cur - prev;
                    if delta != 0 {
                        self.quota.add_logical(delta);
                        self.quota.add_flash(delta);
                        if delta > 0 {
                            self.metrics
                                .write_bytes
                                .fetch_add(delta as u64, Ordering::Relaxed);
                        }
                    }
                }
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
            let st = sys::fstat_empty_path(parent.fd())?;
            pmode = st.st_mode as u32;
            pgid = st.st_gid;
            parent.update_mode_gid(pmode, pgid);
        }
        let inherit = (pmode & (libc::S_ISGID as u32)) != 0;
        Ok((if inherit { pgid } else { caller_gid }, inherit))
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

    /// Zero-getxattr hot-path short-circuit:
    /// Only checks `user.arc.tier` when underlying `st_size == 0`!
    fn detect_tier(&self, opath_fd: RawFd, st: &libc::stat) -> Option<TierSpec> {
        let is_reg = (st.st_mode & libc::S_IFMT) == libc::S_IFREG;
        if !is_reg || st.st_size > 0 {
            return None;
        }
        let cname = CString::new(XATTR_TIER).unwrap();
        match sys::getxattr_fd(opath_fd, &cname) {
            Ok(bytes) => {
                let s = String::from_utf8_lossy(&bytes);
                TierSpec::decode(&s).ok()
            }
            Err(_) => None,
        }
    }

    fn detect_pin(&self, opath_fd: RawFd) -> bool {
        let cname = CString::new(XATTR_PIN).unwrap();
        matches!(sys::getxattr_fd(opath_fd, &cname), Ok(v) if v == b"1")
    }

    fn stat_to_fuse_attr(&self, nodeid: u64, st: &libc::stat, tier: Option<&TierSpec>) -> FuseAttr {
        let (size, blocks) = match tier {
            Some(t) => {
                let sz = t.logical_size();
                // Virtual st_blocks prevents cp/tar/rsync from misinterpreting cold stubs as zero holes
                (sz, (sz + 511) / 512)
            }
            None => (st.st_size as u64, st.st_blocks as u64),
        };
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
            mode: st.st_mode as u32,
            nlink: st.st_nlink as u32,
            uid: st.st_uid,
            gid: st.st_gid,
            rdev: st.st_rdev as u32,
            blksize: 4096,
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
            blocks: (sz + 511) / 512,
            atime: now,
            mtime: now,
            ctime: now,
            atimensec: 0,
            mtimensec: 0,
            ctimensec: 0,
            mode: (libc::S_IFREG | 0o444) as u32,
            nlink: 1,
            uid: 0,
            gid: 0,
            rdev: 0,
            blksize: 4096,
            flags: 0,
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
        let quota_err = if is_writeback_data && self.writeback_enabled.load(Ordering::Relaxed) {
            // Linux page-cache writeback (mm/filemap.c) only preserves ENOSPC across async flush;
            // any other errno (like EDQUOT) is folded into EIO.
            libc::ENOSPC
        } else {
            libc::EDQUOT
        };
        let logical_quota = self.hot_policy.logical_quota.load(Ordering::Relaxed);
        let inode_quota = self.hot_policy.inode_quota.load(Ordering::Relaxed);
        let is_rwo = self.hot_policy.is_rwo.load(Ordering::Relaxed);
        let margin = self.hot_policy.passthrough_margin.load(Ordering::Relaxed);
        let mut ok_bytes = self.quota.check_logical(add_bytes, logical_quota);
        let mut ok_inodes = self.quota.check_inodes(add_inodes, inode_quota);

        // Trash Auto-Eviction (FIFO): never let /.trash starve active writes into -EDQUOT!
        if (!ok_bytes || !ok_inodes) && self.quota.trash_used() > 0 {
            let need_bytes = if !ok_bytes {
                (self.quota.logical_used() + add_bytes - logical_quota).max(16 * 1024 * 1024)
            } else {
                0
            };
            self.evict_trash_fifo(need_bytes, if !ok_inodes { 64 } else { 0 });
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
            let rem_b = self
                .quota
                .lease_bytes_remaining
                .fetch_sub(add_bytes, Ordering::Relaxed)
                - add_bytes;
            let rem_i = self
                .quota
                .lease_inodes_remaining
                .fetch_sub(add_inodes, Ordering::Relaxed)
                - add_inodes;
            if rem_b < 0 || rem_i < 0 {
                if let Some(ref cb) = self.quota_lease_cb {
                    let req_b = add_bytes.max(64 * 1024 * 1024);
                    let req_i = add_inodes.max(1000);
                    let (gb, gi) = self.rt.block_on(cb(self.vol_id.clone(), req_b, req_i));
                    if gb < add_bytes || gi < add_inodes {
                        self.quota
                            .lease_bytes_remaining
                            .fetch_add(add_bytes, Ordering::Relaxed);
                        self.quota
                            .lease_inodes_remaining
                            .fetch_add(add_inodes, Ordering::Relaxed);
                        return Err(quota_err);
                    }
                    self.quota
                        .lease_bytes_remaining
                        .fetch_add(gb, Ordering::Relaxed);
                    self.quota
                        .lease_inodes_remaining
                        .fetch_add(gi, Ordering::Relaxed);
                }
            }
        }
        Ok(())
    }

    /// FIFO eviction of oldest entries inside `/mnt/flash/volumes/<vol_id>/.trash`
    pub fn evict_trash_fifo(&self, target_bytes: i64, target_inodes: i64) {
        let mut buckets: Vec<(String, PathBuf)> = Vec::new();
        if let Ok(rd) = std::fs::read_dir(&self.trash_root) {
            for ent in rd.flatten() {
                let name = ent.file_name().to_string_lossy().to_string();
                buckets.push((name, ent.path()));
            }
        }
        buckets.sort_by(|a, b| a.0.cmp(&b.0));

        let mut freed_bytes = 0i64;
        let mut freed_inodes = 0i64;
        for (_, bpath) in buckets {
            if freed_bytes >= target_bytes && freed_inodes >= target_inodes {
                break;
            }
            let (fb, fi) = self.purge_path_recursive(&bpath);
            freed_bytes += fb;
            freed_inodes += fi;
        }
    }

    fn purge_path_recursive(&self, p: &std::path::Path) -> (i64, i64) {
        let Ok(meta) = std::fs::symlink_metadata(p) else {
            return (0, 0);
        };
        if meta.is_dir() {
            let mut fb = 0i64;
            let mut fi = 0i64;
            if let Ok(rd) = std::fs::read_dir(p) {
                for ent in rd.flatten() {
                    let (b, i) = self.purge_path_recursive(&ent.path());
                    fb += b;
                    fi += i;
                }
            }
            if std::fs::remove_dir(p).is_ok() {
                self.quota.add_inodes(-1);
                fi += 1;
            }
            (fb, fi)
        } else {
            let mut logical_sz = meta.len() as i64;
            let mut was_cold = false;
            if meta.is_file() && meta.len() == 0 {
                if let Ok(cpath) = CString::new(p.to_string_lossy().as_bytes()) {
                    let fd = unsafe {
                        libc::open(
                            cpath.as_ptr(),
                            sys::O_PATH_FLAG | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                        )
                    };
                    if fd >= 0 {
                        let cname = CString::new(XATTR_TIER).unwrap();
                        if let Ok(raw) = sys::getxattr_fd(fd, &cname) {
                            if let Ok(spec) = TierSpec::decode(&String::from_utf8_lossy(&raw)) {
                                logical_sz = spec.logical_size() as i64;
                                was_cold = true;
                                if let Some(bid) = spec.managed_blob_id() {
                                    let _ = self.ledger.append_ref_delta(
                                        &self.vol_id,
                                        &self.node_name,
                                        bid,
                                        -(spec.ref_len() as i64),
                                    );
                                }
                            }
                        }
                        unsafe { libc::close(fd) };
                    }
                }
            }
            if std::fs::remove_file(p).is_ok() {
                self.quota.add_trash(-logical_sz);
                self.quota.add_inodes(-1);
                if self.policy.read().count_trash_in_quota {
                    self.quota.add_logical(-logical_sz);
                }
                if was_cold {
                    self.quota.add_s3(-logical_sz);
                } else {
                    self.quota.add_flash(-logical_sz);
                }
                (logical_sz, 1)
            } else {
                (0, 0)
            }
        }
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

    fn open_child_opath(parent_fd: RawFd, cname: &CStr) -> Result<RawFd, i32> {
        // Use openat2 with RESOLVE_IN_ROOT | RESOLVE_NO_MAGICLINKS when single-component
        let flags = (sys::O_PATH_FLAG | libc::O_NOFOLLOW | libc::O_CLOEXEC) as u64;
        sys::openat2_in_root(parent_fd, cname, flags, 0)
    }

    fn maybe_record_trace(&self, t0: Instant, hdr: &FuseInHeader, op: &str, tier: &str, errno: i32) {
        if self.trace.is_enabled() {
            let us = t0.elapsed().as_micros() as u64;
            let path = format!("node:{}", hdr.nodeid);
            self.trace
                .record(us, hdr.uid, hdr.pid, op, &path, tier, errno);
        }
    }

    /// Main FUSE opcode dispatcher. Writes full reply (header + body) into `out_buf`.
    /// Returns `Some(total_len)` if a reply must be sent, or `None` for one-way ops (`FORGET`, `BATCH_FORGET`).
    pub fn handle_request(&self, in_buf: &[u8], out_buf: &mut AlignedOutBuf) -> Option<usize> {
        let hdr = read_struct::<FuseInHeader>(in_buf)?;
        let body = &in_buf[std::mem::size_of::<FuseInHeader>()..];
        let t0 = if self.trace.is_enabled() {
            Some(Instant::now())
        } else {
            None
        };

        // Reserve 16 bytes for FuseOutHeader (payload immediately after is 4096-byte page aligned)
        out_buf.reserve_header();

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
                let (r, t) = self.op_read(&hdr, body, out_buf);
                (r, "READ", t)
            }
            FUSE_WRITE => (self.op_write(&hdr, body, out_buf), "WRITE", "flash"),
            FUSE_STATFS => (self.op_statfs(out_buf), "STATFS", "meta"),
            FUSE_RELEASE => (self.op_release(&hdr, body), "RELEASE", "meta"),
            FUSE_FLUSH => (self.op_flush(&hdr, body), "FLUSH", "meta"),
            FUSE_FSYNC => (self.op_fsync(&hdr, body), "FSYNC", "flash"),
            FUSE_OPENDIR => (self.op_opendir(&hdr, out_buf), "OPENDIR", "meta"),
            FUSE_READDIR => (self.op_readdir(&hdr, body, out_buf, false), "READDIR", "meta"),
            FUSE_READDIRPLUS => (
                self.op_readdir(&hdr, body, out_buf, true),
                "READDIRPLUS",
                "meta",
            ),
            FUSE_RELEASEDIR => (self.op_releasedir(body), "RELEASEDIR", "meta"),
            FUSE_FSYNCDIR => (Ok(()), "FSYNCDIR", "meta"),
            FUSE_GETXATTR => (self.op_getxattr(&hdr, body, out_buf), "GETXATTR", "meta"),
            FUSE_SETXATTR => (self.op_setxattr(&hdr, body), "SETXATTR", "meta"),
            FUSE_LISTXATTR => (self.op_listxattr(&hdr, body, out_buf), "LISTXATTR", "meta"),
            FUSE_REMOVEXATTR => (self.op_removexattr(&hdr, body), "REMOVEXATTR", "meta"),
            FUSE_ACCESS => (self.op_access(&hdr, body), "ACCESS", "meta"),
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
            FUSE_INTERRUPT => return None,
            FUSE_DESTROY => (Ok(()), "DESTROY", "meta"),
            _ => (Err(libc::ENOSYS), "UNKNOWN", "meta"),
        };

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

        // NOTE: On fast local/RDMA all-flash backing FS (GPFS/NVMe), Linux FUSE_WRITEBACK_CACHE
        // imposes BDI_CAP_STRICTLIMIT (max_ratio=1) + balance_dirty_pages EWMA throttling that can
        // throttle buffered writes down by 10x-50x after any fsync workload.
        // Without FUSE_WRITEBACK_CACHE, FUSE_BIG_WRITES + FUSE_MAX_PAGES (1 MiB) forwards writes
        // directly into GPFS's high-speed kernel pagepool while FOPEN_KEEP_CACHE keeps reads cached.
        let want_writeback = std::env::var("ARCIO_WRITEBACK_CACHE")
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
            | FUSE_MAX_PAGES
            | FUSE_CACHE_SYMLINKS
            | FUSE_INIT_EXT;
        if want_writeback {
            desired_flags |= FUSE_WRITEBACK_CACHE;
        }

        let granted_flags = init_in.flags & desired_flags;
        self.writeback_enabled
            .store((granted_flags & FUSE_WRITEBACK_CACHE) != 0, Ordering::Relaxed);

        let mut granted_flags2 = 0u32;
        if (granted_flags & FUSE_INIT_EXT) != 0 {
            if (flags2_in & FUSE_PASSTHROUGH_FLAG2) != 0 {
                // Probe backing_open capability on /mnt/flash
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
            max_readahead: init_in.max_readahead.min(16 * 1024 * 1024),
            flags: granted_flags,
            max_background: 256,
            congestion_threshold: 192,
            max_write: 1024 * 1024, // 1 MiB max write payload
            time_gran: 1,
            max_pages: 256, // 256 * 4KB = 1 MiB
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

        // Virtual root entries: `/.arc_stats` & `/.trash`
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
            if name == b".trash" {
                let trash = self.inodes.get(ARC_TRASH_NODEID).ok_or(libc::ENOENT)?;
                let st = sys::fstat_empty_path(trash.fd())?;
                trash.update_mode_gid(st.st_mode as u32, st.st_gid);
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

        // Hide internal staging temp files
        if name.starts_with(b".arc_tmp.") {
            return Err(libc::ENOENT);
        }

        let cname = Self::validate_component(name)?;
        let parent = self.inodes.get(hdr.nodeid).ok_or(libc::ENOENT)?;

        // Fast-path 1-syscall fstatat(AT_SYMLINK_NOFOLLOW): avoids openat2+fstat+close for re-lookups & ENOENT!
        let st = match sys::fstatat_nofollow(parent.fd(), &cname) {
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

        let is_zero_reg = (st.st_mode & libc::S_IFMT) == libc::S_IFREG && st.st_size == 0;
        let pinned = parent.pinned();

        // Fast-path hit for already-tracked non-cold inode: 0 openat2, 0 close!
        if !is_zero_reg {
            if let Some(ent) = self.inodes.lookup_existing_by_dev_ino(
                st.st_dev as u64,
                st.st_ino as u64,
                st.st_mode as u32,
                st.st_gid,
                None,
            ) {
                let (et, at) = self.ttl_secs(ent.pinned() || pinned);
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
                return Ok(());
            }
        }

        // First-time lookup (or possible 0-byte cold stub): open O_PATH fd and inspect tier xattr if needed
        let child_fd = match Self::open_child_opath(parent.fd(), &cname) {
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
        let tier = if is_zero_reg {
            self.detect_tier(child_fd, &st)
        } else {
            None
        };
        let ent = self.inodes.get_or_insert(
            st.st_dev as u64,
            st.st_ino as u64,
            child_fd,
            parent.is_trash_tree,
            pinned,
            tier.clone(),
            Some((hdr.nodeid, cname)),
        );
        ent.update_mode_gid(st.st_mode as u32, st.st_gid);
        let (et, at) = self.ttl_secs(pinned);
        let out = FuseEntryOut {
            nodeid: ent.nodeid,
            generation: 1,
            entry_valid: et,
            attr_valid: at,
            entry_valid_nsec: 0,
            attr_valid_nsec: 0,
            attr: self.stat_to_fuse_attr(ent.nodeid, &st, tier.as_ref()),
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

        let ga = read_struct::<FuseGetattrIn>(body);
        if let Some(g) = ga {
            if (g.getattr_flags & 1) != 0 {
                if let Some(fh) = self.inodes.files.get(&g.fh) {
                    if let FileHandleKind::Hot { fd, .. } = fh.kind {
                        let st = sys::fstat_empty_path(fd)?;
                        let (_, at) = self.ttl_secs(false);
                        let out = FuseAttrOut {
                            attr_valid: at,
                            attr_valid_nsec: 0,
                            dummy: 0,
                            attr: self.stat_to_fuse_attr(hdr.nodeid, &st, None),
                        };
                        out_buf.extend_from_slice(as_bytes(&out));
                        return Ok(());
                    }
                }
            }
        }

        let ent = self.inodes.get(hdr.nodeid).ok_or(libc::ENOENT)?;
        let st = sys::fstat_empty_path(ent.fd())?;
        ent.update_mode_gid(st.st_mode as u32, st.st_gid);
        let tier = self.detect_tier(ent.fd(), &st);
        ent.set_tier(tier.clone());
        let (_, at) = self.ttl_secs(ent.pinned());
        let out = FuseAttrOut {
            attr_valid: at,
            attr_valid_nsec: 0,
            dummy: 0,
            attr: self.stat_to_fuse_attr(ent.nodeid, &st, tier.as_ref()),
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
        let sa = read_struct::<FuseSetattrIn>(body).ok_or(libc::EINVAL)?;
        let ent = self.inodes.get(hdr.nodeid).ok_or(libc::ENOENT)?;
        let opath_fd = ent.fd();
        let pre_st = sys::fstat_empty_path(opath_fd)?;
        let is_symlink = (pre_st.st_mode & libc::S_IFMT) == libc::S_IFLNK;

        // 1. UID / GID (apply before chmod so explicit mode isn't cleared by chown)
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

        let fh_hot_fd = if (sa.valid & FATTR_FH) != 0 {
            self.inodes.files.get(&sa.fh).and_then(|f| match f.kind {
                FileHandleKind::Hot { fd, .. } => Some(fd),
                _ => None,
            })
        } else {
            None
        };

        // 2. MODE (or FATTR_KILL_SUIDGID / POSIX chown SUID/SGID strip)
        if (sa.valid & FATTR_MODE) != 0 {
            if is_symlink {
                return Err(libc::EOPNOTSUPP);
            }
            let ret = if let Some(fd) = fh_hot_fd {
                unsafe { libc::fchmod(fd, sa.mode as libc::mode_t) }
            } else {
                let mut pbuf = [0u8; 32];
                let ptr = sys::fmt_proc_fd(opath_fd, &mut pbuf);
                unsafe { libc::chmod(ptr, sa.mode as libc::mode_t) }
            };
            if ret != 0 {
                return Err(sys::last_errno());
            }
        } else if !is_symlink
            && ((sa.valid & FATTR_KILL_SUIDGID) != 0
                || ((sa.valid & (FATTR_UID | FATTR_GID)) != 0
                    && (pre_st.st_mode & libc::S_IFMT) == libc::S_IFREG
                    && (pre_st.st_mode & 0o111) != 0))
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

        // 3. SIZE (truncate)
        if (sa.valid & FATTR_SIZE) != 0 {
            // Match ext4/POSIX max file size limit (16 TiB) -> return EFBIG before quota check
            if sa.size > (16u64 << 40) {
                return Err(libc::EFBIG);
            }
            let tier = self.detect_tier(opath_fd, &pre_st);
            let old_size = tier
                .as_ref()
                .map(|t| t.logical_size() as i64)
                .unwrap_or(pre_st.st_size as i64);
            let new_size = sa.size as i64;
            if new_size > old_size {
                self.ensure_quota(new_size - old_size, 0)?;
            }
            if let Some(spec) = tier {
                if new_size == 0 {
                    // Instant zero-download cold truncate to 0
                    let cname = CString::new(XATTR_TIER).unwrap();
                    let _ = sys::removexattr_fd(opath_fd, &cname);
                    if let Some(bid) = spec.managed_blob_id() {
                        let _ = self.ledger.append_ref_delta(
                            &self.vol_id,
                            &self.node_name,
                            bid,
                            -(spec.ref_len() as i64),
                        );
                    }
                    ent.set_tier(None);
                    self.quota.add_s3(-old_size);
                    self.quota.add_logical(-old_size);
                } else {
                    self.hydrate_cold_inode(&ent, &spec)?;
                    let rfd = sys::open_proc_fd(ent.fd(), libc::O_RDWR)?;
                    let ret = unsafe { libc::ftruncate(rfd, new_size as libc::off_t) };
                    unsafe { libc::close(rfd) };
                    if ret != 0 {
                        return Err(sys::last_errno());
                    }
                    let delta = new_size - old_size;
                    self.quota.add_logical(delta);
                    self.quota.add_flash(delta);
                }
            } else {
                let fd_opt = if (sa.valid & FATTR_FH) != 0 {
                    self.inodes.files.get(&sa.fh).and_then(|f| match f.kind {
                        FileHandleKind::Hot { fd, .. } => Some(fd),
                        _ => None,
                    })
                } else {
                    None
                };
                if let Some(fd) = fd_opt {
                    if unsafe { libc::ftruncate(fd, new_size as libc::off_t) } != 0 {
                        return Err(sys::last_errno());
                    }
                } else {
                    let rfd = sys::open_proc_fd(opath_fd, libc::O_RDWR)?;
                    let ret = unsafe { libc::ftruncate(rfd, new_size as libc::off_t) };
                    unsafe { libc::close(rfd) };
                    if ret != 0 {
                        return Err(sys::last_errno());
                    }
                }
                let delta = new_size - old_size;
                self.quota.add_logical(delta);
                self.quota.add_flash(delta);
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
                        let ret = unsafe {
                            libc::utimensat(
                                p_ent.fd(),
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
            } else if let Some(fd) = fh_hot_fd {
                if unsafe { libc::futimens(fd, times.as_ptr()) } != 0 {
                    return Err(sys::last_errno());
                }
            } else {
                let mut pbuf = [0u8; 32];
                let ptr = sys::fmt_proc_fd(ent.fd(), &mut pbuf);
                let ret = unsafe { libc::utimensat(libc::AT_FDCWD, ptr, times.as_ptr(), 0) };
                if ret != 0 {
                    return Err(sys::last_errno());
                }
            }
        }

        let st = sys::fstat_empty_path(ent.fd())?;
        ent.update_mode_gid(st.st_mode as u32, st.st_gid);
        let tier = self.detect_tier(ent.fd(), &st);
        let (_, at) = self.ttl_secs(ent.pinned());
        let out = FuseAttrOut {
            attr_valid: at,
            attr_valid_nsec: 0,
            dummy: 0,
            attr: self.stat_to_fuse_attr(ent.nodeid, &st, tier.as_ref()),
        };
        out_buf.extend_from_slice(as_bytes(&out));
        Ok(())
    }

    fn op_readlink(&self, hdr: &FuseInHeader, out_buf: &mut AlignedOutBuf) -> Result<(), i32> {
        self.throttle_meta(1);
        let ent = self.inodes.get(hdr.nodeid).ok_or(libc::ENOENT)?;
        let mut buf = [0u8; 4096];
        let empty = b"\0";
        let n = unsafe {
            libc::readlinkat(
                ent.fd(),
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
        self.ensure_quota(0, 1)?;
        let (name_b, target_b) = split_two_cstrs(body).ok_or(libc::EINVAL)?;
        let cname = Self::validate_component(name_b)?;
        let ctarget = CString::new(target_b).map_err(|_| libc::EINVAL)?;
        let parent = self.inodes.get(hdr.nodeid).ok_or(libc::ENOENT)?;

        if unsafe { libc::symlinkat(ctarget.as_ptr(), parent.fd(), cname.as_ptr()) } != 0 {
            return Err(sys::last_errno());
        }
        let (gid, _) = self.parent_inherit_gid(&parent, hdr.gid)?;
        if hdr.uid != 0 || gid != 0 {
            let _ = unsafe {
                libc::fchownat(
                    parent.fd(),
                    cname.as_ptr(),
                    hdr.uid,
                    gid,
                    libc::AT_SYMLINK_NOFOLLOW,
                )
            };
        }
        self.quota.add_inodes(1);

        let child_fd = Self::open_child_opath(parent.fd(), &cname)?;
        let st = sys::fstat_empty_path(child_fd)?;
        let pinned = parent.pinned();
        let ent = self.inodes.get_or_insert(
            st.st_dev as u64,
            st.st_ino as u64,
            child_fd,
            parent.is_trash_tree,
            pinned,
            None,
            Some((hdr.nodeid, cname)),
        );
        ent.update_mode_gid(st.st_mode as u32, st.st_gid);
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
        self.ensure_quota(0, 1)?;
        let m = read_struct::<FuseMknodIn>(body).ok_or(libc::EINVAL)?;
        let ftype = m.mode & (libc::S_IFMT as u32);
        // Security boundary: block char/block device creation inside container PVCs
        if ftype == (libc::S_IFCHR as u32) || ftype == (libc::S_IFBLK as u32) {
            return Err(libc::EPERM);
        }
        let name = cstr_bytes(&body[std::mem::size_of::<FuseMknodIn>()..]);
        let cname = Self::validate_component(name)?;
        let parent = self.inodes.get(hdr.nodeid).ok_or(libc::ENOENT)?;
        let (gid, _) = self.parent_inherit_gid(&parent, hdr.gid)?;

        if unsafe { libc::mknodat(parent.fd(), cname.as_ptr(), m.mode as libc::mode_t, m.rdev as libc::dev_t) } != 0 {
            return Err(sys::last_errno());
        }
        if hdr.uid != 0 || gid != 0 {
            let _ = unsafe {
                libc::fchownat(
                    parent.fd(),
                    cname.as_ptr(),
                    hdr.uid,
                    gid,
                    libc::AT_SYMLINK_NOFOLLOW,
                )
            };
        }
        if (m.mode & 0o7000) != 0 {
            let _ = unsafe { libc::fchmodat(parent.fd(), cname.as_ptr(), (m.mode & 0o7777) as libc::mode_t, 0) };
        }
        self.quota.add_inodes(1);

        let child_fd = Self::open_child_opath(parent.fd(), &cname)?;
        let st = sys::fstat_empty_path(child_fd)?;
        let pinned = parent.pinned();
        let ent = self.inodes.get_or_insert(
            st.st_dev as u64,
            st.st_ino as u64,
            child_fd,
            parent.is_trash_tree,
            pinned,
            None,
            Some((hdr.nodeid, cname)),
        );
        ent.update_mode_gid(st.st_mode as u32, st.st_gid);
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
        self.ensure_quota(0, 1)?;
        let mk = read_struct::<FuseMkdirIn>(body).ok_or(libc::EINVAL)?;
        let name = cstr_bytes(&body[std::mem::size_of::<FuseMkdirIn>()..]);
        let cname = Self::validate_component(name)?;
        let parent = self.inodes.get(hdr.nodeid).ok_or(libc::ENOENT)?;
        let (gid, inherit_sgid) = self.parent_inherit_gid(&parent, hdr.gid)?;
        let mut mode = mk.mode & 0o7777;
        if inherit_sgid {
            mode |= libc::S_ISGID as u32;
        }

        if unsafe { libc::mkdirat(parent.fd(), cname.as_ptr(), mode as libc::mode_t) } != 0 {
            return Err(sys::last_errno());
        }
        if hdr.uid != 0 || gid != 0 {
            let _ = unsafe {
                libc::fchownat(
                    parent.fd(),
                    cname.as_ptr(),
                    hdr.uid,
                    gid,
                    libc::AT_SYMLINK_NOFOLLOW,
                )
            };
        }
        if (mode & 0o7000) != 0 {
            let _ = unsafe { libc::fchmodat(parent.fd(), cname.as_ptr(), mode as libc::mode_t, 0) };
        }
        self.quota.add_inodes(1);

        let child_fd = Self::open_child_opath(parent.fd(), &cname)?;
        let st = sys::fstat_empty_path(child_fd)?;
        let pinned = parent.pinned();
        let ent = self.inodes.get_or_insert(
            st.st_dev as u64,
            st.st_ino as u64,
            child_fd,
            parent.is_trash_tree,
            pinned,
            None,
            Some((hdr.nodeid, cname)),
        );
        ent.update_mode_gid(st.st_mode as u32, st.st_gid);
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
        let cname = Self::validate_component(name)?;
        let parent = self.inodes.get(hdr.nodeid).ok_or(libc::ENOENT)?;

        // Inspect target via 1-syscall fstatat (avoids openat2+fstat+close for non-cold hot files!)
        let st = sys::fstatat_nofollow(parent.fd(), &cname)?;
        if (st.st_mode & libc::S_IFMT) == libc::S_IFDIR {
            return Err(libc::EISDIR);
        }
        let tier = if (st.st_mode & libc::S_IFMT) == libc::S_IFREG && st.st_size == 0 {
            if let Ok(child_fd) = Self::open_child_opath(parent.fd(), &cname) {
                let t = self.detect_tier(child_fd, &st);
                unsafe { libc::close(child_fd) };
                t
            } else {
                None
            }
        } else {
            None
        };

        let logical_sz = tier
            .as_ref()
            .map(|t| t.logical_size() as i64)
            .unwrap_or(st.st_size as i64);
        let trash_days = self.hot_policy.trash_days.load(Ordering::Relaxed);
        let trash_min_age_secs = self.hot_policy.trash_min_age_secs.load(Ordering::Relaxed);
        let count_trash_in_quota = self.hot_policy.count_trash_in_quota.load(Ordering::Relaxed);

        // Decide: move to `/.trash` vs immediate physical unlink
        let should_trash = if !parent.is_trash_tree
            && trash_days > 0
            && st.st_nlink == 1
            && (st.st_mode & libc::S_IFMT) == libc::S_IFREG
        {
            let now = now_secs();
            let file_age = now.saturating_sub(st.st_mtime as u64);
            file_age >= trash_min_age_secs
                && !name.ends_with(b".tmp")
                && !name.ends_with(b".lock")
                && !name.starts_with(b".arc_tmp.")
        } else {
            false
        };

        if should_trash {
            let name_str = String::from_utf8_lossy(name);
            let bucket = Utc::now().format("%Y-%m-%d-%H").to_string();
            let dst_dir = self.trash_root.join(&bucket);
            if std::fs::create_dir_all(&dst_dir).is_ok() {
                let short_id = &Uuid::new_v4().simple().to_string()[..8];
                let dst_name = format!("{}.{}", name_str, short_id);
                if let (Ok(c_dst_dir), Ok(c_dst_name)) = (
                    CString::new(dst_dir.to_string_lossy().as_bytes()),
                    CString::new(dst_name.as_bytes()),
                ) {
                    let dfd = unsafe {
                        libc::open(
                            c_dst_dir.as_ptr(),
                            sys::O_PATH_FLAG | libc::O_DIRECTORY | libc::O_CLOEXEC,
                        )
                    };
                    if dfd >= 0 {
                        let r = sys::renameat2(parent.fd(), &cname, dfd, &c_dst_name, 0);
                        unsafe { libc::close(dfd) };
                        if r.is_ok() {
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

        // Physical unlink
        if unsafe { libc::unlinkat(parent.fd(), cname.as_ptr(), 0) } != 0 {
            return Err(sys::last_errno());
        }
        // Only deduct storage/blob refcount when final hardlink is removed
        if st.st_nlink <= 1 {
            self.quota.add_inodes(-1);
            if parent.is_trash_tree {
                self.quota.add_trash(-logical_sz);
                if count_trash_in_quota {
                    self.quota.add_logical(-logical_sz);
                }
            } else {
                self.quota.add_logical(-logical_sz);
            }
            if let Some(spec) = tier {
                self.quota.add_s3(-logical_sz);
                if let Some(bid) = spec.managed_blob_id() {
                    let _ = self.ledger.append_ref_delta(
                        &self.vol_id,
                        &self.node_name,
                        bid,
                        -(spec.ref_len() as i64),
                    );
                }
            } else {
                self.quota.add_flash(-logical_sz);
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
        let cname = Self::validate_component(name)?;
        let parent = self.inodes.get(hdr.nodeid).ok_or(libc::ENOENT)?;
        if unsafe { libc::unlinkat(parent.fd(), cname.as_ptr(), libc::AT_REMOVEDIR) } != 0 {
            return Err(sys::last_errno());
        }
        self.quota.add_inodes(-1);
        Ok(())
    }

    fn op_rename(&self, hdr: &FuseInHeader, body: &[u8], is_v2: bool) -> Result<(), i32> {
        self.throttle_meta(2);
        let (newdir_id, flags, names_slice) = if is_v2 {
            let r = read_struct::<FuseRename2In>(body).ok_or(libc::EINVAL)?;
            (r.newdir, r.flags, &body[std::mem::size_of::<FuseRename2In>()..])
        } else {
            let r = read_struct::<FuseRenameIn>(body).ok_or(libc::EINVAL)?;
            (r.newdir, 0u32, &body[std::mem::size_of::<FuseRenameIn>()..])
        };

        let (old_b, new_b) = split_two_cstrs(names_slice).ok_or(libc::EINVAL)?;
        if (hdr.nodeid == FUSE_ROOT_ID && (old_b == b".trash" || old_b == b".arc_stats"))
            || (newdir_id == FUSE_ROOT_ID && (new_b == b".trash" || new_b == b".arc_stats"))
        {
            return Err(libc::EPERM);
        }
        let c_old = Self::validate_component(old_b)?;
        let c_new = Self::validate_component(new_b)?;
        let old_parent = self.inodes.get(hdr.nodeid).ok_or(libc::ENOENT)?;
        let new_parent = self.inodes.get(newdir_id).ok_or(libc::ENOENT)?;

        // Check if overwriting an existing regular file via 1-syscall fstatat
        let overwritten = if flags == 0 {
            sys::fstatat_nofollow(new_parent.fd(), &c_new)
                .ok()
                .map(|s| {
                    let tier = if (s.st_mode & libc::S_IFMT) == libc::S_IFREG && s.st_size == 0 {
                        Self::open_child_opath(new_parent.fd(), &c_new)
                            .ok()
                            .and_then(|fd| {
                                let t = self.detect_tier(fd, &s);
                                unsafe { libc::close(fd) };
                                t
                            })
                    } else {
                        None
                    };
                    (s, tier)
                })
        } else {
            None
        };

        // Check if moving a file out of `.trash` back into `data/` (restore!)
        let moving_src = if old_parent.is_trash_tree != new_parent.is_trash_tree {
            sys::fstatat_nofollow(old_parent.fd(), &c_old)
                .ok()
                .map(|s| {
                    let tier = if (s.st_mode & libc::S_IFMT) == libc::S_IFREG && s.st_size == 0 {
                        Self::open_child_opath(old_parent.fd(), &c_old)
                            .ok()
                            .and_then(|fd| {
                                let t = self.detect_tier(fd, &s);
                                unsafe { libc::close(fd) };
                                t
                            })
                    } else {
                        None
                    };
                    (s, tier)
                })
        } else {
            None
        };

        sys::renameat2(old_parent.fd(), &c_old, new_parent.fd(), &c_new, flags)?;

        // Update cached parent_name on the moved inode if tracked (1-syscall fstatat)
        if let Ok(st) = sys::fstatat_nofollow(new_parent.fd(), &c_new) {
            if let Some(nid) = self
                .inodes
                .by_dev_ino
                .get(&(st.st_dev as u64, st.st_ino as u64))
                .map(|v| *v)
            {
                if let Some(ent) = self.inodes.get(nid) {
                    *ent.parent_name.write() = Some((newdir_id, c_new.clone()));
                }
            }
        }

        // Reconcile overwritten file quota/blob refcount
        if let Some((ost, otier)) = overwritten {
            if (ost.st_mode & libc::S_IFMT) != libc::S_IFDIR && ost.st_nlink <= 1 {
                let sz = otier
                    .as_ref()
                    .map(|t| t.logical_size() as i64)
                    .unwrap_or(ost.st_size as i64);
                self.quota.add_inodes(-1);
                self.quota.add_logical(-sz);
                if let Some(spec) = otier {
                    self.quota.add_s3(-sz);
                    if let Some(bid) = spec.managed_blob_id() {
                        let _ = self.ledger.append_ref_delta(
                            &self.vol_id,
                            &self.node_name,
                            bid,
                            -(spec.ref_len() as i64),
                        );
                    }
                } else {
                    self.quota.add_flash(-sz);
                }
            }
        }

        // Reconcile trash restore delta
        if let Some((mst, mtier)) = moving_src {
            let sz = mtier
                .as_ref()
                .map(|t| t.logical_size() as i64)
                .unwrap_or(mst.st_size as i64);
            if old_parent.is_trash_tree && !new_parent.is_trash_tree {
                self.quota.add_trash(-sz);
                if !self.policy.read().count_trash_in_quota {
                    self.quota.add_logical(sz);
                }
            } else if !old_parent.is_trash_tree && new_parent.is_trash_tree {
                self.quota.add_trash(sz);
                if !self.policy.read().count_trash_in_quota {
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
        let cname = Self::validate_component(name)?;
        let old_ent = self.inodes.get(l.oldnodeid).ok_or(libc::ENOENT)?;
        let new_parent = self.inodes.get(hdr.nodeid).ok_or(libc::ENOENT)?;

        let mut pbuf = [0u8; 32];
        let ptr = sys::fmt_proc_fd(old_ent.fd(), &mut pbuf);
        let ret = unsafe {
            libc::linkat(
                libc::AT_FDCWD,
                ptr,
                new_parent.fd(),
                cname.as_ptr(),
                libc::AT_SYMLINK_FOLLOW,
            )
        };
        if ret != 0 {
            // Fallback via AT_EMPTY_PATH
            let empty = b"\0";
            if unsafe {
                libc::linkat(
                    old_ent.fd(),
                    empty.as_ptr() as *const libc::c_char,
                    new_parent.fd(),
                    cname.as_ptr(),
                    sys::AT_EMPTY_PATH_FLAG,
                )
            } != 0
            {
                return Err(sys::last_errno());
            }
        }

        let st = sys::fstat_empty_path(old_ent.fd())?;
        let tier = self.detect_tier(old_ent.fd(), &st);
        old_ent.lookup_cnt.fetch_add(1, Ordering::Relaxed);
        let (et, at) = self.ttl_secs(old_ent.pinned());
        let out = FuseEntryOut {
            nodeid: old_ent.nodeid,
            generation: 1,
            entry_valid: et,
            attr_valid: at,
            entry_valid_nsec: 0,
            attr_valid_nsec: 0,
            attr: self.stat_to_fuse_attr(old_ent.nodeid, &st, tier.as_ref()),
        };
        out_buf.extend_from_slice(as_bytes(&out));
        Ok(())
    }

    fn open_hot_backing_fd(&self, opath_fd: RawFd, req_flags: u32) -> Result<RawFd, i32> {
        // Strip O_APPEND always: Linux pwrite(fd, buf, len, off) ignores `off` when O_APPEND is set,
        // while FUSE kernel always computes and passes the exact write offset in FuseWriteIn.offset.
        let flags = (req_flags as i32)
            & !(libc::O_CREAT | libc::O_EXCL | libc::O_NOCTTY | libc::O_TRUNC | libc::O_APPEND);
        // Under FUSE_WRITEBACK_CACHE, kernel may read pages for partial writes on O_WRONLY handles.
        if self.writeback_enabled.load(Ordering::Relaxed) && (flags & libc::O_ACCMODE) == libc::O_WRONLY {
            if let Ok(fd) = sys::open_proc_fd(opath_fd, (flags & !libc::O_ACCMODE) | libc::O_RDWR) {
                return Ok(fd);
            }
        }
        sys::open_proc_fd(opath_fd, flags)
    }

    fn maybe_activate_passthrough(
        &self,
        backing_fd: RawFd,
        is_write: bool,
        req_flags: u32,
    ) -> (u32, i32, bool) {
        let mut open_flags = if is_write {
            if sys::O_DIRECT_FLAG != 0 && (req_flags as i32 & sys::O_DIRECT_FLAG) != 0 {
                FOPEN_KEEP_CACHE | FOPEN_PARALLEL_DIRECT_WRITES
            } else {
                FOPEN_KEEP_CACHE
            }
        } else {
            FOPEN_KEEP_CACHE | FOPEN_NOFLUSH
        };
        if !self.passthrough_enabled.load(Ordering::Relaxed) {
            return (open_flags, 0, false);
        }
        let unthrottled = if is_write {
            self.hot_policy.write_bw.load(Ordering::Relaxed) == 0
                && self.hot_policy.data_iops.load(Ordering::Relaxed) == 0
        } else {
            self.hot_policy.read_bw.load(Ordering::Relaxed) == 0
                && self.hot_policy.data_iops.load(Ordering::Relaxed) == 0
        };
        let quota_headroom = !is_write
            || !self.quota.is_in_tightening_zone(
                self.hot_policy.logical_quota.load(Ordering::Relaxed),
                self.hot_policy.passthrough_margin.load(Ordering::Relaxed),
            );
        if unthrottled && quota_headroom {
            let mfd = self.master_fuse_fd.load(Ordering::Relaxed) as RawFd;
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

    fn op_open(
        &self,
        hdr: &FuseInHeader,
        body: &[u8],
        out_buf: &mut AlignedOutBuf,
    ) -> Result<(), i32> {
        self.throttle_meta(1);
        let open_in = read_struct::<FuseOpenIn>(body).ok_or(libc::EINVAL)?;

        // Virtual `/.arc_stats`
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
                    flags: open_in.flags,
                    kind: FileHandleKind::VirtualStats { snapshot: snap },
                    last_known_size: AtomicI64::new(0),
                    is_writable_passthrough: false,
                    backing_id: None,
                    lock_owner: AtomicU64::new(0),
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
        let st = sys::fstat_empty_path(ent.fd())?;
        self.bloom.mark_accessed(ent.ino);

        let acc = (open_in.flags as i32) & libc::O_ACCMODE;
        let is_trunc = (open_in.flags as i32 & libc::O_TRUNC) != 0;
        let is_write = acc == libc::O_WRONLY || acc == libc::O_RDWR || is_trunc;

        let tier = self.detect_tier(ent.fd(), &st);
        ent.set_tier(tier.clone());

        let mut hydrated_now = false;
        if let Some(spec) = tier {
            if !is_write {
                // Path 3A: Cold read-only handle (zero flash write amplification)
                let parent_ino = ent
                    .parent_name
                    .read()
                    .as_ref()
                    .and_then(|(pid, _)| self.inodes.get(*pid).map(|p| p.ino))
                    .unwrap_or(1);
                let fh = self.inodes.alloc_fh();
                self.inodes.files.insert(
                    fh,
                    Arc::new(FileHandle {
                        fh,
                        nodeid: ent.nodeid,
                        flags: open_in.flags,
                        kind: FileHandleKind::ColdRead {
                            spec,
                            parent_ino,
                            backing_opath_fd: ent.fd(),
                        },
                        last_known_size: AtomicI64::new(0),
                        is_writable_passthrough: false,
                        backing_id: None,
                        lock_owner: AtomicU64::new(0),
                    }),
                );
                let out = FuseOpenOut {
                    fh,
                    open_flags: FOPEN_KEEP_CACHE | FOPEN_NOFLUSH,
                    backing_id: 0,
                };
                out_buf.extend_from_slice(as_bytes(&out));
                return Ok(());
            } else if is_trunc {
                // Path 3B fast branch: O_TRUNC removes tier stub directly with 0 S3 download
                let old_sz = spec.logical_size() as i64;
                let cname = CString::new(XATTR_TIER).unwrap();
                let _ = sys::removexattr_fd(ent.fd(), &cname);
                if let Some(bid) = spec.managed_blob_id() {
                    let _ = self.ledger.append_ref_delta(
                        &self.vol_id,
                        &self.node_name,
                        bid,
                        -(spec.ref_len() as i64),
                    );
                }
                ent.set_tier(None);
                self.quota.add_s3(-old_sz);
                self.quota.add_logical(-old_sz);
            } else {
                // Path 3B: Crash-atomic temp-file + rename CoW hydration
                self.hydrate_cold_inode(&ent, &spec)?;
                hydrated_now = true;
            }
        }

        // Open hot backing file (Path 1 or Path 2)
        let backing_fd = self.open_hot_backing_fd(ent.fd(), open_in.flags)?;
        let mut cur_sz = if hydrated_now {
            sys::fstat_empty_path(backing_fd)
                .map(|s| s.st_size as i64)
                .unwrap_or(0)
        } else {
            st.st_size as i64
        };
        if is_trunc && st.st_size > 0 {
            if unsafe { libc::ftruncate(backing_fd, 0) } == 0 {
                self.quota.add_logical(-(st.st_size as i64));
                self.quota.add_flash(-(st.st_size as i64));
                cur_sz = 0;
            }
        }
        // Only acquire GPFS F_OFD_SETLK(F_RDLCK) on files old enough to be eligible for tiering
        let cool_half = self.hot_policy.cool_after_secs.load(Ordering::Relaxed) / 2;
        let age = now_secs().saturating_sub(st.st_mtime as u64);
        let holds_ofd_rdlock = if st.st_size > 0 && cool_half > 0 && age >= cool_half {
            sys::try_ofd_lock(backing_fd, libc::F_RDLCK as i16).is_ok()
        } else {
            false
        };
        let (open_flags, backing_id, is_wpt) =
            self.maybe_activate_passthrough(backing_fd, is_write, open_in.flags);

        let fh = self.inodes.alloc_fh();
        self.inodes.files.insert(
            fh,
            Arc::new(FileHandle {
                fh,
                nodeid: ent.nodeid,
                flags: open_in.flags,
                kind: FileHandleKind::Hot {
                    fd: backing_fd,
                    holds_ofd_rdlock,
                },
                last_known_size: AtomicI64::new(cur_sz),
                is_writable_passthrough: is_wpt,
                backing_id: if backing_id > 0 {
                    Some(backing_id)
                } else {
                    None
                },
                lock_owner: AtomicU64::new(0),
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
        self.ensure_quota(0, 1)?;
        let cr = read_struct::<FuseCreateIn>(body).ok_or(libc::EINVAL)?;
        let name = cstr_bytes(&body[std::mem::size_of::<FuseCreateIn>()..]);
        let cname = Self::validate_component(name)?;
        let parent = self.inodes.get(hdr.nodeid).ok_or(libc::ENOENT)?;
        let (gid, _) = self.parent_inherit_gid(&parent, hdr.gid)?;

        // Always strip O_APPEND on backing fd (pwrite ignores offset if O_APPEND is set)
        let mut flags = ((cr.flags as i32) & !libc::O_APPEND) | libc::O_CREAT | libc::O_CLOEXEC;
        if self.writeback_enabled.load(Ordering::Relaxed)
            && (flags & libc::O_ACCMODE) == libc::O_WRONLY
        {
            flags = (flags & !libc::O_ACCMODE) | libc::O_RDWR;
        }
        let mode = cr.mode & 0o7777;
        let caller_excl = (cr.flags as i32 & libc::O_EXCL) != 0;
        let mut created_fresh = true;
        let fd = {
            let f1 = unsafe {
                libc::openat(
                    parent.fd(),
                    cname.as_ptr(),
                    flags | libc::O_EXCL,
                    mode as libc::c_uint,
                )
            };
            if f1 >= 0 {
                f1
            } else {
                let err = sys::last_errno();
                if err == libc::EEXIST && !caller_excl {
                    created_fresh = false;
                    let f2 = unsafe {
                        libc::openat(
                            parent.fd(),
                            cname.as_ptr(),
                            flags & !(libc::O_CREAT | libc::O_EXCL),
                            0,
                        )
                    };
                    if f2 < 0 {
                        return Err(sys::last_errno());
                    }
                    f2
                } else {
                    return Err(err);
                }
            }
        };

        let mut st = sys::fstat_empty_path(fd).map_err(|e| {
            unsafe { libc::close(fd) };
            e
        })?;

        if created_fresh {
            let mut mutated = false;
            if st.st_uid != hdr.uid || st.st_gid != gid {
                if unsafe { libc::fchown(fd, hdr.uid, gid) } == 0 {
                    st.st_uid = hdr.uid;
                    st.st_gid = gid;
                    mutated = true;
                }
            }
            if (mode & 0o7000) != 0 {
                if unsafe { libc::fchmod(fd, mode as libc::mode_t) } == 0 {
                    mutated = true;
                }
            }
            if mutated {
                if let Ok(st2) = sys::fstat_empty_path(fd) {
                    st = st2;
                }
            }
            self.quota.add_inodes(1);
        }

        // Duplicate existing dentry as O_PATH via /proc/self/fd/<fd> (0 GPFS directory lookup RPCs!)
        let child_opath = sys::open_proc_fd(fd, sys::O_PATH_FLAG)
            .or_else(|_| Self::open_child_opath(parent.fd(), &cname))
            .map_err(|e| {
                unsafe { libc::close(fd) };
                e
            })?;

        let pinned = parent.pinned();
        let ent = self.inodes.get_or_insert(
            st.st_dev as u64,
            st.st_ino as u64,
            child_opath,
            parent.is_trash_tree,
            pinned,
            None,
            Some((hdr.nodeid, cname)),
        );
        ent.update_mode_gid(st.st_mode as u32, st.st_gid);
        self.bloom.mark_accessed(ent.ino);

        let holds_ofd_rdlock = false;
        let (open_flags, backing_id, is_wpt) = self.maybe_activate_passthrough(fd, true, cr.flags);
        let fh = self.inodes.alloc_fh();
        self.inodes.files.insert(
            fh,
            Arc::new(FileHandle {
                fh,
                nodeid: ent.nodeid,
                flags: cr.flags,
                kind: FileHandleKind::Hot {
                    fd,
                    holds_ofd_rdlock,
                },
                last_known_size: AtomicI64::new(st.st_size as i64),
                is_writable_passthrough: is_wpt,
                backing_id: if backing_id > 0 {
                    Some(backing_id)
                } else {
                    None
                },
                lock_owner: AtomicU64::new(0),
            }),
        );

        let (et, at) = self.ttl_secs(ent.pinned());
        let out = FuseCreateOut {
            entry: FuseEntryOut {
                nodeid: ent.nodeid,
                generation: 1,
                entry_valid: et,
                attr_valid: at,
                entry_valid_nsec: 0,
                attr_valid_nsec: 0,
                attr: self.stat_to_fuse_attr(ent.nodeid, &st, None),
            },
            open: FuseOpenOut {
                fh,
                open_flags,
                backing_id,
            },
        };
        out_buf.extend_from_slice(as_bytes(&out));
        Ok(())
    }

    fn op_read(
        &self,
        _hdr: &FuseInHeader,
        body: &[u8],
        out_buf: &mut AlignedOutBuf,
    ) -> (Result<(), i32>, &'static str) {
        let Some(r) = read_struct::<FuseReadIn>(body) else {
            return (Err(libc::EINVAL), "meta");
        };
        let Some(fh) = self.inodes.files.get(&r.fh).map(|v| v.clone()) else {
            return (Err(libc::EBADF), "meta");
        };

        match &fh.kind {
            FileHandleKind::VirtualStats { snapshot } => {
                let off = r.offset as usize;
                if off < snapshot.len() {
                    let end = (off + r.size as usize).min(snapshot.len());
                    out_buf.extend_from_slice(&snapshot[off..end]);
                }
                (Ok(()), "ram")
            }
            FileHandleKind::Hot { fd, .. } => {
                self.throttle_read(r.size as u64);
                // Zero-memset pread directly into 4KB page-aligned reply payload slot!
                let (ptr, cap) = out_buf.spare_mut_ptr(r.size as usize);
                let n = unsafe {
                    libc::pread(
                        *fd,
                        ptr as *mut libc::c_void,
                        cap,
                        r.offset as libc::off_t,
                    )
                };
                if n < 0 {
                    return (Err(sys::last_errno()), "flash");
                }
                out_buf.advance(n as usize);
                self.metrics
                    .read_flash_bytes
                    .fetch_add(n as u64, Ordering::Relaxed);
                (Ok(()), "flash")
            }
            FileHandleKind::ColdRead {
                spec, parent_ino, ..
            } => {
                self.throttle_read(r.size as u64);
                match self.read_cold_range(spec, *parent_ino, r.offset, r.size as u64) {
                    Ok((data, src)) => {
                        out_buf.extend_from_slice(&data);
                        let n = data.len() as u64;
                        let lbl = match src {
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
                        };
                        (Ok(()), lbl)
                    }
                    Err(e) => (Err(e), "s3"),
                }
            }
        }
    }

    fn read_cold_range(
        &self,
        spec: &TierSpec,
        parent_ino: u64,
        offset: u64,
        size: u64,
    ) -> Result<(bytes::Bytes, ColdReadSource), i32> {
        let total = spec.logical_size();
        if offset >= total || size == 0 {
            return Ok((bytes::Bytes::new(), ColdReadSource::RamPack));
        }
        let to_read = size.min(total - offset);
        let Some(ref s3) = self.s3 else {
            return Err(libc::EIO);
        };

        match spec {
            TierSpec::Pack {
                pack_id, off, len, ..
            } => {
                let s3_key = s3.volume_pack_key(&self.vol_id, pack_id);
                let abs_off = off + offset;
                let clamped = to_read.min(len.saturating_sub(offset));

                if let Some((data, src)) = self.cache.get_slice(&s3_key, abs_off, clamped) {
                    return Ok((data, src));
                }

                // Sequential detector: >= 3 cold small-file hits in same directory -> async prefetch entire 64MiB .tar
                if self.cache.seq_detector.record_hit(&self.vol_id, parent_ino) {
                    self.cache.maybe_spawn_pack_prefetch(
                        &self.rt,
                        s3.clone(),
                        self.vol_id.clone(),
                        s3_key.clone(),
                    );
                }

                let data = self
                    .rt
                    .block_on(s3.get_range(&self.vol_id, &s3_key, abs_off, clamped))
                    .map_err(|e| {
                        tracing::error!(vol_id = %self.vol_id, key = %s3_key, error = %e, "cold pack S3 range read failed");
                        libc::EIO
                    })?;
                Ok((data, ColdReadSource::S3))
            }
            TierSpec::Large { blob_id, .. } => {
                let s3_key = s3.volume_large_key(&self.vol_id, blob_id);
                let chunk_sz = 4 * 1024 * 1024u64;
                let chunk_idx = offset / chunk_sz;
                let chunk_key = format!("{}#c{}", s3_key, chunk_idx);
                let in_chunk_off = offset % chunk_sz;
                if in_chunk_off + to_read <= chunk_sz {
                    if let Some((data, src)) =
                        self.cache.get_slice(&chunk_key, in_chunk_off, to_read)
                    {
                        return Ok((data, src));
                    }
                }
                let data = self
                    .rt
                    .block_on(s3.get_range(&self.vol_id, &s3_key, offset, to_read))
                    .map_err(|e| {
                        tracing::error!(vol_id = %self.vol_id, key = %s3_key, error = %e, "cold large S3 range read failed");
                        libc::EIO
                    })?;
                Ok((data, ColdReadSource::S3))
            }
            TierSpec::External { bucket, key, .. } => {
                let cache_key = format!("ext://{}/{}", bucket, key);
                if let Some((data, src)) = self.cache.get_slice(&cache_key, offset, to_read) {
                    return Ok((data, src));
                }
                let data = self
                    .rt
                    .block_on(s3.get_range_external(&self.vol_id, bucket, key, offset, to_read))
                    .map_err(|e| {
                        tracing::error!(vol_id = %self.vol_id, bucket, key, error = %e, "external S3 read failed");
                        libc::EIO
                    })?;
                Ok((data, ColdReadSource::S3))
            }
        }
    }

    /// Crash-atomic CoW hydration: download full cold data to hidden `.arc_tmp.<uuid>` and atomic rename over stub
    fn hydrate_cold_inode(&self, ent: &Arc<InodeEntry>, spec: &TierSpec) -> Result<(), i32> {
        let total = spec.logical_size();
        let (data, _) = self.read_cold_range(spec, 1, 0, total)?;
        if let Some(expected) = spec.xxh3() {
            if expected != 0 && xxhash_rust::xxh3::xxh3_64(&data) != expected {
                tracing::error!(vol_id = %self.vol_id, nodeid = ent.nodeid, "cold hydration XXH3 checksum mismatch");
                return Err(libc::EIO);
            }
        }
        let st = sys::fstat_empty_path(ent.fd())?;
        let pn = ent.parent_name.read().clone();

        if let Some((pid, target_name)) = pn {
            if let Some(parent) = self.inodes.get(pid) {
                let tmp_name = CString::new(format!(".arc_tmp.{}", Uuid::new_v4().simple())).unwrap();
                let tfd = unsafe {
                    libc::openat(
                        parent.fd(),
                        tmp_name.as_ptr(),
                        libc::O_CREAT | libc::O_EXCL | libc::O_RDWR | libc::O_CLOEXEC,
                        (st.st_mode & 0o7777) as libc::c_uint,
                    )
                };
                if tfd >= 0 {
                    let mut written = 0usize;
                    while written < data.len() {
                        let n = unsafe {
                            libc::write(
                                tfd,
                                data[written..].as_ptr() as *const libc::c_void,
                                data.len() - written,
                            )
                        };
                        if n < 0 {
                            let e = sys::last_errno();
                            unsafe { libc::close(tfd) };
                            let _ = unsafe { libc::unlinkat(parent.fd(), tmp_name.as_ptr(), 0) };
                            return Err(e);
                        }
                        written += n as usize;
                    }
                    let _ = unsafe { libc::fchown(tfd, st.st_uid, st.st_gid) };
                    let _ = unsafe { libc::fchmod(tfd, st.st_mode & 0o7777) };
                    let _ = sys::fdatasync_fd(tfd);
                    unsafe { libc::close(tfd) };

                    // Atomic rename over the cold stub (100% crash-safe, never blocks concurrent readers)
                    if let Err(e) = sys::renameat2(parent.fd(), &tmp_name, parent.fd(), &target_name, 0)
                    {
                        let _ = unsafe { libc::unlinkat(parent.fd(), tmp_name.as_ptr(), 0) };
                        return Err(e);
                    }
                    if let Ok(new_opath) = Self::open_child_opath(parent.fd(), &target_name) {
                        ent.replace_fd(new_opath);
                    }
                    ent.set_tier(None);
                    if let Some(bid) = spec.managed_blob_id() {
                        let _ = self.ledger.append_ref_delta(
                            &self.vol_id,
                            &self.node_name,
                            bid,
                            -(spec.ref_len() as i64),
                        );
                    }
                    self.quota.add_s3(-(total as i64));
                    self.quota.add_flash(total as i64);
                    return Ok(());
                }
            }
        }

        // Fallback if parent_name unknown (e.g. unlinked open file): in-place hydrate
        let wfd = sys::open_proc_fd(ent.fd(), libc::O_RDWR)?;
        let mut written = 0usize;
        while written < data.len() {
            let n = unsafe {
                libc::pwrite(
                    wfd,
                    data[written..].as_ptr() as *const libc::c_void,
                    data.len() - written,
                    written as libc::off_t,
                )
            };
            if n < 0 {
                let e = sys::last_errno();
                unsafe { libc::close(wfd) };
                return Err(e);
            }
            written += n as usize;
        }
        let cname = CString::new(XATTR_TIER).unwrap();
        let _ = sys::removexattr_fd(ent.fd(), &cname);
        unsafe { libc::close(wfd) };
        ent.set_tier(None);
        if let Some(bid) = spec.managed_blob_id() {
            let _ = self.ledger.append_ref_delta(
                &self.vol_id,
                &self.node_name,
                bid,
                -(spec.ref_len() as i64),
            );
        }
        self.quota.add_s3(-(total as i64));
        self.quota.add_flash(total as i64);
        Ok(())
    }

    fn op_write(
        &self,
        _hdr: &FuseInHeader,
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
        let fd = match fh.kind {
            FileHandleKind::Hot { fd, .. } => fd,
            _ => return Err(libc::EBADF),
        };

        let end_pos = (w.offset as i64) + (write_len as i64);
        let prev_sz = fh.last_known_size.load(Ordering::Relaxed);
        let growth = (end_pos - prev_sz).max(0);
        if growth > 0 {
            self.ensure_quota_ex(growth, 0, true)?;
        }
        self.throttle_write(write_len as u64);

        // POSIX FUSE_WRITE_KILL_SUIDGID
        if (w.write_flags & FUSE_WRITE_KILL_SUIDGID) != 0 {
            if let Ok(st) = sys::fstat_empty_path(fd) {
                let mut m = st.st_mode;
                m &= !libc::S_ISUID;
                if (m & libc::S_IXGRP) != 0 {
                    m &= !libc::S_ISGID;
                }
                if m != st.st_mode {
                    let _ = unsafe { libc::fchmod(fd, m) };
                }
            }
        }

        let n = unsafe {
            libc::pwrite(
                fd,
                data.as_ptr() as *const libc::c_void,
                data.len(),
                w.offset as libc::off_t,
            )
        };
        if n < 0 {
            return Err(sys::last_errno());
        }

        let new_end = (w.offset as i64) + (n as i64);
        let actual_growth = loop {
            let cur = fh.last_known_size.load(Ordering::Relaxed);
            if new_end <= cur {
                break 0;
            }
            if fh
                .last_known_size
                .compare_exchange(cur, new_end, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
            {
                break new_end - cur;
            }
        };
        if actual_growth > 0 {
            self.quota.add_logical(actual_growth);
            self.quota.add_flash(actual_growth);
        }
        self.metrics
            .write_bytes
            .fetch_add(n as u64, Ordering::Relaxed);

        let out = FuseWriteOut {
            size: n as u32,
            padding: 0,
        };
        out_buf.extend_from_slice(as_bytes(&out));
        Ok(())
    }

    fn op_statfs(&self, out_buf: &mut AlignedOutBuf) -> Result<(), i32> {
        let logical_quota = self.hot_policy.logical_quota.load(Ordering::Relaxed);
        let inode_quota = self.hot_policy.inode_quota.load(Ordering::Relaxed);
        let bsize = 4096u64;
        let total_blocks = (logical_quota.max(0) as u64) / bsize;
        let used_bytes = self.quota.logical_used().max(0) as u64;
        let used_blocks = (used_bytes + bsize - 1) / bsize;
        let free_blocks = total_blocks.saturating_sub(used_blocks);

        let total_files = inode_quota.max(0) as u64;
        let used_files = self.quota.inodes_used().max(0) as u64;
        let free_files = total_files.saturating_sub(used_files);

        let st = FuseKstatfs {
            blocks: total_blocks,
            bfree: free_blocks,
            bavail: free_blocks,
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
        }
        Ok(())
    }

    fn op_release(&self, hdr: &FuseInHeader, body: &[u8]) -> Result<(), i32> {
        let rel = read_struct::<FuseReleaseIn>(body).ok_or(libc::EINVAL)?;
        self.inodes.locks.release_owner(hdr.nodeid, rel.lock_owner);
        if let Some((_, fh)) = self.inodes.files.remove(&rel.fh) {
            // Final exact fstat reconciliation for writable Passthrough handles
            if fh.is_writable_passthrough {
                if let FileHandleKind::Hot { fd, .. } = fh.kind {
                    if let Ok(st) = sys::fstat_empty_path(fd) {
                        let cur = st.st_size as i64;
                        let prev = fh.last_known_size.swap(cur, Ordering::Relaxed);
                        let delta = cur - prev;
                        if delta != 0 {
                            self.quota.add_logical(delta);
                            self.quota.add_flash(delta);
                        }
                    }
                }
            }
            if let Some(bid) = fh.backing_id {
                let mfd = self.master_fuse_fd.load(Ordering::Relaxed) as RawFd;
                if mfd > 0 {
                    sys::fuse_backing_close(mfd, bid);
                }
            }
        }
        Ok(())
    }

    fn op_fsync(&self, _hdr: &FuseInHeader, body: &[u8]) -> Result<(), i32> {
        let fs = read_struct::<FuseFsyncIn>(body).ok_or(libc::EINVAL)?;
        if let Some(fh) = self.inodes.files.get(&fs.fh) {
            if let FileHandleKind::Hot { fd, .. } = fh.kind {
                let ret = if (fs.fsync_flags & 1) != 0 {
                    sys::fdatasync_fd(fd)
                } else {
                    unsafe { libc::fsync(fd) }
                };
                if ret != 0 {
                    return Err(sys::last_errno());
                }
            }
        }
        Ok(())
    }

    fn op_opendir(&self, hdr: &FuseInHeader, out_buf: &mut AlignedOutBuf) -> Result<(), i32> {
        self.throttle_meta(1);
        let ent = self.inodes.get(hdr.nodeid).ok_or(libc::ENOENT)?;
        let stream = DirStream::open_from_opath(ent.fd())?;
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
                    break;
                }
                let entry_out = if name == b"." || name == b".." {
                    FuseEntryOut {
                        nodeid: 0,
                        ..Default::default()
                    }
                } else if let Ok(cname) = CString::new(name.as_slice()) {
                    if let Ok(cfd) = Self::open_child_opath(parent.fd(), &cname) {
                        if let Ok(st) = sys::fstat_empty_path(cfd) {
                            let tier = self.detect_tier(cfd, &st);
                            let pinned = parent.pinned();
                            let ent = self.inodes.get_or_insert(
                                st.st_dev as u64,
                                st.st_ino as u64,
                                cfd,
                                parent.is_trash_tree,
                                pinned,
                                tier.clone(),
                                Some((hdr.nodeid, cname)),
                            );
                            ent.update_mode_gid(st.st_mode as u32, st.st_gid);
                            let (et, at) = self.ttl_secs(pinned);
                            FuseEntryOut {
                                nodeid: ent.nodeid,
                                generation: 1,
                                entry_valid: et,
                                attr_valid: at,
                                entry_valid_nsec: 0,
                                attr_valid_nsec: 0,
                                attr: self.stat_to_fuse_attr(ent.nodeid, &st, tier.as_ref()),
                            }
                        } else {
                            unsafe { libc::close(cfd) };
                            continue;
                        }
                    } else {
                        continue;
                    }
                } else {
                    continue;
                };

                let dirent = FuseDirent {
                    ino: if entry_out.nodeid != 0 {
                        entry_out.nodeid
                    } else {
                        raw_ino
                    },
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
                    break;
                }
                let dirent = FuseDirent {
                    ino: raw_ino,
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

        if hdr.nodeid == ARC_STATS_NODEID || name_str == XATTR_TIER {
            return Err(libc::ENODATA);
        }

        let ent = self.inodes.get(hdr.nodeid).ok_or(libc::ENOENT)?;
        let val = if name_str == XATTR_STAT {
            let st = sys::fstat_empty_path(ent.fd())?;
            let tier = self.detect_tier(ent.fd(), &st);
            let s = match tier {
                Some(TierSpec::Pack { pack_id, sz, .. }) => {
                    let cached = self
                        .s3
                        .as_ref()
                        .map(|s3| {
                            self.cache
                                .is_cached_in_ram(&s3.volume_pack_key(&self.vol_id, &pack_id))
                        })
                        .unwrap_or(false);
                    format!("tier=COLD_PACK,size={},cached_in_ram={}", sz, cached)
                }
                Some(TierSpec::Large { sz, .. }) => {
                    format!("tier=COLD_LARGE,size={},cached_in_ram=false", sz)
                }
                Some(TierSpec::External { bucket, sz, .. }) => {
                    format!("tier=EXTERNAL_S3,bucket={},size={}", bucket, sz)
                }
                None => format!(
                    "tier=FLASH,size={},pinned={}",
                    st.st_size,
                    ent.pinned() || self.detect_pin(ent.fd())
                ),
            };
            s.into_bytes()
        } else {
            let cname = CString::new(name).map_err(|_| libc::EINVAL)?;
            sys::getxattr_fd(ent.fd(), &cname)?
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

        if name_str == XATTR_TIER || name_str == XATTR_STAT {
            return Err(libc::EPERM);
        }

        let ent = self.inodes.get(hdr.nodeid).ok_or(libc::ENOENT)?;
        if name_str == XATTR_WARMUP {
            if let Some(ref cb) = self.warmup_cb {
                let rel = std::fs::read_link(format!("/proc/self/fd/{}", ent.fd()))
                    .ok()
                    .and_then(|p| {
                        p.strip_prefix(&self.data_root)
                            .ok()
                            .map(|r| r.to_string_lossy().into_owned())
                    })
                    .unwrap_or_default();
                cb(self.vol_id.clone(), rel);
            }
            return Ok(());
        }

        let cname = CString::new(name).map_err(|_| libc::EINVAL)?;
        sys::setxattr_fd(ent.fd(), &cname, value, sx.flags as i32)?;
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
        if hdr.nodeid == ARC_STATS_NODEID {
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
        let raw = sys::listxattr_fd(ent.fd())?;
        // Filter out internal `user.arc.tier` so applications never copy/corrupt it
        let mut filtered = Vec::with_capacity(raw.len());
        for item in raw.split(|&b| b == 0) {
            if item.is_empty() || item == XATTR_TIER.as_bytes() {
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
        if name_str == XATTR_TIER || name_str == XATTR_STAT {
            return Err(libc::EPERM);
        }
        let ent = self.inodes.get(hdr.nodeid).ok_or(libc::ENOENT)?;
        let cname = CString::new(name).map_err(|_| libc::EINVAL)?;
        sys::removexattr_fd(ent.fd(), &cname)?;
        if name_str == XATTR_PIN {
            ent.set_pinned(false);
        }
        Ok(())
    }

    fn op_access(&self, hdr: &FuseInHeader, body: &[u8]) -> Result<(), i32> {
        self.throttle_meta(1);
        let acc = read_struct::<FuseAccessIn>(body).ok_or(libc::EINVAL)?;
        if hdr.nodeid == ARC_STATS_NODEID {
            if (acc.mask & (libc::W_OK as u32)) != 0 {
                return Err(libc::EACCES);
            }
            return Ok(());
        }
        let ent = self.inodes.get(hdr.nodeid).ok_or(libc::ENOENT)?;
        let st = sys::fstat_empty_path(ent.fd())?;
        if acc.mask == (libc::F_OK as u32) {
            return Ok(());
        }
        if hdr.uid == 0 {
            // Root can read/write anything; execute requires at least one x bit on regular files
            if (acc.mask & (libc::X_OK as u32)) != 0
                && (st.st_mode & libc::S_IFMT) == libc::S_IFREG
                && (st.st_mode & 0o111) == 0
            {
                return Err(libc::EACCES);
            }
            return Ok(());
        }
        let mode = st.st_mode;
        let shift = if hdr.uid == st.st_uid {
            6
        } else if hdr.gid == st.st_gid {
            3
        } else {
            0
        };
        let perms = (mode >> shift) & 0o7;
        if (acc.mask & (libc::R_OK as u32)) != 0 && (perms & 0o4) == 0 {
            return Err(libc::EACCES);
        }
        if (acc.mask & (libc::W_OK as u32)) != 0 && (perms & 0o2) == 0 {
            return Err(libc::EACCES);
        }
        if (acc.mask & (libc::X_OK as u32)) != 0 && (perms & 0o1) == 0 {
            return Err(libc::EACCES);
        }
        Ok(())
    }

    fn op_fallocate(&self, _hdr: &FuseInHeader, body: &[u8]) -> Result<(), i32> {
        let fa = read_struct::<FuseFallocateIn>(body).ok_or(libc::EINVAL)?;
        let fh = self
            .inodes
            .files
            .get(&fa.fh)
            .map(|v| v.clone())
            .ok_or(libc::EBADF)?;
        #[allow(unused_variables)]
        let fd = match fh.kind {
            FileHandleKind::Hot { fd, .. } => fd,
            _ => return Err(libc::EOPNOTSUPP),
        };
        let end = (fa.offset + fa.length) as i64;
        let prev = fh.last_known_size.load(Ordering::Relaxed);
        if (fa.mode & sys::FALLOC_FL_KEEP_SIZE_FLAG) == 0 && end > prev {
            self.ensure_quota(end - prev, 0)?;
        }
        #[cfg(target_os = "linux")]
        {
            if unsafe {
                libc::fallocate(
                    fd,
                    fa.mode as libc::c_int,
                    fa.offset as libc::off_t,
                    fa.length as libc::off_t,
                )
            } != 0
            {
                return Err(sys::last_errno());
            }
        }
        if (fa.mode & sys::FALLOC_FL_KEEP_SIZE_FLAG) == 0 && end > prev {
            fh.last_known_size.store(end, Ordering::Relaxed);
            self.quota.add_logical(end - prev);
            self.quota.add_flash(end - prev);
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
                // Explicitly report [0, sz) as SEEK_DATA to prevent cp/tar/rsync sparse zero corruption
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
            FileHandleKind::Hot { fd, .. } => {
                let res = unsafe { libc::lseek(*fd, ls.offset as libc::off_t, ls.whence as i32) };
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
        _hdr: &FuseInHeader,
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
        let dst_fd = match dst_fh.kind {
            FileHandleKind::Hot { fd, .. } => fd,
            _ => return Err(libc::EBADF),
        };

        // Zero-copy cold stub clone (`cp --reflink=auto` on cold datasets!)
        if let FileHandleKind::ColdRead { spec, .. } = &src_fh.kind {
            let sz = spec.logical_size();
            if cfr.off_in == 0 && cfr.off_out == 0 && cfr.len >= sz {
                self.ensure_quota(sz as i64, 0)?;
                let dst_ent = self.inodes.get(cfr.nodeid_out).ok_or(libc::ENOENT)?;
                let dst_st = sys::fstat_empty_path(dst_fd)?;
                if dst_st.st_size == 0 {
                    let cname = CString::new(XATTR_TIER).unwrap();
                    let encoded = spec.encode();
                    sys::setxattr_fd(dst_ent.fd(), &cname, encoded.as_bytes(), 0)?;
                    dst_ent.set_tier(Some(spec.clone()));
                    if let Some(bid) = spec.managed_blob_id() {
                        let _ = self.ledger.append_ref_delta(
                            &self.vol_id,
                            &self.node_name,
                            bid,
                            spec.ref_len() as i64,
                        );
                    }
                    // Cloning increments logical quota (prevents quota amplification), 0 extra flash/S3 bytes!
                    self.quota.add_logical(sz as i64);
                    let out = FuseWriteOut {
                        size: sz as u32,
                        padding: 0,
                    };
                    out_buf.extend_from_slice(as_bytes(&out));
                    return Ok(());
                }
            }
            // Partial range copy from cold file: stream directly to dst hot fd
            let (data, _) = self.read_cold_range(spec, 1, cfr.off_in, cfr.len)?;
            self.ensure_quota(data.len() as i64, 0)?;
            let n = unsafe {
                libc::pwrite(
                    dst_fd,
                    data.as_ptr() as *const libc::c_void,
                    data.len(),
                    cfr.off_out as libc::off_t,
                )
            };
            if n < 0 {
                return Err(sys::last_errno());
            }
            self.quota.add_logical(n as i64);
            self.quota.add_flash(n as i64);
            let out = FuseWriteOut {
                size: n as u32,
                padding: 0,
            };
            out_buf.extend_from_slice(as_bytes(&out));
            return Ok(());
        }

        // Hot -> Hot: offload directly to GPFS copy_file_range / FICLONE (0 host NIC traffic)
        let src_fd = match src_fh.kind {
            FileHandleKind::Hot { fd, .. } => fd,
            _ => return Err(libc::EBADF),
        };
        let end_pos = (cfr.off_out + cfr.len) as i64;
        let prev = dst_fh.last_known_size.load(Ordering::Relaxed);
        if end_pos > prev {
            self.ensure_quota(end_pos - prev, 0)?;
        }

        let mut off_in = cfr.off_in as i64;
        let mut off_out = cfr.off_out as i64;
        let copied = sys::copy_file_range_fd(
            src_fd,
            &mut off_in,
            dst_fd,
            &mut off_out,
            cfr.len as usize,
        )?;
        let new_end = (cfr.off_out as i64) + (copied as i64);
        if new_end > prev {
            dst_fh.last_known_size.store(new_end, Ordering::Relaxed);
            self.quota.add_logical(new_end - prev);
            self.quota.add_flash(new_end - prev);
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
        out_buf: &mut AlignedOutBuf,
    ) -> Result<(), i32> {
        let io = read_struct::<FuseIoctlIn>(body).ok_or(libc::EINVAL)?;
        // Return ENOTTY for unsupported ioctls (standard POSIX expectation)
        let _ = io;
        let _ = out_buf;
        Err(libc::ENOTTY)
    }

    fn op_getlk(
        &self,
        hdr: &FuseInHeader,
        body: &[u8],
        out_buf: &mut AlignedOutBuf,
    ) -> Result<(), i32> {
        let lk = read_struct::<FuseLkIn>(body).ok_or(libc::EINVAL)?;
        let resp = match self
            .inodes
            .locks
            .getlk(hdr.nodeid, lk.owner, lk.lk.start, lk.lk.end, lk.lk.typ)
        {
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
        let is_flock = (lk.lk_flags & FUSE_LK_FLOCK) != 0;
        let blocking = hdr.opcode == FUSE_SETLKW;
        loop {
            match self.inodes.locks.setlk(
                hdr.nodeid,
                lk.owner,
                lk.lk.start,
                lk.lk.end,
                lk.lk.typ,
                lk.lk.pid,
                is_flock,
            ) {
                Ok(()) => return Ok(()),
                Err(libc::EAGAIN) if blocking => {
                    std::thread::sleep(std::time::Duration::from_millis(2));
                }
                Err(e) => return Err(e),
            }
        }
    }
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
