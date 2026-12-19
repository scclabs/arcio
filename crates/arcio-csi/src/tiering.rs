use anyhow::Result;
use arcio_common::{
    validate_relative_subpath, validate_vol_id, BlobKind, BlobLedger, BlobMeta, PoolPaths,
    TierSpec, VolumePolicy, XATTR_PIN, XATTR_TIER,
};
use arcio_fuse::{sys, ArcFs};
use arcio_s3::{S3Client, TarPackBuilder};
use chrono::Utc;
use std::collections::{BTreeMap, HashSet};
use std::ffi::{CStr, CString};
use std::fs::File;
use std::io::Read;
use std::os::unix::io::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use uuid::Uuid;

const SMALL_FILE_THRESHOLD: u64 = 16 * 1024 * 1024;
const TARGET_PACK_SIZE: usize = 64 * 1024 * 1024;
const MAX_WALK_DEPTH: usize = 256;
const ORPHAN_INFLIGHT_GRACE_SECS: u64 = 3600;
const MAX_WARMUP_RAM_OBJECT: u64 = 64 * 1024 * 1024;

#[derive(Debug, Clone)]
struct TierCandidate {
    base_dir: PathBuf,
    rel_path: PathBuf,
    rel_str: String,
    dev: u64,
    ino: u64,
    size: u64,
    mtime_sec: i64,
    mtime_nsec: i64,
    ctime_sec: i64,
    ctime_nsec: i64,
    mode: u32,
    age_eligible: bool,
}

/// Run one background tiering pass on a volume (called ONLY on its designated Single Tiering Owner node).
pub async fn run_volume_tiering_pass(fs: &Arc<ArcFs>) -> Result<usize> {
    let cancel = Arc::new(AtomicBool::new(false));
    run_volume_tiering_pass_cancellable(fs, &cancel).await
}

/// Cancellable background tiering pass (aborts cleanly on `NodeUnstageVolume` or SCM_RIGHTS handoff).
pub async fn run_volume_tiering_pass_cancellable(
    fs: &Arc<ArcFs>,
    cancel: &Arc<AtomicBool>,
) -> Result<usize> {
    if cancel.load(Ordering::Acquire) {
        return Ok(0);
    }
    let Some(ref s3) = fs.s3 else {
        return Ok(0);
    };
    let policy = fs.policy.read().clone();
    if policy.cool_after_secs == 0 && fs.quota.flash_used() <= policy.flash_quota {
        // Still tier trash files after 10 minutes even if coolAfter == disabled!
        return tier_directory_tree(fs, s3, &fs.trash_root, true, &policy, false, cancel).await;
    }

    // 1. Highest priority: tier `/.trash` files older than 10 minutes to free flash space immediately
    let mut tiered =
        tier_directory_tree(fs, s3, &fs.trash_root, true, &policy, false, cancel).await?;
    if cancel.load(Ordering::Acquire) {
        return Ok(tiered);
    }

    // 2. Normal `data/` tiering (age > coolAfter OR flash_used > flash_quota high watermark)
    let over_watermark = policy.flash_quota > 0 && fs.quota.flash_used() > policy.flash_quota;
    if policy.cool_after_secs > 0 || over_watermark {
        tiered +=
            tier_directory_tree(fs, s3, &fs.data_root, false, &policy, over_watermark, cancel)
                .await?;
    }
    Ok(tiered)
}

/// Expire per-volume `/.trash/<YYYY-MM-DD-HH>` buckets older than `policy.trash_days`
/// (called ONLY on the volume's Single Tiering Owner node).
pub fn run_volume_trash_ttl_reaper(fs: &Arc<ArcFs>) -> (i64, i64) {
    let trash_days = fs.hot_policy.trash_days.load(Ordering::Relaxed);
    if trash_days == 0 {
        return (0, 0);
    }
    let retention_secs = trash_days.saturating_mul(86400);
    let (freed_bytes, freed_inodes) = fs.evict_expired_trash_buckets(retention_secs);
    if freed_bytes > 0 || freed_inodes > 0 {
        tracing::info!(
            vol_id = %fs.vol_id,
            trash_days,
            freed_bytes,
            freed_inodes,
            "expired old /.trash buckets"
        );
    }
    (freed_bytes, freed_inodes)
}

async fn tier_directory_tree(
    fs: &Arc<ArcFs>,
    s3: &Arc<S3Client>,
    base_dir: &Path,
    is_trash: bool,
    policy: &VolumePolicy,
    over_watermark: bool,
    cancel: &Arc<AtomicBool>,
) -> Result<usize> {
    if cancel.load(Ordering::Acquire) || !base_dir.exists() {
        return Ok(0);
    }
    let fs_c = fs.clone();
    let base_owned = base_dir.to_path_buf();
    let policy_c = policy.clone();
    let now = now_secs();

    // Execute blocking dirfd-confined iterative walk off the Tokio async worker pool
    let (small_by_parent, mut large_files) = tokio::task::spawn_blocking(move || {
        collect_candidates_confined(&fs_c, &base_owned, is_trash, &policy_c, over_watermark, now)
    })
    .await?;

    let low_watermark = if over_watermark && policy.flash_quota > 0 {
        ((policy.flash_quota as i128 * 9) / 10) as i64
    } else {
        0
    };
    let mut total_tiered = 0usize;

    // Order small-file groups oldest-first when relieving flash watermark pressure;
    // otherwise preserve directory-local filename order for sequential read locality.
    let mut small_groups: Vec<(PathBuf, Vec<TierCandidate>)> = small_by_parent.into_iter().collect();
    if over_watermark {
        for (_, cands) in &mut small_groups {
            cands.sort_by(|a, b| {
                (a.mtime_sec, a.mtime_nsec)
                    .cmp(&(b.mtime_sec, b.mtime_nsec))
                    .then_with(|| a.rel_str.cmp(&b.rel_str))
            });
        }
        small_groups.sort_by_key(|(_, cands)| {
            cands
                .first()
                .map(|c| (c.mtime_sec, c.mtime_nsec))
                .unwrap_or((i64::MAX, i64::MAX))
        });
        large_files.sort_by_key(|a| (a.mtime_sec, a.mtime_nsec));
    } else {
        for (_, cands) in &mut small_groups {
            cands.sort_by(|a, b| a.rel_str.cmp(&b.rel_str));
        }
    }

    // Pack same-directory small files (< 16MiB) into uncompressed 64MiB .tar
    for (_parent_dir, cands) in small_groups {
        if cancel.load(Ordering::Acquire) {
            return Ok(total_tiered);
        }
        let mut batch: Vec<TierCandidate> = Vec::new();
        let mut batch_bytes = 0usize;
        for c in cands {
            if cancel.load(Ordering::Acquire) {
                return Ok(total_tiered);
            }
            if over_watermark && !c.age_eligible && fs.quota.flash_used() <= low_watermark {
                continue;
            }
            if !batch.is_empty() && batch_bytes + (c.size as usize) > TARGET_PACK_SIZE {
                total_tiered += pack_and_stub_batch(fs, s3, &batch, cancel)
                    .await
                    .unwrap_or(0);
                batch.clear();
                batch_bytes = 0;
                if cancel.load(Ordering::Acquire) {
                    return Ok(total_tiered);
                }
                if over_watermark && !c.age_eligible && fs.quota.flash_used() <= low_watermark {
                    continue;
                }
            }
            batch_bytes += c.size as usize;
            batch.push(c);
        }
        if !batch.is_empty() && !cancel.load(Ordering::Acquire) {
            if over_watermark && fs.quota.flash_used() <= low_watermark {
                batch.retain(|c| c.age_eligible);
            }
            if !batch.is_empty() {
                total_tiered += pack_and_stub_batch(fs, s3, &batch, cancel)
                    .await
                    .unwrap_or(0);
            }
        }
    }

    // Upload large cold files (>= 16MiB) directly as multipart S3 objects
    for lc in large_files {
        if cancel.load(Ordering::Acquire) {
            return Ok(total_tiered);
        }
        if over_watermark && !lc.age_eligible && fs.quota.flash_used() <= low_watermark {
            continue;
        }
        match tier_single_large(fs, s3, &lc, cancel).await {
            Ok(true) => total_tiered += 1,
            Ok(false) => {}
            Err(e) => {
                tracing::warn!(
                    vol_id = %fs.vol_id,
                    path = %lc.rel_str,
                    size = lc.size,
                    error = %e,
                    "large file cold tiering skipped/failed"
                );
            }
        }
    }
    Ok(total_tiered)
}

/// Iterative, `dirfd`-confined tree walker (zero symlink following, bounded depth, immune to musl stack overflow).
fn collect_candidates_confined(
    fs: &Arc<ArcFs>,
    base_dir: &Path,
    is_trash: bool,
    policy: &VolumePolicy,
    over_watermark: bool,
    now: u64,
) -> (BTreeMap<PathBuf, Vec<TierCandidate>>, Vec<TierCandidate>) {
    let mut small_by_parent: BTreeMap<PathBuf, Vec<TierCandidate>> = BTreeMap::new();
    let mut large_files: Vec<TierCandidate> = Vec::new();

    let Ok(cbase) = CString::new(base_dir.to_string_lossy().as_bytes()) else {
        return (small_by_parent, large_files);
    };
    let root_raw = unsafe {
        libc::open(
            cbase.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
    };
    if root_raw < 0 {
        return (small_by_parent, large_files);
    }
    let root_fd = unsafe { OwnedFd::from_raw_fd(root_raw) };

    let mut stack: Vec<(OwnedFd, PathBuf, usize)> = vec![(root_fd, PathBuf::new(), 0)];
    while let Some((dir_fd, rel_dir, depth)) = stack.pop() {
        if !is_trash && is_fd_pinned(dir_fd.as_raw_fd()) {
            continue;
        }
        let entries = read_dir_names(dir_fd.as_raw_fd());
        for cname in entries {
            let name_bytes = cname.to_bytes();
            if name_bytes.starts_with(b".arc_tmp.") {
                continue;
            }
            let Ok(st) = sys::fstatat_nofollow(dir_fd.as_raw_fd(), &cname) else {
                continue;
            };
            let ftype = st.st_mode & libc::S_IFMT;
            let name_str = String::from_utf8_lossy(name_bytes).into_owned();
            let child_rel = if rel_dir.as_os_str().is_empty() {
                PathBuf::from(&name_str)
            } else {
                rel_dir.join(&name_str)
            };

            if ftype == libc::S_IFDIR {
                if depth + 1 >= MAX_WALK_DEPTH {
                    continue;
                }
                if let Ok(sub_fd) = sys::openat2_no_symlinks_owned(
                    dir_fd.as_raw_fd(),
                    &cname,
                    (libc::O_RDONLY | libc::O_DIRECTORY) as u64,
                    0,
                ) {
                    stack.push((sub_fd, child_rel, depth + 1));
                }
                continue;
            }
            if ftype != libc::S_IFREG {
                continue;
            }
            let size = sys::stat_size(&st).max(0) as u64;
            if size == 0 {
                continue;
            }
            if !is_trash && size < policy.pin_max_file_size {
                continue;
            }
            if !is_trash {
                if let Ok(cfd) = sys::openat2_no_symlinks_owned(
                    dir_fd.as_raw_fd(),
                    &cname,
                    (sys::O_PATH_FLAG | libc::O_NOFOLLOW) as u64,
                    0,
                ) {
                    if is_fd_pinned(cfd.as_raw_fd()) {
                        continue;
                    }
                }
            }

            #[allow(clippy::unnecessary_cast)]
            let mtime_sec = st.st_mtime as i64;
            #[allow(clippy::unnecessary_cast)]
            let mtime_nsec = st.st_mtime_nsec as i64;
            #[allow(clippy::unnecessary_cast)]
            let ctime_sec = st.st_ctime as i64;
            #[allow(clippy::unnecessary_cast)]
            let ctime_nsec = st.st_ctime_nsec as i64;
            let age = now.saturating_sub(mtime_sec.max(0) as u64);
            let dev = sys::stat_dev(&st);
            let ino = sys::stat_ino(&st);

            // Never tier an inode that still has uncommitted userspace write-behind data
            if let Some(ent) = fs.inodes.find_by_dev_ino(dev, ino) {
                if ent.has_dirty_writebuf.load(Ordering::Acquire) {
                    continue;
                }
            }

            let age_eligible = if is_trash {
                // Fix ROB-13: cool_after_secs == 0 means disabled for data/, NOT 0s for trash!
                let trash_cool = if policy.cool_after_secs == 0 {
                    600
                } else {
                    policy.cool_after_secs.min(600)
                };
                age >= trash_cool
            } else {
                policy.cool_after_secs > 0
                    && age >= policy.cool_after_secs
                    && !fs.bloom.was_accessed_within(ino, policy.cool_after_secs)
            };
            let watermark_eligible = !is_trash
                && over_watermark
                && !fs.recent_bloom.was_accessed_within(ino, 60)
                && age >= 5;

            if !(age_eligible || watermark_eligible) {
                continue;
            }
            let rel_str = child_rel.to_string_lossy().into_owned();
            let cand = TierCandidate {
                base_dir: base_dir.to_path_buf(),
                rel_path: child_rel,
                rel_str,
                dev,
                ino,
                size,
                mtime_sec,
                mtime_nsec,
                ctime_sec,
                ctime_nsec,
                mode: sys::mode_u32(st.st_mode),
                age_eligible,
            };
            if size < SMALL_FILE_THRESHOLD {
                small_by_parent.entry(rel_dir.clone()).or_default().push(cand);
            } else {
                large_files.push(cand);
            }
        }
    }

    (small_by_parent, large_files)
}

fn read_dir_names(dfd: RawFd) -> Vec<CString> {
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
        let bytes = unsafe { CStr::from_ptr((*ent).d_name.as_ptr()) }.to_bytes();
        if bytes == b"." || bytes == b".." {
            continue;
        }
        if let Ok(cs) = CString::new(bytes) {
            out.push(cs);
        }
    }
    unsafe { libc::closedir(dir_ptr) };
    out
}

fn matches_candidate(st: &libc::stat, c: &TierCandidate) -> bool {
    #[allow(clippy::unnecessary_cast)]
    let mtime_sec = st.st_mtime as i64;
    #[allow(clippy::unnecessary_cast)]
    let mtime_nsec = st.st_mtime_nsec as i64;
    #[allow(clippy::unnecessary_cast)]
    let ctime_sec = st.st_ctime as i64;
    #[allow(clippy::unnecessary_cast)]
    let ctime_nsec = st.st_ctime_nsec as i64;
    (st.st_mode & libc::S_IFMT) == libc::S_IFREG
        && sys::stat_dev(st) == c.dev
        && sys::stat_ino(st) == c.ino
        && sys::stat_size(st).max(0) as u64 == c.size
        && mtime_sec == c.mtime_sec
        && mtime_nsec == c.mtime_nsec
        && ctime_sec == c.ctime_sec
        && ctime_nsec == c.ctime_nsec
}

async fn pack_and_stub_batch(
    fs: &Arc<ArcFs>,
    s3: &Arc<S3Client>,
    batch: &[TierCandidate],
    cancel: &Arc<AtomicBool>,
) -> Result<usize> {
    if cancel.load(Ordering::Acquire) {
        return Ok(0);
    }
    let batch_owned = batch.to_vec();
    let fs_read = fs.clone();
    let cancel_read = cancel.clone();
    let (tar_bytes, packed, total_payload_bytes) = tokio::task::spawn_blocking(move || {
        let cap = batch_owned
            .iter()
            .map(|c| (c.size as usize).saturating_add(1024))
            .sum::<usize>()
            .saturating_add(2048);
        let mut builder = TarPackBuilder::with_capacity(cap);
        let mut packed: Vec<(TierCandidate, arcio_s3::PackEntryMeta)> = Vec::new();
        let mut total_payload_bytes = 0i64;

        for c in batch_owned {
            if cancel_read.load(Ordering::Acquire) {
                break;
            }
            if let Some(ent) = fs_read.inodes.find_by_dev_ino(c.dev, c.ino) {
                if ent.has_dirty_writebuf.load(Ordering::Acquire) {
                    continue;
                }
            }
            // Symlink-confined open O_RDWR + probe F_WRLCK BEFORE packing so actively open files
            // are skipped immediately instead of wasting S3 pack upload bandwidth, then downgrade to F_RDLCK.
            let Ok(fd) = sys::open_subpath_confined(&c.base_dir, &c.rel_path, libc::O_RDWR) else {
                continue;
            };
            #[allow(clippy::unnecessary_cast)]
            if sys::try_ofd_lock(fd.as_raw_fd(), libc::F_WRLCK as i16).is_err() {
                continue;
            }
            #[allow(clippy::unnecessary_cast)]
            if sys::try_ofd_lock(fd.as_raw_fd(), libc::F_RDLCK as i16).is_err() {
                continue;
            }
            let Ok(st) = sys::fstat_empty_path(fd.as_raw_fd()) else {
                continue;
            };
            if !matches_candidate(&st, &c) {
                continue;
            }
            let mut file = File::from(fd);
            let mut data = Vec::with_capacity(c.size as usize);
            if file.read_to_end(&mut data).is_err() || data.len() as u64 != c.size {
                continue;
            }
            // Verify unchanged after read as well
            let Ok(post_st) = sys::fstat_empty_path(file.as_raw_fd()) else {
                continue;
            };
            if !matches_candidate(&post_st, &c) {
                continue;
            }
            let pm = builder.add_file(&c.rel_str, &data, c.mode, c.mtime_sec.max(0) as u64);
            total_payload_bytes = total_payload_bytes.saturating_add(pm.len as i64);
            packed.push((c, pm));
        }
        let (raw, _) = builder.finish();
        (raw, packed, total_payload_bytes)
    })
    .await?;

    if packed.is_empty() || cancel.load(Ordering::Acquire) {
        return Ok(0);
    }

    let storage_id = fs.storage_id().to_string();
    let ym = Utc::now().format("%Y-%m").to_string();
    let pack_id = format!("{}/p_{}.tar", ym, &Uuid::new_v4().simple().to_string()[..12]);
    let s3_key = s3.volume_pack_key(&storage_id, &pack_id)?;

    // 1. Pre-register per-blob inflight marker off the async executor
    {
        let ledger = fs.ledger.clone();
        let sid = storage_id.clone();
        let pid = pack_id.clone();
        let key = s3_key.clone();
        tokio::task::spawn_blocking(move || ledger.record_inflight(&sid, &pid, &key)).await??;
    }
    // 2. Upload uncompressed .tar to S3
    s3.put_object(&fs.vol_id, &s3_key, tar_bytes).await?;
    if cancel.load(Ordering::Acquire) {
        let _ = s3.delete_object(&s3_key).await;
        let ledger = fs.ledger.clone();
        let sid = storage_id.clone();
        let pid = pack_id.clone();
        let _ = tokio::task::spawn_blocking(move || ledger.remove_inflight(&sid, &pid)).await;
        return Ok(0);
    }
    // 3. Atomically commit BlobMeta only if orphan GC did not reclaim `.inflight`
    let meta = BlobMeta {
        blob_id: pack_id.clone(),
        s3_key: s3_key.clone(),
        kind: BlobKind::Pack,
        total_bytes: total_payload_bytes,
        created_at_secs: now_secs(),
        member_paths: packed.iter().map(|(c, _)| c.rel_str.clone()).collect(),
    };
    let committed = {
        let ledger = fs.ledger.clone();
        let sid = storage_id.clone();
        tokio::task::spawn_blocking(move || ledger.commit_meta_if_inflight(&sid, &meta)).await??
    };
    if !committed {
        tracing::warn!(
            vol_id = %fs.vol_id,
            storage_id = %storage_id,
            pack = %pack_id,
            "aborting pack stubbing because orphan GC already claimed the inflight marker"
        );
        return Ok(0);
    }

    // 4. Stub each member under hydrate_lock + exclusive OFD write lock + exact stat verification
    let fs_c = fs.clone();
    let sid_c = storage_id.clone();
    let pack_id_c = pack_id.clone();
    let cancel_stub = cancel.clone();
    let stubbed = tokio::task::spawn_blocking(move || {
        let mut count = 0usize;
        let cname = CString::new(XATTR_TIER).unwrap();
        for (c, pm) in packed {
            if cancel_stub.load(Ordering::Acquire) {
                let _ = fs_c.ledger.append_ref_delta(
                    &sid_c,
                    &fs_c.node_name,
                    &pack_id_c,
                    -(pm.len as i64),
                );
                continue;
            }
            let tracked = fs_c.inodes.find_by_dev_ino(c.dev, c.ino);
            let _hguard = tracked.as_ref().map(|e| e.hydrate_lock.lock());
            if tracked
                .as_ref()
                .is_some_and(|e| e.has_dirty_writebuf.load(Ordering::Acquire))
            {
                let _ = fs_c.ledger.append_ref_delta(
                    &sid_c,
                    &fs_c.node_name,
                    &pack_id_c,
                    -(pm.len as i64),
                );
                continue;
            }
            let Ok(fd) = sys::open_subpath_confined(&c.base_dir, &c.rel_path, libc::O_RDWR) else {
                let _ = fs_c.ledger.append_ref_delta(
                    &sid_c,
                    &fs_c.node_name,
                    &pack_id_c,
                    -(pm.len as i64),
                );
                continue;
            };
            #[allow(clippy::unnecessary_cast)]
            let locked = sys::try_ofd_lock(fd.as_raw_fd(), libc::F_WRLCK as i16).is_ok();
            let unchanged = sys::fstat_empty_path(fd.as_raw_fd())
                .map(|st| matches_candidate(&st, &c))
                .unwrap_or(false);

            if locked && unchanged {
                let spec = TierSpec::Pack {
                    pack_id: pack_id_c.clone(),
                    off: pm.off,
                    len: pm.len,
                    sz: c.size,
                    xxh3: pm.xxh3,
                };
                let encoded = spec.encode();
                if sys::setxattr_fd(fd.as_raw_fd(), &cname, encoded.as_bytes(), 0).is_ok() {
                    if unsafe { libc::ftruncate(fd.as_raw_fd(), 0) } == 0 {
                        let times = [
                            libc::timespec {
                                tv_sec: 0,
                                tv_nsec: libc::UTIME_OMIT,
                            },
                            libc::timespec {
                                tv_sec: c.mtime_sec as _,
                                tv_nsec: c.mtime_nsec as libc::c_long,
                            },
                        ];
                        let _ = unsafe { libc::futimens(fd.as_raw_fd(), times.as_ptr()) };
                        fs_c.quota.add_flash(-(c.size as i64));
                        fs_c.quota.add_s3(c.size as i64);
                        fs_c.notify_inode_tier_changed(c.dev, c.ino, Some(spec));
                        count += 1;
                        continue;
                    } else {
                        // Roll back xattr if ftruncate failed so file never resurrects as ghost cold stub
                        let _ = sys::removexattr_fd(fd.as_raw_fd(), &cname);
                    }
                }
            }
            let _ = fs_c.ledger.append_ref_delta(
                &sid_c,
                &fs_c.node_name,
                &pack_id_c,
                -(pm.len as i64),
            );
        }
        count
    })
    .await?;

    if stubbed > 0 {
        tracing::info!(
            vol_id = %fs.vol_id,
            pack = %pack_id,
            files = stubbed,
            "tiered cold small files to S3 .tar pack"
        );
    }
    Ok(stubbed)
}

async fn tier_single_large(
    fs: &Arc<ArcFs>,
    s3: &Arc<S3Client>,
    c: &TierCandidate,
    cancel: &Arc<AtomicBool>,
) -> Result<bool> {
    if cancel.load(Ordering::Acquire) {
        return Ok(false);
    }
    // Open confined fd, verify NO active open handle holds an OFD lock (probing F_WRLCK BEFORE uploading
    // prevents wasting S3 multipart bandwidth when a file is still open!), then downgrade to F_RDLCK for upload.
    let c_clone = c.clone();
    let fs_pre = fs.clone();
    let confined_fd = tokio::task::spawn_blocking(move || {
        if let Some(ent) = fs_pre.inodes.find_by_dev_ino(c_clone.dev, c_clone.ino) {
            if ent.has_dirty_writebuf.load(Ordering::Acquire) {
                return Ok::<Option<OwnedFd>, anyhow::Error>(None);
            }
        }
        let fd = sys::open_subpath_confined(&c_clone.base_dir, &c_clone.rel_path, libc::O_RDWR)
            .map_err(|e| anyhow::anyhow!("confined open failed errno={}", e))?;
        #[allow(clippy::unnecessary_cast)]
        if sys::try_ofd_lock(fd.as_raw_fd(), libc::F_WRLCK as i16).is_err() {
            // An active FUSE reader/writer holds an OFD lock on this inode; skip upload until closed.
            return Ok(None);
        }
        #[allow(clippy::unnecessary_cast)]
        sys::try_ofd_lock(fd.as_raw_fd(), libc::F_RDLCK as i16)
            .map_err(|e| anyhow::anyhow!("downgrade OFD lock to F_RDLCK failed errno={}", e))?;
        let st = sys::fstat_empty_path(fd.as_raw_fd())
            .map_err(|e| anyhow::anyhow!("fstat failed errno={}", e))?;
        if !matches_candidate(&st, &c_clone) {
            return Ok(None);
        }
        Ok(Some(fd))
    })
    .await??;
    let Some(confined_fd) = confined_fd else {
        return Ok(false);
    };

    let storage_id = fs.storage_id().to_string();
    let blob_id = format!("l_{}", &Uuid::new_v4().simple().to_string()[..12]);
    let s3_key = s3.volume_large_key(&storage_id, &blob_id)?;
    {
        let ledger = fs.ledger.clone();
        let sid = storage_id.clone();
        let bid = blob_id.clone();
        let key = s3_key.clone();
        tokio::task::spawn_blocking(move || ledger.record_inflight(&sid, &bid, &key)).await??;
    }

    #[cfg(target_os = "linux")]
    let upload_path = PathBuf::from(format!("/proc/self/fd/{}", confined_fd.as_raw_fd()));
    #[cfg(not(target_os = "linux"))]
    let upload_path = c.base_dir.join(&c.rel_path);

    let xxh3 = s3
        .put_large_file(&fs.vol_id, &s3_key, &upload_path, c.size)
        .await?;

    // Verify file was not modified concurrently during multipart upload before committing metadata
    let c_post = c.clone();
    let still_unchanged = tokio::task::spawn_blocking(move || {
        let ok = sys::fstat_empty_path(confined_fd.as_raw_fd())
            .map(|st| matches_candidate(&st, &c_post))
            .unwrap_or(false);
        drop(confined_fd);
        ok
    })
    .await?;

    if !still_unchanged || cancel.load(Ordering::Acquire) {
        let _ = s3.delete_object(&s3_key).await;
        let ledger = fs.ledger.clone();
        let sid = storage_id.clone();
        let bid = blob_id.clone();
        let _ = tokio::task::spawn_blocking(move || ledger.remove_inflight(&sid, &bid)).await;
        return Ok(false);
    }

    let meta = BlobMeta {
        blob_id: blob_id.clone(),
        s3_key: s3_key.clone(),
        kind: BlobKind::Large,
        total_bytes: c.size as i64,
        created_at_secs: now_secs(),
        member_paths: vec![c.rel_str.clone()],
    };
    let committed = {
        let ledger = fs.ledger.clone();
        let sid = storage_id.clone();
        tokio::task::spawn_blocking(move || ledger.commit_meta_if_inflight(&sid, &meta)).await??
    };
    if !committed {
        tracing::warn!(
            vol_id = %fs.vol_id,
            storage_id = %storage_id,
            blob = %blob_id,
            "aborting large stubbing because orphan GC already claimed the inflight marker"
        );
        return Ok(false);
    }

    let fs_c = fs.clone();
    let sid_c = storage_id.clone();
    let c_c = c.clone();
    let blob_c = blob_id.clone();
    let cancel_stub = cancel.clone();
    let ok = tokio::task::spawn_blocking(move || {
        if cancel_stub.load(Ordering::Acquire) {
            let _ = fs_c.ledger.append_ref_delta(
                &sid_c,
                &fs_c.node_name,
                &blob_c,
                -(c_c.size as i64),
            );
            return false;
        }
        let tracked = fs_c.inodes.find_by_dev_ino(c_c.dev, c_c.ino);
        let _hguard = tracked.as_ref().map(|e| e.hydrate_lock.lock());
        if tracked
            .as_ref()
            .is_some_and(|e| e.has_dirty_writebuf.load(Ordering::Acquire))
        {
            let _ = fs_c.ledger.append_ref_delta(
                &sid_c,
                &fs_c.node_name,
                &blob_c,
                -(c_c.size as i64),
            );
            return false;
        }
        let Ok(fd) = sys::open_subpath_confined(&c_c.base_dir, &c_c.rel_path, libc::O_RDWR) else {
            let _ = fs_c.ledger.append_ref_delta(
                &sid_c,
                &fs_c.node_name,
                &blob_c,
                -(c_c.size as i64),
            );
            return false;
        };
        #[allow(clippy::unnecessary_cast)]
        let locked = sys::try_ofd_lock(fd.as_raw_fd(), libc::F_WRLCK as i16).is_ok();
        let unchanged = sys::fstat_empty_path(fd.as_raw_fd())
            .map(|st| matches_candidate(&st, &c_c))
            .unwrap_or(false);

        if locked && unchanged {
            let spec = TierSpec::Large {
                blob_id: blob_c.clone(),
                sz: c_c.size,
                xxh3,
            };
            let cname = CString::new(XATTR_TIER).unwrap();
            if sys::setxattr_fd(fd.as_raw_fd(), &cname, spec.encode().as_bytes(), 0).is_ok() {
                if unsafe { libc::ftruncate(fd.as_raw_fd(), 0) } == 0 {
                    let times = [
                        libc::timespec {
                            tv_sec: 0,
                            tv_nsec: libc::UTIME_OMIT,
                        },
                        libc::timespec {
                            tv_sec: c_c.mtime_sec as _,
                            tv_nsec: c_c.mtime_nsec as libc::c_long,
                        },
                    ];
                    let _ = unsafe { libc::futimens(fd.as_raw_fd(), times.as_ptr()) };
                    fs_c.quota.add_flash(-(c_c.size as i64));
                    fs_c.quota.add_s3(c_c.size as i64);
                    fs_c.notify_inode_tier_changed(c_c.dev, c_c.ino, Some(spec));
                    return true;
                } else {
                    let _ = sys::removexattr_fd(fd.as_raw_fd(), &cname);
                }
            }
        }
        let _ = fs_c.ledger.append_ref_delta(
            &sid_c,
            &fs_c.node_name,
            &blob_c,
            -(c_c.size as i64),
        );
        false
    })
    .await?;

    if ok {
        tracing::info!(vol_id = %fs.vol_id, blob = %blob_id, size = c.size, "tiered large file to S3");
    }
    Ok(ok)
}

/// Safe, confined warmup of cold stubs under `<vol>/data/<subpath>` back to flash (or L1 RAM cache).
pub async fn run_volume_warmup(
    fs: Arc<ArcFs>,
    subpath: &str,
    to_flash: bool,
) -> Result<(usize, u64)> {
    let cancel = Arc::new(AtomicBool::new(false));
    run_volume_warmup_cancellable(fs, subpath, to_flash, &cancel).await
}

/// Cancellable volume warmup (aborts cleanly on `NodeUnstageVolume` or SCM_RIGHTS handoff).
pub async fn run_volume_warmup_cancellable(
    fs: Arc<ArcFs>,
    subpath: &str,
    to_flash: bool,
    cancel: &Arc<AtomicBool>,
) -> Result<(usize, u64)> {
    if cancel.load(Ordering::Acquire) {
        return Ok((0, 0));
    }
    let Some(ref s3) = fs.s3 else {
        return Ok((0, 0));
    };
    // Strict zero-trust subpath containment (blocks `..`, root escapes, control chars)
    let clean_sub = validate_relative_subpath(subpath)?;
    let data_root = fs.data_root.clone();
    let clean_c = clean_sub.clone();

    let cold_files =
        tokio::task::spawn_blocking(move || collect_cold_stubs_confined(&data_root, &clean_c))
            .await?;

    let total = cold_files.len();
    if total == 0 {
        fs.warmup_progress_pct.store(100, Ordering::Relaxed);
        return Ok((0, 0));
    }

    fs.warmup_progress_pct.store(0, Ordering::Relaxed);
    let mut warmed = 0usize;
    let mut bytes = 0u64;

    for (idx, (rel_path, spec)) in cold_files.into_iter().enumerate() {
        if cancel.load(Ordering::Acquire) {
            break;
        }
        let sz = spec.logical_size();
        if to_flash {
            // Hydrate via ArcFs unified locked + streaming + XXH3-verified path (prevents OOM & overwriting fresh writes)
            let fs_c = fs.clone();
            let rp_c = rel_path.clone();
            match tokio::task::spawn_blocking(move || fs_c.hydrate_confined_file(&rp_c)).await {
                Ok(Ok(hsz)) if hsz > 0 => {
                    warmed += 1;
                    bytes = bytes.saturating_add(hsz);
                }
                _ => {}
            }
        } else {
            // RAM-only prefetch (strictly capped to prevent OOM on multi-GB cold files)
            match &spec {
                TierSpec::Pack { pack_id, .. } => {
                    if let Ok(s3_key) = s3.volume_pack_key(fs.storage_id(), pack_id) {
                        let ok = if fs.cache.is_cached_in_ram(&s3_key) {
                            true
                        } else if let Ok(pack_data) = s3.get_object(&fs.vol_id, &s3_key).await {
                            fs.cache.insert_pack_async(s3_key, pack_data).await;
                            true
                        } else {
                            false
                        };
                        if ok {
                            warmed += 1;
                            bytes = bytes.saturating_add(sz);
                        }
                    }
                }
                TierSpec::External { bucket, key, .. } if sz <= MAX_WARMUP_RAM_OBJECT => {
                    if let Ok(data) = s3.get_range_external(&fs.vol_id, bucket, key, 0, sz).await {
                        let cache_key = format!("ext://{}/{}", bucket, key);
                        fs.cache.insert_pack_async(cache_key, data).await;
                        warmed += 1;
                        bytes = bytes.saturating_add(sz);
                    }
                }
                _ => {}
            }
        }
        let pct = (((idx + 1) * 100) / total) as u64;
        fs.warmup_progress_pct.store(pct, Ordering::Relaxed);
    }
    fs.warmup_progress_pct.store(100, Ordering::Relaxed);
    Ok((warmed, bytes))
}

fn collect_cold_stubs_confined(data_root: &Path, clean_sub: &Path) -> Vec<(PathBuf, TierSpec)> {
    let mut out = Vec::new();
    let Ok(start_fd) = sys::open_subpath_confined(
        data_root,
        clean_sub,
        libc::O_RDONLY | libc::O_DIRECTORY,
    ) else {
        // Also support warming a single cold file path
        if let Ok(file_fd) = sys::open_subpath_confined(
            data_root,
            clean_sub,
            sys::O_PATH_FLAG | libc::O_NOFOLLOW,
        ) {
            if let Ok(st) = sys::fstat_empty_path(file_fd.as_raw_fd()) {
                if (st.st_mode & libc::S_IFMT) == libc::S_IFREG && st.st_size == 0 {
                    let cname = CString::new(XATTR_TIER).unwrap();
                    if let Ok(raw) = sys::getxattr_fd(file_fd.as_raw_fd(), &cname) {
                        if let Ok(spec) = TierSpec::decode(&String::from_utf8_lossy(&raw)) {
                            out.push((clean_sub.to_path_buf(), spec));
                        }
                    }
                }
            }
        }
        return out;
    };

    let cname = CString::new(XATTR_TIER).unwrap();
    let mut stack: Vec<(OwnedFd, PathBuf, usize)> = vec![(start_fd, clean_sub.to_path_buf(), 0)];
    while let Some((dir_fd, rel_dir, depth)) = stack.pop() {
        for entry_name in read_dir_names(dir_fd.as_raw_fd()) {
            let bytes = entry_name.to_bytes();
            if bytes.starts_with(b".arc_tmp.") {
                continue;
            }
            let Ok(st) = sys::fstatat_nofollow(dir_fd.as_raw_fd(), &entry_name) else {
                continue;
            };
            let ftype = st.st_mode & libc::S_IFMT;
            let name_str = String::from_utf8_lossy(bytes).into_owned();
            let child_rel = if rel_dir.as_os_str().is_empty() {
                PathBuf::from(&name_str)
            } else {
                rel_dir.join(&name_str)
            };
            if ftype == libc::S_IFDIR {
                if depth + 1 >= MAX_WALK_DEPTH {
                    continue;
                }
                if let Ok(sub_fd) = sys::openat2_no_symlinks_owned(
                    dir_fd.as_raw_fd(),
                    &entry_name,
                    (libc::O_RDONLY | libc::O_DIRECTORY) as u64,
                    0,
                ) {
                    stack.push((sub_fd, child_rel, depth + 1));
                }
            } else if ftype == libc::S_IFREG && st.st_size == 0 {
                if let Ok(cfd) = sys::openat2_no_symlinks_owned(
                    dir_fd.as_raw_fd(),
                    &entry_name,
                    (sys::O_PATH_FLAG | libc::O_NOFOLLOW) as u64,
                    0,
                ) {
                    if let Ok(raw) = sys::getxattr_fd(cfd.as_raw_fd(), &cname) {
                        if let Ok(spec) = TierSpec::decode(&String::from_utf8_lossy(&raw)) {
                            out.push((child_rel, spec));
                        }
                    }
                }
            }
        }
    }
    out
}

/// Controller-side S3 Blob GC (immediate mode for unit/integration tests).
pub async fn run_controller_blob_gc(paths: &PoolPaths, s3: &S3Client) -> Result<usize> {
    run_controller_blob_gc_with_grace(paths, s3, 0).await
}

/// Controller-side S3 Blob GC (atomic orphan inflight claim + two-phase grace period on ref_deltas fold).
pub async fn run_controller_blob_gc_with_grace(
    paths: &PoolPaths,
    s3: &S3Client,
    grace_secs: u64,
) -> Result<usize> {
    let paths_c = paths.clone();
    let vol_ids: Vec<String> = tokio::task::spawn_blocking(move || {
        let blobs_root = paths_c.blobs_dir();
        let mut ids = Vec::new();
        if let Ok(rd) = std::fs::read_dir(&blobs_root) {
            for ent in rd.flatten() {
                if ent.path().is_dir() {
                    let vid = ent.file_name().to_string_lossy().into_owned();
                    if validate_vol_id(&vid).is_ok() {
                        ids.push(vid);
                    }
                }
            }
        }
        ids
    })
    .await?;

    let mut deleted = 0usize;
    for vol_id in vol_ids {
        // 1. Clean aged orphan inflight uploads (> 1 hour without committed .meta) via atomic claim
        let p_orph = paths.clone();
        let v_orph = vol_id.clone();
        let orphans = tokio::task::spawn_blocking(move || {
            let ledger = BlobLedger::new(p_orph);
            ledger
                .find_orphan_inflight(&v_orph, ORPHAN_INFLIGHT_GRACE_SECS)
                .unwrap_or_default()
        })
        .await?;
        let mut all_orphans_cleared = true;
        for (blob_id, s3_key) in orphans {
            let p_claim = paths.clone();
            let v_claim = vol_id.clone();
            let b_claim = blob_id.clone();
            let claimed = tokio::task::spawn_blocking(move || {
                BlobLedger::new(p_claim)
                    .claim_orphan_inflight_for_reap(&v_claim, &b_claim)
                    .unwrap_or(false)
            })
            .await?;
            if !claimed {
                continue;
            }
            match s3.delete_object(&s3_key).await {
                Ok(()) => {
                    let p_rm = paths.clone();
                    let v_rm = vol_id.clone();
                    let b_rm = blob_id.clone();
                    let _ = tokio::task::spawn_blocking(move || {
                        let _ = BlobLedger::new(p_rm).remove_inflight(&v_rm, &b_rm);
                    })
                    .await;
                    deleted += 1;
                }
                Err(e) => {
                    all_orphans_cleared = false;
                    tracing::warn!(vol_id, key = %s3_key, error = %e, "orphan inflight S3 delete failed");
                }
            }
        }
        if all_orphans_cleared {
            let p_leg = paths.clone();
            let v_leg = vol_id.clone();
            let _ = tokio::task::spawn_blocking(move || {
                let ledger = BlobLedger::new(p_leg.clone());
                if let Ok(lp) = p_leg.volume_inflight_log(&v_leg) {
                    if lp.exists() {
                        let age = std::fs::metadata(&lp)
                            .ok()
                            .and_then(|m| m.modified().ok())
                            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                            .map(|d| now_secs().saturating_sub(d.as_secs()))
                            .unwrap_or(0);
                        if age >= ORPHAN_INFLIGHT_GRACE_SECS {
                            let _ = ledger.remove_legacy_inflight_log(&v_leg);
                        }
                    }
                }
            })
            .await;
        }

        // 2. Delete managed S3 blobs whose net live_ref_bytes <= 0 (with optional two-phase grace period)
        let p_fold = paths.clone();
        let v_fold = vol_id.clone();
        let folded = tokio::task::spawn_blocking(move || {
            let ledger = BlobLedger::new(p_fold);
            ledger.fold_volume_blobs(&v_fold)
        })
        .await?;
        let folded = match folded {
            Ok(f) => f,
            Err(e) => {
                tracing::warn!(vol_id, error = %e, "skipping S3 blob GC for volume due to ledger fold error");
                continue;
            }
        };
        for (meta, live_bytes) in folded {
            if live_bytes <= 0 {
                let p_gr = paths.clone();
                let v_gr = vol_id.clone();
                let b_gr = meta.blob_id.clone();
                let ready = tokio::task::spawn_blocking(move || {
                    BlobLedger::new(p_gr)
                        .check_or_mark_gc_grace(&v_gr, &b_gr, grace_secs)
                        .unwrap_or(false)
                })
                .await?;
                if !ready {
                    continue;
                }
                if let Err(e) = s3.delete_object(&meta.s3_key).await {
                    tracing::warn!(vol_id, key = %meta.s3_key, error = %e, "S3 GC delete failed");
                } else {
                    let p_rm = paths.clone();
                    let v_rm = vol_id.clone();
                    let b_rm = meta.blob_id.clone();
                    let _ = tokio::task::spawn_blocking(move || {
                        let ledger = BlobLedger::new(p_rm);
                        let _ = ledger.remove_meta(&v_rm, &b_rm);
                        ledger.clear_gc_grace(&v_rm, &b_rm);
                    })
                    .await;
                    deleted += 1;
                }
            } else if grace_secs > 0 {
                let p_cl = paths.clone();
                let v_cl = vol_id.clone();
                let b_cl = meta.blob_id.clone();
                let _ = tokio::task::spawn_blocking(move || {
                    BlobLedger::new(p_cl).clear_gc_grace(&v_cl, &b_cl);
                })
                .await;
            }
        }
    }
    Ok(deleted)
}

/// Returns `Ok(true)` if `storage_id` is referenced by any live volume (excluding `exclude_live_vol_id`)
/// or any `.vol_trash` entry (excluding `exclude_trash_path`).
/// Fails closed (`Err`) on any directory read or `.meta.json` parse error so transient GPFS I/O errors
/// can NEVER trigger premature deletion of a shared S3 prefix!
pub(crate) fn is_storage_id_shared(
    paths: &PoolPaths,
    storage_id: &str,
    exclude_live_vol_id: Option<&str>,
    exclude_trash_path: Option<&Path>,
) -> Result<bool> {
    // 1. Check all live volumes
    let vol_dir = paths.volumes_dir();
    if vol_dir.exists() {
        for ent in std::fs::read_dir(&vol_dir)? {
            let ent = ent?;
            let p = ent.path();
            if !p.is_dir() {
                continue;
            }
            let vid = ent.file_name().to_string_lossy().into_owned();
            if exclude_live_vol_id == Some(vid.as_str()) {
                continue;
            }
            if vid == storage_id {
                return Ok(true);
            }
            let meta_path = p.join(".meta.json");
            match arcio_common::VolumeMeta::load(&meta_path) {
                Ok(m) => {
                    if m.storage_id() == storage_id {
                        return Ok(true);
                    }
                }
                Err(e) => {
                    // Fail closed if an existing live volume's .meta.json is temporarily unreadable
                    if meta_path.exists() {
                        return Err(anyhow::anyhow!(
                            "cannot verify storage_id ownership of live volume '{}': {}",
                            vid,
                            e
                        ));
                    }
                }
            }
        }
    }
    // 2. Check all .vol_trash entries
    let vt_dir = paths.vol_trash_dir();
    if vt_dir.exists() {
        for ent in std::fs::read_dir(&vt_dir)? {
            let ent = ent?;
            let p = ent.path();
            if !p.is_dir() || exclude_trash_path == Some(p.as_path()) {
                continue;
            }
            let meta_path = p.join(".meta.json");
            match arcio_common::VolumeMeta::load(&meta_path) {
                Ok(m) => {
                    if m.storage_id() == storage_id {
                        return Ok(true);
                    }
                }
                Err(e) => {
                    if meta_path.exists() {
                        return Err(anyhow::anyhow!(
                            "cannot verify storage_id ownership of trashed volume '{}': {}",
                            p.display(),
                            e
                        ));
                    }
                    if let Some((tvid, _)) =
                        parse_vol_trash_dirname(&ent.file_name().to_string_lossy())
                    {
                        if tvid == storage_id {
                            return Ok(true);
                        }
                    }
                }
            }
        }
    }
    Ok(false)
}

/// Emit negative ref deltas to `BlobLedger` for all unique cold stub inodes under `vol_dir` (`data/` and `.trash/`),
/// deduplicating hardlinks by `(st_dev, st_ino)` and stripping `user.arc.tier` so partial-failure retries are idempotent!
pub(crate) fn release_volume_stub_refs(
    paths: &PoolPaths,
    storage_id: &str,
    vol_dir: &Path,
) -> Result<()> {
    let ledger = BlobLedger::new(paths.clone());
    let cname = CString::new(XATTR_TIER).unwrap();
    let mut seen_inodes: HashSet<(u64, u64)> = HashSet::new();

    for sub in ["data", ".trash"] {
        let root = vol_dir.join(sub);
        if !root.exists() {
            continue;
        }
        let stubs = collect_cold_stubs_confined(&root, Path::new(""));
        for (rel_path, spec) in stubs {
            let Ok(fd) = sys::open_subpath_confined(
                &root,
                &rel_path,
                sys::O_PATH_FLAG | libc::O_NOFOLLOW,
            ) else {
                continue;
            };
            let Ok(st) = sys::fstat_empty_path(fd.as_raw_fd()) else {
                continue;
            };
            let key = (sys::stat_dev(&st), sys::stat_ino(&st));
            if !seen_inodes.insert(key) {
                continue;
            }
            // Re-verify tier xattr is still present on the inode before decrementing
            if sys::getxattr_fd(fd.as_raw_fd(), &cname).is_err() {
                continue;
            }
            match spec {
                TierSpec::Pack { pack_id, len, .. } => {
                    ledger.append_ref_delta(storage_id, "controller", &pack_id, -(len as i64))?;
                    let _ = sys::removexattr_fd(fd.as_raw_fd(), &cname);
                }
                TierSpec::Large { blob_id, sz, .. } => {
                    ledger.append_ref_delta(storage_id, "controller", &blob_id, -(sz as i64))?;
                    let _ = sys::removexattr_fd(fd.as_raw_fd(), &cname);
                }
                TierSpec::External { .. } => {}
            }
        }
    }
    Ok(())
}

/// Remove `data/` and `.trash/` inside a volume directory while preserving `.meta.json` so that
/// if local removal fails (e.g. `EACCES` on non-root controller), S3 is NOT prematurely wiped and
/// subsequent retries still know `storage_id` and retention metadata.
pub(crate) fn remove_volume_payload_dirs(vol_dir: &Path) -> Result<()> {
    for sub in ["data", ".trash"] {
        let p = vol_dir.join(sub);
        if p.exists() {
            std::fs::remove_dir_all(&p)?;
        }
    }
    Ok(())
}

/// Controller-side expired `.vol_trash` reaper:
/// 1. Checks `is_storage_id_shared` fail-closed.
/// 2. Removes local `data/` + `.trash/` BEFORE deleting S3 prefix (preserving `.meta.json` until S3 succeeds)
///    so non-root `EACCES` never wipes S3 prematurely and S3 failures remain resumable!
pub async fn run_controller_vol_trash_reaper(
    paths: &PoolPaths,
    s3: Option<&S3Client>,
) -> Result<usize> {
    let paths_c = paths.clone();
    let now = now_secs();
    let expired: Vec<(String, String, PathBuf)> = tokio::task::spawn_blocking(move || {
        let vt_dir = paths_c.vol_trash_dir();
        let mut out = Vec::new();
        if let Ok(rd) = std::fs::read_dir(&vt_dir) {
            for ent in rd.flatten() {
                let p = ent.path();
                if !p.is_dir() {
                    continue;
                }
                let name = ent.file_name().to_string_lossy().into_owned();
                let Some((vol_id, deleted_ts)) = parse_vol_trash_dirname(&name) else {
                    continue;
                };
                if validate_vol_id(vol_id).is_err() {
                    continue;
                }
                let meta = arcio_common::VolumeMeta::load(&p.join(".meta.json")).ok();
                let storage_id = meta
                    .as_ref()
                    .map(|m| m.storage_id().to_string())
                    .unwrap_or_else(|| vol_id.to_string());
                let retain_days = meta.as_ref().map(|m| m.vol_trash_days).unwrap_or(7);
                let retain_secs = retain_days.saturating_mul(86400);
                if now.saturating_sub(deleted_ts) >= retain_secs {
                    out.push((vol_id.to_string(), storage_id, p));
                }
            }
        }
        out
    })
    .await?;

    let mut purged = 0usize;
    for (vol_id, storage_id, p) in expired {
        let p_chk = paths.clone();
        let sid_chk = storage_id.clone();
        let path_chk = p.clone();
        let shared = match tokio::task::spawn_blocking(move || {
            is_storage_id_shared(&p_chk, &sid_chk, None, Some(&path_chk))
        })
        .await?
        {
            Ok(s) => s,
            Err(e) => {
                tracing::warn!(
                    vol_id,
                    storage_id,
                    error = %e,
                    "deferring .vol_trash purge because storage_id sharing check failed"
                );
                continue;
            }
        };

        if shared {
            // S3 prefix & ledger belong to another active/trashed volume; release stub refs only
            let p_rel = paths.clone();
            let sid_rel = storage_id.clone();
            let p_rm = p.clone();
            let res = tokio::task::spawn_blocking(move || -> Result<()> {
                release_volume_stub_refs(&p_rel, &sid_rel, &p_rm)?;
                std::fs::remove_dir_all(&p_rm)?;
                Ok(())
            })
            .await?;
            match res {
                Ok(()) => {
                    purged += 1;
                    tracing::info!(
                        vol_id,
                        storage_id,
                        "purged expired .vol_trash entry without wiping shared S3 prefix"
                    );
                }
                Err(e) => {
                    tracing::warn!(
                        vol_id,
                        storage_id,
                        path = %p.display(),
                        error = %e,
                        "failed to purge shared .vol_trash entry"
                    );
                }
            }
            continue;
        }

        // Step 1: Remove local payload dirs (`data/` and `.trash/`) FIRST while keeping `.meta.json`
        let p_pay = p.clone();
        if let Err(e) =
            tokio::task::spawn_blocking(move || remove_volume_payload_dirs(&p_pay)).await?
        {
            tracing::warn!(
                vol_id,
                storage_id,
                path = %p.display(),
                error = %e,
                "deferring .vol_trash purge because local payload removal failed"
            );
            continue;
        }

        // Step 2: Delete S3 prefix (if this fails, `.meta.json` still exists for clean retry)
        if let Some(s3c) = s3 {
            if let Err(e) = s3c.delete_volume_prefix(&storage_id).await {
                tracing::warn!(vol_id, storage_id, error = %e, "deferring .vol_trash purge because S3 prefix deletion failed");
                continue;
            }
        }

        // Step 3: Remove local blob ledger dir and outer `.vol_trash` dir (including `.meta.json`)
        let paths_rm = paths.clone();
        let sid_rm = storage_id.clone();
        let p_fin = p.clone();
        let res = tokio::task::spawn_blocking(move || -> Result<()> {
            if let Ok(bdir) = paths_rm.volume_blobs_dir(&sid_rm) {
                if bdir.exists() {
                    std::fs::remove_dir_all(bdir)?;
                }
            }
            std::fs::remove_dir_all(&p_fin)?;
            Ok(())
        })
        .await?;
        match res {
            Ok(()) => {
                purged += 1;
                tracing::info!(vol_id, storage_id, "purged expired volume from .vol_trash and S3");
            }
            Err(e) => {
                tracing::warn!(
                    vol_id,
                    storage_id,
                    path = %p.display(),
                    error = %e,
                    "failed to finalize .vol_trash directory removal"
                );
            }
        }
    }
    Ok(purged)
}

/// Parse `<vol_id>_<unix_ts>_<6hex>` or legacy `<vol_id>_<unix_ts>` safely.
/// Checks the 3-segment format first so all-digit 6-hex suffixes (e.g. `049218`) are never misparsed as timestamps.
pub fn parse_vol_trash_dirname(name: &str) -> Option<(&str, u64)> {
    let (left, tail) = name.rsplit_once('_')?;
    if tail.len() == 6 && tail.bytes().all(|b| b.is_ascii_hexdigit()) {
        if let Some((vol_id, ts_str)) = left.rsplit_once('_') {
            if let Ok(ts) = ts_str.parse::<u64>() {
                if !vol_id.is_empty() {
                    return Some((vol_id, ts));
                }
            }
        }
    }
    if let Ok(ts) = tail.parse::<u64>() {
        if !left.is_empty() {
            return Some((left, ts));
        }
    }
    None
}

fn is_fd_pinned(fd: RawFd) -> bool {
    let cname = CString::new(XATTR_PIN).unwrap();
    matches!(sys::getxattr_fd(fd, &cname), Ok(v) if v == b"1")
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[cfg(test)]
mod tests {
    use super::*;
    use arcio_common::VolumeMeta;

    #[test]
    fn test_parse_vol_trash_dirname() {
        assert_eq!(
            parse_vol_trash_dirname("ns-pvc-1_1700000000"),
            Some(("ns-pvc-1", 1700000000))
        );
        assert_eq!(
            parse_vol_trash_dirname("ns-pvc-1_1700000000_a1b2c3"),
            Some(("ns-pvc-1", 1700000000))
        );
        // All-digit 6-hex suffix must NOT be misparsed as a tiny unix timestamp
        assert_eq!(
            parse_vol_trash_dirname("team-a-pvc_1770000000_049218"),
            Some(("team-a-pvc", 1770000000))
        );
        assert_eq!(parse_vol_trash_dirname("malformed"), None);
    }

    #[test]
    fn test_is_storage_id_shared_protects_restored_and_recreated_volumes() {
        let root = std::env::temp_dir().join(format!("arcio_shared_sid_{}", Uuid::new_v4()));
        let paths = PoolPaths::new(&root);
        paths.ensure_base_dirs().unwrap();

        // Live restored volume under a new vol_id pointing to original storage_id "orig-vol"
        let live_dir = paths.volume_root("restored-vol").unwrap();
        std::fs::create_dir_all(&live_dir).unwrap();
        let mut meta = VolumeMeta::new(
            "restored-vol".into(),
            "default".into(),
            "pvc".into(),
            "pv".into(),
            7,
            "arcio/".into(),
        );
        meta.storage_id = Some("orig-vol".into());
        meta.save_atomic(&live_dir.join(".meta.json")).unwrap();

        let trash_entry = paths.vol_trash_dir().join("orig-vol_1700000000_049218");
        std::fs::create_dir_all(&trash_entry).unwrap();

        assert!(is_storage_id_shared(&paths, "orig-vol", None, Some(&trash_entry)).unwrap());
        assert!(!is_storage_id_shared(&paths, "unrelated-vol", None, Some(&trash_entry)).unwrap());
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn test_collect_candidates_confined_ignores_symlink_escape() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let root = std::env::temp_dir().join(format!("arcio_tier_test_{}", Uuid::new_v4()));
        let victim = root.join("victim_secret");
        std::fs::create_dir_all(&victim).unwrap();
        std::fs::write(victim.join("secret.bin"), vec![1u8; 65536]).unwrap();

        let paths = PoolPaths::new(root.join("pool"));
        paths.ensure_base_dirs().unwrap();
        let vol_id = "vol-tier-safe".to_string();
        let meta = VolumeMeta::new(vol_id.clone(), "default".into(), "pvc".into(), "pv".into(), 7, "arcio/".into());
        let cache = Arc::new(arcio_s3::ColdCache::new(64 * 1024 * 1024, 30, None, 0));
        let fs = ArcFs::new(
            vol_id,
            meta,
            "node-1".into(),
            paths,
            VolumePolicy {
                cool_after_secs: 1,
                pin_max_file_size: 1024,
                ..Default::default()
            },
            None,
            cache,
            rt.handle().clone(),
            None,
            None,
        )
        .unwrap();

        // Symlink inside volume pointing outside to victim directory
        std::os::unix::fs::symlink(&victim, fs.data_root.join("escape_dir")).unwrap();
        let (small, large) = collect_candidates_confined(
            &fs,
            &fs.data_root,
            false,
            &fs.policy.read().clone(),
            false,
            now_secs() + 1000,
        );
        assert!(small.is_empty());
        assert!(large.is_empty());
        let _ = std::fs::remove_dir_all(&root);
    }
}
