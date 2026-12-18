use arcio_common::{
    BlobKind, BlobLedger, BlobMeta, PoolPaths, TierSpec, VolumePolicy, XATTR_PIN, XATTR_TIER,
};
use arcio_fuse::{sys, ArcFs};
use arcio_s3::{S3Client, TarPackBuilder};
use anyhow::Result;
use chrono::Utc;
use std::collections::BTreeMap;
use std::ffi::CString;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use uuid::Uuid;

const SMALL_FILE_THRESHOLD: u64 = 16 * 1024 * 1024;
const TARGET_PACK_SIZE: usize = 64 * 1024 * 1024;

#[derive(Debug)]
struct TierCandidate {
    full_path: PathBuf,
    rel_path: String,
    size: u64,
    mtime: i64,
    mode: u32,
    _in_trash: bool,
}

/// Run one background tiering pass on a volume (called ONLY on its designated Single Tiering Owner node).
pub async fn run_volume_tiering_pass(fs: &Arc<ArcFs>) -> Result<usize> {
    let Some(ref s3) = fs.s3 else {
        return Ok(0);
    };
    let policy = fs.policy.read().clone();
    if policy.cool_after_secs == 0 && fs.quota.flash_used() <= policy.flash_quota {
        // Still tier trash files after 10 minutes even if coolAfter == disabled!
        return tier_directory_tree(fs, s3, &fs.trash_root, true, &policy, false).await;
    }

    // 1. Highest priority: tier `/.trash` files older than 10 minutes to free flash space immediately
    let mut tiered = tier_directory_tree(fs, s3, &fs.trash_root, true, &policy, false).await?;

    // 2. Normal `data/` tiering (age > coolAfter OR flash_used > flash_quota high watermark)
    let over_watermark = policy.flash_quota > 0 && fs.quota.flash_used() > policy.flash_quota;
    if policy.cool_after_secs > 0 || over_watermark {
        tiered += tier_directory_tree(fs, s3, &fs.data_root, false, &policy, over_watermark).await?;
    }
    Ok(tiered)
}

async fn tier_directory_tree(
    fs: &Arc<ArcFs>,
    s3: &Arc<S3Client>,
    base_dir: &Path,
    is_trash: bool,
    policy: &VolumePolicy,
    over_watermark: bool,
) -> Result<usize> {
    if !base_dir.exists() {
        return Ok(0);
    }
    let now = now_secs();
    let mut small_by_parent: BTreeMap<PathBuf, Vec<TierCandidate>> = BTreeMap::new();
    let mut large_files: Vec<TierCandidate> = Vec::new();

    collect_candidates(
        fs,
        base_dir,
        base_dir,
        is_trash,
        policy,
        over_watermark,
        now,
        &mut small_by_parent,
        &mut large_files,
    );

    let mut total_tiered = 0usize;

    // Pack same-directory small files (< 16MiB) in natural filename order into uncompressed 64MiB .tar
    for (_parent_dir, mut cands) in small_by_parent {
        cands.sort_by(|a, b| a.rel_path.cmp(&b.rel_path));
        let mut batch: Vec<TierCandidate> = Vec::new();
        let mut batch_bytes = 0usize;
        for c in cands {
            if !batch.is_empty() && batch_bytes + (c.size as usize) > TARGET_PACK_SIZE {
                total_tiered += pack_and_stub_batch(fs, s3, &batch).await.unwrap_or(0);
                batch.clear();
                batch_bytes = 0;
            }
            batch_bytes += c.size as usize;
            batch.push(c);
        }
        if !batch.is_empty() {
            total_tiered += pack_and_stub_batch(fs, s3, &batch).await.unwrap_or(0);
        }
    }

    // Upload large cold files (>= 16MiB) directly as multipart S3 objects
    for lc in large_files {
        if tier_single_large(fs, s3, &lc).await.unwrap_or(false) {
            total_tiered += 1;
        }
    }
    Ok(total_tiered)
}

#[allow(clippy::too_many_arguments)]
fn collect_candidates(
    fs: &Arc<ArcFs>,
    root: &Path,
    dir: &Path,
    is_trash: bool,
    policy: &VolumePolicy,
    over_watermark: bool,
    now: u64,
    small_by_parent: &mut BTreeMap<PathBuf, Vec<TierCandidate>>,
    large_files: &mut Vec<TierCandidate>,
) {
    // Check directory-level pin
    if !is_trash && is_path_pinned(dir) {
        return;
    }
    let Ok(rd) = std::fs::read_dir(dir) else {
        return;
    };
    for ent in rd.flatten() {
        let p = ent.path();
        let fname = ent.file_name();
        let fs_name = fname.to_string_lossy();
        if fs_name.starts_with(".arc_tmp.") {
            continue;
        }
        let Ok(meta) = std::fs::symlink_metadata(&p) else {
            continue;
        };
        if meta.is_dir() {
            collect_candidates(
                fs,
                root,
                &p,
                is_trash,
                policy,
                over_watermark,
                now,
                small_by_parent,
                large_files,
            );
            continue;
        }
        if !meta.is_file() {
            continue;
        }
        use std::os::unix::fs::MetadataExt;
        let size = meta.len();
        // Never tier 0-byte empty files or already-tiered stubs (st_size == 0)
        if size == 0 {
            continue;
        }
        if !is_trash && size < policy.pin_max_file_size {
            continue;
        }
        if !is_trash && is_path_pinned(&p) {
            continue;
        }
        let mtime = meta.mtime();
        let age = now.saturating_sub(mtime.max(0) as u64);
        let ino = meta.ino();

        let eligible = if is_trash {
            // Trash files tiered after 10 minutes (600s), or immediately if cool_after < 600s (tests)
            let trash_cool = policy.cool_after_secs.min(600);
            age >= trash_cool
        } else if over_watermark {
            !fs.bloom.was_accessed_within(ino, 60) && age >= 5
        } else {
            policy.cool_after_secs > 0
                && age >= policy.cool_after_secs
                && !fs.bloom.was_accessed_within(ino, policy.cool_after_secs)
        };

        if !eligible {
            continue;
        }
        let rel_path = p
            .strip_prefix(root)
            .unwrap_or(&p)
            .to_string_lossy()
            .into_owned();
        let cand = TierCandidate {
            full_path: p,
            rel_path,
            size,
            mtime,
            mode: meta.mode(),
            _in_trash: is_trash,
        };
        if size < SMALL_FILE_THRESHOLD {
            small_by_parent
                .entry(dir.to_path_buf())
                .or_default()
                .push(cand);
        } else {
            large_files.push(cand);
        }
    }
}

async fn pack_and_stub_batch(
    fs: &Arc<ArcFs>,
    s3: &Arc<S3Client>,
    batch: &[TierCandidate],
) -> Result<usize> {
    let mut builder = TarPackBuilder::with_capacity(
        batch.iter().map(|c| c.size as usize + 1024).sum::<usize>() + 2048,
    );
    let mut packed: Vec<(&TierCandidate, arcio_s3::PackEntryMeta)> = Vec::new();
    let mut total_payload_bytes = 0i64;

    for c in batch {
        if let Ok(data) = tokio::fs::read(&c.full_path).await {
            if data.len() as u64 != c.size {
                continue;
            }
            let pm = builder.add_file(&c.rel_path, &data, c.mode, c.mtime.max(0) as u64);
            total_payload_bytes += pm.len as i64;
            packed.push((c, pm));
        }
    }
    if packed.is_empty() {
        return Ok(0);
    }

    let ym = Utc::now().format("%Y-%m").to_string();
    let pack_id = format!("{}/p_{}.tar", ym, &Uuid::new_v4().simple().to_string()[..12]);
    let s3_key = s3.volume_pack_key(&fs.vol_id, &pack_id);
    let (tar_bytes, _) = builder.finish();

    // 1. Pre-register inflight upload
    fs.ledger.record_inflight(&fs.vol_id, &pack_id, &s3_key)?;
    // 2. Upload uncompressed .tar to S3
    s3.put_object(&fs.vol_id, &s3_key, tar_bytes).await?;
    // 3. Commit 64B-style BlobMeta
    let meta = BlobMeta {
        blob_id: pack_id.clone(),
        s3_key: s3_key.clone(),
        kind: BlobKind::Pack,
        total_bytes: total_payload_bytes,
        created_at_secs: now_secs(),
        member_paths: packed.iter().map(|(c, _)| c.rel_path.clone()).collect(),
    };
    fs.ledger.write_meta(&fs.vol_id, &meta)?;
    fs.ledger.clear_inflight(&fs.vol_id)?;

    // 4. For each member: acquire non-blocking F_OFD_SETLK write lock, verify (mtime, size) unchanged
    //    (explicitly ignoring ctime), write user.arc.tier, and ftruncate(fd, 0)
    let mut stubbed = 0usize;
    let cname = CString::new(XATTR_TIER).unwrap();
    for (c, pm) in packed {
        let Ok(cpath) = CString::new(c.full_path.to_string_lossy().as_bytes()) else {
            continue;
        };
        let fd = unsafe { libc::open(cpath.as_ptr(), libc::O_RDWR | libc::O_NOFOLLOW | libc::O_CLOEXEC) };
        if fd < 0 {
            let _ = fs
                .ledger
                .append_ref_delta(&fs.vol_id, &fs.node_name, &pack_id, -(pm.len as i64));
            continue;
        }
        let locked = sys::try_ofd_lock(fd, libc::F_WRLCK as i16).is_ok();
        let unchanged = sys::fstat_empty_path(fd)
            .map(|st| st.st_size as u64 == c.size && st.st_mtime as i64 == c.mtime)
            .unwrap_or(false);

        if locked && unchanged {
            let spec = TierSpec::Pack {
                pack_id: pack_id.clone(),
                off: pm.off,
                len: pm.len,
                sz: c.size,
                xxh3: pm.xxh3,
            };
            let encoded = spec.encode();
            if sys::setxattr_fd(fd, &cname, encoded.as_bytes(), 0).is_ok() {
                if unsafe { libc::ftruncate(fd, 0) } == 0 {
                    // Preserve original mtime after ftruncate
                    let times = [
                        libc::timespec {
                            tv_sec: 0,
                            tv_nsec: libc::UTIME_OMIT,
                        },
                        libc::timespec {
                            tv_sec: c.mtime as _,
                            tv_nsec: 0,
                        },
                    ];
                    let _ = unsafe { libc::futimens(fd, times.as_ptr()) };
                    fs.quota.add_flash(-(c.size as i64));
                    fs.quota.add_s3(c.size as i64);
                    stubbed += 1;
                    unsafe { libc::close(fd) };
                    continue;
                }
            }
        }
        // Skipped due to concurrent open/modification -> record negative ref_delta so GC cleans unused bytes
        let _ = fs
            .ledger
            .append_ref_delta(&fs.vol_id, &fs.node_name, &pack_id, -(pm.len as i64));
        unsafe { libc::close(fd) };
    }
    if stubbed > 0 {
        tracing::info!(vol_id = %fs.vol_id, pack = %pack_id, files = stubbed, "tiered cold small files to S3 .tar pack");
    }
    Ok(stubbed)
}

async fn tier_single_large(fs: &Arc<ArcFs>, s3: &Arc<S3Client>, c: &TierCandidate) -> Result<bool> {
    let blob_id = format!("l_{}", &Uuid::new_v4().simple().to_string()[..12]);
    let s3_key = s3.volume_large_key(&fs.vol_id, &blob_id);

    fs.ledger.record_inflight(&fs.vol_id, &blob_id, &s3_key)?;
    let xxh3 = s3
        .put_large_file(&fs.vol_id, &s3_key, &c.full_path, c.size)
        .await?;
    let meta = BlobMeta {
        blob_id: blob_id.clone(),
        s3_key: s3_key.clone(),
        kind: BlobKind::Large,
        total_bytes: c.size as i64,
        created_at_secs: now_secs(),
        member_paths: vec![c.rel_path.clone()],
    };
    fs.ledger.write_meta(&fs.vol_id, &meta)?;
    fs.ledger.clear_inflight(&fs.vol_id)?;

    let cpath = CString::new(c.full_path.to_string_lossy().as_bytes())?;
    let fd = unsafe { libc::open(cpath.as_ptr(), libc::O_RDWR | libc::O_NOFOLLOW | libc::O_CLOEXEC) };
    if fd < 0 {
        let _ = fs
            .ledger
            .append_ref_delta(&fs.vol_id, &fs.node_name, &blob_id, -(c.size as i64));
        return Ok(false);
    }
    let locked = sys::try_ofd_lock(fd, libc::F_WRLCK as i16).is_ok();
    let unchanged = sys::fstat_empty_path(fd)
        .map(|st| st.st_size as u64 == c.size && st.st_mtime as i64 == c.mtime)
        .unwrap_or(false);

    if locked && unchanged {
        let spec = TierSpec::Large {
            blob_id: blob_id.clone(),
            sz: c.size,
            xxh3,
        };
        let cname = CString::new(XATTR_TIER).unwrap();
        if sys::setxattr_fd(fd, &cname, spec.encode().as_bytes(), 0).is_ok()
            && unsafe { libc::ftruncate(fd, 0) } == 0
        {
            let times = [
                libc::timespec {
                    tv_sec: 0,
                    tv_nsec: libc::UTIME_OMIT,
                },
                libc::timespec {
                    tv_sec: c.mtime as _,
                    tv_nsec: 0,
                },
            ];
            let _ = unsafe { libc::futimens(fd, times.as_ptr()) };
            fs.quota.add_flash(-(c.size as i64));
            fs.quota.add_s3(c.size as i64);
            unsafe { libc::close(fd) };
            tracing::info!(vol_id = %fs.vol_id, blob = %blob_id, size = c.size, "tiered large file to S3");
            return Ok(true);
        }
    }
    let _ = fs
        .ledger
        .append_ref_delta(&fs.vol_id, &fs.node_name, &blob_id, -(c.size as i64));
    unsafe { libc::close(fd) };
    Ok(false)
}

/// Concurrent warmup of cold stubs under `<vol>/data/<subpath>` back to flash (or L1 RAM cache)
pub async fn run_volume_warmup(
    fs: Arc<ArcFs>,
    subpath: &str,
    to_flash: bool,
) -> Result<(usize, u64)> {
    let Some(ref s3) = fs.s3 else {
        return Ok((0, 0));
    };
    let clean = subpath.trim_start_matches('/');
    let root = if clean.is_empty() {
        fs.data_root.clone()
    } else {
        fs.data_root.join(clean)
    };
    if !root.exists() {
        return Ok((0, 0));
    }

    let mut cold_files: Vec<(PathBuf, TierSpec)> = Vec::new();
    collect_cold_stubs(&root, &mut cold_files);
    let total = cold_files.len();
    if total == 0 {
        fs.warmup_progress_pct.store(100, Ordering::Relaxed);
        return Ok((0, 0));
    }

    fs.warmup_progress_pct.store(0, Ordering::Relaxed);
    let mut warmed = 0usize;
    let mut bytes = 0u64;
    let cname = CString::new(XATTR_TIER).unwrap();

    for (idx, (path, spec)) in cold_files.into_iter().enumerate() {
        let sz = spec.logical_size();
        match &spec {
            TierSpec::Pack { pack_id, off, len, .. } => {
                let s3_key = s3.volume_pack_key(&fs.vol_id, pack_id);
                if !fs.cache.is_cached_in_ram(&s3_key) {
                    if let Ok(pack_data) = s3.get_object(&fs.vol_id, &s3_key).await {
                        fs.cache.insert_pack(s3_key.clone(), pack_data);
                    }
                }
                if to_flash {
                    if let Some((data, _)) = fs.cache.get_slice(&s3_key, *off, *len) {
                        if hydrate_path_from_bytes(&path, &data, &cname).is_ok() {
                            if let Some(bid) = spec.managed_blob_id() {
                                let _ = fs.ledger.append_ref_delta(
                                    &fs.vol_id,
                                    &fs.node_name,
                                    bid,
                                    -(spec.ref_len() as i64),
                                );
                            }
                            fs.quota.add_s3(-(sz as i64));
                            fs.quota.add_flash(sz as i64);
                            warmed += 1;
                            bytes += sz;
                        }
                    }
                } else {
                    warmed += 1;
                    bytes += sz;
                }
            }
            TierSpec::Large { blob_id, .. } => {
                let s3_key = s3.volume_large_key(&fs.vol_id, blob_id);
                if let Ok(data) = s3.get_range(&fs.vol_id, &s3_key, 0, sz).await {
                    if to_flash && hydrate_path_from_bytes(&path, &data, &cname).is_ok() {
                        let _ = fs.ledger.append_ref_delta(
                            &fs.vol_id,
                            &fs.node_name,
                            blob_id,
                            -(sz as i64),
                        );
                        fs.quota.add_s3(-(sz as i64));
                        fs.quota.add_flash(sz as i64);
                    }
                    warmed += 1;
                    bytes += sz;
                }
            }
            TierSpec::External { bucket, key, .. } => {
                if let Ok(data) = s3.get_range_external(&fs.vol_id, bucket, key, 0, sz).await {
                    let cache_key = format!("ext://{}/{}", bucket, key);
                    fs.cache.insert_pack(cache_key, data);
                    warmed += 1;
                    bytes += sz;
                }
            }
        }
        let pct = (((idx + 1) * 100) / total) as u64;
        fs.warmup_progress_pct.store(pct, Ordering::Relaxed);
    }
    fs.warmup_progress_pct.store(100, Ordering::Relaxed);
    Ok((warmed, bytes))
}

fn hydrate_path_from_bytes(path: &Path, data: &[u8], tier_xattr: &CString) -> Result<()> {
    let parent = path.parent().ok_or_else(|| anyhow::anyhow!("no parent"))?;
    let meta = std::fs::symlink_metadata(path)?;
    use std::os::unix::fs::MetadataExt;
    let tmp = parent.join(format!(".arc_tmp.{}", Uuid::new_v4().simple()));
    std::fs::write(&tmp, data)?;
    if let Ok(ctmp) = CString::new(tmp.to_string_lossy().as_bytes()) {
        unsafe {
            libc::chown(ctmp.as_ptr(), meta.uid(), meta.gid());
            libc::chmod(ctmp.as_ptr(), (meta.mode() & 0o7777) as libc::mode_t);
        }
    }
    std::fs::rename(&tmp, path)?;
    if let Ok(cp) = CString::new(path.to_string_lossy().as_bytes()) {
        let fd = unsafe { libc::open(cp.as_ptr(), sys::O_PATH_FLAG | libc::O_NOFOLLOW | libc::O_CLOEXEC) };
        if fd >= 0 {
            let _ = sys::removexattr_fd(fd, tier_xattr);
            unsafe { libc::close(fd) };
        }
    }
    Ok(())
}

fn collect_cold_stubs(dir: &Path, out: &mut Vec<(PathBuf, TierSpec)>) {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return;
    };
    let cname = CString::new(XATTR_TIER).unwrap();
    for ent in rd.flatten() {
        let p = ent.path();
        let Ok(meta) = std::fs::symlink_metadata(&p) else {
            continue;
        };
        if meta.is_dir() {
            collect_cold_stubs(&p, out);
        } else if meta.is_file() && meta.len() == 0 {
            if let Ok(cp) = CString::new(p.to_string_lossy().as_bytes()) {
                let fd = unsafe { libc::open(cp.as_ptr(), sys::O_PATH_FLAG | libc::O_NOFOLLOW | libc::O_CLOEXEC) };
                if fd >= 0 {
                    if let Ok(raw) = sys::getxattr_fd(fd, &cname) {
                        if let Ok(spec) = TierSpec::decode(&String::from_utf8_lossy(&raw)) {
                            out.push((p, spec));
                        }
                    }
                    unsafe { libc::close(fd) };
                }
            }
        }
    }
}

/// Controller-side S3 Blob GC (orphan inflight cleanup + ref_deltas fold delete)
pub async fn run_controller_blob_gc(paths: &PoolPaths, s3: &S3Client) -> Result<usize> {
    let ledger = BlobLedger::new(paths.clone());
    let blobs_root = paths.blobs_dir();
    if !blobs_root.exists() {
        return Ok(0);
    }
    let mut deleted = 0usize;
    for ent in std::fs::read_dir(&blobs_root)?.flatten() {
        if !ent.path().is_dir() {
            continue;
        }
        let vol_id = ent.file_name().to_string_lossy().to_string();
        // 1. Delete managed S3 blobs whose net live_ref_bytes <= 0
        if let Ok(folded) = ledger.fold_volume_blobs(&vol_id) {
            for (meta, live_bytes) in folded {
                if live_bytes <= 0 {
                    if let Err(e) = s3.delete_object(&meta.s3_key).await {
                        tracing::warn!(vol_id, key = %meta.s3_key, error = %e, "S3 GC delete failed");
                    } else {
                        let _ = ledger.remove_meta(&vol_id, &meta.blob_id);
                        deleted += 1;
                    }
                }
            }
        }
    }
    Ok(deleted)
}

/// Controller-side expired `.vol_trash` reaper (deletes backing dir + S3 prefix)
pub async fn run_controller_vol_trash_reaper(paths: &PoolPaths, s3: Option<&S3Client>) -> Result<usize> {
    let vt_dir = paths.vol_trash_dir();
    if !vt_dir.exists() {
        return Ok(0);
    }
    let now = now_secs();
    let mut purged = 0usize;
    for ent in std::fs::read_dir(&vt_dir)?.flatten() {
        let p = ent.path();
        if !p.is_dir() {
            continue;
        }
        let name = ent.file_name().to_string_lossy().to_string();
        let Some((vol_id, ts_str)) = name.rsplit_once('_') else {
            continue;
        };
        let Ok(deleted_ts) = ts_str.parse::<u64>() else {
            continue;
        };
        let meta = arcio_common::VolumeMeta::load(&p.join(".meta.json")).ok();
        let retain_days = meta.as_ref().map(|m| m.vol_trash_days).unwrap_or(7);
        if now.saturating_sub(deleted_ts) >= retain_days * 86400 {
            if let Some(s3c) = s3 {
                let _ = s3c.delete_volume_prefix(vol_id).await;
            }
            let _ = std::fs::remove_dir_all(paths.volume_blobs_dir(vol_id));
            if std::fs::remove_dir_all(&p).is_ok() {
                purged += 1;
                tracing::info!(vol_id, "purged expired volume from .vol_trash and S3");
            }
        }
    }
    Ok(purged)
}

fn is_path_pinned(p: &Path) -> bool {
    let Ok(cp) = CString::new(p.to_string_lossy().as_bytes()) else {
        return false;
    };
    let fd = unsafe { libc::open(cp.as_ptr(), sys::O_PATH_FLAG | libc::O_NOFOLLOW | libc::O_CLOEXEC) };
    if fd < 0 {
        return false;
    }
    let cname = CString::new(XATTR_PIN).unwrap();
    let pinned = matches!(sys::getxattr_fd(fd, &cname), Ok(v) if v == b"1");
    unsafe { libc::close(fd) };
    pinned
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}
