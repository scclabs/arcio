use anyhow::{anyhow, bail, Result};
use arcio_common::{
    parse_duration_secs, BlobKind, BlobLedger, BlobMeta, ClusterSummary, PoolPaths,
    PvcSummaryEntry, TierSpec, VolumeMeta, XATTR_TIER,
};
use arcio_fuse::sys;
use arcio_s3::{S3Client, S3Config, TarPackBuilder};
use chrono::Utc;
use clap::{Args, Parser, Subcommand};
use std::collections::HashMap;
use std::ffi::CString;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};
use uuid::Uuid;

#[derive(Parser)]
#[command(name = "arcctl", about = "ArcIO Hybrid-Flash CSI Operations & Migration CLI")]
struct Cli {
    #[arg(long, env = "ARCIO_FLASH_ROOT", default_value = "/mnt/flash")]
    flash_root: PathBuf,
    #[command(subcommand)]
    cmd: Command,
}

#[derive(Args, Clone)]
struct S3Args {
    #[arg(long, env = "ARCIO_S3_ENDPOINT", default_value = "")]
    s3_endpoint: String,
    #[arg(long, env = "ARCIO_S3_BUCKET", default_value = "")]
    s3_bucket: String,
    #[arg(long, env = "ARCIO_S3_PREFIX", default_value = "arcio/")]
    s3_prefix: String,
    #[arg(long, env = "ARCIO_S3_REGION", default_value = "us-east-1")]
    s3_region: String,
    #[arg(long, env = "ARCIO_S3_ACCESS_KEY", default_value = "")]
    s3_access_key: String,
    #[arg(long, env = "ARCIO_S3_SECRET_KEY", default_value = "")]
    s3_secret_key: String,
}

impl S3Args {
    fn build(&self) -> Result<S3Client> {
        if self.s3_endpoint.is_empty() || self.s3_bucket.is_empty() {
            bail!("S3 endpoint and bucket must be specified via flags or ARCIO_S3_* env vars");
        }
        S3Client::new(S3Config {
            endpoint: self.s3_endpoint.clone(),
            bucket: self.s3_bucket.clone(),
            prefix: self.s3_prefix.clone(),
            region: self.s3_region.clone(),
            access_key: self.s3_access_key.clone(),
            secret_key: self.s3_secret_key.clone(),
            force_path_style: true,
            ..Default::default()
        })
    }
}

#[derive(Subcommand)]
enum Command {
    /// Hot/Cold split migration from legacy JuiceFS or POSIX directory into an ArcIO volume
    Migrate {
        /// Files with mtime older than this duration go directly into S3 .tar packs as 0-byte stubs
        #[arg(long, default_value = "7d")]
        cold_older_than: String,
        /// Source directory (e.g. old JuiceFS mountpoint)
        src_dir: PathBuf,
        /// Destination ArcIO volume_id
        vol_id: String,
        #[command(flatten)]
        s3: S3Args,
    },
    /// Zero-copy import of existing external S3 data lake objects as read-only `ext://` stubs
    ImportS3 {
        /// Source bucket name
        src_bucket: String,
        /// Source key prefix in external bucket
        src_prefix: String,
        /// Target ArcIO volume_id
        vol_id: String,
        /// Subdirectory inside volume data/
        #[arg(long, default_value = "")]
        target_subpath: String,
        #[command(flatten)]
        s3: S3Args,
    },
    /// Online non-blocking quota reconciliation for a volume (updates baseline.slot)
    QuotaReconcile {
        #[arg(long)]
        vol_id: String,
    },
    /// Restore a soft-deleted PVC from `.vol_trash` back into active `volumes/`
    PvcRestore {
        #[arg(long)]
        vol_id: String,
        #[arg(long)]
        new_vol_id: Option<String>,
    },
    /// List soft-deleted PVCs in `.vol_trash`
    PvcTrashList,
    /// Query or toggle on-demand slow-request trace on a running `arcio-node` HTTP debug endpoint
    Trace {
        #[arg(long, default_value = "http://127.0.0.1:9108")]
        node_url: String,
        #[arg(long)]
        vol_id: String,
        #[arg(long, default_value_t = 10)]
        slow_ms: u64,
        #[arg(long)]
        disable: bool,
    },
    /// Trigger warmup on a running `arcio-node` HTTP endpoint
    Warmup {
        #[arg(long, default_value = "http://127.0.0.1:9108")]
        node_url: String,
        #[arg(long)]
        vol_id: String,
        #[arg(long, default_value = "")]
        subpath: String,
        #[arg(long, default_value_t = true)]
        to_flash: bool,
    },
    /// Print cluster summary from `/mnt/flash/.arc_ctrl/stats/cluster_summary.bin`
    Info,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let paths = PoolPaths::new(&cli.flash_root);

    match cli.cmd {
        Command::Migrate {
            cold_older_than,
            src_dir,
            vol_id,
            s3,
        } => {
            let cold_secs = parse_duration_secs(&cold_older_than)?;
            let s3_client = s3.build()?;
            cmd_migrate(&paths, &s3_client, &src_dir, &vol_id, cold_secs).await
        }
        Command::ImportS3 {
            src_bucket,
            src_prefix,
            vol_id,
            target_subpath,
            s3,
        } => {
            let s3_client = s3.build()?;
            cmd_import_s3(&paths, &s3_client, &src_bucket, &src_prefix, &vol_id, &target_subpath).await
        }
        Command::QuotaReconcile { vol_id } => cmd_reconcile(&paths, &vol_id),
        Command::PvcRestore { vol_id, new_vol_id } => {
            cmd_pvc_restore(&paths, &vol_id, new_vol_id.as_deref())
        }
        Command::PvcTrashList => cmd_pvc_trash_list(&paths),
        Command::Trace {
            node_url,
            vol_id,
            slow_ms,
            disable,
        } => {
            let url = format!(
                "{}/debug/trace/{}?enable={}&slow_ms={}&limit=100",
                node_url.trim_end_matches('/'),
                vol_id,
                !disable,
                slow_ms
            );
            let txt = reqwest::get(&url).await?.text().await?;
            println!("{}", txt);
            Ok(())
        }
        Command::Warmup {
            node_url,
            vol_id,
            subpath,
            to_flash,
        } => {
            let url = format!(
                "{}/debug/warmup/{}?subpath={}&to_flash={}",
                node_url.trim_end_matches('/'),
                vol_id,
                subpath,
                to_flash
            );
            let cli = reqwest::Client::new();
            let txt = cli.post(&url).send().await?.text().await?;
            println!("{}", txt);
            Ok(())
        }
        Command::Info => {
            let sum = ClusterSummary::read(&paths.cluster_summary_path())?;
            println!("{}", serde_json::to_string_pretty(&sum)?);
            Ok(())
        }
    }
}

async fn cmd_migrate(
    paths: &PoolPaths,
    s3: &S3Client,
    src_dir: &Path,
    vol_id: &str,
    cold_older_than_secs: u64,
) -> Result<()> {
    let dst_data = paths.volume_data_dir(vol_id);
    if !dst_data.exists() {
        bail!("destination volume '{}' does not exist at {}", vol_id, dst_data.display());
    }
    let ledger = BlobLedger::new(paths.clone());
    let now = now_secs();
    let mut files = Vec::new();
    walk_files(src_dir, src_dir, &mut files)?;

    let mut hot_count = 0usize;
    let mut cold_count = 0usize;
    let mut cold_batch: Vec<(PathBuf, String, u64, u32, u64)> = Vec::new();
    let mut cold_batch_bytes = 0usize;

    for (src_path, rel_path) in files {
        let meta = std::fs::symlink_metadata(&src_path)?;
        if !meta.is_file() {
            continue;
        }
        use std::os::unix::fs::MetadataExt;
        let sz = meta.len();
        let mtime = meta.mtime().max(0) as u64;
        let age = now.saturating_sub(mtime);
        let dst_path = dst_data.join(&rel_path);
        if let Some(p) = dst_path.parent() {
            std::fs::create_dir_all(p)?;
        }

        if age < cold_older_than_secs || sz == 0 {
            std::fs::copy(&src_path, &dst_path)?;
            hot_count += 1;
        } else if sz >= 16 * 1024 * 1024 {
            // Stream large cold file directly to S3 large/ and write 0-byte stub on flash!
            let blob_id = format!("l_{}", &Uuid::new_v4().simple().to_string()[..12]);
            let s3_key = s3.volume_large_key(vol_id, &blob_id);
            ledger.record_inflight(vol_id, &blob_id, &s3_key)?;
            let xxh3 = s3.put_large_file(vol_id, &s3_key, &src_path, sz).await?;
            ledger.write_meta(
                vol_id,
                &BlobMeta {
                    blob_id: blob_id.clone(),
                    s3_key,
                    kind: BlobKind::Large,
                    total_bytes: sz as i64,
                    created_at_secs: now,
                    member_paths: vec![rel_path.clone()],
                },
            )?;
            ledger.clear_inflight(vol_id)?;
            create_cold_stub(&dst_path, &TierSpec::Large { blob_id, sz, xxh3 }, meta.mode())?;
            cold_count += 1;
        } else {
            if !cold_batch.is_empty() && cold_batch_bytes + (sz as usize) > 64 * 1024 * 1024 {
                cold_count += flush_migrate_pack(s3, &ledger, &dst_data, vol_id, &cold_batch).await?;
                cold_batch.clear();
                cold_batch_bytes = 0;
            }
            cold_batch_bytes += sz as usize;
            cold_batch.push((src_path, rel_path, sz, meta.mode(), mtime));
        }
    }
    if !cold_batch.is_empty() {
        cold_count += flush_migrate_pack(s3, &ledger, &dst_data, vol_id, &cold_batch).await?;
    }
    println!(
        "migrate complete: vol_id={} hot_files={} cold_stub_files={}",
        vol_id, hot_count, cold_count
    );
    Ok(())
}

async fn flush_migrate_pack(
    s3: &S3Client,
    ledger: &BlobLedger,
    dst_data: &Path,
    vol_id: &str,
    batch: &[(PathBuf, String, u64, u32, u64)],
) -> Result<usize> {
    let mut builder = TarPackBuilder::with_capacity(64 * 1024 * 1024);
    let mut entries = Vec::new();
    let mut total_bytes = 0i64;
    for (src, rel, _sz, mode, mtime) in batch {
        let data = tokio::fs::read(src).await?;
        let pm = builder.add_file(rel, &data, *mode, *mtime);
        total_bytes += pm.len as i64;
        entries.push((rel.clone(), *mode, pm));
    }
    let ym = Utc::now().format("%Y-%m").to_string();
    let pack_id = format!("{}/m_{}.tar", ym, &Uuid::new_v4().simple().to_string()[..12]);
    let s3_key = s3.volume_pack_key(vol_id, &pack_id);
    let (raw, _) = builder.finish();
    ledger.record_inflight(vol_id, &pack_id, &s3_key)?;
    s3.put_object(vol_id, &s3_key, raw).await?;
    ledger.write_meta(
        vol_id,
        &BlobMeta {
            blob_id: pack_id.clone(),
            s3_key,
            kind: BlobKind::Pack,
            total_bytes,
            created_at_secs: now_secs(),
            member_paths: entries.iter().map(|(r, _, _)| r.clone()).collect(),
        },
    )?;
    ledger.clear_inflight(vol_id)?;
    for (rel, mode, pm) in &entries {
        let dst = dst_data.join(rel);
        create_cold_stub(
            &dst,
            &TierSpec::Pack {
                pack_id: pack_id.clone(),
                off: pm.off,
                len: pm.len,
                sz: pm.len,
                xxh3: pm.xxh3,
            },
            *mode,
        )?;
    }
    Ok(entries.len())
}

async fn cmd_import_s3(
    paths: &PoolPaths,
    s3: &S3Client,
    src_bucket: &str,
    src_prefix: &str,
    vol_id: &str,
    target_subpath: &str,
) -> Result<()> {
    let base = paths.volume_data_dir(vol_id).join(target_subpath.trim_start_matches('/'));
    std::fs::create_dir_all(&base)?;
    let objs = s3.list_objects(src_bucket, src_prefix).await?;
    let mut imported = 0usize;
    let mut total_bytes = 0u64;
    for obj in objs {
        if obj.key.ends_with('/') {
            continue;
        }
        let rel = obj
            .key
            .strip_prefix(src_prefix)
            .unwrap_or(&obj.key)
            .trim_start_matches('/');
        if rel.is_empty() {
            continue;
        }
        let dst = base.join(rel);
        if let Some(p) = dst.parent() {
            std::fs::create_dir_all(p)?;
        }
        let spec = TierSpec::External {
            bucket: src_bucket.to_string(),
            key: obj.key,
            sz: obj.size,
        };
        create_cold_stub(&dst, &spec, 0o444)?;
        imported += 1;
        total_bytes += obj.size;
    }
    println!(
        "import-s3 complete: vol_id={} imported_objects={} logical_bytes={}",
        vol_id, imported, total_bytes
    );
    Ok(())
}

fn create_cold_stub(dst: &Path, spec: &TierSpec, mode: u32) -> Result<()> {
    std::fs::File::create(dst)?;
    let cpath = CString::new(dst.to_string_lossy().as_bytes())?;
    let fd = unsafe { libc::open(cpath.as_ptr(), libc::O_RDWR | libc::O_NOFOLLOW | libc::O_CLOEXEC) };
    if fd < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    let cname = CString::new(XATTR_TIER)?;
    let encoded = spec.encode();
    let res = sys::setxattr_fd(fd, &cname, encoded.as_bytes(), 0);
    let _ = unsafe { libc::fchmod(fd, (mode & 0o7777) as libc::mode_t) };
    unsafe { libc::close(fd) };
    res.map_err(|e| anyhow!("setxattr failed errno={}", e))
}

fn cmd_reconcile(paths: &PoolPaths, vol_id: &str) -> Result<()> {
    let meta = VolumeMeta::load(&paths.volume_meta_path(vol_id))?;
    let (d_log, d_fl, d_s3, d_in) = scan_tree_usage(&paths.volume_data_dir(vol_id));
    let (t_log, t_fl, t_s3, t_in) = scan_tree_usage(&paths.volume_trash_dir(vol_id));

    let entry = PvcSummaryEntry {
        vol_uuid: meta.vol_uuid,
        vol_id: vol_id.to_string(),
        logical_used: d_log + t_log,
        flash_used: d_fl + t_fl,
        s3_used: d_s3 + t_s3,
        trash_used: t_log,
        inodes_used: d_in + t_in,
        ..Default::default()
    };

    let base_path = paths.baseline_slot_path();
    let mut sum = ClusterSummary::read(&base_path).unwrap_or_else(|_| ClusterSummary {
        generated_at_ms: now_secs() * 1000,
        active_nodes: Vec::new(),
        node_seqs: HashMap::new(),
        volumes: HashMap::new(),
    });
    sum.volumes.insert(hex::encode(meta.vol_uuid), entry.clone());
    sum.write_atomic(&base_path)?;
    println!(
        "reconcile complete: vol_id={} logical={} flash={} s3={} trash={} inodes={}",
        vol_id,
        entry.logical_used,
        entry.flash_used,
        entry.s3_used,
        entry.trash_used,
        entry.inodes_used
    );
    Ok(())
}

fn scan_tree_usage(dir: &Path) -> (i64, i64, i64, i64) {
    let mut logical = 0i64;
    let mut flash = 0i64;
    let mut s3 = 0i64;
    let mut inodes = 0i64;
    let cname = CString::new(XATTR_TIER).unwrap();
    fn rec(
        d: &Path,
        cname: &CString,
        logical: &mut i64,
        flash: &mut i64,
        s3: &mut i64,
        inodes: &mut i64,
    ) {
        let Ok(rd) = std::fs::read_dir(d) else { return };
        for ent in rd.flatten() {
            let p = ent.path();
            let Ok(m) = std::fs::symlink_metadata(&p) else { continue };
            *inodes += 1;
            if m.is_dir() {
                rec(&p, cname, logical, flash, s3, inodes);
            } else if m.is_file() {
                if m.len() > 0 {
                    *logical += m.len() as i64;
                    *flash += m.len() as i64;
                } else if let Ok(cp) = CString::new(p.to_string_lossy().as_bytes()) {
                    let fd = unsafe {
                        libc::open(cp.as_ptr(), sys::O_PATH_FLAG | libc::O_NOFOLLOW | libc::O_CLOEXEC)
                    };
                    if fd >= 0 {
                        if let Ok(raw) = sys::getxattr_fd(fd, cname) {
                            if let Ok(spec) = TierSpec::decode(&String::from_utf8_lossy(&raw)) {
                                let sz = spec.logical_size() as i64;
                                *logical += sz;
                                *s3 += sz;
                            }
                        }
                        unsafe { libc::close(fd) };
                    }
                }
            }
        }
    }
    rec(dir, &cname, &mut logical, &mut flash, &mut s3, &mut inodes);
    (logical, flash, s3, inodes)
}

fn cmd_pvc_trash_list(paths: &PoolPaths) -> Result<()> {
    let dir = paths.vol_trash_dir();
    if !dir.exists() {
        println!("(empty)");
        return Ok(());
    }
    for ent in std::fs::read_dir(&dir)?.flatten() {
        println!("{}", ent.file_name().to_string_lossy());
    }
    Ok(())
}

fn cmd_pvc_restore(paths: &PoolPaths, vol_id: &str, new_vol_id: Option<&str>) -> Result<()> {
    let vt_dir = paths.vol_trash_dir();
    let mut matched = None;
    for ent in std::fs::read_dir(&vt_dir)?.flatten() {
        let name = ent.file_name().to_string_lossy().to_string();
        if name == vol_id || name.starts_with(&format!("{}_", vol_id)) {
            matched = Some(ent.path());
            break;
        }
    }
    let src = matched.ok_or_else(|| anyhow!("volume '{}' not found in .vol_trash", vol_id))?;
    let target_id = new_vol_id.unwrap_or(vol_id);
    let dst = paths.volume_root(target_id);
    if dst.exists() {
        bail!("destination volume '{}' already exists", target_id);
    }
    std::fs::rename(&src, &dst)?;
    println!("restored {} -> {}", src.display(), dst.display());
    Ok(())
}

fn walk_files(root: &Path, dir: &Path, out: &mut Vec<(PathBuf, String)>) -> Result<()> {
    for ent in std::fs::read_dir(dir)?.flatten() {
        let p = ent.path();
        let meta = std::fs::symlink_metadata(&p)?;
        if meta.is_dir() {
            walk_files(root, &p, out)?;
        } else if meta.is_file() {
            let rel = p.strip_prefix(root)?.to_string_lossy().into_owned();
            out.push((p, rel));
        }
    }
    Ok(())
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}
