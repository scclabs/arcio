use anyhow::{anyhow, bail, Result};
use arcio_common::{
    parse_duration_secs, validate_relative_subpath, validate_vol_id, BlobKind, BlobLedger,
    BlobMeta, ClusterSummary, PoolPaths, PvcSummaryEntry, TierSpec, VolumeMeta, XATTR_TIER,
};
use arcio_fuse::sys;
use arcio_s3::{S3Client, S3Config, TarPackBuilder};
use chrono::Utc;
use clap::{Args, Parser, Subcommand};
use std::collections::{HashMap, HashSet};
use std::ffi::{CStr, CString};
use std::fs::{File, OpenOptions};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::os::unix::io::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::path::{Component, Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use uuid::Uuid;

const MAX_WALK_DEPTH: usize = 256;

#[derive(Parser)]
#[command(name = "arcctl", version, about = "ArcIO Hybrid-Flash CSI Operations & Migration CLI")]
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
    #[arg(
        long,
        env = "ARCIO_S3_PATH_STYLE",
        default_value_t = true,
        action = clap::ArgAction::Set
    )]
    s3_path_style: bool,
    /// Optional secret file path (secrets are intentionally NOT accepted via CLI args)
    #[arg(long)]
    s3_secret_key_file: Option<PathBuf>,
    #[arg(long, env = "ARCIO_S3_CA_CERT_FILE")]
    s3_ca_cert_file: Option<PathBuf>,
}

impl S3Args {
    fn build(&self) -> Result<S3Client> {
        self.build_with_fallback_bucket(None)
    }

    fn build_with_fallback_bucket(&self, fallback_bucket: Option<&str>) -> Result<S3Client> {
        let endpoint = self.s3_endpoint.trim();
        let bucket_raw = self.s3_bucket.trim();
        let bucket = if !bucket_raw.is_empty() {
            bucket_raw
        } else {
            fallback_bucket
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or_default()
        };
        if endpoint.is_empty() || bucket.is_empty() {
            bail!("S3 endpoint and bucket must be specified via flags or ARCIO_S3_* env vars");
        }
        let region_trimmed = self.s3_region.trim();
        let region = if region_trimmed.is_empty() {
            "us-east-1".to_string()
        } else {
            region_trimmed.to_string()
        };
        let access_key = std::env::var("ARCIO_S3_ACCESS_KEY")
            .unwrap_or_default()
            .trim()
            .to_string();
        let secret_key = if let Some(ref f) = self.s3_secret_key_file {
            std::fs::read_to_string(f)?.trim().to_string()
        } else {
            std::env::var("ARCIO_S3_SECRET_KEY")
                .unwrap_or_default()
                .trim()
                .to_string()
        };
        let ca_cert_pem = if let Some(ref f) = self.s3_ca_cert_file {
            Some(std::fs::read_to_string(f)?)
        } else {
            std::env::var("ARCIO_S3_CA_CERT_PEM")
                .ok()
                .filter(|s| !s.trim().is_empty())
        };
        S3Client::new(S3Config {
            endpoint: endpoint.to_string(),
            bucket: bucket.to_string(),
            prefix: self.s3_prefix.trim().to_string(),
            region,
            access_key,
            secret_key,
            force_path_style: self.s3_path_style,
            ca_cert_pem,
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
    /// Online non-blocking quota reconciliation for a volume (advances baseline_epoch in baseline.slot)
    QuotaReconcile {
        #[arg(long)]
        vol_id: String,
        /// Override whether `/.trash` counts toward `logical_used` (defaults to `.meta.json` setting)
        #[arg(long)]
        count_trash_in_quota: Option<bool>,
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
    /// Query or toggle on-demand slow-request trace on a running `arcio-node` loopback debug endpoint
    Trace {
        #[arg(long, default_value = "http://127.0.0.1:9109")]
        node_url: String,
        #[arg(long)]
        vol_id: String,
        #[arg(long, default_value_t = 10)]
        slow_ms: u64,
        #[arg(long)]
        disable: bool,
        /// Read-only snapshot query (GET) without toggling trace state
        #[arg(long)]
        query: bool,
    },
    /// Trigger warmup on a running `arcio-node` loopback debug endpoint
    Warmup {
        #[arg(long, default_value = "http://127.0.0.1:9109")]
        node_url: String,
        #[arg(long)]
        vol_id: String,
        #[arg(long, default_value = "")]
        subpath: String,
        #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
        to_flash: bool,
    },
    /// Print cluster summary from `/mnt/flash/.arc_ctrl/stats/cluster_summary.bin`
    Info,
    /// Benchmark the zero-FUSE USRBIO shared-memory I/O ring on a mounted ArcIO volume
    BenchUsrbio {
        /// Mounted ArcIO volume path (containing hidden `.arc_usrbio` virtual socket)
        #[arg(long)]
        mount: PathBuf,
        /// Relative file path inside the volume
        #[arg(long, default_value = "usrbio_bench.bin")]
        file: String,
        /// Mode: "write" or "read"
        #[arg(long, default_value = "write")]
        mode: String,
        /// Total bytes to transfer in MiB
        #[arg(long, default_value_t = 6144)]
        size_mb: u64,
        /// Per-IO block size in KiB
        #[arg(long, default_value_t = 1024)]
        bs_kb: u64,
        /// Queue depth (in-flight SQEs)
        #[arg(long, default_value_t = 1)]
        qd: usize,
        /// Issue end_fsync after writes complete
        #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
        fsync: bool,
    },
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
            validate_vol_id(&vol_id)?;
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
            validate_vol_id(&vol_id)?;
            let s3_client = s3.build_with_fallback_bucket(Some(&src_bucket))?;
            cmd_import_s3(
                &paths,
                &s3_client,
                &src_bucket,
                &src_prefix,
                &vol_id,
                &target_subpath,
            )
            .await
        }
        Command::QuotaReconcile {
            vol_id,
            count_trash_in_quota,
        } => {
            validate_vol_id(&vol_id)?;
            cmd_reconcile_ex(&paths, &vol_id, count_trash_in_quota)
        }
        Command::PvcRestore { vol_id, new_vol_id } => {
            validate_vol_id(&vol_id)?;
            if let Some(ref nv) = new_vol_id {
                validate_vol_id(nv)?;
            }
            cmd_pvc_restore(&paths, &vol_id, new_vol_id.as_deref())
        }
        Command::PvcTrashList => cmd_pvc_trash_list(&paths),
        Command::Trace {
            node_url,
            vol_id,
            slow_ms,
            disable,
            query,
        } => {
            validate_vol_id(&vol_id)?;
            let mut url = reqwest::Url::parse(&node_url)?;
            url.path_segments_mut()
                .map_err(|_| anyhow!("invalid node_url"))?
                .extend(["debug", "trace", &vol_id]);
            let cli = reqwest::Client::builder()
                .timeout(Duration::from_secs(30))
                .build()?;
            let resp = if query {
                url.query_pairs_mut().append_pair("limit", "100");
                cli.get(url).send().await?.error_for_status()?
            } else {
                url.query_pairs_mut()
                    .append_pair("enable", &(!disable).to_string())
                    .append_pair("slow_ms", &slow_ms.to_string())
                    .append_pair("limit", "100");
                cli.post(url).send().await?.error_for_status()?
            };
            println!("{}", resp.text().await?);
            Ok(())
        }
        Command::Warmup {
            node_url,
            vol_id,
            subpath,
            to_flash,
        } => {
            validate_vol_id(&vol_id)?;
            let clean_sub = validate_relative_subpath(&subpath)?;
            let mut url = reqwest::Url::parse(&node_url)?;
            url.path_segments_mut()
                .map_err(|_| anyhow!("invalid node_url"))?
                .extend(["debug", "warmup", &vol_id]);
            url.query_pairs_mut()
                .append_pair("subpath", &clean_sub.to_string_lossy())
                .append_pair("to_flash", &to_flash.to_string());
            let cli = reqwest::Client::builder()
                .timeout(Duration::from_secs(30))
                .build()?;
            let resp = cli.post(url).send().await?.error_for_status()?;
            println!("{}", resp.text().await?);
            Ok(())
        }
        Command::Info => {
            let sum = ClusterSummary::read(&paths.cluster_summary_path())?;
            println!("{}", serde_json::to_string_pretty(&sum)?);
            Ok(())
        }
        Command::BenchUsrbio {
            mount,
            file,
            mode,
            size_mb,
            bs_kb,
            qd,
            fsync,
        } => cmd_bench_usrbio(&mount, &file, &mode, size_mb, bs_kb, qd, fsync),
    }
}

fn cmd_bench_usrbio(
    mount: &Path,
    file: &str,
    mode: &str,
    size_mb: u64,
    bs_kb: u64,
    qd: usize,
    do_fsync: bool,
) -> Result<()> {
    use arcio_fuse::usrbio::{
        UsrbioClient, UsrbioCqe, UsrbioSqe, USRBIO_OP_READ, USRBIO_OP_WRITE, USRBIO_O_CREAT,
        USRBIO_O_RDONLY, USRBIO_O_RDWR, USRBIO_O_TRUNC,
    };

    let bs_u64 = bs_kb
        .max(4)
        .checked_mul(1024)
        .ok_or_else(|| anyhow!("bs_kb overflow"))?;
    let bs = usize::try_from(bs_u64).map_err(|_| anyhow!("bs_kb exceeds usize"))?;
    if bs > 32 * 1024 * 1024 {
        bail!("bs_kb too large (max 32768 KiB)");
    }
    let qd = qd.clamp(1, 64);
    let total_bytes = size_mb
        .max(1)
        .checked_mul(1024 * 1024)
        .ok_or_else(|| anyhow!("size_mb overflow"))?;
    let total_ios = usize::try_from(total_bytes.div_ceil(bs as u64))
        .map_err(|_| anyhow!("total_ios exceeds usize"))?;
    let required_shm = bs
        .checked_mul(qd)
        .ok_or_else(|| anyhow!("bs * qd overflow"))?;
    if required_shm > 128 * 1024 * 1024 {
        bail!(
            "bs * qd ({} MiB) exceeds max USRBIO shared-memory ring size (128 MiB); reduce --bs-kb or --qd",
            required_shm / (1024 * 1024)
        );
    }
    let shm_bytes = required_shm.max(4 * 1024 * 1024);
    let is_write = match mode {
        "write" => true,
        "read" => false,
        other => bail!("unsupported mode '{}': use 'write' or 'read'", other),
    };

    let mut client = UsrbioClient::connect(mount, (qd * 4).clamp(64, 1024) as u32, shm_bytes)?;
    if is_write {
        // Fill shared-memory write slots with non-zero pattern (avoids sparse/dedup bias)
        let buf = client.data_buf_mut();
        for (i, b) in buf.iter_mut().enumerate() {
            *b = ((i >> 12) ^ (i & 0xFF)) as u8 | 1;
        }
    }

    let open_flags = if is_write {
        USRBIO_O_RDWR | USRBIO_O_CREAT | USRBIO_O_TRUNC
    } else {
        USRBIO_O_RDONLY
    };
    let (hid, _) = client.open(file, open_flags, 0o644)?;

    let mut inflight_slots: Vec<usize> = (0..qd).collect();
    let mut submit_ts: Vec<std::time::Instant> = vec![std::time::Instant::now(); qd];
    let mut latencies_us: Vec<u64> = Vec::with_capacity(total_ios);
    let mut cqes: Vec<UsrbioCqe> = Vec::with_capacity(qd);
    let mut sqes: Vec<UsrbioSqe> = Vec::with_capacity(qd);

    let mut next_io = 0usize;
    let mut completed = 0usize;
    let mut transferred = 0u64;

    let t_start = std::time::Instant::now();
    while completed < total_ios {
        sqes.clear();
        while next_io < total_ios && !inflight_slots.is_empty() {
            let slot = inflight_slots.pop().unwrap();
            let file_off = (next_io as u64) * (bs as u64);
            let len = (total_bytes - file_off).min(bs as u64) as u32;
            submit_ts[slot] = std::time::Instant::now();
            sqes.push(UsrbioSqe {
                user_data: slot as u64,
                file_offset: file_off,
                buf_offset: (slot * bs) as u64,
                len,
                handle_id: hid,
                opcode: if is_write {
                    USRBIO_OP_WRITE
                } else {
                    USRBIO_OP_READ
                },
                flags: 0,
                reserved: [0; 3],
            });
            next_io += 1;
        }
        if !sqes.is_empty() {
            client.submit(&sqes)?;
        }
        cqes.clear();
        client.wait_completions(1, &mut cqes, Duration::from_secs(60))?;
        let now = std::time::Instant::now();
        for cqe in &cqes {
            if cqe.res < 0 {
                bail!("USRBIO I/O error errno={}", -cqe.res);
            }
            let slot = cqe.user_data as usize;
            if slot >= submit_ts.len() {
                bail!("invalid CQE user_data slot {} (qd={})", slot, submit_ts.len());
            }
            latencies_us.push(now.duration_since(submit_ts[slot]).as_micros() as u64);
            transferred += cqe.res as u64;
            completed += 1;
            inflight_slots.push(slot);
        }
    }
    let io_dur = t_start.elapsed();
    if is_write && do_fsync {
        client.fsync(hid)?;
    }
    let e2e_dur = t_start.elapsed();
    client.close(hid)?;

    latencies_us.sort_unstable();
    let avg_us = if latencies_us.is_empty() {
        0.0
    } else {
        latencies_us.iter().sum::<u64>() as f64 / latencies_us.len() as f64
    };
    let p50_us = latencies_us
        .get(latencies_us.len() / 2)
        .copied()
        .unwrap_or(0);
    let p99_us = latencies_us
        .get((latencies_us.len() * 99) / 100)
        .copied()
        .unwrap_or(0);
    let mib = transferred as f64 / (1024.0 * 1024.0);
    let io_mib_s = mib / io_dur.as_secs_f64();
    let e2e_mib_s = mib / e2e_dur.as_secs_f64();

    println!(
        "USRBIO {} | size={:.1} MiB bs={} KiB qd={} fsync={} | io={:.1} MiB/s ({:.2}s) | e2e={:.1} MiB/s ({:.2}s) | clat avg={:.1} us p50={} us p99={} us",
        mode,
        mib,
        bs / 1024,
        qd,
        is_write && do_fsync,
        io_mib_s,
        io_dur.as_secs_f64(),
        e2e_mib_s,
        e2e_dur.as_secs_f64(),
        avg_us,
        p50_us,
        p99_us,
    );
    Ok(())
}

struct MigrateFileMeta {
    src_path: PathBuf,
    rel_path: PathBuf,
    rel_str: String,
    mode: u32,
    uid: u32,
    gid: u32,
    mtime: i64,
    mtime_nsec: i64,
}

/// Open/create all directories along `rel_dir` strictly inside `root_dir` using `mkdirat` + `O_NOFOLLOW`,
/// guaranteeing zero symlink traversal escape outside the destination volume.
fn open_or_create_dir_confined(root_dir: &Path, rel_dir: &Path) -> Result<OwnedFd> {
    let croot = CString::new(root_dir.as_os_str().as_bytes())?;
    let raw = unsafe {
        libc::open(
            croot.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
    };
    if raw < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    let mut cur = unsafe { OwnedFd::from_raw_fd(raw) };
    for comp in rel_dir.components() {
        let seg = match comp {
            Component::Normal(s) => s,
            Component::CurDir => continue,
            _ => bail!("invalid path component in confined path '{}'", rel_dir.display()),
        };
        let cname = CString::new(seg.as_bytes())?;
        if unsafe { libc::mkdirat(cur.as_raw_fd(), cname.as_ptr(), 0o755) } != 0 {
            let err = sys::last_errno();
            if err != libc::EEXIST {
                return Err(std::io::Error::from_raw_os_error(err).into());
            }
        }
        cur = sys::openat2_no_symlinks_owned(
            cur.as_raw_fd(),
            &cname,
            (libc::O_RDONLY | libc::O_DIRECTORY) as u64,
            0,
        )
        .map_err(|e| anyhow!("confined open dir '{}' failed errno={}", seg.to_string_lossy(), e))?;
    }
    Ok(cur)
}

fn split_confined_rel(rel: &Path) -> Result<(&Path, CString)> {
    let parent = rel.parent().unwrap_or_else(|| Path::new(""));
    let fname = rel
        .file_name()
        .ok_or_else(|| anyhow!("missing filename in '{}'", rel.display()))?;
    let cname = CString::new(fname.as_bytes())?;
    Ok((parent, cname))
}

#[allow(clippy::too_many_arguments)]
fn copy_file_at_confined(
    src_path: &Path,
    dst_dir_fd: RawFd,
    dst_name: &CStr,
    uid: u32,
    gid: u32,
    mode: u32,
    mtime: i64,
    mtime_nsec: i64,
) -> Result<()> {
    if unsafe { libc::unlinkat(dst_dir_fd, dst_name.as_ptr(), 0) } != 0 {
        let e = sys::last_errno();
        if e != libc::ENOENT {
            return Err(std::io::Error::from_raw_os_error(e).into());
        }
    }
    let fd = sys::openat2_no_symlinks_owned(
        dst_dir_fd,
        dst_name,
        (libc::O_CREAT | libc::O_EXCL | libc::O_RDWR) as u64,
        0o600,
    )
    .map_err(|e| anyhow!("confined create failed errno={}", e))?;
    let mut dst_file = File::from(fd);
    let mut src_file = File::open(src_path)?;
    if let Err(e) = std::io::copy(&mut src_file, &mut dst_file) {
        drop(dst_file);
        let _ = unsafe { libc::unlinkat(dst_dir_fd, dst_name.as_ptr(), 0) };
        return Err(e.into());
    }
    unsafe {
        let _ = libc::fchown(dst_file.as_raw_fd(), uid, gid);
        let _ = libc::fchmod(dst_file.as_raw_fd(), (mode & 0o7777) as libc::mode_t);
        let times = [
            libc::timespec {
                tv_sec: 0,
                tv_nsec: libc::UTIME_OMIT,
            },
            libc::timespec {
                tv_sec: mtime as _,
                tv_nsec: mtime_nsec as libc::c_long,
            },
        ];
        let _ = libc::futimens(dst_file.as_raw_fd(), times.as_ptr());
    }
    Ok(())
}

async fn cmd_migrate(
    paths: &PoolPaths,
    s3: &S3Client,
    src_dir: &Path,
    vol_id: &str,
    cold_older_than_secs: u64,
) -> Result<()> {
    let dst_data = paths.volume_data_dir(vol_id)?;
    let meta_path = paths.volume_meta_path(vol_id)?;
    if !dst_data.exists() || !meta_path.exists() {
        bail!(
            "destination volume '{}' does not exist at {}",
            vol_id,
            dst_data.display()
        );
    }
    let vol_meta = VolumeMeta::load(&meta_path)?;
    let storage_id = vol_meta.storage_id().to_string();
    let ledger = BlobLedger::new(paths.clone());
    let now = now_secs();
    let WalkedTree {
        dirs,
        files: entries,
    } = walk_entries_iterative(src_dir)?;

    // Preserve empty directories & directory permissions/ownership safely via dirfd confinement
    for (src_dir_path, rel_dir) in dirs {
        if rel_dir.as_os_str().is_empty() {
            continue;
        }
        let dmeta = std::fs::symlink_metadata(&src_dir_path)?;
        let dfd = open_or_create_dir_confined(&dst_data, &rel_dir)?;
        unsafe {
            let _ = libc::fchown(dfd.as_raw_fd(), dmeta.uid(), dmeta.gid());
            let _ = libc::fchmod(dfd.as_raw_fd(), (dmeta.mode() & 0o7777) as libc::mode_t);
        }
    }

    let mut hot_count = 0usize;
    let mut cold_count = 0usize;
    let mut symlink_count = 0usize;
    let mut cold_batch: Vec<MigrateFileMeta> = Vec::new();
    let mut cold_batch_bytes = 0usize;

    for (src_path, rel_path) in entries {
        let meta = std::fs::symlink_metadata(&src_path)?;
        let (rel_parent, cname) = split_confined_rel(&rel_path)?;
        let pfd = open_or_create_dir_confined(&dst_data, rel_parent)?;
        if meta.file_type().is_symlink() {
            release_existing_stub_ref_at(&ledger, &storage_id, pfd.as_raw_fd(), &cname);
            let target = std::fs::read_link(&src_path)?;
            let ctarget = CString::new(target.as_os_str().as_bytes())?;
            let _ = unsafe { libc::unlinkat(pfd.as_raw_fd(), cname.as_ptr(), 0) };
            if unsafe { libc::symlinkat(ctarget.as_ptr(), pfd.as_raw_fd(), cname.as_ptr()) } != 0 {
                return Err(std::io::Error::last_os_error().into());
            }
            unsafe {
                let _ = libc::fchownat(
                    pfd.as_raw_fd(),
                    cname.as_ptr(),
                    meta.uid(),
                    meta.gid(),
                    libc::AT_SYMLINK_NOFOLLOW,
                );
            }
            symlink_count += 1;
            continue;
        }
        if !meta.is_file() {
            continue;
        }
        let sz = meta.len();
        let mtime = meta.mtime();
        let mtime_nsec = meta.mtime_nsec();
        let age = now.saturating_sub(mtime.max(0) as u64);

        if age < cold_older_than_secs || sz == 0 {
            release_existing_stub_ref_at(&ledger, &storage_id, pfd.as_raw_fd(), &cname);
            copy_file_at_confined(
                &src_path,
                pfd.as_raw_fd(),
                &cname,
                meta.uid(),
                meta.gid(),
                meta.mode(),
                mtime,
                mtime_nsec,
            )?;
            hot_count += 1;
        } else if sz >= 16 * 1024 * 1024 {
            let blob_id = format!("l_{}", &Uuid::new_v4().simple().to_string()[..12]);
            // Validate TierSpec::Large BEFORE uploading to S3 so invalid sizes fail fast
            TierSpec::Large {
                blob_id: blob_id.clone(),
                sz,
                xxh3: 0,
            }
            .validate()?;
            let s3_key = s3.volume_large_key(&storage_id, &blob_id)?;
            ledger.record_inflight(&storage_id, &blob_id, &s3_key)?;
            let xxh3 = s3.put_large_file(vol_id, &s3_key, &src_path, sz).await?;
            let committed = ledger.commit_meta_if_inflight(
                &storage_id,
                &BlobMeta {
                    blob_id: blob_id.clone(),
                    s3_key,
                    kind: BlobKind::Large,
                    total_bytes: sz as i64,
                    created_at_secs: now,
                    member_paths: vec![rel_path.to_string_lossy().into_owned()],
                },
            )?;
            if !committed {
                anyhow::bail!(
                    "blob {} inflight marker was reclaimed by orphan GC before commit; aborting stub creation",
                    blob_id
                );
            }
            release_existing_stub_ref_at(&ledger, &storage_id, pfd.as_raw_fd(), &cname);
            if let Err(e) = create_cold_stub_at(
                pfd.as_raw_fd(),
                &cname,
                &TierSpec::Large {
                    blob_id: blob_id.clone(),
                    sz,
                    xxh3,
                },
                meta.uid(),
                meta.gid(),
                meta.mode(),
                mtime,
                mtime_nsec,
            ) {
                let _ = ledger.append_ref_delta(&storage_id, "arcctl", &blob_id, -(sz as i64));
                return Err(e);
            }
            cold_count += 1;
        } else {
            if !cold_batch.is_empty() && cold_batch_bytes + (sz as usize) > 64 * 1024 * 1024 {
                cold_count +=
                    flush_migrate_pack(s3, &ledger, &dst_data, vol_id, &storage_id, &cold_batch)
                        .await?;
                cold_batch.clear();
                cold_batch_bytes = 0;
            }
            cold_batch_bytes += sz as usize;
            let rel_str = rel_path.to_string_lossy().into_owned();
            cold_batch.push(MigrateFileMeta {
                src_path,
                rel_path,
                rel_str,
                mode: meta.mode(),
                uid: meta.uid(),
                gid: meta.gid(),
                mtime,
                mtime_nsec,
            });
        }
    }
    if !cold_batch.is_empty() {
        cold_count +=
            flush_migrate_pack(s3, &ledger, &dst_data, vol_id, &storage_id, &cold_batch).await?;
    }
    // Automatically reconcile quota baseline after migration (propagate failure instead of ignoring)
    cmd_reconcile(paths, vol_id)?;
    println!(
        "migrate complete: vol_id={} hot_files={} cold_stub_files={} symlinks={}",
        vol_id, hot_count, cold_count, symlink_count
    );
    Ok(())
}

async fn flush_migrate_pack(
    s3: &S3Client,
    ledger: &BlobLedger,
    dst_data: &Path,
    vol_id: &str,
    storage_id: &str,
    batch: &[MigrateFileMeta],
) -> Result<usize> {
    let mut builder = TarPackBuilder::with_capacity(64 * 1024 * 1024);
    let mut entries = Vec::new();
    let mut total_bytes = 0i64;
    for item in batch {
        let data = tokio::fs::read(&item.src_path).await?;
        let pm = builder.add_file(&item.rel_str, &data, item.mode, item.mtime.max(0) as u64);
        total_bytes = total_bytes.saturating_add(pm.len as i64);
        entries.push((item, pm));
    }
    let ym = Utc::now().format("%Y-%m").to_string();
    let pack_id = format!("{}/m_{}.tar", ym, &Uuid::new_v4().simple().to_string()[..12]);
    let s3_key = s3.volume_pack_key(storage_id, &pack_id)?;
    let (raw, _) = builder.finish();
    ledger.record_inflight(storage_id, &pack_id, &s3_key)?;
    s3.put_object(vol_id, &s3_key, raw).await?;
    let committed = ledger.commit_meta_if_inflight(
        storage_id,
        &BlobMeta {
            blob_id: pack_id.clone(),
            s3_key,
            kind: BlobKind::Pack,
            total_bytes,
            created_at_secs: now_secs(),
            member_paths: entries.iter().map(|(i, _)| i.rel_str.clone()).collect(),
        },
    )?;
    if !committed {
        anyhow::bail!(
            "pack {} inflight marker was reclaimed by orphan GC before commit; aborting stub creation",
            pack_id
        );
    }
    for (idx, (item, pm)) in entries.iter().enumerate() {
        let (rel_parent, cname) = split_confined_rel(&item.rel_path)?;
        let pfd = open_or_create_dir_confined(dst_data, rel_parent)?;
        release_existing_stub_ref_at(ledger, storage_id, pfd.as_raw_fd(), &cname);
        if let Err(e) = create_cold_stub_at(
            pfd.as_raw_fd(),
            &cname,
            &TierSpec::Pack {
                pack_id: pack_id.clone(),
                off: pm.off,
                len: pm.len,
                sz: pm.len,
                xxh3: pm.xxh3,
            },
            item.uid,
            item.gid,
            item.mode,
            item.mtime,
            item.mtime_nsec,
        ) {
            // Release remaining un-stubbed entries so GC reclaims unused pack space
            for (_, rem_pm) in &entries[idx..] {
                let _ =
                    ledger.append_ref_delta(storage_id, "arcctl", &pack_id, -(rem_pm.len as i64));
            }
            return Err(e);
        }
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
    let vol_data = paths.volume_data_dir(vol_id)?;
    let meta_path = paths.volume_meta_path(vol_id)?;
    if !vol_data.exists() || !meta_path.exists() {
        bail!(
            "destination volume '{}' does not exist at {}",
            vol_id,
            vol_data.display()
        );
    }
    let vol_meta = VolumeMeta::load(&meta_path)?;
    let storage_id = vol_meta.storage_id().to_string();
    let ledger = BlobLedger::new(paths.clone());

    let clean_sub = validate_relative_subpath(target_subpath)?;
    let _base_fd = open_or_create_dir_confined(&vol_data, &clean_sub)?;
    let objs = s3.list_objects(src_bucket, src_prefix).await?;
    let mut imported = 0usize;
    let mut skipped = 0usize;
    let mut total_bytes = 0u64;
    let now = now_secs() as i64;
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
        // Zero-trust path validation: reject malicious external S3 keys containing `..` or root escapes!
        let clean_rel = match validate_relative_subpath(rel) {
            Ok(p) if !p.as_os_str().is_empty() => p,
            _ => {
                eprintln!("skipping unsafe external S3 key: '{}'", obj.key);
                skipped += 1;
                continue;
            }
        };
        let spec = TierSpec::External {
            bucket: src_bucket.to_string(),
            key: obj.key,
            sz: obj.size,
        };
        // Validate TierSpec::External BEFORE creating any parent directories!
        if let Err(e) = spec.validate() {
            eprintln!("skipping invalid external S3 key: {}", e);
            skipped += 1;
            continue;
        }
        let full_rel = if clean_sub.as_os_str().is_empty() {
            clean_rel
        } else {
            clean_sub.join(&clean_rel)
        };
        let (rel_parent, cname) = split_confined_rel(&full_rel)?;
        let pfd = open_or_create_dir_confined(&vol_data, rel_parent)?;
        release_existing_stub_ref_at(&ledger, &storage_id, pfd.as_raw_fd(), &cname);
        create_cold_stub_at(pfd.as_raw_fd(), &cname, &spec, 0, 0, 0o444, now, 0)?;
        imported += 1;
        total_bytes = total_bytes.saturating_add(obj.size);
    }
    cmd_reconcile(paths, vol_id)?;
    println!(
        "import-s3 complete: vol_id={} imported_objects={} skipped_objects={} logical_bytes={}",
        vol_id, imported, skipped, total_bytes
    );
    Ok(())
}

/// If `(parent_fd, cname)` is currently a managed cold stub (`Pack`/`Large`), emit its negative ref delta before overwrite.
fn release_existing_stub_ref_at(
    ledger: &BlobLedger,
    storage_id: &str,
    parent_fd: RawFd,
    cname: &CStr,
) {
    let Ok(owned) = sys::openat2_no_symlinks_owned(
        parent_fd,
        cname,
        (sys::O_PATH_FLAG | libc::O_NOFOLLOW) as u64,
        0,
    ) else {
        return;
    };
    let Ok(st) = sys::fstat_empty_path(owned.as_raw_fd()) else {
        return;
    };
    if (st.st_mode & libc::S_IFMT) != libc::S_IFREG || st.st_size != 0 {
        return;
    }
    let cname_x = CString::new(XATTR_TIER).unwrap();
    if let Ok(raw) = sys::getxattr_fd(owned.as_raw_fd(), &cname_x) {
        if let Ok(spec) = TierSpec::decode(&String::from_utf8_lossy(&raw)) {
            match spec {
                TierSpec::Pack { pack_id, len, .. } => {
                    let _ = ledger.append_ref_delta(storage_id, "arcctl", &pack_id, -(len as i64));
                }
                TierSpec::Large { blob_id, sz, .. } => {
                    let _ = ledger.append_ref_delta(storage_id, "arcctl", &blob_id, -(sz as i64));
                }
                TierSpec::External { .. } => {}
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn create_cold_stub_at(
    parent_fd: RawFd,
    cname: &CStr,
    spec: &TierSpec,
    uid: u32,
    gid: u32,
    mode: u32,
    mtime: i64,
    mtime_nsec: i64,
) -> Result<()> {
    // Unlink any pre-existing file or symlink inside `parent_fd` first (zero symlink-follow risk)
    if unsafe { libc::unlinkat(parent_fd, cname.as_ptr(), 0) } != 0 {
        let e = sys::last_errno();
        if e != libc::ENOENT {
            return Err(std::io::Error::from_raw_os_error(e).into());
        }
    }
    let owned = sys::openat2_no_symlinks_owned(
        parent_fd,
        cname,
        (libc::O_CREAT | libc::O_EXCL | libc::O_RDWR) as u64,
        0o600,
    )
    .map_err(std::io::Error::from_raw_os_error)?;
    let xname = CString::new(XATTR_TIER)?;
    let encoded = spec.encode();
    if let Err(e) = sys::setxattr_fd(owned.as_raw_fd(), &xname, encoded.as_bytes(), 0) {
        drop(owned);
        let _ = unsafe { libc::unlinkat(parent_fd, cname.as_ptr(), 0) };
        return Err(anyhow!("setxattr failed errno={}", e));
    }
    unsafe {
        let _ = libc::fchown(owned.as_raw_fd(), uid, gid);
        let _ = libc::fchmod(owned.as_raw_fd(), (mode & 0o7777) as libc::mode_t);
        let times = [
            libc::timespec {
                tv_sec: 0,
                tv_nsec: libc::UTIME_OMIT,
            },
            libc::timespec {
                tv_sec: mtime as _,
                tv_nsec: mtime_nsec as libc::c_long,
            },
        ];
        let _ = libc::futimens(owned.as_raw_fd(), times.as_ptr());
    }
    Ok(())
}

#[cfg(test)]
fn create_cold_stub(
    dst: &Path,
    spec: &TierSpec,
    uid: u32,
    gid: u32,
    mode: u32,
    mtime: i64,
    mtime_nsec: i64,
) -> Result<()> {
    let parent = dst.parent().ok_or_else(|| anyhow!("missing parent"))?;
    let fname = dst.file_name().ok_or_else(|| anyhow!("missing filename"))?;
    let cname = CString::new(fname.as_bytes())?;
    let pfd = open_or_create_dir_confined(parent, Path::new(""))?;
    create_cold_stub_at(pfd.as_raw_fd(), &cname, spec, uid, gid, mode, mtime, mtime_nsec)
}

fn cmd_reconcile(paths: &PoolPaths, vol_id: &str) -> Result<()> {
    cmd_reconcile_ex(paths, vol_id, None)
}

fn cmd_reconcile_ex(
    paths: &PoolPaths,
    vol_id: &str,
    count_trash_override: Option<bool>,
) -> Result<()> {
    let meta = VolumeMeta::load(&paths.volume_meta_path(vol_id)?)?;
    let count_trash = count_trash_override.unwrap_or(meta.count_trash_in_quota);
    let mut seen_inodes: HashSet<(u64, u64)> = HashSet::new();
    let (d_log, d_fl, d_s3, d_in) =
        scan_tree_usage_iterative(&paths.volume_data_dir(vol_id)?, &mut seen_inodes)?;
    let trash_dir = paths.volume_trash_dir(vol_id)?;
    let (t_log, t_fl, t_s3, t_in) = if trash_dir.exists() {
        scan_tree_usage_iterative(&trash_dir, &mut seen_inodes)?
    } else {
        (0, 0, 0, 0)
    };

    paths.ensure_base_dirs()?;
    let lock_path = paths.stats_dir().join("baseline.slot.lock");
    let lock_file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .mode(0o660)
        .open(&lock_path)?;
    arcio_common::apply_control_perms(&lock_path, false);
    if unsafe { libc::flock(lock_file.as_raw_fd(), libc::LOCK_EX) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }

    let base_path = paths.baseline_slot_path();
    // Fail closed on corrupt/unreadable existing baseline.slot (never silently wipe other PVCs' baselines!)
    let mut sum = if base_path.exists() {
        ClusterSummary::read(&base_path)?
    } else {
        ClusterSummary {
            generated_at_ms: now_secs() * 1000,
            active_nodes: Vec::new(),
            node_seqs: HashMap::new(),
            volumes: HashMap::new(),
        }
    };
    let key = hex::encode(meta.vol_uuid);
    // Monotonically bump baseline_epoch so Controller ignores stale pre-reconcile node_*.slot deltas (fixes ROB-03)
    let next_epoch = sum
        .volumes
        .get(&key)
        .map(|v| v.baseline_epoch.saturating_add(1))
        .unwrap_or(1);

    let logical_used = if count_trash {
        d_log.saturating_add(t_log)
    } else {
        d_log
    };
    let entry = PvcSummaryEntry {
        vol_uuid: meta.vol_uuid,
        vol_id: vol_id.to_string(),
        baseline_epoch: next_epoch,
        logical_used,
        flash_used: d_fl.saturating_add(t_fl),
        s3_used: d_s3.saturating_add(t_s3),
        trash_used: t_log,
        inodes_used: d_in.saturating_add(t_in),
        ..Default::default()
    };

    sum.generated_at_ms = now_secs() * 1000;
    sum.volumes.insert(key, entry.clone());
    sum.write_atomic(&base_path)?;
    drop(lock_file);
    println!(
        "reconcile complete: vol_id={} epoch={} count_trash={} logical={} flash={} s3={} trash={} inodes={}",
        vol_id,
        entry.baseline_epoch,
        count_trash,
        entry.logical_used,
        entry.flash_used,
        entry.s3_used,
        entry.trash_used,
        entry.inodes_used
    );
    Ok(())
}

/// Iterative tree scanner with hardlink deduplication (immune to musl 128KiB stack overflow).
/// Propagates I/O errors & depth limit violations so a partial scan can NEVER corrupt baseline quota!
fn scan_tree_usage_iterative(
    dir: &Path,
    seen_inodes: &mut HashSet<(u64, u64)>,
) -> Result<(i64, i64, i64, i64)> {
    let mut logical = 0i64;
    let mut flash = 0i64;
    let mut s3 = 0i64;
    let mut inodes = 0i64;
    let cname = CString::new(XATTR_TIER).unwrap();

    let mut stack: Vec<(PathBuf, usize)> = vec![(dir.to_path_buf(), 0)];
    while let Some((cur_dir, depth)) = stack.pop() {
        let rd = match std::fs::read_dir(&cur_dir) {
            Ok(r) => r,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && depth > 0 => continue,
            Err(e) => return Err(e.into()),
        };
        for ent in rd {
            let ent = ent?;
            if ent.file_name().as_bytes().starts_with(b".arc_tmp.") {
                continue;
            }
            let p = ent.path();
            let m = match std::fs::symlink_metadata(&p) {
                Ok(m) => m,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e.into()),
            };
            if m.is_dir() {
                inodes = inodes.saturating_add(1);
                if depth + 1 >= MAX_WALK_DEPTH {
                    bail!(
                        "directory depth exceeds MAX_WALK_DEPTH ({}) at '{}'; refusing partial reconcile",
                        MAX_WALK_DEPTH,
                        p.display()
                    );
                }
                stack.push((p, depth + 1));
            } else if m.is_file() {
                if !seen_inodes.insert((m.dev(), m.ino())) {
                    continue;
                }
                inodes = inodes.saturating_add(1);
                if m.len() > 0 {
                    let sz = m.len() as i64;
                    logical = logical.saturating_add(sz);
                    flash = flash.saturating_add(sz);
                } else {
                    let cp = CString::new(p.as_os_str().as_bytes())?;
                    let fd = unsafe {
                        libc::open(
                            cp.as_ptr(),
                            sys::O_PATH_FLAG | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                        )
                    };
                    if fd < 0 {
                        let err = std::io::Error::last_os_error();
                        if err.kind() == std::io::ErrorKind::NotFound {
                            continue;
                        }
                        return Err(err.into());
                    }
                    let owned = unsafe { OwnedFd::from_raw_fd(fd) };
                    match sys::getxattr_fd(owned.as_raw_fd(), &cname) {
                        Ok(raw) => {
                            if let Ok(spec) = TierSpec::decode(&String::from_utf8_lossy(&raw)) {
                                let sz = spec.logical_size() as i64;
                                logical = logical.saturating_add(sz);
                                s3 = s3.saturating_add(sz);
                            }
                        }
                        Err(e)
                            if e == libc::ENODATA
                                || e == libc::EOPNOTSUPP
                                || e == libc::ENOENT => {}
                        Err(e) => {
                            return Err(anyhow!(
                                "getxattr failed on '{}' errno={}",
                                p.display(),
                                e
                            ));
                        }
                    }
                }
            } else {
                inodes = inodes.saturating_add(1);
            }
        }
    }
    Ok((logical, flash, s3, inodes))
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

fn parse_vol_trash_match_ts(entry_name: &str, vol_id: &str) -> Option<u64> {
    if entry_name == vol_id {
        return Some(0);
    }
    let rest = entry_name.strip_prefix(vol_id)?.strip_prefix('_')?;
    // Exact match: `<vol_id>_<unix_ts>` or `<vol_id>_<unix_ts>_<short_hex>` (1..=8 hex chars)
    let mut parts = rest.split('_');
    let ts_part = parts.next()?;
    if ts_part.is_empty() || !ts_part.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let ts = ts_part.parse::<u64>().ok()?;
    match parts.next() {
        None => Some(ts),
        Some(suffix) => {
            if parts.next().is_some()
                || suffix.is_empty()
                || suffix.len() > 8
                || !suffix.bytes().all(|b| b.is_ascii_hexdigit())
            {
                return None;
            }
            Some(ts)
        }
    }
}

#[cfg(test)]
fn matches_vol_trash_entry(entry_name: &str, vol_id: &str) -> bool {
    parse_vol_trash_match_ts(entry_name, vol_id).is_some()
}

fn cmd_pvc_restore(paths: &PoolPaths, vol_id: &str, new_vol_id: Option<&str>) -> Result<()> {
    let vt_dir = paths.vol_trash_dir();
    let mut matches: Vec<(u64, String, PathBuf)> = Vec::new();
    for ent in std::fs::read_dir(&vt_dir)?.flatten() {
        let name = ent.file_name().to_string_lossy().to_string();
        if let Some(ts) = parse_vol_trash_match_ts(&name, vol_id) {
            matches.push((ts, name, ent.path()));
        }
    }
    // Deterministically pick the most recently deleted snapshot when multiple exist
    matches.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)));
    let src = matches
        .into_iter()
        .next()
        .map(|(_, _, p)| p)
        .ok_or_else(|| anyhow!("volume '{}' not found in .vol_trash", vol_id))?;
    let target_id = new_vol_id.unwrap_or(vol_id);
    validate_vol_id(target_id)?;
    // Validate `.meta.json` in `.vol_trash` BEFORE renaming so corrupt/half-deleted trash entries cannot be restored
    let src_meta_path = src.join(".meta.json");
    let mut meta = VolumeMeta::load(&src_meta_path).map_err(|e| {
        anyhow!(
            "cannot restore '{}': missing or unreadable .meta.json ({})",
            src.display(),
            e
        )
    })?;
    let dst = paths.volume_root(target_id)?;
    let csrc = CString::new(src.as_os_str().as_bytes())?;
    let cdst = CString::new(dst.as_os_str().as_bytes())?;
    match sys::renameat2(
        libc::AT_FDCWD,
        &csrc,
        libc::AT_FDCWD,
        &cdst,
        sys::RENAME_NOREPLACE_FLAG,
    ) {
        Ok(()) => {}
        Err(libc::EEXIST) => bail!("destination volume '{}' already exists", target_id),
        Err(libc::EINVAL | libc::ENOSYS | libc::EOPNOTSUPP) => {
            if dst.exists() {
                bail!("destination volume '{}' already exists", target_id);
            }
            std::fs::rename(&src, &dst)?;
        }
        Err(e) => return Err(std::io::Error::from_raw_os_error(e).into()),
    }
    // Preserve original `storage_id` when restored under a new volume ID so cold S3 stubs stay readable!
    if new_vol_id.is_some() {
        let meta_path = paths.volume_meta_path(target_id)?;
        if meta.storage_id.is_none() {
            meta.storage_id = Some(meta.vol_id.clone());
        }
        meta.vol_id = target_id.to_string();
        meta.save_atomic(&meta_path)?;
    }
    cmd_reconcile(paths, target_id)?;
    println!("restored {} -> {}", src.display(), dst.display());
    Ok(())
}

struct WalkedTree {
    dirs: Vec<(PathBuf, PathBuf)>,
    files: Vec<(PathBuf, PathBuf)>,
}

fn walk_entries_iterative(root: &Path) -> Result<WalkedTree> {
    let mut dirs = Vec::new();
    let mut files = Vec::new();
    let mut stack: Vec<(PathBuf, usize)> = vec![(root.to_path_buf(), 0)];
    while let Some((dir, depth)) = stack.pop() {
        for ent in std::fs::read_dir(&dir)? {
            let ent = ent?;
            let p = ent.path();
            let meta = std::fs::symlink_metadata(&p)?;
            let rel = p.strip_prefix(root)?.to_path_buf();
            if meta.is_dir() {
                dirs.push((p.clone(), rel));
                if depth + 1 >= MAX_WALK_DEPTH {
                    bail!(
                        "source directory depth exceeds MAX_WALK_DEPTH ({}) at '{}'",
                        MAX_WALK_DEPTH,
                        p.display()
                    );
                }
                stack.push((p, depth + 1));
            } else if meta.is_file() || meta.file_type().is_symlink() {
                files.push((p, rel));
            }
        }
    }
    Ok(WalkedTree { dirs, files })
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

    #[test]
    fn test_matches_vol_trash_entry_exact() {
        assert!(matches_vol_trash_entry("foo_1700000000", "foo"));
        assert!(matches_vol_trash_entry("foo_1700000000_a1b2c3", "foo"));
        assert!(!matches_vol_trash_entry("foo_bar_1700000000", "foo"));
        assert!(!matches_vol_trash_entry("foo_1234_1700000000_a1b2c3", "foo"));
        assert!(!matches_vol_trash_entry("foo_1234_1700000000", "foo"));
        assert!(matches_vol_trash_entry("foo_bar_1700000000", "foo_bar"));
    }

    #[test]
    fn test_reconcile_bumps_epoch_and_pvc_restore_updates_meta() {
        let dir = std::env::temp_dir().join(format!("arcctl_test_{}", Uuid::new_v4()));
        let paths = PoolPaths::new(&dir);
        paths.ensure_base_dirs().unwrap();
        let vol_id = "ns-pvc-1";
        std::fs::create_dir_all(paths.volume_data_dir(vol_id).unwrap()).unwrap();
        std::fs::create_dir_all(paths.volume_trash_dir(vol_id).unwrap()).unwrap();
        std::fs::write(paths.volume_data_dir(vol_id).unwrap().join("a.bin"), vec![0u8; 4096]).unwrap();
        let meta = VolumeMeta::new(vol_id.into(), "ns".into(), "pvc".into(), "pv".into(), 7, "arcio/".into());
        meta.save_atomic(&paths.volume_meta_path(vol_id).unwrap()).unwrap();

        cmd_reconcile(&paths, vol_id).unwrap();
        let s1 = ClusterSummary::read(&paths.baseline_slot_path()).unwrap();
        let e1 = s1.volumes.get(&hex::encode(meta.vol_uuid)).unwrap();
        assert_eq!(e1.baseline_epoch, 1);
        assert_eq!(e1.logical_used, 4096);

        cmd_reconcile(&paths, vol_id).unwrap();
        let s2 = ClusterSummary::read(&paths.baseline_slot_path()).unwrap();
        let e2 = s2.volumes.get(&hex::encode(meta.vol_uuid)).unwrap();
        assert_eq!(e2.baseline_epoch, 2);

        // Move to .vol_trash (plant an older duplicate too) and restore under new_vol_id
        let older_trash = paths.vol_trash_dir().join(format!("{}_1600000000_000001", vol_id));
        std::fs::create_dir_all(older_trash.join("data")).unwrap();
        std::fs::write(older_trash.join("data").join("old.bin"), b"old").unwrap();
        let trashed = paths.vol_trash_dir().join(format!("{}_1700000000_abc123", vol_id));
        std::fs::rename(paths.volume_root(vol_id).unwrap(), &trashed).unwrap();
        cmd_pvc_restore(&paths, vol_id, Some("ns-pvc-restored")).unwrap();
        let m2 = VolumeMeta::load(&paths.volume_meta_path("ns-pvc-restored").unwrap()).unwrap();
        assert_eq!(m2.vol_id, "ns-pvc-restored");
        assert_eq!(m2.storage_id(), vol_id);
        // Verified newest trash snapshot was restored (contains a.bin, not old.bin)
        assert!(paths
            .volume_data_dir("ns-pvc-restored")
            .unwrap()
            .join("a.bin")
            .exists());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_cli_boolean_set_flags_and_stub_symlink_safety_and_hardlinks() {
        // Clap boolean value flags (--to-flash=false, --s3-path-style=false, --query)
        let w = Cli::try_parse_from([
            "arcctl",
            "warmup",
            "--vol-id",
            "vol-1",
            "--to-flash",
            "false",
        ])
        .unwrap();
        match w.cmd {
            Command::Warmup { to_flash, .. } => assert!(!to_flash),
            _ => panic!("expected Warmup"),
        }
        let t = Cli::try_parse_from(["arcctl", "trace", "--vol-id", "vol-1", "--query"]).unwrap();
        match t.cmd {
            Command::Trace { query, .. } => assert!(query),
            _ => panic!("expected Trace"),
        }
        let i = Cli::try_parse_from([
            "arcctl",
            "import-s3",
            "ext-bucket",
            "prefix/",
            "vol-1",
            "--s3-endpoint",
            "https://s3.example.com",
            "--s3-path-style",
            "false",
        ])
        .unwrap();
        match i.cmd {
            Command::ImportS3 { s3, .. } => assert!(!s3.s3_path_style),
            _ => panic!("expected ImportS3"),
        }

        // create_cold_stub replaces symlink without truncating target AND handles 0444 re-import
        let dir = std::env::temp_dir().join(format!("arcctl_stub_safe_{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let victim = dir.join("victim.txt");
        std::fs::write(&victim, b"precious").unwrap();
        let stub = dir.join("link.bin");
        std::os::unix::fs::symlink(&victim, &stub).unwrap();
        let spec = TierSpec::External {
            bucket: "b".into(),
            key: "k".into(),
            sz: 123,
        };
        create_cold_stub(&stub, &spec, 0, 0, 0o444, 1700000000, 0).unwrap();
        assert_eq!(std::fs::read(&victim).unwrap(), b"precious");
        // Re-importing over the 0444 stub succeeds without EACCES
        create_cold_stub(&stub, &spec, 0, 0, 0o444, 1700000001, 0).unwrap();

        // Hardlink deduplication & .arc_tmp.* exclusion in scan_tree_usage_iterative
        let hdir = dir.join("hl");
        std::fs::create_dir_all(&hdir).unwrap();
        std::fs::write(hdir.join("f1"), vec![1u8; 4096]).unwrap();
        std::fs::hard_link(hdir.join("f1"), hdir.join("f2")).unwrap();
        std::fs::write(hdir.join(".arc_tmp.inflight123"), vec![9u8; 8192]).unwrap();
        let mut seen = HashSet::new();
        let (log, fl, _s3, inodes) = scan_tree_usage_iterative(&hdir, &mut seen).unwrap();
        assert_eq!(log, 4096);
        assert_eq!(fl, 4096);
        assert_eq!(inodes, 1);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_cli_exposes_package_version() {
        use clap::CommandFactory;
        assert_eq!(Cli::command().get_version(), Some(env!("CARGO_PKG_VERSION")));
    }

    #[test]
    fn test_reconcile_honors_count_trash_and_fails_closed_on_corrupt_baseline() {
        let dir = std::env::temp_dir().join(format!("arcctl_reconcile_cfg_{}", Uuid::new_v4()));
        let paths = PoolPaths::new(&dir);
        paths.ensure_base_dirs().unwrap();
        let vol_id = "ns-pvc-notrash";
        std::fs::create_dir_all(paths.volume_data_dir(vol_id).unwrap()).unwrap();
        std::fs::create_dir_all(paths.volume_trash_dir(vol_id).unwrap()).unwrap();
        std::fs::write(paths.volume_data_dir(vol_id).unwrap().join("live.bin"), vec![1u8; 4096])
            .unwrap();
        std::fs::write(
            paths.volume_trash_dir(vol_id).unwrap().join("trashed.bin"),
            vec![2u8; 8192],
        )
        .unwrap();
        let mut meta =
            VolumeMeta::new(vol_id.into(), "ns".into(), "pvc".into(), "pv".into(), 7, "arcio/".into());
        meta.count_trash_in_quota = false;
        meta.save_atomic(&paths.volume_meta_path(vol_id).unwrap())
            .unwrap();

        cmd_reconcile(&paths, vol_id).unwrap();
        let sum = ClusterSummary::read(&paths.baseline_slot_path()).unwrap();
        let e = sum.volumes.get(&hex::encode(meta.vol_uuid)).unwrap();
        assert_eq!(e.logical_used, 4096, "trash excluded when count_trash_in_quota=false");
        assert_eq!(e.trash_used, 8192);
        assert_eq!(e.flash_used, 4096 + 8192);

        // Corrupt baseline.slot MUST fail closed instead of silently overwriting with empty map
        std::fs::write(paths.baseline_slot_path(), b"corrupt-non-json").unwrap();
        assert!(cmd_reconcile(&paths, vol_id).is_err());

        // pvc-restore without .meta.json MUST fail cleanly without moving into volumes/
        let broken_trash = paths.vol_trash_dir().join("broken_1700000000_abcdef");
        std::fs::create_dir_all(broken_trash.join("data")).unwrap();
        assert!(cmd_pvc_restore(&paths, "broken", None).is_err());
        assert!(!paths.volume_root("broken").unwrap().exists());

        let _ = std::fs::remove_dir_all(&dir);
    }
}
