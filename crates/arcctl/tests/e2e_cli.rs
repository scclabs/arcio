#[path = "../../../tests/e2e_support/mock_s3.rs"]
mod mock_s3;

use arcio_common::{ClusterSummary, PoolPaths, PvcSummaryEntry, TierSpec, VolumeMeta, XATTR_TIER};
use arcio_fuse::sys;
use axum::extract::{Path as AxumPath, Query};
use axum::http::StatusCode;
use axum::routing::post;
use axum::Router;
use mock_s3::MockS3Server;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::ffi::CString;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use uuid::Uuid;

struct TestEnv {
    root: PathBuf,
}

impl TestEnv {
    fn new(prefix: &str) -> Self {
        let short = &Uuid::new_v4().simple().to_string()[..8];
        let root = std::env::temp_dir().join(format!("{}_{}", prefix, short));
        std::fs::create_dir_all(&root).unwrap();
        Self { root }
    }

    fn path(&self) -> &Path {
        &self.root
    }
}

impl Drop for TestEnv {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn run_arcctl(flash_root: &Path, args: &[&str], envs: &[(&str, &str)]) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_arcctl"));
    cmd.arg("--flash-root").arg(flash_root);
    cmd.args(args);
    for (k, v) in envs {
        cmd.env(k, v);
    }
    cmd.output().expect("execute arcctl binary")
}

fn backdate_mtime(path: &Path, secs_ago: u64) {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let target = now.saturating_sub(secs_ago) as i64;
    let times = [
        libc::timeval {
            tv_sec: target as _,
            tv_usec: 0,
        },
        libc::timeval {
            tv_sec: target as _,
            tv_usec: 0,
        },
    ];
    let cpath = CString::new(path.to_string_lossy().as_bytes()).unwrap();
    assert_eq!(unsafe { libc::utimes(cpath.as_ptr(), times.as_ptr()) }, 0);
}

/// CLI E2E 1: `info`, `quota-reconcile`, `pvc-trash-list`, `pvc-restore` (including prefix-collision
/// isolation, baseline_epoch bumping, `.meta.json` update, and traversal input rejection).
#[test]
fn e2e_cli_info_reconcile_and_pvc_trash_restore() {
    let env = TestEnv::new("cli_ops");
    let pool = env.path().join("pool");
    let paths = PoolPaths::new(&pool);
    paths.ensure_base_dirs().unwrap();

    // 1. Create active volume with 1 hot file + 1 cold stub (xattr user.arc.tier) + 1 trash file
    let vol_id = "prod-vol-1".to_string();
    let data_dir = paths.volume_data_dir(&vol_id).unwrap();
    let trash_dir = paths.volume_trash_dir(&vol_id).unwrap();
    std::fs::create_dir_all(&data_dir).unwrap();
    std::fs::create_dir_all(&trash_dir).unwrap();
    let meta = VolumeMeta::new(
        vol_id.clone(),
        "prod".into(),
        "pvc-1".into(),
        "pv-1".into(),
        7,
        "arcio/".into(),
    );
    meta.save_atomic(&paths.volume_meta_path(&vol_id).unwrap())
        .unwrap();

    std::fs::write(data_dir.join("hot.bin"), vec![1u8; 4096]).unwrap();
    let cold_path = data_dir.join("cold.bin");
    std::fs::write(&cold_path, b"").unwrap();
    {
        let f = std::fs::File::open(&cold_path).unwrap();
        let spec = TierSpec::Pack {
            pack_id: "2026-12/p_01.tar".into(),
            off: 512,
            len: 8192,
            sz: 8192,
            xxh3: 0x1234,
        };
        let cname = CString::new(XATTR_TIER).unwrap();
        sys::setxattr_fd(f.as_raw_fd(), &cname, spec.encode().as_bytes(), 0).unwrap();
    }
    std::fs::write(trash_dir.join("deleted.bin"), vec![2u8; 1024]).unwrap();

    // Run quota-reconcile -> computes exact flash=5120 (4096 data + 1024 trash), s3=8192, logical=13312, trash=1024, epoch=1
    let out = run_arcctl(&pool, &["quota-reconcile", "--vol-id", &vol_id], &[]);
    assert!(
        out.status.success(),
        "quota-reconcile failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let base = ClusterSummary::read(&paths.baseline_slot_path()).unwrap();
    let key = hex::encode(meta.vol_uuid);
    let ent = base.volumes.get(&key).expect("reconciled entry present");
    assert_eq!(ent.baseline_epoch, 1);
    assert_eq!(ent.flash_used, 5120);
    assert_eq!(ent.s3_used, 8192);
    assert_eq!(ent.logical_used, 13312);
    assert_eq!(ent.trash_used, 1024);

    // Second quota-reconcile increments baseline_epoch -> 2
    let out2 = run_arcctl(&pool, &["quota-reconcile", "--vol-id", &vol_id], &[]);
    assert!(out2.status.success());
    let base2 = ClusterSummary::read(&paths.baseline_slot_path()).unwrap();
    assert_eq!(base2.volumes.get(&key).unwrap().baseline_epoch, 2);

    // Invalid traversal vol_id MUST fail with non-zero exit code
    let bad = run_arcctl(&pool, &["quota-reconcile", "--vol-id", "../etc"], &[]);
    assert!(!bad.status.success());

    // 2. Write cluster_summary.bin and verify `arcctl info` output
    let mut sum = ClusterSummary::default();
    sum.active_nodes.push("node-a".into());
    sum.volumes.insert(
        key.clone(),
        PvcSummaryEntry {
            vol_uuid: meta.vol_uuid,
            vol_id: vol_id.clone(),
            logical_used: 12288,
            flash_used: 4096,
            s3_used: 8192,
            inodes_used: 2,
            ..Default::default()
        },
    );
    sum.write_atomic(&paths.cluster_summary_path()).unwrap();
    let info_out = run_arcctl(&pool, &["info"], &[]);
    assert!(info_out.status.success());
    let info_txt = String::from_utf8_lossy(&info_out.stdout);
    assert!(info_txt.contains("prod-vol-1"), "info stdout: {}", info_txt);
    assert!(info_txt.contains("node-a"), "info stdout: {}", info_txt);

    // 3. Populate `.vol_trash` with prefix-collision twin (`vol-1_1700000000_aaa` vs `vol-10_1700000000_bbb`)
    let t_twin = paths.vol_trash_dir().join("vol-10_1700000000_bbb");
    std::fs::create_dir_all(t_twin.join("data")).unwrap();
    std::fs::write(t_twin.join("data/twin.txt"), b"wrong-vol").unwrap();
    VolumeMeta::new(
        "vol-10".into(),
        "default".into(),
        "pvc-10".into(),
        "pv-10".into(),
        7,
        "arcio/".into(),
    )
    .save_atomic(&t_twin.join(".meta.json"))
    .unwrap();

    let t_target = paths.vol_trash_dir().join("vol-1_1700000001_aaa");
    std::fs::create_dir_all(t_target.join("data")).unwrap();
    std::fs::write(t_target.join("data/secret.txt"), b"right-vol").unwrap();
    VolumeMeta::new(
        "vol-1".into(),
        "default".into(),
        "pvc-1".into(),
        "pv-1".into(),
        7,
        "arcio/".into(),
    )
    .save_atomic(&t_target.join(".meta.json"))
    .unwrap();

    let list_out = run_arcctl(&pool, &["pvc-trash-list"], &[]);
    assert!(list_out.status.success());
    let list_txt = String::from_utf8_lossy(&list_out.stdout);
    assert!(list_txt.contains("vol-1_1700000001_aaa"));
    assert!(list_txt.contains("vol-10_1700000000_bbb"));

    // Restore `vol-1` -> `vol-1-restored`: must match ONLY `vol-1_*`, leave `vol-10_*` untouched, and update .meta.json!
    let rest_out = run_arcctl(
        &pool,
        &[
            "pvc-restore",
            "--vol-id",
            "vol-1",
            "--new-vol-id",
            "vol-1-restored",
        ],
        &[],
    );
    assert!(
        rest_out.status.success(),
        "pvc-restore failed: {}",
        String::from_utf8_lossy(&rest_out.stderr)
    );
    assert_eq!(
        std::fs::read(
            paths
                .volume_data_dir("vol-1-restored")
                .unwrap()
                .join("secret.txt")
        )
        .unwrap(),
        b"right-vol"
    );
    let restored_meta =
        VolumeMeta::load(&paths.volume_meta_path("vol-1-restored").unwrap()).unwrap();
    assert_eq!(restored_meta.vol_id, "vol-1-restored");
    assert!(t_twin.exists(), "prefix-collision twin vol-10 MUST remain untouched");

    // Restoring onto an already-existing volume MUST fail cleanly
    let collide_out = run_arcctl(
        &pool,
        &[
            "pvc-restore",
            "--vol-id",
            "vol-10",
            "--new-vol-id",
            "vol-1-restored",
        ],
        &[],
    );
    assert!(!collide_out.status.success());
}

/// CLI E2E 2: `migrate` (hot/cold split + S3 `.tar` packing + permission preservation + symlink safety)
/// & `import-s3` (external bucket zero-copy stubs + paginated listing + malicious key rejection).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_cli_migrate_and_import_s3() {
    let env = TestEnv::new("cli_s3");
    let mut s3_srv = MockS3Server::start().await;
    let bucket = "arcio-cli-bucket";
    let ext_bucket = "external-datalake";

    let pool = env.path().join("pool");
    let paths = PoolPaths::new(&pool);
    paths.ensure_base_dirs().unwrap();
    let secret_file = env.path().join("secret.key");
    std::fs::write(&secret_file, "cli-secret-value\n").unwrap();

    // 1. Prepare legacy source tree with hot file (fresh, mode 0o640), cold file (aged 48h), and escaping symlink
    let src_dir = env.path().join("legacy_src");
    std::fs::create_dir_all(src_dir.join("sub")).unwrap();
    let victim = env.path().join("outside_victim.txt");
    std::fs::write(&victim, b"SECRET_OUTSIDE").unwrap();

    let hot_src = src_dir.join("sub/fresh.txt");
    std::fs::write(&hot_src, b"fresh-hot-payload").unwrap();
    std::fs::set_permissions(&hot_src, std::fs::Permissions::from_mode(0o640)).unwrap();

    let cold_src = src_dir.join("sub/old.bin");
    std::fs::write(&cold_src, vec![0xCCu8; 32 * 1024]).unwrap();
    backdate_mtime(&cold_src, 48 * 3600);

    std::os::unix::fs::symlink(&victim, src_dir.join("escape_sym")).unwrap();

    // Reject raw --s3-secret-key CLI flag (security invariant)
    let raw_secret_attempt = run_arcctl(
        &pool,
        &[
            "migrate",
            "--s3-secret-key",
            "leaked",
            src_dir.to_str().unwrap(),
            "mig-vol",
        ],
        &[],
    );
    assert!(!raw_secret_attempt.status.success());

    // Migrate into non-existent destination volume must fail cleanly
    let mig_missing = run_arcctl(
        &pool,
        &[
            "migrate",
            "--cold-older-than",
            "24h",
            src_dir.to_str().unwrap(),
            "nonexistent-vol",
            "--s3-endpoint",
            &s3_srv.endpoint,
            "--s3-bucket",
            bucket,
            "--s3-prefix",
            "arcio/",
            "--s3-secret-key-file",
            secret_file.to_str().unwrap(),
        ],
        &[("ARCIO_S3_ACCESS_KEY", "ak")],
    );
    assert!(!mig_missing.status.success());

    // Provision destination volumes (`mig-vol` and `imp-vol`)
    for vid in ["mig-vol", "imp-vol"] {
        std::fs::create_dir_all(paths.volume_data_dir(vid).unwrap()).unwrap();
        std::fs::create_dir_all(paths.volume_trash_dir(vid).unwrap()).unwrap();
        VolumeMeta::new(
            vid.into(),
            "default".into(),
            vid.into(),
            vid.into(),
            7,
            "arcio/".into(),
        )
        .save_atomic(&paths.volume_meta_path(vid).unwrap())
        .unwrap();
    }

    // Run real `arcctl migrate` with `--cold-older-than 24h` and `--s3-secret-key-file`
    let mig_out = run_arcctl(
        &pool,
        &[
            "migrate",
            "--cold-older-than",
            "24h",
            src_dir.to_str().unwrap(),
            "mig-vol",
            "--s3-endpoint",
            &s3_srv.endpoint,
            "--s3-bucket",
            bucket,
            "--s3-prefix",
            "arcio/",
            "--s3-secret-key-file",
            secret_file.to_str().unwrap(),
        ],
        &[("ARCIO_S3_ACCESS_KEY", "ak")],
    );
    assert!(
        mig_out.status.success(),
        "migrate failed: {}",
        String::from_utf8_lossy(&mig_out.stderr)
    );

    let mig_data = paths.volume_data_dir("mig-vol").unwrap();
    // Hot file copied with exact content & preserved 0o640 permissions
    let migrated_hot = mig_data.join("sub/fresh.txt");
    assert_eq!(std::fs::read(&migrated_hot).unwrap(), b"fresh-hot-payload");
    assert_eq!(
        std::fs::metadata(&migrated_hot).unwrap().permissions().mode() & 0o777,
        0o640
    );
    // Cold file stubbed as 0B with valid Pack TierSpec xattr & uploaded to S3
    let migrated_cold = mig_data.join("sub/old.bin");
    assert_eq!(std::fs::metadata(&migrated_cold).unwrap().len(), 0);
    {
        let f = std::fs::File::open(&migrated_cold).unwrap();
        let cname = CString::new(XATTR_TIER).unwrap();
        let raw = sys::getxattr_fd(f.as_raw_fd(), &cname).unwrap();
        let spec = TierSpec::decode(&String::from_utf8(raw).unwrap()).unwrap();
        assert_eq!(spec.logical_size(), 32 * 1024);
    }
    assert_eq!(s3_srv.object_count(bucket), 1, "cold pack uploaded to S3");
    // Symlink MUST be preserved as a symlink (NOT dereferenced into a regular file or uploaded to S3)
    let migrated_sym = mig_data.join("escape_sym");
    assert!(
        std::fs::symlink_metadata(&migrated_sym)
            .unwrap()
            .file_type()
            .is_symlink(),
        "migrate must preserve symlink without dereferencing target"
    );
    let pack_key = &s3_srv.object_keys(bucket)[0];
    let pack_bytes = s3_srv.get_direct(bucket, pack_key).unwrap();
    assert!(
        !pack_bytes.windows(b"SECRET_OUTSIDE".len()).any(|w| w == b"SECRET_OUTSIDE"),
        "external symlink target content MUST NOT leak into S3 cold pack"
    );

    // 2. Populate external S3 bucket (with pagination page_size=2 + 1 malicious traversal key!)
    s3_srv.set_list_page_size(2);
    s3_srv.put_direct(ext_bucket, "lake/part1.parquet", b"parquet-one".as_slice());
    s3_srv.put_direct(ext_bucket, "lake/sub/part2.parquet", b"parquet-two".as_slice());
    s3_srv.put_direct(ext_bucket, "lake/sub/part3.parquet", b"parquet-three".as_slice());
    s3_srv.put_direct(ext_bucket, "lake/../../escaped.txt", b"evil".as_slice());

    let imp_out = run_arcctl(
        &pool,
        &[
            "import-s3",
            ext_bucket,
            "lake/",
            "imp-vol",
            "--target-subpath",
            "datasets",
            "--s3-endpoint",
            &s3_srv.endpoint,
            "--s3-bucket",
            bucket,
            "--s3-prefix",
            "arcio/",
            "--s3-secret-key-file",
            secret_file.to_str().unwrap(),
        ],
        &[("ARCIO_S3_ACCESS_KEY", "ak")],
    );
    assert!(
        imp_out.status.success(),
        "import-s3 failed: {}",
        String::from_utf8_lossy(&imp_out.stderr)
    );

    let imp_base = paths.volume_data_dir("imp-vol").unwrap().join("datasets");
    for (rel, exp_len) in [
        ("part1.parquet", 11u64),
        ("sub/part2.parquet", 11u64),
        ("sub/part3.parquet", 13u64),
    ] {
        let p = imp_base.join(rel);
        assert!(p.exists(), "imported stub missing: {:?}", p);
        assert_eq!(std::fs::metadata(&p).unwrap().len(), 0);
        let f = std::fs::File::open(&p).unwrap();
        let cname = CString::new(XATTR_TIER).unwrap();
        let raw = sys::getxattr_fd(f.as_raw_fd(), &cname).unwrap();
        let spec = TierSpec::decode(&String::from_utf8(raw).unwrap()).unwrap();
        assert_eq!(spec.logical_size(), exp_len);
    }
    // Malicious traversal key `lake/../../escaped.txt` MUST NOT escape into pool root!
    assert!(!paths.volume_root("imp-vol").unwrap().join("escaped.txt").exists());
    assert!(!paths.volumes_dir().join("escaped.txt").exists());

    s3_srv.stop();
}

/// CLI E2E 3: `trace` & `warmup` POST + URL encoding + non-2xx error propagation against a live HTTP debug server.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_cli_trace_and_warmup_http_contracts() {
    let env = TestEnv::new("cli_dbg");
    let pool = env.path().join("pool");

    type RecordedCalls = Arc<Mutex<Vec<(String, HashMap<String, String>)>>>;
    let recorded: RecordedCalls = Arc::new(Mutex::new(Vec::new()));
    let rec1 = recorded.clone();
    let rec2 = recorded.clone();

    let app = Router::new()
        .route(
            "/debug/trace/:vol_id",
            post(
                move |AxumPath(vol_id): AxumPath<String>,
                      Query(q): Query<HashMap<String, String>>| {
                    let r = rec1.clone();
                    async move {
                        if vol_id == "missing-vol" {
                            return (StatusCode::NOT_FOUND, "[]");
                        }
                        r.lock().push((format!("trace:{}", vol_id), q));
                        (StatusCode::OK, "[]")
                    }
                },
            ),
        )
        .route(
            "/debug/warmup/:vol_id",
            post(
                move |AxumPath(vol_id): AxumPath<String>,
                      Query(q): Query<HashMap<String, String>>| {
                    let r = rec2.clone();
                    async move {
                        if q.get("subpath").map(|s| s.contains("..")).unwrap_or(false) {
                            return (StatusCode::BAD_REQUEST, "invalid subpath");
                        }
                        r.lock().push((format!("warmup:{}", vol_id), q));
                        (StatusCode::ACCEPTED, "accepted\n")
                    }
                },
            ),
        );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let url = format!("http://{}", addr);
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    // 1. Valid trace enable POST
    let t_ok = run_arcctl(
        &pool,
        &[
            "trace",
            "--node-url",
            &url,
            "--vol-id",
            "vol-abc",
            "--slow-ms",
            "25",
        ],
        &[],
    );
    assert!(
        t_ok.status.success(),
        "trace failed: {}",
        String::from_utf8_lossy(&t_ok.stderr)
    );

    // 2. Non-2xx (404) trace response MUST fail with non-zero CLI exit code!
    let t_404 = run_arcctl(
        &pool,
        &["trace", "--node-url", &url, "--vol-id", "missing-vol"],
        &[],
    );
    assert!(!t_404.status.success(), "404 from debug server must fail CLI");

    // 3. Warmup with special chars in subpath properly URL-encoded
    let w_ok = run_arcctl(
        &pool,
        &[
            "warmup",
            "--node-url",
            &url,
            "--vol-id",
            "vol-abc",
            "--subpath",
            "dir a/b&c",
        ],
        &[],
    );
    assert!(
        w_ok.status.success(),
        "warmup failed: {}",
        String::from_utf8_lossy(&w_ok.stderr)
    );

    // 4. Warmup with traversal subpath rejected locally by arcctl before hitting network!
    let w_bad = run_arcctl(
        &pool,
        &[
            "warmup",
            "--node-url",
            &url,
            "--vol-id",
            "vol-abc",
            "--subpath",
            "../../etc/passwd",
        ],
        &[],
    );
    assert!(!w_bad.status.success());

    let calls = recorded.lock();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].0, "trace:vol-abc");
    assert_eq!(calls[0].1.get("enable").map(String::as_str), Some("true"));
    assert_eq!(calls[0].1.get("slow_ms").map(String::as_str), Some("25"));
    assert_eq!(calls[1].0, "warmup:vol-abc");
    assert_eq!(
        calls[1].1.get("subpath").map(String::as_str),
        Some("dir a/b&c")
    );

    srv.abort();
}
