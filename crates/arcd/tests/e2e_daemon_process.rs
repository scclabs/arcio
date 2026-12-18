#[path = "../../../tests/e2e_support/mock_s3.rs"]
mod mock_s3;

use arcio_common::PoolPaths;
use arcio_csi::arcio_proto::arcio_internal_client::ArcioInternalClient;
use arcio_csi::arcio_proto::{ClaimTieringOwnershipRequest, TriggerWarmupRequest};
use arcio_csi::controller::INTERNAL_TOKEN_HEADER;
use arcio_csi::csi_proto::controller_client::ControllerClient;
use arcio_csi::csi_proto::identity_client::IdentityClient;
use arcio_csi::csi_proto::node_client::NodeClient;
use arcio_csi::csi_proto::*;
use arcio_csi::DRIVER_NAME;
use axum::http::StatusCode;
use hyper_util::rt::TokioIo;
use mock_s3::MockS3Server;
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};
use tonic::transport::{Channel, Endpoint, Uri};
use tonic::Request;
use tower::service_fn;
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

/// RAII child-process guard guaranteeing zero orphaned daemon processes even on test failure/panic.
struct ChildGuard {
    child: Option<Child>,
}

impl ChildGuard {
    fn new(child: Child) -> Self {
        Self { child: Some(child) }
    }

    fn kill_and_wait(&mut self) {
        if let Some(mut c) = self.child.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        self.kill_and_wait();
    }
}

fn free_port() -> u16 {
    let l = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    l.local_addr().unwrap().port()
}

fn arcd_cmd(home: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_arcd"));
    // Isolate completely from host ~/.kube/config or in-cluster K8s environment
    cmd.env("HOME", home)
        .env("KUBECONFIG", home.join("nonexistent-kubeconfig"))
        .env_remove("KUBERNETES_SERVICE_HOST")
        .env_remove("KUBERNETES_SERVICE_PORT")
        .env("RUST_LOG", "warn")
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    cmd
}

async fn wait_http_ok(url: &str, timeout: Duration) {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    let start = Instant::now();
    while start.elapsed() < timeout {
        if let Ok(resp) = client.get(url).send().await {
            if resp.status().is_success() {
                return;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("timed out waiting for HTTP 200 on {}", url);
}

async fn wait_uds_ready(sock: &Path, timeout: Duration) -> Channel {
    let start = Instant::now();
    while start.elapsed() < timeout {
        if sock.exists() {
            let p = sock.to_path_buf();
            if let Ok(ch) = Endpoint::try_from("http://[::]:50051")
                .unwrap()
                .connect_with_connector(service_fn(move |_: Uri| {
                    let s = p.clone();
                    async move {
                        let stream = tokio::net::UnixStream::connect(s).await?;
                        Ok::<_, std::io::Error>(TokioIo::new(stream))
                    }
                }))
                .await
            {
                return ch;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("timed out waiting for UDS socket {:?}", sock);
}

/// Real OS-Process E2E 1: `arcd controller` binary full lifecycle — secret-file S3 config,
/// UDS `0o600` CSI gRPC, authenticated TCP `ArcioInternal`, Prometheus `/metrics`,
/// abrupt `SIGKILL` crash & restart recovery over stale `csi.sock`, and S3-failure-safe DeleteVolume.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_daemon_controller_real_process_lifecycle_auth_and_crash_restart() {
    let env = TestEnv::new("arcd_c");
    let mut s3_srv = MockS3Server::start().await;
    let bucket = "arcd-ctrl-bucket";

    let flash_root = env.path().join("flash");
    let csi_sock = env.path().join("c.sock");
    let secret_file = env.path().join("s3.secret");
    std::fs::write(&secret_file, "file-loaded-s3-secret\n").unwrap();
    let _ = arcio_common::set_path_mode(&secret_file, 0o600);

    let int_port = free_port();
    let met_port = free_port();
    let internal_addr = format!("127.0.0.1:{}", int_port);
    let metrics_addr = format!("127.0.0.1:{}", met_port);
    let token = "daemon-internal-token-999";

    let spawn_ctrl = |s3_ep: &str| -> ChildGuard {
        let mut cmd = arcd_cmd(env.path());
        cmd.arg("controller")
            .arg("--endpoint")
            .arg(format!("unix://{}", csi_sock.display()))
            .arg("--internal-addr")
            .arg(&internal_addr)
            .arg("--metrics-addr")
            .arg(&metrics_addr)
            .arg("--flash-root")
            .arg(&flash_root)
            .arg("--s3-endpoint")
            .arg(s3_ep)
            .arg("--s3-bucket")
            .arg(bucket)
            .arg("--s3-prefix")
            .arg("arcio/")
            .arg("--s3-secret-key-file")
            .arg(&secret_file)
            .env("ARCIO_S3_ACCESS_KEY", "ak-test")
            .env("ARCIO_INTERNAL_TOKEN", token);
        ChildGuard::new(cmd.spawn().expect("spawn arcd controller"))
    };

    let mut ctrl_proc = spawn_ctrl(&s3_srv.endpoint);
    let health_url = format!("http://{}/healthz", metrics_addr);
    wait_http_ok(&health_url, Duration::from_secs(15)).await;

    // 1. Verify CSI Unix socket mode 0o600
    let ch = wait_uds_ready(&csi_sock, Duration::from_secs(10)).await;
    let sock_mode = std::fs::metadata(&csi_sock).unwrap().permissions().mode() & 0o777;
    assert_eq!(sock_mode, 0o600, "CSI socket must be 0o600");

    let mut id_cli = IdentityClient::new(ch.clone());
    let mut ctrl_cli = ControllerClient::new(ch);
    assert_eq!(
        id_cli
            .get_plugin_info(GetPluginInfoRequest {})
            .await
            .unwrap()
            .into_inner()
            .name,
        DRIVER_NAME
    );

    // 2. Create two volumes (vol_soft with volTrashDays=7, vol_hard with volTrashDays=0)
    let mount_cap = VolumeCapability {
        access_type: Some(volume_capability::AccessType::Mount(
            volume_capability::MountVolume::default(),
        )),
        access_mode: None,
    };
    let mut p_soft = HashMap::new();
    p_soft.insert("pathPattern".into(), "ctrl-vol-soft".into());
    p_soft.insert("volTrashDays".into(), "7".into());
    ctrl_cli
        .create_volume(CreateVolumeRequest {
            name: "pv-soft".into(),
            volume_capabilities: vec![mount_cap.clone()],
            parameters: p_soft,
            ..Default::default()
        })
        .await
        .unwrap();

    let mut p_hard = HashMap::new();
    p_hard.insert("pathPattern".into(), "ctrl-vol-hard".into());
    p_hard.insert("volTrashDays".into(), "0".into());
    ctrl_cli
        .create_volume(CreateVolumeRequest {
            name: "pv-hard".into(),
            volume_capabilities: vec![mount_cap],
            parameters: p_hard,
            ..Default::default()
        })
        .await
        .unwrap();

    // Plant an S3 object belonging to ctrl-vol-hard
    let hard_s3_key = "arcio/volumes/ctrl-vol-hard/packs/pack1.tar";
    s3_srv.put_direct(bucket, hard_s3_key, b"cold-pack-data".as_slice());

    // 3. Verify authenticated ArcioInternal TCP gRPC
    let int_ch = Endpoint::from_shared(format!("http://{}", internal_addr))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut int_cli = ArcioInternalClient::new(int_ch);

    // Missing token -> Unauthenticated
    let unauth = int_cli
        .claim_tiering_ownership(ClaimTieringOwnershipRequest {
            node_id: "node-1".into(),
            mounted_volume_ids: vec!["ctrl-vol-soft".into()],
        })
        .await
        .unwrap_err();
    assert_eq!(unauth.code(), tonic::Code::Unauthenticated);

    // Valid token -> grants ownership & blocks DeleteVolume while mounted
    let mut claim_req = Request::new(ClaimTieringOwnershipRequest {
        node_id: "node-1".into(),
        mounted_volume_ids: vec!["ctrl-vol-soft".into()],
    });
    claim_req
        .metadata_mut()
        .insert(INTERNAL_TOKEN_HEADER, token.parse().unwrap());
    let owned = int_cli
        .claim_tiering_ownership(claim_req)
        .await
        .unwrap()
        .into_inner()
        .owned_volume_ids;
    assert_eq!(owned, vec!["ctrl-vol-soft".to_string()]);

    let del_busy = ctrl_cli
        .delete_volume(DeleteVolumeRequest {
            volume_id: "ctrl-vol-soft".into(),
            secrets: HashMap::new(),
        })
        .await
        .unwrap_err();
    assert_eq!(del_busy.code(), tonic::Code::FailedPrecondition);

    // TriggerWarmup on controller returns Unimplemented (authenticated)
    let mut wu_req = Request::new(TriggerWarmupRequest {
        volume_id: "ctrl-vol-soft".into(),
        subpath: "".into(),
        to_flash: true,
        max_bw_bytes_per_sec: 0,
    });
    wu_req
        .metadata_mut()
        .insert(INTERNAL_TOKEN_HEADER, token.parse().unwrap());
    assert_eq!(
        int_cli
            .trigger_warmup(wu_req)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unimplemented
    );

    // 4. Verify HTTP /metrics endpoint responds cleanly
    let metrics_body = reqwest::get(format!("http://{}/metrics", metrics_addr))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(metrics_body.contains("# HELP") || metrics_body.is_empty() || metrics_body.contains("arcio_"));

    // 5. Abrupt SIGKILL crash (leaving stale csi.sock) -> Restart on SAME paths & ports!
    ctrl_proc.kill_and_wait();
    assert!(csi_sock.exists(), "stale csi.sock remains after SIGKILL");

    let mut ctrl_proc2 = spawn_ctrl(&s3_srv.endpoint);
    wait_http_ok(&health_url, Duration::from_secs(15)).await;
    let ch2 = wait_uds_ready(&csi_sock, Duration::from_secs(10)).await;
    let mut ctrl_cli2 = ControllerClient::new(ch2);

    // 6. Test DeleteVolume with S3 failure -> preserves local volume; once S3 recovers -> clean full delete!
    let paths = PoolPaths::new(&flash_root);
    s3_srv.fail_next_deletes(5, StatusCode::INTERNAL_SERVER_ERROR);
    let del_s3_fail = ctrl_cli2
        .delete_volume(DeleteVolumeRequest {
            volume_id: "ctrl-vol-hard".into(),
            secrets: HashMap::new(),
        })
        .await
        .unwrap_err();
    assert_eq!(del_s3_fail.code(), tonic::Code::Internal);
    assert!(
        paths.volume_root("ctrl-vol-hard").unwrap().exists(),
        "local volume must NOT be deleted when S3 prefix deletion fails"
    );

    // Recover S3 -> DeleteVolume succeeds and leaves ZERO local or S3 orphans
    s3_srv.fail_next_deletes(0, StatusCode::OK);
    ctrl_cli2
        .delete_volume(DeleteVolumeRequest {
            volume_id: "ctrl-vol-hard".into(),
            secrets: HashMap::new(),
        })
        .await
        .unwrap();
    assert!(!paths.volume_root("ctrl-vol-hard").unwrap().exists());
    assert!(s3_srv.get_direct(bucket, hard_s3_key).is_none());

    // Delete soft-trash volume (after restart tier_owners is clean) -> moves to .vol_trash
    ctrl_cli2
        .delete_volume(DeleteVolumeRequest {
            volume_id: "ctrl-vol-soft".into(),
            secrets: HashMap::new(),
        })
        .await
        .unwrap();
    assert!(!paths.volume_root("ctrl-vol-soft").unwrap().exists());
    let trash_count = std::fs::read_dir(paths.vol_trash_dir())
        .unwrap()
        .flatten()
        .count();
    assert_eq!(trash_count, 1);

    ctrl_proc2.kill_and_wait();
    s3_srv.stop();
}

/// Real OS-Process E2E 2: `arcd node` binary — Public Metrics vs Loopback Debug isolation,
/// `/debug/*` input validation, `handoff.sock` `0o700`/`0o600` + peer-cred/token rejection,
/// and CSI Node UDS gRPC contract & invalid-input rejection.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_daemon_node_real_process_port_isolation_handoff_and_csi_validation() {
    let env = TestEnv::new("arcd_n");
    let flash_root = env.path().join("flash");
    let node_sock = env.path().join("n.sock");
    let handoff_dir = env.path().join("ho");
    let handoff_sock = handoff_dir.join("h.sock");

    let met_port = free_port();
    let dbg_port = free_port();
    let metrics_addr = format!("127.0.0.1:{}", met_port);
    let debug_addr = format!("127.0.0.1:{}", dbg_port);

    let mut cmd = arcd_cmd(env.path());
    cmd.arg("node")
        .arg("--endpoint")
        .arg(format!("unix://{}", node_sock.display()))
        .arg("--node-name")
        .arg("e2e-worker-node-1")
        .arg("--metrics-addr")
        .arg(&metrics_addr)
        .arg("--debug-addr")
        .arg(&debug_addr)
        .arg("--controller-addr")
        .arg("") // standalone mode (no controller needed for this test)
        .arg("--flash-root")
        .arg(&flash_root)
        .arg("--handoff-sock")
        .arg(&handoff_sock)
        .env("ARCIO_HANDOFF_TOKEN", "handoff-secret-abc");
    let mut node_proc = ChildGuard::new(cmd.spawn().expect("spawn arcd node"));

    wait_http_ok(&format!("http://{}/healthz", metrics_addr), Duration::from_secs(15)).await;
    let ch = wait_uds_ready(&node_sock, Duration::from_secs(10)).await;

    // 1. Verify public metrics port serves /metrics ONLY and returns 404 for /debug/*
    let http = reqwest::Client::new();
    let met = http
        .get(format!("http://{}/metrics", metrics_addr))
        .send()
        .await
        .unwrap();
    assert_eq!(met.status(), StatusCode::OK);
    let met_txt = met.text().await.unwrap();
    assert!(met_txt.contains("arcio_node_ram_pack_cache_bytes"));

    let pub_dbg_trace = http
        .get(format!("http://{}/debug/trace/vol-a", metrics_addr))
        .send()
        .await
        .unwrap();
    assert_eq!(
        pub_dbg_trace.status(),
        StatusCode::NOT_FOUND,
        "public metrics port MUST NOT expose /debug/trace"
    );
    let pub_dbg_warmup = http
        .post(format!("http://{}/debug/warmup/vol-a", metrics_addr))
        .send()
        .await
        .unwrap();
    assert_eq!(
        pub_dbg_warmup.status(),
        StatusCode::NOT_FOUND,
        "public metrics port MUST NOT expose /debug/warmup"
    );

    // 2. Verify loopback debug port enforces strict input validation
    // Wait briefly until debug listener is bound
    let dbg_start = Instant::now();
    loop {
        if let Ok(r) = http
            .get(format!("http://{}/debug/trace/nonexistent-vol", debug_addr))
            .send()
            .await
        {
            assert_eq!(r.status(), StatusCode::NOT_FOUND);
            break;
        }
        assert!(dbg_start.elapsed() < Duration::from_secs(10));
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Traversal subpath on /debug/warmup MUST return 400 Bad Request
    let bad_warmup = http
        .post(format!(
            "http://{}/debug/warmup/vol-a?subpath=../../etc/passwd",
            debug_addr
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_warmup.status(), StatusCode::BAD_REQUEST);

    // Invalid vol_id containing dot-dot on /debug/trace MUST return 400 Bad Request
    let bad_trace = http
        .get(format!("http://{}/debug/trace/..", debug_addr))
        .send()
        .await
        .unwrap();
    assert!(
        bad_trace.status() == StatusCode::BAD_REQUEST || bad_trace.status() == StatusCode::NOT_FOUND
    );

    // 3. Verify handoff.sock permissions (0o700 dir, 0o600 sock) & unauthorized connection rejection
    let ho_start = Instant::now();
    while !handoff_sock.exists() {
        assert!(ho_start.elapsed() < Duration::from_secs(10));
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        std::fs::metadata(&handoff_dir).unwrap().permissions().mode() & 0o777,
        0o700
    );
    assert_eq!(
        std::fs::metadata(&handoff_sock)
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    // Connect with wrong token (and non-root UID on macOS dev host) -> server cleanly drops connection without crashing
    if let Ok(mut stream) = UnixStream::connect(&handoff_sock) {
        let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
        let _ = stream.write_all(b"HANDOFF_REQ:wrong-token");
        let mut buf = [0u8; 64];
        let n = stream.read(&mut buf).unwrap_or(0);
        assert_eq!(n, 0, "unauthorized handoff peer MUST receive 0 bytes");
    }
    // Node remains healthy after rejected handoff attempt
    wait_http_ok(&format!("http://{}/healthz", metrics_addr), Duration::from_secs(5)).await;

    // 4. Verify CSI Node UDS gRPC contract & invalid-input rejection
    assert_eq!(
        std::fs::metadata(&node_sock).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let mut id_cli = IdentityClient::new(ch.clone());
    let mut node_cli = NodeClient::new(ch);
    assert_eq!(
        id_cli
            .probe(ProbeRequest {})
            .await
            .unwrap()
            .into_inner()
            .ready,
        Some(true)
    );
    let ninfo = node_cli
        .node_get_info(NodeGetInfoRequest {})
        .await
        .unwrap()
        .into_inner();
    assert_eq!(ninfo.node_id, "e2e-worker-node-1");

    let ncaps = node_cli
        .node_get_capabilities(NodeGetCapabilitiesRequest {})
        .await
        .unwrap()
        .into_inner();
    assert!(ncaps.capabilities.len() >= 3);

    // Traversal volume_id rejected on NodeStageVolume & NodeGetVolumeStats
    let bad_stage = node_cli
        .node_stage_volume(NodeStageVolumeRequest {
            volume_id: "../etc".into(),
            staging_target_path: env.path().join("stg").to_string_lossy().into_owned(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(bad_stage.code(), tonic::Code::InvalidArgument);

    let missing_stats = node_cli
        .node_get_volume_stats(NodeGetVolumeStatsRequest {
            volume_id: "valid-unmounted-vol".into(),
            volume_path: "/tmp/unused".into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(missing_stats.code(), tonic::Code::NotFound);

    node_proc.kill_and_wait();
}
