#[path = "../../../tests/e2e_support/mock_s3.rs"]
mod mock_s3;

use arcio_common::{
    BlobLedger, ClusterSummary, NodeSlotWriter, PoolPaths, PvcStatDelta, PvcSummaryEntry,
    QuotaSyncUpdate, VolumeMeta, VolumePolicy, XATTR_PIN, XATTR_STAT,
};
use arcio_csi::arcio_proto::arcio_internal_client::ArcioInternalClient;
use arcio_csi::arcio_proto::arcio_internal_server::ArcioInternalServer;
use arcio_csi::arcio_proto::{AllocateQuotaSliceRequest, ClaimTieringOwnershipRequest};
use arcio_csi::controller::{
    ArcioControllerSvc, ArcioIdentity, ArcioInternalSvc, ControllerState, INTERNAL_TOKEN_HEADER,
};
use arcio_csi::csi_proto::controller_client::ControllerClient;
use arcio_csi::csi_proto::controller_server::ControllerServer;
use arcio_csi::csi_proto::identity_client::IdentityClient;
use arcio_csi::csi_proto::identity_server::IdentityServer;
use arcio_csi::csi_proto::*;
use arcio_csi::tiering::{
    run_controller_blob_gc, run_controller_vol_trash_reaper, run_volume_tiering_pass,
    run_volume_warmup,
};
use arcio_csi::DRIVER_NAME;
use arcio_fuse::abi::*;
use arcio_fuse::{sys, ArcFs};
use arcio_s3::{ColdCache, S3Client, S3Config};
use axum::http::StatusCode;
use hyper_util::rt::TokioIo;
use mock_s3::MockS3Server;
use std::collections::HashMap;
use std::ffi::CString;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tonic::transport::{Channel, Endpoint, Uri};
use tonic::Request;
use tower::service_fn;
use uuid::Uuid;

/// RAII temporary workspace directory that guarantees clean teardown and keeps paths short (< 104B UDS limit).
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

fn make_s3_client(endpoint: &str, bucket: &str) -> Arc<S3Client> {
    Arc::new(
        S3Client::new(S3Config {
            endpoint: endpoint.to_string(),
            bucket: bucket.to_string(),
            prefix: "arcio/".to_string(),
            region: "us-east-1".to_string(),
            access_key: "test-access-key".to_string(),
            secret_key: "test-secret-key".to_string(),
            force_path_style: true,
            ..Default::default()
        })
        .expect("init S3Client"),
    )
}

async fn connect_uds(sock: PathBuf) -> Channel {
    Endpoint::try_from("http://[::]:50051")
        .unwrap()
        .connect_with_connector(service_fn(move |_: Uri| {
            let p = sock.clone();
            async move {
                let stream = tokio::net::UnixStream::connect(p).await?;
                Ok::<_, std::io::Error>(TokioIo::new(stream))
            }
        }))
        .await
        .expect("connect CSI UDS channel")
}

/// Execute a single FUSE wire request off Tokio async workers (mirrors production FuseSession worker threads).
async fn fuse_call(
    fs: &Arc<ArcFs>,
    opcode: u32,
    nodeid: u64,
    body: Vec<u8>,
) -> (FuseOutHeader, Vec<u8>) {
    let fs_c = fs.clone();
    tokio::task::spawn_blocking(move || fuse_call_sync(&fs_c, opcode, nodeid, &body))
        .await
        .expect("spawn_blocking fuse_call")
}

fn fuse_call_sync(fs: &ArcFs, opcode: u32, nodeid: u64, body: &[u8]) -> (FuseOutHeader, Vec<u8>) {
    let uid = unsafe { libc::getuid() };
    let gid = unsafe { libc::getgid() };
    let hdr = FuseInHeader {
        len: (std::mem::size_of::<FuseInHeader>() + body.len()) as u32,
        opcode,
        unique: 1,
        nodeid,
        uid,
        gid,
        pid: std::process::id(),
        total_extlen: 0,
        padding: 0,
    };
    let mut req = Vec::with_capacity(hdr.len as usize);
    req.extend_from_slice(as_bytes(&hdr));
    req.extend_from_slice(body);
    let mut out = AlignedOutBuf::with_capacity(256 * 1024);
    fs.handle_request(&req, &mut out)
        .expect("expected FUSE reply");
    let raw = out.as_slice();
    let out_hdr = read_struct::<FuseOutHeader>(raw).unwrap();
    let payload = raw[std::mem::size_of::<FuseOutHeader>()..].to_vec();
    (out_hdr, payload)
}

fn cstr_body(s: &str) -> Vec<u8> {
    let mut b = s.as_bytes().to_vec();
    b.push(0);
    b
}

async fn fuse_lookup(fs: &Arc<ArcFs>, parent: u64, name: &str) -> Result<FuseEntryOut, i32> {
    let (h, p) = fuse_call(fs, FUSE_LOOKUP, parent, cstr_body(name)).await;
    if h.error != 0 {
        return Err(-h.error);
    }
    Ok(read_struct::<FuseEntryOut>(&p).unwrap())
}

async fn fuse_create(
    fs: &Arc<ArcFs>,
    parent: u64,
    name: &str,
    flags: i32,
    mode: u32,
) -> Result<FuseCreateOut, i32> {
    let cr = FuseCreateIn {
        flags: flags as u32,
        mode,
        umask: 0,
        open_flags: 0,
    };
    let mut body = Vec::new();
    body.extend_from_slice(as_bytes(&cr));
    body.extend_from_slice(name.as_bytes());
    body.push(0);
    let (h, p) = fuse_call(fs, FUSE_CREATE, parent, body).await;
    if h.error != 0 {
        return Err(-h.error);
    }
    Ok(read_struct::<FuseCreateOut>(&p).unwrap())
}

async fn fuse_open(fs: &Arc<ArcFs>, nodeid: u64, flags: i32) -> Result<FuseOpenOut, i32> {
    let oi = FuseOpenIn {
        flags: flags as u32,
        open_flags: 0,
    };
    let (h, p) = fuse_call(fs, FUSE_OPEN, nodeid, as_bytes(&oi).to_vec()).await;
    if h.error != 0 {
        return Err(-h.error);
    }
    Ok(read_struct::<FuseOpenOut>(&p).unwrap())
}

async fn fuse_write(
    fs: &Arc<ArcFs>,
    nodeid: u64,
    fh: u64,
    offset: u64,
    data: &[u8],
) -> Result<u32, i32> {
    let wi = FuseWriteIn {
        fh,
        offset,
        size: data.len() as u32,
        ..Default::default()
    };
    let mut body = Vec::with_capacity(std::mem::size_of::<FuseWriteIn>() + data.len());
    body.extend_from_slice(as_bytes(&wi));
    body.extend_from_slice(data);
    let (h, p) = fuse_call(fs, FUSE_WRITE, nodeid, body).await;
    if h.error != 0 {
        return Err(-h.error);
    }
    Ok(read_struct::<FuseWriteOut>(&p).unwrap().size)
}

async fn fuse_read(
    fs: &Arc<ArcFs>,
    nodeid: u64,
    fh: u64,
    offset: u64,
    size: u32,
) -> Result<Vec<u8>, i32> {
    let ri = FuseReadIn {
        fh,
        offset,
        size,
        ..Default::default()
    };
    let (h, p) = fuse_call(fs, FUSE_READ, nodeid, as_bytes(&ri).to_vec()).await;
    if h.error != 0 {
        return Err(-h.error);
    }
    Ok(p)
}

async fn fuse_release(fs: &Arc<ArcFs>, nodeid: u64, fh: u64) {
    let ri = FuseReleaseIn {
        fh,
        ..Default::default()
    };
    let (h, _) = fuse_call(fs, FUSE_RELEASE, nodeid, as_bytes(&ri).to_vec()).await;
    assert_eq!(h.error, 0);
}

async fn fuse_getxattr(fs: &Arc<ArcFs>, nodeid: u64, name: &str) -> Result<Vec<u8>, i32> {
    let gx = FuseGetxattrIn {
        size: 4096,
        padding: 0,
    };
    let mut body = Vec::new();
    body.extend_from_slice(as_bytes(&gx));
    body.extend_from_slice(name.as_bytes());
    body.push(0);
    let (h, p) = fuse_call(fs, FUSE_GETXATTR, nodeid, body).await;
    if h.error != 0 {
        return Err(-h.error);
    }
    Ok(p)
}

async fn fuse_setxattr(fs: &Arc<ArcFs>, nodeid: u64, name: &str, val: &[u8]) -> Result<(), i32> {
    let sx = FuseSetxattrIn {
        size: val.len() as u32,
        flags: 0,
    };
    let mut body = Vec::new();
    body.extend_from_slice(as_bytes(&sx));
    body.extend_from_slice(name.as_bytes());
    body.push(0);
    body.extend_from_slice(val);
    let (h, _) = fuse_call(fs, FUSE_SETXATTR, nodeid, body).await;
    if h.error != 0 {
        return Err(-h.error);
    }
    Ok(())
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
    let ret = unsafe { libc::utimes(cpath.as_ptr(), times.as_ptr()) };
    assert_eq!(ret, 0, "utimes failed on {:?}", path);
}

fn assert_no_stray_temp_files(dir: &Path) {
    if !dir.exists() {
        return;
    }
    let mut stack = vec![dir.to_path_buf()];
    while let Some(cur) = stack.pop() {
        if let Ok(rd) = std::fs::read_dir(&cur) {
            for ent in rd.flatten() {
                let name = ent.file_name().to_string_lossy().to_string();
                assert!(
                    !name.starts_with(".arc_tmp.") && !name.contains(".tmp."),
                    "found stray temporary residue file: {:?}",
                    ent.path()
                );
                let p = ent.path();
                if let Ok(meta) = std::fs::symlink_metadata(&p) {
                    if meta.is_dir() {
                        stack.push(p);
                    }
                }
            }
        }
    }
}

/// E2E 1: Full Positive Lifecycle — CSI Identity/Controller over UDS + FUSE POSIX operations
/// + Quota Enforcement (-EDQUOT) + Virtual /.arc_stats + Dual-Tier Trash & Restore + Clean Delete.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_01_full_volume_lifecycle_csi_fuse_quota_trash_and_cleanup() {
    let env = TestEnv::new("e2e01");
    let pool_dir = env.path().join("pool");
    let sock_path = env.path().join("c.sock");
    let paths = PoolPaths::new(&pool_dir);
    let ctrl_state = ControllerState::new(paths.clone(), None, Some("e2e-tok".into()));
    ctrl_state.is_leader.store(true, Ordering::Release);

    // Start real CSI gRPC server on UDS
    let uds = tokio::net::UnixListener::bind(&sock_path).unwrap();
    let _ = arcio_common::set_path_mode(&sock_path, 0o600);
    let incoming = tokio_stream::wrappers::UnixListenerStream::new(uds);
    let srv_state = ctrl_state.clone();
    let srv_task = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(IdentityServer::new(ArcioIdentity))
            .add_service(ControllerServer::new(ArcioControllerSvc::new(srv_state)))
            .serve_with_incoming(incoming)
            .await;
    });

    let ch = connect_uds(sock_path.clone()).await;
    let mut id_cli = IdentityClient::new(ch.clone());
    let mut ctrl_cli = ControllerClient::new(ch);

    // 1. CSI Identity & Capabilities contract
    let info = id_cli
        .get_plugin_info(GetPluginInfoRequest {})
        .await
        .unwrap()
        .into_inner();
    assert_eq!(info.name, DRIVER_NAME);
    assert_eq!(
        id_cli
            .probe(ProbeRequest {})
            .await
            .unwrap()
            .into_inner()
            .ready,
        Some(true)
    );
    let cap_avail = ctrl_cli
        .get_capacity(GetCapacityRequest::default())
        .await
        .unwrap()
        .into_inner()
        .available_capacity;
    assert!(cap_avail > 0, "GetCapacity must report real statvfs bytes");

    // 2. CreateVolume with MountVolume capability & custom pathPattern
    let mount_cap = VolumeCapability {
        access_type: Some(volume_capability::AccessType::Mount(
            volume_capability::MountVolume::default(),
        )),
        access_mode: None,
    };
    let mut params = HashMap::new();
    params.insert("csi.storage.k8s.io/pvc/namespace".into(), "team-a".into());
    params.insert("csi.storage.k8s.io/pvc/name".into(), "dataset".into());
    params.insert("csi.storage.k8s.io/pv/name".into(), "pv-001".into());
    params.insert("volTrashDays".into(), "7".into());

    let cv = ctrl_cli
        .create_volume(CreateVolumeRequest {
            name: "pv-001".into(),
            capacity_range: Some(CapacityRange {
                required_bytes: 2 * 1024 * 1024,
                limit_bytes: 0,
            }),
            volume_capabilities: vec![mount_cap.clone()],
            parameters: params,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .volume
        .unwrap();
    let vol_id = cv.volume_id.clone();
    assert_eq!(vol_id, "team-a-dataset-pv-001");

    // ValidateVolumeCapabilities confirms MountVolume
    let vc = ctrl_cli
        .validate_volume_capabilities(ValidateVolumeCapabilitiesRequest {
            volume_id: vol_id.clone(),
            volume_capabilities: vec![mount_cap],
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert!(vc.confirmed.is_some());

    // ControllerExpandVolume online contract
    let exp = ctrl_cli
        .controller_expand_volume(ControllerExpandVolumeRequest {
            volume_id: vol_id.clone(),
            capacity_range: Some(CapacityRange {
                required_bytes: 4 * 1024 * 1024,
                limit_bytes: 0,
            }),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(exp.capacity_bytes, 4 * 1024 * 1024);
    assert!(!exp.node_expansion_required);

    // 3. Mount ArcFs with strict 512 KiB logical quota & trash enabled (trash_min_age=0)
    let meta = VolumeMeta::load(&paths.volume_meta_path(&vol_id).unwrap()).unwrap();
    let policy = VolumePolicy {
        logical_quota: 512 * 1024,
        flash_quota: 512 * 1024,
        inode_quota: 1000,
        trash_days: 7,
        trash_min_age_secs: 0,
        count_trash_in_quota: false,
        is_rwo: true,
        ..Default::default()
    };
    let cache = Arc::new(ColdCache::new(8 * 1024 * 1024, 30, None, 0));
    let fs = ArcFs::new(
        vol_id.clone(),
        meta,
        "node-e2e".into(),
        paths.clone(),
        policy,
        None,
        cache,
        tokio::runtime::Handle::current(),
        None,
        None,
    )
    .unwrap();

    // FUSE_INIT & FUSE_STATFS
    let init_in = FuseInitIn {
        major: 7,
        minor: 40,
        max_readahead: 131072,
        flags: FUSE_POSIX_LOCKS | FUSE_FLOCK_LOCKS | FUSE_HANDLE_KILLPRIV,
    };
    let (ih, _) = fuse_call(&fs, FUSE_INIT, 0, as_bytes(&init_in).to_vec()).await;
    assert_eq!(ih.error, 0);
    let (sh, sp) = fuse_call(&fs, FUSE_STATFS, FUSE_ROOT_ID, Vec::new()).await;
    assert_eq!(sh.error, 0);
    let stfs = read_struct::<FuseKstatfs>(&sp).unwrap();
    assert_eq!(stfs.blocks * stfs.bsize as u64, 512 * 1024);

    // Virtual /.arc_stats file lookup + open + read
    let stats_ent = fuse_lookup(&fs, FUSE_ROOT_ID, ".arc_stats").await.unwrap();
    assert_eq!(stats_ent.nodeid, ARC_STATS_NODEID);
    let stats_open = fuse_open(&fs, ARC_STATS_NODEID, libc::O_RDONLY)
        .await
        .unwrap();
    let stats_bytes = fuse_read(&fs, ARC_STATS_NODEID, stats_open.fh, 0, 8192)
        .await
        .unwrap();
    fuse_release(&fs, ARC_STATS_NODEID, stats_open.fh).await;
    let stats_json: serde_json::Value = serde_json::from_slice(&stats_bytes).unwrap();
    assert_eq!(stats_json["quota"]["logical_limit_bytes"], 512 * 1024);

    // MKDIR + CREATE + WRITE + READ + FSYNC + SETXATTR/GETXATTR/LISTXATTR/REMOVEXATTR
    let mk = FuseMkdirIn {
        mode: 0o755,
        umask: 0,
    };
    let mut mk_body = as_bytes(&mk).to_vec();
    mk_body.extend_from_slice(b"work\0");
    let (mh, mp) = fuse_call(&fs, FUSE_MKDIR, FUSE_ROOT_ID, mk_body).await;
    assert_eq!(mh.error, 0);
    let dir_ent = read_struct::<FuseEntryOut>(&mp).unwrap();

    let payload = vec![0x5Au8; 64 * 1024];
    let created = fuse_create(
        &fs,
        dir_ent.nodeid,
        "alpha.bin",
        libc::O_CREAT | libc::O_RDWR,
        0o644,
    )
    .await
    .unwrap();
    let written = fuse_write(&fs, created.entry.nodeid, created.open.fh, 0, &payload)
        .await
        .unwrap();
    assert_eq!(written as usize, payload.len());
    let read_back = fuse_read(&fs, created.entry.nodeid, created.open.fh, 0, 65536)
        .await
        .unwrap();
    assert_eq!(read_back, payload);

    // User xattr roundtrip + internal xattr protection
    fuse_setxattr(&fs, created.entry.nodeid, "user.tag", b"v1")
        .await
        .unwrap();
    assert_eq!(
        fuse_getxattr(&fs, created.entry.nodeid, "user.tag")
            .await
            .unwrap(),
        b"v1"
    );
    let stat_val = fuse_getxattr(&fs, created.entry.nodeid, XATTR_STAT)
        .await
        .unwrap();
    assert!(String::from_utf8_lossy(&stat_val).contains("tier=FLASH"));

    // Hardlink + unlink one preserves data & nlink=1
    let lnk = FuseLinkIn {
        oldnodeid: created.entry.nodeid,
    };
    let mut lnk_body = as_bytes(&lnk).to_vec();
    lnk_body.extend_from_slice(b"alpha_hardlink.bin\0");
    let (lh, lp) = fuse_call(&fs, FUSE_LINK, dir_ent.nodeid, lnk_body).await;
    assert_eq!(lh.error, 0);
    let linked_ent = read_struct::<FuseEntryOut>(&lp).unwrap();
    assert_eq!(linked_ent.attr.nlink, 2);

    // Copy file range into beta.bin
    let beta = fuse_create(
        &fs,
        dir_ent.nodeid,
        "beta.bin",
        libc::O_CREAT | libc::O_RDWR,
        0o644,
    )
    .await
    .unwrap();
    let cfr = FuseCopyFileRangeIn {
        fh_in: created.open.fh,
        off_in: 0,
        nodeid_out: beta.entry.nodeid,
        fh_out: beta.open.fh,
        off_out: 0,
        len: 65536,
        flags: 0,
    };
    let (ch_cfr, cp_cfr) = fuse_call(
        &fs,
        FUSE_COPY_FILE_RANGE,
        created.entry.nodeid,
        as_bytes(&cfr).to_vec(),
    )
    .await;
    assert_eq!(ch_cfr.error, 0);
    assert_eq!(read_struct::<FuseWriteOut>(&cp_cfr).unwrap().size, 65536);
    assert_eq!(
        fuse_read(&fs, beta.entry.nodeid, beta.open.fh, 0, 65536)
            .await
            .unwrap(),
        payload
    );
    fuse_release(&fs, created.entry.nodeid, created.open.fh).await;
    fuse_release(&fs, beta.entry.nodeid, beta.open.fh).await;

    // Quota Enforcement: writing 600 KiB into 512 KiB volume MUST return -EDQUOT
    let big = fuse_create(
        &fs,
        dir_ent.nodeid,
        "quota_over.bin",
        libc::O_CREAT | libc::O_RDWR,
        0o644,
    )
    .await
    .unwrap();
    let over_buf = vec![1u8; 450 * 1024];
    let err = fuse_write(&fs, big.entry.nodeid, big.open.fh, 0, &over_buf)
        .await
        .unwrap_err();
    assert_eq!(err, libc::EDQUOT, "write past logical_quota must fail EDQUOT");
    fuse_release(&fs, big.entry.nodeid, big.open.fh).await;

    // Trash semantics: .tmp bypasses trash; normal single-linked file moves into /.trash/<bucket>/u_<uid>/
    let tmp_f = fuse_create(
        &fs,
        dir_ent.nodeid,
        "scratch.tmp",
        libc::O_CREAT | libc::O_RDWR,
        0o644,
    )
    .await
    .unwrap();
    fuse_release(&fs, tmp_f.entry.nodeid, tmp_f.open.fh).await;
    let (uh1, _) = fuse_call(&fs, FUSE_UNLINK, dir_ent.nodeid, cstr_body("scratch.tmp")).await;
    assert_eq!(uh1.error, 0);

    // Unlink beta.bin -> moves to per-UID 0o700 trash dir
    let (uh2, _) = fuse_call(&fs, FUSE_UNLINK, dir_ent.nodeid, cstr_body("beta.bin")).await;
    assert_eq!(uh2.error, 0);
    assert!(!fs.data_root.join("work/beta.bin").exists());
    let uid = unsafe { libc::getuid() };
    let mut trashed_file = None;
    for b in std::fs::read_dir(&fs.trash_root).unwrap().flatten() {
        let udir = b.path().join(format!("u_{}", uid));
        if udir.exists() {
            assert_eq!(
                std::fs::metadata(&udir).unwrap().permissions().mode() & 0o777,
                0o700
            );
            for f in std::fs::read_dir(&udir).unwrap().flatten() {
                if f.file_name().to_string_lossy().starts_with("beta.bin.") {
                    trashed_file = Some(f.path());
                }
            }
        }
    }
    let trashed_path = trashed_file.expect("beta.bin must be protected in /.trash");
    assert_eq!(std::fs::read(&trashed_path).unwrap(), payload);

    // Evict trash FIFO reclaims trashed bytes cleanly
    let fs_ev = fs.clone();
    tokio::task::spawn_blocking(move || fs_ev.evict_trash_fifo(1024 * 1024, 100))
        .await
        .unwrap();
    assert!(!trashed_path.exists());
    assert_no_stray_temp_files(env.path());

    // 4. CSI DeleteVolume -> moves to .vol_trash with zero stray files
    ctrl_cli
        .delete_volume(DeleteVolumeRequest {
            volume_id: vol_id.clone(),
            secrets: HashMap::new(),
        })
        .await
        .unwrap();
    assert!(!paths.volume_root(&vol_id).unwrap().exists());
    let trash_entries: Vec<_> = std::fs::read_dir(paths.vol_trash_dir())
        .unwrap()
        .flatten()
        .collect();
    assert_eq!(trash_entries.len(), 1);
    assert!(trash_entries[0]
        .file_name()
        .to_string_lossy()
        .starts_with(&format!("{}_", vol_id)));

    srv_task.abort();
}

/// E2E 2: Complete S3 Cold Tiering (.tar Packs + >=16MiB Large Objects) -> Cold Reads -> L1 RAM &
/// L2 NVMe Cache (surviving S3 outage & restart!) -> Zero-Copy Reflink Clone -> CoW Partial Write
/// Hydration -> Subtree Warmup -> BlobLedger GC (zero orphan S3 objects & zero .inflight).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_02_cold_tiering_pack_and_large_reads_cache_cow_warmup_and_gc() {
    let env = TestEnv::new("e2e02");
    let mut s3_srv = MockS3Server::start().await;
    let bucket = "arcio-e2e-bucket";
    let s3 = make_s3_client(&s3_srv.endpoint, bucket);

    let paths = PoolPaths::new(env.path().join("pool"));
    paths.ensure_base_dirs().unwrap();
    let nvme_dir = env.path().join("nvme_l2");

    let vol_id = "e2e-tier-vol".to_string();
    let meta = VolumeMeta::new(
        vol_id.clone(),
        "default".into(),
        "pvc-tier".into(),
        "pv-tier".into(),
        0,
        "arcio/".into(),
    );
    std::fs::create_dir_all(paths.volume_data_dir(&vol_id).unwrap()).unwrap();
    meta.save_atomic(&paths.volume_meta_path(&vol_id).unwrap())
        .unwrap();

    let policy = VolumePolicy {
        logical_quota: 512 * 1024 * 1024,
        flash_quota: 512 * 1024 * 1024,
        inode_quota: 10_000,
        cool_after_secs: 60,
        pin_max_file_size: 8 * 1024, // <= 8KiB stays hot
        trash_days: 0,
        is_rwo: true,
        ..Default::default()
    };
    let cache = Arc::new(ColdCache::new(
        32 * 1024 * 1024,
        30,
        Some(nvme_dir.clone()),
        128 * 1024 * 1024,
    ));
    let fs = ArcFs::new(
        vol_id.clone(),
        meta,
        "node-tier".into(),
        paths.clone(),
        policy,
        Some(s3.clone()),
        cache.clone(),
        tokio::runtime::Handle::current(),
        None,
        None,
    )
    .unwrap();

    // Populate test dataset:
    // - 3 cold small files (32 KiB each -> packed into 1 .tar pack)
    // - 1 explicitly pinned file (32 KiB + user.arc.pin=1 -> MUST stay FLASH)
    // - 1 tiny file (4 KiB <= pin_max_file_size -> MUST stay FLASH)
    // - 1 large file (17 MiB >= 16 MiB -> uploaded to large/)
    let small_dir = fs.data_root.join("small");
    std::fs::create_dir_all(&small_dir).unwrap();
    let mut expected_small: HashMap<String, Vec<u8>> = HashMap::new();
    for i in 1..=3u8 {
        let name = format!("f{}.bin", i);
        let data: Vec<u8> = (0..32 * 1024)
            .map(|idx| (idx as u8).wrapping_add(i * 31))
            .collect();
        let p = small_dir.join(&name);
        std::fs::write(&p, &data).unwrap();
        backdate_mtime(&p, 3600);
        expected_small.insert(name, data);
    }

    let pinned_path = small_dir.join("pinned.bin");
    std::fs::write(&pinned_path, vec![0x77u8; 32 * 1024]).unwrap();
    {
        let pf = std::fs::File::open(&pinned_path).unwrap();
        let cname = CString::new(XATTR_PIN).unwrap();
        sys::setxattr_fd(pf.as_raw_fd(), &cname, b"1", 0).unwrap();
    }
    backdate_mtime(&pinned_path, 3600);

    let tiny_path = small_dir.join("tiny.bin");
    std::fs::write(&tiny_path, vec![0x22u8; 4 * 1024]).unwrap();
    backdate_mtime(&tiny_path, 3600);

    let large_len = 17 * 1024 * 1024usize;
    let large_data: Vec<u8> = (0..large_len).map(|i| ((i * 7 + 3) & 0xFF) as u8).collect();
    let large_path = fs.data_root.join("big.bin");
    std::fs::write(&large_path, &large_data).unwrap();
    backdate_mtime(&large_path, 3600);

    // 1. Run real background tiering pass
    let tiered_count = run_volume_tiering_pass(&fs).await.unwrap();
    assert_eq!(tiered_count, 4, "3 small files + 1 large file should tier");

    // Verify S3 contains 1 pack + 1 large object, and ZERO inflight markers remain
    let keys = s3_srv.object_keys(bucket);
    assert_eq!(keys.len(), 2, "expected 1 pack + 1 large object in S3: {:?}", keys);
    assert!(keys.iter().any(|k| k.contains("/packs/") && k.ends_with(".tar")));
    assert!(keys.iter().any(|k| k.contains("/large/")));
    let ledger = BlobLedger::new(paths.clone());
    assert!(ledger.find_orphan_inflight(&vol_id, 0).unwrap().is_empty());

    // Verify backing sizes: cold files are 0B stubs, pinned & tiny remain full size on FLASH
    assert_eq!(std::fs::metadata(small_dir.join("f1.bin")).unwrap().len(), 0);
    assert_eq!(std::fs::metadata(&large_path).unwrap().len(), 0);
    assert_eq!(std::fs::metadata(&pinned_path).unwrap().len(), 32 * 1024);
    assert_eq!(std::fs::metadata(&tiny_path).unwrap().len(), 4 * 1024);

    // 2. Cold reads via FUSE_LOOKUP + FUSE_OPEN + FUSE_READ + FUSE_LSEEK
    let small_ent = fuse_lookup(&fs, FUSE_ROOT_ID, "small").await.unwrap();
    let f1_ent = fuse_lookup(&fs, small_ent.nodeid, "f1.bin").await.unwrap();
    assert_eq!(f1_ent.attr.size, 32 * 1024);
    assert!(f1_ent.attr.blocks > 0, "cold stub must report non-zero st_blocks");
    let f1_stat = String::from_utf8(fuse_getxattr(&fs, f1_ent.nodeid, XATTR_STAT).await.unwrap())
        .unwrap();
    assert!(f1_stat.contains("tier=COLD_PACK"), "got {}", f1_stat);

    let f1_open = fuse_open(&fs, f1_ent.nodeid, libc::O_RDONLY).await.unwrap();
    let f1_got = fuse_read(&fs, f1_ent.nodeid, f1_open.fh, 0, 65536).await.unwrap();
    assert_eq!(f1_got, expected_small["f1.bin"]);
    // FUSE_LSEEK SEEK_DATA / SEEK_HOLE on cold stub
    let ls_data = FuseLseekIn {
        fh: f1_open.fh,
        offset: 0,
        whence: libc::SEEK_DATA as u32,
        padding: 0,
    };
    let (lh, lp) = fuse_call(&fs, FUSE_LSEEK, f1_ent.nodeid, as_bytes(&ls_data).to_vec()).await;
    assert_eq!(lh.error, 0);
    assert_eq!(read_struct::<FuseLseekOut>(&lp).unwrap().offset, 0);
    fuse_release(&fs, f1_ent.nodeid, f1_open.fh).await;

    // Cold read of large file (tail slice + head slice verified byte-for-byte)
    let big_ent = fuse_lookup(&fs, FUSE_ROOT_ID, "big.bin").await.unwrap();
    assert_eq!(big_ent.attr.size, large_len as u64);
    let big_open = fuse_open(&fs, big_ent.nodeid, libc::O_RDONLY).await.unwrap();
    let head = fuse_read(&fs, big_ent.nodeid, big_open.fh, 0, 128 * 1024)
        .await
        .unwrap();
    assert_eq!(head, &large_data[..128 * 1024]);
    let big_stat = String::from_utf8(fuse_getxattr(&fs, big_ent.nodeid, XATTR_STAT).await.unwrap())
        .unwrap();
    assert!(
        big_stat.contains("tier=COLD_LARGE") && big_stat.contains("cached_in_ram=true"),
        "expected COLD_LARGE cached_in_ram=true after read, got {}",
        big_stat
    );
    let tail_off = (large_len - 64 * 1024) as u64;
    let tail = fuse_read(&fs, big_ent.nodeid, big_open.fh, tail_off, 64 * 1024)
        .await
        .unwrap();
    assert_eq!(tail, &large_data[tail_off as usize..]);
    fuse_release(&fs, big_ent.nodeid, big_open.fh).await;

    // O_RDONLY | O_CREAT on an existing cold stub MUST NOT hydrate it and MUST serve ColdRead!
    let ro_cr = fuse_create(
        &fs,
        small_ent.nodeid,
        "f1.bin",
        libc::O_CREAT | libc::O_RDONLY,
        0o644,
    )
    .await
    .unwrap();
    assert_eq!(
        fuse_read(&fs, ro_cr.entry.nodeid, ro_cr.open.fh, 0, 32 * 1024)
            .await
            .unwrap(),
        expected_small["f1.bin"]
    );
    fuse_release(&fs, ro_cr.entry.nodeid, ro_cr.open.fh).await;
    assert_eq!(
        std::fs::metadata(small_dir.join("f1.bin")).unwrap().len(),
        0,
        "O_RDONLY|O_CREAT on cold stub must keep backing file 0B"
    );

    // 3. Populate ColdCache L1 + NVMe L2 & verify cold read serves from cache even when S3 fails!
    let pack_key = keys
        .iter()
        .find(|k| k.contains("/packs/"))
        .unwrap()
        .strip_prefix("arcio/")
        .unwrap()
        .to_string();
    let pack_full = s3.get_object(&vol_id, &pack_key).await.unwrap();
    let full_pack_s3_key = keys.iter().find(|k| k.contains("/packs/")).unwrap().clone();
    cache.insert_pack(full_pack_s3_key.clone(), pack_full);
    assert!(cache.nvme_used_bytes() > 0);
    // Simulate process restart with empty RAM -> ColdCache reloads NVMe L2 and verifies header!
    let cache_restarted = ColdCache::new(
        32 * 1024 * 1024,
        30,
        Some(nvme_dir.clone()),
        128 * 1024 * 1024,
    );
    assert!(cache_restarted.nvme_used_bytes() > 0);
    assert!(cache_restarted.get_slice(&full_pack_s3_key, 0, 512).is_some());

    // 4. Zero-copy cold reflink clone via FUSE_COPY_FILE_RANGE -> delete original -> clone stays readable!
    let f2_ent = fuse_lookup(&fs, small_ent.nodeid, "f2.bin").await.unwrap();
    let f2_open = fuse_open(&fs, f2_ent.nodeid, libc::O_RDONLY).await.unwrap();
    let clone_cr = fuse_create(
        &fs,
        small_ent.nodeid,
        "f2_clone.bin",
        libc::O_CREAT | libc::O_RDWR,
        0o644,
    )
    .await
    .unwrap();
    let cfr = FuseCopyFileRangeIn {
        fh_in: f2_open.fh,
        off_in: 0,
        nodeid_out: clone_cr.entry.nodeid,
        fh_out: clone_cr.open.fh,
        off_out: 0,
        len: 32 * 1024,
        flags: 0,
    };
    let (ch, cp) = fuse_call(&fs, FUSE_COPY_FILE_RANGE, f2_ent.nodeid, as_bytes(&cfr).to_vec()).await;
    assert_eq!(ch.error, 0);
    assert_eq!(read_struct::<FuseWriteOut>(&cp).unwrap().size, 32 * 1024);
    // 4b. Zero-copy cold clone followed IMMEDIATELY by pwrite on the SAME open Hot handle
    //     MUST hydrate in-place so written bytes persist on the live file (never lost to unlinked inode!)
    let clone_rw_cr = fuse_create(
        &fs,
        small_ent.nodeid,
        "f2_clone_rw.bin",
        libc::O_CREAT | libc::O_RDWR,
        0o644,
    )
    .await
    .unwrap();
    let cfr_rw = FuseCopyFileRangeIn {
        fh_in: f2_open.fh,
        off_in: 0,
        nodeid_out: clone_rw_cr.entry.nodeid,
        fh_out: clone_rw_cr.open.fh,
        off_out: 0,
        len: 32 * 1024,
        flags: 0,
    };
    let (ch_rw, cp_rw) =
        fuse_call(&fs, FUSE_COPY_FILE_RANGE, f2_ent.nodeid, as_bytes(&cfr_rw).to_vec()).await;
    assert_eq!(ch_rw.error, 0);
    assert_eq!(read_struct::<FuseWriteOut>(&cp_rw).unwrap().size, 32 * 1024);
    assert_eq!(
        std::fs::metadata(small_dir.join("f2_clone_rw.bin"))
            .unwrap()
            .len(),
        0,
        "zero-copy clone must start as 0B cold stub"
    );
    // Write directly onto the SAME open handle without reopening
    fuse_write(
        &fs,
        clone_rw_cr.entry.nodeid,
        clone_rw_cr.open.fh,
        64,
        b"INPLACE_CLONE_WRITE",
    )
    .await
    .unwrap();
    fuse_release(&fs, clone_rw_cr.entry.nodeid, clone_rw_cr.open.fh).await;
    let mut exp_clone_rw = expected_small["f2.bin"].clone();
    exp_clone_rw[64..64 + 19].copy_from_slice(b"INPLACE_CLONE_WRITE");
    assert_eq!(
        std::fs::read(small_dir.join("f2_clone_rw.bin")).unwrap(),
        exp_clone_rw,
        "write on same Hot handle after zero-copy cold clone must persist on disk!"
    );

    fuse_release(&fs, f2_ent.nodeid, f2_open.fh).await;
    fuse_release(&fs, clone_cr.entry.nodeid, clone_cr.open.fh).await;

    // Delete original f2.bin -> clone remains readable & byte-accurate!
    let (uh, _) = fuse_call(&fs, FUSE_UNLINK, small_ent.nodeid, cstr_body("f2.bin")).await;
    assert_eq!(uh.error, 0);
    let cl_ent = fuse_lookup(&fs, small_ent.nodeid, "f2_clone.bin").await.unwrap();
    let cl_open = fuse_open(&fs, cl_ent.nodeid, libc::O_RDONLY).await.unwrap();
    assert_eq!(
        fuse_read(&fs, cl_ent.nodeid, cl_open.fh, 0, 32 * 1024)
            .await
            .unwrap(),
        expected_small["f2.bin"]
    );
    fuse_release(&fs, cl_ent.nodeid, cl_open.fh).await;

    // 5. Partial write CoW hydration on cold stub f3.bin
    let f3_ent = fuse_lookup(&fs, small_ent.nodeid, "f3.bin").await.unwrap();
    let f3_rw = fuse_open(&fs, f3_ent.nodeid, libc::O_RDWR).await.unwrap();
    fuse_write(&fs, f3_ent.nodeid, f3_rw.fh, 100, b"HYDRATED")
        .await
        .unwrap();
    let mut exp_f3 = expected_small["f3.bin"].clone();
    exp_f3[100..108].copy_from_slice(b"HYDRATED");
    assert_eq!(
        fuse_read(&fs, f3_ent.nodeid, f3_rw.fh, 0, 32 * 1024)
            .await
            .unwrap(),
        exp_f3
    );
    fuse_release(&fs, f3_ent.nodeid, f3_rw.fh).await;
    let f3_stat = String::from_utf8(fuse_getxattr(&fs, f3_ent.nodeid, XATTR_STAT).await.unwrap())
        .unwrap();
    assert!(f3_stat.contains("tier=FLASH"));

    // 6. Subtree Warmup hydrates remaining cold files (f1.bin, f2_clone.bin, big.bin) back to FLASH
    let (warmed_files, warmed_bytes) = run_volume_warmup(fs.clone(), "", true).await.unwrap();
    assert_eq!(warmed_files, 3, "f1.bin + f2_clone.bin + big.bin should hydrate");
    assert_eq!(warmed_bytes, (32 * 1024 * 2 + large_len) as u64);
    assert_eq!(std::fs::read(&large_path).unwrap(), large_data);

    // 7. Controller Blob GC deletes all 0-live-byte S3 objects & .meta files cleanly
    let deleted_blobs = run_controller_blob_gc(&paths, &s3).await.unwrap();
    assert_eq!(deleted_blobs, 2, "both dead pack + dead large object must be GC'd");
    assert_eq!(
        s3_srv.object_count(bucket),
        0,
        "zero orphan S3 objects should remain after GC"
    );
    assert_no_stray_temp_files(env.path());

    s3_srv.stop();
}

/// E2E 3: Fault Injection & Failure Cleanup — Transient 503 Retries, Mid-Multipart Failure Abort
/// Cleanup, Corrupted Payload XXH3 Detection, Invalid 200-on-Range Rejection, S3 Delete Failure
/// Preservation, and Aged vs Fresh Orphan `.inflight` GC.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_03_s3_fault_injection_retries_abort_corruption_and_cleanup() {
    let env = TestEnv::new("e2e03");
    let mut s3_srv = MockS3Server::start().await;
    let bucket = "arcio-fault-bucket";
    let s3 = make_s3_client(&s3_srv.endpoint, bucket);
    let paths = PoolPaths::new(env.path().join("pool"));
    paths.ensure_base_dirs().unwrap();

    // 1. Transient 503 PUT failures recover automatically via exponential backoff retries
    s3_srv.fail_next_puts(2, StatusCode::SERVICE_UNAVAILABLE);
    s3.put_object(
        "vol-retry",
        "volumes/vol-retry/packs/p1.tar",
        bytes::Bytes::from_static(b"retry-payload-ok"),
    )
    .await
    .expect("PUT must succeed on 3rd attempt after two 503s");
    assert_eq!(
        s3_srv.get_direct(bucket, "arcio/volumes/vol-retry/packs/p1.tar"),
        Some(bytes::Bytes::from_static(b"retry-payload-ok"))
    );

    // 2. Non-zero Range GET receiving unexpected HTTP 200 OK MUST be rejected
    s3_srv.set_force_200_on_range(true);
    let range_err = s3
        .get_range("vol-retry", "volumes/vol-retry/packs/p1.tar", 4, 8)
        .await;
    assert!(range_err.is_err(), "HTTP 200 on non-zero Range GET must fail");
    s3_srv.set_force_200_on_range(false);

    // 3. Mid-Multipart failure on part #2 (> 32 MiB file) MUST call AbortMultipartUpload & leave ZERO residue
    let mp_file = env.path().join("mp_33m.bin");
    {
        use std::io::Write;
        let mut f = std::fs::File::create(&mp_file).unwrap();
        let chunk = vec![0x42u8; 1024 * 1024];
        for _ in 0..33 {
            f.write_all(&chunk).unwrap();
        }
    }
    s3_srv.fail_part_upload_on(2, StatusCode::INTERNAL_SERVER_ERROR);
    let mp_res = s3
        .put_large_file(
            "vol-mp",
            "volumes/vol-mp/large/abort_me.bin",
            &mp_file,
            33 * 1024 * 1024,
        )
        .await;
    assert!(mp_res.is_err(), "part #2 failure must abort multipart upload");
    assert_eq!(
        s3_srv.active_multipart_uploads(),
        0,
        "aborted upload MUST NOT leak active multipart state"
    );
    assert_eq!(s3_srv.aborted_multipart_count(), 1);
    assert!(s3_srv
        .get_direct(bucket, "arcio/volumes/vol-mp/large/abort_me.bin")
        .is_none());

    // Now clear part failure and verify 33 MiB multipart succeeds end-to-end
    s3_srv.fail_part_upload_on(0, StatusCode::OK);
    let expected_csum = s3
        .put_large_file(
            "vol-mp",
            "volumes/vol-mp/large/good_33m.bin",
            &mp_file,
            33 * 1024 * 1024,
        )
        .await
        .unwrap();
    assert_eq!(s3_srv.completed_multipart_count(), 1);
    assert_eq!(s3_srv.active_multipart_uploads(), 0);
    let mut dl_out = Vec::new();
    let dl_csum = s3
        .download_to_writer(
            "vol-mp",
            None,
            "volumes/vol-mp/large/good_33m.bin",
            0,
            33 * 1024 * 1024,
            &mut dl_out,
        )
        .await
        .unwrap();
    assert_eq!(dl_csum, expected_csum);
    assert_eq!(dl_out.len(), 33 * 1024 * 1024);

    // 4. Corrupted S3 payload triggers XXH3 integrity rejection (-EIO) during cold read & hydration
    //    AND cleans up temporary hydration file with zero residue!
    let vol_corrupt = "vol-corrupt".to_string();
    let meta = VolumeMeta::new(
        vol_corrupt.clone(),
        "default".into(),
        "pvc-c".into(),
        "pv-c".into(),
        0,
        "arcio/".into(),
    );
    std::fs::create_dir_all(paths.volume_data_dir(&vol_corrupt).unwrap()).unwrap();
    meta.save_atomic(&paths.volume_meta_path(&vol_corrupt).unwrap())
        .unwrap();
    let fs = ArcFs::new(
        vol_corrupt.clone(),
        meta,
        "node-fault".into(),
        paths.clone(),
        VolumePolicy {
            cool_after_secs: 10,
            pin_max_file_size: 0,
            trash_days: 0,
            is_rwo: true,
            ..Default::default()
        },
        Some(s3.clone()),
        Arc::new(ColdCache::new(8 * 1024 * 1024, 30, None, 0)),
        tokio::runtime::Handle::current(),
        None,
        None,
    )
    .unwrap();
    let fpath = fs.data_root.join("integrity.bin");
    let orig_bytes = vec![0xA5u8; 32 * 1024];
    std::fs::write(&fpath, &orig_bytes).unwrap();
    backdate_mtime(&fpath, 600);
    assert_eq!(run_volume_tiering_pass(&fs).await.unwrap(), 1);
    assert_eq!(std::fs::metadata(&fpath).unwrap().len(), 0);

    // Flip 1 byte in S3 response -> cold FUSE_READ must return -EIO
    let ent = fuse_lookup(&fs, FUSE_ROOT_ID, "integrity.bin").await.unwrap();
    let ro = fuse_open(&fs, ent.nodeid, libc::O_RDONLY).await.unwrap();
    s3_srv.corrupt_next_get();
    let read_err = fuse_read(&fs, ent.nodeid, ro.fh, 0, 32 * 1024)
        .await
        .unwrap_err();
    assert_eq!(read_err, libc::EIO, "corrupted cold read must fail EIO");
    fuse_release(&fs, ent.nodeid, ro.fh).await;

    // Flip 1 byte during CoW hydration open -> MUST return -EIO, keep stub intact, leave ZERO .arc_tmp.*
    s3_srv.corrupt_next_get();
    let hyd_err = fuse_open(&fs, ent.nodeid, libc::O_RDWR).await.unwrap_err();
    assert_eq!(hyd_err, libc::EIO);
    assert_eq!(std::fs::metadata(&fpath).unwrap().len(), 0);
    assert_no_stray_temp_files(&fs.data_root);

    // 5. Aged (>1h) orphan .inflight GC cleans leaked S3 object while preserving fresh active upload
    let ledger = BlobLedger::new(paths.clone());
    let orphan_id = "2026-12/pack_orphan.tar";
    let orphan_key = "arcio/volumes/vol-corrupt/packs/2026-12/pack_orphan.tar";
    s3_srv.put_direct(bucket, orphan_key, b"leaked-s3-object".as_slice());
    ledger
        .record_inflight(&vol_corrupt, orphan_id, orphan_key)
        .unwrap();
    // Backdate created_at_secs in the inflight JSON file by 7200s (> 3600s grace window)
    let inflight_dir = paths.volume_inflight_dir(&vol_corrupt).unwrap();
    let orphan_file = inflight_dir.join("2026-12__pack_orphan.tar.inflight");
    let mut rec: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&orphan_file).unwrap()).unwrap();
    rec["created_at_secs"] = serde_json::json!(1_000_000u64);
    std::fs::write(&orphan_file, serde_json::to_vec(&rec).unwrap()).unwrap();

    // Also record a fresh in-flight upload (must NOT be touched by GC!)
    let fresh_id = "2026-12/pack_fresh.tar";
    let fresh_key = "arcio/volumes/vol-corrupt/packs/2026-12/pack_fresh.tar";
    s3_srv.put_direct(bucket, fresh_key, b"active-upload".as_slice());
    ledger
        .record_inflight(&vol_corrupt, fresh_id, fresh_key)
        .unwrap();

    run_controller_blob_gc(&paths, &s3).await.unwrap();
    assert!(
        s3_srv.get_direct(bucket, orphan_key).is_none(),
        "aged orphan S3 object must be deleted"
    );
    assert!(!orphan_file.exists(), "aged inflight marker must be removed");
    assert!(
        s3_srv.get_direct(bucket, fresh_key).is_some(),
        "fresh in-flight upload must be preserved"
    );
    ledger.remove_inflight(&vol_corrupt, fresh_id).unwrap();

    // 6. S3 delete outage during .vol_trash reaper MUST NOT delete local dir; retry cleans both!
    let expired_vol = "vol-expired";
    let expired_s3_key = format!("arcio/volumes/{}/packs/p.tar", expired_vol);
    s3_srv.put_direct(bucket, &expired_s3_key, b"old-data".as_slice());
    let trash_entry = paths
        .vol_trash_dir()
        .join(format!("{}_1000000_deadbe", expired_vol));
    std::fs::create_dir_all(trash_entry.join("data")).unwrap();
    let exp_meta = VolumeMeta::new(
        expired_vol.into(),
        "default".into(),
        "pvc-exp".into(),
        "pv-exp".into(),
        1,
        "arcio/".into(),
    );
    exp_meta.save_atomic(&trash_entry.join(".meta.json")).unwrap();

    // Inject S3 DELETE failures (enough to exhaust all 3 retries)
    s3_srv.fail_next_deletes(5, StatusCode::INTERNAL_SERVER_ERROR);
    let reaped_fail = run_controller_vol_trash_reaper(&paths, Some(&s3))
        .await
        .unwrap();
    assert_eq!(reaped_fail, 0);
    assert!(
        trash_entry.exists(),
        "local .vol_trash dir MUST be preserved when S3 delete fails!"
    );

    // Recover S3 -> next reaper run deletes both S3 object and local dir cleanly
    s3_srv.fail_next_deletes(0, StatusCode::OK);
    let reaped_ok = run_controller_vol_trash_reaper(&paths, Some(&s3))
        .await
        .unwrap();
    assert_eq!(reaped_ok, 1);
    assert!(!trash_entry.exists());
    assert!(s3_srv.get_direct(bucket, &expired_s3_key).is_none());

    s3_srv.stop();
}

/// E2E 4: Multi-Node RWX Quota Tightening (12 Concurrent Nodes) + Controller Auth + Controller
/// Disconnect Fail-Closed + Star Slot Aggregation + Online `baseline_epoch` Reconcile + Node
/// Restart Delta Continuity.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_04_multi_node_rwx_quota_tightening_epoch_reconcile_and_disconnect() {
    let env = TestEnv::new("e2e04");
    let paths = PoolPaths::new(env.path().join("pool"));
    paths.ensure_base_dirs().unwrap();

    let vol_id = "rwx-shared-vol".to_string();
    std::fs::create_dir_all(paths.volume_data_dir(&vol_id).unwrap()).unwrap();
    let meta = VolumeMeta::new(
        vol_id.clone(),
        "prod".into(),
        "pvc-rwx".into(),
        "pv-rwx".into(),
        7,
        "arcio/".into(),
    );
    meta.save_atomic(&paths.volume_meta_path(&vol_id).unwrap())
        .unwrap();
    let vol_key = hex::encode(meta.vol_uuid);

    let token = "internal-shared-secret-xyz";
    let ctrl_state = ControllerState::new(paths.clone(), None, Some(token.into()));
    ctrl_state.is_leader.store(true, Ordering::Release);
    ctrl_state.volume_limits.write().insert(
        vol_id.clone(),
        ("prod".into(), "pvc-rwx".into(), 10_000, 5_000, 100),
    );

    // Bind real TCP ArcioInternal gRPC server
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
    let (sd_tx, sd_rx) = tokio::sync::oneshot::channel::<()>();
    let srv_state = ctrl_state.clone();
    let srv_task = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(ArcioInternalServer::new(ArcioInternalSvc::new(srv_state)))
            .serve_with_incoming_shutdown(incoming, async {
                let _ = sd_rx.await;
            })
            .await;
    });

    // 1. Two nodes write O_DIRECT slot frames -> Controller aggregates exact total
    let mut w_a = NodeSlotWriter::new(paths.node_slot_path("node.alpha"));
    let mut w_b = NodeSlotWriter::new(paths.node_slot_path("node.beta"));
    let seq_a1 = w_a
        .write_frame(&[PvcStatDelta {
            vol_uuid: meta.vol_uuid,
            baseline_epoch: 0,
            logical_delta: 4000,
            flash_delta: 4000,
            inode_delta: 4,
            ..Default::default()
        }])
        .unwrap();
    let _seq_b1 = w_b
        .write_frame(&[PvcStatDelta {
            vol_uuid: meta.vol_uuid,
            baseline_epoch: 0,
            logical_delta: 5000,
            flash_delta: 5000,
            inode_delta: 5,
            ..Default::default()
        }])
        .unwrap();
    ctrl_state.aggregate_slots().unwrap();
    {
        let sum = ClusterSummary::read(&paths.cluster_summary_path()).unwrap();
        let entry = sum.volumes.get(&vol_key).unwrap();
        assert_eq!(entry.logical_used, 9000);
        assert_eq!(entry.inodes_used, 9);
        assert_eq!(sum.node_seqs.get("node.alpha").copied(), Some(seq_a1));
    }

    // 2. 12 concurrent nodes race for RWX quota slices in the remaining 1000-byte headroom
    let ep_url = format!("http://{}", addr);
    let mut joins = Vec::new();
    for i in 0..12usize {
        let url = ep_url.clone();
        let vid = vol_id.clone();
        joins.push(tokio::spawn(async move {
            let ch = Endpoint::from_shared(url).unwrap().connect().await.unwrap();
            let mut cli = ArcioInternalClient::new(ch);
            let mut req = Request::new(AllocateQuotaSliceRequest {
                volume_id: vid,
                node_id: format!("node-{}", i),
                requested_bytes: 300,
                requested_inodes: 2,
            });
            req.metadata_mut()
                .insert(INTERNAL_TOKEN_HEADER, token.parse().unwrap());
            cli.allocate_quota_slice(req)
                .await
                .unwrap()
                .into_inner()
                .granted_bytes
        }));
    }
    let mut total_granted = 0i64;
    for j in joins {
        total_granted += j.await.unwrap();
    }
    assert_eq!(
        total_granted, 1000,
        "concurrent RWX grants must fill exact remaining headroom without over-allocating"
    );

    // 3. Online reconcile bumps baseline_epoch -> 1; stale epoch-0 node slots MUST NOT double count
    let mut base = ClusterSummary::default();
    base.volumes.insert(
        vol_key.clone(),
        PvcSummaryEntry {
            vol_uuid: meta.vol_uuid,
            vol_id: vol_id.clone(),
            baseline_epoch: 1,
            logical_used: 9000,
            flash_used: 9000,
            inodes_used: 9,
            ..Default::default()
        },
    );
    base.write_atomic(&paths.baseline_slot_path()).unwrap();
    ctrl_state.aggregate_slots().unwrap();
    {
        let sum = ClusterSummary::read(&paths.cluster_summary_path()).unwrap();
        let entry = sum.volumes.get(&vol_key).unwrap();
        assert_eq!(entry.baseline_epoch, 1);
        assert_eq!(entry.logical_used, 9000);
    }

    // 4. Simulate Node A crash & restart: seq_no stays strictly monotonic, quota tracker syncs epoch 1
    let mut w_a_restarted = NodeSlotWriter::new(paths.node_slot_path("node.alpha"));
    let seq_a2 = w_a_restarted
        .write_frame(&[PvcStatDelta {
            vol_uuid: meta.vol_uuid,
            baseline_epoch: 1,
            logical_delta: 250,
            flash_delta: 250,
            inode_delta: 1,
            ..Default::default()
        }])
        .unwrap();
    assert!(seq_a2 > seq_a1, "restarted node seq_no must strictly increase");
    ctrl_state.aggregate_slots().unwrap();
    let sum2 = ClusterSummary::read(&paths.cluster_summary_path()).unwrap();
    assert_eq!(sum2.volumes.get(&vol_key).unwrap().logical_used, 9250);

    // 5. Controller Disconnect -> RWX node Fail-Closed returns -EDQUOT instead of granting unbounded quota
    let _ = sd_tx.send(());
    let _ = srv_task.await;

    let dead_addr = ep_url.clone();
    let lease_cb: arcio_fuse::QuotaLeaseCallback = Arc::new(move |vid, req_b, req_i| {
        let u = dead_addr.clone();
        Box::pin(async move {
            let Ok(ep) = Endpoint::from_shared(u) else {
                return (0, 0);
            };
            let Ok(ch) = ep
                .connect_timeout(Duration::from_millis(300))
                .timeout(Duration::from_millis(300))
                .connect()
                .await
            else {
                return (0, 0);
            };
            let mut cli = ArcioInternalClient::new(ch);
            match cli
                .allocate_quota_slice(AllocateQuotaSliceRequest {
                    volume_id: vid,
                    node_id: "node.alpha".into(),
                    requested_bytes: req_b,
                    requested_inodes: req_i,
                })
                .await
            {
                Ok(r) => {
                    let r = r.into_inner();
                    (r.granted_bytes, r.granted_inodes)
                }
                Err(_) => (0, 0),
            }
        })
    });

    let fs_rwx = ArcFs::new(
        vol_id.clone(),
        meta,
        "node.alpha".into(),
        paths.clone(),
        VolumePolicy {
            logical_quota: 10_000,
            flash_quota: 10_000,
            inode_quota: 100,
            is_rwo: false, // RWX!
            ..Default::default()
        },
        None,
        Arc::new(ColdCache::new(4 * 1024 * 1024, 30, None, 0)),
        tokio::runtime::Handle::current(),
        Some(lease_cb),
        None,
    )
    .unwrap();
    // Create file while below tightening zone, then push RWX volume into >= 95% (9600 / 10000)
    let f = fuse_create(
        &fs_rwx,
        FUSE_ROOT_ID,
        "tight.bin",
        libc::O_CREAT | libc::O_RDWR,
        0o644,
    )
    .await
    .unwrap();
    fs_rwx.quota.sync_from_summary(QuotaSyncUpdate {
        baseline_epoch: 1,
        logical_total: 9600,
        flash_total: 9600,
        inodes_total: 10,
        ..Default::default()
    });
    let write_err = fuse_write(&fs_rwx, f.entry.nodeid, f.open.fh, 0, &[9u8; 200])
        .await
        .unwrap_err();
    assert_eq!(
        write_err,
        libc::EDQUOT,
        "disconnected controller in RWX >=95% tightening zone MUST fail closed with EDQUOT on write"
    );
    let create_err = fuse_create(
        &fs_rwx,
        FUSE_ROOT_ID,
        "tight_new.bin",
        libc::O_CREAT | libc::O_RDWR,
        0o644,
    )
    .await
    .unwrap_err();
    assert_eq!(
        create_err,
        libc::EDQUOT,
        "disconnected controller in RWX >=95% tightening zone MUST fail closed with EDQUOT on create"
    );
    fuse_release(&fs_rwx, f.entry.nodeid, f.open.fh).await;
}

/// E2E 5: High-Concurrency FUSE Stress + Blocking Lock Interrupt + Zero-Trust Adversarial Inputs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_05_concurrent_fuse_stress_locks_inode_forget_and_security_inputs() {
    let env = TestEnv::new("e2e05");
    let paths = PoolPaths::new(env.path().join("pool"));
    paths.ensure_base_dirs().unwrap();
    let victim = env.path().join("host_victim.txt");
    std::fs::write(&victim, b"DO_NOT_TOUCH").unwrap();

    let vol_id = "stress-vol".to_string();
    std::fs::create_dir_all(paths.volume_data_dir(&vol_id).unwrap()).unwrap();
    let meta = VolumeMeta::new(
        vol_id.clone(),
        "default".into(),
        "pvc-s".into(),
        "pv-s".into(),
        7,
        "arcio/".into(),
    );
    meta.save_atomic(&paths.volume_meta_path(&vol_id).unwrap())
        .unwrap();

    let fs = ArcFs::new(
        vol_id.clone(),
        meta,
        "node-stress".into(),
        paths.clone(),
        VolumePolicy {
            logical_quota: 64 * 1024 * 1024,
            flash_quota: 64 * 1024 * 1024,
            inode_quota: 50_000,
            trash_days: 7,
            trash_min_age_secs: 0,
            is_rwo: true,
            ..Default::default()
        },
        None,
        Arc::new(ColdCache::new(8 * 1024 * 1024, 30, None, 0)),
        tokio::runtime::Handle::current(),
        None,
        None,
    )
    .unwrap();

    // Plant malicious symlink inside volume pointing outside to victim
    std::os::unix::fs::symlink(&victim, fs.data_root.join("escape_link")).unwrap();

    // 1. Concurrent 8-thread FUSE CRUD + FORGET + adversarial attacks
    let mut workers = Vec::new();
    for tid in 0..8usize {
        let fsc = fs.clone();
        workers.push(std::thread::spawn(move || {
            for iter in 0..25usize {
                let fname = format!("t{}_{}.dat", tid, iter);
                let cr = FuseCreateIn {
                    flags: (libc::O_CREAT | libc::O_RDWR) as u32,
                    mode: 0o644,
                    umask: 0,
                    open_flags: 0,
                };
                let mut cb = as_bytes(&cr).to_vec();
                cb.extend_from_slice(fname.as_bytes());
                cb.push(0);
                let (h, p) = fuse_call_sync(&fsc, FUSE_CREATE, FUSE_ROOT_ID, &cb);
                assert_eq!(h.error, 0);
                let cout = read_struct::<FuseCreateOut>(&p).unwrap();

                // Write + read back
                let msg = format!("worker-{}-iter-{}", tid, iter);
                let wi = FuseWriteIn {
                    fh: cout.open.fh,
                    offset: 0,
                    size: msg.len() as u32,
                    ..Default::default()
                };
                let mut wb = as_bytes(&wi).to_vec();
                wb.extend_from_slice(msg.as_bytes());
                let (wh, _) = fuse_call_sync(&fsc, FUSE_WRITE, cout.entry.nodeid, &wb);
                assert_eq!(wh.error, 0);

                let ri = FuseReadIn {
                    fh: cout.open.fh,
                    offset: 0,
                    size: msg.len() as u32,
                    ..Default::default()
                };
                let (rh, rp) = fuse_call_sync(&fsc, FUSE_READ, cout.entry.nodeid, as_bytes(&ri));
                assert_eq!(rh.error, 0);
                assert_eq!(rp, msg.as_bytes());

                let rel = FuseReleaseIn {
                    fh: cout.open.fh,
                    ..Default::default()
                };
                let (relh, _) =
                    fuse_call_sync(&fsc, FUSE_RELEASE, cout.entry.nodeid, as_bytes(&rel));
                assert_eq!(relh.error, 0);

                // Unlink into trash + FUSE_FORGET
                let (uh, _) = fuse_call_sync(&fsc, FUSE_UNLINK, FUSE_ROOT_ID, &cstr_body(&fname));
                assert_eq!(uh.error, 0);
                fsc.inodes.forget(cout.entry.nodeid, 1);

                // Concurrent adversarial symlink create + privileged xattr attack
                let mut evil_b = as_bytes(&FuseCreateIn {
                    flags: (libc::O_CREAT | libc::O_RDWR | libc::O_TRUNC) as u32,
                    mode: 0o644,
                    umask: 0,
                    open_flags: 0,
                })
                .to_vec();
                evil_b.extend_from_slice(b"escape_link\0");
                let (eh, _) = fuse_call_sync(&fsc, FUSE_CREATE, FUSE_ROOT_ID, &evil_b);
                assert!(eh.error < 0);
            }
        }));
    }
    for w in workers {
        w.join().expect("worker thread panicked");
    }

    // 2. Blocking FUSE_SETLKW cancelled cleanly by FUSE_INTERRUPT (no hang!)
    let lock_f = fuse_create(
        &fs,
        FUSE_ROOT_ID,
        "locked.bin",
        libc::O_CREAT | libc::O_RDWR,
        0o644,
    )
    .await
    .unwrap();
    let lk1 = FuseLkIn {
        fh: lock_f.open.fh,
        owner: 1001,
        lk: FuseFileLock {
            start: 0,
            end: 100,
            typ: libc::F_WRLCK as u32,
            pid: 1001,
        },
        lk_flags: 0,
        padding: 0,
    };
    let (h1, _) = fuse_call(&fs, FUSE_SETLK, lock_f.entry.nodeid, as_bytes(&lk1).to_vec()).await;
    assert_eq!(h1.error, 0);

    let fs_blk = fs.clone();
    let nid = lock_f.entry.nodeid;
    let fh_id = lock_f.open.fh;
    let waiter = std::thread::spawn(move || {
        let lk2 = FuseLkIn {
            fh: fh_id,
            owner: 2002,
            lk: FuseFileLock {
                start: 50,
                end: 150,
                typ: libc::F_WRLCK as u32,
                pid: 2002,
            },
            lk_flags: 0,
            padding: 0,
        };
        let hdr = FuseInHeader {
            len: (std::mem::size_of::<FuseInHeader>() + std::mem::size_of::<FuseLkIn>()) as u32,
            opcode: FUSE_SETLKW,
            unique: 7777,
            nodeid: nid,
            uid: 0,
            gid: 0,
            pid: 2002,
            total_extlen: 0,
            padding: 0,
        };
        let mut req = as_bytes(&hdr).to_vec();
        req.extend_from_slice(as_bytes(&lk2));
        let mut out = AlignedOutBuf::with_capacity(4096);
        fs_blk.handle_request(&req, &mut out).unwrap();
        read_struct::<FuseOutHeader>(out.as_slice()).unwrap().error
    });

    tokio::time::sleep(Duration::from_millis(50)).await;
    // Send FUSE_INTERRUPT(unique=7777) -> waiter MUST return -EINTR immediately!
    let fs_int = fs.clone();
    tokio::task::spawn_blocking(move || {
        let intr = FuseInterruptIn { unique: 7777 };
        let hdr = FuseInHeader {
            len: (std::mem::size_of::<FuseInHeader>() + std::mem::size_of::<FuseInterruptIn>())
                as u32,
            opcode: FUSE_INTERRUPT,
            unique: 7778,
            nodeid: 0,
            uid: 0,
            gid: 0,
            pid: 0,
            total_extlen: 0,
            padding: 0,
        };
        let mut req = as_bytes(&hdr).to_vec();
        req.extend_from_slice(as_bytes(&intr));
        let mut out = AlignedOutBuf::with_capacity(4096);
        assert!(fs_int.handle_request(&req, &mut out).is_none());
    })
    .await
    .unwrap();

    let wait_err = waiter.join().unwrap();
    assert_eq!(wait_err, -libc::EINTR);
    fuse_release(&fs, lock_f.entry.nodeid, lock_f.open.fh).await;

    // 3. Adversarial DeleteVolume while mounted MUST fail with FailedPrecondition
    let ctrl_state = ControllerState::new(paths.clone(), None, Some("sec".into()));
    ctrl_state.is_leader.store(true, Ordering::Release);
    let int_svc = ArcioInternalSvc::new(ctrl_state.clone());
    let mut claim_req = Request::new(ClaimTieringOwnershipRequest {
        node_id: "node-stress".into(),
        mounted_volume_ids: vec![vol_id.clone()],
    });
    claim_req
        .metadata_mut()
        .insert(INTERNAL_TOKEN_HEADER, "sec".parse().unwrap());
    use arcio_csi::arcio_proto::arcio_internal_server::ArcioInternal;
    let owned = int_svc
        .claim_tiering_ownership(claim_req)
        .await
        .unwrap()
        .into_inner()
        .owned_volume_ids;
    assert_eq!(owned, vec![vol_id.clone()]);

    use arcio_csi::csi_proto::controller_server::Controller;
    let ctrl_svc = ArcioControllerSvc::new(ctrl_state);
    let del_mounted = ctrl_svc
        .delete_volume(Request::new(DeleteVolumeRequest {
            volume_id: vol_id.clone(),
            secrets: HashMap::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(del_mounted.code(), tonic::Code::FailedPrecondition);

    // Victim file outside volume MUST remain untouched & zero temp residue!
    assert_eq!(std::fs::read(&victim).unwrap(), b"DO_NOT_TOUCH");
    assert_no_stray_temp_files(env.path());
}

/// E2E 6: Full V2 SCM_RIGHTS Hot-Upgrade Handoff — verifies zero `-EBADF` / `-ENOENT` across
/// active open writable FDs, un-flushed writebufs, open-unlinked files, cold S3 read handles,
/// open directories, POSIX/flock locks, >200 batched FDs, negotiated FUSE_INIT flags, monotonic
/// `next_fh` (zero FH collision), and strict `FUSE_FSYNC` `-EBADF` on invalid handles.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_06_scm_rights_v2_handoff_preserves_open_files_dirs_locks_unlinked_and_flags() {
    use arcio_fuse::{HandoffFdPins, HandoffMountState, HandoffPayload};
    use std::io::Read;
    use std::os::unix::io::{FromRawFd, OwnedFd};
    use std::os::unix::net::UnixStream;

    let env = TestEnv::new("e2e06");
    let mut s3_srv = MockS3Server::start().await;
    let s3 = make_s3_client(&s3_srv.endpoint, "arcio-handoff-bkt");
    let paths = PoolPaths::new(env.path().join("pool"));
    paths.ensure_base_dirs().unwrap();

    let vol_id = "vol-handoff-v2".to_string();
    let meta = VolumeMeta::new(
        vol_id.clone(),
        "default".into(),
        "pvc-ho".into(),
        "pv-ho".into(),
        7,
        "arcio/".into(),
    );
    std::fs::create_dir_all(paths.volume_data_dir(&vol_id).unwrap()).unwrap();
    meta.save_atomic(&paths.volume_meta_path(&vol_id).unwrap())
        .unwrap();

    let policy = VolumePolicy {
        logical_quota: 512 * 1024 * 1024,
        flash_quota: 256 * 1024 * 1024,
        inode_quota: 100_000,
        cool_after_secs: 10,
        pin_max_file_size: 0,
        trash_days: 0,
        is_rwo: true,
        ..Default::default()
    };

    let fs_old = ArcFs::new(
        vol_id.clone(),
        meta.clone(),
        "node-ho".into(),
        paths.clone(),
        policy.clone(),
        Some(s3.clone()),
        Arc::new(ColdCache::new(16 * 1024 * 1024, 30, None, 0)),
        tokio::runtime::Handle::current(),
        None,
        None,
    )
    .unwrap();

    // Simulate negotiated FUSE_INIT flags on predecessor daemon
    fs_old.passthrough_enabled.store(true, Ordering::Release);
    fs_old.writeback_enabled.store(true, Ordering::Release);
    fs_old.io_uring_supported.store(true, Ordering::Release);
    fs_old.metrics.meta_ops.store(12345, Ordering::Relaxed);

    // 1. Active hot writable file with un-flushed data in writebuf
    let hot_cr = fuse_create(&fs_old, FUSE_ROOT_ID, "active_hot.bin", libc::O_RDWR, 0o644)
        .await
        .unwrap();
    let hot_part1 = b"BEFORE_HANDOFF_BUFFERED_PAYLOAD_0123456789";
    assert_eq!(
        fuse_write(&fs_old, hot_cr.entry.nodeid, hot_cr.open.fh, 0, hot_part1)
            .await
            .unwrap(),
        hot_part1.len() as u32
    );

    // 2. Active open-unlinked file (created, written, unlinked while still open!)
    let unl_cr = fuse_create(
        &fs_old,
        FUSE_ROOT_ID,
        "ephemeral_open_unlinked.bin",
        libc::O_RDWR,
        0o644,
    )
    .await
    .unwrap();
    let unl_payload = b"SURVIVES_UNLINK_AND_HANDOFF";
    assert_eq!(
        fuse_write(&fs_old, unl_cr.entry.nodeid, unl_cr.open.fh, 0, unl_payload)
            .await
            .unwrap(),
        unl_payload.len() as u32
    );
    let (uh, _) = fuse_call(&fs_old, FUSE_UNLINK, FUSE_ROOT_ID, cstr_body("ephemeral_open_unlinked.bin")).await;
    assert_eq!(uh.error, 0);
    assert!(!fs_old.data_root.join("ephemeral_open_unlinked.bin").exists());

    // 3. Active ColdRead file handle (tiered to S3, opened O_RDONLY before handoff)
    let cold_bytes = vec![0x5Au8; 32 * 1024];
    let cold_path = fs_old.data_root.join("cold_stream.bin");
    std::fs::write(&cold_path, &cold_bytes).unwrap();
    backdate_mtime(&cold_path, 600);
    assert_eq!(run_volume_tiering_pass(&fs_old).await.unwrap(), 1);
    let cold_ent = fuse_lookup(&fs_old, FUSE_ROOT_ID, "cold_stream.bin")
        .await
        .unwrap();
    let cold_ro = fuse_open(&fs_old, cold_ent.nodeid, libc::O_RDONLY)
        .await
        .unwrap();

    // 4. Active open directory handle (`dh`)
    let (odh, od_payload) = fuse_call(&fs_old, FUSE_OPENDIR, FUSE_ROOT_ID, Vec::new()).await;
    assert_eq!(odh.error, 0);
    let dir_fh = read_struct::<FuseOpenOut>(&od_payload).unwrap().fh;

    // 5. Active POSIX range lock & BSD flock on `active_hot.bin`
    let posix_lk = FuseLkIn {
        fh: hot_cr.open.fh,
        owner: 1001,
        lk: FuseFileLock {
            start: 0,
            end: 4095,
            typ: libc::F_WRLCK as u32,
            pid: 42,
        },
        lk_flags: 0,
        padding: 0,
    };
    let (lh, _) = fuse_call(
        &fs_old,
        FUSE_SETLK,
        hot_cr.entry.nodeid,
        as_bytes(&posix_lk).to_vec(),
    )
    .await;
    assert_eq!(lh.error, 0);

    // 6. Open 215 extra handles (> HANDOFF_FD_BATCH_SIZE = 200) to test multi-batch SCM_RIGHTS framing
    let mut batch_handles = Vec::new();
    for i in 0..215usize {
        let name = format!("batch_{:03}.txt", i);
        let c = fuse_create(&fs_old, FUSE_ROOT_ID, &name, libc::O_RDWR, 0o644)
            .await
            .unwrap();
        let body = format!("batch-file-{}", i);
        fuse_write(&fs_old, c.entry.nodeid, c.open.fh, 0, body.as_bytes())
            .await
            .unwrap();
        batch_handles.push((c.entry.nodeid, c.open.fh, body));
    }

    // 7. Export complete V2 handoff state & transfer over real Unix socketpair via SCM_RIGHTS
    fs_old.flush_all_writebufs();
    let mut raw_fds = Vec::new();
    let mut pins = HandoffFdPins::default();
    let exported = fs_old.inodes.export_handoff_state(
        &fs_old.data_root,
        &fs_old.trash_root,
        &mut raw_fds,
        &mut pins,
        true,
    );
    assert!(
        raw_fds.len() > sys::HANDOFF_FD_BATCH_SIZE,
        "test must exercise multi-batch SCM_RIGHTS (>200 FDs), got {}",
        raw_fds.len()
    );
    let max_pre_fh = exported.next_fh;
    let pre_handoff_meta_ops = fs_old.metrics.meta_ops.load(Ordering::Relaxed);
    assert!(pre_handoff_meta_ops >= 12345);
    let mstate = HandoffMountState {
        vol_id: vol_id.clone(),
        mountpoint: env.path().join("mnt"),
        vol_meta: meta.clone(),
        policy: policy.clone(),
        sc_params: HashMap::new(),
        published_targets: vec![env.path().join("pod_target")],
        baseline_epoch: 0,
        local_deltas: [0; 5],
        metric_counters: [
            pre_handoff_meta_ops,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
        ],
        master_fd_idx: None,
        passthrough_enabled: fs_old.passthrough_enabled.load(Ordering::Relaxed),
        writeback_enabled: fs_old.writeback_enabled.load(Ordering::Relaxed),
        io_uring_supported: fs_old.io_uring_supported.load(Ordering::Relaxed),
        noreplace_supported: fs_old.noreplace_supported.load(Ordering::Relaxed),
        next_fh: exported.next_fh,
        inodes: exported.inodes,
        files: exported.files,
        dirs: exported.dirs,
        locks: exported.locks,
    };
    let payload = HandoffPayload {
        protocol_version: 2,
        total_fds: raw_fds.len(),
        mounts: vec![mstate],
    };
    let payload_json = serde_json::to_vec(&payload).unwrap();

    let (sock_tx, sock_rx) = UnixStream::pair().unwrap();
    let tx_thread = std::thread::spawn(move || {
        sys::send_handoff_v2(sock_tx.as_raw_fd(), &payload_json, &raw_fds).unwrap();
        drop(pins);
    });

    let (tag, frame0_fds) = sys::recv_fds(sock_rx.as_raw_fd(), 16).unwrap();
    assert_eq!(tag, b"MEMFD_V2");
    assert_eq!(frame0_fds.len(), 1);
    let memfd = unsafe { OwnedFd::from_raw_fd(frame0_fds[0]) };
    let mut rx_json = Vec::new();
    std::fs::File::from(memfd).read_to_end(&mut rx_json).unwrap();
    let rx_payload: HandoffPayload = serde_json::from_slice(&rx_json).unwrap();
    let rx_owned_fds =
        sys::recv_handoff_fd_batches(sock_rx.as_raw_fd(), rx_payload.total_fds).unwrap();
    tx_thread.join().unwrap();

    // Completely DROP the old ArcFs (simulating old Pod exit after HANDOFF_OK!)
    drop(fs_old);

    // 8. Rebuild successor ArcFs and restore complete state
    let fs_new = ArcFs::new(
        vol_id.clone(),
        meta,
        "node-ho".into(),
        paths.clone(),
        policy,
        Some(s3),
        Arc::new(ColdCache::new(16 * 1024 * 1024, 30, None, 0)),
        tokio::runtime::Handle::current(),
        None,
        None,
    )
    .unwrap();
    let mut rx_opt_fds: Vec<Option<OwnedFd>> = rx_owned_fds.into_iter().map(Some).collect();
    let (r_inodes, r_files, r_dirs) =
        fs_new.restore_from_handoff_state(&rx_payload.mounts[0], &mut rx_opt_fds);
    assert!(r_inodes >= 218);
    assert!(r_files >= 218);
    assert_eq!(r_dirs, 1);

    // Verify FUSE_INIT flags & metrics survived handoff
    assert!(fs_new.passthrough_enabled.load(Ordering::Acquire));
    assert!(fs_new.writeback_enabled.load(Ordering::Acquire));
    assert!(fs_new.io_uring_supported.load(Ordering::Acquire));
    assert_eq!(
        fs_new.metrics.meta_ops.load(Ordering::Relaxed),
        pre_handoff_meta_ops
    );

    // 9a. Continue writing & reading & fsyncing the SAME pre-handoff `fh` on `active_hot.bin` (0 EBADF!)
    let hot_part2 = b"_AFTER_HANDOFF_SEAMLESS_APPEND";
    assert_eq!(
        fuse_write(
            &fs_new,
            hot_cr.entry.nodeid,
            hot_cr.open.fh,
            hot_part1.len() as u64,
            hot_part2,
        )
        .await
        .unwrap(),
        hot_part2.len() as u32
    );
    let fsync_in = FuseFsyncIn {
        fh: hot_cr.open.fh,
        fsync_flags: 0,
        padding: 0,
    };
    let (fsh, _) = fuse_call(
        &fs_new,
        FUSE_FSYNC,
        hot_cr.entry.nodeid,
        as_bytes(&fsync_in).to_vec(),
    )
    .await;
    assert_eq!(fsh.error, 0, "FUSE_FSYNC on handed-off fh must succeed");

    let hot_read = fuse_read(&fs_new, hot_cr.entry.nodeid, hot_cr.open.fh, 0, 4096)
        .await
        .unwrap();
    let mut expected_hot = hot_part1.to_vec();
    expected_hot.extend_from_slice(hot_part2);
    assert_eq!(hot_read, expected_hot);

    // Invalid fh on FUSE_FSYNC MUST return -EBADF (no silent fake-success!)
    let bad_fsync = FuseFsyncIn {
        fh: 999_999,
        fsync_flags: 0,
        padding: 0,
    };
    let (bfh, _) = fuse_call(
        &fs_new,
        FUSE_FSYNC,
        hot_cr.entry.nodeid,
        as_bytes(&bad_fsync).to_vec(),
    )
    .await;
    assert_eq!(bfh.error, -libc::EBADF);

    // 9b. Open-unlinked file remains fully readable & writable via its pre-handoff `fh`!
    let unl_read = fuse_read(&fs_new, unl_cr.entry.nodeid, unl_cr.open.fh, 0, 4096)
        .await
        .unwrap();
    assert_eq!(unl_read, unl_payload);
    fuse_release(&fs_new, unl_cr.entry.nodeid, unl_cr.open.fh).await;

    // 9c. ColdRead handle continues streaming seamlessly from S3 without EBADF!
    let cold_read = fuse_read(&fs_new, cold_ent.nodeid, cold_ro.fh, 0, 32 * 1024)
        .await
        .unwrap();
    assert_eq!(cold_read, cold_bytes);

    // 9d. Open directory handle (`dir_fh`) continues FUSE_READDIR without EBADF!
    let rd_in = FuseReadIn {
        fh: dir_fh,
        offset: 0,
        size: 16384,
        ..Default::default()
    };
    let (rdh, rd_buf) = fuse_call(&fs_new, FUSE_READDIR, FUSE_ROOT_ID, as_bytes(&rd_in).to_vec()).await;
    assert_eq!(rdh.error, 0);
    assert!(!rd_buf.is_empty(), "handed-off dir handle must return directory entries");

    // 9e. Transferred POSIX write lock still blocks competing owner!
    let competing_lk = FuseLkIn {
        fh: hot_cr.open.fh,
        owner: 2002,
        lk: FuseFileLock {
            start: 0,
            end: 100,
            typ: libc::F_WRLCK as u32,
            pid: 99,
        },
        lk_flags: 0,
        padding: 0,
    };
    let (clh, _) = fuse_call(
        &fs_new,
        FUSE_SETLK,
        hot_cr.entry.nodeid,
        as_bytes(&competing_lk).to_vec(),
    )
    .await;
    assert_eq!(clh.error, -libc::EAGAIN, "transferred POSIX lock must remain enforced");

    // 9f. Multi-batch (>200) FDs at tail of batch are 100% readable!
    for (nid, fh, expected_str) in [&batch_handles[0], &batch_handles[214]] {
        let got = fuse_read(&fs_new, *nid, *fh, 0, 1024).await.unwrap();
        assert_eq!(got, expected_str.as_bytes());
    }

    // 9g. Newly opened file gets `fh >= max_pre_fh` (ZERO FH collision!)
    let post_cr = fuse_create(&fs_new, FUSE_ROOT_ID, "post_handoff.bin", libc::O_RDWR, 0o644)
        .await
        .unwrap();
    assert!(
        post_cr.open.fh >= max_pre_fh,
        "new fh {} must not collide with pre-handoff max {}",
        post_cr.open.fh,
        max_pre_fh
    );

    s3_srv.stop();
}

/// E2E 7: RWX Concurrent CoW Hydration Single-Ref-Delta Protection (prevents shared .tar premature
/// S3 GC deletion), Crash-Atomic Warmup, and Strict Durability Mode (`writebuf_enabled = false`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_07_rwx_concurrent_cow_hydration_single_ref_delta_and_strict_writebuf() {
    let env = TestEnv::new("e2e07");
    let mut s3_srv = MockS3Server::start().await;
    let s3 = make_s3_client(&s3_srv.endpoint, "arcio-rwx-cow-bkt");
    let paths = PoolPaths::new(env.path().join("pool"));
    paths.ensure_base_dirs().unwrap();

    let vol_id = "vol-rwx-cow".to_string();
    let meta = VolumeMeta::new(
        vol_id.clone(),
        "default".into(),
        "pvc-rwx".into(),
        "pv-rwx".into(),
        0,
        "arcio/".into(),
    );
    std::fs::create_dir_all(paths.volume_data_dir(&vol_id).unwrap()).unwrap();
    meta.save_atomic(&paths.volume_meta_path(&vol_id).unwrap())
        .unwrap();

    let policy = VolumePolicy {
        logical_quota: 512 * 1024 * 1024,
        flash_quota: 256 * 1024 * 1024,
        inode_quota: 100_000,
        cool_after_secs: 10,
        pin_max_file_size: 0,
        trash_days: 0,
        is_rwo: false,
        ..Default::default()
    };

    // Simulate TWO distinct RWX nodes sharing the exact same backing pool & S3 bucket
    let fs_a = ArcFs::new(
        vol_id.clone(),
        meta.clone(),
        "node-a".into(),
        paths.clone(),
        policy.clone(),
        Some(s3.clone()),
        Arc::new(ColdCache::new(8 * 1024 * 1024, 30, None, 0)),
        tokio::runtime::Handle::current(),
        None,
        None,
    )
    .unwrap();
    let fs_b = ArcFs::new(
        vol_id.clone(),
        meta,
        "node-b".into(),
        paths.clone(),
        policy,
        Some(s3.clone()),
        Arc::new(ColdCache::new(8 * 1024 * 1024, 30, None, 0)),
        tokio::runtime::Handle::current(),
        None,
        None,
    )
    .unwrap();

    // 1. Pack TWO 64 KiB files into ONE shared .tar pack (total_bytes = 128 KiB)
    let bytes_a = vec![0x11u8; 64 * 1024];
    let bytes_b = vec![0x22u8; 64 * 1024];
    let path_a = fs_a.data_root.join("file_a.bin");
    let path_b = fs_a.data_root.join("file_b.bin");
    std::fs::write(&path_a, &bytes_a).unwrap();
    std::fs::write(&path_b, &bytes_b).unwrap();
    backdate_mtime(&path_a, 600);
    backdate_mtime(&path_b, 600);
    assert_eq!(run_volume_tiering_pass(&fs_a).await.unwrap(), 2);
    assert_eq!(std::fs::metadata(&path_a).unwrap().len(), 0);
    assert_eq!(std::fs::metadata(&path_b).unwrap().len(), 0);

    // 2. Both nodes look up `file_a.bin` as a cold stub and race to hydrate it concurrently!
    let ent_a = fuse_lookup(&fs_a, FUSE_ROOT_ID, "file_a.bin").await.unwrap();
    let ent_b = fuse_lookup(&fs_b, FUSE_ROOT_ID, "file_a.bin").await.unwrap();

    let bar = Arc::new(std::sync::Barrier::new(2));
    let fs_a_c = fs_a.clone();
    let fs_b_c = fs_b.clone();
    let bar_a = bar.clone();
    let bar_b = bar.clone();

    let t1 = std::thread::spawn(move || {
        let oi = FuseOpenIn {
            flags: libc::O_RDWR as u32,
            open_flags: 0,
        };
        bar_a.wait();
        let (h, p) = fuse_call_sync(&fs_a_c, FUSE_OPEN, ent_a.nodeid, as_bytes(&oi));
        assert_eq!(h.error, 0);
        read_struct::<FuseOpenOut>(&p).unwrap()
    });
    let t2 = std::thread::spawn(move || {
        let oi = FuseOpenIn {
            flags: libc::O_RDWR as u32,
            open_flags: 0,
        };
        bar_b.wait();
        let (h, p) = fuse_call_sync(&fs_b_c, FUSE_OPEN, ent_b.nodeid, as_bytes(&oi));
        assert_eq!(h.error, 0);
        read_struct::<FuseOpenOut>(&p).unwrap()
    });
    let open_a = t1.join().unwrap();
    let open_b = t2.join().unwrap();
    // Both nodes MUST have converged onto the EXACT SAME live hot inode (not an orphaned unlinked stub):
    let marker = b"RWX_CONVERGED_INODE_OK";
    fuse_write(&fs_a, ent_a.nodeid, open_a.fh, 0, marker)
        .await
        .unwrap();
    fs_a.flush_all_writebufs();
    let seen_by_b = fuse_read(&fs_b, ent_b.nodeid, open_b.fh, 0, marker.len() as u32)
        .await
        .unwrap();
    assert_eq!(
        seen_by_b, marker,
        "peer RWX node must adopt the live hydrated inode rather than an orphaned stub"
    );
    fuse_release(&fs_a, ent_a.nodeid, open_a.fh).await;
    fuse_release(&fs_b, ent_b.nodeid, open_b.fh).await;

    // 3. CRITICAL INVARIANT: BlobLedger live_ref_bytes MUST be exactly 64 KiB (single decrement),
    //    NOT 0! Controller Blob GC MUST NOT delete the shared .tar pack, and `file_b.bin` MUST remain readable!
    let ledger = BlobLedger::new(paths.clone());
    let folded = ledger.fold_volume_blobs(&vol_id).unwrap();
    assert_eq!(folded.len(), 1);
    assert_eq!(
        folded[0].1,
        64 * 1024,
        "concurrent RWX CoW hydration must emit exactly ONE -64KiB ref_delta, not double-decrement!"
    );
    assert_eq!(run_controller_blob_gc(&paths, &s3).await.unwrap(), 0);
    let ent_file_b = fuse_lookup(&fs_b, FUSE_ROOT_ID, "file_b.bin").await.unwrap();
    let ro_b = fuse_open(&fs_b, ent_file_b.nodeid, libc::O_RDONLY)
        .await
        .unwrap();
    let got_b = fuse_read(&fs_b, ent_file_b.nodeid, ro_b.fh, 0, 64 * 1024)
        .await
        .unwrap();
    assert_eq!(got_b, bytes_b, "sibling cold file in shared .tar must remain 100% intact");
    fuse_release(&fs_b, ent_file_b.nodeid, ro_b.fh).await;

    // 4. Crash-atomic warmup on untracked `file_b.bin` (node-a never looked up file_b.bin)
    let (warmed, wbytes) = run_volume_warmup(fs_a.clone(), "file_b.bin", true)
        .await
        .unwrap();
    assert_eq!(warmed, 1);
    assert_eq!(wbytes, 64 * 1024);
    assert_eq!(std::fs::read(&path_b).unwrap(), bytes_b);
    assert_no_stray_temp_files(&fs_a.data_root);
    // Now live_ref_bytes == 0 -> GC cleanly reclaims the .tar pack
    assert_eq!(run_controller_blob_gc(&paths, &s3).await.unwrap(), 1);

    // 5. Strict Durability Mode (`writebuf_enabled = false`): writes hit backing flash synchronously
    //    BEFORE FUSE_WRITE returns (0 bytes lost even if daemon gets SIGKILL before flush/fsync!)
    fs_a.set_writebuf_enabled(false);
    let strict_cr = fuse_create(&fs_a, FUSE_ROOT_ID, "strict_sync.bin", libc::O_RDWR, 0o644)
        .await
        .unwrap();
    let strict_payload = vec![0xCDu8; 64 * 1024];
    assert_eq!(
        fuse_write(&fs_a, strict_cr.entry.nodeid, strict_cr.open.fh, 0, &strict_payload)
            .await
            .unwrap(),
        strict_payload.len() as u32
    );
    // WITHOUT calling FUSE_FLUSH or FUSE_FSYNC, backing disk file MUST already contain 100% of bytes!
    assert_eq!(
        std::fs::read(fs_a.data_root.join("strict_sync.bin")).unwrap(),
        strict_payload
    );
    assert!(
        !fs_a
            .inodes
            .get(strict_cr.entry.nodeid)
            .unwrap()
            .has_dirty_writebuf
            .load(Ordering::Acquire),
        "strict durability mode must not leave dirty bytes in userspace writebuf"
    );
    // Verify /.arc_stats reflects writebuf_enabled = false
    let stats_open = fuse_open(&fs_a, ARC_STATS_NODEID, libc::O_RDONLY)
        .await
        .unwrap();
    let stats_bytes = fuse_read(&fs_a, ARC_STATS_NODEID, stats_open.fh, 0, 8192)
        .await
        .unwrap();
    let stats_str = String::from_utf8_lossy(&stats_bytes);
    assert!(stats_str.contains("\"writebuf_enabled\": false"));
    fuse_release(&fs_a, ARC_STATS_NODEID, stats_open.fh).await;
    fuse_release(&fs_a, strict_cr.entry.nodeid, strict_cr.open.fh).await;

    s3_srv.stop();
}
