use crate::arcio_proto::arcio_internal_client::ArcioInternalClient;
use crate::arcio_proto::{AllocateQuotaSliceRequest, ClaimTieringOwnershipRequest};
use crate::controller::{ct_eq, ArcioIdentity, INTERNAL_TOKEN_HEADER};
use crate::csi_proto::identity_server::IdentityServer;
use crate::csi_proto::node_server::{Node, NodeServer};
use crate::csi_proto::*;
use crate::metrics::render_node_metrics;
use crate::tiering::{run_volume_tiering_pass, run_volume_warmup};
use anyhow::Result;
use arcio_common::{
    parse_k8s_quantity, read_node_slot_frame, sanitize_name, set_path_mode,
    validate_relative_subpath, validate_vol_id, ClusterSummary, NodeSlotWriter, PoolPaths,
    PvcStatDelta, QuotaSyncUpdate, VolumeMeta, VolumePolicy,
};
use arcio_fuse::{
    sys, ArcFs, FuseMountConfig, FuseSession, HandoffPayload, QuotaLeaseCallback, SlowTraceEntry,
};
use arcio_s3::{ColdCache, S3Client};
use axum::extract::{Path as AxumPath, Query, State as AxumState};
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use dashmap::DashMap;
use k8s_openapi::api::core::v1::PersistentVolumeClaim;
use kube::Api;
use parking_lot::Mutex;
use serde::Deserialize;
use std::collections::{HashMap, HashSet, VecDeque};
use std::ffi::CString;
use std::fs::File;
use std::io::{Read, Write};
use std::os::unix::io::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use tonic::transport::Endpoint;
use tonic::{Request, Response, Status};

type DeltaTuple = (i64, i64, i64, i64, i64);
type SentSnapEntry = (u64, HashMap<String, DeltaTuple>);
type MountedRefreshEntry = (String, String, String, HashMap<String, String>, bool, i64);

#[derive(Clone)]
pub struct NodeConfig {
    pub endpoint: String,
    pub node_name: String,
    pub metrics_addr: String,
    /// Loopback-only admin debug endpoint for `/debug/trace` and `/debug/warmup`
    pub debug_addr: String,
    pub controller_internal_addr: String,
    pub internal_token: Option<String>,
    pub handoff_token: Option<String>,
    pub flash_root: PathBuf,
    pub handoff_sock: PathBuf,
    pub worker_threads: usize,
    pub ram_cache_mb: usize,
    pub nvme_l2_dir: Option<PathBuf>,
    pub nvme_l2_gb: u64,
    pub s3: Option<Arc<S3Client>>,
}

pub struct MountedVolume {
    session: Mutex<FuseSession>,
    fs: Arc<ArcFs>,
    #[allow(dead_code)]
    staging_path: PathBuf,
    sc_params: HashMap<String, String>,
}

pub struct NodeState {
    pub cfg: NodeConfig,
    pub paths: PoolPaths,
    pub cache: Arc<ColdCache>,
    pub mounts: DashMap<String, Arc<MountedVolume>>,
    /// Per-volume async mutex serializing concurrent NodeStageVolume / NodeUnstageVolume
    stage_locks: DashMap<String, Arc<tokio::sync::Mutex<()>>>,
    /// Persisted deltas loaded from node_<name>.slot across daemon restarts (fixes ROB-03)
    persisted_deltas: Mutex<HashMap<[u8; 16], PvcStatDelta>>,
    /// Sequence number of the persisted node_<name>.slot loaded at startup
    persisted_slot_seq: u64,
    pub owned_tier_vols: Mutex<HashSet<String>>,
    pub k8s: Option<kube::Client>,
    pub rt: tokio::runtime::Handle,
}

impl NodeState {
    pub async fn new(cfg: NodeConfig) -> Result<Arc<Self>> {
        let paths = PoolPaths::new(&cfg.flash_root);
        paths.ensure_base_dirs()?;
        let cache = Arc::new(ColdCache::new(
            cfg.ram_cache_mb * 1024 * 1024,
            30,
            cfg.nvme_l2_dir.clone(),
            cfg.nvme_l2_gb * 1024 * 1024 * 1024,
        ));
        let k8s = kube::Client::try_default().await.ok();

        // Load previously persisted node slot deltas so a daemon crash/restart NEVER resets quota to 0
        let slot_path = paths.node_slot_path(&cfg.node_name);
        let mut initial_persisted = HashMap::new();
        let mut persisted_slot_seq = 0u64;
        if let Ok((hdr, entries)) = read_node_slot_frame(&slot_path) {
            persisted_slot_seq = hdr.seq_no;
            for e in entries {
                initial_persisted.insert(e.vol_uuid, e);
            }
        }

        Ok(Arc::new(Self {
            cfg,
            paths,
            cache,
            mounts: DashMap::new(),
            stage_locks: DashMap::new(),
            persisted_deltas: Mutex::new(initial_persisted),
            persisted_slot_seq,
            owned_tier_vols: Mutex::new(HashSet::new()),
            k8s,
            rt: tokio::runtime::Handle::current(),
        }))
    }

    fn volume_stage_lock(&self, vol_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.stage_locks
            .entry(vol_id.to_string())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }

    fn make_quota_lease_cb(&self) -> Option<QuotaLeaseCallback> {
        let ctrl_addr = self.cfg.controller_internal_addr.clone();
        if ctrl_addr.is_empty() {
            return None;
        }
        let node_id = self.cfg.node_name.clone();
        let token = self.cfg.internal_token.clone();
        Some(Arc::new(move |vol_id, req_bytes, req_inodes| {
            let addr = ctrl_addr.clone();
            let nid = node_id.clone();
            let tok = token.clone();
            Box::pin(async move {
                let endpoint_url = if addr.starts_with("http://") || addr.starts_with("https://") {
                    addr
                } else {
                    format!("http://{}", addr)
                };
                let Ok(ep) = Endpoint::from_shared(endpoint_url) else {
                    return (0, 0);
                };
                let Ok(ch) = ep
                    .connect_timeout(Duration::from_secs(2))
                    .timeout(Duration::from_secs(2))
                    .connect()
                    .await
                else {
                    // Fail-Closed in >=95% RWX tightening zone instead of granting unbounded quota (fixes RACE-08)
                    return (0, 0);
                };
                let mut cli = ArcioInternalClient::new(ch);
                let mut req = Request::new(AllocateQuotaSliceRequest {
                    volume_id: vol_id,
                    node_id: nid,
                    requested_bytes: req_bytes,
                    requested_inodes: req_inodes,
                });
                if let Some(ref t) = tok {
                    if let Ok(mv) = t.parse() {
                        req.metadata_mut().insert(INTERNAL_TOKEN_HEADER, mv);
                    }
                }
                match cli.allocate_quota_slice(req).await {
                    Ok(resp) => {
                        let r = resp.into_inner();
                        (r.granted_bytes, r.granted_inodes)
                    }
                    Err(_) => (0, 0),
                }
            })
        }))
    }

    async fn fetch_pvc_annotations(
        &self,
        ns: &str,
        pvc_name: &str,
    ) -> (i64, HashMap<String, String>) {
        let Some(ref client) = self.k8s else {
            return (0, HashMap::new());
        };
        let api: Api<PersistentVolumeClaim> = Api::namespaced(client.clone(), ns);
        if let Ok(pvc) = api.get(pvc_name).await {
            let cap = pvc
                .status
                .as_ref()
                .and_then(|s| s.capacity.as_ref())
                .and_then(|m| m.get("storage"))
                .or_else(|| {
                    pvc.spec
                        .as_ref()
                        .and_then(|s| s.resources.as_ref())
                        .and_then(|r| r.requests.as_ref())
                        .and_then(|m| m.get("storage"))
                })
                .and_then(|q| parse_k8s_quantity(&q.0).ok())
                .unwrap_or(0) as i64;
            let ann: HashMap<String, String> = pvc
                .metadata
                .annotations
                .map(|b| b.into_iter().collect())
                .unwrap_or_default();
            return (cap, ann);
        }
        (0, HashMap::new())
    }

    fn spawn_warmup_trigger(
        self: &Arc<Self>,
        vol_id: String,
        subpath: String,
        to_flash: bool,
    ) -> Result<()> {
        validate_vol_id(&vol_id)?;
        let clean = validate_relative_subpath(&subpath)?;
        let clean_str = clean.to_string_lossy().into_owned();
        if let Some(mv) = self.mounts.get(&vol_id) {
            let fs = mv.fs.clone();
            self.rt.spawn(async move {
                match run_volume_warmup(fs, &clean_str, to_flash).await {
                    Ok((files, bytes)) => {
                        tracing::info!(
                            vol_id,
                            subpath = %clean_str,
                            files,
                            bytes,
                            "volume warmup completed"
                        );
                    }
                    Err(e) => {
                        tracing::warn!(
                            vol_id,
                            subpath = %clean_str,
                            error = %e,
                            "volume warmup failed"
                        );
                    }
                }
            });
        }
        Ok(())
    }

    /// Receive existing /dev/fuse sessions + memfd payload via authenticated SCM_RIGHTS from an older
    /// `arcio-node` Pod during K8s DaemonSet `maxSurge: 1` rolling upgrade.
    pub async fn try_receive_handoff(self: &Arc<Self>) -> bool {
        let sock_path = &self.cfg.handoff_sock;
        if !sock_path.exists() {
            return false;
        }
        let Ok(mut stream) = std::os::unix::net::UnixStream::connect(sock_path) else {
            return false;
        };
        let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
        let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));

        // Verify peer runs as root (UID 0) before accepting handoff descriptors
        if sys::peer_cred_uid(stream.as_raw_fd()).ok() != Some(0) {
            tracing::warn!("refusing handoff from non-root peer on handoff.sock");
            return false;
        }

        let req_msg = match self.cfg.handoff_token {
            Some(ref tok) if !tok.is_empty() => format!("HANDOFF_REQ:{}", tok),
            _ => "HANDOFF_REQ".to_string(),
        };
        if stream.write_all(req_msg.as_bytes()).is_err() {
            return false;
        }
        let Ok((raw, fds)) = sys::recv_fds(stream.as_raw_fd(), 256) else {
            return false;
        };

        // Wrap all received fds immediately in OwnedFd so error paths never leak descriptors (ROB-09)
        let mut owned_fds: Vec<OwnedFd> = fds
            .into_iter()
            .map(|fd| unsafe { OwnedFd::from_raw_fd(fd) })
            .collect();

        // Support memfd-backed arbitrarily large payload ("MEMFD" marker -> owned_fds[0] is JSON memfd)
        let payload_bytes = if raw == b"MEMFD" {
            if owned_fds.is_empty() {
                return false;
            }
            let memfd = owned_fds.remove(0);
            let mut mf = File::from(memfd);
            let mut buf = Vec::new();
            if mf.read_to_end(&mut buf).is_err() {
                return false;
            }
            buf
        } else {
            raw
        };

        let Ok(payload) = serde_json::from_slice::<HandoffPayload>(&payload_bytes) else {
            return false;
        };
        if payload.mounts.len() != owned_fds.len() {
            tracing::warn!(
                mounts = payload.mounts.len(),
                fds = owned_fds.len(),
                "SCM_RIGHTS handoff fd count mismatch"
            );
            return false;
        }

        let state_c = self.clone();
        for (m, fd_owned) in payload.mounts.into_iter().zip(owned_fds.into_iter()) {
            let st_w = state_c.clone();
            let warmup_cb = Arc::new(move |vid: String, sub: String| {
                let _ = st_w.spawn_warmup_trigger(vid, sub, true);
            });
            match ArcFs::new(
                m.vol_id.clone(),
                m.vol_meta,
                self.cfg.node_name.clone(),
                self.paths.clone(),
                m.policy,
                self.cfg.s3.clone(),
                self.cache.clone(),
                self.rt.clone(),
                self.make_quota_lease_cb(),
                Some(warmup_cb),
            ) {
                Ok(fs) => {
                    // Restore kernel-referenced inodes, local quota deltas, and StorageClass params (fixes RACE-06)
                    let restored_inodes =
                        fs.inodes
                            .restore_inodes(&fs.data_root, &fs.trash_root, &m.inodes);
                    fs.quota.restore_local_deltas(
                        m.baseline_epoch,
                        m.local_deltas[0],
                        m.local_deltas[1],
                        m.local_deltas[2],
                        m.local_deltas[3],
                        m.local_deltas[4],
                    );
                    use std::os::unix::io::IntoRawFd;
                    let raw_fd = fd_owned.into_raw_fd();
                    let sess = FuseSession::resume_from_handoff(
                        fs.clone(),
                        m.mountpoint.clone(),
                        raw_fd,
                        self.cfg.worker_threads,
                    );
                    self.mounts.insert(
                        m.vol_id.clone(),
                        Arc::new(MountedVolume {
                            session: Mutex::new(sess),
                            fs,
                            staging_path: m.mountpoint,
                            sc_params: m.sc_params,
                        }),
                    );
                    tracing::info!(
                        vol_id = %m.vol_id,
                        restored_inodes,
                        "seamlessly resumed FUSE session via authenticated SCM_RIGHTS handoff"
                    );
                }
                Err(e) => {
                    tracing::error!(
                        vol_id = %m.vol_id,
                        error = %e,
                        "failed to rebuild ArcFs during handoff"
                    );
                }
            }
        }
        let _ = stream.write_all(b"HANDOFF_OK");
        true
    }

    /// Scan for stale `ENOTCONN` FUSE mounts left after an abrupt SIGKILL crash and auto-recover them
    pub fn recover_stale_mounts(&self) {
        let base = Path::new("/var/lib/kubelet/plugins/kubernetes.io/csi/csi.arcio.io");
        if !base.exists() {
            return;
        }
        if let Ok(rd) = std::fs::read_dir(base) {
            for ent in rd.flatten() {
                let gm = ent.path().join("globalmount");
                if arcio_fuse::session::is_stale_mountpoint(&gm) {
                    tracing::warn!(
                        path = %gm.display(),
                        "detected stale ENOTCONN FUSE mount; unmounting lazily for recovery"
                    );
                    let _ = sys::umount_lazy(&gm);
                }
            }
        }
    }
}

pub struct ArcioNodeSvc {
    state: Arc<NodeState>,
}

impl ArcioNodeSvc {
    pub fn new(state: Arc<NodeState>) -> Self {
        Self { state }
    }
}

#[tonic::async_trait]
impl Node for ArcioNodeSvc {
    async fn node_stage_volume(
        &self,
        request: Request<NodeStageVolumeRequest>,
    ) -> Result<Response<NodeStageVolumeResponse>, Status> {
        let req = request.into_inner();
        let vol_id = req.volume_id;
        validate_vol_id(&vol_id)
            .map_err(|e| Status::invalid_argument(format!("invalid volume_id: {}", e)))?;
        if req.staging_target_path.is_empty() {
            return Err(Status::invalid_argument("staging_target_path is required"));
        }
        let staging = PathBuf::from(&req.staging_target_path);

        // Serialize concurrent NodeStageVolume / NodeUnstageVolume per volume_id (fixes RACE-13)
        let lock = self.state.volume_stage_lock(&vol_id);
        let _guard = lock.lock().await;

        if self.state.mounts.contains_key(&vol_id) {
            return Ok(Response::new(NodeStageVolumeResponse {}));
        }

        let staging_c = staging.clone();
        let paths = self.state.paths.clone();
        let vid_c = vol_id.clone();
        let ctx_ns = req
            .volume_context
            .get("namespace")
            .cloned()
            .unwrap_or_else(|| "default".to_string());
        let ctx_pvc = req
            .volume_context
            .get("pvcName")
            .cloned()
            .unwrap_or_else(|| vol_id.clone());
        let s3_prefix = self
            .state
            .cfg
            .s3
            .as_ref()
            .map(|s| s.prefix().to_string())
            .unwrap_or_default();

        // Perform blocking stale mount cleanup & backing dir initialization off async workers
        let vol_meta = tokio::task::spawn_blocking(move || -> Result<VolumeMeta, Status> {
            if arcio_fuse::session::is_stale_mountpoint(&staging_c) {
                let _ = sys::umount_lazy(&staging_c);
            }
            let data_dir = paths
                .volume_data_dir(&vid_c)
                .map_err(|e| Status::invalid_argument(e.to_string()))?;
            let trash_dir = paths
                .volume_trash_dir(&vid_c)
                .map_err(|e| Status::invalid_argument(e.to_string()))?;
            std::fs::create_dir_all(&data_dir)
                .map_err(|e| Status::internal(format!("mkdir data_dir failed: {}", e)))?;
            std::fs::create_dir_all(&trash_dir)
                .map_err(|e| Status::internal(format!("mkdir trash_dir failed: {}", e)))?;
            let _ = set_path_mode(&trash_dir, 0o755);

            let meta_path = paths
                .volume_meta_path(&vid_c)
                .map_err(|e| Status::invalid_argument(e.to_string()))?;
            let m = match VolumeMeta::load(&meta_path) {
                Ok(m) => m,
                Err(_) => {
                    let m = VolumeMeta::new(
                        vid_c.clone(),
                        ctx_ns,
                        ctx_pvc,
                        vid_c,
                        7,
                        s3_prefix,
                    );
                    let _ = m.save_atomic(&meta_path);
                    m
                }
            };
            Ok(m)
        })
        .await
        .map_err(|e| Status::internal(format!("join error: {}", e)))??;

        let is_rwo = req
            .volume_capability
            .as_ref()
            .and_then(|c| c.access_mode.as_ref())
            .map(|a| {
                a.mode == volume_capability::access_mode::Mode::SingleNodeWriter as i32
                    || a.mode
                        == volume_capability::access_mode::Mode::SingleNodeSingleWriter as i32
            })
            .unwrap_or(false);

        let ctx_cap = req
            .volume_context
            .get("capacityBytes")
            .and_then(|v| v.parse::<i64>().ok())
            .unwrap_or(0);
        let (k8s_cap, ann) = self
            .state
            .fetch_pvc_annotations(&vol_meta.namespace, &vol_meta.pvc_name)
            .await;
        let cap = if k8s_cap > 0 { k8s_cap } else { ctx_cap };
        let policy = VolumePolicy::from_params(cap, &req.volume_context, &ann, is_rwo);
        let warmup_paths = policy.warmup_paths.clone();

        let st_w = self.state.clone();
        let warmup_cb = Arc::new(move |vid: String, sub: String| {
            let _ = st_w.spawn_warmup_trigger(vid, sub, true);
        });

        let fs = ArcFs::new(
            vol_id.clone(),
            vol_meta.clone(),
            self.state.cfg.node_name.clone(),
            self.state.paths.clone(),
            policy,
            self.state.cfg.s3.clone(),
            self.state.cache.clone(),
            self.state.rt.clone(),
            self.state.make_quota_lease_cb(),
            Some(warmup_cb),
        )
        .map_err(|e| Status::internal(format!("ArcFs init failed: {}", e)))?;

        // Restore persisted node deltas + seed cluster summary totals (prevents restart quota reset)
        let persisted_entry = self
            .state
            .persisted_deltas
            .lock()
            .get(&vol_meta.vol_uuid)
            .copied();
        let sum_opt = ClusterSummary::read(&self.state.paths.cluster_summary_path()).ok();
        let key = hex::encode(vol_meta.vol_uuid);
        let sum_entry = sum_opt.as_ref().and_then(|s| s.volumes.get(&key));

        let mut restored_pd: Option<PvcStatDelta> = None;
        if let Some(pd) = persisted_entry {
            let cur_epoch = sum_entry.map(|se| se.baseline_epoch).unwrap_or(pd.baseline_epoch);
            if pd.baseline_epoch == cur_epoch {
                fs.quota.restore_local_deltas(
                    pd.baseline_epoch,
                    pd.logical_delta,
                    pd.flash_delta,
                    pd.s3_delta,
                    pd.trash_delta,
                    pd.inode_delta,
                );
                restored_pd = Some(pd);
            }
        }
        if let Some(ent) = sum_entry {
            let sanitized_node = sanitize_name(&self.state.cfg.node_name);
            let sum_node_seq = sum_opt
                .as_ref()
                .and_then(|s| s.node_seqs.get(&sanitized_node).copied())
                .unwrap_or(0);
            let already_acked = self.state.persisted_slot_seq > 0
                && sum_node_seq >= self.state.persisted_slot_seq;
            let (al, af, as3, at, ai) = match restored_pd {
                Some(pd) if already_acked => (
                    pd.logical_delta,
                    pd.flash_delta,
                    pd.s3_delta,
                    pd.trash_delta,
                    pd.inode_delta,
                ),
                _ => (0, 0, 0, 0, 0),
            };
            fs.quota.sync_from_summary(QuotaSyncUpdate {
                baseline_epoch: ent.baseline_epoch,
                logical_total: ent.logical_used,
                flash_total: ent.flash_used,
                s3_total: ent.s3_used,
                trash_total: ent.trash_used,
                inodes_total: ent.inodes_used,
                at_local_logical: al,
                at_local_flash: af,
                at_local_s3: as3,
                at_local_trash: at,
                at_local_inode: ai,
            });
        }

        let mcfg = FuseMountConfig {
            mountpoint: staging.clone(),
            worker_threads: self.state.cfg.worker_threads,
            readahead_kb: 8192,
        };
        let fs_m = fs.clone();
        let session = tokio::task::spawn_blocking(move || FuseSession::mount(fs_m, mcfg))
            .await
            .map_err(|e| Status::internal(format!("join error: {}", e)))?
            .map_err(|e| Status::internal(format!("FUSE mount failed: {}", e)))?;

        self.state.mounts.insert(
            vol_id.clone(),
            Arc::new(MountedVolume {
                session: Mutex::new(session),
                fs,
                staging_path: staging.clone(),
                sc_params: req.volume_context,
            }),
        );

        for wp in warmup_paths {
            let _ = self.state.spawn_warmup_trigger(vol_id.clone(), wp, true);
        }

        tracing::info!(
            vol_id = %vol_id,
            staging = %staging.display(),
            "CSI NodeStageVolume mounted FUSE session"
        );
        Ok(Response::new(NodeStageVolumeResponse {}))
    }

    async fn node_unstage_volume(
        &self,
        request: Request<NodeUnstageVolumeRequest>,
    ) -> Result<Response<NodeUnstageVolumeResponse>, Status> {
        let req = request.into_inner();
        let vol_id = req.volume_id;
        validate_vol_id(&vol_id)
            .map_err(|e| Status::invalid_argument(format!("invalid volume_id: {}", e)))?;
        let staging = PathBuf::from(&req.staging_target_path);

        let lock = self.state.volume_stage_lock(&vol_id);
        let _guard = lock.lock().await;

        if let Some((_, mv)) = self.state.mounts.remove(&vol_id) {
            // Persist final local deltas into persisted_deltas before unmounting so controller totals stay accurate
            let fs = &mv.fs;
            self.state.persisted_deltas.lock().insert(
                fs.vol_meta.vol_uuid,
                PvcStatDelta {
                    vol_uuid: fs.vol_meta.vol_uuid,
                    baseline_epoch: fs.quota.baseline_epoch(),
                    logical_delta: fs.quota.local_logical_delta.load(Ordering::Acquire),
                    flash_delta: fs.quota.local_flash_delta.load(Ordering::Acquire),
                    s3_delta: fs.quota.local_s3_delta.load(Ordering::Acquire),
                    trash_delta: fs.quota.local_trash_delta.load(Ordering::Acquire),
                    inode_delta: fs.quota.local_inode_delta.load(Ordering::Acquire),
                    meta_ops: fs.metrics.meta_ops.load(Ordering::Relaxed),
                    read_flash_bytes: fs.metrics.read_flash_bytes.load(Ordering::Relaxed),
                    read_ram_bytes: fs.metrics.read_ram_bytes.load(Ordering::Relaxed),
                    read_nvme_bytes: fs.metrics.read_nvme_bytes.load(Ordering::Relaxed),
                    read_s3_bytes: fs.metrics.read_s3_bytes.load(Ordering::Relaxed),
                    write_bytes: fs.metrics.write_bytes.load(Ordering::Relaxed),
                    throttled_meta_us: fs.metrics.throttled_meta_us.load(Ordering::Relaxed),
                    throttled_data_us: fs.metrics.throttled_data_us.load(Ordering::Relaxed),
                },
            );
            let _ = tokio::task::spawn_blocking(move || {
                let _ = mv.session.lock().unmount_in_place();
            })
            .await;
        } else {
            let _ = tokio::task::spawn_blocking(move || sys::umount_lazy(&staging)).await;
        }

        // Clean up per-volume caches & semaphores (fixes ROB-09 leaks)
        self.state.cache.seq_detector.remove_volume(&vol_id);
        if let Some(ref s3) = self.state.cfg.s3 {
            s3.remove_volume_sem(&vol_id);
        }
        tracing::info!(vol_id = %vol_id, "CSI NodeUnstageVolume unmounted");
        Ok(Response::new(NodeUnstageVolumeResponse {}))
    }

    async fn node_publish_volume(
        &self,
        request: Request<NodePublishVolumeRequest>,
    ) -> Result<Response<NodePublishVolumeResponse>, Status> {
        let req = request.into_inner();
        validate_vol_id(&req.volume_id)
            .map_err(|e| Status::invalid_argument(format!("invalid volume_id: {}", e)))?;
        let staging = PathBuf::from(&req.staging_target_path);
        let target = PathBuf::from(&req.target_path);
        let readonly = req.readonly;
        let sub_opt = req.volume_context.get("subPath").cloned();

        // Symlink-safe subPath bind mount (blocks PRIV-04 / CVE-2017-1002101-style host mount escape)
        tokio::task::spawn_blocking(move || -> Result<(), Status> {
            if let Some(sub) = sub_opt {
                let clean = validate_relative_subpath(&sub)
                    .map_err(|e| Status::invalid_argument(format!("invalid subPath: {}", e)))?;
                let dir_fd = ensure_and_open_subpath_nofollow(&staging, &clean).map_err(|e| {
                    Status::invalid_argument(format!(
                        "symlink or escape detected in subPath (errno={})",
                        e
                    ))
                })?;
                sys::bind_mount_fd(dir_fd.as_raw_fd(), &target, readonly)
                    .map_err(|e| Status::internal(format!("bind_mount_fd failed: {}", e)))?;
            } else {
                sys::bind_mount(&staging, &target, readonly)
                    .map_err(|e| Status::internal(format!("bind_mount failed: {}", e)))?;
            }
            Ok(())
        })
        .await
        .map_err(|e| Status::internal(format!("join error: {}", e)))??;

        tracing::info!(
            vol_id = %req.volume_id,
            target = %req.target_path,
            readonly = req.readonly,
            "CSI NodePublishVolume bound"
        );
        Ok(Response::new(NodePublishVolumeResponse {}))
    }

    async fn node_unpublish_volume(
        &self,
        request: Request<NodeUnpublishVolumeRequest>,
    ) -> Result<Response<NodeUnpublishVolumeResponse>, Status> {
        let req = request.into_inner();
        let target = PathBuf::from(&req.target_path);
        let _ = tokio::task::spawn_blocking(move || {
            let _ = sys::umount_lazy(&target);
            let _ = std::fs::remove_dir(&target);
        })
        .await;
        Ok(Response::new(NodeUnpublishVolumeResponse {}))
    }

    async fn node_get_volume_stats(
        &self,
        request: Request<NodeGetVolumeStatsRequest>,
    ) -> Result<Response<NodeGetVolumeStatsResponse>, Status> {
        let req = request.into_inner();
        validate_vol_id(&req.volume_id)
            .map_err(|e| Status::invalid_argument(format!("invalid volume_id: {}", e)))?;
        if let Some(mv) = self.state.mounts.get(&req.volume_id) {
            let p = mv.fs.policy.read().clone();
            let used_b = mv.fs.quota.logical_used();
            let used_i = mv.fs.quota.inodes_used();
            return Ok(Response::new(NodeGetVolumeStatsResponse {
                usage: vec![
                    VolumeUsage {
                        total: p.logical_quota,
                        used: used_b,
                        available: (p.logical_quota - used_b).max(0),
                        unit: volume_usage::Unit::Bytes as i32,
                    },
                    VolumeUsage {
                        total: p.inode_quota,
                        used: used_i,
                        available: (p.inode_quota - used_i).max(0),
                        unit: volume_usage::Unit::Inodes as i32,
                    },
                ],
            }));
        }
        Err(Status::not_found("volume not staged on this node"))
    }

    async fn node_expand_volume(
        &self,
        request: Request<NodeExpandVolumeRequest>,
    ) -> Result<Response<NodeExpandVolumeResponse>, Status> {
        let req = request.into_inner();
        validate_vol_id(&req.volume_id)
            .map_err(|e| Status::invalid_argument(format!("invalid volume_id: {}", e)))?;
        let new_cap = req.capacity_range.map(|c| c.required_bytes).unwrap_or(0);
        if let Some(mv) = self.state.mounts.get(&req.volume_id) {
            let mut p = mv.fs.policy.read().clone();
            if new_cap > 0 {
                p.logical_quota = new_cap;
                p.flash_quota = ((new_cap as f64) * p.flash_ratio)
                    .round()
                    .clamp(0.0, new_cap as f64) as i64;
                mv.fs.update_policy(p);
            }
        }
        Ok(Response::new(NodeExpandVolumeResponse {
            capacity_bytes: new_cap,
        }))
    }

    async fn node_get_capabilities(
        &self,
        _req: Request<NodeGetCapabilitiesRequest>,
    ) -> Result<Response<NodeGetCapabilitiesResponse>, Status> {
        use node_service_capability::rpc::Type;
        let caps = vec![
            Type::StageUnstageVolume,
            Type::GetVolumeStats,
            Type::ExpandVolume,
            Type::SingleNodeMultiWriter,
        ]
        .into_iter()
        .map(|t| NodeServiceCapability {
            r#type: Some(node_service_capability::Type::Rpc(
                node_service_capability::Rpc { r#type: t as i32 },
            )),
        })
        .collect();
        Ok(Response::new(NodeGetCapabilitiesResponse {
            capabilities: caps,
        }))
    }

    async fn node_get_info(
        &self,
        _req: Request<NodeGetInfoRequest>,
    ) -> Result<Response<NodeGetInfoResponse>, Status> {
        Ok(Response::new(NodeGetInfoResponse {
            node_id: self.state.cfg.node_name.clone(),
            max_volumes_per_node: 256,
            accessible_topology: None,
        }))
    }
}

/// Step-by-step create-and-open of `clean_sub` strictly inside `staging_root` with zero symlink traversal.
fn ensure_and_open_subpath_nofollow(staging_root: &Path, clean_sub: &Path) -> Result<OwnedFd, i32> {
    let croot =
        CString::new(staging_root.to_string_lossy().as_bytes()).map_err(|_| libc::EINVAL)?;
    let root_raw = unsafe {
        libc::open(
            croot.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
    };
    if root_raw < 0 {
        return Err(sys::last_errno());
    }
    let mut cur = unsafe { OwnedFd::from_raw_fd(root_raw) };

    for comp in clean_sub.components() {
        let seg = match comp {
            Component::Normal(s) => s,
            Component::CurDir => continue,
            _ => return Err(libc::EINVAL),
        };
        let cname = CString::new(seg.to_string_lossy().as_bytes()).map_err(|_| libc::EINVAL)?;
        // Attempt to create directory if absent (never follows symlinks: EEXIST if symlink exists)
        let mk = unsafe { libc::mkdirat(cur.as_raw_fd(), cname.as_ptr(), 0o755) };
        if mk != 0 {
            let err = sys::last_errno();
            if err != libc::EEXIST {
                return Err(err);
            }
        }
        // Strictly open with O_DIRECTORY | O_NOFOLLOW | RESOLVE_NO_SYMLINKS (rejects any symlink with ELOOP/ENOTDIR)
        cur = sys::openat2_no_symlinks_owned(
            cur.as_raw_fd(),
            &cname,
            (libc::O_RDONLY | libc::O_DIRECTORY) as u64,
            0,
        )?;
    }
    Ok(cur)
}

#[derive(Deserialize)]
struct TraceQuery {
    enable: Option<bool>,
    slow_ms: Option<u64>,
    limit: Option<usize>,
}

#[derive(Deserialize)]
struct WarmupQuery {
    subpath: Option<String>,
    to_flash: Option<bool>,
}

pub async fn run_node(cfg: NodeConfig) -> Result<()> {
    let state = NodeState::new(cfg.clone()).await?;

    // 1. Try seamless authenticated SCM_RIGHTS handoff from old DaemonSet Pod, else recover stale mounts
    if !state.try_receive_handoff().await {
        state.recover_stale_mounts();
    }

    // 2. Listen on `/run/arcio/handoff.sock` (0700 dir / 0600 sock + SO_PEERCRED uid==0 + HMAC/token auth)
    let st_ho = state.clone();
    let ho_sock = cfg.handoff_sock.clone();
    let expected_ho_token = cfg.handoff_token.clone();
    std::thread::spawn(move || {
        if let Some(p) = ho_sock.parent() {
            let _ = std::fs::create_dir_all(p);
            let _ = set_path_mode(p, 0o700);
        }
        let _ = std::fs::remove_file(&ho_sock);
        if let Ok(listener) = std::os::unix::net::UnixListener::bind(&ho_sock) {
            let _ = set_path_mode(&ho_sock, 0o600);
            for mut stream in listener.incoming().flatten() {
                let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));

                // Peer credential verification (must be root UID 0)
                if sys::peer_cred_uid(stream.as_raw_fd()).ok() != Some(0) {
                    tracing::warn!("rejected unauthorized non-root connection to handoff.sock");
                    continue;
                }
                let mut req = [0u8; 256];
                let Ok(n) = stream.read(&mut req) else {
                    continue;
                };
                let expected = match expected_ho_token {
                    Some(ref tok) if !tok.is_empty() => format!("HANDOFF_REQ:{}", tok),
                    _ => "HANDOFF_REQ".to_string(),
                };
                if !ct_eq(&req[..n], expected.as_bytes()) {
                    tracing::warn!("rejected invalid handoff token on handoff.sock");
                    continue;
                }

                // Collect mounted volume refs first, then drain outside DashMap shard locks
                let mounted: Vec<Arc<MountedVolume>> =
                    st_ho.mounts.iter().map(|e| e.value().clone()).collect();
                let mut fds: Vec<RawFd> = Vec::new();
                let mut states = Vec::new();
                for mv in mounted {
                    let mut sess = mv.session.lock();
                    let (fd, ms) = sess.drain_for_handoff(mv.sc_params.clone());
                    fds.push(fd);
                    states.push(ms);
                }
                let payload = HandoffPayload { mounts: states };
                if let Ok(raw) = serde_json::to_vec(&payload) {
                    // Use memfd when payload is large (> 32 KiB) so 64 KiB recvmsg buffer is NEVER truncated
                    let send_ok = if raw.len() > 32 * 1024 {
                        if let Ok(mfd) = sys::memfd_write("arcio_handoff", &raw) {
                            let mut all_fds = Vec::with_capacity(fds.len() + 1);
                            all_fds.push(mfd.as_raw_fd());
                            all_fds.extend_from_slice(&fds);
                            sys::send_fds(stream.as_raw_fd(), b"MEMFD", &all_fds).is_ok()
                        } else {
                            false
                        }
                    } else {
                        sys::send_fds(stream.as_raw_fd(), &raw, &fds).is_ok()
                    };

                    if send_ok {
                        let mut ack = [0u8; 16];
                        let _ = stream.read(&mut ack);
                        st_ho.mounts.clear();
                        tracing::info!(
                            handed_off = fds.len(),
                            "completed authenticated SCM_RIGHTS handoff to successor arcio-node"
                        );
                        break;
                    }
                }
            }
        }
    });

    // 3. 200ms writable FUSE Passthrough fstat quota sampler (clones Arc<ArcFs> before blocking fstat)
    let st_pt = state.clone();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(200));
        loop {
            tick.tick().await;
            let fs_list: Vec<Arc<ArcFs>> =
                st_pt.mounts.iter().map(|e| e.value().fs.clone()).collect();
            if !fs_list.is_empty() {
                let _ = tokio::task::spawn_blocking(move || {
                    for fs in fs_list {
                        fs.sample_writable_passthrough_fds();
                    }
                })
                .await;
            }
        }
    });

    // 4. 2-second Star O_DIRECT Slot Writer + Cluster Summary Reader + K8s PVC Annotation Hot-Reload
    let st_sync = state.clone();
    tokio::spawn(async move {
        let slot_path = st_sync.paths.node_slot_path(&st_sync.cfg.node_name);
        let sanitized_node_name = sanitize_name(&st_sync.cfg.node_name);
        let writer = Arc::new(Mutex::new(NodeSlotWriter::new(&slot_path)));
        let mut sent_snaps: VecDeque<SentSnapEntry> = VecDeque::with_capacity(32);
        let mut tick = tokio::time::interval(Duration::from_secs(2));
        let mut cycle = 0u64;
        loop {
            tick.tick().await;
            cycle += 1;

            let mut deltas_by_uuid: HashMap<[u8; 16], PvcStatDelta> =
                st_sync.persisted_deltas.lock().clone();
            let mut local_snaps: HashMap<String, DeltaTuple> = HashMap::new();
            for ent in st_sync.mounts.iter() {
                let fs = &ent.value().fs;
                let l = fs.quota.local_logical_delta.load(Ordering::Acquire);
                let f = fs.quota.local_flash_delta.load(Ordering::Acquire);
                let s = fs.quota.local_s3_delta.load(Ordering::Acquire);
                let t = fs.quota.local_trash_delta.load(Ordering::Acquire);
                let i = fs.quota.local_inode_delta.load(Ordering::Acquire);
                local_snaps.insert(hex::encode(fs.vol_meta.vol_uuid), (l, f, s, t, i));
                deltas_by_uuid.insert(
                    fs.vol_meta.vol_uuid,
                    PvcStatDelta {
                        vol_uuid: fs.vol_meta.vol_uuid,
                        baseline_epoch: fs.quota.baseline_epoch(),
                        logical_delta: l,
                        flash_delta: f,
                        s3_delta: s,
                        trash_delta: t,
                        inode_delta: i,
                        meta_ops: fs.metrics.meta_ops.load(Ordering::Relaxed),
                        read_flash_bytes: fs.metrics.read_flash_bytes.load(Ordering::Relaxed),
                        read_ram_bytes: fs.metrics.read_ram_bytes.load(Ordering::Relaxed),
                        read_nvme_bytes: fs.metrics.read_nvme_bytes.load(Ordering::Relaxed),
                        read_s3_bytes: fs.metrics.read_s3_bytes.load(Ordering::Relaxed),
                        write_bytes: fs.metrics.write_bytes.load(Ordering::Relaxed),
                        throttled_meta_us: fs.metrics.throttled_meta_us.load(Ordering::Relaxed),
                        throttled_data_us: fs.metrics.throttled_data_us.load(Ordering::Relaxed),
                    },
                );
            }
            let deltas: Vec<PvcStatDelta> = deltas_by_uuid.into_values().collect();

            let writer_c = writer.clone();
            let write_res = tokio::task::spawn_blocking(move || writer_c.lock().write_frame(&deltas))
                .await
                .ok()
                .and_then(|r| r.ok());
            if let Some(seq) = write_res {
                if sent_snaps.len() >= 32 {
                    sent_snaps.pop_front();
                }
                sent_snaps.push_back((seq, local_snaps));
            }

            let sum_path = st_sync.paths.cluster_summary_path();
            let sum_opt = tokio::task::spawn_blocking(move || ClusterSummary::read(&sum_path).ok())
                .await
                .ok()
                .flatten();
            if let Some(sum) = sum_opt {
                // Match sanitized node name key (fixes ROB-16)
                let acked_seq = sum
                    .node_seqs
                    .get(&sanitized_node_name)
                    .copied()
                    .unwrap_or(0);
                let acked_map = if acked_seq > 0 {
                    sent_snaps
                        .iter()
                        .rev()
                        .find(|(s, _)| *s == acked_seq)
                        .map(|(_, m)| m)
                } else {
                    None
                };

                // Prune persisted unmounted deltas superseded by a newer reconcile baseline_epoch
                {
                    let mut pd = st_sync.persisted_deltas.lock();
                    pd.retain(|uuid, d| {
                        let k = hex::encode(uuid);
                        sum.volumes
                            .get(&k)
                            .map(|se| se.baseline_epoch == d.baseline_epoch)
                            .unwrap_or(true)
                    });
                }

                for ent in st_sync.mounts.iter() {
                    let fs = &ent.value().fs;
                    let key = hex::encode(fs.vol_meta.vol_uuid);
                    if let Some(se) = sum.volumes.get(&key) {
                        if se.baseline_epoch > fs.quota.baseline_epoch() {
                            // Epoch bumped by online reconcile -> sync immediately regardless of acked_seq
                            fs.quota.sync_from_summary(QuotaSyncUpdate {
                                baseline_epoch: se.baseline_epoch,
                                logical_total: se.logical_used,
                                flash_total: se.flash_used,
                                s3_total: se.s3_used,
                                trash_total: se.trash_used,
                                inodes_total: se.inodes_used,
                                ..Default::default()
                            });
                        } else if acked_seq == 0 || acked_map.is_some() {
                            let (ll, lf, ls, lt, li) = acked_map
                                .and_then(|m| m.get(&key).copied())
                                .unwrap_or((0, 0, 0, 0, 0));
                            fs.quota.sync_from_summary(QuotaSyncUpdate {
                                baseline_epoch: se.baseline_epoch,
                                logical_total: se.logical_used,
                                flash_total: se.flash_used,
                                s3_total: se.s3_used,
                                trash_total: se.trash_used,
                                inodes_total: se.inodes_used,
                                at_local_logical: ll,
                                at_local_flash: lf,
                                at_local_s3: ls,
                                at_local_trash: lt,
                                at_local_inode: li,
                            });
                        }
                    }
                }
            }

            // Refresh K8s PVC dynamic annotations every 4s (strictly clamped against StorageClass)
            if cycle % 2 == 0 && st_sync.k8s.is_some() {
                let mounted_list: Vec<MountedRefreshEntry> = st_sync
                    .mounts
                    .iter()
                    .map(|e| {
                        let mv = e.value();
                        let p = mv.fs.policy.read();
                        (
                            e.key().clone(),
                            mv.fs.vol_meta.namespace.clone(),
                            mv.fs.vol_meta.pvc_name.clone(),
                            mv.sc_params.clone(),
                            p.is_rwo,
                            p.logical_quota,
                        )
                    })
                    .collect();
                for (vid, ns, pvc_name, sc_params, is_rwo, cur_cap) in mounted_list {
                    let (k8s_cap, ann) = st_sync.fetch_pvc_annotations(&ns, &pvc_name).await;
                    if let Some(mv) = st_sync.mounts.get(&vid) {
                        let cap = if k8s_cap > 0 { k8s_cap } else { cur_cap };
                        let new_policy = VolumePolicy::from_params(cap, &sc_params, &ann, is_rwo);
                        mv.fs.update_policy(new_policy);
                    }
                }
            }
        }
    });

    // 5. 15-second Idle RAM Reclaimer + Single Tiering Owner Heartbeat & Tiering Pass
    let st_tier = state.clone();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(15));
        loop {
            tick.tick().await;
            let _ = st_tier.cache.reclaim_idle();

            let mounted_info: Vec<(String, bool)> = st_tier
                .mounts
                .iter()
                .map(|e| {
                    let is_rwo = e.value().fs.hot_policy.is_rwo.load(Ordering::Relaxed);
                    (e.key().clone(), is_rwo)
                })
                .collect();
            if mounted_info.is_empty() {
                continue;
            }
            let mounted_vols: Vec<String> = mounted_info.iter().map(|(v, _)| v.clone()).collect();
            // Fail-safe local fallback strictly owns ONLY RWO volumes (NEVER RWX split-brain, fixes RACE-08)
            let rwo_only_fallback = || -> HashSet<String> {
                mounted_info
                    .iter()
                    .filter(|(_, is_rwo)| *is_rwo)
                    .map(|(v, _)| v.clone())
                    .collect()
            };

            let owned: HashSet<String> = if !st_tier.cfg.controller_internal_addr.is_empty() {
                let addr = &st_tier.cfg.controller_internal_addr;
                let ep_url = if addr.starts_with("http://") || addr.starts_with("https://") {
                    addr.clone()
                } else {
                    format!("http://{}", addr)
                };
                match Endpoint::from_shared(ep_url) {
                    Ok(ep) => match ep
                        .connect_timeout(Duration::from_secs(3))
                        .timeout(Duration::from_secs(5))
                        .connect()
                        .await
                    {
                        Ok(ch) => {
                            let mut cli = ArcioInternalClient::new(ch);
                            let mut req = Request::new(ClaimTieringOwnershipRequest {
                                node_id: st_tier.cfg.node_name.clone(),
                                mounted_volume_ids: mounted_vols,
                            });
                            if let Some(ref tok) = st_tier.cfg.internal_token {
                                if let Ok(mv) = tok.parse() {
                                    req.metadata_mut().insert(INTERNAL_TOKEN_HEADER, mv);
                                }
                            }
                            match cli.claim_tiering_ownership(req).await {
                                Ok(r) => r.into_inner().owned_volume_ids.into_iter().collect(),
                                Err(_) => rwo_only_fallback(),
                            }
                        }
                        Err(_) => rwo_only_fallback(),
                    },
                    Err(_) => rwo_only_fallback(),
                }
            } else {
                rwo_only_fallback()
            };
            *st_tier.owned_tier_vols.lock() = owned.clone();

            for vid in owned {
                // CRITICAL (RACE-05): Drop DashMap::Ref BEFORE awaiting run_volume_tiering_pass!
                let fs_opt = st_tier.mounts.get(&vid).map(|mv| mv.fs.clone());
                if let Some(fs) = fs_opt {
                    if let Err(e) = run_volume_tiering_pass(&fs).await {
                        tracing::warn!(vol_id = %vid, error = %e, "tiering pass error");
                    }
                }
            }
        }
    });

    // 6a. Public Metrics & Healthz HTTP server (strictly READ-ONLY: NO /debug endpoints exposed!)
    let st_http = state.clone();
    let metrics_addr = cfg.metrics_addr.clone();
    tokio::spawn(async move {
        let app = Router::new()
            .route("/healthz", get(|| async { "ok\n" }))
            .route(
                "/metrics",
                get(|AxumState(s): AxumState<Arc<NodeState>>| async move {
                    let mounts: Vec<Arc<ArcFs>> =
                        s.mounts.iter().map(|e| e.value().fs.clone()).collect();
                    render_node_metrics(&s.cfg.node_name, &s.cache, &mounts)
                }),
            )
            .with_state(st_http);

        if let Ok(listener) = tokio::net::TcpListener::bind(&metrics_addr).await {
            tracing::info!(addr = %metrics_addr, "node metrics server listening");
            let _ = axum::serve(listener, app).await;
        }
    });

    // 6b. Loopback-only Admin Debug HTTP server (127.0.0.1:9109): /debug/trace & /debug/warmup (fixes SEC-02)
    let st_dbg = state.clone();
    let debug_addr = cfg.debug_addr.clone();
    tokio::spawn(async move {
        let app = Router::new()
            .route(
                "/debug/trace/:vol_id",
                get(
                    |AxumState(s): AxumState<Arc<NodeState>>,
                     AxumPath(vol_id): AxumPath<String>,
                     Query(q): Query<TraceQuery>| async move {
                        if validate_vol_id(&vol_id).is_err() {
                            return (StatusCode::BAD_REQUEST, Json(Vec::<SlowTraceEntry>::new()));
                        }
                        if let Some(mv) = s.mounts.get(&vol_id) {
                            let entries = mv.fs.trace.snapshot(q.limit.unwrap_or(100));
                            (StatusCode::OK, Json(entries))
                        } else {
                            (StatusCode::NOT_FOUND, Json(Vec::new()))
                        }
                    },
                )
                .post(
                    |AxumState(s): AxumState<Arc<NodeState>>,
                     AxumPath(vol_id): AxumPath<String>,
                     Query(q): Query<TraceQuery>| async move {
                        if validate_vol_id(&vol_id).is_err() {
                            return (StatusCode::BAD_REQUEST, Json(Vec::<SlowTraceEntry>::new()));
                        }
                        if let Some(mv) = s.mounts.get(&vol_id) {
                            if let Some(en) = q.enable {
                                if en {
                                    mv.fs.trace.enable(q.slow_ms.unwrap_or(10));
                                } else {
                                    mv.fs.trace.disable();
                                }
                            }
                            let entries = mv.fs.trace.snapshot(q.limit.unwrap_or(100));
                            (StatusCode::OK, Json(entries))
                        } else {
                            (StatusCode::NOT_FOUND, Json(Vec::new()))
                        }
                    },
                ),
            )
            .route(
                "/debug/warmup/:vol_id",
                post(
                    |AxumState(s): AxumState<Arc<NodeState>>,
                     AxumPath(vol_id): AxumPath<String>,
                     Query(q): Query<WarmupQuery>| async move {
                        let sub = q.subpath.unwrap_or_default();
                        let to_flash = q.to_flash.unwrap_or(true);
                        match s.spawn_warmup_trigger(vol_id, sub, to_flash) {
                            Ok(()) => (StatusCode::ACCEPTED, "accepted\n"),
                            Err(_) => (StatusCode::BAD_REQUEST, "invalid volume_id or subpath\n"),
                        }
                    },
                ),
            )
            .with_state(st_dbg);

        if let Ok(listener) = tokio::net::TcpListener::bind(&debug_addr).await {
            tracing::info!(addr = %debug_addr, "node loopback debug server listening");
            let _ = axum::serve(listener, app).await;
        }
    });

    // 7. CSI Unix Domain Socket gRPC server
    let sock_path = cfg.endpoint.strip_prefix("unix://").unwrap_or(&cfg.endpoint);
    if let Some(parent) = Path::new(sock_path).parent() {
        std::fs::create_dir_all(parent)?;
    }
    let _ = std::fs::remove_file(sock_path);
    let uds = tokio::net::UnixListener::bind(sock_path)?;
    let _ = set_path_mode(Path::new(sock_path), 0o600);
    let uds_stream = tokio_stream::wrappers::UnixListenerStream::new(uds);
    tracing::info!(
        endpoint = %cfg.endpoint,
        node = %cfg.node_name,
        "ArcIO CSI Node listening"
    );

    tonic::transport::Server::builder()
        .add_service(IdentityServer::new(ArcioIdentity))
        .add_service(NodeServer::new(ArcioNodeSvc { state }))
        .serve_with_incoming(uds_stream)
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_ensure_subpath_nofollow_blocks_symlink_escape() {
        let root = std::env::temp_dir().join(format!("arcio_subpath_test_{}", uuid::Uuid::new_v4()));
        let staging = root.join("staging");
        let outside = root.join("host_secret");
        std::fs::create_dir_all(&staging).unwrap();
        std::fs::create_dir_all(&outside).unwrap();

        // Attacker plants symlink at staging/models -> host_secret
        std::os::unix::fs::symlink(&outside, staging.join("models")).unwrap();

        let res = ensure_and_open_subpath_nofollow(&staging, Path::new("models"));
        assert!(res.is_err(), "symlink subPath must be rejected");

        let res2 = ensure_and_open_subpath_nofollow(&staging, Path::new("models/nested"));
        assert!(res2.is_err(), "intermediate symlink subPath must be rejected");

        // Legitimate non-symlink subPath succeeds and creates directory
        let ok = ensure_and_open_subpath_nofollow(&staging, Path::new("legit/sub"));
        assert!(ok.is_ok());
        assert!(staging.join("legit/sub").is_dir());

        let _ = std::fs::remove_dir_all(&root);
    }
}
