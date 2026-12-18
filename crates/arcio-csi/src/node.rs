use crate::arcio_proto::arcio_internal_client::ArcioInternalClient;
use crate::arcio_proto::{AllocateQuotaSliceRequest, ClaimTieringOwnershipRequest};
use crate::controller::ArcioIdentity;
use crate::csi_proto::identity_server::IdentityServer;
use crate::csi_proto::node_server::{Node, NodeServer};
use crate::csi_proto::*;
use crate::metrics::render_node_metrics;
use crate::tiering::{run_volume_tiering_pass, run_volume_warmup};
use anyhow::Result;
use arcio_common::{
    parse_k8s_quantity, ClusterSummary, NodeSlotWriter, PoolPaths, PvcStatDelta, VolumeMeta,
    VolumePolicy,
};
use arcio_fuse::{
    sys, ArcFs, FuseMountConfig, FuseSession, HandoffPayload, QuotaLeaseCallback,
    SlowTraceEntry,
};
use arcio_s3::{ColdCache, S3Client};
use axum::extract::{Path as AxumPath, Query, State as AxumState};
use axum::routing::{get, post};
use axum::{Json, Router};
use dashmap::DashMap;
use k8s_openapi::api::core::v1::PersistentVolumeClaim;
use kube::Api;
use parking_lot::Mutex;
use serde::Deserialize;
use std::collections::{HashMap, HashSet};
use std::os::unix::io::{AsRawFd, RawFd};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use tonic::{Request, Response, Status};

#[derive(Clone)]
pub struct NodeConfig {
    pub endpoint: String,
    pub node_name: String,
    pub metrics_addr: String,
    pub controller_internal_addr: String,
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
        Ok(Arc::new(Self {
            cfg,
            paths,
            cache,
            mounts: DashMap::new(),
            owned_tier_vols: Mutex::new(HashSet::new()),
            k8s,
            rt: tokio::runtime::Handle::current(),
        }))
    }

    fn make_quota_lease_cb(&self) -> Option<QuotaLeaseCallback> {
        let ctrl_addr = self.cfg.controller_internal_addr.clone();
        if ctrl_addr.is_empty() {
            return None;
        }
        let node_id = self.cfg.node_name.clone();
        Some(Arc::new(move |vol_id, req_bytes, req_inodes| {
            let addr = ctrl_addr.clone();
            let nid = node_id.clone();
            Box::pin(async move {
                let endpoint = if addr.starts_with("http://") || addr.starts_with("https://") {
                    addr
                } else {
                    format!("http://{}", addr)
                };
                match ArcioInternalClient::connect(endpoint).await {
                    Ok(mut cli) => match cli
                        .allocate_quota_slice(AllocateQuotaSliceRequest {
                            volume_id: vol_id,
                            node_id: nid,
                            requested_bytes: req_bytes,
                            requested_inodes: req_inodes,
                        })
                        .await
                    {
                        Ok(resp) => {
                            let r = resp.into_inner();
                            (r.granted_bytes, r.granted_inodes)
                        }
                        Err(_) => (req_bytes, req_inodes),
                    },
                    Err(_) => (req_bytes, req_inodes),
                }
            })
        }))
    }

    async fn fetch_pvc_annotations(&self, ns: &str, pvc_name: &str) -> (i64, HashMap<String, String>) {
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

    fn spawn_warmup_trigger(self: &Arc<Self>, vol_id: String, subpath: String, to_flash: bool) {
        if let Some(mv) = self.mounts.get(&vol_id) {
            let fs = mv.fs.clone();
            self.rt.spawn(async move {
                match run_volume_warmup(fs, &subpath, to_flash).await {
                    Ok((files, bytes)) => {
                        tracing::info!(vol_id, subpath, files, bytes, "volume warmup completed");
                    }
                    Err(e) => {
                        tracing::warn!(vol_id, subpath, error = %e, "volume warmup failed");
                    }
                }
            });
        }
    }

    /// Attempt to receive existing /dev/fuse sessions via SCM_RIGHTS from an older `arcio-node` Pod
    /// during K8s DaemonSet `maxSurge: 1` rolling upgrade.
    pub async fn try_receive_handoff(self: &Arc<Self>) -> bool {
        let sock_path = &self.cfg.handoff_sock;
        if !sock_path.exists() {
            return false;
        }
        let Ok(stream) = std::os::unix::net::UnixStream::connect(sock_path) else {
            return false;
        };
        use std::io::Write;
        let mut stream = stream;
        if stream.write_all(b"HANDOFF_REQ").is_err() {
            return false;
        }
        let Ok((raw, fds)) = sys::recv_fds(stream.as_raw_fd(), 128) else {
            return false;
        };
        let Ok(payload) = serde_json::from_slice::<HandoffPayload>(&raw) else {
            return false;
        };
        if payload.mounts.len() != fds.len() {
            tracing::warn!(
                mounts = payload.mounts.len(),
                fds = fds.len(),
                "SCM_RIGHTS handoff fd count mismatch"
            );
            return false;
        }

        let state_c = self.clone();
        for (m, fd) in payload.mounts.into_iter().zip(fds.into_iter()) {
            let st_w = state_c.clone();
            let warmup_cb = Arc::new(move |vid: String, sub: String| {
                st_w.spawn_warmup_trigger(vid, sub, true);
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
                    let sess = FuseSession::resume_from_handoff(
                        fs.clone(),
                        m.mountpoint.clone(),
                        fd,
                        self.cfg.worker_threads,
                    );
                    self.mounts.insert(
                        m.vol_id.clone(),
                        Arc::new(MountedVolume {
                            session: Mutex::new(sess),
                            fs,
                            staging_path: m.mountpoint,
                            sc_params: HashMap::new(),
                        }),
                    );
                    tracing::info!(vol_id = %m.vol_id, "seamlessly resumed FUSE session via SCM_RIGHTS handoff");
                }
                Err(e) => {
                    tracing::error!(vol_id = %m.vol_id, error = %e, "failed to rebuild ArcFs during handoff");
                    unsafe { libc::close(fd) };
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
                    tracing::warn!(path = %gm.display(), "detected stale ENOTCONN FUSE mount; unmounting lazily for recovery");
                    let _ = sys::umount_lazy(&gm);
                }
            }
        }
    }
}

pub struct ArcioNodeSvc {
    state: Arc<NodeState>,
}

#[tonic::async_trait]
impl Node for ArcioNodeSvc {
    async fn node_stage_volume(
        &self,
        request: Request<NodeStageVolumeRequest>,
    ) -> Result<Response<NodeStageVolumeResponse>, Status> {
        let req = request.into_inner();
        let vol_id = req.volume_id;
        let staging = PathBuf::from(&req.staging_target_path);

        if self.state.mounts.contains_key(&vol_id) {
            return Ok(Response::new(NodeStageVolumeResponse {}));
        }

        // Recover any leftover stale ENOTCONN mountpoint at staging_target_path
        if arcio_fuse::session::is_stale_mountpoint(&staging) {
            let _ = sys::umount_lazy(&staging);
        }

        // Ensure underlying directory exists (also supports Static PV binding existing GPFS dirs)
        let data_dir = self.state.paths.volume_data_dir(&vol_id);
        let trash_dir = self.state.paths.volume_trash_dir(&vol_id);
        std::fs::create_dir_all(&data_dir)
            .map_err(|e| Status::internal(format!("mkdir data_dir failed: {}", e)))?;
        std::fs::create_dir_all(&trash_dir)
            .map_err(|e| Status::internal(format!("mkdir trash_dir failed: {}", e)))?;

        let meta_path = self.state.paths.volume_meta_path(&vol_id);
        let vol_meta = match VolumeMeta::load(&meta_path) {
            Ok(m) => m,
            Err(_) => {
                let ns = req
                    .volume_context
                    .get("namespace")
                    .cloned()
                    .unwrap_or_else(|| "default".to_string());
                let pvc = req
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
                let m = VolumeMeta::new(vol_id.clone(), ns, pvc, vol_id.clone(), 7, s3_prefix);
                let _ = m.save_atomic(&meta_path);
                m
            }
        };

        let is_rwo = req
            .volume_capability
            .as_ref()
            .and_then(|c| c.access_mode.as_ref())
            .map(|a| {
                a.mode == volume_capability::access_mode::Mode::SingleNodeWriter as i32
                    || a.mode == volume_capability::access_mode::Mode::SingleNodeSingleWriter as i32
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
            st_w.spawn_warmup_trigger(vid, sub, true);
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

        // Seed initial usage from cluster_summary.bin if already known
        if let Ok(sum) = ClusterSummary::read(&self.state.paths.cluster_summary_path()) {
            let key = hex::encode(vol_meta.vol_uuid);
            if let Some(ent) = sum.volumes.get(&key) {
                fs.quota.seed_initial(
                    ent.logical_used,
                    ent.flash_used,
                    ent.s3_used,
                    ent.trash_used,
                    ent.inodes_used,
                );
            }
        }

        let mcfg = FuseMountConfig {
            mountpoint: staging.clone(),
            worker_threads: self.state.cfg.worker_threads,
            readahead_kb: 8192,
        };
        let session = FuseSession::mount(fs.clone(), mcfg)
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

        // Trigger declarative warmup paths if annotated on PVC
        for wp in warmup_paths {
            self.state.spawn_warmup_trigger(vol_id.clone(), wp, true);
        }

        tracing::info!(vol_id = %vol_id, staging = %staging.display(), "CSI NodeStageVolume mounted FUSE session");
        Ok(Response::new(NodeStageVolumeResponse {}))
    }

    async fn node_unstage_volume(
        &self,
        request: Request<NodeUnstageVolumeRequest>,
    ) -> Result<Response<NodeUnstageVolumeResponse>, Status> {
        let req = request.into_inner();
        let vol_id = req.volume_id;
        let staging = PathBuf::from(&req.staging_target_path);

        if let Some((_, mv)) = self.state.mounts.remove(&vol_id) {
            if let Ok(owned) = Arc::try_unwrap(mv) {
                let sess = owned.session.into_inner();
                let _ = sess.unmount();
            } else {
                let _ = sys::umount_lazy(&staging);
            }
        } else {
            let _ = sys::umount_lazy(&staging);
        }
        tracing::info!(vol_id = %vol_id, "CSI NodeUnstageVolume unmounted");
        Ok(Response::new(NodeUnstageVolumeResponse {}))
    }

    async fn node_publish_volume(
        &self,
        request: Request<NodePublishVolumeRequest>,
    ) -> Result<Response<NodePublishVolumeResponse>, Status> {
        let req = request.into_inner();
        let staging = PathBuf::from(&req.staging_target_path);
        let target = PathBuf::from(&req.target_path);

        // Support Static PV `subPath` sharing (e.g. shared base LLM model pool across namespaces)
        let src = if let Some(sub) = req.volume_context.get("subPath") {
            let clean = sub.trim_start_matches('/');
            if clean.contains("..") {
                return Err(Status::invalid_argument("subPath must not contain '..'"));
            }
            let p = staging.join(clean);
            let _ = std::fs::create_dir_all(&p);
            p
        } else {
            staging
        };

        sys::bind_mount(&src, &target, req.readonly)
            .map_err(|e| Status::internal(format!("bind_mount failed: {}", e)))?;
        tracing::info!(vol_id = %req.volume_id, target = %target.display(), readonly = req.readonly, "CSI NodePublishVolume bound");
        Ok(Response::new(NodePublishVolumeResponse {}))
    }

    async fn node_unpublish_volume(
        &self,
        request: Request<NodeUnpublishVolumeRequest>,
    ) -> Result<Response<NodeUnpublishVolumeResponse>, Status> {
        let req = request.into_inner();
        let target = PathBuf::from(&req.target_path);
        let _ = sys::umount_lazy(&target);
        let _ = std::fs::remove_dir(&target);
        Ok(Response::new(NodeUnpublishVolumeResponse {}))
    }

    async fn node_get_volume_stats(
        &self,
        request: Request<NodeGetVolumeStatsRequest>,
    ) -> Result<Response<NodeGetVolumeStatsResponse>, Status> {
        let req = request.into_inner();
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
        let new_cap = req
            .capacity_range
            .map(|c| c.required_bytes)
            .unwrap_or(0);
        if let Some(mv) = self.state.mounts.get(&req.volume_id) {
            let mut p = mv.fs.policy.read().clone();
            if new_cap > 0 {
                p.logical_quota = new_cap;
                p.flash_quota = ((new_cap as f64) * p.flash_ratio).round() as i64;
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

    // 1. Try seamless SCM_RIGHTS handoff from old DaemonSet Pod (maxSurge: 1), else recover stale mounts
    if !state.try_receive_handoff().await {
        state.recover_stale_mounts();
    }

    // 2. Listen on `/run/arcio/handoff.sock` for future zero-downtime rolling upgrades
    let st_ho = state.clone();
    let ho_sock = cfg.handoff_sock.clone();
    std::thread::spawn(move || {
        if let Some(p) = ho_sock.parent() {
            let _ = std::fs::create_dir_all(p);
        }
        let _ = std::fs::remove_file(&ho_sock);
        if let Ok(listener) = std::os::unix::net::UnixListener::bind(&ho_sock) {
            for stream in listener.incoming().flatten() {
                use std::io::Read;
                let mut stream = stream;
                let mut req = [0u8; 32];
                if let Ok(n) = stream.read(&mut req) {
                    if &req[..n] == b"HANDOFF_REQ" {
                        let mut fds: Vec<RawFd> = Vec::new();
                        let mut states = Vec::new();
                        for ent in st_ho.mounts.iter() {
                            let mut sess = ent.value().session.lock();
                            let (fd, ms) = sess.drain_for_handoff();
                            fds.push(fd);
                            states.push(ms);
                        }
                        let payload = HandoffPayload { mounts: states };
                        if let Ok(raw) = serde_json::to_vec(&payload) {
                            let _ = sys::send_fds(stream.as_raw_fd(), &raw, &fds);
                            let mut ack = [0u8; 16];
                            let _ = stream.read(&mut ack);
                            st_ho.mounts.clear();
                            tracing::info!(
                                handed_off = fds.len(),
                                "completed SCM_RIGHTS handoff to successor arcio-node; awaiting K8s SIGTERM"
                            );
                            break;
                        }
                    }
                }
            }
        }
    });

    // 3. 200ms writable FUSE Passthrough fstat quota sampler
    let st_pt = state.clone();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(200));
        loop {
            tick.tick().await;
            for ent in st_pt.mounts.iter() {
                ent.value().fs.sample_writable_passthrough_fds();
            }
        }
    });

    // 4. 2-second Star O_DIRECT Slot Writer + Cluster Summary Reader + K8s PVC Annotation Hot-Reload
    let st_sync = state.clone();
    tokio::spawn(async move {
        let slot_path = st_sync.paths.node_slot_path(&st_sync.cfg.node_name);
        let mut writer = NodeSlotWriter::new(&slot_path);
        let mut sent_snaps: std::collections::VecDeque<(u64, HashMap<String, (i64, i64, i64, i64, i64)>)> =
            std::collections::VecDeque::with_capacity(16);
        let mut tick = tokio::time::interval(Duration::from_secs(2));
        let mut cycle = 0u64;
        loop {
            tick.tick().await;
            cycle += 1;

            let mut deltas = Vec::new();
            let mut local_snaps: HashMap<String, (i64, i64, i64, i64, i64)> = HashMap::new();
            for ent in st_sync.mounts.iter() {
                let fs = &ent.value().fs;
                let l = fs.quota.local_logical_delta.load(Ordering::Relaxed);
                let f = fs.quota.local_flash_delta.load(Ordering::Relaxed);
                let s = fs.quota.local_s3_delta.load(Ordering::Relaxed);
                let t = fs.quota.local_trash_delta.load(Ordering::Relaxed);
                let i = fs.quota.local_inode_delta.load(Ordering::Relaxed);
                local_snaps.insert(hex::encode(fs.vol_meta.vol_uuid), (l, f, s, t, i));
                deltas.push(PvcStatDelta {
                    vol_uuid: fs.vol_meta.vol_uuid,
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
                });
            }
            if let Ok(seq) = writer.write_frame(&deltas) {
                if sent_snaps.len() >= 16 {
                    sent_snaps.pop_front();
                }
                sent_snaps.push_back((seq, local_snaps));
            }

            // Single-file read of cluster_summary.bin (O(N) scalable across 1000+ nodes).
            // Match exact `acked_seq` aggregated by Controller so un-aggregated in-flight local writes
            // are NEVER subtracted out of `logical_used()`!
            if let Ok(sum) = ClusterSummary::read(&st_sync.paths.cluster_summary_path()) {
                let acked_seq = sum
                    .node_seqs
                    .get(&st_sync.cfg.node_name)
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
                if acked_seq == 0 || acked_map.is_some() {
                    for ent in st_sync.mounts.iter() {
                        let fs = &ent.value().fs;
                        let key = hex::encode(fs.vol_meta.vol_uuid);
                        if let Some(se) = sum.volumes.get(&key) {
                            let (ll, lf, ls, lt, li) = acked_map
                                .and_then(|m| m.get(&key).copied())
                                .unwrap_or((0, 0, 0, 0, 0));
                            fs.quota.sync_from_summary(
                                se.logical_used,
                                se.flash_used,
                                se.s3_used,
                                se.trash_used,
                                se.inodes_used,
                                ll,
                                lf,
                                ls,
                                lt,
                                li,
                            );
                        }
                    }
                }
            }

            // Refresh K8s PVC dynamic annotations (QoS / Quota) every 2s for mounted PVCs only
            if cycle % 2 == 0 && st_sync.k8s.is_some() {
                let mounted_list: Vec<(String, String, String, HashMap<String, String>, bool, i64)> =
                    st_sync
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

    // 5. 15-second Idle RAM MADV_DONTNEED Reclaimer + Single Tiering Owner Heartbeat & Tiering Pass
    let st_tier = state.clone();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(15));
        loop {
            tick.tick().await;
            let _ = st_tier.cache.reclaim_idle();

            let mounted_vols: Vec<String> = st_tier
                .mounts
                .iter()
                .map(|e| e.key().clone())
                .collect();
            if mounted_vols.is_empty() {
                continue;
            }

            // Claim Single Tiering Owner via Controller gRPC (fallback: own RWO vols locally)
            let owned: HashSet<String> = if !st_tier.cfg.controller_internal_addr.is_empty() {
                let addr = &st_tier.cfg.controller_internal_addr;
                let ep = if addr.starts_with("http://") || addr.starts_with("https://") {
                    addr.clone()
                } else {
                    format!("http://{}", addr)
                };
                match ArcioInternalClient::connect(ep).await {
                    Ok(mut cli) => match cli
                        .claim_tiering_ownership(ClaimTieringOwnershipRequest {
                            node_id: st_tier.cfg.node_name.clone(),
                            mounted_volume_ids: mounted_vols.clone(),
                        })
                        .await
                    {
                        Ok(r) => r.into_inner().owned_volume_ids.into_iter().collect(),
                        Err(_) => mounted_vols.into_iter().collect(),
                    },
                    Err(_) => mounted_vols.into_iter().collect(),
                }
            } else {
                mounted_vols.into_iter().collect()
            };
            *st_tier.owned_tier_vols.lock() = owned.clone();

            for vid in owned {
                if let Some(mv) = st_tier.mounts.get(&vid) {
                    let fs = mv.fs.clone();
                    if let Err(e) = run_volume_tiering_pass(&fs).await {
                        tracing::warn!(vol_id = %vid, error = %e, "tiering pass error");
                    }
                }
            }
        }
    });

    // 6. Node HTTP Metrics, Healthz & On-Demand Trace / Warmup Endpoints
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
            .route(
                "/debug/trace/:vol_id",
                get(
                    |AxumState(s): AxumState<Arc<NodeState>>,
                     AxumPath(vol_id): AxumPath<String>,
                     Query(q): Query<TraceQuery>| async move {
                        if let Some(mv) = s.mounts.get(&vol_id) {
                            if let Some(en) = q.enable {
                                if en {
                                    mv.fs.trace.enable(q.slow_ms.unwrap_or(10));
                                } else {
                                    mv.fs.trace.disable();
                                }
                            }
                            let entries: Vec<SlowTraceEntry> =
                                mv.fs.trace.snapshot(q.limit.unwrap_or(100));
                            Json(entries)
                        } else {
                            Json(Vec::<SlowTraceEntry>::new())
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
                        s.spawn_warmup_trigger(vol_id, sub, to_flash);
                        "accepted\n"
                    },
                ),
            )
            .with_state(st_http);

        if let Ok(listener) = tokio::net::TcpListener::bind(&metrics_addr).await {
            tracing::info!(addr = %metrics_addr, "node metrics & debug server listening");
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
    let uds_stream = tokio_stream::wrappers::UnixListenerStream::new(uds);
    tracing::info!(endpoint = %cfg.endpoint, node = %cfg.node_name, "ArcIO CSI Node listening");

    tonic::transport::Server::builder()
        .add_service(IdentityServer::new(ArcioIdentity))
        .add_service(NodeServer::new(ArcioNodeSvc { state }))
        .serve_with_incoming(uds_stream)
        .await?;
    Ok(())
}
