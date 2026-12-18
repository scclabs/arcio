use crate::arcio_proto::arcio_internal_server::{ArcioInternal, ArcioInternalServer};
use crate::arcio_proto::{
    AllocateQuotaSliceRequest, AllocateQuotaSliceResponse, ClaimTieringOwnershipRequest,
    ClaimTieringOwnershipResponse, TriggerWarmupRequest, TriggerWarmupResponse,
};
use crate::csi_proto::controller_server::{Controller, ControllerServer};
use crate::csi_proto::identity_server::{Identity, IdentityServer};
use crate::csi_proto::*;
use crate::metrics::render_controller_metrics;
use crate::tiering::{run_controller_blob_gc, run_controller_vol_trash_reaper};
use crate::{DRIVER_NAME, DRIVER_VERSION};
use anyhow::Result;
use arcio_common::slot::read_node_slot_frame;
use arcio_common::{
    parse_duration_secs, parse_k8s_quantity, render_path_pattern, ClusterSummary, PoolPaths,
    PvcSummaryEntry, VolumeMeta, VolumePolicy,
};
use arcio_s3::S3Client;
use axum::routing::get;
use axum::Router;
use dashmap::DashMap;
use k8s_openapi::api::coordination::v1::Lease;
use k8s_openapi::api::core::v1::{PersistentVolume, PersistentVolumeClaim};
use kube::api::{Api, ListParams, Patch, PatchParams};
use parking_lot::RwLock;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tonic::{Request, Response, Status};

#[derive(Clone)]
pub struct ControllerConfig {
    pub endpoint: String,
    pub internal_addr: String,
    pub metrics_addr: String,
    pub flash_root: PathBuf,
    pub namespace: String,
    pub pod_name: String,
    pub s3: Option<Arc<S3Client>>,
}

pub struct TierOwnerEntry {
    node_id: String,
    last_seen_ms: u64,
}

pub struct ControllerState {
    pub paths: PoolPaths,
    pub s3: Option<Arc<S3Client>>,
    pub is_leader: AtomicBool,
    pub summary: RwLock<ClusterSummary>,
    /// Map vol_id -> (namespace, pvc_name, logical_limit, flash_limit, inode_limit)
    pub volume_limits: RwLock<HashMap<String, (String, String, i64, i64, i64)>>,
    /// In-memory quota slice grants for RWX >= 95% tightening zone: vol_id -> (leased_bytes, leased_inodes)
    pub leased_slices: DashMap<String, (i64, i64)>,
    /// Single Tiering Owner map: vol_id -> TierOwnerEntry
    pub tier_owners: DashMap<String, TierOwnerEntry>,
}

impl ControllerState {
    pub fn new(paths: PoolPaths, s3: Option<Arc<S3Client>>) -> Arc<Self> {
        let _ = paths.ensure_base_dirs();
        let initial_summary = ClusterSummary::read(&paths.cluster_summary_path()).unwrap_or_default();
        Arc::new(Self {
            paths,
            s3,
            is_leader: AtomicBool::new(false),
            summary: RwLock::new(initial_summary),
            volume_limits: RwLock::new(HashMap::new()),
            leased_slices: DashMap::new(),
            tier_owners: DashMap::new(),
        })
    }

    /// Aggregate all `stats/node_*.slot` + `baseline.slot` into `cluster_summary.bin`
    pub fn aggregate_slots(&self) -> Result<()> {
        let stats_dir = self.paths.stats_dir();
        let mut vol_map: HashMap<String, PvcSummaryEntry> = HashMap::new();
        let mut uuid_to_vol_id: HashMap<String, String> = HashMap::new();

        // Discover active volumes & their 16B vol_uuid from `.meta.json`
        if let Ok(rd) = std::fs::read_dir(self.paths.volumes_dir()) {
            for ent in rd.flatten() {
                if !ent.path().is_dir() {
                    continue;
                }
                let meta_p = ent.path().join(".meta.json");
                if let Ok(m) = VolumeMeta::load(&meta_p) {
                    let key = hex::encode(m.vol_uuid);
                    uuid_to_vol_id.insert(key.clone(), m.vol_id.clone());
                    vol_map.entry(key).or_insert_with(|| PvcSummaryEntry {
                        vol_uuid: m.vol_uuid,
                        vol_id: m.vol_id,
                        ..Default::default()
                    });
                }
            }
        }

        // Load baseline.slot if created by `arcctl quota reconcile`
        let base_path = self.paths.baseline_slot_path();
        if base_path.exists() {
            if let Ok(base_sum) = ClusterSummary::read(&base_path) {
                for (k, v) in base_sum.volumes {
                    let e = vol_map.entry(k).or_insert_with(|| PvcSummaryEntry {
                        vol_uuid: v.vol_uuid,
                        vol_id: v.vol_id.clone(),
                        ..Default::default()
                    });
                    e.logical_used += v.logical_used;
                    e.flash_used += v.flash_used;
                    e.s3_used += v.s3_used;
                    e.trash_used += v.trash_used;
                    e.inodes_used += v.inodes_used;
                }
            }
        }

        let now_ms = now_millis();
        let mut active_nodes = Vec::new();
        let mut node_seqs = HashMap::new();
        if let Ok(rd) = std::fs::read_dir(&stats_dir) {
            for ent in rd.flatten() {
                let fname = ent.file_name().to_string_lossy().to_string();
                if !fname.starts_with("node_") || !fname.ends_with(".slot") {
                    continue;
                }
                if let Ok((hdr, deltas)) = read_node_slot_frame(&ent.path()) {
                    let node = fname
                        .trim_start_matches("node_")
                        .trim_end_matches(".slot")
                        .to_string();
                    node_seqs.insert(node.clone(), hdr.seq_no);
                    if now_ms.saturating_sub(hdr.timestamp_ms) < 30_000 {
                        active_nodes.push(node);
                    }
                    for d in deltas {
                        let key = hex::encode(d.vol_uuid);
                        let vol_id = uuid_to_vol_id
                            .get(&key)
                            .cloned()
                            .unwrap_or_else(|| key.clone());
                        let e = vol_map.entry(key).or_insert_with(|| PvcSummaryEntry {
                            vol_uuid: d.vol_uuid,
                            vol_id,
                            ..Default::default()
                        });
                        e.logical_used += d.logical_delta;
                        e.flash_used += d.flash_delta;
                        e.s3_used += d.s3_delta;
                        e.trash_used += d.trash_delta;
                        e.inodes_used += d.inode_delta;
                        e.meta_ops += d.meta_ops;
                        e.read_flash_bytes += d.read_flash_bytes;
                        e.read_ram_bytes += d.read_ram_bytes;
                        e.read_nvme_bytes += d.read_nvme_bytes;
                        e.read_s3_bytes += d.read_s3_bytes;
                        e.write_bytes += d.write_bytes;
                        e.throttled_meta_us += d.throttled_meta_us;
                        e.throttled_data_us += d.throttled_data_us;
                    }
                }
            }
        }

        for e in vol_map.values_mut() {
            e.logical_used = e.logical_used.max(0);
            e.flash_used = e.flash_used.max(0);
            e.s3_used = e.s3_used.max(0);
            e.trash_used = e.trash_used.max(0);
            e.inodes_used = e.inodes_used.max(0);
        }

        let summary = ClusterSummary {
            generated_at_ms: now_ms,
            active_nodes,
            node_seqs,
            volumes: vol_map,
        };
        summary.write_atomic(&self.paths.cluster_summary_path())?;
        *self.summary.write() = summary;
        // Reset short-lived leased slices every aggregation cycle since node deltas now reflect actual usage
        self.leased_slices.clear();
        Ok(())
    }
}

pub struct ArcioIdentity;

#[tonic::async_trait]
impl Identity for ArcioIdentity {
    async fn get_plugin_info(
        &self,
        _req: Request<GetPluginInfoRequest>,
    ) -> Result<Response<GetPluginInfoResponse>, Status> {
        Ok(Response::new(GetPluginInfoResponse {
            name: DRIVER_NAME.to_string(),
            vendor_version: DRIVER_VERSION.to_string(),
            manifest: HashMap::new(),
        }))
    }

    async fn get_plugin_capabilities(
        &self,
        _req: Request<GetPluginCapabilitiesRequest>,
    ) -> Result<Response<GetPluginCapabilitiesResponse>, Status> {
        Ok(Response::new(GetPluginCapabilitiesResponse {
            capabilities: vec![
                PluginCapability {
                    r#type: Some(plugin_capability::Type::Service(
                        plugin_capability::Service {
                            r#type: plugin_capability::service::Type::ControllerService as i32,
                        },
                    )),
                },
                PluginCapability {
                    r#type: Some(plugin_capability::Type::VolumeExpansion(
                        plugin_capability::VolumeExpansion {
                            r#type: plugin_capability::volume_expansion::Type::Online as i32,
                        },
                    )),
                },
            ],
        }))
    }

    async fn probe(&self, _req: Request<ProbeRequest>) -> Result<Response<ProbeResponse>, Status> {
        Ok(Response::new(ProbeResponse { ready: Some(true) }))
    }
}

pub struct ArcioControllerSvc {
    state: Arc<ControllerState>,
}

#[tonic::async_trait]
impl Controller for ArcioControllerSvc {
    async fn create_volume(
        &self,
        request: Request<CreateVolumeRequest>,
    ) -> Result<Response<CreateVolumeResponse>, Status> {
        let req = request.into_inner();
        let cap = req
            .capacity_range
            .as_ref()
            .map(|c| c.required_bytes)
            .filter(|&b| b > 0)
            .unwrap_or(10 * 1024 * 1024 * 1024);

        let ns = req
            .parameters
            .get("csi.storage.k8s.io/pvc/namespace")
            .cloned()
            .unwrap_or_else(|| "default".to_string());
        let pvc = req
            .parameters
            .get("csi.storage.k8s.io/pvc/name")
            .cloned()
            .unwrap_or_else(|| req.name.clone());
        let pv = req
            .parameters
            .get("csi.storage.k8s.io/pv/name")
            .cloned()
            .unwrap_or_else(|| req.name.clone());
        let pattern = req
            .parameters
            .get("pathPattern")
            .map(|s| s.as_str())
            .unwrap_or("${.PVC.namespace}-${.PVC.name}-${.PV.name}");

        let vol_id = render_path_pattern(pattern, &ns, &pvc, &pv);
        let vol_root = self.state.paths.volume_root(&vol_id);
        let data_dir = self.state.paths.volume_data_dir(&vol_id);
        let trash_dir = self.state.paths.volume_trash_dir(&vol_id);

        std::fs::create_dir_all(&data_dir)
            .map_err(|e| Status::internal(format!("mkdir data failed: {}", e)))?;
        std::fs::create_dir_all(&trash_dir)
            .map_err(|e| Status::internal(format!("mkdir trash failed: {}", e)))?;

        let vol_trash_days = req
            .parameters
            .get("volTrashDays")
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(7);
        let s3_prefix = self
            .state
            .s3
            .as_ref()
            .map(|s| s.prefix().to_string())
            .unwrap_or_default();

        let meta_path = self.state.paths.volume_meta_path(&vol_id);
        if !meta_path.exists() {
            let meta = VolumeMeta::new(vol_id.clone(), ns.clone(), pvc.clone(), pv, vol_trash_days, s3_prefix);
            meta.save_atomic(&meta_path)
                .map_err(|e| Status::internal(format!("save .meta.json failed: {}", e)))?;
        }

        let mut volume_context = req.parameters.clone();
        volume_context.insert("capacityBytes".to_string(), cap.to_string());
        volume_context.insert("namespace".to_string(), ns);
        volume_context.insert("pvcName".to_string(), pvc);

        tracing::info!(vol_id = %vol_id, capacity_bytes = cap, root = %vol_root.display(), "CSI CreateVolume succeeded");

        Ok(Response::new(CreateVolumeResponse {
            volume: Some(Volume {
                capacity_bytes: cap,
                volume_id: vol_id,
                volume_context,
                content_source: None,
                accessible_topology: Vec::new(),
            }),
        }))
    }

    async fn delete_volume(
        &self,
        request: Request<DeleteVolumeRequest>,
    ) -> Result<Response<DeleteVolumeResponse>, Status> {
        let vol_id = request.into_inner().volume_id;
        let vol_root = self.state.paths.volume_root(&vol_id);
        if !vol_root.exists() {
            return Ok(Response::new(DeleteVolumeResponse {}));
        }

        let meta = VolumeMeta::load(&self.state.paths.volume_meta_path(&vol_id)).ok();
        let retain_days = meta.as_ref().map(|m| m.vol_trash_days).unwrap_or(7);

        if retain_days > 0 {
            // O(1) soft-delete entire PVC into `.vol_trash/<vol_id>_<ts>`
            let _ = std::fs::create_dir_all(self.state.paths.vol_trash_dir());
            let dst = self
                .state
                .paths
                .vol_trash_dir()
                .join(format!("{}_{}", vol_id, now_secs()));
            std::fs::rename(&vol_root, &dst)
                .map_err(|e| Status::internal(format!("rename to .vol_trash failed: {}", e)))?;
            tracing::info!(vol_id = %vol_id, dst = %dst.display(), retain_days, "CSI DeleteVolume moved PVC to .vol_trash");
        } else {
            if let Some(ref s3) = self.state.s3 {
                let _ = s3.delete_volume_prefix(&vol_id).await;
            }
            let _ = std::fs::remove_dir_all(self.state.paths.volume_blobs_dir(&vol_id));
            let _ = std::fs::remove_dir_all(&vol_root);
            tracing::info!(vol_id = %vol_id, "CSI DeleteVolume permanently removed PVC");
        }
        Ok(Response::new(DeleteVolumeResponse {}))
    }

    async fn controller_publish_volume(
        &self,
        _req: Request<ControllerPublishVolumeRequest>,
    ) -> Result<Response<ControllerPublishVolumeResponse>, Status> {
        Ok(Response::new(ControllerPublishVolumeResponse {
            publish_context: HashMap::new(),
        }))
    }

    async fn controller_unpublish_volume(
        &self,
        _req: Request<ControllerUnpublishVolumeRequest>,
    ) -> Result<Response<ControllerUnpublishVolumeResponse>, Status> {
        Ok(Response::new(ControllerUnpublishVolumeResponse {}))
    }

    async fn validate_volume_capabilities(
        &self,
        request: Request<ValidateVolumeCapabilitiesRequest>,
    ) -> Result<Response<ValidateVolumeCapabilitiesResponse>, Status> {
        let req = request.into_inner();
        Ok(Response::new(ValidateVolumeCapabilitiesResponse {
            confirmed: Some(validate_volume_capabilities_response::Confirmed {
                volume_context: req.volume_context,
                volume_capabilities: req.volume_capabilities,
                parameters: req.parameters,
            }),
            message: String::new(),
        }))
    }

    async fn list_volumes(
        &self,
        _req: Request<ListVolumesRequest>,
    ) -> Result<Response<ListVolumesResponse>, Status> {
        Ok(Response::new(ListVolumesResponse {
            entries: Vec::new(),
            next_token: String::new(),
        }))
    }

    async fn get_capacity(
        &self,
        _req: Request<GetCapacityRequest>,
    ) -> Result<Response<GetCapacityResponse>, Status> {
        Ok(Response::new(GetCapacityResponse {
            available_capacity: 100i64 << 40,
        }))
    }

    async fn controller_get_capabilities(
        &self,
        _req: Request<ControllerGetCapabilitiesRequest>,
    ) -> Result<Response<ControllerGetCapabilitiesResponse>, Status> {
        use controller_service_capability::rpc::Type;
        let caps = vec![Type::CreateDeleteVolume, Type::ExpandVolume]
            .into_iter()
            .map(|t| ControllerServiceCapability {
                r#type: Some(controller_service_capability::Type::Rpc(
                    controller_service_capability::Rpc { r#type: t as i32 },
                )),
            })
            .collect();
        Ok(Response::new(ControllerGetCapabilitiesResponse {
            capabilities: caps,
        }))
    }

    async fn controller_expand_volume(
        &self,
        request: Request<ControllerExpandVolumeRequest>,
    ) -> Result<Response<ControllerExpandVolumeResponse>, Status> {
        let req = request.into_inner();
        let cap = req
            .capacity_range
            .map(|c| c.required_bytes)
            .unwrap_or(0);
        tracing::info!(vol_id = %req.volume_id, new_capacity = cap, "CSI ControllerExpandVolume");
        Ok(Response::new(ControllerExpandVolumeResponse {
            capacity_bytes: cap,
            // FUSE virtual filesystem applies expanded quota dynamically across all nodes within 2s;
            // no per-node block-FS resize is needed.
            node_expansion_required: false,
        }))
    }
}

pub struct ArcioInternalSvc {
    state: Arc<ControllerState>,
}

#[tonic::async_trait]
impl ArcioInternal for ArcioInternalSvc {
    async fn allocate_quota_slice(
        &self,
        request: Request<AllocateQuotaSliceRequest>,
    ) -> Result<Response<AllocateQuotaSliceResponse>, Status> {
        let req = request.into_inner();
        let (limit_bytes, limit_inodes) = {
            let g = self.state.volume_limits.read();
            g.get(&req.volume_id)
                .map(|(_, _, lb, _, li)| (*lb, *li))
                .unwrap_or((i64::MAX, i64::MAX))
        };
        let (cur_bytes, cur_inodes) = {
            let sum = self.state.summary.read();
            sum.volumes
                .values()
                .find(|v| v.vol_id == req.volume_id)
                .map(|v| (v.logical_used, v.inodes_used))
                .unwrap_or((0, 0))
        };

        let mut entry = self.state.leased_slices.entry(req.volume_id).or_insert((0, 0));
        let eff_bytes = cur_bytes + entry.0;
        let eff_inodes = cur_inodes + entry.1;
        let avail_bytes = (limit_bytes - eff_bytes).max(0);
        let avail_inodes = (limit_inodes - eff_inodes).max(0);

        let granted_bytes = req.requested_bytes.min(avail_bytes);
        let granted_inodes = req.requested_inodes.min(avail_inodes);
        entry.0 += granted_bytes;
        entry.1 += granted_inodes;

        let exhausted = (req.requested_bytes > 0 && granted_bytes == 0)
            || (req.requested_inodes > 0 && granted_inodes == 0);
        Ok(Response::new(AllocateQuotaSliceResponse {
            granted_bytes,
            granted_inodes,
            global_logical_used: eff_bytes + granted_bytes,
            global_inodes_used: eff_inodes + granted_inodes,
            quota_exhausted: exhausted,
        }))
    }

    async fn claim_tiering_ownership(
        &self,
        request: Request<ClaimTieringOwnershipRequest>,
    ) -> Result<Response<ClaimTieringOwnershipResponse>, Status> {
        let req = request.into_inner();
        let now = now_millis();
        let lease_ttl_ms = 45_000u64;
        let mut owned = Vec::new();

        for vol_id in req.mounted_volume_ids {
            let mut take = false;
            if let Some(mut cur) = self.state.tier_owners.get_mut(&vol_id) {
                if cur.node_id == req.node_id || now.saturating_sub(cur.last_seen_ms) > lease_ttl_ms
                {
                    cur.node_id = req.node_id.clone();
                    cur.last_seen_ms = now;
                    take = true;
                }
            } else {
                self.state.tier_owners.insert(
                    vol_id.clone(),
                    TierOwnerEntry {
                        node_id: req.node_id.clone(),
                        last_seen_ms: now,
                    },
                );
                take = true;
            }
            if take {
                owned.push(vol_id);
            }
        }
        Ok(Response::new(ClaimTieringOwnershipResponse {
            owned_volume_ids: owned,
        }))
    }

    async fn trigger_warmup(
        &self,
        _request: Request<TriggerWarmupRequest>,
    ) -> Result<Response<TriggerWarmupResponse>, Status> {
        Ok(Response::new(TriggerWarmupResponse {
            accepted: true,
            message: "warmup queued".to_string(),
        }))
    }
}

pub async fn run_controller(cfg: ControllerConfig) -> Result<()> {
    let paths = PoolPaths::new(&cfg.flash_root);
    paths.ensure_base_dirs()?;
    let state = ControllerState::new(paths.clone(), cfg.s3.clone());

    // 1. K8s Lease leader election + PVC limit sync loop
    let st_k8s = state.clone();
    let ns = cfg.namespace.clone();
    let pod = cfg.pod_name.clone();
    tokio::spawn(async move {
        let client = match kube::Client::try_default().await {
            Ok(c) => Some(c),
            Err(e) => {
                tracing::warn!(error = %e, "running controller without K8s client; assuming standalone leader");
                st_k8s.is_leader.store(true, Ordering::Relaxed);
                None
            }
        };
        loop {
            if let Some(ref c) = client {
                let leader = try_acquire_k8s_lease(c, &ns, "arcio-controller-leader", &pod).await;
                st_k8s.is_leader.store(leader, Ordering::Relaxed);
                if leader {
                    sync_pvc_limits_from_k8s(c, &st_k8s).await;
                }
            }
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    });

    // 2. 2-second Star Slot Aggregator loop (leader only)
    let st_agg = state.clone();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(2));
        loop {
            tick.tick().await;
            if st_agg.is_leader.load(Ordering::Relaxed) {
                if let Err(e) = st_agg.aggregate_slots() {
                    tracing::debug!(error = %e, "slot aggregation warning");
                }
            }
        }
    });

    // 3. 60-second S3 Blob GC & `.vol_trash` Reaper loop (leader only)
    let st_gc = state.clone();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(60));
        loop {
            tick.tick().await;
            if !st_gc.is_leader.load(Ordering::Relaxed) {
                continue;
            }
            if let Some(ref s3) = st_gc.s3 {
                let _ = run_controller_blob_gc(&st_gc.paths, s3).await;
            }
            let _ = run_controller_vol_trash_reaper(&st_gc.paths, st_gc.s3.as_deref()).await;
        }
    });

    // 4. Prometheus & Healthz HTTP server
    let st_http = state.clone();
    let metrics_addr = cfg.metrics_addr.clone();
    tokio::spawn(async move {
        let app = Router::new()
            .route("/healthz", get(|| async { "ok\n" }))
            .route(
                "/metrics",
                get(move || {
                    let s = st_http.clone();
                    async move {
                        let sum = s.summary.read().clone();
                        let lim = s.volume_limits.read().clone();
                        render_controller_metrics(&sum, &lim)
                    }
                }),
            );
        if let Ok(listener) = tokio::net::TcpListener::bind(&metrics_addr).await {
            tracing::info!(addr = %metrics_addr, "controller metrics server listening");
            let _ = axum::serve(listener, app).await;
        }
    });

    // 5. Internal gRPC server (AllocateQuotaSlice + ClaimTieringOwnership)
    let st_int = state.clone();
    let internal_addr: std::net::SocketAddr = cfg.internal_addr.parse()?;
    tokio::spawn(async move {
        tracing::info!(addr = %internal_addr, "controller internal gRPC listening");
        let _ = tonic::transport::Server::builder()
            .add_service(ArcioInternalServer::new(ArcioInternalSvc { state: st_int }))
            .serve(internal_addr)
            .await;
    });

    // 6. CSI Unix Domain Socket gRPC server
    let sock_path = cfg.endpoint.strip_prefix("unix://").unwrap_or(&cfg.endpoint);
    if let Some(parent) = std::path::Path::new(sock_path).parent() {
        std::fs::create_dir_all(parent)?;
    }
    let _ = std::fs::remove_file(sock_path);
    let uds = tokio::net::UnixListener::bind(sock_path)?;
    let uds_stream = tokio_stream::wrappers::UnixListenerStream::new(uds);
    tracing::info!(endpoint = %cfg.endpoint, "ArcIO CSI Controller listening");

    tonic::transport::Server::builder()
        .add_service(IdentityServer::new(ArcioIdentity))
        .add_service(ControllerServer::new(ArcioControllerSvc { state }))
        .serve_with_incoming(uds_stream)
        .await?;
    Ok(())
}

async fn try_acquire_k8s_lease(
    client: &kube::Client,
    namespace: &str,
    lease_name: &str,
    holder: &str,
) -> bool {
    let leases: Api<Lease> = Api::namespaced(client.clone(), namespace);
    let now = chrono::Utc::now();
    let existing = leases.get_opt(lease_name).await.ok().flatten();

    let can_acquire = match existing {
        None => true,
        Some(ref l) => {
            let spec = l.spec.as_ref();
            let cur_holder = spec.and_then(|s| s.holder_identity.as_deref());
            if cur_holder == Some(holder) {
                true
            } else {
                let renew = spec
                    .and_then(|s| s.renew_time.as_ref())
                    .map(|t| t.0)
                    .unwrap_or(chrono::DateTime::<chrono::Utc>::MIN_UTC);
                let dur = spec.and_then(|s| s.lease_duration_seconds).unwrap_or(15) as i64;
                (now - renew).num_seconds() > dur
            }
        }
    };
    if !can_acquire {
        return false;
    }

    let body = serde_json::json!({
        "apiVersion": "coordination.k8s.io/v1",
        "kind": "Lease",
        "metadata": { "name": lease_name, "namespace": namespace },
        "spec": {
            "holderIdentity": holder,
            "leaseDurationSeconds": 15,
            "renewTime": now.to_rfc3339_opts(chrono::SecondsFormat::Micros, true),
        }
    });
    leases
        .patch(
            lease_name,
            &PatchParams::apply("arcio-controller").force(),
            &Patch::Apply(&body),
        )
        .await
        .is_ok()
}

async fn sync_pvc_limits_from_k8s(client: &kube::Client, state: &ControllerState) {
    let pvs: Api<PersistentVolume> = Api::all(client.clone());
    let pvcs: Api<PersistentVolumeClaim> = Api::all(client.clone());
    let Ok(pv_list) = pvs.list(&ListParams::default()).await else {
        return;
    };
    let Ok(pvc_list) = pvcs.list(&ListParams::default()).await else {
        return;
    };
    let mut pvc_by_key: HashMap<(String, String), PersistentVolumeClaim> = HashMap::new();
    for p in pvc_list.items {
        let ns = p.metadata.namespace.clone().unwrap_or_default();
        let name = p.metadata.name.clone().unwrap_or_default();
        pvc_by_key.insert((ns, name), p);
    }

    let mut limits = HashMap::new();
    for pv in pv_list.items {
        let Some(spec) = pv.spec else { continue };
        let Some(csi) = spec.csi else { continue };
        if csi.driver != DRIVER_NAME {
            continue;
        }
        let vol_id = csi.volume_handle;
        let cap_bytes = spec
            .capacity
            .as_ref()
            .and_then(|m| m.get("storage"))
            .and_then(|q| parse_k8s_quantity(&q.0).ok())
            .unwrap_or(0) as i64;
        let (ns, pvc_name, ann) = spec
            .claim_ref
            .as_ref()
            .map(|r| {
                let ns = r.namespace.clone().unwrap_or_default();
                let name = r.name.clone().unwrap_or_default();
                let ann: HashMap<String, String> = pvc_by_key
                    .get(&(ns.clone(), name.clone()))
                    .and_then(|p| p.metadata.annotations.clone())
                    .map(|b| b.into_iter().collect())
                    .unwrap_or_default();
                (ns, name, ann)
            })
            .unwrap_or_else(|| ("default".into(), vol_id.clone(), HashMap::new()));

        let attrs: HashMap<String, String> = csi
            .volume_attributes
            .map(|b| b.into_iter().collect())
            .unwrap_or_default();
        let policy = VolumePolicy::from_params(cap_bytes, &attrs, &ann, false);
        let _ = parse_duration_secs("0s");
        limits.insert(
            vol_id,
            (
                ns,
                pvc_name,
                policy.logical_quota,
                policy.flash_quota,
                policy.inode_quota,
            ),
        );
    }
    *state.volume_limits.write() = limits;
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
