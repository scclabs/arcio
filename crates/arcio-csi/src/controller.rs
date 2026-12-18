use crate::arcio_proto::arcio_internal_server::{ArcioInternal, ArcioInternalServer};
use crate::arcio_proto::{
    AllocateQuotaSliceRequest, AllocateQuotaSliceResponse, ClaimTieringOwnershipRequest,
    ClaimTieringOwnershipResponse, TriggerWarmupRequest, TriggerWarmupResponse,
};
use crate::csi_proto::controller_server::{Controller, ControllerServer};
use crate::csi_proto::identity_server::{Identity, IdentityServer};
use crate::csi_proto::*;
use crate::metrics::{render_controller_metrics, VolumeLimitInfo};
use crate::tiering::{run_controller_blob_gc, run_controller_vol_trash_reaper};
use crate::{DRIVER_NAME, DRIVER_VERSION};
use anyhow::Result;
use arcio_common::slot::read_node_slot_frame;
use arcio_common::{
    parse_k8s_quantity, render_path_pattern, set_path_mode, validate_vol_id, ClusterSummary,
    PoolPaths, PvcSummaryEntry, VolumeMeta, VolumePolicy,
};
use arcio_fuse::sys;
use arcio_s3::S3Client;
use axum::routing::get;
use axum::Router;
use dashmap::DashMap;
use k8s_openapi::api::coordination::v1::Lease;
use k8s_openapi::api::core::v1::{PersistentVolume, PersistentVolumeClaim};
use kube::api::{Api, ListParams, PostParams};
use parking_lot::{Mutex, RwLock};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tonic::{Request, Response, Status};
use uuid::Uuid;

pub const INTERNAL_TOKEN_HEADER: &str = "x-arcio-token";
const MAX_SLICE_BYTES: i64 = 256 * 1024 * 1024;
const MAX_SLICE_INODES: i64 = 10_000;
const LEASE_TTL_MS: u64 = 10_000;
const TIERING_OWNER_TTL_MS: u64 = 45_000;

/// Constant-time token comparison to avoid timing side channels.
pub fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

#[derive(Clone)]
pub struct ControllerConfig {
    pub endpoint: String,
    pub internal_addr: String,
    pub metrics_addr: String,
    pub flash_root: PathBuf,
    pub namespace: String,
    pub pod_name: String,
    pub internal_token: Option<String>,
    pub s3: Option<Arc<S3Client>>,
}

pub struct TierOwnerEntry {
    node_id: String,
    last_seen_ms: u64,
}

#[derive(Debug, Clone, Copy)]
struct LeaseGrant {
    bytes: i64,
    inodes: i64,
    granted_at_ms: u64,
}

pub struct ControllerState {
    pub paths: PoolPaths,
    pub s3: Option<Arc<S3Client>>,
    pub internal_token: Option<String>,
    pub is_leader: AtomicBool,
    pub summary: RwLock<ClusterSummary>,
    /// Map vol_id -> (namespace, pvc_name, logical_limit, flash_limit, inode_limit)
    pub volume_limits: RwLock<HashMap<String, VolumeLimitInfo>>,
    /// Serializes concurrent AllocateQuotaSlice checks/updates so RWX nodes cannot over-allocate
    lease_alloc_lock: Mutex<()>,
    /// Per-(vol_id, node_id) time-bounded quota slice grants for RWX >= 95% tightening zone
    leased_slices: DashMap<(String, String), LeaseGrant>,
    /// Single Tiering Owner map: vol_id -> TierOwnerEntry
    pub tier_owners: DashMap<String, TierOwnerEntry>,
}

impl ControllerState {
    pub fn new(
        paths: PoolPaths,
        s3: Option<Arc<S3Client>>,
        internal_token: Option<String>,
    ) -> Arc<Self> {
        let _ = paths.ensure_base_dirs();
        let initial_summary =
            ClusterSummary::read(&paths.cluster_summary_path()).unwrap_or_default();
        Arc::new(Self {
            paths,
            s3,
            internal_token: internal_token.filter(|t| !t.is_empty()),
            is_leader: AtomicBool::new(false),
            summary: RwLock::new(initial_summary),
            volume_limits: RwLock::new(HashMap::new()),
            lease_alloc_lock: Mutex::new(()),
            leased_slices: DashMap::new(),
            tier_owners: DashMap::new(),
        })
    }

    fn verify_internal_auth<T>(&self, req: &Request<T>) -> Result<(), Status> {
        if let Some(ref expected) = self.internal_token {
            let provided = req
                .metadata()
                .get(INTERNAL_TOKEN_HEADER)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            if !ct_eq(provided.as_bytes(), expected.as_bytes()) {
                return Err(Status::unauthenticated("invalid internal auth token"));
            }
        }
        Ok(())
    }

    fn volume_exists(&self, vol_id: &str) -> bool {
        if self.volume_limits.read().contains_key(vol_id) {
            return true;
        }
        self.paths
            .volume_root(vol_id)
            .map(|p| p.exists())
            .unwrap_or(false)
    }

    /// Aggregate all `stats/node_*.slot` + `baseline.slot` into `cluster_summary.bin`
    /// respecting per-volume `baseline_epoch` so online `arcctl quota-reconcile` never double-counts.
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

        // Load baseline.slot created by `arcctl quota-reconcile` (carries authoritative baseline_epoch)
        let base_path = self.paths.baseline_slot_path();
        if base_path.exists() {
            if let Ok(base_sum) = ClusterSummary::read(&base_path) {
                for (k, v) in base_sum.volumes {
                    let e = vol_map.entry(k).or_insert_with(|| PvcSummaryEntry {
                        vol_uuid: v.vol_uuid,
                        vol_id: v.vol_id.clone(),
                        ..Default::default()
                    });
                    e.baseline_epoch = v.baseline_epoch;
                    e.logical_used = e.logical_used.saturating_add(v.logical_used);
                    e.flash_used = e.flash_used.saturating_add(v.flash_used);
                    e.s3_used = e.s3_used.saturating_add(v.s3_used);
                    e.trash_used = e.trash_used.saturating_add(v.trash_used);
                    e.inodes_used = e.inodes_used.saturating_add(v.inodes_used);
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
                        // Only fold deltas matching the current reconciled baseline_epoch (fixes ROB-03 2x count)
                        if d.baseline_epoch == e.baseline_epoch {
                            e.logical_used = e.logical_used.saturating_add(d.logical_delta);
                            e.flash_used = e.flash_used.saturating_add(d.flash_delta);
                            e.s3_used = e.s3_used.saturating_add(d.s3_delta);
                            e.trash_used = e.trash_used.saturating_add(d.trash_delta);
                            e.inodes_used = e.inodes_used.saturating_add(d.inode_delta);
                        }
                        e.meta_ops = e.meta_ops.saturating_add(d.meta_ops);
                        e.read_flash_bytes = e.read_flash_bytes.saturating_add(d.read_flash_bytes);
                        e.read_ram_bytes = e.read_ram_bytes.saturating_add(d.read_ram_bytes);
                        e.read_nvme_bytes = e.read_nvme_bytes.saturating_add(d.read_nvme_bytes);
                        e.read_s3_bytes = e.read_s3_bytes.saturating_add(d.read_s3_bytes);
                        e.write_bytes = e.write_bytes.saturating_add(d.write_bytes);
                        e.throttled_meta_us =
                            e.throttled_meta_us.saturating_add(d.throttled_meta_us);
                        e.throttled_data_us =
                            e.throttled_data_us.saturating_add(d.throttled_data_us);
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

        // Expire only aged quota slice leases (10s TTL) & stale tiering owners (fixes RACE-10 & ROB-09)
        self.leased_slices
            .retain(|_, g| now_ms.saturating_sub(g.granted_at_ms) < LEASE_TTL_MS);
        self.tier_owners
            .retain(|_, t| now_ms.saturating_sub(t.last_seen_ms) < TIERING_OWNER_TTL_MS * 2);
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

impl ArcioControllerSvc {
    pub fn new(state: Arc<ControllerState>) -> Self {
        Self { state }
    }
}

#[tonic::async_trait]
impl Controller for ArcioControllerSvc {
    async fn create_volume(
        &self,
        request: Request<CreateVolumeRequest>,
    ) -> Result<Response<CreateVolumeResponse>, Status> {
        let req = request.into_inner();
        // Reject unsupported BlockVolume capabilities early
        for cap in &req.volume_capabilities {
            if matches!(cap.access_type, Some(volume_capability::AccessType::Block(_))) {
                return Err(Status::invalid_argument(
                    "ArcIO CSI supports MountVolume only (BlockVolume unsupported)",
                ));
            }
        }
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
        validate_vol_id(&vol_id)
            .map_err(|e| Status::invalid_argument(format!("invalid generated vol_id: {}", e)))?;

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

        let paths = self.state.paths.clone();
        let vid_c = vol_id.clone();
        let ns_c = ns.clone();
        let pvc_c = pvc.clone();
        let pv_c = pv.clone();

        let vol_root = tokio::task::spawn_blocking(move || -> Result<PathBuf, Status> {
            let vol_root = paths
                .volume_root(&vid_c)
                .map_err(|e| Status::invalid_argument(e.to_string()))?;
            let data_dir = paths
                .volume_data_dir(&vid_c)
                .map_err(|e| Status::invalid_argument(e.to_string()))?;
            let trash_dir = paths
                .volume_trash_dir(&vid_c)
                .map_err(|e| Status::invalid_argument(e.to_string()))?;
            let meta_path = paths
                .volume_meta_path(&vid_c)
                .map_err(|e| Status::invalid_argument(e.to_string()))?;

            // Guard against cross-PVC pathPattern collision (SEC-08)
            if meta_path.exists() {
                if let Ok(existing) = VolumeMeta::load(&meta_path) {
                    if existing.namespace != ns_c
                        || existing.pvc_name != pvc_c
                        || existing.pv_name != pv_c
                    {
                        return Err(Status::already_exists(format!(
                            "volume path '{}' already owned by {}/{} ({})",
                            vid_c, existing.namespace, existing.pvc_name, existing.pv_name
                        )));
                    }
                }
            }

            std::fs::create_dir_all(&data_dir)
                .map_err(|e| Status::internal(format!("mkdir data failed: {}", e)))?;
            std::fs::create_dir_all(&trash_dir)
                .map_err(|e| Status::internal(format!("mkdir trash failed: {}", e)))?;
            let _ = set_path_mode(&trash_dir, 0o755);

            if !meta_path.exists() {
                let meta = VolumeMeta::new(vid_c, ns_c, pvc_c, pv_c, vol_trash_days, s3_prefix);
                meta.save_atomic(&meta_path)
                    .map_err(|e| Status::internal(format!("save .meta.json failed: {}", e)))?;
            }
            Ok(vol_root)
        })
        .await
        .map_err(|e| Status::internal(format!("join error: {}", e)))??;

        let mut volume_context = req.parameters.clone();
        volume_context.insert("capacityBytes".to_string(), cap.to_string());
        volume_context.insert("namespace".to_string(), ns);
        volume_context.insert("pvcName".to_string(), pvc);

        tracing::info!(
            vol_id = %vol_id,
            capacity_bytes = cap,
            root = %vol_root.display(),
            "CSI CreateVolume succeeded"
        );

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
        // Zero-trust guard: blocks empty "", ".", "..", or path traversal from wiping /mnt/flash/volumes!
        validate_vol_id(&vol_id)
            .map_err(|e| Status::invalid_argument(format!("invalid volume_id: {}", e)))?;

        // Refuse deletion while an active node still holds a recent mount heartbeat
        if let Some(owner) = self.state.tier_owners.get(&vol_id) {
            if now_millis().saturating_sub(owner.last_seen_ms) < TIERING_OWNER_TTL_MS {
                return Err(Status::failed_precondition(format!(
                    "volume '{}' is still actively mounted on node '{}'",
                    vol_id, owner.node_id
                )));
            }
        }

        let paths = self.state.paths.clone();
        let vid_c = vol_id.clone();
        let (exists, retain_days) = tokio::task::spawn_blocking(move || -> Result<(bool, u64), Status> {
            let vol_root = paths
                .volume_root(&vid_c)
                .map_err(|e| Status::invalid_argument(e.to_string()))?;
            if !vol_root.exists() {
                return Ok((false, 0));
            }
            let meta_path = paths
                .volume_meta_path(&vid_c)
                .map_err(|e| Status::invalid_argument(e.to_string()))?;
            let meta = VolumeMeta::load(&meta_path).ok();
            let retain = meta.as_ref().map(|m| m.vol_trash_days).unwrap_or(7);
            Ok((true, retain))
        })
        .await
        .map_err(|e| Status::internal(format!("join error: {}", e)))??;

        if !exists {
            return Ok(Response::new(DeleteVolumeResponse {}));
        }

        if retain_days > 0 {
            let paths = self.state.paths.clone();
            let vid_c = vol_id.clone();
            let dst = tokio::task::spawn_blocking(move || -> Result<PathBuf, Status> {
                let vol_root = paths
                    .volume_root(&vid_c)
                    .map_err(|e| Status::invalid_argument(e.to_string()))?;
                let _ = std::fs::create_dir_all(paths.vol_trash_dir());
                let suffix = &Uuid::new_v4().simple().to_string()[..6];
                let dst = paths
                    .vol_trash_dir()
                    .join(format!("{}_{}_{}", vid_c, now_secs(), suffix));
                std::fs::rename(&vol_root, &dst)
                    .map_err(|e| Status::internal(format!("rename to .vol_trash failed: {}", e)))?;
                Ok(dst)
            })
            .await
            .map_err(|e| Status::internal(format!("join error: {}", e)))??;
            tracing::info!(
                vol_id = %vol_id,
                dst = %dst.display(),
                retain_days,
                "CSI DeleteVolume moved PVC to .vol_trash"
            );
        } else {
            // Propagate S3 deletion errors instead of silently orphaning cloud objects
            if let Some(ref s3) = self.state.s3 {
                s3.delete_volume_prefix(&vol_id)
                    .await
                    .map_err(|e| Status::internal(format!("S3 prefix deletion failed: {}", e)))?;
            }
            let paths = self.state.paths.clone();
            let vid_c = vol_id.clone();
            tokio::task::spawn_blocking(move || -> Result<(), Status> {
                if let Ok(bdir) = paths.volume_blobs_dir(&vid_c) {
                    let _ = std::fs::remove_dir_all(bdir);
                }
                let vol_root = paths
                    .volume_root(&vid_c)
                    .map_err(|e| Status::invalid_argument(e.to_string()))?;
                std::fs::remove_dir_all(&vol_root)
                    .map_err(|e| Status::internal(format!("remove_dir_all failed: {}", e)))?;
                Ok(())
            })
            .await
            .map_err(|e| Status::internal(format!("join error: {}", e)))??;
            tracing::info!(vol_id = %vol_id, "CSI DeleteVolume permanently removed PVC");
        }
        self.state.tier_owners.remove(&vol_id);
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
        validate_vol_id(&req.volume_id)
            .map_err(|e| Status::invalid_argument(format!("invalid volume_id: {}", e)))?;
        if !self.state.volume_exists(&req.volume_id) {
            return Err(Status::not_found("volume not found"));
        }
        for cap in &req.volume_capabilities {
            if !matches!(cap.access_type, Some(volume_capability::AccessType::Mount(_))) {
                return Ok(Response::new(ValidateVolumeCapabilitiesResponse {
                    confirmed: None,
                    message: "ArcIO only supports filesystem MountVolume access type".to_string(),
                }));
            }
        }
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
        let root = self.state.paths.root.clone();
        let avail = tokio::task::spawn_blocking(move || sys::statvfs_available_bytes(&root))
            .await
            .map_err(|e| Status::internal(format!("join error: {}", e)))?
            .unwrap_or(0);
        Ok(Response::new(GetCapacityResponse {
            available_capacity: avail,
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
        validate_vol_id(&req.volume_id)
            .map_err(|e| Status::invalid_argument(format!("invalid volume_id: {}", e)))?;
        let cap = req.capacity_range.map(|c| c.required_bytes).unwrap_or(0);
        if cap <= 0 {
            return Err(Status::invalid_argument("required_bytes must be positive"));
        }
        tracing::info!(
            vol_id = %req.volume_id,
            new_capacity = cap,
            "CSI ControllerExpandVolume"
        );
        Ok(Response::new(ControllerExpandVolumeResponse {
            capacity_bytes: cap,
            node_expansion_required: false,
        }))
    }
}

pub struct ArcioInternalSvc {
    state: Arc<ControllerState>,
}

impl ArcioInternalSvc {
    pub fn new(state: Arc<ControllerState>) -> Self {
        Self { state }
    }
}

#[tonic::async_trait]
impl ArcioInternal for ArcioInternalSvc {
    async fn allocate_quota_slice(
        &self,
        request: Request<AllocateQuotaSliceRequest>,
    ) -> Result<Response<AllocateQuotaSliceResponse>, Status> {
        self.state.verify_internal_auth(&request)?;
        if !self.state.is_leader.load(Ordering::Acquire) {
            return Err(Status::failed_precondition("controller instance is not leader"));
        }
        let req = request.into_inner();
        validate_vol_id(&req.volume_id)
            .map_err(|e| Status::invalid_argument(format!("invalid volume_id: {}", e)))?;
        if req.node_id.is_empty() || req.node_id.len() > 253 {
            return Err(Status::invalid_argument("invalid node_id"));
        }
        // Reject negative requests (blocks SEC-03 infinite quota manipulation)
        if req.requested_bytes < 0 || req.requested_inodes < 0 {
            return Err(Status::invalid_argument(
                "requested_bytes and requested_inodes must be non-negative",
            ));
        }

        let (limit_bytes, limit_inodes) = {
            let g = self.state.volume_limits.read();
            match g.get(&req.volume_id) {
                Some((_, _, lb, _, li)) => (*lb, *li),
                None => {
                    return Err(Status::not_found(format!(
                        "unknown volume_id '{}'",
                        req.volume_id
                    )));
                }
            }
        };
        let (cur_bytes, cur_inodes) = {
            let sum = self.state.summary.read();
            sum.volumes
                .values()
                .find(|v| v.vol_id == req.volume_id)
                .map(|v| (v.logical_used, v.inodes_used))
                .unwrap_or((0, 0))
        };

        let (eff_bytes, eff_inodes, granted_bytes, granted_inodes) = {
            let _alloc_guard = self.state.lease_alloc_lock.lock();
            let now = now_millis();
            let mut leased_b = 0i64;
            let mut leased_i = 0i64;
            for entry in self.state.leased_slices.iter() {
                if entry.key().0 == req.volume_id
                    && now.saturating_sub(entry.value().granted_at_ms) < LEASE_TTL_MS
                {
                    leased_b = leased_b.saturating_add(entry.value().bytes);
                    leased_i = leased_i.saturating_add(entry.value().inodes);
                }
            }

            let eff_bytes = cur_bytes.saturating_add(leased_b);
            let eff_inodes = cur_inodes.saturating_add(leased_i);
            let avail_bytes = limit_bytes.saturating_sub(eff_bytes).max(0);
            let avail_inodes = limit_inodes.saturating_sub(eff_inodes).max(0);

            let capped_req_b = req.requested_bytes.min(MAX_SLICE_BYTES);
            let capped_req_i = req.requested_inodes.min(MAX_SLICE_INODES);
            let granted_bytes = capped_req_b.min(avail_bytes);
            let granted_inodes = capped_req_i.min(avail_inodes);

            let key = (req.volume_id, req.node_id);
            let mut slot = self.state.leased_slices.entry(key).or_insert(LeaseGrant {
                bytes: 0,
                inodes: 0,
                granted_at_ms: now,
            });
            if now.saturating_sub(slot.granted_at_ms) >= LEASE_TTL_MS {
                slot.bytes = 0;
                slot.inodes = 0;
            }
            slot.bytes = slot.bytes.saturating_add(granted_bytes);
            slot.inodes = slot.inodes.saturating_add(granted_inodes);
            slot.granted_at_ms = now;
            (eff_bytes, eff_inodes, granted_bytes, granted_inodes)
        };

        let exhausted = (req.requested_bytes > 0 && granted_bytes == 0)
            || (req.requested_inodes > 0 && granted_inodes == 0);
        Ok(Response::new(AllocateQuotaSliceResponse {
            granted_bytes,
            granted_inodes,
            global_logical_used: eff_bytes.saturating_add(granted_bytes),
            global_inodes_used: eff_inodes.saturating_add(granted_inodes),
            quota_exhausted: exhausted,
        }))
    }

    async fn claim_tiering_ownership(
        &self,
        request: Request<ClaimTieringOwnershipRequest>,
    ) -> Result<Response<ClaimTieringOwnershipResponse>, Status> {
        self.state.verify_internal_auth(&request)?;
        if !self.state.is_leader.load(Ordering::Acquire) {
            return Err(Status::failed_precondition("controller instance is not leader"));
        }
        let req = request.into_inner();
        if req.node_id.is_empty() || req.node_id.len() > 253 {
            return Err(Status::invalid_argument("invalid node_id"));
        }
        if req.mounted_volume_ids.len() > 4096 {
            return Err(Status::invalid_argument("too many mounted_volume_ids"));
        }
        let now = now_millis();
        let mut owned = Vec::new();

        for vol_id in req.mounted_volume_ids {
            if validate_vol_id(&vol_id).is_err() || !self.state.volume_exists(&vol_id) {
                continue;
            }
            let mut take = false;
            if let Some(mut cur) = self.state.tier_owners.get_mut(&vol_id) {
                if cur.node_id == req.node_id
                    || now.saturating_sub(cur.last_seen_ms) > TIERING_OWNER_TTL_MS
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
        request: Request<TriggerWarmupRequest>,
    ) -> Result<Response<TriggerWarmupResponse>, Status> {
        self.state.verify_internal_auth(&request)?;
        Err(Status::unimplemented(
            "TriggerWarmup is handled directly on node loopback debug endpoint or via user.arc.warmup xattr",
        ))
    }
}

/// Monotonic tracker for K8s Lease expiry so clock skew across controller Pods cannot cause flapping.
#[derive(Default)]
struct LeaseObserver {
    last_holder: Option<String>,
    last_rv: Option<String>,
    observed_at: Option<Instant>,
}

pub async fn run_controller(cfg: ControllerConfig) -> Result<()> {
    let paths = PoolPaths::new(&cfg.flash_root);
    paths.ensure_base_dirs()?;
    let state = ControllerState::new(paths.clone(), cfg.s3.clone(), cfg.internal_token.clone());

    // 1. K8s Lease leader election (optimistic CAS via resourceVersion + local monotonic clock)
    let st_k8s = state.clone();
    let ns = cfg.namespace.clone();
    let pod = cfg.pod_name.clone();
    tokio::spawn(async move {
        let observer = Mutex::new(LeaseObserver::default());
        let client = match kube::Client::try_default().await {
            Ok(c) => Some(c),
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    "running controller without K8s client; assuming standalone leader"
                );
                st_k8s.is_leader.store(true, Ordering::Release);
                None
            }
        };
        loop {
            if let Some(ref c) = client {
                let leader =
                    try_acquire_k8s_lease(c, &ns, "arcio-controller-leader", &pod, &observer).await;
                st_k8s.is_leader.store(leader, Ordering::Release);
                if leader {
                    sync_pvc_limits_from_k8s(c, &st_k8s).await;
                }
            }
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    });

    // 2. 2-second Star Slot Aggregator loop (leader only, executed via spawn_blocking)
    let st_agg = state.clone();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(2));
        loop {
            tick.tick().await;
            if st_agg.is_leader.load(Ordering::Acquire) {
                let st_run = st_agg.clone();
                match tokio::task::spawn_blocking(move || st_run.aggregate_slots()).await {
                    Ok(Err(e)) => tracing::debug!(error = %e, "slot aggregation warning"),
                    Err(e) => tracing::warn!(error = %e, "slot aggregation task panicked"),
                    Ok(Ok(())) => {}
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
            if !st_gc.is_leader.load(Ordering::Acquire) {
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

    // 5. Internal gRPC server (authenticated AllocateQuotaSlice + ClaimTieringOwnership)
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
    let _ = set_path_mode(std::path::Path::new(sock_path), 0o600);
    let uds_stream = tokio_stream::wrappers::UnixListenerStream::new(uds);
    tracing::info!(endpoint = %cfg.endpoint, "ArcIO CSI Controller listening");

    tonic::transport::Server::builder()
        .add_service(IdentityServer::new(ArcioIdentity))
        .add_service(ControllerServer::new(ArcioControllerSvc { state }))
        .serve_with_incoming(uds_stream)
        .await?;
    Ok(())
}

/// Safe K8s Lease leader election using optimistic concurrency (`create` / `replace` with `resourceVersion`)
/// and local monotonic clock expiry tracking (never steals leadership on API errors or clock skew).
async fn try_acquire_k8s_lease(
    client: &kube::Client,
    namespace: &str,
    lease_name: &str,
    holder: &str,
    observer: &Mutex<LeaseObserver>,
) -> bool {
    let leases: Api<Lease> = Api::namespaced(client.clone(), namespace);
    let existing = match leases.get_opt(lease_name).await {
        Ok(opt) => opt,
        Err(e) => {
            tracing::warn!(error = %e, "K8s Lease GET failed; stepping down until APIServer recovers");
            return false;
        }
    };

    let now_utc = chrono::Utc::now();
    let lease_dur_secs: i32 = 15;

    match existing {
        None => {
            let new_lease: Lease = match serde_json::from_value(serde_json::json!({
                "apiVersion": "coordination.k8s.io/v1",
                "kind": "Lease",
                "metadata": { "name": lease_name, "namespace": namespace },
                "spec": {
                    "holderIdentity": holder,
                    "leaseDurationSeconds": lease_dur_secs,
                    "renewTime": now_utc.to_rfc3339_opts(chrono::SecondsFormat::Micros, true),
                }
            })) {
                Ok(l) => l,
                Err(_) => return false,
            };
            // Atomic create: 409 Conflict guarantees at most one winner
            leases
                .create(&PostParams::default(), &new_lease)
                .await
                .is_ok()
        }
        Some(mut lease) => {
            let cur_holder = lease
                .spec
                .as_ref()
                .and_then(|s| s.holder_identity.clone());
            let cur_rv = lease.metadata.resource_version.clone();
            let dur = lease
                .spec
                .as_ref()
                .and_then(|s| s.lease_duration_seconds)
                .unwrap_or(lease_dur_secs)
                .max(5) as u64;

            let can_acquire = if cur_holder.as_deref() == Some(holder) {
                true
            } else {
                let mut obs = observer.lock();
                if obs.last_holder != cur_holder || obs.last_rv != cur_rv {
                    obs.last_holder = cur_holder;
                    obs.last_rv = cur_rv;
                    obs.observed_at = Some(Instant::now());
                    false
                } else {
                    obs.observed_at
                        .map(|t| t.elapsed() >= Duration::from_secs(dur))
                        .unwrap_or(false)
                }
            };
            if !can_acquire {
                return false;
            }

            let renew_micro = k8s_openapi::apimachinery::pkg::apis::meta::v1::MicroTime(now_utc);
            let spec = lease.spec.get_or_insert_with(Default::default);
            spec.holder_identity = Some(holder.to_string());
            spec.lease_duration_seconds = Some(lease_dur_secs);
            spec.renew_time = Some(renew_micro);

            // Optimistic concurrency CAS via resourceVersion preserved on `lease.metadata`
            leases
                .replace(lease_name, &PostParams::default(), &lease)
                .await
                .is_ok()
        }
    }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_internal_grpc_auth_and_negative_slice_rejection() {
        let dir = std::env::temp_dir().join(format!("arcio_ctrl_test_{}", Uuid::new_v4()));
        let paths = PoolPaths::new(&dir);
        let state = ControllerState::new(paths, None, Some("super-secret-token".into()));
        state.is_leader.store(true, Ordering::Release);
        state.volume_limits.write().insert(
            "vol-1".into(),
            ("default".into(), "pvc-1".into(), 1000, 200, 100),
        );
        let svc = ArcioInternalSvc { state };

        // 1. Missing token rejected
        let r1 = svc
            .allocate_quota_slice(Request::new(AllocateQuotaSliceRequest {
                volume_id: "vol-1".into(),
                node_id: "node-1".into(),
                requested_bytes: 100,
                requested_inodes: 1,
            }))
            .await;
        assert_eq!(r1.unwrap_err().code(), tonic::Code::Unauthenticated);

        // 2. Negative request with valid token rejected
        let mut req_neg = Request::new(AllocateQuotaSliceRequest {
            volume_id: "vol-1".into(),
            node_id: "node-1".into(),
            requested_bytes: -500,
            requested_inodes: 0,
        });
        req_neg
            .metadata_mut()
            .insert(INTERNAL_TOKEN_HEADER, "super-secret-token".parse().unwrap());
        assert_eq!(
            svc.allocate_quota_slice(req_neg).await.unwrap_err().code(),
            tonic::Code::InvalidArgument
        );

        // 3. Valid request succeeds and respects quota ceiling
        let mut req_ok = Request::new(AllocateQuotaSliceRequest {
            volume_id: "vol-1".into(),
            node_id: "node-1".into(),
            requested_bytes: 600,
            requested_inodes: 10,
        });
        req_ok
            .metadata_mut()
            .insert(INTERNAL_TOKEN_HEADER, "super-secret-token".parse().unwrap());
        let resp = svc.allocate_quota_slice(req_ok).await.unwrap().into_inner();
        assert_eq!(resp.granted_bytes, 600);
        assert_eq!(resp.granted_inodes, 10);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_delete_volume_rejects_empty_and_traversal() {
        let dir = std::env::temp_dir().join(format!("arcio_del_test_{}", Uuid::new_v4()));
        let paths = PoolPaths::new(&dir);
        let state = ControllerState::new(paths.clone(), None, None);
        let svc = ArcioControllerSvc { state };

        assert_eq!(
            svc.delete_volume(Request::new(DeleteVolumeRequest {
                volume_id: "".into(),
                secrets: HashMap::new(),
            }))
            .await
            .unwrap_err()
            .code(),
            tonic::Code::InvalidArgument
        );
        assert_eq!(
            svc.delete_volume(Request::new(DeleteVolumeRequest {
                volume_id: "..".into(),
                secrets: HashMap::new(),
            }))
            .await
            .unwrap_err()
            .code(),
            tonic::Code::InvalidArgument
        );
        // /volumes must remain untouched
        assert!(paths.volumes_dir().exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_aggregate_slots_baseline_epoch_prevents_double_count() {
        use arcio_common::{NodeSlotWriter, PvcStatDelta};
        let dir = std::env::temp_dir().join(format!("arcio_agg_epoch_{}", Uuid::new_v4()));
        let paths = PoolPaths::new(&dir);
        paths.ensure_base_dirs().unwrap();

        let vol_id = "vol-epoch".to_string();
        std::fs::create_dir_all(paths.volume_data_dir(&vol_id).unwrap()).unwrap();
        let meta = VolumeMeta::new(
            vol_id.clone(),
            "default".into(),
            "pvc-e".into(),
            "pv-e".into(),
            7,
            "arcio/".into(),
        );
        meta.save_atomic(&paths.volume_meta_path(&vol_id).unwrap())
            .unwrap();
        let key = hex::encode(meta.vol_uuid);

        // Node writes epoch 0 delta (+1000)
        let mut writer = NodeSlotWriter::new(paths.node_slot_path("node-1"));
        writer
            .write_frame(&[PvcStatDelta {
                vol_uuid: meta.vol_uuid,
                baseline_epoch: 0,
                logical_delta: 1000,
                flash_delta: 1000,
                inode_delta: 1,
                ..Default::default()
            }])
            .unwrap();

        // Online quota-reconcile writes baseline.slot with baseline_epoch = 1 and true usage = 1000
        let mut base = ClusterSummary::default();
        base.volumes.insert(
            key.clone(),
            PvcSummaryEntry {
                vol_uuid: meta.vol_uuid,
                vol_id: vol_id.clone(),
                baseline_epoch: 1,
                logical_used: 1000,
                flash_used: 1000,
                inodes_used: 1,
                ..Default::default()
            },
        );
        base.write_atomic(&paths.baseline_slot_path()).unwrap();

        let state = ControllerState::new(paths.clone(), None, None);
        state.aggregate_slots().unwrap();
        // Stale epoch 0 node delta MUST NOT be double-counted on top of epoch 1 baseline!
        {
            let sum = state.summary.read();
            let e = sum.volumes.get(&key).unwrap();
            assert_eq!(e.baseline_epoch, 1);
            assert_eq!(e.logical_used, 1000);
            assert_eq!(e.inodes_used, 1);
        }

        // Once node syncs to epoch 1 and writes +250, controller folds it cleanly to 1250
        writer
            .write_frame(&[PvcStatDelta {
                vol_uuid: meta.vol_uuid,
                baseline_epoch: 1,
                logical_delta: 250,
                flash_delta: 250,
                inode_delta: 2,
                ..Default::default()
            }])
            .unwrap();
        state.aggregate_slots().unwrap();
        {
            let sum = state.summary.read();
            let e = sum.volumes.get(&key).unwrap();
            assert_eq!(e.logical_used, 1250);
            assert_eq!(e.inodes_used, 3);
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_claim_tiering_ownership_auth_leader_and_isolation() {
        let dir = std::env::temp_dir().join(format!("arcio_owner_test_{}", Uuid::new_v4()));
        let paths = PoolPaths::new(&dir);
        let state = ControllerState::new(paths, None, Some("tok123".into()));
        state.volume_limits.write().insert(
            "vol-known".into(),
            ("default".into(), "pvc-1".into(), 1000, 500, 100),
        );
        let svc = ArcioInternalSvc {
            state: state.clone(),
        };

        // 1. Unauthenticated rejected
        let r_unauth = svc
            .claim_tiering_ownership(Request::new(ClaimTieringOwnershipRequest {
                node_id: "node-1".into(),
                mounted_volume_ids: vec!["vol-known".into()],
            }))
            .await;
        assert_eq!(r_unauth.unwrap_err().code(), tonic::Code::Unauthenticated);

        // 2. Non-leader rejected even with valid token
        let mut r_standby = Request::new(ClaimTieringOwnershipRequest {
            node_id: "node-1".into(),
            mounted_volume_ids: vec!["vol-known".into()],
        });
        r_standby
            .metadata_mut()
            .insert(INTERNAL_TOKEN_HEADER, "tok123".parse().unwrap());
        assert_eq!(
            svc.claim_tiering_ownership(r_standby)
                .await
                .unwrap_err()
                .code(),
            tonic::Code::FailedPrecondition
        );

        // 3. Leader grants known vol only, skips unknown/invalid vols, and blocks steal by node-2
        state.is_leader.store(true, Ordering::Release);
        let mut r_n1 = Request::new(ClaimTieringOwnershipRequest {
            node_id: "node-1".into(),
            mounted_volume_ids: vec!["vol-known".into(), "vol-ghost".into(), "../bad".into()],
        });
        r_n1.metadata_mut()
            .insert(INTERNAL_TOKEN_HEADER, "tok123".parse().unwrap());
        let owned1 = svc
            .claim_tiering_ownership(r_n1)
            .await
            .unwrap()
            .into_inner()
            .owned_volume_ids;
        assert_eq!(owned1, vec!["vol-known".to_string()]);

        let mut r_n2 = Request::new(ClaimTieringOwnershipRequest {
            node_id: "node-2".into(),
            mounted_volume_ids: vec!["vol-known".into()],
        });
        r_n2.metadata_mut()
            .insert(INTERNAL_TOKEN_HEADER, "tok123".parse().unwrap());
        let owned2 = svc
            .claim_tiering_ownership(r_n2)
            .await
            .unwrap()
            .into_inner()
            .owned_volume_ids;
        assert!(owned2.is_empty());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_create_volume_blocks_block_mode_and_path_collision() {
        let dir = std::env::temp_dir().join(format!("arcio_cv_test_{}", Uuid::new_v4()));
        let paths = PoolPaths::new(&dir);
        let state = ControllerState::new(paths, None, None);
        let svc = ArcioControllerSvc { state };

        // 1. BlockVolume rejected on CreateVolume
        let block_cap = VolumeCapability {
            access_type: Some(volume_capability::AccessType::Block(
                volume_capability::BlockVolume {},
            )),
            access_mode: None,
        };
        let res_block = svc
            .create_volume(Request::new(CreateVolumeRequest {
                name: "pv-block".into(),
                volume_capabilities: vec![block_cap.clone()],
                ..Default::default()
            }))
            .await;
        assert_eq!(res_block.unwrap_err().code(), tonic::Code::InvalidArgument);

        // 2. MountVolume succeeds with custom pathPattern
        let mount_cap = VolumeCapability {
            access_type: Some(volume_capability::AccessType::Mount(
                volume_capability::MountVolume::default(),
            )),
            access_mode: None,
        };
        let mut params_a = HashMap::new();
        params_a.insert("pathPattern".into(), "shared-slot".into());
        params_a.insert("csi.storage.k8s.io/pvc/namespace".into(), "ns-a".into());
        params_a.insert("csi.storage.k8s.io/pvc/name".into(), "pvc-a".into());
        params_a.insert("csi.storage.k8s.io/pv/name".into(), "pv-a".into());
        let ok = svc
            .create_volume(Request::new(CreateVolumeRequest {
                name: "pv-a".into(),
                volume_capabilities: vec![mount_cap],
                parameters: params_a,
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner()
            .volume
            .unwrap();
        assert_eq!(ok.volume_id, "shared-slot");

        // 3. Different tenant colliding on the same pathPattern MUST be rejected with AlreadyExists
        let mut params_b = HashMap::new();
        params_b.insert("pathPattern".into(), "shared-slot".into());
        params_b.insert("csi.storage.k8s.io/pvc/namespace".into(), "ns-b".into());
        params_b.insert("csi.storage.k8s.io/pvc/name".into(), "pvc-b".into());
        params_b.insert("csi.storage.k8s.io/pv/name".into(), "pv-b".into());
        let err_coll = svc
            .create_volume(Request::new(CreateVolumeRequest {
                name: "pv-b".into(),
                parameters: params_b,
                ..Default::default()
            }))
            .await
            .unwrap_err();
        assert_eq!(err_coll.code(), tonic::Code::AlreadyExists);

        // 4. ValidateVolumeCapabilities refuses BlockVolume
        let vresp = svc
            .validate_volume_capabilities(Request::new(ValidateVolumeCapabilitiesRequest {
                volume_id: "shared-slot".into(),
                volume_capabilities: vec![block_cap],
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(vresp.confirmed.is_none());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_allocate_quota_slice_concurrent_no_over_allocation() {
        let dir = std::env::temp_dir().join(format!("arcio_slice_conc_{}", Uuid::new_v4()));
        let paths = PoolPaths::new(&dir);
        let state = ControllerState::new(paths, None, Some("secret".into()));
        state.is_leader.store(true, Ordering::Release);
        state.volume_limits.write().insert(
            "vol-rwx".into(),
            ("default".into(), "pvc-rwx".into(), 1000, 500, 100),
        );
        let svc = Arc::new(ArcioInternalSvc { state });

        let mut joins = Vec::new();
        for i in 0..10 {
            let s = svc.clone();
            joins.push(tokio::spawn(async move {
                let mut req = Request::new(AllocateQuotaSliceRequest {
                    volume_id: "vol-rwx".into(),
                    node_id: format!("node-{}", i),
                    requested_bytes: 200,
                    requested_inodes: 5,
                });
                req.metadata_mut()
                    .insert(INTERNAL_TOKEN_HEADER, "secret".parse().unwrap());
                s.allocate_quota_slice(req)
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
        assert_eq!(total_granted, 1000);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
