use crate::arcio_proto::arcio_internal_client::ArcioInternalClient;
use crate::arcio_proto::arcio_internal_server::{ArcioInternal, ArcioInternalServer};
use crate::arcio_proto::{
    AllocateQuotaSliceRequest, AllocateQuotaSliceResponse, CheckVolumeInUseRequest,
    CheckVolumeInUseResponse, ClaimTieringOwnershipRequest, ClaimTieringOwnershipResponse,
    TriggerWarmupRequest, TriggerWarmupResponse,
};
use crate::csi_proto::controller_server::{Controller, ControllerServer};
use crate::csi_proto::identity_server::{Identity, IdentityServer};
use crate::csi_proto::*;
use crate::metrics::{render_controller_metrics, VolumeLimitInfo};
use crate::tiering::{
    is_storage_id_shared, release_volume_stub_refs, remove_volume_payload_dirs,
    run_controller_blob_gc_with_grace, run_controller_vol_trash_reaper,
};
use crate::{DRIVER_NAME, DRIVER_VERSION};
use anyhow::Result;
use arcio_common::slot::read_node_slot_frame;
use arcio_common::{
    parse_k8s_quantity, render_path_pattern, set_path_mode, validate_vol_id, ClusterSummary,
    PoolPaths, PvcSummaryEntry, VolumeMeta, VolumePolicy,
};
use arcio_fuse::sys;
use arcio_s3::S3Client;
use axum::http::StatusCode;
use axum::routing::get;
use axum::Router;
use dashmap::DashMap;
use k8s_openapi::api::coordination::v1::Lease;
use k8s_openapi::api::core::v1::{PersistentVolume, PersistentVolumeClaim};
use kube::api::{Api, ListParams, PostParams};
use parking_lot::{Mutex, RwLock};
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tonic::transport::Endpoint;
use tonic::{Request, Response, Status};
use uuid::Uuid;

pub const INTERNAL_TOKEN_HEADER: &str = "x-arcio-token";
pub const LEADER_ADDR_HEADER: &str = "x-arcio-leader";
const LEADER_ADDR_ANNOTATION: &str = "arcio.io/leader-addr";
const MAX_SLICE_BYTES: i64 = 256 * 1024 * 1024;
const MAX_SLICE_INODES: i64 = 10_000;
const LEASE_TTL_MS: u64 = 10_000;
const TIERING_OWNER_TTL_MS: u64 = 45_000;
const BLOB_GC_GRACE_SECS: u64 = 120;
const LEADER_DELETE_GRACE_SECS: u64 = 20;
const LEASE_LOCAL_VALIDITY_SECS: u64 = 12;

/// Constant-time token comparison via SHA-256 digest (zero length or prefix timing leak).
pub fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    use sha2::{Digest, Sha256};
    let ha = Sha256::digest(a);
    let hb = Sha256::digest(b);
    let mut diff = 0u8;
    for i in 0..32 {
        diff |= ha[i] ^ hb[i];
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
    /// Optional Pod IP:port advertised via Lease annotation so Standby replicas redirect nodes directly to Leader
    pub advertise_addr: Option<String>,
    pub internal_token: Option<String>,
    pub s3: Option<Arc<S3Client>>,
}

pub struct TierOwnerEntry {
    node_id: String,
    last_seen_ms: u64,
}

#[derive(Debug, Clone, Default)]
struct LeaseGrant {
    byte_grants: VecDeque<(i64, u64)>,
    inode_grants: VecDeque<(i64, u64)>,
    bytes_granted_at_ms: u64,
    inodes_granted_at_ms: u64,
}

impl LeaseGrant {
    fn prune_expired(&mut self, now_ms: u64) {
        while let Some(&(_, ts)) = self.byte_grants.front() {
            if now_ms.saturating_sub(ts) >= LEASE_TTL_MS {
                self.byte_grants.pop_front();
            } else {
                break;
            }
        }
        while let Some(&(_, ts)) = self.inode_grants.front() {
            if now_ms.saturating_sub(ts) >= LEASE_TTL_MS {
                self.inode_grants.pop_front();
            } else {
                break;
            }
        }
    }

    fn deduct_absorbed(&mut self, absorbed_bytes: i64, absorbed_inodes: i64) {
        let mut rem_b = absorbed_bytes.max(0);
        while rem_b > 0 {
            if let Some(front) = self.byte_grants.front_mut() {
                if front.0 <= rem_b {
                    rem_b -= front.0;
                    self.byte_grants.pop_front();
                } else {
                    front.0 -= rem_b;
                    rem_b = 0;
                }
            } else {
                break;
            }
        }
        let mut rem_i = absorbed_inodes.max(0);
        while rem_i > 0 {
            if let Some(front) = self.inode_grants.front_mut() {
                if front.0 <= rem_i {
                    rem_i -= front.0;
                    self.inode_grants.pop_front();
                } else {
                    front.0 -= rem_i;
                    rem_i = 0;
                }
            } else {
                break;
            }
        }
    }

    fn live_bytes(&self, now_ms: u64) -> i64 {
        let mut total = 0i64;
        for &(amt, ts) in &self.byte_grants {
            if amt > 0 && now_ms.saturating_sub(ts) < LEASE_TTL_MS {
                total = total.saturating_add(amt);
            }
        }
        total
    }

    fn live_inodes(&self, now_ms: u64) -> i64 {
        let mut total = 0i64;
        for &(amt, ts) in &self.inode_grants {
            if amt > 0 && now_ms.saturating_sub(ts) < LEASE_TTL_MS {
                total = total.saturating_add(amt);
            }
        }
        total
    }

    fn is_empty(&self) -> bool {
        self.byte_grants.is_empty() && self.inode_grants.is_empty()
    }
}

struct VolLockCleanup {
    state: Arc<ControllerState>,
    vol_id: String,
}

impl Drop for VolLockCleanup {
    fn drop(&mut self) {
        self.state
            .vol_op_locks
            .remove_if(&self.vol_id, |_, lk| Arc::strong_count(lk) == 1);
    }
}

type NodeVolDeltaMap = HashMap<(String, String), (u64, i64, i64)>;

pub struct ControllerState {
    pub paths: PoolPaths,
    pub s3: Option<Arc<S3Client>>,
    pub internal_token: Option<String>,
    pub is_leader: AtomicBool,
    pub shutting_down: AtomicBool,
    pub has_k8s_ha: AtomicBool,
    pub leader_elected_at: Mutex<Option<Instant>>,
    pub lease_valid_until: Mutex<Option<Instant>>,
    /// Cached internal gRPC `ip:port` of the current Leader Pod (observed from K8s Lease annotation)
    pub leader_addr: RwLock<Option<String>>,
    pub summary: RwLock<ClusterSummary>,
    /// Map vol_id -> (namespace, pvc_name, logical_limit, flash_limit, inode_limit)
    pub volume_limits: RwLock<HashMap<String, VolumeLimitInfo>>,
    /// Serializes concurrent AllocateQuotaSlice & summary updates so RWX nodes cannot over-allocate
    lease_alloc_lock: Mutex<()>,
    /// Per-(vol_id, node_id) time-bounded FIFO quota slice grants for RWX >= 95% tightening zone
    leased_slices: DashMap<(String, String), LeaseGrant>,
    /// Last aggregated slot delta per (vol_id, sanitized_node_id) -> (baseline_epoch, logical_delta, inode_delta)
    prev_node_vol_deltas: Mutex<NodeVolDeltaMap>,
    /// Single Tiering Owner map: vol_id -> TierOwnerEntry
    pub tier_owners: DashMap<String, TierOwnerEntry>,
    /// Active mounts across ALL nodes: vol_id -> { node_id -> last_seen_ms }
    pub active_mounts: DashMap<String, HashMap<String, u64>>,
    /// Per-volume mutex serializing CreateVolume / DeleteVolume / ExpandVolume
    vol_op_locks: DashMap<String, Arc<tokio::sync::Mutex<()>>>,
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
            shutting_down: AtomicBool::new(false),
            has_k8s_ha: AtomicBool::new(false),
            leader_elected_at: Mutex::new(None),
            lease_valid_until: Mutex::new(None),
            leader_addr: RwLock::new(None),
            summary: RwLock::new(initial_summary),
            volume_limits: RwLock::new(HashMap::new()),
            lease_alloc_lock: Mutex::new(()),
            leased_slices: DashMap::new(),
            prev_node_vol_deltas: Mutex::new(HashMap::new()),
            tier_owners: DashMap::new(),
            active_mounts: DashMap::new(),
            vol_op_locks: DashMap::new(),
        })
    }

    pub fn is_valid_leader(&self) -> bool {
        if !self.is_leader.load(Ordering::Acquire) || self.shutting_down.load(Ordering::Acquire) {
            return false;
        }
        if self.has_k8s_ha.load(Ordering::Acquire) {
            self.lease_valid_until
                .lock()
                .is_some_and(|deadline| Instant::now() < deadline)
        } else {
            true
        }
    }

    fn is_leader_delete_ready(&self) -> bool {
        if !self.has_k8s_ha.load(Ordering::Acquire) {
            return true;
        }
        self.leader_elected_at
            .lock()
            .is_some_and(|t| t.elapsed() >= Duration::from_secs(LEADER_DELETE_GRACE_SECS))
    }

    async fn lock_vol(self: &Arc<Self>, vol_id: &str) -> (VolLockCleanup, tokio::sync::OwnedMutexGuard<()>) {
        // Tuple fields drop in order? No! Local variables drop in reverse declaration order,
        // and tuple elements drop left-to-right! So return `(cleanup, guard)` and destructure
        // `let (_cleanup, _vguard) = ...` so `_vguard` drops FIRST (releasing Arc ref) and
        // `_cleanup` drops SECOND (observing `strong_count == 1` and removing the map entry!).
        let lk = self
            .vol_op_locks
            .entry(vol_id.to_string())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone();
        let guard = lk.lock_owned().await;
        (
            VolLockCleanup {
                state: self.clone(),
                vol_id: vol_id.to_string(),
            },
            guard,
        )
    }

    fn check_local_volume_in_use(&self, vol_id: &str) -> Option<String> {
        let now = now_millis();
        if let Some(nodes) = self.active_mounts.get(vol_id) {
            if let Some((node_id, _)) = nodes
                .iter()
                .find(|(_, ts)| now.saturating_sub(**ts) < TIERING_OWNER_TTL_MS)
            {
                return Some(node_id.clone());
            }
        }
        if let Some(owner) = self.tier_owners.get(vol_id) {
            if now.saturating_sub(owner.last_seen_ms) < TIERING_OWNER_TTL_MS {
                return Some(owner.node_id.clone());
            }
        }
        None
    }

    fn not_leader_status(&self) -> Status {
        let mut status = Status::failed_precondition("controller instance is not leader");
        if let Some(ref addr) = *self.leader_addr.read() {
            if let Ok(mv) = addr.parse() {
                status.metadata_mut().insert(LEADER_ADDR_HEADER, mv);
            }
        }
        status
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

        // Load baseline.slot created by `arcctl quota-reconcile` (skip deleted/unknown volumes)
        let base_path = self.paths.baseline_slot_path();
        if base_path.exists() {
            if let Ok(base_sum) = ClusterSummary::read(&base_path) {
                for (k, v) in base_sum.volumes {
                    if let Some(e) = vol_map.get_mut(&k) {
                        e.baseline_epoch = v.baseline_epoch;
                        e.logical_used = e.logical_used.saturating_add(v.logical_used);
                        e.flash_used = e.flash_used.saturating_add(v.flash_used);
                        e.s3_used = e.s3_used.saturating_add(v.s3_used);
                        e.trash_used = e.trash_used.saturating_add(v.trash_used);
                        e.inodes_used = e.inodes_used.saturating_add(v.inodes_used);
                    }
                }
            }
        }

        let now_ms = now_millis();
        let mut active_nodes = Vec::new();
        let mut node_seqs = HashMap::new();
        let mut cur_node_vol_deltas: HashMap<(String, String), (u64, i64, i64)> = HashMap::new();
        if let Ok(rd) = std::fs::read_dir(&stats_dir) {
            for ent in rd.flatten() {
                let fname = ent.file_name().to_string_lossy().to_string();
                let Some(node) = fname
                    .strip_prefix("node_")
                    .and_then(|s| s.strip_suffix(".slot"))
                    .filter(|s| !s.is_empty())
                else {
                    continue;
                };
                if let Ok((hdr, deltas)) = read_node_slot_frame(&ent.path()) {
                    let node = node.to_string();
                    node_seqs.insert(node.clone(), hdr.seq_no);
                    if now_ms.saturating_sub(hdr.timestamp_ms) < 30_000 {
                        active_nodes.push(node.clone());
                    }
                    for d in deltas {
                        let key = hex::encode(d.vol_uuid);
                        // Skip deltas for deleted/unknown volumes so metrics and summary never accumulate zombies
                        let Some(e) = vol_map.get_mut(&key) else {
                            continue;
                        };
                        // Only fold deltas matching the current reconciled baseline_epoch (fixes ROB-03 2x count)
                        if d.baseline_epoch == e.baseline_epoch {
                            e.logical_used = e.logical_used.saturating_add(d.logical_delta);
                            e.flash_used = e.flash_used.saturating_add(d.flash_delta);
                            e.s3_used = e.s3_used.saturating_add(d.s3_delta);
                            e.trash_used = e.trash_used.saturating_add(d.trash_delta);
                            e.inodes_used = e.inodes_used.saturating_add(d.inode_delta);
                            cur_node_vol_deltas.insert(
                                (e.vol_id.clone(), node.clone()),
                                (d.baseline_epoch, d.logical_delta, d.inode_delta),
                            );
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
        {
            let _alloc_guard = self.lease_alloc_lock.lock();
            *self.summary.write() = summary;

            // Compute newly absorbed per-(vol_id, node) positive deltas and deduct them FIFO from
            // outstanding tightening-zone leases so written bytes are NEVER double-counted for 10s!
            let mut prev_map = self.prev_node_vol_deltas.lock();
            let mut absorbed: HashMap<(String, String), (i64, i64)> = HashMap::new();
            for ((vid, node), &(ep, ld, id)) in &cur_node_vol_deltas {
                let (db, di) = match prev_map.get(&(vid.clone(), node.clone())) {
                    Some(&(prev_ep, prev_l, prev_i)) if prev_ep == ep => (
                        ld.saturating_sub(prev_l).max(0),
                        id.saturating_sub(prev_i).max(0),
                    ),
                    _ => (ld.max(0), id.max(0)),
                };
                if db > 0 || di > 0 {
                    absorbed.insert((vid.clone(), node.clone()), (db, di));
                }
            }
            *prev_map = cur_node_vol_deltas;
            drop(prev_map);

            // Deduct absorbed slot deltas & expire individually aged FIFO grants atomically
            self.leased_slices.retain(|k, g| {
                let san_node = arcio_common::sanitize_name(&k.1);
                if let Some(&(db, di)) = absorbed.get(&(k.0.clone(), san_node)) {
                    g.deduct_absorbed(db, di);
                }
                g.prune_expired(now_ms);
                !g.is_empty()
            });
        }
        self.tier_owners
            .retain(|_, t| now_ms.saturating_sub(t.last_seen_ms) < TIERING_OWNER_TTL_MS * 2);
        self.active_mounts.retain(|_, nodes| {
            nodes.retain(|_, ts| now_ms.saturating_sub(*ts) < TIERING_OWNER_TTL_MS * 2);
            !nodes.is_empty()
        });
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
        if req.name.trim().is_empty() {
            return Err(Status::invalid_argument("volume name must be non-empty"));
        }
        if req.volume_capabilities.is_empty() {
            return Err(Status::invalid_argument(
                "volume_capabilities must be non-empty",
            ));
        }
        if req.volume_content_source.is_some() {
            return Err(Status::invalid_argument(
                "ArcIO CSI does not support volume_content_source cloning/snapshots",
            ));
        }
        // Reject unsupported BlockVolume capabilities early
        for cap in &req.volume_capabilities {
            if !matches!(cap.access_type, Some(volume_capability::AccessType::Mount(_))) {
                return Err(Status::invalid_argument(
                    "ArcIO CSI supports MountVolume only (BlockVolume unsupported)",
                ));
            }
        }
        let cap = if let Some(ref cr) = req.capacity_range {
            if cr.required_bytes < 0 || cr.limit_bytes < 0 {
                return Err(Status::invalid_argument(
                    "capacity_range bytes must be non-negative",
                ));
            }
            if cr.limit_bytes > 0 && cr.required_bytes > cr.limit_bytes {
                return Err(Status::invalid_argument(
                    "capacity_range required_bytes exceeds limit_bytes",
                ));
            }
            if cr.required_bytes > 0 {
                cr.required_bytes
            } else if cr.limit_bytes > 0 {
                cr.limit_bytes.min(10 * 1024 * 1024 * 1024)
            } else {
                10 * 1024 * 1024 * 1024
            }
        } else {
            10 * 1024 * 1024 * 1024
        };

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
        let count_trash_in_quota = req
            .parameters
            .get("countTrashInQuota")
            .map(|v| v.eq_ignore_ascii_case("true"))
            .unwrap_or(true);
        let s3_prefix = self
            .state
            .s3
            .as_ref()
            .map(|s| s.prefix().to_string())
            .unwrap_or_default();

        let (_vcleanup, _vguard) = self.state.lock_vol(&vol_id).await;

        let paths = self.state.paths.clone();
        let vid_c = vol_id.clone();
        let ns_c = ns.clone();
        let pvc_c = pvc.clone();
        let pv_c = pv.clone();
        let req_cr = req.capacity_range;

        let (vol_root, final_cap) =
            tokio::task::spawn_blocking(move || -> Result<(PathBuf, i64), Status> {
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

                let mut effective_cap = cap;
                // Guard against cross-PVC pathPattern collision (SEC-08); fail closed on corrupt .meta.json
                if meta_path.exists() {
                    let existing = VolumeMeta::load(&meta_path).map_err(|e| {
                        Status::internal(format!(
                            "existing volume '{}' has unreadable .meta.json: {}",
                            vid_c, e
                        ))
                    })?;
                    if existing.namespace != ns_c
                        || existing.pvc_name != pvc_c
                        || existing.pv_name != pv_c
                    {
                        return Err(Status::already_exists(format!(
                            "volume path '{}' already owned by {}/{} ({})",
                            vid_c, existing.namespace, existing.pvc_name, existing.pv_name
                        )));
                    }
                    if existing.capacity_bytes > 0 {
                        if let Some(cr) = req_cr {
                            if (cr.required_bytes > 0
                                && existing.capacity_bytes < cr.required_bytes)
                                || (cr.limit_bytes > 0
                                    && existing.capacity_bytes > cr.limit_bytes)
                            {
                                return Err(Status::already_exists(format!(
                                    "volume '{}' already exists with incompatible capacity {} bytes",
                                    vid_c, existing.capacity_bytes
                                )));
                            }
                        }
                        effective_cap = existing.capacity_bytes;
                    }
                }

                std::fs::create_dir_all(&data_dir)
                    .map_err(|e| Status::internal(format!("mkdir data failed: {}", e)))?;
                std::fs::create_dir_all(&trash_dir)
                    .map_err(|e| Status::internal(format!("mkdir trash failed: {}", e)))?;
                let _ = set_path_mode(&trash_dir, 0o755);

                if !meta_path.exists() {
                    let mut meta =
                        VolumeMeta::new(vid_c, ns_c, pvc_c, pv_c, vol_trash_days, s3_prefix);
                    meta.capacity_bytes = effective_cap;
                    meta.count_trash_in_quota = count_trash_in_quota;
                    meta.save_atomic(&meta_path)
                        .map_err(|e| Status::internal(format!("save .meta.json failed: {}", e)))?;
                }
                Ok((vol_root, effective_cap))
            })
            .await
            .map_err(|e| Status::internal(format!("join error: {}", e)))??;

        let mut volume_context = req.parameters.clone();
        volume_context.insert("capacityBytes".to_string(), final_cap.to_string());
        volume_context.insert("namespace".to_string(), ns);
        volume_context.insert("pvcName".to_string(), pvc);

        tracing::info!(
            vol_id = %vol_id,
            capacity_bytes = final_cap,
            root = %vol_root.display(),
            "CSI CreateVolume succeeded"
        );

        Ok(Response::new(CreateVolumeResponse {
            volume: Some(Volume {
                capacity_bytes: final_cap,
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

        let (_vcleanup, _vguard) = self.state.lock_vol(&vol_id).await;

        // Authoritative active-mount safety check across 2-replica HA deployments:
        // - Leader enforces post-election warmup grace (20s) + checks local active_mounts/tier_owners.
        // - Standby queries Leader via `CheckVolumeInUse` RPC and fails closed if Leader is unreachable/not ready.
        if self.state.is_valid_leader() {
            if !self.state.is_leader_delete_ready() {
                return Err(Status::unavailable(
                    "controller leader warming up mount table after election; retry shortly",
                ));
            }
            if let Some(node_id) = self.state.check_local_volume_in_use(&vol_id) {
                return Err(Status::failed_precondition(format!(
                    "volume '{}' is still actively mounted on node '{}'",
                    vol_id, node_id
                )));
            }
        } else if self.state.has_k8s_ha.load(Ordering::Acquire) {
            let leader_addr = self.state.leader_addr.read().clone().ok_or_else(|| {
                Status::unavailable(
                    "standby controller cannot reach leader to verify volume mount status",
                )
            })?;
            let endpoint_url =
                if leader_addr.starts_with("http://") || leader_addr.starts_with("https://") {
                    leader_addr
                } else {
                    format!("http://{}", leader_addr)
                };
            let ep = Endpoint::from_shared(endpoint_url).map_err(|e| {
                Status::unavailable(format!("invalid leader_addr for mount check: {}", e))
            })?;
            let ch = ep
                .connect_timeout(Duration::from_secs(2))
                .timeout(Duration::from_secs(3))
                .connect()
                .await
                .map_err(|e| {
                    Status::unavailable(format!(
                        "failed to connect to controller leader for mount check: {}",
                        e
                    ))
                })?;
            let mut cli = ArcioInternalClient::new(ch);
            let mut creq = Request::new(CheckVolumeInUseRequest {
                volume_id: vol_id.clone(),
            });
            if let Some(ref t) = self.state.internal_token {
                if let Ok(mv) = t.parse() {
                    creq.metadata_mut().insert(INTERNAL_TOKEN_HEADER, mv);
                }
            }
            let cresp = cli
                .check_volume_in_use(creq)
                .await
                .map_err(|e| {
                    Status::unavailable(format!(
                        "leader CheckVolumeInUse RPC failed; failing closed: {}",
                        e
                    ))
                })?
                .into_inner();
            if !cresp.leader_ready {
                return Err(Status::unavailable(
                    "controller leader warming up mount table after election; retry shortly",
                ));
            }
            if cresp.in_use {
                return Err(Status::failed_precondition(format!(
                    "volume '{}' is still actively mounted on node '{}'",
                    vol_id, cresp.mounted_node_id
                )));
            }
        } else if let Some(node_id) = self.state.check_local_volume_in_use(&vol_id) {
            return Err(Status::failed_precondition(format!(
                "volume '{}' is still actively mounted on node '{}'",
                vol_id, node_id
            )));
        }

        let paths = self.state.paths.clone();
        let vid_c = vol_id.clone();
        let (exists, retain_days, storage_id) =
            tokio::task::spawn_blocking(move || -> Result<(bool, u64, String), Status> {
                let vol_root = paths
                    .volume_root(&vid_c)
                    .map_err(|e| Status::invalid_argument(e.to_string()))?;
                if !vol_root.exists() {
                    return Ok((false, 0, vid_c));
                }
                let meta_path = paths
                    .volume_meta_path(&vid_c)
                    .map_err(|e| Status::invalid_argument(e.to_string()))?;
                let meta = VolumeMeta::load(&meta_path).ok();
                let retain = meta.as_ref().map(|m| m.vol_trash_days).unwrap_or(7);
                let sid = meta
                    .as_ref()
                    .map(|m| m.storage_id().to_string())
                    .unwrap_or_else(|| vid_c.clone());
                Ok((true, retain, sid))
            })
            .await
            .map_err(|e| Status::internal(format!("join error: {}", e)))??;

        if !exists {
            return Ok(Response::new(DeleteVolumeResponse {}));
        }

        if retain_days > 0 {
            let paths = self.state.paths.clone();
            let vid_c = vol_id.clone();
            let dst = tokio::task::spawn_blocking(move || -> Result<Option<PathBuf>, Status> {
                let vol_root = paths
                    .volume_root(&vid_c)
                    .map_err(|e| Status::invalid_argument(e.to_string()))?;
                let _ = std::fs::create_dir_all(paths.vol_trash_dir());
                let suffix = &Uuid::new_v4().simple().to_string()[..6];
                let dst = paths
                    .vol_trash_dir()
                    .join(format!("{}_{}_{}", vid_c, now_secs(), suffix));
                match std::fs::rename(&vol_root, &dst) {
                    Ok(()) => Ok(Some(dst)),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
                    Err(e) => Err(Status::internal(format!(
                        "rename to .vol_trash failed: {}",
                        e
                    ))),
                }
            })
            .await
            .map_err(|e| Status::internal(format!("join error: {}", e)))??;
            if let Some(dst) = dst {
                tracing::info!(
                    vol_id = %vol_id,
                    dst = %dst.display(),
                    retain_days,
                    "CSI DeleteVolume moved PVC to .vol_trash"
                );
            }
        } else {
            let p_chk = self.state.paths.clone();
            let sid_chk = storage_id.clone();
            let vid_chk = vol_id.clone();
            let shared = tokio::task::spawn_blocking(move || {
                is_storage_id_shared(&p_chk, &sid_chk, Some(&vid_chk), None)
            })
            .await
            .map_err(|e| Status::internal(format!("join error: {}", e)))?
            .map_err(|e| {
                Status::internal(format!(
                    "failed to verify storage_id sharing (failing closed): {}",
                    e
                ))
            })?;

            if shared {
                let paths = self.state.paths.clone();
                let vid_c = vol_id.clone();
                let sid_c = storage_id.clone();
                tokio::task::spawn_blocking(move || -> Result<(), Status> {
                    let vol_root = paths
                        .volume_root(&vid_c)
                        .map_err(|e| Status::invalid_argument(e.to_string()))?;
                    if vol_root.exists() {
                        release_volume_stub_refs(&paths, &sid_c, &vol_root).map_err(|e| {
                            Status::internal(format!("release_volume_stub_refs failed: {}", e))
                        })?;
                    }
                    match std::fs::remove_dir_all(&vol_root) {
                        Ok(()) => Ok(()),
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
                        Err(e) => Err(Status::internal(format!("remove_dir_all failed: {}", e))),
                    }
                })
                .await
                .map_err(|e| Status::internal(format!("join error: {}", e)))??;
            } else {
                // Step 1: Remove local payload dirs (`data/` + `.trash/`) BEFORE S3 deletion while keeping `.meta.json`
                let paths_pay = self.state.paths.clone();
                let vid_pay = vol_id.clone();
                tokio::task::spawn_blocking(move || -> Result<(), Status> {
                    let vol_root = paths_pay
                        .volume_root(&vid_pay)
                        .map_err(|e| Status::invalid_argument(e.to_string()))?;
                    if vol_root.exists() {
                        remove_volume_payload_dirs(&vol_root).map_err(|e| {
                            Status::internal(format!("remove payload dirs failed: {}", e))
                        })?;
                    }
                    Ok(())
                })
                .await
                .map_err(|e| Status::internal(format!("join error: {}", e)))??;

                // Step 2: Delete S3 prefix (propagating errors; `.meta.json` stays intact for retry)
                if let Some(ref s3) = self.state.s3 {
                    s3.delete_volume_prefix(&storage_id)
                        .await
                        .map_err(|e| Status::internal(format!("S3 prefix deletion failed: {}", e)))?;
                }

                // Step 3: Remove blob ledger dir and outer volume dir (including `.meta.json`)
                let paths = self.state.paths.clone();
                let vid_c = vol_id.clone();
                let sid_c = storage_id.clone();
                tokio::task::spawn_blocking(move || -> Result<(), Status> {
                    let vol_root = paths
                        .volume_root(&vid_c)
                        .map_err(|e| Status::invalid_argument(e.to_string()))?;
                    if let Ok(bdir) = paths.volume_blobs_dir(&sid_c) {
                        if bdir.exists() {
                            std::fs::remove_dir_all(bdir).map_err(|e| {
                                Status::internal(format!("remove blobs dir failed: {}", e))
                            })?;
                        }
                    }
                    match std::fs::remove_dir_all(&vol_root) {
                        Ok(()) => Ok(()),
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
                        Err(e) => Err(Status::internal(format!("remove_dir_all failed: {}", e))),
                    }
                })
                .await
                .map_err(|e| Status::internal(format!("join error: {}", e)))??;
            }
            tracing::info!(vol_id = %vol_id, storage_id = %storage_id, shared, "CSI DeleteVolume permanently removed PVC");
        }
        self.state.tier_owners.remove(&vol_id);
        self.state.active_mounts.remove(&vol_id);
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
        if req.volume_capabilities.is_empty() {
            return Err(Status::invalid_argument(
                "volume_capabilities must be non-empty",
            ));
        }
        let st = self.state.clone();
        let vid = req.volume_id.clone();
        let exists = tokio::task::spawn_blocking(move || st.volume_exists(&vid))
            .await
            .map_err(|e| Status::internal(format!("join error: {}", e)))?;
        if !exists {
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
        let Some(cr) = req.capacity_range else {
            return Err(Status::invalid_argument("capacity_range is required"));
        };
        if cr.required_bytes <= 0 || cr.limit_bytes < 0 {
            return Err(Status::invalid_argument("required_bytes must be positive"));
        }
        if cr.limit_bytes > 0 && cr.required_bytes > cr.limit_bytes {
            return Err(Status::out_of_range(
                "required_bytes exceeds limit_bytes",
            ));
        }

        let (_vcleanup, _vguard) = self.state.lock_vol(&req.volume_id).await;

        let st = self.state.clone();
        let vid = req.volume_id.clone();
        let req_bytes = cr.required_bytes;
        let persisted_cap = tokio::task::spawn_blocking(move || -> Result<i64, Status> {
            if !st.volume_exists(&vid) {
                return Err(Status::not_found(format!("volume '{}' not found", vid)));
            }
            let mut cap = req_bytes;
            if let Ok(meta_path) = st.paths.volume_meta_path(&vid) {
                if meta_path.exists() {
                    let mut meta = VolumeMeta::load(&meta_path).map_err(|e| {
                        Status::internal(format!("load .meta.json failed: {}", e))
                    })?;
                    match meta.capacity_bytes.cmp(&cap) {
                        std::cmp::Ordering::Greater => {
                            cap = meta.capacity_bytes;
                        }
                        std::cmp::Ordering::Less => {
                            meta.capacity_bytes = cap;
                            meta.save_atomic(&meta_path).map_err(|e| {
                                Status::internal(format!("save .meta.json failed: {}", e))
                            })?;
                        }
                        std::cmp::Ordering::Equal => {}
                    }
                }
            }
            Ok(cap)
        })
        .await
        .map_err(|e| Status::internal(format!("join error: {}", e)))??;

        let mut cap = persisted_cap;
        {
            let mut lims = self.state.volume_limits.write();
            if let Some(entry) = lims.get_mut(&req.volume_id) {
                if entry.2 > cap {
                    // CSI spec: expansion is idempotent when existing capacity already satisfies required_bytes
                    cap = entry.2;
                } else {
                    entry.2 = cap;
                }
            }
        }
        tracing::info!(
            vol_id = %req.volume_id,
            new_capacity = cap,
            "CSI ControllerExpandVolume"
        );
        Ok(Response::new(ControllerExpandVolumeResponse {
            capacity_bytes: cap,
            // Quota-driven FUSE volumes have no block-device resize step on nodes; returning
            // false lets csi-resizer commit PV & PVC status.capacity immediately (online,
            // offline, and across all RWX nodes without stalling on kubelet's 60s sync loop).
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
        if !self.state.is_valid_leader() {
            return Err(self.state.not_leader_status());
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
        let (eff_bytes, eff_inodes, granted_bytes, granted_inodes) = {
            let _alloc_guard = self.state.lease_alloc_lock.lock();
            let now = now_millis();
            let (cur_bytes, cur_inodes) = {
                let sum = self.state.summary.read();
                sum.volumes
                    .values()
                    .find(|v| v.vol_id == req.volume_id)
                    .map(|v| (v.logical_used, v.inodes_used))
                    .unwrap_or((0, 0))
            };
            let mut leased_b = 0i64;
            let mut leased_i = 0i64;
            for entry in self.state.leased_slices.iter() {
                if entry.key().0 == req.volume_id {
                    let g = entry.value();
                    leased_b = leased_b.saturating_add(g.live_bytes(now));
                    leased_i = leased_i.saturating_add(g.live_inodes(now));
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

            // Push each positive grant individually (prevents TTL refresh of older grants & 0-grant livelock!)
            if granted_bytes > 0 || granted_inodes > 0 {
                let key = (req.volume_id, req.node_id);
                let mut slot = self.state.leased_slices.entry(key).or_default();
                slot.prune_expired(now);
                if granted_bytes > 0 {
                    slot.byte_grants.push_back((granted_bytes, now));
                    slot.bytes_granted_at_ms = now;
                }
                if granted_inodes > 0 {
                    slot.inode_grants.push_back((granted_inodes, now));
                    slot.inodes_granted_at_ms = now;
                }
            }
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
        if !self.state.is_valid_leader() {
            return Err(self.state.not_leader_status());
        }
        let req = request.into_inner();
        if req.node_id.is_empty() || req.node_id.len() > 253 {
            return Err(Status::invalid_argument("invalid node_id"));
        }
        if req.mounted_volume_ids.len() > 4096 {
            return Err(Status::invalid_argument("too many mounted_volume_ids"));
        }
        let now = now_millis();
        let node_id = req.node_id;
        let candidates: Vec<String> = req
            .mounted_volume_ids
            .into_iter()
            .filter(|v| validate_vol_id(v).is_ok())
            .collect();
        let st_check = self.state.clone();
        let valid_vols: Vec<String> = tokio::task::spawn_blocking(move || {
            candidates
                .into_iter()
                .filter(|v| st_check.volume_exists(v))
                .collect()
        })
        .await
        .map_err(|e| Status::internal(format!("join error: {}", e)))?;

        let mounted_set: HashSet<String> = valid_vols.iter().cloned().collect();

        // Release tiering ownership & active mount tracking for any volumes this node unmounted
        self.state
            .tier_owners
            .retain(|vid, cur| cur.node_id != node_id || mounted_set.contains(vid));
        self.state.active_mounts.retain(|vid, nodes| {
            if !mounted_set.contains(vid) {
                nodes.remove(&node_id);
            }
            !nodes.is_empty()
        });

        let mut owned = Vec::new();
        for vol_id in mounted_set {
            // Record active mount heartbeat across ALL mounting nodes (protects RWX DeleteVolume)
            self.state
                .active_mounts
                .entry(vol_id.clone())
                .or_default()
                .insert(node_id.clone(), now);

            // Atomic entry-level check-and-claim eliminates dual-owner TOCTOU race
            let mut take = false;
            match self.state.tier_owners.entry(vol_id.clone()) {
                dashmap::mapref::entry::Entry::Occupied(mut occ) => {
                    let cur = occ.get_mut();
                    if cur.node_id == node_id
                        || now.saturating_sub(cur.last_seen_ms) > TIERING_OWNER_TTL_MS
                    {
                        cur.node_id = node_id.clone();
                        cur.last_seen_ms = now;
                        take = true;
                    }
                }
                dashmap::mapref::entry::Entry::Vacant(vac) => {
                    vac.insert(TierOwnerEntry {
                        node_id: node_id.clone(),
                        last_seen_ms: now,
                    });
                    take = true;
                }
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

    async fn check_volume_in_use(
        &self,
        request: Request<CheckVolumeInUseRequest>,
    ) -> Result<Response<CheckVolumeInUseResponse>, Status> {
        self.state.verify_internal_auth(&request)?;
        if !self.state.is_valid_leader() {
            return Err(self.state.not_leader_status());
        }
        let req = request.into_inner();
        validate_vol_id(&req.volume_id)
            .map_err(|e| Status::invalid_argument(format!("invalid volume_id: {}", e)))?;
        let leader_ready = self.state.is_leader_delete_ready();
        if let Some(node_id) = self.state.check_local_volume_in_use(&req.volume_id) {
            Ok(Response::new(CheckVolumeInUseResponse {
                in_use: true,
                mounted_node_id: node_id,
                leader_ready,
            }))
        } else {
            Ok(Response::new(CheckVolumeInUseResponse {
                in_use: false,
                mounted_node_id: String::new(),
                leader_ready,
            }))
        }
    }
}

async fn http_limit_middleware(
    sem: Arc<tokio::sync::Semaphore>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let Ok(_permit) = sem.try_acquire_owned() else {
        return (StatusCode::TOO_MANY_REQUESTS, "too many requests\n").into_response();
    };
    match tokio::time::timeout(Duration::from_secs(15), next.run(req)).await {
        Ok(resp) => resp,
        Err(_) => (StatusCode::REQUEST_TIMEOUT, "request timeout\n").into_response(),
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
    if cfg.internal_token.as_deref().unwrap_or("").is_empty() {
        tracing::warn!(
            "ARCIO_INTERNAL_TOKEN is unset; controller internal gRPC endpoints are unauthenticated"
        );
    }
    let state = ControllerState::new(paths.clone(), cfg.s3.clone(), cfg.internal_token.clone());

    let k8s_client = match kube::Client::try_default().await {
        Ok(c) => {
            state.has_k8s_ha.store(true, Ordering::Release);
            Some(c)
        }
        Err(e) => {
            tracing::warn!(
                error = %e,
                "running controller without K8s client; assuming standalone leader"
            );
            state.is_leader.store(true, Ordering::Release);
            None
        }
    };

    // 1a. K8s Lease leader election (dedicated task with 4s RPC timeout & 12s local validity deadline)
    let st_k8s = state.clone();
    let ns = cfg.namespace.clone();
    let pod = cfg.pod_name.clone();
    let adv_addr = cfg.advertise_addr.clone();
    let k8s_lease = k8s_client.clone();
    tokio::spawn(async move {
        let observer = Mutex::new(LeaseObserver::default());
        loop {
            if st_k8s.shutting_down.load(Ordering::Acquire) {
                break;
            }
            let was_leader = st_k8s.is_leader.load(Ordering::Acquire);
            let mut is_leader = was_leader;
            if let Some(ref c) = k8s_lease {
                let attempt_start = Instant::now();
                let res = tokio::time::timeout(
                    Duration::from_secs(4),
                    try_acquire_k8s_lease(
                        c,
                        &ns,
                        "arcio-controller-leader",
                        &pod,
                        adv_addr.as_deref(),
                        &observer,
                    ),
                )
                .await;
                if st_k8s.shutting_down.load(Ordering::Acquire) {
                    st_k8s.is_leader.store(false, Ordering::Release);
                    *st_k8s.lease_valid_until.lock() = None;
                    break;
                }
                match res {
                    Ok((leader, observed_leader_addr)) => {
                        is_leader = leader;
                        if leader {
                            *st_k8s.lease_valid_until.lock() =
                                Some(attempt_start + Duration::from_secs(LEASE_LOCAL_VALIDITY_SECS));
                            if !was_leader {
                                *st_k8s.leader_elected_at.lock() = Some(Instant::now());
                            }
                        } else {
                            *st_k8s.lease_valid_until.lock() = None;
                            *st_k8s.leader_elected_at.lock() = None;
                        }
                        st_k8s.is_leader.store(leader, Ordering::Release);
                        *st_k8s.leader_addr.write() = observed_leader_addr;
                    }
                    Err(_) => {
                        tracing::warn!("K8s Lease acquire/renew timed out after 4s; stepping down");
                        is_leader = false;
                        *st_k8s.lease_valid_until.lock() = None;
                        *st_k8s.leader_elected_at.lock() = None;
                        st_k8s.is_leader.store(false, Ordering::Release);
                    }
                }
            }
            let sleep_secs = if is_leader { 3 } else { 2 };
            tokio::time::sleep(Duration::from_secs(sleep_secs)).await;
        }
    });

    // 1b. Independent PVC/PV quota limit sync loop (5s on leader, 15s on standby for consistent /metrics)
    let st_lim = state.clone();
    let k8s_lim = k8s_client.clone();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(5));
        let mut standby_ticks = 0u32;
        loop {
            tick.tick().await;
            if st_lim.shutting_down.load(Ordering::Acquire) {
                break;
            }
            if let Some(ref c) = k8s_lim {
                if st_lim.is_valid_leader() {
                    standby_ticks = 0;
                    sync_pvc_limits_from_k8s(c, &st_lim).await;
                } else {
                    if standby_ticks % 3 == 0 {
                        sync_pvc_limits_from_k8s(c, &st_lim).await;
                    }
                    standby_ticks = standby_ticks.wrapping_add(1);
                }
            }
        }
    });

    // 2. 2-second Star Slot Aggregator loop (leader only, executed via spawn_blocking)
    let st_agg = state.clone();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(2));
        loop {
            tick.tick().await;
            if st_agg.shutting_down.load(Ordering::Acquire) {
                break;
            }
            if st_agg.is_valid_leader() {
                let st_run = st_agg.clone();
                match tokio::task::spawn_blocking(move || st_run.aggregate_slots()).await {
                    Ok(Err(e)) => tracing::debug!(error = %e, "slot aggregation warning"),
                    Err(e) => tracing::warn!(error = %e, "slot aggregation task panicked"),
                    Ok(Ok(())) => {}
                }
            }
        }
    });

    // 3. 60-second S3 Blob GC (with 2-phase grace) & `.vol_trash` Reaper loop (leader only)
    let st_gc = state.clone();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(60));
        loop {
            tick.tick().await;
            if st_gc.shutting_down.load(Ordering::Acquire) {
                break;
            }
            if !st_gc.is_valid_leader() {
                continue;
            }
            if let Some(ref s3) = st_gc.s3 {
                let _ = run_controller_blob_gc_with_grace(&st_gc.paths, s3, BLOB_GC_GRACE_SECS).await;
            }
            let _ = run_controller_vol_trash_reaper(&st_gc.paths, st_gc.s3.as_deref()).await;
        }
    });

    // 4. Prometheus, Healthz & Readiness HTTP server (bind synchronously so failures surface immediately)
    let st_http = state.clone();
    let st_ready = state.clone();
    let metrics_listener = tokio::net::TcpListener::bind(&cfg.metrics_addr).await?;
    tracing::info!(addr = %cfg.metrics_addr, "controller metrics server listening");
    tokio::spawn(async move {
        let http_sem = Arc::new(tokio::sync::Semaphore::new(64));
        let app = Router::new()
            .route("/healthz", get(|| async { "ok\n" }))
            .route(
                "/readyz",
                get(move || {
                    let s = st_ready.clone();
                    async move {
                        if s.is_valid_leader() {
                            (StatusCode::OK, "ready\n")
                        } else {
                            (StatusCode::SERVICE_UNAVAILABLE, "standby\n")
                        }
                    }
                }),
            )
            .route(
                "/metrics",
                get(move || {
                    let s = st_http.clone();
                    async move {
                        let is_leader = s.is_valid_leader();
                        let sum = if is_leader {
                            s.summary.read().clone()
                        } else {
                            let path = s.paths.cluster_summary_path();
                            tokio::task::spawn_blocking(move || {
                                ClusterSummary::read(&path).unwrap_or_default()
                            })
                            .await
                            .unwrap_or_default()
                        };
                        let lim = s.volume_limits.read().clone();
                        let mut out = format!(
                            "# TYPE arcio_controller_is_leader gauge\narcio_controller_is_leader {}\n",
                            if is_leader { 1 } else { 0 }
                        );
                        out.push_str(&render_controller_metrics(&sum, &lim));
                        out
                    }
                }),
            )
            .layer(axum::middleware::from_fn(move |req, next| {
                http_limit_middleware(http_sem.clone(), req, next)
            }));
        if let Err(e) = axum::serve(metrics_listener, app).await {
            tracing::error!(error = %e, "controller metrics server exited");
        }
    });

    // 5. Internal gRPC server (bind synchronously with concurrency & timeout limits)
    let st_int = state.clone();
    let internal_addr: std::net::SocketAddr = cfg.internal_addr.parse()?;
    let int_listener = tokio::net::TcpListener::bind(internal_addr).await?;
    let int_stream = tokio_stream::wrappers::TcpListenerStream::new(int_listener);
    tracing::info!(addr = %internal_addr, "controller internal gRPC listening");
    tokio::spawn(async move {
        if let Err(e) = tonic::transport::Server::builder()
            .concurrency_limit_per_connection(64)
            .timeout(Duration::from_secs(30))
            .add_service(ArcioInternalServer::new(ArcioInternalSvc { state: st_int }))
            .serve_with_incoming(int_stream)
            .await
        {
            tracing::error!(error = %e, "controller internal gRPC server exited");
        }
    });

    // 6. CSI Unix Domain Socket gRPC server with graceful SIGTERM/SIGINT Lease release
    let sock_path = cfg.endpoint.strip_prefix("unix://").unwrap_or(&cfg.endpoint);
    if let Some(parent) = std::path::Path::new(sock_path).parent() {
        std::fs::create_dir_all(parent)?;
    }
    let _ = std::fs::remove_file(sock_path);
    let uds = tokio::net::UnixListener::bind(sock_path)?;
    let _ = set_path_mode(std::path::Path::new(sock_path), 0o600);
    let uds_stream = tokio_stream::wrappers::UnixListenerStream::new(uds);
    tracing::info!(endpoint = %cfg.endpoint, "ArcIO CSI Controller listening");

    let st_sd = state.clone();
    let k8s_sd = k8s_client.clone();
    let ns_sd = cfg.namespace.clone();
    let pod_sd = cfg.pod_name.clone();
    tonic::transport::Server::builder()
        .concurrency_limit_per_connection(64)
        .timeout(Duration::from_secs(60))
        .add_service(IdentityServer::new(ArcioIdentity))
        .add_service(ControllerServer::new(ArcioControllerSvc { state }))
        .serve_with_incoming_shutdown(uds_stream, async move {
            wait_for_shutdown_signal().await;
            tracing::info!("controller received shutdown signal; releasing leader Lease");
            st_sd.shutting_down.store(true, Ordering::Release);
            st_sd.is_leader.store(false, Ordering::Release);
            *st_sd.lease_valid_until.lock() = None;
            if let Some(ref c) = k8s_sd {
                let _ = tokio::time::timeout(
                    Duration::from_secs(4),
                    release_k8s_lease(c, &ns_sd, "arcio-controller-leader", &pod_sd),
                )
                .await;
            }
        })
        .await?;
    Ok(())
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigterm = signal(SignalKind::terminate()).ok();
        let mut sigint = signal(SignalKind::interrupt()).ok();
        tokio::select! {
            _ = async {
                if let Some(ref mut s) = sigterm {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
            _ = async {
                if let Some(ref mut s) = sigint {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

async fn release_k8s_lease(
    client: &kube::Client,
    namespace: &str,
    lease_name: &str,
    holder: &str,
) {
    let leases: Api<Lease> = Api::namespaced(client.clone(), namespace);
    if let Ok(Some(mut lease)) = leases.get_opt(lease_name).await {
        let is_ours = lease
            .spec
            .as_ref()
            .and_then(|s| s.holder_identity.as_deref())
            == Some(holder);
        if is_ours {
            if let Some(spec) = lease.spec.as_mut() {
                spec.holder_identity = None;
                spec.lease_duration_seconds = Some(1);
            }
            if let Some(ann) = lease.metadata.annotations.as_mut() {
                ann.remove(LEADER_ADDR_ANNOTATION);
            }
            let _ = leases
                .replace(lease_name, &PostParams::default(), &lease)
                .await;
        }
    }
}

/// Safe K8s Lease leader election using optimistic concurrency (`create` / `replace` with `resourceVersion`)
/// and local monotonic clock expiry tracking (never steals leadership on API errors or clock skew).
/// Returns `(is_leader, observed_leader_addr)`.
async fn try_acquire_k8s_lease(
    client: &kube::Client,
    namespace: &str,
    lease_name: &str,
    holder: &str,
    advertise_addr: Option<&str>,
    observer: &Mutex<LeaseObserver>,
) -> (bool, Option<String>) {
    let leases: Api<Lease> = Api::namespaced(client.clone(), namespace);
    let existing = match leases.get_opt(lease_name).await {
        Ok(opt) => opt,
        Err(e) => {
            tracing::warn!(error = %e, "K8s Lease GET failed; stepping down until APIServer recovers");
            return (false, None);
        }
    };

    let now_utc = chrono::Utc::now();
    let lease_dur_secs: i32 = 15;

    match existing {
        None => {
            let mut annotations = serde_json::Map::new();
            if let Some(addr) = advertise_addr.filter(|s| !s.is_empty()) {
                annotations.insert(
                    LEADER_ADDR_ANNOTATION.to_string(),
                    serde_json::Value::String(addr.to_string()),
                );
            }
            let new_lease: Lease = match serde_json::from_value(serde_json::json!({
                "apiVersion": "coordination.k8s.io/v1",
                "kind": "Lease",
                "metadata": {
                    "name": lease_name,
                    "namespace": namespace,
                    "annotations": annotations,
                },
                "spec": {
                    "holderIdentity": holder,
                    "leaseDurationSeconds": lease_dur_secs,
                    "renewTime": now_utc.to_rfc3339_opts(chrono::SecondsFormat::Micros, true),
                }
            })) {
                Ok(l) => l,
                Err(_) => return (false, None),
            };
            // Atomic create: 409 Conflict guarantees at most one winner
            if leases
                .create(&PostParams::default(), &new_lease)
                .await
                .is_ok()
            {
                (true, advertise_addr.map(|s| s.to_string()))
            } else {
                (false, None)
            }
        }
        Some(mut lease) => {
            let cur_holder = lease
                .spec
                .as_ref()
                .and_then(|s| s.holder_identity.clone());
            let cur_rv = lease.metadata.resource_version.clone();
            let observed_addr = lease
                .metadata
                .annotations
                .as_ref()
                .and_then(|a| a.get(LEADER_ADDR_ANNOTATION))
                .cloned()
                .filter(|s| !s.is_empty());
            let dur = lease
                .spec
                .as_ref()
                .and_then(|s| s.lease_duration_seconds)
                .unwrap_or(lease_dur_secs)
                .max(5) as u64;

            let can_acquire = if cur_holder
                .as_deref()
                .map(|h| h.is_empty() || h == holder)
                .unwrap_or(true)
            {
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
                return (false, observed_addr);
            }

            let renew_micro = k8s_openapi::apimachinery::pkg::apis::meta::v1::MicroTime(now_utc);
            let spec = lease.spec.get_or_insert_with(Default::default);
            spec.holder_identity = Some(holder.to_string());
            spec.lease_duration_seconds = Some(lease_dur_secs);
            spec.renew_time = Some(renew_micro);
            if let Some(addr) = advertise_addr.filter(|s| !s.is_empty()) {
                lease
                    .metadata
                    .annotations
                    .get_or_insert_with(Default::default)
                    .insert(LEADER_ADDR_ANNOTATION.to_string(), addr.to_string());
            } else if let Some(ann) = lease.metadata.annotations.as_mut() {
                ann.remove(LEADER_ADDR_ANNOTATION);
            }

            // Optimistic concurrency CAS via resourceVersion preserved on `lease.metadata`
            if leases
                .replace(lease_name, &PostParams::default(), &lease)
                .await
                .is_ok()
            {
                (true, advertise_addr.map(|s| s.to_string()))
            } else {
                (false, observed_addr)
            }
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
                volume_capabilities: vec![VolumeCapability {
                    access_type: Some(volume_capability::AccessType::Mount(
                        volume_capability::MountVolume::default(),
                    )),
                    access_mode: None,
                }],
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

    #[test]
    fn test_aggregate_slots_preserves_node_prefix_and_skips_deleted_volumes() {
        use arcio_common::{NodeSlotWriter, PvcStatDelta};
        let dir = std::env::temp_dir().join(format!("arcio_agg_node_name_{}", Uuid::new_v4()));
        let paths = PoolPaths::new(&dir);
        paths.ensure_base_dirs().unwrap();

        let vol_id = "vol-live".to_string();
        std::fs::create_dir_all(paths.volume_data_dir(&vol_id).unwrap()).unwrap();
        let meta = VolumeMeta::new(
            vol_id.clone(),
            "default".into(),
            "pvc".into(),
            "pv".into(),
            7,
            "arcio/".into(),
        );
        meta.save_atomic(&paths.volume_meta_path(&vol_id).unwrap())
            .unwrap();
        let live_key = hex::encode(meta.vol_uuid);
        let ghost_uuid = *Uuid::new_v4().as_bytes();
        let ghost_key = hex::encode(ghost_uuid);

        // Node name starts with "node-" (must NOT be mangled to "-01" by trim_start_matches!)
        let mut writer = NodeSlotWriter::new(paths.node_slot_path("node-01"));
        writer
            .write_frame(&[
                PvcStatDelta {
                    vol_uuid: meta.vol_uuid,
                    logical_delta: 4096,
                    flash_delta: 4096,
                    ..Default::default()
                },
                PvcStatDelta {
                    vol_uuid: ghost_uuid,
                    logical_delta: 9999,
                    ..Default::default()
                },
            ])
            .unwrap();

        let state = ControllerState::new(paths, None, None);
        state.aggregate_slots().unwrap();
        let sum = state.summary.read();
        assert_eq!(sum.node_seqs.get("node-01"), Some(&1));
        assert!(sum.volumes.contains_key(&live_key));
        assert!(!sum.volumes.contains_key(&ghost_key));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_allocate_quota_slice_zero_grant_does_not_refresh_ttl_and_rwx_delete_guard() {
        let dir = std::env::temp_dir().join(format!("arcio_zero_ttl_{}", Uuid::new_v4()));
        let paths = PoolPaths::new(&dir);
        let state = ControllerState::new(paths.clone(), None, Some("tok".into()));
        state.is_leader.store(true, Ordering::Release);
        std::fs::create_dir_all(paths.volume_data_dir("vol-rwx").unwrap()).unwrap();
        state.volume_limits.write().insert(
            "vol-rwx".into(),
            ("default".into(), "pvc".into(), 1000, 500, 100),
        );
        let int_svc = ArcioInternalSvc {
            state: state.clone(),
        };
        let ctrl_svc = ArcioControllerSvc {
            state: state.clone(),
        };

        // 1. Grant full 1000 bytes to node-1
        let mut req1 = Request::new(AllocateQuotaSliceRequest {
            volume_id: "vol-rwx".into(),
            node_id: "node-1".into(),
            requested_bytes: 1000,
            requested_inodes: 0,
        });
        req1.metadata_mut()
            .insert(INTERNAL_TOKEN_HEADER, "tok".parse().unwrap());
        let r1 = int_svc.allocate_quota_slice(req1).await.unwrap().into_inner();
        assert_eq!(r1.granted_bytes, 1000);
        let first_ts = state
            .leased_slices
            .get(&("vol-rwx".into(), "node-1".into()))
            .unwrap()
            .bytes_granted_at_ms;

        tokio::time::sleep(Duration::from_millis(15)).await;
        // 2. Retry when quota is full -> granted_bytes == 0 -> MUST NOT refresh bytes_granted_at_ms
        let mut req2 = Request::new(AllocateQuotaSliceRequest {
            volume_id: "vol-rwx".into(),
            node_id: "node-1".into(),
            requested_bytes: 100,
            requested_inodes: 0,
        });
        req2.metadata_mut()
            .insert(INTERNAL_TOKEN_HEADER, "tok".parse().unwrap());
        let r2 = int_svc.allocate_quota_slice(req2).await.unwrap().into_inner();
        assert_eq!(r2.granted_bytes, 0);
        assert!(r2.quota_exhausted);
        let second_ts = state
            .leased_slices
            .get(&("vol-rwx".into(), "node-1".into()))
            .unwrap()
            .bytes_granted_at_ms;
        assert_eq!(first_ts, second_ts);

        // 3. Multi-node RWX DeleteVolume guard: node-1 claims owner, node-2 also mounts;
        //    even after node-1 unmounts, node-2 still blocks DeleteVolume!
        for n in ["node-1", "node-2"] {
            let mut r = Request::new(ClaimTieringOwnershipRequest {
                node_id: n.into(),
                mounted_volume_ids: vec!["vol-rwx".into()],
            });
            r.metadata_mut()
                .insert(INTERNAL_TOKEN_HEADER, "tok".parse().unwrap());
            int_svc.claim_tiering_ownership(r).await.unwrap();
        }
        // node-1 unmounts -> sends empty mounted list -> releases tier_owner
        let mut r_unmount1 = Request::new(ClaimTieringOwnershipRequest {
            node_id: "node-1".into(),
            mounted_volume_ids: vec![],
        });
        r_unmount1
            .metadata_mut()
            .insert(INTERNAL_TOKEN_HEADER, "tok".parse().unwrap());
        int_svc.claim_tiering_ownership(r_unmount1).await.unwrap();
        assert!(!state.tier_owners.contains_key("vol-rwx"));
        // node-2 still mounted -> DeleteVolume MUST still fail with FailedPrecondition!
        let err = ctrl_svc
            .delete_volume(Request::new(DeleteVolumeRequest {
                volume_id: "vol-rwx".into(),
                secrets: HashMap::new(),
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);

        // Once node-2 also unmounts, DeleteVolume succeeds and cleans up vol_op_locks (no map leak)
        let mut r_unmount2 = Request::new(ClaimTieringOwnershipRequest {
            node_id: "node-2".into(),
            mounted_volume_ids: vec![],
        });
        r_unmount2
            .metadata_mut()
            .insert(INTERNAL_TOKEN_HEADER, "tok".parse().unwrap());
        int_svc.claim_tiering_ownership(r_unmount2).await.unwrap();
        ctrl_svc
            .delete_volume(Request::new(DeleteVolumeRequest {
                volume_id: "vol-rwx".into(),
                secrets: HashMap::new(),
            }))
            .await
            .unwrap();
        assert!(!state.vol_op_locks.contains_key("vol-rwx"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_standby_controller_returns_leader_redirect_header() {
        let dir = std::env::temp_dir().join(format!("arcio_leader_redir_{}", Uuid::new_v4()));
        let paths = PoolPaths::new(&dir);
        let state = ControllerState::new(paths, None, Some("tok".into()));
        state.is_leader.store(false, Ordering::Release);
        *state.leader_addr.write() = Some("10.244.1.25:9107".into());
        let svc = ArcioInternalSvc { state };

        let mut req = Request::new(AllocateQuotaSliceRequest {
            volume_id: "vol-1".into(),
            node_id: "node-1".into(),
            requested_bytes: 1024,
            requested_inodes: 1,
        });
        req.metadata_mut()
            .insert(INTERNAL_TOKEN_HEADER, "tok".parse().unwrap());
        let status = svc.allocate_quota_slice(req).await.unwrap_err();
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        assert_eq!(
            status
                .metadata()
                .get(LEADER_ADDR_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some("10.244.1.25:9107")
        );

        let mut claim = Request::new(ClaimTieringOwnershipRequest {
            node_id: "node-1".into(),
            mounted_volume_ids: vec![],
        });
        claim
            .metadata_mut()
            .insert(INTERNAL_TOKEN_HEADER, "tok".parse().unwrap());
        let status2 = svc.claim_tiering_ownership(claim).await.unwrap_err();
        assert_eq!(status2.code(), tonic::Code::FailedPrecondition);
        assert_eq!(
            status2
                .metadata()
                .get(LEADER_ADDR_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some("10.244.1.25:9107")
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_quota_slice_absorbed_delta_deduction_expand_persistence_and_check_in_use() {
        use arcio_common::{NodeSlotWriter, PvcStatDelta};
        let dir = std::env::temp_dir().join(format!("arcio_ctrl_audit_{}", Uuid::new_v4()));
        let paths = PoolPaths::new(&dir);
        paths.ensure_base_dirs().unwrap();
        let state = ControllerState::new(paths.clone(), None, Some("tok".into()));
        state.is_leader.store(true, Ordering::Release);

        let ctrl_svc = ArcioControllerSvc {
            state: state.clone(),
        };
        let int_svc = ArcioInternalSvc {
            state: state.clone(),
        };

        // 1. CreateVolume persists capacity_bytes & ControllerExpandVolume updates .meta.json (controller-side quota expansion)
        let mount_cap = VolumeCapability {
            access_type: Some(volume_capability::AccessType::Mount(
                volume_capability::MountVolume::default(),
            )),
            access_mode: None,
        };
        let mut params = HashMap::new();
        params.insert("csi.storage.k8s.io/pvc/namespace".into(), "ns1".into());
        params.insert("csi.storage.k8s.io/pvc/name".into(), "pvc1".into());
        params.insert("csi.storage.k8s.io/pv/name".into(), "pv1".into());
        let cv = ctrl_svc
            .create_volume(Request::new(CreateVolumeRequest {
                name: "pv1".into(),
                capacity_range: Some(CapacityRange {
                    required_bytes: 1000,
                    limit_bytes: 0,
                }),
                volume_capabilities: vec![mount_cap],
                parameters: params,
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner()
            .volume
            .unwrap();
        let vol_id = cv.volume_id;
        let meta = VolumeMeta::load(&paths.volume_meta_path(&vol_id).unwrap()).unwrap();
        assert_eq!(meta.capacity_bytes, 1000);

        let exp = ctrl_svc
            .controller_expand_volume(Request::new(ControllerExpandVolumeRequest {
                volume_id: vol_id.clone(),
                capacity_range: Some(CapacityRange {
                    required_bytes: 2000,
                    limit_bytes: 0,
                }),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(exp.capacity_bytes, 2000);
        assert!(!exp.node_expansion_required);
        let meta2 = VolumeMeta::load(&paths.volume_meta_path(&vol_id).unwrap()).unwrap();
        assert_eq!(meta2.capacity_bytes, 2000);

        // 2. AllocateQuotaSlice + aggregate_slots deducts absorbed node delta (zero double-count!)
        state.volume_limits.write().insert(
            vol_id.clone(),
            ("ns1".into(), "pvc1".into(), 2000, 1000, 100),
        );
        let mut req1 = Request::new(AllocateQuotaSliceRequest {
            volume_id: vol_id.clone(),
            node_id: "node-1".into(),
            requested_bytes: 1000,
            requested_inodes: 0,
        });
        req1.metadata_mut()
            .insert(INTERNAL_TOKEN_HEADER, "tok".parse().unwrap());
        let r1 = int_svc.allocate_quota_slice(req1).await.unwrap().into_inner();
        assert_eq!(r1.granted_bytes, 1000);

        // Node writes the 1000 bytes and flushes slot -> aggregate_slots folds +1000 AND deducts 1000 from lease!
        let mut writer = NodeSlotWriter::new(paths.node_slot_path("node-1"));
        writer
            .write_frame(&[PvcStatDelta {
                vol_uuid: meta.vol_uuid,
                logical_delta: 1000,
                flash_delta: 1000,
                ..Default::default()
            }])
            .unwrap();
        state.aggregate_slots().unwrap();

        // Remaining 1000 bytes must be immediately grantable (NOT blocked by 10s double-count!)
        let mut req2 = Request::new(AllocateQuotaSliceRequest {
            volume_id: vol_id.clone(),
            node_id: "node-1".into(),
            requested_bytes: 1000,
            requested_inodes: 0,
        });
        req2.metadata_mut()
            .insert(INTERNAL_TOKEN_HEADER, "tok".parse().unwrap());
        let r2 = int_svc.allocate_quota_slice(req2).await.unwrap().into_inner();
        assert_eq!(r2.granted_bytes, 1000);

        // 3. CheckVolumeInUse RPC reflects active mount heartbeat cleanly
        let mut claim = Request::new(ClaimTieringOwnershipRequest {
            node_id: "node-1".into(),
            mounted_volume_ids: vec![vol_id.clone()],
        });
        claim
            .metadata_mut()
            .insert(INTERNAL_TOKEN_HEADER, "tok".parse().unwrap());
        int_svc.claim_tiering_ownership(claim).await.unwrap();

        let mut chk = Request::new(CheckVolumeInUseRequest {
            volume_id: vol_id.clone(),
        });
        chk.metadata_mut()
            .insert(INTERNAL_TOKEN_HEADER, "tok".parse().unwrap());
        let chk_resp = int_svc.check_volume_in_use(chk).await.unwrap().into_inner();
        assert!(chk_resp.in_use);
        assert_eq!(chk_resp.mounted_node_id, "node-1");
        assert!(chk_resp.leader_ready);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
