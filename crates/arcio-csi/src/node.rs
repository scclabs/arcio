use crate::arcio_proto::arcio_internal_client::ArcioInternalClient;
use crate::arcio_proto::{AllocateQuotaSliceRequest, ClaimTieringOwnershipRequest};
use crate::controller::{ct_eq, ArcioIdentity, INTERNAL_TOKEN_HEADER, LEADER_ADDR_HEADER};
use crate::csi_proto::identity_server::IdentityServer;
use crate::csi_proto::node_server::{Node, NodeServer};
use crate::csi_proto::*;
use crate::metrics::render_node_metrics;
use crate::tiering::{
    run_volume_tiering_pass_cancellable, run_volume_trash_ttl_reaper,
    run_volume_warmup_cancellable,
};
use anyhow::Result;
use arcio_common::{
    parse_k8s_quantity, read_node_slot_frame, sanitize_name, set_path_mode,
    validate_relative_subpath, validate_vol_id, ClusterSummary, NodeSlotWriter, PoolPaths,
    PvcStatDelta, QuotaSyncUpdate, VolumeMeta, VolumePolicy,
};
use arcio_fuse::{
    sys, ArcFs, FuseMountConfig, FuseSession, HandoffFdPins, HandoffPayload, QuotaLeaseCallback,
    SlowTraceEntry,
};
use arcio_s3::{ColdCache, S3Client};
use axum::extract::{Path as AxumPath, Query, State as AxumState};
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use dashmap::{DashMap, DashSet};
use k8s_openapi::api::core::v1::PersistentVolumeClaim;
use kube::Api;
use parking_lot::Mutex;
use serde::Deserialize;
use std::collections::{HashMap, HashSet, VecDeque};
use std::ffi::CString;
use std::fs::File;
use std::io::{Read, Write};
use std::os::unix::io::{AsRawFd, FromRawFd, IntoRawFd, OwnedFd, RawFd};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tonic::transport::{Channel, Endpoint};
use tonic::{Request, Response, Status};

type DeltaTuple = (i64, i64, i64, i64, i64);
type SentSnapEntry = (u64, HashMap<String, DeltaTuple>);
type MountedRefreshEntry = (String, String, String, HashMap<String, String>, bool, i64);

/// Fits safely inside Linux `SCM_MAX_FD` (253) with room for the optional `memfd` handoff payload.
const MAX_VOLUMES_PER_NODE: i64 = 250;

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
    pub kubelet_dir: PathBuf,
    pub handoff_sock: PathBuf,
    pub worker_threads: usize,
    pub ram_cache_mb: usize,
    pub nvme_l2_dir: Option<PathBuf>,
    pub nvme_l2_gb: u64,
    pub writebuf_enabled: bool,
    pub s3: Option<Arc<S3Client>>,
}

pub struct MountedVolume {
    session: Mutex<FuseSession>,
    fs: Arc<ArcFs>,
    staging_path: PathBuf,
    sc_params: HashMap<String, String>,
    /// Set to `true` on `NodeUnstageVolume` or SCM_RIGHTS handoff to cancel background tiering/warmup
    cancel: Arc<AtomicBool>,
}

pub struct NodeState {
    pub cfg: NodeConfig,
    pub paths: PoolPaths,
    pub cache: Arc<ColdCache>,
    pub mounts: DashMap<String, Arc<MountedVolume>>,
    /// Active bind-mounted Pod targets per volume_id
    published_targets: DashMap<String, HashSet<PathBuf>>,
    /// Per-volume async mutex serializing concurrent NodeStageVolume / NodeUnstageVolume / NodePublishVolume
    stage_locks: DashMap<String, Arc<tokio::sync::Mutex<()>>>,
    /// Persisted deltas loaded from node_<name>.slot or unstaged volumes: uuid -> (delta, written_at_seq)
    persisted_deltas: Mutex<HashMap<[u8; 16], (PvcStatDelta, u64)>>,
    /// Latest slot sequence number written by this daemon (initialized from persisted slot)
    current_slot_seq: AtomicU64,
    /// Set to `true` after successful SCM_RIGHTS handoff to successor Pod (halts background writers/samplers)
    pub handed_off: AtomicBool,
    /// Coordinates CSI mount/unmount against SCM_RIGHTS handoff draining
    handoff_lock: tokio::sync::RwLock<()>,
    /// Single-flight deduplication for concurrent warmup triggers per (vol_id, subpath)
    active_warmups: DashSet<(String, String)>,
    /// Single-flight deduplication for background tiering passes per volume
    active_tiering: DashSet<String>,
    /// Reused HTTP/2 gRPC channel to controller internal endpoint
    ctrl_channel: tokio::sync::Mutex<Option<Channel>>,
    /// Cached direct Leader Pod `ip:port` learned from `x-arcio-leader` Standby redirect metadata
    ctrl_leader_addr: Mutex<Option<String>>,
    pub owned_tier_vols: Mutex<HashSet<String>>,
    pub k8s: Option<kube::Client>,
    pub rt: tokio::runtime::Handle,
}

impl NodeState {
    pub async fn new(mut cfg: NodeConfig) -> Result<Arc<Self>> {
        cfg.worker_threads = cfg.worker_threads.max(1);
        let paths = PoolPaths::new(&cfg.flash_root);
        paths.ensure_base_dirs()?;
        let cache = Arc::new(ColdCache::new(
            cfg.ram_cache_mb.saturating_mul(1024 * 1024),
            30,
            cfg.nvme_l2_dir.clone(),
            cfg.nvme_l2_gb.saturating_mul(1024 * 1024 * 1024),
        ));
        let k8s = kube::Client::try_default().await.ok();

        // Load previously persisted node slot deltas so a daemon crash/restart NEVER resets quota to 0
        let slot_path = paths.node_slot_path(&cfg.node_name);
        let mut initial_persisted = HashMap::new();
        let mut persisted_slot_seq = 0u64;
        if let Ok((hdr, entries)) = read_node_slot_frame(&slot_path) {
            persisted_slot_seq = hdr.seq_no;
            for e in entries {
                initial_persisted.insert(e.vol_uuid, (e, persisted_slot_seq));
            }
        }

        Ok(Arc::new(Self {
            cfg,
            paths,
            cache,
            mounts: DashMap::new(),
            published_targets: DashMap::new(),
            stage_locks: DashMap::new(),
            persisted_deltas: Mutex::new(initial_persisted),
            current_slot_seq: AtomicU64::new(persisted_slot_seq),
            handed_off: AtomicBool::new(false),
            handoff_lock: tokio::sync::RwLock::new(()),
            active_warmups: DashSet::new(),
            active_tiering: DashSet::new(),
            ctrl_channel: tokio::sync::Mutex::new(None),
            ctrl_leader_addr: Mutex::new(None),
            owned_tier_vols: Mutex::new(HashSet::new()),
            k8s,
            rt: tokio::runtime::Handle::current(),
        }))
    }

    fn configured_ctrl_port(&self) -> Option<u16> {
        let raw = self.cfg.controller_internal_addr.trim();
        let host_port = raw
            .strip_prefix("http://")
            .or_else(|| raw.strip_prefix("https://"))
            .unwrap_or(raw)
            .split('/')
            .next()?;
        host_port.rsplit_once(':')?.1.parse::<u16>().ok()
    }

    fn apply_leader_redirect(&self, status: &Status) {
        if status.code() == tonic::Code::FailedPrecondition {
            if let Some(val) = status.metadata().get(LEADER_ADDR_HEADER) {
                if let Ok(s) = val.to_str() {
                    if let Ok(sock) = s.trim().parse::<std::net::SocketAddr>() {
                        let expected_port = self.configured_ctrl_port();
                        if expected_port.is_none() || expected_port == Some(sock.port()) {
                            *self.ctrl_leader_addr.lock() = Some(sock.to_string());
                            return;
                        }
                    }
                }
            }
        }
        *self.ctrl_leader_addr.lock() = None;
    }

    async fn get_ctrl_channel(&self) -> Option<Channel> {
        if self.cfg.controller_internal_addr.is_empty() {
            return None;
        }
        {
            let guard = self.ctrl_channel.lock().await;
            if let Some(ref ch) = *guard {
                return Some(ch.clone());
            }
        }
        let directed = self.ctrl_leader_addr.lock().clone();
        let target = directed.as_deref().unwrap_or(&self.cfg.controller_internal_addr);
        let endpoint_url = if target.starts_with("http://") || target.starts_with("https://") {
            target.to_string()
        } else {
            format!("http://{}", target)
        };
        let ep = Endpoint::from_shared(endpoint_url).ok()?;
        let ch = match ep
            .connect_timeout(Duration::from_secs(2))
            .timeout(Duration::from_secs(5))
            .connect()
            .await
        {
            Ok(ch) => ch,
            Err(_) => {
                if directed.is_some() {
                    *self.ctrl_leader_addr.lock() = None;
                }
                return None;
            }
        };
        let mut guard = self.ctrl_channel.lock().await;
        *guard = Some(ch.clone());
        Some(ch)
    }

    async fn reset_ctrl_channel(&self) {
        *self.ctrl_channel.lock().await = None;
    }

    fn volume_stage_lock(&self, vol_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.stage_locks
            .entry(vol_id.to_string())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }

    fn make_quota_lease_cb(self: &Arc<Self>) -> Option<QuotaLeaseCallback> {
        if self.cfg.controller_internal_addr.is_empty() {
            return None;
        }
        let st = Arc::downgrade(self);
        Some(Arc::new(move |vol_id, req_bytes, req_inodes| {
            let st_weak = st.clone();
            Box::pin(async move {
                let Some(state) = st_weak.upgrade() else {
                    return (0, 0);
                };
                // Retry across brief Controller Leader failover / standby hits with short backoff
                for &delay_ms in &[50u64, 150, 300, 0] {
                    let Some(ch) = state.get_ctrl_channel().await else {
                        if delay_ms > 0 {
                            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                            continue;
                        }
                        return (0, 0);
                    };
                    let mut cli = ArcioInternalClient::new(ch);
                    let mut req = Request::new(AllocateQuotaSliceRequest {
                        volume_id: vol_id.clone(),
                        node_id: state.cfg.node_name.clone(),
                        requested_bytes: req_bytes,
                        requested_inodes: req_inodes,
                    });
                    if let Some(ref t) = state.cfg.internal_token {
                        if let Ok(mv) = t.parse() {
                            req.metadata_mut().insert(INTERNAL_TOKEN_HEADER, mv);
                        }
                    }
                    match cli.allocate_quota_slice(req).await {
                        Ok(resp) => {
                            let r = resp.into_inner();
                            return (r.granted_bytes, r.granted_inodes);
                        }
                        Err(status) => {
                            if matches!(
                                status.code(),
                                tonic::Code::FailedPrecondition
                                    | tonic::Code::Unavailable
                                    | tonic::Code::Unknown
                                    | tonic::Code::DeadlineExceeded
                            ) {
                                state.apply_leader_redirect(&status);
                                state.reset_ctrl_channel().await;
                                if delay_ms > 0 {
                                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                                    continue;
                                }
                            }
                            return (0, 0);
                        }
                    }
                }
                (0, 0)
            })
        }))
    }

    async fn report_mounted_volumes(&self, mounted_vols: Vec<String>) -> Option<HashSet<String>> {
        if self.cfg.controller_internal_addr.is_empty() {
            return None;
        }
        for &delay_ms in &[50u64, 150, 300, 0] {
            let Some(ch) = self.get_ctrl_channel().await else {
                if delay_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                    continue;
                }
                break;
            };
            let mut cli = ArcioInternalClient::new(ch);
            let mut req = Request::new(ClaimTieringOwnershipRequest {
                node_id: self.cfg.node_name.clone(),
                mounted_volume_ids: mounted_vols.clone(),
            });
            if let Some(ref tok) = self.cfg.internal_token {
                if let Ok(mv) = tok.parse() {
                    req.metadata_mut().insert(INTERNAL_TOKEN_HEADER, mv);
                }
            }
            match cli.claim_tiering_ownership(req).await {
                Ok(r) => {
                    return Some(r.into_inner().owned_volume_ids.into_iter().collect());
                }
                Err(status) => {
                    if matches!(
                        status.code(),
                        tonic::Code::FailedPrecondition
                            | tonic::Code::Unavailable
                            | tonic::Code::Unknown
                            | tonic::Code::DeadlineExceeded
                    ) {
                        self.apply_leader_redirect(&status);
                        self.reset_ctrl_channel().await;
                        if delay_ms > 0 {
                            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                            continue;
                        }
                    }
                    break;
                }
            }
        }
        None
    }

    async fn fetch_pvc_annotations(
        &self,
        ns: &str,
        pvc_name: &str,
    ) -> Result<(i64, HashMap<String, String>)> {
        let Some(ref client) = self.k8s else {
            anyhow::bail!("k8s client unavailable");
        };
        let api: Api<PersistentVolumeClaim> = Api::namespaced(client.clone(), ns);
        let pvc = tokio::time::timeout(Duration::from_secs(3), api.get(pvc_name))
            .await
            .map_err(|_| anyhow::anyhow!("K8s PVC get timed out after 3s"))??;
        let cap = extract_pvc_capacity_bytes(&pvc);
        let ann: HashMap<String, String> = pvc
            .metadata
            .annotations
            .map(|b| b.into_iter().collect())
            .unwrap_or_default();
        Ok((cap, ann))
    }

    /// Returns `Ok(true)` if warmup was started, `Ok(false)` if one is already running for `(vol_id, subpath)`
    /// or the per-volume concurrency cap (8) is reached.
    /// Returns `Err` on invalid `vol_id` / `subpath` or if the volume is not mounted on this node.
    fn spawn_warmup_trigger(
        self: &Arc<Self>,
        vol_id: String,
        subpath: String,
        to_flash: bool,
    ) -> Result<bool, StatusCode> {
        if validate_vol_id(&vol_id).is_err() {
            return Err(StatusCode::BAD_REQUEST);
        }
        let Ok(clean) = validate_relative_subpath(&subpath) else {
            return Err(StatusCode::BAD_REQUEST);
        };
        let clean_str = clean.to_string_lossy().into_owned();
        let Some(mv) = self.mounts.get(&vol_id) else {
            return Err(StatusCode::NOT_FOUND);
        };
        let fs = mv.fs.clone();
        let cancel = mv.cancel.clone();
        drop(mv);
        let key = (vol_id.clone(), clean_str.clone());
        if self.active_warmups.contains(&key) {
            return Ok(false);
        }
        let active_for_vol = self
            .active_warmups
            .iter()
            .filter(|e| e.key().0 == vol_id)
            .count();
        if active_for_vol >= 8 {
            return Ok(false);
        }
        if !self.active_warmups.insert(key.clone()) {
            return Ok(false);
        }
        let st = self.clone();
        self.rt.spawn(async move {
            let res = run_volume_warmup_cancellable(fs, &clean_str, to_flash, &cancel).await;
            st.active_warmups.remove(&key);
            match res {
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
        Ok(true)
    }

    /// Seed initial `ClusterSummary` totals into a newly staged or handed-off `ArcFs`.
    fn seed_summary_on_mount(
        &self,
        fs: &Arc<ArcFs>,
        restored_pd: Option<(PvcStatDelta, u64)>,
    ) {
        let sum_opt = ClusterSummary::read(&self.paths.cluster_summary_path()).ok();
        self.seed_summary_on_mount_with(fs, restored_pd, sum_opt.as_ref());
    }

    fn seed_summary_on_mount_with(
        &self,
        fs: &Arc<ArcFs>,
        restored_pd: Option<(PvcStatDelta, u64)>,
        sum_opt: Option<&ClusterSummary>,
    ) {
        let key = hex::encode(fs.vol_meta.vol_uuid);
        let Some(ent) = sum_opt.and_then(|s| s.volumes.get(&key)) else {
            return;
        };
        let sanitized_node = sanitize_name(&self.cfg.node_name);
        let sum_node_seq = sum_opt
            .and_then(|s| s.node_seqs.get(&sanitized_node).copied())
            .unwrap_or(0);
        let (al, af, as3, at, ai) = match restored_pd {
            Some((pd, entry_seq)) if entry_seq > 0 && sum_node_seq >= entry_seq => (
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
            has_at_local: true,
        });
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
        let _ = stream.set_read_timeout(Some(Duration::from_secs(60)));
        let _ = stream.set_write_timeout(Some(Duration::from_secs(15)));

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

        // Support BOTH V2/V3 multi-batch framed SCM_RIGHTS ("MEMFD_V2") and legacy V1 ("MEMFD" / inline JSON)
        let (payload, mut all_fds): (HandoffPayload, Vec<Option<OwnedFd>>) = if raw == b"MEMFD_V2" {
            if owned_fds.is_empty() {
                return false;
            }
            let memfd = owned_fds.remove(0);
            let mut mf = File::from(memfd);
            let mut buf = Vec::new();
            if mf.read_to_end(&mut buf).is_err() {
                return false;
            }
            let Ok(p) = serde_json::from_slice::<HandoffPayload>(&buf) else {
                return false;
            };
            let Ok(batched_fds) = sys::recv_handoff_fd_batches(stream.as_raw_fd(), p.total_fds)
            else {
                tracing::warn!(
                    expected_fds = p.total_fds,
                    "failed to receive V2 SCM_RIGHTS FD batches"
                );
                return false;
            };
            (p, batched_fds.into_iter().map(Some).collect())
        } else {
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
            let Ok(p) = serde_json::from_slice::<HandoffPayload>(&payload_bytes) else {
                return false;
            };
            if p.mounts.len() != owned_fds.len() {
                tracing::warn!(
                    mounts = p.mounts.len(),
                    fds = owned_fds.len(),
                    "legacy SCM_RIGHTS handoff fd count mismatch"
                );
                return false;
            }
            (p, owned_fds.into_iter().map(Some).collect())
        };

        let use_two_phase_commit = payload.protocol_version >= 3;
        // Read ClusterSummary ONCE before rebuilding all mounts (eliminates O(N) GPFS reads during handoff!)
        let initial_sum = ClusterSummary::read(&self.paths.cluster_summary_path()).ok();

        // Phase 1: rebuild all ArcFs instances & restore open FDs/dirs/locks BEFORE touching any
        // /dev/fuse fd so a partial failure leaves the predecessor able to resume without split-brain.
        let mut prepared = Vec::with_capacity(payload.mounts.len());
        let state_c = self.clone();
        for (mount_idx, m) in payload.mounts.into_iter().enumerate() {
            let master_idx = m.master_fd_idx.unwrap_or(mount_idx);
            let Some(fd_owned) = all_fds.get_mut(master_idx).and_then(|s| s.take()) else {
                tracing::error!(
                    vol_id = %m.vol_id,
                    master_idx,
                    "aborting SCM_RIGHTS handoff: missing master /dev/fuse fd"
                );
                return false;
            };

            let st_w = state_c.clone();
            let warmup_cb = Arc::new(move |vid: String, sub: String| {
                let _ = st_w.spawn_warmup_trigger(vid, sub, true);
            });
            match ArcFs::new(
                m.vol_id.clone(),
                m.vol_meta.clone(),
                self.cfg.node_name.clone(),
                self.paths.clone(),
                m.policy.clone(),
                self.cfg.s3.clone(),
                self.cache.clone(),
                self.rt.clone(),
                self.make_quota_lease_cb(),
                Some(warmup_cb),
            ) {
                Ok(fs) => {
                    fs.set_writebuf_enabled(self.cfg.writebuf_enabled);
                    let (restored_inodes, restored_files, restored_dirs) =
                        fs.restore_from_handoff_state(&m, &mut all_fds);
                    fs.quota.restore_local_deltas(
                        m.baseline_epoch,
                        m.local_deltas[0],
                        m.local_deltas[1],
                        m.local_deltas[2],
                        m.local_deltas[3],
                        m.local_deltas[4],
                    );
                    let pd_entry = self.persisted_deltas.lock().get(&fs.vol_meta.vol_uuid).copied();
                    self.seed_summary_on_mount_with(&fs, pd_entry, initial_sum.as_ref());
                    prepared.push((
                        m.vol_id,
                        m.mountpoint,
                        m.sc_params,
                        m.published_targets,
                        fs,
                        fd_owned,
                        restored_inodes,
                        restored_files,
                        restored_dirs,
                    ));
                }
                Err(e) => {
                    tracing::error!(
                        vol_id = %m.vol_id,
                        error = %e,
                        "aborting SCM_RIGHTS handoff because ArcFs rebuild failed"
                    );
                    return false;
                }
            }
        }

        // 2-Phase Commit barrier (protocol_version >= 3):
        // Signal HANDOFF_READY and wait for predecessor's HANDOFF_COMMIT BEFORE spawning FUSE workers,
        // guaranteeing zero split-brain readers on `/dev/fuse` and reloading the predecessor's final slot!
        if use_two_phase_commit {
            if stream.write_all(b"HANDOFF_READY").is_err() {
                tracing::error!("failed to send HANDOFF_READY; aborting handoff");
                return false;
            }
            let mut commit_buf = [0u8; 32];
            let Ok(cn) = stream.read(&mut commit_buf) else {
                tracing::error!("did not receive HANDOFF_COMMIT from predecessor; aborting handoff");
                return false;
            };
            if &commit_buf[..cn] != b"HANDOFF_COMMIT" {
                tracing::error!("unexpected 2PC handoff response; aborting handoff");
                return false;
            }
            // Reload persisted_deltas from the slot file flushed by predecessor right before HANDOFF_COMMIT
            let slot_path = self.paths.node_slot_path(&self.cfg.node_name);
            if let Ok((hdr, entries)) = read_node_slot_frame(&slot_path) {
                self.current_slot_seq.store(hdr.seq_no, Ordering::Release);
                let mut pd = self.persisted_deltas.lock();
                for e in entries {
                    pd.insert(e.vol_uuid, (e, hdr.seq_no));
                }
            }
        }

        // Phase 2: spawn worker loops for each handed-off /dev/fuse fd
        let mut resumed: Vec<(String, Arc<MountedVolume>, Vec<PathBuf>)> =
            Vec::with_capacity(prepared.len());
        for (
            vol_id,
            mountpoint,
            sc_params,
            pub_targets,
            fs,
            fd_owned,
            restored_inodes,
            restored_files,
            restored_dirs,
        ) in prepared
        {
            let raw_fd = fd_owned.into_raw_fd();
            match FuseSession::resume_from_handoff(
                fs.clone(),
                mountpoint.clone(),
                raw_fd,
                self.cfg.worker_threads,
            ) {
                Ok(sess) => {
                    resumed.push((
                        vol_id.clone(),
                        Arc::new(MountedVolume {
                            session: Mutex::new(sess),
                            fs,
                            staging_path: mountpoint,
                            sc_params,
                            cancel: Arc::new(AtomicBool::new(false)),
                        }),
                        pub_targets,
                    ));
                    tracing::info!(
                        vol_id = %vol_id,
                        restored_inodes,
                        restored_files,
                        restored_dirs,
                        "seamlessly resumed FUSE session via authenticated SCM_RIGHTS handoff"
                    );
                }
                Err(e) => {
                    tracing::error!(
                        vol_id = %vol_id,
                        error = %e,
                        "aborting SCM_RIGHTS handoff because worker resume failed"
                    );
                    unsafe { libc::close(raw_fd) };
                    for (_, mv, _) in resumed {
                        let (drained_fd, _) =
                            mv.session.lock().drain_for_handoff(mv.sc_params.clone());
                        if drained_fd >= 0 {
                            unsafe { libc::close(drained_fd) };
                        }
                    }
                    return false;
                }
            }
        }

        for (vid, mv, pub_targets) in resumed {
            if !pub_targets.is_empty() {
                self.published_targets
                    .insert(vid.clone(), pub_targets.into_iter().collect());
            }
            self.mounts.insert(vid, mv);
        }
        if !use_two_phase_commit {
            let _ = stream.write_all(b"HANDOFF_OK");
        }
        true
    }

    /// Scan for stale `ENOTCONN` FUSE mounts left after an abrupt SIGKILL crash and auto-recover them
    pub fn recover_stale_mounts(&self) {
        let base = self
            .cfg
            .kubelet_dir
            .join("plugins/kubernetes.io/csi/csi.arcio.io");
        if !base.exists() {
            return;
        }
        if let Ok(rd) = std::fs::read_dir(&base) {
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
        let Some(ref vcap) = req.volume_capability else {
            return Err(Status::invalid_argument("volume_capability is required"));
        };
        if !matches!(vcap.access_type, Some(volume_capability::AccessType::Mount(_))) {
            return Err(Status::invalid_argument(
                "ArcIO CSI supports MountVolume only (BlockVolume unsupported)",
            ));
        }
        let staging = PathBuf::from(&req.staging_target_path);

        let _ho_rd = self.state.handoff_lock.read().await;
        if self.state.handed_off.load(Ordering::Acquire) {
            return Err(Status::unavailable(
                "node daemon has handed off FUSE sessions to successor Pod",
            ));
        }

        // Serialize concurrent NodeStageVolume / NodeUnstageVolume per volume_id (fixes RACE-13)
        let lock = self.state.volume_stage_lock(&vol_id);
        let _guard = lock.lock().await;

        if let Some(existing) = self.state.mounts.get(&vol_id) {
            if existing.staging_path != staging {
                return Err(Status::already_exists(format!(
                    "volume '{}' already staged at '{}' (requested '{}')",
                    vol_id,
                    existing.staging_path.display(),
                    staging.display()
                )));
            }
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
            let m = if meta_path.exists() {
                VolumeMeta::load(&meta_path).map_err(|e| {
                    Status::internal(format!(
                        "existing .meta.json for '{}' is unreadable: {}",
                        vid_c, e
                    ))
                })?
            } else {
                let candidate =
                    VolumeMeta::new(vid_c.clone(), ctx_ns, ctx_pvc, vid_c.clone(), 7, s3_prefix);
                match candidate.save_if_absent_atomic(&meta_path) {
                    Ok(true) => candidate,
                    Ok(false) => VolumeMeta::load(&meta_path).map_err(|e| {
                        Status::internal(format!(
                            "peer-created .meta.json for '{}' is unreadable: {}",
                            vid_c, e
                        ))
                    })?,
                    Err(e) => {
                        return Err(Status::internal(format!(
                            "save .meta.json for '{}' failed: {}",
                            vid_c, e
                        )));
                    }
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
                use volume_capability::access_mode::Mode;
                matches!(
                    a.mode,
                    m if m == Mode::SingleNodeWriter as i32
                        || m == Mode::SingleNodeSingleWriter as i32
                        || m == Mode::SingleNodeMultiWriter as i32
                        || m == Mode::SingleNodeReaderOnly as i32
                )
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
            .await
            .unwrap_or_else(|_| (0, HashMap::new()));
        let cap = k8s_cap.max(vol_meta.capacity_bytes).max(ctx_cap);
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
        fs.set_writebuf_enabled(self.state.cfg.writebuf_enabled);

        // Restore persisted node deltas + monotonic metric counters + cluster summary totals
        let persisted_entry = self
            .state
            .persisted_deltas
            .lock()
            .get(&vol_meta.vol_uuid)
            .copied();
        let sum_opt = ClusterSummary::read(&self.state.paths.cluster_summary_path()).ok();
        let key = hex::encode(vol_meta.vol_uuid);
        let sum_entry = sum_opt.as_ref().and_then(|s| s.volumes.get(&key));

        let mut restored_pd: Option<(PvcStatDelta, u64)> = None;
        if let Some((pd, entry_seq)) = persisted_entry {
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
                restored_pd = Some((pd, entry_seq));
            }
            // Restore monotonic Prometheus counter state across unstage/re-stage & daemon restarts
            fs.metrics.meta_ops.store(pd.meta_ops, Ordering::Relaxed);
            fs.metrics
                .read_flash_bytes
                .store(pd.read_flash_bytes, Ordering::Relaxed);
            fs.metrics
                .read_ram_bytes
                .store(pd.read_ram_bytes, Ordering::Relaxed);
            fs.metrics
                .read_nvme_bytes
                .store(pd.read_nvme_bytes, Ordering::Relaxed);
            fs.metrics
                .read_s3_bytes
                .store(pd.read_s3_bytes, Ordering::Relaxed);
            fs.metrics
                .write_bytes
                .store(pd.write_bytes, Ordering::Relaxed);
            fs.metrics
                .throttled_meta_us
                .store(pd.throttled_meta_us, Ordering::Relaxed);
            fs.metrics
                .throttled_data_us
                .store(pd.throttled_data_us, Ordering::Relaxed);
        }
        self.state.seed_summary_on_mount(&fs, restored_pd);

        let mcfg = FuseMountConfig {
            mountpoint: staging.clone(),
            worker_threads: self.state.cfg.worker_threads,
            readahead_kb: 16384,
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
                cancel: Arc::new(AtomicBool::new(false)),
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
        if req.staging_target_path.is_empty() {
            return Err(Status::invalid_argument("staging_target_path is required"));
        }
        let staging = PathBuf::from(&req.staging_target_path);

        let _ho_rd = self.state.handoff_lock.read().await;
        if self.state.handed_off.load(Ordering::Acquire) {
            return Err(Status::unavailable(
                "node daemon has handed off FUSE sessions to successor Pod",
            ));
        }
        let lock = self.state.volume_stage_lock(&vol_id);
        let guard = lock.lock().await;

        if let Some((_, mv)) = self.state.mounts.remove(&vol_id) {
            mv.cancel.store(true, Ordering::Release);
            // Flush dirty writebufs & persist final deltas before unmounting so controller totals stay accurate
            let fs_flush = mv.fs.clone();
            let _ = tokio::task::spawn_blocking(move || fs_flush.flush_all_writebufs()).await;
            let fs = &mv.fs;
            let next_seq = self
                .state
                .current_slot_seq
                .load(Ordering::Acquire)
                .saturating_add(1);
            self.state.persisted_deltas.lock().insert(
                fs.vol_meta.vol_uuid,
                (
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
                    next_seq,
                ),
            );
            let umount_res = tokio::task::spawn_blocking(move || {
                mv.session.lock().unmount_in_place()
            })
            .await
            .map_err(|e| Status::internal(format!("join error: {}", e)))?;
            if let Err(e) = umount_res {
                if !is_already_unmounted_err(&e) {
                    return Err(Status::internal(format!("unmount staging failed: {}", e)));
                }
            }
        } else {
            let stg_c = staging.clone();
            let umount_res = tokio::task::spawn_blocking(move || sys::umount_lazy(&stg_c))
                .await
                .map_err(|e| Status::internal(format!("join error: {}", e)))?;
            if let Err(e) = umount_res {
                let code = e.raw_os_error();
                if code != Some(libc::EINVAL) && code != Some(libc::ENOENT) {
                    return Err(Status::internal(format!("umount_lazy failed: {}", e)));
                }
            }
        }

        // Clean up per-volume caches, semaphores, published target map & stage_locks entry (fixes ROB-09 leaks)
        self.state.published_targets.remove(&vol_id);
        self.state.owned_tier_vols.lock().remove(&vol_id);
        self.state.cache.seq_detector.remove_volume(&vol_id);
        if let Some(ref s3) = self.state.cfg.s3 {
            s3.remove_volume_sem(&vol_id);
        }
        drop(guard);
        self.state
            .stage_locks
            .remove_if(&vol_id, |_, v| Arc::strong_count(v) == 1 && !Arc::ptr_eq(v, &lock));
        drop(lock);
        self.state
            .stage_locks
            .remove_if(&vol_id, |_, v| Arc::strong_count(v) == 1);

        // Notify controller leader immediately (best-effort, bounded timeout) so active_mounts clears
        // without waiting up to 15s for the next tiering heartbeat before DeleteVolume can proceed.
        if !self.state.cfg.controller_internal_addr.is_empty() {
            let remaining: Vec<String> = self.state.mounts.iter().map(|e| e.key().clone()).collect();
            let st_notify = self.state.clone();
            let _ = tokio::time::timeout(
                Duration::from_secs(2),
                st_notify.report_mounted_volumes(remaining),
            )
            .await;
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
        if req.staging_target_path.is_empty() {
            return Err(Status::invalid_argument("staging_target_path is required"));
        }
        if req.target_path.is_empty() {
            return Err(Status::invalid_argument("target_path is required"));
        }
        let Some(ref vcap) = req.volume_capability else {
            return Err(Status::invalid_argument("volume_capability is required"));
        };
        let mut readonly = req.readonly;
        match &vcap.access_type {
            Some(volume_capability::AccessType::Mount(m)) => {
                if m.mount_flags.iter().any(|f| f == "ro") {
                    readonly = true;
                }
            }
            Some(volume_capability::AccessType::Block(_)) => {
                return Err(Status::invalid_argument(
                    "ArcIO CSI supports MountVolume only (BlockVolume unsupported)",
                ));
            }
            None => {}
        }
        if let Some(ref am) = vcap.access_mode {
            use volume_capability::access_mode::Mode;
            if am.mode == Mode::SingleNodeReaderOnly as i32
                || am.mode == Mode::MultiNodeReaderOnly as i32
            {
                readonly = true;
            }
        }

        let staging = PathBuf::from(&req.staging_target_path);
        let target = PathBuf::from(&req.target_path);
        let sub_opt = req.volume_context.get("subPath").cloned();

        let _ho_rd = self.state.handoff_lock.read().await;
        if self.state.handed_off.load(Ordering::Acquire) {
            return Err(Status::unavailable(
                "node daemon has handed off FUSE sessions to successor Pod",
            ));
        }
        let lock = self.state.volume_stage_lock(&req.volume_id);
        let _guard = lock.lock().await;

        match self.state.mounts.get(&req.volume_id) {
            Some(mv) if mv.staging_path == staging => {}
            Some(mv) => {
                return Err(Status::failed_precondition(format!(
                    "volume '{}' is staged at '{}', not '{}'",
                    req.volume_id,
                    mv.staging_path.display(),
                    staging.display()
                )));
            }
            None => {
                return Err(Status::failed_precondition(format!(
                    "volume '{}' is not staged on this node",
                    req.volume_id
                )));
            }
        }

        let target_c = target.clone();
        // Idempotent, symlink-safe subPath bind mount (blocks PRIV-04 / stacked duplicate mounts on retry)
        // Note: per-mount readOnly enforcement for USRBIO is kernel-verified per-connection via `fstatvfs(ST_RDONLY)`
        // on the client's mountpoint FD, protecting BOTH `volumeMounts[].readOnly` and `pvc.readOnly` mounts!
        tokio::task::spawn_blocking(move || -> Result<(), Status> {
            if is_path_mountpoint(&target_c) {
                return Ok(());
            }
            if let Some(sub) = sub_opt {
                let clean = validate_relative_subpath(&sub)
                    .map_err(|e| Status::invalid_argument(format!("invalid subPath: {}", e)))?;
                let dir_fd = ensure_and_open_subpath_nofollow(&staging, &clean, readonly).map_err(
                    |e| {
                        if e == libc::ENOENT {
                            Status::not_found(format!("readonly subPath '{}' does not exist", sub))
                        } else {
                            Status::invalid_argument(format!(
                                "symlink or escape detected in subPath (errno={})",
                                e
                            ))
                        }
                    },
                )?;
                sys::bind_mount_fd(dir_fd.as_raw_fd(), &target_c, readonly)
                    .map_err(|e| Status::internal(format!("bind_mount_fd failed: {}", e)))?;
            } else {
                sys::bind_mount(&staging, &target_c, readonly)
                    .map_err(|e| Status::internal(format!("bind_mount failed: {}", e)))?;
            }
            Ok(())
        })
        .await
        .map_err(|e| Status::internal(format!("join error: {}", e)))??;

        self.state
            .published_targets
            .entry(req.volume_id.clone())
            .or_default()
            .insert(target);

        tracing::info!(
            vol_id = %req.volume_id,
            target = %req.target_path,
            readonly,
            "CSI NodePublishVolume bound"
        );
        Ok(Response::new(NodePublishVolumeResponse {}))
    }

    async fn node_unpublish_volume(
        &self,
        request: Request<NodeUnpublishVolumeRequest>,
    ) -> Result<Response<NodeUnpublishVolumeResponse>, Status> {
        let req = request.into_inner();
        validate_vol_id(&req.volume_id)
            .map_err(|e| Status::invalid_argument(format!("invalid volume_id: {}", e)))?;
        if req.target_path.is_empty() {
            return Err(Status::invalid_argument("target_path is required"));
        }
        let _ho_rd = self.state.handoff_lock.read().await;
        if self.state.handed_off.load(Ordering::Acquire) {
            return Err(Status::unavailable(
                "node daemon has handed off FUSE sessions to successor Pod",
            ));
        }
        let lock = self.state.volume_stage_lock(&req.volume_id);
        let _guard = lock.lock().await;

        let target = PathBuf::from(&req.target_path);
        let target_c = target.clone();
        let res = tokio::task::spawn_blocking(move || -> Result<(), std::io::Error> {
            match sys::umount_lazy(&target_c) {
                Ok(()) => {}
                Err(e)
                    if e.raw_os_error() == Some(libc::EINVAL)
                        || e.raw_os_error() == Some(libc::ENOENT) => {}
                Err(e) => return Err(e),
            }
            let _ = std::fs::remove_dir(&target_c);
            Ok(())
        })
        .await
        .map_err(|e| Status::internal(format!("join error: {}", e)))?;
        if let Err(e) = res {
            return Err(Status::internal(format!("unmount target failed: {}", e)));
        }
        if let Some(mut targets) = self.state.published_targets.get_mut(&req.volume_id) {
            targets.remove(&target);
        }
        Ok(Response::new(NodeUnpublishVolumeResponse {}))
    }

    async fn node_get_volume_stats(
        &self,
        request: Request<NodeGetVolumeStatsRequest>,
    ) -> Result<Response<NodeGetVolumeStatsResponse>, Status> {
        let req = request.into_inner();
        validate_vol_id(&req.volume_id)
            .map_err(|e| Status::invalid_argument(format!("invalid volume_id: {}", e)))?;
        if req.volume_path.is_empty() {
            return Err(Status::invalid_argument("volume_path is required"));
        }
        let vpath = PathBuf::from(&req.volume_path);
        let path_exists = tokio::task::spawn_blocking(move || vpath.exists())
            .await
            .map_err(|e| Status::internal(format!("join error: {}", e)))?;
        if !path_exists {
            return Err(Status::not_found(format!(
                "volume_path '{}' does not exist",
                req.volume_path
            )));
        }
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
        if req.volume_path.is_empty() {
            return Err(Status::invalid_argument("volume_path is required"));
        }
        let new_cap = req.capacity_range.map(|c| c.required_bytes).unwrap_or(0);
        if new_cap <= 0 {
            return Err(Status::invalid_argument("required_bytes must be positive"));
        }
        let _ho_rd = self.state.handoff_lock.read().await;
        if self.state.handed_off.load(Ordering::Acquire) {
            return Err(Status::unavailable(
                "node daemon has handed off FUSE sessions to successor Pod",
            ));
        }
        let (fs, sc_params, ns, pvc_name, is_rwo, cur_cap) = {
            let Some(mv) = self.state.mounts.get(&req.volume_id) else {
                return Err(Status::not_found("volume not staged on this node"));
            };
            let p = mv.fs.policy.read();
            let is_rwo = p.is_rwo;
            let cur_cap = p.logical_quota;
            drop(p);
            (
                mv.fs.clone(),
                mv.sc_params.clone(),
                mv.fs.vol_meta.namespace.clone(),
                mv.fs.vol_meta.pvc_name.clone(),
                is_rwo,
                cur_cap,
            )
        };
        let ann = self
            .state
            .fetch_pvc_annotations(&ns, &pvc_name)
            .await
            .map(|(_, a)| a)
            .unwrap_or_default();
        let effective_cap = new_cap.max(cur_cap);
        let new_policy = VolumePolicy::from_params(effective_cap, &sc_params, &ann, is_rwo);
        fs.update_policy(new_policy);
        tracing::info!(
            vol_id = %req.volume_id,
            new_capacity = effective_cap,
            "CSI NodeExpandVolume updated live policy"
        );
        Ok(Response::new(NodeExpandVolumeResponse {
            capacity_bytes: effective_cap,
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
            max_volumes_per_node: MAX_VOLUMES_PER_NODE,
            accessible_topology: None,
        }))
    }
}

fn extract_pvc_capacity_bytes(pvc: &PersistentVolumeClaim) -> i64 {
    let status_cap = pvc
        .status
        .as_ref()
        .and_then(|s| s.capacity.as_ref())
        .and_then(|m| m.get("storage"))
        .and_then(|q| parse_k8s_quantity(&q.0).ok())
        .unwrap_or(0) as i64;
    let alloc_cap = pvc
        .status
        .as_ref()
        .and_then(|s| s.allocated_resources.as_ref())
        .and_then(|m| m.get("storage"))
        .and_then(|q| parse_k8s_quantity(&q.0).ok())
        .unwrap_or(0) as i64;
    let best_status = status_cap.max(alloc_cap);
    if best_status > 0 {
        return best_status;
    }
    pvc.spec
        .as_ref()
        .and_then(|s| s.resources.as_ref())
        .and_then(|r| r.requests.as_ref())
        .and_then(|m| m.get("storage"))
        .and_then(|q| parse_k8s_quantity(&q.0).ok())
        .unwrap_or(0) as i64
}

fn is_already_unmounted_err(e: &anyhow::Error) -> bool {
    e.downcast_ref::<std::io::Error>()
        .and_then(|ioe| ioe.raw_os_error())
        .is_some_and(|c| c == libc::EINVAL || c == libc::ENOENT)
}

/// Check `/proc/self/mountinfo` on Linux so repeated `NodePublishVolume` retries never stack duplicate bind mounts.
fn is_path_mountpoint(target: &Path) -> bool {
    #[cfg(target_os = "linux")]
    {
        let target_norm = std::fs::canonicalize(target).unwrap_or_else(|_| target.to_path_buf());
        let target_str = target_norm.to_string_lossy();
        if let Ok(content) = std::fs::read_to_string("/proc/self/mountinfo") {
            for line in content.lines() {
                // Mountinfo field 5 (0-indexed 4) is the mount point (with \040 for spaces)
                if let Some(mp) = line.split_whitespace().nth(4) {
                    let decoded = mp
                        .replace("\\040", " ")
                        .replace("\\011", "\t")
                        .replace("\\134", "\\");
                    if decoded == target_str {
                        return true;
                    }
                }
            }
        }
        false
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = target;
        false
    }
}

/// Step-by-step open (and create when `!readonly`) of `clean_sub` strictly inside `staging_root` with zero symlink traversal.
fn ensure_and_open_subpath_nofollow(
    staging_root: &Path,
    clean_sub: &Path,
    readonly: bool,
) -> Result<OwnedFd, i32> {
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
        if !readonly {
            // Attempt to create directory if absent (never follows symlinks: EEXIST if symlink exists)
            let mk = unsafe { libc::mkdirat(cur.as_raw_fd(), cname.as_ptr(), 0o755) };
            if mk != 0 {
                let err = sys::last_errno();
                if err != libc::EEXIST {
                    return Err(err);
                }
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

async fn node_http_limit_middleware(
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

pub async fn run_node(cfg: NodeConfig) -> Result<()> {
    // Enforce loopback binding for unauthenticated /debug endpoints unless explicitly overridden
    let debug_sock_addr: std::net::SocketAddr = cfg
        .debug_addr
        .parse()
        .map_err(|e| anyhow::anyhow!("invalid --debug-addr '{}': {}", cfg.debug_addr, e))?;
    let allow_non_loopback = std::env::var("ARCIO_ALLOW_NON_LOOPBACK_DEBUG")
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false);
    if !debug_sock_addr.ip().is_loopback() && !allow_non_loopback {
        anyhow::bail!(
            "refusing to bind unauthenticated debug endpoint '{}' to non-loopback address (set ARCIO_ALLOW_NON_LOOPBACK_DEBUG=1 to override)",
            cfg.debug_addr
        );
    }

    let state = NodeState::new(cfg.clone()).await?;
    let slot_writer = Arc::new(Mutex::new(NodeSlotWriter::new(
        state.paths.node_slot_path(&state.cfg.node_name),
    )));

    // 1. Try seamless authenticated SCM_RIGHTS handoff from old DaemonSet Pod, else recover stale mounts
    if !state.try_receive_handoff().await {
        state.recover_stale_mounts();
    }

    // 2. Listen on `/run/arcio/handoff.sock` (0700 dir / 0600 sock + SO_PEERCRED uid==0 + token auth + 2PC commit)
    let st_ho = state.clone();
    let sw_ho = slot_writer.clone();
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
                let _ = stream.set_read_timeout(Some(Duration::from_secs(60)));
                let _ = stream.set_write_timeout(Some(Duration::from_secs(15)));

                // Peer credential verification (must be root UID 0)
                if sys::peer_cred_uid(stream.as_raw_fd()).ok() != Some(0) {
                    tracing::warn!("rejected unauthorized non-root connection to handoff.sock");
                    continue;
                }
                let mut req = [0u8; 4096];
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

                // Serialize against concurrent NodeStage/NodeUnstage
                let _ho_guard = st_ho.handoff_lock.blocking_write();
                let mounted: Vec<Arc<MountedVolume>> =
                    st_ho.mounts.iter().map(|e| e.value().clone()).collect();
                for mv in &mounted {
                    mv.cancel.store(true, Ordering::Release);
                }
                let mut fds: Vec<RawFd> = Vec::with_capacity(mounted.len() * 4);
                let mut pins = HandoffFdPins::default();
                let mut states = Vec::with_capacity(mounted.len());
                for mv in &mounted {
                    let pub_targets: Vec<PathBuf> = st_ho
                        .published_targets
                        .get(&mv.fs.vol_id)
                        .map(|s| s.iter().cloned().collect())
                        .unwrap_or_default();
                    let mut sess = mv.session.lock();
                    let ms = sess.drain_for_handoff_v2(
                        mv.sc_params.clone(),
                        pub_targets,
                        &mut fds,
                        &mut pins,
                    );
                    states.push(ms);
                }
                let total_fds = fds.len();
                let payload = HandoffPayload {
                    protocol_version: 3,
                    total_fds,
                    mounts: states,
                };
                let mut handoff_ready_v3 = false;
                let mut handoff_ok_legacy = false;
                if let Ok(raw) = serde_json::to_vec(&payload) {
                    let send_ok = sys::send_handoff_v2(stream.as_raw_fd(), &raw, &fds).is_ok();
                    if send_ok {
                        let mut ack = [0u8; 32];
                        if let Ok(ack_n) = stream.read(&mut ack) {
                            if &ack[..ack_n] == b"HANDOFF_READY" {
                                handoff_ready_v3 = true;
                            } else if &ack[..ack_n] == b"HANDOFF_OK" {
                                handoff_ok_legacy = true;
                            }
                        }
                    }
                }
                drop(pins);

                if handoff_ready_v3 || handoff_ok_legacy {
                    // Flush final node deltas (including unmounted persisted_deltas!) BEFORE committing
                    let (deltas, _) = collect_node_deltas(&st_ho);
                    if let Ok(seq) = sw_ho.lock().write_frame(&deltas) {
                        st_ho.current_slot_seq.store(seq, Ordering::Release);
                    }
                    st_ho.handed_off.store(true, Ordering::Release);
                    st_ho.mounts.clear();
                    st_ho.published_targets.clear();
                    for mv in &mounted {
                        mv.session.lock().close_handed_off_master_fd();
                    }
                    if handoff_ready_v3 {
                        // Commit barrier: successor only spawns FUSE workers after receiving this!
                        let _ = stream.write_all(b"HANDOFF_COMMIT");
                    }
                    tracing::info!(
                        mounts = mounted.len(),
                        transferred_fds = total_fds,
                        two_phase_commit = handoff_ready_v3,
                        "completed authenticated SCM_RIGHTS handoff to successor arcio-node"
                    );
                    break;
                } else {
                    tracing::warn!(
                        mounts = mounted.len(),
                        "SCM_RIGHTS handoff did not receive READY/OK; resuming local FUSE workers"
                    );
                    for mv in &mounted {
                        mv.cancel.store(false, Ordering::Release);
                        if let Err(e) = mv.session.lock().resume_workers_after_failed_handoff() {
                            tracing::error!(
                                vol_id = %mv.fs.vol_id,
                                error = %e,
                                "failed to resume FUSE workers after aborted handoff"
                            );
                        }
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
            if st_pt.handed_off.load(Ordering::Acquire) {
                break;
            }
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

    // 4a. 2-second Star O_DIRECT Slot Writer + Cluster Summary Reader (isolated from K8s API latency)
    let st_sync = state.clone();
    let slot_writer_loop = slot_writer.clone();
    tokio::spawn(async move {
        let sanitized_node_name = sanitize_name(&st_sync.cfg.node_name);
        let mut sent_snaps: VecDeque<SentSnapEntry> = VecDeque::with_capacity(32);
        let mut tick = tokio::time::interval(Duration::from_secs(2));
        loop {
            tick.tick().await;
            if st_sync.handed_off.load(Ordering::Acquire) {
                break;
            }

            let (deltas, local_snaps) = collect_node_deltas(&st_sync);
            let cur_snaps = local_snaps.clone();
            let writer_c = slot_writer_loop.clone();
            let write_res = tokio::task::spawn_blocking(move || writer_c.lock().write_frame(&deltas))
                .await
                .ok()
                .and_then(|r| r.ok());
            if let Some(seq) = write_res {
                st_sync.current_slot_seq.store(seq, Ordering::Release);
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

                // Prune persisted unmounted deltas superseded by reconcile OR belonging to deleted volumes
                let mounted_uuids: HashSet<[u8; 16]> = st_sync
                    .mounts
                    .iter()
                    .map(|e| e.value().fs.vol_meta.vol_uuid)
                    .collect();
                {
                    let mut pd = st_sync.persisted_deltas.lock();
                    pd.retain(|uuid, (d, entry_seq)| {
                        let k = hex::encode(uuid);
                        match sum.volumes.get(&k) {
                            Some(se) => se.baseline_epoch == d.baseline_epoch,
                            None => mounted_uuids.contains(uuid) || acked_seq < *entry_seq,
                        }
                    });
                }

                for ent in st_sync.mounts.iter() {
                    let fs = &ent.value().fs;
                    let key = hex::encode(fs.vol_meta.vol_uuid);
                    if let Some(se) = sum.volumes.get(&key) {
                        if se.baseline_epoch > fs.quota.baseline_epoch() {
                            let (ll, lf, ls, lt, li) = cur_snaps
                                .get(&key)
                                .copied()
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
                                has_at_local: true,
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
                                has_at_local: true,
                            });
                        }
                    }
                }
            }
        }
    });

    // 4b. Independent 4-second K8s PVC Annotation Hot-Reload (never delays slot sync or wipes on API errors)
    let st_ann = state.clone();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(4));
        loop {
            tick.tick().await;
            if st_ann.handed_off.load(Ordering::Acquire) {
                break;
            }
            if st_ann.k8s.is_none() {
                continue;
            }
            let mounted_list: Vec<MountedRefreshEntry> = st_ann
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
                let Ok((k8s_cap, ann)) = st_ann.fetch_pvc_annotations(&ns, &pvc_name).await else {
                    // Transient API error: preserve existing active policy unchanged
                    continue;
                };
                if let Some(mv) = st_ann.mounts.get(&vid) {
                    let cap = if k8s_cap > 0 { k8s_cap.max(cur_cap) } else { cur_cap };
                    let new_policy = VolumePolicy::from_params(cap, &sc_params, &ann, is_rwo);
                    let changed = *mv.fs.policy.read() != new_policy;
                    if changed {
                        mv.fs.update_policy(new_policy);
                    }
                }
            }
        }
    });

    // 5. 15-second Idle RAM Reclaimer + Decoupled Single Tiering Owner Heartbeat & Non-Blocking Tiering/Trash Dispatch
    let st_tier = state.clone();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(15));
        let mut had_mounts = false;
        let mut trash_reap_ticks = 0u64;
        loop {
            tick.tick().await;
            if st_tier.handed_off.load(Ordering::Acquire) {
                break;
            }
            let _ = st_tier.cache.reclaim_idle();

            let mounted_info: Vec<(String, bool)> = st_tier
                .mounts
                .iter()
                .map(|e| {
                    let is_rwo = e.value().fs.hot_policy.is_rwo.load(Ordering::Relaxed);
                    (e.key().clone(), is_rwo)
                })
                .collect();
            if mounted_info.is_empty() && !had_mounts {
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

            let (rpc_succeeded, owned) = if !st_tier.cfg.controller_internal_addr.is_empty() {
                match st_tier.report_mounted_volumes(mounted_vols).await {
                    Some(set) => (true, set),
                    None => (false, rwo_only_fallback()),
                }
            } else {
                (true, rwo_only_fallback())
            };
            // Only clear `had_mounts` once empty-list unmount notification actually reached Controller Leader!
            if !mounted_info.is_empty() {
                had_mounts = true;
            } else if rpc_succeeded {
                had_mounts = false;
            }
            *st_tier.owned_tier_vols.lock() = owned.clone();

            let do_trash_reap = trash_reap_ticks % 4 == 0;
            trash_reap_ticks = trash_reap_ticks.wrapping_add(1);

            // Dispatch each owned volume's tiering & trash TTL reaper asynchronously (single-flight per volume)
            // so slow S3 uploads NEVER stall the 15s ownership heartbeat or RAM cache reclaim!
            for vid in owned {
                let Some((fs, cancel)) = st_tier
                    .mounts
                    .get(&vid)
                    .map(|mv| (mv.fs.clone(), mv.cancel.clone()))
                else {
                    continue;
                };
                if !st_tier.active_tiering.insert(vid.clone()) {
                    continue;
                }
                let st_done = st_tier.clone();
                tokio::spawn(async move {
                    if do_trash_reap && !cancel.load(Ordering::Acquire) {
                        let fs_tr = fs.clone();
                        let _ =
                            tokio::task::spawn_blocking(move || run_volume_trash_ttl_reaper(&fs_tr))
                                .await;
                    }
                    let res = run_volume_tiering_pass_cancellable(&fs, &cancel).await;
                    st_done.active_tiering.remove(&vid);
                    if let Err(e) = res {
                        tracing::warn!(vol_id = %vid, error = %e, "tiering pass error");
                    }
                });
            }
        }
    });

    // 6a. Public Metrics & Healthz HTTP server (bind synchronously; strictly READ-ONLY)
    let st_http = state.clone();
    let metrics_listener = tokio::net::TcpListener::bind(&cfg.metrics_addr).await?;
    tracing::info!(addr = %cfg.metrics_addr, "node metrics server listening");
    tokio::spawn(async move {
        let http_sem = Arc::new(tokio::sync::Semaphore::new(64));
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
            .with_state(st_http)
            .layer(axum::middleware::from_fn(move |req, next| {
                node_http_limit_middleware(http_sem.clone(), req, next)
            }));

        if let Err(e) = axum::serve(metrics_listener, app).await {
            tracing::error!(error = %e, "node metrics server exited");
        }
    });

    // 6b. Loopback-only Admin Debug HTTP server (bind synchronously): /debug/trace & /debug/warmup (fixes SEC-02)
    let st_dbg = state.clone();
    let debug_listener = tokio::net::TcpListener::bind(debug_sock_addr).await?;
    tracing::info!(addr = %cfg.debug_addr, "node loopback debug server listening");
    tokio::spawn(async move {
        let dbg_sem = Arc::new(tokio::sync::Semaphore::new(32));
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
                            Ok(true) => (StatusCode::ACCEPTED, "accepted\n"),
                            Ok(false) => (StatusCode::ACCEPTED, "already running\n"),
                            Err(StatusCode::NOT_FOUND) => {
                                (StatusCode::NOT_FOUND, "volume not mounted on this node\n")
                            }
                            Err(_) => (StatusCode::BAD_REQUEST, "invalid volume_id or subpath\n"),
                        }
                    },
                ),
            )
            .with_state(st_dbg)
            .layer(axum::middleware::from_fn(move |req, next| {
                node_http_limit_middleware(dbg_sem.clone(), req, next)
            }));

        if let Err(e) = axum::serve(debug_listener, app).await {
            tracing::error!(error = %e, "node debug server exited");
        }
    });

    // 7. CSI Unix Domain Socket gRPC server with graceful SIGTERM/SIGINT flush & cleanup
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

    let st_sd = state.clone();
    let sw_sd = slot_writer.clone();
    tonic::transport::Server::builder()
        .concurrency_limit_per_connection(64)
        .timeout(Duration::from_secs(60))
        .add_service(IdentityServer::new(ArcioIdentity))
        .add_service(NodeServer::new(ArcioNodeSvc { state }))
        .serve_with_incoming_shutdown(uds_stream, async move {
            wait_for_node_shutdown_signal().await;
            tracing::info!("node daemon received shutdown signal");
            // Serialize with any in-flight SCM_RIGHTS hot-upgrade handoff so SIGTERM never
            // unmounts live pod volumes while handoff is transferring FDs.
            let _handoff_guard = st_sd.handoff_lock.write().await;
            if !st_sd.handed_off.load(Ordering::Acquire) {
                let st_for_block = st_sd.clone();
                let mounted: Vec<Arc<MountedVolume>> =
                    st_sd.mounts.iter().map(|e| e.value().clone()).collect();
                let _ = tokio::task::spawn_blocking(move || {
                    for mv in &mounted {
                        let _ = mv.session.lock().unmount_in_place();
                    }
                    // Collect final slot deltas AFTER workers have stopped and writebufs have flushed
                    let (deltas, _) = collect_node_deltas(&st_for_block);
                    let _ = sw_sd.lock().write_frame(&deltas);
                })
                .await;
            }
        })
        .await?;
    Ok(())
}

fn collect_node_deltas(st: &NodeState) -> (Vec<PvcStatDelta>, HashMap<String, DeltaTuple>) {
    let mut deltas_by_uuid: HashMap<[u8; 16], PvcStatDelta> = st
        .persisted_deltas
        .lock()
        .iter()
        .map(|(k, (d, _))| (*k, *d))
        .collect();
    let mut local_snaps: HashMap<String, DeltaTuple> = HashMap::new();
    for ent in st.mounts.iter() {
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
    (deltas_by_uuid.into_values().collect(), local_snaps)
}

async fn wait_for_node_shutdown_signal() {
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

        let res = ensure_and_open_subpath_nofollow(&staging, Path::new("models"), false);
        assert!(res.is_err(), "symlink subPath must be rejected");

        let res2 = ensure_and_open_subpath_nofollow(&staging, Path::new("models/nested"), false);
        assert!(res2.is_err(), "intermediate symlink subPath must be rejected");

        // Readonly subPath MUST NOT create missing directories
        let ro_missing = ensure_and_open_subpath_nofollow(&staging, Path::new("ro/missing"), true);
        assert_eq!(ro_missing.unwrap_err(), libc::ENOENT);
        assert!(!staging.join("ro").exists());

        // Legitimate non-symlink subPath succeeds and creates directory
        let ok = ensure_and_open_subpath_nofollow(&staging, Path::new("legit/sub"), false);
        assert!(ok.is_ok());
        assert!(staging.join("legit/sub").is_dir());

        // Readonly subPath succeeds when directory already exists
        let ro_ok = ensure_and_open_subpath_nofollow(&staging, Path::new("legit/sub"), true);
        assert!(ro_ok.is_ok());

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn test_extract_pvc_capacity_prefers_allocated_and_falls_back_to_request() {
        use k8s_openapi::api::core::v1::{
            PersistentVolumeClaimSpec, PersistentVolumeClaimStatus, VolumeResourceRequirements,
        };
        use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
        use std::collections::BTreeMap;

        let mut pvc = PersistentVolumeClaim {
            spec: Some(PersistentVolumeClaimSpec {
                resources: Some(VolumeResourceRequirements {
                    requests: Some(BTreeMap::from([(
                        "storage".to_string(),
                        Quantity("1Gi".to_string()),
                    )])),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(extract_pvc_capacity_bytes(&pvc), 1024 * 1024 * 1024);

        // During controller->node resize handoff, allocated_resources may advance ahead of status.capacity
        pvc.status = Some(PersistentVolumeClaimStatus {
            capacity: Some(BTreeMap::from([(
                "storage".to_string(),
                Quantity("1Gi".to_string()),
            )])),
            allocated_resources: Some(BTreeMap::from([(
                "storage".to_string(),
                Quantity("2Gi".to_string()),
            )])),
            ..Default::default()
        });
        assert_eq!(extract_pvc_capacity_bytes(&pvc), 2 * 1024 * 1024 * 1024);
    }
}
