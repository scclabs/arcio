use crate::paths::{apply_control_perms, sanitize_name, validate_relative_subpath};
use anyhow::{anyhow, bail, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use uuid::Uuid;
use xxhash_rust::xxh3::xxh3_64;

const MAX_WARMUP_PATHS: usize = 32;
const MAX_TRASH_DAYS: u64 = 365;
const MAX_TRASH_MIN_AGE_SECS: u64 = 86_400;

fn default_count_trash_in_quota() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VolumeMeta {
    pub vol_id: String,
    pub vol_uuid: [u8; 16],
    pub namespace: String,
    pub pvc_name: String,
    pub pv_name: String,
    pub created_at_ms: u64,
    #[serde(default)]
    pub vol_trash_days: u64,
    #[serde(default)]
    pub s3_prefix: String,
    /// Immutable backing storage identifier for S3 keys and `.arc_ctrl/blobs/<id>`.
    /// Preserves cold stub S3 references even if the volume is restored under `--new-vol-id`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage_id: Option<String>,
    /// Provisioned / expanded logical capacity in bytes (0 if legacy/unspecified).
    #[serde(default)]
    pub capacity_bytes: i64,
    /// Whether `/.trash` is counted toward `logical_quota` (persisted so `quota-reconcile` matches).
    #[serde(default = "default_count_trash_in_quota")]
    pub count_trash_in_quota: bool,
}

impl VolumeMeta {
    pub fn new(
        vol_id: String,
        namespace: String,
        pvc_name: String,
        pv_name: String,
        vol_trash_days: u64,
        s3_prefix: String,
    ) -> Self {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        Self {
            storage_id: Some(vol_id.clone()),
            vol_id,
            vol_uuid: *Uuid::new_v4().as_bytes(),
            namespace,
            pvc_name,
            pv_name,
            created_at_ms: now,
            vol_trash_days: vol_trash_days.min(MAX_TRASH_DAYS),
            s3_prefix,
            capacity_bytes: 0,
            count_trash_in_quota: true,
        }
    }

    /// Authoritative identifier used for S3 object prefixes and `.arc_ctrl/blobs/<id>`.
    pub fn storage_id(&self) -> &str {
        self.storage_id.as_deref().unwrap_or(&self.vol_id)
    }

    pub fn load(path: &Path) -> Result<Self> {
        let data = std::fs::read_to_string(path)?;
        Ok(serde_json::from_str(&data)?)
    }

    pub fn save_atomic(&self, path: &Path) -> Result<()> {
        let parent = path
            .parent()
            .ok_or_else(|| anyhow!("missing parent directory for VolumeMeta"))?;
        let fname = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or(".meta.json");
        let tmp = parent.join(format!("{}.tmp.{}", fname, Uuid::new_v4().simple()));
        let data = serde_json::to_string_pretty(self)?;
        let write_res: Result<()> = (|| {
            let mut f = OpenOptions::new()
                .create_new(true)
                .write(true)
                .mode(0o660)
                .open(&tmp)?;
            apply_control_perms(&tmp, false);
            f.write_all(data.as_bytes())?;
            f.sync_all()?;
            drop(f);
            std::fs::rename(&tmp, path)?;
            Ok(())
        })();
        if let Err(e) = write_res {
            let _ = std::fs::remove_file(&tmp);
            return Err(e);
        }
        if let Ok(dir_f) = File::open(parent) {
            let _ = dir_f.sync_all();
        }
        Ok(())
    }

    /// Atomically create `.meta.json` ONLY if it does not already exist (using hard_link + unlink),
    /// returning `Ok(true)` if we created it or `Ok(false)` if another node won the race first.
    pub fn save_if_absent_atomic(&self, path: &Path) -> Result<bool> {
        let parent = path
            .parent()
            .ok_or_else(|| anyhow!("missing parent directory for VolumeMeta"))?;
        let fname = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or(".meta.json");
        let tmp = parent.join(format!("{}.tmp.{}", fname, Uuid::new_v4().simple()));
        let data = serde_json::to_string_pretty(self)?;
        let write_res: Result<bool> = (|| {
            let mut f = OpenOptions::new()
                .create_new(true)
                .write(true)
                .mode(0o660)
                .open(&tmp)?;
            apply_control_perms(&tmp, false);
            f.write_all(data.as_bytes())?;
            f.sync_all()?;
            drop(f);
            match std::fs::hard_link(&tmp, path) {
                Ok(()) => {
                    let _ = std::fs::remove_file(&tmp);
                    Ok(true)
                }
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                    let _ = std::fs::remove_file(&tmp);
                    Ok(false)
                }
                Err(_) => {
                    // Fallback on filesystems without hardlink support: O_CREAT | O_EXCL write
                    let _ = std::fs::remove_file(&tmp);
                    match OpenOptions::new()
                        .create_new(true)
                        .write(true)
                        .mode(0o660)
                        .open(path)
                    {
                        Ok(mut dst) => {
                            apply_control_perms(path, false);
                            dst.write_all(data.as_bytes())?;
                            dst.sync_all()?;
                            Ok(true)
                        }
                        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
                        Err(e) => Err(e.into()),
                    }
                }
            }
        })();
        if let Err(e) = write_res {
            let _ = std::fs::remove_file(&tmp);
            return Err(e);
        }
        if let Ok(dir_f) = File::open(parent) {
            let _ = dir_f.sync_all();
        }
        write_res
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VolumePolicy {
    pub logical_quota: i64,
    pub flash_quota: i64,
    pub flash_ratio: f64,
    pub inode_quota: i64,
    pub meta_iops: u64,
    pub read_bw: u64,
    pub write_bw: u64,
    pub data_iops: u64,
    /// 0 means tiering disabled
    pub cool_after_secs: u64,
    pub pin_max_file_size: u64,
    pub trash_days: u64,
    pub trash_min_age_secs: u64,
    pub vol_trash_days: u64,
    pub count_trash_in_quota: bool,
    pub is_rwo: bool,
    pub warmup_paths: Vec<String>,
    /// Per-PVC I/O profile (`""` / `"default"` or `"stream-direct"` bypassing FUSE page cache via `FOPEN_DIRECT_IO`).
    #[serde(default)]
    pub io_profile: String,
    /// Per-PVC kernel `FUSE_WRITEBACK_CACHE` opt-in (takes effect on mount `FUSE_INIT`).
    #[serde(default)]
    pub writeback_cache: bool,
}

impl Default for VolumePolicy {
    fn default() -> Self {
        Self {
            logical_quota: 10 * 1024 * 1024 * 1024,
            flash_quota: 2 * 1024 * 1024 * 1024,
            flash_ratio: 0.20,
            inode_quota: 20_000_000,
            meta_iops: 0,
            read_bw: 0,
            write_bw: 0,
            data_iops: 0,
            cool_after_secs: 72 * 3600,
            pin_max_file_size: 16 * 1024,
            trash_days: 7,
            trash_min_age_secs: 300,
            vol_trash_days: 7,
            count_trash_in_quota: true,
            is_rwo: false,
            warmup_paths: Vec::new(),
            io_profile: String::new(),
            writeback_cache: false,
        }
    }
}

impl VolumePolicy {
    pub fn from_params(
        capacity_bytes: i64,
        params: &HashMap<String, String>,
        annotations: &HashMap<String, String>,
        is_rwo: bool,
    ) -> Self {
        let mut p = Self {
            is_rwo,
            ..Default::default()
        };
        if capacity_bytes > 0 {
            p.logical_quota = capacity_bytes;
        }
        if let Some(v) = params.get("flashRatio") {
            if let Ok(r) = v.parse::<f64>() {
                if r.is_finite() {
                    p.flash_ratio = r.clamp(0.01, 1.0);
                }
            }
        }
        p.flash_quota = ((p.logical_quota as f64) * p.flash_ratio)
            .round()
            .clamp(0.0, p.logical_quota as f64) as i64;

        if let Some(v) = params.get("coolAfter") {
            if let Ok(secs) = parse_duration_secs(v) {
                p.cool_after_secs = secs;
            }
        }
        if let Some(v) = params.get("pinMaxFileSize") {
            if let Ok(sz) = parse_k8s_quantity(v) {
                p.pin_max_file_size = sz;
            }
        }
        if let Some(v) = params.get("trashDays") {
            if let Ok(d) = v.parse::<u64>() {
                p.trash_days = d.min(MAX_TRASH_DAYS);
            }
        }
        if let Some(v) = params.get("trashMinAge") {
            if let Ok(s) = parse_duration_secs(v) {
                p.trash_min_age_secs = s.min(MAX_TRASH_MIN_AGE_SECS);
            }
        }
        if let Some(v) = params.get("volTrashDays") {
            if let Ok(d) = v.parse::<u64>() {
                p.vol_trash_days = d.min(MAX_TRASH_DAYS);
            }
        }
        if let Some(v) = params.get("countTrashInQuota") {
            p.count_trash_in_quota = v.eq_ignore_ascii_case("true");
        }
        if let Some(v) = params.get("defaultMaxInodes") {
            if let Ok(n) = v.parse::<i64>() {
                if n > 0 {
                    p.inode_quota = n;
                }
            }
        }
        // Apply StorageClass default QoS if present
        if let Some(v) = params.get("metaIops") {
            if let Ok(n) = v.parse::<u64>() {
                p.meta_iops = n;
            }
        }
        if let Some(v) = params.get("readBw") {
            if let Ok(n) = parse_k8s_quantity(v) {
                p.read_bw = n;
            }
        }
        if let Some(v) = params.get("writeBw") {
            if let Ok(n) = parse_k8s_quantity(v) {
                p.write_bw = n;
            }
        }
        if let Some(v) = params.get("dataIops") {
            if let Ok(n) = v.parse::<u64>() {
                p.data_iops = n;
            }
        }
        if let Some(v) = params.get("ioProfile") {
            let norm = v.trim().to_ascii_lowercase();
            if norm == "stream-direct" || norm == "default" || norm.is_empty() {
                p.io_profile = norm;
            }
        }
        if let Some(v) = params.get("writebackCache") {
            p.writeback_cache = v.eq_ignore_ascii_case("true") || v == "1";
        }

        // Apply tenant PVC annotation overrides strictly clamped within StorageClass boundaries
        p.apply_annotations(annotations);
        p
    }

    /// Apply PVC annotations under strict zero-trust clamping:
    /// Tenants may only tighten limits (never raise flash/inode limits above StorageClass ceilings,
    /// never disable StorageClass QoS or cold tiering, and never supply escaping warmup paths).
    pub fn apply_annotations(&mut self, ann: &HashMap<String, String>) {
        if let Some(v) = ann.get("arcio.io/flash-quota") {
            if let Ok(q) = parse_k8s_quantity(v) {
                if let Ok(qi) = i64::try_from(q) {
                    if qi > 0 {
                        let ceiling = self.flash_quota.min(self.logical_quota);
                        self.flash_quota = qi.min(ceiling);
                    }
                }
            }
        }
        if let Some(v) = ann.get("arcio.io/max-inodes") {
            if let Ok(n) = v.parse::<i64>() {
                if n > 0 {
                    if self.inode_quota > 0 {
                        self.inode_quota = n.min(self.inode_quota);
                    } else {
                        self.inode_quota = n;
                    }
                }
            }
        }
        if let Some(v) = ann.get("arcio.io/meta-iops") {
            if let Ok(n) = v.parse::<u64>() {
                self.meta_iops = clamp_qos_limit(self.meta_iops, n);
            }
        }
        if let Some(v) = ann.get("arcio.io/read-bw") {
            if let Ok(q) = parse_k8s_quantity(v) {
                self.read_bw = clamp_qos_limit(self.read_bw, q);
            }
        }
        if let Some(v) = ann.get("arcio.io/write-bw") {
            if let Ok(q) = parse_k8s_quantity(v) {
                self.write_bw = clamp_qos_limit(self.write_bw, q);
            }
        }
        if let Some(v) = ann.get("arcio.io/data-iops") {
            if let Ok(n) = v.parse::<u64>() {
                self.data_iops = clamp_qos_limit(self.data_iops, n);
            }
        }
        if let Some(v) = ann.get("arcio.io/cool-after") {
            if let Ok(s) = parse_duration_secs(v) {
                if self.cool_after_secs > 0 {
                    // Never allow tenant to disable or lengthen StorageClass-mandated cold tiering
                    if s > 0 {
                        self.cool_after_secs = s.min(self.cool_after_secs);
                    }
                } else {
                    // StorageClass had tiering disabled; tenant may opt-in to cooling
                    self.cool_after_secs = s;
                }
            }
        }
        if let Some(v) = ann.get("arcio.io/trash-days") {
            if let Ok(d) = v.parse::<u64>() {
                self.trash_days = d.min(self.trash_days).min(MAX_TRASH_DAYS);
            }
        }
        if let Some(v) = ann.get("arcio.io/trash-min-age") {
            if let Ok(s) = parse_duration_secs(v) {
                self.trash_min_age_secs = s.min(MAX_TRASH_MIN_AGE_SECS);
            }
        }
        if let Some(v) = ann.get("arcio.io/warmup-paths") {
            self.warmup_paths = v
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .filter_map(|s| validate_relative_subpath(s).ok())
                .map(|p| p.to_string_lossy().into_owned())
                .filter(|s| !s.is_empty())
                .take(MAX_WARMUP_PATHS)
                .collect();
        }
        if let Some(v) = ann.get("arcio.io/io-profile") {
            let norm = v.trim().to_ascii_lowercase();
            if norm == "stream-direct" || norm == "default" || norm.is_empty() {
                self.io_profile = norm;
            }
        }
        if let Some(v) = ann.get("arcio.io/writeback-cache") {
            let s = v.trim();
            if s.eq_ignore_ascii_case("true") || s == "1" {
                self.writeback_cache = true;
            } else if s.eq_ignore_ascii_case("false") || s == "0" {
                self.writeback_cache = false;
            }
        }
    }

    #[inline]
    pub fn is_stream_direct(&self) -> bool {
        self.io_profile.eq_ignore_ascii_case("stream-direct")
    }

    /// Safety margin for writable FUSE Passthrough: max(4 GiB, 5% of logical_quota) for large PVCs,
    /// scaling cleanly to 20% of logical_quota for small PVCs so margin NEVER exceeds logical_quota.
    pub fn passthrough_write_margin(&self) -> i64 {
        if self.logical_quota <= 0 {
            return 0;
        }
        let four_gib = 4i64 * 1024 * 1024 * 1024;
        if self.logical_quota <= four_gib * 2 {
            (self.logical_quota / 5).min(four_gib)
        } else {
            four_gib.max(self.logical_quota / 20)
        }
    }
}

#[inline]
fn clamp_qos_limit(sc_limit: u64, ann_val: u64) -> u64 {
    if sc_limit > 0 {
        // StorageClass enforces a ceiling; tenant cannot disable (0) or raise above sc_limit
        if ann_val > 0 {
            ann_val.min(sc_limit)
        } else {
            sc_limit
        }
    } else {
        // StorageClass left unlimited; tenant may apply a self-imposed positive cap
        ann_val
    }
}

pub fn render_path_pattern(pattern: &str, ns: &str, pvc: &str, pv: &str) -> String {
    let raw = if pattern.is_empty() {
        format!("{}-{}-{}", ns, pvc, pv)
    } else {
        pattern
            .replace("${.PVC.namespace}", ns)
            .replace("${.pvc.namespace}", ns)
            .replace("${.PVC.name}", pvc)
            .replace("${.pvc.name}", pvc)
            .replace("${.PV.name}", pv)
            .replace("${.pv.name}", pv)
    };
    let mut clean: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.' {
                c
            } else {
                '-'
            }
        })
        .collect();
    while clean.contains("..") {
        clean = clean.replace("..", "-");
    }
    let trimmed = clean.trim_matches(['-', '.']);
    if trimmed.is_empty() {
        sanitize_name(pv)
    } else if trimmed.len() > 120 {
        // Preserve collision-resistance when truncating long names by appending 64-bit hash of full input
        let h = xxh3_64(format!("{}\0{}\0{}\0{}", raw, ns, pvc, pv).as_bytes());
        let prefix = trimmed[..103].trim_end_matches(['-', '.']);
        format!("{}-{:016x}", prefix, h)
    } else {
        trimmed.to_string()
    }
}

pub fn parse_k8s_quantity(input: &str) -> Result<u64> {
    let s = input.trim();
    if s.is_empty() || s == "0" {
        return Ok(0);
    }
    let suffixes: &[(&str, u64)] = &[
        ("EiB", 1u64 << 60),
        ("PiB", 1u64 << 50),
        ("TiB", 1u64 << 40),
        ("GiB", 1u64 << 30),
        ("MiB", 1u64 << 20),
        ("KiB", 1u64 << 10),
        ("Ei", 1u64 << 60),
        ("Pi", 1u64 << 50),
        ("Ti", 1u64 << 40),
        ("Gi", 1u64 << 30),
        ("Mi", 1u64 << 20),
        ("Ki", 1u64 << 10),
        ("EB", 1_000_000_000_000_000_000),
        ("PB", 1_000_000_000_000_000),
        ("TB", 1_000_000_000_000),
        ("GB", 1_000_000_000),
        ("MB", 1_000_000),
        ("KB", 1_000),
        ("kB", 1_000),
        ("E", 1_000_000_000_000_000_000),
        ("P", 1_000_000_000_000_000),
        ("T", 1_000_000_000_000),
        ("G", 1_000_000_000),
        ("M", 1_000_000),
        ("K", 1_000),
        ("k", 1_000),
        ("B", 1),
    ];
    for (suf, mult) in suffixes {
        if let Some(num) = s.strip_suffix(suf) {
            let v: f64 = num
                .trim()
                .parse()
                .map_err(|_| anyhow!("invalid quantity: {}", s))?;
            if !v.is_finite() || v < 0.0 {
                bail!("non-finite or negative quantity: {}", s);
            }
            let prod = (v * (*mult as f64)).round();
            // Reject >= 2^63 (note: i64::MAX as f64 rounds UP to 2^63 = 9223372036854775808.0)
            if !prod.is_finite() || prod >= 9_223_372_036_854_775_808.0 {
                bail!("quantity overflow: {}", s);
            }
            return Ok(prod as u64);
        }
    }
    if let Ok(v) = s.parse::<u64>() {
        if v > i64::MAX as u64 {
            bail!("quantity overflow: {}", s);
        }
        return Ok(v);
    }
    // Support Kubernetes decimal/scientific notation (e.g., "1e9", "1.5e6")
    let v: f64 = s.parse().map_err(|_| anyhow!("invalid quantity: {}", s))?;
    if !v.is_finite() || v < 0.0 {
        bail!("non-finite or negative quantity: {}", s);
    }
    let rounded = v.round();
    if !rounded.is_finite() || rounded >= 9_223_372_036_854_775_808.0 {
        bail!("quantity overflow: {}", s);
    }
    Ok(rounded as u64)
}

pub fn parse_duration_secs(input: &str) -> Result<u64> {
    let s = input.trim().to_ascii_lowercase();
    if s.is_empty() || s == "disabled" || s == "none" || s == "off" || s == "0" {
        return Ok(0);
    }
    let (num_str, mult) = if let Some(n) = s.strip_suffix('d') {
        (n.trim(), 86400u64)
    } else if let Some(n) = s.strip_suffix('h') {
        (n.trim(), 3600u64)
    } else if let Some(n) = s.strip_suffix('m') {
        (n.trim(), 60u64)
    } else if let Some(n) = s.strip_suffix('s') {
        (n.trim(), 1u64)
    } else {
        (s.as_str(), 1u64)
    };
    let n = num_str.parse::<u64>()?;
    n.checked_mul(mult)
        .ok_or_else(|| anyhow!("duration overflow: {}", input))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parsers() {
        assert_eq!(parse_k8s_quantity("2Ti").unwrap(), 2u64 << 40);
        assert_eq!(parse_k8s_quantity("500Mi").unwrap(), 500u64 << 20);
        assert_eq!(parse_k8s_quantity("16Ki").unwrap(), 16384);
        assert_eq!(parse_duration_secs("72h").unwrap(), 72 * 3600);
        assert_eq!(parse_duration_secs("5m").unwrap(), 300);
        assert_eq!(parse_duration_secs("disabled").unwrap(), 0);
        assert_eq!(
            render_path_pattern(
                "${.PVC.namespace}-${.PVC.name}-${.PV.name}",
                "ai",
                "data",
                "pvc-1"
            ),
            "ai-data-pvc-1"
        );
    }

    #[test]
    fn test_parsers_reject_nan_inf_overflow() {
        assert!(parse_k8s_quantity("NaNGi").is_err());
        assert!(parse_k8s_quantity("infGi").is_err());
        assert!(parse_k8s_quantity("-10Gi").is_err());
        assert!(parse_k8s_quantity("99999999Pi").is_err());
        assert!(parse_k8s_quantity("8192Pi").is_err());
        assert!(parse_duration_secs("9999999999999999999d").is_err());
    }

    #[test]
    fn test_annotations_cannot_bypass_storageclass_limits() {
        let mut sc = HashMap::new();
        sc.insert("flashRatio".into(), "0.20".into());
        sc.insert("coolAfter".into(), "24h".into());
        sc.insert("defaultMaxInodes".into(), "10000".into());
        sc.insert("metaIops".into(), "500".into());
        sc.insert("readBw".into(), "100Mi".into());
        sc.insert("writeBw".into(), "50Mi".into());
        sc.insert("dataIops".into(), "1000".into());
        sc.insert("trashDays".into(), "7".into());

        let mut evil_ann = HashMap::new();
        evil_ann.insert("arcio.io/flash-quota".into(), "100Ti".into());
        evil_ann.insert("arcio.io/max-inodes".into(), "0".into());
        evil_ann.insert("arcio.io/meta-iops".into(), "0".into());
        evil_ann.insert("arcio.io/read-bw".into(), "999Gi".into());
        evil_ann.insert("arcio.io/write-bw".into(), "0".into());
        evil_ann.insert("arcio.io/data-iops".into(), "999999".into());
        evil_ann.insert("arcio.io/cool-after".into(), "disabled".into());
        evil_ann.insert("arcio.io/trash-days".into(), "999".into());
        evil_ann.insert("arcio.io/trash-min-age".into(), "9999999d".into());
        evil_ann.insert(
            "arcio.io/warmup-paths".into(),
            "../../victim/data, valid/sub".into(),
        );

        let p = VolumePolicy::from_params(100 << 30, &sc, &evil_ann, false);
        assert_eq!(p.flash_quota, 20 << 30);
        assert_eq!(p.inode_quota, 10000);
        assert_eq!(p.meta_iops, 500);
        assert_eq!(p.read_bw, 100 << 20);
        assert_eq!(p.write_bw, 50 << 20);
        assert_eq!(p.data_iops, 1000);
        assert_eq!(p.cool_after_secs, 24 * 3600);
        assert_eq!(p.trash_days, 7);
        assert_eq!(p.trash_min_age_secs, MAX_TRASH_MIN_AGE_SECS);
        assert_eq!(p.warmup_paths, vec!["valid/sub".to_string()]);
    }

    #[test]
    fn test_long_path_pattern_collision_resistant() {
        let long_ns = "a".repeat(80);
        let long_pvc = "b".repeat(80);
        let r1 = render_path_pattern("${.PVC.namespace}-${.PVC.name}-${.PV.name}", &long_ns, &long_pvc, "pv-1");
        let r2 = render_path_pattern("${.PVC.namespace}-${.PVC.name}-${.PV.name}", &long_ns, &long_pvc, "pv-2");
        assert_ne!(r1, r2);
        assert!(r1.len() <= 120);
        assert!(r2.len() <= 120);
    }

    #[test]
    fn test_small_pvc_passthrough_margin_never_exceeds_quota() {
        let small_p = VolumePolicy {
            logical_quota: 10_000,
            ..Default::default()
        };
        assert_eq!(small_p.passthrough_write_margin(), 2_000);
        assert!(small_p.passthrough_write_margin() < small_p.logical_quota);

        let large_p = VolumePolicy {
            logical_quota: 100i64 << 30,
            ..Default::default()
        };
        assert_eq!(large_p.passthrough_write_margin(), 5i64 << 30);
    }

    #[test]
    fn test_k8s_quantity_extended_suffixes_and_save_if_absent_atomic() {
        assert_eq!(parse_k8s_quantity("10k").unwrap(), 10_000);
        assert_eq!(parse_k8s_quantity("2kB").unwrap(), 2_000);
        assert_eq!(parse_k8s_quantity("1Ei").unwrap(), 1u64 << 60);
        assert_eq!(parse_k8s_quantity("1e9").unwrap(), 1_000_000_000);
        assert_eq!(parse_k8s_quantity("1.5e6").unwrap(), 1_500_000);
        assert!(parse_k8s_quantity(&u64::MAX.to_string()).is_err());

        let dir = std::env::temp_dir().join(format!("arcio_meta_atomic_{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let meta_path = dir.join(".meta.json");
        let m1 = VolumeMeta::new("v1".into(), "ns".into(), "pvc".into(), "pv".into(), 7, "arcio/".into());
        let m2 = VolumeMeta::new("v1".into(), "ns".into(), "pvc".into(), "pv".into(), 7, "arcio/".into());
        assert!(m1.save_if_absent_atomic(&meta_path).unwrap());
        assert!(!m2.save_if_absent_atomic(&meta_path).unwrap());
        let loaded = VolumeMeta::load(&meta_path).unwrap();
        assert_eq!(loaded.vol_uuid, m1.vol_uuid);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
