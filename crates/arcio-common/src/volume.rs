use anyhow::{anyhow, bail, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::Path;
use uuid::Uuid;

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
            vol_id,
            vol_uuid: *Uuid::new_v4().as_bytes(),
            namespace,
            pvc_name,
            pv_name,
            created_at_ms: now,
            vol_trash_days,
            s3_prefix,
        }
    }

    pub fn load(path: &Path) -> Result<Self> {
        let data = std::fs::read_to_string(path)?;
        Ok(serde_json::from_str(&data)?)
    }

    pub fn save_atomic(&self, path: &Path) -> Result<()> {
        let tmp = path.with_extension("json.tmp");
        let data = serde_json::to_string_pretty(self)?;
        std::fs::write(&tmp, data)?;
        std::fs::rename(&tmp, path)?;
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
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
        let mut p = Self::default();
        p.is_rwo = is_rwo;
        if capacity_bytes > 0 {
            p.logical_quota = capacity_bytes;
        }
        if let Some(v) = params.get("flashRatio") {
            if let Ok(r) = v.parse::<f64>() {
                p.flash_ratio = r.clamp(0.01, 1.0);
            }
        }
        p.flash_quota = ((p.logical_quota as f64) * p.flash_ratio).round() as i64;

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
                p.trash_days = d;
            }
        }
        if let Some(v) = params.get("trashMinAge") {
            if let Ok(s) = parse_duration_secs(v) {
                p.trash_min_age_secs = s;
            }
        }
        if let Some(v) = params.get("volTrashDays") {
            if let Ok(d) = v.parse::<u64>() {
                p.vol_trash_days = d;
            }
        }
        if let Some(v) = params.get("countTrashInQuota") {
            p.count_trash_in_quota = v.eq_ignore_ascii_case("true");
        }
        if let Some(v) = params.get("defaultMaxInodes") {
            if let Ok(n) = v.parse::<i64>() {
                p.inode_quota = n;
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

        // Apply dynamic PVC annotation overrides
        p.apply_annotations(annotations);
        p
    }

    pub fn apply_annotations(&mut self, ann: &HashMap<String, String>) {
        if let Some(v) = ann.get("arcio.io/flash-quota") {
            if let Ok(q) = parse_k8s_quantity(v) {
                self.flash_quota = q as i64;
            }
        }
        if let Some(v) = ann.get("arcio.io/max-inodes") {
            if let Ok(n) = v.parse::<i64>() {
                self.inode_quota = n;
            }
        }
        if let Some(v) = ann.get("arcio.io/meta-iops") {
            if let Ok(n) = v.parse::<u64>() {
                self.meta_iops = n;
            }
        } else {
            // Keep existing unless explicitly set to 0
        }
        if let Some(v) = ann.get("arcio.io/read-bw") {
            if let Ok(q) = parse_k8s_quantity(v) {
                self.read_bw = q;
            }
        }
        if let Some(v) = ann.get("arcio.io/write-bw") {
            if let Ok(q) = parse_k8s_quantity(v) {
                self.write_bw = q;
            }
        }
        if let Some(v) = ann.get("arcio.io/data-iops") {
            if let Ok(n) = v.parse::<u64>() {
                self.data_iops = n;
            }
        }
        if let Some(v) = ann.get("arcio.io/cool-after") {
            if let Ok(s) = parse_duration_secs(v) {
                self.cool_after_secs = s;
            }
        }
        if let Some(v) = ann.get("arcio.io/trash-days") {
            if let Ok(d) = v.parse::<u64>() {
                self.trash_days = d;
            }
        }
        if let Some(v) = ann.get("arcio.io/trash-min-age") {
            if let Ok(s) = parse_duration_secs(v) {
                self.trash_min_age_secs = s;
            }
        }
        if let Some(v) = ann.get("arcio.io/warmup-paths") {
            self.warmup_paths = v
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect();
        }
    }

    /// Safety margin for writable FUSE Passthrough: max(4 GiB, 5% of logical_quota)
    /// For small test PVCs (< 4 GiB), scales gracefully to 20% of logical_quota so quota enforcement stays tight.
    pub fn passthrough_write_margin(&self) -> i64 {
        let four_gib = 4i64 * 1024 * 1024 * 1024;
        if self.logical_quota <= four_gib * 2 {
            (self.logical_quota / 5).max(16 * 1024 * 1024)
        } else {
            four_gib.max(self.logical_quota / 20)
        }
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
    let clean: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.' {
                c
            } else {
                '-'
            }
        })
        .collect();
    let trimmed = clean.trim_matches(|c| c == '-' || c == '.');
    if trimmed.is_empty() {
        pv.to_string()
    } else if trimmed.len() > 120 {
        trimmed[..120].to_string()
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
        ("PiB", 1u64 << 50),
        ("TiB", 1u64 << 40),
        ("GiB", 1u64 << 30),
        ("MiB", 1u64 << 20),
        ("KiB", 1u64 << 10),
        ("Pi", 1u64 << 50),
        ("Ti", 1u64 << 40),
        ("Gi", 1u64 << 30),
        ("Mi", 1u64 << 20),
        ("Ki", 1u64 << 10),
        ("PB", 1_000_000_000_000_000),
        ("TB", 1_000_000_000_000),
        ("GB", 1_000_000_000),
        ("MB", 1_000_000),
        ("KB", 1_000),
        ("P", 1_000_000_000_000_000),
        ("T", 1_000_000_000_000),
        ("G", 1_000_000_000),
        ("M", 1_000_000),
        ("K", 1_000),
        ("B", 1),
    ];
    for (suf, mult) in suffixes {
        if let Some(num) = s.strip_suffix(suf) {
            let v: f64 = num
                .trim()
                .parse()
                .map_err(|_| anyhow!("invalid quantity: {}", s))?;
            if v < 0.0 {
                bail!("negative quantity: {}", s);
            }
            return Ok((v * (*mult as f64)).round() as u64);
        }
    }
    Ok(s.parse::<u64>()?)
}

pub fn parse_duration_secs(input: &str) -> Result<u64> {
    let s = input.trim().to_ascii_lowercase();
    if s.is_empty() || s == "disabled" || s == "none" || s == "off" || s == "0" {
        return Ok(0);
    }
    let mult = if let Some(n) = s.strip_suffix('d') {
        return Ok(n.trim().parse::<u64>()? * 86400);
    } else if let Some(n) = s.strip_suffix('h') {
        return Ok(n.trim().parse::<u64>()? * 3600);
    } else if let Some(n) = s.strip_suffix('m') {
        return Ok(n.trim().parse::<u64>()? * 60);
    } else if let Some(n) = s.strip_suffix('s') {
        return Ok(n.trim().parse::<u64>()?);
    } else {
        1u64
    };
    Ok(s.parse::<u64>()? * mult)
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
            render_path_pattern("${.PVC.namespace}-${.PVC.name}-${.PV.name}", "ai", "data", "pvc-1"),
            "ai-data-pvc-1"
        );
    }
}
