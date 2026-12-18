use crate::paths::{set_path_mode, PoolPaths};
use crate::xattr::validate_managed_object_id;
use anyhow::{bail, Result};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum BlobKind {
    Pack,
    Large,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BlobMeta {
    pub blob_id: String,
    pub s3_key: String,
    pub kind: BlobKind,
    pub total_bytes: i64,
    pub created_at_secs: u64,
    /// Relative paths inside data/ at pack creation time (for tail-pinning repack)
    #[serde(default)]
    pub member_paths: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InflightRecord {
    pub blob_id: String,
    pub s3_key: String,
    pub created_at_secs: u64,
}

pub struct BlobLedger {
    paths: PoolPaths,
}

impl BlobLedger {
    pub fn new(paths: PoolPaths) -> Self {
        Self { paths }
    }

    pub fn ensure_volume_ledger(&self, vol_id: &str) -> Result<()> {
        let meta_dir = self.paths.volume_blob_meta_dir(vol_id)?;
        let inflight_dir = self.paths.volume_inflight_dir(vol_id)?;
        std::fs::create_dir_all(&meta_dir)?;
        std::fs::create_dir_all(&inflight_dir)?;
        let _ = set_path_mode(&meta_dir, 0o700);
        let _ = set_path_mode(&inflight_dir, 0o700);
        Ok(())
    }

    fn safe_blob_filename(blob_id: &str) -> Result<String> {
        validate_managed_object_id(blob_id, true)?;
        let safe = blob_id.replace('/', "__");
        if safe.is_empty() || safe == "." || safe == ".." || safe.contains("..") {
            bail!("unsafe blob filename for '{}'", blob_id);
        }
        Ok(safe)
    }

    /// Record a per-blob inflight marker atomically (never clobbered by concurrent uploads).
    pub fn record_inflight(&self, vol_id: &str, blob_id: &str, s3_key: &str) -> Result<()> {
        self.ensure_volume_ledger(vol_id)?;
        let safe_id = Self::safe_blob_filename(blob_id)?;
        let dir = self.paths.volume_inflight_dir(vol_id)?;
        let path = dir.join(format!("{}.inflight", safe_id));
        let tmp = dir.join(format!(
            "{}.inflight.tmp.{}",
            safe_id,
            Uuid::new_v4().simple()
        ));
        let rec = InflightRecord {
            blob_id: blob_id.to_string(),
            s3_key: s3_key.to_string(),
            created_at_secs: now_secs(),
        };
        let payload = serde_json::to_vec(&rec)?;
        {
            let mut f = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .mode(0o600)
                .open(&tmp)?;
            f.write_all(&payload)?;
            f.sync_all()?;
        }
        std::fs::rename(&tmp, &path)?;
        if let Ok(df) = File::open(&dir) {
            let _ = df.sync_all();
        }
        Ok(())
    }

    /// Remove the specific inflight marker after a blob is committed (or aborted).
    pub fn remove_inflight(&self, vol_id: &str, blob_id: &str) -> Result<()> {
        let safe_id = Self::safe_blob_filename(blob_id)?;
        let path = self
            .paths
            .volume_inflight_dir(vol_id)?
            .join(format!("{}.inflight", safe_id));
        if path.exists() {
            let _ = std::fs::remove_file(&path);
        }
        Ok(())
    }

    pub fn write_meta(&self, vol_id: &str, meta: &BlobMeta) -> Result<()> {
        self.ensure_volume_ledger(vol_id)?;
        let safe_id = Self::safe_blob_filename(&meta.blob_id)?;
        let meta_dir = self.paths.volume_blob_meta_dir(vol_id)?;
        let path = meta_dir.join(format!("{}.meta", safe_id));
        let tmp = meta_dir.join(format!("{}.meta.tmp.{}", safe_id, Uuid::new_v4().simple()));
        let payload = serde_json::to_vec(meta)?;
        {
            let mut f = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .mode(0o600)
                .open(&tmp)?;
            f.write_all(&payload)?;
            f.sync_all()?;
        }
        std::fs::rename(&tmp, &path)?;
        if let Ok(df) = File::open(&meta_dir) {
            let _ = df.sync_all();
        }
        Ok(())
    }

    /// Lock-free single-syscall O_APPEND record into daily-rotated node delta log:
    /// positive for clone, negative for delete/hydration.
    pub fn append_ref_delta(
        &self,
        vol_id: &str,
        node_name: &str,
        blob_id: &str,
        delta_bytes: i64,
    ) -> Result<()> {
        if delta_bytes == 0 {
            return Ok(());
        }
        validate_managed_object_id(blob_id, true)?;
        self.ensure_volume_ledger(vol_id)?;
        let day_tag = Utc::now().format("%Y%m%d").to_string();
        let path = self
            .paths
            .volume_ref_deltas_dated_log(vol_id, node_name, &day_tag)?;
        let line = format!("{}\t{}\n", blob_id, delta_bytes);
        let mut f = OpenOptions::new()
            .create(true)
            .append(true)
            .mode(0o600)
            .open(path)?;
        // Single contiguous write_all guarantees atomic O_APPEND (< PIPE_BUF)
        f.write_all(line.as_bytes())?;
        f.sync_data()?;
        Ok(())
    }

    /// Read orphan inflight markers older than `min_age_secs` that lack a committed `.meta` file.
    pub fn find_orphan_inflight(
        &self,
        vol_id: &str,
        min_age_secs: u64,
    ) -> Result<Vec<(String, String)>> {
        let meta_dir = self.paths.volume_blob_meta_dir(vol_id)?;
        let inflight_dir = self.paths.volume_inflight_dir(vol_id)?;
        let now = now_secs();
        let mut orphans = Vec::new();

        if inflight_dir.exists() {
            if let Ok(rd) = std::fs::read_dir(&inflight_dir) {
                for ent in rd.flatten() {
                    let p = ent.path();
                    if p.extension().and_then(|e| e.to_str()) != Some("inflight") {
                        continue;
                    }
                    if let Ok(raw) = std::fs::read(&p) {
                        if let Ok(rec) = serde_json::from_slice::<InflightRecord>(&raw) {
                            if let Ok(safe_id) = Self::safe_blob_filename(&rec.blob_id) {
                                let meta_path = meta_dir.join(format!("{}.meta", safe_id));
                                if meta_path.exists() {
                                    // Already committed; remove stale marker
                                    let _ = std::fs::remove_file(&p);
                                } else if now.saturating_sub(rec.created_at_secs) >= min_age_secs {
                                    orphans.push((rec.blob_id, rec.s3_key));
                                }
                            }
                        }
                    }
                }
            }
        }

        // Also inspect legacy inflight.log if present and aged out
        let legacy_path = self.paths.volume_inflight_log(vol_id)?;
        if legacy_path.exists() {
            let legacy_age = std::fs::metadata(&legacy_path)
                .ok()
                .and_then(|m| m.modified().ok())
                .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                .map(|d| now.saturating_sub(d.as_secs()))
                .unwrap_or(0);
            if legacy_age >= min_age_secs {
                if let Ok(f) = File::open(&legacy_path) {
                    for line in BufReader::new(f).lines().map_while(Result::ok) {
                        if let Some((blob_id, s3_key)) = line.split_once('\t') {
                            if let Ok(safe_id) = Self::safe_blob_filename(blob_id) {
                                let meta_path = meta_dir.join(format!("{}.meta", safe_id));
                                if !meta_path.exists() {
                                    orphans.push((blob_id.to_string(), s3_key.to_string()));
                                }
                            }
                        }
                    }
                }
            }
        }

        Ok(orphans)
    }

    /// Fold all node ref_deltas logs and compute live_ref_bytes for every committed blob.
    /// Also prunes historical daily delta logs whose blobs have all been GC'd.
    pub fn fold_volume_blobs(&self, vol_id: &str) -> Result<Vec<(BlobMeta, i64)>> {
        let dir = self.paths.volume_blobs_dir(vol_id)?;
        let meta_dir = self.paths.volume_blob_meta_dir(vol_id)?;
        if !meta_dir.exists() {
            return Ok(Vec::new());
        }

        let mut live_metas = Vec::new();
        let mut live_ids: HashSet<String> = HashSet::new();
        for ent in std::fs::read_dir(&meta_dir)?.flatten() {
            let p = ent.path();
            if p.extension().and_then(|e| e.to_str()) != Some("meta") {
                continue;
            }
            if let Ok(raw) = std::fs::read(&p) {
                if let Ok(meta) = serde_json::from_slice::<BlobMeta>(&raw) {
                    live_ids.insert(meta.blob_id.clone());
                    live_metas.push(meta);
                }
            }
        }

        let today_suffix = format!("_{}.log", Utc::now().format("%Y%m%d"));
        let mut deltas: HashMap<String, i64> = HashMap::new();
        if let Ok(rd) = std::fs::read_dir(&dir) {
            for ent in rd.flatten() {
                let fname = ent.file_name();
                let s = fname.to_string_lossy();
                if s.starts_with("ref_deltas_") && s.ends_with(".log") {
                    let mut references_live = false;
                    if let Ok(f) = File::open(ent.path()) {
                        for line in BufReader::new(f).lines().map_while(Result::ok) {
                            if let Some((bid, dstr)) = line.split_once('\t') {
                                if let Ok(d) = dstr.parse::<i64>() {
                                    if live_ids.contains(bid) {
                                        references_live = true;
                                        let acc = deltas.entry(bid.to_string()).or_insert(0);
                                        *acc = acc.saturating_add(d);
                                    }
                                }
                            }
                        }
                    }
                    // Safe GC of old daily delta files whose referenced blobs are all deleted
                    if !references_live && !s.ends_with(&today_suffix) {
                        // Only prune dated logs (ref_deltas_<node>_YYYYMMDD.log)
                        if s.len() > 24 && s.as_bytes()[s.len() - 13] == b'_' {
                            let _ = std::fs::remove_file(ent.path());
                        }
                    }
                }
            }
        }

        let mut results = Vec::with_capacity(live_metas.len());
        for meta in live_metas {
            let delta = deltas.get(&meta.blob_id).copied().unwrap_or(0);
            let live = meta.total_bytes.saturating_add(delta);
            results.push((meta, live));
        }
        Ok(results)
    }

    pub fn remove_meta(&self, vol_id: &str, blob_id: &str) -> Result<()> {
        let safe_id = Self::safe_blob_filename(blob_id)?;
        let path = self
            .paths
            .volume_blob_meta_dir(vol_id)?
            .join(format!("{}.meta", safe_id));
        if Path::new(&path).exists() {
            let _ = std::fs::remove_file(path);
        }
        Ok(())
    }
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_per_blob_inflight_and_orphan_detection() {
        let dir = std::env::temp_dir().join(format!("arcio_ledger_test_{}", Uuid::new_v4()));
        let paths = PoolPaths::new(&dir);
        paths.ensure_base_dirs().unwrap();
        let ledger = BlobLedger::new(paths);

        ledger
            .record_inflight("vol-a", "2026-12/p_1.tar", "arcio/volumes/vol-a/packs/2026-12/p_1.tar")
            .unwrap();
        ledger
            .record_inflight("vol-a", "2026-12/p_2.tar", "arcio/volumes/vol-a/packs/2026-12/p_2.tar")
            .unwrap();

        // Removing inflight for p_1 must NOT erase p_2
        ledger.remove_inflight("vol-a", "2026-12/p_1.tar").unwrap();
        let orphans = ledger.find_orphan_inflight("vol-a", 0).unwrap();
        assert_eq!(orphans.len(), 1);
        assert_eq!(orphans[0].0, "2026-12/p_2.tar");

        // Fresh inflight is skipped when min_age_secs is high
        let aged = ledger.find_orphan_inflight("vol-a", 3600).unwrap();
        assert!(aged.is_empty());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_blob_ledger_concurrent_append_ref_deltas_integrity() {
        let dir = std::env::temp_dir().join(format!("arcio_ledger_conc_{}", Uuid::new_v4()));
        let paths = PoolPaths::new(&dir);
        paths.ensure_base_dirs().unwrap();
        let ledger = std::sync::Arc::new(BlobLedger::new(paths));
        ledger
            .write_meta(
                "vol-conc",
                &BlobMeta {
                    blob_id: "2026-12/p_1.tar".into(),
                    s3_key: "arcio/volumes/vol-conc/packs/2026-12/p_1.tar".into(),
                    kind: BlobKind::Pack,
                    total_bytes: 10000,
                    created_at_secs: now_secs(),
                    member_paths: vec![],
                },
            )
            .unwrap();

        let mut handles = Vec::new();
        for t in 0..8usize {
            let l = ledger.clone();
            handles.push(std::thread::spawn(move || {
                let node = format!("node-{}", t % 2);
                for _ in 0..50 {
                    l.append_ref_delta("vol-conc", &node, "2026-12/p_1.tar", -10)
                        .unwrap();
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }

        // 8 threads * 50 * (-10) = -4000 => live_bytes must equal 10000 - 4000 = 6000 exactly
        let folded = ledger.fold_volume_blobs("vol-conc").unwrap();
        let (_, live_bytes) = folded
            .iter()
            .find(|(m, _)| m.blob_id == "2026-12/p_1.tar")
            .unwrap();
        assert_eq!(*live_bytes, 6000);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
