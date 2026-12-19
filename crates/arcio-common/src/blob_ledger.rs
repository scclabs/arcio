use crate::paths::{apply_control_perms, PoolPaths};
use crate::xattr::validate_managed_object_id;
use anyhow::{bail, Result};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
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
        let vol_blobs = self.paths.volume_blobs_dir(vol_id)?;
        let meta_dir = self.paths.volume_blob_meta_dir(vol_id)?;
        let inflight_dir = self.paths.volume_inflight_dir(vol_id)?;
        std::fs::create_dir_all(&meta_dir)?;
        std::fs::create_dir_all(&inflight_dir)?;
        apply_control_perms(&vol_blobs, true);
        apply_control_perms(&meta_dir, true);
        apply_control_perms(&inflight_dir, true);
        Ok(())
    }

    fn safe_blob_filename(blob_id: &str) -> Result<String> {
        validate_managed_object_id(blob_id, true)?;
        let safe = blob_id.replace('/', "__");
        if safe.is_empty()
            || safe.len() > 190
            || safe == "."
            || safe == ".."
            || safe.contains("..")
        {
            bail!("unsafe blob filename for '{}'", blob_id);
        }
        Ok(safe)
    }

    pub fn inflight_marker_path(&self, vol_id: &str, blob_id: &str) -> Result<PathBuf> {
        let safe_id = Self::safe_blob_filename(blob_id)?;
        Ok(self
            .paths
            .volume_inflight_dir(vol_id)?
            .join(format!("{}.inflight", safe_id)))
    }

    pub fn meta_file_path(&self, vol_id: &str, blob_id: &str) -> Result<PathBuf> {
        let safe_id = Self::safe_blob_filename(blob_id)?;
        Ok(self
            .paths
            .volume_blob_meta_dir(vol_id)?
            .join(format!("{}.meta", safe_id)))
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
        let write_res: Result<()> = (|| {
            let mut f = OpenOptions::new()
                .create_new(true)
                .write(true)
                .mode(0o660)
                .open(&tmp)?;
            apply_control_perms(&tmp, false);
            f.write_all(&payload)?;
            f.sync_all()?;
            drop(f);
            std::fs::rename(&tmp, &path)?;
            Ok(())
        })();
        if let Err(e) = write_res {
            let _ = std::fs::remove_file(&tmp);
            return Err(e);
        }
        if let Ok(df) = File::open(&dir) {
            let _ = df.sync_all();
        }
        Ok(())
    }

    /// Check if an inflight marker still exists (not already claimed/reaped by GC).
    pub fn inflight_exists(&self, vol_id: &str, blob_id: &str) -> bool {
        self.inflight_marker_path(vol_id, blob_id)
            .map(|p| p.exists())
            .unwrap_or(false)
    }

    /// Atomically claim an aged inflight marker for GC (`<id>.inflight` -> `<id>.reaping`) and
    /// re-verify that no `.meta` file exists, eliminating the upload-complete vs GC-delete TOCTOU race.
    pub fn claim_orphan_inflight_for_reap(&self, vol_id: &str, blob_id: &str) -> Result<bool> {
        const COMMIT_STALE_SECS: u64 = 300;
        let inflight_path = self.inflight_marker_path(vol_id, blob_id)?;
        let meta_path = self.meta_file_path(vol_id, blob_id)?;
        let safe_id = Self::safe_blob_filename(blob_id)?;
        let inflight_dir = self.paths.volume_inflight_dir(vol_id)?;
        let committing_path = inflight_dir.join(format!("{}.committing", safe_id));
        let reaping_path = inflight_dir.join(format!("{}.reaping", safe_id));
        if meta_path.exists() {
            let _ = std::fs::remove_file(&inflight_path);
            let _ = std::fs::remove_file(&committing_path);
            let _ = std::fs::remove_file(&reaping_path);
            return Ok(false);
        }
        if reaping_path.exists() {
            return Ok(true);
        }
        match std::fs::rename(&inflight_path, &reaping_path) {
            Ok(()) => {
                if meta_path.exists() {
                    let _ = std::fs::remove_file(&reaping_path);
                    return Ok(false);
                }
                Ok(true)
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                // If uploader won the rename race (.inflight -> .committing), do NOT reap unless
                // the commit itself crashed and stayed stale past COMMIT_STALE_SECS.
                if let Ok(md) = std::fs::metadata(&committing_path) {
                    use std::os::unix::fs::MetadataExt;
                    let ctime_age = now_secs().saturating_sub(md.ctime().max(0) as u64);
                    if ctime_age < COMMIT_STALE_SECS {
                        return Ok(false);
                    }
                    if std::fs::rename(&committing_path, &reaping_path).is_ok() {
                        if meta_path.exists() {
                            let _ = std::fs::remove_file(&reaping_path);
                            return Ok(false);
                        }
                        return Ok(true);
                    }
                    return Ok(false);
                }
                // Only fall back for legacy single-file inflight.log when no per-blob marker exists
                let legacy = self.paths.volume_inflight_log(vol_id)?;
                Ok(legacy.exists() && !meta_path.exists())
            }
            Err(_) => Ok(false),
        }
    }

    /// Commit `BlobMeta` only if the per-blob `.inflight` marker has not been claimed by orphan GC.
    /// Atomically renames `<id>.inflight` -> `<id>.committing` BEFORE writing `.meta` so GC and
    /// commit are mutually exclusive via POSIX rename and a concurrent `find_orphan_inflight` tick
    /// can never delete `.inflight` and roll back a valid upload.
    /// Returns `Ok(true)` if committed safely; `Ok(false)` if GC already claimed the upload for deletion.
    pub fn commit_meta_if_inflight(&self, vol_id: &str, meta: &BlobMeta) -> Result<bool> {
        let inflight_path = self.inflight_marker_path(vol_id, &meta.blob_id)?;
        let safe_id = Self::safe_blob_filename(&meta.blob_id)?;
        let committing_path = self
            .paths
            .volume_inflight_dir(vol_id)?
            .join(format!("{}.committing", safe_id));
        match std::fs::rename(&inflight_path, &committing_path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(e.into()),
        }
        if let Err(e) = self.write_meta(vol_id, meta) {
            let _ = std::fs::rename(&committing_path, &inflight_path);
            return Err(e);
        }
        match std::fs::remove_file(&committing_path) {
            Ok(()) => Ok(true),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                // Orphan GC claimed `<id>.committing -> <id>.reaping` while `write_meta` was running
                // and may already be deleting the S3 object; roll back `.meta` and abort stubbing!
                let _ = self.remove_meta(vol_id, &meta.blob_id);
                Ok(false)
            }
            Err(e) => Err(e.into()),
        }
    }

    /// Two-phase GC grace check: first observation creates `<safe_id>.gc_pending`; returns `true`
    /// only after `grace_secs` have elapsed with `live_bytes <= 0`.
    pub fn check_or_mark_gc_grace(
        &self,
        vol_id: &str,
        blob_id: &str,
        grace_secs: u64,
    ) -> Result<bool> {
        if grace_secs == 0 {
            return Ok(true);
        }
        let safe_id = Self::safe_blob_filename(blob_id)?;
        let meta_dir = self.paths.volume_blob_meta_dir(vol_id)?;
        let marker = meta_dir.join(format!("{}.gc_pending", safe_id));
        let now = now_secs();
        if let Ok(md) = std::fs::metadata(&marker) {
            let age = md
                .modified()
                .ok()
                .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                .map(|d| now.saturating_sub(d.as_secs()))
                .unwrap_or(0);
            return Ok(age >= grace_secs);
        }
        let f = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(false)
            .mode(0o660)
            .open(&marker)?;
        apply_control_perms(&marker, false);
        let _ = f.sync_all();
        Ok(false)
    }

    /// Clear any `.gc_pending` marker (e.g., if a blob was resurrected by clone or deleted).
    pub fn clear_gc_grace(&self, vol_id: &str, blob_id: &str) {
        if let (Ok(safe_id), Ok(meta_dir)) = (
            Self::safe_blob_filename(blob_id),
            self.paths.volume_blob_meta_dir(vol_id),
        ) {
            let marker = meta_dir.join(format!("{}.gc_pending", safe_id));
            if marker.exists() {
                let _ = std::fs::remove_file(marker);
            }
        }
    }

    /// Remove the specific inflight (or `.reaping`) marker after a blob is committed or reaped.
    pub fn remove_inflight(&self, vol_id: &str, blob_id: &str) -> Result<()> {
        let safe_id = Self::safe_blob_filename(blob_id)?;
        let dir = self.paths.volume_inflight_dir(vol_id)?;
        let path = dir.join(format!("{}.inflight", safe_id));
        if path.exists() {
            let _ = std::fs::remove_file(&path);
        }
        let reaping = dir.join(format!("{}.reaping", safe_id));
        if reaping.exists() {
            let _ = std::fs::remove_file(&reaping);
        }
        let committing = self
            .paths
            .volume_inflight_dir(vol_id)?
            .join(format!("{}.committing", safe_id));
        if committing.exists() {
            let _ = std::fs::remove_file(&committing);
        }
        Ok(())
    }

    /// Remove legacy `inflight.log` once all its aged orphan records have been processed.
    pub fn remove_legacy_inflight_log(&self, vol_id: &str) -> Result<()> {
        let legacy_path = self.paths.volume_inflight_log(vol_id)?;
        if legacy_path.exists() {
            let _ = std::fs::remove_file(&legacy_path);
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
        let write_res: Result<()> = (|| {
            let mut f = OpenOptions::new()
                .create_new(true)
                .write(true)
                .mode(0o660)
                .open(&tmp)?;
            apply_control_perms(&tmp, false);
            f.write_all(&payload)?;
            f.sync_all()?;
            drop(f);
            std::fs::rename(&tmp, &path)?;
            Ok(())
        })();
        if let Err(e) = write_res {
            let _ = std::fs::remove_file(&tmp);
            return Err(e);
        }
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
            .mode(0o660)
            .open(&path)?;
        apply_control_perms(&path, false);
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
            const COMMIT_STALE_SECS: u64 = 300;
            if let Ok(rd) = std::fs::read_dir(&inflight_dir) {
                for ent in rd.flatten() {
                    let p = ent.path();
                    let ext = p.extension().and_then(|e| e.to_str());
                    if ext != Some("inflight") && ext != Some("reaping") && ext != Some("committing")
                    {
                        continue;
                    }
                    if let Ok(raw) = std::fs::read(&p) {
                        if let Ok(rec) = serde_json::from_slice::<InflightRecord>(&raw) {
                            if let Ok(safe_id) = Self::safe_blob_filename(&rec.blob_id) {
                                let meta_path = meta_dir.join(format!("{}.meta", safe_id));
                                if meta_path.exists() {
                                    // Already committed; remove stale marker
                                    let _ = std::fs::remove_file(&p);
                                } else if ext == Some("committing") {
                                    use std::os::unix::fs::MetadataExt;
                                    let ctime_age = std::fs::metadata(&p)
                                        .map(|md| now.saturating_sub(md.ctime().max(0) as u64))
                                        .unwrap_or(0);
                                    if ctime_age >= min_age_secs.max(COMMIT_STALE_SECS) {
                                        orphans.push((rec.blob_id, rec.s3_key));
                                    }
                                } else if ext == Some("reaping")
                                    || now.saturating_sub(rec.created_at_secs) >= min_age_secs
                                {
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
    /// Propagates any I/O error instead of returning partial counts (prevents premature S3 GC deletion).
    /// Safely prunes only dated logs (`_YYYYMMDD.log`, strictly older than 48h and fully read) whose blobs are gone.
    pub fn fold_volume_blobs(&self, vol_id: &str) -> Result<Vec<(BlobMeta, i64)>> {
        let dir = self.paths.volume_blobs_dir(vol_id)?;
        let meta_dir = self.paths.volume_blob_meta_dir(vol_id)?;
        if !meta_dir.exists() {
            return Ok(Vec::new());
        }

        let mut live_metas = Vec::new();
        let mut live_ids: HashSet<String> = HashSet::new();
        for ent_res in std::fs::read_dir(&meta_dir)? {
            let ent = ent_res?;
            let p = ent.path();
            if p.extension().and_then(|e| e.to_str()) != Some("meta") {
                continue;
            }
            let raw = std::fs::read(&p)?;
            if let Ok(meta) = serde_json::from_slice::<BlobMeta>(&raw) {
                live_ids.insert(meta.blob_id.clone());
                live_metas.push(meta);
            }
        }

        let today = Utc::now();
        let today_suffix = format!("_{}.log", today.format("%Y%m%d"));
        let yesterday_suffix = format!(
            "_{}.log",
            (today - chrono::Duration::days(1)).format("%Y%m%d")
        );
        let now = now_secs();
        let mut deltas: HashMap<String, i64> = HashMap::new();
        for ent_res in std::fs::read_dir(&dir)? {
            let ent = ent_res?;
            let fname = ent.file_name();
            let s = fname.to_string_lossy();
            if s.starts_with("ref_deltas_") && s.ends_with(".log") {
                let mut references_live = false;
                let path = ent.path();
                let f = match File::open(&path) {
                    Ok(f) => f,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(e) => return Err(e.into()),
                };
                for line_res in BufReader::new(f).lines() {
                    let line = line_res?;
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
                // Safe GC of old dated delta files: strict `_YYYYMMDD.log` (8 ASCII digits),
                // NOT today or yesterday (protects against UTC midnight / NTP clock skew),
                // and mtime strictly >= 48h old.
                if !references_live
                    && !s.ends_with(&today_suffix)
                    && !s.ends_with(&yesterday_suffix)
                    && is_dated_ref_delta_log(&s)
                {
                    let mtime_age = std::fs::metadata(&path)
                        .ok()
                        .and_then(|m| m.modified().ok())
                        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                        .map(|d| now.saturating_sub(d.as_secs()))
                        .unwrap_or(0);
                    if mtime_age >= 48 * 3600 {
                        let _ = std::fs::remove_file(&path);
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

fn is_dated_ref_delta_log(fname: &str) -> bool {
    let Some(stem) = fname
        .strip_prefix("ref_deltas_")
        .and_then(|s| s.strip_suffix(".log"))
    else {
        return false;
    };
    let Some((node, date)) = stem.rsplit_once('_') else {
        return false;
    };
    !node.is_empty() && date.len() == 8 && date.bytes().all(|b| b.is_ascii_digit())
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

    #[test]
    fn test_dated_ref_delta_log_strict_and_claim_orphan() {
        assert!(is_dated_ref_delta_log("ref_deltas_node-1_20261218.log"));
        // Legacy non-dated log whose node name happens to have '_' 8 chars from end MUST NOT match
        assert!(!is_dated_ref_delta_log("ref_deltas_node_worker01.log"));
        assert!(!is_dated_ref_delta_log("ref_deltas_node-1.log"));

        let dir = std::env::temp_dir().join(format!("arcio_ledger_claim_{}", Uuid::new_v4()));
        let paths = PoolPaths::new(&dir);
        paths.ensure_base_dirs().unwrap();
        let ledger = BlobLedger::new(paths);
        ledger
            .record_inflight("vol-c", "l_abc", "arcio/volumes/vol-c/large/l_abc")
            .unwrap();
        assert!(ledger.inflight_exists("vol-c", "l_abc"));
        assert!(ledger.claim_orphan_inflight_for_reap("vol-c", "l_abc").unwrap());
        // Once claimed for reap, uploader sees inflight_exists == false and aborts commit
        assert!(!ledger.inflight_exists("vol-c", "l_abc"));
        let committed_after_claim = ledger
            .commit_meta_if_inflight(
                "vol-c",
                &BlobMeta {
                    blob_id: "l_abc".into(),
                    s3_key: "arcio/volumes/vol-c/large/l_abc".into(),
                    kind: BlobKind::Large,
                    total_bytes: 1024,
                    created_at_secs: now_secs(),
                    member_paths: vec![],
                },
            )
            .unwrap();
        assert!(!committed_after_claim);
        ledger.remove_inflight("vol-c", "l_abc").unwrap();

        // Committing marker protects an in-progress commit from concurrent find_orphan_inflight & claim
        ledger
            .record_inflight("vol-c", "l_ok", "arcio/volumes/vol-c/large/l_ok")
            .unwrap();
        let inf = ledger.inflight_marker_path("vol-c", "l_ok").unwrap();
        let comm = ledger
            .paths
            .volume_inflight_dir("vol-c")
            .unwrap()
            .join("l_ok.committing");
        std::fs::rename(&inf, &comm).unwrap();
        assert!(ledger.find_orphan_inflight("vol-c", 0).unwrap().is_empty());
        assert!(!ledger.claim_orphan_inflight_for_reap("vol-c", "l_ok").unwrap());
        std::fs::rename(&comm, &inf).unwrap();
        assert!(ledger
            .commit_meta_if_inflight(
                "vol-c",
                &BlobMeta {
                    blob_id: "l_ok".into(),
                    s3_key: "arcio/volumes/vol-c/large/l_ok".into(),
                    kind: BlobKind::Large,
                    total_bytes: 2048,
                    created_at_secs: now_secs(),
                    member_paths: vec![],
                },
            )
            .unwrap());
        assert!(ledger.meta_file_path("vol-c", "l_ok").unwrap().exists());
        assert!(!comm.exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_commit_meta_if_inflight_fails_closed_when_marker_missing() {
        let dir = std::env::temp_dir().join(format!("arcio_ledger_race_{}", Uuid::new_v4()));
        let paths = PoolPaths::new(&dir);
        paths.ensure_base_dirs().unwrap();
        let ledger = BlobLedger::new(paths);

        // No inflight marker exists -> commit MUST return Ok(false) and MUST NOT leave `.meta` behind
        let ok = ledger
            .commit_meta_if_inflight(
                "vol-r",
                &BlobMeta {
                    blob_id: "l_gone".into(),
                    s3_key: "arcio/volumes/vol-r/large/l_gone".into(),
                    kind: BlobKind::Large,
                    total_bytes: 4096,
                    created_at_secs: now_secs(),
                    member_paths: vec![],
                },
            )
            .unwrap();
        assert!(!ok);
        assert!(!ledger.meta_file_path("vol-r", "l_gone").unwrap().exists());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
