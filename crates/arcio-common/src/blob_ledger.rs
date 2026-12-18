use crate::paths::PoolPaths;
use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::OpenOptions;
use std::io::{BufRead, BufReader, Write};
use std::path::Path;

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

pub struct BlobLedger {
    paths: PoolPaths,
}

impl BlobLedger {
    pub fn new(paths: PoolPaths) -> Self {
        Self { paths }
    }

    pub fn ensure_volume_ledger(&self, vol_id: &str) -> Result<()> {
        std::fs::create_dir_all(self.paths.volume_blob_meta_dir(vol_id))?;
        Ok(())
    }

    pub fn record_inflight(&self, vol_id: &str, blob_id: &str, s3_key: &str) -> Result<()> {
        self.ensure_volume_ledger(vol_id)?;
        let path = self.paths.volume_inflight_log(vol_id);
        let mut f = OpenOptions::new().create(true).append(true).open(path)?;
        writeln!(f, "{}\t{}", blob_id, s3_key)?;
        Ok(())
    }

    pub fn write_meta(&self, vol_id: &str, meta: &BlobMeta) -> Result<()> {
        self.ensure_volume_ledger(vol_id)?;
        let safe_id = meta.blob_id.replace('/', "__");
        let path = self
            .paths
            .volume_blob_meta_dir(vol_id)
            .join(format!("{}.meta", safe_id));
        let tmp = path.with_extension("meta.tmp");
        std::fs::write(&tmp, serde_json::to_vec(meta)?)?;
        std::fs::rename(&tmp, &path)?;
        Ok(())
    }

    pub fn clear_inflight(&self, vol_id: &str) -> Result<()> {
        let path = self.paths.volume_inflight_log(vol_id);
        if path.exists() {
            let _ = std::fs::write(&path, b"");
        }
        Ok(())
    }

    /// Lock-free O_APPEND single-line record: positive for clone, negative for delete/hydration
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
        self.ensure_volume_ledger(vol_id)?;
        let path = self.paths.volume_ref_deltas_log(vol_id, node_name);
        let mut f = OpenOptions::new().create(true).append(true).open(path)?;
        writeln!(f, "{}\t{}", blob_id, delta_bytes)?;
        Ok(())
    }

    /// Read all inflight entries that do not have a committed .meta file
    pub fn find_orphan_inflight(&self, vol_id: &str) -> Result<Vec<(String, String)>> {
        let inflight_path = self.paths.volume_inflight_log(vol_id);
        if !inflight_path.exists() {
            return Ok(Vec::new());
        }
        let meta_dir = self.paths.volume_blob_meta_dir(vol_id);
        let f = std::fs::File::open(&inflight_path)?;
        let mut orphans = Vec::new();
        for line in BufReader::new(f).lines().flatten() {
            if let Some((blob_id, s3_key)) = line.split_once('\t') {
                let safe_id = blob_id.replace('/', "__");
                let meta_path = meta_dir.join(format!("{}.meta", safe_id));
                if !meta_path.exists() {
                    orphans.push((blob_id.to_string(), s3_key.to_string()));
                }
            }
        }
        Ok(orphans)
    }

    /// Fold all node ref_deltas logs and compute live_ref_bytes for every committed blob
    pub fn fold_volume_blobs(&self, vol_id: &str) -> Result<Vec<(BlobMeta, i64)>> {
        let dir = self.paths.volume_blobs_dir(vol_id);
        let meta_dir = self.paths.volume_blob_meta_dir(vol_id);
        if !meta_dir.exists() {
            return Ok(Vec::new());
        }

        let mut deltas: HashMap<String, i64> = HashMap::new();
        if let Ok(rd) = std::fs::read_dir(&dir) {
            for ent in rd.flatten() {
                let fname = ent.file_name();
                let s = fname.to_string_lossy();
                if s.starts_with("ref_deltas_") && s.ends_with(".log") {
                    if let Ok(f) = std::fs::File::open(ent.path()) {
                        for line in BufReader::new(f).lines().flatten() {
                            if let Some((bid, dstr)) = line.split_once('\t') {
                                if let Ok(d) = dstr.parse::<i64>() {
                                    *deltas.entry(bid.to_string()).or_insert(0) += d;
                                }
                            }
                        }
                    }
                }
            }
        }

        let mut results = Vec::new();
        for ent in std::fs::read_dir(&meta_dir)?.flatten() {
            let p = ent.path();
            if p.extension().and_then(|e| e.to_str()) != Some("meta") {
                continue;
            }
            if let Ok(raw) = std::fs::read(&p) {
                if let Ok(meta) = serde_json::from_slice::<BlobMeta>(&raw) {
                    let delta = deltas.get(&meta.blob_id).copied().unwrap_or(0);
                    let live = meta.total_bytes + delta;
                    results.push((meta, live));
                }
            }
        }
        Ok(results)
    }

    pub fn remove_meta(&self, vol_id: &str, blob_id: &str) -> Result<()> {
        let safe_id = blob_id.replace('/', "__");
        let path = self
            .paths
            .volume_blob_meta_dir(vol_id)
            .join(format!("{}.meta", safe_id));
        if Path::new(&path).exists() {
            let _ = std::fs::remove_file(path);
        }
        Ok(())
    }
}
