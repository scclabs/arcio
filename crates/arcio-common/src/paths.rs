use std::path::{Path, PathBuf};

#[derive(Debug, Clone)]
pub struct PoolPaths {
    pub root: PathBuf,
}

impl PoolPaths {
    pub fn new(root: impl AsRef<Path>) -> Self {
        Self {
            root: root.as_ref().to_path_buf(),
        }
    }

    pub fn ctrl_dir(&self) -> PathBuf {
        self.root.join(".arc_ctrl")
    }

    pub fn stats_dir(&self) -> PathBuf {
        self.ctrl_dir().join("stats")
    }

    pub fn node_slot_path(&self, node_name: &str) -> PathBuf {
        self.stats_dir().join(format!("node_{}.slot", sanitize_name(node_name)))
    }

    pub fn cluster_summary_path(&self) -> PathBuf {
        self.stats_dir().join("cluster_summary.bin")
    }

    pub fn baseline_slot_path(&self) -> PathBuf {
        self.stats_dir().join("baseline.slot")
    }

    pub fn blobs_dir(&self) -> PathBuf {
        self.ctrl_dir().join("blobs")
    }

    pub fn volume_blobs_dir(&self, vol_id: &str) -> PathBuf {
        self.blobs_dir().join(vol_id)
    }

    pub fn volume_inflight_log(&self, vol_id: &str) -> PathBuf {
        self.volume_blobs_dir(vol_id).join("inflight.log")
    }

    pub fn volume_blob_meta_dir(&self, vol_id: &str) -> PathBuf {
        self.volume_blobs_dir(vol_id).join("meta")
    }

    pub fn volume_ref_deltas_log(&self, vol_id: &str, node_name: &str) -> PathBuf {
        self.volume_blobs_dir(vol_id)
            .join(format!("ref_deltas_{}.log", sanitize_name(node_name)))
    }

    pub fn volumes_dir(&self) -> PathBuf {
        self.root.join("volumes")
    }

    pub fn volume_root(&self, vol_id: &str) -> PathBuf {
        self.volumes_dir().join(vol_id)
    }

    pub fn volume_meta_path(&self, vol_id: &str) -> PathBuf {
        self.volume_root(vol_id).join(".meta.json")
    }

    pub fn volume_data_dir(&self, vol_id: &str) -> PathBuf {
        self.volume_root(vol_id).join("data")
    }

    pub fn volume_trash_dir(&self, vol_id: &str) -> PathBuf {
        self.volume_root(vol_id).join(".trash")
    }

    pub fn vol_trash_dir(&self) -> PathBuf {
        self.root.join(".vol_trash")
    }

    pub fn ensure_base_dirs(&self) -> std::io::Result<()> {
        std::fs::create_dir_all(self.stats_dir())?;
        std::fs::create_dir_all(self.blobs_dir())?;
        std::fs::create_dir_all(self.volumes_dir())?;
        std::fs::create_dir_all(self.vol_trash_dir())?;
        Ok(())
    }
}

pub fn sanitize_name(input: &str) -> String {
    input
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.' {
                c
            } else {
                '_'
            }
        })
        .collect()
}
