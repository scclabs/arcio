use anyhow::{bail, Result};
use std::path::{Component, Path, PathBuf};

/// Strict zero-trust validation for volume identifiers used as filesystem/S3 path components.
pub fn validate_vol_id(vol_id: &str) -> Result<()> {
    if vol_id.is_empty() || vol_id.len() > 128 {
        bail!("invalid vol_id length: {}", vol_id.len());
    }
    if vol_id == "." || vol_id == ".." || vol_id.contains("..") {
        bail!("invalid vol_id traversal component: '{}'", vol_id);
    }
    if !vol_id
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || b == b'.')
    {
        bail!("invalid characters in vol_id: '{}'", vol_id);
    }
    if vol_id.starts_with('.') {
        bail!("vol_id must not start with '.': '{}'", vol_id);
    }
    Ok(())
}

/// Validate a relative subpath within a volume (rejects `..`, root/prefix, NUL, and control chars).
pub fn validate_relative_subpath(subpath: &str) -> Result<PathBuf> {
    let trimmed = subpath.trim().trim_start_matches('/');
    if trimmed.is_empty() {
        return Ok(PathBuf::new());
    }
    if trimmed.len() > 4096 || trimmed.bytes().any(|b| b == 0 || b < 0x20 || b == b'\\') {
        bail!("invalid characters or length in subpath");
    }
    let mut clean = PathBuf::new();
    for comp in Path::new(trimmed).components() {
        match comp {
            Component::Normal(seg) => {
                if seg.is_empty() || seg == "." || seg == ".." {
                    bail!("invalid path component in subpath");
                }
                clean.push(seg);
            }
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                bail!("subpath must not traverse parent or root directories");
            }
        }
    }
    Ok(clean)
}

/// Explicitly set POSIX mode bits on a directory or file (guards against permissive umask).
pub fn set_path_mode(path: &Path, mode: u32) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))
}

/// Optional shared group GID (from `ARCIO_CONTROL_GID`) so UID 0 `arcio-node` and non-root
/// `arcio-controller` (`fsGroup`) share read/write access to `.arc_ctrl` and `.vol_trash` with `o=---`.
pub fn control_gid() -> Option<u32> {
    static CACHED: std::sync::OnceLock<Option<u32>> = std::sync::OnceLock::new();
    *CACHED.get_or_init(|| {
        std::env::var("ARCIO_CONTROL_GID")
            .ok()
            .and_then(|v| v.trim().parse::<u32>().ok())
            .filter(|&g| g > 0)
    })
}

/// Apply shared control-plane group ownership (if `ARCIO_CONTROL_GID` is set) and mode bits (`0o770`/`0o2770` or `0o660`).
pub fn apply_control_perms(path: &Path, is_dir: bool) {
    if let Some(gid) = control_gid() {
        use std::os::unix::ffi::OsStrExt;
        if let Ok(cpath) = std::ffi::CString::new(path.as_os_str().as_bytes()) {
            unsafe {
                let _ = libc::lchown(cpath.as_ptr(), u32::MAX, gid);
            }
        }
    }
    let mode = if is_dir {
        if control_gid().is_some() {
            0o2770
        } else {
            0o770
        }
    } else {
        0o660
    };
    let _ = set_path_mode(path, mode);
}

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
        self.stats_dir()
            .join(format!("node_{}.slot", sanitize_name(node_name)))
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

    pub fn volume_blobs_dir(&self, vol_id: &str) -> Result<PathBuf> {
        validate_vol_id(vol_id)?;
        Ok(self.blobs_dir().join(vol_id))
    }

    pub fn volume_inflight_dir(&self, vol_id: &str) -> Result<PathBuf> {
        Ok(self.volume_blobs_dir(vol_id)?.join("inflight"))
    }

    pub fn volume_inflight_log(&self, vol_id: &str) -> Result<PathBuf> {
        Ok(self.volume_blobs_dir(vol_id)?.join("inflight.log"))
    }

    pub fn volume_blob_meta_dir(&self, vol_id: &str) -> Result<PathBuf> {
        Ok(self.volume_blobs_dir(vol_id)?.join("meta"))
    }

    pub fn volume_ref_deltas_log(&self, vol_id: &str, node_name: &str) -> Result<PathBuf> {
        Ok(self
            .volume_blobs_dir(vol_id)?
            .join(format!("ref_deltas_{}.log", sanitize_name(node_name))))
    }

    pub fn volume_ref_deltas_dated_log(
        &self,
        vol_id: &str,
        node_name: &str,
        day_tag: &str,
    ) -> Result<PathBuf> {
        Ok(self.volume_blobs_dir(vol_id)?.join(format!(
            "ref_deltas_{}_{}.log",
            sanitize_name(node_name),
            sanitize_name(day_tag)
        )))
    }

    pub fn volumes_dir(&self) -> PathBuf {
        self.root.join("volumes")
    }

    pub fn volume_root(&self, vol_id: &str) -> Result<PathBuf> {
        validate_vol_id(vol_id)?;
        Ok(self.volumes_dir().join(vol_id))
    }

    pub fn volume_meta_path(&self, vol_id: &str) -> Result<PathBuf> {
        Ok(self.volume_root(vol_id)?.join(".meta.json"))
    }

    pub fn volume_data_dir(&self, vol_id: &str) -> Result<PathBuf> {
        Ok(self.volume_root(vol_id)?.join("data"))
    }

    pub fn volume_trash_dir(&self, vol_id: &str) -> Result<PathBuf> {
        Ok(self.volume_root(vol_id)?.join(".trash"))
    }

    pub fn vol_trash_dir(&self) -> PathBuf {
        self.root.join(".vol_trash")
    }

    pub fn ensure_base_dirs(&self) -> std::io::Result<()> {
        let ctrl = self.ctrl_dir();
        let stats = self.stats_dir();
        let blobs = self.blobs_dir();
        let vols = self.volumes_dir();
        let vtrash = self.vol_trash_dir();

        std::fs::create_dir_all(&stats)?;
        std::fs::create_dir_all(&blobs)?;
        std::fs::create_dir_all(&vols)?;
        std::fs::create_dir_all(&vtrash)?;

        // Enforce least-privilege directory modes (owner+group only, zero world access)
        apply_control_perms(&ctrl, true);
        apply_control_perms(&stats, true);
        apply_control_perms(&blobs, true);
        apply_control_perms(&vtrash, true);
        // Ensure non-root arcio-controller (fsGroup = ARCIO_CONTROL_GID) can create/rename volumes
        // even if privileged UID 0 arcio-node initialized `/mnt/flash` first.
        if let Some(gid) = control_gid() {
            use std::os::unix::ffi::OsStrExt;
            if let Ok(cpath) = std::ffi::CString::new(vols.as_os_str().as_bytes()) {
                unsafe {
                    let _ = libc::lchown(cpath.as_ptr(), u32::MAX, gid);
                }
            }
            let _ = set_path_mode(&vols, 0o2775);
        } else {
            let _ = set_path_mode(&vols, 0o775);
        }
        Ok(())
    }
}

pub fn sanitize_name(input: &str) -> String {
    let mut s: String = input
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.' {
                c
            } else {
                '_'
            }
        })
        .collect();
    while s.contains("..") {
        s = s.replace("..", "_");
    }
    let trimmed = s.trim_matches('.');
    if trimmed.is_empty() {
        "_".to_string()
    } else if trimmed.len() > 128 {
        trimmed[..128].to_string()
    } else {
        trimmed.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_validate_vol_id_rejects_traversal() {
        assert!(validate_vol_id("default-data-pvc-123").is_ok());
        assert!(validate_vol_id("").is_err());
        assert!(validate_vol_id(".").is_err());
        assert!(validate_vol_id("..").is_err());
        assert!(validate_vol_id("../.arc_ctrl").is_err());
        assert!(validate_vol_id("a/b").is_err());
        assert!(validate_vol_id(".hidden").is_err());
        assert!(validate_vol_id("a..b").is_err());
        assert!(validate_vol_id(&"a".repeat(129)).is_err());
    }

    #[test]
    fn test_validate_relative_subpath_rejects_escape() {
        assert_eq!(
            validate_relative_subpath("/models/llama/weights").unwrap(),
            PathBuf::from("models/llama/weights")
        );
        assert_eq!(validate_relative_subpath("").unwrap(), PathBuf::new());
        assert!(validate_relative_subpath("../../victim/data").is_err());
        assert!(validate_relative_subpath("a/../b").is_err());
        assert!(validate_relative_subpath("a\0b").is_err());
        assert!(validate_relative_subpath("a\\b").is_err());
    }

    #[test]
    fn test_sanitize_name_blocks_dots() {
        assert_eq!(sanitize_name(".."), "_");
        assert_eq!(sanitize_name("."), "_");
        assert_eq!(sanitize_name(""), "_");
        assert_eq!(sanitize_name("node-01.cluster"), "node-01.cluster");
    }
}
