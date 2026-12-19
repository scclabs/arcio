use crate::paths::apply_control_perms;
#[cfg(target_os = "linux")]
use anyhow::anyhow;
use anyhow::{bail, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
#[cfg(target_os = "linux")]
use std::io::Read;
use std::io::{Seek, SeekFrom, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use uuid::Uuid;
use xxhash_rust::xxh3::xxh3_64;

pub const SLOT_MAGIC: u32 = 0x41524353; // "ARCS"
pub const SLOT_VERSION: u32 = 2;
const MAX_SLOT_VOLUMES: usize = 1_000_000;
const MAX_SLOT_FILE_BYTES: usize = 256 * 1024 * 1024;
const ALIGN: usize = 4096;

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct NodeSlotFrameHeader {
    pub magic: u32,
    pub version: u32,
    pub seq_no: u64,
    pub timestamp_ms: u64,
    pub volume_count: u32,
    pub _pad: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct PvcStatDelta {
    pub vol_uuid: [u8; 16],
    /// Reconcile epoch this delta applies to (controller ignores deltas from stale epochs)
    pub baseline_epoch: u64,
    pub logical_delta: i64,
    pub flash_delta: i64,
    pub s3_delta: i64,
    pub trash_delta: i64,
    pub inode_delta: i64,
    pub meta_ops: u64,
    pub read_flash_bytes: u64,
    pub read_ram_bytes: u64,
    pub read_nvme_bytes: u64,
    pub read_s3_bytes: u64,
    pub write_bytes: u64,
    pub throttled_meta_us: u64,
    pub throttled_data_us: u64,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct NodeSlotFrameFooter {
    pub seq_no_mirror: u64,
    pub xxh3_checksum: u64,
}

pub struct NodeSlotWriter {
    path: std::path::PathBuf,
    seq_no: u64,
}

impl NodeSlotWriter {
    pub fn new(path: impl AsRef<Path>) -> Self {
        let p = path.as_ref().to_path_buf();
        let initial_seq = read_node_slot_frame(&p)
            .map(|(h, _)| h.seq_no)
            .unwrap_or(0);
        Self {
            path: p,
            seq_no: initial_seq,
        }
    }

    pub fn current_seq(&self) -> u64 {
        self.seq_no
    }

    pub fn write_frame(&mut self, deltas: &[PvcStatDelta]) -> Result<u64> {
        if deltas.len() > MAX_SLOT_VOLUMES {
            bail!("slot volume count exceeds maximum");
        }
        self.seq_no = self.seq_no.wrapping_add(1).max(1);
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;

        let hdr = NodeSlotFrameHeader {
            magic: SLOT_MAGIC,
            version: SLOT_VERSION,
            seq_no: self.seq_no,
            timestamp_ms: now_ms,
            volume_count: deltas.len() as u32,
            _pad: 0,
        };

        let hdr_sz = std::mem::size_of::<NodeSlotFrameHeader>();
        let entry_sz = std::mem::size_of::<PvcStatDelta>();
        let entries_bytes = std::mem::size_of_val(deltas);
        let ftr_sz = std::mem::size_of::<NodeSlotFrameFooter>();
        let raw_len = hdr_sz
            .checked_add(entries_bytes)
            .and_then(|v| v.checked_add(ftr_sz))
            .ok_or_else(|| anyhow::anyhow!("slot frame size overflow"))?;
        let aligned_len = raw_len
            .checked_add(ALIGN - 1)
            .map(|v| (v / ALIGN) * ALIGN)
            .ok_or_else(|| anyhow::anyhow!("slot frame aligned size overflow"))?;

        // Allocate 4KB-aligned buffer for O_DIRECT
        let mut aligned = AlignedBuf::try_new(aligned_len)?;
        let buf = aligned.as_mut_slice();
        buf.fill(0);

        unsafe {
            std::ptr::copy_nonoverlapping(
                (&hdr as *const NodeSlotFrameHeader) as *const u8,
                buf.as_mut_ptr(),
                hdr_sz,
            );
            for (i, d) in deltas.iter().enumerate() {
                std::ptr::copy_nonoverlapping(
                    (d as *const PvcStatDelta) as *const u8,
                    buf.as_mut_ptr().add(hdr_sz + i * entry_sz),
                    entry_sz,
                );
            }
        }
        let payload_end = hdr_sz + entries_bytes;
        let csum = xxh3_64(&buf[..payload_end]);
        let ftr = NodeSlotFrameFooter {
            seq_no_mirror: self.seq_no,
            xxh3_checksum: csum,
        };
        unsafe {
            std::ptr::copy_nonoverlapping(
                (&ftr as *const NodeSlotFrameFooter) as *const u8,
                buf.as_mut_ptr().add(payload_end),
                ftr_sz,
            );
        }

        write_aligned_direct_or_fallback(&self.path, &aligned)?;
        Ok(self.seq_no)
    }
}

pub fn read_node_slot_frame(path: &Path) -> Result<(NodeSlotFrameHeader, Vec<PvcStatDelta>)> {
    let data = read_direct_or_fallback(path)?;
    let hdr_sz = std::mem::size_of::<NodeSlotFrameHeader>();
    let entry_sz = std::mem::size_of::<PvcStatDelta>();
    let ftr_sz = std::mem::size_of::<NodeSlotFrameFooter>();
    if data.len() < hdr_sz + ftr_sz {
        bail!("slot file too small");
    }
    let hdr: NodeSlotFrameHeader = unsafe { std::ptr::read_unaligned(data.as_ptr() as *const _) };
    if hdr.magic != SLOT_MAGIC || hdr.version != SLOT_VERSION {
        bail!("invalid slot magic/version");
    }
    let count = hdr.volume_count as usize;
    if count > MAX_SLOT_VOLUMES {
        bail!("slot volume count exceeds maximum");
    }
    let entries_bytes = count
        .checked_mul(entry_sz)
        .ok_or_else(|| anyhow::anyhow!("slot entries size overflow"))?;
    let payload_end = hdr_sz
        .checked_add(entries_bytes)
        .ok_or_else(|| anyhow::anyhow!("slot payload_end overflow"))?;
    let total_needed = payload_end
        .checked_add(ftr_sz)
        .ok_or_else(|| anyhow::anyhow!("slot total size overflow"))?;
    if data.len() < total_needed {
        bail!("truncated slot payload");
    }
    let ftr: NodeSlotFrameFooter =
        unsafe { std::ptr::read_unaligned(data.as_ptr().add(payload_end) as *const _) };
    if hdr.seq_no != ftr.seq_no_mirror {
        bail!("torn slot frame seq_no mismatch");
    }
    let csum = xxh3_64(&data[..payload_end]);
    if csum != ftr.xxh3_checksum {
        bail!("corrupted slot frame xxh3 checksum mismatch");
    }
    let mut entries = Vec::with_capacity(count);
    for i in 0..count {
        let e: PvcStatDelta = unsafe {
            std::ptr::read_unaligned(data.as_ptr().add(hdr_sz + i * entry_sz) as *const _)
        };
        entries.push(e);
    }
    Ok((hdr, entries))
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PvcSummaryEntry {
    pub vol_uuid: [u8; 16],
    pub vol_id: String,
    #[serde(default)]
    pub baseline_epoch: u64,
    pub logical_used: i64,
    pub flash_used: i64,
    pub s3_used: i64,
    pub trash_used: i64,
    pub inodes_used: i64,
    pub meta_ops: u64,
    pub read_flash_bytes: u64,
    pub read_ram_bytes: u64,
    pub read_nvme_bytes: u64,
    pub read_s3_bytes: u64,
    pub write_bytes: u64,
    pub throttled_meta_us: u64,
    pub throttled_data_us: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ClusterSummary {
    pub generated_at_ms: u64,
    pub active_nodes: Vec<String>,
    /// Exact slot `seq_no` aggregated for each node so nodes never subtract un-aggregated local deltas
    #[serde(default)]
    pub node_seqs: HashMap<String, u64>,
    /// Keyed by hex(vol_uuid)
    pub volumes: HashMap<String, PvcSummaryEntry>,
}

impl ClusterSummary {
    pub fn write_atomic(&self, path: &Path) -> Result<()> {
        let payload = serde_json::to_vec(self)?;
        let payload_len = u32::try_from(payload.len())
            .map_err(|_| anyhow::anyhow!("cluster summary exceeds 4GiB"))?;
        let csum = xxh3_64(&payload);
        let parent = path
            .parent()
            .ok_or_else(|| anyhow::anyhow!("missing parent dir for cluster summary"))?;
        let fname = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("cluster_summary.bin");
        let tmp = parent.join(format!("{}.tmp.{}", fname, Uuid::new_v4().simple()));
        let write_res: Result<()> = (|| {
            let mut f = OpenOptions::new()
                .create_new(true)
                .write(true)
                .mode(0o660)
                .open(&tmp)?;
            apply_control_perms(&tmp, false);
            f.write_all(&SLOT_MAGIC.to_le_bytes())?;
            f.write_all(&csum.to_le_bytes())?;
            f.write_all(&payload_len.to_le_bytes())?;
            f.write_all(&payload)?;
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

    pub fn read(path: &Path) -> Result<Self> {
        let meta = std::fs::metadata(path)?;
        if meta.len() > MAX_SLOT_FILE_BYTES as u64 {
            bail!("cluster summary exceeds maximum supported size");
        }
        let data = std::fs::read(path)?;
        if data.len() < 16 {
            bail!("cluster summary too small");
        }
        let magic = u32::from_le_bytes(data[0..4].try_into()?);
        if magic != SLOT_MAGIC {
            bail!("invalid cluster summary magic");
        }
        let expected_csum = u64::from_le_bytes(data[4..12].try_into()?);
        let len = u32::from_le_bytes(data[12..16].try_into()?) as usize;
        let end = 16usize
            .checked_add(len)
            .ok_or_else(|| anyhow::anyhow!("cluster summary length overflow"))?;
        if data.len() < end {
            bail!("truncated cluster summary");
        }
        let payload = &data[16..end];
        if xxh3_64(payload) != expected_csum {
            bail!("cluster summary checksum mismatch");
        }
        Ok(serde_json::from_slice(payload)?)
    }
}

struct AlignedBuf {
    ptr: *mut u8,
    layout: std::alloc::Layout,
}

impl AlignedBuf {
    fn try_new(len: usize) -> Result<Self> {
        let alloc_len = len.max(ALIGN);
        if alloc_len > MAX_SLOT_FILE_BYTES {
            bail!("slot buffer size {} exceeds maximum", alloc_len);
        }
        let layout = std::alloc::Layout::from_size_align(alloc_len, ALIGN)
            .map_err(|e| anyhow::anyhow!("invalid aligned layout: {}", e))?;
        let ptr = unsafe { std::alloc::alloc_zeroed(layout) };
        if ptr.is_null() {
            std::alloc::handle_alloc_error(layout);
        }
        Ok(Self { ptr, layout })
    }

    fn as_slice(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.ptr, self.layout.size()) }
    }

    fn as_mut_slice(&mut self) -> &mut [u8] {
        unsafe { std::slice::from_raw_parts_mut(self.ptr, self.layout.size()) }
    }
}

impl Drop for AlignedBuf {
    fn drop(&mut self) {
        unsafe {
            std::alloc::dealloc(self.ptr, self.layout);
        }
    }
}

#[cfg(target_os = "linux")]
fn write_aligned_direct_or_fallback(path: &Path, buf: &AlignedBuf) -> Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| anyhow!("missing parent dir for slot file"))?;
    let fname = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("node.slot");
    let tmp = parent.join(format!("{}.tmp.{}", fname, Uuid::new_v4().simple()));
    let write_res: Result<()> = (|| {
        let direct_ok = OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o660)
            .custom_flags(libc::O_DIRECT)
            .open(&tmp)
            .and_then(|mut f| {
                apply_control_perms(&tmp, false);
                f.seek(SeekFrom::Start(0))?;
                f.write_all(buf.as_slice())?;
                f.sync_data()
            });
        if direct_ok.is_err() {
            let _ = std::fs::remove_file(&tmp);
            let mut f = OpenOptions::new()
                .create_new(true)
                .write(true)
                .mode(0o660)
                .open(&tmp)?;
            apply_control_perms(&tmp, false);
            f.seek(SeekFrom::Start(0))?;
            f.write_all(buf.as_slice())?;
            f.sync_data()?;
        }
        std::fs::rename(&tmp, path)?;
        Ok(())
    })();
    if let Err(e) = write_res {
        let _ = std::fs::remove_file(&tmp);
        return Err(e);
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn write_aligned_direct_or_fallback(path: &Path, buf: &AlignedBuf) -> Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| anyhow::anyhow!("missing parent dir for slot file"))?;
    let fname = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("node.slot");
    let tmp = parent.join(format!("{}.tmp.{}", fname, Uuid::new_v4().simple()));
    let write_res: Result<()> = (|| {
        let mut f = OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o660)
            .open(&tmp)?;
        apply_control_perms(&tmp, false);
        f.seek(SeekFrom::Start(0))?;
        f.write_all(buf.as_slice())?;
        f.sync_data()?;
        drop(f);
        std::fs::rename(&tmp, path)?;
        Ok(())
    })();
    if let Err(e) = write_res {
        let _ = std::fs::remove_file(&tmp);
        return Err(e);
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn read_direct_or_fallback(path: &Path) -> Result<Vec<u8>> {
    let meta = std::fs::metadata(path)?;
    let size = usize::try_from(meta.len()).map_err(|_| anyhow!("slot file size overflow"))?;
    if size == 0 {
        return Err(anyhow!("empty slot file"));
    }
    if size > MAX_SLOT_FILE_BYTES {
        bail!("slot file exceeds maximum supported size");
    }
    // Allocate one extra page so we can detect EOF vs concurrent file growth!
    let aligned_sz = size
        .checked_add(ALIGN * 2 - 1)
        .map(|v| (v / ALIGN) * ALIGN)
        .ok_or_else(|| anyhow!("slot read aligned size overflow"))?;
    if let (Ok(mut f), Ok(mut abuf)) = (
        OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECT)
            .open(path),
        AlignedBuf::try_new(aligned_sz),
    ) {
        let mut total = 0usize;
        let mut hit_eof = false;
        let slice = abuf.as_mut_slice();
        while total < slice.len() {
            match f.read(&mut slice[total..]) {
                Ok(0) => {
                    hit_eof = true;
                    break;
                }
                Ok(n) => total += n,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(_) => {
                    total = 0;
                    break;
                }
            }
        }
        if total > 0 && hit_eof {
            return Ok(abuf.as_slice()[..total].to_vec());
        }
    }
    Ok(std::fs::read(path)?)
}

#[cfg(not(target_os = "linux"))]
fn read_direct_or_fallback(path: &Path) -> Result<Vec<u8>> {
    let meta = std::fs::metadata(path)?;
    if meta.len() == 0 {
        bail!("empty slot file");
    }
    if meta.len() > MAX_SLOT_FILE_BYTES as u64 {
        bail!("slot file exceeds maximum supported size");
    }
    Ok(std::fs::read(path)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_slot_roundtrip_and_restart_seq_continuity() {
        let dir = std::env::temp_dir().join(format!("arcio_slot_test_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let slot_path = dir.join("node_a.slot");
        let mut w = NodeSlotWriter::new(&slot_path);
        let d = PvcStatDelta {
            vol_uuid: [7u8; 16],
            baseline_epoch: 3,
            logical_delta: 4096,
            flash_delta: 4096,
            inode_delta: 2,
            ..Default::default()
        };
        w.write_frame(&[d]).unwrap();
        let (hdr, entries) = read_node_slot_frame(&slot_path).unwrap();
        assert_eq!(hdr.seq_no, 1);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].logical_delta, 4096);
        assert_eq!(entries[0].baseline_epoch, 3);

        // Simulate daemon restart: seq_no continues monotonically instead of resetting to 1
        let mut w2 = NodeSlotWriter::new(&slot_path);
        let seq2 = w2.write_frame(&[d]).unwrap();
        assert_eq!(seq2, 2);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
