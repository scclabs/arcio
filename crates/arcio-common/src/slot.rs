#[cfg(target_os = "linux")]
use anyhow::anyhow;
use anyhow::{bail, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
#[cfg(target_os = "linux")]
use std::io::Read;
use std::io::{Seek, SeekFrom, Write};
use std::path::Path;
use xxhash_rust::xxh3::xxh3_64;

pub const SLOT_MAGIC: u32 = 0x41524353; // "ARCS"
pub const SLOT_VERSION: u32 = 1;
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
        Self {
            path: path.as_ref().to_path_buf(),
            seq_no: 0,
        }
    }

    pub fn write_frame(&mut self, deltas: &[PvcStatDelta]) -> Result<u64> {
        self.seq_no = self.seq_no.wrapping_add(1);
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
        let ftr_sz = std::mem::size_of::<NodeSlotFrameFooter>();
        let raw_len = hdr_sz + deltas.len() * entry_sz + ftr_sz;
        let aligned_len = ((raw_len + ALIGN - 1) / ALIGN) * ALIGN;

        // Allocate 4KB-aligned buffer for O_DIRECT
        let mut aligned = AlignedBuf::new(aligned_len);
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
        let payload_end = hdr_sz + deltas.len() * entry_sz;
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
    let payload_end = hdr_sz + count * entry_sz;
    if data.len() < payload_end + ftr_sz {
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
        let csum = xxh3_64(&payload);
        let tmp = path.with_extension("bin.tmp");
        let mut f = File::create(&tmp)?;
        f.write_all(&SLOT_MAGIC.to_le_bytes())?;
        f.write_all(&csum.to_le_bytes())?;
        f.write_all(&(payload.len() as u32).to_le_bytes())?;
        f.write_all(&payload)?;
        f.sync_all()?;
        std::fs::rename(&tmp, path)?;
        Ok(())
    }

    pub fn read(path: &Path) -> Result<Self> {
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
        if data.len() < 16 + len {
            bail!("truncated cluster summary");
        }
        let payload = &data[16..16 + len];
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
    fn new(len: usize) -> Self {
        let layout = std::alloc::Layout::from_size_align(len.max(ALIGN), ALIGN).unwrap();
        let ptr = unsafe { std::alloc::alloc_zeroed(layout) };
        if ptr.is_null() {
            std::alloc::handle_alloc_error(layout);
        }
        Self { ptr, layout }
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
    use std::os::unix::fs::OpenOptionsExt;
    let res = OpenOptions::new()
        .create(true)
        .write(true)
        .custom_flags(libc::O_DIRECT)
        .open(path);
    match res {
        Ok(mut f) => {
            f.seek(SeekFrom::Start(0))?;
            f.write_all(buf.as_slice())?;
            Ok(())
        }
        Err(_) => {
            let mut f = OpenOptions::new().create(true).write(true).open(path)?;
            f.seek(SeekFrom::Start(0))?;
            f.write_all(buf.as_slice())?;
            f.sync_data()?;
            Ok(())
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn write_aligned_direct_or_fallback(path: &Path, buf: &AlignedBuf) -> Result<()> {
    let mut f = OpenOptions::new().create(true).write(true).open(path)?;
    f.seek(SeekFrom::Start(0))?;
    f.write_all(buf.as_slice())?;
    Ok(())
}

#[cfg(target_os = "linux")]
fn read_direct_or_fallback(path: &Path) -> Result<Vec<u8>> {
    use std::os::unix::fs::OpenOptionsExt;
    let meta = std::fs::metadata(path)?;
    let size = meta.len() as usize;
    if size == 0 {
        return Err(anyhow!("empty slot file"));
    }
    let aligned_sz = ((size + ALIGN - 1) / ALIGN) * ALIGN;
    if let Ok(mut f) = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECT)
        .open(path)
    {
        let mut abuf = AlignedBuf::new(aligned_sz);
        if let Ok(n) = f.read(abuf.as_mut_slice()) {
            return Ok(abuf.as_slice()[..n].to_vec());
        }
    }
    Ok(std::fs::read(path)?)
}

#[cfg(not(target_os = "linux"))]
fn read_direct_or_fallback(path: &Path) -> Result<Vec<u8>> {
    Ok(std::fs::read(path)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_slot_roundtrip() {
        let dir = std::env::temp_dir().join(format!("arcio_slot_test_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let slot_path = dir.join("node_a.slot");
        let mut w = NodeSlotWriter::new(&slot_path);
        let d = PvcStatDelta {
            vol_uuid: [7u8; 16],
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
        let _ = std::fs::remove_dir_all(&dir);
    }
}
