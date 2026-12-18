use bytes::Bytes;
use xxhash_rust::xxh3::xxh3_64;

#[derive(Debug, Clone)]
pub struct PackEntryMeta {
    pub rel_path: String,
    pub off: u64,
    pub len: u64,
    pub xxh3: u64,
}

/// Standard uncompressed POSIX ustar `.tar` builder (512B aligned).
/// Every member's payload lies contiguously at `[off, off + len)` for 1-shot HTTP Range GET,
/// and the resulting object can be unpacked cleanly with standard `tar -xf` in disaster recovery.
pub struct TarPackBuilder {
    buf: Vec<u8>,
    entries: Vec<PackEntryMeta>,
}

impl TarPackBuilder {
    pub fn with_capacity(cap: usize) -> Self {
        Self {
            buf: Vec::with_capacity(cap),
            entries: Vec::new(),
        }
    }

    pub fn current_len(&self) -> usize {
        self.buf.len()
    }

    pub fn entry_count(&self) -> usize {
        self.entries.len()
    }

    pub fn add_file(&mut self, rel_path: &str, data: &[u8], mode: u32, mtime: u64) -> PackEntryMeta {
        let clean = rel_path.trim_start_matches('/');
        // If path > 100 bytes, emit GNU LongName ('L') header first so `tar -xf` preserves full path
        if clean.len() > 100 {
            let mut long_bytes = clean.as_bytes().to_vec();
            long_bytes.push(0);
            let long_hdr = make_tar_header("././@LongLink", long_bytes.len() as u64, 0o644, mtime, b'L');
            self.buf.extend_from_slice(&long_hdr);
            self.buf.extend_from_slice(&long_bytes);
            let pad = (512 - (long_bytes.len() % 512)) % 512;
            self.buf.resize(self.buf.len() + pad, 0);
        }

        let short_name = if clean.len() > 100 {
            &clean[..100]
        } else {
            clean
        };
        let hdr = make_tar_header(short_name, data.len() as u64, mode & 0o7777, mtime, b'0');
        self.buf.extend_from_slice(&hdr);

        let off = self.buf.len() as u64;
        let len = data.len() as u64;
        let csum = xxh3_64(data);
        self.buf.extend_from_slice(data);
        let pad = (512 - (data.len() % 512)) % 512;
        self.buf.resize(self.buf.len() + pad, 0);

        let meta = PackEntryMeta {
            rel_path: clean.to_string(),
            off,
            len,
            xxh3: csum,
        };
        self.entries.push(meta.clone());
        meta
    }

    pub fn finish(mut self) -> (Bytes, Vec<PackEntryMeta>) {
        // Two 512-byte zero blocks terminate a standard POSIX tar archive
        self.buf.resize(self.buf.len() + 1024, 0);
        (Bytes::from(self.buf), self.entries)
    }
}

fn make_tar_header(name: &str, size: u64, mode: u32, mtime: u64, typeflag: u8) -> [u8; 512] {
    let mut h = [0u8; 512];
    let nb = name.as_bytes();
    let nlen = nb.len().min(100);
    h[..nlen].copy_from_slice(&nb[..nlen]);

    write_octal(&mut h[100..108], mode as u64);
    write_octal(&mut h[108..116], 0);
    write_octal(&mut h[116..124], 0);
    write_octal(&mut h[124..136], size);
    write_octal(&mut h[136..148], mtime);

    // Checksum field filled with ASCII spaces during calculation
    for b in &mut h[148..156] {
        *b = b' ';
    }
    h[156] = typeflag;
    // ustar magic + version
    h[257..263].copy_from_slice(b"ustar\0");
    h[263..265].copy_from_slice(b"00");

    let sum: u32 = h.iter().map(|&b| b as u32).sum();
    let chk = format!("{:06o}\0 ", sum);
    h[148..156].copy_from_slice(chk.as_bytes());
    h
}

fn write_octal(dst: &mut [u8], val: u64) {
    let width = dst.len() - 1;
    let s = format!("{:0width$o}", val, width = width);
    let sb = s.as_bytes();
    let copy_len = sb.len().min(width);
    dst[..copy_len].copy_from_slice(&sb[sb.len() - copy_len..]);
    dst[width] = 0;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_tar_pack_exact_offsets() {
        let mut b = TarPackBuilder::with_capacity(4096);
        let e1 = b.add_file("sub/a.txt", b"hello world", 0o644, 1700000000);
        let e2 = b.add_file("sub/b.bin", &[42u8; 700], 0o644, 1700000000);
        let (raw, entries) = b.finish();
        assert_eq!(entries.len(), 2);
        assert_eq!(&raw[e1.off as usize..(e1.off + e1.len) as usize], b"hello world");
        assert_eq!(&raw[e2.off as usize..(e2.off + e2.len) as usize], &[42u8; 700]);
        assert_eq!(e1.off % 512, 0);
        assert_eq!(e2.off % 512, 0);
    }
}
