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
        // Sanitize path against Tar Slip (`..`, NUL, leading `/`, empty path)
        let sanitized: Vec<&str> = rel_path
            .trim_start_matches('/')
            .split('/')
            .filter(|seg| !seg.is_empty() && *seg != "." && *seg != ".." && !seg.contains('\0'))
            .collect();
        let clean_owned = if sanitized.is_empty() {
            format!("unnamed_{}", self.entries.len())
        } else {
            sanitized.join("/")
        };
        let clean = clean_owned.as_str();
        // If path > 100 bytes, emit GNU LongName ('L') header first so `tar -xf` preserves full path
        if clean.len() > 100 {
            let mut long_bytes = clean.as_bytes().to_vec();
            long_bytes.push(0);
            let long_hdr = make_tar_header(
                "././@LongLink",
                long_bytes.len() as u64,
                0o644,
                mtime,
                b'L',
            );
            self.buf.extend_from_slice(&long_hdr);
            self.buf.extend_from_slice(&long_bytes);
            let pad = (512 - (long_bytes.len() % 512)) % 512;
            self.buf.resize(self.buf.len() + pad, 0);
        }

        // UTF-8 safe truncation to <= 100 bytes (never panics on multibyte filenames)
        let short_name = truncate_utf8_bytes(clean, 100);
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

fn truncate_utf8_bytes(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

fn make_tar_header(name: &str, size: u64, mode: u32, mtime: u64, typeflag: u8) -> [u8; 512] {
    let mut h = [0u8; 512];
    let nb = name.as_bytes();
    let nlen = nb.len().min(100);
    h[..nlen].copy_from_slice(&nb[..nlen]);

    write_numeric(&mut h[100..108], mode as u64);
    write_numeric(&mut h[108..116], 0);
    write_numeric(&mut h[116..124], 0);
    write_numeric(&mut h[124..136], size);
    write_numeric(&mut h[136..148], mtime);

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

/// Write POSIX octal when value fits; fall back to GNU base-256 binary encoding for >8GiB sizes.
fn write_numeric(dst: &mut [u8], val: u64) {
    let width = dst.len() - 1;
    let max_octal = (1u64.checked_shl((width * 3) as u32)).map(|v| v - 1).unwrap_or(u64::MAX);
    if val <= max_octal {
        let s = format!("{:0width$o}", val, width = width);
        let sb = s.as_bytes();
        let copy_len = sb.len().min(width);
        dst[..copy_len].copy_from_slice(&sb[sb.len() - copy_len..]);
        dst[width] = 0;
    } else {
        dst.fill(0);
        let be = val.to_be_bytes();
        let dst_len = dst.len();
        let start = dst_len.saturating_sub(be.len());
        let copy_n = dst_len - start;
        dst[start..].copy_from_slice(&be[be.len() - copy_n..]);
        // Set base-256 marker bit AFTER copying so 8-byte fields never overwrite 0x80
        dst[0] |= 0x80;
    }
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
        assert_eq!(
            &raw[e1.off as usize..(e1.off + e1.len) as usize],
            b"hello world"
        );
        assert_eq!(
            &raw[e2.off as usize..(e2.off + e2.len) as usize],
            &[42u8; 700]
        );
        assert_eq!(e1.off % 512, 0);
        assert_eq!(e2.off % 512, 0);
    }

    #[test]
    fn test_tar_pack_multibyte_long_utf8_path_no_panic() {
        let mut b = TarPackBuilder::with_capacity(4096);
        // 35 Chinese characters = 105 bytes, byte 100 lands mid-character
        let long_utf8 = format!("{}/模型权重文件.bin", "数据集目录".repeat(7));
        assert!(long_utf8.len() > 100);
        assert!(!long_utf8.is_char_boundary(100));
        let e = b.add_file(&long_utf8, b"weights", 0o644, 1700000000);
        let (raw, entries) = b.finish();
        assert_eq!(entries.len(), 1);
        assert_eq!(&raw[e.off as usize..(e.off + e.len) as usize], b"weights");
    }

    #[test]
    fn test_tar_header_large_size_base256() {
        let mut field = [0u8; 12];
        let huge = 10u64 << 30; // 10 GiB > 8 GiB octal cap
        write_numeric(&mut field, huge);
        assert_eq!(field[0], 0x80);
        let decoded = u64::from_be_bytes(field[4..12].try_into().unwrap());
        assert_eq!(decoded, huge);

        // 8-byte field base-256 must preserve high 0x80 marker bit
        let mut field8 = [0u8; 8];
        write_numeric(&mut field8, 3_000_000);
        assert_eq!(field8[0] & 0x80, 0x80);
        field8[0] &= 0x7f;
        assert_eq!(u64::from_be_bytes(field8), 3_000_000);
    }

    #[test]
    fn test_tar_pack_sanitizes_traversal_paths() {
        let mut b = TarPackBuilder::with_capacity(4096);
        let e = b.add_file("/../../etc/./passwd", b"x", 0o644, 1700000000);
        assert_eq!(e.rel_path, "etc/passwd");
    }
}
