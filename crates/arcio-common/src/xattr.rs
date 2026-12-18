use anyhow::{anyhow, bail, Result};

pub const XATTR_TIER: &str = "user.arc.tier";
pub const XATTR_PIN: &str = "user.arc.pin";
pub const XATTR_STAT: &str = "user.arc.stat";
pub const XATTR_WARMUP: &str = "user.arc.warmup";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TierSpec {
    /// Small file packed inside an uncompressed 64MiB .tar object managed by ArcIO
    Pack {
        /// Relative object id under volumes/<vol_id>/packs/ (e.g. "2026-12/p_9f8a.tar")
        pack_id: String,
        off: u64,
        len: u64,
        sz: u64,
        xxh3: u64,
    },
    /// Large cold file (>= 16MiB) stored as a standalone S3 object managed by ArcIO
    Large {
        /// Object id under volumes/<vol_id>/large/ (e.g. "10a4_1")
        blob_id: String,
        sz: u64,
        xxh3: u64,
    },
    /// External read-only S3 data-lake reference imported via `arcctl import-s3` (NEVER deleted by GC)
    External {
        bucket: String,
        key: String,
        sz: u64,
    },
}

impl TierSpec {
    pub fn logical_size(&self) -> u64 {
        match self {
            TierSpec::Pack { sz, .. } => *sz,
            TierSpec::Large { sz, .. } => *sz,
            TierSpec::External { sz, .. } => *sz,
        }
    }

    pub fn is_managed(&self) -> bool {
        !matches!(self, TierSpec::External { .. })
    }

    pub fn managed_blob_id(&self) -> Option<&str> {
        match self {
            TierSpec::Pack { pack_id, .. } => Some(pack_id.as_str()),
            TierSpec::Large { blob_id, .. } => Some(blob_id.as_str()),
            TierSpec::External { .. } => None,
        }
    }

    pub fn ref_len(&self) -> u64 {
        match self {
            TierSpec::Pack { len, .. } => *len,
            TierSpec::Large { sz, .. } => *sz,
            TierSpec::External { .. } => 0,
        }
    }

    pub fn xxh3(&self) -> Option<u64> {
        match self {
            TierSpec::Pack { xxh3, .. } | TierSpec::Large { xxh3, .. } => Some(*xxh3),
            TierSpec::External { .. } => None,
        }
    }

    pub fn encode(&self) -> String {
        match self {
            TierSpec::Pack {
                pack_id,
                off,
                len,
                sz,
                xxh3,
            } => format!(
                "pack://{}?off={}&len={}&sz={}&xxh3={:016x}",
                pack_id, off, len, sz, xxh3
            ),
            TierSpec::Large { blob_id, sz, xxh3 } => {
                format!("large://{}?sz={}&xxh3={:016x}", blob_id, sz, xxh3)
            }
            TierSpec::External { bucket, key, sz } => {
                format!(
                    "ext://s3://{}/{}?sz={}",
                    bucket,
                    urlencoding::encode(key),
                    sz
                )
            }
        }
    }

    pub fn decode(raw: &str) -> Result<Self> {
        let s = raw.trim();
        if let Some(rest) = s.strip_prefix("pack://") {
            let (pack_id, q) = rest
                .split_once('?')
                .ok_or_else(|| anyhow!("invalid pack tier spec: missing query"))?;
            let mut off = None;
            let mut len = None;
            let mut sz = None;
            let mut xxh3 = None;
            for kv in q.split('&') {
                if let Some((k, v)) = kv.split_once('=') {
                    match k {
                        "off" => off = Some(v.parse::<u64>()?),
                        "len" => len = Some(v.parse::<u64>()?),
                        "sz" => sz = Some(v.parse::<u64>()?),
                        "xxh3" => xxh3 = Some(u64::from_str_radix(v, 16)?),
                        _ => {}
                    }
                }
            }
            Ok(TierSpec::Pack {
                pack_id: pack_id.to_string(),
                off: off.ok_or_else(|| anyhow!("missing off"))?,
                len: len.ok_or_else(|| anyhow!("missing len"))?,
                sz: sz.ok_or_else(|| anyhow!("missing sz"))?,
                xxh3: xxh3.unwrap_or(0),
            })
        } else if let Some(rest) = s.strip_prefix("large://") {
            let (blob_id, q) = rest
                .split_once('?')
                .ok_or_else(|| anyhow!("invalid large tier spec: missing query"))?;
            let mut sz = None;
            let mut xxh3 = None;
            for kv in q.split('&') {
                if let Some((k, v)) = kv.split_once('=') {
                    match k {
                        "sz" => sz = Some(v.parse::<u64>()?),
                        "xxh3" => xxh3 = Some(u64::from_str_radix(v, 16)?),
                        _ => {}
                    }
                }
            }
            Ok(TierSpec::Large {
                blob_id: blob_id.to_string(),
                sz: sz.ok_or_else(|| anyhow!("missing sz"))?,
                xxh3: xxh3.unwrap_or(0),
            })
        } else if let Some(rest) = s.strip_prefix("ext://s3://") {
            let (path, q) = rest
                .split_once('?')
                .ok_or_else(|| anyhow!("invalid ext tier spec: missing query"))?;
            let (bucket, key_enc) = path
                .split_once('/')
                .ok_or_else(|| anyhow!("invalid ext tier spec: missing key"))?;
            let mut sz = None;
            for kv in q.split('&') {
                if let Some((k, v)) = kv.split_once('=') {
                    if k == "sz" {
                        sz = Some(v.parse::<u64>()?);
                    }
                }
            }
            let key = urlencoding::decode(key_enc)?.into_owned();
            Ok(TierSpec::External {
                bucket: bucket.to_string(),
                key,
                sz: sz.ok_or_else(|| anyhow!("missing sz"))?,
            })
        } else {
            bail!("unknown user.arc.tier format: {}", s)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_tier_specs() {
        let p = TierSpec::Pack {
            pack_id: "2026-12/p_1234.tar".into(),
            off: 512,
            len: 14200,
            sz: 14200,
            xxh3: 0x0123456789abcdef,
        };
        assert_eq!(TierSpec::decode(&p.encode()).unwrap(), p);

        let l = TierSpec::Large {
            blob_id: "ab12_1".into(),
            sz: 100 * 1024 * 1024,
            xxh3: 0xdeadbeefcafebabe,
        };
        assert_eq!(TierSpec::decode(&l.encode()).unwrap(), l);

        let e = TierSpec::External {
            bucket: "lake-bkt".into(),
            key: "dir/file with spaces.parquet".into(),
            sz: 4096,
        };
        assert_eq!(TierSpec::decode(&e.encode()).unwrap(), e);
        assert!(!e.is_managed());
    }
}
