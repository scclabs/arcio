use anyhow::{anyhow, bail, Result};
use bytes::Bytes;
use chrono::Utc;
use dashmap::DashMap;
use hmac::{Hmac, Mac};
use quick_xml::events::Event;
use quick_xml::Reader;
use reqwest::header::{HeaderMap, HeaderValue, AUTHORIZATION, CONTENT_LENGTH, HOST, RANGE};
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;
use url::Url;

type HmacSha256 = Hmac<Sha256>;

#[derive(Debug, Clone)]
pub struct S3Config {
    pub endpoint: String,
    pub bucket: String,
    /// Mandatory key prefix for all ArcIO-managed objects (e.g. "arcio/")
    pub prefix: String,
    pub region: String,
    pub access_key: String,
    pub secret_key: String,
    pub force_path_style: bool,
    pub max_global_concurrency: usize,
    pub max_per_vol_concurrency: usize,
    pub request_timeout_secs: u64,
}

impl Default for S3Config {
    fn default() -> Self {
        Self {
            endpoint: String::new(),
            bucket: String::new(),
            prefix: "arcio/".to_string(),
            region: "us-east-1".to_string(),
            access_key: String::new(),
            secret_key: String::new(),
            force_path_style: true,
            max_global_concurrency: 64,
            max_per_vol_concurrency: 16,
            request_timeout_secs: 30,
        }
    }
}

#[derive(Debug, Clone)]
pub struct S3ObjectInfo {
    pub key: String,
    pub size: u64,
    pub etag: String,
}

pub struct S3Client {
    cfg: S3Config,
    endpoint_url: Url,
    clients: Vec<reqwest::Client>,
    rr_idx: AtomicUsize,
    global_sem: Arc<Semaphore>,
    per_vol_sems: DashMap<String, Arc<Semaphore>>,
}

impl S3Client {
    pub fn new(mut cfg: S3Config) -> Result<Self> {
        cfg.endpoint = cfg.endpoint.trim_end_matches('/').to_string();
        if !cfg.prefix.is_empty() && !cfg.prefix.ends_with('/') {
            cfg.prefix.push('/');
        }
        let endpoint_url = Url::parse(&cfg.endpoint)?;
        // Build a small pool of HTTP clients to spread connections across backend S3 gateways / IPs
        let mut clients = Vec::with_capacity(4);
        for _ in 0..4 {
            let c = reqwest::Client::builder()
                .pool_max_idle_per_host(16)
                .connect_timeout(Duration::from_secs(5))
                .timeout(Duration::from_secs(cfg.request_timeout_secs.max(5)))
                .tcp_nodelay(true)
                .build()?;
            clients.push(c);
        }
        let global_sem = Arc::new(Semaphore::new(cfg.max_global_concurrency.max(4)));
        Ok(Self {
            cfg,
            endpoint_url,
            clients,
            rr_idx: AtomicUsize::new(0),
            global_sem,
            per_vol_sems: DashMap::new(),
        })
    }

    pub fn prefix(&self) -> &str {
        &self.cfg.prefix
    }

    pub fn bucket(&self) -> &str {
        &self.cfg.bucket
    }

    /// Build full S3 key strictly under the configured prefix (e.g. "arcio/volumes/<vol_id>/...")
    pub fn scoped_key(&self, rel_key: &str) -> String {
        let rel = rel_key.trim_start_matches('/');
        if !self.cfg.prefix.is_empty() && rel.starts_with(&self.cfg.prefix) {
            rel.to_string()
        } else {
            format!("{}{}", self.cfg.prefix, rel)
        }
    }

    pub fn volume_pack_key(&self, vol_id: &str, pack_id: &str) -> String {
        self.scoped_key(&format!("volumes/{}/packs/{}", vol_id, pack_id))
    }

    pub fn volume_large_key(&self, vol_id: &str, blob_id: &str) -> String {
        self.scoped_key(&format!("volumes/{}/large/{}", vol_id, blob_id))
    }

    fn pick_client(&self) -> &reqwest::Client {
        let idx = self.rr_idx.fetch_add(1, Ordering::Relaxed) % self.clients.len();
        &self.clients[idx]
    }

    async fn acquire_permits(
        &self,
        vol_id: &str,
    ) -> Result<(
        tokio::sync::OwnedSemaphorePermit,
        tokio::sync::OwnedSemaphorePermit,
    )> {
        let vol_sem = self
            .per_vol_sems
            .entry(vol_id.to_string())
            .or_insert_with(|| Arc::new(Semaphore::new(self.cfg.max_per_vol_concurrency.max(2))))
            .clone();
        let vp = tokio::time::timeout(Duration::from_secs(10), vol_sem.acquire_owned())
            .await
            .map_err(|_| anyhow!("S3 bulkhead timeout for volume {}", vol_id))??;
        let gp = tokio::time::timeout(Duration::from_secs(10), self.global_sem.clone().acquire_owned())
            .await
            .map_err(|_| anyhow!("S3 global bulkhead timeout"))??;
        Ok((vp, gp))
    }

    fn build_url_and_uri(&self, bucket: &str, key: &str, query: &str) -> (String, String, String) {
        let scheme = self.endpoint_url.scheme();
        let host_base = self.endpoint_url.host_str().unwrap_or("localhost");
        let port_str = self
            .endpoint_url
            .port()
            .map(|p| format!(":{}", p))
            .unwrap_or_default();
        let encoded_key = encode_s3_key(key);

        if self.cfg.force_path_style {
            let host = format!("{}{}", host_base, port_str);
            let uri = if encoded_key.is_empty() {
                format!("/{}", bucket)
            } else {
                format!("/{}/{}", bucket, encoded_key)
            };
            let url = if query.is_empty() {
                format!("{}://{}{}", scheme, host, uri)
            } else {
                format!("{}://{}{}?{}", scheme, host, uri, query)
            };
            (url, host, uri)
        } else {
            let host = format!("{}.{}{}", bucket, host_base, port_str);
            let uri = format!("/{}", encoded_key);
            let url = if query.is_empty() {
                format!("{}://{}{}", scheme, host, uri)
            } else {
                format!("{}://{}{}?{}", scheme, host, uri, query)
            };
            (url, host, uri)
        }
    }

    fn sign_headers(
        &self,
        method: &str,
        host: &str,
        canonical_uri: &str,
        canonical_query: &str,
        payload_hash: &str,
        extra_headers: &[(&str, &str)],
    ) -> Result<HeaderMap> {
        let now = Utc::now();
        let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
        let date_stamp = now.format("%Y%m%d").to_string();

        let mut hdrs: Vec<(String, String)> = vec![
            ("host".to_string(), host.to_string()),
            (
                "x-amz-content-sha256".to_string(),
                payload_hash.to_string(),
            ),
            ("x-amz-date".to_string(), amz_date.clone()),
        ];
        for (k, v) in extra_headers {
            hdrs.push((k.to_ascii_lowercase(), v.trim().to_string()));
        }
        hdrs.sort_by(|a, b| a.0.cmp(&b.0));

        let mut canonical_headers = String::new();
        let mut signed_headers = String::new();
        for (i, (k, v)) in hdrs.iter().enumerate() {
            canonical_headers.push_str(k);
            canonical_headers.push(':');
            canonical_headers.push_str(v);
            canonical_headers.push('\n');
            if i > 0 {
                signed_headers.push(';');
            }
            signed_headers.push_str(k);
        }

        let canonical_request = format!(
            "{}\n{}\n{}\n{}\n{}\n{}",
            method, canonical_uri, canonical_query, canonical_headers, signed_headers, payload_hash
        );
        let scope = format!("{}/{}/s3/aws4_request", date_stamp, self.cfg.region);
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{}\n{}\n{}",
            amz_date,
            scope,
            hex::encode(Sha256::digest(canonical_request.as_bytes()))
        );

        let k_date = hmac_sha256(
            format!("AWS4{}", self.cfg.secret_key).as_bytes(),
            date_stamp.as_bytes(),
        );
        let k_region = hmac_sha256(&k_date, self.cfg.region.as_bytes());
        let k_service = hmac_sha256(&k_region, b"s3");
        let k_signing = hmac_sha256(&k_service, b"aws4_request");
        let signature = hex::encode(hmac_sha256(&k_signing, string_to_sign.as_bytes()));

        let auth = format!(
            "AWS4-HMAC-SHA256 Credential={}/{}, SignedHeaders={}, Signature={}",
            self.cfg.access_key, scope, signed_headers, signature
        );

        let mut map = HeaderMap::new();
        map.insert(HOST, HeaderValue::from_str(host)?);
        map.insert("x-amz-date", HeaderValue::from_str(&amz_date)?);
        map.insert("x-amz-content-sha256", HeaderValue::from_str(payload_hash)?);
        map.insert(AUTHORIZATION, HeaderValue::from_str(&auth)?);
        for (k, v) in extra_headers {
            map.insert(
                reqwest::header::HeaderName::from_bytes(k.as_bytes())?,
                HeaderValue::from_str(v)?,
            );
        }
        Ok(map)
    }

    pub async fn put_object(&self, vol_id: &str, key: &str, data: Bytes) -> Result<()> {
        let full_key = self.scoped_key(key);
        let _permits = self.acquire_permits(vol_id).await?;
        let payload_hash = hex::encode(Sha256::digest(&data));
        let (url, host, uri) = self.build_url_and_uri(&self.cfg.bucket, &full_key, "");
        let mut headers = self.sign_headers("PUT", &host, &uri, "", &payload_hash, &[])?;
        headers.insert(CONTENT_LENGTH, HeaderValue::from(data.len()));

        let resp = self
            .pick_client()
            .put(&url)
            .headers(headers)
            .body(data)
            .send()
            .await?;
        if !resp.status().is_success() {
            let st = resp.status();
            let txt = resp.text().await.unwrap_or_default();
            bail!("S3 PUT {} failed: {} {}", full_key, st, txt);
        }
        Ok(())
    }

    /// Multipart upload for large cold files (>= 16MiB) in 16MiB chunks
    pub async fn put_large_file(
        &self,
        vol_id: &str,
        key: &str,
        file_path: &std::path::Path,
        file_size: u64,
    ) -> Result<u64> {
        let full_key = self.scoped_key(key);
        if file_size <= 32 * 1024 * 1024 {
            let buf = tokio::fs::read(file_path).await?;
            let csum = xxhash_rust::xxh3::xxh3_64(&buf);
            self.put_object(vol_id, &full_key, Bytes::from(buf)).await?;
            return Ok(csum);
        }

        let _permits = self.acquire_permits(vol_id).await?;
        // 1. InitiateMultipartUpload
        let query = "uploads=";
        let (url, host, uri) = self.build_url_and_uri(&self.cfg.bucket, &full_key, query);
        let empty_hash = hex::encode(Sha256::digest(b""));
        let headers = self.sign_headers("POST", &host, &uri, query, &empty_hash, &[])?;
        let resp = self
            .pick_client()
            .post(&url)
            .headers(headers)
            .send()
            .await?;
        if !resp.status().is_success() {
            let st = resp.status();
            let txt = resp.text().await.unwrap_or_default();
            bail!("S3 InitiateMultipartUpload {} failed: {} {}", full_key, st, txt);
        }
        let xml = resp.text().await?;
        let upload_id = extract_xml_tag(&xml, "UploadId")
            .ok_or_else(|| anyhow!("missing UploadId in S3 response"))?;

        // 2. Upload parts sequentially (computing streaming XXH3-64)
        use tokio::io::AsyncReadExt;
        let mut f = tokio::fs::File::open(file_path).await?;
        let mut hasher = xxhash_rust::xxh3::Xxh3::new();
        let part_size: usize = 16 * 1024 * 1024;
        let mut part_num: u32 = 1;
        let mut etags: Vec<(u32, String)> = Vec::new();
        let mut buf = vec![0u8; part_size];

        loop {
            let mut filled = 0;
            while filled < part_size {
                let n = f.read(&mut buf[filled..]).await?;
                if n == 0 {
                    break;
                }
                filled += n;
            }
            if filled == 0 {
                break;
            }
            hasher.update(&buf[..filled]);
            let part_bytes = Bytes::copy_from_slice(&buf[..filled]);
            let pq = format!(
                "partNumber={}&uploadId={}",
                part_num,
                urlencoding::encode(&upload_id)
            );
            let (purl, phost, puri) = self.build_url_and_uri(&self.cfg.bucket, &full_key, &pq);
            let phash = hex::encode(Sha256::digest(&part_bytes));
            let mut phdrs = self.sign_headers("PUT", &phost, &puri, &pq, &phash, &[])?;
            phdrs.insert(CONTENT_LENGTH, HeaderValue::from(part_bytes.len()));
            let presp = self
                .pick_client()
                .put(&purl)
                .headers(phdrs)
                .body(part_bytes)
                .send()
                .await?;
            if !presp.status().is_success() {
                let st = presp.status();
                let txt = presp.text().await.unwrap_or_default();
                let _ = self.abort_multipart(&full_key, &upload_id).await;
                bail!("S3 UploadPart {} failed: {} {}", part_num, st, txt);
            }
            let etag = presp
                .headers()
                .get("etag")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_string();
            etags.push((part_num, etag));
            part_num += 1;
        }

        // 3. CompleteMultipartUpload
        let mut body = String::from("<CompleteMultipartUpload>");
        for (pn, etag) in &etags {
            body.push_str(&format!(
                "<Part><PartNumber>{}</PartNumber><ETag>{}</ETag></Part>",
                pn, etag
            ));
        }
        body.push_str("</CompleteMultipartUpload>");
        let cq = format!("uploadId={}", urlencoding::encode(&upload_id));
        let (curl, chost, curi) = self.build_url_and_uri(&self.cfg.bucket, &full_key, &cq);
        let chash = hex::encode(Sha256::digest(body.as_bytes()));
        let chdrs = self.sign_headers("POST", &chost, &curi, &cq, &chash, &[])?;
        let cresp = self
            .pick_client()
            .post(&curl)
            .headers(chdrs)
            .body(body)
            .send()
            .await?;
        if !cresp.status().is_success() {
            let st = cresp.status();
            let txt = cresp.text().await.unwrap_or_default();
            bail!("S3 CompleteMultipartUpload {} failed: {} {}", full_key, st, txt);
        }
        Ok(hasher.digest())
    }

    async fn abort_multipart(&self, full_key: &str, upload_id: &str) -> Result<()> {
        let q = format!("uploadId={}", urlencoding::encode(upload_id));
        let (url, host, uri) = self.build_url_and_uri(&self.cfg.bucket, full_key, &q);
        let empty_hash = hex::encode(Sha256::digest(b""));
        let hdrs = self.sign_headers("DELETE", &host, &uri, &q, &empty_hash, &[])?;
        let _ = self.pick_client().delete(&url).headers(hdrs).send().await;
        Ok(())
    }

    pub async fn get_object(&self, vol_id: &str, key: &str) -> Result<Bytes> {
        let full_key = self.scoped_key(key);
        self.get_range_raw(vol_id, &self.cfg.bucket, &full_key, None)
            .await
    }

    pub async fn get_range(
        &self,
        vol_id: &str,
        key: &str,
        offset: u64,
        len: u64,
    ) -> Result<Bytes> {
        let full_key = self.scoped_key(key);
        if len == 0 {
            return Ok(Bytes::new());
        }
        let end = offset + len - 1;
        // Striped concurrent 4x4MiB Range GET for large reads (> 8MiB)
        if len > 8 * 1024 * 1024 {
            return self
                .get_range_striped(vol_id, &self.cfg.bucket, &full_key, offset, len)
                .await;
        }
        self.get_range_raw(vol_id, &self.cfg.bucket, &full_key, Some((offset, end)))
            .await
    }

    pub async fn get_range_external(
        &self,
        vol_id: &str,
        bucket: &str,
        key: &str,
        offset: u64,
        len: u64,
    ) -> Result<Bytes> {
        if len == 0 {
            return Ok(Bytes::new());
        }
        if len > 8 * 1024 * 1024 {
            return self
                .get_range_striped(vol_id, bucket, key, offset, len)
                .await;
        }
        self.get_range_raw(vol_id, bucket, key, Some((offset, offset + len - 1)))
            .await
    }

    async fn get_range_striped(
        &self,
        vol_id: &str,
        bucket: &str,
        key: &str,
        offset: u64,
        len: u64,
    ) -> Result<Bytes> {
        let stripe = 4 * 1024 * 1024u64;
        let mut futs = Vec::new();
        let mut cur = offset;
        let limit = offset + len;
        while cur < limit {
            let chunk = (limit - cur).min(stripe);
            let s = cur;
            let e = cur + chunk - 1;
            futs.push(self.get_range_raw(vol_id, bucket, key, Some((s, e))));
            cur += chunk;
        }
        let parts = futures::future::try_join_all(futs).await?;
        let mut out = Vec::with_capacity(len as usize);
        for p in parts {
            out.extend_from_slice(&p);
        }
        Ok(Bytes::from(out))
    }

    async fn get_range_raw(
        &self,
        vol_id: &str,
        bucket: &str,
        full_key: &str,
        range: Option<(u64, u64)>,
    ) -> Result<Bytes> {
        let _permits = self.acquire_permits(vol_id).await?;
        let (url, host, uri) = self.build_url_and_uri(bucket, full_key, "");
        let empty_hash = hex::encode(Sha256::digest(b""));
        let mut headers = self.sign_headers("GET", &host, &uri, "", &empty_hash, &[])?;
        if let Some((start, end)) = range {
            headers.insert(
                RANGE,
                HeaderValue::from_str(&format!("bytes={}-{}", start, end))?,
            );
        }
        let resp = self
            .pick_client()
            .get(&url)
            .headers(headers)
            .send()
            .await?;
        if !resp.status().is_success() {
            let st = resp.status();
            let txt = resp.text().await.unwrap_or_default();
            bail!("S3 GET {}/{} failed: {} {}", bucket, full_key, st, txt);
        }
        Ok(resp.bytes().await?)
    }

    pub async fn delete_object(&self, key: &str) -> Result<()> {
        let full_key = self.scoped_key(key);
        // Safety guard: NEVER delete outside our configured prefix!
        if !self.cfg.prefix.is_empty() && !full_key.starts_with(&self.cfg.prefix) {
            bail!(
                "refusing to delete S3 key '{}' outside configured prefix '{}'",
                full_key,
                self.cfg.prefix
            );
        }
        let (url, host, uri) = self.build_url_and_uri(&self.cfg.bucket, &full_key, "");
        let empty_hash = hex::encode(Sha256::digest(b""));
        let headers = self.sign_headers("DELETE", &host, &uri, "", &empty_hash, &[])?;
        let resp = self
            .pick_client()
            .delete(&url)
            .headers(headers)
            .send()
            .await?;
        if !resp.status().is_success() && resp.status().as_u16() != 404 {
            let st = resp.status();
            let txt = resp.text().await.unwrap_or_default();
            bail!("S3 DELETE {} failed: {} {}", full_key, st, txt);
        }
        Ok(())
    }

    /// List objects under a prefix (supports external buckets for `arcctl import-s3`)
    pub async fn list_objects(
        &self,
        bucket: &str,
        prefix: &str,
    ) -> Result<Vec<S3ObjectInfo>> {
        let mut results = Vec::new();
        let mut token: Option<String> = None;

        loop {
            let mut params = vec![
                ("list-type".to_string(), "2".to_string()),
                ("max-keys".to_string(), "1000".to_string()),
            ];
            if !prefix.is_empty() {
                params.push(("prefix".to_string(), prefix.to_string()));
            }
            if let Some(ref t) = token {
                params.push(("continuation-token".to_string(), t.clone()));
            }
            params.sort_by(|a, b| a.0.cmp(&b.0));
            let query = params
                .iter()
                .map(|(k, v)| format!("{}={}", urlencoding::encode(k), urlencoding::encode(v)))
                .collect::<Vec<_>>()
                .join("&");

            let (url, host, uri) = self.build_url_and_uri(bucket, "", &query);
            let empty_hash = hex::encode(Sha256::digest(b""));
            let headers = self.sign_headers("GET", &host, &uri, &query, &empty_hash, &[])?;
            let resp = self
                .pick_client()
                .get(&url)
                .headers(headers)
                .send()
                .await?;
            if !resp.status().is_success() {
                let st = resp.status();
                let txt = resp.text().await.unwrap_or_default();
                bail!("S3 ListObjectsV2 {}/{} failed: {} {}", bucket, prefix, st, txt);
            }
            let xml = resp.text().await?;
            let (batch, next_token) = parse_list_v2_xml(&xml);
            results.extend(batch);
            match next_token {
                Some(t) if !t.is_empty() => token = Some(t),
                _ => break,
            }
        }
        Ok(results)
    }

    /// Delete all ArcIO-managed objects under a volume prefix (used when .vol_trash expires)
    pub async fn delete_volume_prefix(&self, vol_id: &str) -> Result<usize> {
        if vol_id.is_empty() || vol_id.contains("..") {
            bail!("invalid vol_id for prefix deletion: {}", vol_id);
        }
        let prefix = self.scoped_key(&format!("volumes/{}/", vol_id));
        if !self.cfg.prefix.is_empty() && !prefix.starts_with(&self.cfg.prefix) {
            bail!("safety violation: prefix '{}' outside '{}'", prefix, self.cfg.prefix);
        }
        let objs = self.list_objects(&self.cfg.bucket, &prefix).await?;
        let mut count = 0;
        for o in objs {
            self.delete_object(&o.key).await?;
            count += 1;
        }
        Ok(count)
    }
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC accepts any key length");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

fn encode_s3_key(key: &str) -> String {
    key.split('/')
        .map(|seg| urlencoding::encode(seg).into_owned())
        .collect::<Vec<_>>()
        .join("/")
}

fn extract_xml_tag(xml: &str, tag: &str) -> Option<String> {
    let open = format!("<{}>", tag);
    let close = format!("</{}>", tag);
    let start = xml.find(&open)? + open.len();
    let end = xml[start..].find(&close)? + start;
    Some(xml[start..end].to_string())
}

fn parse_list_v2_xml(xml: &str) -> (Vec<S3ObjectInfo>, Option<String>) {
    let mut reader = Reader::from_str(xml);
    let mut objects = Vec::new();
    let mut next_token = None;
    let mut in_contents = false;
    let mut cur_tag = String::new();
    let mut key = String::new();
    let mut size = 0u64;
    let mut etag = String::new();

    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => {
                let name = String::from_utf8_lossy(e.name().as_ref()).to_string();
                if name == "Contents" {
                    in_contents = true;
                    key.clear();
                    size = 0;
                    etag.clear();
                } else {
                    cur_tag = name;
                }
            }
            Ok(Event::Text(t)) => {
                if let Ok(txt) = t.unescape() {
                    if in_contents {
                        match cur_tag.as_str() {
                            "Key" => key.push_str(&txt),
                            "Size" => size = txt.trim().parse().unwrap_or(0),
                            "ETag" => etag.push_str(txt.trim_matches('"')),
                            _ => {}
                        }
                    } else if cur_tag == "NextContinuationToken" {
                        next_token = Some(txt.into_owned());
                    }
                }
            }
            Ok(Event::End(e)) => {
                let name = String::from_utf8_lossy(e.name().as_ref()).to_string();
                if name == "Contents" {
                    in_contents = false;
                    if !key.is_empty() {
                        objects.push(S3ObjectInfo {
                            key: std::mem::take(&mut key),
                            size,
                            etag: std::mem::take(&mut etag),
                        });
                    }
                }
                cur_tag.clear();
            }
            Ok(Event::Eof) | Err(_) => break,
            _ => {}
        }
    }
    (objects, next_token)
}
