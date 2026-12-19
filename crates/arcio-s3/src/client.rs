use anyhow::{anyhow, bail, Result};
use arcio_common::validate_vol_id;
use arcio_common::xattr::validate_s3_bucket_name;
use bytes::Bytes;
use chrono::Utc;
use dashmap::DashMap;
use futures::stream::{self, StreamExt};
use hmac::{Hmac, Mac};
use parking_lot::RwLock;
use quick_xml::events::Event;
use quick_xml::Reader;
use reqwest::header::{HeaderMap, HeaderValue, AUTHORIZATION, CONTENT_LENGTH, HOST, RANGE};
use reqwest::StatusCode;
use sha2::{Digest, Sha256};
use std::collections::VecDeque;
use std::fmt;
use std::io::Write;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::Semaphore;
use url::Url;

type HmacSha256 = Hmac<Sha256>;

const EMPTY_PAYLOAD_SHA256: &str =
    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
const MAX_INMEM_STRIPED_READ: u64 = 64 * 1024 * 1024;
const STREAM_CHUNK_BYTES: u64 = 4 * 1024 * 1024;
const MAX_RETRY_ATTEMPTS: usize = 3;
const MAX_S3_PARTS: u64 = 9_500;
const MAX_S3_PART_BYTES: usize = 2 * 1024 * 1024 * 1024; // 2 GiB (covers 16 TiB within 9,500 parts)
const MAX_VOL_SEM_ENTRIES: usize = 1024;
const MAX_LIST_PAGES: usize = 100_000;
const DNS_CACHE_TTL: Duration = Duration::from_secs(30);
const HTTP1_IDLE_TTL: Duration = Duration::from_secs(45);
const HTTP1_MAX_IDLE_PER_IP: usize = 16;
const HTTP1_MAX_HDR_BYTES: usize = 8192;
const STREAM_PUBLISH_STEP: usize = 128 * 1024;

/// Streaming destination for zero-copy S3 Range GET directly into a pre-faulted buffer/slab.
///
/// # Safety contract
/// Implementations must ensure that `slice_mut_from(offset)` returns a valid writable slice
/// covering `[offset .. capacity]` that is strictly disjoint from `[0 .. last_published]`
/// observed by concurrent readers. `S3Client` guarantees `offset` is monotonically non-decreasing
/// and never re-writes any byte `< last_published` even across mid-stream retries.
pub trait RangeStreamSink: Send {
    fn capacity(&self) -> usize;
    /// # Safety
    /// Caller guarantees `offset <= self.capacity()` and single-writer exclusive access to `[offset..]`.
    unsafe fn slice_mut_from(&mut self, offset: usize) -> &mut [u8];
    fn publish(&self, new_filled: usize);
}

struct CachedSigningKey {
    date_stamp: String,
    k_signing: [u8; 32],
}

/// Multi-IP round-robin HTTP/1.1 keep-alive connection pool for plain `http://` path-style S3 endpoints.
/// Distributes requests evenly across all DNS A/AAAA records (e.g. 10 Ceph RGW gateways) and reads TCP
/// payloads directly into caller-provided pre-faulted slabs with zero intermediate heap allocations.
struct Http1Pool {
    lookup_host: String,
    port: u16,
    connect_timeout: Duration,
    io_timeout: Duration,
    addrs: tokio::sync::RwLock<(Vec<SocketAddr>, Option<Instant>)>,
    rr: AtomicUsize,
    idle: DashMap<SocketAddr, parking_lot::Mutex<VecDeque<(TcpStream, Instant)>>>,
}

impl Http1Pool {
    fn new(lookup_host: String, port: u16, io_timeout: Duration) -> Self {
        Self {
            lookup_host,
            port,
            connect_timeout: Duration::from_secs(5),
            io_timeout,
            addrs: tokio::sync::RwLock::new((Vec::new(), None)),
            rr: AtomicUsize::new(0),
            idle: DashMap::new(),
        }
    }

    async fn resolve_addrs(&self) -> Result<Vec<SocketAddr>> {
        {
            let r = self.addrs.read().await;
            if let Some(ts) = r.1 {
                if ts.elapsed() < DNS_CACHE_TTL && !r.0.is_empty() {
                    return Ok(r.0.clone());
                }
            }
        }
        let mut resolved: Vec<SocketAddr> =
            tokio::net::lookup_host((self.lookup_host.as_str(), self.port))
                .await?
                .collect();
        resolved.sort_unstable();
        resolved.dedup();
        // Prefer IPv4 endpoints when both v4 & v6 exist (consistent with K8s dual-stack RGW pools)
        let v4: Vec<SocketAddr> = resolved.iter().copied().filter(|a| a.is_ipv4()).collect();
        let chosen = if !v4.is_empty() { v4 } else { resolved };
        if chosen.is_empty() {
            bail!(
                "DNS lookup for {}:{} returned no addresses",
                self.lookup_host,
                self.port
            );
        }
        let mut w = self.addrs.write().await;
        *w = (chosen.clone(), Some(Instant::now()));
        // Prune idle sockets belonging to removed DNS backends so K8s gateway rotations never leak FDs
        self.idle.retain(|addr, _| chosen.contains(addr));
        Ok(chosen)
    }

    async fn acquire_conn(&self, force_fresh: bool) -> Result<(SocketAddr, TcpStream, bool)> {
        let addrs = self.resolve_addrs().await?;
        let idx = self.rr.fetch_add(1, Ordering::Relaxed) % addrs.len();
        let addr = addrs[idx];

        if !force_fresh {
            if let Some(q) = self.idle.get(&addr) {
                let mut guard = q.lock();
                while let Some((stream, ts)) = guard.pop_back() {
                    if ts.elapsed() < HTTP1_IDLE_TTL {
                        return Ok((addr, stream, true));
                    }
                }
            }
        }

        let stream = tokio::time::timeout(self.connect_timeout, TcpStream::connect(addr))
            .await
            .map_err(|_| anyhow!("TCP connect timeout to S3 gateway {}", addr))??;
        let _ = stream.set_nodelay(true);
        Ok((addr, stream, false))
    }

    fn release_conn(&self, addr: SocketAddr, stream: TcpStream) {
        let entry = self
            .idle
            .entry(addr)
            .or_insert_with(|| parking_lot::Mutex::new(VecDeque::with_capacity(HTTP1_MAX_IDLE_PER_IP)));
        let mut guard = entry.lock();
        let now = Instant::now();
        while let Some((_, ts)) = guard.front() {
            if now.duration_since(*ts) >= HTTP1_IDLE_TTL {
                guard.pop_front();
            } else {
                break;
            }
        }
        if guard.len() < HTTP1_MAX_IDLE_PER_IP {
            guard.push_back((stream, now));
        }
    }
}

enum Http1Outcome {
    Done,
    FallbackReqwest,
    Retryable(String),
    Fatal(String),
}

#[derive(Clone)]
pub struct S3Config {
    pub endpoint: String,
    pub bucket: String,
    /// Mandatory key prefix for all ArcIO-managed objects (e.g. "arcio/")
    pub prefix: String,
    pub region: String,
    pub access_key: String,
    pub secret_key: String,
    pub force_path_style: bool,
    /// Optional custom PEM CA bundle for enterprise MinIO / Ceph RGW endpoints
    pub ca_cert_pem: Option<String>,
    pub max_global_concurrency: usize,
    pub max_per_vol_concurrency: usize,
    pub request_timeout_secs: u64,
    /// Number of consecutive S3 transport/connect/timeout failures before opening the circuit breaker (`0` disables).
    pub circuit_breaker_threshold: u32,
    /// Duration (seconds) the circuit breaker stays open failing fast before allowing a half-open probe.
    pub circuit_breaker_open_secs: u64,
}

impl fmt::Debug for S3Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3Config")
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .field("prefix", &self.prefix)
            .field("region", &self.region)
            .field("access_key", &"<REDACTED>")
            .field("secret_key", &"<REDACTED>")
            .field("force_path_style", &self.force_path_style)
            .field("has_custom_ca", &self.ca_cert_pem.is_some())
            .field("max_global_concurrency", &self.max_global_concurrency)
            .field("max_per_vol_concurrency", &self.max_per_vol_concurrency)
            .field("request_timeout_secs", &self.request_timeout_secs)
            .field("circuit_breaker_threshold", &self.circuit_breaker_threshold)
            .field("circuit_breaker_open_secs", &self.circuit_breaker_open_secs)
            .finish()
    }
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
            ca_cert_pem: None,
            max_global_concurrency: 128,
            max_per_vol_concurrency: 64,
            request_timeout_secs: 60,
            circuit_breaker_threshold: 5,
            circuit_breaker_open_secs: 5,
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
    http1_pool: Option<Arc<Http1Pool>>,
    signing_key_cache: RwLock<Option<CachedSigningKey>>,
    rr_idx: AtomicUsize,
    global_sem: Arc<Semaphore>,
    per_vol_sems: DashMap<String, Arc<Semaphore>>,
    origin: Instant,
    consecutive_transport_failures: AtomicU32,
    circuit_open_until_ms: AtomicU64,
}

impl S3Client {
    pub fn new(mut cfg: S3Config) -> Result<Self> {
        cfg.endpoint = cfg.endpoint.trim_end_matches('/').to_string();
        validate_s3_bucket_name(&cfg.bucket)?;
        cfg.prefix = cfg.prefix.trim().trim_start_matches('/').to_string();
        if cfg.prefix.is_empty() {
            bail!("S3 prefix must be non-empty to isolate ArcIO-managed objects");
        }
        if cfg.prefix.contains("..") || cfg.prefix.bytes().any(|b| b < 0x20 || b == 0x7f) {
            bail!("S3 prefix must not contain '..' or control characters");
        }
        if !cfg.prefix.ends_with('/') {
            cfg.prefix.push('/');
        }
        if cfg.region.trim().is_empty()
            || cfg.region.bytes().any(|b| b < 0x20 || b == 0x7f || b == b'/')
        {
            bail!("invalid S3 region");
        }
        if cfg.access_key.bytes().any(|b| b < 0x20 || b == 0x7f) {
            bail!("invalid control characters in S3 access_key");
        }
        let endpoint_url = Url::parse(&cfg.endpoint)?;
        if endpoint_url.scheme() != "http" && endpoint_url.scheme() != "https" {
            bail!("unsupported S3 endpoint scheme: {}", endpoint_url.scheme());
        }
        if !endpoint_url.username().is_empty() || endpoint_url.password().is_some() {
            bail!("S3 endpoint URL must not embed credentials/userinfo");
        }

        let custom_certs: Vec<reqwest::Certificate> = if let Some(ref pem) = cfg.ca_cert_pem {
            let trimmed = pem.trim();
            if !trimmed.is_empty() {
                reqwest::Certificate::from_pem_bundle(trimmed.as_bytes()).or_else(|_| {
                    reqwest::Certificate::from_pem(trimmed.as_bytes()).map(|c| vec![c])
                })?
            } else {
                Vec::new()
            }
        } else {
            Vec::new()
        };

        // Build a pool of 8 HTTP clients to spread connections across backend S3 gateways / IPs
        let mut clients = Vec::with_capacity(8);
        for _ in 0..8 {
            let mut builder = reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .pool_max_idle_per_host(32)
                .connect_timeout(Duration::from_secs(5))
                .timeout(Duration::from_secs(cfg.request_timeout_secs.max(10)))
                .tcp_nodelay(true);
            for cert in &custom_certs {
                builder = builder.add_root_certificate(cert.clone());
            }
            clients.push(builder.build()?);
        }

        // Enable zero-copy multi-IP HTTP/1.1 streaming pool for plain `http://` path-style endpoints
        let http1_pool = if endpoint_url.scheme() == "http" && cfg.force_path_style {
            endpoint_url.host_str().map(|h| {
                let clean_host = h.trim_start_matches('[').trim_end_matches(']').to_string();
                let port = endpoint_url.port().unwrap_or(80);
                Arc::new(Http1Pool::new(
                    clean_host,
                    port,
                    Duration::from_secs(cfg.request_timeout_secs.max(10)),
                ))
            })
        } else {
            None
        };

        let global_sem = Arc::new(Semaphore::new(cfg.max_global_concurrency.max(4)));
        Ok(Self {
            cfg,
            endpoint_url,
            clients,
            http1_pool,
            signing_key_cache: RwLock::new(None),
            rr_idx: AtomicUsize::new(0),
            global_sem,
            per_vol_sems: DashMap::new(),
            origin: Instant::now(),
            consecutive_transport_failures: AtomicU32::new(0),
            circuit_open_until_ms: AtomicU64::new(0),
        })
    }

    pub fn prefix(&self) -> &str {
        &self.cfg.prefix
    }

    pub fn bucket(&self) -> &str {
        &self.cfg.bucket
    }

    pub fn remove_volume_sem(&self, vol_id: &str) {
        self.per_vol_sems.remove(vol_id);
    }

    #[inline]
    fn elapsed_ms(&self) -> u64 {
        self.origin.elapsed().as_millis() as u64
    }

    /// Returns `true` when the S3 transport circuit breaker is currently open (failing fast).
    pub fn is_circuit_open(&self) -> bool {
        if self.cfg.circuit_breaker_threshold == 0 || self.cfg.circuit_breaker_open_secs == 0 {
            return false;
        }
        let until = self.circuit_open_until_ms.load(Ordering::Acquire);
        until > 0 && self.elapsed_ms() < until
    }

    #[inline]
    fn check_circuit(&self) -> Result<()> {
        if self.is_circuit_open() {
            bail!(
                "S3 circuit breaker open for endpoint {}; failing fast to protect FUSE workers",
                self.cfg.endpoint
            );
        }
        Ok(())
    }

    #[inline]
    fn record_transport_success(&self) {
        if self.consecutive_transport_failures.load(Ordering::Relaxed) != 0
            || self.circuit_open_until_ms.load(Ordering::Relaxed) != 0
        {
            self.consecutive_transport_failures
                .store(0, Ordering::Release);
            self.circuit_open_until_ms.store(0, Ordering::Release);
        }
    }

    fn record_transport_failure(&self) {
        let threshold = self.cfg.circuit_breaker_threshold;
        let open_secs = self.cfg.circuit_breaker_open_secs;
        if threshold == 0 || open_secs == 0 {
            return;
        }
        let fails = self
            .consecutive_transport_failures
            .fetch_add(1, Ordering::AcqRel)
            .saturating_add(1);
        if fails >= threshold {
            let until = self
                .elapsed_ms()
                .saturating_add(open_secs.saturating_mul(1000));
            let prev = self.circuit_open_until_ms.swap(until, Ordering::AcqRel);
            if prev == 0 || self.elapsed_ms() >= prev {
                tracing::warn!(
                    endpoint = %self.cfg.endpoint,
                    consecutive_failures = fails,
                    open_secs,
                    "S3 transport circuit breaker opened; cold requests will fail fast until probe window"
                );
            }
        }
    }

    /// Build full S3 key strictly under the configured prefix (e.g. "arcio/volumes/<vol_id>/...")
    pub fn scoped_key(&self, rel_key: &str) -> Result<String> {
        let rel = rel_key.trim_start_matches('/');
        if rel.is_empty()
            || rel.split('/').any(|seg| seg == ".." || seg == ".")
            || rel.bytes().any(|b| b == 0 || b < 0x20 || b == b'\\')
        {
            bail!("unsafe S3 object key: '{}'", rel_key);
        }
        let full = if rel.starts_with(&self.cfg.prefix) {
            rel.to_string()
        } else {
            format!("{}{}", self.cfg.prefix, rel)
        };
        if !full.starts_with(&self.cfg.prefix) {
            bail!(
                "S3 key '{}' escapes configured prefix '{}'",
                full,
                self.cfg.prefix
            );
        }
        Ok(full)
    }

    pub fn volume_pack_key(&self, vol_id: &str, pack_id: &str) -> Result<String> {
        validate_vol_id(vol_id)?;
        self.scoped_key(&format!("volumes/{}/packs/{}", vol_id, pack_id))
    }

    pub fn volume_large_key(&self, vol_id: &str, blob_id: &str) -> Result<String> {
        validate_vol_id(vol_id)?;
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
        self.check_circuit()?;
        let max_per_vol = self.cfg.max_per_vol_concurrency.max(2);
        if self.per_vol_sems.len() > MAX_VOL_SEM_ENTRIES {
            self.per_vol_sems
                .retain(|_, sem| sem.available_permits() < max_per_vol);
        }
        let vol_sem = self
            .per_vol_sems
            .entry(vol_id.to_string())
            .or_insert_with(|| Arc::new(Semaphore::new(max_per_vol)))
            .clone();
        let vp = tokio::time::timeout(Duration::from_secs(15), vol_sem.acquire_owned())
            .await
            .map_err(|_| anyhow!("S3 bulkhead timeout for volume {}", vol_id))??;
        let gp = tokio::time::timeout(
            Duration::from_secs(15),
            self.global_sem.clone().acquire_owned(),
        )
        .await
        .map_err(|_| anyhow!("S3 global bulkhead timeout"))??;
        Ok((vp, gp))
    }

    fn build_url_and_uri(
        &self,
        bucket: &str,
        key: &str,
        query: &str,
    ) -> Result<(String, String, String)> {
        validate_s3_bucket_name(bucket)?;
        if key.split('/').any(|seg| seg == ".." || seg == ".") {
            bail!("S3 key must not contain '.' or '..' segment");
        }
        let scheme = self.endpoint_url.scheme();
        let host_base = self
            .endpoint_url
            .host_str()
            .ok_or_else(|| anyhow!("missing host in S3 endpoint"))?
            .to_ascii_lowercase();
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
            Ok((url, host, uri))
        } else {
            let host = format!("{}.{}{}", bucket.to_ascii_lowercase(), host_base, port_str);
            let uri = format!("/{}", encoded_key);
            let url = if query.is_empty() {
                format!("{}://{}{}", scheme, host, uri)
            } else {
                format!("{}://{}{}?{}", scheme, host, uri, query)
            };
            Ok((url, host, uri))
        }
    }

    fn derive_signing_key(&self, date_stamp: &str) -> [u8; 32] {
        {
            let guard = self.signing_key_cache.read();
            if let Some(ref cached) = *guard {
                if cached.date_stamp == date_stamp {
                    return cached.k_signing;
                }
            }
        }
        let k_date = hmac_sha256_arr(
            format!("AWS4{}", self.cfg.secret_key).as_bytes(),
            date_stamp.as_bytes(),
        );
        let k_region = hmac_sha256_arr(&k_date, self.cfg.region.as_bytes());
        let k_service = hmac_sha256_arr(&k_region, b"s3");
        let k_signing = hmac_sha256_arr(&k_service, b"aws4_request");
        let mut guard = self.signing_key_cache.write();
        *guard = Some(CachedSigningKey {
            date_stamp: date_stamp.to_string(),
            k_signing,
        });
        k_signing
    }

    fn build_http1_get_request(
        &self,
        host: &str,
        canonical_uri: &str,
        range: Option<(u64, u64)>,
    ) -> Vec<u8> {
        let now = Utc::now();
        let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
        let date_stamp = now.format("%Y%m%d").to_string();
        let canonical_request = format!(
            "GET\n{}\n\nhost:{}\nx-amz-content-sha256:{}\nx-amz-date:{}\n\nhost;x-amz-content-sha256;x-amz-date\n{}",
            canonical_uri, host, EMPTY_PAYLOAD_SHA256, amz_date, EMPTY_PAYLOAD_SHA256
        );
        let scope = format!("{}/{}/s3/aws4_request", date_stamp, self.cfg.region);
        let req_hash = hex::encode(Sha256::digest(canonical_request.as_bytes()));
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{}\n{}\n{}",
            amz_date, scope, req_hash
        );
        let k_signing = self.derive_signing_key(&date_stamp);
        let sig = hex::encode(hmac_sha256_arr(&k_signing, string_to_sign.as_bytes()));

        let mut req = String::with_capacity(512);
        use std::fmt::Write as _;
        let _ = write!(
            req,
            "GET {} HTTP/1.1\r\nHost: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nAuthorization: AWS4-HMAC-SHA256 Credential={}/{}, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature={}\r\n",
            canonical_uri, host, amz_date, EMPTY_PAYLOAD_SHA256, self.cfg.access_key, scope, sig
        );
        if let Some((start, end)) = range {
            let _ = write!(req, "Range: bytes={}-{}\r\n", start, end);
        }
        req.push_str("Connection: keep-alive\r\n\r\n");
        req.into_bytes()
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
            ("x-amz-content-sha256".to_string(), payload_hash.to_string()),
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

        let k_signing = self.derive_signing_key(&date_stamp);
        let signature = hex::encode(hmac_sha256_arr(&k_signing, string_to_sign.as_bytes()));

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
        let full_key = self.scoped_key(key)?;
        let _permits = self.acquire_permits(vol_id).await?;
        let payload_hash = hex::encode(Sha256::digest(&data));
        let (url, host, uri) = self.build_url_and_uri(&self.cfg.bucket, &full_key, "")?;

        for attempt in 0..MAX_RETRY_ATTEMPTS {
            let mut headers = self.sign_headers("PUT", &host, &uri, "", &payload_hash, &[])?;
            headers.insert(CONTENT_LENGTH, HeaderValue::from(data.len()));

            match self
                .pick_client()
                .put(&url)
                .headers(headers)
                .body(data.clone())
                .send()
                .await
            {
                Ok(resp) if resp.status().is_success() => {
                    self.record_transport_success();
                    return Ok(());
                }
                Ok(resp)
                    if is_retryable_status(resp.status()) && attempt + 1 < MAX_RETRY_ATTEMPTS =>
                {
                    self.record_transport_success();
                    retry_backoff(attempt).await;
                }
                Ok(resp) => {
                    self.record_transport_success();
                    let st = resp.status();
                    let txt = resp.text().await.unwrap_or_default();
                    bail!("S3 PUT {} failed: {} {}", full_key, st, txt);
                }
                Err(_) if attempt + 1 < MAX_RETRY_ATTEMPTS => {
                    self.record_transport_failure();
                    if self.is_circuit_open() {
                        bail!("S3 PUT {} aborted: circuit breaker open", full_key);
                    }
                    retry_backoff(attempt).await;
                }
                Err(e) => {
                    self.record_transport_failure();
                    return Err(e.into());
                }
            }
        }
        bail!("S3 PUT {} exhausted retries", full_key)
    }

    /// Multipart upload for large cold files (>= 16MiB) with dynamic part sizing, exact byte-count
    /// validation, retry on Initiate/UploadPart/Complete/Abort, XML `<Error>` inspection on HTTP 200,
    /// and guaranteed abort on any error.
    pub async fn put_large_file(
        &self,
        vol_id: &str,
        key: &str,
        file_path: &std::path::Path,
        file_size: u64,
    ) -> Result<u64> {
        use tokio::io::AsyncReadExt;
        let full_key = self.scoped_key(key)?;
        if file_size <= 32 * 1024 * 1024 {
            let meta = tokio::fs::metadata(file_path).await?;
            if meta.len() <= 32 * 1024 * 1024 {
                let f = tokio::fs::File::open(file_path).await?;
                let mut buf = Vec::with_capacity(file_size as usize);
                // Cap read at 32 MiB + 1 to prevent unbounded memory if file grows concurrently
                f.take(32 * 1024 * 1024 + 1).read_to_end(&mut buf).await?;
                if buf.len() as u64 != file_size {
                    bail!(
                        "file size changed during small single-PUT upload (expected {}, read {})",
                        file_size,
                        buf.len()
                    );
                }
                let csum = xxhash_rust::xxh3::xxh3_64(&buf);
                self.put_object(vol_id, &full_key, Bytes::from(buf)).await?;
                return Ok(csum);
            }
        }

        let max_supported = (MAX_S3_PART_BYTES as u64).saturating_mul(10_000);
        if file_size > max_supported {
            bail!(
                "file size {} exceeds maximum multipart upload capacity {}",
                file_size,
                max_supported
            );
        }

        let _permits = self.acquire_permits(vol_id).await?;
        // 1. InitiateMultipartUpload with bounded retry
        let query = "uploads=";
        let (url, host, uri) = self.build_url_and_uri(&self.cfg.bucket, &full_key, query)?;
        let empty_hash = hex::encode(Sha256::digest(b""));
        let mut init_xml = None;
        for attempt in 0..MAX_RETRY_ATTEMPTS {
            let headers = self.sign_headers("POST", &host, &uri, query, &empty_hash, &[])?;
            match self.pick_client().post(&url).headers(headers).send().await {
                Ok(resp) if resp.status().is_success() => match resp.text().await {
                    Ok(xml) => {
                        self.record_transport_success();
                        init_xml = Some(xml);
                        break;
                    }
                    Err(_) if attempt + 1 < MAX_RETRY_ATTEMPTS => {
                        self.record_transport_failure();
                        if self.is_circuit_open() {
                            bail!("S3 InitiateMultipartUpload {} aborted: circuit breaker open", full_key);
                        }
                        retry_backoff(attempt).await;
                    }
                    Err(e) => {
                        self.record_transport_failure();
                        return Err(e.into());
                    }
                },
                Ok(resp)
                    if is_retryable_status(resp.status()) && attempt + 1 < MAX_RETRY_ATTEMPTS =>
                {
                    self.record_transport_success();
                    retry_backoff(attempt).await;
                }
                Ok(resp) => {
                    self.record_transport_success();
                    let st = resp.status();
                    let txt = resp.text().await.unwrap_or_default();
                    bail!(
                        "S3 InitiateMultipartUpload {} failed: {} {}",
                        full_key,
                        st,
                        txt
                    );
                }
                Err(_) if attempt + 1 < MAX_RETRY_ATTEMPTS => {
                    self.record_transport_failure();
                    if self.is_circuit_open() {
                        bail!("S3 InitiateMultipartUpload {} aborted: circuit breaker open", full_key);
                    }
                    retry_backoff(attempt).await;
                }
                Err(e) => {
                    self.record_transport_failure();
                    return Err(e.into());
                }
            }
        }
        let xml = init_xml
            .ok_or_else(|| anyhow!("S3 InitiateMultipartUpload {} exhausted retries", full_key))?;
        let upload_id = extract_xml_tag_strict(&xml, "UploadId")?
            .ok_or_else(|| anyhow!("missing UploadId in S3 response"))?;

        // Run part uploads + completion inside a helper so ANY error aborts the multipart upload cleanly
        let upload_res = self
            .upload_multipart_parts_and_complete(&full_key, &upload_id, file_path, file_size)
            .await;
        if upload_res.is_err() {
            if let Err(abort_err) = self.abort_multipart(&full_key, &upload_id).await {
                tracing::warn!(
                    key = %full_key,
                    upload_id = %upload_id,
                    error = %abort_err,
                    "S3 AbortMultipartUpload failed after upload error"
                );
            }
        }
        upload_res
    }

    async fn upload_multipart_parts_and_complete(
        &self,
        full_key: &str,
        upload_id: &str,
        file_path: &std::path::Path,
        file_size: u64,
    ) -> Result<u64> {
        use tokio::io::AsyncReadExt;
        let mut f = tokio::fs::File::open(file_path).await?;
        let actual_size = f.metadata().await?.len().max(file_size);
        let max_supported = (MAX_S3_PART_BYTES as u64).saturating_mul(10_000);
        if actual_size > max_supported {
            bail!(
                "file size {} exceeds maximum multipart upload capacity {}",
                actual_size,
                max_supported
            );
        }
        // Scale part size dynamically so files up to 16 TiB stay within S3's 10,000-part limit
        let part_size: usize = (actual_size.div_ceil(MAX_S3_PARTS) as usize)
            .clamp(16 * 1024 * 1024, MAX_S3_PART_BYTES);

        let mut hasher = xxhash_rust::xxh3::Xxh3::new();
        let mut part_num: u32 = 1;
        let mut etags: Vec<(u32, String)> = Vec::new();
        let mut total_uploaded = 0u64;

        loop {
            let mut buf = vec![0u8; part_size];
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
            total_uploaded = total_uploaded.saturating_add(filled as u64);
            if total_uploaded > file_size {
                bail!(
                    "file grew during multipart upload (expected {}, read >= {})",
                    file_size,
                    total_uploaded
                );
            }
            if part_num > 10_000 {
                bail!("S3 multipart upload exceeded 10,000 parts");
            }
            buf.truncate(filled);
            hasher.update(&buf);
            let part_bytes = Bytes::from(buf);
            let pq = format!(
                "partNumber={}&uploadId={}",
                part_num,
                urlencoding::encode(upload_id)
            );
            let (purl, phost, puri) = self.build_url_and_uri(&self.cfg.bucket, full_key, &pq)?;
            let phash = hex::encode(Sha256::digest(&part_bytes));

            let mut part_etag = None;
            for attempt in 0..MAX_RETRY_ATTEMPTS {
                let mut phdrs = self.sign_headers("PUT", &phost, &puri, &pq, &phash, &[])?;
                phdrs.insert(CONTENT_LENGTH, HeaderValue::from(part_bytes.len()));
                match self
                    .pick_client()
                    .put(&purl)
                    .headers(phdrs)
                    .body(part_bytes.clone())
                    .send()
                    .await
                {
                    Ok(presp) if presp.status().is_success() => {
                        self.record_transport_success();
                        let etag = presp
                            .headers()
                            .get("etag")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_string();
                        part_etag = Some(etag);
                        break;
                    }
                    Ok(presp)
                        if is_retryable_status(presp.status())
                            && attempt + 1 < MAX_RETRY_ATTEMPTS =>
                    {
                        self.record_transport_success();
                        retry_backoff(attempt).await;
                    }
                    Ok(presp) => {
                        self.record_transport_success();
                        let st = presp.status();
                        let txt = presp.text().await.unwrap_or_default();
                        bail!("S3 UploadPart {} failed: {} {}", part_num, st, txt);
                    }
                    Err(_) if attempt + 1 < MAX_RETRY_ATTEMPTS => {
                        self.record_transport_failure();
                        if self.is_circuit_open() {
                            bail!("S3 UploadPart {} aborted: circuit breaker open", part_num);
                        }
                        retry_backoff(attempt).await;
                    }
                    Err(e) => {
                        self.record_transport_failure();
                        return Err(e.into());
                    }
                }
            }
            let etag =
                part_etag.ok_or_else(|| anyhow!("UploadPart {} exhausted retries", part_num))?;
            etags.push((part_num, etag));
            part_num += 1;
        }

        if etags.is_empty() {
            bail!("cannot complete empty multipart upload for {}", full_key);
        }
        if total_uploaded != file_size {
            bail!(
                "file size mismatch during multipart upload (expected {}, uploaded {})",
                file_size,
                total_uploaded
            );
        }

        // CompleteMultipartUpload with XML-escaped ETags, bounded retries, and HTTP 200 XML <Error> check
        let mut body = String::from("<CompleteMultipartUpload>");
        for (pn, etag) in &etags {
            body.push_str(&format!(
                "<Part><PartNumber>{}</PartNumber><ETag>{}</ETag></Part>",
                pn,
                escape_xml(etag)
            ));
        }
        body.push_str("</CompleteMultipartUpload>");
        let cq = format!("uploadId={}", urlencoding::encode(upload_id));
        let (curl, chost, curi) = self.build_url_and_uri(&self.cfg.bucket, full_key, &cq)?;
        let chash = hex::encode(Sha256::digest(body.as_bytes()));

        for attempt in 0..MAX_RETRY_ATTEMPTS {
            let chdrs = self.sign_headers("POST", &chost, &curi, &cq, &chash, &[])?;
            match self
                .pick_client()
                .post(&curl)
                .headers(chdrs)
                .body(body.clone())
                .send()
                .await
            {
                Ok(cresp) if cresp.status().is_success() => {
                    let cxml = match cresp.text().await {
                        Ok(t) => {
                            self.record_transport_success();
                            t
                        }
                        Err(_) if attempt + 1 < MAX_RETRY_ATTEMPTS => {
                            self.record_transport_failure();
                            retry_backoff(attempt).await;
                            continue;
                        }
                        Err(e) => {
                            self.record_transport_failure();
                            return Err(e.into());
                        }
                    };
                    match verify_complete_multipart_xml(&cxml) {
                        Ok(()) => return Ok(hasher.digest()),
                        Err(e) if attempt + 1 < MAX_RETRY_ATTEMPTS => {
                            tracing::warn!(
                                key = %full_key,
                                attempt,
                                error = %e,
                                "S3 CompleteMultipartUpload returned error in 200 OK body; retrying"
                            );
                            retry_backoff(attempt).await;
                        }
                        Err(e) => return Err(e),
                    }
                }
                Ok(cresp)
                    if is_retryable_status(cresp.status()) && attempt + 1 < MAX_RETRY_ATTEMPTS =>
                {
                    self.record_transport_success();
                    retry_backoff(attempt).await;
                }
                Ok(cresp) => {
                    self.record_transport_success();
                    let st = cresp.status();
                    let txt = cresp.text().await.unwrap_or_default();
                    bail!(
                        "S3 CompleteMultipartUpload {} failed: {} {}",
                        full_key,
                        st,
                        txt
                    );
                }
                Err(_) if attempt + 1 < MAX_RETRY_ATTEMPTS => {
                    self.record_transport_failure();
                    if self.is_circuit_open() {
                        bail!("S3 CompleteMultipartUpload {} aborted: circuit breaker open", full_key);
                    }
                    retry_backoff(attempt).await;
                }
                Err(e) => {
                    self.record_transport_failure();
                    return Err(e.into());
                }
            }
        }
        bail!(
            "S3 CompleteMultipartUpload {} exhausted retries",
            full_key
        )
    }

    async fn abort_multipart(&self, full_key: &str, upload_id: &str) -> Result<()> {
        let q = format!("uploadId={}", urlencoding::encode(upload_id));
        let (url, host, uri) = self.build_url_and_uri(&self.cfg.bucket, full_key, &q)?;
        let empty_hash = hex::encode(Sha256::digest(b""));
        for attempt in 0..MAX_RETRY_ATTEMPTS {
            let hdrs = self.sign_headers("DELETE", &host, &uri, &q, &empty_hash, &[])?;
            match self.pick_client().delete(&url).headers(hdrs).send().await {
                Ok(resp)
                    if resp.status().is_success() || resp.status() == StatusCode::NOT_FOUND =>
                {
                    return Ok(());
                }
                Ok(resp)
                    if is_retryable_status(resp.status()) && attempt + 1 < MAX_RETRY_ATTEMPTS =>
                {
                    retry_backoff(attempt).await;
                }
                Ok(resp) => {
                    let st = resp.status();
                    let txt = resp.text().await.unwrap_or_default();
                    bail!("S3 AbortMultipartUpload {} failed: {} {}", full_key, st, txt);
                }
                Err(_) if attempt + 1 < MAX_RETRY_ATTEMPTS => {
                    retry_backoff(attempt).await;
                }
                Err(e) => return Err(e.into()),
            }
        }
        bail!("S3 AbortMultipartUpload {} exhausted retries", full_key)
    }

    pub async fn get_object(&self, vol_id: &str, key: &str) -> Result<Bytes> {
        let full_key = self.scoped_key(key)?;
        self.get_object_striped_auto(vol_id, &self.cfg.bucket, &full_key)
            .await
    }

    /// Fetch an entire S3 object (such as a 64 MiB `.tar` cold pack) with automatic 8 MiB parallel striping:
    /// Probe chunk 0 (`0..8MiB-1`): if the whole object fits in `<= 8 MiB`, returns in 1 single HTTP request;
    /// otherwise parses total size from `Content-Range` and downloads remaining `8 MiB` stripes 8-way concurrently!
    async fn get_object_striped_auto(
        &self,
        vol_id: &str,
        bucket: &str,
        full_key: &str,
    ) -> Result<Bytes> {
        const STRIPE_BYTES: u64 = 8 * 1024 * 1024;
        const MAX_INMEM_OBJECT_BYTES: u64 = 256 * 1024 * 1024;
        let (first, total_opt) = self
            .get_range_with_total(vol_id, bucket, full_key, 0, STRIPE_BYTES - 1)
            .await?;
        let first_len = first.len() as u64;
        let Some(total) = total_opt else {
            // 206 response without parseable Content-Range total: fall back to full un-striped GET
            // so we NEVER silently truncate a multi-stripe object to 8 MiB!
            return self.get_range_raw(vol_id, bucket, full_key, None).await;
        };
        if total > MAX_INMEM_OBJECT_BYTES {
            bail!(
                "in-memory S3 get_object {}/{} size {} exceeds {} byte cap",
                bucket,
                full_key,
                total,
                MAX_INMEM_OBJECT_BYTES
            );
        }
        if total <= first_len {
            if first_len > total {
                return Ok(first.slice(..total as usize));
            }
            return Ok(first);
        }
        let mut ranges = Vec::new();
        let mut cur = first_len;
        while cur < total {
            let chunk = (total - cur).min(STRIPE_BYTES);
            ranges.push((cur, cur + chunk - 1, chunk as usize));
            cur += chunk;
        }
        let mut s = stream::iter(ranges)
            .map(|(start, end, exp_len)| async move {
                let p = self
                    .get_range_raw(vol_id, bucket, full_key, Some((start, end)))
                    .await?;
                if p.len() != exp_len {
                    bail!(
                        "S3 striped GET {}/{} short stripe at {}: got {} bytes, expected {}",
                        bucket,
                        full_key,
                        start,
                        p.len(),
                        exp_len
                    );
                }
                Ok::<Bytes, anyhow::Error>(p)
            })
            .buffered(8);

        let mut out = Vec::with_capacity(total as usize);
        out.extend_from_slice(&first);
        while let Some(part) = s.next().await {
            let p = part?;
            out.extend_from_slice(&p);
        }
        if out.len() as u64 != total {
            bail!(
                "S3 striped GET {}/{} length mismatch: got {}, expected {}",
                bucket,
                full_key,
                out.len(),
                total
            );
        }
        Ok(Bytes::from(out))
    }

    async fn get_range_with_total(
        &self,
        vol_id: &str,
        bucket: &str,
        full_key: &str,
        start: u64,
        end: u64,
    ) -> Result<(Bytes, Option<u64>)> {
        const MAX_INMEM_CAP: usize = 256 * 1024 * 1024;
        let _permits = self.acquire_permits(vol_id).await?;
        let (url, host, uri) = self.build_url_and_uri(bucket, full_key, "")?;

        for attempt in 0..MAX_RETRY_ATTEMPTS {
            let mut headers =
                self.sign_headers("GET", &host, &uri, "", EMPTY_PAYLOAD_SHA256, &[])?;
            headers.insert(
                RANGE,
                HeaderValue::from_str(&format!("bytes={}-{}", start, end))?,
            );
            match self.pick_client().get(&url).headers(headers).send().await {
                Ok(resp) if resp.status().is_success() => {
                    let st = resp.status();
                    let total_from_cr = resp
                        .headers()
                        .get(reqwest::header::CONTENT_RANGE)
                        .and_then(|v| v.to_str().ok())
                        .and_then(|s| s.rsplit('/').next())
                        .and_then(|t| t.trim().parse::<u64>().ok());
                    let max_bytes = if st == StatusCode::PARTIAL_CONTENT {
                        usize::try_from(end.saturating_sub(start).saturating_add(1))
                            .unwrap_or(MAX_INMEM_CAP)
                            .min(MAX_INMEM_CAP)
                    } else {
                        MAX_INMEM_CAP
                    };
                    let bytes = match read_response_bytes_capped(resp, max_bytes).await {
                        Ok(b) => {
                            self.record_transport_success();
                            b
                        }
                        Err(e) if e.is_size_limit => {
                            self.record_transport_success();
                            return Err(e.err);
                        }
                        Err(_) if attempt + 1 < MAX_RETRY_ATTEMPTS => {
                            self.record_transport_failure();
                            if self.is_circuit_open() {
                                bail!("S3 GET {}/{} aborted: circuit breaker open", bucket, full_key);
                            }
                            retry_backoff(attempt).await;
                            continue;
                        }
                        Err(e) => {
                            self.record_transport_failure();
                            return Err(e.err);
                        }
                    };
                    if st == StatusCode::OK {
                        let len = bytes.len() as u64;
                        return Ok((bytes, Some(len)));
                    }
                    return Ok((bytes, total_from_cr));
                }
                Ok(resp) if resp.status() == StatusCode::RANGE_NOT_SATISFIABLE => {
                    self.record_transport_success();
                    return Ok((Bytes::new(), Some(0)));
                }
                Ok(resp)
                    if is_retryable_status(resp.status()) && attempt + 1 < MAX_RETRY_ATTEMPTS =>
                {
                    self.record_transport_success();
                    retry_backoff(attempt).await;
                }
                Ok(resp) => {
                    self.record_transport_success();
                    let st = resp.status();
                    let txt = resp.text().await.unwrap_or_default();
                    bail!("S3 GET {}/{} failed: {} {}", bucket, full_key, st, txt);
                }
                Err(_) if attempt + 1 < MAX_RETRY_ATTEMPTS => {
                    self.record_transport_failure();
                    if self.is_circuit_open() {
                        bail!("S3 GET {}/{} aborted: circuit breaker open", bucket, full_key);
                    }
                    retry_backoff(attempt).await;
                }
                Err(e) => {
                    self.record_transport_failure();
                    return Err(e.into());
                }
            }
        }
        bail!("S3 GET {}/{} exhausted retries", bucket, full_key)
    }

    pub async fn get_range(&self, vol_id: &str, key: &str, offset: u64, len: u64) -> Result<Bytes> {
        let full_key = self.scoped_key(key)?;
        if len == 0 {
            return Ok(Bytes::new());
        }
        let end = offset
            .checked_add(len - 1)
            .ok_or_else(|| anyhow!("S3 range offset+len overflow"))?;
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
        validate_s3_bucket_name(bucket)?;
        let clean_key = validate_external_key(key)?;
        if len == 0 {
            return Ok(Bytes::new());
        }
        let end = offset
            .checked_add(len - 1)
            .ok_or_else(|| anyhow!("external S3 range offset+len overflow"))?;
        if len > 8 * 1024 * 1024 {
            return self
                .get_range_striped(vol_id, bucket, clean_key, offset, len)
                .await;
        }
        self.get_range_raw(vol_id, bucket, clean_key, Some((offset, end)))
            .await
    }

    /// Bounded-memory streaming download directly into a file writer (constant ~16MiB RAM even for 100GiB files).
    /// Returns the streaming XXH3-64 checksum of all downloaded bytes.
    pub async fn download_to_writer<W: Write>(
        &self,
        vol_id: &str,
        external_bucket: Option<&str>,
        key: &str,
        start_offset: u64,
        total_len: u64,
        writer: &mut W,
    ) -> Result<u64> {
        let (bucket, full_key) = match external_bucket {
            Some(b) => {
                validate_s3_bucket_name(b)?;
                let clean = validate_external_key(key)?;
                (b.to_string(), clean.to_string())
            }
            None => (self.cfg.bucket.clone(), self.scoped_key(key)?),
        };
        if total_len == 0 {
            return Ok(xxhash_rust::xxh3::xxh3_64(b""));
        }
        let end_limit = start_offset
            .checked_add(total_len)
            .ok_or_else(|| anyhow!("streaming download range overflow"))?;

        let mut chunks = Vec::new();
        let mut cur = start_offset;
        while cur < end_limit {
            let chunk = (end_limit - cur).min(STREAM_CHUNK_BYTES);
            chunks.push((cur, cur + chunk - 1, chunk as usize));
            cur += chunk;
        }

        // Preserve exact chunk order with bounded concurrency of 4 (<= 16 MiB in flight)
        let mut s = stream::iter(chunks)
            .map(|(start, end, exp_len)| {
                let b = bucket.clone();
                let k = full_key.clone();
                let vid = vol_id.to_string();
                async move {
                    let bytes = self.get_range_raw(&vid, &b, &k, Some((start, end))).await?;
                    if bytes.len() != exp_len {
                        bail!(
                            "S3 streaming download {}/{} short chunk at {}: got {} bytes, expected {}",
                            b,
                            k,
                            start,
                            bytes.len(),
                            exp_len
                        );
                    }
                    Ok::<Bytes, anyhow::Error>(bytes)
                }
            })
            .buffered(4);

        let mut hasher = xxhash_rust::xxh3::Xxh3::new();
        let mut written_total = 0u64;
        while let Some(res) = s.next().await {
            let bytes = res?;
            hasher.update(&bytes);
            writer.write_all(&bytes)?;
            written_total = written_total.saturating_add(bytes.len() as u64);
        }
        if written_total != total_len {
            bail!(
                "S3 streaming download {}/{} length mismatch: got {}, expected {}",
                bucket,
                full_key,
                written_total,
                total_len
            );
        }
        Ok(hasher.digest())
    }

    async fn get_range_striped(
        &self,
        vol_id: &str,
        bucket: &str,
        key: &str,
        offset: u64,
        len: u64,
    ) -> Result<Bytes> {
        if len > MAX_INMEM_STRIPED_READ {
            bail!(
                "in-memory striped S3 read {} exceeds {} byte cap; use streaming download",
                len,
                MAX_INMEM_STRIPED_READ
            );
        }
        let limit = offset
            .checked_add(len)
            .ok_or_else(|| anyhow!("striped range overflow"))?;
        let mut ranges = Vec::new();
        let mut cur = offset;
        while cur < limit {
            let chunk = (limit - cur).min(STREAM_CHUNK_BYTES);
            ranges.push((cur, cur + chunk - 1, chunk as usize));
            cur += chunk;
        }
        let mut s = stream::iter(ranges)
            .map(|(start, end, exp_len)| async move {
                let p = self
                    .get_range_raw(vol_id, bucket, key, Some((start, end)))
                    .await?;
                if p.len() != exp_len {
                    bail!(
                        "S3 striped range GET {}/{} short stripe at {}: got {} bytes, expected {}",
                        bucket,
                        key,
                        start,
                        p.len(),
                        exp_len
                    );
                }
                Ok::<Bytes, anyhow::Error>(p)
            })
            .buffered(4);

        let mut out = Vec::with_capacity(len as usize);
        while let Some(part) = s.next().await {
            let p = part?;
            out.extend_from_slice(&p);
        }
        if out.len() as u64 != len {
            bail!(
                "S3 striped range GET {}/{} length mismatch: got {}, expected {}",
                bucket,
                key,
                out.len(),
                len
            );
        }
        Ok(Bytes::from(out))
    }

    /// Zero-copy progressive Range GET streaming directly into `sink` (e.g. a pre-faulted `8 MiB` slab).
    ///
    /// Uses the multi-IP HTTP/1.1 keep-alive direct-to-slab fast path for `http://` path-style endpoints
    /// (zero intermediate `Bytes`/`Vec` allocations or `hyper` chunk copies) and falls back seamlessly to
    /// `reqwest` `resp.chunk()` streaming for `https://`, virtual-hosted endpoints, or chunked responses.
    /// On mid-stream disconnects, resumes strictly from `offset + written` so already-published bytes are
    /// never overwritten.
    pub async fn stream_range_into<S: RangeStreamSink>(
        &self,
        vol_id: &str,
        key: &str,
        offset: u64,
        len: u64,
        sink: &mut S,
    ) -> Result<usize> {
        let full_key = self.scoped_key(key)?;
        if len == 0 {
            return Ok(0);
        }
        let want_usize = usize::try_from(len).map_err(|_| anyhow!("stream_range len overflow"))?;
        if want_usize > sink.capacity() {
            bail!(
                "stream_range_into len {} exceeds sink capacity {}",
                want_usize,
                sink.capacity()
            );
        }
        let end = offset
            .checked_add(len - 1)
            .ok_or_else(|| anyhow!("S3 range offset+len overflow"))?;
        let _permits = self.acquire_permits(vol_id).await?;
        let (url, host, uri) = self.build_url_and_uri(&self.cfg.bucket, &full_key, "")?;
        let mut total_written = 0usize;
        let mut last_published = 0usize;

        if let Some(ref pool) = self.http1_pool {
            let mut use_fallback = false;
            for attempt in 0..MAX_RETRY_ATTEMPTS {
                let cur_start = offset + total_written as u64;
                if cur_start > end {
                    break;
                }
                match self
                    .http1_stream_range_once(
                        pool,
                        &self.cfg.bucket,
                        &full_key,
                        &host,
                        &uri,
                        cur_start,
                        end,
                        sink,
                        &mut total_written,
                        &mut last_published,
                    )
                    .await
                {
                    Http1Outcome::Done => {
                        self.record_transport_success();
                        return Ok(total_written);
                    }
                    Http1Outcome::FallbackReqwest => {
                        use_fallback = true;
                        break;
                    }
                    Http1Outcome::Fatal(msg) => {
                        self.record_transport_success();
                        bail!("{}", msg);
                    }
                    Http1Outcome::Retryable(msg) => {
                        if attempt + 1 >= MAX_RETRY_ATTEMPTS || self.is_circuit_open() {
                            bail!("S3 GET {}/{} failed: {}", self.cfg.bucket, full_key, msg);
                        }
                        retry_backoff(attempt).await;
                    }
                }
            }
            if !use_fallback {
                bail!(
                    "S3 GET {}/{} exhausted retries",
                    self.cfg.bucket,
                    full_key
                );
            }
        }

        // Reqwest chunked streaming path (HTTPS / custom CA / virtual-hosted / chunked encoding fallback)
        self.reqwest_stream_range_into(
            &self.cfg.bucket,
            &full_key,
            &url,
            &host,
            &uri,
            offset,
            end,
            sink,
            &mut total_written,
            &mut last_published,
        )
        .await?;
        Ok(total_written)
    }

    #[allow(clippy::too_many_arguments)]
    async fn http1_stream_range_once<S: RangeStreamSink>(
        &self,
        pool: &Http1Pool,
        bucket: &str,
        full_key: &str,
        host: &str,
        uri: &str,
        cur_start: u64,
        end: u64,
        sink: &mut S,
        total_written: &mut usize,
        last_published: &mut usize,
    ) -> Http1Outcome {
        let req_bytes = self.build_http1_get_request(host, uri, Some((cur_start, end)));
        let expected_rem = (end.saturating_sub(cur_start).saturating_add(1)) as usize;

        // Allow 1 immediate transparent retry if a pooled idle keep-alive socket was closed by server
        for stale_try in 0..2 {
            let force_fresh = stale_try > 0;
            // Enforce total request deadline across write + headers + body (prevents slow-loris hangs)
            let deadline = tokio::time::Instant::now() + pool.io_timeout;
            let (addr, mut stream, reused) = match pool.acquire_conn(force_fresh).await {
                Ok(c) => c,
                Err(e) => {
                    self.record_transport_failure();
                    return Http1Outcome::Retryable(e.to_string());
                }
            };

            match tokio::time::timeout_at(deadline, stream.write_all(&req_bytes)).await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    if reused && stale_try == 0 {
                        continue;
                    }
                    self.record_transport_failure();
                    return Http1Outcome::Retryable(format!("write error: {}", e));
                }
                Err(_) => {
                    if reused && stale_try == 0 {
                        continue;
                    }
                    self.record_transport_failure();
                    return Http1Outcome::Retryable("write timeout".to_string());
                }
            }

            // Read HTTP/1.1 response header into stack buffer
            let mut hdr_buf = [0u8; HTTP1_MAX_HDR_BYTES];
            let mut hdr_len = 0usize;
            let mut hdr_end_opt = None;
            while hdr_len < hdr_buf.len() {
                let n = match tokio::time::timeout_at(
                    deadline,
                    stream.read(&mut hdr_buf[hdr_len..]),
                )
                .await
                {
                    Ok(Ok(n)) => n,
                    Ok(Err(e)) => {
                        if reused && hdr_len == 0 && stale_try == 0 {
                            hdr_end_opt = None;
                            hdr_len = usize::MAX; // sentinel for stale-retry
                            break;
                        }
                        self.record_transport_failure();
                        return Http1Outcome::Retryable(format!("header read error: {}", e));
                    }
                    Err(_) => {
                        if reused && hdr_len == 0 && stale_try == 0 {
                            hdr_len = usize::MAX;
                            break;
                        }
                        self.record_transport_failure();
                        return Http1Outcome::Retryable("header read timeout".to_string());
                    }
                };
                if n == 0 {
                    if reused && hdr_len == 0 && stale_try == 0 {
                        hdr_len = usize::MAX;
                        break;
                    }
                    self.record_transport_failure();
                    return Http1Outcome::Retryable("EOF before HTTP response headers".to_string());
                }
                let scan_from = hdr_len.saturating_sub(3);
                hdr_len += n;
                if let Some(pos) = find_header_end(&hdr_buf[scan_from..hdr_len]) {
                    hdr_end_opt = Some(scan_from + pos + 4);
                    break;
                }
            }
            if hdr_len == usize::MAX {
                continue;
            }
            let Some(body_start) = hdr_end_opt else {
                return Http1Outcome::FallbackReqwest;
            };
            let Ok(parsed) = parse_http1_headers(&hdr_buf[..body_start - 4]) else {
                return Http1Outcome::FallbackReqwest;
            };

            let status = parsed.status;
            if (300..=399).contains(&status) {
                return Http1Outcome::FallbackReqwest;
            }
            if status != 206 && status != 200 {
                if status == 429 || status == 408 || (500..=599).contains(&status) {
                    return Http1Outcome::Retryable(format!("HTTP {}", status));
                }
                return Http1Outcome::Fatal(format!(
                    "S3 GET {}/{} failed: HTTP {}",
                    bucket, full_key, status
                ));
            }
            if status != 206 && !(status == 200 && cur_start == 0) {
                return Http1Outcome::Fatal(format!(
                    "S3 Range GET {}/{} returned unexpected status {}",
                    bucket, full_key, status
                ));
            }
            if status == 206 {
                if let Some(cr_start) = parsed.content_range_start {
                    if cr_start != cur_start {
                        return Http1Outcome::Fatal(format!(
                            "S3 Range GET {}/{} Content-Range start {} != requested {}",
                            bucket, full_key, cr_start, cur_start
                        ));
                    }
                }
            }
            if parsed.chunked {
                return Http1Outcome::FallbackReqwest;
            }
            let Some(cl_u64) = parsed.content_length else {
                return Http1Outcome::FallbackReqwest;
            };
            let Ok(cl) = usize::try_from(cl_u64) else {
                return Http1Outcome::Fatal(format!(
                    "S3 Range GET {}/{} invalid Content-Length {}",
                    bucket, full_key, cl_u64
                ));
            };
            if cl > expected_rem {
                return Http1Outcome::Fatal(format!(
                    "S3 Range GET {}/{} returned {} bytes > expected {}",
                    bucket, full_key, cl, expected_rem
                ));
            }

            // Copy any body bytes already read alongside headers
            let extra = &hdr_buf[body_start..hdr_len];
            let extra_copy = extra.len().min(cl);
            let extra_overflow = extra.len() > cl;
            if extra_copy > 0 {
                let dst = unsafe { sink.slice_mut_from(*total_written) };
                if dst.len() < extra_copy {
                    return Http1Outcome::Fatal("sink capacity exceeded".to_string());
                }
                dst[..extra_copy].copy_from_slice(&extra[..extra_copy]);
                *total_written += extra_copy;
            }

            let mut body_read = extra_copy;
            if *total_written - *last_published >= STREAM_PUBLISH_STEP || body_read == cl {
                sink.publish(*total_written);
                *last_published = *total_written;
            }

            // Stream remaining body bytes directly from kernel TCP socket into pre-faulted slab!
            while body_read < cl {
                let rem = cl - body_read;
                let dst = unsafe { sink.slice_mut_from(*total_written) };
                let to_read = rem.min(dst.len());
                if to_read == 0 {
                    return Http1Outcome::Fatal("sink capacity exceeded mid-stream".to_string());
                }
                match tokio::time::timeout_at(deadline, stream.read(&mut dst[..to_read])).await {
                    Ok(Ok(0)) => {
                        if *total_written > *last_published {
                            sink.publish(*total_written);
                            *last_published = *total_written;
                        }
                        self.record_transport_failure();
                        return Http1Outcome::Retryable(format!(
                            "premature EOF after {}/{} bytes",
                            body_read, cl
                        ));
                    }
                    Ok(Ok(n)) => {
                        body_read += n;
                        *total_written += n;
                        if *total_written - *last_published >= STREAM_PUBLISH_STEP
                            || body_read == cl
                        {
                            sink.publish(*total_written);
                            *last_published = *total_written;
                        }
                    }
                    Ok(Err(e)) => {
                        if *total_written > *last_published {
                            sink.publish(*total_written);
                            *last_published = *total_written;
                        }
                        self.record_transport_failure();
                        return Http1Outcome::Retryable(format!("body read error: {}", e));
                    }
                    Err(_) => {
                        if *total_written > *last_published {
                            sink.publish(*total_written);
                            *last_published = *total_written;
                        }
                        self.record_transport_failure();
                        return Http1Outcome::Retryable("body read timeout".to_string());
                    }
                }
            }

            if !parsed.conn_close && !extra_overflow {
                pool.release_conn(addr, stream);
            }
            return Http1Outcome::Done;
        }

        Http1Outcome::Retryable("stale keep-alive retries exhausted".to_string())
    }

    #[allow(clippy::too_many_arguments)]
    async fn reqwest_stream_range_into<S: RangeStreamSink>(
        &self,
        bucket: &str,
        full_key: &str,
        url: &str,
        host: &str,
        uri: &str,
        offset: u64,
        end: u64,
        sink: &mut S,
        total_written: &mut usize,
        last_published: &mut usize,
    ) -> Result<()> {
        for attempt in 0..MAX_RETRY_ATTEMPTS {
            let cur_start = offset + *total_written as u64;
            if cur_start > end {
                return Ok(());
            }
            let expected_rem = (end.saturating_sub(cur_start).saturating_add(1)) as usize;
            let mut headers =
                self.sign_headers("GET", host, uri, "", EMPTY_PAYLOAD_SHA256, &[])?;
            headers.insert(
                RANGE,
                HeaderValue::from_str(&format!("bytes={}-{}", cur_start, end))?,
            );

            match self.pick_client().get(url).headers(headers).send().await {
                Ok(mut resp) if resp.status().is_success() => {
                    let st = resp.status();
                    if st != StatusCode::PARTIAL_CONTENT && !(st == StatusCode::OK && cur_start == 0)
                    {
                        bail!(
                            "S3 Range GET {}/{} returned unexpected status {}",
                            bucket,
                            full_key,
                            st
                        );
                    }
                    if st == StatusCode::PARTIAL_CONTENT {
                        if let Some(cr_hdr) = resp
                            .headers()
                            .get(reqwest::header::CONTENT_RANGE)
                            .and_then(|v| v.to_str().ok())
                        {
                            if let Some(cr_start) = parse_content_range_start(cr_hdr) {
                                if cr_start != cur_start {
                                    bail!(
                                        "S3 Range GET {}/{} Content-Range start {} != requested {}",
                                        bucket,
                                        full_key,
                                        cr_start,
                                        cur_start
                                    );
                                }
                            }
                        }
                    }
                    let mut read_this_attempt = 0usize;
                    let mut stream_err = None;
                    while let Some(chunk_res) = resp.chunk().await.transpose() {
                        match chunk_res {
                            Ok(chunk) => {
                                if read_this_attempt + chunk.len() > expected_rem {
                                    bail!(
                                        "S3 Range GET {}/{} returned {} bytes > expected {}",
                                        bucket,
                                        full_key,
                                        read_this_attempt + chunk.len(),
                                        expected_rem
                                    );
                                }
                                let dst = unsafe { sink.slice_mut_from(*total_written) };
                                dst[..chunk.len()].copy_from_slice(&chunk);
                                read_this_attempt += chunk.len();
                                *total_written += chunk.len();
                                if *total_written - *last_published >= STREAM_PUBLISH_STEP {
                                    sink.publish(*total_written);
                                    *last_published = *total_written;
                                }
                            }
                            Err(e) => {
                                stream_err = Some(e);
                                break;
                            }
                        }
                    }
                    if *total_written > *last_published {
                        sink.publish(*total_written);
                        *last_published = *total_written;
                    }
                    if let Some(e) = stream_err {
                        self.record_transport_failure();
                        if attempt + 1 < MAX_RETRY_ATTEMPTS && !self.is_circuit_open() {
                            retry_backoff(attempt).await;
                            continue;
                        }
                        return Err(e.into());
                    }
                    self.record_transport_success();
                    return Ok(());
                }
                Ok(resp)
                    if is_retryable_status(resp.status()) && attempt + 1 < MAX_RETRY_ATTEMPTS =>
                {
                    self.record_transport_success();
                    retry_backoff(attempt).await;
                }
                Ok(resp) => {
                    self.record_transport_success();
                    let st = resp.status();
                    let txt = resp.text().await.unwrap_or_default();
                    bail!("S3 GET {}/{} failed: {} {}", bucket, full_key, st, txt);
                }
                Err(_) if attempt + 1 < MAX_RETRY_ATTEMPTS => {
                    self.record_transport_failure();
                    if self.is_circuit_open() {
                        bail!("S3 GET {}/{} aborted: circuit breaker open", bucket, full_key);
                    }
                    retry_backoff(attempt).await;
                }
                Err(e) => {
                    self.record_transport_failure();
                    return Err(e.into());
                }
            }
        }
        bail!("S3 GET {}/{} exhausted retries", bucket, full_key)
    }

    async fn get_range_raw(
        &self,
        vol_id: &str,
        bucket: &str,
        full_key: &str,
        range: Option<(u64, u64)>,
    ) -> Result<Bytes> {
        let _permits = self.acquire_permits(vol_id).await?;
        let (url, host, uri) = self.build_url_and_uri(bucket, full_key, "")?;
        let expected_len = range.map(|(s, e)| e.saturating_sub(s).saturating_add(1));

        // Fast multi-IP HTTP/1.1 direct-to-Vec path for bounded Range GETs on plain `http://`
        if let (Some(ref pool), Some((start, end)), Some(exp_u64)) =
            (&self.http1_pool, range, expected_len)
        {
            if let Ok(exp) = usize::try_from(exp_u64) {
                if exp <= MAX_INMEM_STRIPED_READ as usize {
                    struct VecRangeSink {
                        buf: Vec<u8>,
                    }
                    impl RangeStreamSink for VecRangeSink {
                        fn capacity(&self) -> usize {
                            self.buf.len()
                        }
                        unsafe fn slice_mut_from(&mut self, offset: usize) -> &mut [u8] {
                            &mut self.buf[offset..]
                        }
                        fn publish(&self, _new_filled: usize) {}
                    }

                    let mut sink = VecRangeSink { buf: vec![0u8; exp] };
                    let mut total_written = 0usize;
                    let mut last_published = 0usize;
                    let mut fell_back = false;
                    for attempt in 0..MAX_RETRY_ATTEMPTS {
                        let cur_start = start + total_written as u64;
                        if cur_start > end {
                            break;
                        }
                        match self
                            .http1_stream_range_once(
                                pool,
                                bucket,
                                full_key,
                                &host,
                                &uri,
                                cur_start,
                                end,
                                &mut sink,
                                &mut total_written,
                                &mut last_published,
                            )
                            .await
                        {
                            Http1Outcome::Done => {
                                self.record_transport_success();
                                sink.buf.truncate(total_written);
                                return Ok(Bytes::from(sink.buf));
                            }
                            Http1Outcome::FallbackReqwest => {
                                fell_back = true;
                                break;
                            }
                            Http1Outcome::Fatal(msg) => {
                                self.record_transport_success();
                                bail!("{}", msg);
                            }
                            Http1Outcome::Retryable(msg) => {
                                if attempt + 1 >= MAX_RETRY_ATTEMPTS || self.is_circuit_open() {
                                    bail!("S3 GET {}/{} failed: {}", bucket, full_key, msg);
                                }
                                retry_backoff(attempt).await;
                            }
                        }
                    }
                    if !fell_back {
                        bail!("S3 GET {}/{} exhausted retries", bucket, full_key);
                    }
                }
            }
        }

        for attempt in 0..MAX_RETRY_ATTEMPTS {
            let mut headers =
                self.sign_headers("GET", &host, &uri, "", EMPTY_PAYLOAD_SHA256, &[])?;
            if let Some((start, end)) = range {
                headers.insert(
                    RANGE,
                    HeaderValue::from_str(&format!("bytes={}-{}", start, end))?,
                );
            }
            match self.pick_client().get(&url).headers(headers).send().await {
                Ok(resp) if resp.status().is_success() => {
                    let st = resp.status();
                    if let Some((start, _)) = range {
                        if st != StatusCode::PARTIAL_CONTENT {
                            // Only tolerate 200 OK if request started at 0 and returned <= expected_len
                            if !(st == StatusCode::OK && start == 0) {
                                bail!(
                                    "S3 Range GET {}/{} returned unexpected status {}",
                                    bucket,
                                    full_key,
                                    st
                                );
                            }
                        }
                    }
                    let cap_limit = expected_len
                        .and_then(|v| usize::try_from(v).ok())
                        .unwrap_or(256 * 1024 * 1024)
                        .min(256 * 1024 * 1024);
                    let bytes = match read_response_bytes_capped(resp, cap_limit).await {
                        Ok(b) => b,
                        Err(e) if e.is_size_limit => {
                            self.record_transport_success();
                            return Err(e.err);
                        }
                        Err(_) if attempt + 1 < MAX_RETRY_ATTEMPTS => {
                            self.record_transport_failure();
                            if self.is_circuit_open() {
                                bail!("S3 GET {}/{} aborted: circuit breaker open", bucket, full_key);
                            }
                            retry_backoff(attempt).await;
                            continue;
                        }
                        Err(e) => {
                            self.record_transport_failure();
                            return Err(e.err);
                        }
                    };
                    if let Some(exp) = expected_len {
                        if (bytes.len() as u64) > exp {
                            bail!(
                                "S3 Range GET {}/{} returned {} bytes > expected {}",
                                bucket,
                                full_key,
                                bytes.len(),
                                exp
                            );
                        }
                    }
                    self.record_transport_success();
                    return Ok(bytes);
                }
                Ok(resp)
                    if is_retryable_status(resp.status()) && attempt + 1 < MAX_RETRY_ATTEMPTS =>
                {
                    self.record_transport_success();
                    retry_backoff(attempt).await;
                }
                Ok(resp) => {
                    self.record_transport_success();
                    let st = resp.status();
                    let txt = resp.text().await.unwrap_or_default();
                    bail!("S3 GET {}/{} failed: {} {}", bucket, full_key, st, txt);
                }
                Err(_) if attempt + 1 < MAX_RETRY_ATTEMPTS => {
                    self.record_transport_failure();
                    if self.is_circuit_open() {
                        bail!("S3 GET {}/{} aborted: circuit breaker open", bucket, full_key);
                    }
                    retry_backoff(attempt).await;
                }
                Err(e) => {
                    self.record_transport_failure();
                    return Err(e.into());
                }
            }
        }
        bail!("S3 GET {}/{} exhausted retries", bucket, full_key)
    }

    pub async fn delete_object(&self, key: &str) -> Result<()> {
        self.check_circuit()?;
        let full_key = self.scoped_key(key)?;
        let (url, host, uri) = self.build_url_and_uri(&self.cfg.bucket, &full_key, "")?;
        let empty_hash = hex::encode(Sha256::digest(b""));

        for attempt in 0..MAX_RETRY_ATTEMPTS {
            let headers = self.sign_headers("DELETE", &host, &uri, "", &empty_hash, &[])?;
            match self
                .pick_client()
                .delete(&url)
                .headers(headers)
                .send()
                .await
            {
                Ok(resp)
                    if resp.status().is_success() || resp.status() == StatusCode::NOT_FOUND =>
                {
                    self.record_transport_success();
                    return Ok(());
                }
                Ok(resp)
                    if is_retryable_status(resp.status()) && attempt + 1 < MAX_RETRY_ATTEMPTS =>
                {
                    self.record_transport_success();
                    retry_backoff(attempt).await;
                }
                Ok(resp) => {
                    self.record_transport_success();
                    let st = resp.status();
                    let txt = resp.text().await.unwrap_or_default();
                    bail!("S3 DELETE {} failed: {} {}", full_key, st, txt);
                }
                Err(_) if attempt + 1 < MAX_RETRY_ATTEMPTS => {
                    self.record_transport_failure();
                    if self.is_circuit_open() {
                        bail!("S3 DELETE {} aborted: circuit breaker open", full_key);
                    }
                    retry_backoff(attempt).await;
                }
                Err(e) => {
                    self.record_transport_failure();
                    return Err(e.into());
                }
            }
        }
        bail!("S3 DELETE {} exhausted retries", full_key)
    }

    /// List objects under a prefix (supports external buckets for `arcctl import-s3`)
    pub async fn list_objects(&self, bucket: &str, prefix: &str) -> Result<Vec<S3ObjectInfo>> {
        self.check_circuit()?;
        validate_s3_bucket_name(bucket)?;
        let mut results = Vec::new();
        let mut token: Option<String> = None;
        let mut seen_tokens: std::collections::HashSet<String> = std::collections::HashSet::new();
        let mut pages = 0usize;

        loop {
            pages += 1;
            if pages > MAX_LIST_PAGES {
                bail!("S3 ListObjectsV2 {}/{} exceeded page limit", bucket, prefix);
            }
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

            let (url, host, uri) = self.build_url_and_uri(bucket, "", &query)?;
            let empty_hash = hex::encode(Sha256::digest(b""));
            let mut xml_opt = None;
            for attempt in 0..MAX_RETRY_ATTEMPTS {
                let headers = self.sign_headers("GET", &host, &uri, &query, &empty_hash, &[])?;
                match self.pick_client().get(&url).headers(headers).send().await {
                    Ok(resp) if resp.status().is_success() => match resp.text().await {
                        Ok(txt) => {
                            self.record_transport_success();
                            xml_opt = Some(txt);
                            break;
                        }
                        Err(_) if attempt + 1 < MAX_RETRY_ATTEMPTS => {
                            self.record_transport_failure();
                            if self.is_circuit_open() {
                                bail!("S3 ListObjectsV2 {}/{} aborted: circuit breaker open", bucket, prefix);
                            }
                            retry_backoff(attempt).await;
                        }
                        Err(e) => {
                            self.record_transport_failure();
                            return Err(e.into());
                        }
                    },
                    Ok(resp)
                        if is_retryable_status(resp.status())
                            && attempt + 1 < MAX_RETRY_ATTEMPTS =>
                    {
                        self.record_transport_success();
                        retry_backoff(attempt).await;
                    }
                    Ok(resp) => {
                        self.record_transport_success();
                        let st = resp.status();
                        let txt = resp.text().await.unwrap_or_default();
                        bail!(
                            "S3 ListObjectsV2 {}/{} failed: {} {}",
                            bucket,
                            prefix,
                            st,
                            txt
                        );
                    }
                    Err(_) if attempt + 1 < MAX_RETRY_ATTEMPTS => {
                        self.record_transport_failure();
                        if self.is_circuit_open() {
                            bail!("S3 ListObjectsV2 {}/{} aborted: circuit breaker open", bucket, prefix);
                        }
                        retry_backoff(attempt).await;
                    }
                    Err(e) => {
                        self.record_transport_failure();
                        return Err(e.into());
                    }
                }
            }
            let xml = xml_opt.ok_or_else(|| anyhow!("S3 ListObjectsV2 exhausted retries"))?;
            let (batch, next_token) = parse_list_v2_xml(&xml)?;
            results.extend(batch);
            match next_token {
                Some(t) if !t.is_empty() => {
                    if !seen_tokens.insert(t.clone()) {
                        bail!(
                            "S3 ListObjectsV2 {}/{} returned repeated continuation token",
                            bucket,
                            prefix
                        );
                    }
                    token = Some(t);
                }
                _ => break,
            }
        }
        Ok(results)
    }

    /// Delete all ArcIO-managed objects under a volume prefix (used when .vol_trash expires)
    pub async fn delete_volume_prefix(&self, vol_id: &str) -> Result<usize> {
        validate_vol_id(vol_id)?;
        let prefix = self.scoped_key(&format!("volumes/{}/", vol_id))?;
        let objs = self.list_objects(&self.cfg.bucket, &prefix).await?;
        let mut count = 0;
        for o in objs {
            if !o.key.starts_with(&prefix) {
                bail!(
                    "S3 ListObjectsV2 returned out-of-scope key '{}' for prefix '{}'",
                    o.key,
                    prefix
                );
            }
            self.delete_object(&o.key).await?;
            count += 1;
        }
        self.remove_volume_sem(vol_id);
        Ok(count)
    }
}

fn is_retryable_status(st: StatusCode) -> bool {
    st == StatusCode::TOO_MANY_REQUESTS || st == StatusCode::REQUEST_TIMEOUT || st.is_server_error()
}

async fn retry_backoff(attempt: usize) {
    let ms = match attempt {
        0 => 200,
        1 => 600,
        _ => 1500,
    };
    tokio::time::sleep(Duration::from_millis(ms)).await;
}

fn escape_xml(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

fn hmac_sha256_arr(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC accepts any key length");
    mac.update(data);
    let bytes = mac.finalize().into_bytes();
    let mut out = [0u8; 32];
    out.copy_from_slice(&bytes);
    out
}

struct CappedReadError {
    err: anyhow::Error,
    is_size_limit: bool,
}

async fn read_response_bytes_capped(
    mut resp: reqwest::Response,
    max_bytes: usize,
) -> std::result::Result<Bytes, CappedReadError> {
    if let Some(cl) = resp.content_length() {
        if cl > max_bytes as u64 {
            return Err(CappedReadError {
                err: anyhow!(
                    "S3 response Content-Length {} exceeds {} byte cap",
                    cl,
                    max_bytes
                ),
                is_size_limit: true,
            });
        }
    }
    let init_cap = resp
        .content_length()
        .and_then(|cl| usize::try_from(cl).ok())
        .unwrap_or(0)
        .min(max_bytes)
        .min(8 * 1024 * 1024);
    let mut out = Vec::with_capacity(init_cap);
    while let Some(chunk) = resp.chunk().await.map_err(|e| CappedReadError {
        err: e.into(),
        is_size_limit: false,
    })? {
        if out.len().saturating_add(chunk.len()) > max_bytes {
            return Err(CappedReadError {
                err: anyhow!("S3 response body exceeded {} byte cap", max_bytes),
                is_size_limit: true,
            });
        }
        out.extend_from_slice(&chunk);
    }
    Ok(Bytes::from(out))
}

fn validate_external_key(key: &str) -> Result<&str> {
    let trimmed = key.trim_start_matches('/');
    if trimmed.is_empty()
        || trimmed.bytes().any(|b| b == 0 || b < 0x20 || b == 0x7f)
        || trimmed.split('/').any(|seg| seg == "." || seg == "..")
    {
        bail!("invalid external S3 object key: '{}'", key);
    }
    Ok(trimmed)
}

fn parse_content_range_start(val: &str) -> Option<u64> {
    let rest = val.trim().strip_prefix("bytes ")?;
    let range_part = rest.split('/').next()?.trim();
    let start_str = range_part.split('-').next()?.trim();
    start_str.parse::<u64>().ok()
}

fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

struct ParsedHttp1Headers {
    status: u16,
    content_length: Option<u64>,
    content_range_start: Option<u64>,
    chunked: bool,
    conn_close: bool,
}

fn parse_http1_headers(raw: &[u8]) -> Result<ParsedHttp1Headers> {
    let text = std::str::from_utf8(raw)?;
    let mut lines = text.split("\r\n");
    let status_line = lines
        .next()
        .ok_or_else(|| anyhow!("empty HTTP status line"))?;
    let mut parts = status_line.split_whitespace();
    let version = parts
        .next()
        .ok_or_else(|| anyhow!("missing HTTP version"))?;
    let is_http10 = version.eq_ignore_ascii_case("HTTP/1.0");
    let is_http11 = version.eq_ignore_ascii_case("HTTP/1.1");
    if !is_http10 && !is_http11 {
        bail!("unsupported HTTP version: {}", version);
    }
    let status: u16 = parts
        .next()
        .ok_or_else(|| anyhow!("missing HTTP status code"))?
        .parse()?;
    let mut conn_close = is_http10;
    let mut saw_close = false;
    let mut content_length: Option<u64> = None;
    let mut content_range_start: Option<u64> = None;
    let mut chunked = false;

    for line in lines {
        if let Some((name, val)) = line.split_once(':') {
            let v = val.trim();
            if name.eq_ignore_ascii_case("content-length") {
                let parsed_cl = v
                    .parse::<u64>()
                    .map_err(|_| anyhow!("malformed Content-Length header"))?;
                if let Some(prev) = content_length {
                    if prev != parsed_cl {
                        bail!("conflicting duplicate Content-Length headers");
                    }
                }
                content_length = Some(parsed_cl);
            } else if name.eq_ignore_ascii_case("content-range") {
                content_range_start = parse_content_range_start(v);
            } else if name.eq_ignore_ascii_case("transfer-encoding") {
                if !v.is_empty() {
                    chunked = true;
                }
            } else if name.eq_ignore_ascii_case("connection") {
                for tok in v.split(',') {
                    let t = tok.trim();
                    if t.eq_ignore_ascii_case("close") {
                        saw_close = true;
                        conn_close = true;
                    } else if t.eq_ignore_ascii_case("keep-alive") && !saw_close {
                        conn_close = false;
                    }
                }
            }
        }
    }
    Ok(ParsedHttp1Headers {
        status,
        content_length,
        content_range_start,
        chunked,
        conn_close,
    })
}

fn encode_s3_key(key: &str) -> String {
    key.split('/')
        .map(|seg| urlencoding::encode(seg).into_owned())
        .collect::<Vec<_>>()
        .join("/")
}

fn extract_xml_tag_strict(xml: &str, tag: &str) -> Result<Option<String>> {
    let mut reader = Reader::from_str(xml);
    let mut in_tag = false;
    let mut buf = String::new();
    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => {
                if e.local_name().as_ref() == tag.as_bytes() {
                    in_tag = true;
                    buf.clear();
                }
            }
            Ok(Event::Text(t)) if in_tag => {
                let txt = t
                    .unescape()
                    .map_err(|e| anyhow!("XML unescape error: {}", e))?;
                buf.push_str(&txt);
            }
            Ok(Event::CData(c)) if in_tag => {
                buf.push_str(&String::from_utf8_lossy(c.as_ref()));
            }
            Ok(Event::End(e)) if in_tag && e.local_name().as_ref() == tag.as_bytes() => {
                return Ok(Some(buf));
            }
            Ok(Event::Eof) => break,
            Err(e) => bail!("malformed S3 XML: {}", e),
            _ => {}
        }
    }
    if in_tag {
        bail!("truncated S3 XML: missing closing </{}> tag", tag);
    }
    Ok(None)
}

/// Per S3 spec, `CompleteMultipartUpload` may return HTTP 200 OK with an XML `<Error>` payload.
/// Verify `<CompleteMultipartUploadResult>` is present and `<Error>` is absent.
fn verify_complete_multipart_xml(xml: &str) -> Result<()> {
    let mut reader = Reader::from_str(xml);
    let mut saw_result = false;
    let mut in_error = false;
    let mut cur_tag = String::new();
    let mut err_code = String::new();
    let mut err_msg = String::new();

    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => {
                let name = String::from_utf8_lossy(e.local_name().as_ref()).to_string();
                if name == "Error" {
                    in_error = true;
                } else if name == "CompleteMultipartUploadResult" {
                    saw_result = true;
                }
                cur_tag = name;
            }
            Ok(Event::Text(t)) if in_error => {
                let txt = t
                    .unescape()
                    .map_err(|e| anyhow!("XML unescape error: {}", e))?;
                match cur_tag.as_str() {
                    "Code" => err_code.push_str(&txt),
                    "Message" => err_msg.push_str(&txt),
                    _ => {}
                }
            }
            Ok(Event::CData(c)) if in_error => {
                let txt = String::from_utf8_lossy(c.as_ref());
                match cur_tag.as_str() {
                    "Code" => err_code.push_str(&txt),
                    "Message" => err_msg.push_str(&txt),
                    _ => {}
                }
            }
            Ok(Event::End(_)) => {
                cur_tag.clear();
            }
            Ok(Event::Eof) => break,
            Err(e) => bail!("malformed S3 CompleteMultipartUpload XML: {}", e),
            _ => {}
        }
    }
    if in_error {
        bail!(
            "S3 CompleteMultipartUpload returned 200 OK XML Error: {} {}",
            err_code.trim(),
            err_msg.trim()
        );
    }
    if !saw_result {
        bail!("S3 CompleteMultipartUpload response missing <CompleteMultipartUploadResult>");
    }
    Ok(())
}

fn parse_list_v2_xml(xml: &str) -> Result<(Vec<S3ObjectInfo>, Option<String>)> {
    let mut reader = Reader::from_str(xml);
    let mut saw_root = false;
    let mut objects = Vec::new();
    let mut next_token_buf = String::new();
    let mut has_next_token = false;
    let mut is_truncated_buf = String::new();
    let mut has_is_truncated = false;
    let mut in_contents = false;
    let mut cur_tag = String::new();
    let mut key = String::new();
    let mut size_buf = String::new();
    let mut etag = String::new();

    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => {
                let name = String::from_utf8_lossy(e.local_name().as_ref()).to_string();
                if name == "ListBucketResult" {
                    saw_root = true;
                } else if name == "Contents" {
                    in_contents = true;
                    key.clear();
                    size_buf.clear();
                    etag.clear();
                } else {
                    if name == "NextContinuationToken" {
                        next_token_buf.clear();
                        has_next_token = true;
                    } else if name == "IsTruncated" {
                        is_truncated_buf.clear();
                        has_is_truncated = true;
                    }
                    cur_tag = name;
                }
            }
            Ok(Event::Empty(e)) => {
                let name = String::from_utf8_lossy(e.local_name().as_ref()).to_string();
                if name == "ListBucketResult" {
                    saw_root = true;
                }
            }
            Ok(Event::Text(t)) => {
                let txt = t
                    .unescape()
                    .map_err(|e| anyhow!("XML unescape error: {}", e))?;
                if in_contents {
                    match cur_tag.as_str() {
                        "Key" => key.push_str(&txt),
                        "Size" => size_buf.push_str(&txt),
                        "ETag" => etag.push_str(txt.trim_matches('"')),
                        _ => {}
                    }
                } else if cur_tag == "NextContinuationToken" {
                    next_token_buf.push_str(&txt);
                } else if cur_tag == "IsTruncated" {
                    is_truncated_buf.push_str(&txt);
                }
            }
            Ok(Event::CData(c)) => {
                let txt = String::from_utf8_lossy(c.as_ref());
                if in_contents {
                    match cur_tag.as_str() {
                        "Key" => key.push_str(&txt),
                        "Size" => size_buf.push_str(&txt),
                        "ETag" => etag.push_str(txt.trim_matches('"')),
                        _ => {}
                    }
                } else if cur_tag == "NextContinuationToken" {
                    next_token_buf.push_str(&txt);
                } else if cur_tag == "IsTruncated" {
                    is_truncated_buf.push_str(&txt);
                }
            }
            Ok(Event::End(e)) => {
                let name = String::from_utf8_lossy(e.local_name().as_ref()).to_string();
                if name == "Contents" {
                    in_contents = false;
                    if !key.is_empty() {
                        let size = size_buf.trim().parse::<u64>().map_err(|_| {
                            anyhow!("invalid Size '{}' in S3 ListObjectsV2 XML", size_buf)
                        })?;
                        objects.push(S3ObjectInfo {
                            key: std::mem::take(&mut key),
                            size,
                            etag: std::mem::take(&mut etag),
                        });
                    }
                }
                cur_tag.clear();
            }
            Ok(Event::Eof) => break,
            Err(e) => bail!("malformed S3 ListObjectsV2 XML: {}", e),
            _ => {}
        }
    }
    if !saw_root {
        bail!("S3 ListObjectsV2 response missing <ListBucketResult>");
    }
    let truncated_true = has_is_truncated && is_truncated_buf.trim().eq_ignore_ascii_case("true");
    let truncated_false = has_is_truncated && is_truncated_buf.trim().eq_ignore_ascii_case("false");
    let next_token = if !truncated_false && has_next_token && !next_token_buf.is_empty() {
        Some(next_token_buf)
    } else if truncated_true {
        bail!("S3 ListObjectsV2 IsTruncated=true without NextContinuationToken");
    } else {
        None
    };
    Ok((objects, next_token))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_s3_config_debug_redacts_secrets() {
        let cfg = S3Config {
            endpoint: "https://s3.example.com".into(),
            bucket: "my-bucket".into(),
            prefix: "arcio/".into(),
            access_key: "AKIA_SUPER_SECRET".into(),
            secret_key: "VERY_SECRET_KEY_12345".into(),
            ..Default::default()
        };
        let dbg = format!("{:?}", cfg);
        assert!(!dbg.contains("AKIA_SUPER_SECRET"));
        assert!(!dbg.contains("VERY_SECRET_KEY_12345"));
        assert!(dbg.contains("<REDACTED>"));
    }

    #[test]
    fn test_s3_client_prefix_and_key_guards() {
        let bad = S3Config {
            endpoint: "https://s3.example.com".into(),
            bucket: "my-bucket".into(),
            prefix: "".into(),
            ..Default::default()
        };
        assert!(S3Client::new(bad).is_err());

        let ok = S3Config {
            endpoint: "https://s3.example.com".into(),
            bucket: "my-bucket".into(),
            prefix: "arcio/".into(),
            ..Default::default()
        };
        let cli = S3Client::new(ok).unwrap();
        assert!(cli.scoped_key("volumes/../other/key").is_err());
        assert!(cli.volume_pack_key("../evil", "p.tar").is_err());
        assert!(cli.build_url_and_uri("bad@host", "k", "").is_err());
    }

    #[test]
    fn test_parse_list_v2_xml_accumulates_entities_and_errors_on_malformed() {
        let xml = r#"<ListBucketResult>
            <Contents><Key>a/b&amp;c</Key><Size>123</Size><ETag>"abc"</ETag></Contents>
            <NextContinuationToken>tok&amp;part2</NextContinuationToken>
        </ListBucketResult>"#;
        let (objs, tok) = parse_list_v2_xml(xml).unwrap();
        assert_eq!(objs.len(), 1);
        assert_eq!(objs[0].key, "a/b&c");
        assert_eq!(objs[0].size, 123);
        assert_eq!(tok.as_deref(), Some("tok&part2"));

        assert!(parse_list_v2_xml(
            "<ListBucketResult><Contents><Key>x</Key><Size>bad</Size></Contents>"
        )
        .is_err());
    }

    #[tokio::test]
    async fn test_get_range_striped_rejects_oversized_range() {
        let cli = S3Client::new(S3Config {
            endpoint: "https://s3.example.com".into(),
            bucket: "my-bucket".into(),
            prefix: "arcio/".into(),
            ..Default::default()
        })
        .unwrap();
        // > 64 MiB in-memory range must be rejected immediately (must use streaming download)
        let err = cli
            .get_range("vol-1", "volumes/vol-1/large/b.bin", 0, 65 * 1024 * 1024)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("streaming download"));
    }

    #[test]
    fn test_complete_multipart_200_xml_error_rejected_and_upload_id_unescaped() {
        assert!(verify_complete_multipart_xml(
            "<CompleteMultipartUploadResult><ETag>\"ok\"</ETag></CompleteMultipartUploadResult>"
        )
        .is_ok());
        assert!(verify_complete_multipart_xml(
            "<?xml version=\"1.0\"?><Error><Code>InternalError</Code><Message>try again</Message></Error>"
        )
        .is_err());
        assert!(verify_complete_multipart_xml("<Unexpected/>").is_err());

        let uid = extract_xml_tag_strict(
            "<s3:InitiateMultipartUploadResult><s3:UploadId>u1&amp;2</s3:UploadId></s3:InitiateMultipartUploadResult>",
            "UploadId",
        )
        .unwrap();
        assert_eq!(uid.as_deref(), Some("u1&2"));

        // IsTruncated=false must suppress NextContinuationToken
        let (_, tok) = parse_list_v2_xml(
            "<s3:ListBucketResult><s3:IsTruncated>false</s3:IsTruncated><s3:NextContinuationToken>loop</s3:NextContinuationToken></s3:ListBucketResult>",
        )
        .unwrap();
        assert!(tok.is_none());
    }

    #[test]
    fn test_parse_http1_headers_variants() {
        let h206 = parse_http1_headers(
            b"HTTP/1.1 206 Partial Content\r\nContent-Length: 4096\r\nConnection: keep-alive",
        )
        .unwrap();
        assert_eq!(h206.status, 206);
        assert_eq!(h206.content_length, Some(4096));
        assert!(!h206.chunked);
        assert!(!h206.conn_close);

        let hchunk = parse_http1_headers(
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close",
        )
        .unwrap();
        assert_eq!(hchunk.status, 200);
        assert!(hchunk.chunked);
        assert!(hchunk.conn_close);
    }

    #[tokio::test]
    async fn test_http1_stream_range_keepalive_and_midstream_resume() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let payload: Vec<u8> = (0..(600 * 1024))
            .map(|i| ((i * 13 + 7) & 0xFF) as u8)
            .collect();
        let payload_srv = Arc::new(payload.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let drop_first_half = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let drop_c = drop_first_half.clone();

        let srv = tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let p = payload_srv.clone();
                let dc = drop_c.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    while let Ok(n) = sock.read(&mut buf).await {
                        if n == 0 {
                            break;
                        }
                        let req = String::from_utf8_lossy(&buf[..n]);
                        let mut start = 0usize;
                        let mut end = p.len() - 1;
                        for line in req.lines() {
                            if let Some(rest) = line.strip_prefix("Range: bytes=") {
                                let mut sp = rest.trim().split('-');
                                start = sp.next().and_then(|v| v.parse().ok()).unwrap_or(0);
                                end = sp
                                    .next()
                                    .and_then(|v| v.parse().ok())
                                    .unwrap_or(p.len() - 1);
                            }
                        }
                        let end = end.min(p.len() - 1);
                        let slice = &p[start..=end];
                        let hdr = format!(
                            "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {}-{}/{}\r\nConnection: keep-alive\r\n\r\n",
                            slice.len(),
                            start,
                            end,
                            p.len()
                        );
                        if sock.write_all(hdr.as_bytes()).await.is_err() {
                            break;
                        }
                        // Simulate mid-body disconnect on the very first request after 300 KiB
                        if dc.swap(false, Ordering::SeqCst) && slice.len() > 300 * 1024 {
                            let _ = sock.write_all(&slice[..300 * 1024]).await;
                            let _ = sock.shutdown().await;
                            break;
                        }
                        if sock.write_all(slice).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });

        let cli = S3Client::new(S3Config {
            endpoint: format!("http://{}", addr),
            bucket: "test-bkt".into(),
            prefix: "arcio/".into(),
            access_key: "ak".into(),
            secret_key: "sk".into(),
            ..Default::default()
        })
        .unwrap();

        struct TestSink {
            data: Vec<u8>,
            published: Arc<AtomicUsize>,
            pub_events: Arc<AtomicUsize>,
        }
        impl RangeStreamSink for TestSink {
            fn capacity(&self) -> usize {
                self.data.len()
            }
            unsafe fn slice_mut_from(&mut self, offset: usize) -> &mut [u8] {
                &mut self.data[offset..]
            }
            fn publish(&self, new_filled: usize) {
                let prev = self.published.swap(new_filled, Ordering::SeqCst);
                assert!(
                    new_filled >= prev,
                    "published progress must be strictly monotonic"
                );
                self.pub_events.fetch_add(1, Ordering::Relaxed);
            }
        }

        // First call triggers mid-stream disconnect at 300 KiB and must seamlessly resume without corrupting [0..300KiB]
        let pub_bytes = Arc::new(AtomicUsize::new(0));
        let pub_events = Arc::new(AtomicUsize::new(0));
        let mut sink = TestSink {
            data: vec![0u8; payload.len()],
            published: pub_bytes.clone(),
            pub_events: pub_events.clone(),
        };
        let n = cli
            .stream_range_into(
                "vol-1",
                "volumes/vol-1/large/obj.bin",
                0,
                payload.len() as u64,
                &mut sink,
            )
            .await
            .unwrap();
        assert_eq!(n, payload.len());
        assert_eq!(sink.data, payload);
        assert_eq!(pub_bytes.load(Ordering::SeqCst), payload.len());
        assert!(pub_events.load(Ordering::Relaxed) >= 2);

        // Second call reuses keep-alive connection from Http1Pool cleanly
        let sub = cli
            .get_range("vol-1", "volumes/vol-1/large/obj.bin", 4096, 8192)
            .await
            .unwrap();
        assert_eq!(&sub[..], &payload[4096..4096 + 8192]);

        srv.abort();
    }

    #[tokio::test]
    async fn test_s3_transport_circuit_breaker_opens_and_recovers() {
        // Bind then immediately drop a localhost listener to get a guaranteed refused port
        let dead_addr = {
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            l.local_addr().unwrap()
        };
        let cli = S3Client::new(S3Config {
            endpoint: format!("http://{}", dead_addr),
            bucket: "test-cb".into(),
            prefix: "arcio/".into(),
            access_key: "ak".into(),
            secret_key: "sk".into(),
            circuit_breaker_threshold: 2,
            circuit_breaker_open_secs: 1,
            ..Default::default()
        })
        .unwrap();

        assert!(!cli.is_circuit_open());
        let err1 = cli
            .get_range("vol-cb", "volumes/vol-cb/packs/a.tar", 0, 16)
            .await
            .unwrap_err();
        assert!(cli.is_circuit_open(), "circuit breaker must open after transport failures (err={})", err1);

        // Subsequent call must fail fast (< 50ms) without attempting TCP connect retries
        let t0 = Instant::now();
        let fast_err = cli
            .get_range("vol-cb", "volumes/vol-cb/packs/a.tar", 0, 16)
            .await
            .unwrap_err();
        assert!(
            fast_err.to_string().contains("circuit breaker open"),
            "unexpected error: {}",
            fast_err
        );
        assert!(
            t0.elapsed() < Duration::from_millis(100),
            "open circuit breaker must fail fast, took {:?}",
            t0.elapsed()
        );

        // After open window elapses, circuit transitions to half-open (is_circuit_open == false)
        tokio::time::sleep(Duration::from_millis(1100)).await;
        assert!(!cli.is_circuit_open());
    }

    #[test]
    fn test_s3_config_rejects_crlf_and_userinfo_and_hardened_http1_xml_parsers() {
        assert!(S3Client::new(S3Config {
            endpoint: "http://user:pass@127.0.0.1:9000".into(),
            bucket: "b".into(),
            ..Default::default()
        })
        .is_err());
        assert!(S3Client::new(S3Config {
            endpoint: "http://127.0.0.1:9000".into(),
            bucket: "b".into(),
            access_key: "ak\r\nX-Injected: 1".into(),
            ..Default::default()
        })
        .is_err());
        assert!(S3Client::new(S3Config {
            endpoint: "http://127.0.0.1:9000".into(),
            bucket: "b".into(),
            region: "us-east-1\n".into(),
            ..Default::default()
        })
        .is_err());

        // Duplicate conflicting Content-Length must be rejected
        assert!(parse_http1_headers(
            b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\nContent-Length: 20\r\n\r\n"
        )
        .is_err());
        // HTTP/2 status line rejected by HTTP/1.x parser
        assert!(parse_http1_headers(b"HTTP/2 200 OK\r\nContent-Length: 4\r\n\r\n").is_err());
        // Unclosed XML tag rejected strictly
        assert!(extract_xml_tag_strict("<UploadId>abc123", "UploadId").is_err());
        // Truncated ListObjectsV2 without NextContinuationToken rejected
        assert!(parse_list_v2_xml(
            "<ListBucketResult><IsTruncated>true</IsTruncated></ListBucketResult>"
        )
        .is_err());
    }
}
