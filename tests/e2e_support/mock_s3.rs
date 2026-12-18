#![allow(dead_code)]

use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Path as AxumPath, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get};
use axum::Router;
use parking_lot::Mutex;
use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinHandle;
use uuid::Uuid;

#[derive(Default)]
struct MultipartState {
    bucket: String,
    key: String,
    parts: BTreeMap<u32, Bytes>,
}

#[derive(Default)]
struct S3Store {
    /// (bucket, key) -> data
    objects: BTreeMap<(String, String), Bytes>,
    /// upload_id -> in-progress multipart state
    multiparts: HashMap<String, MultipartState>,
    aborted_multiparts: usize,
    completed_multiparts: usize,
}

#[derive(Default)]
pub struct FaultState {
    pub fail_next_puts: AtomicUsize,
    pub fail_put_status: Mutex<StatusCode>,
    pub fail_part_number: AtomicUsize,
    pub fail_part_status: Mutex<StatusCode>,
    pub fail_next_gets: AtomicUsize,
    pub fail_get_status: Mutex<StatusCode>,
    pub fail_next_deletes: AtomicUsize,
    pub fail_delete_status: Mutex<StatusCode>,
    pub corrupt_next_get: AtomicBool,
    pub force_200_on_range: AtomicBool,
    pub list_page_size: AtomicUsize,
    pub delay_ms: Mutex<u64>,
    pub request_count: AtomicUsize,
}

impl FaultState {
    fn new() -> Self {
        Self {
            fail_put_status: Mutex::new(StatusCode::SERVICE_UNAVAILABLE),
            fail_part_status: Mutex::new(StatusCode::INTERNAL_SERVER_ERROR),
            fail_get_status: Mutex::new(StatusCode::INTERNAL_SERVER_ERROR),
            fail_delete_status: Mutex::new(StatusCode::INTERNAL_SERVER_ERROR),
            list_page_size: AtomicUsize::new(1000),
            ..Default::default()
        }
    }
}

#[derive(Clone)]
struct AppState {
    store: Arc<Mutex<S3Store>>,
    faults: Arc<FaultState>,
}

/// Self-contained embedded HTTP S3 server with programmable fault injection for E2E tests.
pub struct MockS3Server {
    pub addr: SocketAddr,
    pub endpoint: String,
    store: Arc<Mutex<S3Store>>,
    pub faults: Arc<FaultState>,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    task: JoinHandle<()>,
}

impl MockS3Server {
    pub async fn start() -> Self {
        let store = Arc::new(Mutex::new(S3Store::default()));
        let faults = Arc::new(FaultState::new());
        let state = AppState {
            store: store.clone(),
            faults: faults.clone(),
        };

        let app = Router::new()
            .route("/:bucket", get(handle_list_bucket))
            .route("/:bucket/", get(handle_list_bucket))
            .route("/:bucket/*key", any(handle_object))
            .layer(DefaultBodyLimit::max(128 * 1024 * 1024))
            .with_state(state);

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind ephemeral mock S3 listener");
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app)
                .with_graceful_shutdown(async {
                    let _ = rx.await;
                })
                .await;
        });

        Self {
            addr,
            endpoint: format!("http://{}", addr),
            store,
            faults,
            shutdown: Some(tx),
            task,
        }
    }

    pub fn put_direct(&self, bucket: &str, key: &str, data: impl Into<Bytes>) {
        self.store
            .lock()
            .objects
            .insert((bucket.to_string(), key.to_string()), data.into());
    }

    pub fn get_direct(&self, bucket: &str, key: &str) -> Option<Bytes> {
        self.store
            .lock()
            .objects
            .get(&(bucket.to_string(), key.to_string()))
            .cloned()
    }

    pub fn object_keys(&self, bucket: &str) -> Vec<String> {
        self.store
            .lock()
            .objects
            .keys()
            .filter(|(b, _)| b == bucket)
            .map(|(_, k)| k.clone())
            .collect()
    }

    pub fn object_count(&self, bucket: &str) -> usize {
        self.object_keys(bucket).len()
    }

    pub fn active_multipart_uploads(&self) -> usize {
        self.store.lock().multiparts.len()
    }

    pub fn aborted_multipart_count(&self) -> usize {
        self.store.lock().aborted_multiparts
    }

    pub fn completed_multipart_count(&self) -> usize {
        self.store.lock().completed_multiparts
    }

    pub fn fail_next_puts(&self, n: usize, status: StatusCode) {
        *self.faults.fail_put_status.lock() = status;
        self.faults.fail_next_puts.store(n, Ordering::SeqCst);
    }

    pub fn fail_part_upload_on(&self, part_num: usize, status: StatusCode) {
        *self.faults.fail_part_status.lock() = status;
        self.faults
            .fail_part_number
            .store(part_num, Ordering::SeqCst);
    }

    pub fn fail_next_gets(&self, n: usize, status: StatusCode) {
        *self.faults.fail_get_status.lock() = status;
        self.faults.fail_next_gets.store(n, Ordering::SeqCst);
    }

    pub fn fail_next_deletes(&self, n: usize, status: StatusCode) {
        *self.faults.fail_delete_status.lock() = status;
        self.faults.fail_next_deletes.store(n, Ordering::SeqCst);
    }

    pub fn corrupt_next_get(&self) {
        self.faults.corrupt_next_get.store(true, Ordering::SeqCst);
    }

    pub fn set_force_200_on_range(&self, v: bool) {
        self.faults.force_200_on_range.store(v, Ordering::SeqCst);
    }

    pub fn set_list_page_size(&self, n: usize) {
        self.faults.list_page_size.store(n.max(1), Ordering::SeqCst);
    }

    pub fn set_delay_ms(&self, ms: u64) {
        *self.faults.delay_ms.lock() = ms;
    }

    pub fn stop(&mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        self.task.abort();
    }
}

impl Drop for MockS3Server {
    fn drop(&mut self) {
        self.stop();
    }
}

fn dec_if_nonzero(a: &AtomicUsize) -> bool {
    loop {
        let cur = a.load(Ordering::SeqCst);
        if cur == 0 {
            return false;
        }
        if a.compare_exchange(cur, cur - 1, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            return true;
        }
    }
}

fn escape_xml(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

async fn maybe_delay(faults: &FaultState) {
    let ms = *faults.delay_ms.lock();
    if ms > 0 {
        tokio::time::sleep(Duration::from_millis(ms)).await;
    }
}

async fn handle_list_bucket(
    State(st): State<AppState>,
    AxumPath(bucket): AxumPath<String>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    st.faults.request_count.fetch_add(1, Ordering::Relaxed);
    maybe_delay(&st.faults).await;

    let prefix = params.get("prefix").cloned().unwrap_or_default();
    let start_idx = params
        .get("continuation-token")
        .and_then(|t| t.parse::<usize>().ok())
        .unwrap_or(0);
    let page_size = st.faults.list_page_size.load(Ordering::SeqCst).max(1);

    let matching: Vec<(String, usize)> = {
        let guard = st.store.lock();
        guard
            .objects
            .iter()
            .filter(|((b, k), _)| b == &bucket && k.starts_with(&prefix))
            .map(|((_, k), v)| (k.clone(), v.len()))
            .collect()
    };

    let end_idx = (start_idx + page_size).min(matching.len());
    let slice = if start_idx < matching.len() {
        &matching[start_idx..end_idx]
    } else {
        &[]
    };

    let mut xml = String::from("<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult>");
    for (k, sz) in slice {
        xml.push_str(&format!(
            "<Contents><Key>{}</Key><Size>{}</Size><ETag>&quot;mock-etag&quot;</ETag></Contents>",
            escape_xml(k),
            sz
        ));
    }
    if end_idx < matching.len() {
        xml.push_str(&format!(
            "<IsTruncated>true</IsTruncated><NextContinuationToken>{}</NextContinuationToken>",
            end_idx
        ));
    } else {
        xml.push_str("<IsTruncated>false</IsTruncated>");
    }
    xml.push_str("</ListBucketResult>");

    (StatusCode::OK, [(header::CONTENT_TYPE, "application/xml")], xml).into_response()
}

async fn handle_object(
    State(st): State<AppState>,
    AxumPath((bucket, key)): AxumPath<(String, String)>,
    Query(params): Query<HashMap<String, String>>,
    method: axum::http::Method,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    st.faults.request_count.fetch_add(1, Ordering::Relaxed);
    maybe_delay(&st.faults).await;

    let clean_key = key.trim_start_matches('/').to_string();

    // 1. Multipart Initiate: POST /{bucket}/{key}?uploads=...
    if method == axum::http::Method::POST && params.contains_key("uploads") {
        let upload_id = format!("up-{}", Uuid::new_v4().simple());
        st.store.lock().multiparts.insert(
            upload_id.clone(),
            MultipartState {
                bucket: bucket.clone(),
                key: clean_key.clone(),
                parts: BTreeMap::new(),
            },
        );
        let xml = format!(
            "<InitiateMultipartUploadResult><Bucket>{}</Bucket><Key>{}</Key><UploadId>{}</UploadId></InitiateMultipartUploadResult>",
            escape_xml(&bucket),
            escape_xml(&clean_key),
            escape_xml(&upload_id)
        );
        return (StatusCode::OK, xml).into_response();
    }

    // 2. Multipart UploadPart: PUT /{bucket}/{key}?partNumber=N&uploadId=U
    if method == axum::http::Method::PUT
        && params.contains_key("uploadId")
        && params.contains_key("partNumber")
    {
        let upload_id = params.get("uploadId").cloned().unwrap_or_default();
        let part_num: u32 = params
            .get("partNumber")
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        let target_fail = st.faults.fail_part_number.load(Ordering::SeqCst);
        if target_fail > 0 && part_num as usize == target_fail {
            let code = *st.faults.fail_part_status.lock();
            return (code, "injected part upload failure").into_response();
        }
        let mut guard = st.store.lock();
        let Some(mp) = guard.multiparts.get_mut(&upload_id) else {
            return (StatusCode::NOT_FOUND, "NoSuchUpload").into_response();
        };
        mp.parts.insert(part_num, body);
        let etag = format!("\"part-{}-{}\"", part_num, upload_id);
        return (StatusCode::OK, [(header::ETAG, etag)]).into_response();
    }

    // 3. Multipart Complete: POST /{bucket}/{key}?uploadId=U
    if method == axum::http::Method::POST && params.contains_key("uploadId") {
        let upload_id = params.get("uploadId").cloned().unwrap_or_default();
        let mut guard = st.store.lock();
        let Some(mp) = guard.multiparts.remove(&upload_id) else {
            return (StatusCode::NOT_FOUND, "NoSuchUpload").into_response();
        };
        let mut combined = Vec::new();
        for (_, part_data) in mp.parts {
            combined.extend_from_slice(&part_data);
        }
        guard
            .objects
            .insert((mp.bucket, mp.key), Bytes::from(combined));
        guard.completed_multiparts += 1;
        return (
            StatusCode::OK,
            "<CompleteMultipartUploadResult><ETag>\"mp-complete\"</ETag></CompleteMultipartUploadResult>",
        )
            .into_response();
    }

    // 4. Multipart Abort: DELETE /{bucket}/{key}?uploadId=U
    if method == axum::http::Method::DELETE && params.contains_key("uploadId") {
        let upload_id = params.get("uploadId").cloned().unwrap_or_default();
        let mut guard = st.store.lock();
        if guard.multiparts.remove(&upload_id).is_some() {
            guard.aborted_multiparts += 1;
        }
        return StatusCode::NO_CONTENT.into_response();
    }

    // 5. PutObject: PUT /{bucket}/{key}
    if method == axum::http::Method::PUT {
        if dec_if_nonzero(&st.faults.fail_next_puts) {
            let code = *st.faults.fail_put_status.lock();
            return (code, "injected put failure").into_response();
        }
        st.store.lock().objects.insert((bucket, clean_key), body);
        return (StatusCode::OK, [(header::ETAG, "\"put-ok\"")]).into_response();
    }

    // 6. DeleteObject: DELETE /{bucket}/{key}
    if method == axum::http::Method::DELETE {
        if dec_if_nonzero(&st.faults.fail_next_deletes) {
            let code = *st.faults.fail_delete_status.lock();
            return (code, "injected delete failure").into_response();
        }
        st.store.lock().objects.remove(&(bucket, clean_key));
        return StatusCode::NO_CONTENT.into_response();
    }

    // 7. HeadObject: HEAD /{bucket}/{key}
    if method == axum::http::Method::HEAD {
        let guard = st.store.lock();
        return match guard.objects.get(&(bucket, clean_key)) {
            Some(data) => (
                StatusCode::OK,
                [
                    (header::CONTENT_LENGTH, data.len().to_string()),
                    (header::ETAG, "\"head-ok\"".to_string()),
                ],
            )
                .into_response(),
            None => StatusCode::NOT_FOUND.into_response(),
        };
    }

    // 8. GetObject / Range GET: GET /{bucket}/{key}
    if method == axum::http::Method::GET {
        if dec_if_nonzero(&st.faults.fail_next_gets) {
            let code = *st.faults.fail_get_status.lock();
            return (code, "injected get failure").into_response();
        }
        let maybe_data = st.store.lock().objects.get(&(bucket, clean_key)).cloned();
        let Some(data) = maybe_data else {
            return (StatusCode::NOT_FOUND, "NoSuchKey").into_response();
        };

        if let Some(range_hdr) = headers.get(header::RANGE).and_then(|v| v.to_str().ok()) {
            if st.faults.force_200_on_range.load(Ordering::SeqCst) {
                return (StatusCode::OK, data).into_response();
            }
            if let Some(spec) = range_hdr.strip_prefix("bytes=") {
                let mut parts = spec.split('-');
                let start: usize = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0);
                let end: usize = parts
                    .next()
                    .and_then(|s| s.parse().ok())
                    .unwrap_or_else(|| data.len().saturating_sub(1));
                if start >= data.len() || end < start {
                    return StatusCode::RANGE_NOT_SATISFIABLE.into_response();
                }
                let actual_end = end.min(data.len() - 1);
                let mut slice = data[start..=actual_end].to_vec();
                if st.faults.corrupt_next_get.swap(false, Ordering::SeqCst) && !slice.is_empty() {
                    slice[0] ^= 0xFF;
                }
                let cr = format!("bytes {}-{}/{}", start, actual_end, data.len());
                return (
                    StatusCode::PARTIAL_CONTENT,
                    [
                        (header::CONTENT_RANGE, cr),
                        (header::CONTENT_LENGTH, slice.len().to_string()),
                    ],
                    Bytes::from(slice),
                )
                    .into_response();
            }
        }

        let mut out = data.to_vec();
        if st.faults.corrupt_next_get.swap(false, Ordering::SeqCst) && !out.is_empty() {
            out[0] ^= 0xFF;
        }
        return (
            StatusCode::OK,
            [(header::CONTENT_LENGTH, out.len().to_string())],
            Bytes::from(out),
        )
            .into_response();
    }

    StatusCode::METHOD_NOT_ALLOWED.into_response()
}
