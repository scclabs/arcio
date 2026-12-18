use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SlowTraceEntry {
    pub ts_ms: u64,
    pub duration_us: u64,
    pub uid: u32,
    pub pid: u32,
    pub op: String,
    pub path: String,
    pub tier: String,
    pub errno: i32,
}

/// Zero-overhead-when-off ring buffer for `arcctl trace --slow-ms`
pub struct TraceBuffer {
    enabled: AtomicBool,
    threshold_us: AtomicU64,
    entries: Mutex<VecDeque<SlowTraceEntry>>,
    capacity: usize,
}

impl TraceBuffer {
    pub fn new(capacity: usize) -> Self {
        Self {
            enabled: AtomicBool::new(false),
            threshold_us: AtomicU64::new(10_000),
            entries: Mutex::new(VecDeque::with_capacity(capacity)),
            capacity,
        }
    }

    pub fn enable(&self, slow_ms: u64) {
        self.threshold_us.store(slow_ms * 1000, Ordering::Relaxed);
        self.enabled.store(true, Ordering::Relaxed);
    }

    pub fn disable(&self) {
        self.enabled.store(false, Ordering::Relaxed);
    }

    #[inline]
    pub fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn record(
        &self,
        duration_us: u64,
        uid: u32,
        pid: u32,
        op: &str,
        path: &str,
        tier: &str,
        errno: i32,
    ) {
        if !self.enabled.load(Ordering::Relaxed) {
            return;
        }
        if duration_us < self.threshold_us.load(Ordering::Relaxed) && errno == 0 {
            return;
        }
        let ts_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let mut q = self.entries.lock();
        if q.len() >= self.capacity {
            q.pop_front();
        }
        q.push_back(SlowTraceEntry {
            ts_ms,
            duration_us,
            uid,
            pid,
            op: op.to_string(),
            path: path.to_string(),
            tier: tier.to_string(),
            errno,
        });
    }

    pub fn snapshot(&self, limit: usize) -> Vec<SlowTraceEntry> {
        let q = self.entries.lock();
        q.iter().rev().take(limit).cloned().collect()
    }
}
