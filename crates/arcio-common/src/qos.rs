use parking_lot::Mutex;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// Lock-free / ultra-low-contention async token bucket for PVC Meta & Data QoS
pub struct TokenBucket {
    rate_per_sec: AtomicU64,
    state: Mutex<BucketState>,
}

struct BucketState {
    tokens: f64,
    last: Instant,
}

impl TokenBucket {
    pub fn new(rate_per_sec: u64) -> Self {
        Self {
            rate_per_sec: AtomicU64::new(rate_per_sec),
            state: Mutex::new(BucketState {
                tokens: rate_per_sec as f64,
                last: Instant::now(),
            }),
        }
    }

    pub fn set_rate(&self, rate_per_sec: u64) {
        self.rate_per_sec.store(rate_per_sec, Ordering::Relaxed);
    }

    pub fn rate(&self) -> u64 {
        self.rate_per_sec.load(Ordering::Relaxed)
    }

    /// Consume `cost` tokens. Returns wait duration in microseconds if throttled (0 if immediate).
    pub fn take_wait_us(&self, cost: u64) -> u64 {
        let rate = self.rate_per_sec.load(Ordering::Relaxed);
        if rate == 0 || cost == 0 {
            return 0;
        }
        let mut st = self.state.lock();
        let now = Instant::now();
        let elapsed = now.duration_since(st.last).as_secs_f64();
        let burst = (rate as f64).max(cost as f64 * 2.0);
        st.tokens = (st.tokens + elapsed * (rate as f64)).min(burst);
        st.last = now;

        st.tokens -= cost as f64;
        if st.tokens >= 0.0 {
            0
        } else {
            let deficit = -st.tokens;
            let wait_secs = deficit / (rate as f64);
            (wait_secs * 1_000_000.0).ceil() as u64
        }
    }

    pub async fn acquire_async(&self, cost: u64) -> u64 {
        let wait_us = self.take_wait_us(cost);
        if wait_us > 0 {
            tokio::time::sleep(Duration::from_micros(wait_us)).await;
        }
        wait_us
    }

    pub fn acquire_blocking(&self, cost: u64) -> u64 {
        let wait_us = self.take_wait_us(cost);
        if wait_us > 0 {
            std::thread::sleep(Duration::from_micros(wait_us));
        }
        wait_us
    }
}

#[derive(Debug, Default)]
pub struct VolumeMetrics {
    pub meta_ops: AtomicU64,
    pub read_flash_bytes: AtomicU64,
    pub read_ram_bytes: AtomicU64,
    pub read_nvme_bytes: AtomicU64,
    pub read_s3_bytes: AtomicU64,
    pub write_bytes: AtomicU64,
    pub throttled_meta_us: AtomicU64,
    pub throttled_data_us: AtomicU64,
}

/// Per-PVC 3-dimensional Quota Tracker (logical, flash, inodes) with cluster summary sync
pub struct QuotaTracker {
    /// Local cumulative deltas since node startup (reported to node_<name>.slot)
    pub local_logical_delta: AtomicI64,
    pub local_flash_delta: AtomicI64,
    pub local_s3_delta: AtomicI64,
    pub local_trash_delta: AtomicI64,
    pub local_inode_delta: AtomicI64,

    /// Last synced cluster totals from cluster_summary.bin (includes other nodes + baseline)
    pub remote_logical_base: AtomicI64,
    pub remote_flash_base: AtomicI64,
    pub remote_s3_base: AtomicI64,
    pub remote_trash_base: AtomicI64,
    pub remote_inode_base: AtomicI64,

    /// Snapshot of local deltas at the time remote_*_base was computed
    pub synced_local_logical: AtomicI64,
    pub synced_local_flash: AtomicI64,
    pub synced_local_s3: AtomicI64,
    pub synced_local_trash: AtomicI64,
    pub synced_local_inode: AtomicI64,

    /// Granted slice balance from controller AllocateQuotaSlice when >= 95%
    pub lease_bytes_remaining: AtomicI64,
    pub lease_inodes_remaining: AtomicI64,
}

impl Default for QuotaTracker {
    fn default() -> Self {
        Self::new()
    }
}

impl QuotaTracker {
    pub fn new() -> Self {
        Self {
            local_logical_delta: AtomicI64::new(0),
            local_flash_delta: AtomicI64::new(0),
            local_s3_delta: AtomicI64::new(0),
            local_trash_delta: AtomicI64::new(0),
            local_inode_delta: AtomicI64::new(0),
            remote_logical_base: AtomicI64::new(0),
            remote_flash_base: AtomicI64::new(0),
            remote_s3_base: AtomicI64::new(0),
            remote_trash_base: AtomicI64::new(0),
            remote_inode_base: AtomicI64::new(0),
            synced_local_logical: AtomicI64::new(0),
            synced_local_flash: AtomicI64::new(0),
            synced_local_s3: AtomicI64::new(0),
            synced_local_trash: AtomicI64::new(0),
            synced_local_inode: AtomicI64::new(0),
            lease_bytes_remaining: AtomicI64::new(0),
            lease_inodes_remaining: AtomicI64::new(0),
        }
    }

    pub fn logical_used(&self) -> i64 {
        let base = self.remote_logical_base.load(Ordering::Relaxed);
        let cur = self.local_logical_delta.load(Ordering::Relaxed);
        let synced = self.synced_local_logical.load(Ordering::Relaxed);
        (base + (cur - synced)).max(0)
    }

    pub fn flash_used(&self) -> i64 {
        let base = self.remote_flash_base.load(Ordering::Relaxed);
        let cur = self.local_flash_delta.load(Ordering::Relaxed);
        let synced = self.synced_local_flash.load(Ordering::Relaxed);
        (base + (cur - synced)).max(0)
    }

    pub fn s3_used(&self) -> i64 {
        let base = self.remote_s3_base.load(Ordering::Relaxed);
        let cur = self.local_s3_delta.load(Ordering::Relaxed);
        let synced = self.synced_local_s3.load(Ordering::Relaxed);
        (base + (cur - synced)).max(0)
    }

    pub fn trash_used(&self) -> i64 {
        let base = self.remote_trash_base.load(Ordering::Relaxed);
        let cur = self.local_trash_delta.load(Ordering::Relaxed);
        let synced = self.synced_local_trash.load(Ordering::Relaxed);
        (base + (cur - synced)).max(0)
    }

    pub fn inodes_used(&self) -> i64 {
        let base = self.remote_inode_base.load(Ordering::Relaxed);
        let cur = self.local_inode_delta.load(Ordering::Relaxed);
        let synced = self.synced_local_inode.load(Ordering::Relaxed);
        (base + (cur - synced)).max(0)
    }

    pub fn sync_from_summary(
        &self,
        logical_total: i64,
        flash_total: i64,
        s3_total: i64,
        trash_total: i64,
        inodes_total: i64,
        at_local_logical: i64,
        at_local_flash: i64,
        at_local_s3: i64,
        at_local_trash: i64,
        at_local_inode: i64,
    ) {
        self.remote_logical_base.store(logical_total, Ordering::Relaxed);
        self.remote_flash_base.store(flash_total, Ordering::Relaxed);
        self.remote_s3_base.store(s3_total, Ordering::Relaxed);
        self.remote_trash_base.store(trash_total, Ordering::Relaxed);
        self.remote_inode_base.store(inodes_total, Ordering::Relaxed);
        self.synced_local_logical.store(at_local_logical, Ordering::Relaxed);
        self.synced_local_flash.store(at_local_flash, Ordering::Relaxed);
        self.synced_local_s3.store(at_local_s3, Ordering::Relaxed);
        self.synced_local_trash.store(at_local_trash, Ordering::Relaxed);
        self.synced_local_inode.store(at_local_inode, Ordering::Relaxed);
    }

    pub fn seed_initial(&self, logical: i64, flash: i64, s3: i64, trash: i64, inodes: i64) {
        self.remote_logical_base.store(logical, Ordering::Relaxed);
        self.remote_flash_base.store(flash, Ordering::Relaxed);
        self.remote_s3_base.store(s3, Ordering::Relaxed);
        self.remote_trash_base.store(trash, Ordering::Relaxed);
        self.remote_inode_base.store(inodes, Ordering::Relaxed);
    }

    pub fn add_logical(&self, delta: i64) {
        self.local_logical_delta.fetch_add(delta, Ordering::Relaxed);
    }

    pub fn add_flash(&self, delta: i64) {
        self.local_flash_delta.fetch_add(delta, Ordering::Relaxed);
    }

    pub fn add_s3(&self, delta: i64) {
        self.local_s3_delta.fetch_add(delta, Ordering::Relaxed);
    }

    pub fn add_trash(&self, delta: i64) {
        self.local_trash_delta.fetch_add(delta, Ordering::Relaxed);
    }

    pub fn add_inodes(&self, delta: i64) {
        self.local_inode_delta.fetch_add(delta, Ordering::Relaxed);
    }

    /// Check if logical bytes would exceed quota; returns true if allowed.
    pub fn check_logical(&self, add_bytes: i64, quota: i64) -> bool {
        if quota <= 0 || add_bytes <= 0 {
            return true;
        }
        self.logical_used() + add_bytes <= quota
    }

    pub fn check_inodes(&self, add_inodes: i64, quota: i64) -> bool {
        if quota <= 0 || add_inodes <= 0 {
            return true;
        }
        self.inodes_used() + add_inodes <= quota
    }

    pub fn is_in_tightening_zone(&self, quota: i64, margin: i64) -> bool {
        if quota <= 0 {
            return false;
        }
        let used = self.logical_used();
        let rem = quota - used;
        rem <= margin || (used * 100 >= quota * 95)
    }
}
