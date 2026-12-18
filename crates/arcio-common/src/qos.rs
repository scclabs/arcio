use parking_lot::{Mutex, RwLock};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::{Duration, Instant};

const MAX_THROTTLE_WAIT_US: u64 = 5_000_000; // Cap single sleep at 5s so dynamic rate changes take effect

/// Low-contention token bucket for PVC Meta & Data QoS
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
        self.rate_per_sec.store(rate_per_sec, Ordering::Release);
        let mut st = self.state.lock();
        let cap = rate_per_sec as f64;
        // Clamp existing balance/deficit when rate changes so lowering rate never causes multi-hour sleeps
        if rate_per_sec == 0 {
            st.tokens = 0.0;
        } else {
            st.tokens = st.tokens.clamp(-cap, cap);
        }
        st.last = Instant::now();
    }

    pub fn rate(&self) -> u64 {
        self.rate_per_sec.load(Ordering::Acquire)
    }

    /// Consume `cost` tokens. Returns wait duration in microseconds if throttled (0 if immediate).
    pub fn take_wait_us(&self, cost: u64) -> u64 {
        let rate = self.rate_per_sec.load(Ordering::Acquire);
        if rate == 0 || cost == 0 {
            return 0;
        }
        let mut st = self.state.lock();
        let now = Instant::now();
        let elapsed = now.duration_since(st.last).as_secs_f64();
        let burst = (rate as f64).max((cost as f64).min(rate as f64 * 2.0));
        st.tokens = (st.tokens + elapsed * (rate as f64)).min(burst);
        st.last = now;

        let floor = -(burst.max(rate as f64 * 2.0));
        st.tokens = (st.tokens - cost as f64).max(floor);
        if st.tokens >= 0.0 {
            0
        } else {
            let deficit = -st.tokens;
            let wait_secs = deficit / (rate as f64);
            ((wait_secs * 1_000_000.0).ceil() as u64).min(MAX_THROTTLE_WAIT_US)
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

#[derive(Debug, Clone, Copy, Default)]
pub struct QuotaSyncUpdate {
    pub baseline_epoch: u64,
    pub logical_total: i64,
    pub flash_total: i64,
    pub s3_total: i64,
    pub trash_total: i64,
    pub inodes_total: i64,
    pub at_local_logical: i64,
    pub at_local_flash: i64,
    pub at_local_s3: i64,
    pub at_local_trash: i64,
    pub at_local_inode: i64,
}

#[derive(Debug, Clone, Copy, Default)]
struct SyncedSnapshot {
    baseline_epoch: u64,
    remote_logical_base: i64,
    remote_flash_base: i64,
    remote_s3_base: i64,
    remote_trash_base: i64,
    remote_inode_base: i64,
    synced_local_logical: i64,
    synced_local_flash: i64,
    synced_local_s3: i64,
    synced_local_trash: i64,
    synced_local_inode: i64,
}

/// Per-PVC 3-dimensional Quota Tracker (logical, flash, inodes) with atomic cluster summary sync
pub struct QuotaTracker {
    /// Local cumulative deltas for current `baseline_epoch` (reported to node_<name>.slot)
    pub local_logical_delta: AtomicI64,
    pub local_flash_delta: AtomicI64,
    pub local_s3_delta: AtomicI64,
    pub local_trash_delta: AtomicI64,
    pub local_inode_delta: AtomicI64,

    /// Atomic snapshot of cluster_summary totals + local baselines (prevents multi-field tearing)
    synced: RwLock<SyncedSnapshot>,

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
            synced: RwLock::new(SyncedSnapshot::default()),
            lease_bytes_remaining: AtomicI64::new(0),
            lease_inodes_remaining: AtomicI64::new(0),
        }
    }

    pub fn baseline_epoch(&self) -> u64 {
        self.synced.read().baseline_epoch
    }

    pub fn logical_used(&self) -> i64 {
        let s = self.synced.read();
        let cur = self.local_logical_delta.load(Ordering::Acquire);
        s.remote_logical_base
            .saturating_add(cur.saturating_sub(s.synced_local_logical))
            .max(0)
    }

    pub fn flash_used(&self) -> i64 {
        let s = self.synced.read();
        let cur = self.local_flash_delta.load(Ordering::Acquire);
        s.remote_flash_base
            .saturating_add(cur.saturating_sub(s.synced_local_flash))
            .max(0)
    }

    pub fn s3_used(&self) -> i64 {
        let s = self.synced.read();
        let cur = self.local_s3_delta.load(Ordering::Acquire);
        s.remote_s3_base
            .saturating_add(cur.saturating_sub(s.synced_local_s3))
            .max(0)
    }

    pub fn trash_used(&self) -> i64 {
        let s = self.synced.read();
        let cur = self.local_trash_delta.load(Ordering::Acquire);
        s.remote_trash_base
            .saturating_add(cur.saturating_sub(s.synced_local_trash))
            .max(0)
    }

    pub fn inodes_used(&self) -> i64 {
        let s = self.synced.read();
        let cur = self.local_inode_delta.load(Ordering::Acquire);
        s.remote_inode_base
            .saturating_add(cur.saturating_sub(s.synced_local_inode))
            .max(0)
    }

    /// Restore persisted local deltas across node restarts so accumulated usage is never lost.
    pub fn restore_local_deltas(
        &self,
        epoch: u64,
        logical: i64,
        flash: i64,
        s3: i64,
        trash: i64,
        inodes: i64,
    ) {
        let mut s = self.synced.write();
        s.baseline_epoch = epoch;
        self.local_logical_delta.store(logical, Ordering::Release);
        self.local_flash_delta.store(flash, Ordering::Release);
        self.local_s3_delta.store(s3, Ordering::Release);
        self.local_trash_delta.store(trash, Ordering::Release);
        self.local_inode_delta.store(inodes, Ordering::Release);
    }

    pub fn sync_from_summary(&self, u: QuotaSyncUpdate) {
        let mut s = self.synced.write();
        if u.baseline_epoch > s.baseline_epoch {
            // Reconcile epoch advanced: reset local deltas cleanly to avoid double-counting baseline.slot
            self.local_logical_delta.store(0, Ordering::Release);
            self.local_flash_delta.store(0, Ordering::Release);
            self.local_s3_delta.store(0, Ordering::Release);
            self.local_trash_delta.store(0, Ordering::Release);
            self.local_inode_delta.store(0, Ordering::Release);
            s.baseline_epoch = u.baseline_epoch;
            s.remote_logical_base = u.logical_total;
            s.remote_flash_base = u.flash_total;
            s.remote_s3_base = u.s3_total;
            s.remote_trash_base = u.trash_total;
            s.remote_inode_base = u.inodes_total;
            s.synced_local_logical = 0;
            s.synced_local_flash = 0;
            s.synced_local_s3 = 0;
            s.synced_local_trash = 0;
            s.synced_local_inode = 0;
            return;
        }
        if u.baseline_epoch < s.baseline_epoch {
            return;
        }
        s.remote_logical_base = u.logical_total;
        s.remote_flash_base = u.flash_total;
        s.remote_s3_base = u.s3_total;
        s.remote_trash_base = u.trash_total;
        s.remote_inode_base = u.inodes_total;
        s.synced_local_logical = u.at_local_logical;
        s.synced_local_flash = u.at_local_flash;
        s.synced_local_s3 = u.at_local_s3;
        s.synced_local_trash = u.at_local_trash;
        s.synced_local_inode = u.at_local_inode;
    }

    pub fn seed_initial(
        &self,
        epoch: u64,
        logical: i64,
        flash: i64,
        s3: i64,
        trash: i64,
        inodes: i64,
    ) {
        let mut s = self.synced.write();
        s.baseline_epoch = epoch;
        s.remote_logical_base = logical;
        s.remote_flash_base = flash;
        s.remote_s3_base = s3;
        s.remote_trash_base = trash;
        s.remote_inode_base = inodes;
        s.synced_local_logical = self.local_logical_delta.load(Ordering::Acquire);
        s.synced_local_flash = self.local_flash_delta.load(Ordering::Acquire);
        s.synced_local_s3 = self.local_s3_delta.load(Ordering::Acquire);
        s.synced_local_trash = self.local_trash_delta.load(Ordering::Acquire);
        s.synced_local_inode = self.local_inode_delta.load(Ordering::Acquire);
    }

    pub fn add_logical(&self, delta: i64) {
        self.local_logical_delta.fetch_add(delta, Ordering::AcqRel);
    }

    pub fn add_flash(&self, delta: i64) {
        self.local_flash_delta.fetch_add(delta, Ordering::AcqRel);
    }

    pub fn add_s3(&self, delta: i64) {
        self.local_s3_delta.fetch_add(delta, Ordering::AcqRel);
    }

    pub fn add_trash(&self, delta: i64) {
        self.local_trash_delta.fetch_add(delta, Ordering::AcqRel);
    }

    pub fn add_inodes(&self, delta: i64) {
        self.local_inode_delta.fetch_add(delta, Ordering::AcqRel);
    }

    /// Check if logical bytes would exceed quota; returns true if allowed.
    pub fn check_logical(&self, add_bytes: i64, quota: i64) -> bool {
        if quota <= 0 || add_bytes <= 0 {
            return true;
        }
        self.logical_used().saturating_add(add_bytes) <= quota
    }

    pub fn check_inodes(&self, add_inodes: i64, quota: i64) -> bool {
        if quota <= 0 || add_inodes <= 0 {
            return true;
        }
        self.inodes_used().saturating_add(add_inodes) <= quota
    }

    pub fn is_in_tightening_zone(&self, quota: i64, margin: i64) -> bool {
        if quota <= 0 {
            return false;
        }
        let used = self.logical_used();
        let rem = quota.saturating_sub(used);
        rem <= margin || ((used as i128) * 100 >= (quota as i128) * 95)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_quota_sync_atomic_and_reconcile_epoch_reset() {
        let qt = QuotaTracker::new();
        qt.add_logical(1000);
        assert_eq!(qt.logical_used(), 1000);

        qt.sync_from_summary(QuotaSyncUpdate {
            baseline_epoch: 0,
            logical_total: 1500,
            at_local_logical: 1000,
            ..Default::default()
        });
        assert_eq!(qt.logical_used(), 1500);

        // Online reconcile bumps baseline_epoch to 1 -> local delta resets cleanly without 2x counting
        qt.sync_from_summary(QuotaSyncUpdate {
            baseline_epoch: 1,
            logical_total: 1500,
            at_local_logical: 0,
            ..Default::default()
        });
        assert_eq!(qt.logical_used(), 1500);
        assert_eq!(qt.local_logical_delta.load(Ordering::Relaxed), 0);
        assert_eq!(qt.baseline_epoch(), 1);
    }

    #[test]
    fn test_tightening_zone_no_overflow() {
        let qt = QuotaTracker::new();
        qt.seed_initial(0, i64::MAX / 2, 0, 0, 0, 0);
        assert!(!qt.is_in_tightening_zone(i64::MAX, 1024));
    }

    #[test]
    fn test_token_bucket_rate_lower_clamps_wait() {
        let tb = TokenBucket::new(1_000_000);
        let _ = tb.take_wait_us(10_000_000);
        tb.set_rate(1);
        let wait = tb.take_wait_us(1);
        assert!(wait <= MAX_THROTTLE_WAIT_US);
    }
}
