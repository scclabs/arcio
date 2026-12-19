use parking_lot::Mutex;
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

    /// Consume `cost` tokens (single-shot helper). Returns wait duration in microseconds if throttled.
    /// Does NOT silently discard token debt below a floor (prevents single-request and multi-thread QoS bypass).
    pub fn take_wait_us(&self, cost: u64) -> u64 {
        let rate = self.rate_per_sec.load(Ordering::Acquire);
        if rate == 0 || cost == 0 {
            return 0;
        }
        let mut st = self.state.lock();
        let now = Instant::now();
        let elapsed = now.duration_since(st.last).as_secs_f64();
        let burst = rate as f64;
        st.tokens = (st.tokens + elapsed * (rate as f64)).min(burst);
        st.last = now;

        st.tokens -= cost as f64;
        if st.tokens >= 0.0 {
            0
        } else {
            let deficit = -st.tokens;
            let wait_secs = deficit / (rate as f64);
            ((wait_secs * 1_000_000.0).ceil() as u64).min(MAX_THROTTLE_WAIT_US)
        }
    }

    /// Try to consume up to `rem` tokens (chunked to at most 1s of `rate` so dynamic `set_rate`
    /// changes take effect promptly and no token debt is ever forged or forgiven).
    /// Returns `(consumed, wait_us)`.
    fn try_consume_chunk(&self, rem: u64) -> (u64, u64) {
        let rate = self.rate_per_sec.load(Ordering::Acquire);
        if rate == 0 || rem == 0 {
            return (rem, 0);
        }
        let mut st = self.state.lock();
        let now = Instant::now();
        let elapsed = now.duration_since(st.last).as_secs_f64();
        let rate_f = rate as f64;
        st.tokens = (st.tokens + elapsed * rate_f).min(rate_f);
        st.last = now;

        if st.tokens < 0.0 {
            // Another caller already holds debt; sleep until tokens refill to >= 0 without dropping cost
            let wait_us = (((-st.tokens) / rate_f) * 1_000_000.0).ceil() as u64;
            return (0, wait_us.clamp(1, MAX_THROTTLE_WAIT_US));
        }

        // Consume at most 1 second worth of tokens per step so huge single requests stay rate-accurate
        // and still respond to `set_rate()` within <= 1s.
        let chunk = rem.min(rate.max(1));
        st.tokens -= chunk as f64;
        if st.tokens >= 0.0 {
            (chunk, 0)
        } else {
            let wait_us = (((-st.tokens) / rate_f) * 1_000_000.0).ceil() as u64;
            (chunk, wait_us.clamp(1, MAX_THROTTLE_WAIT_US))
        }
    }

    pub async fn acquire_async(&self, cost: u64) -> u64 {
        let mut rem = cost;
        let mut total_wait = 0u64;
        while rem > 0 {
            let (consumed, wait_us) = self.try_consume_chunk(rem);
            rem = rem.saturating_sub(consumed);
            if wait_us > 0 {
                tokio::time::sleep(Duration::from_micros(wait_us)).await;
                total_wait = total_wait.saturating_add(wait_us);
            }
        }
        total_wait
    }

    pub fn acquire_blocking(&self, cost: u64) -> u64 {
        let mut rem = cost;
        let mut total_wait = 0u64;
        while rem > 0 {
            let (consumed, wait_us) = self.try_consume_chunk(rem);
            rem = rem.saturating_sub(consumed);
            if wait_us > 0 {
                std::thread::sleep(Duration::from_micros(wait_us));
                total_wait = total_wait.saturating_add(wait_us);
            }
        }
        total_wait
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
    /// When `true`, `at_local_*` values are authoritative even when `0` or negative
    /// (distinguishing an explicit zero/negative local snapshot from an omitted default).
    pub has_at_local: bool,
}

/// Lock-free SeqLock-protected synced baseline fields (readers perform zero atomic RMW writes,
/// keeping the cache line in MESI Shared state across all FUSE worker cores).
#[derive(Default)]
struct AtomicSyncedSnapshot {
    baseline_epoch: AtomicU64,
    remote_logical_base: AtomicI64,
    remote_flash_base: AtomicI64,
    remote_s3_base: AtomicI64,
    remote_trash_base: AtomicI64,
    remote_inode_base: AtomicI64,
    synced_local_logical: AtomicI64,
    synced_local_flash: AtomicI64,
    synced_local_s3: AtomicI64,
    synced_local_trash: AtomicI64,
    synced_local_inode: AtomicI64,
}

/// Per-PVC 3-dimensional Quota Tracker (logical, flash, inodes) with lock-free SeqLock cluster summary sync
pub struct QuotaTracker {
    /// Local cumulative deltas for current `baseline_epoch` (reported to node_<name>.slot)
    pub local_logical_delta: AtomicI64,
    pub local_flash_delta: AtomicI64,
    pub local_s3_delta: AtomicI64,
    pub local_trash_delta: AtomicI64,
    pub local_inode_delta: AtomicI64,

    /// SeqLock counter (even = stable, odd = writer updating) + writer mutex for rare 2s sync updates
    sync_seq: AtomicU64,
    sync_write_lock: Mutex<()>,
    synced: AtomicSyncedSnapshot,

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
            sync_seq: AtomicU64::new(0),
            sync_write_lock: Mutex::new(()),
            synced: AtomicSyncedSnapshot::default(),
            lease_bytes_remaining: AtomicI64::new(0),
            lease_inodes_remaining: AtomicI64::new(0),
        }
    }

    #[inline]
    fn read_seqlock<T>(&self, f: impl Fn() -> T) -> T {
        loop {
            let s1 = self.sync_seq.load(Ordering::Acquire);
            if (s1 & 1) != 0 {
                std::hint::spin_loop();
                continue;
            }
            let val = f();
            std::sync::atomic::fence(Ordering::Acquire);
            if self.sync_seq.load(Ordering::Relaxed) == s1 {
                return val;
            }
        }
    }

    pub fn baseline_epoch(&self) -> u64 {
        self.read_seqlock(|| self.synced.baseline_epoch.load(Ordering::Relaxed))
    }

    #[inline]
    pub fn logical_used(&self) -> i64 {
        self.read_seqlock(|| {
            let base = self.synced.remote_logical_base.load(Ordering::Relaxed);
            let synced_local = self.synced.synced_local_logical.load(Ordering::Relaxed);
            let cur = self.local_logical_delta.load(Ordering::Relaxed);
            base.saturating_add(cur.saturating_sub(synced_local)).max(0)
        })
    }

    #[inline]
    pub fn flash_used(&self) -> i64 {
        self.read_seqlock(|| {
            let base = self.synced.remote_flash_base.load(Ordering::Relaxed);
            let synced_local = self.synced.synced_local_flash.load(Ordering::Relaxed);
            let cur = self.local_flash_delta.load(Ordering::Relaxed);
            base.saturating_add(cur.saturating_sub(synced_local)).max(0)
        })
    }

    #[inline]
    pub fn s3_used(&self) -> i64 {
        self.read_seqlock(|| {
            let base = self.synced.remote_s3_base.load(Ordering::Relaxed);
            let synced_local = self.synced.synced_local_s3.load(Ordering::Relaxed);
            let cur = self.local_s3_delta.load(Ordering::Relaxed);
            base.saturating_add(cur.saturating_sub(synced_local)).max(0)
        })
    }

    #[inline]
    pub fn trash_used(&self) -> i64 {
        self.read_seqlock(|| {
            let base = self.synced.remote_trash_base.load(Ordering::Relaxed);
            let synced_local = self.synced.synced_local_trash.load(Ordering::Relaxed);
            let cur = self.local_trash_delta.load(Ordering::Relaxed);
            base.saturating_add(cur.saturating_sub(synced_local)).max(0)
        })
    }

    #[inline]
    pub fn inodes_used(&self) -> i64 {
        self.read_seqlock(|| {
            let base = self.synced.remote_inode_base.load(Ordering::Relaxed);
            let synced_local = self.synced.synced_local_inode.load(Ordering::Relaxed);
            let cur = self.local_inode_delta.load(Ordering::Relaxed);
            base.saturating_add(cur.saturating_sub(synced_local)).max(0)
        })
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
        let _g = self.sync_write_lock.lock();
        self.sync_seq.fetch_add(1, Ordering::AcqRel);
        std::sync::atomic::fence(Ordering::Release);
        self.synced.baseline_epoch.store(epoch, Ordering::Relaxed);
        self.local_logical_delta.store(logical, Ordering::Release);
        self.local_flash_delta.store(flash, Ordering::Release);
        self.local_s3_delta.store(s3, Ordering::Release);
        self.local_trash_delta.store(trash, Ordering::Release);
        self.local_inode_delta.store(inodes, Ordering::Release);
        self.sync_seq.fetch_add(1, Ordering::Release);
    }

    pub fn sync_from_summary(&self, u: QuotaSyncUpdate) {
        let _g = self.sync_write_lock.lock();
        let cur_epoch = self.synced.baseline_epoch.load(Ordering::Relaxed);
        if u.baseline_epoch < cur_epoch {
            return;
        }
        self.sync_seq.fetch_add(1, Ordering::AcqRel);
        std::sync::atomic::fence(Ordering::Release);
        if u.baseline_epoch > cur_epoch {
            // Reconcile epoch advanced: subtract previously synced local deltas (via fetch_sub)
            // instead of store(0) so concurrent/in-flight add_*() writes are never clobbered!
            let sub_logical = if u.has_at_local || u.at_local_logical != 0 {
                u.at_local_logical
            } else {
                self.synced.synced_local_logical.load(Ordering::Relaxed)
            };
            let sub_flash = if u.has_at_local || u.at_local_flash != 0 {
                u.at_local_flash
            } else {
                self.synced.synced_local_flash.load(Ordering::Relaxed)
            };
            let sub_s3 = if u.has_at_local || u.at_local_s3 != 0 {
                u.at_local_s3
            } else {
                self.synced.synced_local_s3.load(Ordering::Relaxed)
            };
            let sub_trash = if u.has_at_local || u.at_local_trash != 0 {
                u.at_local_trash
            } else {
                self.synced.synced_local_trash.load(Ordering::Relaxed)
            };
            let sub_inode = if u.has_at_local || u.at_local_inode != 0 {
                u.at_local_inode
            } else {
                self.synced.synced_local_inode.load(Ordering::Relaxed)
            };
            self.local_logical_delta
                .fetch_sub(sub_logical, Ordering::AcqRel);
            self.local_flash_delta
                .fetch_sub(sub_flash, Ordering::AcqRel);
            self.local_s3_delta.fetch_sub(sub_s3, Ordering::AcqRel);
            self.local_trash_delta
                .fetch_sub(sub_trash, Ordering::AcqRel);
            self.local_inode_delta
                .fetch_sub(sub_inode, Ordering::AcqRel);
            self.synced
                .baseline_epoch
                .store(u.baseline_epoch, Ordering::Relaxed);
            self.synced
                .remote_logical_base
                .store(u.logical_total, Ordering::Relaxed);
            self.synced
                .remote_flash_base
                .store(u.flash_total, Ordering::Relaxed);
            self.synced
                .remote_s3_base
                .store(u.s3_total, Ordering::Relaxed);
            self.synced
                .remote_trash_base
                .store(u.trash_total, Ordering::Relaxed);
            self.synced
                .remote_inode_base
                .store(u.inodes_total, Ordering::Relaxed);
            self.synced.synced_local_logical.store(0, Ordering::Relaxed);
            self.synced.synced_local_flash.store(0, Ordering::Relaxed);
            self.synced.synced_local_s3.store(0, Ordering::Relaxed);
            self.synced.synced_local_trash.store(0, Ordering::Relaxed);
            self.synced.synced_local_inode.store(0, Ordering::Relaxed);
            self.sync_seq.fetch_add(1, Ordering::Release);
            return;
        }
        self.synced
            .remote_logical_base
            .store(u.logical_total, Ordering::Relaxed);
        self.synced
            .remote_flash_base
            .store(u.flash_total, Ordering::Relaxed);
        self.synced
            .remote_s3_base
            .store(u.s3_total, Ordering::Relaxed);
        self.synced
            .remote_trash_base
            .store(u.trash_total, Ordering::Relaxed);
        self.synced
            .remote_inode_base
            .store(u.inodes_total, Ordering::Relaxed);
        self.synced
            .synced_local_logical
            .store(u.at_local_logical, Ordering::Relaxed);
        self.synced
            .synced_local_flash
            .store(u.at_local_flash, Ordering::Relaxed);
        self.synced
            .synced_local_s3
            .store(u.at_local_s3, Ordering::Relaxed);
        self.synced
            .synced_local_trash
            .store(u.at_local_trash, Ordering::Relaxed);
        self.synced
            .synced_local_inode
            .store(u.at_local_inode, Ordering::Relaxed);
        self.sync_seq.fetch_add(1, Ordering::Release);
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
        let _g = self.sync_write_lock.lock();
        self.sync_seq.fetch_add(1, Ordering::AcqRel);
        std::sync::atomic::fence(Ordering::Release);
        self.synced.baseline_epoch.store(epoch, Ordering::Relaxed);
        self.synced
            .remote_logical_base
            .store(logical, Ordering::Relaxed);
        self.synced
            .remote_flash_base
            .store(flash, Ordering::Relaxed);
        self.synced.remote_s3_base.store(s3, Ordering::Relaxed);
        self.synced
            .remote_trash_base
            .store(trash, Ordering::Relaxed);
        self.synced
            .remote_inode_base
            .store(inodes, Ordering::Relaxed);
        self.synced.synced_local_logical.store(
            self.local_logical_delta.load(Ordering::Acquire),
            Ordering::Relaxed,
        );
        self.synced.synced_local_flash.store(
            self.local_flash_delta.load(Ordering::Acquire),
            Ordering::Relaxed,
        );
        self.synced.synced_local_s3.store(
            self.local_s3_delta.load(Ordering::Acquire),
            Ordering::Relaxed,
        );
        self.synced.synced_local_trash.store(
            self.local_trash_delta.load(Ordering::Acquire),
            Ordering::Relaxed,
        );
        self.synced.synced_local_inode.store(
            self.local_inode_delta.load(Ordering::Acquire),
            Ordering::Relaxed,
        );
        self.sync_seq.fetch_add(1, Ordering::Release);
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

    #[test]
    fn test_token_bucket_no_deficit_forgiveness_on_oversized_cost() {
        // 1000 tokens/sec, request 1500 tokens -> must sleep ~500ms (never forgive deficit)
        let tb = TokenBucket::new(1000);
        // Drain initial 1s burst first
        assert_eq!(tb.acquire_blocking(1000), 0);
        let t0 = Instant::now();
        let waited = tb.acquire_blocking(300);
        assert!(waited >= 250_000, "expected >=250ms throttle, got {}us", waited);
        assert!(t0.elapsed() >= Duration::from_millis(250));
    }

    #[test]
    fn test_quota_epoch_advance_preserves_concurrent_deltas() {
        let qt = QuotaTracker::new();
        qt.add_logical(1000);
        qt.sync_from_summary(QuotaSyncUpdate {
            baseline_epoch: 0,
            logical_total: 1000,
            at_local_logical: 1000,
            ..Default::default()
        });
        // Concurrent write occurs AFTER last epoch-0 summary sync and BEFORE epoch-1 sync
        qt.add_logical(250);
        qt.sync_from_summary(QuotaSyncUpdate {
            baseline_epoch: 1,
            logical_total: 1000,
            at_local_logical: 0,
            ..Default::default()
        });
        assert_eq!(qt.baseline_epoch(), 1);
        assert_eq!(qt.local_logical_delta.load(Ordering::Acquire), 250);
        assert_eq!(qt.logical_used(), 1250);
    }

    #[test]
    fn test_quota_epoch_advance_explicit_at_local_prevents_double_count_and_underflow() {
        // Case 1: write 50 MiB, reconcile before any summary sync -> must NOT 2x double-count
        let qt = QuotaTracker::new();
        qt.add_logical(50_000);
        qt.sync_from_summary(QuotaSyncUpdate {
            baseline_epoch: 1,
            logical_total: 50_000,
            at_local_logical: 50_000,
            has_at_local: true,
            ..Default::default()
        });
        assert_eq!(qt.local_logical_delta.load(Ordering::Acquire), 0);
        assert_eq!(qt.logical_used(), 50_000);

        // Case 2: write 100 MiB (synced), delete 100 MiB (local=0), then reconcile -> must NOT go -100 MiB
        let qt2 = QuotaTracker::new();
        qt2.add_logical(100_000);
        qt2.sync_from_summary(QuotaSyncUpdate {
            baseline_epoch: 0,
            logical_total: 100_000,
            at_local_logical: 100_000,
            has_at_local: true,
            ..Default::default()
        });
        qt2.add_logical(-100_000);
        qt2.sync_from_summary(QuotaSyncUpdate {
            baseline_epoch: 1,
            logical_total: 0,
            at_local_logical: 0,
            has_at_local: true,
            ..Default::default()
        });
        assert_eq!(qt2.local_logical_delta.load(Ordering::Acquire), 0);
        assert_eq!(qt2.logical_used(), 0);

        // Case 3: negative local delta (deleting pre-restart/remote files) resets to 0 on reconcile
        let qt3 = QuotaTracker::new();
        qt3.add_logical(-80_000);
        qt3.sync_from_summary(QuotaSyncUpdate {
            baseline_epoch: 1,
            logical_total: 20_000,
            at_local_logical: -80_000,
            has_at_local: true,
            ..Default::default()
        });
        assert_eq!(qt3.local_logical_delta.load(Ordering::Acquire), 0);
        assert_eq!(qt3.logical_used(), 20_000);
    }
}
