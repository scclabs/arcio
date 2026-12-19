use parking_lot::Mutex;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Instant;
use xxhash_rust::xxh3::xxh3_64;

/// Lock-free Time-Wheel Bloom Filter to track recently opened hot inodes
/// without touching backing filesystem `atime` (backing GPFS mounted `noatime`).
pub struct TimeWheelBloom {
    slots: Vec<Vec<AtomicU64>>,
    bits_per_slot: usize,
    slot_duration_secs: u64,
    origin: Instant,
    last_rotated_epoch: AtomicU64,
    current_idx: AtomicUsize,
    rotate_lock: Mutex<()>,
}

impl TimeWheelBloom {
    /// Default: 12 slots * 256 KiB (3 MiB total, ~2M bits/slot) rotating every `slot_duration_secs`
    pub fn new(num_slots: usize, bytes_per_slot: usize, slot_duration_secs: u64) -> Self {
        let num_slots = num_slots.max(2);
        let words = bytes_per_slot.max(4096).div_ceil(8);
        let mut slots = Vec::with_capacity(num_slots);
        for _ in 0..num_slots {
            let mut w = Vec::with_capacity(words);
            for _ in 0..words {
                w.push(AtomicU64::new(0));
            }
            slots.push(w);
        }
        Self {
            slots,
            bits_per_slot: words * 64,
            slot_duration_secs: slot_duration_secs.max(1),
            origin: Instant::now(),
            last_rotated_epoch: AtomicU64::new(0),
            current_idx: AtomicUsize::new(0),
            rotate_lock: Mutex::new(()),
        }
    }

    #[inline]
    fn current_epoch(&self) -> u64 {
        self.origin.elapsed().as_secs() / self.slot_duration_secs
    }

    fn maybe_rotate(&self) -> usize {
        let epoch = self.current_epoch();
        if epoch <= self.last_rotated_epoch.load(Ordering::Acquire) {
            return self.current_idx.load(Ordering::Acquire);
        }
        // Only serialize the rare epoch rotation; clear upcoming slots BEFORE publishing new current_idx.
        let _guard = self.rotate_lock.lock();
        let prev = self.last_rotated_epoch.load(Ordering::Relaxed);
        if epoch > prev {
            let steps = ((epoch - prev) as usize).min(self.slots.len());
            let mut idx = self.current_idx.load(Ordering::Relaxed);
            for _ in 0..steps {
                let next_idx = (idx + 1) % self.slots.len();
                for word in &self.slots[next_idx] {
                    word.store(0, Ordering::Relaxed);
                }
                idx = next_idx;
            }
            self.current_idx.store(idx, Ordering::Release);
            self.last_rotated_epoch.store(epoch, Ordering::Release);
            return idx;
        }
        self.current_idx.load(Ordering::Acquire)
    }

    #[inline]
    fn hashes(&self, ino: u64) -> (usize, usize) {
        let h1 = xxh3_64(&ino.to_le_bytes());
        let h2 = xxh3_64(&h1.to_le_bytes());
        (
            (h1 as usize) % self.bits_per_slot,
            (h2 as usize) % self.bits_per_slot,
        )
    }

    /// Mark an inode as accessed now (O(1), lock-free in steady state)
    pub fn mark_accessed(&self, ino: u64) {
        let idx = self.maybe_rotate();
        let (b1, b2) = self.hashes(ino);
        let slot = &self.slots[idx];
        slot[b1 / 64].fetch_or(1u64 << (b1 % 64), Ordering::Relaxed);
        slot[b2 / 64].fetch_or(1u64 << (b2 % 64), Ordering::Relaxed);
    }

    /// Returns true if the inode was accessed within `within_secs`.
    /// If `within_secs` is finer than one bloom slot, skips bloom so exact `mtime` age governs.
    /// Includes `+ 1` extra slot so an epoch rotation boundary never drops accesses from 1s earlier.
    pub fn was_accessed_within(&self, ino: u64, within_secs: u64) -> bool {
        if within_secs == 0 || within_secs < self.slot_duration_secs {
            return false;
        }
        let idx = self.maybe_rotate();
        let (b1, b2) = self.hashes(ino);
        let check_slots = within_secs
            .div_ceil(self.slot_duration_secs)
            .saturating_add(1)
            .min(self.slots.len() as u64) as usize;
        for off in 0..check_slots {
            let s_idx = (idx + self.slots.len() - off) % self.slots.len();
            let slot = &self.slots[s_idx];
            let m1 = slot[b1 / 64].load(Ordering::Relaxed) & (1u64 << (b1 % 64));
            let m2 = slot[b2 / 64].load(Ordering::Relaxed) & (1u64 << (b2 % 64));
            if m1 != 0 && m2 != 0 {
                return true;
            }
        }
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn test_time_wheel_bloom_concurrent_mark_and_query() {
        let bloom = Arc::new(TimeWheelBloom::new(4, 4096, 2));
        let mut handles = Vec::new();
        for t in 0..8u64 {
            let b = bloom.clone();
            handles.push(std::thread::spawn(move || {
                for i in 0..200u64 {
                    let ino = t * 1000 + i + 1;
                    b.mark_accessed(ino);
                    assert!(b.was_accessed_within(ino, 4));
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        // Querying with within_secs < slot_duration_secs intentionally returns false so exact mtime governs
        assert!(!bloom.was_accessed_within(1, 1));
        // Unseen inode should not be marked in empty/sparse bloom
        assert!(!bloom.was_accessed_within(999_999_999, 4));
    }
}
