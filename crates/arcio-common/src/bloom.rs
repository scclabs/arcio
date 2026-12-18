use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};
use xxhash_rust::xxh3::xxh3_64;

/// Lock-free Time-Wheel Bloom Filter to track recently opened hot inodes
/// without touching backing filesystem `atime` (backing GPFS mounted `noatime`).
pub struct TimeWheelBloom {
    slots: Vec<Vec<AtomicU64>>,
    bits_per_slot: usize,
    slot_duration_secs: u64,
    last_rotated_epoch: AtomicU64,
    current_idx: AtomicUsize,
}

impl TimeWheelBloom {
    /// Default: 12 slots * 256 KiB (3 MiB total, ~2M bits/slot) rotating every `slot_duration_secs`
    pub fn new(num_slots: usize, bytes_per_slot: usize, slot_duration_secs: u64) -> Self {
        let num_slots = num_slots.max(2);
        let words = (bytes_per_slot.max(4096) + 7) / 8;
        let mut slots = Vec::with_capacity(num_slots);
        for _ in 0..num_slots {
            let mut w = Vec::with_capacity(words);
            for _ in 0..words {
                w.push(AtomicU64::new(0));
            }
            slots.push(w);
        }
        let now_epoch = now_secs() / slot_duration_secs.max(1);
        Self {
            slots,
            bits_per_slot: words * 64,
            slot_duration_secs: slot_duration_secs.max(1),
            last_rotated_epoch: AtomicU64::new(now_epoch),
            current_idx: AtomicUsize::new(0),
        }
    }

    fn maybe_rotate(&self) -> usize {
        let epoch = now_secs() / self.slot_duration_secs;
        let prev = self.last_rotated_epoch.load(Ordering::Relaxed);
        if epoch > prev
            && self
                .last_rotated_epoch
                .compare_exchange(prev, epoch, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
        {
            let steps = ((epoch - prev) as usize).min(self.slots.len());
            let mut idx = self.current_idx.load(Ordering::Acquire);
            for _ in 0..steps {
                idx = (idx + 1) % self.slots.len();
                for word in &self.slots[idx] {
                    word.store(0, Ordering::Relaxed);
                }
            }
            self.current_idx.store(idx, Ordering::Release);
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

    /// Mark an inode as accessed now (O(1), wait-free)
    pub fn mark_accessed(&self, ino: u64) {
        let idx = self.maybe_rotate();
        let (b1, b2) = self.hashes(ino);
        let slot = &self.slots[idx];
        slot[b1 / 64].fetch_or(1u64 << (b1 % 64), Ordering::Relaxed);
        slot[b2 / 64].fetch_or(1u64 << (b2 % 64), Ordering::Relaxed);
    }

    /// Returns true if the inode was accessed within `within_secs`.
    /// If `within_secs` is finer than one bloom slot, skips bloom so exact `mtime` age governs.
    pub fn was_accessed_within(&self, ino: u64, within_secs: u64) -> bool {
        if within_secs < self.slot_duration_secs {
            return false;
        }
        let idx = self.maybe_rotate();
        let (b1, b2) = self.hashes(ino);
        let check_slots = ((within_secs + self.slot_duration_secs - 1) / self.slot_duration_secs)
            .max(1) as usize;
        let check_slots = check_slots.min(self.slots.len());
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

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}
