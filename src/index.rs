pub const MAX_INDEX_ENTRIES: usize = 100_000;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IndexEntry {
    pub device_id: u32,
    pub timestamp_ms: u64,
    pub wal_offset: u64,
}

#[derive(Debug)]
pub struct BoundedIndex {
    entries: Vec<IndexEntry>,
    next_slot: usize,
}

impl BoundedIndex {
    pub fn new() -> Self {
        Self {
            entries: Vec::with_capacity(MAX_INDEX_ENTRIES),
            next_slot: 0,
        }
    }

    pub fn insert(&mut self, device_id: u32, timestamp_ms: u64, wal_offset: u64) {
        let entry = IndexEntry {
            device_id,
            timestamp_ms,
            wal_offset,
        };

        if self.entries.len() < MAX_INDEX_ENTRIES {
            self.entries.push(entry);
        } else {
            self.entries[self.next_slot] = entry;
        }
        self.next_slot = (self.next_slot + 1) % MAX_INDEX_ENTRIES;
    }

    pub fn get(&self, device_id: u32, timestamp_ms: u64) -> Option<u64> {
        if self.entries.len() < MAX_INDEX_ENTRIES {
            return self
                .entries
                .iter()
                .rev()
                .find(|entry| entry.device_id == device_id && entry.timestamp_ms == timestamp_ms)
                .map(|entry| entry.wal_offset);
        }

        let mut slot = (self.next_slot + self.entries.len() - 1) % self.entries.len();
        for _ in 0..self.entries.len() {
            let entry = self.entries[slot];
            if entry.device_id == device_id && entry.timestamp_ms == timestamp_ms {
                return Some(entry.wal_offset);
            }
            slot = if slot == 0 {
                self.entries.len() - 1
            } else {
                slot - 1
            };
        }
        None
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }
}

impl Default for BoundedIndex {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::{BoundedIndex, MAX_INDEX_ENTRIES};

    #[test]
    fn evicts_oldest_entries_after_reaching_capacity() {
        let mut index = BoundedIndex::new();
        for timestamp in 0..=MAX_INDEX_ENTRIES {
            index.insert(1, timestamp as u64, timestamp as u64 * 24);
        }

        assert_eq!(index.len(), MAX_INDEX_ENTRIES);
        assert_eq!(index.get(1, 0), None);
        assert_eq!(
            index.get(1, MAX_INDEX_ENTRIES as u64),
            Some(24 * MAX_INDEX_ENTRIES as u64)
        );
    }

    #[test]
    fn duplicate_keys_resolve_to_the_latest_wal_offset() {
        let mut index = BoundedIndex::new();
        index.insert(3, 42, 24);
        index.insert(3, 42, 48);

        assert_eq!(index.get(3, 42), Some(48));
    }

    #[test]
    fn duplicate_keys_resolve_correctly_after_ring_wraparound() {
        let mut index = BoundedIndex::new();
        index.insert(9, 0, 0);
        index.insert(3, 42, 24);
        for timestamp in 2..MAX_INDEX_ENTRIES as u64 {
            index.insert(1, timestamp, timestamp * 24);
        }
        index.insert(3, 42, 24_000_000);

        assert_eq!(index.get(3, 42), Some(24_000_000));
    }
}
