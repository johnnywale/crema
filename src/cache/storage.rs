//! Moka cache wrapper for local storage.

use crate::config::CacheConfig;
use crate::types::{CacheStats, SlotHandover};
use bytes::Bytes;
use moka::future::Cache;
use moka::notification::RemovalCause;
use moka::Expiry;
use parking_lot::RwLock;
use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicU16, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Slot ID for slot-based key routing.
pub type SlotId = u16;

/// Total number of slots (matching Redis Cluster).
pub const TOTAL_SLOTS: u16 = 1024;

/// Index of the keys held in each slot.
type SlotIndex = HashMap<SlotId, BTreeSet<Bytes>>;

/// A cached value together with its per-entry expiration.
#[derive(Clone)]
struct StoredValue {
    value: Bytes,
    /// Absolute expiration time in milliseconds since Unix epoch.
    /// None for entries that only follow the cache-wide default TTL.
    expires_at_ms: Option<u64>,
    origin: Origin,
}

/// Where an entry in a shard comes from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Origin {
    /// A client has written it.
    Client,
    /// A slot migration copied it here and no client has written it since.
    Import,
    /// It was here when the shard got a slot back that it had given away. The other
    /// shard may have a newer value.
    Leftover,
}

/// What a shard knows about a key, see `CacheStorage::read`.
#[derive(Clone, Debug, Default)]
pub struct StoredRead {
    pub value: Option<Bytes>,

    /// Set if the shard has given the key's slot to another shard, to the topology
    /// epoch of that move.
    pub slot_moved: Option<u64>,

    /// Set if the shard already had the value when it got the slot back. While the slot
    /// is migrating, the shard it comes from may have a newer one.
    pub is_leftover: bool,
}

/// Per-entry expiration policy.
///
/// An entry written with its own TTL expires at that time. Every other entry
/// uses the configured default TTL, if any.
struct EntryExpiry {
    default_ttl: Option<Duration>,
}

impl EntryExpiry {
    fn time_left(&self, value: &StoredValue) -> Option<Duration> {
        match value.expires_at_ms {
            Some(expires_at_ms) => Some(Duration::from_millis(
                expires_at_ms.saturating_sub(now_ms()),
            )),
            None => self.default_ttl,
        }
    }
}

impl Expiry<Bytes, StoredValue> for EntryExpiry {
    fn expire_after_create(
        &self,
        _key: &Bytes,
        value: &StoredValue,
        _created_at: Instant,
    ) -> Option<Duration> {
        self.time_left(value)
    }

    fn expire_after_update(
        &self,
        _key: &Bytes,
        value: &StoredValue,
        _updated_at: Instant,
        _duration_until_expiry: Option<Duration>,
    ) -> Option<Duration> {
        // The new value replaces the old one's expiration, including clearing it.
        self.time_left(value)
    }
}

/// Current time in milliseconds since Unix epoch.
fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u128::from(u64::MAX)) as u64
}

/// Local cache storage backed by Moka.
pub struct CacheStorage {
    /// The underlying Moka cache.
    cache: Cache<Bytes, StoredValue>,

    /// Hit counter for statistics.
    hits: AtomicU64,

    /// Miss counter for statistics.
    misses: AtomicU64,

    /// Total key and value bytes held by the cache.
    ///
    /// Tracked here because `max_capacity` limits the number of entries, so
    /// Moka's own weighted size is an entry count.
    size_bytes: Arc<AtomicU64>,

    /// Optional slot index for O(1) slot-based key lookups.
    /// Maps slot_id -> set of keys in that slot.
    /// This is only populated when slot indexing is enabled.
    slot_index: Arc<RwLock<Option<SlotIndex>>>,

    /// Configurable total number of slots (default: TOTAL_SLOTS).
    total_slots: Arc<AtomicU16>,

    /// Slots this shard has released or acquired again, by slot. The flag tells if
    /// the slot is released. Changed only by the shard's Raft log.
    handovers: RwLock<HashMap<SlotId, (SlotHandover, bool)>>,
}

impl CacheStorage {
    /// Create a new cache storage with the given configuration.
    pub fn new(config: &CacheConfig) -> Self {
        let size_bytes = Arc::new(AtomicU64::new(0));
        let slot_index: Arc<RwLock<Option<SlotIndex>>> = Arc::new(RwLock::new(None));
        let total_slots = Arc::new(AtomicU16::new(TOTAL_SLOTS));

        // Keep the derived state in step with entries Moka drops on its own
        // (capacity eviction, TTL, TTI) as well as explicit removals.
        let listener_size = size_bytes.clone();
        let listener_index = slot_index.clone();
        let listener_slots = total_slots.clone();
        let on_removal = move |key: Arc<Bytes>, stored: StoredValue, cause: RemovalCause| {
            listener_size.fetch_sub(entry_size(&key, &stored.value), Ordering::Relaxed);
            // A replaced key is still in the cache, so it keeps its slot entry.
            if cause != RemovalCause::Replaced {
                Self::remove_key_from_index(
                    &listener_index,
                    listener_slots.load(Ordering::Relaxed),
                    &key,
                );
            }
        };

        let mut builder = Cache::builder()
            .max_capacity(config.max_capacity)
            .expire_after(EntryExpiry {
                default_ttl: config.default_ttl,
            })
            .eviction_listener(on_removal);

        // Set TTI if configured
        if let Some(tti) = config.default_tti {
            builder = builder.time_to_idle(tti);
        }

        Self {
            cache: builder.build(),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            size_bytes,
            slot_index,
            total_slots,
            handovers: RwLock::new(HashMap::new()),
        }
    }

    /// Enable slot indexing for O(1) slot-based key lookups.
    ///
    /// When enabled, the storage maintains an index mapping slot_id -> keys.
    /// This enables efficient scanning for migration without O(N) iteration per batch.
    ///
    /// If `rebuild` is true, rebuilds the index from existing data (O(N) once).
    pub fn enable_slot_indexing(&self) {
        let mut guard = self.slot_index.write();
        if guard.is_none() {
            let mut index = SlotIndex::new();

            // Build index from existing data (O(N) once)
            for (key_arc, _) in self.cache.iter() {
                let key = (*key_arc).clone();
                let slot = self.instance_key_to_slot(&key);
                index.entry(slot).or_default().insert(key);
            }

            *guard = Some(index);
        }
    }

    /// Set the total number of slots for this storage instance.
    /// Must be called before `enable_slot_indexing()`.
    pub fn set_total_slots(&self, total_slots: u16) {
        self.total_slots.store(total_slots, Ordering::Relaxed);
    }

    /// Check if slot indexing is enabled.
    pub fn has_slot_indexing(&self) -> bool {
        self.slot_index.read().is_some()
    }

    /// Compute the slot for a key using CRC16 (XMODEM variant) with the default TOTAL_SLOTS.
    #[inline]
    pub fn key_to_slot(key: &[u8]) -> SlotId {
        let crc = crc16(key);
        crc % TOTAL_SLOTS
    }

    /// Compute the slot for a key using this instance's configured total_slots.
    #[inline]
    fn instance_key_to_slot(&self, key: &[u8]) -> SlotId {
        let crc = crc16(key);
        crc % self.total_slots.load(Ordering::Relaxed)
    }

    /// Add a key to the slot index.
    ///
    /// Call this after the key is in the cache. Moka runs the removal listener
    /// for the previous entry before the insert returns, so indexing first
    /// would let that listener drop the key again.
    fn add_to_slot_index(&self, key: Bytes) {
        if let Some(ref mut index) = *self.slot_index.write() {
            let slot = self.instance_key_to_slot(&key);
            index.entry(slot).or_default().insert(key);
        }
    }

    /// Remove a key from the slot index.
    fn remove_from_slot_index(&self, key: &Bytes) {
        Self::remove_key_from_index(
            &self.slot_index,
            self.total_slots.load(Ordering::Relaxed),
            key,
        );
    }

    fn remove_key_from_index(
        slot_index: &RwLock<Option<SlotIndex>>,
        total_slots: u16,
        key: &Bytes,
    ) {
        if let Some(ref mut index) = *slot_index.write() {
            let slot = crc16(key) % total_slots;
            if let Some(keys) = index.get_mut(&slot) {
                keys.remove(key);
                if keys.is_empty() {
                    index.remove(&slot);
                }
            }
        }
    }

    /// Scan keys belonging to a specific slot with cursor-based pagination.
    ///
    /// Returns (keys, next_cursor). If next_cursor is None, all keys have been scanned.
    /// Uses the slot index for O(keys_in_slot) instead of O(total_keys) iteration.
    pub fn scan_slot_keys(
        &self,
        slot_id: SlotId,
        cursor: Option<&[u8]>,
        limit: usize,
    ) -> (Vec<Bytes>, Option<Bytes>) {
        let guard = self.slot_index.read();

        if let Some(ref index) = *guard {
            // Fast path: use slot index
            if let Some(slot_keys) = index.get(&slot_id) {
                let cursor_bytes = cursor.map(Bytes::copy_from_slice);
                let mut keys = Vec::with_capacity(limit.min(slot_keys.len()));
                let mut next_cursor = None;

                // Use BTreeSet's range iteration for efficient cursor-based scanning
                let iter = if let Some(ref c) = cursor_bytes {
                    // Start from the key after cursor
                    slot_keys.range::<Bytes, _>((
                        std::ops::Bound::Excluded(c.clone()),
                        std::ops::Bound::Unbounded,
                    ))
                } else {
                    slot_keys.range::<Bytes, _>(..)
                };

                for key in iter {
                    keys.push(key.clone());
                    if keys.len() >= limit {
                        next_cursor = Some(key.clone());
                        break;
                    }
                }

                return (keys, next_cursor);
            }
            // Slot not in index - no keys
            return (Vec::new(), None);
        }

        // Slow path: no slot index, fall back to full iteration
        self.scan_slot_keys_slow(slot_id, cursor, limit)
    }

    /// Slow path for slot scanning when index is not available.
    fn scan_slot_keys_slow(
        &self,
        slot_id: SlotId,
        cursor: Option<&[u8]>,
        limit: usize,
    ) -> (Vec<Bytes>, Option<Bytes>) {
        // Moka iterates in arbitrary order, so sort the slot's keys first.
        // Otherwise the cursor would skip smaller keys that come up later.
        let mut keys: Vec<Bytes> = self
            .cache
            .iter()
            .map(|(key_arc, _)| (*key_arc).clone())
            .filter(|key| cursor.map_or(true, |c| key.as_ref() > c))
            .filter(|key| self.instance_key_to_slot(key) == slot_id)
            .collect();
        keys.sort_unstable();

        let next_cursor = if keys.len() >= limit {
            keys.truncate(limit);
            keys.last().cloned()
        } else {
            None
        };

        (keys, next_cursor)
    }

    /// Count keys in a specific slot.
    pub fn count_slot_keys(&self, slot_id: SlotId) -> u64 {
        let guard = self.slot_index.read();
        if let Some(ref index) = *guard {
            index.get(&slot_id).map(|s| s.len() as u64).unwrap_or(0)
        } else {
            // Slow path
            let total_slots = self.total_slots.load(Ordering::Relaxed);
            self.cache
                .iter()
                .filter(|(k, _)| {
                    let crc = crc16(k);
                    crc % total_slots == slot_id
                })
                .count() as u64
        }
    }

    /// Get all keys in a specific slot.
    pub fn get_slot_keys(&self, slot_id: SlotId) -> Vec<Bytes> {
        let guard = self.slot_index.read();
        if let Some(ref index) = *guard {
            index
                .get(&slot_id)
                .map(|s| s.iter().cloned().collect())
                .unwrap_or_default()
        } else {
            let total_slots = self.total_slots.load(Ordering::Relaxed);
            self.cache
                .iter()
                .filter(|(k, _)| {
                    let crc = crc16(k);
                    crc % total_slots == slot_id
                })
                .map(|(k, _)| (*k).clone())
                .collect()
        }
    }

    /// Get a value from the cache.
    pub async fn get(&self, key: &[u8]) -> Option<Bytes> {
        self.lookup(key).await.map(|stored| stored.value)
    }

    /// Get a value and whether the shard is the one to ask for it.
    pub async fn read(&self, key: &[u8]) -> StoredRead {
        // The slot can move away or come back during the read
        let moved_before = self.slot_released_at(key);
        let stored = self.lookup(key).await;
        StoredRead {
            slot_moved: moved_before.or_else(|| self.slot_released_at(key)),
            is_leftover: stored
                .as_ref()
                .is_some_and(|stored| stored.origin == Origin::Leftover),
            value: stored.map(|stored| stored.value),
        }
    }

    async fn lookup(&self, key: &[u8]) -> Option<StoredValue> {
        let key = Bytes::copy_from_slice(key);
        let stored = self.cache.get(&key).await;

        if stored.is_some() {
            self.hits.fetch_add(1, Ordering::Relaxed);
        } else {
            self.misses.fetch_add(1, Ordering::Relaxed);
        }

        stored
    }

    /// Check if a key exists in the cache.
    pub fn contains(&self, key: &[u8]) -> bool {
        let key = Bytes::copy_from_slice(key);
        self.cache.contains_key(&key)
    }

    /// Insert a key-value pair into the cache.
    ///
    /// Any TTL a previous write set for this key is cleared.
    pub async fn insert(&self, key: Bytes, value: Bytes) {
        self.store(key, value, None, Origin::Client).await;
    }

    /// Insert a key-value pair with a custom TTL.
    ///
    /// The absolute expiration time is stored with the entry, so snapshots
    /// can include it for proper recovery.
    pub async fn insert_with_ttl(&self, key: Bytes, value: Bytes, ttl: Duration) {
        // Saturating operations prevent overflow for very long TTLs
        let ttl_ms = ttl.as_millis().min(u128::from(u64::MAX)) as u64;
        self.insert_with_expiration(key, value, now_ms().saturating_add(ttl_ms))
            .await;
    }

    /// Insert a key-value pair with an absolute expiration time.
    ///
    /// An entry that has already expired still overwrites the key: the older
    /// value is removed instead of being left behind.
    pub async fn insert_with_expiration(&self, key: Bytes, value: Bytes, expires_at_ms: u64) {
        if expires_at_ms > now_ms() {
            self.store(key, value, Some(expires_at_ms), Origin::Client)
                .await;
        } else {
            self.invalidate(&key).await;
        }
    }

    /// Record that this shard released a slot or acquired it again. Only the
    /// latest handover of a slot counts.
    ///
    /// Must not run concurrently with writes to the slot.
    pub async fn record_handover(&self, handover: SlotHandover, is_released: bool) {
        let last = self.handovers.read().get(&handover.slot_id).copied();
        if last.is_some_and(|(last, _)| handover.epoch <= last.epoch) {
            return;
        }

        // Clients wrote to the other shard in between. What is still here must not
        // win over what the migration brings back. Mark it before reads can find that
        // the slot is here again.
        if !is_released && last.is_some_and(|(_, was_released)| was_released) {
            for key in self.indexed_slot_keys(handover.slot_id, handover.total_slots) {
                self.set_origin(key, Origin::Leftover).await;
            }
        }
        self.handovers
            .write()
            .insert(handover.slot_id, (handover, is_released));
    }

    /// Delete all entries of a slot if this shard released it by the given epoch and has
    /// not acquired it again.
    pub async fn clear_released_slot(&self, slot: SlotHandover) {
        let last = self.handovers.read().get(&slot.slot_id).copied();
        if last.is_some_and(|(last, is_released)| is_released && last.epoch <= slot.epoch) {
            self.clear_slot(slot.slot_id, slot.total_slots).await;
        }
    }

    /// Delete all entries of a slot.
    pub async fn clear_slot(&self, slot_id: SlotId, total_slots: u16) {
        for key in self.indexed_slot_keys(slot_id, total_slots) {
            self.invalidate(&key).await;
        }
    }

    /// Get all keys in a slot, after enabling the slot index if it is not yet.
    fn indexed_slot_keys(&self, slot_id: SlotId, total_slots: u16) -> Vec<Bytes> {
        if !self.has_slot_indexing() {
            self.set_total_slots(total_slots);
            self.enable_slot_indexing();
        }
        self.get_slot_keys(slot_id)
    }

    /// The topology epoch at which this shard released the slot of a key, if it did.
    pub fn slot_released_at(&self, key: &[u8]) -> Option<u64> {
        let handovers = self.handovers.read();
        let total_slots = handovers.values().next()?.0.total_slots;
        match handovers.get(&(crc16(key) % total_slots)) {
            Some((handover, true)) => Some(handover.epoch),
            _ => None,
        }
    }

    /// Get the latest handover of each slot and whether it released the slot.
    pub fn handovers(&self) -> Vec<(SlotHandover, bool)> {
        self.handovers.read().values().copied().collect()
    }

    /// Replace the handovers with those from a snapshot.
    pub fn restore_handovers(&self, handovers: Vec<(SlotHandover, bool)>) {
        *self.handovers.write() = handovers
            .into_iter()
            .map(|entry| (entry.0.slot_id, entry))
            .collect();
    }

    /// Insert an entry copied by a slot migration, unless the shard has the key from a
    /// client or an earlier import. A leftover is replaced.
    ///
    /// Calls for the same key must not run concurrently with other writes to it.
    pub async fn import(&self, key: Bytes, value: Bytes, expires_at_ms: Option<u64>) {
        let current = self.cache.get(&key).await.map(|stored| stored.origin);
        if !matches!(current, None | Some(Origin::Leftover)) {
            return;
        }
        if expires_at_ms.is_some_and(|at| at <= now_ms()) {
            self.invalidate(&key).await;
        } else {
            self.store(key, value, expires_at_ms, Origin::Import).await;
        }
    }

    /// Remove an entry that `import` inserted, unless a client has written the key
    /// since.
    ///
    /// Calls for the same key must not run concurrently with other writes to it.
    pub async fn revoke_import(&self, key: &[u8]) {
        let stored = self.cache.get(&Bytes::copy_from_slice(key)).await;
        if stored.is_some_and(|stored| stored.origin == Origin::Import) {
            self.invalidate(key).await;
        }
    }

    /// Get the keys of all entries that `import` inserted and that no client has
    /// written since.
    pub fn imported_keys(&self) -> Vec<Bytes> {
        self.keys_from(Origin::Import)
    }

    /// Get the keys of all entries that were here when the shard got their slot back
    /// and that have not been written since.
    pub fn leftover_keys(&self) -> Vec<Bytes> {
        self.keys_from(Origin::Leftover)
    }

    fn keys_from(&self, origin: Origin) -> Vec<Bytes> {
        self.cache
            .iter()
            .filter(|(_, stored)| stored.origin == origin)
            .map(|(key, _)| (*key).clone())
            .collect()
    }

    /// Mark an existing entry as inserted by `import`.
    pub async fn mark_imported(&self, key: Bytes) {
        self.set_origin(key, Origin::Import).await;
    }

    /// Mark an existing entry as a leftover, see `leftover_keys`.
    pub async fn mark_leftover(&self, key: Bytes) {
        self.set_origin(key, Origin::Leftover).await;
    }

    async fn set_origin(&self, key: Bytes, origin: Origin) {
        if let Some(stored) = self.cache.get(&key).await {
            self.store(key, stored.value, stored.expires_at_ms, origin)
                .await;
        }
    }

    async fn store(&self, key: Bytes, value: Bytes, expires_at_ms: Option<u64>, origin: Origin) {
        self.size_bytes
            .fetch_add(entry_size(&key, &value), Ordering::Relaxed);
        self.cache
            .insert(
                key.clone(),
                StoredValue {
                    value,
                    expires_at_ms,
                    origin,
                },
            )
            .await;
        self.add_to_slot_index(key);
    }

    /// Invalidate (remove) a key from the cache.
    pub async fn invalidate(&self, key: &[u8]) {
        let key = Bytes::copy_from_slice(key);
        self.remove_from_slot_index(&key);
        self.cache.invalidate(&key).await;
    }

    /// Invalidate all entries in the cache.
    pub fn invalidate_all(&self) {
        // Clear slot index
        if let Some(ref mut index) = *self.slot_index.write() {
            index.clear();
        }
        self.cache.invalidate_all();
    }

    /// Get the number of entries in the cache.
    pub fn entry_count(&self) -> u64 {
        self.cache.entry_count()
    }

    /// Get the total size of the cached keys and values in bytes.
    pub fn weighted_size(&self) -> u64 {
        self.size_bytes.load(Ordering::Relaxed)
    }

    /// Get cache statistics.
    pub fn stats(&self) -> CacheStats {
        CacheStats {
            entry_count: self.cache.entry_count(),
            weighted_size: self.weighted_size(),
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
        }
    }

    /// Run pending maintenance tasks (cleanup expired entries, etc.).
    pub async fn run_pending_tasks(&self) {
        self.cache.run_pending_tasks().await;
    }

    /// Iterate over all entries in the cache.
    ///
    /// Returns an iterator over (key, value) pairs. The iterator visits entries
    /// in arbitrary order and does not update popularity estimators or reset
    /// idle timers.
    ///
    /// Note: Due to concurrent access, newly inserted entries may or may not
    /// appear in the iteration, but removed entries will not be returned.
    pub fn iter(&self) -> impl Iterator<Item = (Arc<Bytes>, Bytes)> + '_ {
        self.cache.iter().map(|(key, stored)| (key, stored.value))
    }

    /// Collect all entries for snapshot creation (without expiration times).
    ///
    /// Returns a vector of (key, value) pairs representing the current cache state.
    /// This is used for creating Raft snapshots to transfer state to followers.
    ///
    /// Note: This is a point-in-time snapshot. Concurrent modifications may not
    /// be fully captured.
    pub fn collect_entries(&self) -> Vec<(Bytes, Bytes)> {
        self.iter().map(|(k, v)| ((*k).clone(), v)).collect()
    }

    /// Collect all entries with their expiration times for snapshot creation.
    ///
    /// Returns a vector of (key, value, expires_at_ms) tuples.
    /// expires_at_ms is None for entries without TTL.
    ///
    /// Note: This is a point-in-time snapshot. Concurrent modifications may not
    /// be fully captured.
    pub fn collect_entries_with_expiration(&self) -> Vec<(Bytes, Bytes, Option<u64>)> {
        self.cache
            .iter()
            .map(|(k, stored)| ((*k).clone(), stored.value, stored.expires_at_ms))
            .collect()
    }

    /// Get the expiration time for a key.
    ///
    /// Returns None if the key has no expiration or doesn't exist.
    ///
    /// This scans the cache, because Moka's lookup is async. Use
    /// `get_with_expiration` from async code.
    pub fn get_expiration(&self, key: &[u8]) -> Option<u64> {
        self.cache
            .iter()
            .find(|(k, _)| k.as_ref() == key)
            .and_then(|(_, stored)| stored.expires_at_ms)
    }

    /// Get a value together with its absolute expiration time.
    ///
    /// Unlike `get`, this does not count towards the hit and miss statistics.
    pub async fn get_with_expiration(&self, key: &[u8]) -> Option<(Bytes, Option<u64>)> {
        let key = Bytes::copy_from_slice(key);
        self.cache
            .get(&key)
            .await
            .map(|stored| (stored.value, stored.expires_at_ms))
    }
}

impl std::fmt::Debug for CacheStorage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CacheStorage")
            .field("entry_count", &self.entry_count())
            .field("weighted_size", &self.weighted_size())
            .field("slot_indexed", &self.has_slot_indexing())
            .finish()
    }
}

/// Size of an entry in bytes (key plus value).
fn entry_size(key: &Bytes, value: &Bytes) -> u64 {
    (key.len() + value.len()) as u64
}

/// CRC16 implementation for slot hashing (XMODEM variant, matching Redis Cluster).
///
/// This uses the CRC-16-CCITT polynomial (0x1021) with initial value 0.
#[inline]
pub fn crc16(data: &[u8]) -> u16 {
    let mut crc: u16 = 0;

    for byte in data {
        crc ^= (*byte as u16) << 8;
        for _ in 0..8 {
            if crc & 0x8000 != 0 {
                crc = (crc << 1) ^ 0x1021;
            } else {
                crc <<= 1;
            }
        }
    }

    crc
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_config() -> CacheConfig {
        CacheConfig {
            max_capacity: 1000,
            default_ttl: Some(Duration::from_secs(60)),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn test_insert_and_get() {
        let storage = CacheStorage::new(&test_config());

        let key = Bytes::from("key1");
        let value = Bytes::from("value1");

        storage.insert(key.clone(), value.clone()).await;

        let result = storage.get(b"key1").await;
        assert_eq!(result, Some(value));
    }

    #[tokio::test]
    async fn test_contains() {
        let storage = CacheStorage::new(&test_config());

        let key = Bytes::from("key1");
        let value = Bytes::from("value1");

        assert!(!storage.contains(b"key1"));

        storage.insert(key, value).await;

        assert!(storage.contains(b"key1"));
    }

    #[tokio::test]
    async fn test_invalidate() {
        let storage = CacheStorage::new(&test_config());

        let key = Bytes::from("key1");
        let value = Bytes::from("value1");

        storage.insert(key, value).await;
        assert!(storage.contains(b"key1"));

        storage.invalidate(b"key1").await;
        assert!(!storage.contains(b"key1"));
    }

    #[tokio::test]
    async fn test_invalidate_all() {
        let storage = CacheStorage::new(&test_config());

        storage
            .insert(Bytes::from("key1"), Bytes::from("value1"))
            .await;
        storage
            .insert(Bytes::from("key2"), Bytes::from("value2"))
            .await;

        // Sync to ensure entries are written
        storage.cache.run_pending_tasks().await;

        storage.invalidate_all();

        // Note: invalidate_all is lazy, so we need to wait and run tasks
        tokio::time::sleep(Duration::from_millis(50)).await;
        storage.cache.run_pending_tasks().await;

        assert_eq!(storage.entry_count(), 0);
    }

    #[tokio::test]
    async fn test_stats() {
        let storage = CacheStorage::new(&test_config());

        storage
            .insert(Bytes::from("key1"), Bytes::from("value1"))
            .await;

        // Ensure entry is written
        storage.cache.run_pending_tasks().await;

        // Hit
        let _ = storage.get(b"key1").await;
        // Miss
        let _ = storage.get(b"nonexistent").await;

        let stats = storage.stats();
        assert_eq!(stats.entry_count, 1);
        assert_eq!(stats.hits, 1);
        assert_eq!(stats.misses, 1);
    }

    #[tokio::test]
    async fn test_entry_ttl_expires_and_plain_put_clears_it() {
        let storage = CacheStorage::new(&test_config());
        let ttl = Duration::from_millis(100);

        storage
            .insert_with_ttl(Bytes::from("short"), Bytes::from("v"), ttl)
            .await;
        storage
            .insert_with_ttl(Bytes::from("kept"), Bytes::from("v1"), ttl)
            .await;
        storage.insert(Bytes::from("kept"), Bytes::from("v2")).await;

        assert_eq!(storage.get(b"short").await, Some(Bytes::from("v")));
        assert!(storage.get_expiration(b"short").is_some());
        assert!(storage.get_expiration(b"kept").is_none());

        tokio::time::sleep(Duration::from_millis(200)).await;

        assert_eq!(storage.get(b"short").await, None);
        assert!(!storage.contains(b"short"));
        assert_eq!(storage.get(b"kept").await, Some(Bytes::from("v2")));
        assert_eq!(storage.collect_entries().len(), 1);
    }

    #[tokio::test]
    async fn test_entry_ttl_can_outlive_default_ttl() {
        let storage = CacheStorage::new(&CacheConfig {
            default_ttl: Some(Duration::from_millis(50)),
            ..Default::default()
        });

        storage
            .insert_with_ttl(
                Bytes::from("long"),
                Bytes::from("v"),
                Duration::from_secs(60),
            )
            .await;
        storage
            .insert(Bytes::from("default"), Bytes::from("v"))
            .await;

        tokio::time::sleep(Duration::from_millis(150)).await;

        assert!(storage.get(b"long").await.is_some());
        assert!(storage.get(b"default").await.is_none());
    }

    #[tokio::test]
    async fn test_already_expired_write_removes_old_value() {
        let storage = CacheStorage::new(&test_config());

        storage.insert(Bytes::from("k"), Bytes::from("old")).await;
        storage
            .insert_with_expiration(Bytes::from("k"), Bytes::from("new"), 1)
            .await;

        assert_eq!(storage.get(b"k").await, None);
    }

    #[tokio::test]
    async fn test_only_untouched_imports_are_revoked() {
        let storage = CacheStorage::new(&test_config());
        storage
            .insert(Bytes::from("client"), Bytes::from("v"))
            .await;
        for key in ["client", "copied", "rewritten"] {
            storage
                .import(Bytes::from(key), Bytes::from("old"), None)
                .await;
        }
        storage
            .insert(Bytes::from("rewritten"), Bytes::from("old"))
            .await;
        assert_eq!(storage.imported_keys(), vec![Bytes::from("copied")]);

        for key in ["client", "copied", "rewritten"] {
            storage.revoke_import(key.as_bytes()).await;
        }
        assert_eq!(storage.get(b"client").await, Some(Bytes::from("v")));
        assert_eq!(storage.get(b"copied").await, None);
        assert_eq!(storage.get(b"rewritten").await, Some(Bytes::from("old")));
    }

    #[tokio::test]
    async fn test_capacity_counts_entries_and_size_counts_bytes() {
        let storage = CacheStorage::new(&CacheConfig {
            max_capacity: 100,
            ..Default::default()
        });

        // 50 entries of about 1KB fit in a cache of 100 entries
        for i in 0..50 {
            storage
                .insert(
                    Bytes::from(format!("k{:02}", i)),
                    Bytes::from(vec![0; 1021]),
                )
                .await;
        }
        storage.run_pending_tasks().await;

        assert_eq!(storage.entry_count(), 50);
        assert_eq!(storage.weighted_size(), 50 * 1024);

        storage.invalidate(b"k00").await;
        assert_eq!(storage.weighted_size(), 49 * 1024);
    }

    #[tokio::test]
    async fn test_slot_index_drops_evicted_keys() {
        let storage = CacheStorage::new(&CacheConfig {
            max_capacity: 10,
            ..Default::default()
        });
        storage.set_total_slots(1);
        storage.enable_slot_indexing();

        for i in 0..200 {
            storage
                .insert(Bytes::from(format!("k{}", i)), Bytes::from("v"))
                .await;
        }
        storage.run_pending_tasks().await;

        assert_eq!(storage.count_slot_keys(0), storage.entry_count());
    }

    #[tokio::test]
    async fn test_slot_scan_without_index_returns_every_key() {
        let storage = CacheStorage::new(&test_config());
        storage.set_total_slots(1);
        for i in 0..100 {
            storage
                .insert(Bytes::from(format!("k{:03}", i)), Bytes::from("v"))
                .await;
        }

        let mut seen = Vec::new();
        let mut cursor: Option<Bytes> = None;
        loop {
            let (keys, next) = storage.scan_slot_keys(0, cursor.as_deref(), 7);
            seen.extend(keys);
            match next {
                Some(next) => cursor = Some(next),
                None => break,
            }
        }

        assert_eq!(seen.len(), 100);
    }
}
