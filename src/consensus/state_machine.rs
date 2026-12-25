//! State machine for applying committed Raft entries to the cache.

use crate::cache::storage::CacheStorage;
use crate::types::{CacheCommand, NodeId, TopologyClaim};
use bytes::Bytes;
use futures::future::BoxFuture;
use parking_lot::RwLock;
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tracing::{debug, error};

/// Callback type for handling migration commands.
///
/// When a migration command is detected during apply, this callback is invoked
/// with the index, term, and raw data. The callback is responsible for parsing
/// the migration command and applying it to the MigrationStateMachine.
pub type MigrationCallback = Arc<dyn Fn(u64, u64, &[u8]) + Send + Sync>;

/// Restores state from a snapshot, given its index, term and serialized state.
pub type SnapshotRestoreFn = Box<dyn Fn(u64, u64, &[u8]) -> BoxFuture<'static, ()> + Send + Sync>;

/// Saves and restores state that is kept outside the cache but changed by the
/// same Raft log, so that Raft snapshots can include it.
pub struct SnapshotExtension {
    /// Serialize the current state.
    pub save: Box<dyn Fn() -> Vec<u8> + Send + Sync>,
    /// Replace the state with the one from a snapshot at this index and term.
    pub restore: SnapshotRestoreFn,
}

/// The cache state machine that applies committed Raft entries.
///
/// CRITICAL: The apply method must be infallible. Pre-validate all commands
/// before proposing them to Raft.
pub struct CacheStateMachine {
    /// The underlying cache storage.
    storage: Arc<CacheStorage>,

    /// The last applied (index, term).
    /// Kept together so a snapshot never pairs an index with another entry's term.
    applied: RwLock<(u64, u64)>,

    /// Number of commands applied.
    commands_applied: AtomicU64,

    /// The last snapshot index that was installed.
    /// Used to track the snapshot boundary and prevent data loss during migration.
    last_snapshot_index: AtomicU64,

    /// Optional callback for handling migration commands.
    /// When set, migration commands are forwarded to this callback instead of being dropped.
    migration_callback: RwLock<Option<MigrationCallback>>,

    /// Optional state to include in Raft snapshots.
    snapshot_extension: RwLock<Option<SnapshotExtension>>,

    /// The claim for the latest topology epoch. Only used in the main Raft group.
    topology_claim: RwLock<TopologyClaim>,

    /// Addresses of the members that were added through the Raft log. A node that
    /// gets a snapshot instead of the log learns them from there.
    member_addrs: RwLock<BTreeMap<NodeId, SocketAddr>>,
}

impl CacheStateMachine {
    /// Create a new state machine with the given cache storage.
    pub fn new(storage: Arc<CacheStorage>) -> Self {
        Self {
            storage,
            applied: RwLock::new((0, 0)),
            commands_applied: AtomicU64::new(0),
            last_snapshot_index: AtomicU64::new(0),
            migration_callback: RwLock::new(None),
            snapshot_extension: RwLock::new(None),
            topology_claim: RwLock::new(TopologyClaim::default()),
            member_addrs: RwLock::new(BTreeMap::new()),
        }
    }

    /// Set the callback for handling migration commands.
    ///
    /// When a migration command is detected during apply, it will be forwarded
    /// to this callback instead of being dropped. This is used by ShardRaftNode
    /// to route migration commands to the MigrationStateMachine.
    pub fn set_migration_callback(&self, callback: MigrationCallback) {
        *self.migration_callback.write() = Some(callback);
    }

    /// Set the state to include in Raft snapshots besides the cache entries.
    pub fn set_snapshot_extension(&self, extension: SnapshotExtension) {
        *self.snapshot_extension.write() = Some(extension);
    }

    /// Get the claim for the latest topology epoch.
    pub fn topology_claim(&self) -> TopologyClaim {
        *self.topology_claim.read()
    }

    /// Apply a claim for a topology epoch. The first claim of an epoch wins.
    pub fn apply_topology_claim(&self, claim: TopologyClaim) {
        let mut current = self.topology_claim.write();
        if claim.epoch > current.epoch {
            *current = claim;
        }
    }

    /// Get the addresses of the members that were added through the Raft log.
    pub fn member_addrs(&self) -> BTreeMap<NodeId, SocketAddr> {
        self.member_addrs.read().clone()
    }

    /// Note the address of an added member, or forget it if the member was removed.
    pub fn set_member_addr(&self, node_id: NodeId, addr: Option<SocketAddr>) {
        let mut member_addrs = self.member_addrs.write();
        match addr {
            Some(addr) => member_addrs.insert(node_id, addr),
            None => member_addrs.remove(&node_id),
        };
    }

    /// Serialize the extra snapshot state. Empty if there is none.
    ///
    /// A shard's Raft group has an extension. The main group has topology claims and
    /// the addresses of members, which the shards use as well.
    pub fn save_snapshot_extension(&self) -> Vec<u8> {
        if let Some(extension) = self.snapshot_extension.read().as_ref() {
            return (extension.save)();
        }
        let state = (self.topology_claim(), self.member_addrs());
        if state == Default::default() {
            return Vec::new();
        }
        bincode::serialize(&state).unwrap_or_else(|e| {
            error!(error = %e, "Failed to serialize the state of the main group");
            Vec::new()
        })
    }

    /// Restore the extra state of a snapshot. Call this after its entries are in
    /// the cache.
    pub async fn restore_snapshot_extension(&self, index: u64, term: u64, data: &[u8]) {
        let restoring = self
            .snapshot_extension
            .read()
            .as_ref()
            .map(|extension| (extension.restore)(index, term, data));
        match restoring {
            Some(restoring) => restoring.await,
            None => self.restore_main_group_state(data),
        }
    }

    /// Restore the topology claim and the member addresses from the extra state of a
    /// snapshot of the main group.
    pub fn restore_main_group_state(&self, data: &[u8]) {
        if data.is_empty() {
            return;
        }
        match bincode::deserialize(data) {
            Ok((claim, member_addrs)) => {
                self.apply_topology_claim(claim);
                *self.member_addrs.write() = member_addrs;
            }
            Err(e) => error!(error = %e, "Failed to restore the state of the main group"),
        }
    }

    /// Apply a committed entry to the state machine.
    ///
    /// This method MUST be infallible - it cannot fail after the entry
    /// has been committed by Raft. If something goes wrong, we log the
    /// error but continue.
    ///
    /// Returns the topology epoch at which the key's slot was given to another shard,
    /// if it was. A Put or Import has no effect then.
    pub async fn apply(&self, index: u64, term: u64, data: &[u8]) -> Option<u64> {
        let current_applied = self.applied_index();

        // Skip if already applied (idempotency)
        if index <= current_applied {
            debug!(
                index,
                current_applied,
                "STATE_MACHINE: Skipping already applied entry (index <= applied_index)"
            );
            return None;
        }

        // Empty data means a noop entry (e.g., for leader election)
        if data.is_empty() {
            self.update_applied(index, term);
            return None;
        }

        // In multi-raft mode, migration commands are tagged with 0x02 prefix.
        // These should be handled by MigrationStateMachine, not CacheStateMachine.
        //
        // IMPORTANT: We must distinguish between:
        // - Migration commands: [0x02][bincode MigrationRaftCommand] - always > 4 bytes
        // - Clear command (bincode): [0x02, 0x00, 0x00, 0x00] - exactly 4 bytes
        //
        // Both start with 0x02 because:
        // - Migration uses 0x02 as an explicit tag prefix
        // - Clear is enum variant 2, so bincode writes discriminant 0x02 as first byte
        //
        // We use length to distinguish: migration commands are always > 4 bytes
        // (MigrationId alone is 10 bytes, plus 4 byte discriminant = 14+ bytes payload)
        const MIGRATION_COMMAND_TAG: u8 = 0x02;
        if data.len() > 4 && data[0] == MIGRATION_COMMAND_TAG {
            // Forward to migration callback if set
            if let Some(callback) = self.migration_callback.read().as_ref() {
                debug!(
                    index,
                    "STATE_MACHINE: Forwarding migration command to MigrationStateMachine"
                );
                callback(index, term, data);
            } else {
                debug!(
                    index,
                    "STATE_MACHINE: Skipping migration command (no callback set)"
                );
            }
            self.update_applied(index, term);
            return None;
        }

        // Deserialize command
        let command = match CacheCommand::from_bytes(data) {
            Ok(cmd) => cmd,
            Err(e) => {
                // Log error but don't fail - entry is already committed
                error!(index, error = %e, "Failed to deserialize command");
                self.update_applied(index, term);
                return None;
            }
        };

        let slot_moved = match &command {
            CacheCommand::Put { key, .. }
            | CacheCommand::Import { key, .. }
            | CacheCommand::Delete { key } => self.storage.slot_released_at(key),
            _ => None,
        };

        // Apply the command
        match command {
            // The migration may already have copied the slot
            CacheCommand::Put { .. } if slot_moved.is_some() => {
                debug!(index, "STATE_MACHINE: Skipping PUT, its slot has moved");
            }

            // Left over from a migration that brought the slot here before. A client
            // may have deleted the key since.
            CacheCommand::Import { .. } if slot_moved.is_some() => {
                debug!(index, "STATE_MACHINE: Skipping IMPORT, its slot has moved");
            }

            CacheCommand::ReleaseSlot(handover) => {
                self.storage.record_handover(handover, true).await;
            }
            CacheCommand::AcquireSlot(handover) => {
                self.storage.record_handover(handover, false).await;
            }

            CacheCommand::Put {
                key,
                value,
                expires_at_ms,
            } => {
                let key_preview = String::from_utf8_lossy(&key[..std::cmp::min(key.len(), 32)]);
                debug!(
                    raft_index = index,
                    raft_term = term,
                    key = %key_preview,
                    value_len = value.len(),
                    expires_at_ms = ?expires_at_ms,
                    "STATE_MACHINE: Applying PUT to local storage"
                );

                let key = Bytes::from(key);
                let value = Bytes::from(value);

                if let Some(expires_at_ms) = expires_at_ms {
                    // Calculate remaining TTL from absolute expiration time
                    let now_ms = match SystemTime::now().duration_since(UNIX_EPOCH) {
                        Ok(d) => d.as_millis().min(u64::MAX as u128) as u64,
                        Err(e) => {
                            // System clock is before UNIX epoch - very unusual
                            tracing::warn!(
                                error = %e,
                                "System clock appears to be before UNIX epoch, using 0 for timestamp"
                            );
                            0
                        }
                    };

                    if expires_at_ms > now_ms {
                        // Entry has not yet expired, calculate remaining TTL
                        let remaining_ttl_ms = expires_at_ms - now_ms;
                        self.storage
                            .insert_with_ttl(key, value, Duration::from_millis(remaining_ttl_ms))
                            .await;
                        debug!(
                            raft_index = index,
                            remaining_ttl_ms = remaining_ttl_ms,
                            "STATE_MACHINE: PUT applied with TTL"
                        );
                    } else {
                        // Entry has already expired. It still replaces any older
                        // value, so remove the key: replicas that applied this
                        // entry in time no longer hold the old value either.
                        self.storage.invalidate(&key).await;
                        debug!(
                            raft_index = index,
                            "STATE_MACHINE: PUT already expired, removed key (expired {}ms ago)",
                            now_ms - expires_at_ms
                        );
                    }
                } else {
                    self.storage.insert(key, value).await;
                    debug!(raft_index = index, "STATE_MACHINE: PUT applied (no TTL)");
                }
            }

            CacheCommand::Delete { key } => {
                let key_preview = String::from_utf8_lossy(&key[..std::cmp::min(key.len(), 32)]);
                debug!(
                    raft_index = index,
                    raft_term = term,
                    key = %key_preview,
                    "STATE_MACHINE: Applying DELETE to local storage"
                );

                self.storage.invalidate(&key).await;

                debug!(
                    raft_index = index,
                    "STATE_MACHINE: DELETE applied successfully"
                );
            }

            CacheCommand::Clear => {
                debug!(
                    raft_index = index,
                    raft_term = term,
                    "STATE_MACHINE: Applying CLEAR to local storage"
                );

                self.storage.invalidate_all();

                debug!(
                    raft_index = index,
                    "STATE_MACHINE: CLEAR applied successfully"
                );
            }

            CacheCommand::Import {
                key,
                value,
                expires_at_ms,
            } => {
                self.storage
                    .import(Bytes::from(key), Bytes::from(value), expires_at_ms)
                    .await;
                debug!(raft_index = index, "STATE_MACHINE: IMPORT applied");
            }

            CacheCommand::DeleteReleased { key, epoch } => {
                let released_at = self.storage.slot_released_at(&key);
                if released_at.is_some_and(|released_at| released_at <= epoch) {
                    self.storage.invalidate(&key).await;
                }
                debug!(raft_index = index, "STATE_MACHINE: DELETE_RELEASED applied");
            }

            CacheCommand::ClearReleasedSlot(slot) => {
                self.storage.clear_released_slot(slot).await;
                debug!(
                    raft_index = index,
                    "STATE_MACHINE: CLEAR_RELEASED_SLOT applied"
                );
            }

            CacheCommand::RevokeImport { key } => {
                self.storage.revoke_import(&key).await;
                debug!(raft_index = index, "STATE_MACHINE: REVOKE_IMPORT applied");
            }

            CacheCommand::ClaimTopologyEpoch(claim) => self.apply_topology_claim(claim),

            CacheCommand::Get { key: _ } => {
                // Get is a read-only operation used for cross-shard forwarding.
                // It should never be proposed through Raft; if it appears here,
                // just treat it as a no-op.
                debug!(
                    raft_index = index,
                    raft_term = term,
                    "STATE_MACHINE: Ignoring GET command (read-only, should not be proposed)"
                );
            }
        }

        self.update_applied(index, term);
        self.commands_applied.fetch_add(1, Ordering::Relaxed);
        slot_moved
    }

    /// Apply multiple entries in order.
    pub async fn apply_entries(&self, entries: &[raft::prelude::Entry]) {
        for entry in entries {
            self.apply(entry.index, entry.term, &entry.data).await;
        }
    }

    fn update_applied(&self, index: u64, term: u64) {
        *self.applied.write() = (index, term);
    }

    /// Set the applied state for recovery from snapshot.
    ///
    /// This should be called after loading state from a snapshot to ensure
    /// the state machine's applied_index matches the snapshot's Raft index.
    /// This prevents re-applying entries that were already included in the snapshot.
    pub fn set_recovered_state(&self, index: u64, term: u64) {
        let (old_index, old_term) = std::mem::replace(&mut *self.applied.write(), (index, term));
        debug!(
            old_index,
            old_term,
            new_index = index,
            new_term = term,
            "STATE_MACHINE: Set recovered state from snapshot"
        );
    }

    /// Get the last applied index.
    pub fn applied_index(&self) -> u64 {
        self.applied.read().0
    }

    /// Get the last applied term.
    pub fn applied_term(&self) -> u64 {
        self.applied.read().1
    }

    /// Get the index and term of the last applied entry.
    pub fn applied_state(&self) -> (u64, u64) {
        *self.applied.read()
    }

    /// Get the number of commands applied.
    pub fn commands_applied(&self) -> u64 {
        self.commands_applied.load(Ordering::Relaxed)
    }

    /// Set the last snapshot index.
    /// Called when a snapshot is installed to track the snapshot boundary.
    pub fn set_snapshot_index(&self, index: u64) {
        self.last_snapshot_index.store(index, Ordering::SeqCst);
    }

    /// Get the last snapshot index.
    pub fn last_snapshot_index(&self) -> u64 {
        self.last_snapshot_index.load(Ordering::SeqCst)
    }

    /// Get the underlying cache storage (for reads).
    pub fn storage(&self) -> &Arc<CacheStorage> {
        &self.storage
    }
}

impl std::fmt::Debug for CacheStateMachine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CacheStateMachine")
            .field("applied_index", &self.applied_index())
            .field("applied_term", &self.applied_term())
            .field("commands_applied", &self.commands_applied())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::CacheConfig;
    use crate::types::SlotHandover;

    fn create_state_machine() -> CacheStateMachine {
        let config = CacheConfig::default();
        let storage = Arc::new(CacheStorage::new(&config));
        CacheStateMachine::new(storage)
    }

    #[tokio::test]
    async fn test_apply_put() {
        let sm = create_state_machine();

        let cmd = CacheCommand::put(b"key1".to_vec(), b"value1".to_vec());
        let data = cmd.to_bytes().unwrap();

        sm.apply(1, 1, &data).await;

        assert_eq!(sm.applied_index(), 1);
        assert_eq!(sm.applied_term(), 1);

        let value = sm.storage().get(b"key1").await;
        assert_eq!(value, Some(Bytes::from("value1")));
    }

    #[tokio::test]
    async fn test_apply_delete() {
        let sm = create_state_machine();

        // First put
        let cmd = CacheCommand::put(b"key1".to_vec(), b"value1".to_vec());
        sm.apply(1, 1, &cmd.to_bytes().unwrap()).await;

        // Then delete
        let cmd = CacheCommand::delete(b"key1".to_vec());
        sm.apply(2, 1, &cmd.to_bytes().unwrap()).await;

        assert_eq!(sm.applied_index(), 2);

        let value = sm.storage().get(b"key1").await;
        assert!(value.is_none());
    }

    #[tokio::test]
    async fn test_apply_clear() {
        let sm = create_state_machine();

        // Put some entries
        let cmd1 = CacheCommand::put(b"key1".to_vec(), b"value1".to_vec());
        sm.apply(1, 1, &cmd1.to_bytes().unwrap()).await;

        let cmd2 = CacheCommand::put(b"key2".to_vec(), b"value2".to_vec());
        sm.apply(2, 1, &cmd2.to_bytes().unwrap()).await;

        // Clear
        let cmd = CacheCommand::clear();
        sm.apply(3, 1, &cmd.to_bytes().unwrap()).await;

        sm.storage().run_pending_tasks().await;

        // Wait for invalidation to complete
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        sm.storage().run_pending_tasks().await;

        assert_eq!(sm.storage().entry_count(), 0);
    }

    #[tokio::test]
    async fn test_idempotent_apply() {
        let sm = create_state_machine();

        let cmd = CacheCommand::put(b"key1".to_vec(), b"value1".to_vec());
        let data = cmd.to_bytes().unwrap();

        // Apply same index twice
        sm.apply(1, 1, &data).await;
        sm.apply(1, 1, &data).await;

        // Should still be 1 command applied (second was skipped)
        assert_eq!(sm.commands_applied(), 1);
    }

    #[tokio::test]
    async fn test_apply_empty_data() {
        let sm = create_state_machine();

        // Empty data is a noop
        sm.apply(1, 1, &[]).await;

        assert_eq!(sm.applied_index(), 1);
        assert_eq!(sm.commands_applied(), 0); // No command applied
    }

    #[tokio::test]
    async fn test_apply_migration_command_skipped() {
        // Test that migration commands (0x02 prefix with length > 4) are skipped
        // and don't affect data.
        //
        // Cache commands are NOT tagged in the current implementation.
        // Only migration commands are tagged with 0x02 prefix.
        //
        // We distinguish migration commands from Clear commands (which also start
        // with 0x02 due to bincode's enum discriminant) by length:
        // - Clear command: exactly 4 bytes [0x02, 0x00, 0x00, 0x00]
        // - Migration command: > 4 bytes [0x02][bincode payload]
        let sm = create_state_machine();

        // First, put some data
        let cmd = CacheCommand::put(b"preserve_key".to_vec(), b"preserve_value".to_vec());
        sm.apply(1, 1, &cmd.to_bytes().unwrap()).await;

        // Moka cache is lazy, need to run pending tasks for entry_count to reflect inserts
        sm.storage().run_pending_tasks().await;
        assert_eq!(sm.storage().entry_count(), 1);

        // Now apply a migration command (starts with 0x02, length > 4)
        // This simulates what happens in multi-raft mode when a MigrationRaftCommand
        // is committed to the Raft log. Real migration commands are 23+ bytes.
        let migration_data = vec![
            0x02, // MIGRATION_COMMAND_TAG
            // Simulated bincode payload (MigrationRaftCommand::Claim structure)
            0x00, 0x00, 0x00, 0x00, // enum discriminant (Claim = 0)
            0x2A, 0x00, // slot_id: u16 = 42
            0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // epoch: u64 = 1
            0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // leader_id: u64 = 1
            0xE8, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // proposed_at: u64 = 1000
        ];

        // Verify this is > 4 bytes (will be treated as migration, not Clear)
        assert!(migration_data.len() > 4);

        sm.apply(2, 1, &migration_data).await;

        // Applied index should advance (entry was processed)
        assert_eq!(sm.applied_index(), 2);

        // But commands_applied should NOT increase (migration was skipped)
        assert_eq!(sm.commands_applied(), 1);

        // And data should NOT be cleared!
        sm.storage().run_pending_tasks().await;
        assert_eq!(sm.storage().entry_count(), 1);
        let value = sm.storage().get(b"preserve_key").await;
        assert_eq!(value, Some(Bytes::from("preserve_value")));
    }

    #[tokio::test]
    async fn test_migration_command_not_misinterpreted_as_clear() {
        // Regression test for the bug where migration commands (0x02 tag) were
        // incorrectly parsed as CacheCommand::Clear by bincode.
        //
        // The bug: bincode saw 0x02 as the enum discriminant and interpreted it
        // as CacheCommand::Clear (which is the 3rd variant, index 2).
        let sm = create_state_machine();

        // Put multiple entries
        for i in 0..5 {
            let key = format!("key{}", i).into_bytes();
            let value = format!("value{}", i).into_bytes();
            let cmd = CacheCommand::put(key, value);
            sm.apply(i + 1, 1, &cmd.to_bytes().unwrap()).await;
        }

        sm.storage().run_pending_tasks().await;
        assert_eq!(sm.storage().entry_count(), 5);

        // Apply several migration-tagged commands (simulating real migration traffic)
        for i in 0..10 {
            let migration_data = vec![
                0x02, // MIGRATION_COMMAND_TAG
                0x00,
                0x00,
                0x00,
                0x00,
                (i as u8),
                0x00, // Varying payload
                0x01,
                0x00,
                0x00,
                0x00,
                0x00,
                0x00,
                0x00,
                0x00,
            ];
            sm.apply(6 + i, 1, &migration_data).await;
        }

        // All 5 entries should still exist - migration commands should NOT clear data
        sm.storage().run_pending_tasks().await;
        assert_eq!(
            sm.storage().entry_count(),
            5,
            "Migration commands should NOT clear cache data"
        );

        // Verify specific entries still exist
        for i in 0..5 {
            let key = format!("key{}", i);
            let expected = format!("value{}", i);
            let value = sm.storage().get(key.as_bytes()).await;
            assert_eq!(
                value,
                Some(Bytes::from(expected)),
                "Entry {} should still exist after migration commands",
                i
            );
        }
    }

    #[tokio::test]
    async fn test_apply_import_keeps_newer_value() {
        let sm = create_state_machine();
        let import = |key: &[u8]| CacheCommand::Import {
            key: key.to_vec(),
            value: b"migrated".to_vec(),
            expires_at_ms: None,
        };

        // A client wrote key1 while its slot was migrating
        let put = CacheCommand::put(b"key1".to_vec(), b"client".to_vec());
        sm.apply(1, 1, &put.to_bytes().unwrap()).await;
        sm.apply(2, 1, &import(b"key1").to_bytes().unwrap()).await;
        sm.apply(3, 1, &import(b"key2").to_bytes().unwrap()).await;

        let storage = sm.storage();
        assert_eq!(storage.get(b"key1").await, Some(Bytes::from("client")));
        assert_eq!(storage.get(b"key2").await, Some(Bytes::from("migrated")));
    }

    /// Two nodes may claim the same epoch. Every replica must pick the same one,
    /// also after it got the state from a snapshot.
    #[tokio::test]
    async fn test_first_claim_of_a_topology_epoch_wins() {
        fn new_state_machine() -> CacheStateMachine {
            CacheStateMachine::new(Arc::new(CacheStorage::new(&CacheConfig::default())))
        }
        fn claim(epoch: u64, node_id: u64) -> (TopologyClaim, Vec<u8>) {
            let claim = TopologyClaim {
                epoch,
                node_id,
                nonce: node_id,
            };
            let data = CacheCommand::ClaimTopologyEpoch(claim).to_bytes().unwrap();
            (claim, data)
        }

        let sm = new_state_machine();
        let (winner, winner_data) = claim(2, 1);
        let (_, loser_data) = claim(2, 3);
        sm.apply(1, 1, &winner_data).await;
        sm.apply(2, 1, &loser_data).await;
        assert_eq!(sm.topology_claim(), winner);

        let restored = new_state_machine();
        restored
            .restore_snapshot_extension(1, 1, &sm.save_snapshot_extension())
            .await;
        restored.set_recovered_state(1, 1);
        restored.apply(2, 1, &loser_data).await;
        assert_eq!(restored.topology_claim(), winner);
    }

    /// A shard takes no more writes for a slot it has released, until it acquires the
    /// slot again.
    #[tokio::test]
    async fn test_released_slot_takes_no_writes() {
        let storage = Arc::new(CacheStorage::new(&CacheConfig::default()));
        let sm = CacheStateMachine::new(storage.clone());
        let handover = |epoch| SlotHandover {
            slot_id: 0,
            total_slots: 1,
            epoch,
        };
        let commands = [
            (CacheCommand::put("a", "1"), None),
            (CacheCommand::ReleaseSlot(handover(5)), None),
            (CacheCommand::put("a", "2"), Some(5)),
            (CacheCommand::put("b", "2"), Some(5)),
            // Late, so it does not count
            (CacheCommand::AcquireSlot(handover(4)), None),
            (CacheCommand::put("b", "3"), Some(5)),
            (CacheCommand::delete("a"), Some(5)),
            (
                CacheCommand::Import {
                    key: "a".into(),
                    value: "1".into(),
                    expires_at_ms: None,
                },
                Some(5),
            ),
            (CacheCommand::AcquireSlot(handover(6)), None),
            (CacheCommand::put("c", "4"), None),
            (CacheCommand::ReleaseSlot(handover(5)), None),
            (CacheCommand::put("d", "5"), None),
        ];
        for ((command, slot_moved), index) in commands.into_iter().zip(1..) {
            let data = command.to_bytes().unwrap();
            assert_eq!(sm.apply(index, 1, &data).await, slot_moved, "{command:?}");
        }
        assert!(!storage.contains(b"a"));
        assert!(!storage.contains(b"b"));
        assert!(storage.contains(b"c"));
        assert!(storage.contains(b"d"));
    }

    /// What a shard still holds when it gets a slot back may be outdated. The entries
    /// the migration brings back win, but not over new writes.
    #[tokio::test]
    async fn test_leftovers_give_way_to_the_entries_brought_back() {
        let storage = Arc::new(CacheStorage::new(&CacheConfig::default()));
        let sm = CacheStateMachine::new(storage.clone());
        let handover = |epoch| SlotHandover {
            slot_id: 0,
            total_slots: 1,
            epoch,
        };
        let import = |key: &str, value: &str| CacheCommand::Import {
            key: key.into(),
            value: value.into(),
            expires_at_ms: None,
        };
        let commands = [
            CacheCommand::put("changed", "old"),
            CacheCommand::put("rewritten", "old"),
            import("not copied yet", "old"),
            CacheCommand::ReleaseSlot(handover(5)),
            CacheCommand::AcquireSlot(handover(6)),
            CacheCommand::put("rewritten", "newest"),
            import("changed", "new"),
            import("rewritten", "new"),
            // Only the first copy counts
            import("changed", "late"),
            // It is not a copy the current migration made
            CacheCommand::RevokeImport {
                key: "not copied yet".into(),
            },
            // The slot is not released any more
            CacheCommand::DeleteReleased {
                key: "rewritten".into(),
                epoch: 5,
            },
        ];
        for (command, index) in commands.into_iter().zip(1..) {
            sm.apply(index, 1, &command.to_bytes().unwrap()).await;
        }
        for (key, value) in [
            ("changed", "new"),
            ("rewritten", "newest"),
            ("not copied yet", "old"),
        ] {
            assert_eq!(
                storage.get(key.as_bytes()).await,
                Some(value.into()),
                "{key}"
            );
        }
    }
}
