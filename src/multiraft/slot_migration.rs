//! Lazy slot migration system.
//!
//! This module implements background slot migration with crash-safe state persistence.
//! Migration uses a state machine approach with explicit phases that can be resumed
//! after crashes.
//!
//! # Migration Phases
//!
//! ```text
//! Pending → Scanning → Streaming → CatchingUp → Completed
//!                                      │
//!                                      └──(failure)──► Failed ──(retry)──► Pending
//! ```
//!
//! # Crash Recovery
//!
//! Each phase persists a checkpoint (cursor/last_key) that allows resuming
//! from the last known position after a crash.

use super::memberlist_integration::ShardLeaderTracker;
use super::router::ShardRouter;
use super::shard::ShardId;
use super::shard_forwarder::ShardForwarder;
use super::shard_raft_manager::ShardRaftManager;
use super::shard_raft_node::ShardRaftNode;
use super::slot_control_plane::SlotControlPlane;
use super::slot_table::{crc16, SlotId, SlotTable, TOTAL_SLOTS};
use crate::error::{Error, RaftError, Result};
use crate::metrics::CacheMetrics;
use crate::types::{CacheCommand, NodeId, SlotHandover};
use bytes::Bytes;
use futures::stream::{self, StreamExt, TryStreamExt};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// How many keys of a batch are written at the same time.
const CONCURRENT_KEY_WRITES: usize = 32;

/// How many slots are migrated at the same time.
const CONCURRENT_SLOTS: usize = 8;

/// How long to keep retrying to delete source data before completing without it.
const SOURCE_DELETE_PATIENCE_MS: u64 = 10_000;

/// How often to try again to delete source data after completing without it.
const SOURCE_CLEANUP_INTERVAL_MS: u64 = 1_000;

/// When to give up on that. The shard may not exist on any node any more.
const SOURCE_CLEANUP_TIMEOUT_MS: u64 = 600_000;

/// Number of migration events kept in the event log.
const MAX_EVENT_LOG_ENTRIES: usize = 100_000;

/// Migration phase state machine.
///
/// State transitions:
/// ```text
/// PENDING → CLAIMED → SCANNING → STREAMING → CATCHING_UP → PREPARED → COMPLETED → CLEANED
///    │         │          │           │            │            │          │          │
///    │         │          │           │            │            │          │          └─ Source data deleted
///    │         │          │           │            │            │          └─ Target validated + durable
///    │         │          │           │            │            └─ Target has all data, ready for cleanup
///    │         │          │           │            └─ Catching up with new writes
///    │         │          │           └─ Data transfer in progress
///    │         │          └─ Scanning source for keys
///    │         └─ Leader claimed ownership via Raft
///    └─ Migration registered
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum MigrationPhase {
    /// Slot reassigned, migration not started.
    /// - New owner accepts writes (may not have data yet)
    /// - Old owner handles reads, redirects writes
    #[default]
    Pending,

    /// Leader claimed ownership via Raft proposal.
    /// Only the claim owner should drive this migration forward.
    Claimed {
        /// The node that claimed ownership.
        owner_node: NodeId,
        /// Epoch when claimed (for stale detection).
        claim_epoch: u64,
        /// When claimed (ms since epoch).
        claimed_at: u64,
    },

    /// Scanning source for keys in this slot.
    Scanning {
        /// Resume cursor for crash recovery (last scanned key).
        cursor: Option<Vec<u8>>,
        /// Number of keys found so far.
        keys_found: u64,
    },

    /// Transferring data from source to target.
    Streaming {
        /// Total keys to transfer.
        keys_total: u64,
        /// Keys transferred so far.
        keys_transferred: u64,
        /// Last key transferred (resume point).
        last_key: Option<Vec<u8>>,
    },

    /// All bulk data transferred, catching up writes that happened during transfer.
    CatchingUp {
        /// Raft log position to replay from.
        from_log_index: u64,
    },

    /// Target validated, source cleanup allowed (Raft-committed).
    /// This state ensures target durability before source deletion.
    Prepared {
        /// When prepared (ms since epoch).
        prepared_at: u64,
        /// Target shard's Raft commit index at validation time.
        target_commit_index: u64,
        /// Checksum of migrated data for verification.
        validation_checksum: u64,
    },

    /// Migration complete, target is authoritative.
    Completed {
        /// When migration completed (ms since epoch).
        completed_at: u64,
    },

    /// Source data cleaned up (optional final state).
    Cleaned {
        /// When cleaned (ms since epoch).
        cleaned_at: u64,
    },

    /// Migration failed, needs retry.
    Failed {
        /// Error message.
        error: String,
        /// When it failed (ms since epoch).
        failed_at: u64,
        /// Number of retry attempts.
        retry_count: u32,
    },
}

impl MigrationPhase {
    /// Check if migration is complete (including cleaned state).
    pub fn is_completed(&self) -> bool {
        matches!(
            self,
            MigrationPhase::Completed { .. } | MigrationPhase::Cleaned { .. }
        )
    }

    /// Check if migration has failed.
    pub fn is_failed(&self) -> bool {
        matches!(self, MigrationPhase::Failed { .. })
    }

    /// Check if migration is in progress (not terminal).
    pub fn is_in_progress(&self) -> bool {
        !self.is_completed() && !self.is_failed()
    }

    /// Check if migration is in an active transfer state.
    pub fn is_actively_transferring(&self) -> bool {
        matches!(
            self,
            MigrationPhase::Scanning { .. }
                | MigrationPhase::Streaming { .. }
                | MigrationPhase::CatchingUp { .. }
        )
    }

    /// Check if migration is prepared (validated, ready for cleanup).
    pub fn is_prepared(&self) -> bool {
        matches!(self, MigrationPhase::Prepared { .. })
    }

    /// Check if migration is claimed by a specific node.
    pub fn is_claimed_by(&self, node_id: NodeId) -> bool {
        match self {
            MigrationPhase::Claimed { owner_node, .. } => *owner_node == node_id,
            _ => false,
        }
    }

    /// Get the owner node if migration is claimed.
    pub fn owner(&self) -> Option<NodeId> {
        match self {
            MigrationPhase::Claimed { owner_node, .. } => Some(*owner_node),
            _ => None,
        }
    }

    /// Get the claim epoch if migration is claimed.
    pub fn claim_epoch(&self) -> Option<u64> {
        match self {
            MigrationPhase::Claimed { claim_epoch, .. } => Some(*claim_epoch),
            _ => None,
        }
    }

    /// Get the ordinal value of this phase for comparison.
    fn ordinal(&self) -> u8 {
        match self {
            MigrationPhase::Pending => 0,
            MigrationPhase::Claimed { .. } => 1,
            MigrationPhase::Scanning { .. } => 2,
            MigrationPhase::Streaming { .. } => 3,
            MigrationPhase::CatchingUp { .. } => 4,
            MigrationPhase::Prepared { .. } => 5,
            MigrationPhase::Completed { .. } => 6,
            MigrationPhase::Cleaned { .. } => 7,
            MigrationPhase::Failed { .. } => 0, // Failed is not more advanced
        }
    }

    /// Check if this phase is more advanced than another.
    /// Used for syncing migration state from peers.
    pub fn is_more_advanced_than(&self, other: &MigrationPhase) -> bool {
        // Failed state doesn't advance; Completed/Cleaned are terminal
        if matches!(self, MigrationPhase::Failed { .. }) {
            return false;
        }
        self.ordinal() > other.ordinal()
    }

    /// Get phase name for logging.
    pub fn name(&self) -> &'static str {
        match self {
            MigrationPhase::Pending => "Pending",
            MigrationPhase::Claimed { .. } => "Claimed",
            MigrationPhase::Scanning { .. } => "Scanning",
            MigrationPhase::Streaming { .. } => "Streaming",
            MigrationPhase::CatchingUp { .. } => "CatchingUp",
            MigrationPhase::Prepared { .. } => "Prepared",
            MigrationPhase::Completed { .. } => "Completed",
            MigrationPhase::Cleaned { .. } => "Cleaned",
            MigrationPhase::Failed { .. } => "Failed",
        }
    }
}

/// Unique migration identifier for idempotency.
///
/// Each migration is uniquely identified by (slot_id, epoch).
/// When a migration times out or fails, the epoch is incremented
/// to allow a new owner to take over without conflicts.
#[derive(Debug, Clone, Hash, Eq, PartialEq, Serialize, Deserialize)]
pub struct MigrationId {
    /// The slot being migrated.
    pub slot_id: SlotId,
    /// Epoch for this migration attempt (incremented on takeover).
    pub epoch: u64,
}

impl MigrationId {
    /// Create a new migration ID.
    pub fn new(slot_id: SlotId, epoch: u64) -> Self {
        Self { slot_id, epoch }
    }

    /// Create with epoch 1 (first attempt).
    pub fn first(slot_id: SlotId) -> Self {
        Self { slot_id, epoch: 1 }
    }

    /// Create the next epoch for this slot.
    pub fn next_epoch(&self) -> Self {
        Self {
            slot_id: self.slot_id,
            epoch: self.epoch + 1,
        }
    }
}

impl std::fmt::Display for MigrationId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "slot:{}:epoch:{}", self.slot_id, self.epoch)
    }
}

/// Record of a slot migration (persisted for crash recovery).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SlotMigrationRecord {
    /// Unique migration identifier for idempotency.
    pub id: MigrationId,
    /// The slot being migrated.
    pub slot_id: SlotId,
    /// Source shard (where data is coming from).
    pub from_shard: ShardId,
    /// Target shard (where data is going to).
    pub to_shard: ShardId,
    /// Current migration phase.
    pub phase: MigrationPhase,
    /// When migration was initiated (ms since epoch).
    pub created_at: u64,
    /// Last state update (ms since epoch).
    pub updated_at: u64,
    /// Last progress timestamp for timeout detection (ms since epoch).
    pub last_progress_at: u64,
    /// Total keys actually transferred during this migration.
    pub keys_migrated: u64,
    /// Which node drove this migration to completion (None if sync-completed from slot table).
    pub completed_by_node: Option<NodeId>,
    /// Set in the target shard's Raft state machine once a driver has committed PREPARED.
    /// That driver may delete the source data at any time, even after it was replaced.
    pub is_validated: bool,
}

impl SlotMigrationRecord {
    /// Create a new migration record.
    pub fn new(slot_id: SlotId, from_shard: ShardId, to_shard: ShardId) -> Self {
        let now = now_ms();
        Self {
            id: MigrationId::first(slot_id),
            slot_id,
            from_shard,
            to_shard,
            phase: MigrationPhase::Pending,
            created_at: now,
            updated_at: now,
            last_progress_at: now,
            keys_migrated: 0,
            completed_by_node: None,
            is_validated: false,
        }
    }

    /// Create a new migration record with a specific epoch.
    pub fn with_epoch(slot_id: SlotId, from_shard: ShardId, to_shard: ShardId, epoch: u64) -> Self {
        let now = now_ms();
        Self {
            id: MigrationId::new(slot_id, epoch),
            slot_id,
            from_shard,
            to_shard,
            phase: MigrationPhase::Pending,
            created_at: now,
            updated_at: now,
            last_progress_at: now,
            keys_migrated: 0,
            completed_by_node: None,
            is_validated: false,
        }
    }

    /// Update the phase.
    pub fn set_phase(&mut self, phase: MigrationPhase) {
        self.phase = phase;
        let now = now_ms();
        self.updated_at = now;
        self.last_progress_at = now;
    }

    /// Update progress timestamp without changing phase.
    pub fn touch_progress(&mut self) {
        self.last_progress_at = now_ms();
    }

    /// Mark as failed.
    pub fn mark_failed(&mut self, error: String) {
        let retry_count = match &self.phase {
            MigrationPhase::Failed { retry_count, .. } => *retry_count + 1,
            _ => 1,
        };

        self.phase = MigrationPhase::Failed {
            error,
            failed_at: now_ms(),
            retry_count,
        };
        self.updated_at = now_ms();
    }

    /// Check if can retry.
    pub fn can_retry(&self, max_retries: u32) -> bool {
        match &self.phase {
            MigrationPhase::Failed { retry_count, .. } => *retry_count < max_retries,
            _ => false,
        }
    }

    /// Check if this migration is stale (no progress for given duration).
    pub fn is_stale(&self, timeout_ms: u64) -> bool {
        let now = now_ms();
        self.phase.is_in_progress() && (now.saturating_sub(self.last_progress_at) > timeout_ms)
    }

    /// Increment epoch for takeover after timeout.
    pub fn increment_epoch(&mut self) {
        self.id = self.id.next_epoch();
        self.phase = MigrationPhase::Pending;
        let now = now_ms();
        self.updated_at = now;
        self.last_progress_at = now;
    }

    /// Get current epoch.
    pub fn epoch(&self) -> u64 {
        self.id.epoch
    }
}

/// Raft log entry for migration state transitions.
///
/// These commands are proposed through Raft to ensure cluster-wide
/// consistency of migration state. Critical transitions (claim, prepared,
/// completed) must be Raft-committed before proceeding.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum MigrationRaftCommand {
    /// Claim ownership of a slot migration.
    /// Only one node can successfully claim a migration per epoch.
    Claim {
        /// Unique migration identifier.
        migration_id: MigrationId,
        /// The node claiming ownership.
        leader_id: NodeId,
        /// Whether the node knows that the last migration of the slot to this shard is
        /// complete, so that this is the next one. Otherwise the claim has no effect
        /// if that one was completed in the meantime.
        is_next_migration: bool,
        /// Timestamp proposed by the leader (ms since epoch).
        /// This ensures deterministic state machine replay.
        proposed_at: u64,
    },

    /// Mark migration as prepared (target validated).
    /// This commits the validation result to Raft before source cleanup.
    Prepared {
        /// Unique migration identifier.
        migration_id: MigrationId,
        /// Target shard's Raft commit index at validation time.
        target_commit_index: u64,
        /// Checksum of migrated data.
        validation_checksum: u64,
        /// Timestamp proposed by the leader (ms since epoch).
        /// This ensures deterministic state machine replay.
        proposed_at: u64,
    },

    /// Mark migration as completed.
    /// Source data has been deleted and verified empty.
    Completed {
        /// Unique migration identifier.
        migration_id: MigrationId,
        /// Timestamp proposed by the leader (ms since epoch).
        /// This ensures deterministic state machine replay.
        proposed_at: u64,
    },

    /// Mark source as cleaned (optional).
    Cleaned {
        /// Unique migration identifier.
        migration_id: MigrationId,
        /// Timestamp proposed by the leader (ms since epoch).
        /// This ensures deterministic state machine replay.
        proposed_at: u64,
    },
}

impl MigrationRaftCommand {
    /// Get the migration ID from this command.
    pub fn migration_id(&self) -> &MigrationId {
        match self {
            MigrationRaftCommand::Claim { migration_id, .. } => migration_id,
            MigrationRaftCommand::Prepared { migration_id, .. } => migration_id,
            MigrationRaftCommand::Completed { migration_id, .. } => migration_id,
            MigrationRaftCommand::Cleaned { migration_id, .. } => migration_id,
        }
    }

    /// Get the proposed timestamp from this command.
    ///
    /// This timestamp is set by the leader when proposing the command,
    /// ensuring deterministic state machine replay across all replicas.
    pub fn proposed_at(&self) -> u64 {
        match self {
            MigrationRaftCommand::Claim { proposed_at, .. } => *proposed_at,
            MigrationRaftCommand::Prepared { proposed_at, .. } => *proposed_at,
            MigrationRaftCommand::Completed { proposed_at, .. } => *proposed_at,
            MigrationRaftCommand::Cleaned { proposed_at, .. } => *proposed_at,
        }
    }

    /// Get the command name for logging.
    pub fn name(&self) -> &'static str {
        match self {
            MigrationRaftCommand::Claim { .. } => "Claim",
            MigrationRaftCommand::Prepared { .. } => "Prepared",
            MigrationRaftCommand::Completed { .. } => "Completed",
            MigrationRaftCommand::Cleaned { .. } => "Cleaned",
        }
    }
}

/// Validation result from target shard.
///
/// Contains all information needed to verify migration success
/// before committing the PREPARED state.
#[derive(Debug, Clone)]
pub struct ValidationResult {
    /// Target shard's Raft commit index.
    pub raft_commit_index: u64,
    /// Number of keys in the slot on target.
    pub key_count: u64,
    /// Checksum of slot data for verification.
    pub checksum: u64,
    /// Number of replicas holding the data.
    pub replica_count: u32,
    /// Whether a follower sample verification passed.
    pub follower_sample_ok: bool,
}

/// Configuration for the slot migrator.
#[derive(Debug, Clone)]
pub struct SlotMigratorConfig {
    /// Batch size for scanning keys.
    pub scan_batch_size: usize,
    /// Batch size for streaming data.
    pub stream_batch_size: usize,
    /// Maximum retries for failed migrations.
    pub max_retries: u32,
    /// Interval between migration loop iterations.
    pub loop_interval: Duration,
    /// Timeout for individual migration operations.
    pub operation_timeout: Duration,
    /// Timeout for migration progress before allowing takeover (ms).
    pub migration_timeout_ms: u64,
    /// Whether to require follower verification before PREPARED.
    pub require_follower_verification: bool,
}

impl Default for SlotMigratorConfig {
    fn default() -> Self {
        Self {
            scan_batch_size: 1000,
            stream_batch_size: 100,
            max_retries: 3,
            loop_interval: Duration::from_millis(100),
            operation_timeout: Duration::from_secs(30),
            migration_timeout_ms: 60_000, // 60 seconds
            require_follower_verification: false,
        }
    }
}

/// Status of the migration system.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MigrationStatus {
    /// Number of active migrations.
    pub active_migrations: usize,
    /// Number of completed migrations.
    pub completed_migrations: usize,
    /// Number of failed migrations.
    pub failed_migrations: usize,
    /// Total keys migrated.
    pub total_keys_migrated: u64,
    /// Migrations by phase.
    pub by_phase: HashMap<String, usize>,
    /// Number of migrations in Prepared state (validated, awaiting cleanup).
    pub prepared_count: usize,
    /// Number of migrations in Claimed state (owned but not started).
    pub claimed_count: usize,
}

/// Trait for accessing shard data during migration.
///
/// This abstracts the actual shard storage access so the migrator
/// can be tested independently.
#[async_trait::async_trait]
pub trait MigrationDataAccessor: Send + Sync {
    /// Scan keys belonging to a slot from a shard.
    async fn scan_slot_keys(
        &self,
        shard_id: ShardId,
        slot_id: SlotId,
        cursor: Option<&[u8]>,
        limit: usize,
    ) -> Result<(Vec<Vec<u8>>, Option<Vec<u8>>)>;

    /// Get key-value pairs from a shard.
    async fn get_keys(
        &self,
        shard_id: ShardId,
        keys: &[Vec<u8>],
    ) -> Result<Vec<(Vec<u8>, Option<Bytes>)>>;

    /// Import key-value pairs to a shard (idempotent).
    ///
    /// A key the shard already holds keeps its value, because clients write to
    /// the new owner while the old data is still being copied.
    async fn import_keys(&self, shard_id: ShardId, data: &[(Vec<u8>, Bytes)]) -> Result<()>;

    /// Copy keys from one shard to another, skipping keys the source no longer has.
    ///
    /// Returns the number of keys copied.
    async fn migrate_keys(
        &self,
        from_shard: ShardId,
        to_shard: ShardId,
        keys: &[Vec<u8>],
    ) -> Result<u64> {
        // Default implementation: entries without their expiration time
        let data: Vec<(Vec<u8>, Bytes)> = self
            .get_keys(from_shard, keys)
            .await?
            .into_iter()
            .filter_map(|(k, v)| v.map(|v| (k, v)))
            .collect();
        self.import_keys(to_shard, &data).await?;
        Ok(data.len() as u64)
    }

    /// Get the current log index for a shard.
    async fn current_log_index(&self, shard_id: ShardId) -> Result<u64>;

    /// Get log entries affecting a slot since a given index.
    async fn get_slot_log_entries(
        &self,
        shard_id: ShardId,
        slot_id: SlotId,
        from_index: u64,
        limit: usize,
    ) -> Result<Vec<SlotLogEntry>>;

    /// Check if a shard has a specific key.
    async fn has_key(&self, shard_id: ShardId, key: &[u8]) -> Result<bool>;

    /// Get a single key's value.
    async fn get_key(&self, shard_id: ShardId, key: &[u8]) -> Result<Option<Bytes>>;

    /// Put a single key's value (for on-demand migration).
    async fn put_key(&self, shard_id: ShardId, key: &[u8], value: &[u8]) -> Result<()>;

    // ==================== Migration Coordination Methods ====================

    /// Get shard's Raft commit index.
    /// Used for validation to ensure data is durably committed.
    async fn get_shard_commit_index(&self, shard_id: ShardId) -> Result<u64> {
        // Default implementation uses current_log_index
        self.current_log_index(shard_id).await
    }

    /// Count keys in a slot on a shard.
    /// Used for validation to verify all keys were migrated.
    async fn count_keys_in_slot(&self, shard_id: ShardId, slot_id: SlotId) -> Result<u64> {
        // Default implementation scans all keys
        let (keys, _) = self
            .scan_slot_keys(shard_id, slot_id, None, usize::MAX)
            .await?;
        Ok(keys.len() as u64)
    }

    /// Compute checksum for slot data on a shard.
    /// Used for validation to verify data integrity.
    async fn checksum_slot(&self, shard_id: ShardId, slot_id: SlotId) -> Result<u64> {
        // Default implementation: simple hash of key count
        // Real implementations should compute actual data checksum
        let count = self.count_keys_in_slot(shard_id, slot_id).await?;
        Ok(count)
    }

    /// Verify data exists on a follower (availability check).
    /// Returns true if at least one follower has the data.
    async fn verify_on_follower(&self, _shard_id: ShardId, _slot_id: SlotId) -> Result<bool> {
        // Default implementation: assume OK (no follower verification)
        Ok(true)
    }

    /// Get number of replicas for a shard.
    async fn get_replica_count(&self, _shard_id: ShardId) -> Result<u32> {
        // Default implementation: assume 1 (single node)
        Ok(1)
    }

    /// Sync storage to ensure all pending writes are visible.
    /// Called before validation to ensure checksums are accurate.
    async fn sync_storage(&self, _shard_id: ShardId) -> Result<()> {
        // Default implementation: no-op
        Ok(())
    }

    /// Wait for source shard replication to catch up.
    ///
    /// When this node is a follower for the source shard, data may be stale due to
    /// Raft replication lag. This method ensures the local storage is consistent
    /// with the source shard leader before reading data.
    ///
    /// Fails if that cannot be confirmed. Copying stale data and then deleting the
    /// source would lose writes.
    async fn wait_for_source_sync(&self, _shard_id: ShardId) -> Result<()> {
        // Default implementation: sync storage and return
        self.sync_storage(_shard_id).await
    }

    /// Record in the logs of both shards that a slot has moved.
    ///
    /// Afterwards the old shard turns away clients that still write to the slot there.
    /// `epoch` is a topology epoch in which the new shard owns the slot.
    async fn hand_over_slot(
        &self,
        _from_shard: ShardId,
        _to_shard: ShardId,
        _slot_id: SlotId,
        _epoch: u64,
    ) -> Result<()> {
        // Default implementation: no other node writes to the shards
        Ok(())
    }

    /// Get the keys of a slot that a migration copied to a shard and that no client
    /// has written there since.
    async fn imported_keys(&self, _shard_id: ShardId, _slot_id: SlotId) -> Result<Vec<Vec<u8>>> {
        // Default implementation: copies are not tracked
        Ok(Vec::new())
    }

    /// Undo the import of keys, except for those a client has written since.
    async fn revoke_imports(&self, _shard_id: ShardId, _keys: Vec<Vec<u8>>) -> Result<()> {
        // Default implementation: copies are not tracked
        Ok(())
    }

    /// Delete all data for a slot from a shard.
    /// Called after PREPARED state is committed to clean up source.
    ///
    /// `epoch` is a topology epoch in which another shard owns the slot. If the slot
    /// has come back later, its data must stay.
    async fn delete_slot_data(&self, shard_id: ShardId, slot_id: SlotId, epoch: u64) -> Result<()>;

    /// Check if a key was written by this migration (for idempotency).
    async fn is_migration_key_written(
        &self,
        _shard_id: ShardId,
        _key: &[u8],
        _migration_id: &MigrationId,
    ) -> Result<bool> {
        // Default implementation: no tracking, always return false
        Ok(false)
    }

    /// Mark a key as written by this migration (for idempotency).
    async fn mark_migration_key_written(
        &self,
        _shard_id: ShardId,
        _key: &[u8],
        _migration_id: &MigrationId,
    ) -> Result<()> {
        // Default implementation: no-op
        Ok(())
    }

    /// Check if this node is the source shard leader.
    fn is_source_shard_leader(&self, from_shard: ShardId) -> bool;

    /// Check if this node is the target shard leader.
    fn is_target_shard_leader(&self, to_shard: ShardId) -> bool;

    // ==================== Raft-Based Migration Coordination ====================

    /// Check if shards are Raft groups.
    ///
    /// Otherwise this node holds the only copy of its shards, and there is nobody
    /// to agree with on the progress of a migration.
    fn has_shard_raft(&self) -> bool {
        true
    }

    /// Get the ShardRaftNode for a shard.
    ///
    /// This is used to propose migration commands through the target shard's Raft.
    /// Returns None if per-shard Raft is not enabled or the shard doesn't exist.
    fn get_shard_raft_node(&self, _shard_id: ShardId) -> Option<Arc<ShardRaftNode>> {
        // Default implementation: not available
        None
    }

    /// Get all migration records from all shards' MigrationStateMachines.
    ///
    /// This is used to sync SlotMigrator state from Raft-committed state.
    /// Returns records from all shards' MigrationStateMachines.
    fn get_all_raft_migration_records(&self) -> Vec<SlotMigrationRecord> {
        // Default implementation: empty (for test accessors without Raft)
        Vec::new()
    }

    // ==================== Shard Lifecycle Management ====================

    /// Cleanup a tombstoned shard after all migrations are complete.
    ///
    /// This is called by the migration loop to garbage collect shards that have
    /// been fully drained (all slots migrated away) and have passed the grace period.
    /// Implementations should:
    /// 1. Stop any Raft node for the shard
    /// 2. Unregister the shard from the router
    /// 3. Clean up any other shard-specific resources
    ///
    /// Returns Ok(()) if the shard was successfully cleaned up or didn't exist.
    fn gc_tombstoned_shard(&self, _shard_id: ShardId) -> Result<()> {
        // Default implementation: no-op (for test accessors)
        Ok(())
    }
}

/// A log entry affecting a slot (for catch-up phase).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SlotLogEntry {
    /// Log index.
    pub index: u64,
    /// Key affected.
    pub key: Vec<u8>,
    /// Operation type.
    pub operation: SlotLogOperation,
    /// Value (for puts) - stored as `Vec<u8>` for serialization.
    pub value: Option<Vec<u8>>,
}

/// Operation types in the log.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum SlotLogOperation {
    Put,
    Delete,
}

/// Slot migrator for background data migration.
///
/// The migrator runs a background loop that processes pending migrations
/// through their state machine phases.
///
/// # Migration Coordination
///
/// Only the source shard leader should drive migration:
/// - Claim ownership via Raft before processing
/// - Validate target before marking PREPARED
/// - Delete source only after PREPARED is committed
#[derive(Debug)]
pub struct SlotMigrator {
    /// This node's ID.
    node_id: NodeId,

    /// The slot table being managed.
    slot_table: Arc<SlotTable>,

    /// Migration records (slot_id -> record).
    migrations: RwLock<HashMap<SlotId, SlotMigrationRecord>>,

    /// Configuration.
    config: SlotMigratorConfig,

    /// Statistics.
    stats: RwLock<MigrationStats>,

    /// Metrics for observability.
    metrics: Option<Arc<CacheMetrics>>,

    /// Whether the migrator is running.
    running: std::sync::atomic::AtomicBool,

    /// Number of times the loop was started or stopped. A loop ends when this
    /// changes, so there is never more than one.
    loop_generation: std::sync::atomic::AtomicU64,

    /// Whether we had active migrations in the previous iteration.
    /// Used to detect and log when all migrations complete.
    had_active_migrations: std::sync::atomic::AtomicBool,

    /// Ordered event log for the most recent migration events (for testing/debugging).
    event_log: RwLock<Vec<MigrationEvent>>,

    /// When this node last saw a slot's migration to a shard complete (ms since epoch).
    ///
    /// The shard's Raft state machine keeps the record of a finished migration.
    /// This tells that old record from the completion of a new migration of the
    /// same slot to the same shard.
    completions_seen: RwLock<HashMap<(SlotId, ShardId), u64>>,

    /// Slots this node copied and validated, so it also completes their migration.
    ///
    /// The Prepared phase reaches every node through Raft, so the phase alone
    /// does not tell who drives the migration.
    prepared_here: RwLock<HashSet<SlotId>>,

    /// Slots that a shard may still have data of although their migration is complete.
    uncleaned_sources: RwLock<HashMap<(SlotId, ShardId), UncleanedSource>>,

    /// Held shared during every step of a migration, and exclusively while slots are
    /// given to other shards. See `pause_steps`.
    step_lock: tokio::sync::RwLock<()>,
}

/// Source data that has to be deleted after the migration.
#[derive(Debug, Clone, Copy)]
struct UncleanedSource {
    /// A topology epoch in which another shard owns the slot.
    epoch: u64,
    /// When to try next (ms since epoch).
    next_attempt_at: u64,
    /// When to give up (ms since epoch).
    give_up_at: u64,
}

/// Migration statistics.
#[derive(Debug, Clone, Default)]
struct MigrationStats {
    completed: u64,
    failed: u64,
    keys_migrated: u64,
}

impl SlotMigrator {
    /// Create a new slot migrator.
    pub fn new(node_id: NodeId, slot_table: Arc<SlotTable>, config: SlotMigratorConfig) -> Self {
        Self {
            node_id,
            slot_table,
            migrations: RwLock::new(HashMap::new()),
            config,
            stats: RwLock::new(MigrationStats::default()),
            metrics: None,
            running: std::sync::atomic::AtomicBool::new(false),
            loop_generation: std::sync::atomic::AtomicU64::new(0),
            had_active_migrations: std::sync::atomic::AtomicBool::new(false),
            event_log: RwLock::new(Vec::new()),
            completions_seen: RwLock::new(HashMap::new()),
            prepared_here: RwLock::new(HashSet::new()),
            uncleaned_sources: RwLock::new(HashMap::new()),
            step_lock: tokio::sync::RwLock::new(()),
        }
    }

    /// Wait for the running steps and hold back new ones until the guard is dropped.
    ///
    /// Reassign slots and register their migrations only while holding it. A step
    /// waits for Raft and other nodes and then records its result for the slot. If
    /// the slot had been given to another shard meanwhile, the new migration would
    /// be taken for a finished one, and data that was never copied would be lost.
    pub async fn pause_steps(&self) -> tokio::sync::RwLockWriteGuard<'_, ()> {
        self.step_lock.write().await
    }

    /// Hold back topology changes until the guard is dropped, see `pause_steps`.
    pub(super) async fn begin_step(&self) -> tokio::sync::RwLockReadGuard<'_, ()> {
        self.step_lock.read().await
    }

    /// Create with default configuration.
    pub fn with_defaults(slot_table: Arc<SlotTable>) -> Self {
        Self::new(0, slot_table, SlotMigratorConfig::default())
    }

    /// Create with node ID and default configuration.
    pub fn with_node_id(node_id: NodeId, slot_table: Arc<SlotTable>) -> Self {
        Self::new(node_id, slot_table, SlotMigratorConfig::default())
    }

    /// Set metrics for observability.
    pub fn with_metrics(mut self, metrics: Arc<CacheMetrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    /// Record a migration event.
    fn record_event(
        &self,
        slot_id: SlotId,
        from_shard: ShardId,
        to_shard: ShardId,
        event_type: MigrationEventType,
    ) {
        self.record_event_with_duration(slot_id, from_shard, to_shard, event_type, None);
    }

    /// Record a migration event with an optional phase duration.
    fn record_event_with_duration(
        &self,
        slot_id: SlotId,
        from_shard: ShardId,
        to_shard: ShardId,
        event_type: MigrationEventType,
        phase_duration_ms: Option<u64>,
    ) {
        let mut event_log = self.event_log.write();
        if event_log.len() >= MAX_EVENT_LOG_ENTRIES {
            event_log.drain(..MAX_EVENT_LOG_ENTRIES / 2);
        }
        event_log.push(MigrationEvent {
            slot_id,
            from_shard,
            to_shard,
            event_type,
            timestamp_ms: now_ms(),
            node_id: self.node_id,
            phase_duration_ms,
        });
    }

    /// Remember that this node has seen a slot's migration to a shard complete.
    ///
    /// Completions up to that time say nothing about a later migration of the slot to
    /// the same shard.
    pub(super) fn note_completion(&self, slot_id: SlotId, to_shard: ShardId, completed_at: u64) {
        let mut seen = self.completions_seen.write();
        let last = seen.entry((slot_id, to_shard)).or_insert(0);
        *last = completed_at.max(*last);
    }

    /// Check if a record from a Raft state machine is left over from an earlier
    /// migration rather than about the migration in `local`.
    fn is_outdated_raft_record(
        &self,
        raft_record: &SlotMigrationRecord,
        local: Option<&SlotMigrationRecord>,
    ) -> bool {
        if raft_record.phase.is_completed() {
            let seen = self.completions_seen.read();
            let key = (raft_record.slot_id, raft_record.to_shard);
            if seen
                .get(&key)
                .is_some_and(|last| raft_record.updated_at <= *last)
            {
                return true;
            }
        } else if local.is_some_and(|local| raft_record.updated_at < local.created_at) {
            return true;
        }

        // A completion counts even if this node has given up on that epoch
        local.is_some_and(|local| {
            raft_record.to_shard != local.to_shard
                || (raft_record.id.epoch < local.id.epoch && !raft_record.phase.is_completed())
        })
    }

    /// Compute duration since the last event matching the predicate for a given slot.
    fn phase_duration_since(
        &self,
        slot_id: SlotId,
        matcher: impl Fn(&MigrationEventType) -> bool,
    ) -> Option<u64> {
        let now = now_ms();
        self.event_log
            .read()
            .iter()
            .rev()
            .find(|e| e.slot_id == slot_id && matcher(&e.event_type))
            .map(|e| now.saturating_sub(e.timestamp_ms))
    }

    /// Get all migration events (for testing/debugging).
    pub fn events(&self) -> Vec<MigrationEvent> {
        self.event_log.read().clone()
    }

    /// Get events for a specific slot.
    pub fn events_for_slot(&self, slot_id: SlotId) -> Vec<MigrationEvent> {
        self.event_log
            .read()
            .iter()
            .filter(|e| e.slot_id == slot_id)
            .cloned()
            .collect()
    }

    /// Clear the event log.
    pub fn clear_events(&self) {
        self.event_log.write().clear();
    }

    /// Register a new migration.
    pub fn register_migration(&self, slot_id: SlotId, from_shard: ShardId, to_shard: ShardId) {
        let record = SlotMigrationRecord::new(slot_id, from_shard, to_shard);
        self.migrations.write().insert(slot_id, record);
        self.prepared_here.write().remove(&slot_id);
        self.record_event(
            slot_id,
            from_shard,
            to_shard,
            MigrationEventType::Registered,
        );
        tracing::info!(slot_id, from_shard, to_shard, "Registered slot migration");
    }

    /// Register migrations from a reassignment.
    pub fn register_from_reassignment(&self, moves: &[(SlotId, ShardId, ShardId)]) {
        let mut migrations = self.migrations.write();
        for (slot_id, from, to) in moves {
            let record = SlotMigrationRecord::new(*slot_id, *from, *to);
            migrations.insert(*slot_id, record);
            self.prepared_here.write().remove(slot_id);
        }
        // Release lock before recording events
        drop(migrations);

        for (slot_id, from, to) in moves {
            self.record_event(*slot_id, *from, *to, MigrationEventType::Registered);
        }

        tracing::info!(
            count = moves.len(),
            "Registered migrations from reassignment"
        );
    }

    /// Sync migrations from slot table state.
    ///
    /// This detects slots in Migrating state that don't have a migration
    /// registered and auto-registers them. This ensures all nodes know about
    /// pending migrations even if they weren't the node that initiated the
    /// shard removal/addition.
    pub fn sync_from_slot_table(&self) {
        use crate::multiraft::slot_table::SlotState;

        let slot_table = self.slot_table.clone();
        let snapshot = slot_table.snapshot();

        // Collect slots that need migrations
        let mut slots_to_migrate = Vec::new();
        // Collect slots that have completed migration (no longer in Migrating state)
        let mut slots_completed = Vec::new();

        for (slot_id, assignment) in snapshot.slots.iter().enumerate() {
            let slot_id = slot_id as SlotId;
            // Check if slot is migrating
            if let SlotState::Migrating { from, .. } = &assignment.state {
                slots_to_migrate.push((slot_id, *from, assignment.owner));
            } else {
                // Slot is NOT migrating - if we have a local migration record for it,
                // the migration must have completed (slot is now Imported or Stable)
                slots_completed.push(slot_id);
            }
        }

        let mut sync_completed_events: Vec<(SlotId, ShardId, ShardId)> = Vec::new();

        let mut migrations = self.migrations.write();
        let mut inserted_count = 0;
        let mut completed_count = 0;

        // Mark completed migrations based on slot table state
        // This ensures follower nodes see completions when the slot table
        // (which IS synchronized via Raft) is updated by the leader
        for slot_id in slots_completed {
            if let Some(record) = migrations.get_mut(&slot_id) {
                if record.phase.is_in_progress() {
                    // Slot table says this slot is no longer migrating,
                    // so mark our local record as completed
                    // completed_by_node = None indicates sync-completion (not driven by this node)
                    record.completed_by_node = None;
                    let now = now_ms();
                    record.set_phase(MigrationPhase::Completed { completed_at: now });
                    self.prepared_here.write().remove(&slot_id);
                    self.note_completion(slot_id, record.to_shard, now);
                    sync_completed_events.push((slot_id, record.from_shard, record.to_shard));
                    completed_count += 1;
                    tracing::debug!(
                        slot_id,
                        "Migration marked completed based on slot table state (sync)"
                    );
                }
            }
        }

        if completed_count > 0 {
            // Update completed stats
            let mut stats = self.stats.write();
            stats.completed += completed_count as u64;
            tracing::info!(
                count = completed_count,
                "Marked migrations completed from slot table sync"
            );
        }

        // Register new migrations (replacing completed ones if needed)
        for (slot_id, from, to) in slots_to_migrate {
            let should_register = match migrations.get(&slot_id) {
                None => true,
                Some(existing) => {
                    // Replace if:
                    // 1. Existing migration is completed/cleaned, OR
                    // 2. It moves the slot between other shards, e.g. in reverse
                    //    after a shard was added and quickly removed. The slot
                    //    table decides, so the old migration is obsolete.
                    let is_completed = !existing.phase.is_in_progress();
                    let is_obsolete = existing.from_shard != from || existing.to_shard != to;
                    is_completed || is_obsolete
                }
            };

            if should_register {
                tracing::debug!(
                    slot_id,
                    from_shard = from,
                    to_shard = to,
                    "Auto-registered migration from slot table sync"
                );
                let record = SlotMigrationRecord::new(slot_id, from, to);
                migrations.insert(slot_id, record);
                self.prepared_here.write().remove(&slot_id);
                inserted_count += 1;
            }
        }

        if inserted_count > 0 {
            tracing::info!(
                count = inserted_count,
                "Auto-registered migrations from slot table state"
            );
        }

        drop(migrations);

        // Record events after releasing the migrations lock
        for (slot_id, from_shard, to_shard) in sync_completed_events {
            self.record_event(
                slot_id,
                from_shard,
                to_shard,
                MigrationEventType::SyncCompleted,
            );
        }
    }

    /// Sync migrations by detecting active migrations from peers.
    ///
    /// This is a secondary sync mechanism that allows nodes to pick up
    /// migrations that were registered on other nodes but not locally
    /// (e.g., when shard removal was initiated on a different node).
    pub fn sync_from_peer_migrations(&self, peer_migrations: &[SlotMigrationRecord]) {
        tracing::debug!(
            node_id = self.node_id,
            peer_count = peer_migrations.len(),
            "Syncing migrations from peers"
        );

        let mut new_migrations = Vec::new();
        let mut updated_migrations = Vec::new();
        let mut replaced_migrations = Vec::new();

        for record in peer_migrations {
            let migrations = self.migrations.read();
            if let Some(existing) = migrations.get(&record.slot_id) {
                // Check if this is a DIFFERENT migration (new epoch with different from/to).
                // This happens during add-then-remove scenarios where:
                // - ADD: slot migrates from original_shard -> new_shard
                // - REMOVE: slot migrates from new_shard -> original_shard
                // The peer's migration should replace ours if it has different from/to shards.
                let is_different_migration = record.from_shard != existing.from_shard
                    || record.to_shard != existing.to_shard;

                if is_different_migration && record.phase.is_in_progress() {
                    // Peer has a newer migration for this slot (different direction)
                    // Replace our old migration with theirs
                    tracing::debug!(
                        slot_id = record.slot_id,
                        old_from = existing.from_shard,
                        old_to = existing.to_shard,
                        new_from = record.from_shard,
                        new_to = record.to_shard,
                        "Replacing migration with different direction from peer"
                    );
                    replaced_migrations.push(record.clone());
                } else if record.phase.is_more_advanced_than(&existing.phase) {
                    // Same migration, peer has more advanced phase
                    // (Claimed > Pending, Scanning > Claimed, etc.)
                    updated_migrations.push(record.clone());
                }
            } else if record.phase.is_in_progress() {
                // New migration - copy from peer (preserving phase)
                new_migrations.push(record.clone());
            }
        }

        if !new_migrations.is_empty()
            || !updated_migrations.is_empty()
            || !replaced_migrations.is_empty()
        {
            let new_count = new_migrations.len();
            let updated_count = updated_migrations.len();
            let replaced_count = replaced_migrations.len();

            tracing::debug!(
                node_id = self.node_id,
                new_count,
                updated_count,
                replaced_count,
                "Applying peer migration sync"
            );

            // Collect event data for recording after lock is dropped
            let mut peer_synced_events: Vec<(SlotId, ShardId, ShardId, bool)> = Vec::new();

            let mut migrations = self.migrations.write();

            // Add new migrations (preserving peer's phase)
            for record in &new_migrations {
                peer_synced_events.push((record.slot_id, record.from_shard, record.to_shard, true));
                migrations.insert(record.slot_id, record.clone());
            }

            // Update existing migrations with more advanced phases
            for record in &updated_migrations {
                peer_synced_events.push((
                    record.slot_id,
                    record.from_shard,
                    record.to_shard,
                    false,
                ));
                migrations.insert(record.slot_id, record.clone());
            }

            // Replace old migrations with new direction (e.g., after add-then-remove)
            for record in &replaced_migrations {
                peer_synced_events.push((record.slot_id, record.from_shard, record.to_shard, true));
                migrations.insert(record.slot_id, record.clone());
            }

            drop(migrations);

            // Record PeerSynced events after lock is dropped
            for (slot_id, from_shard, to_shard, is_new) in peer_synced_events {
                self.record_event(
                    slot_id,
                    from_shard,
                    to_shard,
                    MigrationEventType::PeerSynced { is_new },
                );
            }

            tracing::info!(
                new = new_count,
                updated = updated_count,
                replaced = replaced_count,
                "Synced migrations from peer state"
            );
        }
    }

    /// Get migration status.
    pub fn status(&self) -> MigrationStatus {
        let migrations = self.migrations.read();
        let stats = self.stats.read();

        let mut by_phase: HashMap<String, usize> = HashMap::new();
        let mut active = 0;
        let mut completed = 0;
        let mut failed = 0;
        let mut prepared = 0;
        let mut claimed = 0;

        for record in migrations.values() {
            *by_phase.entry(record.phase.name().to_string()).or_insert(0) += 1;

            match &record.phase {
                MigrationPhase::Completed { .. } | MigrationPhase::Cleaned { .. } => completed += 1,
                MigrationPhase::Failed { .. } => failed += 1,
                MigrationPhase::Prepared { .. } => {
                    prepared += 1;
                    active += 1;
                }
                MigrationPhase::Claimed { .. } => {
                    claimed += 1;
                    active += 1;
                }
                _ => active += 1,
            }
        }

        MigrationStatus {
            active_migrations: active,
            // Finished records stay in the map, so the two counts overlap
            completed_migrations: completed.max(stats.completed as usize),
            failed_migrations: failed + stats.failed as usize,
            total_keys_migrated: stats.keys_migrated,
            by_phase,
            prepared_count: prepared,
            claimed_count: claimed,
        }
    }

    /// Get a migration record.
    pub fn get_migration(&self, slot_id: SlotId) -> Option<SlotMigrationRecord> {
        self.migrations.read().get(&slot_id).cloned()
    }

    /// Get mutable access to migrations (for testing only).
    #[cfg(test)]
    pub fn migrations_mut(
        &self,
    ) -> parking_lot::RwLockWriteGuard<'_, HashMap<SlotId, SlotMigrationRecord>> {
        self.migrations.write()
    }

    /// Get all active migrations.
    pub fn active_migrations(&self) -> Vec<SlotMigrationRecord> {
        self.migrations
            .read()
            .values()
            .filter(|r| r.phase.is_in_progress())
            .cloned()
            .collect()
    }

    /// Run the migration loop (call from a spawned task).
    pub async fn run<A: MigrationDataAccessor>(
        &self,
        accessor: Arc<A>,
        control_plane: Option<Arc<SlotControlPlane>>,
    ) {
        use std::sync::atomic::Ordering;

        let generation = self.loop_generation.fetch_add(1, Ordering::SeqCst) + 1;
        self.running.store(true, Ordering::SeqCst);

        tracing::info!("Starting slot migration loop");

        while self.loop_generation.load(Ordering::SeqCst) == generation {
            // Process pending migrations
            if let Err(e) = self.process_migrations(&accessor, &control_plane).await {
                tracing::warn!(error = %e, "Error in migration loop");
            }

            tokio::time::sleep(self.config.loop_interval).await;
        }

        tracing::info!("Slot migration loop stopped");
    }

    /// Stop the migration loop.
    pub fn stop(&self) {
        use std::sync::atomic::Ordering;
        self.loop_generation.fetch_add(1, Ordering::SeqCst);
        self.running.store(false, Ordering::SeqCst);
    }

    /// Check if the migrator is running.
    pub fn is_running(&self) -> bool {
        self.running.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Sync local migration state from Raft-committed state.
    ///
    /// This is critical for ensuring all nodes have the same view of migration states
    /// when claims and transitions are committed via Raft on other nodes.
    fn sync_from_raft_state_machines<A: MigrationDataAccessor>(&self, accessor: &Arc<A>) {
        let raft_records = accessor.get_all_raft_migration_records();

        if raft_records.is_empty() {
            return;
        }

        let mut updated = 0;
        let mut newly_completed: Vec<(SlotId, ShardId, ShardId)> = Vec::new();
        let mut migrations = self.migrations.write();

        for raft_record in raft_records {
            let local_record = migrations.get_mut(&raft_record.slot_id);
            if self.is_outdated_raft_record(&raft_record, local_record.as_deref()) {
                continue;
            }
            // Not the time on this node, whose clock may be behind that of the node that
            // completed the migration
            let note_completion = |record: &SlotMigrationRecord| {
                self.note_completion(record.slot_id, record.to_shard, record.updated_at);
            };

            if let Some(local_record) = local_record {
                // Update if Raft state is more advanced than local state, or if
                // another node has taken the migration over in a newer epoch
                let was_in_progress = local_record.phase.is_in_progress();
                let was_completed = local_record.phase.is_completed();
                let taken_over = was_in_progress && raft_record.id.epoch > local_record.id.epoch;
                if taken_over || raft_record.phase.is_more_advanced_than(&local_record.phase) {
                    tracing::debug!(
                        slot_id = raft_record.slot_id,
                        old_phase = local_record.phase.name(),
                        new_phase = raft_record.phase.name(),
                        node_id = self.node_id,
                        "Syncing more advanced phase from Raft state machine"
                    );
                    local_record.id = raft_record.id.clone();
                    local_record.phase = raft_record.phase.clone();
                    local_record.updated_at = raft_record.updated_at;
                    local_record.last_progress_at = raft_record.last_progress_at;
                    updated += 1;
                    if taken_over || raft_record.phase.is_completed() {
                        self.prepared_here.write().remove(&raft_record.slot_id);
                    }

                    // If Raft says Completed and our local record was not yet,
                    // update the slot table so non-owner nodes transition Migrating → Imported.
                    if !was_completed && raft_record.phase.is_completed() {
                        newly_completed.push((
                            raft_record.slot_id,
                            local_record.from_shard,
                            local_record.to_shard,
                        ));
                    }
                }
                // With another ID it may be a later migration, which this node has yet to
                // hear of
                if raft_record.phase.is_completed() && raft_record.id == local_record.id {
                    note_completion(&raft_record);
                }
            } else if raft_record.phase.is_completed() {
                // A migration this node did not know about. Migrations still in
                // progress are registered from the slot table, which also knows
                // the source shard.
                tracing::debug!(
                    slot_id = raft_record.slot_id,
                    phase = raft_record.phase.name(),
                    node_id = self.node_id,
                    "Adding migration from Raft state machine"
                );
                newly_completed.push((
                    raft_record.slot_id,
                    raft_record.from_shard,
                    raft_record.to_shard,
                ));
                note_completion(&raft_record);
                migrations.insert(raft_record.slot_id, raft_record);
                updated += 1;
            }
        }

        drop(migrations);

        // Update slot table and emit events for newly-completed migrations.
        // This ensures non-owner nodes transition their slot tables from Migrating → Imported
        // when they learn about completions via Raft state machine sync.
        for (slot_id, from_shard, to_shard) in &newly_completed {
            self.slot_table.mark_imported(*slot_id);
            self.record_event(
                *slot_id,
                *from_shard,
                *to_shard,
                MigrationEventType::SyncCompleted,
            );
            tracing::debug!(
                slot_id,
                node_id = self.node_id,
                "Marked slot imported from Raft state machine sync"
            );
        }

        if updated > 0 {
            tracing::debug!(
                node_id = self.node_id,
                updated,
                newly_completed = newly_completed.len(),
                "Synced migration state from Raft state machines"
            );
        }
    }

    /// Process one iteration of migrations.
    async fn process_migrations<A: MigrationDataAccessor>(
        &self,
        accessor: &Arc<A>,
        control_plane: &Option<Arc<SlotControlPlane>>,
    ) -> Result<()> {
        let step = self.begin_step().await;

        // Sync migrations from slot table state to ensure all nodes know about
        // pending migrations (important when shard removal was triggered on another node)
        self.sync_from_slot_table();

        // Sync migrations from Raft state machines to get authoritative phase state
        // This ensures local state reflects Raft-committed claims and transitions
        self.sync_from_raft_state_machines(accessor);

        // Get migrations that need processing
        let pending: Vec<SlotMigrationRecord> = {
            let migrations = self.migrations.read();
            migrations
                .values()
                .filter(|r| r.phase.is_in_progress())
                .cloned()
                .collect()
        };
        drop(step);

        // Count phases for metrics and logging
        let pending_count = pending
            .iter()
            .filter(|r| matches!(r.phase, MigrationPhase::Pending))
            .count();
        let claimed_count = pending
            .iter()
            .filter(|r| matches!(r.phase, MigrationPhase::Claimed { .. }))
            .count();
        let scanning_count = pending
            .iter()
            .filter(|r| matches!(r.phase, MigrationPhase::Scanning { .. }))
            .count();
        let streaming_count = pending
            .iter()
            .filter(|r| matches!(r.phase, MigrationPhase::Streaming { .. }))
            .count();
        let prepared_count = pending
            .iter()
            .filter(|r| matches!(r.phase, MigrationPhase::Prepared { .. }))
            .count();

        // Update metrics for slot migration states
        if let Some(metrics) = &self.metrics {
            metrics.update_slot_migration_states(
                pending_count,
                claimed_count,
                streaming_count,
                prepared_count,
            );
        }

        // Log migration state when there are active migrations
        if !pending.is_empty() {
            tracing::debug!(
                node_id = self.node_id,
                total = pending.len(),
                pending = pending_count,
                claimed = claimed_count,
                scanning = scanning_count,
                streaming = streaming_count,
                prepared = prepared_count,
                "Processing migrations"
            );
        }

        // Process migrations in priority order:
        // 1. Non-Pending phases first (Claimed, Scanning, etc.) - these are already in progress
        // 2. Then Pending phases (limited to avoid starving other phases)
        //
        // This prevents the scenario where claiming all 200+ slots blocks
        // processing of already-claimed slots for minutes.
        let max_pending_per_iteration = 50; // Limit new claims per iteration

        // Partition into non-pending and pending
        let (non_pending, mut pending_only): (Vec<_>, Vec<_>) = pending
            .into_iter()
            .partition(|r| !matches!(r.phase, MigrationPhase::Pending));
        // Only the leader of a slot's new shard can claim it. Slots of a shard without a
        // leader would use up the limit for as long as that lasts.
        pending_only.retain(|record| Self::leads_target(record, accessor));
        pending_only.truncate(max_pending_per_iteration); // Rest in next iteration

        // Slots are independent of each other, and each step mostly waits for Raft,
        // so advance several at a time.
        for records in [non_pending, pending_only] {
            stream::iter(records)
                .for_each_concurrent(CONCURRENT_SLOTS, |record| {
                    self.advance_or_mark_failed(record, accessor, control_plane)
                })
                .await;
        }

        {
            let _step = self.begin_step().await;

            // Handle retries for failed migrations
            self.process_retries().await;

            // Check for and takeover stale migrations
            self.process_stale_migrations(accessor).await;
        }

        self.clean_up_sources(accessor).await;

        // Re-count active migrations AFTER processing (some may have completed)
        let active_after: usize = self
            .migrations
            .read()
            .values()
            .filter(|r| r.phase.is_in_progress())
            .count();

        // Detect and log when all migrations complete
        let has_active = active_after > 0;
        let had_active = self
            .had_active_migrations
            .swap(has_active, std::sync::atomic::Ordering::SeqCst);

        if had_active && !has_active {
            // Transitioned from having migrations to having none
            let stats = self.stats.read();
            tracing::info!(
                node_id = self.node_id,
                total_completed = stats.completed,
                total_failed = stats.failed,
                "All slot migrations completed"
            );
        }

        // Log periodic status when there are active migrations
        if active_after > 0 && active_after % 10 == 0 {
            tracing::debug!(
                node_id = self.node_id,
                active_migrations = active_after,
                "Migration progress"
            );
        }

        // Migrations driven by other nodes also count towards draining a shard
        if let Some(control_plane) = control_plane {
            control_plane.refresh_draining_shards();
        }

        // Garbage collect tombstoned shards that have passed the grace period
        self.gc_tombstoned_shards(accessor, control_plane);

        Ok(())
    }

    /// Advance a migration, and mark it as failed if the error is permanent.
    async fn advance_or_mark_failed<A: MigrationDataAccessor>(
        &self,
        record: SlotMigrationRecord,
        accessor: &Arc<A>,
        control_plane: &Option<Arc<SlotControlPlane>>,
    ) {
        let _step = self.begin_step().await;
        let Err(e) = self
            .advance_migration(record.slot_id, accessor, control_plane)
            .await
        else {
            return;
        };

        // Only mark as failed for permanent (non-retryable) errors.
        // Transient errors like NotLeader should be silently retried on the next
        // iteration - they don't indicate a migration failure, just that the
        // operation couldn't be performed right now (e.g., leader election in progress,
        // different shard leader, etc.).
        if e.is_retryable() {
            tracing::debug!(
                slot_id = record.slot_id,
                phase = record.phase.name(),
                error = %e,
                "Transient error advancing migration, will retry"
            );
            return;
        }

        tracing::warn!(
            slot_id = record.slot_id,
            phase = record.phase.name(),
            error = %e,
            "Failed to advance migration (permanent error)"
        );
        if let Some(record) = self.migrations.write().get_mut(&record.slot_id) {
            let error = e.to_string();
            record.mark_failed(error.clone());
            let retry_count = match &record.phase {
                MigrationPhase::Failed { retry_count, .. } => *retry_count,
                _ => 0,
            };
            self.record_event(
                record.slot_id,
                record.from_shard,
                record.to_shard,
                MigrationEventType::Failed { error, retry_count },
            );
        }
    }

    /// Garbage collect tombstoned shards that have passed the grace period.
    ///
    /// This is called periodically from the migration loop to clean up shards
    /// that have been fully drained (all slots migrated away).
    fn gc_tombstoned_shards<A: MigrationDataAccessor>(
        &self,
        accessor: &Arc<A>,
        control_plane: &Option<Arc<SlotControlPlane>>,
    ) {
        let Some(cp) = control_plane else {
            return;
        };

        // Get shards that have passed the tombstone grace period
        let gc_candidates = cp.get_gc_candidates();

        for shard_id in gc_candidates {
            // Step 1: Clean up shard resources (Raft node, router entry, storage)
            if let Err(e) = accessor.gc_tombstoned_shard(shard_id) {
                // Keep the shard: reads still fall back to the data it holds
                tracing::debug!(
                    shard_id,
                    error = %e,
                    "Tombstoned shard cannot be cleaned up yet"
                );
                continue;
            }

            // Step 2: Remove from control plane's shard_states
            if let Err(e) = cp.gc_shard(shard_id) {
                tracing::warn!(
                    shard_id,
                    error = %e,
                    "Error removing tombstoned shard from control plane"
                );
            } else {
                tracing::info!(
                    shard_id,
                    node_id = self.node_id,
                    "Successfully garbage collected tombstoned shard"
                );
            }
        }
    }

    /// Advance a single migration through its state machine.
    ///
    /// # Coordination
    ///
    /// Migration ownership is determined by:
    /// 1. If source shard has an active leader → source shard leader drives migration ("push" model)
    /// 2. If source shard is draining/removed (no leader) → target shard leader drives migration ("pull" model)
    ///
    /// This ensures migrations can complete even when source shards are being removed.
    pub(crate) async fn advance_migration<A: MigrationDataAccessor>(
        &self,
        slot_id: SlotId,
        accessor: &Arc<A>,
        control_plane: &Option<Arc<SlotControlPlane>>,
    ) -> Result<()> {
        let record = self
            .migrations
            .read()
            .get(&slot_id)
            .cloned()
            .ok_or(Error::MigrationNotFound(slot_id as u32))?;

        tracing::debug!(
            slot_id,
            phase = record.phase.name(),
            node_id = self.node_id,
            from_shard = record.from_shard,
            to_shard = record.to_shard,
            "Advancing migration"
        );

        // Determine who should drive this migration:
        // Target shard leader ALWAYS drives migration (pull model) because:
        // 1. Migration commands must go through target shard's Raft
        // 2. Only target shard leader can propose to target shard's Raft
        // 3. This ensures proper coordination even when source/target leaders differ
        let is_source_leader = accessor.is_source_shard_leader(record.from_shard);
        let is_target_leader = accessor.is_target_shard_leader(record.to_shard);

        // Only target shard leader drives migration
        let should_drive = is_target_leader;

        tracing::debug!(
            slot_id,
            node_id = self.node_id,
            from_shard = record.from_shard,
            to_shard = record.to_shard,
            is_source_leader,
            is_target_leader,
            should_drive,
            phase = record.phase.name(),
            "Migration drive decision"
        );

        // Once a node drives a migration locally through Scanning/Streaming/CatchingUp/Prepared,
        // it must continue to Completed even if it's no longer the target shard leader.
        // Raft passes its proposals on to the new leader.
        //
        // This is important because:
        // 1. Local work phases (Scanning, Streaming, CatchingUp) don't go through Raft
        // 2. If leadership changes mid-migration, the new leader won't know about these phases
        // 3. The original claim owner must continue driving to avoid stuck migrations
        // 4. Prepared is the validated-but-not-yet-committed phase — if the owner loses
        //    leadership after CatchingUp → Prepared, it must still drive to Completed
        //
        // We check if this node is the original claim owner by looking at MigrationStateMachine
        // records, which are Raft-committed and thus authoritative.
        let is_migration_owner = match &record.phase {
            MigrationPhase::Claimed { owner_node, .. } => *owner_node == self.node_id,
            // For local work phases, the owner IS this node if we have a record
            // in this phase (only the owner transitions to these phases)
            MigrationPhase::Scanning { .. }
            | MigrationPhase::Streaming { .. }
            | MigrationPhase::CatchingUp { .. } => true,
            // Owner drives through Prepared to Completed. The other nodes leave it
            // alone; if the owner is gone, they take the stale migration over.
            MigrationPhase::Prepared { .. } => {
                if !self.prepared_here.read().contains(&slot_id) {
                    return Ok(());
                }
                true
            }
            // For terminal/initial phases, only target leader should drive
            MigrationPhase::Pending
            | MigrationPhase::Completed { .. }
            | MigrationPhase::Cleaned { .. }
            | MigrationPhase::Failed { .. } => false,
        };

        if !should_drive && !is_migration_owner {
            return Ok(());
        }

        match &record.phase {
            MigrationPhase::Pending => {
                tracing::info!(
                    slot_id,
                    node_id = self.node_id,
                    from_shard = record.from_shard,
                    to_shard = record.to_shard,
                    "Claiming migration ownership"
                );
                self.claim_migration(slot_id, &record, accessor).await?;
                // After successful claim, immediately transition to Scanning
                // instead of waiting for the next iteration. This dramatically
                // speeds up migrations by avoiding the iteration delay.
                // claim_migration also returns Ok when this node may not claim,
                // e.g. because it is not the target shard leader.
                let claimed = self
                    .get_migration(slot_id)
                    .is_some_and(|r| r.phase.is_claimed_by(self.node_id));
                if claimed {
                    self.transition_to_scanning(slot_id).await?;
                }
            }
            MigrationPhase::Claimed {
                owner_node,
                claim_epoch,
                ..
            } => {
                // The epoch check ensures we don't process stale migrations from old epochs.
                if *claim_epoch != record.id.epoch {
                    if let Some(metrics) = &self.metrics {
                        metrics.record_epoch_conflict();
                    }
                    return Ok(());
                }
                // Check if we're the owner.
                // NOTE: The owner can transition to Scanning even if no longer target leader,
                // since transition_to_scanning is a local state update (not Raft-based).
                // This prevents migrations from getting stuck when leadership changes after claim.
                if *owner_node != self.node_id {
                    return Ok(());
                }
                self.transition_to_scanning(slot_id).await?;
            }
            MigrationPhase::Scanning { cursor, keys_found } => {
                if !self.is_valid_owner(&record) {
                    return Ok(());
                }
                self.process_scanning(slot_id, cursor.clone(), *keys_found, accessor)
                    .await?;
            }
            MigrationPhase::Streaming {
                keys_total,
                keys_transferred,
                last_key,
            } => {
                if !self.is_valid_owner(&record) {
                    return Ok(());
                }
                self.process_streaming(
                    slot_id,
                    *keys_total,
                    *keys_transferred,
                    last_key.clone(),
                    accessor,
                )
                .await?;
            }
            MigrationPhase::CatchingUp { from_log_index } => {
                if !self.is_valid_owner(&record) {
                    return Ok(());
                }
                self.process_catching_up(slot_id, *from_log_index, accessor, control_plane)
                    .await?;
            }
            MigrationPhase::Prepared { .. } => {
                if !self.is_valid_owner(&record) {
                    return Ok(());
                }
                self.transition_to_completed(slot_id, accessor, control_plane)
                    .await?;
            }
            MigrationPhase::Completed { .. } => {
                // Migration complete, nothing to do
            }
            MigrationPhase::Cleaned { .. } => {
                // Fully cleaned up, nothing to do
            }
            MigrationPhase::Failed { .. } => {
                // Handled in process_retries
            }
        }

        Ok(())
    }

    /// Check if this node is the valid owner of the migration.
    fn is_valid_owner(&self, record: &SlotMigrationRecord) -> bool {
        match &record.phase {
            MigrationPhase::Claimed {
                owner_node,
                claim_epoch,
                ..
            } => *owner_node == self.node_id && *claim_epoch == record.id.epoch,
            // For phases after Claimed, check the previous claim info
            // We need to track owner through all phases
            _ => {
                // For non-claimed phases, we rely on leadership check
                // which is done in advance_migration
                true
            }
        }
    }

    /// Claim ownership of a migration via Raft proposal.
    ///
    /// This proposes a Claim command through the target shard's Raft to ensure
    /// cluster-wide consistency. The claim will only be applied when committed.
    pub(crate) async fn claim_migration<A: MigrationDataAccessor>(
        &self,
        slot_id: SlotId,
        record: &SlotMigrationRecord,
        accessor: &Arc<A>,
    ) -> Result<()> {
        // Check if already claimed by someone else (local check before proposing)
        if let MigrationPhase::Claimed { owner_node, .. } = &record.phase {
            if *owner_node != self.node_id {
                tracing::debug!(
                    slot_id,
                    owner_node,
                    self_node_id = self.node_id,
                    "Migration already claimed by another node"
                );
                return Ok(());
            }
        }

        // The target shard still has the record of the last migration that brought it
        // this slot. It ignores claims with an older epoch, and drivers that share an
        // epoch could not tell which of them has been replaced.
        let raft_node = accessor.get_shard_raft_node(record.to_shard);
        let state_machine = raft_node
            .as_ref()
            .map(|node| node.migration_state_machine());
        let last = state_machine
            .and_then(|state_machine| state_machine.get_migration(slot_id))
            .map(|last| SlotMigrationRecord {
                to_shard: record.to_shard, // It does not know the shards
                ..last
            });
        let epoch = last.as_ref().map_or(record.id.epoch, |last| {
            record.id.epoch.max(last.id.epoch + 1)
        });
        let is_next_migration = last.as_ref().is_some_and(|last| last.phase.is_completed());
        if is_next_migration
            && last.is_some_and(|last| !self.is_outdated_raft_record(&last, Some(record)))
        {
            return Ok(()); // It is this one. The next sync brings the news
        }

        // Try to propose through target shard's Raft
        let command = MigrationRaftCommand::Claim {
            migration_id: MigrationId::new(slot_id, epoch),
            leader_id: self.node_id,
            is_next_migration,
            proposed_at: now_ms(),
        };

        match self
            .propose_to_target_shard(command, record.to_shard, accessor)
            .await
        {
            Ok(_) => {
                // The claim has no effect if the migration was completed just before
                if state_machine.is_some_and(|sm| !sm.is_claimed_by(slot_id, self.node_id)) {
                    return Ok(());
                }
                // Apply to local state ONLY after successful Raft commit
                self.apply_claim_to_local_state(slot_id, epoch);
                tracing::info!(
                    slot_id,
                    node_id = self.node_id,
                    epoch,
                    target_shard = record.to_shard,
                    "Migration claim committed via Raft"
                );
                Ok(())
            }
            Err(Error::Raft(RaftError::NotLeader { leader })) => {
                // Not the target shard leader - can't propose claim
                tracing::trace!(
                    slot_id,
                    node_id = self.node_id,
                    target_shard = record.to_shard,
                    ?leader,
                    "Skipping claim: not target shard leader"
                );
                Ok(()) // Not an error, just skip this iteration
            }
            Err(e) => {
                // CRITICAL: Do NOT fall back to local state on Raft failure!
                // This could cause split-brain where two nodes both think they own the migration.
                // Instead, fail and let the retry logic handle it.
                tracing::warn!(
                    slot_id,
                    node_id = self.node_id,
                    target_shard = record.to_shard,
                    error = %e,
                    "Raft proposal failed for claim - will retry"
                );
                Err(e)
            }
        }
    }

    /// Apply a successful claim to local state.
    /// Only called after Raft has committed the claim.
    fn apply_claim_to_local_state(&self, slot_id: SlotId, claim_epoch: u64) {
        let now = now_ms();
        let claimed_phase = MigrationPhase::Claimed {
            owner_node: self.node_id,
            claim_epoch: 0, // Placeholder for comparison
            claimed_at: now,
        };

        let mut migrations = self.migrations.write();
        if let Some(record) = migrations.get_mut(&slot_id) {
            // Only apply if the current phase is NOT more advanced than Claimed.
            // This prevents overwriting phases like Scanning, Streaming, CatchingUp, Prepared
            // when the Raft commit arrives after local progression.
            if record.phase.ordinal() > claimed_phase.ordinal() {
                return;
            }

            record.id.epoch = claim_epoch;
            record.set_phase(MigrationPhase::Claimed {
                owner_node: self.node_id,
                claim_epoch,
                claimed_at: now,
            });
            self.record_event(
                slot_id,
                record.from_shard,
                record.to_shard,
                MigrationEventType::Claimed { claim_epoch },
            );
        }
    }

    /// Propose a migration command through the target shard's Raft.
    ///
    /// This is the core method for Raft-based migration coordination.
    /// All critical state transitions (Claim, Prepared, Completed) go through
    /// the target shard's Raft to ensure cluster-wide consistency.
    async fn propose_to_target_shard<A: MigrationDataAccessor>(
        &self,
        command: MigrationRaftCommand,
        target_shard: ShardId,
        accessor: &Arc<A>,
    ) -> Result<()> {
        if !accessor.has_shard_raft() {
            return Ok(());
        }

        // Get target shard's RaftNode
        let raft_node = accessor
            .get_shard_raft_node(target_shard)
            .ok_or(Error::ShardNotFound(target_shard))?;

        // Only the leader claims a migration. It may lose the leadership before it is
        // done, and the other nodes only learn about the progress through Raft.
        if matches!(command, MigrationRaftCommand::Claim { .. }) {
            raft_node.propose_migration(command).await?;
        } else {
            raft_node.propose_migration_progress(command).await?;
        }
        Ok(())
    }

    /// Make sure that no more client writes reach the source, and that this node has
    /// all that did.
    async fn hand_over_slot<A: MigrationDataAccessor>(
        &self,
        record: &SlotMigrationRecord,
        accessor: &Arc<A>,
    ) -> Result<()> {
        let epoch = self.slot_table.epoch().value();
        accessor
            .hand_over_slot(record.from_shard, record.to_shard, record.slot_id, epoch)
            .await?;
        accessor.wait_for_source_sync(record.from_shard).await
    }

    /// Check with the target shard's leader whether this node still drives a migration.
    ///
    /// Another node takes over a migration that seems stale, and this one may not have
    /// heard of that yet. Two drivers must not delete the source data and compare the
    /// copies with it at the same time: the copies would be taken for outdated ones.
    async fn is_still_driver<A: MigrationDataAccessor>(
        &self,
        record: &SlotMigrationRecord,
        accessor: &Arc<A>,
    ) -> Result<bool> {
        let Some(raft_node) = accessor.get_shard_raft_node(record.to_shard) else {
            return Ok(true);
        };
        accessor.wait_for_source_sync(record.to_shard).await?;
        let current = raft_node
            .migration_state_machine()
            .get_migration(record.slot_id);
        Ok(current.map_or(true, |current| {
            current.id.epoch == record.id.epoch && !current.phase.is_completed()
        }))
    }

    /// Transition from Claimed to Scanning.
    pub(crate) async fn transition_to_scanning(&self, slot_id: SlotId) -> Result<()> {
        let mut migrations = self.migrations.write();
        if let Some(record) = migrations.get_mut(&slot_id) {
            let old_phase = record.phase.name();
            // Guard against regression from completed states
            if matches!(record.phase, MigrationPhase::Completed { .. }) {
                return Ok(());
            }
            record.set_phase(MigrationPhase::Scanning {
                cursor: None,
                keys_found: 0,
            });
            self.record_event(
                slot_id,
                record.from_shard,
                record.to_shard,
                MigrationEventType::ScanningStarted,
            );
            tracing::debug!(slot_id, old_phase, "Migration: {} → Scanning", old_phase);
        } else {
            tracing::warn!(slot_id, "Migration not found during transition to scanning");
        }
        Ok(())
    }

    /// Process the Scanning phase.
    pub(crate) async fn process_scanning<A: MigrationDataAccessor>(
        &self,
        slot_id: SlotId,
        cursor: Option<Vec<u8>>,
        keys_found: u64,
        accessor: &Arc<A>,
    ) -> Result<()> {
        let record = self
            .migrations
            .read()
            .get(&slot_id)
            .cloned()
            .ok_or(Error::MigrationNotFound(slot_id as u32))?;

        // On first scan batch, ensure source shard data is final, replicated and
        // visible. This is critical when this node is a follower for the source shard,
        // as Raft replication lag could cause us to miss keys.
        if cursor.is_none() {
            tracing::debug!(
                slot_id,
                from_shard = record.from_shard,
                "Handing over the slot before scanning"
            );
            self.hand_over_slot(&record, accessor).await?;
        }

        tracing::trace!(
            slot_id,
            from_shard = record.from_shard,
            has_cursor = cursor.is_some(),
            batch_size = self.config.scan_batch_size,
            "Scanning slot keys"
        );

        // Scan a batch of keys from source shard
        let (keys, next_cursor) = accessor
            .scan_slot_keys(
                record.from_shard,
                slot_id,
                cursor.as_deref(),
                self.config.scan_batch_size,
            )
            .await?;

        let new_keys_found = keys_found + keys.len() as u64;

        // Handle reversed migration case:
        // When a migration direction is reversed (e.g., ADD shard then REMOVE immediately),
        // the source shard (newly added) may have no keys because the original forward
        // migration never completed. In this case, the data is still on the target shard
        // (the original location). We can skip data transfer and complete immediately.
        if cursor.is_none() && keys.is_empty() && next_cursor.is_none() {
            // First scan found no keys. Check if target already has this slot's data.
            let (target_keys, _) = accessor
                .scan_slot_keys(record.to_shard, slot_id, None, 1)
                .await
                .unwrap_or_else(|_| (vec![], None));

            if !target_keys.is_empty() {
                tracing::info!(
                    slot_id,
                    from_shard = record.from_shard,
                    to_shard = record.to_shard,
                    "Migration reversed: source has no data, target already has data. Skipping transfer."
                );

                // The other nodes wait for the completion as well
                self.propose_completed(&record, accessor).await?;

                // Mark migration as completed - data is already at target
                let now = now_ms();
                if let Some(record) = self.migrations.write().get_mut(&slot_id) {
                    record.keys_migrated = 0; // No transfer needed
                    record.completed_by_node = Some(self.node_id);
                    record.set_phase(MigrationPhase::Completed { completed_at: now });
                }
                // Replicas of the source on other nodes may still have some keys
                self.clean_up_source_later(&record, accessor);
                // The slot table must agree, or the slot is registered for
                // migration again
                self.slot_table.mark_imported(slot_id);
                self.prepared_here.write().remove(&slot_id);
                self.note_completion(slot_id, record.to_shard, now);
                let (from_shard, to_shard) = (record.from_shard, record.to_shard);

                // Record SkippedReversed event
                self.record_event(
                    slot_id,
                    from_shard,
                    to_shard,
                    MigrationEventType::SkippedReversed,
                );

                // Update stats
                let mut stats = self.stats.write();
                stats.completed += 1;

                return Ok(());
            }
        }

        let mut migrations = self.migrations.write();
        if let Some(record) = migrations.get_mut(&slot_id) {
            if next_cursor.is_none() {
                // No more data to scan (cursor exhausted), transition to Streaming
                record.set_phase(MigrationPhase::Streaming {
                    keys_total: new_keys_found,
                    keys_transferred: 0,
                    last_key: None,
                });
                let scan_duration = self.phase_duration_since(slot_id, |t| {
                    matches!(t, MigrationEventType::ScanningStarted)
                });
                self.record_event_with_duration(
                    slot_id,
                    record.from_shard,
                    record.to_shard,
                    MigrationEventType::ScanningCompleted {
                        keys_found: new_keys_found,
                    },
                    scan_duration,
                );
                self.record_event(
                    slot_id,
                    record.from_shard,
                    record.to_shard,
                    MigrationEventType::StreamingStarted {
                        keys_total: new_keys_found,
                    },
                );
                tracing::debug!(
                    slot_id,
                    keys_total = new_keys_found,
                    "Migration: Scanning → Streaming"
                );
            } else {
                // More data to scan (cursor points to resume position)
                tracing::trace!(slot_id, keys_found = new_keys_found, "Scanning continues");
                record.set_phase(MigrationPhase::Scanning {
                    cursor: next_cursor,
                    keys_found: new_keys_found,
                });
            }
        }

        Ok(())
    }

    /// Process the Streaming phase.
    pub(crate) async fn process_streaming<A: MigrationDataAccessor>(
        &self,
        slot_id: SlotId,
        keys_total: u64,
        keys_transferred: u64,
        last_key: Option<Vec<u8>>,
        accessor: &Arc<A>,
    ) -> Result<()> {
        let record = self
            .migrations
            .read()
            .get(&slot_id)
            .cloned()
            .ok_or(Error::MigrationNotFound(slot_id as u32))?;

        // Get a batch of keys after the last transferred key
        let (keys, _) = accessor
            .scan_slot_keys(
                record.from_shard,
                slot_id,
                last_key.as_deref(),
                self.config.stream_batch_size,
            )
            .await?;

        if keys.is_empty() {
            // All data transferred, get log index for catch-up
            let log_index = accessor.current_log_index(record.from_shard).await?;

            {
                let mut migrations = self.migrations.write();
                if let Some(record) = migrations.get_mut(&slot_id) {
                    // Snapshot keys_transferred before phase transition
                    record.keys_migrated = keys_transferred;
                    record.set_phase(MigrationPhase::CatchingUp {
                        from_log_index: log_index,
                    });
                    self.record_event(
                        slot_id,
                        record.from_shard,
                        record.to_shard,
                        MigrationEventType::CatchingUpStarted {
                            from_log_index: log_index,
                        },
                    );

                    tracing::debug!(slot_id, log_index, "Migration: Streaming → CatchingUp");
                }
            }

            return Ok(());
        }

        // Copy the entries to the target (idempotent)
        let transferred = accessor
            .migrate_keys(record.from_shard, record.to_shard, &keys)
            .await?;

        // Update state
        let new_transferred = keys_transferred + transferred;
        let new_last_key = keys.last().cloned();

        let mut migrations = self.migrations.write();
        if let Some(record) = migrations.get_mut(&slot_id) {
            record.set_phase(MigrationPhase::Streaming {
                keys_total,
                keys_transferred: new_transferred,
                last_key: new_last_key,
            });
            self.record_event(
                slot_id,
                record.from_shard,
                record.to_shard,
                MigrationEventType::StreamingProgress {
                    keys_transferred: new_transferred,
                    keys_total,
                },
            );
        }

        // Update stats
        self.stats.write().keys_migrated += transferred;

        // Update slot table progress
        self.slot_table
            .update_migration_progress(slot_id, keys_total.saturating_sub(new_transferred));

        Ok(())
    }

    /// Process the CatchingUp phase.
    pub(crate) async fn process_catching_up<A: MigrationDataAccessor>(
        &self,
        slot_id: SlotId,
        from_log_index: u64,
        accessor: &Arc<A>,
        _control_plane: &Option<Arc<SlotControlPlane>>,
    ) -> Result<()> {
        let record = self
            .migrations
            .read()
            .get(&slot_id)
            .cloned()
            .ok_or(Error::MigrationNotFound(slot_id as u32))?;

        // Get log entries since from_log_index
        let entries = accessor
            .get_slot_log_entries(record.from_shard, slot_id, from_log_index, 100)
            .await?;

        if entries.is_empty() {
            // Caught up! Transition to PREPARED (validate before completion)
            self.transition_to_prepared(slot_id, accessor).await?;
            return Ok(());
        }

        // Replay entries on target
        for entry in &entries {
            match &entry.operation {
                SlotLogOperation::Put => {
                    if let Some(value) = &entry.value {
                        accessor.put_key(record.to_shard, &entry.key, value).await?;
                    }
                }
                SlotLogOperation::Delete => {
                    // For deletes, we don't need to do anything special
                    // The key won't exist on target if it was never migrated
                }
            }
        }

        // Update log index and touch progress
        let new_from_index = entries
            .last()
            .map(|e| e.index + 1)
            .unwrap_or(from_log_index);

        let mut migrations = self.migrations.write();
        if let Some(record) = migrations.get_mut(&slot_id) {
            record.set_phase(MigrationPhase::CatchingUp {
                from_log_index: new_from_index,
            });
        }

        Ok(())
    }

    /// Transition from CatchingUp to PREPARED after validation.
    ///
    /// This validates the migration data and then proposes PREPARED through
    /// the target shard's Raft. The source data will NOT be deleted until
    /// PREPARED is Raft-committed.
    pub(crate) async fn transition_to_prepared<A: MigrationDataAccessor>(
        &self,
        slot_id: SlotId,
        accessor: &Arc<A>,
    ) -> Result<()> {
        let record = self
            .migrations
            .read()
            .get(&slot_id)
            .cloned()
            .ok_or(Error::MigrationNotFound(slot_id as u32))?;

        // Clients still delete keys from the source, and this node may only be a
        // follower in the target shard by now
        accessor.wait_for_source_sync(record.from_shard).await?;
        accessor.wait_for_source_sync(record.to_shard).await?;

        // Copy keys that did not reach the target
        let missing = self.find_missing_keys(&record, accessor).await?;
        if !missing.is_empty() {
            tracing::debug!(
                slot_id,
                missing = missing.len(),
                "Copying keys missing from migration target"
            );
            let copied = accessor
                .migrate_keys(record.from_shard, record.to_shard, &missing)
                .await?;
            self.stats.write().keys_migrated += copied;
            if let Some(record) = self.migrations.write().get_mut(&slot_id) {
                record.keys_migrated += copied;
                record.touch_progress();
            }
            // Clients may have deleted some of them meanwhile
            accessor.wait_for_source_sync(record.from_shard).await?;
            accessor.wait_for_source_sync(record.to_shard).await?;
        }

        if self.revoke_outdated_copies(&record, accessor).await? {
            if let Some(record) = self.migrations.write().get_mut(&slot_id) {
                record.touch_progress();
            }
            return Ok(());
        }

        // Validate migration before transitioning to PREPARED. If keys were copied just
        // now, every key of the source has been on the target. A full target evicts some
        // of them again, so waiting until it has all at once could take forever.
        let validation = if missing.is_empty() {
            self.validate_migration(&record, accessor).await?
        } else {
            self.validate_target(&record, accessor, true).await?
        };

        // Try to propose PREPARED through target shard's Raft
        let command = MigrationRaftCommand::Prepared {
            migration_id: record.id.clone(),
            target_commit_index: validation.raft_commit_index,
            validation_checksum: validation.checksum,
            proposed_at: now_ms(),
        };

        // Before the outcome is known: the command may still be committed after an error
        self.prepared_here.write().insert(slot_id);
        match self
            .propose_to_target_shard(command, record.to_shard, accessor)
            .await
        {
            Ok(_) => {
                // Apply to local state ONLY after successful Raft commit
                self.apply_prepared_to_local_state(slot_id, &validation);
                tracing::info!(
                    slot_id,
                    target_commit_index = validation.raft_commit_index,
                    key_count = validation.key_count,
                    checksum = validation.checksum,
                    target_shard = record.to_shard,
                    "Migration PREPARED proposed via Raft"
                );
                Ok(())
            }
            Err(e) => {
                // CRITICAL: Do NOT fall back to local state on Raft failure!
                // PREPARED is a consensus-critical state - if two nodes both think
                // a migration is PREPARED, source data deletion could cause data loss.
                tracing::warn!(
                    slot_id,
                    error = %e,
                    "Raft proposal failed for PREPARED - will retry"
                );
                Err(e)
            }
        }
    }

    /// Apply PREPARED state to local migration record.
    /// Only called after Raft has committed the PREPARED command.
    ///
    /// This method is pub(crate) to allow testing the local state synchronization
    /// that was the root cause of the "migrations stuck at active=N" bug.
    pub(crate) fn apply_prepared_to_local_state(
        &self,
        slot_id: SlotId,
        validation: &ValidationResult,
    ) {
        let now = now_ms();
        let mut migrations = self.migrations.write();
        if let Some(record) = migrations.get_mut(&slot_id) {
            self.prepared_here.write().insert(slot_id);
            record.set_phase(MigrationPhase::Prepared {
                prepared_at: now,
                target_commit_index: validation.raft_commit_index,
                validation_checksum: validation.checksum,
            });
            self.record_event(
                slot_id,
                record.from_shard,
                record.to_shard,
                MigrationEventType::Prepared {
                    checksum: validation.checksum,
                    source_count: validation.key_count,
                    target_count: validation.key_count,
                },
            );

            tracing::info!(
                slot_id,
                target_commit_index = validation.raft_commit_index,
                key_count = validation.key_count,
                checksum = validation.checksum,
                "Migration PREPARED applied to local state"
            );
        }
    }

    /// Find the keys of a slot that the source shard has and the target does not.
    async fn find_missing_keys<A: MigrationDataAccessor>(
        &self,
        record: &SlotMigrationRecord,
        accessor: &Arc<A>,
    ) -> Result<Vec<Vec<u8>>> {
        let mut missing = Vec::new();
        let mut cursor: Option<Vec<u8>> = None;
        loop {
            let (keys, next_cursor) = accessor
                .scan_slot_keys(
                    record.from_shard,
                    record.slot_id,
                    cursor.as_deref(),
                    self.config.scan_batch_size,
                )
                .await?;
            for key in keys {
                // Skip keys that were deleted or expired since the scan
                if !accessor.has_key(record.to_shard, &key).await?
                    && accessor.has_key(record.from_shard, &key).await?
                {
                    missing.push(key);
                }
            }
            match next_cursor {
                Some(next) => cursor = Some(next),
                None => return Ok(missing),
            }
        }
    }

    /// Take back copied entries that no longer match the source.
    ///
    /// A client deletes a key from the source first and then from the target. A copy
    /// that was on its way at that time arrives after both deletes.
    ///
    /// Returns whether there were any.
    async fn revoke_outdated_copies<A: MigrationDataAccessor>(
        &self,
        record: &SlotMigrationRecord,
        accessor: &Arc<A>,
    ) -> Result<bool> {
        let imported = accessor
            .imported_keys(record.to_shard, record.slot_id)
            .await?;

        let mut outdated = Vec::new();
        for keys in imported.chunks(self.config.scan_batch_size.max(1)) {
            let source = accessor.get_keys(record.from_shard, keys).await?;
            let target = accessor.get_keys(record.to_shard, keys).await?;
            for ((key, copied), (_, current)) in target.into_iter().zip(source) {
                if copied.is_some() && copied != current {
                    outdated.push(key);
                }
            }
        }
        if outdated.is_empty() {
            return Ok(false);
        }
        // Ask after reading the source, which the next driver may have deleted
        if !self.is_still_driver(record, accessor).await? {
            return Ok(true);
        }
        // Or a previous driver, which had compared the copies with it before
        let is_validated = accessor
            .get_shard_raft_node(record.to_shard)
            .and_then(|raft_node| {
                let state_machine = raft_node.migration_state_machine();
                state_machine.get_migration(record.slot_id)
            })
            .is_some_and(|current| current.is_validated);
        if is_validated {
            return Ok(false);
        }

        tracing::debug!(
            slot_id = record.slot_id,
            count = outdated.len(),
            "Removing copied entries that changed on the source"
        );
        accessor.revoke_imports(record.to_shard, outdated).await?;
        Ok(true)
    }

    /// Three-layer validation before PREPARED state.
    ///
    /// Fails if the target lacks a key that the source has.
    pub(crate) async fn validate_migration<A: MigrationDataAccessor>(
        &self,
        record: &SlotMigrationRecord,
        accessor: &Arc<A>,
    ) -> Result<ValidationResult> {
        self.validate_target(record, accessor, false).await
    }

    /// Same as `validate_migration`, but the target may have evicted keys if
    /// `may_have_evicted` is set.
    async fn validate_target<A: MigrationDataAccessor>(
        &self,
        record: &SlotMigrationRecord,
        accessor: &Arc<A>,
        may_have_evicted: bool,
    ) -> Result<ValidationResult> {
        let slot_id = record.slot_id;
        let from_shard = record.from_shard;
        let to_shard = record.to_shard;

        // Layer 1: Raft layer - verify commit index
        let target_commit_index = accessor.get_shard_commit_index(to_shard).await?;

        // Layer 2: Storage layer - count and checksum verification
        let source_count = accessor.count_keys_in_slot(from_shard, slot_id).await?;
        let target_count = accessor.count_keys_in_slot(to_shard, slot_id).await?;

        // Compute checksums for validation and return value
        let source_checksum = accessor.checksum_slot(from_shard, slot_id).await?;
        let target_checksum = accessor.checksum_slot(to_shard, slot_id).await?;

        // The two sides match exactly unless clients wrote to the slot during the
        // migration. Those writes go to the target only, so it may hold more keys
        // and newer values. Every key left on the source must be there, though.
        if !may_have_evicted && (source_count != target_count || source_checksum != target_checksum)
        {
            let missing = self.find_missing_keys(record, accessor).await?;
            if !missing.is_empty() {
                return Err(Error::MigrationValidationFailed(format!(
                    "Key count mismatch: source={}, target={}, missing={}",
                    source_count,
                    target_count,
                    missing.len()
                )));
            }
            tracing::debug!(
                slot_id,
                source_count,
                target_count,
                "Migration validation: target has all source keys and newer writes"
            );
        }

        // Layer 3: Availability layer - sample read from follower (optional)
        let follower_sample_ok = if self.config.require_follower_verification {
            accessor.verify_on_follower(to_shard, slot_id).await?
        } else {
            accessor
                .verify_on_follower(to_shard, slot_id)
                .await
                .unwrap_or(true)
        };

        let replica_count = accessor.get_replica_count(to_shard).await?;

        tracing::debug!(
            slot_id,
            source_count,
            target_count,
            source_checksum,
            target_checksum,
            target_commit_index,
            replica_count,
            follower_sample_ok,
            "Migration validation completed"
        );

        // Record ValidationCompleted event
        self.record_event(
            slot_id,
            from_shard,
            to_shard,
            MigrationEventType::ValidationCompleted {
                source_count,
                target_count,
                source_checksum,
                target_checksum,
                follower_ok: follower_sample_ok,
            },
        );

        Ok(ValidationResult {
            raft_commit_index: target_commit_index,
            key_count: target_count,
            checksum: target_checksum,
            replica_count,
            follower_sample_ok,
        })
    }

    /// Transition from PREPARED to COMPLETED.
    ///
    /// This deletes source data and verifies the deletion before proposing
    /// COMPLETED through the target shard's Raft.
    pub(crate) async fn transition_to_completed<A: MigrationDataAccessor>(
        &self,
        slot_id: SlotId,
        accessor: &Arc<A>,
        control_plane: &Option<Arc<SlotControlPlane>>,
    ) -> Result<()> {
        let record = self
            .migrations
            .read()
            .get(&slot_id)
            .cloned()
            .ok_or(Error::MigrationNotFound(slot_id as u32))?;

        if !self.is_still_driver(&record, accessor).await? {
            return Ok(()); // The next sync brings the news
        }

        // Delete source data (safe because PREPARED is committed)
        // The accessor forwards this if another node leads the source shard. If it
        // keeps failing, complete anyway and delete the data later: the slot table
        // already routes traffic to the target shard. An error from another node does
        // not tell whether it is a transient one.
        let can_retry = now_ms().saturating_sub(record.updated_at) < SOURCE_DELETE_PATIENCE_MS;
        let epoch = self.slot_table.epoch().value();
        let deleted = accessor
            .delete_slot_data(record.from_shard, slot_id, epoch)
            .await;
        let source_deleted = match deleted {
            Ok(()) => true,
            Err(e) if can_retry && !matches!(e, Error::ShardNotFound(_)) => {
                // Other transient error - skip for now, will retry later
                tracing::debug!(
                    slot_id,
                    from_shard = record.from_shard,
                    error = %e,
                    "Transient error deleting source data, will retry"
                );
                return Ok(()); // Skip this iteration, retry later
            }
            Err(e) => {
                tracing::warn!(
                    slot_id,
                    from_shard = record.from_shard,
                    error = %e,
                    "Failed to delete source data, proceeding with completion"
                );
                false
            }
        };

        // Record SourceDeleted event
        self.record_event(
            slot_id,
            record.from_shard,
            record.to_shard,
            MigrationEventType::SourceDeleted {
                success: source_deleted,
                keys_deleted: 0, // Exact count not tracked; success flag indicates outcome
            },
        );

        tracing::debug!(
            slot_id,
            source_deleted,
            from_shard = record.from_shard,
            to_shard = record.to_shard,
            "Source deletion status before proposing COMPLETED"
        );

        if let Err(e) = self.propose_completed(&record, accessor).await {
            // Stay in PREPARED and try again. The other nodes only learn about the
            // completion through Raft.
            tracing::debug!(
                slot_id,
                target_shard = record.to_shard,
                error = %e,
                "Raft proposal failed for COMPLETED - will retry"
            );
            return Ok(());
        }
        if !source_deleted {
            self.clean_up_source_later(&record, accessor);
        }
        self.complete_migration_local(slot_id, control_plane).await
    }

    /// Delete the data a completed migration leaves on the old shard in later
    /// iterations.
    ///
    /// If it stayed, keys that are deleted from the new shard would be back once the
    /// slot returns to the old one.
    fn clean_up_source_later<A: MigrationDataAccessor>(
        &self,
        record: &SlotMigrationRecord,
        accessor: &Arc<A>,
    ) {
        if !accessor.has_shard_raft() {
            return; // Nothing tells the old shard's log if the slot has come back
        }
        let now = now_ms();
        self.uncleaned_sources.write().insert(
            (record.slot_id, record.from_shard),
            UncleanedSource {
                epoch: self.slot_table.epoch().value(),
                next_attempt_at: now,
                give_up_at: now + SOURCE_CLEANUP_TIMEOUT_MS,
            },
        );
    }

    /// Delete source data that `clean_up_source_later` has noted.
    async fn clean_up_sources<A: MigrationDataAccessor>(&self, accessor: &Arc<A>) {
        let now = now_ms();
        let due: Vec<((SlotId, ShardId), UncleanedSource)> = self
            .uncleaned_sources
            .read()
            .iter()
            .filter(|(_, source)| source.next_attempt_at <= now)
            .map(|(key, source)| (*key, *source))
            .collect();

        let mut failed_shards = HashSet::new();
        for ((slot_id, shard_id), source) in due {
            // The other slots of a shard would fail as well
            if failed_shards.contains(&shard_id) {
                continue;
            }
            let deleted = accessor
                .delete_slot_data(shard_id, slot_id, source.epoch)
                .await;
            let mut uncleaned = self.uncleaned_sources.write();
            match deleted {
                Err(e) if !matches!(e, Error::ShardNotFound(_)) && now < source.give_up_at => {
                    tracing::debug!(slot_id, shard_id, error = %e, "Failed to clean up source data");
                    failed_shards.insert(shard_id);
                    for ((_, id), source) in uncleaned.iter_mut() {
                        if *id == shard_id {
                            source.next_attempt_at = now_ms() + SOURCE_CLEANUP_INTERVAL_MS;
                        }
                    }
                }
                deleted => {
                    if let Err(e) = deleted {
                        tracing::warn!(slot_id, shard_id, error = %e, "Giving up on source data");
                    }
                    uncleaned.remove(&(slot_id, shard_id));
                }
            }
        }
    }

    /// Propose COMPLETED through the target shard's Raft.
    ///
    /// Returns Ok if this node may complete the migration locally.
    async fn propose_completed<A: MigrationDataAccessor>(
        &self,
        record: &SlotMigrationRecord,
        accessor: &Arc<A>,
    ) -> Result<()> {
        let command = MigrationRaftCommand::Completed {
            migration_id: record.id.clone(),
            proposed_at: now_ms(),
        };
        match self
            .propose_to_target_shard(command, record.to_shard, accessor)
            .await
        {
            Ok(()) => {
                tracing::info!(
                    slot_id = record.slot_id,
                    target_shard = record.to_shard,
                    "Migration COMPLETED proposed via Raft"
                );
                Ok(())
            }
            // The data is safely replicated. A node that has the shard takes the
            // migration over once it is stale, finds nothing left to copy and tells the
            // others.
            Err(Error::ShardNotFound(_)) => {
                tracing::debug!(
                    slot_id = record.slot_id,
                    target_shard = record.to_shard,
                    "Cannot propose COMPLETED: no target shard here, completing locally"
                );
                Ok(())
            }
            Err(e) => Err(e),
        }
    }

    /// Complete a migration locally (for local state tracking and slot table update).
    async fn complete_migration_local(
        &self,
        slot_id: SlotId,
        control_plane: &Option<Arc<SlotControlPlane>>,
    ) -> Result<()> {
        let now = now_ms();

        // Update migration record
        {
            let mut migrations = self.migrations.write();
            if let Some(record) = migrations.get_mut(&slot_id) {
                self.prepared_here.write().remove(&slot_id);
                self.note_completion(slot_id, record.to_shard, now);
                // Capture keys_transferred from Streaming phase before overwriting
                let keys_transferred = match &record.phase {
                    MigrationPhase::Streaming {
                        keys_transferred, ..
                    } => *keys_transferred,
                    _ => record.keys_migrated, // preserve if already set
                };
                record.keys_migrated = keys_transferred;
                record.completed_by_node = Some(self.node_id);
                record.set_phase(MigrationPhase::Completed { completed_at: now });
                let total_duration = self
                    .phase_duration_since(slot_id, |t| matches!(t, MigrationEventType::Registered));
                self.record_event_with_duration(
                    slot_id,
                    record.from_shard,
                    record.to_shard,
                    MigrationEventType::Completed,
                    total_duration,
                );
            }
        }

        // Update slot table
        self.slot_table.mark_imported(slot_id);

        // Update control plane if present
        if let Some(cp) = control_plane {
            cp.update_drain_progress(
                self.migrations
                    .read()
                    .get(&slot_id)
                    .map(|r| r.from_shard)
                    .unwrap_or(0),
                1,
            );
        }

        // Update stats
        self.stats.write().completed += 1;

        tracing::info!(slot_id, "Migration completed");

        Ok(())
    }

    /// Process retries for failed migrations.
    pub(crate) async fn process_retries(&self) {
        let retryable: Vec<SlotId> = self
            .migrations
            .read()
            .iter()
            .filter_map(|(&slot_id, record)| {
                if record.can_retry(self.config.max_retries) {
                    Some(slot_id)
                } else {
                    None
                }
            })
            .collect();

        for slot_id in retryable {
            let mut migrations = self.migrations.write();
            if let Some(record) = migrations.get_mut(&slot_id) {
                let attempt = match &record.phase {
                    MigrationPhase::Failed { retry_count, .. } => *retry_count,
                    _ => 0,
                };
                tracing::info!(slot_id, retry_count = attempt, "Retrying failed migration");
                self.record_event(
                    slot_id,
                    record.from_shard,
                    record.to_shard,
                    MigrationEventType::Retried { attempt },
                );
                record.set_phase(MigrationPhase::Pending);
            }
        }
    }

    /// Check for stale migrations and return their slot IDs.
    ///
    /// A migration is stale if it's in progress but hasn't made progress
    /// within the configured timeout duration.
    pub fn check_for_stale_migrations(&self) -> Vec<SlotId> {
        let timeout_ms = self.config.migration_timeout_ms;
        let now = now_ms();

        self.migrations
            .read()
            .iter()
            .filter_map(|(&slot_id, record)| {
                // Only check migrations that have been CLAIMED and started but stopped progressing.
                // Pending migrations are just waiting in the queue - not stuck.
                // With 200+ migrations and only 10 processed per iteration, many will
                // naturally wait in Pending state without being "stuck".
                let is_started = !matches!(record.phase, MigrationPhase::Pending);
                let is_in_progress = record.phase.is_in_progress();
                let is_timed_out = now.saturating_sub(record.last_progress_at) > timeout_ms;

                if is_started && is_in_progress && is_timed_out {
                    Some(slot_id)
                } else {
                    None
                }
            })
            .collect()
    }

    /// Takeover a stale migration with a new epoch.
    ///
    /// This allows the current leader to take over a migration that
    /// appears to be stuck (e.g., previous owner crashed).
    pub fn takeover_stale_migration(&self, slot_id: SlotId) -> Result<()> {
        let mut migrations = self.migrations.write();
        if let Some(record) = migrations.get_mut(&slot_id) {
            let old_epoch = record.id.epoch;
            let old_phase = record.phase.name();

            // Increment epoch for takeover
            record.increment_epoch();
            self.prepared_here.write().remove(&slot_id);

            let new_epoch = record.id.epoch;
            let from_shard = record.from_shard;
            let to_shard = record.to_shard;

            tracing::warn!(
                slot_id,
                old_epoch,
                new_epoch,
                old_phase,
                node_id = self.node_id,
                "Taking over stale migration with new epoch"
            );

            drop(migrations);

            // Record StaleTakeover event after lock is dropped
            self.record_event(
                slot_id,
                from_shard,
                to_shard,
                MigrationEventType::StaleTakeover {
                    old_epoch,
                    new_epoch,
                },
            );

            Ok(())
        } else {
            Err(Error::MigrationNotFound(slot_id as u32))
        }
    }

    /// Check if this node leads the shard that a slot moves to.
    fn leads_target<A: MigrationDataAccessor>(
        record: &SlotMigrationRecord,
        accessor: &Arc<A>,
    ) -> bool {
        // Ask Raft itself: `is_target_shard_leader` is true on every node that may try
        // to claim
        match accessor.get_shard_raft_node(record.to_shard) {
            Some(raft_node) => raft_node.is_leader(),
            None => accessor.is_target_shard_leader(record.to_shard),
        }
    }

    /// Process stale migration takeovers.
    ///
    /// Called periodically to check for and take over stuck migrations.
    /// Only the TARGET shard leader should take over stale migrations since
    /// it's the one driving migrations (pull model).
    pub async fn process_stale_migrations<A: MigrationDataAccessor>(&self, accessor: &Arc<A>) {
        let stale_slots = self.check_for_stale_migrations();

        for slot_id in stale_slots {
            // Only take over if we're the TARGET shard leader
            // (since target shard leader drives migrations in our pull model).
            if let Some(record) = self.get_migration(slot_id) {
                if Self::leads_target(&record, accessor) {
                    if let Err(e) = self.takeover_stale_migration(slot_id) {
                        tracing::warn!(
                            slot_id,
                            error = %e,
                            "Failed to takeover stale migration"
                        );
                    }
                }
            }
        }
    }

    /// Migrate a single key on demand (for ASK redirects).
    ///
    /// This is used when a read/write hits the new owner but the key
    /// hasn't been migrated yet.
    pub async fn migrate_key_on_demand<A: MigrationDataAccessor>(
        &self,
        key: &[u8],
        from_shard: ShardId,
        to_shard: ShardId,
        accessor: &A,
    ) -> Result<()> {
        // Read from source
        let value = accessor.get_key(from_shard, key).await?;

        // Write to target (idempotent)
        if let Some(v) = value {
            accessor.put_key(to_shard, key, &v).await?;
        }

        Ok(())
    }

    /// Clean up completed migrations (remove from tracking).
    pub fn cleanup_completed(&self, older_than: Duration) {
        let now = now_ms();
        let threshold = now.saturating_sub(older_than.as_millis() as u64);

        let mut migrations = self.migrations.write();
        let to_remove: Vec<SlotId> = migrations
            .iter()
            .filter_map(|(&slot_id, record)| {
                if let MigrationPhase::Completed { completed_at } = &record.phase {
                    if *completed_at < threshold {
                        return Some(slot_id);
                    }
                }
                None
            })
            .collect();

        for slot_id in to_remove {
            migrations.remove(&slot_id);
        }
    }

    /// Get migrations for persistence (for crash recovery).
    pub fn get_all_migrations(&self) -> Vec<SlotMigrationRecord> {
        self.migrations.read().values().cloned().collect()
    }

    /// Restore migrations from persistence.
    pub fn restore_migrations(&self, records: Vec<SlotMigrationRecord>) {
        let mut migrations = self.migrations.write();
        for record in records {
            migrations.insert(record.slot_id, record);
        }
    }
}

// ==================== Migration Event Log ====================

/// A single migration event recording a phase transition or notable occurrence.
#[derive(Debug, Clone)]
pub struct MigrationEvent {
    /// The slot being migrated.
    pub slot_id: SlotId,
    /// Source shard.
    pub from_shard: ShardId,
    /// Target shard.
    pub to_shard: ShardId,
    /// Type of event.
    pub event_type: MigrationEventType,
    /// Timestamp in milliseconds since Unix epoch.
    pub timestamp_ms: u64,
    /// Node that recorded this event.
    pub node_id: NodeId,
    /// Optional duration of the phase that just completed (ms).
    pub phase_duration_ms: Option<u64>,
}

/// Types of migration events.
#[derive(Debug, Clone, PartialEq)]
pub enum MigrationEventType {
    /// Migration registered (Pending).
    Registered,
    /// Ownership claimed via Raft.
    Claimed { claim_epoch: u64 },
    /// Transitioned to scanning source keys.
    ScanningStarted,
    /// Scanning completed, found N keys.
    ScanningCompleted { keys_found: u64 },
    /// Streaming data to target.
    StreamingStarted { keys_total: u64 },
    /// Streaming batch transferred.
    StreamingProgress {
        keys_transferred: u64,
        keys_total: u64,
    },
    /// Catching up with new writes.
    CatchingUpStarted { from_log_index: u64 },
    /// Migration prepared and validated.
    Prepared {
        checksum: u64,
        source_count: u64,
        target_count: u64,
    },
    /// Migration completed (target authoritative).
    Completed,
    /// Source data cleaned.
    Cleaned,
    /// Migration failed.
    Failed { error: String, retry_count: u32 },
    /// Retry attempt after failure.
    Retried { attempt: u32 },
    /// Slot table sync detected completed migration (follower discovery).
    SyncCompleted,
    /// Peer migration synced (new or updated).
    PeerSynced { is_new: bool },
    /// Source data deletion result after migration.
    SourceDeleted { success: bool, keys_deleted: u64 },
    /// Multi-layer validation completed (before PREPARED).
    ValidationCompleted {
        source_count: u64,
        target_count: u64,
        source_checksum: u64,
        target_checksum: u64,
        follower_ok: bool,
    },
    /// Migration skipped because source had no data (reversed migration).
    SkippedReversed,
    /// Stale migration detected and taken over.
    StaleTakeover { old_epoch: u64, new_epoch: u64 },
}

/// Get current time in milliseconds since Unix epoch.
fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// No-op data accessor for testing.
#[derive(Debug, Default)]
pub struct NoOpDataAccessor;

#[async_trait::async_trait]
impl MigrationDataAccessor for NoOpDataAccessor {
    async fn scan_slot_keys(
        &self,
        _shard_id: ShardId,
        _slot_id: SlotId,
        _cursor: Option<&[u8]>,
        _limit: usize,
    ) -> Result<(Vec<Vec<u8>>, Option<Vec<u8>>)> {
        Ok((Vec::new(), None))
    }

    async fn get_keys(
        &self,
        _shard_id: ShardId,
        _keys: &[Vec<u8>],
    ) -> Result<Vec<(Vec<u8>, Option<Bytes>)>> {
        Ok(Vec::new())
    }

    async fn import_keys(&self, _shard_id: ShardId, _data: &[(Vec<u8>, Bytes)]) -> Result<()> {
        Ok(())
    }

    async fn current_log_index(&self, _shard_id: ShardId) -> Result<u64> {
        Ok(0)
    }

    async fn get_slot_log_entries(
        &self,
        _shard_id: ShardId,
        _slot_id: SlotId,
        _from_index: u64,
        _limit: usize,
    ) -> Result<Vec<SlotLogEntry>> {
        Ok(Vec::new())
    }

    async fn has_key(&self, _shard_id: ShardId, _key: &[u8]) -> Result<bool> {
        Ok(false)
    }

    async fn get_key(&self, _shard_id: ShardId, _key: &[u8]) -> Result<Option<Bytes>> {
        Ok(None)
    }

    async fn put_key(&self, _shard_id: ShardId, _key: &[u8], _value: &[u8]) -> Result<()> {
        Ok(())
    }

    async fn delete_slot_data(
        &self,
        _shard_id: ShardId,
        _slot_id: SlotId,
        _epoch: u64,
    ) -> Result<()> {
        Ok(())
    }

    fn is_source_shard_leader(&self, _from_shard: ShardId) -> bool {
        true // In test, assume we're always the leader
    }

    fn is_target_shard_leader(&self, _to_shard: ShardId) -> bool {
        true // In test, assume we're always the leader
    }
}

// ==================== Real Shard Migration Data Accessor ====================

/// Real data accessor for shard migration that interacts with actual shard storage.
///
/// This accessor implements the `MigrationDataAccessor` trait to enable actual
/// data transfer between shards during slot migrations.
///
/// When per-shard Raft is enabled, this accessor supports automatic leader forwarding
/// for write operations. If a put fails with `NotLeader`, the request is forwarded
/// to the actual shard leader.
///
/// For remote shards (e.g., during shard removal), this accessor can forward scan
/// requests to the node that owns the shard.
pub struct ShardMigrationDataAccessor {
    /// Router to access shards by ID.
    router: Arc<ShardRouter>,
    /// This node's ID.
    node_id: NodeId,
    /// Shard forwarder for cross-node request forwarding.
    shard_forwarder: Arc<ShardForwarder>,
    /// Shard leader tracker for determining leaders.
    leader_tracker: Arc<ShardLeaderTracker>,
    /// Per-shard Raft manager (optional).
    shard_raft_manager: Arc<RwLock<Option<Arc<ShardRaftManager>>>>,
    /// Remote slot scan callback for cross-node slot scanning.
    /// This is called when the source shard is on a remote node.
    remote_scan_callback: Option<RemoteScanCallback>,
    /// Configurable total number of slots.
    total_slots: usize,
}

/// Callback type for remote slot scanning.
/// Parameters: target_node, shard_id, slot_id, cursor, limit
/// Returns: (keys, next_cursor)
pub type RemoteScanCallback = Arc<
    dyn Fn(
            NodeId,
            ShardId,
            SlotId,
            Option<Vec<u8>>,
            usize,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<(Vec<Vec<u8>>, Option<Vec<u8>>)>> + Send>,
        > + Send
        + Sync,
>;

impl std::fmt::Debug for ShardMigrationDataAccessor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ShardMigrationDataAccessor")
            .field("node_id", &self.node_id)
            .field(
                "has_remote_scan_callback",
                &self.remote_scan_callback.is_some(),
            )
            .finish()
    }
}

impl ShardMigrationDataAccessor {
    /// Create a new shard migration data accessor with forwarding support.
    pub fn new(
        router: Arc<ShardRouter>,
        node_id: NodeId,
        shard_forwarder: Arc<ShardForwarder>,
        leader_tracker: Arc<ShardLeaderTracker>,
        shard_raft_manager: Arc<RwLock<Option<Arc<ShardRaftManager>>>>,
    ) -> Self {
        Self {
            router,
            node_id,
            shard_forwarder,
            leader_tracker,
            shard_raft_manager,
            remote_scan_callback: None,
            total_slots: TOTAL_SLOTS,
        }
    }

    /// Set the total number of slots.
    pub fn with_total_slots(mut self, total_slots: usize) -> Self {
        self.total_slots = total_slots;
        self
    }

    /// Set the remote scan callback for cross-node slot scanning.
    pub fn with_remote_scan_callback(mut self, callback: RemoteScanCallback) -> Self {
        self.remote_scan_callback = Some(callback);
        self
    }

    /// Get the node ID that owns a shard.
    /// Shard IDs are encoded as (node_id << 24) | local_seq.
    fn get_shard_owner_node(&self, shard_id: ShardId) -> NodeId {
        (shard_id >> 24) as NodeId
    }

    /// Calculate which slot a key belongs to.
    fn key_to_slot(&self, key: &[u8]) -> SlotId {
        crc16(key) % self.total_slots as u16
    }

    /// Find the node that leads a shard, if it is known.
    fn known_leader(&self, shard_id: ShardId) -> Option<NodeId> {
        self.leader_tracker.get_leader(shard_id).or_else(|| {
            self.shard_raft_manager
                .read()
                .as_ref()
                .and_then(|m| m.get_shard(shard_id))
                .and_then(|n| n.leader_id())
        })
    }

    /// Find another node that holds a shard this node does not have.
    fn remote_shard_node(&self, shard_id: ShardId) -> Result<NodeId> {
        self.known_leader(shard_id)
            .or_else(|| Some(self.get_shard_owner_node(shard_id)))
            .filter(|node| *node != self.node_id && *node != 0)
            .ok_or(Error::ShardNotFound(shard_id))
    }

    /// Run a write command with automatic leader forwarding.
    ///
    /// If this node is the shard leader, writes directly via Raft.
    /// If not leader, forwards to the actual leader (single hop, no recursion).
    ///
    /// # Loop Prevention
    ///
    /// Migration only initiates forwards (never receives them). The receiving
    /// leader executes the command directly via Raft. If the leader also fails
    /// (rare race), the existing TTL mechanism prevents loops.
    async fn write_with_forwarding(&self, shard_id: ShardId, command: CacheCommand) -> Result<()> {
        let shard = self
            .router
            .get_shard(shard_id)
            .ok_or(Error::ShardNotFound(shard_id))?;

        // Try local write first
        let leader = match shard.execute_write(command.clone()).await {
            Err(Error::Raft(RaftError::NotLeader { leader })) => leader,
            result => return result,
        };

        let leader_node = leader
            .or_else(|| self.known_leader(shard_id))
            .ok_or(Error::ShardLeaderUnknown(shard_id))?;
        if leader_node == self.node_id {
            // Leader is this node but we got NotLeader - race condition, return error
            return Err(Error::Raft(RaftError::NotLeader { leader }));
        }

        // Forward to leader - single hop only (receiving node executes directly)
        tracing::debug!(
            node_id = self.node_id,
            shard_id,
            leader_node,
            "Migration: forwarding write to shard leader"
        );
        self.forward_write(leader_node, shard_id, command).await
    }

    /// Run a write command on the shard a slot moves away from, which this node may not
    /// have.
    async fn write_to_source(&self, shard_id: ShardId, command: CacheCommand) -> Result<()> {
        if self.router.get_shard(shard_id).is_some() {
            return self.write_with_forwarding(shard_id, command).await;
        }
        let node = self.remote_shard_node(shard_id)?;
        self.forward_write(node, shard_id, command).await
    }

    /// Run a write command on another node.
    async fn forward_write(
        &self,
        node_id: NodeId,
        shard_id: ShardId,
        command: CacheCommand,
    ) -> Result<()> {
        let result = self
            .shard_forwarder
            .forward_to_node(node_id, shard_id, command)
            .await?;

        match result.slot_moved {
            _ if result.success => Ok(()),
            Some(epoch) => Err(Error::SlotMoved { epoch }),
            None => Err(Error::RemoteError(
                result.error.unwrap_or_else(|| "forward failed".into()),
            )),
        }
    }

    /// Run a batch of write commands on a shard.
    async fn write_all(&self, shard_id: ShardId, commands: Vec<CacheCommand>) -> Result<()> {
        stream::iter(commands)
            .map(Ok)
            .try_for_each_concurrent(CONCURRENT_KEY_WRITES, |command| {
                self.write_with_forwarding(shard_id, command)
            })
            .await
    }

    /// Read an entry with its expiration time from a shard.
    ///
    /// Reads directly from storage, bypassing the active check. This is
    /// necessary for migration from removing/draining shards.
    async fn read_entry(
        &self,
        shard_id: ShardId,
        key: &[u8],
    ) -> Result<Option<(Bytes, Option<u64>)>> {
        if let Some(shard) = self.router.get_shard(shard_id) {
            return Ok(shard.storage().get_with_expiration(key).await);
        }

        // The response of a forwarded GET does not include the expiration time
        let node = self.remote_shard_node(shard_id)?;
        let result = self
            .shard_forwarder
            .forward_to_node(node, shard_id, CacheCommand::get(key.to_vec()))
            .await?;
        if result.success {
            Ok(result.value.map(|value| (value, None)))
        } else {
            Err(Error::RemoteError(
                result.error.unwrap_or_else(|| "forward failed".into()),
            ))
        }
    }
}

#[async_trait::async_trait]
impl MigrationDataAccessor for ShardMigrationDataAccessor {
    async fn scan_slot_keys(
        &self,
        shard_id: ShardId,
        slot_id: SlotId,
        cursor: Option<&[u8]>,
        limit: usize,
    ) -> Result<(Vec<Vec<u8>>, Option<Vec<u8>>)> {
        // Check if shard exists locally
        if let Some(shard) = self.router.get_shard(shard_id) {
            // Shard exists locally - scan from local storage
            let storage = shard.storage();

            // Enable slot indexing if not already enabled (lazy initialization)
            if !storage.has_slot_indexing() {
                storage.set_total_slots(self.total_slots as u16);
                storage.enable_slot_indexing();
            }

            let (keys, next_cursor) = storage.scan_slot_keys(slot_id, cursor, limit);

            return Ok((
                keys.into_iter().map(|k| k.to_vec()).collect(),
                next_cursor.map(|k| k.to_vec()),
            ));
        }

        // Shard not local - determine which node has it and forward the scan
        let owner_node = self.remote_shard_node(shard_id)?;

        // Forward slot scan to the owner node via callback
        tracing::debug!(
            slot_id,
            shard_id,
            owner_node,
            "Forwarding slot scan to remote owner"
        );

        let callback = self
            .remote_scan_callback
            .as_ref()
            .ok_or_else(|| Error::Config("Remote scan callback not configured".into()))?;

        callback(
            owner_node,
            shard_id,
            slot_id,
            cursor.map(|c| c.to_vec()),
            limit,
        )
        .await
    }

    async fn get_keys(
        &self,
        shard_id: ShardId,
        keys: &[Vec<u8>],
    ) -> Result<Vec<(Vec<u8>, Option<Bytes>)>> {
        let mut results = Vec::with_capacity(keys.len());
        for key in keys {
            let entry = self.read_entry(shard_id, key).await?;
            results.push((key.clone(), entry.map(|(value, _)| value)));
        }

        Ok(results)
    }

    async fn import_keys(&self, shard_id: ShardId, data: &[(Vec<u8>, Bytes)]) -> Result<()> {
        let commands = data
            .iter()
            .map(|(key, value)| CacheCommand::Import {
                key: key.clone(),
                value: value.to_vec(),
                expires_at_ms: None,
            })
            .collect();
        self.write_all(shard_id, commands).await
    }

    async fn migrate_keys(
        &self,
        from_shard: ShardId,
        to_shard: ShardId,
        keys: &[Vec<u8>],
    ) -> Result<u64> {
        let mut commands = Vec::with_capacity(keys.len());
        for key in keys {
            if let Some((value, expires_at_ms)) = self.read_entry(from_shard, key).await? {
                commands.push(CacheCommand::Import {
                    key: key.clone(),
                    value: value.to_vec(),
                    expires_at_ms,
                });
            }
        }

        let copied = commands.len() as u64;
        self.write_all(to_shard, commands).await?;
        Ok(copied)
    }

    async fn wait_for_source_sync(&self, shard_id: ShardId) -> Result<()> {
        let raft_node = self.get_shard_raft_node(shard_id);
        let Some(raft_node) = raft_node else {
            return Ok(());
        };

        match raft_node.raft_node().catch_up_with_leader().await {
            Ok(_) => Ok(()),
            Err(e) => {
                tracing::debug!(shard_id, error = %e, "Source shard is not in sync with its leader");
                Err(Error::Timeout)
            }
        }
    }

    async fn hand_over_slot(
        &self,
        from_shard: ShardId,
        to_shard: ShardId,
        slot_id: SlotId,
        epoch: u64,
    ) -> Result<()> {
        if !self.has_shard_raft() {
            return Ok(());
        }
        let handover = SlotHandover {
            slot_id,
            total_slots: self.total_slots as u16,
            epoch,
        };
        self.write_with_forwarding(to_shard, CacheCommand::AcquireSlot(handover))
            .await?;
        self.write_to_source(from_shard, CacheCommand::ReleaseSlot(handover))
            .await
    }

    async fn imported_keys(&self, shard_id: ShardId, slot_id: SlotId) -> Result<Vec<Vec<u8>>> {
        let shard = self
            .router
            .get_shard(shard_id)
            .ok_or(Error::ShardNotFound(shard_id))?;
        Ok(shard
            .storage()
            .imported_keys()
            .iter()
            .filter(|key| self.key_to_slot(key) == slot_id)
            .map(|key| key.to_vec())
            .collect())
    }

    async fn revoke_imports(&self, shard_id: ShardId, keys: Vec<Vec<u8>>) -> Result<()> {
        let commands = keys
            .into_iter()
            .map(|key| CacheCommand::RevokeImport { key })
            .collect();
        self.write_all(shard_id, commands).await
    }

    async fn current_log_index(&self, shard_id: ShardId) -> Result<u64> {
        let shard = self
            .router
            .get_shard(shard_id)
            .ok_or(Error::ShardNotFound(shard_id))?;

        Ok(shard.applied_index())
    }

    async fn get_slot_log_entries(
        &self,
        _shard_id: ShardId,
        _slot_id: SlotId,
        _from_index: u64,
        _limit: usize,
    ) -> Result<Vec<SlotLogEntry>> {
        // In the current implementation, we don't have a write-ahead log that
        // tracks slot-level operations. For now, return empty to skip catch-up.
        //
        // In a more sophisticated implementation, you would:
        // 1. Access the Raft log for the shard
        // 2. Filter entries by slot_id (if entries include slot info)
        // 3. Return entries since from_index
        //
        // For now, the streaming phase should transfer all keys, making catch-up
        // less critical.
        Ok(Vec::new())
    }

    async fn has_key(&self, shard_id: ShardId, key: &[u8]) -> Result<bool> {
        let shard = self
            .router
            .get_shard(shard_id)
            .ok_or(Error::ShardNotFound(shard_id))?;

        // Look at storage directly: a shard that is being removed is not active
        Ok(shard.storage().contains(key))
    }

    async fn get_key(&self, shard_id: ShardId, key: &[u8]) -> Result<Option<Bytes>> {
        let shard = self
            .router
            .get_shard(shard_id)
            .ok_or(Error::ShardNotFound(shard_id))?;

        Ok(shard.get(key).await)
    }

    async fn put_key(&self, shard_id: ShardId, key: &[u8], value: &[u8]) -> Result<()> {
        self.write_with_forwarding(shard_id, CacheCommand::put(key.to_vec(), value.to_vec()))
            .await
    }

    async fn get_shard_commit_index(&self, shard_id: ShardId) -> Result<u64> {
        let shard = self
            .router
            .get_shard(shard_id)
            .ok_or(Error::ShardNotFound(shard_id))?;

        Ok(shard.applied_index())
    }

    async fn count_keys_in_slot(&self, shard_id: ShardId, slot_id: SlotId) -> Result<u64> {
        let shard = self
            .router
            .get_shard(shard_id)
            .ok_or(Error::ShardNotFound(shard_id))?;

        let storage = shard.storage();
        let mut count = 0u64;

        for (key_arc, _value) in storage.iter() {
            if self.key_to_slot(&key_arc) == slot_id {
                count += 1;
            }
        }

        Ok(count)
    }

    async fn checksum_slot(&self, shard_id: ShardId, slot_id: SlotId) -> Result<u64> {
        let shard = self
            .router
            .get_shard(shard_id)
            .ok_or(Error::ShardNotFound(shard_id))?;

        let storage = shard.storage();
        let mut checksum: u64 = 0;

        for (key_arc, value) in storage.iter() {
            if self.key_to_slot(&key_arc) == slot_id {
                // Simple checksum: XOR of key hash and value hash
                let key_hash = crc16(&key_arc) as u64;
                let value_hash = crc16(&value) as u64;
                checksum ^= key_hash.wrapping_mul(31).wrapping_add(value_hash);
            }
        }

        Ok(checksum)
    }

    async fn verify_on_follower(&self, shard_id: ShardId, _slot_id: SlotId) -> Result<bool> {
        // Check if we have replicas and the shard Raft is healthy
        if let Some(manager) = self.shard_raft_manager.read().as_ref() {
            if let Some(shard_raft) = manager.get_shard(shard_id) {
                // Check if there's at least one follower (peers include self)
                let peers = shard_raft.peers();
                return Ok(peers.len() > 1); // More than just self
            }
        }
        Ok(true) // Default: assume OK
    }

    async fn get_replica_count(&self, shard_id: ShardId) -> Result<u32> {
        if let Some(manager) = self.shard_raft_manager.read().as_ref() {
            if let Some(shard_raft) = manager.get_shard(shard_id) {
                return Ok(shard_raft.peers().len() as u32);
            }
        }
        Ok(1) // Default: single node
    }

    async fn delete_slot_data(&self, shard_id: ShardId, slot_id: SlotId, epoch: u64) -> Result<()> {
        let slot = SlotHandover {
            slot_id,
            total_slots: self.total_slots as u16,
            epoch,
        };
        self.write_to_source(shard_id, CacheCommand::ClearReleasedSlot(slot))
            .await
    }

    fn is_source_shard_leader(&self, from_shard: ShardId) -> bool {
        // Primary: Check shard Raft manager directly (authoritative source of truth)
        // The shard Raft node knows if it's the leader via Raft consensus
        if let Some(manager) = self.shard_raft_manager.read().as_ref() {
            if let Some(shard_raft) = manager.get_shard(from_shard) {
                let is_leader = shard_raft.is_leader();
                tracing::trace!(
                    from_shard,
                    node_id = self.node_id,
                    is_leader,
                    "Source shard leader check via shard_raft_manager"
                );
                return is_leader;
            }
            // Shard doesn't exist in manager - it was removed/draining
            // Return false so target shard leader can drive the migration (pull model)
            tracing::trace!(
                from_shard,
                node_id = self.node_id,
                "Source shard not in shard_raft_manager (removed/draining), returning false"
            );
            return false;
        }

        // Fallback: check leader_tracker (may be stale but useful for single-node mode)
        if let Some(leader) = self.leader_tracker.get_leader(from_shard) {
            let is_leader = leader == self.node_id;
            tracing::trace!(
                from_shard,
                leader,
                node_id = self.node_id,
                is_leader,
                "Source shard leader check via leader_tracker"
            );
            return is_leader;
        }

        // No manager at all - single-node test mode
        tracing::trace!(
            from_shard,
            node_id = self.node_id,
            "No shard_raft_manager, returning true (single-node mode)"
        );
        true
    }

    fn is_target_shard_leader(&self, to_shard: ShardId) -> bool {
        // Primary: Check shard Raft manager directly
        if let Some(manager) = self.shard_raft_manager.read().as_ref() {
            if let Some(shard_raft) = manager.get_shard(to_shard) {
                let is_leader = shard_raft.is_leader();
                let leader_id = shard_raft.leader_id();

                // If Raft says we're the leader, trust it
                if is_leader {
                    return true;
                }

                // If Raft knows who the leader is (and it's not us), don't immediately reject.
                // In distributed systems, Raft state can be temporarily inconsistent during
                // leadership transitions, causing split-brain where each node thinks the other
                // is the leader. Instead of blocking, we fall through to let the Raft proposal
                // attempt happen - if we're truly not the leader, Raft will reject with NotLeader.
                //
                // Note: We DON'T return false here anymore to handle split-brain scenarios.
                // The actual leadership is determined by the Raft protocol during proposal.
                if let Some(known_leader) = leader_id {
                    if known_leader != 0 && known_leader != self.node_id {
                        // Allow attempt - Raft will be the ultimate arbiter
                        // This handles split-brain where leadership is inconsistent
                        return true;
                    }
                }

                // Raft says we're not the leader, but leader_id is None or 0
                // This happens during leader election after shard creation.
                // Fall through to leader_tracker which may have fresher gossip info.
            } else {
                // Shard doesn't exist in manager - fall through to leader_tracker fallback
                tracing::debug!(
                    to_shard,
                    node_id = self.node_id,
                    manager_shard_count = manager.shard_count(),
                    "Target shard not found in ShardRaftManager, checking leader_tracker"
                );
            }
        }

        // Fallback: check leader_tracker
        // This is useful when:
        // 1. Shard doesn't exist in local manager but leader_tracker has info from other nodes
        // 2. Manager doesn't exist (single-node test mode without per-shard Raft)
        if let Some(leader) = self.leader_tracker.get_leader(to_shard) {
            let is_leader = leader == self.node_id;
            tracing::debug!(
                to_shard,
                leader,
                node_id = self.node_id,
                is_leader,
                "Target shard leader check via leader_tracker"
            );
            return is_leader;
        }

        // No manager at all and no leader_tracker info - single-node test mode
        // Only return true if we have no shard_raft_manager at all
        if self.shard_raft_manager.read().is_none() {
            tracing::debug!(
                to_shard,
                node_id = self.node_id,
                "No shard_raft_manager, returning true (single-node mode)"
            );
            return true;
        }

        // Manager exists but shard not found and no leader_tracker info
        // This typically happens when:
        // 1. The shard is newly created and leader election is in progress
        // 2. Leader info hasn't been synced via gossip yet
        //
        // CRITICAL FIX: Instead of returning false (which blocks all migrations),
        // return true to allow this node to attempt migration.
        // Only ONE node will succeed in the Raft proposal anyway (leader check
        // happens during Raft commit), so allowing attempts is safe.
        // This prevents deadlock where no node thinks it's the leader yet.
        tracing::debug!(
            to_shard,
            node_id = self.node_id,
            "Shard not in manager and not in leader_tracker, allowing migration attempt"
        );
        true
    }

    fn has_shard_raft(&self) -> bool {
        self.shard_raft_manager.read().is_some()
    }

    fn get_shard_raft_node(&self, shard_id: ShardId) -> Option<Arc<ShardRaftNode>> {
        // Get ShardRaftNode from the shard Raft manager
        self.shard_raft_manager
            .read()
            .as_ref()
            .and_then(|m| m.get_shard(shard_id))
    }

    fn gc_tombstoned_shard(&self, shard_id: ShardId) -> Result<()> {
        // All slots were migrated away, so the shard should be empty. If it is not,
        // this may be the only copy of the data, and reads still fall back to it.
        if let Some(shard) = self.router.get_shard(shard_id) {
            if shard.storage().iter().next().is_some() {
                return Err(Error::Internal(format!(
                    "shard {} still holds entries",
                    shard_id
                )));
            }
        }

        tracing::info!(shard_id, "Garbage collecting tombstoned shard");

        // Unregister shard from router
        if self.router.unregister_shard(shard_id).is_none() {
            tracing::debug!(
                shard_id,
                "Shard not found in router during GC (already removed)"
            );
        }

        // Stop the shard's Raft node. Its shutdown waits for pending work, so do
        // not hold up the migration loop for it.
        if let Some(manager) = self.shard_raft_manager.read().clone() {
            tokio::spawn(async move {
                match manager.remove_shard(shard_id).await {
                    Ok(()) | Err(Error::ShardNotFound(_)) => {}
                    Err(e) => {
                        tracing::warn!(shard_id, error = %e, "Failed to stop shard Raft node");
                    }
                }
            });
        }

        Ok(())
    }

    fn get_all_raft_migration_records(&self) -> Vec<SlotMigrationRecord> {
        let mut all_records = Vec::new();

        // Get records from all shards' MigrationStateMachines
        if let Some(manager) = self.shard_raft_manager.read().as_ref() {
            let all_shards = manager.all_shards();

            for shard_raft in all_shards {
                // Records created by a Claim do not name the shards. Each state
                // machine only tracks migrations to its own shard.
                let to_shard = shard_raft.shard_id();
                let records = shard_raft.migration_state_machine().all_migrations();
                all_records.extend(
                    records
                        .into_iter()
                        .map(|record| SlotMigrationRecord { to_shard, ..record }),
                );
            }
        }

        tracing::trace!(
            node_id = self.node_id,
            record_count = all_records.len(),
            "Collected Raft migration records from all shards"
        );

        all_records
    }
}

// ==================== State Consistency Verification ====================

/// Result of a state consistency check between SlotMigrator and MigrationStateMachine.
#[derive(Debug, Clone)]
pub struct StateConsistencyResult {
    /// Whether states are consistent.
    pub consistent: bool,
    /// Slots where phases diverge.
    pub divergent_slots: Vec<StateDivergence>,
    /// Slots only in SlotMigrator (not in MigrationStateMachine).
    pub only_in_migrator: Vec<SlotId>,
    /// Slots only in MigrationStateMachine (not in SlotMigrator).
    pub only_in_state_machine: Vec<SlotId>,
}

/// Details about state divergence for a slot.
#[derive(Debug, Clone)]
pub struct StateDivergence {
    /// The slot ID.
    pub slot_id: SlotId,
    /// Phase in SlotMigrator.
    pub migrator_phase: String,
    /// Phase in MigrationStateMachine.
    pub state_machine_phase: String,
}

impl SlotMigrator {
    /// Check consistency between SlotMigrator state and a MigrationStateMachine.
    ///
    /// This method compares the migration records in this SlotMigrator with those
    /// in the provided MigrationStateMachine and reports any divergences.
    ///
    /// # When to Use
    ///
    /// - For debugging migration stuck issues
    /// - In tests to verify state synchronization
    /// - Periodically during runtime to detect bugs early
    ///
    /// # Returns
    ///
    /// A `StateConsistencyResult` describing any divergences found.
    pub fn check_consistency_with(
        &self,
        state_machine: &super::migration_state_machine::MigrationStateMachine,
    ) -> StateConsistencyResult {
        let migrator_records = self.migrations.read();
        let sm_records = state_machine.all_migrations();

        let mut divergent_slots = Vec::new();
        let mut only_in_migrator = Vec::new();
        let mut only_in_state_machine = Vec::new();

        // Build a map of state machine records for quick lookup
        let sm_map: std::collections::HashMap<SlotId, &SlotMigrationRecord> =
            sm_records.iter().map(|r| (r.slot_id, r)).collect();

        // Check each slot in the migrator
        for (slot_id, migrator_record) in migrator_records.iter() {
            if let Some(sm_record) = sm_map.get(slot_id) {
                // Check if phases match (allowing for local-only phases like Scanning)
                if !phases_are_compatible(&migrator_record.phase, &sm_record.phase) {
                    divergent_slots.push(StateDivergence {
                        slot_id: *slot_id,
                        migrator_phase: migrator_record.phase.name().to_string(),
                        state_machine_phase: sm_record.phase.name().to_string(),
                    });
                }
            } else {
                // Not in state machine - this is OK for Pending/Scanning/Streaming/CatchingUp
                // (these are local-only phases that don't need Raft commitment)
                if is_raft_committed_phase(&migrator_record.phase) {
                    only_in_migrator.push(*slot_id);
                }
            }
        }

        // Check for slots only in state machine
        let migrator_slot_ids: std::collections::HashSet<_> = migrator_records.keys().collect();
        for sm_record in &sm_records {
            if !migrator_slot_ids.contains(&sm_record.slot_id) {
                // State machine has a record that migrator doesn't know about
                only_in_state_machine.push(sm_record.slot_id);
            }
        }

        let consistent = divergent_slots.is_empty()
            && only_in_migrator.is_empty()
            && only_in_state_machine.is_empty();

        StateConsistencyResult {
            consistent,
            divergent_slots,
            only_in_migrator,
            only_in_state_machine,
        }
    }

    /// Log state consistency check results.
    ///
    /// Logs a warning if any inconsistencies are found.
    pub fn log_consistency_check(
        &self,
        state_machine: &super::migration_state_machine::MigrationStateMachine,
        label: &str,
    ) {
        let result = self.check_consistency_with(state_machine);

        if !result.consistent {
            tracing::warn!(
                label,
                divergent_count = result.divergent_slots.len(),
                only_in_migrator = result.only_in_migrator.len(),
                only_in_state_machine = result.only_in_state_machine.len(),
                "State consistency check FAILED"
            );

            for divergence in &result.divergent_slots {
                tracing::warn!(
                    slot_id = divergence.slot_id,
                    migrator_phase = %divergence.migrator_phase,
                    state_machine_phase = %divergence.state_machine_phase,
                    "Migration state divergence detected"
                );
            }
        } else {
            tracing::debug!(label, "State consistency check passed");
        }
    }
}

/// Check if two phases are compatible (considering local-only vs Raft-committed phases).
///
/// Some phases are local-only (Scanning, Streaming, CatchingUp) and don't need
/// to match the state machine exactly. The state machine only tracks
/// Raft-committed states (Pending, Claimed, Prepared, Completed, Cleaned).
fn phases_are_compatible(migrator_phase: &MigrationPhase, sm_phase: &MigrationPhase) -> bool {
    // If phases are the same, they're compatible
    if migrator_phase.name() == sm_phase.name() {
        return true;
    }

    // Local-only phases in migrator are OK even if state machine has Claimed
    // (migrator progresses locally while state machine tracks last Raft commit)
    let migrator_is_local = matches!(
        migrator_phase,
        MigrationPhase::Scanning { .. }
            | MigrationPhase::Streaming { .. }
            | MigrationPhase::CatchingUp { .. }
    );

    let sm_is_claimed = matches!(sm_phase, MigrationPhase::Claimed { .. });

    if migrator_is_local && sm_is_claimed {
        // Migrator has progressed locally past Claimed, SM still shows Claimed
        // This is expected - local work happens between Raft commits
        return true;
    }

    // For Raft-committed phases (Prepared, Completed, Cleaned), they MUST match
    // If SM is in Prepared but migrator isn't, that's the bug we fixed!
    false
}

/// Check if a phase is Raft-committed (requires consensus).
fn is_raft_committed_phase(phase: &MigrationPhase) -> bool {
    matches!(
        phase,
        MigrationPhase::Claimed { .. }
            | MigrationPhase::Prepared { .. }
            | MigrationPhase::Completed { .. }
            | MigrationPhase::Cleaned { .. }
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create_test_migrator() -> SlotMigrator {
        let slot_table = Arc::new(SlotTable::new(4, TOTAL_SLOTS));
        SlotMigrator::with_defaults(slot_table)
    }

    #[test]
    fn test_register_migration() {
        let migrator = create_test_migrator();

        migrator.register_migration(0, 0, 3);

        let record = migrator.get_migration(0).unwrap();
        assert_eq!(record.slot_id, 0);
        assert_eq!(record.from_shard, 0);
        assert_eq!(record.to_shard, 3);
        assert!(matches!(record.phase, MigrationPhase::Pending));
    }

    #[test]
    fn test_migration_status() {
        let migrator = create_test_migrator();

        migrator.register_migration(0, 0, 3);
        migrator.register_migration(1, 0, 3);

        let status = migrator.status();
        assert_eq!(status.active_migrations, 2);
        assert_eq!(status.completed_migrations, 0);
    }

    #[test]
    fn test_phase_transitions() {
        assert!(MigrationPhase::Pending.is_in_progress());
        assert!(!MigrationPhase::Pending.is_completed());

        assert!(MigrationPhase::Completed { completed_at: 0 }.is_completed());
        assert!(!MigrationPhase::Completed { completed_at: 0 }.is_in_progress());

        assert!(MigrationPhase::Failed {
            error: "test".into(),
            failed_at: 0,
            retry_count: 0
        }
        .is_failed());
    }

    #[test]
    fn test_can_retry() {
        let mut record = SlotMigrationRecord::new(0, 0, 1);

        // Not failed, can't retry
        assert!(!record.can_retry(3));

        // Mark as failed
        record.mark_failed("test error".into());
        assert!(record.can_retry(3));

        // Mark as failed again (retry_count = 2)
        record.mark_failed("test error 2".into());
        assert!(record.can_retry(3));

        // Mark as failed again (retry_count = 3)
        record.mark_failed("test error 3".into());
        assert!(!record.can_retry(3)); // At limit
    }

    #[tokio::test]
    async fn test_transition_to_scanning() {
        let migrator = create_test_migrator();

        migrator.register_migration(0, 0, 3);
        migrator.transition_to_scanning(0).await.unwrap();

        let record = migrator.get_migration(0).unwrap();
        assert!(matches!(
            record.phase,
            MigrationPhase::Scanning {
                cursor: None,
                keys_found: 0
            }
        ));
    }

    #[test]
    fn test_register_from_reassignment() {
        let migrator = create_test_migrator();

        let moves = vec![(0, 0, 3), (1, 0, 3), (2, 1, 3)];

        migrator.register_from_reassignment(&moves);

        assert_eq!(migrator.active_migrations().len(), 3);
    }

    #[test]
    fn test_cleanup_completed() {
        let migrator = create_test_migrator();

        migrator.register_migration(0, 0, 3);

        // Manually mark as completed
        {
            let mut migrations = migrator.migrations.write();
            if let Some(record) = migrations.get_mut(&0) {
                record.set_phase(MigrationPhase::Completed {
                    completed_at: 0, // Very old
                });
            }
        }

        migrator.cleanup_completed(Duration::from_secs(1));

        assert!(migrator.get_migration(0).is_none());
    }

    #[test]
    fn test_get_all_and_restore() {
        let migrator = create_test_migrator();

        migrator.register_migration(0, 0, 3);
        migrator.register_migration(1, 1, 3);

        let records = migrator.get_all_migrations();
        assert_eq!(records.len(), 2);

        let migrator2 = create_test_migrator();
        migrator2.restore_migrations(records);

        assert_eq!(migrator2.active_migrations().len(), 2);
    }

    #[test]
    fn test_new_phase_helpers() {
        // Test Claimed phase
        let claimed = MigrationPhase::Claimed {
            owner_node: 1,
            claim_epoch: 5,
            claimed_at: 1000,
        };
        assert!(claimed.is_in_progress());
        assert!(!claimed.is_completed());
        assert!(claimed.is_claimed_by(1));
        assert!(!claimed.is_claimed_by(2));
        assert_eq!(claimed.owner(), Some(1));
        assert_eq!(claimed.claim_epoch(), Some(5));
        assert_eq!(claimed.name(), "Claimed");

        // Test Prepared phase
        let prepared = MigrationPhase::Prepared {
            prepared_at: 2000,
            target_commit_index: 100,
            validation_checksum: 12345,
        };
        assert!(prepared.is_in_progress());
        assert!(prepared.is_prepared());
        assert!(!prepared.is_completed());
        assert_eq!(prepared.name(), "Prepared");

        // Test Cleaned phase
        let cleaned = MigrationPhase::Cleaned { cleaned_at: 3000 };
        assert!(cleaned.is_completed());
        assert!(!cleaned.is_in_progress());
        assert_eq!(cleaned.name(), "Cleaned");
    }

    #[test]
    fn test_migration_id() {
        let id1 = MigrationId::first(42);
        assert_eq!(id1.slot_id, 42);
        assert_eq!(id1.epoch, 1);

        let id2 = id1.next_epoch();
        assert_eq!(id2.slot_id, 42);
        assert_eq!(id2.epoch, 2);

        let id3 = MigrationId::new(100, 5);
        assert_eq!(id3.slot_id, 100);
        assert_eq!(id3.epoch, 5);
    }

    #[test]
    fn test_migration_record_epoch() {
        let mut record = SlotMigrationRecord::new(0, 0, 1);
        assert_eq!(record.epoch(), 1);

        record.increment_epoch();
        assert_eq!(record.epoch(), 2);
        assert!(matches!(record.phase, MigrationPhase::Pending));
    }

    #[test]
    fn test_stale_detection() {
        let mut record = SlotMigrationRecord::new(0, 0, 1);

        // Fresh record should not be stale
        assert!(!record.is_stale(1000));

        // Simulate old progress timestamp
        record.last_progress_at = 0;

        // Now it should be stale (timeout_ms = 1000, and now_ms() > 1000)
        assert!(record.is_stale(1000));
    }

    #[test]
    fn test_check_stale_migrations() {
        let migrator = create_test_migrator();

        migrator.register_migration(0, 0, 3);
        migrator.register_migration(1, 0, 3);

        // Fresh migrations should not be stale (they're in Pending state)
        let stale = migrator.check_for_stale_migrations();
        assert!(stale.is_empty());

        // Advance migration 0 to Claimed state (started) and set old progress timestamp
        // Only started migrations (non-Pending) are checked for staleness
        {
            let mut migrations = migrator.migrations.write();
            if let Some(record) = migrations.get_mut(&0) {
                record.set_phase(MigrationPhase::Claimed {
                    owner_node: 1,
                    claim_epoch: 1,
                    claimed_at: 1000,
                });
                record.last_progress_at = 0; // Very old
            }
        }

        // Now slot 0 should be stale (it's Claimed and timed out)
        let stale = migrator.check_for_stale_migrations();
        assert_eq!(stale.len(), 1);
        assert!(stale.contains(&0));
    }

    #[test]
    fn test_takeover_migration() {
        let migrator = create_test_migrator();

        migrator.register_migration(0, 0, 3);

        // Get initial epoch
        let initial_epoch = migrator.get_migration(0).unwrap().epoch();
        assert_eq!(initial_epoch, 1);

        // Takeover the migration
        migrator.takeover_stale_migration(0).unwrap();

        // Epoch should be incremented
        let new_epoch = migrator.get_migration(0).unwrap().epoch();
        assert_eq!(new_epoch, 2);

        // Phase should be reset to Pending
        let record = migrator.get_migration(0).unwrap();
        assert!(matches!(record.phase, MigrationPhase::Pending));
    }

    // ==================== Tests for Local State Updates ====================

    /// Test that apply_prepared_to_local_state correctly updates the local migrations HashMap.
    ///
    /// This test catches the bug where transition_to_prepared would commit via Raft but fail
    /// to update SlotMigrator::migrations, leaving process_migrations unable to see the
    /// Prepared phase.
    #[test]
    fn test_apply_prepared_to_local_state() {
        let migrator = create_test_migrator();

        // Register a migration in Scanning phase (simulating post-data-transfer)
        migrator.register_migration(42, 0, 1);
        {
            let mut migrations = migrator.migrations.write();
            if let Some(record) = migrations.get_mut(&42) {
                record.set_phase(MigrationPhase::Scanning {
                    cursor: None,
                    keys_found: 100,
                });
            }
        }

        // Create a validation result (simulating what validate_migration would return)
        let validation = ValidationResult {
            raft_commit_index: 500,
            key_count: 100,
            checksum: 0xDEADBEEF,
            replica_count: 3,
            follower_sample_ok: true,
        };

        // Apply the prepared state to local state (this is what happens after Raft commits)
        migrator.apply_prepared_to_local_state(42, &validation);

        // Verify the local state was updated
        let record = migrator.get_migration(42).expect("Migration should exist");
        match &record.phase {
            MigrationPhase::Prepared {
                target_commit_index,
                validation_checksum,
                ..
            } => {
                assert_eq!(*target_commit_index, 500);
                assert_eq!(*validation_checksum, 0xDEADBEEF);
            }
            other => panic!(
                "Expected Prepared phase, got {:?}. \
                 This indicates apply_prepared_to_local_state failed to update local state.",
                other
            ),
        }
    }

    /// Test that apply_prepared_to_local_state handles non-existent migrations gracefully.
    #[test]
    fn test_apply_prepared_to_local_state_missing_migration() {
        let migrator = create_test_migrator();

        let validation = ValidationResult {
            raft_commit_index: 500,
            key_count: 100,
            checksum: 0xDEADBEEF,
            replica_count: 3,
            follower_sample_ok: true,
        };

        // Should not panic when migration doesn't exist
        migrator.apply_prepared_to_local_state(999, &validation);

        // Verify migration still doesn't exist (no side effects)
        assert!(migrator.get_migration(999).is_none());
    }

    // ==================== State Consistency Assertion Helpers ====================

    /// Helper to check if a phase in SlotMigrator matches expected phase.
    /// Returns (matches, actual_phase_name) for debugging.
    fn assert_migration_phase(
        migrator: &SlotMigrator,
        slot_id: SlotId,
        expected_phase_name: &str,
    ) -> bool {
        match migrator.get_migration(slot_id) {
            Some(record) => record.phase.name() == expected_phase_name,
            None => false,
        }
    }

    /// Test that the state consistency helper correctly identifies phase mismatches.
    #[test]
    fn test_state_consistency_assertion_helper() {
        let migrator = create_test_migrator();

        // Register a migration
        migrator.register_migration(42, 0, 1);

        // Initially should be Pending
        assert!(assert_migration_phase(&migrator, 42, "Pending"));
        assert!(!assert_migration_phase(&migrator, 42, "Claimed"));
        assert!(!assert_migration_phase(&migrator, 42, "Prepared"));

        // Update to Claimed
        {
            let mut migrations = migrator.migrations.write();
            if let Some(record) = migrations.get_mut(&42) {
                record.set_phase(MigrationPhase::Claimed {
                    owner_node: 1,
                    claim_epoch: 1,
                    claimed_at: now_ms(),
                });
            }
        }

        assert!(assert_migration_phase(&migrator, 42, "Claimed"));
        assert!(!assert_migration_phase(&migrator, 42, "Pending"));

        // Non-existent migration should return false
        assert!(!assert_migration_phase(&migrator, 999, "Pending"));
    }

    // ==================== State Consistency Checker Tests ====================

    use super::super::migration_state_machine::MigrationStateMachine;

    /// Test state consistency check when states are in sync.
    #[test]
    fn test_state_consistency_check_in_sync() {
        let migrator = create_test_migrator();
        let state_machine = MigrationStateMachine::new();

        // Register migration in both
        migrator.register_migration(42, 0, 3);
        state_machine.register_migration(42, 0, 3);

        // Both in Pending - should be consistent
        let result = migrator.check_consistency_with(&state_machine);
        assert!(
            result.consistent,
            "States should be consistent when both in Pending"
        );
        assert!(result.divergent_slots.is_empty());
        assert!(result.only_in_migrator.is_empty());
        assert!(result.only_in_state_machine.is_empty());
    }

    /// Test state consistency check detects divergence.
    #[test]
    fn test_state_consistency_check_detects_divergence() {
        let migrator = create_test_migrator();
        let state_machine = MigrationStateMachine::new();

        // Register migration in both
        migrator.register_migration(42, 0, 3);
        state_machine.register_migration(42, 0, 3);

        // State machine moves to Prepared (via Raft)
        state_machine.apply(
            1,
            1,
            MigrationRaftCommand::Claim {
                migration_id: MigrationId::new(42, 1),
                leader_id: 1,
                is_next_migration: false,
                proposed_at: 1000,
            },
        );
        state_machine.apply(
            2,
            1,
            MigrationRaftCommand::Prepared {
                migration_id: MigrationId::new(42, 1),
                target_commit_index: 100,
                validation_checksum: 0xDEAD,
                proposed_at: 2000,
            },
        );

        // BUT migrator is still in Pending (the bug scenario!)
        // This is the exact bug that caused migrations to get stuck.

        let result = migrator.check_consistency_with(&state_machine);

        // Should detect divergence
        assert!(!result.consistent, "Should detect divergence");
        assert_eq!(result.divergent_slots.len(), 1);
        assert_eq!(result.divergent_slots[0].slot_id, 42);
        assert_eq!(result.divergent_slots[0].migrator_phase, "Pending");
        assert_eq!(result.divergent_slots[0].state_machine_phase, "Prepared");
    }

    /// Test state consistency allows local-only phases.
    #[test]
    fn test_state_consistency_allows_local_phases() {
        let migrator = create_test_migrator();
        let state_machine = MigrationStateMachine::new();

        // Register migration in both
        migrator.register_migration(42, 0, 3);
        state_machine.register_migration(42, 0, 3);

        // State machine in Claimed
        state_machine.apply(
            1,
            1,
            MigrationRaftCommand::Claim {
                migration_id: MigrationId::new(42, 1),
                leader_id: 1,
                is_next_migration: false,
                proposed_at: 1000,
            },
        );

        // Migrator has progressed locally to Scanning
        {
            let mut migrations = migrator.migrations.write();
            if let Some(record) = migrations.get_mut(&42) {
                record.set_phase(MigrationPhase::Scanning {
                    cursor: None,
                    keys_found: 50,
                });
            }
        }

        // This should be OK - Scanning is a local-only phase that happens
        // after Claimed but before the next Raft commit (Prepared)
        let result = migrator.check_consistency_with(&state_machine);
        assert!(
            result.consistent,
            "Should allow local-only phases (Scanning) when SM is in Claimed"
        );
    }

    /// Test state consistency detects slots only in state machine.
    #[test]
    fn test_state_consistency_detects_orphan_in_state_machine() {
        let migrator = create_test_migrator();
        let state_machine = MigrationStateMachine::new();

        // Only register in state machine (simulates missed local registration)
        state_machine.register_migration(99, 0, 3);

        let result = migrator.check_consistency_with(&state_machine);

        // Should detect the orphan
        assert!(!result.consistent);
        assert_eq!(result.only_in_state_machine.len(), 1);
        assert_eq!(result.only_in_state_machine[0], 99);
    }

    // ==================== Real shards ====================

    use crate::multiraft::shard::{Shard, ShardConfig, ShardState};
    use crate::multiraft::shard_raft_manager::ShardRaftManagerBuilder;
    use crate::multiraft::shard_transport::ShardTransportMultiplexer;

    /// Two shards that share one slot, which moves from shard 0 to shard 1.
    struct SlotMove {
        migrator: SlotMigrator,
        accessor: Arc<ShardMigrationDataAccessor>,
        source: Arc<Shard>,
        target: Arc<Shard>,
        manager: Option<Arc<ShardRaftManager>>,
    }

    impl SlotMove {
        async fn new(with_raft: bool) -> Self {
            Self::with_capacity(with_raft, 100_000).await
        }

        async fn with_capacity(with_raft: bool, capacity: u64) -> Self {
            let router = Arc::new(ShardRouter::with_defaults());
            let manager = with_raft.then(|| {
                let transport = Arc::new(ShardTransportMultiplexer::with_router(
                    1,
                    Arc::new(crate::network::NodeMessageRouter::with_defaults(1)),
                ));
                let manager = ShardRaftManagerBuilder::new(1, "127.0.0.1:0")
                    .with_transport(transport)
                    .with_config(crate::config::ShardRaftConfig::fast_for_tests())
                    .build()
                    .unwrap();
                Arc::new(manager)
            });

            let mut shards = Vec::new();
            for shard_id in 0..2 {
                let config = ShardConfig::new(shard_id, 2).with_max_capacity(capacity);
                let shard = Arc::new(Shard::new(config).await.unwrap());
                shard.set_state(ShardState::Active);
                if let Some(manager) = &manager {
                    let storage = shard.storage().clone();
                    let node = manager.create_shard(shard_id, vec![1], storage).await;
                    shard.set_raft_node(node.unwrap());
                }
                router.register_shard(shard.clone());
                shards.push(shard);
            }
            if let Some(manager) = &manager {
                manager.start().await.unwrap();
                while manager.stats().leader_shards < 2 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }

            let slot_table = Arc::new(SlotTable::new(1, 1));
            slot_table.reassign_slots(&[0], 1);
            let accessor = ShardMigrationDataAccessor::new(
                router,
                1,
                Arc::new(ShardForwarder::with_defaults(1)),
                Arc::new(ShardLeaderTracker::new(1)),
                Arc::new(RwLock::new(manager.clone())),
            )
            .with_total_slots(1);
            Self {
                migrator: SlotMigrator::with_node_id(1, slot_table),
                accessor: Arc::new(accessor),
                source: shards.remove(0),
                target: shards.remove(0),
                manager,
            }
        }

        async fn write(&self, shard: &Shard, key: &str, value: &str) {
            shard
                .put(key.to_string().into(), value.to_string().into())
                .await
                .unwrap();
        }

        /// Deliver a copy the migration has read from the source at some time.
        async fn import(&self, key: &str, value: &str) {
            self.try_import(key, value).await.unwrap();
        }

        async fn try_import(&self, key: &str, value: &str) -> Result<()> {
            let command = CacheCommand::Import {
                key: key.into(),
                value: value.into(),
                expires_at_ms: None,
            };
            self.target.execute_write(command).await
        }

        /// Another node that knows about the move.
        fn other_node(&self) -> SlotMigrator {
            let slot_table = Arc::new(SlotTable::new(1, 1));
            slot_table.reassign_slots(&[0], 1);
            let migrator = SlotMigrator::with_node_id(2, slot_table);
            migrator.sync_from_slot_table();
            migrator
        }

        async fn migrate_until_phase(&self, migrator: &SlotMigrator, phase: &str) {
            while !assert_migration_phase(migrator, 0, phase) {
                migrator
                    .process_migrations(&self.accessor, &None)
                    .await
                    .unwrap();
            }
        }

        async fn migrate_until_prepared(&self) {
            self.migrate_until_phase(&self.migrator, "Prepared").await;
        }

        async fn migrate(&self) {
            self.migrate_with(&self.migrator).await;
        }

        async fn migrate_with(&self, migrator: &SlotMigrator) {
            for _ in 0..50 {
                migrator
                    .process_migrations(&self.accessor, &None)
                    .await
                    .unwrap();
                if migrator.slot_table.get_slot(0).state.is_imported() {
                    return;
                }
            }
            panic!("still {:?}", migrator.get_migration(0));
        }
    }

    #[tokio::test]
    async fn test_outdated_copies_do_not_survive_a_migration() {
        for with_raft in [false, true] {
            let slot = SlotMove::new(with_raft).await;
            slot.write(&slot.source, "unchanged", "v").await;

            // Deleted by a client while the copy was on its way
            slot.import("deleted", "v").await;
            // Overwritten on the source after it was copied
            slot.import("changed", "old").await;
            slot.write(&slot.source, "changed", "new").await;
            // Written by a client to the new owner, even with the same value
            slot.import("rewritten", "v").await;
            slot.write(&slot.target, "rewritten", "v").await;

            slot.migrate().await;
            let mut entries: Vec<_> = slot.target.storage().iter().collect();
            entries.sort();
            let entries: Vec<_> = entries
                .iter()
                .map(|(key, value)| (key.as_ref().as_ref(), value.as_ref()))
                .collect();
            let expected: Vec<(&[u8], &[u8])> = vec![
                (b"changed", b"new"),
                (b"rewritten", b"v"),
                (b"unchanged", b"v"),
            ];
            assert_eq!(entries, expected);
            assert_eq!(slot.source.storage().iter().count(), 0);
            if let Some(manager) = slot.manager {
                manager.shutdown().await.unwrap();
            }
        }
    }

    /// The node that moves a slot may not have heard yet that the slot has gone back to
    /// its old shard, which takes writes again.
    #[tokio::test]
    async fn test_late_steps_do_not_touch_a_slot_that_has_moved_on() {
        let slot = SlotMove::new(true).await;
        slot.write(&slot.source, "k", "old").await;
        slot.migrate().await;

        let epoch = slot.migrator.slot_table.epoch().value();
        let go_back = |epoch| slot.accessor.hand_over_slot(1, 0, 0, epoch);
        go_back(epoch + 1).await.unwrap();
        slot.write(&slot.source, "k", "new").await;

        // The migration deletes the data it has copied, and delivers another copy
        slot.accessor.delete_slot_data(0, 0, epoch).await.unwrap();
        slot.target.delete(b"k").await.unwrap_err();
        let imported = slot.try_import("k", "old").await;
        assert!(matches!(imported, Err(Error::SlotMoved { .. })));
        assert_eq!(slot.source.storage().get(b"k").await, Some("new".into()));
        assert_eq!(slot.target.storage().get(b"k").await, None);

        // The next migration must work all the same
        slot.migrator.slot_table.advance_epoch_to(epoch + 2);
        slot.migrator.slot_table.reassign_slots(&[0], 0);
        slot.migrator.slot_table.mark_stable(0);
        slot.migrator.slot_table.reassign_slots(&[0], 1);
        slot.migrate().await;
        assert_eq!(slot.source.storage().get(b"k").await, None);
        assert_eq!(slot.target.storage().get(b"k").await, Some("new".into()));
        slot.manager.unwrap().shutdown().await.unwrap();
    }

    /// The other nodes learn about a completion only from the target shard's Raft
    /// group, also if there was nothing to copy.
    #[tokio::test]
    async fn test_skipped_migration_is_completed_in_raft() {
        let slot = SlotMove::new(true).await;
        slot.write(&slot.target, "k", "v").await;
        slot.migrate().await;

        let manager = slot.manager.unwrap();
        let raft_node = manager.get_shard(1).unwrap();
        let record = raft_node
            .migration_state_machine()
            .get_migration(0)
            .unwrap();
        assert!(record.phase.is_completed(), "{:?}", record.phase);
        manager.shutdown().await.unwrap();
    }

    /// A node that does not lead the target shard cannot continue its migration. If
    /// it moved on to a new epoch, it would ignore the completion of the current one.
    #[tokio::test]
    async fn test_only_the_leader_takes_over_a_stale_migration() {
        let slot = SlotMove::new(true).await;
        let make_stale = || {
            slot.migrator.register_migration(0, 0, 1);
            let mut migrations = slot.migrator.migrations_mut();
            let record = migrations.get_mut(&0).unwrap();
            record.phase = MigrationPhase::Scanning {
                cursor: None,
                keys_found: 0,
            };
            record.last_progress_at = 0;
        };

        make_stale();
        slot.migrator.process_stale_migrations(&slot.accessor).await;
        assert_eq!(slot.migrator.get_migration(0).unwrap().epoch(), 2);

        // Without a quorum the node is not the leader
        let manager = slot.manager.as_ref().unwrap();
        manager.remove_shard(1).await.unwrap();
        let storage = slot.target.storage().clone();
        manager
            .create_shard(1, vec![1, 2, 3], storage)
            .await
            .unwrap();
        make_stale();
        slot.migrator.process_stale_migrations(&slot.accessor).await;
        assert_eq!(slot.migrator.get_migration(0).unwrap().epoch(), 1);
        manager.shutdown().await.unwrap();
    }

    /// Only some of the waiting slots are claimed at a time. Those that this node cannot
    /// claim must not keep the others from ever having their turn.
    #[tokio::test]
    async fn test_shard_without_a_leader_does_not_hold_up_the_others() {
        let slot = SlotMove::new(true).await;
        let manager = slot.manager.as_ref().unwrap();
        let storage = slot.target.storage().clone();
        // Without a quorum it has no leader
        let voters = vec![1, 2, 3];
        manager.create_shard(2, voters, storage).await.unwrap();

        let slot_table = Arc::new(SlotTable::new(1, 500));
        let (stuck, movable) = ((0..490).collect::<Vec<_>>(), 490..500);
        slot_table.reassign_slots(&stuck, 2);
        slot_table.reassign_slots(&movable.clone().collect::<Vec<_>>(), 1);
        let migrator = SlotMigrator::with_node_id(1, slot_table.clone());
        for _ in 0..20 {
            let result = migrator.process_migrations(&slot.accessor, &None);
            result.await.unwrap();
        }
        for slot_id in movable {
            let state = slot_table.get_slot(slot_id).state;
            assert!(state.is_imported(), "slot {slot_id} is {state:?}");
        }
        slot.manager.unwrap().shutdown().await.unwrap();
    }

    #[test]
    fn test_completion_of_an_older_epoch_counts() {
        let migrator = create_test_migrator();
        migrator.register_migration(5, 0, 1);
        migrator.takeover_stale_migration(5).unwrap();
        let local = migrator.get_migration(5).unwrap();
        assert_eq!(local.epoch(), 2);

        let mut raft_record = SlotMigrationRecord::new(5, 0, 1);
        raft_record.set_phase(MigrationPhase::Claimed {
            owner_node: 2,
            claim_epoch: 1,
            claimed_at: now_ms(),
        });
        assert!(migrator.is_outdated_raft_record(&raft_record, Some(&local)));
        raft_record.set_phase(MigrationPhase::Completed {
            completed_at: now_ms(),
        });
        assert!(!migrator.is_outdated_raft_record(&raft_record, Some(&local)));
    }

    /// The node that moves a slot can fail between deleting the source data and
    /// completing the migration. The copies are the only data then.
    #[tokio::test]
    async fn test_takeover_after_the_source_is_deleted_keeps_the_data() {
        let slot = SlotMove::new(true).await;
        for i in 0..20 {
            slot.write(&slot.source, &format!("k{i}"), "v").await;
        }
        slot.migrate_until_prepared().await;

        let epoch = slot.migrator.slot_table.epoch().value();
        slot.accessor.delete_slot_data(0, 0, epoch).await.unwrap();
        assert_eq!(slot.source.storage().iter().count(), 0);
        // All of it is one log entry, so there is no state in between
        let raft_node = slot.source.raft_node().unwrap();
        let applied = raft_node.applied_index();
        slot.accessor.delete_slot_data(0, 0, epoch).await.unwrap();
        assert_eq!(raft_node.applied_index(), applied + 1);

        slot.migrator.takeover_stale_migration(0).unwrap();
        slot.migrate().await;
        assert_eq!(slot.target.storage().iter().count(), 20);
        slot.manager.unwrap().shutdown().await.unwrap();
    }

    /// The old shard may have no leader when its data is to be deleted.
    #[tokio::test]
    async fn test_source_data_is_deleted_once_the_source_is_back() {
        let slot = SlotMove::new(true).await;
        slot.write(&slot.source, "k", "v").await;
        slot.migrate_until_prepared().await;

        let manager = slot.manager.as_ref().unwrap();
        let restart_source = |voters: Vec<NodeId>| async {
            manager.remove_shard(0).await.unwrap();
            let storage = slot.source.storage().clone();
            let node = manager.create_shard(0, voters, storage).await.unwrap();
            slot.source.set_raft_node(node);
        };
        restart_source(vec![1, 2, 3]).await;
        // The migrator has waited long enough
        slot.migrator
            .migrations_mut()
            .get_mut(&0)
            .unwrap()
            .updated_at = 0;
        slot.migrate().await;
        assert!(slot.source.storage().contains(b"k"));

        restart_source(vec![1]).await;
        while !slot.source.is_raft_leader() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let cleaned = tokio::time::timeout(Duration::from_secs(10), async {
            while slot.source.storage().contains(b"k") {
                slot.migrator
                    .process_migrations(&slot.accessor, &None)
                    .await
                    .unwrap();
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        });
        cleaned.await.expect("the source data should be deleted");
        assert!(slot.migrator.uncleaned_sources.read().is_empty());
        assert_eq!(slot.target.storage().get(b"k").await, Some("v".into()));
        manager.shutdown().await.unwrap();
    }

    /// A node that was cut off or is slow can still believe that it moves a slot after
    /// another one has taken over.
    #[tokio::test]
    async fn test_replaced_driver_does_not_cost_the_data() {
        let start = || async {
            let slot = SlotMove::new(true).await;
            for i in 0..20 {
                slot.write(&slot.source, &format!("k{i}"), "v").await;
            }
            slot
        };

        // It would delete the source while the next one compares its copies with that
        let slot = start().await;
        slot.migrate_until_prepared().await;
        let next = slot.other_node();
        next.takeover_stale_migration(0).unwrap();
        slot.migrate_until_phase(&next, "CatchingUp").await;
        slot.migrator
            .transition_to_completed(0, &slot.accessor, &None)
            .await
            .unwrap();
        assert_eq!(slot.source.storage().iter().count(), 20);
        slot.migrate_with(&next).await;
        assert_eq!(slot.source.storage().iter().count(), 0);
        assert_eq!(slot.target.storage().iter().count(), 20);
        slot.manager.unwrap().shutdown().await.unwrap();

        // Its request to delete the source can also arrive only now
        let slot = start().await;
        slot.migrate_until_prepared().await;
        let next = slot.other_node();
        next.takeover_stale_migration(0).unwrap();
        slot.migrate_until_phase(&next, "CatchingUp").await;
        let epoch = slot.migrator.slot_table.epoch().value();
        slot.accessor.delete_slot_data(0, 0, epoch).await.unwrap();
        slot.migrate_with(&next).await;
        assert_eq!(slot.target.storage().iter().count(), 20);
        slot.manager.unwrap().shutdown().await.unwrap();

        // It would compare its copies with a source that the next one has deleted
        let slot = start().await;
        slot.migrate_until_phase(&slot.migrator, "CatchingUp").await;
        let next = slot.other_node();
        next.takeover_stale_migration(0).unwrap();
        slot.migrate_with(&next).await;
        slot.migrator
            .transition_to_prepared(0, &slot.accessor)
            .await
            .unwrap();
        assert_eq!(slot.target.storage().iter().count(), 20);
        slot.migrate().await;
        slot.manager.unwrap().shutdown().await.unwrap();
    }

    /// The driver may complete a migration without having deleted the source, just before
    /// another node takes it over. The source is deleted while that one looks at it then,
    /// which must not count as if clients had deleted the keys.
    #[tokio::test]
    async fn test_takeover_during_the_completion_keeps_the_data() {
        let slot = SlotMove::new(true).await;
        for i in 0..20 {
            slot.write(&slot.source, &format!("k{i}"), "v").await;
        }
        slot.migrate_until_prepared().await;
        let next = slot.other_node();
        next.takeover_stale_migration(0).unwrap();
        let record = slot.migrator.get_migration(0).unwrap();
        let completing = slot.migrator.propose_completed(&record, &slot.accessor);
        completing.await.unwrap();

        // It has not heard of the completion yet
        let advancing = next.advance_migration(0, &slot.accessor, &None);
        advancing.await.unwrap();
        while !assert_migration_phase(&next, 0, "CatchingUp")
            && !assert_migration_phase(&next, 0, "Completed")
        {
            let result = next.process_migrations(&slot.accessor, &None).await;
            result.unwrap();
        }
        let epoch = slot.migrator.slot_table.epoch().value();
        slot.accessor.delete_slot_data(0, 0, epoch).await.unwrap();
        slot.migrate_with(&next).await;
        assert_eq!(slot.target.storage().iter().count(), 20);
        slot.manager.unwrap().shutdown().await.unwrap();
    }

    /// The driver may not have heard that the slot has left the new shard again, which
    /// takes no copies any more. The source still has the only data then.
    #[tokio::test]
    async fn test_refused_copies_do_not_count_as_copied() {
        let slot = SlotMove::new(true).await;
        slot.write(&slot.source, "k", "v").await;
        let released = CacheCommand::ReleaseSlot(SlotHandover {
            slot_id: 0,
            total_slots: 1,
            epoch: slot.migrator.slot_table.epoch().value() + 1,
        });
        slot.target.execute_write(released).await.unwrap();

        for _ in 0..20 {
            let result = slot.migrator.process_migrations(&slot.accessor, &None);
            result.await.unwrap();
        }
        assert_eq!(slot.source.storage().get(b"k").await, Some("v".into()));
        assert!(slot.migrator.slot_table.get_slot(0).state.is_migrating());
        slot.manager.unwrap().shutdown().await.unwrap();
    }

    /// The target shard remembers the epoch of the last migration that brought it the
    /// slot. The next one starts to count anew, but the other nodes have to hear of it.
    #[tokio::test]
    async fn test_slot_can_come_again_after_a_takeover() {
        let slot = SlotMove::new(true).await;
        let other = slot.other_node();
        let is_completed_on_other_node = || {
            other.sync_from_raft_state_machines(&slot.accessor);
            other.slot_table.get_slot(0).state.is_imported()
        };
        slot.write(&slot.source, "k1", "v").await;
        slot.migrator.sync_from_slot_table();
        slot.migrator.takeover_stale_migration(0).unwrap();
        slot.migrate().await;
        assert!(is_completed_on_other_node());

        let epoch = slot.migrator.slot_table.epoch().value();
        let go_back = slot.accessor.hand_over_slot(1, 0, 0, epoch + 1);
        go_back.await.unwrap();
        for migrator in [&slot.migrator, &other] {
            migrator.slot_table.advance_epoch_to(epoch + 2);
            migrator.slot_table.reassign_slots(&[0], 0);
            migrator.slot_table.mark_stable(0);
            migrator.slot_table.reassign_slots(&[0], 1);
            migrator.sync_from_slot_table();
        }
        slot.write(&slot.source, "k2", "v").await;
        // Completions are told apart by their time
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert!(!is_completed_on_other_node());
        slot.migrate().await;
        assert!(is_completed_on_other_node());
        assert_eq!(slot.target.storage().get(b"k2").await, Some("v".into()));
        slot.manager.unwrap().shutdown().await.unwrap();
    }

    /// A PREPARED can be committed although the node that proposed it got an error. That
    /// node must go on, or the migration waits until another one takes it over.
    #[tokio::test]
    async fn test_driver_continues_after_an_unexpected_prepared() {
        let slot = SlotMove::new(true).await;
        slot.write(&slot.source, "k", "v").await;
        slot.migrate_until_phase(&slot.migrator, "CatchingUp").await;

        let raft_node = slot.target.raft_node().unwrap();
        raft_node.raft_node().stop_accepting_proposals();
        slot.migrator
            .transition_to_prepared(0, &slot.accessor)
            .await
            .unwrap_err();
        raft_node.raft_node().resume_accepting_proposals();
        let command = MigrationRaftCommand::Prepared {
            migration_id: slot.migrator.get_migration(0).unwrap().id,
            target_commit_index: 0,
            validation_checksum: 0,
            proposed_at: now_ms(),
        };
        raft_node.propose_migration(command).await.unwrap();

        slot.migrate().await;
        assert_eq!(slot.target.storage().get(b"k").await, Some("v".into()));
        slot.manager.unwrap().shutdown().await.unwrap();
    }

    /// The nodes tell the completion of a migration from that of an earlier one by its
    /// time, and their clocks differ.
    #[tokio::test]
    async fn test_completion_by_a_node_whose_clock_is_ahead() {
        let slot = SlotMove::new(true).await;
        let other = slot.other_node();
        let complete = |epoch, proposed_at| {
            let raft_node = slot.target.raft_node().unwrap();
            let migration_id = MigrationId::new(0, epoch);
            async move {
                for command in [
                    MigrationRaftCommand::Claim {
                        migration_id: migration_id.clone(),
                        leader_id: 1,
                        is_next_migration: true,
                        proposed_at,
                    },
                    MigrationRaftCommand::Completed {
                        migration_id,
                        proposed_at,
                    },
                ] {
                    raft_node.propose_migration(command).await.unwrap();
                }
            }
        };
        let move_again = || {
            other.slot_table.reassign_slots(&[0], 0);
            other.slot_table.mark_stable(0);
            other.slot_table.reassign_slots(&[0], 1);
            other.sync_from_slot_table();
        };
        let is_completed = || {
            other.sync_from_raft_state_machines(&slot.accessor);
            other.slot_table.get_slot(0).state.is_imported()
        };

        let ahead = now_ms() + 60_000;
        complete(1, ahead).await;
        assert!(is_completed());
        move_again();
        assert!(
            !is_completed(),
            "the last completion is not about this move"
        );
        complete(2, ahead + 1).await;
        assert!(is_completed());

        // The next migration can be over before this node hears of it
        complete(3, ahead + 2).await;
        assert!(is_completed());
        move_again();
        assert!(is_completed());
        slot.manager.unwrap().shutdown().await.unwrap();
    }

    /// Caches are usually full. The target then evicts entries as soon as they are
    /// copied, and never has all of them at once.
    #[tokio::test]
    async fn test_migration_into_a_full_shard_finishes() {
        const CAPACITY: u64 = 200;
        for with_raft in [false, true] {
            let slot = SlotMove::with_capacity(with_raft, CAPACITY).await;
            let target = slot.target.storage();
            for i in 0..CAPACITY {
                slot.write(&slot.source, &format!("source{i}"), "v").await;
                slot.write(&slot.target, &format!("target{i}"), "v").await;
            }
            // Its own entries are in use, so it prefers them
            let use_target = || async {
                for i in 0..CAPACITY {
                    target.get(format!("target{i}").as_bytes()).await;
                }
                target.run_pending_tasks().await;
            };
            for _ in 0..50 {
                use_target().await;
            }

            let migrator = &slot.migrator;
            for _ in 0..50 {
                let result = migrator.process_migrations(&slot.accessor, &None).await;
                result.unwrap();
                use_target().await;
            }
            assert!(migrator.slot_table.get_slot(0).state.is_imported());
            assert!(target.entry_count() <= CAPACITY);
            assert_eq!(slot.source.storage().iter().count(), 0);
            if let Some(manager) = slot.manager {
                manager.shutdown().await.unwrap();
            }
        }
    }
}
