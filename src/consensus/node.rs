//! Raft node wrapper that drives the consensus algorithm.

use crate::checkpoint::{
    deserialize_snapshot, is_valid_snapshot_data, serialize_snapshot_data_with_extra,
    CheckpointConfig, CheckpointManager, RaftStateProvider, SnapshotMetadata,
};
use crate::config::RaftConfig;
use crate::config::RaftStorageType;
use crate::consensus::flow_control::FlowControl;
use crate::consensus::health::{HealthChecker, HealthReport, HealthStatus};
use crate::consensus::state_machine::CacheStateMachine;
use crate::consensus::storage::RaftStorage;
use crate::consensus::transport::{
    BackpressureCallback, RaftMessageSender, RaftTransport, TransportConfig,
};
use crate::error::{Error, RaftError, Result};
use crate::network::rpc::Message;
use crate::types::{CacheCommand, NodeId, ProposalResult};
use crate::{counter_inc, gauge_set, histogram_record_duration};
use bytes::Bytes;
use parking_lot::{Mutex, RwLock};
use protobuf::Message as ProtobufMessage;
use raft::prelude::{ConfChange, ConfState, EntryType, Message as RaftMessage, Snapshot};
use raft::{GetEntriesContext, ProgressState, RawNode, SnapshotStatus, StateRole, Storage};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot, Notify};
use tokio::time::MissedTickBehavior;
use tracing::{debug, error, warn};

/// How often the checkpoint loop checks the snapshot triggers.
const CHECKPOINT_CHECK_INTERVAL: Duration = Duration::from_secs(5);

/// How many election timeouts the leader waits for a follower to confirm a
/// snapshot before it sends the snapshot again.
const SNAPSHOT_CONFIRM_ELECTION_TIMEOUTS: usize = 30;

/// Pending proposal waiting for commit.
struct PendingProposal {
    /// Channel to notify when committed or failed.
    tx: oneshot::Sender<Result<ProposalResult>>,
}

/// The state a Raft snapshot is made of.
struct SnapshotContents {
    index: u64,
    term: u64,
    conf_state: ConfState,
    entries: Vec<(Bytes, Bytes, Option<u64>)>,
    /// See `CacheStateMachine::save_snapshot_extension`.
    extension: Vec<u8>,
}

impl SnapshotContents {
    /// Build the snapshot. Slow for a large cache, because it compresses the data.
    fn serialize(self) -> Result<Snapshot> {
        let entries = self.entries.iter();
        let data = serialize_snapshot_data_with_extra(
            entries.map(|(k, v, expires)| (k.as_ref(), v.as_ref(), *expires)),
            &self.extension,
        )
        .map_err(|e| RaftError::Internal(format!("Failed to serialize snapshot data: {}", e)))?;

        let mut snapshot = Snapshot::default();
        snapshot.mut_metadata().index = self.index;
        snapshot.mut_metadata().term = self.term;
        *snapshot.mut_metadata().mut_conf_state() = self.conf_state;
        snapshot.data = data.into();
        Ok(snapshot)
    }
}

/// Build the entry context that ties a log entry to the proposal behind it.
///
/// Every node numbers its own proposals, so the context carries the proposing
/// node as well. Without it, a node could match another leader's entry against
/// its own pending proposal and report a write as committed when it was not.
fn encode_proposal_context(proposal_id: u64, node_id: NodeId) -> Vec<u8> {
    let mut context = Vec::with_capacity(16);
    context.extend_from_slice(&proposal_id.to_le_bytes());
    context.extend_from_slice(&node_id.to_le_bytes());
    context
}

/// Decode an entry context into (proposal_id, node_id).
///
/// Returns None for entries that carry no such context, such as no-op entries.
fn decode_proposal_context(context: &[u8]) -> Option<(u64, NodeId)> {
    let proposal_id = context.get(..8)?.try_into().ok()?;
    let node_id = context.get(8..16)?.try_into().ok()?;
    Some((u64::from_le_bytes(proposal_id), u64::from_le_bytes(node_id)))
}

/// The Raft node wrapper.
pub struct RaftNode {
    /// The underlying raft-rs RawNode.
    node: Arc<Mutex<RawNode<RaftStorage>>>,

    /// Raft storage (shared reference for access outside RawNode).
    storage: RaftStorage,

    /// State machine for applying commands.
    state_machine: Arc<CacheStateMachine>,

    /// Transport for sending messages.
    /// Uses trait object to allow injection of shard-aware transport for Multi-Raft.
    transport: Arc<dyn RaftMessageSender>,

    /// Pending proposals indexed by proposal ID.
    pending: Arc<Mutex<HashMap<u64, PendingProposal>>>,

    /// Next proposal ID.
    next_proposal_id: Arc<AtomicU64>,

    /// Read-index requests waiting for quorum confirmation, by request ID.
    pending_reads: Mutex<HashMap<u64, oneshot::Sender<u64>>>,

    /// Serializes `process_ready`.
    ///
    /// Raft hands out each Ready once and its entries must be applied in
    /// order, so only one task may process a Ready at a time.
    ready_lock: tokio::sync::Mutex<()>,

    /// Wakes the tick loop to process new proposals, reads and messages at once.
    ///
    /// Without it each step of a write would wait for the next tick.
    ready_notify: RwLock<Arc<Notify>>,

    /// This node's ID.
    id: NodeId,

    /// This node's Raft address (for responding to pings).
    local_addr: String,

    /// Current leader ID.
    leader_id: AtomicU64,

    /// Whether this node has a valid leader.
    has_leader: AtomicBool,

    /// Configuration.
    config: RaftConfig,

    /// Checkpoint manager (optional).
    checkpoint_manager: RwLock<Option<Arc<CheckpointManager>>>,

    /// Flow control for backpressure handling.
    flow_control: Arc<FlowControl>,

    /// Whether this node is accepting new proposals.
    accepting_proposals: AtomicBool,

    /// Whether this node is fenced due to unknown proposal state.
    ///
    /// When a proposal times out, we don't know if it was committed or not.
    /// To prevent split-brain scenarios, we enter a fenced state where:
    /// - New write proposals are rejected
    /// - Read operations may still be allowed via read-index
    /// - The fence is cleared when one of this node's entries is applied, or
    ///   when a leader change is confirmed
    fenced: AtomicBool,

    /// Health checker for monitoring.
    health_checker: HealthChecker,

    /// Log length below which `compact_log_if_needed` does nothing, set after a
    /// snapshot could not replace the log.
    next_compaction_len: AtomicUsize,

    /// Ticks since each follower was sent a snapshot it has not confirmed yet.
    unconfirmed_snapshots: Mutex<HashMap<NodeId, usize>>,
}

impl RaftNode {
    /// Create a new Raft node with the default RaftTransport.
    ///
    /// This is the standard constructor for single-Raft setups. It creates
    /// a new `RaftTransport` internally for message sending with backpressure
    /// callback wired up to the flow control system.
    ///
    /// For Multi-Raft setups that require shard-aware routing, use
    /// `new_with_transport()` instead.
    pub fn new(
        id: NodeId,
        peers: Vec<NodeId>,
        config: RaftConfig,
        state_machine: Arc<CacheStateMachine>,
        local_addr: String,
    ) -> Result<Arc<Self>> {
        // Create flow control for backpressure handling
        let flow_control = Arc::new(FlowControl::new(config.max_inflight_msgs));

        // Create backpressure callback wired to flow control
        let flow_control_for_callback = flow_control.clone();
        let node_id_for_callback = id;
        let backpressure_callback: BackpressureCallback = Arc::new(move |event| {
            debug!(
                node_id = node_id_for_callback,
                "Backpressure event received: {:?}", event
            );
            flow_control_for_callback.handle_backpressure_event(event);
        });

        // Create transport with backpressure callback wired up
        let transport = Arc::new(RaftTransport::with_backpressure_callback(
            id,
            TransportConfig::default(),
            backpressure_callback,
        ));

        Self::new_with_transport_and_flow_control(
            id,
            peers,
            config,
            state_machine,
            local_addr,
            transport,
            Some(flow_control),
        )
    }

    /// Create a new Raft node with a custom message sender.
    ///
    /// This constructor allows injection of a custom `RaftMessageSender` implementation,
    /// enabling shard-aware message routing for Multi-Raft setups.
    ///
    /// Note: When using a custom transport, backpressure callbacks must be wired up
    /// separately by the caller, as the transport is already created.
    ///
    /// # Arguments
    ///
    /// * `id` - This node's ID
    /// * `peers` - Initial peers in the Raft cluster
    /// * `config` - Raft configuration
    /// * `state_machine` - State machine for applying committed entries
    /// * `local_addr` - This node's address (for responding to pings)
    /// * `transport` - Custom message sender (e.g., `ShardRaftTransport` for Multi-Raft)
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// // For Multi-Raft: use ShardRaftTransport
    /// let shard_transport = Arc::new(ShardRaftTransport::new(shard_id, multiplexer));
    /// let node = RaftNode::new_with_transport(id, peers, config, sm, addr, shard_transport)?;
    /// ```
    pub fn new_with_transport(
        id: NodeId,
        peers: Vec<NodeId>,
        config: RaftConfig,
        state_machine: Arc<CacheStateMachine>,
        local_addr: String,
        transport: Arc<dyn RaftMessageSender>,
    ) -> Result<Arc<Self>> {
        Self::new_with_transport_and_flow_control(
            id,
            peers,
            config,
            state_machine,
            local_addr,
            transport,
            None, // Flow control created internally
        )
    }

    /// Internal constructor with optional pre-created flow control.
    ///
    /// This allows `new()` to wire up backpressure callbacks before transport creation.
    fn new_with_transport_and_flow_control(
        id: NodeId,
        peers: Vec<NodeId>,
        config: RaftConfig,
        state_machine: Arc<CacheStateMachine>,
        local_addr: String,
        transport: Arc<dyn RaftMessageSender>,
        flow_control: Option<Arc<FlowControl>>,
    ) -> Result<Arc<Self>> {
        // Create storage with initial voters
        let mut voters = peers.clone();
        if !voters.contains(&id) {
            voters.push(id);
        }
        voters.sort();

        // Create storage based on configuration
        // IMPORTANT: RawNode needs to see our storage updates, so we must use the same instance
        let storage = Self::create_storage(&config.storage_type, voters.clone())?;

        debug!("RAFT_NODE: Creating node {} with voters {:?}", id, voters);

        // Verify storage ConfState before creating RawNode
        {
            let initial_state = storage
                .initial_state()
                .map_err(|e| RaftError::Internal(e.to_string()))?;
            debug!(
                "RAFT_NODE: node {} initial_state from storage: term={}, vote={}, commit={}, voters={:?}, learners={:?}",
                id,
                initial_state.hard_state.term,
                initial_state.hard_state.vote,
                initial_state.hard_state.commit,
                initial_state.conf_state.voters,
                initial_state.conf_state.learners
            );
        }

        // Create raft config
        let mut raft_config = config.to_raft_config(id);
        raft_config.applied = Self::reconcile_applied_index(&storage, config.applied)?;

        // Create a logger (using slog)
        let logger = slog::Logger::root(slog::Discard, slog::o!());

        // Create the raw node with a clone of our storage (MemStorage uses Arc internally)
        let node = RawNode::new(&raft_config, storage.clone(), &logger)
            .map_err(|e| RaftError::Internal(e.to_string()))?;

        // Debug: print what raft-rs sees as voters
        let prs_voters: Vec<_> = node.raft.prs().conf().voters().ids().iter().collect();
        debug!(
            "RAFT_NODE: node {} ProgressTracker voters: {:?}",
            id, prs_voters
        );

        // CRITICAL: Verify raft-rs properly initialized the voters
        if prs_voters.len() != voters.len() {
            warn!(
                "RAFT_NODE: node {} VOTER MISMATCH! Expected {} voters {:?}, but raft-rs has {} voters {:?}",
                id, voters.len(), voters, prs_voters.len(), prs_voters
            );
        }

        // Verify this node is in the voter list
        if !prs_voters.contains(&id) {
            error!(
                "RAFT_NODE: node {} is NOT in the voter list! This node cannot participate in elections.",
                id
            );
        }

        // Use provided flow control or create new one
        let flow_control =
            flow_control.unwrap_or_else(|| Arc::new(FlowControl::new(config.max_inflight_msgs)));

        let raft_node = Arc::new(Self {
            node: Arc::new(Mutex::new(node)),
            storage,
            state_machine,
            transport,
            pending: Arc::new(Mutex::new(HashMap::new())),
            // Start at a random point so that entries this node proposed before
            // a restart cannot match the IDs of new proposals.
            next_proposal_id: Arc::new(AtomicU64::new(
                (u64::from(rand::random::<u32>()) << 32) | 1,
            )),
            pending_reads: Mutex::new(HashMap::new()),
            ready_lock: tokio::sync::Mutex::new(()),
            next_compaction_len: AtomicUsize::new(0),
            unconfirmed_snapshots: Mutex::new(HashMap::new()),
            ready_notify: RwLock::new(Arc::new(Notify::new())),
            id,
            local_addr,
            leader_id: AtomicU64::new(0),
            has_leader: AtomicBool::new(false),
            config,
            checkpoint_manager: RwLock::new(None),
            flow_control,
            accepting_proposals: AtomicBool::new(true),
            fenced: AtomicBool::new(false),
            health_checker: HealthChecker::new(),
        });

        // Store the callback for later use if needed
        // The transport already has backpressure callback support

        Ok(raft_node)
    }

    /// Fit the recovered applied index to what the Raft log can accept.
    ///
    /// raft-rs panics unless `compacted <= applied <= commit`, but a restart can
    /// find either side out of step:
    /// - The checkpoint may be newer than the persisted commit index, because
    ///   the commit index is only written along with other hard state changes.
    /// - The checkpoint may be older than the compacted log, because this node
    ///   installed a snapshot from the leader after taking it.
    fn reconcile_applied_index(storage: &RaftStorage, applied: u64) -> Result<u64> {
        let applied = applied
            .min(storage.last_index())
            .max(storage.compacted_index());

        let mut hard_state = storage
            .initial_state()
            .map_err(|e| RaftError::Internal(e.to_string()))?
            .hard_state;
        if hard_state.commit < applied {
            // Everything up to `applied` was committed before it was applied
            hard_state.commit = applied;
            storage.set_hard_state(hard_state)?;
        }

        Ok(applied)
    }

    /// Create storage based on the configuration.
    fn create_storage(storage_type: &RaftStorageType, voters: Vec<u64>) -> Result<RaftStorage> {
        match storage_type {
            RaftStorageType::Memory => {
                debug!("Creating in-memory storage for Raft");
                Ok(RaftStorage::new_memory_with_conf_state(voters))
            }
            #[cfg(feature = "rocksdb-storage")]
            RaftStorageType::RocksDb(config) => {
                debug!(path = %config.path, sync = config.sync_writes, "Creating RocksDB storage for Raft");
                let rocksdb_config = crate::consensus::rocksdb_storage::RocksDbStorageConfig {
                    path: config.path.clone(),
                    sync_writes: config.sync_writes,
                    ..Default::default()
                };
                RaftStorage::new_rocksdb_with_conf_state(rocksdb_config, voters)
            }
        }
    }

    /// Initialize checkpoint manager for this node.
    ///
    /// This should be called after creating the node if checkpointing is desired.
    pub fn init_checkpoint_manager(
        &self,
        config: CheckpointConfig,
    ) -> std::result::Result<Arc<CheckpointManager>, crate::checkpoint::FormatError> {
        let manager = Arc::new(CheckpointManager::new(
            config,
            self.state_machine.storage().clone(),
        )?);
        *self.checkpoint_manager.write() = Some(manager.clone());
        Ok(manager)
    }

    /// Set an existing checkpoint manager on this node.
    ///
    /// This is used during recovery when the checkpoint manager is created
    /// before the Raft node to determine the initial applied index.
    pub fn set_checkpoint_manager(&self, manager: Arc<CheckpointManager>) {
        *self.checkpoint_manager.write() = Some(manager);
    }

    /// Get the checkpoint manager if configured.
    pub fn checkpoint_manager(&self) -> Option<Arc<CheckpointManager>> {
        self.checkpoint_manager.read().clone()
    }

    /// Create a snapshot of the current state.
    ///
    /// This should only be called on the leader.
    pub async fn create_snapshot(&self) -> Result<SnapshotMetadata> {
        let manager =
            self.checkpoint_manager.read().clone().ok_or_else(|| {
                RaftError::Internal("checkpoint manager not configured".to_string())
            })?;

        let (index, term) = match self.create_consistent_raft_snapshot().await {
            Ok(snapshot) => snapshot,
            Err(e) => {
                // It compresses the whole cache, so do not try again at once
                manager.record_failure();
                return Err(e);
            }
        };

        let metadata = manager
            .create_snapshot(index, term)
            .await
            .map_err(|e| Error::from(RaftError::Internal(e.to_string())))?;

        // Compact the Raft log to free memory
        // This removes all log entries up to the snapshot index
        if let Err(e) = self.compact_log_to(index).await {
            // Log compaction failure is not fatal - snapshot is still valid
            // The log will be compacted on the next successful snapshot
            warn!(
                node_id = self.id,
                snapshot_index = index,
                error = %e,
                "Failed to compact Raft log after snapshot"
            );
        } else {
            debug!(
                node_id = self.id,
                compacted_to = index,
                "Compacted Raft log after snapshot"
            );
        }

        Ok(metadata)
    }

    /// Create a Raft snapshot whose data and membership are exactly those at its
    /// index.
    ///
    /// Returns the snapshot's index and term.
    async fn create_consistent_raft_snapshot(&self) -> Result<(u64, u64)> {
        // Only copy the state while no entry is being applied. Raft does nothing
        // meanwhile, so with a large cache, serializing it here as well would take
        // longer than the followers wait for a heartbeat.
        let contents = {
            let _ready_guard = self.ready_lock.lock().await;
            self.copy_snapshot_contents()?
        };
        let (index, term) = (contents.index, contents.term);
        let snapshot = tokio::task::spawn_blocking(move || contents.serialize())
            .await
            .map_err(|e| RaftError::Internal(format!("Failed to serialize snapshot: {}", e)))??;

        let _ready_guard = self.ready_lock.lock().await;
        self.store_raft_snapshot(snapshot)?;
        Ok((index, term))
    }

    /// Store a snapshot for followers that need entries which are no longer in the
    /// log.
    fn store_raft_snapshot(&self, snapshot: Snapshot) -> Result<()> {
        let index = snapshot.get_metadata().index;
        let data_size = snapshot.data.len();
        // The leader may have sent a newer one while this one was created
        if self.storage.get_snapshot().get_metadata().index <= index {
            self.storage.set_snapshot(snapshot)?;
            debug!(
                node_id = self.id,
                index, data_size, "Created Raft snapshot for InstallSnapshot RPC"
            );
        }
        Ok(())
    }

    /// Drop the log entries up to an index that the stored snapshot covers.
    async fn compact_log_to(&self, index: u64) -> Result<()> {
        // Not while Raft reads the log, writes to it or installs a snapshot
        let _ready_guard = self.ready_lock.lock().await;
        let _node = self.node.lock();
        self.storage.compact(index)
    }

    /// Copy everything that belongs into a snapshot.
    ///
    /// Call this while no entry is being applied. The entries share their data with
    /// the cache.
    fn copy_snapshot_contents(&self) -> Result<SnapshotContents> {
        let (index, term) = self.state_machine.applied_state();
        let conf_state = self
            .storage
            .initial_state()
            .map_err(|e| RaftError::Internal(format!("Failed to get conf_state: {}", e)))?
            .conf_state;
        Ok(SnapshotContents {
            index,
            term,
            conf_state,
            entries: self
                .state_machine
                .storage()
                .collect_entries_with_expiration(),
            extension: self.state_machine.save_snapshot_extension(),
        })
    }

    /// Snapshot the state and compact the log once it has grown by
    /// `max_entries`.
    ///
    /// The last `keep_entries` entries stay in the log, so that a follower that
    /// is only a little behind does not need a snapshot. This is for nodes
    /// without a checkpoint manager.
    ///
    /// This can take long, so do not await it in the tick loop. Call `compact_log`
    /// in another task if `begin_log_compaction` returns true there.
    pub async fn compact_log_if_needed(
        &self,
        max_entries: usize,
        keep_entries: u64,
    ) -> Result<bool> {
        if !self.begin_log_compaction(max_entries) {
            return Ok(false);
        }
        self.compact_log(keep_entries).await?;
        Ok(true)
    }

    /// Check if the log should be compacted. If so, the caller has to do it.
    pub fn begin_log_compaction(&self, max_entries: usize) -> bool {
        let entry_count = self.storage.entry_count();
        if entry_count < max_entries
            || entry_count < self.next_compaction_len.load(Ordering::Relaxed)
        {
            return false;
        }
        // Creating a large snapshot is expensive, so do not try again soon unless
        // this one works out. This also keeps a second one from starting meanwhile.
        self.next_compaction_len
            .store(entry_count * 2, Ordering::Relaxed);
        true
    }

    /// Snapshot the state and compact the log up to the last `keep_entries` entries.
    pub async fn compact_log(&self, keep_entries: u64) -> Result<()> {
        let (index, _term) = self.create_consistent_raft_snapshot().await?;
        self.compact_log_to(index.saturating_sub(keep_entries))
            .await?;
        self.next_compaction_len.store(0, Ordering::Relaxed);
        Ok(())
    }

    /// Create a Raft snapshot for InstallSnapshot RPC.
    ///
    /// This serializes the current Moka cache state and stores it in the Raft
    /// storage so that `Storage::snapshot()` can return it when a lagging
    /// follower needs to be caught up.
    ///
    /// The snapshot includes:
    /// - All current cache entries (key-value pairs)
    /// - Raft metadata (index, term, conf_state)
    ///
    /// # Returns
    /// The Raft index at which the snapshot was created.
    pub fn create_raft_snapshot(&self) -> Result<u64> {
        let contents = self.copy_snapshot_contents()?;
        let index = contents.index;
        self.store_raft_snapshot(contents.serialize()?)?;
        Ok(index)
    }

    /// Load state from the latest snapshot.
    ///
    /// Returns the Raft index of the loaded snapshot, or None if no snapshot exists.
    pub async fn recover_from_snapshot(&self) -> Result<Option<u64>> {
        let manager = match self.checkpoint_manager.read().clone() {
            Some(m) => m,
            None => {
                debug!("No checkpoint manager configured, skipping recovery");
                return Ok(None);
            }
        };

        let latest = manager
            .find_latest_snapshot()
            .map_err(|e| RaftError::Internal(e.to_string()))?;

        match latest {
            Some(info) => {
                debug!(
                    path = %info.path.display(),
                    raft_index = info.raft_index,
                    raft_term = info.raft_term,
                    "Loading snapshot for recovery"
                );
                let index = manager
                    .load_snapshot(&info.path)
                    .await
                    .map_err(|e| RaftError::Internal(e.to_string()))?;

                // Update state machine's applied state to match snapshot
                // This prevents re-applying entries that were already in the snapshot
                self.state_machine
                    .set_recovered_state(info.raft_index, info.raft_term);

                debug!(
                    raft_index = info.raft_index,
                    raft_term = info.raft_term,
                    "State machine recovered from snapshot"
                );

                Ok(Some(index))
            }
            None => {
                debug!("No snapshot found for recovery");
                Ok(None)
            }
        }
    }

    /// Restore the state machine from the snapshot held in Raft storage.
    ///
    /// A follower that installed a snapshot from the leader has the data only
    /// there: its log is compacted up to the snapshot and any checkpoint file
    /// is older. Call this on startup, after loading the latest checkpoint.
    pub async fn recover_from_raft_storage(&self) -> Result<()> {
        // The state machine skips entries up to its applied index. If the log ends
        // before the checkpoint, because it was lost or its end was never synced,
        // new entries get those indexes again and must not be skipped.
        let last_index = self.storage.last_index();
        if self.applied_index() > last_index {
            warn!(
                node_id = self.id,
                checkpoint_index = self.applied_index(),
                last_index,
                "The checkpoint is newer than the Raft log, continuing at the end of the log"
            );
            let term = Storage::term(&self.storage, last_index)
                .map_err(|e| RaftError::Internal(e.to_string()))?;
            self.state_machine.set_recovered_state(last_index, term);
        }

        let compacted_index = self.storage.compacted_index();
        if self.applied_index() >= compacted_index {
            self.recover_main_group_state()?;
            self.connect_added_members().await;
            return Ok(());
        }

        let snapshot = self.storage.get_snapshot();
        let (index, term) = (snapshot.get_metadata().index, snapshot.get_metadata().term);
        if index >= compacted_index && is_valid_snapshot_data(&snapshot.data) {
            self.restore_snapshot_to_state_machine(index, term, &snapshot.data)
                .await;
        }

        if self.applied_index() < compacted_index {
            return Err(RaftError::Internal(format!(
                "no snapshot covers the compacted Raft log (compacted to {}, recovered to {})",
                compacted_index,
                self.applied_index()
            ))
            .into());
        }
        Ok(())
    }

    /// Tell the transport about members that this node only knows from a snapshot.
    async fn connect_added_members(&self) {
        for (node_id, addr) in self.state_machine.member_addrs() {
            // Gossip may have told it a newer address
            if node_id != self.id && self.transport.get_peer(node_id).is_none() {
                self.transport.add_peer(node_id, addr).await;
            }
        }
    }

    /// Restore the topology claim and the member addresses after loading a checkpoint,
    /// which has only the cache entries.
    ///
    /// Raft does not apply the entries up to the checkpoint again. Without their
    /// claims this node would accept an epoch the other nodes reject.
    fn recover_main_group_state(&self) -> Result<()> {
        let snapshot = self.storage.get_snapshot();
        if is_valid_snapshot_data(&snapshot.data) {
            let (_, extension) = deserialize_snapshot(&snapshot.data)
                .map_err(|e| RaftError::Internal(format!("Failed to read snapshot: {}", e)))?;
            self.state_machine.restore_main_group_state(&extension);
        }

        // The entries after it are still in the log. Read them in pieces, because the
        // log can be large.
        const READ_BYTES: u64 = 1024 * 1024;
        let mut next_index = self.storage.first_index();
        while next_index <= self.applied_index() {
            let entries = self
                .storage
                .entries(
                    next_index,
                    self.applied_index() + 1,
                    READ_BYTES,
                    GetEntriesContext::empty(false),
                )
                .map_err(|e| RaftError::Internal(format!("Failed to read the Raft log: {}", e)))?;
            next_index += entries.len() as u64;
            for entry in entries {
                if entry.data.is_empty() {
                    continue;
                }
                if entry.get_entry_type() == EntryType::EntryConfChange {
                    if let Ok(cc) = ConfChange::parse_from_bytes(&entry.data) {
                        self.note_member_addr(&cc);
                    }
                    continue;
                }
                if let Ok(CacheCommand::ClaimTopologyEpoch(claim)) =
                    CacheCommand::from_bytes(&entry.data)
                {
                    self.state_machine.apply_topology_claim(claim);
                }
            }
        }
        Ok(())
    }

    /// Create snapshots whenever the configured triggers fire.
    ///
    /// Runs until the node is dropped and does nothing while it is shut down.
    /// Creating a snapshot also compacts the Raft log, which would otherwise
    /// grow forever.
    pub async fn run_checkpoint_loop(node: Weak<Self>) {
        // Not the manager's last index: checkpoint files of an earlier run can have
        // higher indexes than a log that started over
        let mut snapshot_index = node.upgrade().map_or(0, |node| node.applied_index());
        loop {
            tokio::time::sleep(CHECKPOINT_CHECK_INTERVAL).await;

            let Some(node) = node.upgrade() else { break };
            if !node.is_accepting_proposals() {
                continue;
            }

            let Some(manager) = node.checkpoint_manager() else {
                continue;
            };
            // Skip the time trigger when nothing was applied since the last snapshot
            if !manager.should_snapshot() || node.applied_index() == snapshot_index {
                continue;
            }
            match node.create_snapshot().await {
                Ok(metadata) => snapshot_index = metadata.raft_index,
                Err(e) => {
                    warn!(node_id = node.id, error = %e, "Failed to create periodic snapshot");
                }
            }
        }
    }

    /// Record an entry for checkpoint threshold tracking.
    ///
    /// Returns `true` if the entry was recorded, `false` if backpressure was applied.
    pub fn record_checkpoint_entry(&self) -> bool {
        if let Some(manager) = self.checkpoint_manager.read().as_ref() {
            if let Err(_e) = manager.record_entry() {
                // Backpressure - snapshot is taking too long
                // We still allow the operation but log the event
                return false;
            }
        }
        true
    }

    /// Check if a snapshot should be created based on configured thresholds.
    pub fn should_create_snapshot(&self) -> bool {
        self.checkpoint_manager
            .read()
            .as_ref()
            .map(|m| m.should_snapshot())
            .unwrap_or(false)
    }

    /// Get this node's ID.
    pub fn id(&self) -> NodeId {
        self.id
    }

    /// Get the current leader ID, if known.
    pub fn leader_id(&self) -> Option<NodeId> {
        if self.has_leader.load(Ordering::Relaxed) {
            Some(self.leader_id.load(Ordering::Relaxed))
        } else {
            None
        }
    }

    /// Give up the leadership and do nothing until the guard is dropped.
    #[cfg(test)]
    pub(crate) async fn pause_without_leader(&self) -> tokio::sync::MutexGuard<'_, ()> {
        let guard = self.ready_lock.lock().await;
        let mut node = self.node.lock();
        let term = node.raft.term;
        node.raft.become_follower(term, raft::INVALID_ID);
        drop(node);
        guard
    }

    /// Check if this node is the leader.
    pub fn is_leader(&self) -> bool {
        self.leader_id() == Some(self.id)
    }

    /// Check if this node is fenced due to unknown proposal state.
    ///
    /// When fenced, the node will reject new write proposals to prevent
    /// split-brain scenarios.
    pub fn is_fenced(&self) -> bool {
        self.fenced.load(Ordering::SeqCst)
    }

    /// Clear the fenced state.
    ///
    /// This should be called when the node confirms it can safely accept
    /// new proposals, such as:
    /// - After confirming a leader change
    /// - After successfully rejoining the cluster
    /// - After operator intervention
    pub fn clear_fenced(&self) {
        if self.fenced.swap(false, Ordering::SeqCst) {
            debug!(node_id = self.id, "Fenced state cleared");
        }
    }

    /// Get the transport for adding peers and sending messages.
    ///
    /// Returns a reference to the message sender trait object, which may be
    /// either a `RaftTransport` (for single-Raft) or a `ShardRaftTransport`
    /// (for Multi-Raft).
    pub fn transport(&self) -> &Arc<dyn RaftMessageSender> {
        &self.transport
    }

    /// Get the state machine.
    pub fn state_machine(&self) -> &Arc<CacheStateMachine> {
        &self.state_machine
    }

    /// Get the current term.
    pub fn term(&self) -> u64 {
        let node = self.node.lock();
        node.raft.term
    }

    /// Get the commit index.
    pub fn commit_index(&self) -> u64 {
        let node = self.node.lock();
        node.raft.raft_log.committed
    }

    /// Get the applied index.
    pub fn applied_index(&self) -> u64 {
        self.state_machine.applied_index()
    }

    /// Get the current learners, which receive the log but do not vote.
    pub fn learners(&self) -> Vec<NodeId> {
        let node = self.node.lock();
        node.raft.prs().conf().to_conf_state().learners
    }

    /// Get the current voters in the cluster.
    /// This is useful for debugging and verifying cluster configuration.
    pub fn voters(&self) -> Vec<NodeId> {
        let node = self.node.lock();
        node.raft.prs().conf().voters().ids().iter().collect()
    }

    /// Check if a given node ID is a known voter in this cluster.
    pub fn is_known_voter(&self, node_id: NodeId) -> bool {
        self.voters().contains(&node_id)
    }

    /// Request a linearizable read using the Read-Index protocol.
    ///
    /// This method implements the Read-Index protocol for linearizable reads:
    /// 1. Verifies this node is the leader
    /// 2. Initiates a read_index request with a unique context
    /// 3. Waits for the ReadState to be ready (confirms leadership via quorum)
    /// 4. Waits for the state machine to apply up to the read index
    ///
    /// After this method returns successfully, it's safe to read from the local
    /// state machine with linearizable consistency.
    ///
    /// # Returns
    /// - `Ok(read_index)` - The index at which the read is linearizable
    /// - `Err(NotLeader)` - This node is not the leader
    /// - `Err(Timeout)` - Read-Index request timed out
    pub async fn read_index(&self) -> Result<u64> {
        // Step 1: Check if we're the leader
        if !self.is_leader() {
            return Err(RaftError::NotLeader {
                leader: self.leader_id(),
            }
            .into());
        }

        self.request_read_index(true).await
    }

    /// Wait until this node has applied everything that was committed in the
    /// cluster when this was called.
    ///
    /// Unlike `read_index` this also works on a follower, which asks the leader.
    pub async fn catch_up_with_leader(&self) -> Result<u64> {
        self.request_read_index(false).await
    }

    async fn request_read_index(&self, leader_only: bool) -> Result<u64> {
        // Step 2: Register the request under a unique ID
        let read_id = self.next_proposal_id.fetch_add(1, Ordering::SeqCst);
        let (tx, rx) = oneshot::channel();
        self.pending_reads.lock().insert(read_id, tx);

        debug!(
            node_id = self.id,
            read_id, "READ_INDEX: Initiating read-index request"
        );

        let result = self.wait_for_read_index(read_id, rx, leader_only).await;
        self.pending_reads.lock().remove(&read_id);

        if let Ok(read_index) = &result {
            debug!(
                node_id = self.id,
                read_id, read_index, "READ_INDEX: Read linearizable at index"
            );
        }
        result
    }

    /// Request a read index and wait until it is confirmed and applied.
    async fn wait_for_read_index(
        &self,
        read_id: u64,
        mut rx: oneshot::Receiver<u64>,
        leader_only: bool,
    ) -> Result<u64> {
        const POLL_INTERVAL: Duration = Duration::from_millis(1);

        let tick = Duration::from_millis(self.config.tick_interval_ms.max(1));
        let deadline = Instant::now() + tick * self.config.election_tick as u32 * 2;
        let mut next_request = Instant::now();

        // Wait for a quorum to confirm the leadership. raft-rs drops the request
        // while the leader has not committed an entry in its own term, so repeat
        // it. The request ID makes repeats harmless.
        let read_index = loop {
            if leader_only && !self.is_leader() {
                return Err(RaftError::NotLeader {
                    leader: self.leader_id(),
                }
                .into());
            }
            if Instant::now() >= deadline {
                warn!(
                    node_id = self.id,
                    read_id, "READ_INDEX: Timeout waiting for ReadState"
                );
                return Err(RaftError::Internal("read-index timeout".to_string()).into());
            }
            if Instant::now() >= next_request {
                self.node.lock().read_index(read_id.to_le_bytes().to_vec());
                next_request = Instant::now() + tick;
                self.wake();
            }

            match tokio::time::timeout_at(next_request.into(), &mut rx).await {
                Ok(Ok(read_index)) => break read_index,
                Ok(Err(_)) => return Err(RaftError::ProposalDropped.into()),
                Err(_) => {}
            }
        };

        while self.applied_index() < read_index {
            if Instant::now() >= deadline {
                warn!(
                    node_id = self.id,
                    read_id,
                    read_index,
                    applied = self.applied_index(),
                    "READ_INDEX: Timeout waiting for apply"
                );
                return Err(RaftError::Internal("read-index apply timeout".to_string()).into());
            }
            tokio::time::sleep(POLL_INTERVAL).await;
        }

        Ok(read_index)
    }

    /// Propose a command to the Raft cluster.
    ///
    /// This will return when the command is committed (not just proposed).
    pub async fn propose(&self, command: CacheCommand) -> Result<ProposalResult> {
        self.check_can_propose().await?;

        // Pre-validate command
        Self::validate_command(&command)?;

        self.propose_with_fencing(command.to_bytes()?).await
    }

    /// Propose raw bytes to the Raft cluster.
    ///
    /// This is a lower-level version of `propose` that takes pre-serialized data.
    /// Used by ShardRaftNode to propose migration commands alongside cache commands.
    ///
    /// This will return when the data is committed (not just proposed).
    pub async fn propose_raw(&self, data: Vec<u8>) -> Result<ProposalResult> {
        self.check_can_propose().await?;
        self.propose_with_fencing(data).await
    }

    /// Propose raw bytes on any member. Raft passes them on if another node leads.
    ///
    /// Returns once this node has applied them. If that takes too long, the outcome is
    /// unknown, so only use this for data that may be proposed again.
    pub async fn propose_raw_on_any_member(&self, data: Vec<u8>) -> Result<ProposalResult> {
        if self.is_leader() {
            return self.propose_raw(data).await;
        }
        if !self.accepting_proposals.load(Ordering::SeqCst) {
            return Err(RaftError::NotReady.into());
        }
        self.submit_proposal(data).await
    }

    /// Check that this node may propose: accepting, not fenced, within the
    /// propose rate, and leader.
    async fn check_can_propose(&self) -> Result<()> {
        // Check if accepting proposals (for graceful shutdown)
        if !self.accepting_proposals.load(Ordering::SeqCst) {
            return Err(RaftError::NotReady.into());
        }

        // Check if node is fenced due to unknown proposal state
        // This prevents split-brain scenarios when proposal outcome is unknown
        if self.fenced.load(Ordering::SeqCst) {
            warn!(
                node_id = self.id,
                "Node is fenced due to unknown proposal state, rejecting new proposals"
            );
            return Err(RaftError::Internal(
                "node is fenced due to unknown proposal state".to_string(),
            )
            .into());
        }

        // Check rate limit
        self.flow_control.check_propose_rate().await?;

        if !self.is_leader() {
            return Err(RaftError::NotLeader {
                leader: self.leader_id(),
            }
            .into());
        }

        Ok(())
    }

    /// Submit a proposal and fence this node if the outcome is unknown.
    async fn propose_with_fencing(&self, data: Vec<u8>) -> Result<ProposalResult> {
        let term = self.term();
        match self.submit_proposal(data).await {
            // A new term has begun, so an election has decided what became of the
            // proposal. A fence could stay up for good: it is cleared by the next
            // entry of this node, which it does not let through.
            Err(Error::Timeout) if self.term() != term => {
                Err(RaftError::Internal("proposal timeout".to_string()).into())
            }
            Err(Error::Timeout) => {
                // CRITICAL: Set fenced state to prevent split-brain scenarios
                // The proposal might have been committed on other nodes even though
                // we timed out waiting for confirmation. Accepting new writes could
                // lead to inconsistent state.
                self.fenced.store(true, Ordering::SeqCst);
                warn!(
                    node_id = self.id,
                    "PROPOSE: Timeout waiting for proposal - node is now FENCED"
                );
                Err(RaftError::Internal("proposal timeout - node fenced".to_string()).into())
            }
            result => result,
        }
    }

    /// Append data to the Raft log and wait until this node has applied it.
    ///
    /// Returns `Error::Timeout` if the outcome is still unknown after the
    /// commit timeout.
    async fn submit_proposal(&self, data: Vec<u8>) -> Result<ProposalResult> {
        let start = Instant::now();

        // Register the proposal before Raft can commit it
        let proposal_id = self.next_proposal_id.fetch_add(1, Ordering::SeqCst);
        let (tx, rx) = oneshot::channel();
        self.pending
            .lock()
            .insert(proposal_id, PendingProposal { tx });

        let context = encode_proposal_context(proposal_id, self.id);
        let proposed = self.node.lock().propose(context, data);

        let result = match proposed {
            Ok(()) => {
                self.wake();

                // TC22 fix: Increase timeout to handle backpressure and message reordering
                // scenarios. Use at least 5 seconds or 3x election_timeout, whichever is larger.
                let election_timeout_ms =
                    self.config.election_tick as u64 * self.config.tick_interval_ms;
                let timeout = Duration::from_millis((election_timeout_ms * 3).max(5000));
                debug!(
                    "PROPOSE: Waiting for commit on proposal_id={} (timeout={:?})",
                    proposal_id, timeout
                );

                match tokio::time::timeout(timeout, rx).await {
                    Ok(Ok(result)) => result,
                    Ok(Err(_)) => Err(RaftError::ProposalDropped.into()),
                    Err(_) => Err(Error::Timeout),
                }
            }
            // There is no leader, or it is handing over the leadership
            Err(raft::Error::ProposalDropped) => Err(RaftError::ProposalDropped.into()),
            Err(e) => Err(RaftError::Internal(e.to_string()).into()),
        };

        // No-op when the proposal completed; otherwise prevents a leak
        self.pending.lock().remove(&proposal_id);

        self.record_proposal_metrics(result.is_ok(), start.elapsed());
        result
    }

    /// Record the outcome of a proposal.
    #[allow(unused_variables)]
    fn record_proposal_metrics(&self, success: bool, duration: Duration) {
        let node_id_str = self.id.to_string();
        let success_str = if success { "true" } else { "false" };

        counter_inc!(
            crate::metrics::descriptors::RAFT_PROPOSALS_TOTAL,
            "node_id" => node_id_str.clone(),
            "success" => success_str
        );
        histogram_record_duration!(
            crate::metrics::descriptors::RAFT_PROPOSAL_DURATION_SECONDS,
            duration,
            "node_id" => node_id_str,
            "success" => success_str
        );
    }

    /// Propose a configuration change to add or remove a node from the Raft cluster.
    ///
    /// This enables dynamic cluster membership:
    /// - AddNode: Add a new voter to the cluster
    /// - RemoveNode: Remove an existing voter from the cluster
    ///
    /// The change will be replicated through Raft consensus and applied when committed.
    /// Only the leader can propose configuration changes.
    pub async fn propose_conf_change(
        &self,
        change_type: raft::prelude::ConfChangeType,
        node_id: NodeId,
        node_addr: Option<std::net::SocketAddr>,
    ) -> Result<()> {
        debug!(
            "CONF_CHANGE: Proposing {:?} for node {} (addr: {:?})",
            change_type, node_id, node_addr
        );

        // Check if accepting proposals
        if !self.accepting_proposals.load(Ordering::SeqCst) {
            return Err(RaftError::NotReady.into());
        }

        // Only leader can propose conf changes
        if !self.is_leader() {
            return Err(RaftError::NotLeader {
                leader: self.leader_id(),
            }
            .into());
        }

        if self.is_membership_applied(change_type, node_id) {
            debug!(
                "CONF_CHANGE: {:?} for node {} is already in effect, skipping",
                change_type, node_id
            );
            return Ok(());
        }

        self.submit_conf_change(change_type, node_id, node_addr)
    }

    /// Check if the current membership is what a change would lead to.
    fn is_membership_applied(
        &self,
        change_type: raft::prelude::ConfChangeType,
        node_id: NodeId,
    ) -> bool {
        use raft::prelude::ConfChangeType;
        let is_voter = self.voters().contains(&node_id);
        let is_learner = self.learners().contains(&node_id);
        match change_type {
            ConfChangeType::AddNode => is_voter,
            ConfChangeType::AddLearnerNode => is_learner,
            ConfChangeType::RemoveNode => !is_voter && !is_learner,
        }
    }

    /// Hand a configuration change to Raft without waiting for it.
    ///
    /// On a follower Raft passes it on to the leader.
    pub(crate) fn submit_conf_change(
        &self,
        change_type: raft::prelude::ConfChangeType,
        node_id: NodeId,
        node_addr: Option<std::net::SocketAddr>,
    ) -> Result<()> {
        // Create ConfChange
        let mut cc = raft::prelude::ConfChange::default();
        cc.set_change_type(change_type);
        cc.set_node_id(node_id);

        // Store node address in context if provided (for transport update)
        let context = if let Some(addr) = node_addr {
            addr.to_string().into_bytes()
        } else {
            vec![]
        };
        cc.set_context(context.into());

        // Propose to Raft
        {
            let mut node = self.node.lock();
            // Raft would drop this one without an error
            if node.raft.state == StateRole::Leader && node.raft.has_pending_conf() {
                return Err(RaftError::ConfigChangeInProgress.into());
            }
            if let Err(e) = node.propose_conf_change(vec![], cc) {
                error!("CONF_CHANGE: Failed to propose: {}", e);
                return Err(RaftError::Internal(e.to_string()).into());
            }
        }
        self.wake();

        debug!(
            "CONF_CHANGE: Successfully proposed {:?} for node {}",
            change_type, node_id
        );
        Ok(())
    }

    /// Change the membership and wait until this node has applied the change.
    ///
    /// Works on any member, because Raft passes the proposal on to the leader.
    pub async fn change_membership(
        &self,
        change_type: raft::prelude::ConfChangeType,
        node_id: NodeId,
        node_addr: Option<std::net::SocketAddr>,
        timeout: Duration,
    ) -> Result<()> {
        // The leader drops a change from another node without an error while
        // another one is in progress
        const PROPOSE_INTERVAL: Duration = Duration::from_secs(1);
        const POLL_INTERVAL: Duration = Duration::from_millis(20);

        let start = Instant::now();
        let mut last_proposed: Option<Instant> = None;
        let mut last_error = None;
        while !self.is_membership_applied(change_type, node_id) {
            if start.elapsed() >= timeout {
                return Err(last_error.unwrap_or(Error::Timeout));
            }
            if last_proposed.map_or(true, |at| at.elapsed() >= PROPOSE_INTERVAL) {
                last_proposed = Some(Instant::now());
                last_error = self
                    .submit_conf_change(change_type, node_id, node_addr)
                    .err();
            }
            tokio::time::sleep(POLL_INTERVAL).await;
        }
        Ok(())
    }

    /// Hand leadership to another voter and wait until it has taken over.
    ///
    /// Only works on the leader.
    pub async fn transfer_leadership(&self, to_node: NodeId, timeout: Duration) -> Result<()> {
        if !self.is_leader() {
            return Err(RaftError::NotLeader {
                leader: self.leader_id(),
            }
            .into());
        }

        self.node.lock().transfer_leader(to_node);
        self.wake();

        let start = Instant::now();
        while self.leader_id() != Some(to_node) {
            if start.elapsed() >= timeout {
                return Err(Error::Timeout);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Ok(())
    }

    /// The last log index known to be on another member, or None if this node is
    /// not the leader or the node is not a member.
    pub fn matched_index(&self, node_id: NodeId) -> Option<u64> {
        let node = self.node.lock();
        if node.raft.state != raft::StateRole::Leader {
            return None;
        }
        node.raft
            .prs()
            .get(node_id)
            .map(|progress| progress.matched)
    }

    /// Add a new node to the Raft cluster.
    ///
    /// This is a convenience method that proposes AddNode configuration change.
    /// The node will become a voter after the change is committed.
    pub async fn add_voter(&self, node_id: NodeId, node_addr: std::net::SocketAddr) -> Result<()> {
        // First add to transport so we can communicate
        self.transport.add_peer(node_id, node_addr).await;

        // Then propose the configuration change
        self.propose_conf_change(
            raft::prelude::ConfChangeType::AddNode,
            node_id,
            Some(node_addr),
        )
        .await
    }

    /// Remove a node from the Raft cluster.
    ///
    /// This is a convenience method that proposes RemoveNode configuration change.
    pub async fn remove_voter(&self, node_id: NodeId) -> Result<()> {
        self.propose_conf_change(raft::prelude::ConfChangeType::RemoveNode, node_id, None)
            .await
    }

    /// Validate a command before proposing.
    fn validate_command(command: &CacheCommand) -> Result<()> {
        match command {
            CacheCommand::Put { key, value, .. } | CacheCommand::Import { key, value, .. } => {
                if key.is_empty() {
                    return Err(crate::error::Error::Config(
                        "key cannot be empty".to_string(),
                    ));
                }
                // Check size limits
                if key.len() + value.len() > 16 * 1024 * 1024 {
                    return Err(crate::error::Error::Config(
                        "entry too large (max 16MB)".to_string(),
                    ));
                }
            }
            CacheCommand::Delete { key }
            | CacheCommand::RevokeImport { key }
            | CacheCommand::DeleteReleased { key, .. } => {
                if key.is_empty() {
                    return Err(crate::error::Error::Config(
                        "key cannot be empty".to_string(),
                    ));
                }
            }
            CacheCommand::Clear
            | CacheCommand::ClaimTopologyEpoch(_)
            | CacheCommand::ReleaseSlot(_)
            | CacheCommand::AcquireSlot(_)
            | CacheCommand::ClearReleasedSlot(_) => {}
            CacheCommand::Get { key } => {
                // Get should not be proposed to Raft (read-only), but validate anyway
                if key.is_empty() {
                    return Err(crate::error::Error::Config(
                        "key cannot be empty".to_string(),
                    ));
                }
            }
        }
        Ok(())
    }

    /// Handle an incoming Raft message from a peer.
    pub fn step(&self, mut msg: RaftMessage) -> Result<()> {
        let msg_type = msg.get_msg_type();
        let msg_term = msg.term;
        let msg_from = msg.from;
        let msg_to = msg.to;

        debug!(
            "STEP: node={} received msg type={:?} from={} to={} msg_term={}",
            self.id, msg_type, msg_from, msg_to, msg_term
        );

        // Log current node state before processing
        let (current_term, current_leader) = {
            let node = self.node.lock();
            (node.raft.term, node.raft.leader_id)
        };
        debug!(
            "STEP: node={} current_state: term={}, leader_id={}, is_leader={}",
            self.id,
            current_term,
            current_leader,
            self.is_leader()
        );

        // Check if sender is a known voter
        let is_known_voter = {
            let node = self.node.lock();
            let voters: Vec<u64> = node.raft.prs().conf().voters().ids().iter().collect();
            let is_known = voters.contains(&msg_from);
            if !is_known {
                warn!(
                    "STEP: node={} received message from UNKNOWN sender {}. Known voters: {:?}",
                    self.id, msg_from, voters
                );
            }
            is_known
        };

        // Log vote-related messages for election tracking
        match msg_type {
            raft::prelude::MessageType::MsgRequestVote => {
                debug!(
                    node_id = self.id,
                    from = msg_from,
                    term = msg_term,
                    "ELECTION: Received vote REQUEST from node"
                );
            }
            raft::prelude::MessageType::MsgRequestPreVote => {
                debug!(
                    node_id = self.id,
                    from = msg_from,
                    term = msg_term,
                    "ELECTION: Received pre-vote REQUEST from node"
                );
            }
            raft::prelude::MessageType::MsgRequestVoteResponse => {
                let vote_granted = !msg.reject;
                debug!(
                    node_id = self.id,
                    from = msg_from,
                    term = msg_term,
                    vote_granted = vote_granted,
                    "ELECTION: Received vote RESPONSE"
                );
            }
            raft::prelude::MessageType::MsgRequestPreVoteResponse => {
                let vote_granted = !msg.reject;
                debug!(
                    node_id = self.id,
                    from = msg_from,
                    term = msg_term,
                    vote_granted = vote_granted,
                    "ELECTION: Received pre-vote RESPONSE"
                );
            }
            _ => {}
        }

        // Log if receiving a higher term message (should trigger term update)
        if msg_term > current_term {
            debug!(
                node_id = self.id,
                msg_term = msg_term,
                current_term = current_term,
                "RAFT_STATE: Receiving message with HIGHER term, will update"
            );
        }

        let mut node = self.node.lock();
        let lost_log_report = Self::handle_lost_log(&mut node, &mut msg);
        let result = node.step(msg);

        // Log state after step
        let term_after = node.raft.term;
        let leader_after = node.raft.leader_id;
        let state_after = node.raft.state;
        drop(node); // Release lock before logging

        if let Some(report) = lost_log_report {
            self.transport.send_messages(vec![report]);
        }

        if term_after != current_term {
            debug!(
                node_id = self.id,
                before_term = current_term,
                after_term = term_after,
                new_leader = leader_after,
                state = ?state_after,
                "RAFT_STATE: Term changed after processing message"
            );
        } else if msg_term > current_term && !is_known_voter {
            warn!(
                node_id = self.id,
                msg_term = msg_term,
                current_term = term_after,
                sender = msg_from,
                "RAFT_STATE: Term NOT updated - sender is not a known voter"
            );
        }

        result.map_err(|e| {
            error!(node_id = self.id, error = %e, "STEP: Failed to process message");
            RaftError::Internal(e.to_string())
        })?;
        self.wake();
        Ok(())
    }

    /// Let a follower that lost its log catch up again.
    ///
    /// With in-memory storage a restarted follower has an empty log, but the
    /// leader still counts on the entries it acknowledged before. raft-rs assumes
    /// that this cannot happen: it panics on the leader's next heartbeat, which
    /// carries a commit index the follower does not have, and the leader ignores
    /// rejections below the acknowledged index.
    ///
    /// Adjusts the message before it is stepped. On a follower that lost entries,
    /// returns a message that tells the leader where its log ends.
    fn handle_lost_log(
        node: &mut RawNode<RaftStorage>,
        msg: &mut RaftMessage,
    ) -> Option<RaftMessage> {
        use raft::prelude::MessageType;

        match msg.get_msg_type() {
            MessageType::MsgHeartbeat if msg.term >= node.raft.term => {
                let last_index = node.raft.raft_log.last_index();
                if msg.commit <= last_index {
                    return None;
                }
                warn!(
                    node_id = node.raft.id,
                    last_index,
                    leader_commit = msg.commit,
                    "This node lost its Raft log, requesting it from the leader"
                );
                let report = RaftMessage {
                    msg_type: MessageType::MsgAppendResponse,
                    from: node.raft.id,
                    to: msg.from,
                    term: msg.term,
                    index: msg.commit,
                    reject: true,
                    reject_hint: last_index,
                    ..Default::default()
                };
                msg.commit = last_index;
                Some(report)
            }
            MessageType::MsgAppendResponse if msg.reject && msg.term == node.raft.term => {
                // If the rejection is only a delayed one, this costs a repeated
                // append. The commit index never goes back.
                if let Some(progress) = node.raft.mut_prs().get_mut(msg.from) {
                    progress.matched = progress.matched.min(msg.reject_hint);
                }
                None
            }
            _ => None,
        }
    }

    /// Handle an incoming message (called from network layer).
    pub fn handle_message(self: &Arc<Self>, msg: Message) -> Option<Message> {
        match msg {
            Message::Raft(wrapper) => {
                match wrapper.to_raft_message() {
                    Ok(raft_msg) => {
                        if let Err(e) = self.step(raft_msg) {
                            warn!(error = %e, "Failed to step Raft message");
                        }
                    }
                    Err(e) => {
                        warn!(error = %e, "Failed to decode Raft message");
                    }
                }
                None
            }
            Message::Ping(_ping) => Some(Message::Pong(crate::network::rpc::PongResponse {
                node_id: self.id,
                raft_addr: self.local_addr.clone(),
                leader_id: self.leader_id(),
            })),
            Message::ForwardedCommand(fwd) => {
                self.handle_forwarded_command(fwd);
                None // Response sent asynchronously
            }
            _ => None,
        }
    }

    /// Handle a forwarded command from a follower.
    ///
    /// This is called on the leader when it receives a ForwardedCommand.
    /// For write operations, the leader proposes the command to Raft.
    /// For GET operations, the leader performs a linearizable read using read_index.
    /// The response is sent back to the origin asynchronously.
    fn handle_forwarded_command(self: &Arc<Self>, fwd: crate::network::rpc::ForwardedCommand) {
        use crate::network::rpc::ForwardResponse;

        let node = self.clone();
        tokio::spawn(async move {
            let request_id = fwd.request_id;
            let origin_node_id = fwd.origin_node_id;

            debug!(
                node_id = node.id,
                request_id,
                origin = origin_node_id,
                ttl = fwd.ttl,
                "FORWARD: Received ForwardedCommand from follower"
            );

            let response = match node.execute_forwarded_command(fwd).await {
                Ok(value) => ForwardResponse::success_with_value(request_id, value),
                Err(error) => {
                    warn!(
                        node_id = node.id,
                        request_id,
                        origin = origin_node_id,
                        error = %error,
                        "FORWARD: Command failed"
                    );
                    ForwardResponse::error(request_id, error)
                }
            };

            if let Err(e) = node
                .transport
                .send_message(origin_node_id, Message::ForwardResponse(response))
                .await
            {
                warn!(error = %e, "Failed to send ForwardResponse");
            }
        });
    }

    /// Execute a forwarded command as the leader.
    ///
    /// Returns the value for GET operations and None for writes.
    async fn execute_forwarded_command(
        &self,
        fwd: crate::network::rpc::ForwardedCommand,
    ) -> std::result::Result<Option<Vec<u8>>, String> {
        // TTL check to prevent infinite forwarding loops
        if fwd.ttl == 0 {
            return Err("TTL expired".to_string());
        }

        // Check if we're the leader
        if !self.is_leader() {
            return Err(format!("not leader, leader is {:?}", self.leader_id()));
        }

        Self::validate_command(&fwd.command).map_err(|e| e.to_string())?;

        // GET is a linearizable read, not a Raft proposal
        if let CacheCommand::Get { key } = &fwd.command {
            self.read_index().await.map_err(|e| e.to_string())?;
            let value = self.state_machine.storage().get(key).await;
            return Ok(value.map(|v| v.to_vec()));
        }

        // A node that is shutting down waits for its pending proposals to
        // drain, so it must not take on new ones here either.
        if !self.is_accepting_proposals() {
            return Err(RaftError::NotReady.to_string());
        }

        let data = fwd.command.to_bytes().map_err(|e| e.to_string())?;
        self.submit_proposal(data)
            .await
            .map(|_| None)
            .map_err(|e| e.to_string())
    }

    /// Tick the Raft node (called periodically).
    pub fn tick(&self) {
        let mut node = self.node.lock();
        let before_term = node.raft.term;
        let before_state = node.raft.state;
        let before_msg_count = node.raft.msgs.len();

        node.tick();
        self.resend_lost_snapshots(&mut node);

        let after_term = node.raft.term;
        let after_state = node.raft.state;
        let after_msg_count = node.raft.msgs.len();

        // Log term or state changes with detailed role information
        if after_term != before_term || after_state != before_state {
            let state_name = match after_state {
                raft::StateRole::Leader => "LEADER",
                raft::StateRole::Follower => "FOLLOWER",
                raft::StateRole::Candidate => "CANDIDATE",
                raft::StateRole::PreCandidate => "PRE_CANDIDATE",
            };
            debug!(
                node_id = self.id,
                before_term = before_term,
                after_term = after_term,
                before_state = ?before_state,
                after_state = state_name,
                "RAFT_STATE: Node role/term changed"
            );

            // Extra log for becoming candidate (starting election)
            if after_state == raft::StateRole::Candidate
                || after_state == raft::StateRole::PreCandidate
            {
                debug!(
                    node_id = self.id,
                    term = after_term,
                    "ELECTION: Starting election as {:?}",
                    after_state
                );
            }
        }

        if after_msg_count > before_msg_count {
            debug!(
                node_id = self.id,
                msg_count = after_msg_count - before_msg_count,
                term = after_term,
                state = ?after_state,
                "TICK: Generated outbound messages"
            );
        }
    }

    /// Send a snapshot again if the follower does not confirm it.
    ///
    /// The leader sends a follower nothing else until then, so a snapshot that got
    /// lost on the way would leave the follower behind for good.
    fn resend_lost_snapshots(&self, node: &mut RawNode<RaftStorage>) {
        let waiting: Vec<NodeId> = if node.raft.state == StateRole::Leader {
            let progress = node.raft.prs().iter();
            progress
                .filter(|(_, progress)| progress.state == ProgressState::Snapshot)
                .map(|(id, _)| *id)
                .collect()
        } else {
            Vec::new()
        };

        let mut unconfirmed = self.unconfirmed_snapshots.lock();
        unconfirmed.retain(|id, _| waiting.contains(id));
        for peer_id in waiting {
            let ticks = unconfirmed.entry(peer_id).or_insert(0);
            *ticks += 1;
            if *ticks >= self.config.election_tick * SNAPSHOT_CONFIRM_ELECTION_TIMEOUTS {
                warn!(
                    node_id = self.id,
                    peer_id, "Follower did not confirm a snapshot, sending it again"
                );
                unconfirmed.remove(&peer_id);
                node.report_snapshot(peer_id, SnapshotStatus::Failure);
            }
        }
    }

    /// Process ready state (called after tick or message handling).
    ///
    /// CRITICAL FIX: Ensures atomicity of ready -> advance cycle to prevent
    /// "not leader but has new msg after advance" panic.
    ///
    /// Key principles:
    /// 1. Minimize lock holding time but maintain logical continuity
    /// 2. Complete all persistence BEFORE sending any messages
    /// 3. Call advance() and advance_apply() with lock held for atomicity
    /// 4. Execute all async operations (like apply_entry) OUTSIDE of locks
    ///
    /// PERFORMANCE WARNING: apply_entry() is called with .await in the tick loop.
    /// If the state machine operations are slow (disk I/O, network calls), this will
    /// delay the entire tick cycle and may cause election timeouts. For high-throughput
    /// scenarios, consider moving apply operations to a separate async task queue.
    ///
    /// Order of operations follows raft-rs guidelines:
    /// 1. Get ready with minimal lock time
    /// 2. Apply snapshot if any (it resets the log, so it comes before entries)
    /// 3. Persist entries to stable storage (MUST complete before sending messages)
    /// 4. Persist hard state
    /// 5. Send messages
    /// 6. Apply committed entries to state machine (outside of lock)
    /// 7. Call advance() with lock held to ensure atomicity
    /// 8. Process light_ready messages and entries (outside of lock)
    ///    - advance_apply() must be called BEFORE releasing lock
    ///
    /// CRITICAL FIX: To prevent "not leader but has new msg after advance" panic,
    /// we must hold the lock from ready() through advance(). The panic occurs when
    /// step() changes leadership status between ready() and advance().
    #[allow(clippy::await_holding_lock)]
    pub async fn process_ready(&self) {
        let _ready_guard = self.ready_lock.lock().await;

        // Report unreachable peers to Raft before processing ready
        self.report_unreachable_peers();

        // CRITICAL: Hold the lock throughout ready -> persist -> advance cycle
        // to prevent race condition with step() that causes "not leader but has new msg" panic.
        //
        // We extract data to process outside the lock, but keep the lock held during:
        // 1. ready() - get the Ready struct
        // 2. persist entries and hard state (storage is thread-safe)
        // 3. advance() - complete the ready cycle
        //
        // This ensures step() cannot change leadership between ready() and advance().

        let (
            messages_to_send,
            persisted_messages_to_send,
            committed_entries_to_apply,
            light_ready_messages,
            light_ready_entries,
            new_leader,
            new_term,
            snapshot_data_to_apply,
            read_states,
        ) = {
            let mut node = self.node.lock();

            if !node.has_ready() {
                return;
            }

            let mut ready = node.ready();
            debug!(
                "PROCESS_READY: node={} entries={}, committed={}, has_hs={}, has_ss={}, msg_count={}, persisted_msg_count={}",
                self.id,
                ready.entries().len(),
                ready.committed_entries().len(),
                ready.hs().is_some(),
                ready.ss().is_some(),
                ready.messages().len(),
                ready.persisted_messages().len()
            );

            // Persist entries, hard state, and snapshot to stable storage.
            // Must complete before sending messages per raft-rs guidelines.
            let snapshot_data = match self.persist_ready_state(&ready) {
                Ok(data) => data,
                Err(()) => {
                    // Raft offers the unpersisted state again with the next Ready,
                    // but hands out committed entries only once. They are already
                    // in stable storage, so apply them now.
                    let committed_entries = ready.take_committed_entries();
                    drop(node);
                    self.apply_entries_with_yield(&committed_entries).await;
                    return;
                }
            };

            let read_states = ready.take_read_states();

            // Extract messages and committed entries (will process outside lock)
            let messages = ready.take_messages();
            debug!(
                node_id = self.id,
                "PROCESS_READY: Sending {} take messages",
                messages.len()
            );

            let persisted_messages = ready.take_persisted_messages();
            if !persisted_messages.is_empty() {
                debug!(
                    node_id = self.id,
                    "PROCESS_READY: Sending {} persisted messages",
                    persisted_messages.len()
                );
            }

            let committed_entries = ready.take_committed_entries();
            if !committed_entries.is_empty() {
                debug!(
                    node_id = self.id,
                    "PROCESS_READY: Processing {} committed entries",
                    committed_entries.len()
                );
            }

            // CRITICAL: Call advance() while still holding the lock.
            // This prevents the "not leader but has new msg after advance" panic.
            let mut light_ready = node.advance(ready);
            let lr_messages = light_ready.take_messages();
            let lr_entries = light_ready.take_committed_entries();

            // Must call advance_apply before releasing the lock
            node.advance_apply();

            // Get leader info for tracking
            let leader = node.raft.leader_id;
            let term = node.raft.term;

            (
                messages,
                persisted_messages,
                committed_entries,
                lr_messages,
                lr_entries,
                leader,
                term,
                snapshot_data,
                read_states,
            )
        };
        // Lock released here - now safe for step() to run

        // Apply snapshot data to state machine (outside of lock, async)
        if let Some((index, term, data)) = snapshot_data_to_apply {
            self.restore_snapshot_to_state_machine(index, term, &data)
                .await;
        }

        // Send all Raft messages (outside of lock)
        self.send_raft_messages(messages_to_send, persisted_messages_to_send);

        // Update leader tracking and Raft state metrics
        self.update_leader_tracking(new_leader, new_term);

        // Apply committed entries to state machine (outside of lock)
        self.apply_entries_with_yield(&committed_entries_to_apply)
            .await;

        // Process light_ready messages
        if !light_ready_messages.is_empty() {
            debug!(
                node_id = self.id,
                "PROCESS_READY: Sending {} light_ready messages",
                light_ready_messages.len()
            );
            self.transport.send_messages(light_ready_messages);
        }

        // Apply light_ready committed entries
        if !light_ready_entries.is_empty() {
            debug!(
                node_id = self.id,
                "PROCESS_READY: Processing {} light_ready committed entries",
                light_ready_entries.len()
            );
        }
        self.apply_entries_with_yield(&light_ready_entries).await;

        // Hand confirmed read indexes to the waiting readers
        for read_state in read_states {
            let Ok(read_id) = read_state.request_ctx.as_slice().try_into() else {
                continue;
            };
            if let Some(tx) = self
                .pending_reads
                .lock()
                .remove(&u64::from_le_bytes(read_id))
            {
                let _ = tx.send(read_state.index);
            }
        }
    }

    /// Report unreachable peers to Raft based on flow control backpressure.
    fn report_unreachable_peers(&self) {
        let unreachable_peers = self.flow_control.unreachable_peers();
        if !unreachable_peers.is_empty() {
            let mut node = self.node.lock();
            for peer_id in unreachable_peers {
                node.report_unreachable(peer_id);
                debug!(
                    self.id,
                    peer_id, "Reported peer as unreachable due to backpressure"
                );
            }
        }
    }

    /// Persist entries, hard state, and snapshot from the Ready struct to stable storage.
    ///
    /// Returns `Ok(Some(...))` with snapshot data for state machine restoration if a
    /// snapshot was applied, `Ok(None)` if no snapshot, or `Err(())` if a critical
    /// persistence failure occurred and ready processing should be aborted.
    ///
    /// Called within the locked section; storage uses internal locking so this is safe.
    fn persist_ready_state(
        &self,
        ready: &raft::Ready,
    ) -> std::result::Result<Option<(u64, u64, bytes::Bytes)>, ()> {
        let mut snapshot_data = None;

        // 1. Apply the snapshot FIRST. Installing it resets the log, and entries
        // that follow it can arrive in the same Ready.
        if !ready.snapshot().is_empty() {
            let snapshot = ready.snapshot().clone();
            let index = snapshot.get_metadata().index;
            let term = snapshot.get_metadata().term;
            let data = snapshot.data.clone();

            debug!(
                node_id = self.id,
                index,
                term,
                data_len = data.len(),
                "PROCESS_READY: Applying snapshot to Raft storage"
            );

            if let Err(e) = self.storage.apply_snapshot(snapshot) {
                error!(error = %e, "CRITICAL: Failed to apply snapshot, aborting ready processing");
                return Err(());
            }

            // Return snapshot data for state machine restoration outside lock
            if !data.is_empty() && is_valid_snapshot_data(&data) {
                snapshot_data = Some((index, term, data));
            }
        }

        // 2. Persist entries (must complete before sending messages)
        let entries = ready.entries();
        if !entries.is_empty() {
            debug!(
                node_id = self.id,
                "PROCESS_READY: Persisting {} entries",
                entries.len()
            );
            if let Err(e) = self.storage.append(entries) {
                error!(error = %e, "CRITICAL: Failed to append entries, aborting ready processing");
                return Err(());
            }
        }

        // 3. Update hard state if changed
        if let Some(hs) = ready.hs() {
            debug!(node_id = self.id, "PROCESS_READY: Persisting hard state");
            if let Err(e) = self.storage.set_hard_state(hs.clone()) {
                error!(error = %e, "CRITICAL: Failed to persist hard state, aborting ready processing");
                return Err(());
            }
        }

        Ok(snapshot_data)
    }

    /// Restore the state machine from snapshot data.
    ///
    /// Afterwards the cache storage holds exactly the snapshot's entries. Keys
    /// that are not in the snapshot were deleted before it was taken, so they are
    /// removed one by one. Clearing the whole cache first would make every key
    /// unreadable for a while.
    ///
    /// Must be called OUTSIDE the Raft node lock since it uses async storage ops.
    async fn restore_snapshot_to_state_machine(&self, index: u64, term: u64, data: &[u8]) {
        debug!(
            node_id = self.id,
            index,
            term,
            data_len = data.len(),
            "PROCESS_READY: Restoring state machine from snapshot"
        );

        match deserialize_snapshot(data) {
            Ok((entries, extra)) => {
                let total_entries = entries.len();
                let entries_before = self.state_machine.storage().entry_count();

                // Track the snapshot boundary - entries applied AFTER this index
                // should not be overwritten by this snapshot installation.
                // This prevents data loss during migrations when followers lag behind.
                self.state_machine.set_snapshot_index(index);

                // Everything written after the snapshot follows in the log, so this
                // does not lose any later write.
                let snapshot_keys: HashSet<&[u8]> =
                    entries.iter().map(|entry| entry.key.as_ref()).collect();
                let deleted_keys: Vec<_> = self
                    .state_machine
                    .storage()
                    .iter()
                    .map(|(key, _)| key)
                    .filter(|key| !snapshot_keys.contains(key.as_ref().as_ref()))
                    .collect();
                for key in &deleted_keys {
                    self.state_machine.storage().invalidate(key).await;
                }

                let mut inserted_count = 0;
                let mut skipped_expired = 0;

                for entry in entries {
                    if entry.is_expired() {
                        skipped_expired += 1;
                    } else {
                        inserted_count += 1;
                    }

                    if let Some(expires_at_ms) = entry.expires_at_ms {
                        // Removes the older value if the entry has expired
                        self.state_machine
                            .storage()
                            .insert_with_expiration(entry.key, entry.value, expires_at_ms)
                            .await;
                    } else {
                        self.state_machine
                            .storage()
                            .insert(entry.key, entry.value)
                            .await;
                    }
                }

                self.state_machine
                    .restore_snapshot_extension(index, term, &extra)
                    .await;
                self.connect_added_members().await;

                // Update state machine applied index/term
                // Note: The state machine will skip applying entries <= this index
                self.state_machine.set_recovered_state(index, term);
                self.state_machine.storage().run_pending_tasks().await;

                let entries_after = self.state_machine.storage().entry_count();

                // Safety invariant check - warn if significant data loss detected
                if entries_after < inserted_count / 2 && inserted_count > 10 {
                    warn!(
                        node_id = self.id,
                        snapshot_index = index,
                        expected = inserted_count,
                        actual = entries_after,
                        "SNAPSHOT WARNING: Entry count significantly lower than expected after install"
                    );
                }

                debug!(
                    node_id = self.id,
                    index,
                    term,
                    total_entries,
                    inserted_count,
                    skipped_expired,
                    entries_before,
                    entries_after,
                    "PROCESS_READY: State machine restored from snapshot"
                );
            }
            Err(e) => {
                error!(
                    node_id = self.id,
                    error = %e,
                    "PROCESS_READY: Failed to deserialize snapshot data"
                );
            }
        }
    }

    /// Send Raft messages via transport. Called outside the node lock.
    fn send_raft_messages(&self, messages: Vec<RaftMessage>, persisted_messages: Vec<RaftMessage>) {
        if !messages.is_empty() {
            debug!(
                node_id = self.id,
                "PROCESS_READY: Sending {} immediate messages",
                messages.len()
            );
            self.transport.send_messages(messages);
        }

        if !persisted_messages.is_empty() {
            self.transport.send_messages(persisted_messages);
        }
    }

    /// Update leader tracking state and emit Raft metrics.
    ///
    /// Detects leader changes, logs transitions, and updates the `leader_id`,
    /// `has_leader` atomics plus gauge/counter metrics.
    fn update_leader_tracking(&self, new_leader: NodeId, new_term: u64) {
        let old_leader = self.leader_id.load(Ordering::Relaxed);
        let had_leader = self.has_leader.load(Ordering::Relaxed);
        let node_id_str = self.id.to_string();

        gauge_set!(
            crate::metrics::descriptors::RAFT_TERM,
            new_term as f64,
            "node_id" => node_id_str.clone()
        );

        if new_leader != raft::INVALID_ID {
            if new_leader != old_leader || !had_leader {
                // The new leader's log decides what became of old proposals
                self.clear_fenced();
                if new_leader == self.id {
                    debug!(
                        node_id = self.id,
                        term = new_term,
                        previous_leader = old_leader,
                        "LEADER_ELECTION: This node is now the LEADER"
                    );
                    counter_inc!(
                        crate::metrics::descriptors::RAFT_ELECTIONS_TOTAL,
                        "node_id" => node_id_str.clone(),
                        "result" => "won"
                    );
                } else {
                    debug!(
                        node_id = self.id,
                        new_leader_id = new_leader,
                        term = new_term,
                        previous_leader = old_leader,
                        "LEADER_ELECTION: New leader detected, this node is FOLLOWER"
                    );
                }
            }
            self.leader_id.store(new_leader, Ordering::Relaxed);
            self.has_leader.store(true, Ordering::Relaxed);

            gauge_set!(
                crate::metrics::descriptors::RAFT_IS_LEADER,
                if new_leader == self.id { 1.0 } else { 0.0 },
                "node_id" => node_id_str.clone()
            );
            gauge_set!(
                crate::metrics::descriptors::RAFT_LEADER_ID,
                new_leader as f64,
                "node_id" => node_id_str.clone()
            );
        } else if had_leader {
            debug!(
                node_id = self.id,
                previous_leader = old_leader,
                term = new_term,
                "LEADER_ELECTION: No leader currently (election in progress)"
            );
            self.has_leader.store(false, Ordering::Relaxed);
            gauge_set!(
                crate::metrics::descriptors::RAFT_IS_LEADER,
                0.0,
                "node_id" => node_id_str.clone()
            );
        }
    }

    /// Apply a slice of committed entries to the state machine, yielding
    /// periodically to prevent stalling the Raft tick loop.
    ///
    /// Yields every 10 entries so heartbeats and other critical Raft messages
    /// can be processed, preventing election timeouts under heavy load.
    async fn apply_entries_with_yield(&self, entries: &[raft::prelude::Entry]) {
        const YIELD_INTERVAL: usize = 10;
        for (i, entry) in entries.iter().enumerate() {
            self.apply_entry(entry).await;
            if (i + 1) % YIELD_INTERVAL == 0 {
                tokio::task::yield_now().await;
            }
        }
    }

    /// Apply a single committed entry to the state machine.
    /// This is extracted to avoid code duplication and ensure consistent handling.
    ///
    /// IMPORTANT: Raft generates a no-op entry when a new leader is elected.
    /// These entries have empty data and must be skipped to avoid parse errors.
    async fn apply_entry(&self, entry: &raft::prelude::Entry) {
        debug!(
            node_id = self.id,
            "APPLY_ENTRY: index={}, term={}, data_len={}, context_len={}, entry_type={:?}",
            entry.index,
            entry.term,
            entry.data.len(),
            entry.context.len(),
            entry.get_entry_type()
        );

        // Handle noop entries (empty data) - these are generated during leader election
        // IMPORTANT: We must still update the state machine's applied_index even for
        // noop entries, otherwise applied_index becomes stale and triggers issues with:
        // - Checkpoint threshold calculations
        // - Snapshot creation timing
        // - Follower catch-up detection
        if entry.data.is_empty() {
            debug!(
                node_id = self.id,
                "APPLY_ENTRY: Processing noop entry at index={}", entry.index
            );
            // State machine handles empty data correctly - it updates applied_index
            self.state_machine.apply(entry.index, entry.term, &[]).await;
            return;
        }

        // Handle ConfChange entries (membership changes)
        if entry.get_entry_type() == EntryType::EntryConfChange {
            self.apply_conf_change(entry).await;
            // Advance the applied index like for any other entry. Readers wait
            // for it to reach the commit index.
            self.state_machine.apply(entry.index, entry.term, &[]).await;
            return;
        }

        // Handle normal entries
        self.apply_normal_entry(entry).await;
    }

    /// Apply a configuration change entry (membership change).
    async fn apply_conf_change(&self, entry: &raft::prelude::Entry) {
        debug!(
            node_id = self.id,
            "APPLY_CONF_CHANGE: Processing conf change at index={}", entry.index
        );

        // Parse the ConfChange from entry data
        let cc = match ConfChange::parse_from_bytes(&entry.data) {
            Ok(cc) => cc,
            Err(e) => {
                error!(
                    node_id = self.id,
                    "APPLY_CONF_CHANGE: Failed to decode ConfChange: {}", e
                );
                return;
            }
        };

        debug!(
            node_id = self.id,
            "APPLY_CONF_CHANGE: ConfChange type={:?}, node_id={}, context_len={}",
            cc.get_change_type(),
            cc.node_id,
            cc.context.len()
        );

        let peer_addr = self.note_member_addr(&cc);

        // Apply the conf change to the raft node
        let conf_state = {
            let mut node = self.node.lock();
            let conf_state = match node.apply_conf_change(&cc) {
                Ok(cs) => cs,
                Err(e) => {
                    error!(
                        node_id = self.id,
                        error = %e,
                        "APPLY_CONF_CHANGE: Failed to apply conf change"
                    );
                    return;
                }
            };
            debug!(
                node_id = self.id,
                "APPLY_CONF_CHANGE: New conf_state - voters={:?}, learners={:?}",
                conf_state.voters,
                conf_state.learners
            );
            conf_state
        };

        // Update transport with new peer address if this is an add operation
        if cc.get_change_type() == raft::prelude::ConfChangeType::AddNode
            || cc.get_change_type() == raft::prelude::ConfChangeType::AddLearnerNode
        {
            if let Some(addr) = peer_addr {
                debug!(
                    node_id = self.id,
                    "APPLY_CONF_CHANGE: Adding peer {} with address {} to transport",
                    cc.node_id,
                    addr
                );
                self.transport.add_peer(cc.node_id, addr).await;
            }
        } else if cc.get_change_type() == raft::prelude::ConfChangeType::RemoveNode {
            debug!(
                node_id = self.id,
                "APPLY_CONF_CHANGE: Removing peer {} from transport", cc.node_id
            );
            self.transport.remove_peer(cc.node_id);
        }

        // Update storage with new ConfState
        if let Err(e) = self.storage.set_conf_state(conf_state) {
            error!(
                node_id = self.id,
                error = %e,
                "APPLY_CONF_CHANGE: Failed to persist conf state"
            );
        }

        // Track entry for checkpoint threshold
        self.record_checkpoint_entry();
    }

    /// Note the address that a membership change carries, for snapshots.
    ///
    /// Returns the address if there is one.
    fn note_member_addr(&self, cc: &ConfChange) -> Option<std::net::SocketAddr> {
        let addr = std::str::from_utf8(&cc.context)
            .ok()
            .and_then(|s| s.parse().ok());
        let is_removed = cc.get_change_type() == raft::prelude::ConfChangeType::RemoveNode;
        if is_removed {
            self.state_machine.set_member_addr(cc.node_id, None);
        } else if addr.is_some() {
            self.state_machine.set_member_addr(cc.node_id, addr);
        }
        addr
    }

    /// Apply a normal (cache command) entry.
    async fn apply_normal_entry(&self, entry: &raft::prelude::Entry) {
        // Apply to state machine
        let slot_moved = self
            .state_machine
            .apply(entry.index, entry.term, &entry.data)
            .await;

        // Track entry for checkpoint threshold
        self.record_checkpoint_entry();

        // Notify the pending proposal, if this node made it
        let Some((proposal_id, origin)) = decode_proposal_context(&entry.context) else {
            return;
        };
        if origin != self.id {
            return;
        }

        // Our entries are being committed again, so a timed-out proposal is no
        // longer in an unknown state: it is applied by now or follows in order.
        self.clear_fenced();

        if let Some(pending) = self.pending.lock().remove(&proposal_id) {
            debug!(
                node_id = self.id,
                "APPLY_ENTRY: Notifying proposal_id={}", proposal_id
            );
            let _ = pending.tx.send(Ok(ProposalResult {
                index: entry.index,
                term: entry.term,
                slot_moved,
            }));
        }
    }

    /// Ask the tick loop to call `process_ready` now instead of at the next tick.
    ///
    /// Callers do not process the Ready themselves: a caller can be cancelled at
    /// any await, and the entries of a half-processed Ready would be lost.
    fn wake(&self) {
        self.ready_notify.read().notify_one();
    }

    /// Wait until there may be something for `process_ready` to do.
    pub async fn ready_requested(&self) {
        let ready_notify = self.ready_notify.read().clone();
        ready_notify.notified().await;
    }

    /// Use a notifier shared with other nodes that run in the same tick loop.
    pub fn set_ready_notify(&self, ready_notify: Arc<Notify>) {
        *self.ready_notify.write() = ready_notify;
    }

    /// Run the Raft tick loop.
    pub async fn run_tick_loop(self: Arc<Self>, mut shutdown_rx: mpsc::Receiver<()>) {
        let tick_interval = Duration::from_millis(self.config.tick_interval_ms);
        let mut interval = tokio::time::interval(tick_interval);
        // Do not make up for ticks missed during a long step. This node would start an
        // election at once although the leader's heartbeats have arrived.
        interval.set_missed_tick_behavior(MissedTickBehavior::Delay);

        loop {
            tokio::select! {
                _ = interval.tick() => {
                    self.tick();
                    self.process_ready().await;
                    // Force yield so async send tasks get a chance to run
                    tokio::task::yield_now().await;
                }
                _ = self.ready_requested() => {
                    self.process_ready().await;
                    tokio::task::yield_now().await;
                }
                _ = shutdown_rx.recv() => {
                    debug!("Raft tick loop shutting down");
                    break;
                }
            }
        }
    }

    // =========================================================================
    // Flow Control and Health Monitoring
    // =========================================================================

    /// Get the flow control instance.
    pub fn flow_control(&self) -> &Arc<FlowControl> {
        &self.flow_control
    }

    /// Check if a peer is marked as unreachable due to backpressure.
    pub fn is_peer_unreachable(&self, peer_id: NodeId) -> bool {
        self.flow_control.is_unreachable(peer_id)
    }

    /// Get the current health status of this node.
    pub fn health_check(&self) -> HealthStatus {
        let metrics = self.transport.metrics();
        self.health_checker.check(
            &metrics,
            self.has_leader.load(Ordering::Relaxed),
            self.commit_index(),
            self.applied_index(),
        )
    }

    /// Get a detailed health report for this node.
    pub fn health_report(&self) -> HealthReport {
        let metrics = self.transport.metrics();
        self.health_checker.generate_report(
            self.id,
            self.is_leader(),
            self.leader_id(),
            self.term(),
            self.commit_index(),
            self.applied_index(),
            metrics,
            self.has_leader.load(Ordering::Relaxed),
        )
    }

    // =========================================================================
    // Graceful Shutdown
    // =========================================================================

    /// Gracefully shutdown this Raft node.
    ///
    /// This method:
    /// 1. Stops accepting new proposals
    /// 2. Waits for pending proposals to complete (with timeout)
    /// 3. Processes final ready state
    /// 4. Shuts down transport
    /// 5. Optionally creates a final snapshot
    pub async fn shutdown(self: Arc<Self>) -> Result<()> {
        debug!(node_id = self.id, "Starting graceful shutdown");

        // Step 1: Stop accepting new proposals
        self.accepting_proposals.store(false, Ordering::SeqCst);
        debug!(node_id = self.id, "Stopped accepting new proposals");

        // Step 2: Wait for pending proposals (with timeout)
        let timeout = Duration::from_secs(5);
        let deadline = Instant::now() + timeout;

        while !self.pending.lock().is_empty() {
            if Instant::now() > deadline {
                let remaining = self.pending.lock().len();
                warn!(
                    node_id = self.id,
                    remaining, "Timeout waiting for pending proposals, proceeding with shutdown"
                );
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        debug!(
            node_id = self.id,
            "All pending proposals completed or timed out"
        );

        // Step 3: Final ready processing
        self.process_ready().await;
        debug!(node_id = self.id, "Final ready state processed");

        // Step 4: Shutdown transport
        self.transport.shutdown().await;
        debug!(node_id = self.id, "Transport shutdown complete");

        // Step 5: Optionally create final snapshot (this also compacts the log)
        if self.should_create_snapshot() {
            match self.create_snapshot().await {
                Ok(metadata) => {
                    debug!(
                        node_id = self.id,
                        index = metadata.raft_index,
                        "Created shutdown snapshot"
                    );
                }
                Err(e) => {
                    warn!(
                        node_id = self.id,
                        error = %e,
                        "Failed to create shutdown snapshot"
                    );
                }
            }
        }

        debug!(node_id = self.id, "Node shutdown complete");
        Ok(())
    }

    /// Check if the node is accepting proposals.
    pub fn is_accepting_proposals(&self) -> bool {
        self.accepting_proposals.load(Ordering::SeqCst)
    }

    /// Stop accepting new proposals without full shutdown.
    pub fn stop_accepting_proposals(&self) {
        self.accepting_proposals.store(false, Ordering::SeqCst);
        debug!(node_id = self.id, "Stopped accepting proposals");
    }

    /// Resume accepting proposals.
    pub fn resume_accepting_proposals(&self) {
        self.accepting_proposals.store(true, Ordering::SeqCst);
        debug!(node_id = self.id, "Resumed accepting proposals");
    }

    /// Check if there are any pending proposals waiting to be committed.
    pub fn has_pending_proposals(&self) -> bool {
        !self.pending.lock().is_empty()
    }

    /// Get the number of pending proposals.
    pub fn pending_proposal_count(&self) -> usize {
        self.pending.lock().len()
    }
}

impl std::fmt::Debug for RaftNode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RaftNode")
            .field("id", &self.id)
            .field("leader_id", &self.leader_id())
            .field("is_leader", &self.is_leader())
            .field("term", &self.term())
            .finish()
    }
}

/// Implement `RaftStateProvider` for `Arc<RaftNode>` to allow checkpoint manager
/// to query the current applied state.
impl RaftStateProvider for Arc<RaftNode> {
    fn get_applied_state(&self) -> (u64, u64) {
        self.state_machine().applied_state()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::storage::CacheStorage;
    use crate::config::CacheConfig;

    #[allow(dead_code)]
    fn create_state_machine() -> Arc<CacheStateMachine> {
        let config = CacheConfig::default();
        let storage = Arc::new(CacheStorage::new(&config));
        Arc::new(CacheStateMachine::new(storage))
    }

    #[test]
    fn test_validate_empty_key() {
        let cmd = CacheCommand::put(vec![], b"value".to_vec());
        assert!(RaftNode::validate_command(&cmd).is_err());
    }

    #[test]
    fn test_validate_valid_command() {
        let cmd = CacheCommand::put(b"key".to_vec(), b"value".to_vec());
        assert!(RaftNode::validate_command(&cmd).is_ok());
    }

    #[test]
    fn test_proposal_context_identifies_the_proposer() {
        let context = encode_proposal_context(7, 2);
        assert_eq!(decode_proposal_context(&context), Some((7, 2)));

        // Leaders append no-op entries without a context
        assert_eq!(decode_proposal_context(&[]), None);
    }

    /// The log can be lost or end before the checkpoint. New entries get the same
    /// indexes again, and the state machine must not skip them.
    #[tokio::test]
    async fn test_checkpoint_newer_than_the_log_does_not_hide_new_entries() {
        let state_machine = create_state_machine();
        state_machine.set_recovered_state(50, 3);
        let node = RaftNode::new(
            1,
            vec![1],
            RaftConfig {
                applied: 50,
                ..RaftConfig::fast_for_tests()
            },
            state_machine.clone(),
            "127.0.0.1:0".to_string(),
        )
        .unwrap();
        node.recover_from_raft_storage().await.unwrap();
        assert_eq!(node.applied_index(), 0);

        let (_shutdown_tx, shutdown_rx) = mpsc::channel(1);
        tokio::spawn(node.clone().run_tick_loop(shutdown_rx));
        while !node.is_leader() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        node.propose(CacheCommand::put(b"k".to_vec(), b"v".to_vec()))
            .await
            .unwrap();
        assert!(state_machine.storage().contains(b"k"));
    }

    /// A snapshot replaces the log entries that carry the addresses of new members.
    #[tokio::test]
    async fn test_snapshot_carries_the_addresses_of_added_members() {
        use raft::prelude::ConfChangeType::{AddLearnerNode, RemoveNode};

        let new_node = |id| {
            RaftNode::new(
                id,
                vec![1],
                RaftConfig::fast_for_tests(),
                create_state_machine(),
                "127.0.0.1:0".to_string(),
            )
            .unwrap()
        };
        let leader = new_node(1);
        let (_shutdown_tx, shutdown_rx) = mpsc::channel(1);
        tokio::spawn(leader.clone().run_tick_loop(shutdown_rx));
        while !leader.is_leader() || leader.applied_index() == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let addr = |port| std::net::SocketAddr::from(([127, 0, 0, 1], port));
        let timeout = Duration::from_secs(5);
        for (change, id, addr) in [
            (AddLearnerNode, 2, Some(addr(9002))),
            (AddLearnerNode, 3, Some(addr(9003))),
            (AddLearnerNode, 4, Some(addr(9004))),
            (RemoveNode, 4, None),
        ] {
            let changed = leader.change_membership(change, id, addr, timeout).await;
            changed.unwrap();
        }
        leader.compact_log(0).await.unwrap();

        let behind = new_node(3);
        let snapshot = leader.storage.get_snapshot();
        let metadata = snapshot.get_metadata();
        behind
            .restore_snapshot_to_state_machine(metadata.index, metadata.term, &snapshot.data)
            .await;
        assert_eq!(behind.transport.get_peer(2), Some(addr(9002)));
        assert_eq!(behind.transport.get_peer(3), None, "that is itself");
        assert_eq!(behind.transport.get_peer(4), None, "it was removed");
    }

    /// Raft drops a change while another one is in progress. The caller has to know.
    #[tokio::test]
    async fn test_second_membership_change_is_not_dropped_silently() {
        use raft::prelude::ConfChangeType::AddLearnerNode;

        let node = RaftNode::new(
            1,
            vec![1],
            RaftConfig::fast_for_tests(),
            create_state_machine(),
            "127.0.0.1:0".to_string(),
        )
        .unwrap();
        let (_shutdown_tx, shutdown_rx) = mpsc::channel(1);
        tokio::spawn(node.clone().run_tick_loop(shutdown_rx));
        while !node.is_leader() || node.applied_index() == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        node.submit_conf_change(AddLearnerNode, 2, None).unwrap();
        assert!(matches!(
            node.submit_conf_change(AddLearnerNode, 3, None),
            Err(Error::Raft(RaftError::ConfigChangeInProgress))
        ));

        node.change_membership(AddLearnerNode, 3, None, Duration::from_secs(5))
            .await
            .unwrap();
        let mut learners = node.learners();
        learners.sort_unstable();
        assert_eq!(learners, vec![2, 3]);
    }

    /// Compressing a large cache takes longer than the followers wait for a
    /// heartbeat.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_node_keeps_working_while_it_creates_a_snapshot() {
        let state_machine = create_state_machine();
        let node = RaftNode::new(
            1,
            vec![1],
            RaftConfig::fast_for_tests(),
            state_machine.clone(),
            "127.0.0.1:0".to_string(),
        )
        .unwrap();
        let (_shutdown_tx, shutdown_rx) = mpsc::channel(1);
        tokio::spawn(node.clone().run_tick_loop(shutdown_rx));
        while !node.is_leader() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        let value: Vec<u8> = (0..1_000_000).map(|_| rand::random()).collect();
        let value = Bytes::from(value);
        for i in 0..100 {
            let key = format!("k{i}").into();
            state_machine.storage().insert(key, value.clone()).await;
        }

        let compacting = tokio::spawn({
            let node = node.clone();
            async move { node.compact_log(0).await }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        let mut writes = 0;
        while !compacting.is_finished() {
            node.propose(CacheCommand::put(b"k".to_vec(), b"v".to_vec()))
                .await
                .unwrap();
            writes += 1;
        }
        assert!(
            writes > 1,
            "nothing was written while the snapshot was made"
        );
    }

    /// Compressing a cache that is too large for a snapshot takes long and fails each
    /// time.
    #[tokio::test]
    async fn test_failed_snapshot_is_not_tried_again_at_once() {
        let state_machine = create_state_machine();
        let addr = "127.0.0.1:0".to_string();
        let config = RaftConfig::fast_for_tests();
        let node = RaftNode::new(1, vec![1], config, state_machine.clone(), addr).unwrap();
        let dir = tempfile::TempDir::new().unwrap();
        node.init_checkpoint_manager(CheckpointConfig {
            log_threshold: 0,
            ..CheckpointConfig::new(dir.path())
        })
        .unwrap();
        assert!(node.should_create_snapshot());

        let value: Vec<u8> = (0..1_000_000).map(|_| rand::random()).collect();
        let value = Bytes::from(value);
        // More than the 512MB a snapshot may have
        for i in 0..600 {
            let key = format!("k{i}").into();
            state_machine.storage().insert(key, value.clone()).await;
        }
        assert!(node.create_snapshot().await.is_err());
        assert!(!node.should_create_snapshot());
    }

    /// Checkpoint files only contain the cache entries.
    #[cfg(feature = "rocksdb-storage")]
    #[tokio::test]
    async fn test_topology_claim_survives_a_restart_from_a_checkpoint() {
        use crate::types::TopologyClaim;

        async fn claim(node: &RaftNode, epoch: u64) -> TopologyClaim {
            let claim = TopologyClaim {
                epoch,
                node_id: 1,
                nonce: epoch,
            };
            node.propose(CacheCommand::ClaimTopologyEpoch(claim))
                .await
                .unwrap();
            claim
        }

        let dir = tempfile::TempDir::new().unwrap();
        let start = |state_machine: &Arc<CacheStateMachine>| {
            let path = dir.path().join("raft").to_string_lossy().to_string();
            let config = RaftConfig {
                storage_type: RaftStorageType::RocksDb(crate::config::RocksDbConfig::new(path)),
                applied: state_machine.applied_index(),
                ..RaftConfig::fast_for_tests()
            };
            let addr = "127.0.0.1:0".to_string();
            RaftNode::new(1, vec![1], config, state_machine.clone(), addr).unwrap()
        };

        let mut last_claim = TopologyClaim::default();
        let mut checkpoint = (0, 0);
        for epoch in [5, 6, 7] {
            let state_machine = create_state_machine();
            state_machine.set_recovered_state(checkpoint.0, checkpoint.1);
            let node = start(&state_machine);
            node.recover_from_raft_storage().await.unwrap();
            assert_eq!(state_machine.topology_claim(), last_claim);

            let (shutdown_tx, shutdown_rx) = mpsc::channel(1);
            let ticking = tokio::spawn(node.clone().run_tick_loop(shutdown_rx));
            while !node.is_leader() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            last_claim = claim(&node, epoch).await;
            if epoch == 5 {
                // Only the snapshot has it then. The next one stays in the log.
                node.compact_log(0).await.unwrap();
            }
            checkpoint = state_machine.applied_state();
            drop(shutdown_tx);
            ticking.await.unwrap();
        }
    }

    /// Installing a large snapshot can stop the tick loop for a while. The time that
    /// has passed says nothing about the leader, whose heartbeats have arrived.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_node_does_not_campaign_after_a_pause() {
        let config = RaftConfig {
            tick_interval_ms: 100,
            election_tick: 10,
            ..RaftConfig::fast_for_tests()
        };
        let addr = "127.0.0.1:0".to_string();
        let node = RaftNode::new(1, vec![1, 2], config, create_state_machine(), addr).unwrap();
        let heartbeat = || RaftMessage {
            msg_type: raft::prelude::MessageType::MsgHeartbeat,
            from: 2,
            to: 1,
            term: 1,
            ..Default::default()
        };
        node.step(heartbeat()).unwrap();
        let (_shutdown_tx, shutdown_rx) = mpsc::channel(1);
        tokio::spawn(node.clone().run_tick_loop(shutdown_rx));

        let ready_guard = node.ready_lock.lock().await;
        for _ in 0..40 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            node.step(heartbeat()).unwrap();
        }
        drop(ready_guard);
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(node.node.lock().raft.state, StateRole::Follower);
    }
}
