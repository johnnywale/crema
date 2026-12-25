//! Multi-Raft coordinator for managing multiple Raft groups.
//!
//! The coordinator is responsible for:
//! - Creating and managing shards
//! - Routing requests to the appropriate shard
//! - Handling shard rebalancing
//! - Coordinating leader elections across shards

use super::memberlist_integration::{ShardLeaderBroadcaster, ShardLeaderTracker};
use super::migration::{
    InMemoryMigrationStore, MigrationConfig, ShardMigrationCoordinator, TransferEntry,
};
use super::migration_orchestrator::{
    DataTransporter, MigrationOrchestrator, MigrationRaftProposer,
};
use super::migration_routing::{
    MigrationRoutingStrategy, RoutingDecision as MigrationRoutingDecision,
};
use super::migration_transport::{RpcMigrationRaftProposer, ShardAccessor, MAX_BATCH_BYTES};
use super::raft_migration::{
    RaftChangeType, RaftMembershipChange, RaftMigrationConfig, RaftMigrationCoordinator,
    RaftMigrationStats, RaftShardMigration, ShardRaftController,
};
use super::router::{RouterConfig, ShardRouter};
use super::shard::{Shard, ShardConfig, ShardId, ShardInfo, ShardState};
use super::shard_forwarder::{ForwardResult, ShardForwarder, ShardForwardingConfig};
use super::shard_placement::{PlacementConfig, ShardMovement, ShardPlacement};
use super::shard_raft_manager::{ShardRaftManager, ShardRaftManagerBuilder, ShardRaftManagerStats};
use super::shard_recovery::{RecoveryStats, ShardRecoveryCoordinator};
use super::shard_registry::{ShardLifecycleState, ShardRegistry};
use super::shard_storage::{PersistedShardMetadata, ShardStorageConfig, ShardStorageManager};
use super::shard_transport::ShardTransportMultiplexer;
use super::slot_control_plane::SlotControlPlane;
use super::slot_migration::{ShardMigrationDataAccessor, SlotMigrator};
use super::slot_table::{Epoch, SlotId, SlotState, SlotTable};
use crate::cache::storage::StoredRead;
use crate::config::{ShardRaftConfig, ShardReadMode};
use crate::consensus::transport::{RaftMessageSender, RaftTransport};
use crate::consensus::RaftNode;
use crate::error::{Error, RaftError, Result};
use crate::metrics::CacheMetrics;
use crate::network::router::NodeMessageRouter;
use crate::network::rpc::{
    first_request_id, GetTopologyRequest, Message, MigratingSlot, MigrationApplyResponse,
    MigrationEntry, MigrationFetchResponse, MigrationProposalForwardResponse,
    MigrationShardStatsResponse, ShardCreationAck, ShardCreationBroadcast, SlotScanRequest,
    TopologyResponse,
};
use crate::types::{CacheCommand, NodeId, SlotHandover};
use bytes::Bytes;
use futures::stream::{FuturesUnordered, StreamExt};
use parking_lot::RwLock;
use raft::prelude::ConfChangeType;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};
use uuid::Uuid;

/// How often a node checks if it has missed a topology change.
const TOPOLOGY_SYNC_INTERVAL: Duration = Duration::from_secs(30);

/// Configuration for the Multi-Raft coordinator.
#[derive(Debug, Clone)]
pub struct MultiRaftConfig {
    /// Total number of shards.
    pub num_shards: u32,

    /// Replica factor (how many copies of each shard).
    pub replica_factor: usize,

    /// Maximum capacity per shard.
    pub shard_capacity: u64,

    /// Default TTL for entries.
    pub default_ttl: Option<Duration>,

    /// Default time-to-idle for entries.
    pub default_tti: Option<Duration>,

    /// Raft configuration for per-shard Raft groups.
    pub shard_raft_config: ShardRaftConfig,

    /// How long to batch shard leader updates before broadcasting them.
    pub leader_broadcast_debounce: Duration,

    /// Whether to auto-initialize shards on startup.
    pub auto_init_shards: bool,

    /// Tick interval for background tasks.
    pub tick_interval: Duration,

    /// Total number of slots for slot-based routing.
    /// Defaults to 1024. Fewer slots means fewer migrations when adding/removing shards.
    pub total_slots: usize,
}

impl Default for MultiRaftConfig {
    fn default() -> Self {
        Self {
            num_shards: 16,
            replica_factor: 3,
            shard_capacity: 100_000,
            default_ttl: None,
            default_tti: None,
            shard_raft_config: ShardRaftConfig::default(),
            leader_broadcast_debounce: Duration::from_millis(100),
            auto_init_shards: true,
            tick_interval: Duration::from_millis(100),
            total_slots: super::slot_table::TOTAL_SLOTS,
        }
    }
}

impl MultiRaftConfig {
    /// Create a new config with the given number of shards.
    pub fn new(num_shards: u32) -> Self {
        Self {
            num_shards,
            ..Default::default()
        }
    }

    /// Set the replica factor.
    pub fn with_replica_factor(mut self, factor: usize) -> Self {
        self.replica_factor = factor;
        self
    }

    /// Set the shard capacity.
    pub fn with_shard_capacity(mut self, capacity: u64) -> Self {
        self.shard_capacity = capacity;
        self
    }

    /// Set the default TTL.
    pub fn with_default_ttl(mut self, ttl: Duration) -> Self {
        self.default_ttl = Some(ttl);
        self
    }
}

/// State of the coordinator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CoordinatorState {
    /// Coordinator is initializing.
    Initializing,

    /// Coordinator is running normally.
    Running,

    /// Coordinator is rebalancing shards.
    Rebalancing,

    /// Coordinator is shutting down.
    ShuttingDown,

    /// Coordinator has stopped.
    Stopped,
}

/// Statistics for the Multi-Raft coordinator.
#[derive(Debug, Clone)]
pub struct MultiRaftStats {
    /// Total number of shards.
    pub total_shards: u32,

    /// Active shards.
    pub active_shards: u32,

    /// Total entries across all shards.
    pub total_entries: u64,

    /// Total size in bytes.
    pub total_size_bytes: u64,

    /// Shards where this node is the leader.
    pub local_leader_shards: u32,

    /// Total operations processed.
    pub operations_total: u64,

    /// Operations per second.
    pub operations_per_sec: f64,
}

/// Redirect response for slot-based routing.
///
/// When a request cannot be handled by the current shard, a redirect
/// is returned to tell the client where to go.
///
/// Two types following Redis Cluster semantics:
/// - **MOVED**: Permanent redirect - client should update its slot table cache
/// - **ASK**: Temporary redirect - client should try the other shard but not update cache
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Redirect {
    /// Permanent redirect - slot ownership has changed.
    ///
    /// The client MUST update its cached slot table and all future
    /// requests for this slot should go to the new owner.
    Moved {
        /// The slot ID.
        slot_id: SlotId,
        /// The new owner shard.
        new_owner: ShardId,
        /// The new epoch.
        new_epoch: Epoch,
    },

    /// Temporary redirect - migration in progress.
    ///
    /// The client should try the other shard for THIS request only.
    /// It should NOT update its cached slot table.
    Ask {
        /// The slot ID.
        slot_id: SlotId,
        /// The shard to try.
        try_shard: ShardId,
    },
}

impl Redirect {
    /// Check if this is a MOVED redirect.
    pub fn is_moved(&self) -> bool {
        matches!(self, Redirect::Moved { .. })
    }

    /// Check if this is an ASK redirect.
    pub fn is_ask(&self) -> bool {
        matches!(self, Redirect::Ask { .. })
    }

    /// Get the target shard to try.
    pub fn target_shard(&self) -> ShardId {
        match self {
            Redirect::Moved { new_owner, .. } => *new_owner,
            Redirect::Ask { try_shard, .. } => *try_shard,
        }
    }

    /// Get the slot ID.
    pub fn slot_id(&self) -> SlotId {
        match self {
            Redirect::Moved { slot_id, .. } => *slot_id,
            Redirect::Ask { slot_id, .. } => *slot_id,
        }
    }
}

impl std::fmt::Display for Redirect {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Redirect::Moved {
                slot_id,
                new_owner,
                new_epoch,
            } => write!(f, "MOVED {} {} (epoch {})", slot_id, new_owner, new_epoch.0),
            Redirect::Ask { slot_id, try_shard } => write!(f, "ASK {} {}", slot_id, try_shard),
        }
    }
}

/// Error for a topology change that cannot be applied yet.
const MISSED_CHANGE: &str = "missed an earlier topology change and could not catch up";

/// How long an operation looks for the new owner of a slot that has moved.
const SLOT_MOVED_TIMEOUT: Duration = Duration::from_secs(10);

/// How long to wait for data on its way to a shard that is to be removed.
const INCOMING_DATA_TIMEOUT: Duration = Duration::from_secs(60);

/// Orders the topology changes of all nodes.
#[async_trait::async_trait]
pub trait TopologyEpochs: Send + Sync {
    /// Claim the epoch for the next change, which no other node will use.
    ///
    /// Returns after the change before it has reached this node.
    async fn claim_next(&self, coordinator: &MultiRaftCoordinator) -> Result<u64>;
}

/// Hold back the steps of slot migrations, see `SlotMigrator::pause_steps`.
async fn pause_steps(
    migrator: &Option<Arc<SlotMigrator>>,
) -> Option<tokio::sync::RwLockWriteGuard<'_, ()>> {
    match migrator {
        Some(migrator) => Some(migrator.pause_steps().await),
        None => None,
    }
}

/// A new shard that no slot points to yet. Dropping this removes it again.
///
/// Ordering a topology change with other nodes can take long and fail, and the
/// caller may stop waiting for it.
struct UnusedShard<'a> {
    coordinator: &'a MultiRaftCoordinator,
    /// None once slots point to the shard.
    shard_id: Option<ShardId>,
}

impl Drop for UnusedShard<'_> {
    fn drop(&mut self) {
        if let Some(shard_id) = self.shard_id {
            self.coordinator.discard_unused_shard(shard_id);
        }
    }
}

/// Multi-Raft coordinator for horizontal scaling.
#[derive(Debug)]
pub struct MultiRaftCoordinator {
    /// This node's ID.
    node_id: NodeId,

    /// Configuration.
    config: MultiRaftConfig,

    /// Current state.
    state: RwLock<CoordinatorState>,

    /// Shard router.
    router: Arc<ShardRouter>,

    /// Shard configurations.
    shard_configs: RwLock<HashMap<ShardId, ShardConfig>>,

    /// Metrics.
    metrics: Arc<CacheMetrics>,

    /// Operation counter.
    operations_total: AtomicU64,

    /// Start time for rate calculation.
    start_time: Instant,

    /// Whether the coordinator is running.
    running: AtomicBool,

    /// Epoch-based shard leader tracker for handling out-of-order gossip.
    leader_tracker: Arc<ShardLeaderTracker>,

    /// Debounced shard leader broadcaster.
    leader_broadcaster: ShardLeaderBroadcaster,

    /// Global shard registry for stable shard metadata.
    shard_registry: Arc<ShardRegistry>,

    /// HashRing-based shard placement.
    shard_placement: Arc<ShardPlacement>,

    /// Migration coordinator (optional, lazily initialized).
    migration_coordinator: RwLock<Option<Arc<ShardMigrationCoordinator>>>,

    /// Migration orchestrator for end-to-end migration management (optional).
    migration_orchestrator: RwLock<Option<Arc<MigrationOrchestrator>>>,

    /// Proposer that answers migration proposals forwarded by other nodes.
    rpc_migration_proposer: RwLock<Option<Arc<RpcMigrationRaftProposer>>>,

    /// Raft-native migration coordinator for shard-level rebalancing.
    raft_migration_coordinator: RwLock<Option<Arc<RaftMigrationCoordinator>>>,

    /// Node addresses for migration (node_id -> address).
    node_addresses: Arc<RwLock<HashMap<NodeId, SocketAddr>>>,

    /// Storage manager for per-shard persistence (optional).
    storage_manager: RwLock<Option<Arc<ShardStorageManager>>>,

    /// Last recovery stats (if recovery was performed).
    last_recovery_stats: RwLock<Option<RecoveryStats>>,

    /// Shard forwarder for cross-node request forwarding.
    shard_forwarder: Arc<ShardForwarder>,

    /// Whether shard forwarding is enabled.
    forwarding_enabled: bool,

    /// Per-shard Raft manager (Phase 2, optional).
    /// Manages all ShardRaftNodes when per_shard_raft_enabled is true.
    shard_raft_manager: Arc<RwLock<Option<Arc<ShardRaftManager>>>>,

    /// Shard transport multiplexer for per-shard Raft messages (Phase 2).
    shard_transport: RwLock<Option<Arc<ShardTransportMultiplexer>>>,

    /// This node's Raft address for per-shard Raft.
    local_raft_addr: String,

    /// Node message router for shared connection pool (optional, injected).
    /// When set, per-shard Raft uses this router instead of creating its own transport.
    node_router: RwLock<Option<Arc<NodeMessageRouter>>>,

    // ==================== Slot-Based Routing Fields ====================
    /// Slot table for slot-based routing (optional, enabled via enable_slot_routing).
    slot_table: RwLock<Option<Arc<SlotTable>>>,

    /// Slot control plane for shard lifecycle management (optional).
    slot_control_plane: RwLock<Option<Arc<SlotControlPlane>>>,

    /// Slot migrator for background data migration (optional).
    slot_migrator: RwLock<Option<Arc<SlotMigrator>>>,

    /// Request ID counter for RPC messages.
    next_request_id: AtomicU64,

    /// Shard creation broadcasts waiting for a peer's ack, by request ID.
    pending_creation_acks:
        parking_lot::Mutex<HashMap<u64, tokio::sync::oneshot::Sender<ShardCreationAck>>>,

    /// Held while a topology change from another node is applied, so that these
    /// changes do not overtake each other.
    topology_lock: tokio::sync::Mutex<()>,

    /// Whether `run_topology_sync` has been started.
    topology_sync_started: AtomicBool,
}

impl MultiRaftCoordinator {
    /// Create a new Multi-Raft coordinator.
    pub fn new(node_id: NodeId, config: MultiRaftConfig, metrics: Arc<CacheMetrics>) -> Self {
        Self::new_with_addr(node_id, config, metrics, "127.0.0.1:9000".to_string())
    }

    /// Create a new Multi-Raft coordinator with a specific Raft address.
    pub fn new_with_addr(
        node_id: NodeId,
        config: MultiRaftConfig,
        metrics: Arc<CacheMetrics>,
        local_raft_addr: String,
    ) -> Self {
        let router_config = RouterConfig::new(config.num_shards);
        let router = Arc::new(ShardRouter::new(router_config));
        let leader_tracker = Arc::new(ShardLeaderTracker::new(node_id));
        let leader_broadcaster = ShardLeaderBroadcaster::new(config.leader_broadcast_debounce);

        // Create shard registry for stable shard metadata
        let shard_registry = Arc::new(ShardRegistry::new(config.num_shards));

        // Create shard placement with HashRing
        // Use >= 256 vnodes per node to prevent data skew in distribution
        let placement_config = PlacementConfig::new(config.replica_factor).with_vnodes(256);
        let shard_placement = Arc::new(ShardPlacement::new(config.num_shards, placement_config));

        // Create shard forwarder for cross-node request forwarding
        let shard_forwarder = Arc::new(ShardForwarder::new(
            node_id,
            ShardForwardingConfig::default(),
        ));

        Self {
            node_id,
            config,
            state: RwLock::new(CoordinatorState::Initializing),
            router,
            shard_configs: RwLock::new(HashMap::new()),
            metrics,
            operations_total: AtomicU64::new(0),
            start_time: Instant::now(),
            running: AtomicBool::new(false),
            leader_tracker,
            leader_broadcaster,
            shard_registry,
            shard_placement,
            migration_coordinator: RwLock::new(None),
            migration_orchestrator: RwLock::new(None),
            rpc_migration_proposer: RwLock::new(None),
            raft_migration_coordinator: RwLock::new(None),
            node_addresses: Arc::new(RwLock::new(HashMap::new())),
            storage_manager: RwLock::new(None),
            last_recovery_stats: RwLock::new(None),
            shard_forwarder,
            forwarding_enabled: true,
            shard_raft_manager: Arc::new(RwLock::new(None)),
            shard_transport: RwLock::new(None),
            local_raft_addr,
            node_router: RwLock::new(None),
            slot_table: RwLock::new(None),
            slot_control_plane: RwLock::new(None),
            slot_migrator: RwLock::new(None),
            next_request_id: AtomicU64::new(first_request_id()),
            pending_creation_acks: parking_lot::Mutex::new(HashMap::new()),
            topology_lock: tokio::sync::Mutex::new(()),
            topology_sync_started: AtomicBool::new(false),
        }
    }

    /// Create a coordinator with a custom broadcaster debounce interval.
    pub fn with_broadcaster_debounce(
        node_id: NodeId,
        config: MultiRaftConfig,
        metrics: Arc<CacheMetrics>,
        debounce: Duration,
    ) -> Self {
        let config = MultiRaftConfig {
            leader_broadcast_debounce: debounce,
            ..config
        };
        Self::new(node_id, config, metrics)
    }

    /// Initialize the coordinator and create shards.
    pub async fn init(&self) -> Result<()> {
        if self.config.auto_init_shards {
            self.create_all_shards().await?;
        }

        *self.state.write() = CoordinatorState::Running;
        self.running.store(true, Ordering::Relaxed);

        // Start the shard forwarder cleanup loop to prevent memory leaks
        self.shard_forwarder.start_cleanup_loop();

        tracing::info!(
            node_id = self.node_id,
            num_shards = self.config.num_shards,
            "Multi-Raft coordinator initialized"
        );

        Ok(())
    }

    /// Create all shards based on configuration.
    pub async fn create_all_shards(&self) -> Result<()> {
        for shard_id in 0..self.config.num_shards {
            self.create_shard(shard_id).await?;
        }

        Ok(())
    }

    /// Build the configuration for a shard.
    fn shard_config(&self, shard_id: ShardId) -> ShardConfig {
        ShardConfig {
            default_ttl: self.config.default_ttl,
            default_tti: self.config.default_tti,
            ..ShardConfig::new(shard_id, self.config.num_shards)
                .with_replicas(self.config.replica_factor)
                .with_max_capacity(self.config.shard_capacity)
        }
    }

    /// Create a single shard.
    ///
    /// # Concurrency Safety
    ///
    /// Holds `shard_configs` write lock for the entire operation to prevent
    /// TOCTOU race condition where two threads could both pass the existence
    /// check and try to create the same shard.
    #[allow(clippy::await_holding_lock)]
    pub async fn create_shard(&self, shard_id: ShardId) -> Result<Arc<Shard>> {
        // CRITICAL: Acquire write lock FIRST and hold it for the entire operation
        // to prevent TOCTOU race between checking existence and inserting.
        let mut shard_configs_guard = self.shard_configs.write();

        // Check if shard already exists (both in router and our config)
        if self.router.get_shard(shard_id).is_some() || shard_configs_guard.contains_key(&shard_id)
        {
            return Err(Error::ShardAlreadyExists(shard_id));
        }

        // Create shard config
        let shard_config = self.shard_config(shard_id);

        // Reserve the slot before any async operations
        shard_configs_guard.insert(shard_id, shard_config.clone());

        // Drop the lock before async operation to avoid holding across await
        drop(shard_configs_guard);

        // Helper to rollback on failure - removes config entry
        let rollback = || {
            self.shard_configs.write().remove(&shard_id);
        };

        // Create the shard (this is async and might fail)
        let shard = match Shard::new(shard_config.clone()).await {
            Ok(s) => Arc::new(s),
            Err(e) => {
                rollback();
                return Err(e);
            }
        };

        // Set shard state to active
        shard.set_state(ShardState::Active);

        // If per-shard Raft was requested, fail the entire operation rather than
        // silently falling back. The caller can decide to retry.
        if let Err(e) = self.set_up_shard_leadership(&shard).await {
            rollback();
            return Err(e);
        }

        // Register with router
        self.router.register_shard(shard.clone());

        // Register with storage manager if enabled
        if let Some(storage_manager) = self.storage_manager.read().as_ref() {
            storage_manager.register_shard(&shard_config);
        }

        tracing::debug!(
            shard_id = shard_id,
            raft_enabled = shard.is_raft_enabled(),
            "Created shard"
        );

        Ok(shard)
    }

    /// Create the shard's Raft node if per-shard Raft is enabled, and set the
    /// initial leader.
    async fn set_up_shard_leadership(&self, shard: &Arc<Shard>) -> Result<()> {
        let shard_id = shard.id();
        let Some(manager) = self.shard_raft_manager() else {
            // In Phase 1 (no per-shard Raft), the local node is the leader for its own shards
            shard.set_leader(Some(self.node_id));
            shard.set_is_leader(true);
            return Ok(());
        };

        // The known nodes, always including this one
        let mut peers = self.get_known_peers();
        peers.push(self.node_id);

        let shard_raft_node = manager
            .create_shard(shard_id, peers, shard.storage().clone())
            .await
            .map_err(|e| {
                tracing::error!(shard_id, error = %e, "Failed to create per-shard Raft node");
                Error::Internal(format!(
                    "Failed to create per-shard Raft node for shard {}: {}",
                    shard_id, e
                ))
            })?;
        shard.set_raft_node(shard_raft_node);

        // In Phase 2, leadership is determined by Raft consensus
        // Initially no leader until election completes
        shard.set_leader(None);
        shard.set_is_leader(false);
        tracing::info!(
            shard_id,
            node_id = self.node_id,
            "Created per-shard Raft node"
        );
        Ok(())
    }

    /// Remove a shard.
    pub async fn remove_shard(&self, shard_id: ShardId) -> Result<()> {
        let shard = self
            .router
            .unregister_shard(shard_id)
            .ok_or(Error::ShardNotFound(shard_id))?;

        shard.set_state(ShardState::Stopped);
        self.shard_configs.write().remove(&shard_id);

        // Unregister from storage manager if enabled
        if let Some(storage_manager) = self.storage_manager.read().as_ref() {
            storage_manager.unregister_shard(shard_id);
            // Otherwise the shard would come back with the next recovery
            storage_manager.remove_shard_metadata(shard_id)?;
        }

        // Stop its Raft node, which would go on taking part in the group
        if let Some(manager) = self.shard_raft_manager() {
            match manager.remove_shard(shard_id).await {
                Ok(()) | Err(Error::ShardNotFound(_)) => {}
                Err(e) => return Err(e),
            }
        }

        tracing::info!(shard_id = shard_id, "Removed shard");

        Ok(())
    }

    /// Remove a shard that has not been given any slots.
    fn discard_unused_shard(&self, shard_id: ShardId) {
        self.router.unregister_shard(shard_id);
        self.shard_configs.write().remove(&shard_id);
        if let Some(storage_manager) = self.storage_manager.read().as_ref() {
            storage_manager.unregister_shard(shard_id);
        }

        let runtime = tokio::runtime::Handle::try_current();
        if let (Some(manager), Ok(runtime)) = (self.shard_raft_manager(), runtime) {
            runtime.spawn(async move {
                if let Err(e) = manager.remove_shard(shard_id).await {
                    tracing::warn!(shard_id, error = %e, "Failed to remove unused shard");
                }
            });
        }
    }

    /// Get the current state.
    pub fn state(&self) -> CoordinatorState {
        *self.state.read()
    }

    /// Check if the coordinator is running.
    pub fn is_running(&self) -> bool {
        self.running.load(Ordering::Relaxed)
    }

    /// Get a value from the cache.
    ///
    /// If the shard is not local but the leader is known on another node,
    /// the request is automatically forwarded.
    ///
    /// When slot-based routing is enabled, uses the slot table to determine
    /// the correct shard, which supports dynamic shard changes.
    ///
    /// During migration, if data isn't found in the new owner, falls back to
    /// the old owner (source shard) to maintain read availability.
    ///
    /// With per-shard Raft, `ShardRaftConfig::read_mode` decides which replica may
    /// answer.
    pub async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        if self.is_per_shard_raft_enabled() {
            let asks_leader = match self.config.shard_raft_config.read_mode {
                ShardReadMode::Local => false,
                ShardReadMode::Linearizable => true,
                // Nor may the leader answer alone while the slot is migrating, or if
                // it knows that the slot has moved
                ShardReadMode::LeaderOnly => {
                    let (shard_id, migrating_from) = self.route_write(key);
                    migrating_from.is_some()
                        || !self.get_shard(shard_id).is_some_and(|shard| {
                            shard.is_raft_leader()
                                && shard.storage().slot_released_at(key).is_none()
                        })
                }
            };
            if asks_leader {
                return self.consistent_get(key).await;
            }
        }

        self.operations_total.fetch_add(1, Ordering::Relaxed);

        let start = Instant::now();

        // Use slot-based routing if enabled
        let route_info = self.slot_table.read().as_ref().map(|t| t.route(key));

        // Route to the correct shard
        let result = if let Some(route) = route_info {
            // Slot-based routing: get from the new owner first. Read directly from
            // storage, because an inactive shard (e.g., being removed) still has data.
            let StoredRead {
                value,
                slot_moved,
                is_leftover,
            } = match self.router.get_shard(route.shard_id) {
                Some(shard) => shard.storage().read(key).await,
                None => StoredRead::default(),
            };

            // If slot is migrating and value not found, try the source shard. Also if
            // the owner has only got the slot back and its value may be an old one.
            if value.is_none() || is_leftover || slot_moved.is_some() {
                // First try the immediate source shard. Once the slot is imported,
                // the new owner has all data and a miss there is a real miss.
                let source_shard = route
                    .state
                    .source_shard()
                    .filter(|_| route.state.is_migrating());
                if let Some(source_shard_id) = source_shard {
                    if source_shard_id != route.shard_id {
                        // Try reading from source shard (data might not have migrated yet)
                        if let Some(source_shard) = self.router.get_shard(source_shard_id) {
                            // Read directly from storage to bypass active check
                            let storage = source_shard.storage();
                            let source_value = storage.get(key).await;
                            if source_value.is_some() {
                                self.metrics.record_get(true, start.elapsed());
                                return Ok(source_value);
                            }
                        }

                        // It may have moved between the two reads
                        if let Some(shard) = self.router.get_shard(route.shard_id) {
                            let moved_value = shard.storage().get(key).await;
                            if moved_value.is_some() {
                                self.metrics.record_get(true, start.elapsed());
                                return Ok(moved_value);
                            }
                        }
                    }
                }
            }

            if value.is_none() {
                // Second fallback: search ALL inactive shards for the data.
                // This handles two-hop migrations where data was at shard A,
                // A was removed (data should go to B), B was removed (should go to C),
                // but migration didn't complete. The source_shard only tracks the
                // immediate predecessor, not the original data location.
                for shard in self.router.all_shards() {
                    if shard.id() != route.shard_id && !shard.is_active() {
                        let storage = shard.storage();
                        let fallback_value = storage.get(key).await;
                        if fallback_value.is_some() {
                            tracing::debug!(
                                key = ?String::from_utf8_lossy(key),
                                found_on_shard = shard.id(),
                                expected_source = ?route.state.source_shard(),
                                "Found data on unexpected shard during two-hop fallback"
                            );
                            self.metrics.record_get(true, start.elapsed());
                            return Ok(fallback_value);
                        }
                    }
                }

                // Third fallback: forward to shard leader if this node isn't the leader.
                // This handles the case where data exists on the leader but hasn't
                // replicated to this follower yet (Raft replication visibility issue).
                if self.forwarding_enabled {
                    let shard_id = route.shard_id;
                    // Check if this node is the leader for this shard
                    let is_local_leader = self
                        .shard_raft_manager
                        .read()
                        .as_ref()
                        .and_then(|m| m.get_shard(shard_id))
                        .map(|n| n.is_leader())
                        .unwrap_or(true); // Assume leader if no Raft manager

                    // Get the actual leader
                    let leader_node = self
                        .shard_raft_manager
                        .read()
                        .as_ref()
                        .and_then(|m| m.get_shard(shard_id))
                        .and_then(|n| n.leader_id())
                        .or_else(|| self.leader_tracker.get_leader(shard_id));

                    if !is_local_leader {
                        if let Some(leader_node) = leader_node {
                            if leader_node != self.node_id {
                                // Forward to the leader node
                                let command = CacheCommand::get(key.to_vec());
                                match self.forward_to_node(leader_node, shard_id, command).await {
                                    Ok(forward_result) => {
                                        if forward_result.value.is_some() {
                                            self.metrics.record_get(true, start.elapsed());
                                            return Ok(forward_result.value);
                                        }
                                    }
                                    Err(e) => {
                                        tracing::debug!(
                                            shard_id,
                                            leader_node,
                                            error = %e,
                                            "Leader forward failed for GET (follower read)"
                                        );
                                    }
                                }
                            }
                        }
                    }
                }
            }

            Ok(value)
        } else {
            // Fall back to hash-based routing
            self.router.get(key).await
        };

        // If successful or error other than ShardNotFound, return directly
        match &result {
            Ok(_) => {
                let hit = result.as_ref().map(|r| r.is_some()).unwrap_or(false);
                self.metrics.record_get(hit, start.elapsed());
                result
            }
            Err(Error::ShardNotFound(shard_id)) if self.forwarding_enabled => {
                // Check if we know the shard leader on another node
                if let Some(leader_node) = self.leader_tracker.get_leader(*shard_id) {
                    if leader_node != self.node_id {
                        // Forward to the leader node
                        let command = CacheCommand::get(key.to_vec());
                        match self
                            .forward_to_leader(*shard_id, Some(leader_node), command)
                            .await
                        {
                            Ok(value) => {
                                self.metrics.record_get(value.is_some(), start.elapsed());
                                return Ok(value);
                            }
                            Err(e) => {
                                tracing::warn!(
                                    shard_id = *shard_id,
                                    leader_node = leader_node,
                                    error = %e,
                                    "Shard forward failed for GET"
                                );
                                self.metrics.record_get(false, start.elapsed());
                                return Err(e);
                            }
                        }
                    }
                }
                // No leader known or we are the leader - return original error
                self.metrics.record_get(false, start.elapsed());
                Err(Error::ShardLeaderUnknown(*shard_id))
            }
            Err(_) => {
                self.metrics.record_get(false, start.elapsed());
                result
            }
        }
    }

    /// Wait for a key to be visible in local storage after a forwarded write.
    ///
    /// Returns true if the key became visible within the timeout, false otherwise.
    /// This is used to ensure read-your-writes consistency after forwarding a write
    /// to the shard leader.
    ///
    /// Uses exponential backoff to balance responsiveness with CPU efficiency:
    /// - Starts at 1ms for quick responses when Raft replication is fast
    /// - Doubles each iteration up to 50ms cap to reduce polling overhead
    ///
    /// # Read-Your-Writes Consistency
    ///
    /// When `expected_value_hash` is provided, this method checks that the specific
    /// value has been replicated (not just that any value exists for the key).
    /// This prevents false positives when overwriting existing keys.
    async fn wait_for_local_visibility(
        &self,
        shard_id: ShardId,
        key: &Bytes,
        expected_value_hash: Option<u64>,
        timeout: Duration,
    ) -> bool {
        let start = Instant::now();
        // Exponential backoff: 1ms, 2ms, 4ms, 8ms, 16ms, 32ms, 50ms (capped)
        let mut sleep_ms = 1u64;
        const MAX_SLEEP_MS: u64 = 50;

        while start.elapsed() < timeout {
            if let Some(shard) = self.router.get_shard(shard_id) {
                if let Some(stored_value) = shard.storage().get(key).await {
                    // If we have an expected hash, verify it matches
                    if let Some(expected_hash) = expected_value_hash {
                        let actual_hash = Self::hash_value(&stored_value);
                        if actual_hash == expected_hash {
                            return true;
                        }
                        // Value exists but hash doesn't match - old value, keep waiting
                    } else {
                        // No hash check requested, key existence is sufficient
                        return true;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(sleep_ms)).await;
            sleep_ms = (sleep_ms * 2).min(MAX_SLEEP_MS);
        }
        false
    }

    /// Compute a hash of a value for read-your-writes verification.
    #[inline]
    fn hash_value(value: &[u8]) -> u64 {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        value.hash(&mut hasher);
        hasher.finish()
    }

    /// Put a value in the cache.
    ///
    /// If the shard is not local but the leader is known on another node,
    /// the request is automatically forwarded.
    ///
    /// In Phase 2 (per-shard Raft), if the local node is not the shard leader,
    /// the request is forwarded to the leader.
    pub async fn put(&self, key: impl Into<Bytes>, value: impl Into<Bytes>) -> Result<()> {
        let (key, value) = (key.into(), value.into());
        self.put_command(&key, CacheCommand::put(key.to_vec(), value.to_vec()))
            .await
    }

    /// Put a value with TTL.
    ///
    /// If the shard is not local but the leader is known on another node,
    /// the request is automatically forwarded.
    pub async fn put_with_ttl(
        &self,
        key: impl Into<Bytes>,
        value: impl Into<Bytes>,
        ttl: Duration,
    ) -> Result<()> {
        let (key, value) = (key.into(), value.into());
        self.put_command(
            &key,
            CacheCommand::put_with_ttl(key.to_vec(), value.to_vec(), ttl),
        )
        .await
    }

    /// Run a Put command on the shard that owns the key.
    async fn put_command(&self, key: &Bytes, command: CacheCommand) -> Result<()> {
        self.operations_total.fetch_add(1, Ordering::Relaxed);
        let start = Instant::now();

        let deadline = start + SLOT_MOVED_TIMEOUT;
        let (mut shard_id, mut migrating_from) = self.route_write(key);
        let result = loop {
            if let Err(e) = self.release_migration_source(key).await {
                if Instant::now() >= deadline {
                    break Err(e);
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
                (shard_id, migrating_from) = self.route_write(key);
                continue;
            }
            match self.write_to_shard(shard_id, &command).await {
                Err(Error::SlotMoved { epoch }) if Instant::now() < deadline => {
                    self.find_moved_slot(key, shard_id, epoch).await;
                    (shard_id, migrating_from) = self.route_write(key);
                    continue;
                }
                Err(e) => break Err(e),
                Ok(()) => {}
            }

            // If the slot was given to another shard in the meantime, its migration
            // may have missed this write
            let (new_shard_id, new_migrating_from) = self.route_write(key);
            migrating_from = new_migrating_from;
            if new_shard_id == shard_id {
                break Ok(());
            }
            shard_id = new_shard_id;
        };
        self.metrics.record_put(result.is_ok(), start.elapsed());
        result?;

        if let Some(source_shard) = migrating_from {
            // The source still holds the old value. Remove it, so that reads which
            // fall back to the source do not find it. This may arrive late, when the
            // source owns the slot again. Then it has no effect.
            let delete = CacheCommand::DeleteReleased {
                key: key.to_vec(),
                epoch: self.get_slot_table_epoch(),
            };
            if let Err(e) = self.delete_old_copy(source_shard, &delete).await {
                tracing::warn!(
                    source_shard,
                    shard_id,
                    error = %e,
                    "Failed to remove overwritten key from migration source"
                );
            }
        }
        Ok(())
    }

    /// Delete a key from the cache.
    ///
    /// If the shard is not local but the leader is known on another node,
    /// the request is automatically forwarded.
    pub async fn delete(&self, key: &[u8]) -> Result<()> {
        self.operations_total.fetch_add(1, Ordering::Relaxed);
        let start = Instant::now();

        let command = CacheCommand::delete(key.to_vec());
        let deadline = start + SLOT_MOVED_TIMEOUT;
        let mut result = Ok(());
        let (mut shard_id, mut migrating_from) = self.route_write(key);
        loop {
            if let Err(e) = self.release_migration_source(key).await {
                // The delete below reaches the source as well, or fails
                tracing::debug!(error = %e, "Failed to release migrating slot");
            }

            // Reads fall back to shards that are migrating away, so the key has to
            // go there too. Do that first: once it is gone from the source, the
            // migration cannot read it any more. A copy that is already on its way
            // is taken back before the migration completes.
            let old_copies = self
                .router
                .all_shards()
                .into_iter()
                .filter(|shard| !shard.is_active() && shard.storage().contains(key))
                .map(|shard| shard.id())
                .chain(migrating_from)
                .filter(|id| *id != shard_id)
                .collect::<HashSet<ShardId>>();
            for shard_id in old_copies {
                result = result.and(self.delete_old_copy(shard_id, &command).await);
            }
            match self.write_to_shard(shard_id, &command).await {
                Err(Error::SlotMoved { epoch }) if Instant::now() < deadline => {
                    self.find_moved_slot(key, shard_id, epoch).await;
                    (shard_id, migrating_from) = self.route_write(key);
                    continue;
                }
                deleted => result = result.and(deleted),
            }

            // Delete it from the new owner as well if the slot was given to another
            // shard in the meantime
            let (new_shard_id, new_migrating_from) = self.route_write(key);
            if new_shard_id == shard_id || result.is_err() {
                break;
            }
            (shard_id, migrating_from) = (new_shard_id, new_migrating_from);
        }

        self.metrics.record_delete(start.elapsed());
        result
    }

    /// Delete a key from a shard that does not own it any more.
    async fn delete_old_copy(&self, shard_id: ShardId, command: &CacheCommand) -> Result<()> {
        match self.write_to_shard(shard_id, command).await {
            // It says that it does not own the key, and has deleted it
            Err(Error::SlotMoved { .. }) => Ok(()),
            result => result,
        }
    }

    /// Make the shard a key's slot is migrating from turn away nodes that have not
    /// heard of the move yet.
    ///
    /// Do this before the new owner takes a write. If those nodes could still write
    /// the key to the old shard afterwards, the migration could not tell which of the
    /// two writes is newer. Nor could it if the slot went back to the old shard, whose
    /// log would not say that it had been away. So the new owner must not take the write
    /// if this fails.
    async fn release_migration_source(&self, key: &[u8]) -> Result<()> {
        if !self.is_per_shard_raft_enabled() {
            return Ok(()); // No other node uses the shards
        }
        let Some(route) = self.route_key_with_slot(key) else {
            return Ok(());
        };
        let Some(source_shard) = Self::migration_source(&route) else {
            return Ok(());
        };
        if let Some(shard) = self.router.get_shard(source_shard) {
            let released_at = shard.storage().slot_released_at(key);
            if released_at.is_some_and(|epoch| epoch < route.epoch.value()) {
                // It may have got the slot back since. This replica need not know that
                // yet if it is behind the leader.
                if let Some(raft_node) = shard.raft_node() {
                    raft_node.raft_node().catch_up_with_leader().await?;
                }
            }
            if shard.storage().slot_released_at(key).is_some() {
                return Ok(());
            }
        }

        let command = CacheCommand::ReleaseSlot(self.handover(&route));
        self.write_to_shard(source_shard, &command).await
    }

    /// Describe who owns a slot according to its route.
    fn handover(&self, route: &super::slot_table::RouteResult) -> SlotHandover {
        SlotHandover {
            slot_id: route.slot_id,
            total_slots: self.config.total_slots as u16,
            epoch: route.epoch.value(),
        }
    }

    /// Make this node forget all topology changes since a snapshot.
    #[cfg(test)]
    pub(crate) fn forget_topology_changes_since(&self, old: super::slot_table::SlotTableSnapshot) {
        *self.slot_table.write() = Some(Arc::new(SlotTable::from_snapshot(old)));
    }

    /// Bring the route of a key up to date after its shard said that it has given
    /// the slot away at `moved_epoch`.
    async fn find_moved_slot(&self, key: &[u8], shard_id: ShardId, moved_epoch: u64) {
        let Some(route) = self.route_key_with_slot(key) else {
            return;
        };
        if route.shard_id != shard_id {
            return;
        }

        let epoch = route.epoch.value();
        if epoch > moved_epoch {
            // The slot has come back since. The shard's log does not know that yet.
            let command = CacheCommand::AcquireSlot(self.handover(&route));
            match self.write_to_shard(shard_id, &command).await {
                Ok(()) => return,
                Err(e) => tracing::debug!(shard_id, error = %e, "Failed to acquire slot"),
            }
        } else {
            let _topology_guard = self.topology_lock.lock().await;
            if self.get_slot_table_epoch() <= epoch {
                self.sync_with_newest_peer(moved_epoch).await;
            }
            if self.route_write(key).0 != shard_id {
                return;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    /// Clear all entries of a shard on every replica.
    pub async fn clear_shard(&self, shard_id: ShardId) -> Result<()> {
        self.write_to_shard(shard_id, &CacheCommand::clear()).await
    }

    /// Find the shard that takes writes for a key.
    ///
    /// Also returns the shard the key's slot is still being migrated from.
    fn route_write(&self, key: &[u8]) -> (ShardId, Option<ShardId>) {
        let Some(route) = self.route_key_with_slot(key) else {
            return (self.router.shard_for_key(key), None);
        };
        (route.shard_id, Self::migration_source(&route))
    }

    /// The shard that a slot is still being migrated from.
    fn migration_source(route: &super::slot_table::RouteResult) -> Option<ShardId> {
        match route.state {
            SlotState::Migrating { from, .. } if from != route.shard_id => Some(from),
            _ => None,
        }
    }

    /// Find the node that leads a shard, if it is known.
    fn known_shard_leader(&self, shard_id: ShardId) -> Option<NodeId> {
        self.leader_tracker.get_leader(shard_id).or_else(|| {
            self.shard_raft_manager
                .read()
                .as_ref()
                .and_then(|m| m.get_shard(shard_id))
                .and_then(|n| n.leader_id())
        })
    }

    /// Forward a command to the leader of a shard on another node.
    async fn forward_to_leader(
        &self,
        shard_id: ShardId,
        leader_hint: Option<NodeId>,
        command: CacheCommand,
    ) -> Result<Option<Bytes>> {
        let result = self.send_to_leader(shard_id, leader_hint, command).await?;
        match result.slot_moved {
            Some(epoch) => Err(Error::SlotMoved { epoch }),
            None => Self::forwarded_value(result),
        }
    }

    /// Get the value a leader has returned, unless the command has failed there.
    fn forwarded_value(result: ForwardResult) -> Result<Option<Bytes>> {
        if result.success {
            Ok(result.value)
        } else {
            Err(Error::RemoteError(
                result.error.unwrap_or_else(|| "unknown error".into()),
            ))
        }
    }

    /// Send a command to the leader of a shard on another node.
    async fn send_to_leader(
        &self,
        shard_id: ShardId,
        leader_hint: Option<NodeId>,
        command: CacheCommand,
    ) -> Result<ForwardResult> {
        let leader_node = leader_hint
            .or_else(|| self.known_shard_leader(shard_id))
            .filter(|leader| *leader != self.node_id)
            .ok_or(Error::ShardLeaderUnknown(shard_id))?;

        tracing::debug!(
            node_id = self.node_id,
            shard_id,
            leader_node,
            "Forwarding to shard leader"
        );

        self.forward_to_node(leader_node, shard_id, command)
            .await
            .map_err(|e| {
                tracing::warn!(shard_id, leader_node, error = %e, "Shard forward failed");
                e
            })
    }

    /// Send a command to another node and record the outcome.
    async fn forward_to_node(
        &self,
        node: NodeId,
        shard_id: ShardId,
        command: CacheCommand,
    ) -> Result<ForwardResult> {
        let start = Instant::now();
        let result = self
            .shard_forwarder
            .forward_to_node(node, shard_id, command)
            .await;
        // A moved slot is not a failure, the caller tries the new shard
        let success = matches!(&result, Ok(r) if r.success || r.slot_moved.is_some());
        let timeout = matches!(&result, Err(Error::Timeout));
        self.metrics
            .record_forward(success, timeout, start.elapsed());
        result
    }

    /// Run a write command on a shard, forwarding it to the leader if needed.
    async fn write_to_shard(&self, shard_id: ShardId, command: &CacheCommand) -> Result<()> {
        let shard = self.router.get_shard(shard_id);
        let leader_hint = match &shard {
            Some(shard) => match shard.execute_write(command.clone()).await {
                Err(Error::Raft(RaftError::NotLeader { leader })) if self.forwarding_enabled => {
                    leader
                }
                result => return result,
            },
            None if self.forwarding_enabled => None,
            None => return Err(Error::ShardNotFound(shard_id)),
        };

        self.forward_to_leader(shard_id, leader_hint, command.clone())
            .await?;

        // Wait for replication to local storage (max 1 second). This ensures
        // read-your-writes consistency for the calling node.
        if let (CacheCommand::Put { key, value, .. }, Some(_)) = (command, &shard) {
            let key = Bytes::copy_from_slice(key);
            let value_hash = Self::hash_value(value);
            let _ = self
                .wait_for_local_visibility(shard_id, &key, Some(value_hash), Duration::from_secs(1))
                .await;
        }
        Ok(())
    }

    /// Get a value with linearizable consistency.
    ///
    /// The shard's leader confirms its leadership with a quorum before reading.
    /// If this node is not the leader, the read is forwarded.
    pub async fn consistent_get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.operations_total.fetch_add(1, Ordering::Relaxed);
        let start = Instant::now();

        let deadline = start + SLOT_MOVED_TIMEOUT;
        let result = loop {
            let (shard_id, migrating_from) = self.route_write(key);
            let mut result = self.consistent_get_from_owner(shard_id, key).await;

            // The key, or its latest value, may not have been copied to its new shard
            // yet. That the old one has released the slot does not mean that it has been.
            let is_copied = |read: &StoredRead| read.value.is_some() && !read.is_leftover;
            if let (Ok(read), Some(source_shard)) = (&result, migrating_from) {
                if !is_copied(read) {
                    let source = self.consistent_get_from_shard(source_shard, key).await;
                    result = match source {
                        // Or it moved between the two reads
                        Ok(StoredRead { value: None, .. }) => {
                            self.consistent_get_from_owner(shard_id, key).await
                        }
                        source => source,
                    };
                }
            }

            match result {
                Err(Error::SlotMoved { epoch }) if Instant::now() < deadline => {
                    self.find_moved_slot(key, shard_id, epoch).await;
                }
                result => break result.map(|read| read.value),
            }
        };

        let hit = matches!(result, Ok(Some(_)));
        self.metrics.record_get(hit, start.elapsed());
        result
    }

    /// Read a key from the shard that owns it. Fails if the shard says that it does not.
    async fn consistent_get_from_owner(&self, shard_id: ShardId, key: &[u8]) -> Result<StoredRead> {
        let read = self.consistent_get_from_shard(shard_id, key).await?;
        match read.slot_moved {
            Some(epoch) => Err(Error::SlotMoved { epoch }),
            None => Ok(read),
        }
    }

    /// Read a key from a shard.
    async fn consistent_get_from_shard(&self, shard_id: ShardId, key: &[u8]) -> Result<StoredRead> {
        let leader_hint = match self.router.get_shard(shard_id) {
            Some(shard) => match shard.consistent_get(key).await {
                Ok(read) => return Ok(read),
                Err(Error::Raft(RaftError::NotLeader { leader })) if self.forwarding_enabled => {
                    leader
                }
                Err(e) => return Err(e),
            },
            None if self.forwarding_enabled => None,
            None => return Err(Error::ShardNotFound(shard_id)),
        };
        let result = self
            .send_to_leader(shard_id, leader_hint, CacheCommand::get(key.to_vec()))
            .await?;
        match result.slot_moved {
            Some(epoch) if !result.success => Err(Error::SlotMoved { epoch }),
            slot_moved => Ok(StoredRead {
                slot_moved,
                is_leftover: result.is_leftover,
                value: Self::forwarded_value(result)?,
            }),
        }
    }

    /// Check if a key exists in local storage.
    pub fn contains(&self, key: &[u8]) -> bool {
        let (shard_id, migrating_from) = self.route_write(key);
        std::iter::once(shard_id)
            .chain(migrating_from)
            .filter_map(|id| self.router.get_shard(id))
            .any(|shard| shard.storage().contains(key))
    }

    /// Get shard information.
    pub fn shard_info(&self) -> Vec<ShardInfo> {
        self.router.shard_info()
    }

    /// Get a specific shard.
    pub fn get_shard(&self, shard_id: ShardId) -> Option<Arc<Shard>> {
        self.router.get_shard(shard_id)
    }

    /// Get the shard that owns a key.
    pub fn shard_for_key(&self, key: &[u8]) -> ShardId {
        self.route_write(key).0
    }

    /// Get statistics.
    pub fn stats(&self) -> MultiRaftStats {
        let shards = self.router.all_shards();
        let active_shards = shards.iter().filter(|s| s.is_active()).count() as u32;
        let local_leader_shards = shards.iter().filter(|s| s.is_leader()).count() as u32;

        let elapsed = self.start_time.elapsed().as_secs_f64();
        let ops_total = self.operations_total.load(Ordering::Relaxed);
        let ops_per_sec = if elapsed > 0.0 {
            ops_total as f64 / elapsed
        } else {
            0.0
        };

        MultiRaftStats {
            total_shards: self.config.num_shards,
            active_shards,
            total_entries: self.router.total_entries(),
            total_size_bytes: self.router.total_size(),
            local_leader_shards,
            operations_total: ops_total,
            operations_per_sec: ops_per_sec,
        }
    }

    // ==================== Storage Integration ====================

    /// Enable persistent storage for shards.
    ///
    /// This must be called before `init()` if you want to recover from disk.
    /// Alternatively, call `init_with_recovery()` which enables storage automatically.
    pub fn enable_storage(&self, config: ShardStorageConfig) -> Result<()> {
        let storage_manager = ShardStorageManager::new(config, self.node_id)?;
        *self.storage_manager.write() = Some(Arc::new(storage_manager));
        tracing::info!(node_id = self.node_id, "Shard storage enabled");
        Ok(())
    }

    /// Initialize with recovery from disk.
    ///
    /// This method:
    /// 1. Enables storage persistence
    /// 2. Recovers shards from disk if any exist
    /// 3. Creates new shards if none exist (based on auto_init_shards)
    pub async fn init_with_recovery(&self, storage_config: ShardStorageConfig) -> Result<()> {
        // Enable storage
        let storage_manager = Arc::new(ShardStorageManager::new(storage_config, self.node_id)?);
        *self.storage_manager.write() = Some(storage_manager.clone());

        // Create recovery coordinator
        let recovery_coordinator =
            ShardRecoveryCoordinator::new(self.node_id, storage_manager.clone())
                .with_default_expiration(self.config.default_ttl, self.config.default_tti);

        // Check if we have shards to recover
        if recovery_coordinator.has_shards_to_recover() {
            tracing::info!(
                node_id = self.node_id,
                shard_count = recovery_coordinator.recoverable_shard_ids().len(),
                "Recovering shards from disk"
            );

            // Perform recovery
            let recovered = recovery_coordinator.recover_all().await?;

            // Register recovered shards with the router
            for (shard_id, recovered_shard) in recovered {
                self.set_up_shard_leadership(&recovered_shard.shard).await?;
                self.router.register_shard(recovered_shard.shard.clone());

                // Store config
                let shard_config = self.shard_config(shard_id);

                // Register with storage manager for future snapshots
                storage_manager.register_shard(&shard_config);
                self.shard_configs.write().insert(shard_id, shard_config);
            }

            // Create the shards that were never saved or could not be recovered
            if self.config.auto_init_shards {
                for shard_id in 0..self.config.num_shards {
                    if self.router.get_shard(shard_id).is_none() {
                        self.create_shard(shard_id).await?;
                    }
                }
            }

            // Store recovery stats
            *self.last_recovery_stats.write() = Some(recovery_coordinator.stats());

            let stats = recovery_coordinator.stats();
            tracing::info!(
                shards_recovered = stats.shards_recovered,
                entries_loaded = stats.entries_loaded,
                duration_ms = stats.duration_ms,
                "Shard recovery completed"
            );
        } else if self.config.auto_init_shards {
            // No shards to recover, create new ones
            tracing::info!(
                node_id = self.node_id,
                num_shards = self.config.num_shards,
                "No shards to recover, creating new shards"
            );
            self.create_all_shards().await?;
        }

        *self.state.write() = CoordinatorState::Running;
        self.running.store(true, Ordering::Relaxed);

        // Start the shard forwarder cleanup loop to prevent memory leaks
        self.shard_forwarder.start_cleanup_loop();

        tracing::info!(
            node_id = self.node_id,
            num_shards = self.config.num_shards,
            "Multi-Raft coordinator initialized with storage"
        );

        Ok(())
    }

    /// Get the storage manager if enabled.
    pub fn storage_manager(&self) -> Option<Arc<ShardStorageManager>> {
        self.storage_manager.read().clone()
    }

    /// Get the last recovery statistics.
    pub fn last_recovery_stats(&self) -> Option<RecoveryStats> {
        self.last_recovery_stats.read().clone()
    }

    /// Save the current state of a shard to persistent storage.
    pub fn save_shard_state(&self, shard_id: ShardId) -> Result<()> {
        let storage_manager = self.storage_manager.read();
        let Some(storage_manager) = storage_manager.as_ref() else {
            return Err(Error::Internal("Storage not enabled".to_string()));
        };

        let Some(shard) = self.router.get_shard(shard_id) else {
            return Err(Error::ShardNotFound(shard_id));
        };

        let metadata = PersistedShardMetadata {
            shard_id,
            total_shards: self.config.num_shards,
            replicas: self.config.replica_factor,
            max_capacity: self.config.shard_capacity,
            state: shard.state().to_string(),
            leader: shard.raft_leader(),
            members: shard.members(),
            term: shard.raft_term(),
            commit_index: shard.raft_commit_index(),
            applied_index: shard.raft_applied_index(),
            last_snapshot_index: storage_manager.last_snapshot_index(shard_id),
            last_snapshot_term: storage_manager.last_snapshot_term(shard_id),
        };

        storage_manager.save_shard_metadata(metadata)
    }

    /// Save the state of all shards.
    pub fn save_all_shard_states(&self) -> Result<()> {
        // Shards added at runtime have IDs outside 0..num_shards
        for shard_id in self.router.shard_ids() {
            self.save_shard_state(shard_id)?;
        }
        Ok(())
    }

    /// Check if any shard needs a snapshot.
    pub fn check_snapshot_needs(&self) -> Vec<ShardId> {
        let storage_manager = self.storage_manager.read();
        let Some(storage_manager) = storage_manager.as_ref() else {
            return Vec::new();
        };

        let mut shard_ids = self.router.shard_ids();
        shard_ids.retain(|&shard_id| storage_manager.needs_snapshot(shard_id));
        shard_ids
    }

    /// Record that entries were applied to a shard (for snapshot triggering).
    pub fn record_entries_applied(&self, shard_id: ShardId, count: u64) {
        if let Some(storage_manager) = self.storage_manager.read().as_ref() {
            storage_manager.record_entries_applied(shard_id, count);
        }
    }

    // ==================== End Storage Integration ====================

    /// Update the leader for a shard.
    ///
    /// Updates leader_tracker first for consistent ordering with other methods.
    /// This ensures both router and tracker see consistent state.
    pub fn set_shard_leader(&self, shard_id: ShardId, leader: NodeId) {
        // Update leader_tracker first (consistent ordering with set_shard_leader_if_newer
        // and set_local_shard_leader)
        let tracker_current = self.leader_tracker.get_leader(shard_id);
        if tracker_current != Some(leader) {
            self.leader_tracker.set_local_leader(shard_id, leader);
        }

        // Then update router
        self.router.set_shard_leader(shard_id, leader);

        if let Some(shard) = self.router.get_shard(shard_id) {
            shard.set_is_leader(leader == self.node_id);
        }
    }

    /// Update the leader for a shard if the epoch is newer.
    ///
    /// This method handles out-of-order gossip updates by checking epochs.
    /// Returns `true` if the update was applied, `false` if rejected due to stale epoch.
    pub fn set_shard_leader_if_newer(
        &self,
        shard_id: ShardId,
        leader_id: NodeId,
        epoch: u64,
    ) -> bool {
        if self
            .leader_tracker
            .set_leader_if_newer(shard_id, leader_id, epoch)
        {
            // Update the router with the new leader
            self.router.set_shard_leader(shard_id, leader_id);

            if let Some(shard) = self.router.get_shard(shard_id) {
                shard.set_is_leader(leader_id == self.node_id);
            }

            true
        } else {
            false
        }
    }

    /// Set a shard leader for a local leader change.
    ///
    /// Automatically increments the epoch and queues for broadcast.
    /// Returns the new epoch.
    pub fn set_local_shard_leader(&self, shard_id: ShardId, leader_id: NodeId) -> u64 {
        let epoch = self.leader_tracker.set_local_leader(shard_id, leader_id);

        // Update router
        self.router.set_shard_leader(shard_id, leader_id);
        if let Some(shard) = self.router.get_shard(shard_id) {
            shard.set_is_leader(leader_id == self.node_id);
        }

        // Queue for broadcast
        self.leader_broadcaster
            .queue_update(shard_id, leader_id, epoch);

        epoch
    }

    /// Invalidate leadership for all shards where the given node was leader.
    ///
    /// Called when a node fails or leaves the cluster.
    /// Returns the list of invalidated shard IDs.
    pub fn invalidate_leader_for_node(&self, node_id: NodeId) -> Vec<ShardId> {
        let invalidated = self.leader_tracker.invalidate_leader_for_node(node_id);

        // Clear leaders in router
        for shard_id in &invalidated {
            if let Some(shard) = self.router.get_shard(*shard_id) {
                shard.set_leader(None);
                shard.set_is_leader(false);
            }
        }

        // Invalidate only affected shards in router cache, not the entire cache
        // This preserves cached routing for unaffected shards (performance optimization)
        let cache_entries_removed = self.router.invalidate_for_shards(&invalidated);

        tracing::debug!(
            node_id,
            invalidated_shards = invalidated.len(),
            cache_entries_removed,
            "Invalidated leaders and targeted router cache entries for node failure"
        );

        invalidated
    }

    /// Get the current epoch for a shard.
    pub fn get_shard_epoch(&self, shard_id: ShardId) -> Option<u64> {
        self.leader_tracker.get_epoch(shard_id)
    }

    /// Get all leaders for all shards.
    pub fn shard_leaders(&self) -> HashMap<ShardId, Option<NodeId>> {
        // Shards added at runtime have IDs outside 0..num_shards
        (0..self.config.num_shards)
            .chain(self.router.shard_ids())
            .map(|shard_id| (shard_id, self.router.get_shard_leader(shard_id)))
            .collect()
    }

    /// Sync shard leader information from ShardRaftManager to the router.
    ///
    /// This method queries each ShardRaftNode for its current leader and updates
    /// the coordinator's router cache. Call this after shard Raft nodes have had
    /// time to elect leaders.
    ///
    /// Returns the number of shards that have known leaders.
    pub fn sync_shard_leaders_from_raft_manager(&self) -> usize {
        let manager = self.shard_raft_manager.read();
        let Some(manager) = manager.as_ref() else {
            return 0;
        };

        let mut synced = 0;
        for shard_id in manager.shard_ids() {
            if let Some(shard_node) = manager.get_shard(shard_id) {
                if let Some(leader_id) = shard_node.leader_id() {
                    self.set_shard_leader(shard_id, leader_id);
                    synced += 1;
                }
            }
        }

        if synced > 0 {
            tracing::debug!(
                node_id = self.node_id,
                synced,
                total = self.config.num_shards,
                "Synced shard leaders from ShardRaftManager"
            );
        }

        synced
    }

    /// Get the metrics instance.
    pub fn metrics(&self) -> &Arc<CacheMetrics> {
        &self.metrics
    }

    /// Get the shard leader tracker.
    pub fn leader_tracker(&self) -> &ShardLeaderTracker {
        &self.leader_tracker
    }

    /// Get the shard leader broadcaster.
    pub fn leader_broadcaster(&self) -> &ShardLeaderBroadcaster {
        &self.leader_broadcaster
    }

    // ==================== Shard Registry Methods ====================

    /// Get the shard registry.
    pub fn shard_registry(&self) -> &Arc<ShardRegistry> {
        &self.shard_registry
    }

    /// Update shard registry state when a shard becomes active.
    pub fn activate_shard_in_registry(&self, shard_id: ShardId, replicas: Vec<NodeId>) {
        self.shard_registry.set_replicas(shard_id, replicas);
        self.shard_registry
            .set_state(shard_id, ShardLifecycleState::Active);
    }

    /// Update shard registry when a shard enters migration.
    pub fn start_shard_migration_in_registry(&self, shard_id: ShardId) {
        self.shard_registry
            .set_state(shard_id, ShardLifecycleState::Migrating);
    }

    /// Update shard registry when a shard finishes migration.
    pub fn complete_shard_migration_in_registry(
        &self,
        shard_id: ShardId,
        new_replicas: Vec<NodeId>,
    ) {
        self.shard_registry.set_replicas(shard_id, new_replicas);
        self.shard_registry
            .set_state(shard_id, ShardLifecycleState::Active);
    }

    /// Update the primary node in the registry.
    pub fn set_shard_primary_in_registry(
        &self,
        shard_id: ShardId,
        primary: Option<NodeId>,
    ) -> Option<u64> {
        self.shard_registry.set_primary(shard_id, primary)
    }

    /// Handle node failure in the registry.
    pub fn handle_node_failure_in_registry(&self, node_id: NodeId) -> Vec<ShardId> {
        let affected_primaries = self.shard_registry.clear_primary_for_node(node_id);
        let affected_replicas = self.shard_registry.remove_node_from_replicas(node_id);

        // Combine and deduplicate
        let mut all_affected: Vec<ShardId> = affected_primaries;
        for shard_id in affected_replicas {
            if !all_affected.contains(&shard_id) {
                all_affected.push(shard_id);
            }
        }
        all_affected
    }

    // ==================== Shard Placement Methods ====================

    /// Get the shard placement.
    pub fn shard_placement(&self) -> &Arc<ShardPlacement> {
        &self.shard_placement
    }

    /// Add a node to the placement ring.
    ///
    /// This also clears the router cache to ensure routing decisions are
    /// recalculated with the new topology.
    pub fn add_node_to_placement(&self, node_id: NodeId) {
        self.shard_placement.add_node(node_id);

        // Clear router cache immediately after topology change
        // This prevents stale routing to old node assignments
        self.router.clear_cache();

        tracing::info!(
            node_id,
            "Added node to shard placement ring and cleared router cache"
        );
    }

    /// Remove a node from the placement ring.
    ///
    /// Returns the shard movements needed for rebalancing.
    /// Also clears the router cache to ensure routing decisions are recalculated.
    pub fn remove_node_from_placement(
        &self,
        node_id: NodeId,
    ) -> Vec<super::shard_placement::ShardMovement> {
        // Calculate movements before removing the node
        let movements = self.shard_placement.calculate_movements_on_remove(node_id);
        // Actually remove the node
        self.shard_placement.remove_node(node_id);

        // Clear router cache immediately after topology change
        // This prevents stale routing to removed node
        self.router.clear_cache();

        tracing::info!(
            node_id,
            movements = movements.len(),
            "Removed node from shard placement ring and cleared router cache"
        );
        movements
    }

    /// Get the nodes that should host a specific shard.
    pub fn get_shard_nodes(&self, shard_id: ShardId) -> Vec<NodeId> {
        self.shard_placement.get_shard_nodes(shard_id)
    }

    /// Check if the current node should host a shard.
    pub fn should_host_shard(&self, shard_id: ShardId) -> bool {
        self.get_shard_nodes(shard_id).contains(&self.node_id)
    }

    // ==================== Migration Methods ====================

    /// Enable migration support with default configuration.
    pub fn enable_migration(&self) {
        self.enable_migration_with_config(MigrationConfig::default());
    }

    /// Enable migration support with custom configuration.
    pub fn enable_migration_with_config(&self, config: MigrationConfig) {
        let state_store = Arc::new(InMemoryMigrationStore::new());
        let coordinator = ShardMigrationCoordinator::new(self.node_id, config, state_store);
        *self.migration_coordinator.write() = Some(Arc::new(coordinator));
        tracing::info!(node_id = self.node_id, "Migration support enabled");
    }

    /// Get the migration coordinator if enabled.
    pub fn migration_coordinator(&self) -> Option<Arc<ShardMigrationCoordinator>> {
        self.migration_coordinator.read().clone()
    }

    /// Check if migration is enabled.
    pub fn is_migration_enabled(&self) -> bool {
        self.migration_coordinator.read().is_some()
    }

    /// Pause all migrations (kill switch).
    pub fn pause_migrations(&self) {
        if let Some(ref coordinator) = *self.migration_coordinator.read() {
            coordinator.pause();
            tracing::warn!(node_id = self.node_id, "Migrations paused via kill switch");
        }
    }

    /// Resume migrations after pause.
    pub fn resume_migrations(&self) {
        if let Some(ref coordinator) = *self.migration_coordinator.read() {
            coordinator.resume();
            tracing::info!(node_id = self.node_id, "Migrations resumed");
        }
    }

    /// Check if migrations are paused.
    pub fn are_migrations_paused(&self) -> bool {
        self.migration_coordinator
            .read()
            .as_ref()
            .map(|c| c.is_paused())
            .unwrap_or(false)
    }

    /// Get migration stats if migration is enabled.
    pub fn migration_stats(&self) -> Option<super::migration::MigrationStats> {
        self.migration_coordinator
            .read()
            .as_ref()
            .map(|c| c.stats())
    }

    // ==================== Migration Orchestrator Methods ====================

    /// Enable full migration orchestration.
    ///
    /// This enables end-to-end migration management including:
    /// - Routing during migration
    /// - Atomic ownership handover via Raft
    /// - Data transfer coordination
    pub fn enable_orchestration(&self) {
        self.enable_migration();

        let coordinator = self.migration_coordinator.read().clone();
        if let Some(coord) = coordinator {
            let orchestrator = MigrationOrchestrator::new(
                self.node_id,
                coord,
                self.shard_registry.clone(),
                self.shard_placement.clone(),
            );
            *self.migration_orchestrator.write() = Some(Arc::new(orchestrator));
            tracing::info!(node_id = self.node_id, "Migration orchestration enabled");
        }
    }

    /// Enable orchestration with custom migration config.
    pub fn enable_orchestration_with_config(&self, config: MigrationConfig) {
        self.enable_migration_with_config(config);

        let coordinator = self.migration_coordinator.read().clone();
        if let Some(coord) = coordinator {
            let orchestrator = MigrationOrchestrator::new(
                self.node_id,
                coord,
                self.shard_registry.clone(),
                self.shard_placement.clone(),
            );
            *self.migration_orchestrator.write() = Some(Arc::new(orchestrator));
            tracing::info!(
                node_id = self.node_id,
                "Migration orchestration enabled with custom config"
            );
        }
    }

    /// Get the migration orchestrator if enabled.
    pub fn migration_orchestrator(&self) -> Option<Arc<MigrationOrchestrator>> {
        self.migration_orchestrator.read().clone()
    }

    /// Check if orchestration is enabled.
    pub fn is_orchestration_enabled(&self) -> bool {
        self.migration_orchestrator.read().is_some()
    }

    /// Set the Raft proposer for atomic migration commits.
    ///
    /// This must be called after enabling orchestration for migrations
    /// to work properly.
    pub fn set_migration_raft_proposer(&self, proposer: Arc<dyn MigrationRaftProposer>) {
        if let Some(ref orchestrator) = *self.migration_orchestrator.read() {
            orchestrator.set_raft_proposer(proposer);
            tracing::debug!(node_id = self.node_id, "Migration Raft proposer set");
        } else {
            tracing::warn!("Cannot set Raft proposer: orchestration not enabled");
        }
    }

    /// Set the data transporter for migration data transfer.
    ///
    /// This must be called after enabling orchestration for migrations
    /// to work properly.
    pub fn set_migration_data_transporter(&self, transporter: Arc<dyn DataTransporter>) {
        if let Some(ref orchestrator) = *self.migration_orchestrator.read() {
            orchestrator.set_data_transporter(transporter);
            tracing::debug!(node_id = self.node_id, "Migration data transporter set");
        } else {
            tracing::warn!("Cannot set data transporter: orchestration not enabled");
        }
    }

    /// Start a shard migration.
    ///
    /// Returns the migration ID if successful.
    pub async fn start_shard_migration(
        &self,
        movement: ShardMovement,
        strategy: Option<MigrationRoutingStrategy>,
    ) -> Result<Uuid> {
        let orchestrator = self
            .migration_orchestrator
            .read()
            .clone()
            .ok_or_else(|| Error::Internal("Orchestration not enabled".to_string()))?;

        orchestrator.start_migration(movement, strategy).await
    }

    /// Execute a full shard migration.
    ///
    /// This runs all migration phases: streaming, catch-up, commit, cleanup.
    pub async fn execute_shard_migration(&self, shard_id: ShardId) -> Result<()> {
        let orchestrator = self
            .migration_orchestrator
            .read()
            .clone()
            .ok_or_else(|| Error::Internal("Orchestration not enabled".to_string()))?;

        orchestrator.execute_migration(shard_id).await
    }

    /// Cancel an in-progress migration.
    pub async fn cancel_shard_migration(&self, shard_id: ShardId) -> Result<()> {
        let orchestrator = self
            .migration_orchestrator
            .read()
            .clone()
            .ok_or_else(|| Error::Internal("Orchestration not enabled".to_string()))?;

        orchestrator.cancel_migration(shard_id).await
    }

    /// Get routing decision for writes during migration.
    pub fn route_migration_write(&self, shard_id: ShardId) -> Option<MigrationRoutingDecision> {
        self.migration_orchestrator
            .read()
            .as_ref()
            .map(|o| o.route_write(shard_id))
    }

    /// Get routing decision for reads during migration.
    pub fn route_migration_read(&self, shard_id: ShardId) -> Option<MigrationRoutingDecision> {
        self.migration_orchestrator
            .read()
            .as_ref()
            .map(|o| o.route_read(shard_id))
    }

    /// Handle a node joining - calculate necessary migrations.
    pub fn calculate_join_migrations(&self, node_id: NodeId) -> Vec<ShardMovement> {
        if let Some(ref orchestrator) = *self.migration_orchestrator.read() {
            orchestrator.handle_node_join(node_id)
        } else {
            self.shard_placement.calculate_movements_on_add(node_id)
        }
    }

    /// Handle a node leaving - calculate necessary migrations.
    pub fn calculate_leave_migrations(&self, node_id: NodeId) -> Vec<ShardMovement> {
        if let Some(ref orchestrator) = *self.migration_orchestrator.read() {
            orchestrator.handle_node_leave(node_id)
        } else {
            self.shard_placement.calculate_movements_on_remove(node_id)
        }
    }

    /// Check if a shard is currently being migrated.
    pub fn is_shard_migrating(&self, shard_id: ShardId) -> bool {
        // Check Raft-native migration first
        if let Some(ref raft_coord) = *self.raft_migration_coordinator.read() {
            if raft_coord.is_migrating(shard_id) {
                return true;
            }
        }
        if let Some(ref orchestrator) = *self.migration_orchestrator.read() {
            orchestrator.is_orchestrating(shard_id)
        } else if let Some(ref coordinator) = *self.migration_coordinator.read() {
            coordinator.is_migrating(shard_id)
        } else {
            false
        }
    }

    // ==================== Raft-Native Migration Methods ====================

    /// Enable Raft-native shard migration with default configuration.
    ///
    /// This enables the recommended migration approach that uses Raft's native
    /// membership change mechanism (AddLearner → WaitSnapshot → PromoteToVoter → RemoveOld).
    pub fn enable_raft_migration(&self) {
        self.enable_raft_migration_with_config(RaftMigrationConfig::default());
    }

    /// Enable Raft-native shard migration with custom configuration.
    pub fn enable_raft_migration_with_config(&self, config: RaftMigrationConfig) {
        let coordinator = RaftMigrationCoordinator::new(self.node_id, config);
        let node_addresses = self.node_addresses.clone();
        coordinator.set_node_address_resolver(Arc::new(move |node_id| {
            node_addresses.read().get(&node_id).copied()
        }));
        *self.raft_migration_coordinator.write() = Some(Arc::new(coordinator));
        tracing::info!(node_id = self.node_id, "Raft-native migration enabled");
    }

    /// Get the Raft migration coordinator if enabled.
    pub fn raft_migration_coordinator(&self) -> Option<Arc<RaftMigrationCoordinator>> {
        self.raft_migration_coordinator.read().clone()
    }

    /// Check if Raft-native migration is enabled.
    pub fn is_raft_migration_enabled(&self) -> bool {
        self.raft_migration_coordinator.read().is_some()
    }

    /// Set the Raft controller for shard operations.
    ///
    /// This must be called after enabling Raft migration to connect the
    /// migration coordinator to actual Raft groups.
    pub fn set_shard_raft_controller(&self, controller: Arc<dyn ShardRaftController>) {
        if let Some(ref coordinator) = *self.raft_migration_coordinator.read() {
            coordinator.set_raft_controller(controller);
            tracing::debug!(node_id = self.node_id, "Shard Raft controller set");
        } else {
            tracing::warn!("Cannot set Raft controller: Raft migration not enabled");
        }
    }

    /// Register a node's address for migration and forwarding.
    pub fn register_node_address(&self, node_id: NodeId, addr: SocketAddr) {
        self.node_addresses.write().insert(node_id, addr);
        // Also register with the shard forwarder
        self.shard_forwarder.register_node(node_id, addr);
        tracing::debug!(node_id, %addr, "Registered node address for migration and forwarding");
    }

    /// Get a node's address.
    pub fn get_node_address(&self, node_id: NodeId) -> Option<SocketAddr> {
        self.node_addresses.read().get(&node_id).copied()
    }

    // ==================== Shard Forwarding ====================

    /// Enable or disable shard forwarding.
    ///
    /// When enabled, requests for keys whose shard is on another node
    /// will be automatically forwarded to the correct node.
    pub fn set_forwarding_enabled(&mut self, enabled: bool) {
        // Note: This requires &mut self because forwarding_enabled is not behind a lock
        // In production, you might want to make this atomic or use interior mutability
        self.forwarding_enabled = enabled;
        tracing::info!(
            node_id = self.node_id,
            enabled = enabled,
            "Shard forwarding {}",
            if enabled { "enabled" } else { "disabled" }
        );
    }

    /// Check if shard forwarding is enabled.
    pub fn is_forwarding_enabled(&self) -> bool {
        self.forwarding_enabled
    }

    /// Get the number of pending shard forwards.
    pub fn pending_forwards_count(&self) -> usize {
        self.shard_forwarder.pending_count()
    }

    /// Get the shard forwarder for handling incoming messages.
    pub fn shard_forwarder(&self) -> &Arc<ShardForwarder> {
        &self.shard_forwarder
    }

    // ==================== Per-Shard Raft (Phase 2) ====================

    /// Initialize the per-shard Raft infrastructure.
    ///
    /// This creates the shard transport multiplexer and shard Raft manager.
    /// If a NodeMessageRouter has been set via `set_node_router()`, it will be
    /// used for shared connections. Otherwise, a standalone RaftTransport is created.
    ///
    /// Must be called before `enable_per_shard_raft()` if you want to customize
    /// the transport or manager before enabling per-shard Raft.
    pub async fn init_shard_raft_infrastructure(&self) -> Result<()> {
        // Check if we have a NodeMessageRouter for shared connections
        let node_router = self.node_router.read().clone();

        let shard_transport = if let Some(router) = node_router {
            // Use the shared NodeMessageRouter - enables single connection pool
            tracing::info!(
                node_id = self.node_id,
                "Using shared NodeMessageRouter for per-shard Raft"
            );
            Arc::new(ShardTransportMultiplexer::with_router(self.node_id, router))
        } else {
            // Legacy path: create a standalone RaftTransport
            tracing::info!(
                node_id = self.node_id,
                "Creating standalone RaftTransport for per-shard Raft"
            );
            let raft_transport = Arc::new(RaftTransport::new(self.node_id));
            Arc::new(ShardTransportMultiplexer::new(self.node_id, raft_transport))
        };

        // Create the shard Raft manager
        let shard_raft_manager = ShardRaftManagerBuilder::new(self.node_id, &self.local_raft_addr)
            .with_transport(shard_transport.clone())
            .with_config(self.config.shard_raft_config.clone())
            .build()?;

        *self.shard_transport.write() = Some(shard_transport);
        *self.shard_raft_manager.write() = Some(Arc::new(shard_raft_manager));

        tracing::info!(
            node_id = self.node_id,
            local_addr = %self.local_raft_addr,
            "Per-shard Raft infrastructure initialized"
        );

        Ok(())
    }

    /// Set the node message router for shared connections.
    ///
    /// When set, per-shard Raft will use this router for all network I/O,
    /// sharing connections with the main Raft group. This should be called
    /// before `init_shard_raft_infrastructure()`.
    pub fn set_node_router(&self, router: Arc<NodeMessageRouter>) {
        *self.node_router.write() = Some(router);
        tracing::debug!(
            node_id = self.node_id,
            "NodeMessageRouter set for coordinator"
        );
    }

    /// Get the node message router if set.
    pub fn node_router(&self) -> Option<Arc<NodeMessageRouter>> {
        self.node_router.read().clone()
    }

    /// Start the shard Raft manager tick loop.
    ///
    /// This starts the unified tick loop for all shard Raft nodes.
    pub async fn start_shard_raft_manager(&self) -> Result<()> {
        let manager = self
            .shard_raft_manager
            .read()
            .clone()
            .ok_or_else(|| Error::Internal("Shard Raft manager not initialized".to_string()))?;

        manager.start().await?;

        tracing::info!(node_id = self.node_id, "Shard Raft manager started");

        // Start background leader sync task
        self.start_leader_sync_task();

        Ok(())
    }

    /// Start a background task that periodically syncs shard leader info
    /// from ShardRaftNodes to the router and leader_tracker.
    fn start_leader_sync_task(&self) {
        let node_id = self.node_id;
        let initial_num_shards = self.config.num_shards;
        let router = self.router.clone();
        let leader_tracker = self.leader_tracker.clone();
        // Clone the Arc<RwLock<...>> so we can read from it on each iteration
        // This allows us to see shards added after the task started
        let shard_raft_manager = self.shard_raft_manager.clone();

        // Only start if we have a shard raft manager now
        if shard_raft_manager.read().is_none() {
            return;
        }

        tokio::spawn(async move {
            // Initial delay to allow leader elections to complete
            tokio::time::sleep(Duration::from_millis(500)).await;

            let mut interval = tokio::time::interval(Duration::from_millis(500));
            let mut all_synced = false;

            // Run until all shards have leaders synced, then slow down
            loop {
                interval.tick().await;

                // Read manager on each iteration to see newly added shards
                let Some(manager) = shard_raft_manager.read().clone() else {
                    tracing::debug!(node_id, "Leader sync task stopping - no manager");
                    break;
                };

                // Dynamically get all shard IDs to handle shards added at runtime
                let shard_ids = manager.shard_ids();
                let num_shards = shard_ids.len();

                let mut synced_count = 0;
                for shard_id in shard_ids {
                    if let Some(shard_node) = manager.get_shard(shard_id) {
                        if let Some(leader_id) = shard_node.leader_id() {
                            // Update leader_tracker first (consistent ordering with set_shard_leader)
                            // This ensures both structures see consistent state
                            let tracker_current = leader_tracker.get_leader(shard_id);
                            if tracker_current != Some(leader_id) {
                                leader_tracker.set_local_leader(shard_id, leader_id);
                                tracing::debug!(
                                    node_id,
                                    shard_id,
                                    leader_id,
                                    "Synced shard leader to leader_tracker"
                                );
                            }

                            // Keep the shard's own leadership flag in step
                            if let Some(shard) = router.get_shard(shard_id) {
                                shard.set_is_leader(leader_id == node_id);
                            }

                            // Then update router
                            let current = router.get_shard_leader(shard_id);
                            if current != Some(leader_id) {
                                router.set_shard_leader(shard_id, leader_id);
                                tracing::debug!(
                                    node_id,
                                    shard_id,
                                    leader_id,
                                    "Synced shard leader to router"
                                );
                            }

                            synced_count += 1;
                        }
                    }
                }

                // All shards have leaders, we can slow down the sync
                // Use initial_num_shards for this check to avoid premature slowdown
                // when new shards are added (they need time for leader election)
                if synced_count >= initial_num_shards as usize
                    && synced_count == num_shards
                    && !all_synced
                {
                    all_synced = true;
                    tracing::info!(
                        node_id,
                        num_shards,
                        "All shard leaders synced to router and leader_tracker, slowing sync interval"
                    );
                    interval = tokio::time::interval(Duration::from_secs(5));
                } else if all_synced && synced_count < num_shards {
                    // New shards were added, speed up sync again
                    all_synced = false;
                    interval = tokio::time::interval(Duration::from_millis(500));
                    tracing::debug!(
                        node_id,
                        synced_count,
                        num_shards,
                        "New shards detected, speeding up sync interval"
                    );
                }

                // If manager is not running anymore, stop the task
                if !manager.is_running() {
                    tracing::debug!(node_id, "Leader sync task stopping - manager not running");
                    break;
                }
            }
        });
    }

    /// Get the shard Raft manager if initialized.
    pub fn shard_raft_manager(&self) -> Option<Arc<ShardRaftManager>> {
        self.shard_raft_manager.read().clone()
    }

    /// Get the shard transport multiplexer if initialized.
    pub fn shard_transport(&self) -> Option<Arc<ShardTransportMultiplexer>> {
        self.shard_transport.read().clone()
    }

    /// Check if per-shard Raft is enabled.
    pub fn is_per_shard_raft_enabled(&self) -> bool {
        self.shard_raft_manager.read().is_some()
    }

    /// Get statistics for the shard Raft manager.
    pub fn shard_raft_stats(&self) -> Option<ShardRaftManagerStats> {
        self.shard_raft_manager.read().as_ref().map(|m| m.stats())
    }

    /// Add a peer to all shard transports.
    ///
    /// This is used when a new node joins the cluster.
    pub async fn add_shard_transport_peer(&self, node_id: NodeId, addr: SocketAddr) {
        let transport = self.shard_transport.read().clone();
        if let Some(transport) = transport {
            transport.add_peer(node_id, addr).await;
            tracing::debug!(
                self_node_id = self.node_id,
                peer_node_id = node_id,
                %addr,
                "Added peer to shard transport"
            );
        }
    }

    /// Remove a peer from all shard transports.
    pub fn remove_shard_transport_peer(&self, node_id: NodeId) {
        if let Some(transport) = self.shard_transport.read().as_ref() {
            transport.remove_peer(node_id);
            tracing::debug!(
                self_node_id = self.node_id,
                peer_node_id = node_id,
                "Removed peer from shard transport"
            );
        }
    }

    /// Get the local Raft address.
    pub fn local_raft_addr(&self) -> &str {
        &self.local_raft_addr
    }

    // ==================== End Per-Shard Raft ====================

    /// Pause Raft-native migrations (kill switch).
    pub fn pause_raft_migrations(&self) {
        if let Some(ref coordinator) = *self.raft_migration_coordinator.read() {
            coordinator.pause();
            tracing::warn!(
                node_id = self.node_id,
                "Raft migrations paused via kill switch"
            );
        }
    }

    /// Resume Raft-native migrations.
    pub fn resume_raft_migrations(&self) {
        if let Some(ref coordinator) = *self.raft_migration_coordinator.read() {
            coordinator.resume();
            tracing::info!(node_id = self.node_id, "Raft migrations resumed");
        }
    }

    /// Check if Raft migrations are paused.
    pub fn are_raft_migrations_paused(&self) -> bool {
        self.raft_migration_coordinator
            .read()
            .as_ref()
            .map(|c| c.is_paused())
            .unwrap_or(false)
    }

    /// Get Raft migration statistics.
    pub fn raft_migration_stats(&self) -> Option<RaftMigrationStats> {
        self.raft_migration_coordinator
            .read()
            .as_ref()
            .map(|c| c.stats())
    }

    /// Plan a Raft-native shard migration.
    ///
    /// This queues a migration to be executed. The migration will go through
    /// phases: AddLearner → WaitForSnapshot → CatchUp → PromoteToVoter → RemoveOld.
    pub fn plan_raft_migration(&self, change: RaftMembershipChange) -> Result<RaftShardMigration> {
        let coordinator = self
            .raft_migration_coordinator
            .read()
            .clone()
            .ok_or_else(|| Error::Internal("Raft migration not enabled".to_string()))?;

        coordinator.plan_migration(change)
    }

    /// Plan a migration that a node change made necessary.
    ///
    /// There can be more of them than may run at the same time. The placement ring
    /// already includes the change, so one that is not planned now never would be.
    fn queue_raft_migration(&self, change: RaftMembershipChange) -> Result<RaftShardMigration> {
        self.raft_migration_coordinator()
            .ok_or_else(|| Error::Internal("Raft migration not enabled".to_string()))?
            .queue_migration(change)
    }

    /// Execute a Raft-native shard migration through all phases.
    pub async fn execute_raft_migration(&self, shard_id: ShardId) -> Result<()> {
        let coordinator = self
            .raft_migration_coordinator
            .read()
            .clone()
            .ok_or_else(|| Error::Internal("Raft migration not enabled".to_string()))?;

        coordinator.execute_migration(shard_id).await
    }

    /// Cancel a Raft-native migration.
    pub fn cancel_raft_migration(&self, shard_id: ShardId) -> Result<RaftShardMigration> {
        let coordinator = self
            .raft_migration_coordinator
            .read()
            .clone()
            .ok_or_else(|| Error::Internal("Raft migration not enabled".to_string()))?;

        coordinator.cancel_migration(shard_id)
    }

    /// Get an active Raft migration by shard ID.
    pub fn get_raft_migration(&self, shard_id: ShardId) -> Option<RaftShardMigration> {
        self.raft_migration_coordinator
            .read()
            .as_ref()
            .and_then(|c| c.get_migration(shard_id))
    }

    /// Get all active Raft migrations.
    pub fn active_raft_migrations(&self) -> Vec<RaftShardMigration> {
        self.raft_migration_coordinator
            .read()
            .as_ref()
            .map(|c| c.active_migrations())
            .unwrap_or_default()
    }

    /// Handle a node joining the cluster - plan necessary Raft migrations.
    ///
    /// This calculates which shards need to be migrated to the new node and
    /// plans the migrations using Raft's membership change mechanism.
    pub async fn handle_node_join_with_raft(
        &self,
        node_id: NodeId,
        addr: SocketAddr,
    ) -> Result<Vec<Uuid>> {
        // Register the node's address
        self.register_node_address(node_id, addr);

        // Calculate shard movements before adding the node. Afterwards the node
        // already owns its shards and nothing would seem to move.
        let movements = self.shard_placement.calculate_movements_on_add(node_id);

        // Add node to placement ring
        self.add_node_to_placement(node_id);

        if movements.is_empty() {
            tracing::info!(node_id, "Node joined, no shard movements needed");
            return Ok(vec![]);
        }

        tracing::info!(
            node_id,
            movements = movements.len(),
            "Node joined, planning shard migrations"
        );

        // Plan migrations for each movement
        let mut migration_ids = Vec::new();
        for movement in movements {
            // While there are fewer nodes than replicas, the new node only adds one
            // and no old replica has to go
            let keeps_old_replica = self
                .get_shard_nodes(movement.shard_id)
                .contains(&movement.from_node);
            let change = if keeps_old_replica {
                RaftMembershipChange::new(
                    movement.shard_id,
                    RaftChangeType::AddLearner,
                    movement.to_node,
                )
            } else {
                // Create a transfer: add new node, remove from old
                RaftMembershipChange::transfer(
                    movement.shard_id,
                    movement.from_node,
                    movement.to_node,
                )
            };

            match self.queue_raft_migration(change) {
                Ok(migration) => {
                    migration_ids.push(migration.id);
                    // Update shard registry
                    self.start_shard_migration_in_registry(movement.shard_id);
                }
                Err(e) => {
                    tracing::error!(
                        shard_id = movement.shard_id,
                        error = %e,
                        "Failed to plan migration for shard"
                    );
                }
            }
        }

        Ok(migration_ids)
    }

    /// Handle a node leaving the cluster - plan necessary Raft migrations.
    ///
    /// This calculates which shards need to be moved off the leaving node
    /// and plans the migrations using Raft's membership change mechanism.
    pub async fn handle_node_leave_with_raft(&self, node_id: NodeId) -> Result<Vec<Uuid>> {
        // Calculate shard movements before removing the node
        let movements = self.shard_placement.calculate_movements_on_remove(node_id);

        // Remove node from placement ring
        self.remove_node_from_placement(node_id);

        // Remove node's address
        self.node_addresses.write().remove(&node_id);

        if movements.is_empty() {
            tracing::info!(node_id, "Node left, no shard movements needed");
            return Ok(vec![]);
        }

        tracing::info!(
            node_id,
            movements = movements.len(),
            "Node left, planning shard migrations"
        );

        // Plan migrations for each movement
        let mut migration_ids = Vec::new();
        for movement in movements {
            // Create a transfer: move shard from leaving node to new node
            let change = RaftMembershipChange::transfer(
                movement.shard_id,
                movement.from_node,
                movement.to_node,
            );

            match self.queue_raft_migration(change) {
                Ok(migration) => {
                    migration_ids.push(migration.id);
                    // Update shard registry
                    self.start_shard_migration_in_registry(movement.shard_id);
                }
                Err(e) => {
                    tracing::error!(
                        shard_id = movement.shard_id,
                        error = %e,
                        "Failed to plan migration for shard"
                    );
                }
            }
        }

        Ok(migration_ids)
    }

    /// Execute all planned migrations.
    ///
    /// This runs all active migrations concurrently up to the configured limit.
    pub async fn execute_all_raft_migrations(&self) -> Result<()> {
        let migrations = self.active_raft_migrations();

        if migrations.is_empty() {
            return Ok(());
        }

        tracing::info!(
            count = migrations.len(),
            "Executing all planned Raft migrations"
        );

        // Execute migrations concurrently
        let mut handles = Vec::new();
        let coordinator = self
            .raft_migration_coordinator
            .read()
            .clone()
            .ok_or_else(|| Error::Internal("Raft migration not enabled".to_string()))?;

        let slots = Arc::new(tokio::sync::Semaphore::new(
            coordinator.config().max_concurrent.max(1),
        ));
        for migration in migrations {
            let coord = coordinator.clone();
            let slots = slots.clone();
            let shard_id = migration.change.shard_id;

            let handle = tokio::spawn(async move {
                let _slot = slots.acquire().await;
                coord.execute_migration(shard_id).await
            });
            handles.push((shard_id, handle));
        }

        // Wait for all migrations to complete
        let mut errors = Vec::new();
        for (shard_id, handle) in handles {
            match handle.await {
                Ok(Ok(())) => {
                    tracing::info!(shard_id, "Migration completed successfully");
                }
                Ok(Err(e)) => {
                    tracing::error!(shard_id, error = %e, "Migration failed");
                    errors.push((shard_id, e));
                }
                Err(e) => {
                    tracing::error!(shard_id, error = %e, "Migration task panicked");
                    errors.push((shard_id, Error::Internal(format!("Task panicked: {}", e))));
                }
            }
        }

        if !errors.is_empty() {
            let error_msg = errors
                .iter()
                .map(|(shard_id, e)| format!("shard {}: {}", shard_id, e))
                .collect::<Vec<_>>()
                .join("; ");
            return Err(Error::MigrationFailed(error_msg));
        }

        Ok(())
    }

    /// Shutdown the coordinator.
    pub async fn shutdown(&self) -> Result<()> {
        *self.state.write() = CoordinatorState::ShuttingDown;
        self.running.store(false, Ordering::Relaxed);

        // Stop the shard forwarder cleanup loop
        self.shard_forwarder.shutdown();

        // Stop the slot migration loop
        self.stop_slot_migration_loop();

        // Pause any ongoing migrations
        if let Some(ref coordinator) = *self.migration_coordinator.read() {
            coordinator.pause();
            tracing::info!(
                node_id = self.node_id,
                "Paused key-level migrations during shutdown"
            );
        }

        // Pause Raft-native migrations
        if let Some(ref raft_coordinator) = *self.raft_migration_coordinator.read() {
            raft_coordinator.pause();
            tracing::info!(
                node_id = self.node_id,
                "Paused Raft migrations during shutdown"
            );
        }

        // Shutdown per-shard Raft manager if enabled (clone and drop lock before awaiting)
        let manager = self.shard_raft_manager.read().clone();
        if let Some(manager) = manager {
            if let Err(e) = manager.shutdown().await {
                tracing::warn!(
                    node_id = self.node_id,
                    error = %e,
                    "Error shutting down per-shard Raft manager"
                );
            }
            tracing::info!(node_id = self.node_id, "Shutdown per-shard Raft manager");
        }

        // Shutdown shard transport if enabled (clone and drop lock before awaiting)
        let transport = self.shard_transport.read().clone();
        if let Some(transport) = transport {
            transport.shutdown().await;
            tracing::info!(
                node_id = self.node_id,
                "Shutdown shard transport multiplexer"
            );
        }

        // Set all shards to stopped
        for shard in self.router.all_shards() {
            shard.set_state(ShardState::Stopped);
        }

        *self.state.write() = CoordinatorState::Stopped;

        tracing::info!(node_id = self.node_id, "Multi-Raft coordinator shutdown");

        Ok(())
    }

    /// Get the router.
    pub fn router(&self) -> &Arc<ShardRouter> {
        &self.router
    }

    /// Get the node ID.
    pub fn node_id(&self) -> NodeId {
        self.node_id
    }

    /// Get the config.
    pub fn config(&self) -> &MultiRaftConfig {
        &self.config
    }

    // ==================== Slot-Based Routing (Dynamic Shards) ====================

    /// Enable slot-based routing for dynamic shard management.
    ///
    /// This enables the slot-based sharding system which allows adding and removing
    /// shards at runtime. When enabled:
    /// - Keys are mapped to slots via `crc16(key) % 1024`
    /// - Slots are assigned to shards
    /// - Epoch-based routing ensures consistency
    ///
    /// Call this before `init()` if you want slot-based routing from the start.
    ///
    /// This method will automatically sync cluster state from peers to catch up
    /// on any shard creations that happened before this node joined.
    pub async fn enable_slot_routing(&self) -> Result<()> {
        use super::slot_control_plane::{ControlPlaneConfig, SlotControlPlane};
        use super::slot_migration::{SlotMigrator, SlotMigratorConfig};
        use super::slot_table::SlotTable;

        // Create slot table with current shard count and configured total_slots
        let slot_table = Arc::new(SlotTable::new(
            self.config.num_shards as usize,
            self.config.total_slots,
        ));

        // Create control plane with node_id for globally unique shard IDs
        let control_plane = Arc::new(SlotControlPlane::new(
            slot_table.clone(),
            ControlPlaneConfig::new(self.node_id),
        ));

        // Create migrator with node_id for claim ownership
        let migrator = Arc::new(SlotMigrator::new(
            self.node_id,
            slot_table.clone(),
            SlotMigratorConfig::default(),
        ));

        // Store in coordinator
        *self.slot_table.write() = Some(slot_table);
        *self.slot_control_plane.write() = Some(control_plane);
        *self.slot_migrator.write() = Some(migrator);

        tracing::info!(
            node_id = self.node_id,
            num_shards = self.config.num_shards,
            "Slot-based routing enabled"
        );

        // Sync cluster state from peers to catch up on any missed shard creations
        let _topology_guard = self.topology_lock.lock().await;
        if let Err(e) = self.sync_cluster_state().await {
            tracing::warn!(
                node_id = self.node_id,
                error = %e,
                "Failed to sync cluster state on slot routing enable (will retry on next opportunity)"
            );
        }

        Ok(())
    }

    /// Check if slot-based routing is enabled.
    pub fn is_slot_routing_enabled(&self) -> bool {
        self.slot_table.read().is_some()
    }

    /// Get the slot table if slot routing is enabled.
    pub fn slot_table(&self) -> Option<Arc<super::slot_table::SlotTable>> {
        self.slot_table.read().clone()
    }

    /// Get the slot control plane if slot routing is enabled.
    pub fn slot_control_plane(&self) -> Option<Arc<super::slot_control_plane::SlotControlPlane>> {
        self.slot_control_plane.read().clone()
    }

    /// Get the slot migrator if slot routing is enabled.
    pub fn slot_migrator(&self) -> Option<Arc<super::slot_migration::SlotMigrator>> {
        self.slot_migrator.read().clone()
    }

    /// Get migration event log (for testing/debugging).
    pub fn migration_events(&self) -> Vec<super::slot_migration::MigrationEvent> {
        self.slot_migrator
            .read()
            .as_ref()
            .map(|m| m.events())
            .unwrap_or_default()
    }

    /// Get migration events for a specific slot.
    pub fn migration_events_for_slot(
        &self,
        slot_id: SlotId,
    ) -> Vec<super::slot_migration::MigrationEvent> {
        self.slot_migrator
            .read()
            .as_ref()
            .map(|m| m.events_for_slot(slot_id))
            .unwrap_or_default()
    }

    /// Clear the migration event log (used between successive operations in tests).
    pub fn clear_migration_events(&self) {
        if let Some(migrator) = self.slot_migrator.read().as_ref() {
            migrator.clear_events();
        }
    }

    /// Get a snapshot of the slot table.
    pub fn slot_table_snapshot(&self) -> Option<super::slot_table::SlotTableSnapshot> {
        self.slot_table.read().as_ref().map(|t| t.snapshot())
    }

    /// Get the current slot routing epoch.
    pub fn slot_epoch(&self) -> Option<super::slot_table::Epoch> {
        self.slot_table.read().as_ref().map(|t| t.epoch())
    }

    /// Add a new shard dynamically (slot-based routing only).
    ///
    /// This method:
    /// 1. Creates a new empty shard
    /// 2. Computes a rebalance plan (steals slots from existing shards)
    /// 3. Updates the slot table with new ownership
    /// 4. Broadcasts to all peers to synchronize topology
    /// 5. Starts background migration of data
    ///
    /// # Returns
    ///
    /// Returns the new shard ID and the number of slots assigned.
    ///
    /// With `epochs` the change is ordered with those other nodes make at the same
    /// time. Without it, change the topology from one node at a time.
    pub async fn add_shard_dynamic(
        &self,
        epochs: Option<&dyn TopologyEpochs>,
    ) -> Result<super::slot_control_plane::AddShardResult> {
        let control_plane = self
            .slot_control_plane
            .read()
            .clone()
            .ok_or_else(|| Error::Internal("Slot routing not enabled".to_string()))?;

        // Create the actual shard before any slot points to it. If this fails,
        // the slot table is untouched.
        let shard_id = control_plane.reserve_shard_id();
        self.create_shard(shard_id).await?;
        let mut unused_shard = UnusedShard {
            coordinator: self,
            shard_id: Some(shard_id),
        };

        // Assign slots to it via control plane
        let migrator = self.slot_migrator();
        let result = {
            let _topology_guard = self.begin_topology_change(epochs).await?;
            let _paused = pause_steps(&migrator).await;
            let result = control_plane.add_shard_with_id(shard_id)?;
            unused_shard.shard_id = None;

            // Register migrations
            if let Some(migrator) = &migrator {
                migrator.register_from_reassignment(&result.reassignment.moves);
            }
            result
        };

        // Broadcast to all peers
        let slot_assignments: Vec<(SlotId, ShardId)> = result
            .reassignment
            .moves
            .iter()
            .map(|(slot, _from, to)| (*slot, *to))
            .collect();

        if let Err(e) = self
            .broadcast_shard_creation(result.shard_id, slot_assignments, result.new_epoch.value())
            .await
        {
            // Log but don't fail - peers can catch up later
            tracing::warn!(
                node_id = self.node_id,
                shard_id = result.shard_id,
                error = %e,
                "Failed to broadcast shard creation (peers can catch up later)"
            );
        }

        tracing::info!(
            node_id = self.node_id,
            new_shard_id = result.shard_id,
            slots_assigned = result.slots_assigned,
            new_epoch = result.new_epoch.value(),
            "Added new shard dynamically and broadcast to cluster"
        );

        Ok(result)
    }

    /// Remove a shard dynamically (slot-based routing only).
    ///
    /// This method:
    /// 1. Marks the shard as draining
    /// 2. Redistributes its slots among remaining shards
    /// 3. Starts background migration of data
    /// 4. Removes the shard when migration completes
    ///
    /// # Note
    ///
    /// The shard is not immediately removed. It enters DRAINING state first,
    /// then TOMBSTONE, and finally gets garbage collected.
    ///
    /// If the shard is still receiving data from another shard that is being
    /// removed, this waits for that data first.
    ///
    /// See `add_shard_dynamic` for `epochs`.
    pub async fn remove_shard_dynamic(
        &self,
        shard_id: ShardId,
        epochs: Option<&dyn TopologyEpochs>,
    ) -> Result<super::slot_control_plane::RemoveShardResult> {
        let control_plane = self
            .slot_control_plane
            .read()
            .clone()
            .ok_or_else(|| Error::Internal("Slot routing not enabled".to_string()))?;

        // Remove shard via control plane
        let migrator = self.slot_migrator();
        let deadline = Instant::now() + INCOMING_DATA_TIMEOUT;
        let result = loop {
            if control_plane.is_ready_to_drain(shard_id)? {
                let _topology_guard = self.begin_topology_change(epochs).await?;
                let _paused = pause_steps(&migrator).await;
                if control_plane.is_ready_to_drain(shard_id)? {
                    let result = control_plane.remove_shard(shard_id)?;

                    // Register migrations for each target shard
                    if let Some(migrator) = &migrator {
                        for (target_shard, slots) in &result.reassignments {
                            for &slot_id in slots {
                                migrator.register_migration(slot_id, shard_id, *target_shard);
                            }
                        }
                    }
                    break result;
                }
            }
            if Instant::now() >= deadline {
                return Err(Error::Internal(format!(
                    "Shard {} is still receiving data from a shard that is being removed",
                    shard_id
                )));
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        };

        // Synchronize shard state with control plane
        if let Some(shard) = self.router.get_shard(shard_id) {
            shard.set_state(ShardState::Removing);
            tracing::info!(node_id = self.node_id, shard_id, "Marked shard as Removing");
        }

        // Broadcast shard removal to all peers so they update their slot tables
        let slot_reassignments: Vec<(SlotId, ShardId)> = result
            .reassignments
            .iter()
            .flat_map(|(target_shard, slots)| slots.iter().map(|slot| (*slot, *target_shard)))
            .collect();

        if let Err(e) = self
            .broadcast_shard_removal(shard_id, slot_reassignments, result.new_epoch.value())
            .await
        {
            // Log but don't fail - peers can catch up later
            tracing::warn!(
                node_id = self.node_id,
                shard_id,
                error = %e,
                "Failed to broadcast shard removal (peers will catch up later)"
            );
        }

        tracing::info!(
            node_id = self.node_id,
            shard_id,
            slots_redistributed = result.slots_to_redistribute,
            new_epoch = result.new_epoch.value(),
            "Initiated shard removal"
        );

        Ok(result)
    }

    /// Route a key using slot-based routing.
    ///
    /// Returns routing information including shard, slot, epoch, and migration state.
    pub fn route_key_with_slot(&self, key: &[u8]) -> Option<super::slot_table::RouteResult> {
        self.slot_table.read().as_ref().map(|t| t.route(key))
    }

    /// Validate a request epoch against local state.
    ///
    /// Returns a redirect if the epoch is stale or if the shard doesn't own the slot.
    pub fn validate_request_epoch(
        &self,
        slot_id: super::slot_table::SlotId,
        request_epoch: super::slot_table::Epoch,
    ) -> std::result::Result<(), Redirect> {
        use super::slot_table::EpochCheck;

        let slot_table = match self.slot_table.read().as_ref() {
            Some(t) => t.clone(),
            None => return Ok(()), // Slot routing not enabled, skip validation
        };

        let local_epoch = slot_table.epoch();
        let assignment = slot_table.get_slot(slot_id);

        // Check epoch
        match request_epoch.check(local_epoch) {
            EpochCheck::Valid => {}
            EpochCheck::Stale => {
                return Err(Redirect::Moved {
                    slot_id,
                    new_owner: assignment.owner,
                    new_epoch: local_epoch,
                });
            }
            EpochCheck::Future => {
                // Shard is behind - this shouldn't happen normally
                // Return moved to force client to update
                tracing::warn!(
                    slot_id,
                    request_epoch = request_epoch.value(),
                    local_epoch = local_epoch.value(),
                    "Request epoch is newer than local (shard behind)"
                );
                return Err(Redirect::Moved {
                    slot_id,
                    new_owner: assignment.owner,
                    new_epoch: local_epoch,
                });
            }
        }

        // Check migration state
        if let super::slot_table::SlotState::Migrating { from, .. } = &assignment.state {
            // For migrating slots, we may need to ASK redirect
            // The caller should check if we have the key and redirect if not
            // We return Ok here and let the caller decide
            tracing::trace!(
                slot_id,
                from_shard = from,
                new_owner = assignment.owner,
                "Slot is migrating"
            );
        }

        Ok(())
    }

    /// Get the slot migration status.
    pub fn slot_migration_status(&self) -> Option<super::slot_migration::MigrationStatus> {
        self.slot_migrator.read().as_ref().map(|m| m.status())
    }

    /// Start the slot migration background loop.
    ///
    /// This should be called after enabling slot routing to start
    /// background data migration using the real ShardMigrationDataAccessor.
    pub fn start_slot_migration_loop(&self) {
        let migrator = match self.slot_migrator.read().clone() {
            Some(m) => m,
            None => return,
        };

        let control_plane = self.slot_control_plane.read().clone();

        // Use real data accessor that interacts with actual shard storage.
        // Pass forwarding dependencies to enable migration with per-shard Raft.
        let mut accessor = ShardMigrationDataAccessor::new(
            self.router.clone(),
            self.node_id,
            self.shard_forwarder.clone(),
            self.leader_tracker.clone(),
            self.shard_raft_manager.clone(),
        );

        // Add remote scan callback for cross-node slot scanning (required for shard removal).
        let shard_forwarder = self.shard_forwarder.clone();
        accessor = accessor.with_remote_scan_callback(Arc::new(
            move |target_node, shard_id, slot_id, cursor, limit| {
                let shard_forwarder = shard_forwarder.clone();
                Box::pin(async move {
                    Self::scan_remote_slot(
                        &shard_forwarder,
                        target_node,
                        shard_id,
                        slot_id,
                        cursor,
                        limit,
                    )
                    .await
                })
            },
        ));

        accessor = accessor.with_total_slots(self.config.total_slots);

        let accessor = Arc::new(accessor);

        tokio::spawn(async move {
            migrator.run(accessor, control_plane).await;
        });

        tracing::info!(
            node_id = self.node_id,
            "Started slot migration background loop with real data accessor"
        );
    }

    /// Stop the slot migration background loop.
    pub fn stop_slot_migration_loop(&self) {
        if let Some(migrator) = self.slot_migrator.read().as_ref() {
            migrator.stop();
        }
    }

    // ==================== Shard Coordination Broadcast ====================

    /// Generate the next request ID.
    pub fn next_request_id(&self) -> u64 {
        self.next_request_id.fetch_add(1, Ordering::SeqCst)
    }

    /// Get the current slot table epoch.
    pub fn get_slot_table_epoch(&self) -> u64 {
        self.slot_table
            .read()
            .as_ref()
            .map(|t| t.epoch().value())
            .unwrap_or(0)
    }

    /// Get all known peer node IDs.
    pub fn get_known_peers(&self) -> Vec<NodeId> {
        self.node_addresses
            .read()
            .keys()
            .copied()
            .filter(|&id| id != self.node_id)
            .collect()
    }

    /// Get all slot assignments from the slot table.
    pub fn get_all_slot_assignments(&self) -> Vec<(SlotId, ShardId)> {
        self.slot_table
            .read()
            .as_ref()
            .map(|table| {
                (0..table.total_slots() as SlotId)
                    .map(|slot_id| (slot_id, table.slot_owner(slot_id)))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Get all shard IDs currently registered.
    pub fn get_all_shard_ids(&self) -> Vec<ShardId> {
        self.router.shard_ids()
    }

    /// Handle incoming shard creation broadcast from another node.
    ///
    /// IMPORTANT: This handler is idempotent - safe to call multiple times.
    /// Uses epoch-based consistency to prevent stale updates.
    pub async fn handle_shard_creation_broadcast(
        &self,
        broadcast: ShardCreationBroadcast,
    ) -> Result<ShardCreationAck> {
        let _topology_guard = self.topology_lock.lock().await;
        let is_next_change = self.sync_missed_changes(broadcast.new_epoch).await;

        // Epoch protection: reject stale broadcasts
        let current_epoch = self.get_slot_table_epoch();
        if broadcast.new_epoch <= current_epoch {
            tracing::info!(
                broadcast_epoch = broadcast.new_epoch,
                current_epoch = current_epoch,
                "Ignoring stale shard creation broadcast (already have this or newer epoch)"
            );
            return Ok(ShardCreationAck::success(
                broadcast.request_id,
                current_epoch,
            ));
        }

        tracing::info!(
            node_id = self.node_id,
            shard_id = broadcast.shard_id,
            new_epoch = broadcast.new_epoch,
            originator = broadcast.originator_node,
            slots_assigned = broadcast.slot_assignments.len(),
            "Received shard creation broadcast"
        );

        // Create shard locally if not exists (idempotent)
        if self.router.get_shard(broadcast.shard_id).is_none() {
            if let Err(e) = self.create_shard(broadcast.shard_id).await {
                // If shard already exists, that's fine (idempotent)
                if !matches!(e, Error::ShardAlreadyExists(_)) {
                    tracing::error!(
                        shard_id = broadcast.shard_id,
                        error = %e,
                        "Failed to create shard from broadcast"
                    );
                    return Ok(ShardCreationAck::error(
                        broadcast.request_id,
                        current_epoch,
                        format!("Failed to create shard: {}", e),
                    ));
                }
            }
        }

        // Register the shard in the control plane so it can be removed later. Do it
        // before a slot points to it, see `handle_get_topology`.
        if let Some(control_plane) = self.slot_control_plane.read().as_ref() {
            let slot_count = broadcast.slot_assignments.len();
            control_plane.register_remote_shard(broadcast.shard_id, slot_count);
        }

        if !is_next_change {
            return Ok(ShardCreationAck::error(
                broadcast.request_id,
                current_epoch,
                MISSED_CHANGE,
            ));
        }

        // Update slot table with new assignments using the broadcast epoch
        // (not generating a new local epoch)
        let migrator = self.slot_migrator();
        let _paused = pause_steps(&migrator).await;
        if let Some(slot_table) = self.slot_table.read().as_ref() {
            // Build a SlotReassignment with the broadcast epoch. Apply it even if no
            // slot moves: the next change waits until this node has reached the epoch.
            let mut reassignment = super::slot_table::SlotReassignment::new(
                super::slot_table::Epoch::new(broadcast.new_epoch),
            );

            // For each slot, look up its current owner (from) and set new owner (to)
            for (slot_id, _new_owner) in &broadcast.slot_assignments {
                let current_owner = slot_table.slot_owner(*slot_id);
                // The new owner is the new shard being created. A migration from
                // a shard to itself would end with deleting the data.
                if current_owner != broadcast.shard_id {
                    reassignment.add_move(*slot_id, current_owner, broadcast.shard_id);
                }
            }

            // Apply the reassignment with the correct epoch
            slot_table.apply_reassignment(&reassignment);

            // Register migrations for affected slots
            if let Some(migrator) = &migrator {
                migrator.register_from_reassignment(&reassignment.moves);
            }
        }

        let new_epoch = self.get_slot_table_epoch();
        tracing::info!(
            node_id = self.node_id,
            shard_id = broadcast.shard_id,
            new_epoch = new_epoch,
            "Applied shard creation broadcast"
        );

        Ok(ShardCreationAck::success(broadcast.request_id, new_epoch))
    }

    /// Broadcast shard creation to all peers and wait for acknowledgments.
    ///
    /// Called after creating a shard locally to notify all cluster nodes.
    /// This method waits for peers to acknowledge the shard creation to ensure
    /// the new shard's Raft group can form properly before migrations begin.
    ///
    /// The wait ensures that:
    /// 1. All peers have created the shard and registered transport handlers
    /// 2. The new shard's Raft group can receive messages from all voters
    /// 3. Leader election can proceed with a full quorum
    pub async fn broadcast_shard_creation(
        &self,
        shard_id: ShardId,
        slot_assignments: Vec<(SlotId, ShardId)>,
        new_epoch: u64,
    ) -> Result<()> {
        let peers = self.get_known_peers();
        if peers.is_empty() {
            tracing::debug!(
                node_id = self.node_id,
                shard_id,
                "No peers to broadcast shard creation to"
            );
            return Ok(());
        }

        // Fan-out to all peers and wait for acknowledgments
        // This ensures peers have created the shard before migrations start
        let broadcast_timeout = std::time::Duration::from_secs(10);
        let mut success_count = 0;

        tracing::debug!(
            node_id = self.node_id,
            shard_id,
            peer_count = peers.len(),
            "Starting shard creation broadcast to peers (waiting for acks)"
        );

        // Send to all peers in parallel and collect results
        let mut futures = Vec::new();
        for peer_id in &peers {
            if let Some(peer_addr) = self.get_node_address(*peer_id) {
                let peer = *peer_id;

                // Each peer gets its own request ID, which its ack refers to
                let request_id = self.next_request_id();
                let msg = Message::ShardCreationBroadcast(ShardCreationBroadcast::new(
                    request_id,
                    shard_id,
                    slot_assignments.clone(),
                    new_epoch,
                    self.node_id,
                ));

                futures.push(async move {
                    let result = self
                        .send_creation_broadcast(
                            peer,
                            peer_addr,
                            request_id,
                            msg,
                            broadcast_timeout,
                        )
                        .await;
                    match result {
                        Ok(ack) if ack.success => {
                            tracing::debug!(
                                node_id = self.node_id,
                                peer,
                                peer_epoch = ack.local_epoch,
                                "Peer acknowledged shard creation"
                            );
                            return (peer, true);
                        }
                        Ok(ack) => {
                            tracing::warn!(peer, error = ?ack.error, "Peer failed to create shard");
                        }
                        Err(e) => {
                            tracing::warn!(
                                peer,
                                error = %e,
                                "No ack from peer for shard creation broadcast"
                            );
                        }
                    }
                    (peer, false)
                });
            } else {
                tracing::warn!(peer_id, "No address known for peer, skipping broadcast");
            }
        }

        // Wait for all broadcasts to complete
        let results = futures::future::join_all(futures).await;
        for (peer, success) in results {
            if success {
                success_count += 1;
            } else {
                tracing::debug!(peer, "Peer did not successfully ack shard creation");
            }
        }

        tracing::info!(
            node_id = self.node_id,
            shard_id,
            new_epoch,
            peers_acked = success_count,
            total_peers = peers.len(),
            "Broadcast shard creation completed"
        );

        // Wait a brief period for the new shard's leader election to complete
        // This gives the Raft group time to elect a leader after all nodes have the shard
        if success_count > 0 {
            // Use the coordinator's tick interval as a baseline for election timeout
            // A typical election timeout is ~10 ticks, so we wait for that duration
            let election_wait = self.config.tick_interval * 10;
            tracing::debug!(
                node_id = self.node_id,
                shard_id,
                wait_ms = election_wait.as_millis(),
                "Waiting for new shard leader election"
            );
            tokio::time::sleep(election_wait).await;
        }

        Ok(())
    }

    /// Send a shard creation broadcast to one peer and wait for its ack.
    ///
    /// The peer creates the shard asynchronously and sends the ack as a message
    /// of its own, which arrives through `handle_shard_creation_ack`.
    async fn send_creation_broadcast(
        &self,
        peer: NodeId,
        peer_addr: SocketAddr,
        request_id: u64,
        msg: Message,
        timeout: Duration,
    ) -> Result<ShardCreationAck> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.pending_creation_acks.lock().insert(request_id, tx);

        let result = async {
            self.shard_forwarder
                .send_raw_message(peer, peer_addr, msg)
                .await?;
            match tokio::time::timeout(timeout, rx).await {
                Ok(Ok(ack)) => Ok(ack),
                Ok(Err(_)) => Err(Error::Cancelled),
                Err(_) => Err(Error::Timeout),
            }
        }
        .await;

        self.pending_creation_acks.lock().remove(&request_id);
        result
    }

    /// Handle an ack for a shard creation broadcast this node sent.
    pub fn handle_shard_creation_ack(&self, ack: ShardCreationAck) {
        if let Some(tx) = self.pending_creation_acks.lock().remove(&ack.request_id) {
            let _ = tx.send(ack);
        }
    }

    /// Handle incoming shard removal broadcast from another node.
    ///
    /// IMPORTANT: This handler is idempotent - safe to call multiple times.
    /// Updates the local slot table and marks the shard as removing.
    pub async fn handle_shard_removal_broadcast(
        &self,
        broadcast: crate::network::rpc::ShardRemovalBroadcast,
    ) -> Result<crate::network::rpc::ShardRemovalAck> {
        use crate::network::rpc::ShardRemovalAck;

        let _topology_guard = self.topology_lock.lock().await;
        let is_next_change = self.sync_missed_changes(broadcast.new_epoch).await;

        // The shard is going away even if the slots are up to date already. Removed
        // shards never come back.
        self.mark_shard_removing(broadcast.shard_id);

        // Epoch protection: reject stale broadcasts
        let current_epoch = self.get_slot_table_epoch();
        if broadcast.new_epoch <= current_epoch {
            tracing::debug!(
                node_id = self.node_id,
                broadcast_epoch = broadcast.new_epoch,
                current_epoch,
                shard_id = broadcast.shard_id,
                "Ignoring stale shard removal broadcast"
            );
            return Ok(ShardRemovalAck::success(
                broadcast.request_id,
                current_epoch,
            ));
        }
        if !is_next_change {
            return Ok(ShardRemovalAck::error(
                broadcast.request_id,
                current_epoch,
                MISSED_CHANGE,
            ));
        }

        tracing::info!(
            node_id = self.node_id,
            shard_id = broadcast.shard_id,
            new_epoch = broadcast.new_epoch,
            originator = broadcast.originator_node,
            slots_reassigned = broadcast.slot_reassignments.len(),
            "Received shard removal broadcast"
        );

        // Update slot table with reassignments
        let migrator = self.slot_migrator();
        let _paused = pause_steps(&migrator).await;
        if let Some(slot_table) = self.slot_table.read().as_ref() {
            // Build a reassignment structure
            let mut reassignment = super::slot_table::SlotReassignment::new(
                super::slot_table::Epoch::new(broadcast.new_epoch),
            );

            for (slot_id, new_owner) in &broadcast.slot_reassignments {
                // The "from" shard is the one being removed
                reassignment.add_move(*slot_id, broadcast.shard_id, *new_owner);
            }

            // Apply the reassignment
            slot_table.apply_reassignment(&reassignment);

            // Replace the migrations that the change has made obsolete
            if let Some(migrator) = &migrator {
                migrator.sync_from_slot_table();
            }
        }

        let new_epoch = self.get_slot_table_epoch();
        tracing::info!(
            node_id = self.node_id,
            shard_id = broadcast.shard_id,
            new_epoch,
            "Applied shard removal broadcast"
        );

        Ok(ShardRemovalAck::success(broadcast.request_id, new_epoch))
    }

    /// Record that another node has started to remove a shard.
    fn mark_shard_removing(&self, shard_id: ShardId) {
        // Mark shard as Removing in router (if we have it locally)
        if let Some(shard) = self.router.get_shard(shard_id) {
            shard.set_state(ShardState::Removing);
            tracing::info!(
                node_id = self.node_id,
                shard_id,
                "Marked shard as Removing from broadcast"
            );
        }

        // Note: We do NOT call control_plane.remove_shard() here because the
        // originating node already computed the slot reassignments, and calling it
        // would redistribute the slots again. Just record that the shard is
        // draining, so that it is garbage collected here as well.
        if let Some(control_plane) = self.slot_control_plane.read().as_ref() {
            control_plane.mark_draining(shard_id);
        }
    }

    /// Get the right to make the next topology change on this node.
    ///
    /// Hold the returned guard until the slot table is changed.
    async fn begin_topology_change(
        &self,
        epochs: Option<&dyn TopologyEpochs>,
    ) -> Result<tokio::sync::MutexGuard<'_, ()>> {
        let Some(epochs) = epochs else {
            return Ok(self.topology_lock.lock().await);
        };
        loop {
            // Not under the lock: changes of other nodes have to come in meanwhile
            let epoch = epochs.claim_next(self).await?;
            let guard = self.topology_lock.lock().await;
            self.sync_missed_changes(epoch).await;
            if self.get_slot_table_epoch() < epoch {
                if let Some(slot_table) = self.slot_table.read().as_ref() {
                    slot_table.advance_epoch_to(epoch - 1);
                }
                return Ok(guard);
            }
            // Another node did not wait for this change any longer
        }
    }

    /// Catch up on topology changes this node has not heard of, given the epoch of
    /// one it just received.
    ///
    /// Returns false if that did not work. The received change must not be applied
    /// then: with its epoch this node would look up to date, so it would never ask for
    /// the missed one again and send clients to the wrong shards for good.
    async fn sync_missed_changes(&self, received_epoch: u64) -> bool {
        let current_epoch = self.get_slot_table_epoch();
        if !self.is_slot_routing_enabled() || received_epoch <= current_epoch + 1 {
            return true;
        }
        tracing::info!(
            node_id = self.node_id,
            current_epoch,
            received_epoch,
            "Missed topology changes, syncing from peers"
        );
        // The received change is applied separately
        self.sync_with_newest_peer(received_epoch - 1).await;
        received_epoch <= self.get_slot_table_epoch() + 1
    }

    /// Broadcast shard removal to all peers.
    ///
    /// Called after initiating shard removal locally to notify all cluster nodes.
    /// Best-effort: failures are logged but don't block the operation.
    pub async fn broadcast_shard_removal(
        &self,
        shard_id: ShardId,
        slot_reassignments: Vec<(SlotId, ShardId)>,
        new_epoch: u64,
    ) -> Result<()> {
        use crate::network::rpc::ShardRemovalBroadcast;

        let peers = self.get_known_peers();
        if peers.is_empty() {
            tracing::debug!(
                node_id = self.node_id,
                shard_id,
                "No peers to broadcast shard removal to"
            );
            return Ok(());
        }

        let request_id = self.next_request_id();
        let broadcast = ShardRemovalBroadcast::new(
            request_id,
            shard_id,
            slot_reassignments,
            new_epoch,
            self.node_id,
        );

        let msg = crate::network::rpc::Message::ShardRemovalBroadcast(broadcast);

        // Fan-out to all peers using shard forwarder's transport
        // Use a timeout to prevent hanging if a peer is slow/unreachable
        let broadcast_timeout = std::time::Duration::from_secs(5);
        let mut success_count = 0;

        tracing::debug!(
            node_id = self.node_id,
            shard_id,
            peer_count = peers.len(),
            "Starting shard removal broadcast to peers"
        );

        for peer_id in &peers {
            if let Some(peer_addr) = self.get_node_address(*peer_id) {
                tracing::debug!(
                    node_id = self.node_id,
                    peer = peer_id,
                    %peer_addr,
                    "Sending removal broadcast to peer"
                );

                let send_result = tokio::time::timeout(
                    broadcast_timeout,
                    self.shard_forwarder
                        .send_raw_message(*peer_id, peer_addr, msg.clone()),
                )
                .await;

                match send_result {
                    Ok(Ok(_)) => {
                        tracing::debug!(
                            node_id = self.node_id,
                            peer = peer_id,
                            "Removal broadcast sent successfully"
                        );
                        success_count += 1;
                    }
                    Ok(Err(e)) => {
                        tracing::warn!(
                            peer = peer_id,
                            error = %e,
                            "Failed to send shard removal broadcast"
                        );
                    }
                    Err(_) => {
                        tracing::warn!(peer = peer_id, "Timeout sending shard removal broadcast");
                    }
                }
            } else {
                tracing::warn!(
                    peer = peer_id,
                    "No address known for peer, skipping removal broadcast"
                );
            }
        }

        tracing::info!(
            node_id = self.node_id,
            shard_id,
            new_epoch,
            peers_notified = success_count,
            total_peers = peers.len(),
            "Broadcast shard removal"
        );

        Ok(())
    }

    /// Handle topology request from another node.
    ///
    /// Returns the current topology state so the requesting node can catch up.
    pub fn handle_get_topology(&self, request: GetTopologyRequest) -> TopologyResponse {
        use super::slot_control_plane::ShardState;

        // Epoch and assignments have to come from the same snapshot. Read the shards
        // afterwards: every shard a slot points to is registered by then.
        let snapshot = self.slot_table_snapshot();
        let current_epoch = snapshot.as_ref().map_or(0, |s| s.epoch.value());
        let slots = snapshot.map_or_else(Vec::new, |s| s.slots);

        // The router also has shards that are removed or not added yet
        let mut shard_ids = Vec::new();
        let mut draining_shard_ids = Vec::new();
        match self.slot_control_plane().map(|cp| cp.shard_info()) {
            Some(shards) => {
                for shard in shards {
                    match shard.state {
                        ShardState::Active => {}
                        ShardState::Draining { .. } => draining_shard_ids.push(shard.shard_id),
                        ShardState::Tombstone { .. } => continue,
                    }
                    shard_ids.push(shard.shard_id);
                }
            }
            None => shard_ids = self.get_all_shard_ids(),
        }

        tracing::debug!(
            node_id = self.node_id,
            requesting_node = request.requesting_node,
            request_epoch = request.current_epoch,
            our_epoch = current_epoch,
            "Responding to topology request"
        );

        TopologyResponse {
            request_id: request.request_id,
            current_epoch,
            shard_ids,
            slot_assignments: (0..).zip(slots.iter().map(|slot| slot.owner)).collect(),
            migrating_slots: (0..)
                .zip(&slots)
                .filter_map(|(slot_id, slot)| match slot.state {
                    SlotState::Migrating {
                        from, started_at, ..
                    } => Some(MigratingSlot {
                        slot_id,
                        from,
                        started_at,
                    }),
                    _ => None,
                })
                .collect(),
            draining_shard_ids,
        }
    }

    /// Handle a GetShardInfo request (for dashboard cluster comparison).
    pub fn handle_get_shard_info(
        &self,
        request: crate::network::rpc::GetShardInfoRequest,
    ) -> crate::network::rpc::ShardInfoResponse {
        use crate::network::rpc::{RemoteShardInfo, ShardInfoResponse};

        let slot_snapshot = self.slot_table_snapshot();
        let slot_epoch = slot_snapshot.as_ref().map(|s| s.epoch.value());

        let shards: Vec<RemoteShardInfo> = self
            .shard_info()
            .iter()
            .map(|info| {
                let (slot_count, incoming_slots, outgoing_slots) =
                    if let Some(ref snapshot) = slot_snapshot {
                        if let Some(shard_slot_info) = snapshot.shard_info.get(&info.shard_id) {
                            (
                                shard_slot_info.owned_slots.len(),
                                shard_slot_info.incoming_slots.len(),
                                shard_slot_info.outgoing_slots.len(),
                            )
                        } else {
                            (0, 0, 0)
                        }
                    } else {
                        (0, 0, 0)
                    };

                RemoteShardInfo {
                    shard_id: info.shard_id,
                    is_active: info.state == ShardState::Active,
                    is_leader: info.leader == Some(self.node_id),
                    leader_id: info.leader,
                    entry_count: info.entry_count,
                    term: info.term,
                    slot_count,
                    incoming_slots,
                    outgoing_slots,
                }
            })
            .collect();

        tracing::debug!(
            node_id = self.node_id,
            requesting_node = request.requesting_node,
            shards = shards.len(),
            "Responding to shard info request"
        );

        ShardInfoResponse::new(request.request_id, self.node_id, shards, true, slot_epoch)
    }

    /// Handle a SlotScanRequest from another node.
    ///
    /// This is called when a node needs to scan keys from a shard that exists on this node.
    /// Used during shard removal migrations where the source shard is remote.
    pub fn handle_slot_scan_request(
        &self,
        request: crate::network::rpc::SlotScanRequest,
    ) -> crate::network::rpc::SlotScanResponse {
        use crate::network::rpc::SlotScanResponse;

        let shard_id = request.shard_id;
        let slot_id = request.slot_id as u16;

        // Get the shard
        let shard = match self.router.get_shard(shard_id) {
            Some(s) => s,
            None => {
                tracing::warn!(
                    shard_id,
                    node_id = self.node_id,
                    "SlotScanRequest for non-existent shard"
                );
                return SlotScanResponse::error(
                    request.request_id,
                    format!("Shard {} not found on node {}", shard_id, self.node_id),
                );
            }
        };

        // Scan the slot keys from local storage
        let storage = shard.storage();

        // Enable slot indexing if not already enabled
        if !storage.has_slot_indexing() {
            storage.set_total_slots(self.config.total_slots as u16);
            storage.enable_slot_indexing();
        }

        let (keys, next_cursor) =
            storage.scan_slot_keys(slot_id, request.cursor.as_deref(), request.limit);

        let keys_vec: Vec<Vec<u8>> = keys.into_iter().map(|k| k.to_vec()).collect();
        let next_cursor_vec = next_cursor.map(|c| c.to_vec());

        tracing::debug!(
            shard_id,
            slot_id,
            keys_found = keys_vec.len(),
            "SlotScanRequest handled"
        );

        SlotScanResponse::success(request.request_id, keys_vec, next_cursor_vec)
    }

    /// Send a remote slot scan request and wait for the response.
    ///
    /// This is used during slot migration when the source shard is on a remote node.
    pub async fn remote_slot_scan(
        &self,
        target_node: NodeId,
        shard_id: u32,
        slot_id: u16,
        cursor: Option<&[u8]>,
        limit: usize,
    ) -> Result<(Vec<Vec<u8>>, Option<Vec<u8>>)> {
        Self::scan_remote_slot(
            &self.shard_forwarder,
            target_node,
            shard_id,
            slot_id,
            cursor.map(|c| c.to_vec()),
            limit,
        )
        .await
    }

    /// Scan a slot on another node.
    ///
    /// The peer answers on the connection that carried the request. The shared
    /// peer connections are write-only, so this uses a request-response one.
    async fn scan_remote_slot(
        shard_forwarder: &ShardForwarder,
        target_node: NodeId,
        shard_id: ShardId,
        slot_id: SlotId,
        cursor: Option<Vec<u8>>,
        limit: usize,
    ) -> Result<(Vec<Vec<u8>>, Option<Vec<u8>>)> {
        let target_addr = shard_forwarder
            .get_node_address(target_node)
            .ok_or_else(|| Error::Config(format!("No address known for node {}", target_node)))?;

        // One request per connection at a time, so the request ID is not needed
        // to match the response.
        let request = SlotScanRequest::new(0, shard_id, u32::from(slot_id), cursor, limit);
        let response = shard_forwarder
            .send_raw_message_with_response(
                target_node,
                target_addr,
                Message::SlotScanRequest(request),
            )
            .await?;

        match response {
            Message::SlotScanResponse(response) if response.success => {
                Ok((response.keys, response.next_cursor))
            }
            Message::SlotScanResponse(response) => Err(Error::RemoteError(
                response
                    .error
                    .unwrap_or_else(|| "Remote scan failed".into()),
            )),
            _ => Err(Error::Internal(
                "Unexpected response to slot scan request".into(),
            )),
        }
    }

    /// Regularly catch up on topology changes whose broadcast did not arrive.
    ///
    /// Runs until the coordinator is shut down or dropped. Does nothing if it is
    /// running already.
    pub async fn run_topology_sync(coordinator: Weak<Self>) {
        let is_first = coordinator
            .upgrade()
            .is_some_and(|c| !c.topology_sync_started.swap(true, Ordering::SeqCst));
        if !is_first {
            return;
        }

        loop {
            tokio::time::sleep(TOPOLOGY_SYNC_INTERVAL).await;
            let Some(coordinator) = coordinator.upgrade() else {
                break;
            };
            if !coordinator.is_running() {
                break;
            }
            let _topology_guard = coordinator.topology_lock.lock().await;
            if let Err(e) = coordinator.sync_cluster_state().await {
                tracing::debug!(error = %e, "Failed to sync cluster state");
            }
        }
    }

    /// Synchronize cluster state on startup or when detecting epoch mismatch.
    ///
    /// This pulls the latest topology from the peers to catch up on any topology
    /// changes that were missed.
    pub async fn sync_cluster_state(&self) -> Result<()> {
        self.sync_with_newest_peer(u64::MAX).await;
        Ok(())
    }

    /// Take over the topology of the peer that has seen the most changes, or of the
    /// first one found that has reached `sufficient_epoch`.
    async fn sync_with_newest_peer(&self, sufficient_epoch: u64) {
        let current_epoch = self.get_slot_table_epoch();
        let mut requests: FuturesUnordered<_> = self
            .get_known_peers()
            .into_iter()
            .map(|peer_id| async move {
                let response = self.request_topology(peer_id, current_epoch).await;
                (peer_id, response)
            })
            .collect();

        let mut newest: Option<(NodeId, TopologyResponse)> = None;
        while let Some((peer_id, response)) = requests.next().await {
            let response = match response {
                Ok(response) => response,
                Err(e) => {
                    tracing::warn!(peer = peer_id, error = %e, "Failed to get topology from peer");
                    continue;
                }
            };
            let is_sufficient = response.current_epoch >= sufficient_epoch;
            if newest.as_ref().map_or(true, |(_, best)| {
                response.current_epoch > best.current_epoch
            }) {
                newest = Some((peer_id, response));
            }
            if is_sufficient {
                break;
            }
        }

        match newest {
            // The epoch may have changed while the peers were asked
            Some((peer_id, topology)) if topology.current_epoch > self.get_slot_table_epoch() => {
                self.adopt_topology(peer_id, topology).await;
            }
            _ => tracing::debug!(
                node_id = self.node_id,
                "Cluster state sync complete (no updates needed or available)"
            ),
        }
    }

    /// Ask a peer for its topology.
    async fn request_topology(
        &self,
        peer_id: NodeId,
        current_epoch: u64,
    ) -> Result<TopologyResponse> {
        let peer_addr = self
            .get_node_address(peer_id)
            .ok_or_else(|| Error::Config(format!("No address known for node {}", peer_id)))?;
        let request = GetTopologyRequest::new(self.next_request_id(), self.node_id, current_epoch);
        let response = self
            .shard_forwarder
            .send_raw_message_with_response(peer_id, peer_addr, Message::GetTopology(request))
            .await?;
        match response {
            Message::TopologyResponse(response) => Ok(response),
            _ => Err(Error::Internal(
                "Unexpected response to topology request".into(),
            )),
        }
    }

    /// Take over the topology of a peer that has seen more changes than this node.
    async fn adopt_topology(&self, peer_id: NodeId, topology: TopologyResponse) {
        tracing::info!(
            node_id = self.node_id,
            peer = peer_id,
            peer_epoch = topology.current_epoch,
            local_epoch = self.get_slot_table_epoch(),
            shards = topology.shard_ids.len(),
            "Catching up from peer with newer epoch"
        );

        // Create any missing shards
        for &shard_id in &topology.shard_ids {
            if self.router.get_shard(shard_id).is_none() {
                if let Err(e) = self.create_shard(shard_id).await {
                    if !matches!(e, Error::ShardAlreadyExists(_)) {
                        tracing::warn!(shard_id, error = %e, "Failed to create shard during sync");
                    }
                }
            }
        }

        // Register the peer's shards so they can be removed later. Do it before a slot
        // points to them, see `handle_get_topology`.
        if let Some(control_plane) = self.slot_control_plane() {
            for &shard_id in &topology.shard_ids {
                let slots = topology.slot_assignments.iter();
                let slot_count = slots.filter(|(_, owner)| *owner == shard_id).count();
                control_plane.register_remote_shard(shard_id, slot_count);
            }
        }

        // Take over the peer's epoch as well. Counting up a local one could overtake
        // the cluster and make this node reject later broadcasts as stale.
        let Some(slot_table) = self.slot_table() else {
            return;
        };
        let migrator = self.slot_migrator();
        let _paused = pause_steps(&migrator).await;
        let migrations = slot_table.adopt(
            Epoch::new(topology.current_epoch),
            &topology.slot_assignments,
            &topology.migrating_slots,
        );
        if let Some(migrator) = &migrator {
            for migrating in &topology.migrating_slots {
                // The Raft log of the owner can hold the completion of an earlier
                // migration that this node has not seen
                let owner = slot_table.slot_owner(migrating.slot_id);
                migrator.note_completion(migrating.slot_id, owner, migrating.started_at);
            }
            migrator.register_from_reassignment(&migrations);
            // End the migrations that were completed elsewhere
            migrator.sync_from_slot_table();
        }
        tracing::info!(
            node_id = self.node_id,
            migrations = migrations.len(),
            "Applied topology updates from sync"
        );

        // The peer has seen every change this node has, so a shard it does not know
        // was removed. As an active one it would be given slots again.
        let shards = self.slot_control_plane().map(|cp| cp.shard_info());
        for shard in shards.unwrap_or_default() {
            let is_removed = !topology.shard_ids.contains(&shard.shard_id)
                || topology.draining_shard_ids.contains(&shard.shard_id);
            if shard.state.is_active() && is_removed {
                self.mark_shard_removing(shard.shard_id);
            }
        }
    }

    // ==================== End Shard Coordination Broadcast ====================

    // ==================== End Slot-Based Routing ====================
}

/// Builder for Multi-Raft coordinator.
pub struct MultiRaftBuilder {
    node_id: NodeId,
    config: MultiRaftConfig,
    metrics: Option<Arc<CacheMetrics>>,
    local_raft_addr: String,
    per_shard_raft_enabled: bool,
    node_router: Option<Arc<NodeMessageRouter>>,
    seed_nodes: Vec<(NodeId, std::net::SocketAddr)>,
}

impl MultiRaftBuilder {
    /// Create a new builder.
    pub fn new(node_id: NodeId) -> Self {
        Self {
            node_id,
            config: MultiRaftConfig::default(),
            metrics: None,
            local_raft_addr: "127.0.0.1:9000".to_string(),
            per_shard_raft_enabled: false,
            node_router: None,
            seed_nodes: Vec::new(),
        }
    }

    /// Set the seed nodes (peers) for automatic registration during init.
    pub fn with_seed_nodes(mut self, seed_nodes: Vec<(NodeId, std::net::SocketAddr)>) -> Self {
        self.seed_nodes = seed_nodes;
        self
    }

    /// Set the number of shards.
    pub fn num_shards(mut self, num_shards: u32) -> Self {
        self.config.num_shards = num_shards;
        self
    }

    /// Set the total number of slots for slot-based routing.
    pub fn total_slots(mut self, total_slots: usize) -> Self {
        self.config.total_slots = total_slots;
        self
    }

    /// Set the replica factor.
    pub fn replica_factor(mut self, factor: usize) -> Self {
        self.config.replica_factor = factor;
        self
    }

    /// Set the shard capacity.
    pub fn shard_capacity(mut self, capacity: u64) -> Self {
        self.config.shard_capacity = capacity;
        self
    }

    /// Set the default TTL.
    pub fn default_ttl(mut self, ttl: Duration) -> Self {
        self.config.default_ttl = Some(ttl);
        self
    }

    /// Set the default time-to-idle.
    pub fn default_tti(mut self, tti: Duration) -> Self {
        self.config.default_tti = Some(tti);
        self
    }

    /// Set the Raft configuration for per-shard Raft groups.
    pub fn shard_raft_config(mut self, config: ShardRaftConfig) -> Self {
        self.config.shard_raft_config = config;
        self
    }

    /// Set how long shard leader updates are batched before broadcasting.
    pub fn leader_broadcast_debounce(mut self, debounce: Duration) -> Self {
        self.config.leader_broadcast_debounce = debounce;
        self
    }

    /// Set the metrics instance.
    pub fn metrics(mut self, metrics: Arc<CacheMetrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    /// Disable auto-initialization of shards.
    pub fn no_auto_init(mut self) -> Self {
        self.config.auto_init_shards = false;
        self
    }

    /// Set the local Raft address.
    pub fn local_raft_addr(mut self, addr: impl Into<String>) -> Self {
        self.local_raft_addr = addr.into();
        self
    }

    /// Enable per-shard Raft replication (Phase 2).
    pub fn per_shard_raft(mut self, enabled: bool) -> Self {
        self.per_shard_raft_enabled = enabled;
        self
    }

    /// Set the node message router for shared connections.
    ///
    /// When set, per-shard Raft will share TCP connections with the main
    /// Raft group via this router. This is recommended for production use.
    pub fn with_node_router(mut self, router: Arc<NodeMessageRouter>) -> Self {
        self.node_router = Some(router);
        self
    }

    /// Build the coordinator.
    pub fn build(self) -> MultiRaftCoordinator {
        let metrics = self
            .metrics
            .unwrap_or_else(|| Arc::new(CacheMetrics::new()));
        let coordinator = MultiRaftCoordinator::new_with_addr(
            self.node_id,
            self.config,
            metrics,
            self.local_raft_addr,
        );

        // Set node router if provided
        if let Some(router) = self.node_router {
            coordinator.set_node_router(router);
        }

        coordinator
    }

    /// Build and initialize the coordinator with optional per-shard Raft.
    pub async fn build_and_init(self) -> Result<MultiRaftCoordinator> {
        let enable_per_shard_raft = self.per_shard_raft_enabled;
        let node_router = self.node_router.clone();
        let seed_nodes = self.seed_nodes.clone();
        let node_id = self.node_id;
        let coordinator = self.build();

        // Set node router if provided (already done in build, but keeping for clarity)
        if let Some(router) = node_router {
            coordinator.set_node_router(router);
        }

        // Initialize per-shard Raft infrastructure if enabled
        if enable_per_shard_raft {
            coordinator.init_shard_raft_infrastructure().await?;

            // Register peer addresses with the coordinator and shard transport
            for (peer_id, peer_addr) in &seed_nodes {
                if *peer_id != node_id {
                    coordinator.register_node_address(*peer_id, *peer_addr);
                    coordinator
                        .add_shard_transport_peer(*peer_id, *peer_addr)
                        .await;
                }
            }
        }

        coordinator.init().await?;

        // Start the shard Raft manager if enabled
        if enable_per_shard_raft {
            coordinator.start_shard_raft_manager().await?;
        }

        Ok(coordinator)
    }
}

// ============================================================================
// MultiRaftShardController - Real ShardRaftController implementation
// ============================================================================

/// How long to wait for a membership change or leader transfer to take effect.
const MEMBERSHIP_CHANGE_TIMEOUT: Duration = Duration::from_secs(30);

/// A ShardRaftController that changes the membership of the shards' Raft groups.
///
/// It needs per-shard Raft. Run a migration on the node that leads the shard,
/// because only the leader knows the progress of a learner. The target node must
/// host the shard already, which it does if it was started with the same shards.
#[derive(Debug)]
pub struct MultiRaftShardController {
    /// Reference to the coordinator.
    coordinator: Arc<MultiRaftCoordinator>,
}

impl MultiRaftShardController {
    /// Create a new controller backed by the given coordinator.
    pub fn new(coordinator: Arc<MultiRaftCoordinator>) -> Self {
        Self { coordinator }
    }

    /// Get the Raft group of a shard.
    fn raft_group(&self, shard_id: ShardId) -> Result<Arc<RaftNode>> {
        let shard = self
            .coordinator
            .get_shard(shard_id)
            .ok_or(Error::ShardNotFound(shard_id))?;
        let shard_raft = shard.raft_node().ok_or_else(|| {
            Error::Config("Changing shard replicas needs per-shard Raft".to_string())
        })?;
        Ok(shard_raft.raft_node().clone())
    }

    /// Change the membership of a shard's Raft group and record the result.
    async fn change_membership(
        &self,
        shard_id: ShardId,
        change_type: ConfChangeType,
        node_id: NodeId,
        node_addr: Option<SocketAddr>,
    ) -> Result<()> {
        let raft = self.raft_group(shard_id)?;
        raft.change_membership(change_type, node_id, node_addr, MEMBERSHIP_CHANGE_TIMEOUT)
            .await?;

        if let Some(shard) = self.coordinator.get_shard(shard_id) {
            if change_type == ConfChangeType::RemoveNode {
                shard.remove_member(node_id);
            } else {
                shard.add_member(node_id);
            }
        }
        self.coordinator
            .shard_registry()
            .set_replicas(shard_id, raft.voters());
        tracing::info!(shard_id, node_id, ?change_type, "Changed shard Raft group");
        Ok(())
    }
}

#[async_trait::async_trait]
impl ShardRaftController for MultiRaftShardController {
    async fn add_learner(
        &self,
        shard_id: ShardId,
        node_id: NodeId,
        node_addr: SocketAddr,
    ) -> Result<()> {
        let raft = self.raft_group(shard_id)?;
        if raft.voters().contains(&node_id) {
            // Adding it as a learner would take its vote away
            return Err(Error::Internal(format!(
                "Node {} is already a voter of shard {}",
                node_id, shard_id
            )));
        }

        raft.transport().add_peer(node_id, node_addr).await;
        self.change_membership(
            shard_id,
            ConfChangeType::AddLearnerNode,
            node_id,
            Some(node_addr),
        )
        .await
    }

    async fn promote_to_voter(&self, shard_id: ShardId, node_id: NodeId) -> Result<()> {
        if !self.is_learner(shard_id, node_id).await? && !self.is_voter(shard_id, node_id).await? {
            return Err(Error::Internal(format!(
                "Node {} is not a member of shard {}",
                node_id, shard_id
            )));
        }
        let node_addr = self.coordinator.get_node_address(node_id);
        self.change_membership(shard_id, ConfChangeType::AddNode, node_id, node_addr)
            .await
    }

    async fn remove_node(&self, shard_id: ShardId, node_id: NodeId) -> Result<()> {
        self.change_membership(shard_id, ConfChangeType::RemoveNode, node_id, None)
            .await
    }

    async fn transfer_leader(&self, shard_id: ShardId, to_node: NodeId) -> Result<()> {
        self.raft_group(shard_id)?
            .transfer_leadership(to_node, MEMBERSHIP_CHANGE_TIMEOUT)
            .await?;
        self.coordinator.set_shard_leader(shard_id, to_node);
        tracing::info!(shard_id, to_node, "Transferred shard leadership");
        Ok(())
    }

    async fn get_leader(&self, shard_id: ShardId) -> Result<Option<NodeId>> {
        Ok(self.raft_group(shard_id)?.leader_id())
    }

    async fn get_learner_progress(
        &self,
        shard_id: ShardId,
        learner_id: NodeId,
    ) -> Result<(u64, u64, bool)> {
        let raft = self.raft_group(shard_id)?;
        let matched = raft.matched_index(learner_id).ok_or(RaftError::NotLeader {
            leader: raft.leader_id(),
        })?;
        // The learner has nothing in common with the leader's log until it has
        // received the first entries or a snapshot
        Ok((matched, raft.commit_index(), matched > 0))
    }

    async fn get_commit_index(&self, shard_id: ShardId) -> Result<u64> {
        Ok(self.raft_group(shard_id)?.commit_index())
    }

    async fn is_voter(&self, shard_id: ShardId, node_id: NodeId) -> Result<bool> {
        Ok(self.raft_group(shard_id)?.voters().contains(&node_id))
    }

    async fn is_learner(&self, shard_id: ShardId, node_id: NodeId) -> Result<bool> {
        Ok(self.raft_group(shard_id)?.learners().contains(&node_id))
    }

    async fn get_voters(&self, shard_id: ShardId) -> Result<Vec<NodeId>> {
        Ok(self.raft_group(shard_id)?.voters())
    }

    async fn get_learners(&self, shard_id: ShardId) -> Result<Vec<NodeId>> {
        Ok(self.raft_group(shard_id)?.learners())
    }

    fn list_shards_with_learners(&self) -> Result<Vec<(ShardId, Vec<NodeId>)>> {
        let Some(manager) = self.coordinator.shard_raft_manager() else {
            return Ok(Vec::new());
        };
        Ok(manager
            .all_shards()
            .iter()
            .map(|shard| (shard.shard_id(), shard.raft_node().learners()))
            .filter(|(_, learners)| !learners.is_empty())
            .collect())
    }

    fn remove_learner(&self, shard_id: ShardId, node_id: NodeId) -> Result<()> {
        let raft = self.raft_group(shard_id)?;
        if raft.voters().contains(&node_id) {
            return Err(Error::Internal(format!(
                "Node {} is a voter of shard {}, not a learner",
                node_id, shard_id
            )));
        }
        raft.submit_conf_change(ConfChangeType::RemoveNode, node_id, None)?;
        if let Some(shard) = self.coordinator.get_shard(shard_id) {
            shard.remove_member(node_id);
        }
        tracing::info!(shard_id, node_id, "Removing learner from shard Raft group");
        Ok(())
    }
}

// ============================================================================
// Shard data transfer between nodes
// ============================================================================

impl MultiRaftCoordinator {
    /// Read a batch of a local shard's entries in key order.
    ///
    /// Returns the entries and whether they are the last ones. An entry larger
    /// than `max_bytes` is returned alone, so that a transfer always advances.
    fn read_shard_batch(
        &self,
        shard_id: ShardId,
        last_key: Option<&[u8]>,
        batch_size: usize,
        max_bytes: usize,
    ) -> Result<(Vec<TransferEntry>, bool)> {
        let shard = self
            .router
            .get_shard(shard_id)
            .ok_or(Error::ShardNotFound(shard_id))?;

        let mut remaining = shard.storage().collect_entries_with_expiration();
        remaining.retain(|(key, _, _)| last_key.map_or(true, |last| key.as_ref() > last));
        remaining.sort_unstable_by(|a, b| a.0.cmp(&b.0));

        let total = remaining.len();
        let mut bytes = 0;
        let entries: Vec<TransferEntry> = remaining
            .into_iter()
            .take(batch_size)
            .enumerate()
            .take_while(|(i, (key, value, _))| {
                bytes += key.len() + value.len();
                *i == 0 || bytes <= max_bytes
            })
            .map(|(_, (key, value, expires_at_ms))| match expires_at_ms {
                Some(ms) => {
                    TransferEntry::with_expiration(key, value, ms.saturating_mul(1_000_000))
                }
                None => TransferEntry::new(key, value),
            })
            .collect();
        let is_final = entries.len() == total;
        Ok((entries, is_final))
    }

    /// Set the proposer for migration commands and answer proposals that other
    /// nodes forward to it.
    ///
    /// Call this after enabling orchestration.
    pub fn set_rpc_migration_proposer(&self, proposer: Arc<RpcMigrationRaftProposer>) {
        *self.rpc_migration_proposer.write() = Some(proposer.clone());
        self.set_migration_raft_proposer(proposer);
    }

    /// Handle a migration message from another node.
    ///
    /// Returns the response for requests that are answered on their connection.
    pub fn handle_migration_message(
        &self,
        msg: Message,
        transport: &Arc<dyn RaftMessageSender>,
    ) -> Option<Message> {
        match msg {
            Message::MigrationFetchRequest(req) => {
                let response = match self.read_shard_batch(
                    req.shard_id,
                    req.last_key.as_deref(),
                    req.batch_size,
                    MAX_BATCH_BYTES,
                ) {
                    Ok((entries, is_final)) => MigrationFetchResponse::success(
                        req.request_id,
                        entries
                            .into_iter()
                            .map(|e| MigrationEntry::new(e.key, e.value, e.expires_at_nanos))
                            .collect(),
                        is_final,
                        0, // Sequence set by caller
                    ),
                    Err(e) => MigrationFetchResponse::error(req.request_id, e.to_string()),
                };
                Some(Message::MigrationFetchResponse(response))
            }
            Message::MigrationShardStatsRequest(req) => {
                let response = match self.router.get_shard(req.shard_id) {
                    Some(shard) => MigrationShardStatsResponse::success(
                        req.request_id,
                        shard.storage().entry_count(),
                        shard.storage().weighted_size(),
                    ),
                    None => MigrationShardStatsResponse::error(
                        req.request_id,
                        Error::ShardNotFound(req.shard_id).to_string(),
                    ),
                };
                Some(Message::MigrationShardStatsResponse(response))
            }
            Message::MigrationProposalForward(req) => {
                let proposer = self.rpc_migration_proposer.read().clone();
                let transport = transport.clone();
                tokio::spawn(async move {
                    let origin_node = req.origin_node;
                    let response = match proposer {
                        Some(proposer) => proposer.handle_forward_request(req).await,
                        None => MigrationProposalForwardResponse::error(
                            req.request_id,
                            "No migration proposer set",
                        ),
                    };
                    let response = Message::MigrationProposalForwardResponse(response);
                    if let Err(e) = transport.send_message(origin_node, response).await {
                        tracing::warn!(origin_node, error = %e, "Failed to answer forwarded proposal");
                    }
                });
                None
            }
            Message::MigrationProposalForwardResponse(response) => {
                if let Some(proposer) = self.rpc_migration_proposer.read().as_ref() {
                    proposer.handle_forward_response(response);
                }
                None
            }
            // Data is always applied by the node that fetched it
            Message::MigrationApplyRequest(req) => Some(Message::MigrationApplyResponse(
                MigrationApplyResponse::error(req.request_id, "Fetch the data instead"),
            )),
            _ => None,
        }
    }
}

/// Lets an `RpcDataTransporter` on this node read and write its shards.
#[async_trait::async_trait]
impl ShardAccessor for MultiRaftCoordinator {
    async fn fetch_entries(
        &self,
        shard_id: ShardId,
        last_key: Option<&[u8]>,
        batch_size: usize,
        max_bytes: usize,
    ) -> Result<(Vec<TransferEntry>, bool)> {
        self.read_shard_batch(shard_id, last_key, batch_size, max_bytes)
    }

    /// Keys the shard already has are kept, because clients may write to it while
    /// the transfer is running.
    async fn apply_entries(&self, shard_id: ShardId, entries: Vec<TransferEntry>) -> Result<u64> {
        let shard = self
            .router
            .get_shard(shard_id)
            .ok_or(Error::ShardNotFound(shard_id))?;
        let count = entries.len() as u64;
        for entry in entries {
            let imported = shard
                .execute_write(CacheCommand::Import {
                    key: entry.key,
                    value: entry.value,
                    expires_at_ms: entry.expires_at_nanos.map(|nanos| nanos / 1_000_000),
                })
                .await;
            match imported {
                // The shard has given the slot away and does not need the entry
                Ok(()) | Err(Error::SlotMoved { .. }) => {}
                Err(e) => return Err(e),
            }
        }
        Ok(count)
    }

    async fn overwrite_entries(
        &self,
        shard_id: ShardId,
        entries: Vec<TransferEntry>,
    ) -> Result<u64> {
        let shard = self
            .router
            .get_shard(shard_id)
            .ok_or(Error::ShardNotFound(shard_id))?;
        let count = entries.len() as u64;
        for entry in entries {
            shard
                .execute_write(CacheCommand::Put {
                    key: entry.key,
                    value: entry.value,
                    expires_at_ms: entry.expires_at_nanos.map(|nanos| nanos / 1_000_000),
                })
                .await?;
        }
        Ok(count)
    }

    async fn get_entry_count(&self, shard_id: ShardId) -> Result<u64> {
        let shard = self
            .router
            .get_shard(shard_id)
            .ok_or(Error::ShardNotFound(shard_id))?;
        Ok(shard.storage().entry_count())
    }

    async fn get_size_bytes(&self, shard_id: ShardId) -> Result<u64> {
        let shard = self
            .router
            .get_shard(shard_id)
            .ok_or(Error::ShardNotFound(shard_id))?;
        Ok(shard.storage().weighted_size())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_coordinator_creation() {
        let metrics = Arc::new(CacheMetrics::new());
        let config = MultiRaftConfig::new(4);
        let coordinator = MultiRaftCoordinator::new(1, config, metrics);

        assert_eq!(coordinator.state(), CoordinatorState::Initializing);
        assert_eq!(coordinator.node_id(), 1);
    }

    #[tokio::test]
    async fn test_coordinator_init() {
        let coordinator = MultiRaftBuilder::new(1)
            .num_shards(4)
            .build_and_init()
            .await
            .unwrap();

        assert_eq!(coordinator.state(), CoordinatorState::Running);
        assert!(coordinator.is_running());

        let stats = coordinator.stats();
        assert_eq!(stats.total_shards, 4);
        assert_eq!(stats.active_shards, 4);
    }

    #[tokio::test]
    async fn test_coordinator_operations() {
        let coordinator = MultiRaftBuilder::new(1)
            .num_shards(4)
            .build_and_init()
            .await
            .unwrap();

        // Test put/get
        coordinator.put("key1", "value1").await.unwrap();
        let result = coordinator.get(b"key1").await.unwrap();
        assert_eq!(result, Some(Bytes::from("value1")));

        // Test put_with_ttl
        coordinator
            .put_with_ttl("key2", "value2", Duration::from_secs(60))
            .await
            .unwrap();
        let result = coordinator.get(b"key2").await.unwrap();
        assert_eq!(result, Some(Bytes::from("value2")));

        // Test delete
        coordinator.delete(b"key1").await.unwrap();
        let result = coordinator.get(b"key1").await.unwrap();
        assert_eq!(result, None);
    }

    #[tokio::test]
    async fn test_coordinator_stats() {
        let coordinator = MultiRaftBuilder::new(1)
            .num_shards(4)
            .build_and_init()
            .await
            .unwrap();

        // Perform some operations
        for i in 0..100 {
            let key = format!("key-{}", i);
            let value = format!("value-{}", i);
            coordinator.put(key, value).await.unwrap();
        }

        // Run pending tasks on all shards to ensure entries are counted
        for shard in coordinator.router().all_shards() {
            shard.storage().run_pending_tasks().await;
        }

        // Wait a bit for Moka's async operations to complete
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;

        // Run pending tasks again
        for shard in coordinator.router().all_shards() {
            shard.storage().run_pending_tasks().await;
        }

        let stats = coordinator.stats();
        // Check that entries were inserted
        assert!(
            stats.total_entries >= 90,
            "Expected at least 90 entries, got {}",
            stats.total_entries
        );
        assert!(stats.operations_total >= 100);
    }

    #[tokio::test]
    async fn test_coordinator_shard_distribution() {
        let coordinator = MultiRaftBuilder::new(1)
            .num_shards(4)
            .build_and_init()
            .await
            .unwrap();

        // Insert keys and check they go to different shards
        let mut shard_counts: HashMap<ShardId, u32> = HashMap::new();

        for i in 0..100 {
            let key = format!("key-{}", i);
            let shard_id = coordinator.shard_for_key(key.as_bytes());
            *shard_counts.entry(shard_id).or_insert(0) += 1;
        }

        // All 4 shards should have some keys
        assert_eq!(shard_counts.len(), 4);

        // Distribution should be reasonably even
        for &count in shard_counts.values() {
            assert!(count > 10, "Shard has too few keys: {}", count);
            assert!(count < 50, "Shard has too many keys: {}", count);
        }
    }

    #[tokio::test]
    async fn test_coordinator_shard_leaders() {
        let coordinator = MultiRaftBuilder::new(1)
            .num_shards(4)
            .build_and_init()
            .await
            .unwrap();

        // Set leaders
        coordinator.set_shard_leader(0, 1);
        coordinator.set_shard_leader(1, 2);
        coordinator.set_shard_leader(2, 1);
        coordinator.set_shard_leader(3, 3);

        let leaders = coordinator.shard_leaders();
        assert_eq!(leaders.get(&0), Some(&Some(1)));
        assert_eq!(leaders.get(&1), Some(&Some(2)));
        assert_eq!(leaders.get(&2), Some(&Some(1)));
        assert_eq!(leaders.get(&3), Some(&Some(3)));
    }

    #[tokio::test]
    async fn test_coordinator_shutdown() {
        let coordinator = MultiRaftBuilder::new(1)
            .num_shards(4)
            .build_and_init()
            .await
            .unwrap();

        assert!(coordinator.is_running());

        coordinator.shutdown().await.unwrap();

        assert!(!coordinator.is_running());
        assert_eq!(coordinator.state(), CoordinatorState::Stopped);

        // All shards should be stopped
        for shard in coordinator.router().all_shards() {
            assert_eq!(shard.state(), ShardState::Stopped);
        }
    }

    #[tokio::test]
    async fn test_coordinator_builder() {
        let coordinator = MultiRaftBuilder::new(1)
            .num_shards(8)
            .replica_factor(5)
            .shard_capacity(50_000)
            .default_ttl(Duration::from_secs(3600))
            .build();

        assert_eq!(coordinator.config().num_shards, 8);
        assert_eq!(coordinator.config().replica_factor, 5);
        assert_eq!(coordinator.config().shard_capacity, 50_000);
        assert_eq!(
            coordinator.config().default_ttl,
            Some(Duration::from_secs(3600))
        );
    }

    #[tokio::test]
    async fn test_coordinator_manual_shard_creation() {
        let coordinator = MultiRaftBuilder::new(1)
            .num_shards(4)
            .no_auto_init()
            .build();

        coordinator.init().await.unwrap();

        // No shards should exist yet
        assert_eq!(coordinator.stats().active_shards, 0);

        // Create shards manually
        coordinator.create_shard(0).await.unwrap();
        coordinator.create_shard(1).await.unwrap();

        assert_eq!(coordinator.stats().active_shards, 2);

        // Try to create duplicate shard
        let result = coordinator.create_shard(0).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_operations_agree_on_the_shard_with_slot_routing() {
        let coordinator = MultiRaftBuilder::new(1)
            .num_shards(4)
            .build_and_init()
            .await
            .unwrap();
        coordinator.enable_slot_routing().await.unwrap();

        // Enough keys that hash and slot routing disagree for some of them
        for i in 0..50 {
            let key = format!("key{}", i);
            coordinator
                .put_with_ttl(key.clone(), "value", Duration::from_secs(60))
                .await
                .unwrap();
            assert_eq!(
                coordinator.get(key.as_bytes()).await.unwrap(),
                Some(Bytes::from("value")),
                "{} written with a TTL",
                key
            );

            coordinator.delete(key.as_bytes()).await.unwrap();
            assert_eq!(
                coordinator.get(key.as_bytes()).await.unwrap(),
                None,
                "{} deleted",
                key
            );
        }
        coordinator.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn test_joining_node_does_not_replace_a_needed_replica() {
        let coordinator = MultiRaftBuilder::new(1).num_shards(16).build();
        coordinator.enable_raft_migration();
        for node_id in [1, 2] {
            coordinator.add_node_to_placement(node_id);
        }

        // Three replicas are wanted, so the third node gets one of each shard
        let addr = "127.0.0.1:9003".parse().unwrap();
        let planned = coordinator.handle_node_join_with_raft(3, addr).await;
        assert_eq!(planned.unwrap().len(), 16);
        for migration in coordinator.active_raft_migrations() {
            assert_eq!(migration.change.target_node, 3);
            assert!(!migration.is_transfer(), "a replica would be removed");
        }

        // The fourth node takes over replicas of others
        for shard_id in 0..16 {
            coordinator.cancel_raft_migration(shard_id).unwrap();
        }
        let addr = "127.0.0.1:9004".parse().unwrap();
        let planned = coordinator.handle_node_join_with_raft(4, addr).await;
        assert!(!planned.unwrap().is_empty());
        for migration in coordinator.active_raft_migrations() {
            assert!(migration.is_transfer());
        }
    }

    #[tokio::test]
    async fn test_transferred_entries_only_replace_when_asked() {
        let coordinator = MultiRaftBuilder::new(1)
            .num_shards(1)
            .build_and_init()
            .await
            .unwrap();
        let shard = coordinator.get_shard(0).unwrap();
        shard.put("k".into(), "client".into()).await.unwrap();

        let entries = |value: &str| vec![TransferEntry::new("k", value)];
        coordinator.apply_entries(0, entries("copy")).await.unwrap();
        assert_eq!(shard.get(b"k").await, Some("client".into()));

        coordinator
            .overwrite_entries(0, entries("newer"))
            .await
            .unwrap();
        assert_eq!(shard.get(b"k").await, Some("newer".into()));
        coordinator.shutdown().await.unwrap();
    }

    /// Without per-shard Raft there is no group to agree with on the progress.
    #[tokio::test]
    async fn test_slots_migrate_without_shard_raft() {
        let coordinator = MultiRaftBuilder::new(1)
            .num_shards(2)
            .total_slots(16)
            .build_and_init()
            .await
            .unwrap();
        coordinator.enable_slot_routing().await.unwrap();
        for i in 0..100 {
            coordinator.put(format!("k{}", i), "v").await.unwrap();
        }

        coordinator.start_slot_migration_loop();
        let added = coordinator.add_shard_dynamic(None).await.unwrap();
        coordinator.remove_shard_dynamic(0, None).await.unwrap();
        let slot_table = coordinator.slot_table().unwrap();
        for _ in 0..200 {
            if slot_table.slots_remaining_on_shard(0) == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        assert_eq!(slot_table.slots_remaining_on_shard(0), 0);
        let old_shard = coordinator.get_shard(0).unwrap();
        assert_eq!(old_shard.storage().iter().count(), 0);
        let new_shard = coordinator.get_shard(added.shard_id).unwrap();
        assert!(new_shard.storage().iter().count() > 0);
        for i in 0..100 {
            let value = coordinator.get(format!("k{}", i).as_bytes()).await.unwrap();
            assert_eq!(value, Some("v".into()), "k{}", i);
        }
        coordinator.shutdown().await.unwrap();
    }

    // ==================== Topology sync ====================

    /// Answers topology requests for a coordinator.
    struct TopologyServer(Arc<MultiRaftCoordinator>);

    impl crate::network::MessageHandler for TopologyServer {
        fn handle(&self, msg: Message) -> Option<Message> {
            match msg {
                Message::GetTopology(request) => Some(Message::TopologyResponse(
                    self.0.handle_get_topology(request),
                )),
                _ => None,
            }
        }
    }

    async fn coordinator_with_slots(node_id: NodeId) -> Arc<MultiRaftCoordinator> {
        let coordinator = MultiRaftBuilder::new(node_id)
            .num_shards(3)
            .total_slots(24)
            .build_and_init()
            .await
            .unwrap();
        coordinator.enable_slot_routing().await.unwrap();
        Arc::new(coordinator)
    }

    /// Let `coordinator` ask another one for its topology.
    async fn connect(
        coordinator: &MultiRaftCoordinator,
        peer: &Arc<MultiRaftCoordinator>,
    ) -> tokio::sync::mpsc::Sender<()> {
        let addr = SocketAddr::from(([127, 0, 0, 1], crate::testing::allocate_port()));
        let handler = Arc::new(TopologyServer(peer.clone()));
        let (server, shutdown_tx) =
            crate::network::NetworkServer::new(addr, peer.node_id(), handler);
        let listener = server.bind().await.unwrap();
        tokio::spawn(server.serve(listener));
        coordinator.register_node_address(peer.node_id(), addr);
        shutdown_tx
    }

    fn finish_migrations(coordinator: &MultiRaftCoordinator) {
        let slot_table = coordinator.slot_table().unwrap();
        for slot_id in 0..slot_table.total_slots() as SlotId {
            slot_table.mark_imported(slot_id);
        }
        coordinator
            .slot_control_plane()
            .unwrap()
            .refresh_draining_shards();
    }

    fn migration_sources(coordinator: &MultiRaftCoordinator) -> Vec<(ShardId, Option<ShardId>)> {
        let slots = coordinator.slot_table_snapshot().unwrap().slots;
        slots
            .iter()
            .map(|slot| {
                let from = slot.state.source_shard();
                (slot.owner, from.filter(|_| slot.state.is_migrating()))
            })
            .collect()
    }

    /// A node that was away while slots moved twice must not look for their data at
    /// the owner it remembers.
    #[tokio::test]
    async fn test_sync_learns_where_the_data_of_migrating_slots_is() {
        let peer = coordinator_with_slots(1).await;
        let added = peer.add_shard_dynamic(None).await.unwrap().shard_id;
        finish_migrations(&peer);
        peer.remove_shard_dynamic(added, None).await.unwrap();
        let expected = migration_sources(&peer);
        assert!(expected.iter().any(|(_, from)| *from == Some(added)));

        let coordinator = coordinator_with_slots(2).await;
        let _server = connect(&coordinator, &peer).await;
        coordinator.sync_cluster_state().await.unwrap();
        assert_eq!(migration_sources(&coordinator), expected);
        assert_eq!(coordinator.slot_epoch(), peer.slot_epoch());

        // The migrator has to copy from there as well
        for migration in coordinator.slot_migrator().unwrap().active_migrations() {
            assert_eq!(migration.from_shard, added);
        }
        // The shard is needed until then, but must not get any slots
        assert!(coordinator.get_shard(added).is_some());
        let control_plane = coordinator.slot_control_plane().unwrap();
        assert!(!control_plane.is_shard_active(added));
    }

    /// The only message that tells about a removed shard can get lost, and a node
    /// that restarts creates the initial shards again.
    #[tokio::test]
    async fn test_sync_notices_removed_shards() {
        let peer = coordinator_with_slots(1).await;
        peer.remove_shard_dynamic(0, None).await.unwrap();
        finish_migrations(&peer);

        let coordinator = coordinator_with_slots(2).await;
        let _server = connect(&coordinator, &peer).await;
        coordinator.sync_cluster_state().await.unwrap();
        assert_eq!(
            coordinator.get_shard(0).unwrap().state(),
            ShardState::Removing
        );

        // It must not be given slots any more
        let removed = coordinator.remove_shard_dynamic(1, None).await.unwrap();
        assert_eq!(removed.reassignments.keys().collect::<Vec<_>>(), vec![&2]);
    }

    /// The other nodes may still have a shard this node added before it restarted, even
    /// if it was removed since. A new shard needs an ID of its own.
    #[tokio::test]
    async fn test_restarted_node_does_not_reuse_shard_ids() {
        for removes in [false, true] {
            let before = coordinator_with_slots(1).await;
            let first = before.add_shard_dynamic(None).await.unwrap().shard_id;
            finish_migrations(&before);
            if removes {
                before.remove_shard_dynamic(first, None).await.unwrap();
                finish_migrations(&before);
            }
            let peer = coordinator_with_slots(2).await;
            let _server = connect(&peer, &before).await;
            peer.sync_cluster_state().await.unwrap();

            let restarted = coordinator_with_slots(1).await;
            let _server = connect(&restarted, &peer).await;
            restarted.sync_cluster_state().await.unwrap();
            let second = restarted.add_shard_dynamic(None).await.unwrap().shard_id;
            assert_ne!(second, first);
        }
    }

    /// Peers can be behind as well.
    #[tokio::test]
    async fn test_sync_takes_the_newest_topology() {
        let behind = coordinator_with_slots(1).await;
        behind.add_shard_dynamic(None).await.unwrap();
        let newest = coordinator_with_slots(3).await;
        for _ in 0..2 {
            newest.add_shard_dynamic(None).await.unwrap();
        }

        for _ in 0..8 {
            let coordinator = coordinator_with_slots(2).await;
            let _servers = (
                connect(&coordinator, &behind).await,
                connect(&coordinator, &newest).await,
            );
            coordinator.sync_cluster_state().await.unwrap();
            assert_eq!(coordinator.slot_epoch(), newest.slot_epoch());
            assert_eq!(migration_sources(&coordinator), migration_sources(&newest));
        }
    }

    /// A migration ends with deleting the slot from its source.
    #[tokio::test]
    async fn test_no_slot_migrates_from_a_shard_to_itself() {
        let coordinator = coordinator_with_slots(1).await;
        let new_epoch = coordinator.get_slot_table_epoch() + 1;
        let broadcast = ShardCreationBroadcast::new(1, 2, vec![(0, 2), (2, 2)], new_epoch, 9);
        let ack = coordinator.handle_shard_creation_broadcast(broadcast).await;
        assert!(ack.unwrap().success);

        // Slot 2 has been on shard 2 before
        let sources = migration_sources(&coordinator);
        assert_eq!((sources[0], sources[2]), ((2, Some(0)), (2, None)));
        let migrator = coordinator.slot_migrator().unwrap();
        assert_eq!(migrator.active_migrations().len(), 1);
    }

    /// Ordering the change with other nodes can take long, and a caller like the
    /// dashboard may be gone by then.
    #[tokio::test]
    async fn test_abandoned_add_shard_leaves_no_shard_behind() {
        struct NeverOrdered;

        #[async_trait::async_trait]
        impl TopologyEpochs for NeverOrdered {
            async fn claim_next(&self, _coordinator: &MultiRaftCoordinator) -> Result<u64> {
                std::future::pending().await
            }
        }

        let coordinator = coordinator_with_slots(1).await;
        let adding = coordinator.add_shard_dynamic(Some(&NeverOrdered));
        let result = tokio::time::timeout(Duration::from_millis(100), adding).await;
        assert!(result.is_err());
        assert_eq!(coordinator.shard_info().len(), 3);
    }

    /// A step of a migration records its result for the slot. It must not end up in
    /// the next migration of that slot.
    #[tokio::test]
    async fn test_topology_changes_wait_for_running_migration_steps() {
        let coordinator = coordinator_with_slots(1).await;
        let peer = coordinator_with_slots(3).await;
        for _ in 0..4 {
            peer.add_shard_dynamic(None).await.unwrap();
        }
        let _server = connect(&coordinator, &peer).await;

        let epoch = coordinator.get_slot_table_epoch();
        let created = ShardCreationBroadcast::new(1, 9, vec![(0, 9)], epoch + 1, 3);
        let removed =
            crate::network::rpc::ShardRemovalBroadcast::new(2, 0, vec![(3, 1)], epoch + 1, 3);
        let changes: Vec<futures::future::BoxFuture<'_, ()>> = vec![
            Box::pin(async {
                coordinator.add_shard_dynamic(None).await.unwrap();
            }),
            Box::pin(async {
                coordinator.remove_shard_dynamic(2, None).await.unwrap();
            }),
            Box::pin(async {
                let result = coordinator.handle_shard_creation_broadcast(created).await;
                result.unwrap();
            }),
            Box::pin(async {
                let result = coordinator.handle_shard_removal_broadcast(removed).await;
                result.unwrap();
            }),
            Box::pin(async { coordinator.sync_cluster_state().await.unwrap() }),
        ];

        let migrator = coordinator.slot_migrator().unwrap();
        for change in changes {
            let step = migrator.begin_step().await;
            let change = tokio::time::timeout(Duration::from_millis(300), change).await;
            assert!(change.is_err(), "the topology changed during a step");
            assert_eq!(coordinator.get_slot_table_epoch(), epoch);
            drop(step);
        }

        // Obsolete migrations are replaced together with the change
        coordinator.add_shard_dynamic(None).await.unwrap();
        coordinator.sync_cluster_state().await.unwrap();
        let slots = coordinator.slot_table_snapshot().unwrap().slots;
        for migration in migrator.active_migrations() {
            let slot = &slots[migration.slot_id as usize];
            assert_eq!(migration.to_shard, slot.owner);
            assert_eq!(Some(migration.from_shard), slot.state.source_shard());
        }
    }

    /// A change on top of one this node has missed would hide that it has missed one.
    #[tokio::test]
    async fn test_change_after_a_missed_one_waits_for_a_sync() {
        let peer = coordinator_with_slots(1).await;
        let first = peer.slot_table_snapshot().unwrap();
        peer.add_shard_dynamic(None).await.unwrap();
        let added = peer.add_shard_dynamic(None).await.unwrap();
        let moves = added.reassignment.moves.iter();
        let slots: Vec<_> = moves.map(|(slot, _, to)| (*slot, *to)).collect();
        let epoch = added.new_epoch.value();

        // The peers cannot be reached at first
        let coordinator = coordinator_with_slots(2).await;
        let created = ShardCreationBroadcast::new(1, added.shard_id, slots, epoch, 1);
        let ack = coordinator.handle_shard_creation_broadcast(created).await;
        assert!(!ack.unwrap().success);
        let removed = crate::network::rpc::ShardRemovalBroadcast::new(2, 0, vec![], epoch, 1);
        let ack = coordinator.handle_shard_removal_broadcast(removed).await;
        assert!(!ack.unwrap().success);
        assert_eq!(coordinator.slot_epoch(), Some(first.epoch));

        let _server = connect(&coordinator, &peer).await;
        coordinator.sync_cluster_state().await.unwrap();
        assert_eq!(coordinator.slot_epoch(), peer.slot_epoch());
        assert_eq!(migration_sources(&coordinator), migration_sources(&peer));
    }

    /// A new shard gets no slots if there are more shards than slots.
    #[tokio::test]
    async fn test_shard_without_slots_advances_the_epoch() {
        let coordinator = coordinator_with_slots(1).await;
        let new_epoch = coordinator.get_slot_table_epoch() + 1;
        let broadcast = ShardCreationBroadcast::new(1, 7, vec![], new_epoch, 9);
        let ack = coordinator.handle_shard_creation_broadcast(broadcast).await;
        assert_eq!(ack.unwrap().local_epoch, new_epoch);
        assert_eq!(coordinator.get_slot_table_epoch(), new_epoch);
    }
}
