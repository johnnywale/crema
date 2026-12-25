//! API request and response types for the dashboard.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;

use crate::multiraft::ShardId;
use crate::types::NodeId;

/// Request body for PUT operations.
#[derive(Debug, Deserialize)]
pub struct PutRequest {
    pub key: String,
    pub value: String,
    #[serde(default)]
    pub ttl_seconds: Option<u64>,
}

/// Response for cache operations.
#[derive(Debug, Serialize)]
pub struct CacheResponse {
    pub success: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shard_id: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub latency_ms: Option<f64>,
}

impl CacheResponse {
    pub fn success() -> Self {
        Self {
            success: true,
            value: None,
            error: None,
            shard_id: None,
            latency_ms: None,
        }
    }

    pub fn success_with_value(value: String) -> Self {
        Self {
            success: true,
            value: Some(value),
            error: None,
            shard_id: None,
            latency_ms: None,
        }
    }

    pub fn not_found() -> Self {
        Self {
            success: true,
            value: None,
            error: None,
            shard_id: None,
            latency_ms: None,
        }
    }

    pub fn error(msg: impl Into<String>) -> Self {
        Self {
            success: false,
            value: None,
            error: Some(msg.into()),
            shard_id: None,
            latency_ms: None,
        }
    }

    pub fn with_shard(mut self, shard_id: u32) -> Self {
        self.shard_id = Some(shard_id);
        self
    }

    pub fn with_latency(mut self, latency_ms: f64) -> Self {
        self.latency_ms = Some(latency_ms);
        self
    }
}

/// Cache statistics response.
#[derive(Debug, Serialize)]
pub struct CacheStatsResponse {
    pub entry_count: u64,
    pub weighted_size: u64,
    pub hits: u64,
    pub misses: u64,
    pub hit_rate: f64,
}

/// Cluster status response.
#[derive(Debug, Serialize)]
pub struct ClusterStatusResponse {
    pub node_id: NodeId,
    pub leader_id: Option<NodeId>,
    pub is_leader: bool,
    pub term: u64,
    pub raft_peer_count: usize,
    pub discovered_node_count: usize,
    pub memberlist_node_count: usize,
    pub commit_index: u64,
    pub applied_index: u64,
}

/// Discovered node information.
#[derive(Debug, Serialize)]
pub struct NodeInfo {
    pub node_id: NodeId,
    pub is_healthy: bool,
}

/// Nodes list response.
#[derive(Debug, Serialize)]
pub struct NodesResponse {
    pub nodes: Vec<NodeInfo>,
}

/// Metrics response (JSON format).
#[derive(Debug, Serialize)]
pub struct MetricsResponse {
    pub get_total: u64,
    pub get_hits: u64,
    pub get_misses: u64,
    pub hit_rate: f64,
    pub put_total: u64,
    pub put_success: u64,
    pub put_failures: u64,
    pub delete_total: u64,
    pub cache_entries: i64,
    pub is_leader: bool,
    pub raft_term: i64,
    pub avg_get_latency_ms: f64,
    pub avg_put_latency_ms: f64,
    pub get_latency_p50_ms: f64,
    pub get_latency_p90_ms: f64,
    pub get_latency_p99_ms: f64,
    pub put_latency_p50_ms: f64,
    pub put_latency_p90_ms: f64,
    pub put_latency_p99_ms: f64,
    pub forward_total: u64,
    pub forward_success: u64,
    pub forward_failures: u64,
    pub forward_timeouts: u64,
    pub forward_pending: i64,
}

/// Shard information response.
#[derive(Debug, Clone, Serialize)]
pub struct ShardInfoResponse {
    pub shard_id: ShardId,
    pub is_active: bool,
    pub is_leader: bool,
    pub leader_id: Option<NodeId>,
    pub entry_count: u64,
    pub percentage: f64,
    pub term: u64,
    /// Number of slots owned by this shard.
    pub slot_count: usize,
    /// Number of slots being migrated TO this shard.
    pub incoming_slots: usize,
    /// Number of slots being migrated FROM this shard.
    pub outgoing_slots: usize,
}

/// Multi-Raft shards list response.
#[derive(Debug, Serialize)]
pub struct ShardsResponse {
    pub shards: Vec<ShardInfoResponse>,
    pub total_shards: u32,
    pub total_entries: u64,
}

/// Multi-Raft statistics response.
#[derive(Debug, Serialize)]
pub struct MultiRaftStatsResponse {
    pub enabled: bool,
    pub total_shards: u32,
    pub active_shards: u32,
    pub total_entries: u64,
    pub total_size_bytes: u64,
    pub local_leader_shards: u32,
    pub operations_total: u64,
    pub operations_per_sec: f64,
}

/// Shard leaders response.
#[derive(Debug, Serialize)]
pub struct ShardLeadersResponse {
    pub leaders: HashMap<ShardId, Option<NodeId>>,
}

/// Shard routing response.
#[derive(Debug, Serialize)]
pub struct ShardRoutingResponse {
    pub key: String,
    pub shard_id: ShardId,
    pub leader_id: Option<NodeId>,
}

/// SSE event types.
#[derive(Debug, Serialize)]
#[serde(tag = "type", content = "data")]
pub enum SseEvent {
    #[serde(rename = "metrics")]
    Metrics(MetricsResponse),
    #[serde(rename = "cluster_status")]
    ClusterStatus(ClusterStatusResponse),
    #[serde(rename = "shard_update")]
    ShardUpdate(ShardsResponse),
    #[serde(rename = "leader_change")]
    LeaderChange {
        shard_id: ShardId,
        new_leader: Option<NodeId>,
    },
}

/// Health check response.
#[derive(Debug, Serialize)]
pub struct HealthResponse {
    pub status: String,
    pub node_id: NodeId,
    pub is_leader: bool,
}

/// Slot routing status response.
#[derive(Debug, Serialize)]
pub struct SlotRoutingStatusResponse {
    /// Whether slot-based routing is enabled.
    pub enabled: bool,
    /// Current slot table epoch.
    pub epoch: u64,
    /// Total number of slots (always 1024).
    pub total_slots: usize,
    /// Number of active slot migrations.
    pub active_migrations: usize,
    /// Number of completed slot migrations.
    pub completed_migrations: usize,
    /// Number of failed slot migrations.
    pub failed_migrations: usize,
    /// Total keys migrated.
    pub total_keys_migrated: u64,
}

/// Add shard response.
#[derive(Debug, Serialize)]
pub struct AddShardResponse {
    /// Whether the operation succeeded.
    pub success: bool,
    /// The new shard ID (if successful).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shard_id: Option<u32>,
    /// Number of slots assigned to the new shard.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub slots_assigned: Option<usize>,
    /// New slot table epoch.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub new_epoch: Option<u64>,
    /// Error message (if failed).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Remove shard response.
#[derive(Debug, Serialize)]
pub struct RemoveShardResponse {
    /// Whether the operation succeeded.
    pub success: bool,
    /// The shard ID being removed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shard_id: Option<u32>,
    /// Number of slots being redistributed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub slots_redistributed: Option<usize>,
    /// New slot table epoch.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub new_epoch: Option<u64>,
    /// Error message (if failed).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

// ============================================================================
// Comprehensive Metrics Types
// ============================================================================

/// A single metric value with metadata.
#[derive(Debug, Clone, Serialize)]
pub struct MetricValue {
    /// Metric name.
    pub name: String,
    /// Metric description.
    pub description: String,
    /// Metric type (counter, gauge, histogram).
    pub metric_type: String,
    /// Current value (for counters and gauges).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub value: Option<f64>,
    /// Histogram data (for histograms).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub histogram: Option<HistogramData>,
}

/// Histogram data.
#[derive(Debug, Clone, Serialize)]
pub struct HistogramData {
    pub count: u64,
    pub sum: f64,
    pub mean: f64,
    pub p50: f64,
    pub p90: f64,
    pub p99: f64,
}

/// Metrics grouped by category.
#[derive(Debug, Clone, Serialize)]
pub struct MetricCategory {
    /// Category name.
    pub name: String,
    /// Metrics in this category.
    pub metrics: Vec<MetricValue>,
}

/// Comprehensive metrics response with all metrics.
#[derive(Debug, Serialize)]
pub struct ComprehensiveMetricsResponse {
    /// Node ID.
    pub node_id: NodeId,
    /// Timestamp of the snapshot.
    pub timestamp_ms: u64,
    /// All metrics grouped by category.
    pub categories: Vec<MetricCategory>,
    /// Total metric count.
    pub total_metrics: usize,
}

// ============================================================================
// Cluster-Wide Shard Comparison Types
// ============================================================================

/// Shard information for a specific node.
#[derive(Debug, Clone, Serialize)]
pub struct NodeShardInfo {
    /// Node ID.
    pub node_id: NodeId,
    /// Whether this node responded.
    pub reachable: bool,
    /// Error message if not reachable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Shard information from this node.
    pub shards: Vec<ShardInfoResponse>,
}

/// Shard difference between nodes.
#[derive(Debug, Clone, Serialize)]
pub struct ShardDifference {
    /// Shard ID.
    pub shard_id: ShardId,
    /// Difference type.
    pub diff_type: String,
    /// Description of the difference.
    pub description: String,
    /// Node A value.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub node_a_value: Option<String>,
    /// Node B value.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub node_b_value: Option<String>,
}

/// Cluster-wide shard comparison response.
#[derive(Debug, Serialize)]
pub struct ClusterShardsComparisonResponse {
    /// Local node ID.
    pub local_node_id: NodeId,
    /// Shard info from all nodes.
    pub nodes: Vec<NodeShardInfo>,
    /// Differences detected between nodes.
    pub differences: Vec<ShardDifference>,
    /// Whether all nodes are consistent.
    pub is_consistent: bool,
    /// Summary of the comparison.
    pub summary: String,
}

// ============================================================================
// Diagnostics Types
// ============================================================================

/// How serious an issue is. The levels match `consensus::HealthStatus`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Severity {
    /// Worth knowing, no action needed.
    Info,
    /// Minor problem.
    Warning,
    /// Significant problem, the node still works.
    Degraded,
    /// Data is unavailable or can not be written.
    Critical,
}

/// A problem found on a node.
#[derive(Debug, Clone, Serialize)]
pub struct Issue {
    pub severity: Severity,
    /// Part of the system: node, raft, cluster, shard, slots, migration or operations.
    pub category: String,
    /// What is affected, for example `shard 3`.
    pub subject: String,
    /// Short description. Stays the same while the issue lasts.
    pub title: String,
    /// Explanation with current values.
    pub detail: String,
    /// Whether this counts events since the start of the node, so that it stays
    /// after the cause is gone. Does not affect the status of the node.
    pub cumulative: bool,
}

/// Address of the dashboard of another node.
#[derive(Debug, Clone, Serialize)]
pub struct PeerDashboard {
    pub node_id: NodeId,
    pub url: String,
}

/// Statistics of the connections to all peers since the start of the node.
#[derive(Debug, Clone, Default, Serialize)]
pub struct TransportDiagnostics {
    pub healthy: bool,
    pub messages_sent: u64,
    pub messages_failed: u64,
    pub messages_dropped_queue_full: u64,
    pub active_connections: usize,
    pub connections_created: u64,
    pub connections_failed: u64,
    pub connection_retries: u64,
    pub reconnect_attempts: u64,
    pub pending_retries: usize,
    pub average_send_latency_us: u64,
}

/// State of a node and its main Raft group.
#[derive(Debug, Clone, Default, Serialize)]
pub struct NodeDiagnostics {
    pub ready: bool,
    pub is_leader: bool,
    pub leader_id: Option<NodeId>,
    pub term: u64,
    pub commit_index: u64,
    pub applied_index: u64,
    pub voters: Vec<NodeId>,
    pub learners: Vec<NodeId>,
    pub pending_proposals: usize,
    pub accepting_proposals: bool,
    /// Whether writes are rejected because the outcome of a proposal is unknown.
    pub fenced: bool,
    pub multiraft_enabled: bool,
    pub per_shard_raft_enabled: bool,
    pub coordinator_state: Option<String>,
    pub discovery_enabled: bool,
    pub slot_routing_enabled: bool,
    pub slot_epoch: u64,
    pub total_slots: usize,
    pub entry_count: u64,
    pub size_bytes: u64,
    pub leader_shards: usize,
    pub pending_forwards: usize,
    pub put_failures: u64,
    pub forward_failures: u64,
    pub forward_timeouts: u64,
    pub epoch_conflicts: u64,
    pub transport: TransportDiagnostics,
}

/// Another node as seen by this node.
#[derive(Debug, Clone, Default, Serialize)]
pub struct PeerDiagnostics {
    pub node_id: NodeId,
    pub addr: Option<String>,
    pub is_voter: bool,
    /// Whether cluster discovery knows the node.
    pub discovered: bool,
    /// Whether cluster discovery considers the node alive.
    pub healthy: bool,
    /// Whether messages to the node are held back after backpressure.
    pub backpressure: bool,
    /// Last log index of the main Raft group known to be on the node. Only the
    /// leader knows it.
    pub matched_index: Option<u64>,
}

/// Replication progress of a shard on another node.
#[derive(Debug, Clone, Serialize)]
pub struct ReplicaProgress {
    pub node_id: NodeId,
    pub matched_index: u64,
    /// Number of committed log entries the node does not have yet.
    pub lag: u64,
}

/// State of a shard on a node.
#[derive(Debug, Clone, Default, Serialize)]
pub struct ShardDiagnostics {
    pub shard_id: ShardId,
    pub state: String,
    /// State in the slot control plane: active, draining or tombstone.
    pub slot_state: Option<String>,
    /// When a removed shard (tombstone) is going to be deleted.
    pub delete_at_ms: Option<u64>,
    pub is_leader: bool,
    /// Leader according to the Raft group of the shard, if there is one.
    pub leader_id: Option<NodeId>,
    /// Leader that requests are sent to.
    pub routed_leader_id: Option<NodeId>,
    pub term: u64,
    pub commit_index: u64,
    /// Unknown if the shard has no Raft group of its own.
    pub applied_index: Option<u64>,
    pub voters: Vec<NodeId>,
    /// Progress of the other nodes. Only the leader knows it.
    pub replicas: Vec<ReplicaProgress>,
    pub pending_proposals: usize,
    pub fenced: bool,
    pub entry_count: u64,
    pub size_bytes: u64,
    pub slot_count: usize,
    pub incoming_slots: usize,
    pub outgoing_slots: usize,
}

/// A slot migration that is not complete.
#[derive(Debug, Clone, Default, Serialize)]
pub struct MigrationDetail {
    pub slot_id: u16,
    pub from_shard: ShardId,
    pub to_shard: ShardId,
    pub phase: String,
    pub epoch: u64,
    pub keys_migrated: u64,
    pub created_at_ms: u64,
    pub last_progress_at_ms: u64,
    /// Whether the migration has started but made no progress for too long.
    pub stalled: bool,
    pub error: Option<String>,
    pub retry_count: Option<u32>,
}

/// An entry of the migration event log.
#[derive(Debug, Clone, Serialize)]
pub struct MigrationEventDetail {
    pub timestamp_ms: u64,
    pub slot_id: u16,
    pub from_shard: ShardId,
    pub to_shard: ShardId,
    pub event: String,
    pub detail: String,
    pub phase_duration_ms: Option<u64>,
}

/// Slot migrations of a node.
#[derive(Debug, Clone, Default, Serialize)]
pub struct MigrationDiagnostics {
    pub active: usize,
    pub completed: usize,
    pub failed: usize,
    pub keys_migrated: u64,
    pub by_phase: std::collections::BTreeMap<String, usize>,
    /// Failed and stalled migrations first. Limited in length, see `unfinished_total`.
    pub unfinished: Vec<MigrationDetail>,
    pub unfinished_total: usize,
    /// Most recent events, newest first.
    pub events: Vec<MigrationEventDetail>,
}

/// Everything the dashboard knows about a node, and the problems found.
#[derive(Debug, Serialize)]
pub struct DiagnosticsResponse {
    pub node_id: NodeId,
    pub timestamp_ms: u64,
    /// The most serious current issue, or `None` if there is no problem.
    pub status: Option<Severity>,
    /// Most serious first.
    pub issues: Vec<Issue>,
    pub node: NodeDiagnostics,
    pub peers: Vec<PeerDiagnostics>,
    pub shards: Vec<ShardDiagnostics>,
    pub migrations: MigrationDiagnostics,
    pub peer_dashboards: Vec<PeerDashboard>,
}

/// Log messages of the process.
#[derive(Debug, Serialize)]
pub struct LogsResponse {
    /// Whether the application collects log messages for the dashboard.
    pub enabled: bool,
    /// Number of messages since the start, including those no longer kept.
    pub total: u64,
    /// Newest first.
    pub entries: Vec<super::event_log::LogEntry>,
}
