//! Detailed node state and problem detection.

use axum::{
    extract::{Extension, State},
    Json,
};
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::consensus::{HealthCheckConfig, HealthStatus};
use crate::dashboard::config::DashboardConfig;
use crate::dashboard::handlers::AppState;
use crate::dashboard::types::{
    DiagnosticsResponse, Issue, LogsResponse, MigrationDetail, MigrationDiagnostics,
    MigrationEventDetail, NodeDiagnostics, PeerDiagnostics, ReplicaProgress, Severity,
    ShardDiagnostics, TransportDiagnostics,
};
use crate::multiraft::{
    ControlPlaneConfig, MultiRaftCoordinator, ShardId, SlotMigrationPhase, SlotShardState,
};
use crate::types::NodeId;

/// Most unfinished migrations in a response.
const MAX_MIGRATIONS: usize = 200;
/// Most migration events in a response.
const MAX_EVENTS: usize = 100;

/// GET /api/diagnostics
pub async fn get_diagnostics(
    State(cache): State<AppState>,
    Extension(config): Extension<Arc<DashboardConfig>>,
) -> Json<DiagnosticsResponse> {
    // Bring the entry counts up to date
    cache.run_pending_tasks().await;

    let shards = collect_shards(&cache);
    let node = collect_node(&cache, &shards);
    let peers = collect_peers(&cache, &node);
    let coordinator = cache.multiraft_coordinator();
    let migrations = coordinator
        .map(|c| collect_migrations(c))
        .unwrap_or_default();

    let mut issues = find_issues(&node, &peers, &shards, &migrations);
    issues.extend(raft_health_issue(cache.raft().health_check()));
    issues.extend(coordinator.and_then(|c| unowned_slots_issue(c)));
    issues.sort_by(|a, b| b.severity.cmp(&a.severity));

    Json(DiagnosticsResponse {
        node_id: cache.node_id(),
        timestamp_ms: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0),
        status: overall_status(&issues),
        issues,
        node,
        peers,
        shards,
        migrations,
        peer_dashboards: config.peer_dashboards.clone(),
    })
}

/// GET /api/logs
pub async fn get_logs(Extension(config): Extension<Arc<DashboardConfig>>) -> Json<LogsResponse> {
    let (entries, total) = config
        .event_log
        .as_ref()
        .map(|log| log.recent())
        .unwrap_or_default();
    Json(LogsResponse {
        enabled: config.event_log.is_some(),
        total,
        entries,
    })
}

fn collect_node(cache: &AppState, shards: &[ShardDiagnostics]) -> NodeDiagnostics {
    let stats = cache.stats();
    let metrics = cache.metrics();
    let raft = cache.raft();
    let transport = raft.transport();
    let transport_metrics = transport.metrics();
    let coordinator = cache.multiraft_coordinator();

    NodeDiagnostics {
        ready: cache.is_ready(),
        is_leader: raft.is_leader(),
        leader_id: raft.leader_id(),
        term: raft.term(),
        // Read the applied index first, so that it is never ahead
        applied_index: raft.applied_index(),
        commit_index: raft.commit_index(),
        voters: sorted(raft.voters()),
        learners: sorted(raft.learners()),
        pending_proposals: raft.pending_proposal_count(),
        accepting_proposals: raft.is_accepting_proposals(),
        fenced: raft.is_fenced(),
        multiraft_enabled: coordinator.is_some(),
        per_shard_raft_enabled: coordinator.is_some_and(|c| c.is_per_shard_raft_enabled()),
        coordinator_state: coordinator.map(|c| format!("{:?}", c.state())),
        discovery_enabled: cache.discovery_enabled(),
        slot_routing_enabled: cache.is_slot_routing_enabled(),
        slot_epoch: cache.slot_epoch().map_or(0, |e| e.value()),
        total_slots: coordinator
            .and_then(|c| c.slot_table())
            .map_or(0, |t| t.total_slots()),
        entry_count: stats.entry_count,
        size_bytes: stats.weighted_size,
        leader_shards: shards
            .iter()
            .filter(|s| s.is_leader && s.delete_at_ms.is_none())
            .count(),
        pending_forwards: coordinator.map_or(cache.pending_forwards().len(), |c| {
            c.pending_forwards_count()
        }),
        put_failures: metrics.put_failures.get(),
        forward_failures: metrics.forward_failures.get(),
        forward_timeouts: metrics.forward_timeouts.get(),
        epoch_conflicts: metrics.epoch_conflicts.get(),
        transport: TransportDiagnostics {
            healthy: transport.is_healthy(),
            messages_sent: transport_metrics.messages_sent,
            messages_failed: transport_metrics.messages_failed,
            messages_dropped_queue_full: transport_metrics.messages_dropped_queue_full,
            active_connections: transport_metrics.active_connections,
            connections_created: transport_metrics.connections_created,
            connections_failed: transport_metrics.connections_failed,
            connection_retries: transport_metrics.connection_retries,
            reconnect_attempts: transport_metrics.background_reconnect_attempts,
            pending_retries: transport_metrics.pending_retries,
            average_send_latency_us: transport_metrics.average_send_latency_us,
        },
    }
}

fn collect_peers(cache: &AppState, node: &NodeDiagnostics) -> Vec<PeerDiagnostics> {
    let raft = cache.raft();
    let transport = raft.transport();
    let members = cache.discovery_members();
    let healthy = cache.discovery_healthy_members();
    let backpressure = raft.flow_control().unreachable_peers();

    let ids: BTreeSet<NodeId> = node
        .voters
        .iter()
        .chain(&node.learners)
        .chain(&members)
        .copied()
        .chain(transport.peer_ids())
        .filter(|&id| id != cache.node_id())
        .collect();

    ids.into_iter()
        .map(|id| PeerDiagnostics {
            node_id: id,
            addr: transport.get_peer(id).map(|addr| addr.to_string()),
            is_voter: node.voters.contains(&id),
            discovered: members.contains(&id),
            healthy: healthy.contains(&id),
            backpressure: backpressure.contains(&id),
            matched_index: raft.matched_index(id),
        })
        .collect()
}

fn collect_shards(cache: &AppState) -> Vec<ShardDiagnostics> {
    let Some(coordinator) = cache.multiraft_coordinator() else {
        return Vec::new();
    };
    let manager = coordinator.shard_raft_manager();
    let slots = coordinator.slot_table_snapshot();
    let control_plane = coordinator.slot_control_plane();

    let mut shards: Vec<_> = coordinator
        .shard_info()
        .into_iter()
        .map(|info| {
            let slot_state = control_plane
                .as_ref()
                .and_then(|c| c.shard_state(info.shard_id));
            let mut shard = ShardDiagnostics {
                shard_id: info.shard_id,
                state: info.state.to_string(),
                slot_state: slot_state.as_ref().map(|state| {
                    match state {
                        SlotShardState::Active => "active",
                        SlotShardState::Draining { .. } => "draining",
                        SlotShardState::Tombstone { .. } => "tombstone",
                    }
                    .to_string()
                }),
                delete_at_ms: match slot_state {
                    // The coordinator uses the default grace period
                    Some(SlotShardState::Tombstone { marked_at_ms }) => Some(
                        marked_at_ms
                            + ControlPlaneConfig::default()
                                .tombstone_grace_period
                                .as_millis() as u64,
                    ),
                    _ => None,
                },
                is_leader: info.leader == Some(cache.node_id()),
                leader_id: info.leader,
                routed_leader_id: info.leader,
                term: info.term,
                commit_index: info.commit_index,
                voters: sorted(info.members),
                entry_count: info.entry_count,
                size_bytes: info.size_bytes,
                ..Default::default()
            };
            if let Some(slots) = slots
                .as_ref()
                .and_then(|s| s.shard_info.get(&info.shard_id))
            {
                shard.slot_count = slots.owned_slots.len();
                shard.incoming_slots = slots.incoming_slots.len();
                shard.outgoing_slots = slots.outgoing_slots.len();
            }
            if let Some(node) = manager.as_ref().and_then(|m| m.get_shard(info.shard_id)) {
                let raft = node.raft_node();
                shard.is_leader = raft.is_leader();
                shard.leader_id = raft.leader_id();
                shard.term = raft.term();
                shard.applied_index = Some(raft.applied_index());
                shard.commit_index = raft.commit_index();
                shard.voters = sorted(raft.voters());
                shard.pending_proposals = raft.pending_proposal_count();
                shard.fenced = raft.is_fenced();
                shard.replicas = shard
                    .voters
                    .iter()
                    .filter(|&&id| id != cache.node_id())
                    .filter_map(|&id| {
                        raft.matched_index(id).map(|matched_index| ReplicaProgress {
                            node_id: id,
                            matched_index,
                            lag: shard.commit_index.saturating_sub(matched_index),
                        })
                    })
                    .collect();
            }
            shard
        })
        .collect();
    shards.sort_by_key(|s| s.shard_id);
    shards
}

fn collect_migrations(coordinator: &MultiRaftCoordinator) -> MigrationDiagnostics {
    let Some(migrator) = coordinator.slot_migrator() else {
        return MigrationDiagnostics::default();
    };
    let status = migrator.status();
    let stalled = migrator.check_for_stale_migrations();

    let mut unfinished: Vec<_> = migrator
        .get_all_migrations()
        .into_iter()
        .filter(|record| !record.phase.is_completed())
        .map(|record| {
            let (error, retry_count) = match &record.phase {
                SlotMigrationPhase::Failed {
                    error, retry_count, ..
                } => (Some(error.clone()), Some(*retry_count)),
                _ => (None, None),
            };
            MigrationDetail {
                slot_id: record.slot_id,
                from_shard: record.from_shard,
                to_shard: record.to_shard,
                phase: record.phase.name().to_string(),
                epoch: record.epoch(),
                keys_migrated: record.keys_migrated,
                created_at_ms: record.created_at,
                last_progress_at_ms: record.last_progress_at,
                stalled: stalled.contains(&record.slot_id),
                error,
                retry_count,
            }
        })
        .collect();
    unfinished.sort_by_key(|m| (m.error.is_none(), !m.stalled, m.slot_id));
    let unfinished_total = unfinished.len();
    unfinished.truncate(MAX_MIGRATIONS);

    let events = migrator
        .events()
        .iter()
        .rev()
        .take(MAX_EVENTS)
        .map(|event| {
            // For example `Failed { error: "timeout", retry_count: 1 }`
            let text = format!("{:?}", event.event_type);
            let (name, detail) = text.split_once(" { ").unwrap_or((&text, ""));
            MigrationEventDetail {
                timestamp_ms: event.timestamp_ms,
                slot_id: event.slot_id,
                from_shard: event.from_shard,
                to_shard: event.to_shard,
                event: name.to_string(),
                detail: detail.trim_end_matches(" }").to_string(),
                phase_duration_ms: event.phase_duration_ms,
            }
        })
        .collect();

    MigrationDiagnostics {
        active: status.active_migrations,
        completed: status.completed_migrations,
        failed: status.failed_migrations,
        keys_migrated: status.total_keys_migrated,
        by_phase: status.by_phase.into_iter().collect(),
        unfinished,
        unfinished_total,
        events,
    }
}

/// The most serious issue that exists now. Counts of past events and
/// information do not matter.
fn overall_status(issues: &[Issue]) -> Option<Severity> {
    issues
        .iter()
        .filter(|issue| !issue.cumulative && issue.severity > Severity::Info)
        .map(|issue| issue.severity)
        .max()
}

fn issue(
    severity: Severity,
    category: &str,
    subject: impl Into<String>,
    title: &str,
    detail: impl Into<String>,
) -> Issue {
    Issue {
        severity,
        category: category.to_string(),
        subject: subject.into(),
        title: title.to_string(),
        detail: detail.into(),
        cumulative: false,
    }
}

/// The result of the health check of the main Raft group, which also covers the
/// connections the shards use.
fn raft_health_issue(status: HealthStatus) -> Option<Issue> {
    let severity = match status {
        HealthStatus::Healthy => return None,
        HealthStatus::Warning { .. } => Severity::Warning,
        HealthStatus::Degraded { .. } => Severity::Degraded,
        HealthStatus::Critical { .. } => Severity::Critical,
    };
    Some(issue(
        severity,
        "raft",
        "main Raft group",
        "Health check failed",
        status.reason().unwrap_or_default(),
    ))
}

/// Slots that belong to a shard the control plane does not know.
fn unowned_slots_issue(coordinator: &MultiRaftCoordinator) -> Option<Issue> {
    // Read the slots first: every shard they point to is registered by then
    let slots = coordinator.slot_table_snapshot()?;
    let control_plane = coordinator.slot_control_plane()?;
    let missing: Vec<(ShardId, usize)> = slots
        .shard_info
        .iter()
        .filter(|(id, info)| {
            !info.owned_slots.is_empty() && control_plane.shard_state(**id).is_none()
        })
        .map(|(id, info)| (*id, info.owned_slots.len()))
        .collect();
    if missing.is_empty() {
        return None;
    }
    let count: usize = missing.iter().map(|(_, count)| count).sum();
    let shards: Vec<String> = missing.iter().map(|(id, _)| id.to_string()).collect();
    Some(issue(
        Severity::Critical,
        "slots",
        "slot table",
        "Slots belong to unknown shards",
        format!(
            "{count} slots belong to missing shards: {}",
            shards.join(", ")
        ),
    ))
}

/// Find problems in the state of a node.
fn find_issues(
    node: &NodeDiagnostics,
    peers: &[PeerDiagnostics],
    shards: &[ShardDiagnostics],
    migrations: &MigrationDiagnostics,
) -> Vec<Issue> {
    let limits = HealthCheckConfig::default();
    let mut issues = Vec::new();

    if let Some(state) = node.coordinator_state.as_deref() {
        let severity = match state {
            "Running" => None,
            "Initializing" | "Rebalancing" => Some(Severity::Warning),
            _ => Some(Severity::Critical),
        };
        if let Some(severity) = severity {
            issues.push(issue(
                severity,
                "node",
                "coordinator",
                "Coordinator is not running",
                format!("The Multi-Raft coordinator is in state {state}"),
            ));
        }
    }
    if !node.transport.healthy {
        issues.push(issue(
            Severity::Critical,
            "node",
            "transport",
            "Transport stopped",
            "This node can not send messages to other nodes",
        ));
    }
    if !node.accepting_proposals {
        issues.push(issue(
            Severity::Critical,
            "raft",
            "main Raft group",
            "Writes are not accepted",
            "The node does not accept proposals, it may be shutting down",
        ));
    }
    if node.fenced {
        issues.push(issue(
            Severity::Critical,
            "raft",
            "main Raft group",
            "Node is fenced",
            "The outcome of a proposal is unknown, so new writes are rejected",
        ));
    }

    // Without discovery there is no information about the health of other nodes
    let is_down = |id: &NodeId| {
        node.discovery_enabled
            && peers
                .iter()
                .any(|peer| peer.node_id == *id && !peer.healthy)
    };
    for peer in peers {
        if is_down(&peer.node_id) {
            issues.push(issue(
                Severity::Degraded,
                "cluster",
                format!("node {}", peer.node_id),
                "Node is down",
                if peer.discovered {
                    "Cluster discovery considers the node dead"
                } else {
                    "Cluster discovery does not know the node (left or never joined)"
                },
            ));
        }
        if peer.backpressure {
            issues.push(issue(
                Severity::Warning,
                "cluster",
                format!("node {}", peer.node_id),
                "Messages are held back",
                "The connection to the node was overloaded, fewer messages are sent",
            ));
        }
    }
    if let Some(issue) = quorum_issue("raft", "main Raft group", &node.voters, &is_down) {
        issues.push(issue);
    }

    for shard in shards {
        // Removed and empty, it only waits to be deleted
        if shard.slot_state.as_deref() == Some("tombstone") {
            continue;
        }
        let subject = format!("shard {}", shard.shard_id);
        let is_leaving = matches!(shard.state.as_str(), "removing" | "stopped")
            || shard.slot_state.as_deref() == Some("draining");
        if is_leaving {
            issues.push(issue(
                Severity::Info,
                "shard",
                &subject,
                "Shard is being removed",
                format!("{} slots left to move", shard.slot_count),
            ));
            // It may have lost its other replicas
            continue;
        }
        if shard.state != "active" {
            issues.push(issue(
                Severity::Warning,
                "shard",
                &subject,
                "Shard is not active",
                format!("The shard is in state {}", shard.state),
            ));
        }
        if node.per_shard_raft_enabled {
            match (shard.leader_id, shard.routed_leader_id) {
                (None, _) => issues.push(issue(
                    Severity::Critical,
                    "shard",
                    &subject,
                    "Shard has no leader",
                    format!("Keys in {} slots can not be written", shard.slot_count),
                )),
                (Some(leader), routed) if routed != Some(leader) => issues.push(issue(
                    Severity::Warning,
                    "shard",
                    &subject,
                    "Routing uses an old leader",
                    format!(
                        "The leader is node {leader}, but requests go to {}",
                        routed.map_or("nobody".to_string(), |id| format!("node {id}"))
                    ),
                )),
                _ => {}
            }
            if let Some(issue) = quorum_issue("shard", &subject, &shard.voters, &is_down) {
                issues.push(issue);
            }
        }
        if shard.fenced {
            issues.push(issue(
                Severity::Critical,
                "shard",
                &subject,
                "Shard is fenced",
                "The outcome of a proposal is unknown, so new writes are rejected",
            ));
        }
        let apply_lag = shard
            .applied_index
            .map_or(0, |applied| shard.commit_index.saturating_sub(applied));
        let mut lags = vec![(
            "Shard applies the log too slowly",
            "this node".to_string(),
            apply_lag,
        )];
        lags.extend(shard.replicas.iter().map(|replica| {
            (
                "Replica is behind",
                format!("node {}", replica.node_id),
                replica.lag,
            )
        }));
        for (title, place, lag) in lags {
            if lag > limits.commit_lag_warning {
                issues.push(issue(
                    if lag > limits.commit_lag_degraded {
                        Severity::Degraded
                    } else {
                        Severity::Warning
                    },
                    "shard",
                    format!("{subject} on {place}"),
                    title,
                    format!("{lag} committed log entries are missing"),
                ));
            }
        }
    }

    for migration in &migrations.unfinished {
        let route = format!(
            "from shard {} to shard {}",
            migration.from_shard, migration.to_shard
        );
        let subject = format!("slot {}", migration.slot_id);
        if let Some(error) = &migration.error {
            issues.push(issue(
                Severity::Degraded,
                "migration",
                subject,
                "Slot migration failed",
                format!(
                    "{route}, {} retries: {error}",
                    migration.retry_count.unwrap_or(0)
                ),
            ));
        } else if migration.stalled {
            issues.push(issue(
                Severity::Warning,
                "migration",
                subject,
                "Slot migration is stuck",
                format!("{route}, no progress in phase {}", migration.phase),
            ));
        }
    }

    for (count, title, detail) in [
        (node.put_failures, "Writes failed", "PUT operations"),
        (
            node.forward_failures,
            "Requests to shard leaders failed",
            "forwarded requests",
        ),
        (
            node.epoch_conflicts,
            "Migration claims were rejected",
            "claims with an old epoch",
        ),
        (
            node.transport.messages_dropped_queue_full,
            "Messages were dropped",
            "messages did not fit into the send queue",
        ),
    ] {
        if count > 0 {
            let mut issue = issue(
                Severity::Warning,
                "operations",
                "this node",
                title,
                format!("{count} {detail} since the node started"),
            );
            issue.cumulative = true;
            issues.push(issue);
        }
    }

    issues
}

/// Voters of a Raft group that are down.
fn quorum_issue(
    category: &str,
    subject: &str,
    voters: &[NodeId],
    is_down: impl Fn(&NodeId) -> bool,
) -> Option<Issue> {
    let down: Vec<String> = voters
        .iter()
        .filter(|id| is_down(id))
        .map(|id| id.to_string())
        .collect();
    if down.is_empty() {
        return None;
    }
    let up = voters.len() - down.len();
    let has_quorum = up > voters.len() / 2;
    Some(issue(
        if has_quorum {
            Severity::Warning
        } else {
            Severity::Critical
        },
        category,
        subject,
        if has_quorum {
            "Replicas are missing"
        } else {
            "Majority is lost"
        },
        format!(
            "{up} of {} replicas are up, down: node {}",
            voters.len(),
            down.join(", node ")
        ),
    ))
}

fn sorted(mut ids: Vec<NodeId>) -> Vec<NodeId> {
    ids.sort_unstable();
    ids
}

#[cfg(test)]
mod tests {
    use super::*;

    fn healthy_node() -> NodeDiagnostics {
        NodeDiagnostics {
            accepting_proposals: true,
            voters: vec![1, 2, 3],
            multiraft_enabled: true,
            per_shard_raft_enabled: true,
            coordinator_state: Some("Running".to_string()),
            discovery_enabled: true,
            transport: TransportDiagnostics {
                healthy: true,
                ..Default::default()
            },
            ..Default::default()
        }
    }

    fn peer(node_id: NodeId, healthy: bool) -> PeerDiagnostics {
        PeerDiagnostics {
            node_id,
            is_voter: true,
            discovered: true,
            healthy,
            ..Default::default()
        }
    }

    fn healthy_shard() -> ShardDiagnostics {
        ShardDiagnostics {
            shard_id: 4,
            state: "active".to_string(),
            slot_state: Some("active".to_string()),
            leader_id: Some(1),
            routed_leader_id: Some(1),
            applied_index: Some(0),
            voters: vec![1, 2, 3],
            ..Default::default()
        }
    }

    fn titles(issues: &[Issue]) -> Vec<(&str, &str, Severity)> {
        issues
            .iter()
            .map(|i| (i.subject.as_str(), i.title.as_str(), i.severity))
            .collect()
    }

    #[test]
    fn test_no_issues_on_healthy_node() {
        let issues = find_issues(
            &healthy_node(),
            &[peer(2, true), peer(3, true)],
            &[healthy_shard()],
            &MigrationDiagnostics::default(),
        );
        assert!(issues.is_empty(), "{issues:?}");
        assert_eq!(overall_status(&issues), None);
    }

    #[test]
    fn test_nodes_down() {
        let find = |peers: &[PeerDiagnostics]| {
            find_issues(
                &healthy_node(),
                peers,
                &[healthy_shard()],
                &MigrationDiagnostics::default(),
            )
        };

        let issues = find(&[peer(2, true), peer(3, false)]);
        assert_eq!(
            titles(&issues),
            [
                ("node 3", "Node is down", Severity::Degraded),
                ("main Raft group", "Replicas are missing", Severity::Warning),
                ("shard 4", "Replicas are missing", Severity::Warning),
            ]
        );

        let issues = find(&[peer(2, false), peer(3, false)]);
        assert!(titles(&issues).contains(&("shard 4", "Majority is lost", Severity::Critical)));
        assert_eq!(overall_status(&issues), Some(Severity::Critical));
    }

    #[test]
    fn test_unknown_health_without_discovery() {
        let node = NodeDiagnostics {
            discovery_enabled: false,
            ..healthy_node()
        };
        let issues = find_issues(
            &node,
            &[peer(2, false)],
            &[healthy_shard()],
            &MigrationDiagnostics::default(),
        );
        assert!(issues.is_empty(), "{issues:?}");
    }

    #[test]
    fn test_shard_issues() {
        let no_leader = ShardDiagnostics {
            leader_id: None,
            ..healthy_shard()
        };
        let old_leader = ShardDiagnostics {
            leader_id: Some(2),
            ..healthy_shard()
        };
        let behind = ShardDiagnostics {
            commit_index: 5000,
            applied_index: Some(5000),
            replicas: vec![ReplicaProgress {
                node_id: 2,
                matched_index: 1000,
                lag: 4000,
            }],
            ..healthy_shard()
        };
        let deleted_soon = ShardDiagnostics {
            state: "removing".to_string(),
            slot_state: Some("tombstone".to_string()),
            leader_id: None,
            ..healthy_shard()
        };
        let issues = find_issues(
            &healthy_node(),
            &[],
            &[deleted_soon],
            &MigrationDiagnostics::default(),
        );
        assert!(issues.is_empty(), "{issues:?}");

        let removed = ShardDiagnostics {
            slot_state: Some("draining".to_string()),
            leader_id: None,
            ..healthy_shard()
        };
        for (shard, expected) in [
            (
                no_leader,
                ("shard 4", "Shard has no leader", Severity::Critical),
            ),
            (
                old_leader,
                ("shard 4", "Routing uses an old leader", Severity::Warning),
            ),
            (
                behind,
                ("shard 4 on node 2", "Replica is behind", Severity::Warning),
            ),
            (
                removed,
                ("shard 4", "Shard is being removed", Severity::Info),
            ),
        ] {
            let issues = find_issues(
                &healthy_node(),
                &[],
                &[shard],
                &MigrationDiagnostics::default(),
            );
            assert_eq!(titles(&issues), [expected]);
        }
    }

    #[test]
    fn test_migration_issues() {
        let migrations = MigrationDiagnostics {
            unfinished: vec![
                MigrationDetail {
                    slot_id: 1,
                    error: Some("timeout".to_string()),
                    retry_count: Some(3),
                    ..Default::default()
                },
                MigrationDetail {
                    slot_id: 2,
                    stalled: true,
                    ..Default::default()
                },
                MigrationDetail {
                    slot_id: 3,
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let issues = find_issues(&healthy_node(), &[], &[], &migrations);
        assert_eq!(
            titles(&issues),
            [
                ("slot 1", "Slot migration failed", Severity::Degraded),
                ("slot 2", "Slot migration is stuck", Severity::Warning),
            ]
        );
        assert!(issues[0].detail.contains("timeout"));
    }

    #[test]
    fn test_past_failures_do_not_change_status() {
        let node = NodeDiagnostics {
            put_failures: 2,
            ..healthy_node()
        };
        let issues = find_issues(&node, &[], &[], &MigrationDiagnostics::default());
        assert_eq!(issues.len(), 1);
        assert!(issues[0].cumulative);
        assert_eq!(overall_status(&issues), None);
    }
}
