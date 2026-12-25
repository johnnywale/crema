//! Tests for shard replicas: snapshots, log compaction, membership changes and
//! data transfer between nodes.

#[cfg(test)]
mod tests {
    use crate::cache::storage::CacheStorage;
    use crate::config::{
        CacheConfig, MultiRaftCacheConfig, RaftConfig, ShardRaftConfig, ShardReadMode,
    };
    use crate::consensus::state_machine::CacheStateMachine;
    use crate::consensus::transport::{RaftMessageSender, RaftTransport, TransportMetricsSnapshot};
    use crate::consensus::RaftNode;
    use crate::error::Result;
    use crate::multiraft::slot_table::SlotTable;
    use crate::multiraft::{
        DataTransporter, MultiRaftShardController, RaftMembershipChange, RaftMigrationConfig,
        RpcDataTransporter,
    };
    use crate::network::rpc::Message;
    use crate::network::server::MAX_MESSAGE_SIZE;
    use crate::testing::{allocate_ports, eventually, wait_for_shard_leaders};
    use crate::types::{CacheCommand, NodeId};
    use crate::DistributedCache;
    use futures::future::BoxFuture;
    use parking_lot::Mutex;
    use raft::prelude::{Message as RaftMessage, MessageType};
    use std::collections::{HashMap, HashSet};
    use std::net::SocketAddr;
    use std::sync::{Arc, Weak};
    use std::time::Duration;
    use tokio::sync::mpsc;

    // ==================== In-process Raft group ====================

    /// Delivers messages between Raft nodes of one process.
    #[derive(Default)]
    struct LocalNetwork {
        nodes: Mutex<HashMap<NodeId, Weak<RaftNode>>>,
        isolated: Mutex<HashSet<NodeId>>,
        /// How many of the next snapshots get lost.
        lose_snapshots: Mutex<usize>,
    }

    impl LocalNetwork {
        /// Whether a message gets lost.
        fn drops(&self, msg: &RaftMessage) -> bool {
            let isolated = self.isolated.lock();
            if isolated.contains(&msg.from) || isolated.contains(&msg.to) {
                return true;
            }

            let mut lose_snapshots = self.lose_snapshots.lock();
            let is_lost = *lose_snapshots > 0 && msg.get_msg_type() == MessageType::MsgSnapshot;
            *lose_snapshots -= usize::from(is_lost);
            is_lost
        }
    }

    impl RaftMessageSender for Arc<LocalNetwork> {
        fn send_messages(&self, msgs: Vec<RaftMessage>) {
            for msg in msgs {
                if self.drops(&msg) {
                    continue;
                }
                let node = self.nodes.lock().get(&msg.to).and_then(Weak::upgrade);
                if let Some(node) = node {
                    // Not from inside the sender, which may hold its own locks
                    tokio::spawn(async move {
                        let _ = node.step(msg);
                    });
                }
            }
        }

        fn send_message(&self, _to: NodeId, _msg: Message) -> BoxFuture<'_, Result<()>> {
            Box::pin(async { Ok(()) })
        }

        fn add_peer(&self, _id: NodeId, _addr: SocketAddr) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }

        fn remove_peer(&self, _id: NodeId) {}

        fn get_peer(&self, _id: NodeId) -> Option<SocketAddr> {
            None
        }

        fn peer_ids(&self) -> Vec<NodeId> {
            self.nodes.lock().keys().copied().collect()
        }

        fn metrics(&self) -> TransportMetricsSnapshot {
            RaftTransport::new(0).metrics()
        }

        fn is_healthy(&self) -> bool {
            true
        }

        fn has_peer(&self, id: NodeId) -> bool {
            self.nodes.lock().contains_key(&id)
        }

        fn shutdown(&self) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }
    }

    struct LocalNode {
        raft: Arc<RaftNode>,
        _shutdown_tx: mpsc::Sender<()>,
    }

    impl LocalNode {
        fn start(id: NodeId, voters: Vec<NodeId>, network: &Arc<LocalNetwork>) -> Self {
            Self::start_with_tick(id, voters, network, 10)
        }

        fn start_with_tick(
            id: NodeId,
            voters: Vec<NodeId>,
            network: &Arc<LocalNetwork>,
            tick_interval_ms: u64,
        ) -> Self {
            let storage = Arc::new(CacheStorage::new(&CacheConfig::default()));
            let raft = RaftNode::new_with_transport(
                id,
                voters,
                RaftConfig {
                    tick_interval_ms,
                    ..Default::default()
                },
                Arc::new(CacheStateMachine::new(storage)),
                "127.0.0.1:0".to_string(),
                Arc::new(network.clone()),
            )
            .unwrap();
            network.nodes.lock().insert(id, Arc::downgrade(&raft));
            let (shutdown_tx, shutdown_rx) = mpsc::channel(1);
            tokio::spawn(raft.clone().run_tick_loop(shutdown_rx));
            Self {
                raft,
                _shutdown_tx: shutdown_tx,
            }
        }

        async fn put(&self, key: &str, value: Vec<u8>) {
            self.raft
                .propose(CacheCommand::put(key.as_bytes().to_vec(), value))
                .await
                .unwrap();
        }

        fn has(&self, key: &str) -> bool {
            self.raft.state_machine().storage().contains(key.as_bytes())
        }
    }

    async fn wait_for_leader(nodes: &[LocalNode]) -> usize {
        eventually(Duration::from_secs(20), || async {
            nodes.iter().any(|n| n.raft.is_leader())
        })
        .await
        .expect("a leader should be elected");
        nodes.iter().position(|n| n.raft.is_leader()).unwrap()
    }

    /// A follower that missed a delete gets the state from a snapshot, because
    /// the log was compacted. The deleted key must not survive there.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_follower_catches_up_by_snapshot_without_deleted_keys() {
        let network = Arc::new(LocalNetwork::default());
        let nodes: Vec<LocalNode> = (1..=3)
            .map(|id| LocalNode::start(id, vec![1, 2, 3], &network))
            .collect();
        let leader = &nodes[wait_for_leader(&nodes).await];
        let follower = nodes.iter().find(|n| !n.raft.is_leader()).unwrap();

        leader.put("deleted", b"v".to_vec()).await;
        eventually(Duration::from_secs(10), || async {
            follower.has("deleted")
        })
        .await
        .expect("the follower should replicate the key");

        network.isolated.lock().insert(follower.raft.id());
        leader
            .raft
            .propose(CacheCommand::delete(b"deleted".to_vec()))
            .await
            .unwrap();
        for i in 0..150 {
            leader.put(&format!("k{i}"), b"v".to_vec()).await;
        }
        assert!(leader.raft.compact_log_if_needed(100, 10).await.unwrap());
        assert!(!leader.raft.compact_log_if_needed(100, 10).await.unwrap());

        network.isolated.lock().clear();
        // Not when a certain key is there: a snapshot is installed key by key
        eventually(Duration::from_secs(20), || async {
            follower.raft.applied_index() >= leader.raft.applied_index()
        })
        .await
        .expect("the follower should catch up");
        assert!(!follower.has("deleted"), "a deleted key came back");
        for i in 0..150 {
            assert!(follower.has(&format!("k{i}")), "k{i} is missing");
        }
    }

    fn random_value(len: usize) -> Vec<u8> {
        (0..len / 8)
            .flat_map(|_| rand::random::<u64>().to_le_bytes())
            .collect()
    }

    fn start_group(network: &Arc<LocalNetwork>) -> Vec<LocalNode> {
        (1..=3)
            .map(|id| LocalNode::start(id, vec![1, 2, 3], network))
            .collect()
    }

    /// The leader sends a follower nothing else until it has confirmed a snapshot.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_lost_snapshot_is_sent_again() {
        let network = Arc::new(LocalNetwork::default());
        let nodes = start_group(&network);
        let leader = &nodes[wait_for_leader(&nodes).await];
        let follower = nodes.iter().find(|n| !n.raft.is_leader()).unwrap();

        network.isolated.lock().insert(follower.raft.id());
        for i in 0..50 {
            leader.put(&format!("k{i}"), b"v".to_vec()).await;
        }
        assert!(leader.raft.compact_log_if_needed(10, 0).await.unwrap());

        *network.lose_snapshots.lock() = 1;
        network.isolated.lock().clear();
        eventually(Duration::from_secs(30), || async { follower.has("k49") })
            .await
            .expect("the follower should get another snapshot");
        assert_eq!(*network.lose_snapshots.lock(), 0);
    }

    /// A frame holds at most 16MB, but entries and snapshots can be larger. They have
    /// to get to the followers as well.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_large_entry_and_snapshot_reach_a_follower() {
        let addrs = cluster_addrs(3);
        let config = |id: NodeId| {
            let peers = addrs.iter().copied().filter(|(n, _)| *n != id).collect();
            // Slow ticks, so that handling the large values on a busy machine does not
            // take longer than the election timeout
            CacheConfig::new(id, addrs[id as usize - 1].1)
                .with_seed_nodes(peers)
                .with_raft_config(RaftConfig {
                    tick_interval_ms: 300,
                    ..Default::default()
                })
        };
        let first = DistributedCache::new(config(1)).await.unwrap();
        let second = DistributedCache::new(config(2)).await.unwrap();
        eventually(Duration::from_secs(30), || async {
            first.is_leader() || second.is_leader()
        })
        .await
        .expect("a leader should be elected");
        let (leader, follower) = if first.is_leader() {
            (&first, &second)
        } else {
            (&second, &first)
        };

        // The largest entry that a put accepts, which does not fit into one frame
        let largest = random_value(MAX_MESSAGE_SIZE - 8);
        // Without optimization this can take longer than a proposal may on a busy machine
        eventually(Duration::from_secs(60), || async {
            leader.put("largest", largest.clone()).await.is_ok()
        })
        .await
        .expect("the entry should be accepted");
        leader.put("other", random_value(4_000_000)).await.unwrap();
        eventually(Duration::from_secs(30), || async {
            follower.contains(b"largest") && follower.contains(b"other")
        })
        .await
        .expect("the entry should be replicated");

        // The third node starts after the log is compacted, so it needs the snapshot
        leader.raft().compact_log(0).await.unwrap();
        let third = DistributedCache::new(config(3)).await.unwrap();
        eventually(Duration::from_secs(60), || async {
            third.contains(b"other") && third.get(b"largest").await == Some(largest.clone().into())
        })
        .await
        .expect("the snapshot should be installed");

        for cache in [first, second, third] {
            cache.shutdown().await;
        }
    }

    /// A follower does not know how far the log is committed until the leader says
    /// so. Waiting for what it knows would miss the latest writes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_follower_catches_up_with_leader_on_request() {
        let network = Arc::new(LocalNetwork::default());
        let nodes = start_group(&network);
        let leader = &nodes[wait_for_leader(&nodes).await];
        eventually(Duration::from_secs(10), || async {
            nodes.iter().all(|n| n.raft.leader_id().is_some())
        })
        .await
        .unwrap();

        for i in 0..50 {
            let key = format!("k{i}");
            leader.put(&key, b"v".to_vec()).await;
            for node in &nodes {
                node.raft.catch_up_with_leader().await.unwrap();
                assert!(node.has(&key), "{key} is missing on {}", node.raft.id());
            }
        }

        network.isolated.lock().insert(leader.raft.id());
        assert!(leader.raft.catch_up_with_leader().await.is_err());
    }

    /// The proposal of a leader that is cut off is lost to the next leader. Once
    /// that is decided, the node may propose again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_lost_proposal_does_not_fence_a_node_for_good() {
        let network = Arc::new(LocalNetwork::default());
        let nodes = start_group(&network);
        let old_leader = &nodes[wait_for_leader(&nodes).await];
        old_leader.put("before", b"v".to_vec()).await;

        network.isolated.lock().insert(old_leader.raft.id());
        let raft = old_leader.raft.clone();
        let lost = tokio::spawn(async move {
            raft.propose(CacheCommand::put(b"lost".to_vec(), b"v".to_vec()))
                .await
        });
        eventually(Duration::from_secs(4), || async {
            nodes
                .iter()
                .any(|n| n.raft.id() != old_leader.raft.id() && n.raft.is_leader())
        })
        .await
        .expect("the others should elect a leader");
        network.isolated.lock().clear();
        assert!(lost.await.unwrap().is_err());

        assert!(!old_leader.raft.is_fenced());
        let new_leader = nodes.iter().find(|n| n.raft.is_leader()).unwrap();
        if new_leader.raft.id() != old_leader.raft.id() {
            new_leader
                .raft
                .transfer_leadership(old_leader.raft.id(), Duration::from_secs(10))
                .await
                .unwrap();
        }
        eventually(Duration::from_secs(10), || async {
            old_leader.raft.is_leader()
        })
        .await
        .unwrap();
        old_leader.put("after", b"v".to_vec()).await;
        assert!(!old_leader.has("lost"));
    }

    // ==================== Cache cluster ====================

    async fn start_cache(id: NodeId, addrs: &[(NodeId, SocketAddr)]) -> Arc<DistributedCache> {
        start_cache_with(id, addrs, ShardRaftConfig::fast_for_tests()).await
    }

    async fn start_cache_with(
        id: NodeId,
        addrs: &[(NodeId, SocketAddr)],
        shard_raft_config: ShardRaftConfig,
    ) -> Arc<DistributedCache> {
        let peers: Vec<_> = addrs.iter().copied().filter(|(n, _)| *n != id).collect();
        let addr = addrs.iter().find(|(n, _)| *n == id).unwrap().1;
        let config = CacheConfig::new(id, addr)
            .with_seed_nodes(peers.clone())
            .with_multiraft_config(MultiRaftCacheConfig {
                enabled: true,
                num_shards: 2,
                auto_init_shards: false,
                per_shard_raft_enabled: true,
                shard_raft_config,
                ..Default::default()
            });
        let cache = Arc::new(DistributedCache::new(config).await.unwrap());

        let coordinator = cache.multiraft_coordinator().unwrap();
        coordinator.init_shard_raft_infrastructure().await.unwrap();
        for (peer, peer_addr) in peers {
            coordinator.register_node_address(peer, peer_addr);
            coordinator.add_shard_transport_peer(peer, peer_addr).await;
        }
        coordinator.init().await.unwrap();
        coordinator.start_shard_raft_manager().await.unwrap();
        cache.setup_shard_message_handler();
        cache
    }

    fn cluster_addrs(count: usize) -> Vec<(NodeId, SocketAddr)> {
        allocate_ports(count)
            .into_iter()
            .zip(1..)
            .map(|(port, id)| (id, SocketAddr::from(([127, 0, 0, 1], port))))
            .collect()
    }

    /// Moving a replica must really change the Raft group and copy the data.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_shard_replica_moves_to_another_node() {
        const SHARD: u32 = 0;
        let addrs = cluster_addrs(4);
        let mut caches = Vec::new();
        for id in 1..=3 {
            caches.push(start_cache(id, &addrs[..3]).await);
        }
        wait_for_shard_leaders(&caches).await;

        let leader = caches
            .iter()
            .find(|c| {
                let shard = c.multiraft_coordinator().unwrap().get_shard(SHARD).unwrap();
                shard.raft_node().unwrap().is_leader()
            })
            .unwrap();
        let coordinator = leader.multiraft_coordinator().unwrap();
        let shard = coordinator.get_shard(SHARD).unwrap();
        for i in 0..50 {
            shard.put(format!("k{i}").into(), "v".into()).await.unwrap();
        }

        let new_node = start_cache(4, &addrs).await;
        for cache in &caches {
            let coordinator = cache.multiraft_coordinator().unwrap();
            coordinator.register_node_address(4, addrs[3].1);
            coordinator.add_shard_transport_peer(4, addrs[3].1).await;
        }

        coordinator.enable_raft_migration_with_config(RaftMigrationConfig {
            progress_poll_interval: Duration::from_millis(50),
            ..Default::default()
        });
        coordinator.set_shard_raft_controller(Arc::new(MultiRaftShardController::new(
            coordinator.clone(),
        )));
        let migrations = coordinator.raft_migration_coordinator().unwrap();
        migrations
            .plan_migration(RaftMembershipChange::transfer(SHARD, leader.node_id(), 4))
            .unwrap();
        tokio::time::timeout(Duration::from_secs(60), migrations.execute_migration(SHARD))
            .await
            .expect("the migration should not hang")
            .unwrap();

        let new_shard = new_node
            .multiraft_coordinator()
            .unwrap()
            .get_shard(SHARD)
            .unwrap();
        let new_raft = new_shard.raft_node().unwrap();
        eventually(Duration::from_secs(10), || async {
            let mut voters = new_raft.raft_node().voters();
            voters.sort_unstable();
            let expected: Vec<NodeId> = (1..=4).filter(|id| *id != leader.node_id()).collect();
            voters == expected
        })
        .await
        .expect("the new node should replace the old one");
        for i in 0..50 {
            let key = format!("k{i}");
            assert!(
                new_shard.storage().contains(key.as_bytes()),
                "{key} is missing"
            );
        }

        for cache in caches.iter().chain([&new_node]) {
            cache.shutdown().await;
        }
    }

    /// A cache node must answer requests of an `RpcDataTransporter`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_shard_data_is_fetched_from_another_node() {
        let addrs = cluster_addrs(2);
        let source = start_cache(1, &addrs[..1]).await;
        wait_for_shard_leaders(std::slice::from_ref(&source)).await;
        let shard = source
            .multiraft_coordinator()
            .unwrap()
            .get_shard(0)
            .unwrap();
        for i in 0..25 {
            shard
                .put(format!("k{i:02}").into(), "v".into())
                .await
                .unwrap();
        }
        shard
            .put_with_ttl("ttl".into(), "v".into(), Duration::from_secs(600))
            .await
            .unwrap();

        let transport = Arc::new(RaftTransport::new(2));
        transport.add_peer(1, addrs[0].1).await;
        let transporter = RpcDataTransporter::new(2, transport);

        let mut entries = Vec::new();
        loop {
            let last_key = entries
                .last()
                .map(|e: &crate::MigrationTransferEntry| e.key.clone());
            let batch = transporter
                .fetch_batch(1, 0, last_key.as_deref(), 10)
                .await
                .unwrap();
            assert!(batch.entries.len() <= 10);
            entries.extend(batch.entries);
            if batch.is_final {
                break;
            }
        }
        assert_eq!(entries.len(), 26);
        assert!(entries.windows(2).all(|pair| pair[0].key < pair[1].key));
        assert!(entries.last().unwrap().expires_at_nanos.is_some());
        assert!(transporter.fetch_batch(1, 99, None, 10).await.is_err());
        assert!(transporter.get_shard_size(1, 0).await.unwrap() > 0);

        source.shutdown().await;
    }

    /// A node that missed the broadcast of a topology change gets it from a peer as
    /// soon as it hears of a later one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_missed_topology_change_is_caught_up() {
        let addrs = cluster_addrs(3);
        let mut caches = Vec::new();
        for id in 1..=3 {
            caches.push(start_cache(id, &addrs).await);
        }
        wait_for_shard_leaders(&caches).await;
        for cache in &caches {
            cache.enable_slot_routing().await.unwrap();
        }

        // Add a shard without telling the others
        let first = caches[0].multiraft_coordinator().unwrap();
        let control_plane = first.slot_control_plane().unwrap();
        let missed_id = control_plane.reserve_shard_id();
        first.create_shard(missed_id).await.unwrap();
        control_plane.add_shard_with_id(missed_id).unwrap();

        let added = caches[0].add_shard().await.unwrap();
        for cache in &caches {
            let coordinator = cache.multiraft_coordinator().unwrap();
            assert_eq!(coordinator.slot_epoch(), Some(added.new_epoch));
            assert_eq!(
                coordinator.get_all_slot_assignments(),
                first.get_all_slot_assignments(),
                "node {} has other slot owners",
                cache.node_id()
            );
            assert!(coordinator.get_shard(missed_id).is_some());
        }

        for cache in &caches {
            cache.shutdown().await;
        }
    }

    /// Nodes that change the topology at the same time must agree on the result.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_concurrent_topology_changes_agree() {
        let addrs = cluster_addrs(3);
        let mut caches = Vec::new();
        for id in 1..=3 {
            caches.push(start_cache(id, &addrs).await);
        }
        wait_for_shard_leaders(&caches).await;
        for cache in &caches {
            cache.enable_slot_routing().await.unwrap();
        }
        let first = caches[0].multiraft_coordinator().unwrap();
        let epoch_before = first.get_slot_table_epoch();

        let results = futures::future::join_all(caches.iter().map(|cache| cache.add_shard())).await;
        let mut epochs: Vec<u64> = results
            .into_iter()
            .map(|result| result.unwrap().new_epoch.value())
            .collect();
        epochs.sort_unstable();
        let expected: Vec<u64> = (1..=3).map(|i| epoch_before + i).collect();
        assert_eq!(epochs, expected);

        eventually(Duration::from_secs(10), || async {
            caches.iter().all(|cache| {
                let coordinator = cache.multiraft_coordinator().unwrap();
                coordinator.get_slot_table_epoch() == epoch_before + 3
                    && coordinator.get_all_slot_assignments() == first.get_all_slot_assignments()
            })
        })
        .await
        .expect("all nodes should have the same slot owners");

        for cache in &caches {
            cache.shutdown().await;
        }
    }

    /// Right after the start the main Raft group has no leader yet. A topology change
    /// has to wait for it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_topology_change_waits_for_a_leader() {
        let addrs = cluster_addrs(2);
        // Without the second node there is no quorum
        let first = start_cache(1, &addrs).await;
        first.enable_slot_routing().await.unwrap();
        let adding = {
            let first = first.clone();
            tokio::spawn(async move { first.add_shard().await })
        };
        tokio::time::sleep(Duration::from_secs(4)).await;
        assert!(!adding.is_finished());

        let second = start_cache(2, &addrs).await;
        adding.await.unwrap().unwrap();

        first.shutdown().await;
        second.shutdown().await;
    }

    /// Removing a shard that is still taking over the data of another removed shard
    /// must not lose that data.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_shards_removed_in_quick_succession_keep_their_data() {
        let addrs = cluster_addrs(1);
        let cache = start_cache(1, &addrs).await;
        wait_for_shard_leaders(std::slice::from_ref(&cache)).await;
        cache.enable_slot_routing().await.unwrap();
        let last = cache.add_shard().await.unwrap().shard_id;
        cache.start_slot_migration();
        for i in 0..200 {
            cache.put(format!("k{i}"), "v").await.unwrap();
        }

        cache.remove_shard(0).await.unwrap();
        cache.remove_shard(1).await.unwrap();
        let coordinator = cache.multiraft_coordinator().unwrap();
        eventually(Duration::from_secs(60), || async {
            coordinator
                .slot_table_snapshot()
                .unwrap()
                .slots
                .iter()
                .all(|slot| slot.owner == last && !slot.state.is_migrating())
        })
        .await
        .expect("all slots should move to the remaining shard");
        for i in 0..200 {
            let key = format!("k{i}");
            let value = cache.consistent_get(key.as_bytes()).await.unwrap();
            assert!(value.is_some(), "{key} is missing");
        }

        cache.shutdown().await;
    }

    /// A node that restarts creates the initial shards again, including one that the
    /// cluster has removed. It must not use that shard.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_restarted_node_follows_earlier_topology_changes() {
        async fn enable_slots(cache: &DistributedCache) {
            cache.enable_slot_routing().await.unwrap();
            cache.start_slot_migration();
        }
        async fn wait_for_same_slots(caches: &[Arc<DistributedCache>]) {
            eventually(Duration::from_secs(60), || async {
                let tables: Vec<_> = caches.iter().map(|c| c.slot_table().unwrap()).collect();
                tables.iter().all(|table| {
                    let mut slots = table.slots.iter().zip(&tables[0].slots);
                    slots.all(|(a, b)| a.owner == b.owner && !a.state.is_migrating())
                })
            })
            .await
            .expect("all nodes should have the same slot owners and finish migrating");
        }

        let addrs = cluster_addrs(3);
        let mut caches = Vec::new();
        for id in 1..=3 {
            caches.push(start_cache(id, &addrs).await);
        }
        wait_for_shard_leaders(&caches).await;
        for cache in &caches {
            enable_slots(cache).await;
        }
        for i in 0..100 {
            caches[i % 3].put(format!("k{i}"), "v").await.unwrap();
        }
        caches[0].remove_shard(0).await.unwrap();
        wait_for_same_slots(&caches).await;

        caches[2].shutdown().await;
        caches[2] = start_cache(3, &addrs).await;
        wait_for_shard_leaders(&caches).await;
        enable_slots(&caches[2]).await;
        assert_eq!(caches[2].slot_epoch(), caches[0].slot_epoch());
        assert!(caches[2].remove_shard(0).await.is_err());

        // Shard 1 is the only one that is left
        let added = caches[2].add_shard().await.unwrap().shard_id;
        wait_for_same_slots(&caches).await;
        caches[2].remove_shard(1).await.unwrap();
        wait_for_same_slots(&caches).await;
        for cache in &caches {
            let slots = cache.slot_table().unwrap().slots;
            assert!(slots.iter().all(|slot| slot.owner == added));
            for i in 0..100 {
                let value = cache.get(format!("k{i}").as_bytes()).await;
                assert!(value.is_some(), "k{i} is missing on {}", cache.node_id());
            }
        }
        for cache in &caches {
            cache.shutdown().await;
        }
    }

    /// A node that has not heard that a slot has moved still goes to the old shard.
    /// Its operations must reach the new one all the same.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_operations_of_an_outdated_node_reach_the_new_shard() {
        let addrs = cluster_addrs(3);
        let mut caches = Vec::new();
        for id in 1..=3 {
            caches.push(start_cache(id, &addrs).await);
        }
        wait_for_shard_leaders(&caches).await;
        for cache in &caches {
            cache.enable_slot_routing().await.unwrap();
            cache.start_slot_migration();
        }

        let keys: Vec<String> = (0..60).map(|i| format!("k{i}")).collect();
        for key in &keys {
            caches[0].put(key.clone(), "old").await.unwrap();
        }
        let outdated = caches[1].multiraft_coordinator().unwrap();
        let before = outdated.slot_table_snapshot().unwrap();
        let new_shard = caches[0].add_shard().await.unwrap().shard_id;
        eventually(Duration::from_secs(60), || async {
            caches.iter().all(|cache| {
                let coordinator = cache.multiraft_coordinator().unwrap();
                let table = coordinator.slot_table_snapshot().unwrap();
                table.slots.iter().all(|slot| !slot.state.is_migrating())
            })
        })
        .await
        .expect("the migration should finish");

        let moved: Vec<&String> = keys
            .iter()
            .filter(|key| caches[0].shard_for_key(key.as_bytes()) == Some(new_shard))
            .collect();
        assert!(moved.len() >= 3, "too few keys have moved");

        let forget = || {
            outdated.forget_topology_changes_since(before.clone());
            assert_ne!(outdated.shard_for_key(moved[0].as_bytes()), new_shard);
        };
        forget();
        let read = caches[1].consistent_get(moved[0].as_bytes()).await.unwrap();
        assert_eq!(read, Some("old".into()));

        forget();
        caches[1].put(moved[1].clone(), "new").await.unwrap();
        let read = caches[0].consistent_get(moved[1].as_bytes()).await.unwrap();
        assert_eq!(read, Some("new".into()));

        forget();
        caches[1].delete(moved[2].clone()).await.unwrap();
        let read = caches[0].consistent_get(moved[2].as_bytes()).await.unwrap();
        assert_eq!(read, None);

        // The slots go back to their old shards, which accept writes again
        caches[0].remove_shard(new_shard).await.unwrap();
        for key in moved {
            caches[2].put(key.clone(), "back").await.unwrap();
            let read = caches[1].consistent_get(key.as_bytes()).await.unwrap();
            assert_eq!(read, Some("back".into()));
        }

        for cache in &caches {
            cache.shutdown().await;
        }
    }

    /// A node can write to a slot's old shard until that shard knows about the move.
    /// The new shard must not take writes before, or nobody could tell which of two
    /// values is newer.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_writes_of_an_outdated_node_are_ordered_with_those_of_others() {
        let addrs = cluster_addrs(3);
        let mut caches = Vec::new();
        for id in 1..=3 {
            caches.push(start_cache(id, &addrs).await);
        }
        wait_for_shard_leaders(&caches).await;
        for cache in &caches {
            cache.enable_slot_routing().await.unwrap();
        }

        let outdated = caches[1].multiraft_coordinator().unwrap();
        let before = outdated.slot_table_snapshot().unwrap();
        let total_slots = before.slots.len();
        let slot = |key: &str| SlotTable::compute_slot_for(key.as_bytes(), total_slots);
        let keys: Vec<String> = (0..20_000).map(|i| format!("k{i}")).collect();
        let new_shard = caches[0].add_shard().await.unwrap().shard_id;
        // Three keys of the same slot, which has moved
        let moved = |key: &&String| caches[0].shard_for_key(key.as_bytes()) == Some(new_shard);
        let first = keys.iter().find(moved).unwrap();
        let same_slot: Vec<&String> = keys.iter().filter(|k| slot(k) == slot(first)).collect();
        let [written, deleted, untouched] = same_slot[..3] else {
            unreachable!()
        };

        // Written before the move
        let forget = || {
            outdated.forget_topology_changes_since(before.clone());
            assert_ne!(outdated.shard_for_key(written.as_bytes()), new_shard);
        };
        forget();
        for key in [written, deleted, untouched] {
            caches[1].put(key.clone(), "old").await.unwrap();
        }
        assert_ne!(outdated.shard_for_key(written.as_bytes()), new_shard);

        for key in [written, deleted] {
            caches[0].put(key.clone(), "first").await.unwrap();
        }
        forget();
        caches[1].put(written.clone(), "second").await.unwrap();
        forget();
        caches[1].delete(deleted.clone()).await.unwrap();

        let expected = [
            (written, Some("second")),
            (deleted, None),
            (untouched, Some("old")),
        ];
        let assert_values = || async {
            for cache in &caches {
                for (key, value) in expected {
                    let read = cache.consistent_get(key.as_bytes()).await.unwrap();
                    assert_eq!(read, value.map(|v| v.into()), "{key}");
                }
            }
        };
        assert_values().await;

        for cache in &caches {
            cache.start_slot_migration();
        }
        let table = caches[0].multiraft_coordinator().unwrap();
        eventually(Duration::from_secs(60), || async {
            let slots = table.slot_table_snapshot().unwrap().slots;
            slots.iter().all(|slot| !slot.state.is_migrating())
        })
        .await
        .expect("the migration should finish");
        assert_values().await;

        for cache in &caches {
            cache.shutdown().await;
        }
    }

    /// The leader of the old shard answers reads itself in this mode, but not after
    /// the slot has moved away.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_leader_of_the_old_shard_does_not_miss_moved_keys() {
        let addrs = cluster_addrs(3);
        let mut caches = Vec::new();
        for id in 1..=3 {
            let config = ShardRaftConfig {
                read_mode: ShardReadMode::LeaderOnly,
                ..ShardRaftConfig::fast_for_tests()
            };
            caches.push(start_cache_with(id, &addrs, config).await);
        }
        wait_for_shard_leaders(&caches).await;
        for cache in &caches {
            cache.enable_slot_routing().await.unwrap();
            cache.start_slot_migration();
        }
        let keys: Vec<String> = (0..60).map(|i| format!("k{i}")).collect();
        for key in &keys {
            caches[0].put(key.clone(), "v").await.unwrap();
        }
        let before = caches[0].slot_table().unwrap();
        caches[0].add_shard().await.unwrap();
        eventually(Duration::from_secs(60), || async {
            caches.iter().all(|cache| {
                let slots = cache.slot_table().unwrap().slots;
                slots.iter().all(|slot| !slot.state.is_migrating())
            })
        })
        .await
        .expect("the migration should finish");

        for cache in &caches {
            let coordinator = cache.multiraft_coordinator().unwrap();
            for key in &keys {
                coordinator.forget_topology_changes_since(before.clone());
                let read = coordinator.get(key.as_bytes()).await.unwrap();
                assert_eq!(read, Some("v".into()), "{key} on {}", cache.node_id());
            }
            // The next node learns about the move from this one
            coordinator.sync_cluster_state().await.unwrap();
        }

        for cache in &caches {
            cache.shutdown().await;
        }
    }

    /// With these read modes a write is visible on every node as soon as it is done.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_shard_read_modes_see_the_latest_write() {
        for read_mode in [ShardReadMode::Linearizable, ShardReadMode::LeaderOnly] {
            let addrs = cluster_addrs(3);
            let mut caches = Vec::new();
            for id in 1..=3 {
                let config = ShardRaftConfig {
                    read_mode,
                    ..ShardRaftConfig::fast_for_tests()
                };
                caches.push(start_cache_with(id, &addrs, config).await);
            }
            wait_for_shard_leaders(&caches).await;

            for i in 0..30 {
                let value = format!("v{i}");
                caches[i % 3].put("k", value.clone()).await.unwrap();
                for cache in &caches {
                    let read = cache.get(b"k").await;
                    assert_eq!(read, Some(value.clone().into()), "{read_mode:?}");
                }
            }
            for cache in &caches {
                cache.shutdown().await;
            }
        }
    }

    /// Each replica evicts entries on its own, so the node that moves a slot may not
    /// have every entry the other replicas have.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_moved_slots_are_deleted_on_every_replica() {
        let addrs = cluster_addrs(3);
        let mut caches = Vec::new();
        for id in 1..=3 {
            caches.push(start_cache(id, &addrs).await);
        }
        wait_for_shard_leaders(&caches).await;
        for cache in &caches {
            cache.enable_slot_routing().await.unwrap();
        }
        let shard_storage = |cache: &DistributedCache, shard_id| {
            let shard = cache.multiraft_coordinator().unwrap().get_shard(shard_id);
            shard.unwrap().storage().clone()
        };

        let keys: Vec<String> = (0..90).map(|i| format!("k{i}")).collect();
        for key in &keys {
            caches[0].put(key.clone(), "v").await.unwrap();
        }
        let old_shards: Vec<u32> = keys
            .iter()
            .map(|key| caches[0].shard_for_key(key.as_bytes()).unwrap())
            .collect();
        eventually(Duration::from_secs(10), || async {
            caches.iter().all(|cache| {
                let mut entries = keys.iter().zip(&old_shards);
                entries.all(|(key, id)| shard_storage(cache, *id).contains(key.as_bytes()))
            })
        })
        .await
        .expect("every node should have every key");
        for (i, (key, shard_id)) in keys.iter().zip(&old_shards).enumerate() {
            let storage = shard_storage(&caches[i % 3], *shard_id);
            storage.invalidate(key.as_bytes()).await;
        }

        for cache in &caches {
            cache.start_slot_migration();
        }
        let new_shard = caches[0].add_shard().await.unwrap().shard_id;
        eventually(Duration::from_secs(60), || async {
            caches.iter().all(|cache| {
                let slots = cache.slot_table().unwrap().slots;
                slots.iter().all(|slot| !slot.state.is_migrating())
            })
        })
        .await
        .expect("the migration should finish");

        let moved = |key: &str| caches[0].shard_for_key(key.as_bytes()) == Some(new_shard);
        assert!(keys.iter().filter(|key| moved(key)).count() >= 9);
        let left_behind = || {
            let mut left_behind = Vec::new();
            for cache in &caches {
                for (key, shard_id) in keys.iter().zip(&old_shards) {
                    if moved(key) && shard_storage(cache, *shard_id).contains(key.as_bytes()) {
                        left_behind.push((cache.node_id(), key));
                    }
                }
            }
            left_behind
        };
        let deleted = eventually(Duration::from_secs(5), || async {
            left_behind().is_empty()
        })
        .await;
        assert!(deleted.is_ok(), "left behind: {:?}", left_behind());

        for cache in &caches {
            cache.shutdown().await;
        }
    }

    /// A slot can go back to its old shard before the old value of an overwritten key
    /// is deleted there. Reads must not return it meanwhile.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_old_value_is_not_read_when_a_slot_comes_back() {
        for read_mode in [
            ShardReadMode::Local,
            ShardReadMode::LeaderOnly,
            ShardReadMode::Linearizable,
        ] {
            let addrs = cluster_addrs(1);
            let config = ShardRaftConfig {
                read_mode,
                ..ShardRaftConfig::fast_for_tests()
            };
            let cache = start_cache_with(1, &addrs, config).await;
            wait_for_shard_leaders(std::slice::from_ref(&cache)).await;
            cache.enable_slot_routing().await.unwrap();
            let coordinator = cache.multiraft_coordinator().unwrap();

            let keys: Vec<String> = (0..60).map(|i| format!("k{i}")).collect();
            for key in &keys {
                cache.put(key.clone(), "old").await.unwrap();
            }
            let old_shards: Vec<u32> = keys
                .iter()
                .map(|key| cache.shard_for_key(key.as_bytes()).unwrap())
                .collect();
            let new_shard = cache.add_shard().await.unwrap().shard_id;
            wait_for_shard_leaders(std::slice::from_ref(&cache)).await;
            let (key, old_shard) = keys
                .iter()
                .zip(old_shards)
                .find(|(key, _)| cache.shard_for_key(key.as_bytes()) == Some(new_shard))
                .unwrap();
            cache.put(key.clone(), "new").await.unwrap();
            // As if the old value had not been deleted yet
            let storage = coordinator.get_shard(old_shard).unwrap().storage().clone();
            storage.insert(key.clone().into(), "old".into()).await;

            cache.remove_shard(new_shard).await.unwrap();
            assert_eq!(cache.shard_for_key(key.as_bytes()), Some(old_shard));
            for _ in 0..2 {
                let read = cache.get(key.as_bytes()).await;
                assert_eq!(read, Some("new".into()), "{read_mode:?}");
                let read = cache.consistent_get(key.as_bytes()).await.unwrap();
                assert_eq!(read, Some("new".into()), "{read_mode:?}");
            }

            cache.start_slot_migration();
            eventually(Duration::from_secs(60), || async {
                let slots = cache.slot_table().unwrap().slots;
                slots.iter().all(|slot| !slot.state.is_migrating())
            })
            .await
            .expect("the migration should finish");
            assert_eq!(cache.get(key.as_bytes()).await, Some("new".into()));
            // Never copied to the other shard
            for key in &keys {
                assert!(cache.get(key.as_bytes()).await.is_some(), "{key}");
            }
            cache.shutdown().await;
        }
    }

    /// The old shard cannot record that it has given a slot away while it has no leader.
    /// If the new one took writes meanwhile, their values would lose against the older
    /// ones once the slot goes back.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_new_shard_takes_no_write_before_the_old_one_knows_of_the_move() {
        let addrs = cluster_addrs(1);
        let cache = start_cache(1, &addrs).await;
        wait_for_shard_leaders(std::slice::from_ref(&cache)).await;
        cache.enable_slot_routing().await.unwrap();
        let coordinator = cache.multiraft_coordinator().unwrap();

        let keys: Vec<String> = (0..60).map(|i| format!("k{i}")).collect();
        for key in &keys {
            cache.put(key.clone(), "old").await.unwrap();
        }
        let old_shards: Vec<u32> = keys
            .iter()
            .map(|key| cache.shard_for_key(key.as_bytes()).unwrap())
            .collect();
        let new_shard = cache.add_shard().await.unwrap().shard_id;
        wait_for_shard_leaders(std::slice::from_ref(&cache)).await;
        let (key, old_shard) = keys
            .iter()
            .zip(old_shards)
            .find(|(key, _)| cache.shard_for_key(key.as_bytes()) == Some(new_shard))
            .unwrap();

        let manager = coordinator.shard_raft_manager().unwrap();
        let old_raft = manager.get_shard(old_shard).unwrap().raft_node().clone();
        let paused = old_raft.pause_without_leader().await;
        let put = tokio::spawn({
            let (cache, key) = (cache.clone(), key.clone());
            async move { cache.put(key, "new").await }
        });
        tokio::time::sleep(Duration::from_secs(1)).await;
        let new_storage = coordinator.get_shard(new_shard).unwrap().storage().clone();
        assert!(!new_storage.contains(key.as_bytes()));
        drop(paused);
        put.await.unwrap().unwrap();
        assert!(new_storage.contains(key.as_bytes()));

        // As if the old value had not been deleted yet
        let storage = coordinator.get_shard(old_shard).unwrap().storage().clone();
        storage.insert(key.clone().into(), "old".into()).await;
        cache.remove_shard(new_shard).await.unwrap();
        cache.start_slot_migration();
        eventually(Duration::from_secs(60), || async {
            let slots = cache.slot_table().unwrap().slots;
            slots.iter().all(|slot| !slot.state.is_migrating())
        })
        .await
        .expect("the migration should finish");
        assert_eq!(cache.get(key.as_bytes()).await, Some("new".into()));
        cache.shutdown().await;
    }

    /// A replica that is behind may only know that the shard has released a slot at an
    /// earlier time, and not that it has got the slot back since. A node must not take
    /// that for the release that has to come before its write to the next shard.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_earlier_release_of_a_slot_does_not_count() {
        const OLD_SHARD: u32 = 0;
        let addrs = cluster_addrs(3);
        let mut caches = Vec::new();
        for id in 1..=3 {
            caches.push(start_cache(id, &addrs).await);
        }
        wait_for_shard_leaders(&caches).await;
        for cache in &caches {
            cache.enable_slot_routing().await.unwrap();
            cache.start_slot_migration();
        }
        async fn wait_for_migrations(caches: &[Arc<DistributedCache>]) {
            eventually(Duration::from_secs(60), || async {
                caches.iter().all(|cache| {
                    let slots = cache.slot_table().unwrap().slots;
                    slots.iter().all(|slot| !slot.state.is_migrating())
                })
            })
            .await
            .expect("the migration should finish");
        }
        let manager = |cache: &DistributedCache| {
            let coordinator = cache.multiraft_coordinator().unwrap();
            coordinator.shard_raft_manager().unwrap()
        };

        // With a single shard left, the slots can only come back to that one
        caches[0].remove_shard(1).await.unwrap();
        wait_for_migrations(&caches).await;

        // The slots of these keys leave it for the first time
        let mut keys: Vec<String> = (0..200).map(|i| format!("k{i}")).collect();
        let second = caches[0].add_shard().await.unwrap().shard_id;
        wait_for_migrations(&caches).await;
        keys.retain(|key| caches[0].shard_for_key(key.as_bytes()) == Some(second));

        // This one does not notice that they come back
        let follows = |cache: &Arc<DistributedCache>| {
            let old_shard = manager(cache).get_shard(OLD_SHARD).unwrap();
            !old_shard.is_leader()
        };
        let behind = caches.remove(caches.iter().position(follows).unwrap());
        manager(&behind).transport().unregister_shard(OLD_SHARD);
        caches[0].remove_shard(second).await.unwrap();
        wait_for_migrations(&caches).await;

        // They leave again, and one node has not heard of that
        for cache in caches.iter().chain([&behind]) {
            cache.stop_slot_migration();
        }
        let outdated = caches[1].multiraft_coordinator().unwrap();
        let before = outdated.slot_table_snapshot().unwrap();
        let third = caches[0].add_shard().await.unwrap().shard_id;
        eventually(Duration::from_secs(20), || async {
            let mut all = caches.iter().chain([&behind]);
            all.all(|cache| {
                let shard = manager(cache).get_shard(third);
                shard.is_some_and(|shard| shard.leader_id().is_some())
            })
        })
        .await
        .expect("the third shard should have a leader");
        let has_moved = |key: &&String| behind.shard_for_key(key.as_bytes()) == Some(third);
        let key = keys.iter().find(has_moved).unwrap();

        // Whether this write is accepted or not, the next one is newer
        let put = behind.put(key.clone(), "first");
        let _ = tokio::time::timeout(Duration::from_secs(2), put).await;
        outdated.forget_topology_changes_since(before);
        caches[1].put(key.clone(), "second").await.unwrap();
        let read = caches[0].consistent_get(key.as_bytes()).await.unwrap();
        assert_eq!(read, Some("second".into()));

        for cache in caches.iter().chain([&behind]) {
            cache.shutdown().await;
        }
    }

    /// The node that moves a slot can lose the leadership of the new shard on the way.
    /// The other nodes must hear of the completion all the same.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_migration_finishes_after_a_leader_change() {
        let addrs = cluster_addrs(3);
        let mut caches = Vec::new();
        for id in 1..=3 {
            caches.push(start_cache(id, &addrs).await);
        }
        wait_for_shard_leaders(&caches).await;
        for cache in &caches {
            cache.enable_slot_routing().await.unwrap();
        }
        for i in 0..100 {
            caches[i % 3].put(format!("k{i}"), "v").await.unwrap();
        }
        let new_shard = caches[0].add_shard().await.unwrap().shard_id;
        for cache in &caches {
            cache.start_slot_migration();
        }

        let is_done = |cache: &DistributedCache| {
            let slots = cache.slot_table().unwrap().slots;
            slots.iter().all(|slot| !slot.state.is_migrating())
        };
        let start = std::time::Instant::now();
        while !caches.iter().all(|cache| is_done(cache)) {
            // Well before another node takes the migration over because it is stale
            assert!(
                start.elapsed() < Duration::from_secs(45),
                "the migration should finish"
            );
            tokio::time::sleep(Duration::from_millis(500)).await;
            if start.elapsed() > Duration::from_secs(5) {
                continue;
            }
            for cache in &caches {
                let coordinator = cache.multiraft_coordinator().unwrap();
                let manager = coordinator.shard_raft_manager().unwrap();
                let shard = manager.get_shard(new_shard).unwrap();
                if shard.is_leader() {
                    let next = cache.node_id() % 3 + 1;
                    let raft = shard.raft_node();
                    let _ = raft.transfer_leadership(next, Duration::from_secs(1)).await;
                    break;
                }
            }
        }
        for i in 0..100 {
            let key = format!("k{i}");
            for cache in &caches {
                let value = cache.consistent_get(key.as_bytes()).await.unwrap();
                assert!(value.is_some(), "{key} is missing");
            }
        }

        for cache in &caches {
            cache.shutdown().await;
        }
    }
}
