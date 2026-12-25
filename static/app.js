// Crema Dashboard Application

document.addEventListener('alpine:init', () => {
    Alpine.data('dashboard', () => ({
        // Connection state
        connected: false,
        eventSource: null,

        // Cluster state
        nodeId: 0,
        isLeader: false,
        leaderId: null,
        term: 0,
        raftPeerCount: 0,
        commitIndex: 0,
        appliedIndex: 0,

        // Cache stats
        entryCount: 0,
        hitRate: 0,
        hits: 0,
        misses: 0,

        // Metrics
        getTotal: 0,
        putTotal: 0,
        putSuccess: 0,
        putFailures: 0,
        avgGetLatencyMs: 0,
        avgPutLatencyMs: 0,
        getLatencyP50: 0,
        getLatencyP90: 0,
        getLatencyP99: 0,
        putLatencyP50: 0,
        putLatencyP90: 0,
        putLatencyP99: 0,

        // Multi-Raft
        multiraftEnabled: false,
        totalShards: 0,
        activeShards: 0,
        localLeaderShards: 0,
        operationsPerSec: 0,
        totalEntries: 0,
        shards: [],

        // Slot routing
        slotRoutingEnabled: false,
        slotEpoch: 0,
        totalSlots: 1024,
        activeMigrations: 0,
        completedMigrations: 0,
        failedMigrations: 0,
        totalKeysMigrated: 0,

        // Shard management
        shardOperationLoading: false,
        showRemoveDialog: false,
        removeShardTarget: null,

        // Cluster shard comparison
        clusterComparison: {
            local_node_id: 0,
            nodes: [],
            differences: [],
            is_consistent: true,
            summary: ''
        },

        // Comprehensive metrics
        comprehensiveMetrics: {
            node_id: 0,
            timestamp_ms: 0,
            categories: [],
            total_metrics: 0
        },
        expandedCategories: ['Cache Operations', 'Latency'],

        // Diagnostics of all nodes, the local one first:
        // { node_id, url, data, error }. `data` is the last known state.
        nodes: [],
        selectedNodeId: null,
        // Issues by key, with the time they were first and last seen
        issueHistory: {},
        issuesLoaded: false,
        showResolved: false,
        logs: { enabled: false, total: 0, entries: [] },
        lastOps: null,

        // Cache operations form
        opKey: '',
        opValue: '',
        opTtl: '',
        opResult: null,
        opResultType: 'info',
        opLoading: false,

        // Initialize
        init() {
            this.connect();
            this.fetchInitialData();
            this.poll(() => this.fetchDiagnostics(), 2000);
            this.poll(() => this.fetchLogs(), 2000);
            this.poll(() => this.fetchClusterComparison(), 5000);
            this.poll(() => this.fetchComprehensiveMetrics(), 5000);
        },

        // Run a task now, and again some time after it has finished
        async poll(task, intervalMs) {
            try {
                await task();
            } catch (err) {
                console.error('Update failed:', err);
            }
            setTimeout(() => this.poll(task, intervalMs), intervalMs);
        },

        // Fetch the diagnostics of this node and of the nodes it knows
        async fetchDiagnostics() {
            const local = await this.fetchNode('', this.nodes[0]);
            const peers = local.data ? local.data.peer_dashboards : [];
            const others = await Promise.all(peers.map(peer => this.fetchNode(
                peer.url,
                this.nodes.find(n => n.url === peer.url) || { node_id: peer.node_id },
            )));
            this.nodes = [local, ...others];
            if (this.selectedNodeId === null && local.data) {
                this.selectedNodeId = local.node_id;
            }
            if (local.data && !local.error) {
                const { node, migrations } = local.data;
                this.slotRoutingEnabled = node.slot_routing_enabled;
                this.slotEpoch = node.slot_epoch;
                this.activeMigrations = migrations.active;
                this.completedMigrations = migrations.completed;
                this.failedMigrations = migrations.failed;
                this.totalKeysMigrated = migrations.keys_migrated;
                this.localLeaderShards = node.leader_shards;
            }
            this.updateIssues();
        },

        async fetchNode(url, previous) {
            try {
                const res = await fetch(`${url}/api/diagnostics`, {
                    signal: AbortSignal.timeout(3000),
                });
                if (!res.ok) throw new Error(`HTTP ${res.status}`);
                const data = await res.json();
                return { node_id: data.node_id, url, data, error: null };
            } catch (err) {
                return {
                    node_id: previous ? previous.node_id : null,
                    url,
                    data: previous && previous.data ? previous.data : null,
                    error: err.message,
                };
            }
        },

        async fetchLogs() {
            try {
                const res = await fetch('/api/logs');
                this.logs = await res.json();
            } catch (err) {
                console.error('Failed to fetch logs:', err);
            }
        },

        // Collect the issues of all nodes and remember when they came and went
        updateIssues() {
            const current = [];
            for (const node of this.nodes) {
                const name = node.node_id === null ? 'this node' : `Node ${node.node_id}`;
                if (node.error) {
                    current.push({
                        node: name,
                        severity: 'critical',
                        category: 'node',
                        subject: 'dashboard',
                        title: 'Node does not respond',
                        detail: `No answer from its dashboard: ${node.error}`,
                    });
                } else {
                    current.push(...node.data.issues.map(issue => ({ ...issue, node: name })));
                }
            }
            for (const diff of this.clusterComparison.differences) {
                current.push({
                    node: 'Cluster',
                    severity: 'warning',
                    category: 'consistency',
                    subject: `shard ${diff.shard_id}`,
                    title: `Nodes disagree: ${this.formatDiffType(diff.diff_type)}`,
                    detail: diff.description + (diff.node_a_value && diff.node_b_value
                        ? ` (${diff.node_a_value} vs ${diff.node_b_value})` : ''),
                });
            }
            current.push(...this.findDivergedShards());

            const now = Date.now();
            const history = {};
            for (const [key, issue] of Object.entries(this.issueHistory)) {
                history[key] = { ...issue, active: false };
            }
            for (const issue of current) {
                const key = [issue.node, issue.category, issue.subject, issue.title].join('|');
                const known = history[key];
                // An issue that comes back starts anew
                const firstSeen = known && this.issueHistory[key].active ? known.firstSeen : now;
                history[key] = { ...issue, key, active: true, firstSeen, lastSeen: now };
            }
            // Keep the latest resolved issues
            this.issueHistory = Object.fromEntries(
                Object.entries(history)
                    .sort(([, a], [, b]) => b.active - a.active || b.lastSeen - a.lastSeen)
                    .filter(([, issue], idx) => issue.active || idx < current.length + 50)
            );
            this.issuesLoaded = true;
        },

        // Replicas that applied the same log but hold a different number of entries.
        // The nodes are not read at the same moment, so writes and expiring entries
        // cause short differences. Only report those that last.
        findDivergedShards() {
            const replicas = {};
            for (const node of this.nodes.filter(n => n.data && !n.error)) {
                for (const shard of node.data.shards) {
                    if (shard.applied_index === null || shard.state !== 'active') continue;
                    (replicas[shard.shard_id] ||= []).push({ node: node.node_id, shard });
                }
            }
            const since = this.divergedSince || {};
            this.divergedSince = {};
            const issues = [];
            for (const [id, list] of Object.entries(replicas)) {
                const sameLog = new Set(list.map(r => r.shard.applied_index)).size === 1;
                const sameCount = new Set(list.map(r => r.shard.entry_count)).size === 1;
                if (!sameLog || sameCount) continue;
                this.divergedSince[id] = since[id] || Date.now();
                if (Date.now() - this.divergedSince[id] < 10000) continue;
                issues.push({
                    node: 'Cluster',
                    severity: 'warning',
                    category: 'consistency',
                    subject: `shard ${id}`,
                    title: 'Replicas hold different data',
                    detail: 'Same log position, but the entry counts are '
                        + list.map(r => `${r.shard.entry_count} on node ${r.node}`).join(', '),
                });
            }
            return issues;
        },

        get activeIssues() {
            const order = ['critical', 'degraded', 'warning', 'info'];
            return Object.values(this.issueHistory)
                .filter(issue => issue.active)
                .sort((a, b) => (a.cumulative || false) - (b.cumulative || false)
                    || order.indexOf(a.severity) - order.indexOf(b.severity)
                    || a.key.localeCompare(b.key, undefined, { numeric: true }));
        },

        get resolvedIssues() {
            return this.groupIssues(Object.values(this.issueHistory)
                .filter(issue => !issue.active)
                .sort((a, b) => b.lastSeen - a.lastSeen));
        },

        // Show the same problem of several shards or nodes only once
        groupIssues(issues) {
            const groups = new Map();
            for (const issue of issues) {
                const key = [issue.severity, issue.category, issue.title, issue.detail].join('|');
                const group = groups.get(key);
                if (!group) {
                    groups.set(key, {
                        ...issue, key, nodes: new Set([issue.node]), subjects: new Set([issue.subject]),
                    });
                    continue;
                }
                group.nodes.add(issue.node);
                group.subjects.add(issue.subject);
                group.firstSeen = Math.min(group.firstSeen, issue.firstSeen);
                group.lastSeen = Math.max(group.lastSeen, issue.lastSeen);
            }
            return [...groups.values()];
        },

        // For example `Node 1, 2 / shard 0, 1, 5`
        issuePlace(group) {
            const join = names => [...names].reduce((text, name) => {
                const [, prefix, id] = name.match(/^(\w+ )(\d+)$/) || [];
                return text && prefix && text.startsWith(prefix) ? `${text}, ${id}` : (text ? `${text}, ${name}` : name);
            }, '');
            return `${join(group.nodes)} / ${join(group.subjects)}`;
        },

        // Overall state, without information and counts of past events
        get clusterStatus() {
            if (!this.issuesLoaded) return 'loading';
            const current = this.activeIssues.filter(i => !i.cumulative && i.severity !== 'info');
            return current.length > 0 ? current[0].severity : 'healthy';
        },

        countIssues(severity) {
            return this.groupIssues(this.activeIssues).filter(i => i.severity === severity).length;
        },

        get selectedNode() {
            const node = this.nodes.find(n => n.node_id === this.selectedNodeId);
            return node && node.data ? node.data : null;
        },

        // Shards of a node without those that are removed and only wait to be deleted
        liveShards(data) {
            return data.shards.filter(s => !s.delete_at_ms);
        },

        removedShards(data) {
            return data.shards.filter(s => s.delete_at_ms);
        },

        // The same for the comparison, which does not say what is removed.
        // Keep a removed shard the nodes disagree about.
        comparedShards(node) {
            const known = this.nodes.flatMap(n => n.data ? this.removedShards(n.data) : []);
            const removed = new Set(known.map(s => s.shard_id));
            return node.shards.filter(s => !removed.has(s.shard_id) || s.slot_count > 0
                || this.clusterComparison.differences.some(d => d.shard_id === s.shard_id));
        },

        formatRemoved(data) {
            return this.removedShards(data).map(s => {
                const seconds = Math.max(0, Math.round((s.delete_at_ms - Date.now()) / 1000));
                return `S${s.shard_id} is removed and empty, it will be deleted `
                    + (seconds > 0 ? `in ${Math.floor(seconds / 60)}m ${seconds % 60}s` : 'shortly');
            }).join('. ');
        },

        nodeStatus(node) {
            if (node.error) return 'critical';
            return node.data.status || 'healthy';
        },

        nodeName(id) {
            return id === null || id === undefined ? 'none' : `N${id}`;
        },

        formatReplicas(shard) {
            if (!shard.is_leader || shard.replicas.length === 0) return '-';
            return shard.replicas
                .map(r => `N${r.node_id}: ${r.lag === 0 ? 'in sync' : r.lag + ' behind'}`)
                .join(', ');
        },

        formatBytes(n) {
            if (n >= 1048576) return (n / 1048576).toFixed(1) + ' MB';
            if (n >= 1024) return (n / 1024).toFixed(1) + ' KB';
            return `${n || 0} B`;
        },

        formatAge(ms) {
            const seconds = Math.max(0, Math.round((Date.now() - ms) / 1000));
            if (seconds < 60) return `${seconds}s`;
            if (seconds < 3600) return `${Math.floor(seconds / 60)}m ${seconds % 60}s`;
            return `${Math.floor(seconds / 3600)}h ${Math.floor(seconds % 3600 / 60)}m`;
        },

        // Connect to SSE endpoint
        connect() {
            if (this.eventSource) {
                this.eventSource.close();
            }

            this.eventSource = new EventSource('/api/events');

            this.eventSource.onopen = () => {
                console.log('SSE connected');
                this.connected = true;
            };

            this.eventSource.onerror = (e) => {
                console.error('SSE error:', e);
                this.connected = false;
                // Reconnect after 3 seconds
                setTimeout(() => this.connect(), 3000);
            };

            this.eventSource.addEventListener('metrics', (e) => {
                const data = JSON.parse(e.data);
                this.updateMetrics(data);
            });

            this.eventSource.addEventListener('cluster_status', (e) => {
                const data = JSON.parse(e.data);
                this.updateClusterStatus(data);
            });

            this.eventSource.addEventListener('shard_update', (e) => {
                const data = JSON.parse(e.data);
                this.updateShards(data);
            });
        },

        // Fetch initial data
        async fetchInitialData() {
            try {
                // Fetch cluster status
                const statusRes = await fetch('/api/cluster/status');
                const status = await statusRes.json();
                this.updateClusterStatus(status);

                // Fetch metrics
                const metricsRes = await fetch('/api/metrics');
                const metrics = await metricsRes.json();
                this.updateMetrics(metrics);

                // Fetch multiraft stats
                const multiraftRes = await fetch('/api/multiraft/stats');
                const multiraft = await multiraftRes.json();
                this.multiraftEnabled = multiraft.enabled;
                this.totalShards = multiraft.total_shards;
                this.activeShards = multiraft.active_shards;
                this.localLeaderShards = multiraft.local_leader_shards;

                // Fetch shards
                if (this.multiraftEnabled) {
                    const shardsRes = await fetch('/api/multiraft/shards');
                    const shardsData = await shardsRes.json();
                    this.shards = shardsData.shards;
                }

                // Fetch slot routing status
                await this.fetchSlotStatus();
            } catch (err) {
                console.error('Failed to fetch initial data:', err);
            }
        },

        // Fetch slot routing status
        async fetchSlotStatus() {
            try {
                const res = await fetch('/api/multiraft/slots/status');
                const data = await res.json();
                this.slotRoutingEnabled = data.enabled;
                this.slotEpoch = data.epoch;
                this.totalSlots = data.total_slots;
                this.activeMigrations = data.active_migrations;
                this.completedMigrations = data.completed_migrations;
                this.failedMigrations = data.failed_migrations;
                this.totalKeysMigrated = data.total_keys_migrated;
            } catch (err) {
                console.error('Failed to fetch slot status:', err);
            }
        },

        // Fetch cluster shard comparison
        async fetchClusterComparison() {
            try {
                const res = await fetch('/api/multiraft/shards/compare');
                const data = await res.json();
                this.clusterComparison = data;
            } catch (err) {
                console.error('Failed to fetch cluster comparison:', err);
            }
        },

        // Fetch comprehensive metrics
        async fetchComprehensiveMetrics() {
            try {
                const res = await fetch('/api/metrics/comprehensive');
                const data = await res.json();
                this.comprehensiveMetrics = data;
            } catch (err) {
                console.error('Failed to fetch comprehensive metrics:', err);
            }
        },

        // Update handlers
        updateMetrics(data) {
            const ops = data.get_total + data.put_total + data.delete_total;
            const now = performance.now();
            if (this.lastOps && now > this.lastOps.time) {
                this.operationsPerSec =
                    Math.max(0, ops - this.lastOps.ops) * 1000 / (now - this.lastOps.time);
            }
            this.lastOps = { ops, time: now };
            this.getTotal = data.get_total;
            this.hits = data.get_hits;
            this.misses = data.get_misses;
            this.hitRate = data.hit_rate;
            this.putTotal = data.put_total;
            this.putSuccess = data.put_success;
            this.putFailures = data.put_failures;
            this.entryCount = data.cache_entries;
            this.isLeader = data.is_leader;
            this.term = data.raft_term;
            this.avgGetLatencyMs = data.avg_get_latency_ms;
            this.avgPutLatencyMs = data.avg_put_latency_ms;
            this.getLatencyP50 = data.get_latency_p50_ms;
            this.getLatencyP90 = data.get_latency_p90_ms;
            this.getLatencyP99 = data.get_latency_p99_ms;
            this.putLatencyP50 = data.put_latency_p50_ms;
            this.putLatencyP90 = data.put_latency_p90_ms;
            this.putLatencyP99 = data.put_latency_p99_ms;
        },

        updateClusterStatus(data) {
            this.nodeId = data.node_id;
            this.leaderId = data.leader_id;
            this.isLeader = data.is_leader;
            this.term = data.term;
            this.raftPeerCount = data.raft_peer_count;
            this.commitIndex = data.commit_index;
            this.appliedIndex = data.applied_index;
        },

        updateShards(data) {
            this.shards = data.shards;
            this.totalShards = data.total_shards;
            this.totalEntries = data.total_entries || 0;
        },

        // Cache operations
        async doGet() {
            if (!this.opKey) {
                this.showResult('Please enter a key', 'error');
                return;
            }

            this.opLoading = true;
            try {
                const res = await fetch(`/api/cache/get/${encodeURIComponent(this.opKey)}`);
                const data = await res.json();

                if (data.success) {
                    if (data.value !== null && data.value !== undefined) {
                        const shardInfo = data.shard_id !== undefined ? ` (shard ${data.shard_id})` : '';
                        const latency = data.latency_ms ? `, ${data.latency_ms.toFixed(2)}ms` : '';
                        this.showResult(`GET "${this.opKey}" = "${data.value}"${shardInfo}${latency}`, 'success');
                    } else {
                        this.showResult(`GET "${this.opKey}" = (not found)`, 'info');
                    }
                } else {
                    this.showResult(`GET failed: ${data.error}`, 'error');
                }
            } catch (err) {
                this.showResult(`GET error: ${err.message}`, 'error');
            }
            this.opLoading = false;
        },

        async doPut() {
            if (!this.opKey || !this.opValue) {
                this.showResult('Please enter key and value', 'error');
                return;
            }

            this.opLoading = true;
            try {
                const body = {
                    key: this.opKey,
                    value: this.opValue,
                };
                if (this.opTtl) {
                    body.ttl_seconds = parseInt(this.opTtl, 10);
                }

                const res = await fetch('/api/cache/put', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify(body),
                });
                const data = await res.json();

                if (data.success) {
                    const shardInfo = data.shard_id !== undefined ? ` (shard ${data.shard_id})` : '';
                    const latency = data.latency_ms ? `, ${data.latency_ms.toFixed(2)}ms` : '';
                    const ttlInfo = this.opTtl ? `, TTL ${this.opTtl}s` : '';
                    this.showResult(`PUT "${this.opKey}" = "${this.opValue}"${ttlInfo}${shardInfo}${latency}`, 'success');
                } else {
                    this.showResult(`PUT failed: ${data.error}`, 'error');
                }
            } catch (err) {
                this.showResult(`PUT error: ${err.message}`, 'error');
            }
            this.opLoading = false;
        },

        async doDelete() {
            if (!this.opKey) {
                this.showResult('Please enter a key', 'error');
                return;
            }

            this.opLoading = true;
            try {
                const res = await fetch(`/api/cache/delete/${encodeURIComponent(this.opKey)}`, {
                    method: 'DELETE',
                });
                const data = await res.json();

                if (data.success) {
                    const shardInfo = data.shard_id !== undefined ? ` (shard ${data.shard_id})` : '';
                    const latency = data.latency_ms ? `, ${data.latency_ms.toFixed(2)}ms` : '';
                    this.showResult(`DELETE "${this.opKey}"${shardInfo}${latency}`, 'success');
                } else {
                    this.showResult(`DELETE failed: ${data.error}`, 'error');
                }
            } catch (err) {
                this.showResult(`DELETE error: ${err.message}`, 'error');
            }
            this.opLoading = false;
        },

        clearForm() {
            this.opKey = '';
            this.opValue = '';
            this.opTtl = '';
            this.opResult = null;
        },

        showResult(message, type) {
            this.opResult = message;
            this.opResultType = type;
        },

        // Shard management functions
        async addShard() {
            if (this.shardOperationLoading) return;

            this.shardOperationLoading = true;
            try {
                const res = await fetch('/api/multiraft/shards/add', { method: 'POST' });
                const data = await res.json();

                if (data.success) {
                    this.showResult(
                        `Added shard S${data.shard_id} with ${data.slots_assigned} slots (epoch ${data.new_epoch})`,
                        'success'
                    );
                    // Refresh data
                    await this.fetchSlotStatus();
                    await this.fetchInitialData();
                } else {
                    this.showResult(`Failed to add shard: ${data.error}`, 'error');
                }
            } catch (err) {
                this.showResult(`Error adding shard: ${err.message}`, 'error');
            }
            this.shardOperationLoading = false;
        },

        showRemoveShardDialog() {
            this.removeShardTarget = null;
            this.showRemoveDialog = true;
        },

        async removeShard() {
            if (this.shardOperationLoading || this.removeShardTarget === null) return;

            this.shardOperationLoading = true;
            this.showRemoveDialog = false;

            try {
                const res = await fetch(`/api/multiraft/shards/${this.removeShardTarget}`, {
                    method: 'DELETE'
                });
                const data = await res.json();

                if (data.success) {
                    this.showResult(
                        `Removing shard S${data.shard_id}, redistributing ${data.slots_redistributed} slots (epoch ${data.new_epoch})`,
                        'success'
                    );
                    // Refresh data
                    await this.fetchSlotStatus();
                    await this.fetchInitialData();
                } else {
                    this.showResult(`Failed to remove shard: ${data.error}`, 'error');
                }
            } catch (err) {
                this.showResult(`Error removing shard: ${err.message}`, 'error');
            }

            this.removeShardTarget = null;
            this.shardOperationLoading = false;
        },

        // Formatting helpers
        formatNumber(n) {
            if (n === null || n === undefined) return '0';
            if (n >= 1000000) return (n / 1000000).toFixed(1) + 'M';
            if (n >= 1000) return (n / 1000).toFixed(1) + 'K';
            return n.toString();
        },

        formatPercent(n) {
            if (n === null || n === undefined) return '0%';
            return (n * 100).toFixed(1) + '%';
        },

        formatLatency(ms) {
            if (ms === null || ms === undefined || isNaN(ms)) return '-';
            if (ms < 0.01) return '<0.01ms';
            if (ms < 1) return ms.toFixed(2) + 'ms';
            return ms.toFixed(1) + 'ms';
        },

        formatOpsPerSec(ops) {
            if (ops === null || ops === undefined || isNaN(ops)) return '0';
            if (ops >= 1000000) return (ops / 1000000).toFixed(1) + 'M';
            if (ops >= 1000) return (ops / 1000).toFixed(1) + 'K';
            return ops.toFixed(0);
        },

        // Shard helpers
        getShardClass(shard) {
            const leaderId = shard.leader_id || 0;
            const nodeClass = `shard-node-${(leaderId % 5) + 1}`;
            const localClass = shard.is_leader ? 'shard-local' : '';
            const migratingClass = (shard.incoming_slots > 0 || shard.outgoing_slots > 0) ? 'shard-migrating' : '';
            return `${nodeClass} ${localClass} ${migratingClass}`.trim();
        },

        getLeaderDisplay(shard) {
            if (shard.leader_id === null || shard.leader_id === undefined) {
                return 'N/A';
            }
            return `N${shard.leader_id}`;
        },

        // Cluster comparison helpers
        getShardComparisonClass(shard, nodeId) {
            const hasDiff = this.clusterComparison.differences.some(
                d => d.shard_id === shard.shard_id
            );
            const leaderId = shard.leader_id || 0;
            const nodeClass = `shard-node-${(leaderId % 5) + 1}`;
            const diffClass = hasDiff ? 'shard-diff' : '';
            return `${nodeClass} ${diffClass}`.trim();
        },

        formatDiffType(diffType) {
            const types = {
                'missing_shard': 'Missing',
                'leader_mismatch': 'Leader',
                'term_mismatch': 'Term',
                'slot_count_mismatch': 'Slots',
                'active_state_mismatch': 'State'
            };
            return types[diffType] || diffType;
        },

        // Comprehensive metrics helpers
        toggleCategory(categoryName) {
            const idx = this.expandedCategories.indexOf(categoryName);
            if (idx >= 0) {
                this.expandedCategories.splice(idx, 1);
            } else {
                this.expandedCategories.push(categoryName);
            }
        },

        formatTimestamp(ms) {
            if (!ms) return '-';
            const date = new Date(ms);
            return date.toLocaleTimeString();
        },

        formatMetricValue(metric) {
            const val = metric.value;
            if (val === null || val === undefined) return '-';

            // Handle special cases
            if (metric.name.endsWith('_rate')) {
                return (val * 100).toFixed(1) + '%';
            }
            if (metric.name.includes('is_leader')) {
                return val > 0 ? 'Yes' : 'No';
            }

            // Format large numbers
            if (val >= 1000000) return (val / 1000000).toFixed(2) + 'M';
            if (val >= 1000) return (val / 1000).toFixed(2) + 'K';
            if (Number.isInteger(val)) return val.toString();
            return val.toFixed(2);
        },

        getMetricValueClass(metric) {
            const name = metric.name.toLowerCase();
            const val = metric.value;

            if (name.includes('failure') || name.includes('error') || name.includes('miss')) {
                return val > 0 ? 'metric-warning' : '';
            }
            if (name.includes('success') || name.includes('hit')) {
                return val > 0 ? 'metric-success' : '';
            }
            if (name.includes('is_leader')) {
                return val > 0 ? 'metric-success' : '';
            }
            return '';
        },

        // Cleanup
        destroy() {
            if (this.eventSource) {
                this.eventSource.close();
            }
        }
    }));
});
