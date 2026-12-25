//! Dashboard configuration.

use std::net::SocketAddr;
use std::sync::Arc;

use crate::dashboard::event_log::EventLog;
use crate::dashboard::types::PeerDashboard;
use crate::types::NodeId;

/// Configuration for the dashboard server.
#[derive(Debug, Clone)]
pub struct DashboardConfig {
    /// Whether the dashboard is enabled.
    pub enabled: bool,
    /// Port to bind the dashboard server to.
    pub port: u16,
    /// Address to bind to. By default only this machine can reach the dashboard.
    ///
    /// The dashboard has no login, and it can change cache entries and shards. With
    /// another address, such as `0.0.0.0`, everyone in the network can do that.
    pub bind_addr: String,
    /// Interval for SSE updates in milliseconds.
    pub update_interval_ms: u64,
    /// Dashboards of the other nodes. The browser reads them to show the whole
    /// cluster on one page.
    pub peer_dashboards: Vec<PeerDashboard>,
    /// Log messages to show.
    pub event_log: Option<Arc<EventLog>>,
}

impl Default for DashboardConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            port: 8080,
            bind_addr: "127.0.0.1".to_string(),
            update_interval_ms: 1000,
            peer_dashboards: Vec::new(),
            event_log: None,
        }
    }
}

impl DashboardConfig {
    /// Create a new dashboard config with default values.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the port.
    pub fn with_port(mut self, port: u16) -> Self {
        self.port = port;
        self
    }

    /// Set the bind address, for example `0.0.0.0` to allow access from other
    /// machines. See `bind_addr`.
    pub fn with_bind_addr(mut self, addr: impl Into<String>) -> Self {
        self.bind_addr = addr.into();
        self
    }

    /// Set the SSE update interval in milliseconds.
    pub fn with_update_interval_ms(mut self, ms: u64) -> Self {
        self.update_interval_ms = ms;
        self
    }

    /// Add the dashboard of another node, for example `http://127.0.0.1:8082`.
    /// The URL has to work in the browser of the user.
    pub fn with_peer_dashboard(mut self, node_id: NodeId, url: impl Into<String>) -> Self {
        self.peer_dashboards.push(PeerDashboard {
            node_id,
            url: url.into(),
        });
        self
    }

    /// Show the messages of a log.
    pub fn with_event_log(mut self, log: Arc<EventLog>) -> Self {
        self.event_log = Some(log);
        self
    }

    /// Enable or disable the dashboard.
    pub fn with_enabled(mut self, enabled: bool) -> Self {
        self.enabled = enabled;
        self
    }

    /// Get the socket address to bind to.
    /// Returns an error if the address is invalid.
    pub fn socket_addr(&self) -> Result<SocketAddr, std::net::AddrParseError> {
        format!("{}:{}", self.bind_addr, self.port).parse()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_only_reachable_from_this_machine_by_default() {
        let config = DashboardConfig::default();
        assert!(config.socket_addr().unwrap().ip().is_loopback());

        let config = config.with_bind_addr("0.0.0.0");
        assert!(config.socket_addr().unwrap().ip().is_unspecified());
    }
}
