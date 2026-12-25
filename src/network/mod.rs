//! Network communication layer.

pub(crate) mod framing;
pub mod router;
pub mod rpc;
pub mod server;

pub use router::{MainRaftAdapter, NodeMessageRouter, ShardRaftAdapter};
pub use rpc::{ClientRequest, ClientResponse, Message, PingRequest, PongResponse};
pub use server::{MessageHandler, NetworkServer};
