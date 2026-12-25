//! HTTP request handlers for the dashboard API.

pub mod cache;
pub mod cluster;
pub mod diagnostics;
pub mod metrics;
pub mod multiraft;

pub use cache::AppState;
