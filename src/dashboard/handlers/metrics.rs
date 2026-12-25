//! Metrics handlers.
//!
//! Provides endpoints for metrics in both JSON and Prometheus formats.
//! When the `metrics` feature is enabled, the Prometheus endpoint uses
//! the native metrics-exporter-prometheus output alongside the legacy format.

use axum::{
    extract::State,
    http::{header, StatusCode},
    response::IntoResponse,
    Json,
};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::dashboard::handlers::AppState;
use crate::dashboard::types::{
    ComprehensiveMetricsResponse, HistogramData, MetricCategory, MetricValue, MetricsResponse,
};
use crate::metrics::{Counter, Gauge, Histogram};

/// GET /api/metrics
///
/// Returns cache metrics in JSON format for easy consumption by dashboards.
pub async fn get_metrics(State(cache): State<AppState>) -> Json<MetricsResponse> {
    cache.stats(); // Bring the gauges up to date
    let snapshot = cache.metrics().snapshot();

    let hit_rate = if snapshot.get_total > 0 {
        snapshot.get_hits as f64 / snapshot.get_total as f64
    } else {
        0.0
    };

    Json(MetricsResponse {
        get_total: snapshot.get_total,
        get_hits: snapshot.get_hits,
        get_misses: snapshot.get_misses,
        hit_rate,
        put_total: snapshot.put_total,
        put_success: snapshot.put_success,
        put_failures: snapshot.put_failures,
        delete_total: snapshot.delete_total,
        cache_entries: snapshot.cache_entries,
        is_leader: snapshot.is_leader,
        raft_term: snapshot.raft_term,
        avg_get_latency_ms: snapshot.get_latency.mean() * 1000.0,
        avg_put_latency_ms: snapshot.put_latency.mean() * 1000.0,
        get_latency_p50_ms: snapshot.get_latency.percentile(50.0) * 1000.0,
        get_latency_p90_ms: snapshot.get_latency.percentile(90.0) * 1000.0,
        get_latency_p99_ms: snapshot.get_latency.percentile(99.0) * 1000.0,
        put_latency_p50_ms: snapshot.put_latency.percentile(50.0) * 1000.0,
        put_latency_p90_ms: snapshot.put_latency.percentile(90.0) * 1000.0,
        put_latency_p99_ms: snapshot.put_latency.percentile(99.0) * 1000.0,
        forward_total: snapshot.forward_total,
        forward_success: snapshot.forward_success,
        forward_failures: snapshot.forward_failures,
        forward_timeouts: snapshot.forward_timeouts,
        forward_pending: snapshot.forward_pending,
    })
}

/// GET /api/metrics/prometheus
///
/// Returns metrics in Prometheus exposition format for scraping.
///
/// When the `metrics` feature is enabled, this combines output from both:
/// 1. The native `metrics-exporter-prometheus` recorder (comprehensive metrics)
/// 2. The legacy `CacheMetrics::to_prometheus()` (backward compatibility)
pub async fn get_prometheus_metrics(State(cache): State<AppState>) -> impl IntoResponse {
    let mut prometheus_output = String::new();

    // When metrics feature is enabled, try to get native prometheus output first
    #[cfg(feature = "metrics")]
    {
        let native_output = crate::metrics::prometheus::render_metrics();
        if !native_output.is_empty() {
            prometheus_output.push_str(&native_output);
            prometheus_output.push_str("\n# Legacy metrics below\n");
        }
    }

    // Always include legacy metrics for backward compatibility
    cache.stats(); // Bring the gauges up to date
    prometheus_output.push_str(&cache.metrics().to_prometheus());

    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
        prometheus_output,
    )
}

fn counter(counter: &Counter) -> MetricValue {
    MetricValue {
        name: counter.name().to_string(),
        description: counter.help().to_string(),
        metric_type: "counter".to_string(),
        value: Some(counter.get() as f64),
        histogram: None,
    }
}

fn gauge(name: &str, description: &str, value: f64) -> MetricValue {
    MetricValue {
        name: name.to_string(),
        description: description.to_string(),
        metric_type: "gauge".to_string(),
        value: Some(value),
        histogram: None,
    }
}

fn int_gauge(value: &Gauge) -> MetricValue {
    gauge(value.name(), value.help(), value.get() as f64)
}

fn histogram(histogram: &Histogram) -> MetricValue {
    let snapshot = histogram.snapshot();
    MetricValue {
        name: histogram.name().to_string(),
        description: histogram.help().to_string(),
        metric_type: "histogram".to_string(),
        value: None,
        histogram: Some(HistogramData {
            count: snapshot.count,
            sum: snapshot.sum,
            mean: snapshot.mean() * 1000.0,
            p50: snapshot.percentile(50.0) * 1000.0,
            p90: snapshot.percentile(90.0) * 1000.0,
            p99: snapshot.percentile(99.0) * 1000.0,
        }),
    }
}

/// GET /api/metrics/comprehensive
///
/// Returns the metrics grouped by category with metadata.
/// `CacheMetrics` has more metrics, but nothing records them yet. They are left
/// out, because a constant 0 looks like a working metric.
pub async fn get_comprehensive_metrics(
    State(cache): State<AppState>,
) -> Json<ComprehensiveMetricsResponse> {
    cache.stats(); // Bring the gauges up to date
    let metrics = cache.metrics();
    if let Some(coordinator) = cache.multiraft_coordinator() {
        metrics.set_pending_forwards(coordinator.pending_forwards_count());
    }

    let timestamp_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);

    let mut categories = vec![
        (
            "Cache Operations",
            vec![
                counter(&metrics.get_total),
                counter(&metrics.get_hits),
                counter(&metrics.get_misses),
                gauge(
                    "cache_hit_rate",
                    "Cache hit rate (0.0 - 1.0)",
                    metrics.snapshot().hit_rate(),
                ),
                counter(&metrics.put_total),
                counter(&metrics.put_success),
                counter(&metrics.put_failures),
                counter(&metrics.delete_total),
                int_gauge(&metrics.cache_entries),
                int_gauge(&metrics.cache_size_bytes),
            ],
        ),
        (
            "Latency",
            vec![
                histogram(&metrics.get_latency),
                histogram(&metrics.put_latency),
                histogram(&metrics.delete_latency),
                histogram(&metrics.forward_latency),
            ],
        ),
        (
            "Raft/Consensus",
            vec![
                gauge(
                    "raft_is_leader",
                    "Whether this node is the Raft leader",
                    if metrics.is_leader() { 1.0 } else { 0.0 },
                ),
                int_gauge(&metrics.raft_term),
                int_gauge(&metrics.raft_commit_index),
                int_gauge(&metrics.raft_applied_index),
                int_gauge(&metrics.raft_peers),
            ],
        ),
        (
            "Forwarding",
            vec![
                counter(&metrics.forward_total),
                counter(&metrics.forward_success),
                counter(&metrics.forward_failures),
                counter(&metrics.forward_timeouts),
                int_gauge(&metrics.forward_pending),
            ],
        ),
    ];
    if cache.is_slot_routing_enabled() {
        categories.push((
            "Slot Migration",
            vec![
                int_gauge(&metrics.slots_pending),
                int_gauge(&metrics.slots_claimed),
                int_gauge(&metrics.slots_streaming),
                int_gauge(&metrics.slots_prepared),
                counter(&metrics.epoch_conflicts),
            ],
        ));
    }

    let categories: Vec<_> = categories
        .into_iter()
        .map(|(name, metrics)| MetricCategory {
            name: name.to_string(),
            metrics,
        })
        .collect();

    Json(ComprehensiveMetricsResponse {
        node_id: cache.node_id(),
        timestamp_ms,
        total_metrics: categories.iter().map(|c| c.metrics.len()).sum(),
        categories,
    })
}
