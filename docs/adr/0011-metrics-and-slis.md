# ADR-0011: Metrics Selection and SLIs

## Status
Accepted

## Date
2026-12-01

## Context
In Milestone 3, the distributed key-value store gained $N=3, W=2, R=2$ replication and an append-only WAL, but lacked runtime visibility into tail latency, error rates, shard health, key distribution, and follower replication lag. Without standardized Service Level Indicators (SLIs), operators cannot distinguish transient spikes from node failures or silent replication drift.

## Decision
We instrument both the Coordinator and Storage Shards using Prometheus (`github.com/prometheus/client_golang`) via `/metrics`, and select the following core metrics, explicitly designating a subset as SLIs:

1. **SLI Metrics (User-Facing & Durability Health)**:
   - **Availability SLI**: `kv_http_requests_total{method,route,status}` and `kv_http_errors_total{method,route,status}` — ratio of non-5xx responses to total valid client requests.
   - **Latency SLI**: `kv_http_request_duration_seconds` (histogram with buckets `[0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0]`) — enables PromQL `histogram_quantile` for p50, p95, and p99.
   - **Replication Freshness SLI**: `kv_shard_replication_lag_seconds` and `kv_shard_replication_lag_offsets` — tracks how far follower replicas trail the leader's WAL offset.
2. **Diagnostic / Operational Metrics (Non-SLI)**:
   - `kv_cluster_shards_active` and `kv_cluster_shards_unhealthy` — cluster topology health gauges updated by the coordinator's active `/healthz` prober.
   - `kv_shard_request_duration_seconds` and `kv_shard_requests_total` — isolates per-shard gRPC processing time from coordinator network/quorum overhead.
   - `kv_shard_keys_total` — tracks key distribution across shards to verify consistent-hash balance.
   - Standard Go runtime metrics (`go_goroutines`, `process_resident_memory_bytes`) — kept for capacity debugging, not alerted as SLIs.

## Rationale
- Separating SLIs (user-experienced availability, latency, freshness) from diagnostic metrics prevents alert fatigue on internal fluctuations (e.g., Go GC pauses or goroutine counts) that do not violate user SLOs.
- Histogram buckets from `1ms` to `1s` provide high resolution around our `50ms` p99 target while remaining low-cardinality.

## Alternatives Considered
- **AWS CloudWatch Metrics / EMF**: Rejected because custom high-resolution metrics and log ingestion incur per-metric/GB charges against the AWS Academy sandbox credit ceiling and cannot be tested offline in local Docker Compose.
- **Datadog / Sentry**: Rejected due to external SaaS dependencies and trial/university key expiration risks during defense.

## Code Mapping
- Shared metrics & trace helpers: `pkg/observability/`
- Coordinator `/metrics` and HTTP instrumentation: `pkg/coordinator/server.go`
- Shard `/metrics` and replication lag gauges: `pkg/shard/server.go`, `pkg/shard/grpc_server.go`, `pkg/shard/replication_client.go`
- Prometheus scrape config: `infra/monitoring/prometheus.yml`
