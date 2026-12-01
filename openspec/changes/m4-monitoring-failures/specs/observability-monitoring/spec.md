# observability-monitoring Specification

## Purpose

Provides cluster-wide metrics exposition, distributed trace-correlated structured logging, visualization dashboards, and automated alerting so operators can detect node failures, latency regressions, and replication lag.

## ADDED Requirements

### Requirement: Prometheus Metrics Exposition
Both the coordinator and every storage shard SHALL expose an HTTP GET `/metrics` endpoint in Prometheus text exposition format recording request latency histograms (supporting p50, p95, p99 calculation), request throughput counters, error counters by status/operation, active healthy shard count, replication lag, and per-shard key distribution.

#### Scenario: Scrape coordinator metrics
- **WHEN** Prometheus scrapes `GET /metrics` on the coordinator after CRUD traffic
- **THEN** the response returns HTTP 200 with Prometheus metrics including `kv_http_request_duration_seconds` buckets, `kv_http_requests_total`, `kv_http_errors_total`, and `kv_cluster_shards_active`

#### Scenario: Scrape storage shard metrics
- **WHEN** Prometheus scrapes `GET /metrics` on a storage shard
- **THEN** the response returns HTTP 200 with Prometheus metrics including `kv_shard_request_duration_seconds`, `kv_shard_replication_lag_offsets`, `kv_shard_replication_lag_seconds`, and `kv_shard_keys_total`

### Requirement: Distributed Trace ID Correlation
The coordinator SHALL accept an incoming `X-Trace-ID` HTTP header or generate a unique trace identifier if absent, return `X-Trace-ID` in the HTTP response headers, propagate it via gRPC metadata to downstream shards, and emit structured JSON log entries containing `trace_id` on both coordinator and shards.

#### Scenario: Propagate client-supplied trace ID
- **WHEN** a client sends a request with header `X-Trace-ID: trace-abc-123`
- **THEN** the coordinator returns `X-Trace-ID: trace-abc-123` in the response and both coordinator and target shard log entries include `"trace_id":"trace-abc-123"`

#### Scenario: Generate trace ID when omitted
- **WHEN** a client sends a request without an `X-Trace-ID` header
- **THEN** the coordinator generates a unique trace identifier, includes it in the `X-Trace-ID` response header, and propagates it to downstream shards

### Requirement: Observability Dashboard
The system SHALL include a provisioned Grafana dashboard configuration visualizing cluster health, active vs unhealthy shard count, replication lag, shard key distribution, request throughput, error rate, and p50/p95/p99 latency percentiles.

#### Scenario: Dashboard provisioning loads cluster panels
- **WHEN** the Grafana observability stack starts with the provisioned configuration
- **THEN** the Cluster Overview dashboard is available with panels for cluster health, replication lag, shard key distribution, error rate, and p50/p95/p99 latency

### Requirement: Critical Alerting Rules
The system SHALL define Prometheus alerting rules and Alertmanager routing for critical failure conditions: shard/node down, coordinator p99 latency exceeding the SLO threshold, and follower replication lag exceeding the configured second threshold.

#### Scenario: Node down alert fires on unreachable shard
- **WHEN** a monitored coordinator or shard target is unreachable (`up == 0`) for the configured evaluation window
- **THEN** Prometheus evaluates the `NodeDown` alert as firing and dispatches it to Alertmanager

#### Scenario: High p99 latency alert fires on SLO breach
- **WHEN** the 5-minute p99 request latency exceeds the configured SLO threshold
- **THEN** Prometheus evaluates the `HighP99Latency` alert as firing

#### Scenario: Replication lag alert fires on lagging follower
- **WHEN** a follower replica's replication lag exceeds the configured threshold in seconds
- **THEN** Prometheus evaluates the `HighReplicationLag` alert as firing
