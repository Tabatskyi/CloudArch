# Spec Delta

## ADDED Requirements

### Requirement: Shard Observability Exposition
Each storage shard SHALL expose a Prometheus `/metrics` endpoint reporting gRPC/HTTP request latency histograms, throughput, error counts, local key count, and follower replication lag, and SHALL log every operation in structured JSON with the propagated `trace_id`.

#### Scenario: Shard exposes replication lag and key metrics
- **WHEN** a follower shard serves `GET /metrics`
- **THEN** the response includes `kv_shard_replication_lag_offsets`, `kv_shard_replication_lag_seconds`, and `kv_shard_keys_total`

#### Scenario: Shard logs gRPC request with propagated trace ID
- **WHEN** a shard processes a gRPC request carrying `x-trace-id` in gRPC metadata
- **THEN** the shard emits a structured JSON log entry with `"trace_id"` matching the propagated value

### Requirement: Local LWW Write Guard
The storage engine SHALL compare incoming record mutations and tombstones against any existing record for the same key using Last-Write-Wins `(timestamp, version, nodeId)` ordering and SHALL ignore mutations that are older than the existing record.

#### Scenario: Ignore stale replicated or repair write
- **WHEN** the storage engine holds a record with `(timestamp=2000, version=2)` and receives a write with `(timestamp=1000, version=1)`
- **THEN** the storage engine keeps the `(timestamp=2000, version=2)` record unchanged
