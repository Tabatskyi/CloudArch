# Design

## Context

The Milestone 3 cluster consists of a stateless HTTP/REST Coordinator (`cmd/coordinator`, `pkg/coordinator`) routing over gRPC (`pkg/proto/v1`) to $N=3$ shard replica groups (`cmd/shard`, `pkg/shard`) backed by an in-memory ordered partition engine and append-only WAL (`pkg/storage`). Currently, `pkg/storage/engine.go` tracks `Version` and `Timestamp` on `api.Record` but overwrites unconditionally, `pkg/coordinator/server.go` resolves quorum reads by `Version` alone without read-repair, neither service exposes Prometheus metrics or `trace_id`-correlated structured logs, shard health is never probed after registration, and no MCP interface exists.

See [proposal.md](./proposal.md) for motivation and capability scope.

## Goals / Non-Goals

**Goals:**
- Instrument coordinator and shard services with Prometheus metrics (`/metrics`) and structured JSON logs (`log/slog`) correlated by `trace_id`.
- Provide a reproducible Prometheus + Alertmanager + Grafana stack (`infra/monitoring/`) with pre-provisioned dashboards and alerting rules.
- Detect failed shard replicas within a bounded window (~15s) via active `/healthz` probing and exclude them from routing until recovered.
- Enforce deterministic Last-Write-Wins (LWW) conflict resolution `(timestamp, version, nodeId)` across writes, replication, and quorum reads, with async read-repair.
- Deliver an authorized MCP server (`cmd/mcp-server`) exposing `kv_exists`, `kv_create`, `kv_read`, and `kv_delete` over `stdio` and HTTP/SSE.

**Non-Goals:**
- Full distributed tracing collector (Jaeger/Tempo/OTLP); `trace_id` propagation in JSON logs satisfies M4 trace correlation without extra runtime overhead.
- Vector clocks or CRDTs; LWW timestamps with deterministic tie-breaking are chosen for M4.
- Automated incident ticketing (Slack/Jira) or S3 snapshot backups (M4 optional section 4).

## Decisions

### 1. Observability Stack: Self-Hosted Prometheus + Grafana + Alertmanager
- **Choice**: `github.com/prometheus/client_golang` in Go services + `infra/monitoring/` Docker Compose (Prometheus, Alertmanager, Grafana).
- **Rationale**: Zero cost, works identically locally and on AWS Academy EC2, integrates natively with Go HTTP handlers, and supports declarative dashboard/alert provisioning in Git.
- **Alternatives considered**: AWS CloudWatch (incurs per-metric/log cost in sandbox, harder to test locally), Datadog/Sentry (requires external SaaS account/keys).

### 2. SLIs, Metrics, and SLO Targets
- **SLIs**:
  - Availability: ratio of non-5xx responses (`kv_http_requests_total{status!~"5.."}` / `kv_http_requests_total`).
  - Latency: `kv_http_request_duration_seconds` and `kv_shard_request_duration_seconds` histograms with buckets `[0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0]` for accurate p50/p95/p99 `histogram_quantile`.
  - Replication freshness: `kv_shard_replication_lag_offsets` and `kv_shard_replication_lag_seconds` on follower replicas.
  - Cluster health & balance: `kv_cluster_shards_active`, `kv_cluster_shards_unhealthy`, `kv_shard_keys_total`.
- **SLOs**: 99.9% request availability, p99 end-to-end latency <= 50ms under nominal load, follower replication lag <= 2s.

### 3. Trace ID Propagation & Structured Logging
- **Choice**: `pkg/observability` package wrapping Go `log/slog` JSON handler + HTTP middleware + gRPC unary/stream client & server interceptors.
- **Flow**: Coordinator HTTP middleware reads `X-Trace-ID` (or generates a 16-byte hex ID), stores it in `context.Context`, echoes `X-Trace-ID` on the HTTP response, and attaches `x-trace-id` to outgoing gRPC metadata. Shards extract `x-trace-id` via gRPC interceptor and include `trace_id` in all `slog` records.

### 4. Node Failure Detection & Recovery
- **Choice**: Coordinator runs a background health-prober goroutine polling each registered shard's `HTTPAddress/healthz` every `5s` (timeout `2s`). After 3 consecutive failures (~15s), the member is marked `unhealthy` in `ring.Ring` and excluded from `GetReplicaGroup` / `GetShard` selection. When `/healthz` succeeds again (or the shard re-registers), it transitions back to `active`.
- **Alternatives considered**: Passive failure detection on gRPC request errors only (slow to recover, causes client-facing timeouts on first failures).

### 5. LWW Conflict Resolution & Quorum Read-Repair
- **Choice**: Total order tuple `(Timestamp int64, Version uint64, NodeID string)`:
  - `CompareLWW(a, b)` returns `> 0` if `a.Timestamp > b.Timestamp`, or equal timestamps and `a.Version > b.Version`, or both equal and `a.NodeID > b.NodeID`.
  - Extend `proto/v1/shard.proto` (`PutRecordRequest`, `DeleteRecordRequest`, `RecordResponse`) with optional `int64 timestamp`, `uint64 version`, `string node_id` fields so repair writes carry the winning metadata.
  - `storage.Engine` checks `CompareLWW` before overwriting an existing key or tombstone.
  - On quorum `READ`/`EXISTS`, Coordinator compares all `R` responses (treating `NotFound` as zero-rank) using `CompareLWW`, returns the winner, and spawns a bounded-timeout (`2s`) goroutine to send repair `PutRecord` / `DeleteRecord` RPCs to any stale replica.

### 6. MCP Server & Authorization Boundaries
- **Choice**: Standalone `cmd/mcp-server` + `pkg/mcp` supporting `stdio` (default for local MCP clients like Claude/Q CLI) and `--http` Streamable HTTP/SSE mode.
- **Tools**: `kv_exists`, `kv_create`, `kv_read`, `kv_delete` with strict JSON Schema validation.
- **Authorization**:
  - `MCP_AUTH_TOKEN`: required bearer token in HTTP mode (optional in local `stdio` if explicitly configured).
  - `MCP_ALLOWED_SCOPES`: comma-separated scopes (`read`, `write`, `delete`), defaulting to `read,write` (`delete` requires explicit opt-in).
  - Table creation (`POST /api/v1/tables`) and internal shard management (`/internal/v1/shards`) are **not** exposed as MCP tools.
  - Every tool call generates/propagates `trace_id` and writes an audit log entry.

## Risks / Trade-offs 

- **Clock skew across nodes** → Physical `UnixNano()` timestamps can skew across EC2 instances. Mitigation: `(Timestamp, Version, NodeID)` tie-breaking guarantees determinism, and AWS Time Sync Service (chrony) keeps EC2 skew within sub-millisecond bounds.
- **Read-repair amplification under high contention** → Async repairs add background RPCs. Mitigation: Only repair replicas that actually participated in the `R` quorum and returned a strictly older LWW rank, with a `2s` context timeout.
- **Prompt injection via stored values** → An agent reading untrusted values via `kv_read` could encounter adversarial text. Mitigation: Return record payloads strictly as JSON-encoded data fields, document the threat model in ADR-0013, and restrict destructive/admin tools by default.

## Migration Plan

1. Protobuf changes (`timestamp`, `version`, `node_id` on `PutRecordRequest`/`DeleteRecordRequest`/`RecordResponse`) are wire-compatible additions; regenerate `pkg/proto/v1` stubs.
2. Deploy updated `shard` and `coordinator` binaries; `/metrics` and `X-Trace-ID` are additive and non-breaking.
3. Bring up `infra/monitoring/` (Prometheus, Alertmanager, Grafana) and verify scrape targets and dashboard panels.
4. Build and test `cmd/mcp-server` against the running coordinator.
