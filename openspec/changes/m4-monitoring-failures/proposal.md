# Proposal

## Why

Milestone 3 introduced multi-replica durability ($N=3, W=2, R=2$) and an append-only WAL, but the cluster currently lacks production observability, node failure detection/recovery handling, deterministic conflict resolution when concurrent writes or stale replicas diverge, and an AI-agent interface. Without metrics, trace-correlated logs, and alerting, operators cannot detect node outages, p99 latency regressions, or replication lag; without Last-Write-Wins (LWW) conflict resolution and read-repair, divergent replicas can persist stale state; and without an authorized MCP server, AI agents cannot safely interact with the store.

## What Changes

- **Observability & Failure Detection Stack**:
  - Expose Prometheus `/metrics` endpoints on both the coordinator (`:8080/metrics`) and storage shards (`:8081/metrics`) tracking request latency histograms (p50, p95, p99), throughput, error rates, active shard health, replication lag (offset and seconds), and shard key distribution.
  - Add structured JSON logging (`log/slog`) with `trace_id` propagation across HTTP ingress (`X-Trace-ID`), gRPC metadata, and shard storage/replication operations.
  - Add node failure detection in the coordinator (heartbeat TTL / periodic `/healthz` probing) to mark unresponsive shards unhealthy and exclude them from routing until recovery.
  - Provide Grafana dashboard definitions (cluster health, replication lag, shard distribution, latency percentiles) and Prometheus Alertmanager rules (node down, p99 latency breach, replication lag threshold breach).
- **LWW Conflict Resolution & Read-Repair**:
  - Enforce deterministic Last-Write-Wins (LWW) ordering using `(timestamp_ns, version, node_id)` across `storage.Engine` mutations and `coordinator` quorum read resolution.
  - Trigger asynchronous read-repair from the coordinator when a quorum read observes a replica holding an older version/timestamp than the resolved LWW winner.
- **Authorized MCP Server**:
  - Add a dedicated MCP server binary (`cmd/mcp-server`) exposing `kv_exists`, `kv_create`, `kv_read`, and `kv_delete` tools with strict JSON Schemas and structured MCP error responses.
  - Enforce explicit authorization boundaries via bearer token / scope configuration (e.g., `read` vs `write` vs `delete` scopes, table-admin operations excluded from MCP) and trace-logged audit entries.
- **Documentation & ADRs**:
  - Add Mandatory ADRs for M4: metrics selection & SLIs, SLO targets, and MCP agent authorization boundaries.

## Capabilities

### New Capabilities
- `observability-monitoring`: Prometheus metrics exposition, structured JSON logging with distributed `trace_id` propagation, Grafana dashboards, and Alertmanager alerting rules for node down, high p99 latency, and replication lag.
- `conflict-resolution`: Deterministic Last-Write-Wins (LWW) record versioning `(timestamp_ns, version, node_id)` and asynchronous quorum read-repair for divergent replicas.
- `mcp-server`: Model Context Protocol (MCP) server exposing `kv_exists`, `kv_create`, `kv_read`, and `kv_delete` tools with JSON Schemas, scope-based authorization, and audit logging.

### Modified Capabilities
- `consistent-hashing-router`: Add shard failure detection (heartbeat TTL / health probing), unhealthy-node exclusion from routing, and LWW + read-repair during quorum reads.
- `storage-shard`: Add Prometheus `/metrics` endpoint, `trace_id`-correlated structured logging, and LWW monotonic guard on local writes/tombstones.

## Impact

- **Code**: `cmd/coordinator`, `cmd/shard`, new `cmd/mcp-server`, `pkg/coordinator`, `pkg/shard`, `pkg/storage`, `pkg/api`, new `pkg/observability` and `pkg/mcp`.
- **Dependencies**: `github.com/prometheus/client_golang` for Prometheus metrics exposition; `github.com/modelcontextprotocol/go-sdk` (or standard JSON-RPC 2.0 MCP stdio/HTTP implementation).
- **Infrastructure & Config**: `infra/monitoring/` (Prometheus, Alertmanager, Grafana provisioning, Docker Compose for local/cloud observability stack) and `infra/compute/security_groups.tf` (metrics scraping access).
- **Docs**: Mandatory ADRs (`0011`–`0013`), updated `README.md`, and AI design review transcript.
