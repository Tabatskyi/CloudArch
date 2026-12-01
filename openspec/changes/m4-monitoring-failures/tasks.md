# Tasks

## 1. Mandatory ADRs & Dependencies

- [x] 1.1 Add Prometheus client dependency (`github.com/prometheus/client_golang`) to `go.mod` and verify `go mod tidy` succeeds cleanly
- [x] 1.2 Write Mandatory ADRs (`docs/adr/0011-metrics-and-slis.md`, `docs/adr/0012-slo-targets.md`, `docs/adr/0013-mcp-authorization-boundaries.md`) and verify each covers rationale, alternatives, and code mapping

## 2. Observability & Distributed Trace Correlation

- [x] 2.1 Create `pkg/observability` with `slog` JSON logger, `X-Trace-ID` HTTP middleware, gRPC unary/stream metadata trace interceptors, and unit tests verifying `trace_id` propagation (`go test ./pkg/observability/...`)
- [x] 2.2 Add Prometheus metrics registry and `/metrics` handler to coordinator (`kv_http_request_duration_seconds`, `kv_http_requests_total`, `kv_http_errors_total`, `kv_cluster_shards_active`, `kv_cluster_shards_unhealthy`) and verify `go test ./pkg/coordinator/...` passes
- [x] 2.3 Add Prometheus metrics registry and `/metrics` handler to storage shards (`kv_shard_request_duration_seconds`, `kv_shard_requests_total`, `kv_shard_replication_lag_offsets`, `kv_shard_replication_lag_seconds`, `kv_shard_keys_total`) and verify `go test ./pkg/shard/...` passes

## 3. Node Failure Detection & Recovery

- [x] 3.1 Extend `pkg/ring` and `pkg/api` shard metadata to track `Status` (`active` / `unhealthy`) and exclude `unhealthy` members from routing while preserving ring topology; verify with `go test ./pkg/ring/...`
- [x] 3.2 Implement coordinator background `/healthz` prober (5s interval, 3 consecutive failures -> `unhealthy`, automatic recovery on 200 OK) updating Prometheus shard health gauges; verify with unit/integration tests in `pkg/coordinator`

## 4. LWW Conflict Resolution & Quorum Read-Repair

- [x] 4.1 Add optional `timestamp`, `version`, and `node_id` fields to `proto/v1/shard.proto` (`PutRecordRequest`, `DeleteRecordRequest`, `RecordResponse`), regenerate Go stubs in `pkg/proto/v1`, and verify `go build ./...` succeeds
- [x] 4.2 Implement `CompareLWW(a, b)` and local LWW monotonic write/delete guard in `pkg/storage` so stale overwrites/tombstones are rejected; verify with unit tests in `go test ./pkg/storage/...`
- [x] 4.3 Update `pkg/shard/grpc_server.go` and `pkg/coordinator/server.go` quorum reads to resolve records via `CompareLWW` and asynchronously dispatch read-repair RPCs to stale replicas; verify with quorum divergence tests in `go test ./pkg/coordinator/... ./pkg/shard/...`

## 5. Monitoring & Alerting Stack

- [x] 5.1 Create `infra/monitoring/prometheus.yml` scraping coordinator and shard `/metrics` targets and `infra/monitoring/alerts.yml` defining `NodeDown`, `HighP99Latency`, and `HighReplicationLag` rules; validate syntax with `promtool` or Prometheus container startup
- [x] 5.2 Create `infra/monitoring/alertmanager.yml` and provisioned Grafana dashboard JSON (`infra/monitoring/grafana/dashboards/cluster-overview.json`) showing cluster health, replication lag, shard distribution, error rate, and p50/p95/p99 latency
- [x] 5.3 Create `infra/monitoring/docker-compose.yml` (and update `infra/compute/security_groups.tf` if needed) so the monitoring stack starts cleanly and Grafana loads the provisioned dashboard

## 6. Authorized MCP Server

- [x] 6.1 Implement `pkg/mcp` with JSON-RPC 2.0 / MCP tool handlers for `kv_exists`, `kv_create`, `kv_read`, and `kv_delete`, JSON Schema validation, `MCP_AUTH_TOKEN` + `MCP_ALLOWED_SCOPES` enforcement, and `trace_id` audit logging; verify with `go test ./pkg/mcp/...`
- [x] 6.2 Implement `cmd/mcp-server` supporting `stdio` transport (default) and `--http` Streamable HTTP/SSE mode, and verify tool listing and CRUD execution against a running coordinator

## 7. Integration Verification & Documentation

- [x] 7.1 Run full test suite (`go test -race ./...`) and an end-to-end verification (metrics scrape, trace log correlation, simulated shard failure + recovery, LWW conflict resolution, and MCP client tool calls)
- [x] 7.2 Update `README.md` with M4 architecture, observability setup, MCP server usage/authorization, and add the M4 AI architectural critique transcript (`docs/reviews/m4_ai_critique.md`)
