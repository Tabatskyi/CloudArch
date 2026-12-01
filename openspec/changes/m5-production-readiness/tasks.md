# Tasks

## 1. Mandatory ADRs & Actuator Endpoints

- [x] 1.1 Write Mandatory ADRs (`docs/adr/0014-autoscaling-metric-and-thresholds.md`, `docs/adr/0015-shard-rebalancing-algorithm.md`, `docs/adr/0016-ops-agent-autonomy-limits.md`) and verify each covers rationale, alternatives, and code mapping
- [x] 1.2 Add `pkg/api/version.go` build-version metadata and expose `/health` and `/version` endpoints on both coordinator and storage shards; verify with unit tests in `go test ./pkg/coordinator/... ./pkg/shard/...`

## 2. Shard Rebalancing & Zero-Downtime Migration

- [x] 2.1 Add `ExportAll()` and `PurgeKeys()` methods to `pkg/storage` and expose `/internal/v1/export` and `/internal/v1/purge` on `pkg/shard/server.go`; verify with `go test ./pkg/storage/... ./pkg/shard/...`
- [x] 2.2 Implement `pkg/ring` ring-cloning/snapshot helper (`Clone()`) and `pkg/coordinator/rebalancer.go` (`POST /internal/v1/rebalance`, `DELETE /internal/v1/shards/{shardId}`) with selective key migration, LWW-preserving copy, and post-migration purge; verify with `go test ./pkg/ring/... ./pkg/coordinator/...`
- [x] 2.3 Add coordinator read-fallback to `prevRing` during active rebalancing so reads never return false 404s while migration is in flight; verify with a concurrent read-during-migration integration test

## 3. Latency-Based Autoscaling

- [x] 3.1 Implement `pkg/autoscaler` evaluating coordinator p99 latency from Prometheus `/metrics` (scale-up on `p99 > threshold`, stabilized scale-down after `cooldown`, bounded by `min_shards`..`max_shards`) and triggering rebalancing; verify with unit tests (`go test ./pkg/autoscaler/...`)
- [x] 3.2 Implement `cmd/autoscaler` CLI/service and create `infra/compute/autoscaling.tf` defining p99-based AWS Auto Scaling policies; verify `tofu fmt -check -recursive infra/` and `tofu validate` pass

## 4. Human-Gated Ops Agent

- [x] 4.1 Implement `pkg/opsagent` consuming Prometheus metrics/alerts and generating structured `scale_up`, `scale_down`, `rebalance`, or `noop` proposals in `pending_approval` state with reasoning; verify with `go test ./pkg/opsagent/...`
- [x] 4.2 Implement `cmd/ops-agent` HTTP API (`GET /api/v1/ops/proposals`, `POST /api/v1/ops/proposals/{id}/approve`, `POST /api/v1/ops/proposals/{id}/reject`) enforcing human approval before executing actions; verify approval and rejection flows in tests

## 5. YCSB Autoscaling Benchmarks & Final Report

- [x] 5.1 Add YCSB load-profile test harness (`benchmarks/ycsb/m5_autoscaling_test.go`) exercising gradual load increase, sudden spike, and sustained high load with autoscaling and rebalancing enabled, recording latency, throughput, and active shards over time
- [x] 5.2 Write `docs/benchmarks/m5_ycsb_report.md` comparing M5 autoscaling results against the M2 baseline and documenting before/after shard key distribution (`kv_shard_keys_total`)

## 6. Final Verification & Documentation

- [x] 6.1 Run full test suite (`go test -race ./...`), `gofmt -l .`, and `go vet ./...`, and verify zero-downtime rebalancing + autoscaling + ops-agent approval end-to-end
- [x] 6.2 Update `README.md` with M5 architecture, actuator endpoints, autoscaler/rebalancer/ops-agent usage, and add `docs/reviews/m5_ai_critique.md`
