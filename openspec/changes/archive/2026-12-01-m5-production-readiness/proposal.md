# Proposal

## Why

While Milestones 1–4 established sharding, $N=3, W=2, R=2$ replication, observability, LWW conflict resolution, and an MCP server, the cluster still has a static shard topology: adding a shard does not migrate existing keys, there is no latency-driven autoscaling loop, operators have no AI-assisted incident/capacity advisor, and services lack standardized `/health` and `/version` actuator endpoints. Milestone 5 prepares the store for production by adding p99-latency autoscaling, zero-downtime consistent-hash shard rebalancing, a human-gated Ops Agent, and full load-profile benchmarking.

## What Changes

- **Latency-Driven Autoscaling**:
  - Implement a metrics-driven autoscaler (`pkg/autoscaler`, `cmd/autoscaler`) that evaluates coordinator p99 request latency (not CPU) from Prometheus/coordinator `/metrics`, triggers scale-up when p99 exceeds the configured threshold, and triggers scale-down only after p99 stays below threshold for the configured cooldown window.
  - Add OpenTofu autoscaling policy definitions (`infra/compute/autoscaling.tf`) modeling p99-driven scaling policies for AWS deployment.
- **Zero-Downtime Shard Rebalancing**:
  - Add background shard rebalancing (`pkg/coordinator/rebalancer.go` and shard internal export/purge endpoints) so when a new shard group joins the consistent hashing ring, only keys whose ring ownership changed are migrated to the new shard.
  - Preserve read availability during migration by keeping old shards serving reads until key transfer completes, then cleaning up migrated keys and reporting before/after shard distribution.
- **Human-Gated Ops Agent**:
  - Implement an Ops Agent (`pkg/opsagent`, `cmd/ops-agent`) that consumes Prometheus metrics and alerts, diagnoses cluster state (hot/skewed shards, p99 SLO breach, underutilized capacity), and emits structured action proposals (`scale_up`, `scale_down`, `rebalance`, `noop`) with explicit reasoning.
  - Gate all state-changing executions behind an explicit human approval workflow (`pending_approval` -> `approved` / `rejected`).
- **Actuator Endpoints (`/health`, `/version`) & M5 Benchmarks**:
  - Expose `/health` (alongside `/healthz`) and `/version` (build version, git SHA, build timestamp) on both Coordinator and Storage Shards.
  - Execute and document YCSB autoscaling benchmarks (`docs/benchmarks/m5_ycsb_report.md`) across gradual load increase, sudden spike, and sustained high load, comparing against the Milestone 2 baseline.
- **Mandatory ADRs & Documentation**:
  - Add ADRs `0014`–`0016` (scaling metric & thresholds, rebalancing algorithm, ops agent autonomy limits), update `README.md`, and add the M5 AI critique transcript.

## Capabilities

### New Capabilities
- `latency-autoscaling`: Latency-based (p99) scale-up and stabilized scale-down policy evaluation and shard lifecycle orchestration.
- `shard-rebalancing`: Background consistent-hash key migration on shard addition/removal with zero read downtime and post-migration cleanup.
- `ops-agent`: Autonomous metrics/alert analyzer that proposes scaling or rebalancing actions with reasoning behind a mandatory human approval gate.

### Modified Capabilities
- `consistent-hashing-router`: Add `/health`, `/version`, rebalance orchestration API (`/internal/v1/rebalance`), and read-fallback during active key migration.
- `storage-shard`: Add `/health`, `/version`, and internal key-range export/purge endpoints for shard rebalancing.

## Impact

- **Code**: `cmd/coordinator`, `cmd/shard`, new `cmd/autoscaler`, new `cmd/ops-agent`, `pkg/coordinator`, `pkg/shard`, `pkg/storage`, `pkg/ring`, new `pkg/autoscaler`, new `pkg/opsagent`.
- **Infrastructure**: `infra/compute/autoscaling.tf` (OpenTofu ASG/scaling policy definitions).
- **Docs & Benchmarks**: Mandatory ADRs (`0014`–`0016`), `docs/benchmarks/m5_ycsb_report.md`, `docs/reviews/m5_ai_critique.md`, updated `README.md`.
