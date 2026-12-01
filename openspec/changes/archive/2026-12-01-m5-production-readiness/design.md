# Design

## Context

Milestones 1–4 delivered consistent hashing, $N=3, W=2, R=2$ replication, Prometheus/Grafana observability, active shard health probing, LWW conflict resolution, and an authorized MCP server. However, shard topology is static (`infra/compute/main.tf` provisions a fixed `shard_group_count`), adding a shard does not migrate existing keys, no latency-based autoscaling controller exists, and operators have no AI-assisted ops advisor.

See [proposal.md](./proposal.md) for motivation and capability scope.

## Goals / Non-Goals

**Goals:**
- Scale shard groups horizontally based on coordinator p99 request latency (not CPU), with stabilized scale-down cooldowns and OpenTofu AWS Auto Scaling templates.
- Migrate only reassigned keys on shard addition/removal with zero read downtime during in-flight migration.
- Build a human-gated Ops Agent (`cmd/ops-agent`, `pkg/opsagent`) that analyzes Prometheus metrics/alerts and proposes `scale_up`, `scale_down`, or `rebalance` actions.
- Add `/health` and `/version` actuator endpoints to coordinator and shards, and benchmark gradual, spike, and sustained YCSB loads with autoscaling enabled.

**Non-Goals:**
- Dynamic re-sharding without a consistent hash ring (e.g., range splitting); consistent hashing with virtual nodes remains the partitioning mechanism.
- Fully autonomous unapproved production mutations by the Ops Agent (explicit human approval gate is mandatory).

## Decisions

### 1. Scaling Metric & Thresholds (Latency over CPU)
- **Choice**: Scale on coordinator `kv_http_request_duration_seconds` 1-minute p99 latency (`histogram_quantile(0.99, ...)`).
  - Scale-up threshold: `p99 > 50ms` (matches ADR-0012 SLO) for 2 consecutive evaluation intervals (`10s`–`30s`), up to `max_shards` (default `4` groups).
  - Scale-down threshold: `p99 < 15ms` continuously for `cooldown` (`5m` in production, configurable to `10s`–`30s` in tests), down to `min_shards` (`2` groups).
- **Rationale**: Stateful key-value stores saturate on lock contention, WAL `fsync`, and gRPC quorum tail latency long before CPU reaches 80%. Scaling on p99 directly protects the user-facing SLO.
- **Implementation**: `pkg/autoscaler` scrapes Prometheus `/api/v1/query` or coordinator `/metrics` directly, computes histogram p99, and invokes a `ShardProvisioner` interface (local subprocess/in-process spawner for demo & tests; AWS ASG/OpenTofu `infra/compute/autoscaling.tf` for cloud).

### 2. Zero-Downtime Shard Rebalancing Algorithm
- **Choice**: Two-phase background migration with read-fallback:
  1. **Ring Update**: New shard registers -> added to `ring.Ring` (or old shard marked `draining` before removal). Coordinator records `rebalanceInProgress = true` and a snapshot of `prevRing` (the ring prior to the topology change).
  2. **Selective Key Scan & Copy**: Rebalancer queries `GET /internal/v1/export` on each source shard, evaluates `ring.GetReplicaGroup(pk)` vs `prevRing.GetReplicaGroup(pk)`, and migrates **only** keys whose owning `GroupID` changed, writing them to the new shard group with original `Version`, `Timestamp`, and `NodeID` (preserving LWW).
  3. **Read-Fallback**: While `rebalanceInProgress` is true, if a `READ`/`EXISTS` on the new shard returns `NotFound`, the coordinator transparently falls back to `prevRing` for that key.
  4. **Purge & Cutover**: Once all reassigned keys are copied, the rebalancer calls `POST /internal/v1/purge` on source shards for migrated keys and clears `rebalanceInProgress`.
- **Rationale**: Consistent hashing minimizes key movement ($\approx 1/K$ keys moved when adding the $K$-th shard); read-fallback prevents transient `404`s without blocking writes.

### 3. Ops Agent & Human Approval Gate
- **Choice**: `pkg/opsagent` + `cmd/ops-agent` running an HTTP control API (`:8095`) and optional CLI loop.
  - Polls Prometheus `/metrics` (and optional Alertmanager `/api/v2/alerts`), evaluating p99 latency, error rate, unhealthy shards, and `kv_shard_keys_total` skew (`(max - min) / avg > 0.25`).
  - Generates a `Proposal` struct (`ID`, `Action`, `Reason`, `MetricsSnapshot`, `Status: pending_approval`, `CreatedAt`).
  - Operators inspect `GET /api/v1/ops/proposals` and approve (`POST /api/v1/ops/proposals/{id}/approve`) or reject (`POST /api/v1/ops/proposals/{id}/reject`). Only approved proposals invoke the coordinator/autoscaler API.
- **Rationale**: Keeps a human in the loop for irreversible or cost-impacting cluster mutations (scale-down data drain, scale-up EC2 spend) while automating diagnosis and reasoning.

### 4. Actuator Endpoints (`/health`, `/version`)
- **Choice**: Inject `BuildVersion`, `GitCommit`, `BuildTime` via Go `-ldflags "-X ..."` in `pkg/api/version.go`, exposed at `GET /version` on both Coordinator and Shards, and alias `/health` to `/healthz`.

## Risks / Trade-offs

- **Aggressive scale-down thrashing** → Mitigated by strict `cooldown` window (must remain below `15ms` for the entire window) and `min_shards` floor (`2`).
- **Concurrent writes during rebalancing** → A key written to the new shard while migration copies an older version from the old shard could regress. Mitigation: Rebalance writes carry original `(Timestamp, Version, NodeID)` and are guarded by `storage.Engine` LWW comparison (M4), so older migrated copies never overwrite newer writes.
- **Ops Agent false positives** → Mitigated by the mandatory `pending_approval` human gate before any cluster mutation.

## Migration Plan

1. Add `pkg/api/version.go` and `/health` + `/version` routes to coordinator and shards.
2. Add `ExportAll()` and `PurgeKeys()` to `pkg/storage` and `/internal/v1/export`, `/internal/v1/purge` to `pkg/shard`.
3. Implement `pkg/coordinator/rebalancer.go` with `prevRing` read-fallback and `/internal/v1/rebalance`.
4. Implement `pkg/autoscaler` + `cmd/autoscaler` + `infra/compute/autoscaling.tf`.
5. Implement `pkg/opsagent` + `cmd/ops-agent` with approval gate.
6. Run YCSB gradual/spike/sustained autoscaling benchmarks and document results.
