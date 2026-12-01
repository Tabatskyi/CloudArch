# ADR-0014: Latency-Based Autoscaling Metric and Thresholds

## Status
Accepted

## Date
2026-12-01

## Context
Traditional stateless services autoscale on CPU or memory utilization. However, our distributed key-value store is stateful and replication-bound ($N=3, W=2, R=2$): write amplification, WAL `fsync` queuing, B-Tree lock contention, and cross-node gRPC quorum round-trips degrade client-facing tail latency long before host CPU reaches saturation.

## Decision
We autoscale shard groups strictly on **coordinator end-to-end `p99` HTTP request latency** (`kv_http_request_duration_seconds`) rather than CPU utilization:

1. **Scale-Up Policy**:
   - **Metric**: 1-minute `histogram_quantile(0.99, sum(rate(kv_http_request_duration_seconds_bucket[1m])) by (le))`.
   - **Trigger**: `p99 > 50ms` (matching ADR-0012's latency SLO) for **2 consecutive evaluation intervals** (`10s`–`30s`).
   - **Action**: Provision a new shard group up to `max_shards` (default `4` groups) and trigger consistent-hash rebalancing.
2. **Scale-Down Policy**:
   - **Trigger**: `p99 < 15ms` continuously for a **cooldown / stabilization window** (`5m` in production, configurable in tests/demos).
   - **Action**: Select an excess shard group above `min_shards` (default `2` groups), migrate its keys to remaining shards, and deregister/terminate it.

## Rationale
- Scaling directly on `p99` protects the user-facing latency SLO and avoids scaling blind to I/O or lock stalls.
- Asymmetric thresholds (`> 50ms` up, `< 15ms` down) plus a sustained scale-down cooldown prevent flapping/thrashing and avoid unnecessary data migration during transient traffic lulls.

## Alternatives Considered
- **EC2 CPU Utilization > 70%**: Rejected because WAL I/O waits and gRPC quorum tail spikes leave CPU underutilized (~20–35%) even while p99 violates the 50ms SLO.
- **Request-per-second (RPS) threshold**: Rejected because read-heavy (`95%` GET) and write-heavy (`50%` PUT with `W=2`) workloads have vastly different per-request latency costs.

## Code Mapping
- Autoscaler controller & Prometheus `/metrics` evaluator: `pkg/autoscaler/autoscaler.go`, `cmd/autoscaler/main.go`
- OpenTofu cloud scaling policies: `infra/compute/autoscaling.tf`
