# ADR-0012: Service Level Objective (SLO) Targets

## Status
Accepted

## Date
2026-12-01

## Context
To configure meaningful alerting rules and evaluate system health during failure injection and benchmarks, the store requires concrete Service Level Objectives (SLOs) grounded in its observed Milestone 2/3 baseline performance and AWS Academy `t3.micro` infrastructure constraints.

## Decision
We establish three primary SLOs for the distributed key-value store:

1. **Availability SLO**: **99.9%** of valid client HTTP requests (`GET`, `PUT`, `POST`, `HEAD`, `DELETE`) succeed without HTTP `5xx` errors over a rolling 30-day window (error budget: ~43.2 minutes/month).
   - *Basis*: With $N=3, W=2, R=2$, the cluster tolerates 1 failed replica per shard group ($F=1$) with zero downtime; the coordinator's 15-second active health-probe detection window bounds transient routing errors during node crashes.
2. **Latency SLO**: **p99 end-to-end request latency <= 50ms** under nominal YCSB load (50% read / 50% write, 1 KB payloads).
   - *Basis*: M3 YCSB benchmarks on local/EC2 `t3.micro` nodes measured median latency ~2–4ms and p99 ~12–25ms; setting the SLO at `50ms` provides 2x headroom for semi-synchronous $W=2$ replication jitter while catching real network or lock contention regressions.
3. **Replication Freshness SLO**: **Follower replication lag <= 2 seconds** under steady-state write traffic.
   - *Basis*: Leader-to-follower gRPC streaming (`StreamLog`) delivers entries within milliseconds; lag > 2s indicates a stalled follower, network partition, or crash-recovery catch-up backlog requiring operator attention.

## Alerting Thresholds Derived from SLOs
- `NodeDown`: `up == 0` for `15s` (matches coordinator's 3 x 5s health-probe failure window).
- `HighP99Latency`: `histogram_quantile(0.99, sum(rate(kv_http_request_duration_seconds_bucket[5m])) by (le)) > 0.05` for `1m`.
- `HighReplicationLag`: `kv_shard_replication_lag_seconds > 2` for `30s`.

## Alternatives Considered
- **p99 <= 10ms**: Too tight for cross-AZ `t3.micro` gRPC quorum round-trips; would trigger false-positive alerts during normal OS/GC scheduling.
- **99.99% availability**: Unrealistic without multi-coordinator active-active load balancing and automated AZ failover (planned for M5).

## Code Mapping
- Alerting rules: `infra/monitoring/alerts.yml`
- Alertmanager routing: `infra/monitoring/alertmanager.yml`
- Grafana SLO panels: `infra/monitoring/grafana/dashboards/cluster-overview.json`
