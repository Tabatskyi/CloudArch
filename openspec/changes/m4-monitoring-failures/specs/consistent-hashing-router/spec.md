# Spec Delta

## ADDED Requirements

### Requirement: Shard Failure Detection and Exclusion
The coordinator SHALL periodically probe registered shard members via `/healthz` (or track registration heartbeat TTLs), mark unresponsive shards as `unhealthy` after consecutive failures, exclude `unhealthy` replicas from read/write routing, and automatically restore them to `active` upon recovery.

#### Scenario: Detect and exclude failed shard
- **WHEN** a registered shard stops responding to health checks for the configured failure threshold
- **THEN** the coordinator transitions that shard's status to `unhealthy`, updates `kv_cluster_shards_active`, and routes subsequent requests only to healthy replicas

#### Scenario: Restore recovered shard to active pool
- **WHEN** an `unhealthy` shard resumes passing `/healthz` checks or re-registers
- **THEN** the coordinator transitions the shard back to `active` and includes it in routing

### Requirement: Quorum Read LWW Resolution and Read-Repair
During quorum reads (`READ`, `EXISTS`), the coordinator SHALL resolve the winning record using Last-Write-Wins ordering `(timestamp, version, nodeId)` across all queried replicas and SHALL asynchronously repair any queried replica holding a stale version.

#### Scenario: Coordinator resolves LWW winner and repairs stale replica
- **WHEN** a quorum read receives `version=2, timestamp=100` from replica A and `version=3, timestamp=200` from replica B
- **THEN** the coordinator returns replica B's record and asynchronously sends a repair write to replica A
