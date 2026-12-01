# ADR-0015: Zero-Downtime Shard Rebalancing Algorithm

## Status
Accepted

## Date
2026-12-01

## Context
When a new shard group is added to the consistent hashing ring (or an existing shard group is drained during scale-down), roughly $1/K$ of the partition space changes ownership. Moving all keys across the cluster would saturate network and disk I/O, while updating the ring immediately without fallback would cause false `404 Not Found` errors for keys not yet copied to their new owner.

## Decision
We implement a **Two-Phase Selective Consistent-Hash Rebalancer with Read-Fallback**:

1. **Ring Snapshot & Update**:
   - Before applying a topology change (or before running `POST /internal/v1/rebalance`), the coordinator snapshots the pre-rebalance ring (`prevRing`) and marks `rebalanceInProgress = true`.
2. **Selective Key Migration**:
   - The rebalancer queries each source shard (`GET /internal/v1/export`) and evaluates every stored record's `PartitionKey` against `ring.GetReplicaGroup(pk)` vs `prevRing.GetReplicaGroup(pk)`.
   - Only keys whose owning `GroupID` changed are copied to the new shard group's leader (`ShardService.PutRecord` with original `Version`, `Timestamp`, `NodeID`, and `IsRepair: true` so LWW protects concurrent writes).
3. **Zero-Downtime Read-Fallback**:
   - While `rebalanceInProgress` is true, if a `READ` or `EXISTS` lookup on the new shard returns `NotFound`, the coordinator transparently falls back to `prevRing`'s shard group and serves the record without returning a false 404.
4. **Source Purge & Cutover**:
   - Only after all reassigned keys are durably copied to their new owners does the rebalancer invoke `POST /internal/v1/purge` on source shards to delete migrated keys and clear `rebalanceInProgress`.

## Rationale
- Consistent hashing with 200 virtual nodes per shard bounds data movement to $\approx 1/K$ keys.
- Keeping source shards serving reads until migration completes eliminates read downtime.
- Carrying `(Timestamp, Version, NodeID)` on migrated records leverages M4's LWW guard so concurrent client writes are never overwritten by stale migration copies.

## Alternatives Considered
- **Stop-the-world Maintenance Lock**: Rejected; violates production zero-downtime availability requirements.
- **Full Cluster Re-partitioning**: Rejected; unnecessary network amplification compared to selective consistent-hash key movement.

## Code Mapping
- Ring snapshot cloning: `pkg/ring/ring.go` (`Clone()`)
- Storage export & purge: `pkg/storage/engine.go`, `pkg/shard/server.go`
- Rebalance orchestrator & read-fallback: `pkg/coordinator/rebalancer.go`, `pkg/coordinator/server.go`
