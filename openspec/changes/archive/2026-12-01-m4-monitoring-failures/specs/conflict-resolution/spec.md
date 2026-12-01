# conflict-resolution Specification

## Purpose

Provides deterministic Last-Write-Wins (LWW) record versioning and conflict resolution across distributed replicas, together with asynchronous read-repair to converge stale replicas without blocking reads.

## ADDED Requirements

### Requirement: Deterministic Record Versioning
Every record mutation (`CREATE`, update, or `DELETE` tombstone) SHALL carry a nanosecond-precision Unix timestamp (`timestamp`), a monotonic per-record `version`, and an originating `nodeId` so any two versions of a key can be totally ordered.

#### Scenario: Assign version metadata on write
- **WHEN** a client creates or updates a record without explicit conflict metadata
- **THEN** the system assigns a non-zero `timestamp`, increments `version`, and associates the originating node identifier

#### Scenario: Assign version metadata on delete tombstone
- **WHEN** a client deletes a record
- **THEN** the system persists a tombstone marked `isTombstone: true` with an updated `timestamp` and incremented `version`

### Requirement: Last-Write-Wins Conflict Resolution
When comparing two versions of the same key (either during local storage writes or coordinator quorum reads), the system SHALL select the winner using Last-Write-Wins order: highest `timestamp` wins; if timestamps are equal, highest `version` wins; if both are equal, lexicographically greatest `nodeId` wins.

#### Scenario: Higher timestamp wins across concurrent writes
- **WHEN** replica A holds record `(timestamp=1000, version=2, value="old")` and replica B holds `(timestamp=2000, version=1, value="new")`
- **THEN** LWW resolution selects replica B's record as the winner

#### Scenario: Equal timestamps break ties by version then node ID
- **WHEN** two records for the same key have identical `timestamp` values
- **THEN** the system selects the record with the higher `version`, or the lexicographically greater `nodeId` if `version` also matches

#### Scenario: Stale write rejected locally
- **WHEN** a storage shard receives a write or replicated entry with an LWW rank lower than the currently stored record for that key
- **THEN** the shard preserves the newer record and ignores the stale overwrite

### Requirement: Quorum Read-Repair
When a coordinator quorum read observes that one or more queried replicas returned a stale version (or `NotFound` while another replica holds a newer LWW record or tombstone), the coordinator SHALL asynchronously repair the stale replicas with the winning LWW record.

#### Scenario: Repair lagging follower on quorum read
- **WHEN** a quorum read queries two replicas where replica 1 returns `version=5` and replica 2 returns `version=3`
- **THEN** the coordinator returns the `version=5` record to the client and asynchronously dispatches the winning record to replica 2
