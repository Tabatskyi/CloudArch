# shard-rebalancing Specification

## Purpose

Provides zero-downtime background key migration across the consistent hashing ring when shards are added or drained, moving only keys whose ownership changed while keeping existing shards serving reads until migration completes.

## ADDED Requirements

### Requirement: Selective Consistent-Hash Key Migration
When a shard joins or leaves the cluster and rebalancing runs, the system SHALL evaluate each stored key against the updated consistent hashing ring and migrate only keys whose target shard group changed.

#### Scenario: Migrate only reassigned keys on shard addition
- **WHEN** a third shard joins a two-shard cluster holding 1,000 keys and rebalancing executes
- **THEN** only keys now hashed to the new shard are copied to it, while keys still owned by the original shards remain untouched

### Requirement: Zero-Downtime Read Availability During Migration
During active key migration, the coordinator SHALL continue serving reads without returning false `404 Not Found` errors for keys not yet copied to their new shard by falling back to the previous owning shard until migration completes.

#### Scenario: Read key during in-flight migration
- **WHEN** a client reads a key whose new ring owner is the newly added shard before the background migration job has copied that key
- **THEN** the coordinator falls back to the previous owning shard and returns the record with HTTP 200 OK

### Requirement: Post-Migration Cleanup and Distribution Parity
After a key is durably written to its new owning shard, the rebalancer SHALL remove the migrated key from the source shard and update `kv_shard_keys_total` so shard distribution reflects the balanced ring.

#### Scenario: Source shard purged after migration completes
- **WHEN** background migration finishes copying reassigned keys to the new shard
- **THEN** the source shards delete the migrated keys and total key counts across shards become more evenly balanced
