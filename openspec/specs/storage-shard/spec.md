# storage-shard Specification

## Purpose
Provides a lightweight storage node daemon that manages local table partitions and executes shard-level CRUD operations dispatched by the coordinator.

## Requirements

### Requirement: Shard Bootstrapping and Registration
The storage shard daemon SHALL contact the configured coordinator URL upon process startup to register its unique shard ID, replica ID, assigned role (`leader` or `follower`), gRPC listening address, and HTTP health endpoint.

#### Scenario: Successful bootstrap registration
- **WHEN** the shard process starts with coordinator connectivity
- **THEN** it transmits its shard identifier, replica identifier, assigned role, gRPC address, and health endpoint, and logs successful cluster registration

#### Scenario: Coordinator bootstrap retry
- **WHEN** the coordinator is temporarily unreachable at shard launch
- **THEN** the shard retries registration with exponential backoff until connection succeeds or max retries are exceeded

### Requirement: Local Shard Record CRUD
The storage shard SHALL expose gRPC endpoints (`ShardService`) to execute `EXISTS`, `CREATE`, `READ`, and `DELETE` operations against its local table partitions, persisting and returning monotonic record versions and timestamps.

#### Scenario: Store record in local partition
- **WHEN** coordinator issues a record write request for a given table and primary key to the shard over gRPC
- **THEN** shard stores the record with assigned version and timestamp in its local partition storage and returns a success response with the persisted version

#### Scenario: Retrieve record from local partition
- **WHEN** coordinator issues a read request for an existing primary key over gRPC
- **THEN** shard retrieves the record with its version and timestamp from local storage and returns the payload

#### Scenario: Delete record from local partition
- **WHEN** coordinator issues a delete request for a primary key over gRPC
- **THEN** shard removes or tombstone-marks the record with an incremented deletion version and returns a success response

### Requirement: Ordered Partition Storage and Range Query
The storage shard SHALL maintain partition records using an in-memory ordered data structure (`map[string]*btree.BTree`) and execute intra-partition range queries over sort keys.

#### Scenario: Execute range scan across sort keys
- **WHEN** coordinator dispatches a range query for a partition key with sort key boundaries
- **THEN** shard iterates its ordered partition structure and returns matching records in sorted order

#### Scenario: Point lookup in compound partition
- **WHEN** coordinator requests a record with partition key and sort key
- **THEN** shard traverses the partition B-Tree and returns the exact matching record

### Requirement: Shard Health Probe
The storage shard SHALL expose an HTTP GET endpoint at `/healthz` (and standard gRPC health check) reporting node liveness, replica role (`leader` or `follower`), last applied log offset, replication lag, partition record count, and operational readiness.

#### Scenario: Liveness probe verification
- **WHEN** a health probe requests `/healthz` on an active shard
- **THEN** the shard returns HTTP status 200 OK with runtime telemetry including replica role, current log offset, and record count

### Requirement: Shard Observability Exposition
Each storage shard SHALL expose a Prometheus `/metrics` endpoint reporting gRPC/HTTP request latency histograms, throughput, error counts, local key count, and follower replication lag, and SHALL log every operation in structured JSON with the propagated `trace_id`.

#### Scenario: Shard exposes replication lag and key metrics
- **WHEN** a follower shard serves `GET /metrics`
- **THEN** the response includes `kv_shard_replication_lag_offsets`, `kv_shard_replication_lag_seconds`, and `kv_shard_keys_total`

#### Scenario: Shard logs gRPC request with propagated trace ID
- **WHEN** a shard processes a gRPC request carrying `x-trace-id` in gRPC metadata
- **THEN** the shard emits a structured JSON log entry with `"trace_id"` matching the propagated value

### Requirement: Local LWW Write Guard
The storage engine SHALL compare incoming record mutations and tombstones against any existing record for the same key using Last-Write-Wins `(timestamp, version, nodeId)` ordering and SHALL ignore mutations that are older than the existing record.

#### Scenario: Ignore stale replicated or repair write
- **WHEN** the storage engine holds a record with `(timestamp=2000, version=2)` and receives a write with `(timestamp=1000, version=1)`
- **THEN** the storage engine keeps the `(timestamp=2000, version=2)` record unchanged

### Requirement: Shard Actuator Health and Build Version Endpoints
Each storage shard SHALL expose HTTP GET `/health` (in addition to `/healthz`) and HTTP GET `/version` returning its build version, git commit SHA, and build timestamp.

#### Scenario: Query shard /health and /version
- **WHEN** an operator requests `GET /health` or `GET /version` on a storage shard
- **THEN** the shard returns HTTP 200 OK with node health telemetry or build version metadata

### Requirement: Shard Rebalance Export and Purge Endpoints
Each storage shard SHALL expose internal HTTP endpoints to list/export stored records across its tables and to purge migrated records by key after rebalancing completes.

#### Scenario: Export and purge migrated keys on shard
- **WHEN** the coordinator invokes `GET /internal/v1/export` on a source shard and subsequently `POST /internal/v1/purge` for migrated keys
- **THEN** the shard returns its stored records and removes only the specified purged keys from local storage
