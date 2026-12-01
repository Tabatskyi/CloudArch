# consistent-hashing-router Specification

## Purpose
Manages dynamic storage shard registration and routes client key-value operations to target storage shards using a consistent hashing ring with virtual nodes.

## Requirements

### Requirement: Shard Registration
The coordinator SHALL expose an internal endpoint at `/internal/v1/shards` allowing storage shard instances to register their replica group, replica ID, assigned role (`leader` or `follower`), gRPC network address, and HTTP health endpoint upon startup.

#### Scenario: Successful shard registration
- **WHEN** a storage shard sends a registration payload `{"shardId": "shard-1", "replicaId": "replica-1", "role": "leader", "grpcAddress": "10.0.10.50:9091", "httpAddress": "10.0.10.50:8081"}`
- **THEN** coordinator registers the replica in the active cluster topology and returns HTTP status 200 OK

#### Scenario: Re-registration or heartbeat update
- **WHEN** an already registered replica re-sends its registration payload with updated status
- **THEN** coordinator updates the replica's active status and acknowledges with HTTP status 200 OK

### Requirement: Consistent Hash Ring Mapping
The system SHALL hash the partition key using MD5 or MurmurHash3 and locate the target replica group by traversing virtual nodes placed deterministically along the hash ring.

#### Scenario: Deterministic shard lookup
- **WHEN** the coordinator evaluates a partition key against an active ring of replica groups
- **THEN** the coordinator consistently resolves the exact same primary replica group for identical partition key inputs

#### Scenario: Ring recalculation upon topology expansion
- **WHEN** a new replica group registers with the coordinator
- **THEN** virtual nodes for the new replica group are added to the ring, redistributing a proportional fraction of partition space without dropping existing mappings

### Requirement: Sharded Request Dispatching
The coordinator SHALL forward write operations (`CREATE`, `DELETE`) to the resolved replica group leader via internal gRPC requiring write quorum W, and execute read operations (`EXISTS`, `READ`, `query`) across R replicas via parallel gRPC calls, resolving the newest record version among them.

#### Scenario: Forward write operation to target shard
- **WHEN** a client submits a valid record creation or deletion request to the coordinator's REST API
- **THEN** coordinator resolves the partition key on the hash ring, invokes the shard leader's gRPC write RPC awaiting write quorum W acknowledgment, and returns the response to the client

#### Scenario: Forward read operation to target shard
- **WHEN** a client queries an existing record by key via the coordinator's REST API
- **THEN** coordinator executes parallel gRPC read calls across R replicas in the owning replica group, selects the record with the highest version number, and relays the record to the client

### Requirement: Shard Cluster Availability Guard
The coordinator SHALL reject client CRUD requests with a descriptive error when insufficient active replicas exist to satisfy quorum requirements (fewer than W replicas for writes or fewer than R replicas for reads).

#### Scenario: Client request with empty shard ring
- **WHEN** a client sends a CRUD request while zero shards or replica groups are registered
- **THEN** coordinator responds with HTTP status 503 Service Unavailable indicating no shards available

#### Scenario: Client write request when write quorum cannot be met
- **WHEN** fewer than W replicas in the target replica group are active and reachable via gRPC
- **THEN** coordinator rejects the write request with HTTP status 503 Service Unavailable indicating write quorum unavailable

#### Scenario: Client read request when read quorum cannot be met
- **WHEN** fewer than R replicas in the target replica group are active and reachable via gRPC
- **THEN** coordinator rejects the read request with HTTP status 503 Service Unavailable indicating read quorum unavailable

### Requirement: Quorum Read Load Balancing
The coordinator SHALL distribute read queries across all active nodes (leader and followers) within the target replica group via multiplexed gRPC connections in a round-robin or least-loaded manner while querying R replicas.

#### Scenario: Balanced distribution of read quorum requests
- **WHEN** multiple client read requests arrive for keys mapped to a replica group of N = 3 nodes
- **THEN** coordinator distributes gRPC read requests across all 3 replicas so that follower nodes share read query load proportionally with the leader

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

### Requirement: Coordinator Actuator Health and Build Version Endpoints
The coordinator SHALL expose HTTP GET `/health` (in addition to `/healthz`) returning cluster readiness and active shard count, and HTTP GET `/version` returning the service build version, git commit SHA, and build timestamp.

#### Scenario: Query coordinator /health and /version
- **WHEN** an operator or load balancer requests `GET /health` or `GET /version` on the coordinator
- **THEN** the coordinator returns HTTP 200 OK with JSON health status or build version metadata

### Requirement: Rebalance and Drain Orchestration Endpoints
The coordinator SHALL expose internal endpoints (`POST /internal/v1/rebalance` and `DELETE /internal/v1/shards/{shardId}`) to trigger background key migration across active shards and drain/remove a shard group during scale-down.

#### Scenario: Trigger cluster rebalance via coordinator API
- **WHEN** an operator or autoscaler sends `POST /internal/v1/rebalance` after adding a shard
- **THEN** the coordinator initiates background key migration and returns migration progress/statistics
