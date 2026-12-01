# Spec Delta

## ADDED Requirements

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
