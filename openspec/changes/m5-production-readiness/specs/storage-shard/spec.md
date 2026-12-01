# Spec Delta

## ADDED Requirements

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
