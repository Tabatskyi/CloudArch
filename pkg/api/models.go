package api

import (
	"time"
)

// TableDefinition describes a table schema with partition and sort keys.
type TableDefinition struct {
	TableName    string `json:"tableName"`
	PartitionKey string `json:"partitionKey"`
	SortKey      string `json:"sortKey,omitempty"`
}

// Record represents a single stored item with compound primary key.
type Record struct {
	PartitionKey string `json:"partitionKey"`
	SortKey      string `json:"sortKey,omitempty"`
	Value        any    `json:"value"`
	Version      uint64 `json:"version,omitempty"`
	Timestamp    int64  `json:"timestamp,omitempty"`
	NodeID       string `json:"nodeId,omitempty"`
	IsTombstone  bool   `json:"isTombstone,omitempty"`
}

// RecordResponse is returned on successful write operations.
type RecordResponse struct {
	Success      bool   `json:"success"`
	ShardID      string `json:"shardId,omitempty"`
	Table        string `json:"table"`
	PartitionKey string `json:"partitionKey"`
	SortKey      string `json:"sortKey,omitempty"`
	Version      uint64 `json:"version,omitempty"`
}

// ShardRegistration is sent by a shard upon startup.
type ShardRegistration struct {
	ShardID      string `json:"shardId"`
	ReplicaID    string `json:"replicaId,omitempty"`
	Role         string `json:"role,omitempty"`
	GRPCAddress  string `json:"grpcAddress,omitempty"`
	HTTPAddress  string `json:"httpAddress,omitempty"`
	Address      string `json:"address,omitempty"`
	VirtualNodes int    `json:"virtualNodes,omitempty"`
}

// ShardInfo represents an active shard registered on the coordinator.
type ShardInfo struct {
	ShardID      string    `json:"shardId"`
	ReplicaID    string    `json:"replicaId,omitempty"`
	Role         string    `json:"role,omitempty"`
	GRPCAddress  string    `json:"grpcAddress,omitempty"`
	HTTPAddress  string    `json:"httpAddress,omitempty"`
	Address      string    `json:"address"`
	Status       string    `json:"status"`
	RegisteredAt time.Time `json:"registeredAt"`
}

// HealthStatus reports service health.
type HealthStatus struct {
	Status         string `json:"status"`
	NodeID         string `json:"nodeId"`
	ReplicaID      string `json:"replicaId,omitempty"`
	Role           string `json:"role,omitempty"`
	AppliedOffset  uint64 `json:"appliedOffset,omitempty"`
	ReplicationLag uint64 `json:"replicationLag,omitempty"`
	RecordCount    int    `json:"recordCount,omitempty"`
	UptimeSeconds  int64  `json:"uptimeSeconds"`
	ActiveShards   int    `json:"activeShards,omitempty"`
}

// ErrorResponse describes an API error.
type ErrorResponse struct {
	Error   string `json:"error"`
	Details string `json:"details,omitempty"`
}

// ExportedRecord pairs a table name with a stored record for rebalancing migration.
type ExportedRecord struct {
	Table  string `json:"table"`
	Record Record `json:"record"`
}

// PurgeKey identifies a single record to physically remove after migration.
type PurgeKey struct {
	Table        string `json:"table"`
	PartitionKey string `json:"partitionKey"`
	SortKey      string `json:"sortKey,omitempty"`
}

// PurgeRequest requests removal of migrated keys from a source shard.
type PurgeRequest struct {
	Keys []PurgeKey `json:"keys"`
}

// PurgeResponse reports how many keys were removed.
type PurgeResponse struct {
	Purged int `json:"purged"`
}

// RebalanceReport summarizes a cluster key-migration run.
type RebalanceReport struct {
	MigratedKeys int            `json:"migratedKeys"`
	PurgedKeys   int            `json:"purgedKeys"`
	BeforeCounts map[string]int `json:"beforeCounts"`
	AfterCounts  map[string]int `json:"afterCounts"`
	DurationMs   int64          `json:"durationMs"`
}

// SuccessResponse represents a generic success acknowledgment.
type SuccessResponse struct {
	Success bool   `json:"success"`
	Message string `json:"message,omitempty"`
}
