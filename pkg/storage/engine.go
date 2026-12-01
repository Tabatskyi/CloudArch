package storage

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/vasenka88/cloudarch/pkg/api"
)

var (
	ErrTableNotFound       = errors.New("table not found")
	ErrTableAlreadyExists  = errors.New("table already exists")
	ErrRecordNotFound      = errors.New("record not found")
	ErrMissingPartitionKey = errors.New("record is missing partition key")
	ErrMissingSortKey      = errors.New("table requires a sort key but record sort key is missing")
)

// TableStore maintains the schema and partition collections for a single table.
type TableStore struct {
	mutex      sync.RWMutex
	Definition api.TableDefinition
	Partitions map[string]*OrderedPartition
}

func newTableStore(def api.TableDefinition) *TableStore {
	return &TableStore{
		Definition: def,
		Partitions: make(map[string]*OrderedPartition),
	}
}

func (tableStore *TableStore) getOrCreatePartition(partitionKey string) *OrderedPartition {
	tableStore.mutex.Lock()
	defer tableStore.mutex.Unlock()

	partition, exists := tableStore.Partitions[partitionKey]
	if !exists {
		partition = NewOrderedPartition()
		tableStore.Partitions[partitionKey] = partition
	}
	return partition
}

func (tableStore *TableStore) getPartition(partitionKey string) (*OrderedPartition, bool) {
	tableStore.mutex.RLock()
	defer tableStore.mutex.RUnlock()

	p, exists := tableStore.Partitions[partitionKey]
	return p, exists
}

// Engine is the central local storage engine managing multiple tables and their partitions.
type Engine struct {
	mutex   sync.RWMutex
	dataDir string
	tables  map[string]*TableStore
}

// NewEngine creates an in-memory storage engine with an optional data directory for persistence.
func NewEngine(dataDir string) *Engine {
	if dataDir != "" {
		_ = os.MkdirAll(dataDir, 0755)
	}
	return &Engine{
		dataDir: dataDir,
		tables:  make(map[string]*TableStore),
	}
}

// CreateTable registers a new table schema.
func (engine *Engine) CreateTable(def api.TableDefinition) error {
	engine.mutex.Lock()
	defer engine.mutex.Unlock()

	if def.TableName == "" || def.PartitionKey == "" {
		return errors.New("tableName and partitionKey are required")
	}

	if _, exists := engine.tables[def.TableName]; exists {
		return ErrTableAlreadyExists
	}

	engine.tables[def.TableName] = newTableStore(def)
	return nil
}

// GetTable retrieves a table's schema.
func (engine *Engine) GetTable(name string) (api.TableDefinition, error) {
	engine.mutex.RLock()
	defer engine.mutex.RUnlock()

	tableStore, exists := engine.tables[name]
	if !exists {
		return api.TableDefinition{}, ErrTableNotFound
	}
	return tableStore.Definition, nil
}

// ListTables returns all registered table definitions.
func (engine *Engine) ListTables() []api.TableDefinition {
	engine.mutex.RLock()
	defer engine.mutex.RUnlock()

	defs := make([]api.TableDefinition, 0, len(engine.tables))
	for _, tableStore := range engine.tables {
		defs = append(defs, tableStore.Definition)
	}
	return defs
}

// PutRecord inserts or updates a record into the table with monotonic versioning.
func (engine *Engine) PutRecord(table string, rec api.Record) error {
	engine.mutex.RLock()
	tableStore, exists := engine.tables[table]
	engine.mutex.RUnlock()

	if !exists {
		return ErrTableNotFound
	}

	if rec.PartitionKey == "" {
		return ErrMissingPartitionKey
	}
	if tableStore.Definition.SortKey != "" && rec.SortKey == "" {
		return ErrMissingSortKey
	}

	partition := tableStore.getOrCreatePartition(rec.PartitionKey)
	explicitMetadata := rec.Version > 0 || rec.Timestamp > 0
	if existing, found := partition.Get(rec.SortKey); found {
		if explicitMetadata {
			incoming := LWWStamp{Timestamp: rec.Timestamp, Version: rec.Version, NodeID: rec.NodeID}
			current := LWWStamp{Timestamp: existing.Timestamp, Version: existing.Version, NodeID: existing.NodeID}
			if CompareLWW(incoming, current) < 0 {
				return nil
			}
		}
		if rec.Version == 0 {
			rec.Version = existing.Version + 1
		}
	} else if rec.Version == 0 {
		rec.Version = 1
	}

	if rec.Timestamp == 0 {
		rec.Timestamp = time.Now().UnixNano()
	}
	rec.IsTombstone = false

	partition.Put(rec)
	return nil
}

// GetRecord reads an active record by partitionKey and sortKey.
func (engine *Engine) GetRecord(table, partitionKey, sortKey string) (api.Record, error) {
	rec, err := engine.GetRawRecord(table, partitionKey, sortKey)
	if err != nil {
		return api.Record{}, err
	}
	if rec.IsTombstone {
		return api.Record{}, ErrRecordNotFound
	}
	return rec, nil
}

// GetRawRecord reads a record by partitionKey and sortKey, including tombstones.
func (engine *Engine) GetRawRecord(table, partitionKey, sortKey string) (api.Record, error) {
	engine.mutex.RLock()
	tableStore, exists := engine.tables[table]
	engine.mutex.RUnlock()

	if !exists {
		return api.Record{}, ErrTableNotFound
	}

	partition, found := tableStore.getPartition(partitionKey)
	if !found {
		return api.Record{}, ErrRecordNotFound
	}

	rec, found := partition.Get(sortKey)
	if !found {
		return api.Record{}, ErrRecordNotFound
	}
	return rec, nil
}

// ExistsRecord checks if an active record exists in the table.
func (engine *Engine) ExistsRecord(table, partitionKey, sortKey string) (bool, error) {
	rec, err := engine.GetRawRecord(table, partitionKey, sortKey)
	if err != nil {
		if errors.Is(err, ErrRecordNotFound) {
			return false, nil
		}
		return false, err
	}
	return !rec.IsTombstone, nil
}

// DeleteRecord marks a record as a tombstone with incremented version.
func (engine *Engine) DeleteRecord(table, partitionKey, sortKey string) error {
	return engine.DeleteRecordWithVersion(table, partitionKey, sortKey, 0, 0)
}

// DeleteRecordWithVersion marks a record as a tombstone with explicit version and timestamp.
func (engine *Engine) DeleteRecordWithVersion(table, partitionKey, sortKey string, version uint64, ts int64) error {
	return engine.DeleteRecordWithLWW(table, partitionKey, sortKey, version, ts, "")
}

// DeleteRecordWithLWW marks a record as a tombstone using LWW conflict guards.
func (engine *Engine) DeleteRecordWithLWW(table, partitionKey, sortKey string, version uint64, ts int64, nodeID string) error {
	engine.mutex.RLock()
	tableStore, exists := engine.tables[table]
	engine.mutex.RUnlock()

	if !exists {
		return ErrTableNotFound
	}

	partition := tableStore.getOrCreatePartition(partitionKey)
	explicitMetadata := version > 0 || ts > 0
	existing, found := partition.Get(sortKey)
	if found {
		if explicitMetadata {
			incoming := LWWStamp{Timestamp: ts, Version: version, NodeID: nodeID}
			current := LWWStamp{Timestamp: existing.Timestamp, Version: existing.Version, NodeID: existing.NodeID}
			if CompareLWW(incoming, current) < 0 {
				return nil
			}
		}
		if version == 0 {
			version = existing.Version + 1
		}
	} else if version == 0 {
		version = 1
	}

	if ts == 0 {
		ts = time.Now().UnixNano()
	}

	tombstone := api.Record{
		PartitionKey: partitionKey,
		SortKey:      sortKey,
		Value:        nil,
		Version:      version,
		Timestamp:    ts,
		NodeID:       nodeID,
		IsTombstone:  true,
	}
	partition.Put(tombstone)
	return nil
}

// QueryPartition executes an intra-partition range scan.
func (engine *Engine) QueryPartition(table, partitionKey, sortKeyFrom, sortKeyTo string, limit int) ([]api.Record, error) {
	engine.mutex.RLock()
	tableStore, exists := engine.tables[table]
	engine.mutex.RUnlock()

	if !exists {
		return nil, ErrTableNotFound
	}

	partition, found := tableStore.getPartition(partitionKey)
	if !found {
		return []api.Record{}, nil
	}

	return partition.Range(sortKeyFrom, sortKeyTo, limit), nil
}

// TotalRecords returns the count of active records across all tables.
func (engine *Engine) TotalRecords() int {
	engine.mutex.RLock()
	defer engine.mutex.RUnlock()

	total := 0
	for _, tableStore := range engine.tables {
		tableStore.mutex.RLock()
		for _, partition := range tableStore.Partitions {
			total += partition.ActiveCount()
		}
		tableStore.mutex.RUnlock()
	}
	return total
}

// ExportAll returns a snapshot of all active records across every table and partition.
func (engine *Engine) ExportAll() []api.ExportedRecord {
	engine.mutex.RLock()
	defer engine.mutex.RUnlock()

	var exported []api.ExportedRecord
	for tableName, tableStore := range engine.tables {
		tableStore.mutex.RLock()
		for _, partition := range tableStore.Partitions {
			for _, rec := range partition.Range("", "", math.MaxInt32) {
				exported = append(exported, api.ExportedRecord{
					Table:  tableName,
					Record: rec,
				})
			}
		}
		tableStore.mutex.RUnlock()
	}
	return exported
}

// PurgeKeys physically deletes the specified migrated keys without creating tombstones.
func (engine *Engine) PurgeKeys(keys []api.PurgeKey) int {
	engine.mutex.RLock()
	defer engine.mutex.RUnlock()

	purged := 0
	for _, k := range keys {
		tableStore, exists := engine.tables[k.Table]
		if !exists {
			continue
		}
		tableStore.mutex.Lock()
		partition, ok := tableStore.Partitions[k.PartitionKey]
		if ok {
			if partition.Delete(k.SortKey) {
				purged++
			}
			if partition.Count() == 0 {
				delete(tableStore.Partitions, k.PartitionKey)
			}
		}
		tableStore.mutex.Unlock()
	}
	return purged
}

type snapshotData struct {
	Tables  []api.TableDefinition   `json:"tables"`
	Records map[string][]api.Record `json:"records"`
}

// Snapshot writes the in-memory state to disk in JSON format.
func (engine *Engine) Snapshot(filename string) error {
	if engine.dataDir == "" {
		return nil
	}
	engine.mutex.RLock()
	defer engine.mutex.RUnlock()

	data := snapshotData{
		Tables:  make([]api.TableDefinition, 0, len(engine.tables)),
		Records: make(map[string][]api.Record),
	}

	for tableName, tableStore := range engine.tables {
		data.Tables = append(data.Tables, tableStore.Definition)
		tableStore.mutex.RLock()
		for _, partition := range tableStore.Partitions {
			data.Records[tableName] = append(data.Records[tableName], partition.Range("", "", 1000000)...)
		}
		tableStore.mutex.RUnlock()
	}

	raw, err := json.MarshalIndent(data, "", "  ")
	if err != nil {
		return fmt.Errorf("snapshot marshal error: %w", err)
	}

	target := filepath.Join(engine.dataDir, filename)
	return os.WriteFile(target, raw, 0644)
}

// Restore loads an engine snapshot from disk.
func (engine *Engine) Restore(filename string) error {
	if engine.dataDir == "" {
		return nil
	}
	target := filepath.Join(engine.dataDir, filename)
	raw, err := os.ReadFile(target)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}

	var data snapshotData
	if err := json.Unmarshal(raw, &data); err != nil {
		return fmt.Errorf("restore unmarshal error: %w", err)
	}

	for _, table := range data.Tables {
		_ = engine.CreateTable(table)
	}
	for tableName, recs := range data.Records {
		for _, r := range recs {
			_ = engine.PutRecord(tableName, r)
		}
	}
	return nil
}
