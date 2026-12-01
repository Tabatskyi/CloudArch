package coordinator

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/vasenka88/cloudarch/pkg/api"
	v1 "github.com/vasenka88/cloudarch/pkg/proto/v1"
	"github.com/vasenka88/cloudarch/pkg/ring"
)

func (server *Server) handleInternalRebalance(writer http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodPost {
		http.Error(writer, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	report, err := server.Rebalance(request.Context())
	if err != nil {
		writeError(writer, http.StatusInternalServerError, "rebalance failed", err.Error())
		return
	}
	writeJSON(writer, http.StatusOK, report)
}

func (server *Server) handleInternalShardByID(writer http.ResponseWriter, request *http.Request) {
	shardID := strings.TrimPrefix(request.URL.Path, "/internal/v1/shards/")
	shardID = strings.Trim(shardID, "/")
	if shardID == "" {
		writeError(writer, http.StatusBadRequest, "shardId is required", "")
		return
	}
	if request.Method != http.MethodDelete {
		http.Error(writer, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	report, err := server.DrainAndRemoveShard(request.Context(), shardID)
	if err != nil {
		writeError(writer, http.StatusInternalServerError, "drain and remove shard failed", err.Error())
		return
	}
	writeJSON(writer, http.StatusOK, report)
}

// Rebalance scans active shard groups, migrates keys whose consistent-hash owner changed,
// and purges migrated keys from source shards while keeping reads available.
func (server *Server) Rebalance(ctx context.Context) (api.RebalanceReport, error) {
	start := time.Now()
	server.rebalanceInProgress.Store(true)
	defer func() {
		server.rebalanceInProgress.Store(false)
		server.mu.Lock()
		server.prevRing = nil
		server.mu.Unlock()
	}()

	groups := server.ring.GetReplicaGroups()
	beforeCounts := make(map[string]int, len(groups))
	toPurge := make(map[string][]api.PurgeKey)
	migrated := 0

	// Ensure newly added shards have all registered table schemas
	server.mu.RLock()
	tables := make([]api.TableDefinition, 0, len(server.tables))
	for _, tbl := range server.tables {
		tables = append(tables, tbl)
	}
	server.mu.RUnlock()

	for _, g := range groups {
		for _, m := range g.HealthyMembers() {
			if m.HTTPAddress == "" {
				continue
			}
			for _, tbl := range tables {
				b, _ := json.Marshal(tbl)
				_, _ = server.httpClient.Post(fmt.Sprintf("%s/api/v1/tables", normalizeHTTPBase(m.HTTPAddress)), "application/json", bytes.NewReader(b))
			}
		}
	}

	for srcGroupID, srcGroup := range groups {
		srcLeader := srcGroup.HealthyLeader()
		if srcLeader == nil || srcLeader.HTTPAddress == "" {
			continue
		}
		records, err := server.exportFromShard(ctx, srcLeader.HTTPAddress)
		if err != nil {
			return api.RebalanceReport{}, fmt.Errorf("export from %s failed: %w", srcGroupID, err)
		}
		beforeCounts[srcGroupID] = len(records)

		for _, item := range records {
			targetGroup, err := server.ring.GetReplicaGroup(item.Record.PartitionKey)
			if err != nil || targetGroup == nil {
				continue
			}
			if targetGroup.GroupID == srcGroupID {
				continue
			}
			if err := server.copyRecordToGroup(ctx, targetGroup, item); err != nil {
				return api.RebalanceReport{}, fmt.Errorf("migrate key %s/%s to %s failed: %w", item.Table, item.Record.PartitionKey, targetGroup.GroupID, err)
			}
			migrated++
			toPurge[srcGroupID] = append(toPurge[srcGroupID], api.PurgeKey{
				Table:        item.Table,
				PartitionKey: item.Record.PartitionKey,
				SortKey:      item.Record.SortKey,
			})
		}
	}

	purged := 0
	for srcGroupID, keys := range toPurge {
		if len(keys) == 0 {
			continue
		}
		srcGroup := groups[srcGroupID]
		for _, m := range srcGroup.HealthyMembers() {
			if m.HTTPAddress == "" {
				continue
			}
			p, err := server.purgeOnShard(ctx, m.HTTPAddress, keys)
			if err == nil && m.Role == "leader" {
				purged += p
			}
		}
	}

	afterCounts := make(map[string]int, len(groups))
	for gid, g := range groups {
		leader := g.HealthyLeader()
		if leader != nil && leader.HTTPAddress != "" {
			if recs, err := server.exportFromShard(ctx, leader.HTTPAddress); err == nil {
				afterCounts[gid] = len(recs)
			}
		}
	}

	return api.RebalanceReport{
		MigratedKeys: migrated,
		PurgedKeys:   purged,
		BeforeCounts: beforeCounts,
		AfterCounts:  afterCounts,
		DurationMs:   time.Since(start).Milliseconds(),
	}, nil
}

// DrainAndRemoveShard removes shardID from the ring, migrates its keys to remaining shards,
// and cleans up its registration entries.
func (server *Server) DrainAndRemoveShard(ctx context.Context, shardID string) (api.RebalanceReport, error) {
	start := time.Now()
	groups := server.ring.GetReplicaGroups()
	targetGroup, exists := groups[shardID]
	if !exists {
		return api.RebalanceReport{}, fmt.Errorf("shard group %s not found", shardID)
	}

	beforeCounts := make(map[string]int, len(groups))
	for gid, g := range groups {
		if l := g.HealthyLeader(); l != nil && l.HTTPAddress != "" {
			if recs, err := server.exportFromShard(ctx, l.HTTPAddress); err == nil {
				beforeCounts[gid] = len(recs)
			}
		}
	}

	server.mu.Lock()
	server.prevRing = server.ring.Clone()
	server.mu.Unlock()
	server.rebalanceInProgress.Store(true)
	defer func() {
		server.rebalanceInProgress.Store(false)
		server.mu.Lock()
		server.prevRing = nil
		server.mu.Unlock()
	}()

	var exported []api.ExportedRecord
	if leader := targetGroup.HealthyLeader(); leader != nil && leader.HTTPAddress != "" {
		recs, err := server.exportFromShard(ctx, leader.HTTPAddress)
		if err != nil {
			return api.RebalanceReport{}, err
		}
		exported = recs
	}

	if err := server.ring.RemoveNode(shardID); err != nil {
		return api.RebalanceReport{}, err
	}

	migrated := 0
	var purgeKeys []api.PurgeKey
	for _, item := range exported {
		destGroup, err := server.ring.GetReplicaGroup(item.Record.PartitionKey)
		if err != nil || destGroup == nil {
			return api.RebalanceReport{}, fmt.Errorf("no destination shard for key %s: %w", item.Record.PartitionKey, err)
		}
		if err := server.copyRecordToGroup(ctx, destGroup, item); err != nil {
			return api.RebalanceReport{}, err
		}
		migrated++
		purgeKeys = append(purgeKeys, api.PurgeKey{
			Table:        item.Table,
			PartitionKey: item.Record.PartitionKey,
			SortKey:      item.Record.SortKey,
		})
	}

	purged := 0
	if len(purgeKeys) > 0 {
		for _, m := range targetGroup.HealthyMembers() {
			if m.HTTPAddress == "" {
				continue
			}
			p, err := server.purgeOnShard(ctx, m.HTTPAddress, purgeKeys)
			if err == nil && m.Role == "leader" {
				purged += p
			}
		}
	}

	server.mu.Lock()
	for k, info := range server.shards {
		if info.ShardID == shardID {
			delete(server.shards, k)
			delete(server.probeFailures, k)
		}
	}
	server.updateShardHealthGaugesLocked()
	server.mu.Unlock()

	remaining := server.ring.GetReplicaGroups()
	afterCounts := make(map[string]int, len(remaining))
	for gid, g := range remaining {
		if l := g.HealthyLeader(); l != nil && l.HTTPAddress != "" {
			if recs, err := server.exportFromShard(ctx, l.HTTPAddress); err == nil {
				afterCounts[gid] = len(recs)
			}
		}
	}

	return api.RebalanceReport{
		MigratedKeys: migrated,
		PurgedKeys:   purged,
		BeforeCounts: beforeCounts,
		AfterCounts:  afterCounts,
		DurationMs:   time.Since(start).Milliseconds(),
	}, nil
}

func (server *Server) exportFromShard(ctx context.Context, httpAddr string) ([]api.ExportedRecord, error) {
	url := fmt.Sprintf("%s/internal/v1/export", normalizeHTTPBase(httpAddr))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := server.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("export returned HTTP %d", resp.StatusCode)
	}
	var records []api.ExportedRecord
	if err := json.NewDecoder(resp.Body).Decode(&records); err != nil {
		return nil, err
	}
	return records, nil
}

func (server *Server) purgeOnShard(ctx context.Context, httpAddr string, keys []api.PurgeKey) (int, error) {
	url := fmt.Sprintf("%s/internal/v1/purge", normalizeHTTPBase(httpAddr))
	body, _ := json.Marshal(api.PurgeRequest{Keys: keys})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := server.httpClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	var res api.PurgeResponse
	_ = json.NewDecoder(resp.Body).Decode(&res)
	return res.Purged, nil
}

func (server *Server) copyRecordToGroup(ctx context.Context, target *ring.ReplicaGroup, item api.ExportedRecord) error {
	valBytes := encodeAnyValue(item.Record.Value)
	ver := item.Record.Version
	if ver == 0 {
		ver = 1
	}
	ts := item.Record.Timestamp
	if ts == 0 {
		ts = time.Now().UnixNano()
	}

	members := target.HealthyMembers()
	if len(members) == 0 {
		return fmt.Errorf("target group %s has no healthy members", target.GroupID)
	}

	for _, m := range members {
		if m.GRPCAddress == "" {
			continue
		}
		client, err := server.grpcPool.GetShardClient(m.GRPCAddress)
		if err != nil {
			return err
		}
		if _, err := client.PutRecord(ctx, &v1.PutRecordRequest{
			Table:        item.Table,
			PartitionKey: item.Record.PartitionKey,
			SortKey:      item.Record.SortKey,
			Value:        valBytes,
			Version:      ver,
			Timestamp:    ts,
			NodeId:       item.Record.NodeID,
			IsRepair:     true,
		}); err != nil {
			return err
		}
	}
	return nil
}

func normalizeHTTPBase(addr string) string {
	addr = strings.TrimRight(addr, "/")
	if !strings.HasPrefix(addr, "http://") && !strings.HasPrefix(addr, "https://") {
		addr = "http://" + addr
	}
	return addr
}
