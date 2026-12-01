package coordinator

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/vasenka88/cloudarch/pkg/api"
	"github.com/vasenka88/cloudarch/pkg/shard"
)

type testShardNode struct {
	srv  *shard.Server
	http *httptest.Server
}

func startTestShardNode(t *testing.T, shardID, replicaID, role string) *testShardNode {
	t.Helper()
	s := shard.NewServer(shard.Config{
		ShardID:        shardID,
		ReplicaID:      replicaID,
		Role:           role,
		GRPCListenAddr: "127.0.0.1:0",
	})
	if err := s.StartGRPC(); err != nil {
		t.Fatalf("start gRPC %s: %v", replicaID, err)
	}
	hs := httptest.NewServer(s)
	t.Cleanup(func() {
		hs.Close()
		_ = s.Stop(context.Background())
	})
	return &testShardNode{srv: s, http: hs}
}

func registerTestShardNode(t *testing.T, coord *Server, shardID, replicaID, role string, node *testShardNode) {
	t.Helper()
	b, _ := json.Marshal(api.ShardRegistration{
		ShardID:     shardID,
		ReplicaID:   replicaID,
		Role:        role,
		GRPCAddress: node.srv.GRPCAddr(),
		HTTPAddress: strings.TrimPrefix(node.http.URL, "http://"),
	})
	req := httptest.NewRequest(http.MethodPost, "/internal/v1/shards", bytes.NewReader(b))
	rec := httptest.NewRecorder()
	coord.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("register %s failed: %d", replicaID, rec.Code)
	}
}

func TestRebalance_ZeroDowntimeMigrationAndDrain(t *testing.T) {
	coord := NewServer(Config{VirtualNodes: 200})
	coord.SetQuorum(1, 1)

	// Start 2 initial shard leaders
	n1 := startTestShardNode(t, "shard-1", "shard-1-r1", "leader")
	n2 := startTestShardNode(t, "shard-2", "shard-2-r1", "leader")
	registerTestShardNode(t, coord, "shard-1", "shard-1-r1", "leader", n1)
	registerTestShardNode(t, coord, "shard-2", "shard-2-r1", "leader", n2)

	// Create table and write 60 keys
	tbl, _ := json.Marshal(api.TableDefinition{TableName: "kv", PartitionKey: "id"})
	req := httptest.NewRequest(http.MethodPost, "/api/v1/tables", bytes.NewReader(tbl))
	rec := httptest.NewRecorder()
	coord.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create table failed: %d", rec.Code)
	}

	const totalKeys = 60
	for i := 0; i < totalKeys; i++ {
		pk := fmt.Sprintf("key-%03d", i)
		body, _ := json.Marshal(api.Record{PartitionKey: pk, Value: fmt.Sprintf("val-%d", i)})
		pReq := httptest.NewRequest(http.MethodPut, "/api/v1/tables/kv/records", bytes.NewReader(body))
		pRec := httptest.NewRecorder()
		coord.ServeHTTP(pRec, pReq)
		if pRec.Code != http.StatusOK {
			t.Fatalf("put %s failed: %d", pk, pRec.Code)
		}
	}

	// Register 3rd shard group -> snapshots prevRing automatically
	n3 := startTestShardNode(t, "shard-3", "shard-3-r1", "leader")
	registerTestShardNode(t, coord, "shard-3", "shard-3-r1", "leader", n3)

	// Simulate in-flight rebalancing state BEFORE migration runs -> read-fallback MUST still serve all keys
	coord.rebalanceInProgress.Store(true)
	for i := 0; i < totalKeys; i++ {
		pk := fmt.Sprintf("key-%03d", i)
		gReq := httptest.NewRequest(http.MethodGet, "/api/v1/tables/kv/records/"+pk, nil)
		gRec := httptest.NewRecorder()
		coord.ServeHTTP(gRec, gReq)
		if gRec.Code != http.StatusOK {
			t.Fatalf("expected zero-downtime read-fallback 200 for %s during in-flight migration, got %d", pk, gRec.Code)
		}
	}

	// Run POST /internal/v1/rebalance
	rebReq := httptest.NewRequest(http.MethodPost, "/internal/v1/rebalance", nil)
	rebRec := httptest.NewRecorder()
	coord.ServeHTTP(rebRec, rebReq)
	if rebRec.Code != http.StatusOK {
		t.Fatalf("rebalance failed %d: %s", rebRec.Code, rebRec.Body.String())
	}

	var report api.RebalanceReport
	if err := json.Unmarshal(rebRec.Body.Bytes(), &report); err != nil {
		t.Fatalf("unmarshal rebalance report: %v", err)
	}
	if report.MigratedKeys == 0 || report.PurgedKeys != report.MigratedKeys {
		t.Fatalf("expected non-zero migrated keys == purged keys, got %+v", report)
	}
	totalAfter := report.AfterCounts["shard-1"] + report.AfterCounts["shard-2"] + report.AfterCounts["shard-3"]
	if totalAfter != totalKeys || report.AfterCounts["shard-3"] == 0 {
		t.Fatalf("expected 60 total keys distributed across 3 shards, got %+v", report.AfterCounts)
	}

	// Verify all keys readable after migration & purge (no fallback needed)
	for i := 0; i < totalKeys; i++ {
		pk := fmt.Sprintf("key-%03d", i)
		gReq := httptest.NewRequest(http.MethodGet, "/api/v1/tables/kv/records/"+pk, nil)
		gRec := httptest.NewRecorder()
		coord.ServeHTTP(gRec, gReq)
		if gRec.Code != http.StatusOK {
			t.Fatalf("expected 200 after rebalance for %s, got %d", pk, gRec.Code)
		}
	}

	// Drain & remove shard-3 -> keys move back to shard-1 and shard-2
	delReq := httptest.NewRequest(http.MethodDelete, "/internal/v1/shards/shard-3", nil)
	delRec := httptest.NewRecorder()
	coord.ServeHTTP(delRec, delReq)
	if delRec.Code != http.StatusOK {
		t.Fatalf("drain shard-3 failed %d: %s", delRec.Code, delRec.Body.String())
	}
	var drainReport api.RebalanceReport
	_ = json.Unmarshal(delRec.Body.Bytes(), &drainReport)
	if drainReport.AfterCounts["shard-1"]+drainReport.AfterCounts["shard-2"] != totalKeys {
		t.Fatalf("expected all 60 keys back on shards 1 & 2 after drain, got %+v", drainReport.AfterCounts)
	}
}
