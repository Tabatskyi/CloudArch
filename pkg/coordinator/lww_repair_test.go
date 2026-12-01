package coordinator

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/vasenka88/cloudarch/pkg/api"
	"github.com/vasenka88/cloudarch/pkg/shard"
)

func TestCoordinator_LWWQuorumResolutionAndReadRepair(t *testing.T) {
	// Spin up two real gRPC shard servers with diverged state
	s1 := shard.NewServer(shard.Config{ShardID: "shard-1", ReplicaID: "rep-1", Role: "leader", GRPCListenAddr: "127.0.0.1:0"})
	if err := s1.StartGRPC(); err != nil {
		t.Fatalf("failed starting s1 gRPC: %v", err)
	}
	defer s1.Stop(t.Context())

	s2 := shard.NewServer(shard.Config{ShardID: "shard-1", ReplicaID: "rep-2", Role: "follower", GRPCListenAddr: "127.0.0.1:0"})
	if err := s2.StartGRPC(); err != nil {
		t.Fatalf("failed starting s2 gRPC: %v", err)
	}
	defer s2.Stop(t.Context())

	tbl := api.TableDefinition{TableName: "items", PartitionKey: "id"}
	_ = s1.Engine().CreateTable(tbl)
	_ = s2.Engine().CreateTable(tbl)

	// rep-1 has older timestamp (1000) but higher version (5)
	_ = s1.Engine().PutRecord("items", api.Record{
		PartitionKey: "k1",
		Value:        "stale-val",
		Version:      5,
		Timestamp:    1000,
		NodeID:       "rep-1",
	})
	// rep-2 has newer timestamp (2000) and lower version (2) -> LWW winner
	_ = s2.Engine().PutRecord("items", api.Record{
		PartitionKey: "k1",
		Value:        "lww-winner",
		Version:      2,
		Timestamp:    2000,
		NodeID:       "rep-2",
	})

	coord := NewServer(Config{})
	coord.SetQuorum(2, 2)

	// Register table & both replicas
	tblBody, _ := json.Marshal(tbl)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/tables", bytes.NewReader(tblBody))
	rec := httptest.NewRecorder()
	coord.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create table failed: %d", rec.Code)
	}

	for _, reg := range []api.ShardRegistration{
		{ShardID: "shard-1", ReplicaID: "rep-1", Role: "leader", GRPCAddress: s1.GRPCAddr()},
		{ShardID: "shard-1", ReplicaID: "rep-2", Role: "follower", GRPCAddress: s2.GRPCAddr()},
	} {
		b, _ := json.Marshal(reg)
		rReq := httptest.NewRequest(http.MethodPost, "/internal/v1/shards", bytes.NewReader(b))
		rRec := httptest.NewRecorder()
		coord.ServeHTTP(rRec, rReq)
		if rRec.Code != http.StatusOK {
			t.Fatalf("register shard failed: %d", rRec.Code)
		}
	}

	// Execute quorum READ -> should return "lww-winner"
	readReq := httptest.NewRequest(http.MethodGet, "/api/v1/tables/items/records/k1", nil)
	readRec := httptest.NewRecorder()
	coord.ServeHTTP(readRec, readReq)
	if readRec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", readRec.Code, readRec.Body.String())
	}

	var got api.Record
	if err := json.Unmarshal(readRec.Body.Bytes(), &got); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	if got.Value != "lww-winner" {
		t.Fatalf("expected LWW winner 'lww-winner', got %v", got.Value)
	}

	// Wait briefly for async read-repair to converge rep-1
	deadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(deadline) {
		r1, err := s1.Engine().GetRecord("items", "k1", "")
		if err == nil && r1.Value == "lww-winner" && r1.Timestamp == 2000 {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	r1, _ := s1.Engine().GetRecord("items", "k1", "")
	t.Fatalf("expected rep-1 to be repaired to 'lww-winner' (ts=2000), got %+v", r1)
}
