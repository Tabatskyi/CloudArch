package opsagent

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/vasenka88/cloudarch/pkg/api"
)

type fakeExecutor struct {
	executed []Proposal
}

func (f *fakeExecutor) ExecuteProposal(_ context.Context, p Proposal) (string, error) {
	f.executed = append(f.executed, p)
	return "executed " + string(p.Action), nil
}

func TestOpsAgent_ProposeApproveAndReject(t *testing.T) {
	var coordMetrics string

	shard1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("kv_shard_keys_total{shard_id=\"shard-1\"} 100\n"))
	}))
	defer shard1.Close()

	shard2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("kv_shard_keys_total{shard_id=\"shard-2\"} 10\n"))
	}))
	defer shard2.Close()

	coord := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/metrics":
			_, _ = w.Write([]byte(coordMetrics))
		case "/internal/v1/shards":
			_ = json.NewEncoder(w).Encode([]api.ShardInfo{
				{ShardID: "shard-1", ReplicaID: "shard-1-r1", Role: "leader", Status: "active", HTTPAddress: strings.TrimPrefix(shard1.URL, "http://")},
				{ShardID: "shard-2", ReplicaID: "shard-2-r1", Role: "leader", Status: "active", HTTPAddress: strings.TrimPrefix(shard2.URL, "http://")},
			})
		}
	}))
	defer coord.Close()

	exec := &fakeExecutor{}
	agent := NewAgent(Config{
		CoordinatorURL: coord.URL,
		Executor:       exec,
		MinShards:      2,
		MaxShards:      4,
	})

	// Case 1: High p99 latency -> scale_up pending_approval -> approve via HTTP API
	coordMetrics = `
kv_http_request_duration_seconds_bucket{method="GET",route="/api/v1/tables/:table/records",status="200",le="0.05"} 50
kv_http_request_duration_seconds_bucket{method="GET",route="/api/v1/tables/:table/records",status="200",le="0.1"} 100
kv_http_request_duration_seconds_bucket{method="GET",route="/api/v1/tables/:table/records",status="200",le="+Inf"} 100
kv_http_requests_total{method="GET",route="/api/v1/tables/:table/records",status="200"} 100
kv_cluster_shards_active 2
kv_cluster_shards_unhealthy 0
`
	handler := agent.HTTPHandler()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/ops/analyze", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	var prop1 Proposal
	_ = json.Unmarshal(rec.Body.Bytes(), &prop1)
	if prop1.Action != ActionScaleUp || prop1.Status != StatusPendingApproval {
		t.Fatalf("expected pending scale_up proposal, got %+v", prop1)
	}
	// Executor MUST NOT run before human approval
	if len(exec.executed) != 0 {
		t.Fatalf("expected 0 executions before approval, got %d", len(exec.executed))
	}

	// Approve proposal 1
	appReq := httptest.NewRequest(http.MethodPost, "/api/v1/ops/proposals/"+prop1.ID+"/approve", bytes.NewReader([]byte(`{"operator":"alice"}`)))
	appRec := httptest.NewRecorder()
	handler.ServeHTTP(appRec, appReq)
	if appRec.Code != http.StatusOK {
		t.Fatalf("approve failed: %d %s", appRec.Code, appRec.Body.String())
	}
	_ = json.Unmarshal(appRec.Body.Bytes(), &prop1)
	if prop1.Status != StatusExecuted || len(exec.executed) != 1 {
		t.Fatalf("expected executed after approval, got %+v", prop1)
	}

	// Case 2: Normal latency (25ms), high shard skew (100 vs 10) -> rebalance -> reject
	coordMetrics = `
kv_http_request_duration_seconds_bucket{method="GET",route="/api/v1/tables/:table/records",status="200",le="0.025"} 95
kv_http_request_duration_seconds_bucket{method="GET",route="/api/v1/tables/:table/records",status="200",le="0.05"} 100
kv_http_request_duration_seconds_bucket{method="GET",route="/api/v1/tables/:table/records",status="200",le="+Inf"} 100
kv_http_requests_total{method="GET",route="/api/v1/tables/:table/records",status="200"} 100
kv_cluster_shards_active 2
kv_cluster_shards_unhealthy 0
`
	rec2 := httptest.NewRecorder()
	handler.ServeHTTP(rec2, httptest.NewRequest(http.MethodPost, "/api/v1/ops/analyze", nil))
	var prop2 Proposal
	_ = json.Unmarshal(rec2.Body.Bytes(), &prop2)
	if prop2.Action != ActionRebalance || prop2.Status != StatusPendingApproval {
		t.Fatalf("expected pending rebalance proposal, got %+v", prop2)
	}

	// Reject proposal 2 -> must not execute
	rejReq := httptest.NewRequest(http.MethodPost, "/api/v1/ops/proposals/"+prop2.ID+"/reject", bytes.NewReader([]byte(`{"operator":"bob","reason":"maintenance window"}`)))
	rejRec := httptest.NewRecorder()
	handler.ServeHTTP(rejRec, rejReq)
	if rejRec.Code != http.StatusOK {
		t.Fatalf("reject failed: %d", rejRec.Code)
	}
	_ = json.Unmarshal(rejRec.Body.Bytes(), &prop2)
	if prop2.Status != StatusRejected || len(exec.executed) != 1 {
		t.Fatalf("expected rejected with no execution, got %+v (executed=%d)", prop2, len(exec.executed))
	}
}
