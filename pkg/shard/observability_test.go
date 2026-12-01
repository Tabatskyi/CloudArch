package shard

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/vasenka88/cloudarch/pkg/api"
)

func TestShardMetricsAndTraceID(t *testing.T) {
	srv := NewServer(Config{
		ShardID:   "shard-1",
		ReplicaID: "shard-1-f1",
		Role:      "follower",
	})

	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	req.Header.Set("X-Trace-ID", "shard-trace-42")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if got := rec.Header().Get("X-Trace-ID"); got != "shard-trace-42" {
		t.Fatalf("expected X-Trace-ID shard-trace-42, got %q", got)
	}

	// Scrape /metrics
	mReq := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	mRec := httptest.NewRecorder()
	srv.ServeHTTP(mRec, mReq)

	if mRec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /metrics, got %d", mRec.Code)
	}
	body := mRec.Body.String()
	for _, metricName := range []string{
		"kv_shard_replication_lag_offsets",
		"kv_shard_replication_lag_seconds",
		"kv_shard_keys_total",
	} {
		if !strings.Contains(body, metricName) {
			t.Fatalf("expected /metrics to contain %s", metricName)
		}
	}
}

func TestShardHealthAndVersionActuators(t *testing.T) {
	srv := NewServer(Config{
		ShardID:   "shard-1",
		ReplicaID: "shard-1-r1",
		Role:      "leader",
	})

	for _, path := range []string{"/health", "/healthz", "/version"} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 on %s, got %d", path, rec.Code)
		}
		if path == "/version" && !strings.Contains(rec.Body.String(), `"service":"shard"`) {
			t.Fatalf("expected shard service in /version, got %s", rec.Body.String())
		}
	}
}

func TestShardInternalExportAndPurge(t *testing.T) {
	srv := NewServer(Config{ShardID: "shard-1", ReplicaID: "shard-1-r1", Role: "leader"})
	_ = srv.Engine().CreateTable(api.TableDefinition{TableName: "items", PartitionKey: "id"})
	_ = srv.Engine().PutRecord("items", api.Record{PartitionKey: "k1", Value: "v1"})
	_ = srv.Engine().PutRecord("items", api.Record{PartitionKey: "k2", Value: "v2"})

	req := httptest.NewRequest(http.MethodGet, "/internal/v1/export", nil)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"k1"`) || !strings.Contains(rec.Body.String(), `"k2"`) {
		t.Fatalf("unexpected export response %d: %s", rec.Code, rec.Body.String())
	}

	purgeReq := httptest.NewRequest(http.MethodPost, "/internal/v1/purge", strings.NewReader(`{"keys":[{"table":"items","partitionKey":"k1"}]}`))
	purgeRec := httptest.NewRecorder()
	srv.ServeHTTP(purgeRec, purgeReq)
	if purgeRec.Code != http.StatusOK || !strings.Contains(purgeRec.Body.String(), `"purged":1`) {
		t.Fatalf("unexpected purge response %d: %s", purgeRec.Code, purgeRec.Body.String())
	}
	if srv.Engine().TotalRecords() != 1 {
		t.Fatalf("expected 1 remaining record after purge, got %d", srv.Engine().TotalRecords())
	}
}
