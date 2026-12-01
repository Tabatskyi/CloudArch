package shard

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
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
