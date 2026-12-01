package coordinator

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestCoordinatorMetricsAndTraceID(t *testing.T) {
	srv := NewServer(Config{})

	// Issue a request with explicit X-Trace-ID
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	req.Header.Set("X-Trace-ID", "test-trace-coord-1")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if got := rec.Header().Get("X-Trace-ID"); got != "test-trace-coord-1" {
		t.Fatalf("expected X-Trace-ID test-trace-coord-1, got %q", got)
	}

	// Issue an error request (unknown table) to verify error counter
	errReq := httptest.NewRequest(http.MethodGet, "/api/v1/tables/missing/records/k1", nil)
	errRec := httptest.NewRecorder()
	srv.ServeHTTP(errRec, errReq)
	if errRec.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", errRec.Code)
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
		"kv_http_request_duration_seconds",
		"kv_http_requests_total",
		"kv_http_errors_total",
		"kv_cluster_shards_active",
		"kv_cluster_shards_unhealthy",
	} {
		if !strings.Contains(body, metricName) {
			t.Fatalf("expected /metrics to contain %s", metricName)
		}
	}
}

func TestCoordinatorHealthAndVersionActuators(t *testing.T) {
	srv := NewServer(Config{})

	for _, path := range []string{"/health", "/healthz", "/version"} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 on %s, got %d", path, rec.Code)
		}
		if path == "/version" && !strings.Contains(rec.Body.String(), `"service":"coordinator"`) {
			t.Fatalf("expected coordinator service in /version, got %s", rec.Body.String())
		}
	}
}
