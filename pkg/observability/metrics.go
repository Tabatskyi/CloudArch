package observability

import (
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// DefaultLatencyBuckets covers 1ms to 1s around the 50ms p99 SLO.
var DefaultLatencyBuckets = []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0}

// CoordinatorMetrics holds Prometheus collectors for the coordinator node.
type CoordinatorMetrics struct {
	Registry            *prometheus.Registry
	HTTPRequestDuration *prometheus.HistogramVec
	HTTPRequestsTotal   *prometheus.CounterVec
	HTTPErrorsTotal     *prometheus.CounterVec
	ActiveShards        prometheus.Gauge
	UnhealthyShards     prometheus.Gauge
}

// NewCoordinatorMetrics creates an isolated Prometheus registry and collectors for a coordinator.
func NewCoordinatorMetrics() *CoordinatorMetrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	m := &CoordinatorMetrics{
		Registry: reg,
		HTTPRequestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "kv_http_request_duration_seconds",
			Help:    "HTTP request latency distribution in seconds.",
			Buckets: DefaultLatencyBuckets,
		}, []string{"method", "route", "status"}),
		HTTPRequestsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "kv_http_requests_total",
			Help: "Total number of HTTP requests processed by the coordinator.",
		}, []string{"method", "route", "status"}),
		HTTPErrorsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "kv_http_errors_total",
			Help: "Total number of HTTP error responses (status >= 400).",
		}, []string{"method", "route", "status"}),
		ActiveShards: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "kv_cluster_shards_active",
			Help: "Number of active healthy shard replicas in the cluster.",
		}),
		UnhealthyShards: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "kv_cluster_shards_unhealthy",
			Help: "Number of unhealthy shard replicas excluded from routing.",
		}),
	}

	reg.MustRegister(
		m.HTTPRequestDuration,
		m.HTTPRequestsTotal,
		m.HTTPErrorsTotal,
		m.ActiveShards,
		m.UnhealthyShards,
	)
	return m
}

// Handler returns the Prometheus HTTP handler for /metrics.
func (m *CoordinatorMetrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{})
}

// Middleware records HTTP request duration, throughput, and error counts.
func (m *CoordinatorMetrics) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/metrics" {
			next.ServeHTTP(w, r)
			return
		}
		sw := &statusResponseWriter{ResponseWriter: w, statusCode: http.StatusOK}
		start := time.Now()
		next.ServeHTTP(sw, r)
		dur := time.Since(start).Seconds()

		route := normalizeCoordinatorRoute(r.URL.Path)
		statusStr := strconv.Itoa(sw.statusCode)
		m.HTTPRequestDuration.WithLabelValues(r.Method, route, statusStr).Observe(dur)
		m.HTTPRequestsTotal.WithLabelValues(r.Method, route, statusStr).Inc()
		if sw.statusCode >= 400 {
			m.HTTPErrorsTotal.WithLabelValues(r.Method, route, statusStr).Inc()
		}
	})
}

func normalizeCoordinatorRoute(path string) string {
	switch {
	case path == "/healthz" || path == "/health":
		return "/health"
	case path == "/version":
		return "/version"
	case path == "/internal/v1/shards":
		return "/internal/v1/shards"
	case path == "/api/v1/tables":
		return "/api/v1/tables"
	case strings.HasPrefix(path, "/api/v1/tables/"):
		rest := strings.TrimPrefix(path, "/api/v1/tables/")
		parts := strings.Split(rest, "/")
		if len(parts) >= 2 && parts[1] == "records" {
			return "/api/v1/tables/:table/records"
		}
		if len(parts) >= 2 && parts[1] == "query" {
			return "/api/v1/tables/:table/query"
		}
		return "/api/v1/tables/:table"
	default:
		return "other"
	}
}

// ShardMetrics holds Prometheus collectors for a storage shard node.
type ShardMetrics struct {
	Registry              *prometheus.Registry
	RequestDuration       *prometheus.HistogramVec
	RequestsTotal         *prometheus.CounterVec
	ReplicationLagOffsets prometheus.Gauge
	ReplicationLagSeconds prometheus.Gauge
	KeysTotal             prometheus.Gauge
}

// NewShardMetrics creates an isolated Prometheus registry and collectors for a shard.
func NewShardMetrics(shardID, replicaID, role string) *ShardMetrics {
	reg := prometheus.NewRegistry()
	wrapped := prometheus.WrapRegistererWith(prometheus.Labels{
		"shard_id":   shardID,
		"replica_id": replicaID,
		"role":       role,
	}, reg)

	wrapped.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	m := &ShardMetrics{
		Registry: reg,
		RequestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "kv_shard_request_duration_seconds",
			Help:    "Shard operation latency distribution in seconds.",
			Buckets: DefaultLatencyBuckets,
		}, []string{"op", "status"}),
		RequestsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "kv_shard_requests_total",
			Help: "Total number of operations processed by the shard.",
		}, []string{"op", "status"}),
		ReplicationLagOffsets: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "kv_shard_replication_lag_offsets",
			Help: "Number of WAL offsets this follower lags behind the leader.",
		}),
		ReplicationLagSeconds: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "kv_shard_replication_lag_seconds",
			Help: "Estimated replication lag in seconds for this follower.",
		}),
		KeysTotal: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "kv_shard_keys_total",
			Help: "Total number of records currently stored on this shard.",
		}),
	}

	wrapped.MustRegister(
		m.RequestDuration,
		m.RequestsTotal,
		m.ReplicationLagOffsets,
		m.ReplicationLagSeconds,
		m.KeysTotal,
	)
	return m
}

// Handler returns the Prometheus HTTP handler for /metrics.
func (m *ShardMetrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{})
}
