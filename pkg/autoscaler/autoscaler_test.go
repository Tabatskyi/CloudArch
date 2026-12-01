package autoscaler

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/vasenka88/cloudarch/pkg/api"
)

type mockProvisioner struct {
	mu          sync.Mutex
	provisioned []string
	decomm      []string
	onProvision func(id string)
	onDecomm    func(id string)
}

func (m *mockProvisioner) ProvisionShardGroup(_ context.Context, shardID string) error {
	m.mu.Lock()
	m.provisioned = append(m.provisioned, shardID)
	m.mu.Unlock()
	if m.onProvision != nil {
		m.onProvision(shardID)
	}
	return nil
}

func (m *mockProvisioner) DecommissionShardGroup(_ context.Context, shardID string) error {
	m.mu.Lock()
	m.decomm = append(m.decomm, shardID)
	m.mu.Unlock()
	if m.onDecomm != nil {
		m.onDecomm(shardID)
	}
	return nil
}

func buildTestMetrics(highLatency bool, count float64) string {
	// Cumulative buckets matching DefaultLatencyBuckets
	if highLatency {
		// Almost all requests in 0.1s bucket -> p99 ~ 0.1s (100ms > 50ms)
		return fmt.Sprintf(`
kv_http_request_duration_seconds_bucket{method="GET",route="/api/v1/tables/:table/records",status="200",le="0.005"} 0
kv_http_request_duration_seconds_bucket{method="GET",route="/api/v1/tables/:table/records",status="200",le="0.01"} 0
kv_http_request_duration_seconds_bucket{method="GET",route="/api/v1/tables/:table/records",status="200",le="0.05"} %.0f
kv_http_request_duration_seconds_bucket{method="GET",route="/api/v1/tables/:table/records",status="200",le="0.1"} %.0f
kv_http_request_duration_seconds_bucket{method="GET",route="/api/v1/tables/:table/records",status="200",le="+Inf"} %.0f
`, count*0.5, count, count)
	}
	// All requests <= 5ms -> p99 ~ 5ms (< 15ms)
	return fmt.Sprintf(`
kv_http_request_duration_seconds_bucket{method="GET",route="/api/v1/tables/:table/records",status="200",le="0.001"} %.0f
kv_http_request_duration_seconds_bucket{method="GET",route="/api/v1/tables/:table/records",status="200",le="0.005"} %.0f
kv_http_request_duration_seconds_bucket{method="GET",route="/api/v1/tables/:table/records",status="200",le="0.05"} %.0f
kv_http_request_duration_seconds_bucket{method="GET",route="/api/v1/tables/:table/records",status="200",le="+Inf"} %.0f
`, count*0.5, count, count, count)
}

func TestAutoscaler_ScaleUpAndCooldownScaleDown(t *testing.T) {
	var mu sync.Mutex
	groups := []string{"shard-1", "shard-2"}
	highLat := true
	totalSamples := 100.0
	rebalanced := false

	coordMock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.URL.Path == "/metrics":
			_, _ = w.Write([]byte(buildTestMetrics(highLat, totalSamples)))
		case r.URL.Path == "/internal/v1/shards":
			var infos []api.ShardInfo
			for _, g := range groups {
				infos = append(infos, api.ShardInfo{ShardID: g, ReplicaID: g + "-r1", Status: "active"})
			}
			_ = json.NewEncoder(w).Encode(infos)
		case r.URL.Path == "/internal/v1/rebalance":
			rebalanced = true
			_ = json.NewEncoder(w).Encode(api.RebalanceReport{})
		case r.Method == http.MethodDelete:
			// Remove shard-3
			var kept []string
			for _, g := range groups {
				if g != "shard-3" {
					kept = append(kept, g)
				}
			}
			groups = kept
			_ = json.NewEncoder(w).Encode(api.RebalanceReport{})
		}
	}))
	defer coordMock.Close()

	now := time.Now()
	prov := &mockProvisioner{
		onProvision: func(id string) {
			mu.Lock()
			groups = append(groups, id)
			mu.Unlock()
		},
	}

	scaler := New(Config{
		CoordinatorURL:      coordMock.URL,
		ScaleUpP99Threshold: 50 * time.Millisecond,
		ScaleDownP99Thresh:  15 * time.Millisecond,
		ScaleUpConsecutive:  2,
		ScaleDownCooldown:   2 * time.Minute,
		MinShards:           2,
		MaxShards:           3,
		Provisioner:         prov,
		NowFunc:             func() time.Time { return now },
	})

	// 1st high-latency eval -> 1/2 consecutive, no scale yet
	d1, err := scaler.EvaluateOnce(context.Background())
	if err != nil || d1.Action != ActionNone {
		t.Fatalf("expected ActionNone on 1st high sample, got %+v, err=%v", d1, err)
	}

	// 2nd high-latency eval -> triggers scale_up to shard-3 + rebalance
	mu.Lock()
	totalSamples += 100
	mu.Unlock()
	d2, err := scaler.EvaluateOnce(context.Background())
	if err != nil || d2.Action != ActionScaleUp || d2.TargetShardID != "shard-3" || !rebalanced {
		t.Fatalf("expected scale_up shard-3 + rebalance, got %+v, rebalanced=%v, err=%v", d2, rebalanced, err)
	}

	// Switch to low latency -> cooldown hasn't elapsed yet -> no scale_down
	mu.Lock()
	highLat = false
	totalSamples += 100
	mu.Unlock()
	d3, _ := scaler.EvaluateOnce(context.Background())
	if d3.Action != ActionNone {
		t.Fatalf("expected cooldown to suppress immediate scale-down, got %+v", d3)
	}

	// Advance clock past 2m cooldown -> scales down shard-3
	now = now.Add(3 * time.Minute)
	mu.Lock()
	totalSamples += 100
	mu.Unlock()
	d4, err := scaler.EvaluateOnce(context.Background())
	if err != nil || d4.Action != ActionScaleDown || d4.TargetShardID != "shard-3" {
		t.Fatalf("expected scale_down shard-3 after cooldown, got %+v, err=%v", d4, err)
	}
}
