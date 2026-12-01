package coordinator

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vasenka88/cloudarch/pkg/api"
)

func TestHealthProber_DetectsFailureAndRecovery(t *testing.T) {
	var healthy atomic.Bool
	healthy.Store(true)

	shard1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			if healthy.Load() {
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer shard1.Close()

	shard2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer shard2.Close()

	coord := NewServer(Config{
		FailureThreshold: 3,
		ProbeTimeout:     time.Second,
	})
	coord.SetQuorum(2, 2)

	// Register 2 replicas in shard-1
	for _, reg := range []api.ShardRegistration{
		{
			ShardID:     "shard-1",
			ReplicaID:   "rep-1",
			Role:        "leader",
			GRPCAddress: "127.0.0.1:19091",
			HTTPAddress: strings.TrimPrefix(shard1.URL, "http://"),
		},
		{
			ShardID:     "shard-1",
			ReplicaID:   "rep-2",
			Role:        "follower",
			GRPCAddress: "127.0.0.1:19092",
			HTTPAddress: strings.TrimPrefix(shard2.URL, "http://"),
		},
	} {
		b, _ := json.Marshal(reg)
		req := httptest.NewRequest(http.MethodPost, "/internal/v1/shards", bytes.NewReader(b))
		rec := httptest.NewRecorder()
		coord.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("registration failed: %d", rec.Code)
		}
	}

	// Simulate shard1 going down
	healthy.Store(false)
	ctx := context.Background()
	coord.probeShardsOnce(ctx)
	coord.probeShardsOnce(ctx)

	// Still active after 2 failures (< threshold 3)
	grp, _ := coord.Ring().GetReplicaGroup("k1")
	if len(grp.HealthyMembers()) != 2 {
		t.Fatalf("expected 2 healthy members before threshold, got %d", len(grp.HealthyMembers()))
	}

	// 3rd failure marks rep-1 unhealthy
	coord.probeShardsOnce(ctx)
	grp, _ = coord.Ring().GetReplicaGroup("k1")
	if len(grp.HealthyMembers()) != 1 {
		t.Fatalf("expected 1 healthy member after 3 failures, got %d", len(grp.HealthyMembers()))
	}
	if grp.HealthyLeader() != nil {
		t.Fatal("expected HealthyLeader() to be nil when leader is unhealthy")
	}

	// Recover shard1
	healthy.Store(true)
	coord.probeShardsOnce(ctx)
	grp, _ = coord.Ring().GetReplicaGroup("k1")
	if len(grp.HealthyMembers()) != 2 || grp.HealthyLeader() == nil {
		t.Fatal("expected shard1 to recover to active after /healthz returns 200")
	}
}
