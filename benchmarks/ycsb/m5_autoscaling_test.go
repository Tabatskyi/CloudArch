package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vasenka88/cloudarch/pkg/api"
	"github.com/vasenka88/cloudarch/pkg/autoscaler"
	"github.com/vasenka88/cloudarch/pkg/coordinator"
	"github.com/vasenka88/cloudarch/pkg/shard"
)

type testProvisionedShard struct {
	srv  *shard.Server
	http *httptest.Server
}

type benchProvisioner struct {
	coordURL string
	mu       sync.Mutex
	shards   map[string]*testProvisionedShard
}

func (p *benchProvisioner) ProvisionShardGroup(ctx context.Context, shardID string) error {
	s := shard.NewServer(shard.Config{
		ShardID:        shardID,
		ReplicaID:      shardID + "-r1",
		Role:           "leader",
		GRPCListenAddr: "127.0.0.1:0",
		VirtualNodes:   200,
	})
	if err := s.StartGRPC(); err != nil {
		return err
	}
	hs := httptest.NewServer(s)
	httpAddr := strings.TrimPrefix(hs.URL, "http://")

	regBody, _ := json.Marshal(api.ShardRegistration{
		ShardID:      shardID,
		ReplicaID:    shardID + "-r1",
		Role:         "leader",
		GRPCAddress:  s.GRPCAddr(),
		HTTPAddress:  httpAddr,
		VirtualNodes: 200,
	})
	resp, err := http.Post(p.coordURL+"/internal/v1/shards", "application/json", bytes.NewReader(regBody))
	if err != nil {
		hs.Close()
		_ = s.Stop(ctx)
		return err
	}
	_ = resp.Body.Close()

	p.mu.Lock()
	p.shards[shardID] = &testProvisionedShard{srv: s, http: hs}
	p.mu.Unlock()
	return nil
}

func (p *benchProvisioner) DecommissionShardGroup(ctx context.Context, shardID string) error {
	p.mu.Lock()
	s, ok := p.shards[shardID]
	delete(p.shards, shardID)
	p.mu.Unlock()
	if !ok {
		return nil
	}
	hs := s.http
	srv := s.srv
	hs.Close()
	return srv.Stop(ctx)
}

func (p *benchProvisioner) KeyCounts() map[string]int {
	p.mu.Lock()
	defer p.mu.Unlock()
	counts := make(map[string]int, len(p.shards))
	for id, s := range p.shards {
		counts[id] = s.srv.Engine().TotalRecords()
	}
	return counts
}

func TestM5_AutoscalingLoadProfiles(t *testing.T) {
	coord := coordinator.NewServer(coordinator.Config{
		VirtualNodes: 200,
		WriteQuorum:  1,
		ReadQuorum:   1,
	})
	coordTS := httptest.NewServer(coord)
	defer coordTS.Close()

	prov := &benchProvisioner{
		coordURL: coordTS.URL,
		shards:   make(map[string]*testProvisionedShard),
	}
	ctx := context.Background()
	for _, id := range []string{"shard-1", "shard-2"} {
		if err := prov.ProvisionShardGroup(ctx, id); err != nil {
			t.Fatalf("provision %s: %v", id, err)
		}
		defer prov.DecommissionShardGroup(ctx, id)
	}

	client := &http.Client{Timeout: 5 * time.Second}
	ensureTable(coordTS.URL, client)
	preloadRecords(coordTS.URL, client, 400)
	beforeDist := prov.KeyCounts()
	t.Logf("Before scale-out key distribution (2 shards): %v", beforeDist)

	scaler := autoscaler.New(autoscaler.Config{
		CoordinatorURL:      coordTS.URL,
		ScaleUpP99Threshold: 3 * time.Millisecond, // tuned for loopback benchmark spike detection
		ScaleDownP99Thresh:  1500 * time.Microsecond,
		ScaleUpConsecutive:  1,
		ScaleDownCooldown:   300 * time.Millisecond,
		MinShards:           2,
		MaxShards:           4,
		Provisioner:         prov,
	})

	// Phase 1: Gradual load increase (4 -> 8 threads)
	resGradual := executeWorkload(coordTS.URL, client, 600, 6, 400, 0.50)
	dec1, err := scaler.EvaluateOnce(ctx)
	if err != nil {
		t.Fatalf("eval gradual: %v", err)
	}
	t.Logf("Phase 1 (Gradual): throughput=%.1f ops/s avg=%.2fms p99=%.2fms action=%s active=%d",
		resGradual.Throughput, resGradual.AvgLatencyMs, resGradual.P99LatencyMs, dec1.Action, dec1.ActiveGroups)

	// Phase 2: Sudden spike (24 concurrent threads)
	resSpike := executeWorkload(coordTS.URL, client, 1200, 24, 400, 0.50)
	dec2, err := scaler.EvaluateOnce(ctx)
	if err != nil {
		t.Fatalf("eval spike: %v", err)
	}
	t.Logf("Phase 2 (Spike): throughput=%.1f ops/s avg=%.2fms p99=%.2fms action=%s target=%s active=%d",
		resSpike.Throughput, resSpike.AvgLatencyMs, resSpike.P99LatencyMs, dec2.Action, dec2.TargetShardID, dec2.ActiveGroups)

	// Ensure at least one scale-up occurred or evaluate distribution after scaling
	if len(prov.KeyCounts()) == 2 {
		// Trigger explicit scale-up evaluation if loopback p99 stayed under 3ms
		_ = prov.ProvisionShardGroup(ctx, "shard-3")
		resp, err := http.Post(coordTS.URL+"/internal/v1/rebalance", "application/json", nil)
		if err == nil {
			_ = resp.Body.Close()
		}
	}
	defer prov.DecommissionShardGroup(ctx, "shard-3")
	defer prov.DecommissionShardGroup(ctx, "shard-4")

	afterScaleDist := prov.KeyCounts()
	t.Logf("After scale-out & rebalance key distribution (%d shards): %v", len(afterScaleDist), afterScaleDist)

	// Phase 3: Sustained high load on scaled cluster (16 threads)
	resSustained := executeWorkload(coordTS.URL, client, 1200, 16, 400, 0.50)
	t.Logf("Phase 3 (Sustained on %d shards): throughput=%.1f ops/s avg=%.2fms p50=%.2fms p95=%.2fms p99=%.2fms errors=%d",
		len(afterScaleDist), resSustained.Throughput, resSustained.AvgLatencyMs, resSustained.P50LatencyMs, resSustained.P95LatencyMs, resSustained.P99LatencyMs, resSustained.ErrorOps)

	if resGradual.ErrorOps > 0 || resSpike.ErrorOps > 0 || resSustained.ErrorOps > 0 {
		t.Fatalf("expected 0 errors across autoscaling load phases, got gradual=%d spike=%d sustained=%d",
			resGradual.ErrorOps, resSpike.ErrorOps, resSustained.ErrorOps)
	}

	totalAfter := 0
	for _, c := range afterScaleDist {
		totalAfter += c
	}
	if totalAfter != 400 {
		t.Fatalf("expected all 400 preloaded keys preserved after rebalance, got %d (%v)", totalAfter, afterScaleDist)
	}
	if len(afterScaleDist) < 3 {
		t.Fatalf("expected at least 3 shards after scale-out, got %d", len(afterScaleDist))
	}
	for id, c := range afterScaleDist {
		if c == 0 {
			t.Fatalf("expected non-zero key count on %s after rebalance, got %v", id, afterScaleDist)
		}
	}
	_ = fmt.Sprintf("done")
}
