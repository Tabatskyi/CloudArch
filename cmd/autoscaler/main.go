package main

import (
	"context"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/vasenka88/cloudarch/pkg/autoscaler"
	"github.com/vasenka88/cloudarch/pkg/observability"
	"github.com/vasenka88/cloudarch/pkg/shard"
)

type localShardGroup struct {
	server *shard.Server
	http   *http.Server
}

// localProvisioner spawns in-process shard groups for local/demo autoscaling.
type localProvisioner struct {
	coordURL string
	mu       sync.Mutex
	groups   map[string]*localShardGroup
}

func (p *localProvisioner) ProvisionShardGroup(ctx context.Context, shardID string) error {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	httpAddr := ln.Addr().String()

	srv := shard.NewServer(shard.Config{
		ShardID:        shardID,
		ReplicaID:      shardID + "-r1",
		Role:           "leader",
		ListenAddr:     httpAddr,
		AdvertiseAddr:  httpAddr,
		GRPCListenAddr: "127.0.0.1:0",
		CoordinatorURL: p.coordURL,
	})
	if err := srv.StartGRPC(); err != nil {
		_ = ln.Close()
		return err
	}

	httpSrv := &http.Server{Handler: srv}
	go func() {
		_ = httpSrv.Serve(ln)
	}()

	if err := srv.RegisterWithCoordinator(ctx); err != nil {
		_ = httpSrv.Close()
		_ = srv.Stop(ctx)
		return fmt.Errorf("register %s: %w", shardID, err)
	}

	p.mu.Lock()
	p.groups[shardID] = &localShardGroup{server: srv, http: httpSrv}
	p.mu.Unlock()
	return nil
}

func (p *localProvisioner) DecommissionShardGroup(ctx context.Context, shardID string) error {
	p.mu.Lock()
	g, ok := p.groups[shardID]
	delete(p.groups, shardID)
	p.mu.Unlock()
	if !ok {
		return nil
	}
	_ = g.http.Shutdown(ctx)
	return g.server.Stop(ctx)
}

func main() {
	var (
		coordURL     = flag.String("coordinator", envOr("COORDINATOR_URL", "http://localhost:8080"), "Coordinator base URL")
		scaleUpMs    = flag.Int("scale-up-p99-ms", 50, "p99 latency threshold (ms) to trigger scale-up")
		scaleDownMs  = flag.Int("scale-down-p99-ms", 15, "p99 latency threshold (ms) to allow scale-down")
		cooldown     = flag.Duration("cooldown", 2*time.Minute, "Sustained low-latency cooldown before scale-down")
		evalInterval = flag.Duration("interval", 10*time.Second, "Evaluation interval")
		minShards    = flag.Int("min-shards", 2, "Minimum shard groups")
		maxShards    = flag.Int("max-shards", 4, "Maximum shard groups")
	)
	flag.Parse()

	logger := observability.NewJSONLogger("autoscaler", os.Stdout)
	prov := &localProvisioner{
		coordURL: *coordURL,
		groups:   make(map[string]*localShardGroup),
	}

	scaler := autoscaler.New(autoscaler.Config{
		CoordinatorURL:      *coordURL,
		ScaleUpP99Threshold: time.Duration(*scaleUpMs) * time.Millisecond,
		ScaleDownP99Thresh:  time.Duration(*scaleDownMs) * time.Millisecond,
		ScaleDownCooldown:   *cooldown,
		EvalInterval:        *evalInterval,
		MinShards:           *minShards,
		MaxShards:           *maxShards,
		Provisioner:         prov,
		Logger:              logger,
	})

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	logger.Info("autoscaler_started",
		"coordinator", *coordURL,
		"scale_up_p99_ms", *scaleUpMs,
		"scale_down_p99_ms", *scaleDownMs,
		"cooldown", cooldown.String(),
		"min_shards", *minShards,
		"max_shards", *maxShards,
	)
	scaler.Run(ctx)
}

func envOr(k, fallback string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return fallback
}
