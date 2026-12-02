package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/vasenka88/cloudarch/pkg/shard"
	"github.com/vasenka88/cloudarch/pkg/storage"
)

func main() {
	var (
		shardID       = flag.String("id", envOr("SHARD_ID", "shard-1"), "Unique Shard ID (replica group)")
		replicaID     = flag.String("replica-id", envOr("REPLICA_ID", ""), "Unique Replica ID within group")
		role          = flag.String("role", envOr("SHARD_ROLE", "leader"), "Role: leader or follower")
		port          = flag.Int("port", 8081, "HTTP Port to listen on")
		advertiseAddr = flag.String("advertise", envOr("SHARD_ADVERTISE", ""), "HTTP address advertised to coordinator")
		grpcPort      = flag.Int("grpc-port", 9091, "gRPC Port to listen on")
		grpcAdvertise = flag.String("grpc-advertise", envOr("GRPC_ADVERTISE", ""), "gRPC address advertised to coordinator")
		leaderAddr    = flag.String("leader-addr", envOr("LEADER_ADDR", ""), "Leader gRPC address (for followers)")
		peersFlag     = flag.String("peers", envOr("SHARD_PEERS", ""), "Comma-separated peer replica gRPC addresses")
		coordURL      = flag.String("coord", envOr("COORDINATOR_URL", "http://localhost:8080"), "Coordinator endpoint URL")
		dataDir       = flag.String("data-dir", envOr("DATA_DIR", "/tmp/kv-shard-data"), "Directory for persistent storage and WAL")
		vnodes        = flag.Int("vnodes", 200, "Number of virtual nodes in consistent hash ring")
		writeQuorum   = flag.Int("write-quorum", 2, "Write quorum requirement (W)")
		readQuorum    = flag.Int("read-quorum", 2, "Read quorum requirement (R)")
	)
	flag.Parse()

	if *advertiseAddr == "" {
		*advertiseAddr = fmt.Sprintf("localhost:%d", *port)
	}
	if *grpcAdvertise == "" {
		*grpcAdvertise = fmt.Sprintf("localhost:%d", *grpcPort)
	}

	var peers []string
	if *peersFlag != "" {
		for _, p := range strings.Split(*peersFlag, ",") {
			p = strings.TrimSpace(p)
			if p != "" {
				peers = append(peers, p)
			}
		}
	}

	listenAddr := fmt.Sprintf("0.0.0.0:%d", *port)
	grpcListenAddr := fmt.Sprintf("0.0.0.0:%d", *grpcPort)

	rid := *replicaID
	if rid == "" {
		rid = *shardID
	}

	nodeDataDir := filepath.Join(*dataDir, rid)
	if err := os.MkdirAll(nodeDataDir, 0755); err != nil {
		log.Fatalf("[shard:%s] failed creating data-dir %s: %v", rid, nodeDataDir, err)
	}

	cfg := shard.Config{
		ShardID:           *shardID,
		ReplicaID:         rid,
		Role:              *role,
		ListenAddr:        listenAddr,
		AdvertiseAddr:     *advertiseAddr,
		GRPCListenAddr:    grpcListenAddr,
		GRPCAdvertiseAddr: *grpcAdvertise,
		LeaderAddr:        *leaderAddr,
		Peers:             peers,
		CoordinatorURL:    *coordURL,
		DataDir:           nodeDataDir,
		VirtualNodes:      *vnodes,
		WriteQuorum:       *writeQuorum,
		ReadQuorum:        *readQuorum,
	}

	server := shard.NewServer(cfg)

	walPath := filepath.Join(nodeDataDir, rid+".wal")
	wal, err := storage.OpenWAL(walPath)
	if err != nil {
		log.Fatalf("[shard:%s] failed opening WAL %s: %v", rid, walPath, err)
	}
	server.SetWAL(wal)

	if *role == "leader" {
		rs := shard.NewReplicationServer(rid, server.Engine(), wal)
		server.SetReplicationServer(rs)

		qc := shard.NewQuorumCoordinator(rid, wal, server.Engine(), rs, *writeQuorum, 2*time.Second)
		for _, p := range peers {
			if err := qc.AddPeer(p); err != nil {
				log.Printf("[shard:%s] warning: failed dialing peer %s: %v", rid, p, err)
			}
		}
		server.SetQuorumCoordinator(qc)
	} else {
		// Followers still expose ReplicationService for AppendEntries from leader
		rs := shard.NewReplicationServer(rid, server.Engine(), wal)
		server.SetReplicationServer(rs)
	}

	if err := server.StartGRPC(); err != nil {
		log.Fatalf("[shard:%s] failed starting gRPC on %s: %v", rid, grpcListenAddr, err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if *role == "follower" && *leaderAddr != "" {
		metaPath := filepath.Join(nodeDataDir, rid+".watermark.meta")
		rc := shard.NewReplicationClient(rid, *leaderAddr, metaPath, server.Engine(), wal)
		server.SetReplicationClient(rc)
		go func() {
			for {
				if err := rc.Connect(ctx); err != nil {
					log.Printf("[shard:%s] waiting for leader %s: %v", rid, *leaderAddr, err)
					select {
					case <-ctx.Done():
						return
					case <-time.After(1 * time.Second):
						continue
					}
				}
				if _, err := rc.SyncCatchUp(ctx); err != nil {
					log.Printf("[shard:%s] catch-up sync warning: %v", rid, err)
				}
				rc.StartStreaming(ctx)
				return
			}
		}()
	}

	// Launch background registration with coordinator
	server.StartBootstrapLoop(ctx)

	// Graceful shutdown handling
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)

	go func() {
		log.Printf("[shard:%s] HTTP listening on %s (gRPC %s, advertising %s / %s)", rid, listenAddr, grpcListenAddr, *advertiseAddr, *grpcAdvertise)
		if err := server.Start(); err != nil {
			log.Printf("[shard:%s] server stopped: %v", rid, err)
		}
	}()

	<-sigChan
	log.Printf("[shard:%s] shutting down gracefully...", rid)
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	_ = server.Stop(shutdownCtx)
}

func envOr(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}
