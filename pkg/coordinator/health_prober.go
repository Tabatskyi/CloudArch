package coordinator

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"
)

// StartHealthProber launches a background goroutine that periodically probes
// registered shards' /healthz endpoints and marks unreachable shards unhealthy.
func (server *Server) StartHealthProber(ctx context.Context) {
	interval := server.cfg.ProbeInterval
	if interval <= 0 {
		interval = 5 * time.Second
	}
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				server.probeShardsOnce(ctx)
			}
		}
	}()
}

// probeShardsOnce checks /healthz on all registered shards with an HTTPAddress.
func (server *Server) probeShardsOnce(ctx context.Context) {
	threshold := server.cfg.FailureThreshold
	if threshold <= 0 {
		threshold = 3
	}
	timeout := server.cfg.ProbeTimeout
	if timeout <= 0 {
		timeout = 2 * time.Second
	}

	type target struct {
		key       string
		shardID   string
		replicaID string
		httpAddr  string
		status    string
	}

	server.mu.RLock()
	targets := make([]target, 0, len(server.shards))
	for k, info := range server.shards {
		if info.HTTPAddress == "" {
			continue
		}
		targets = append(targets, target{
			key:       k,
			shardID:   info.ShardID,
			replicaID: info.ReplicaID,
			httpAddr:  info.HTTPAddress,
			status:    info.Status,
		})
	}
	server.mu.RUnlock()

	for _, t := range targets {
		probeURL := t.httpAddr
		if !strings.HasPrefix(probeURL, "http://") && !strings.HasPrefix(probeURL, "https://") {
			probeURL = "http://" + probeURL
		}
		probeURL = strings.TrimRight(probeURL, "/") + "/healthz"

		probeCtx, cancel := context.WithTimeout(ctx, timeout)
		req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, probeURL, nil)
		var healthy bool
		if err == nil {
			resp, doErr := server.httpClient.Do(req)
			if doErr == nil {
				healthy = resp.StatusCode == http.StatusOK
				_ = resp.Body.Close()
			}
		}
		cancel()

		server.mu.Lock()
		info, exists := server.shards[t.key]
		if !exists {
			server.mu.Unlock()
			continue
		}
		if healthy {
			server.probeFailures[t.key] = 0
			if info.Status != "active" {
				info.Status = "active"
				server.shards[t.key] = info
				server.ring.SetMemberStatus(t.shardID, t.replicaID, "active")
				server.updateShardHealthGaugesLocked()
				if server.logger != nil {
					server.logger.Info("shard_recovered", "shard_id", t.shardID, "replica_id", t.replicaID, "http_addr", t.httpAddr)
				}
			}
		} else {
			server.probeFailures[t.key]++
			if server.probeFailures[t.key] >= threshold && info.Status != "unhealthy" {
				info.Status = "unhealthy"
				server.shards[t.key] = info
				server.ring.SetMemberStatus(t.shardID, t.replicaID, "unhealthy")
				server.updateShardHealthGaugesLocked()
				if server.logger != nil {
					server.logger.Warn("shard_marked_unhealthy", "shard_id", t.shardID, "replica_id", t.replicaID, "failures", server.probeFailures[t.key], "probe_url", fmt.Sprintf("%s", probeURL))
				}
			}
		}
		server.mu.Unlock()
	}
}
