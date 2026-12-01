package opsagent

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/vasenka88/cloudarch/pkg/api"
	"github.com/vasenka88/cloudarch/pkg/autoscaler"
	"github.com/vasenka88/cloudarch/pkg/observability"
)

// ActionType defines the bounded set of actions an Ops Agent may propose.
type ActionType string

const (
	ActionScaleUp   ActionType = "scale_up"
	ActionScaleDown ActionType = "scale_down"
	ActionRebalance ActionType = "rebalance"
	ActionNoop      ActionType = "noop"
)

// ProposalStatus tracks the human approval lifecycle of an Ops Agent proposal.
type ProposalStatus string

const (
	StatusPendingApproval ProposalStatus = "pending_approval"
	StatusApproved        ProposalStatus = "approved"
	StatusRejected        ProposalStatus = "rejected"
	StatusExecuted        ProposalStatus = "executed"
	StatusFailed          ProposalStatus = "failed"
)

// MetricsSnapshot captures observed SLIs and shard balance used for diagnosis.
type MetricsSnapshot struct {
	P99LatencyMs   float64        `json:"p99LatencyMs"`
	ErrorRatePct   float64        `json:"errorRatePct"`
	ActiveGroups   int            `json:"activeGroups"`
	UnhealthyNodes int            `json:"unhealthyNodes"`
	ShardKeys      map[string]int `json:"shardKeys,omitempty"`
	SkewRatio      float64        `json:"skewRatio"`
	FiringAlerts   []string       `json:"firingAlerts,omitempty"`
}

// Proposal represents a reasoned remediation recommendation awaiting human approval.
type Proposal struct {
	ID            string          `json:"id"`
	Action        ActionType      `json:"action"`
	TargetShardID string          `json:"targetShardId,omitempty"`
	Reason        string          `json:"reason"`
	Snapshot      MetricsSnapshot `json:"snapshot"`
	Status        ProposalStatus  `json:"status"`
	CreatedAt     time.Time       `json:"createdAt"`
	DecidedAt     *time.Time      `json:"decidedAt,omitempty"`
	DecidedBy     string          `json:"decidedBy,omitempty"`
	ExecutionNote string          `json:"executionNote,omitempty"`
}

// ActionExecutor performs an approved proposal against the cluster.
type ActionExecutor interface {
	ExecuteProposal(ctx context.Context, p Proposal) (string, error)
}

// Config configures the Ops Agent.
type Config struct {
	CoordinatorURL  string
	AlertmanagerURL string
	P99ScaleUpMs    float64
	P99ScaleDownMs  float64
	SkewThreshold   float64
	MinShards       int
	MaxShards       int
	Executor        ActionExecutor
	HTTPClient      *http.Client
	Logger          *slog.Logger
}

// Agent evaluates metrics and alerts and manages human-approved remediation proposals.
type Agent struct {
	cfg       Config
	mu        sync.Mutex
	proposals map[string]Proposal
	order     []string
	seq       int
}

// NewAgent constructs an Ops Agent.
func NewAgent(cfg Config) *Agent {
	if cfg.CoordinatorURL == "" {
		cfg.CoordinatorURL = "http://localhost:8080"
	}
	cfg.CoordinatorURL = strings.TrimRight(cfg.CoordinatorURL, "/")
	cfg.AlertmanagerURL = strings.TrimRight(cfg.AlertmanagerURL, "/")
	if cfg.P99ScaleUpMs <= 0 {
		cfg.P99ScaleUpMs = 50.0
	}
	if cfg.P99ScaleDownMs <= 0 {
		cfg.P99ScaleDownMs = 15.0
	}
	if cfg.SkewThreshold <= 0 {
		cfg.SkewThreshold = 0.25
	}
	if cfg.MinShards <= 0 {
		cfg.MinShards = 2
	}
	if cfg.MaxShards <= 0 {
		cfg.MaxShards = 4
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 5 * time.Second}
	}
	if cfg.Logger == nil {
		cfg.Logger = observability.NewJSONLogger("ops-agent", os.Stdout)
	}
	if cfg.Executor == nil {
		cfg.Executor = &CoordinatorExecutor{
			CoordinatorURL: cfg.CoordinatorURL,
			HTTPClient:     cfg.HTTPClient,
		}
	}
	return &Agent{
		cfg:       cfg,
		proposals: make(map[string]Proposal),
	}
}

// Analyze scrapes coordinator/shard metrics and optional Alertmanager alerts,
// producing a Proposal in pending_approval state (for actionable recommendations).
func (a *Agent) Analyze(ctx context.Context) (Proposal, error) {
	metricsText, err := a.fetchText(ctx, a.cfg.CoordinatorURL+"/metrics")
	if err != nil {
		return Proposal{}, fmt.Errorf("scrape coordinator metrics: %w", err)
	}
	shardsRaw, err := a.fetchText(ctx, a.cfg.CoordinatorURL+"/internal/v1/shards")
	if err != nil {
		return Proposal{}, fmt.Errorf("fetch shards: %w", err)
	}
	var shards []api.ShardInfo
	if err := json.Unmarshal([]byte(shardsRaw), &shards); err != nil {
		return Proposal{}, fmt.Errorf("parse shards: %w", err)
	}

	buckets := autoscaler.ParseHistogramBuckets(metricsText, "kv_http_request_duration_seconds_bucket")
	p99Sec, _ := autoscaler.ComputeHistogramQuantile(buckets, 0.99)
	p99Ms := p99Sec * 1000.0

	totalReqs := sumPromMetric(metricsText, "kv_http_requests_total")
	totalErrs := sumPromMetric(metricsText, "kv_http_errors_total")
	errPct := 0.0
	if totalReqs > 0 {
		errPct = (totalErrs / totalReqs) * 100.0
	}
	unhealthy := int(sumPromMetric(metricsText, "kv_cluster_shards_unhealthy"))

	groups := make(map[string]bool)
	shardKeys := make(map[string]int)
	for _, s := range shards {
		if s.Status != "unhealthy" {
			groups[s.ShardID] = true
			if s.Role == "leader" && s.HTTPAddress != "" {
				if shardMetrics, mErr := a.fetchText(ctx, normalizeHTTP(s.HTTPAddress)+"/metrics"); mErr == nil {
					keys := int(sumPromMetric(shardMetrics, "kv_shard_keys_total"))
					shardKeys[s.ShardID] = keys
				}
			}
		}
	}

	skew := computeSkewRatio(shardKeys)
	var firingAlerts []string
	if a.cfg.AlertmanagerURL != "" {
		firingAlerts = a.fetchFiringAlerts(ctx)
	}

	snap := MetricsSnapshot{
		P99LatencyMs:   p99Ms,
		ErrorRatePct:   errPct,
		ActiveGroups:   len(groups),
		UnhealthyNodes: unhealthy,
		ShardKeys:      shardKeys,
		SkewRatio:      skew,
		FiringAlerts:   firingAlerts,
	}

	action, targetShard, reason := a.diagnose(snap, groups)

	a.mu.Lock()
	defer a.mu.Unlock()
	a.seq++
	id := fmt.Sprintf("prop-%04d", a.seq)
	status := StatusPendingApproval
	if action == ActionNoop {
		status = StatusExecuted
	}

	prop := Proposal{
		ID:            id,
		Action:        action,
		TargetShardID: targetShard,
		Reason:        reason,
		Snapshot:      snap,
		Status:        status,
		CreatedAt:     time.Now().UTC(),
	}
	a.proposals[id] = prop
	a.order = append(a.order, id)

	a.cfg.Logger.Info("ops_proposal_created",
		"proposal_id", prop.ID,
		"action", prop.Action,
		"status", prop.Status,
		"p99_ms", prop.Snapshot.P99LatencyMs,
		"skew", prop.Snapshot.SkewRatio,
		"reason", prop.Reason,
	)
	return prop, nil
}

func (a *Agent) diagnose(snap MetricsSnapshot, groups map[string]bool) (ActionType, string, string) {
	hasHighP99Alert := false
	for _, al := range snap.FiringAlerts {
		if al == "HighP99Latency" {
			hasHighP99Alert = true
		}
	}

	if (snap.P99LatencyMs > a.cfg.P99ScaleUpMs || hasHighP99Alert) && snap.ActiveGroups < a.cfg.MaxShards {
		nextID := fmt.Sprintf("shard-%d", snap.ActiveGroups+1)
		return ActionScaleUp, nextID, fmt.Sprintf(
			"Coordinator p99 latency (%.2fms) exceeded %.2fms SLO threshold with %d/%d shard groups active; recommend scaling out %s and rebalancing.",
			snap.P99LatencyMs, a.cfg.P99ScaleUpMs, snap.ActiveGroups, a.cfg.MaxShards, nextID,
		)
	}

	if len(snap.ShardKeys) >= 2 && snap.SkewRatio > a.cfg.SkewThreshold {
		return ActionRebalance, "", fmt.Sprintf(
			"Shard key skew ratio %.2f exceeds threshold %.2f across active shards (%v); recommend running consistent-hash rebalancing.",
			snap.SkewRatio, a.cfg.SkewThreshold, snap.ShardKeys,
		)
	}

	if snap.P99LatencyMs > 0 && snap.P99LatencyMs < a.cfg.P99ScaleDownMs && snap.ActiveGroups > a.cfg.MinShards && snap.ErrorRatePct < 0.1 {
		names := make([]string, 0, len(groups))
		for g := range groups {
			names = append(names, g)
		}
		sort.Strings(names)
		target := names[len(names)-1]
		return ActionScaleDown, target, fmt.Sprintf(
			"Coordinator p99 latency (%.2fms) is well below %.2fms with %d active shard groups (min %d); recommend draining and removing %s.",
			snap.P99LatencyMs, a.cfg.P99ScaleDownMs, snap.ActiveGroups, a.cfg.MinShards, target,
		)
	}

	return ActionNoop, "", fmt.Sprintf(
		"Cluster nominal: p99=%.2fms, active_groups=%d, unhealthy_nodes=%d, skew=%.2f.",
		snap.P99LatencyMs, snap.ActiveGroups, snap.UnhealthyNodes, snap.SkewRatio,
	)
}

// ListProposals returns all recorded proposals in creation order.
func (a *Agent) ListProposals() []Proposal {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]Proposal, 0, len(a.order))
	for _, id := range a.order {
		out = append(out, a.proposals[id])
	}
	return out
}

// Approve transitions a pending proposal to approved and runs the executor.
func (a *Agent) Approve(ctx context.Context, id, operator string) (Proposal, error) {
	a.mu.Lock()
	prop, ok := a.proposals[id]
	if !ok {
		a.mu.Unlock()
		return Proposal{}, fmt.Errorf("proposal %s not found", id)
	}
	if prop.Status != StatusPendingApproval {
		a.mu.Unlock()
		return prop, fmt.Errorf("proposal %s is %s, not pending_approval", id, prop.Status)
	}
	now := time.Now().UTC()
	prop.Status = StatusApproved
	prop.DecidedAt = &now
	if operator == "" {
		operator = "human-operator"
	}
	prop.DecidedBy = operator
	a.proposals[id] = prop
	a.mu.Unlock()

	note, execErr := a.cfg.Executor.ExecuteProposal(ctx, prop)

	a.mu.Lock()
	defer a.mu.Unlock()
	if execErr != nil {
		prop.Status = StatusFailed
		prop.ExecutionNote = execErr.Error()
	} else {
		prop.Status = StatusExecuted
		prop.ExecutionNote = note
	}
	a.proposals[id] = prop
	a.cfg.Logger.Info("ops_proposal_decided", "proposal_id", id, "status", prop.Status, "operator", operator, "note", prop.ExecutionNote)
	return prop, execErr
}

// Reject marks a pending proposal as rejected without executing it.
func (a *Agent) Reject(id, operator, reason string) (Proposal, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	prop, ok := a.proposals[id]
	if !ok {
		return Proposal{}, fmt.Errorf("proposal %s not found", id)
	}
	if prop.Status != StatusPendingApproval {
		return prop, fmt.Errorf("proposal %s is %s, not pending_approval", id, prop.Status)
	}
	now := time.Now().UTC()
	prop.Status = StatusRejected
	prop.DecidedAt = &now
	if operator == "" {
		operator = "human-operator"
	}
	prop.DecidedBy = operator
	if reason != "" {
		prop.ExecutionNote = "rejected: " + reason
	}
	a.proposals[id] = prop
	a.cfg.Logger.Info("ops_proposal_rejected", "proposal_id", id, "operator", operator, "reason", reason)
	return prop, nil
}

// HTTPHandler exposes the Ops Agent review and human approval API.
func (a *Agent) HTTPHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok", "service": "ops-agent"})
	})
	mux.HandleFunc("/api/v1/ops/analyze", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		prop, err := a.Analyze(r.Context())
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, prop)
	})
	mux.HandleFunc("/api/v1/ops/proposals", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		writeJSON(w, http.StatusOK, a.ListProposals())
	})
	mux.HandleFunc("/api/v1/ops/proposals/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		rest := strings.TrimPrefix(r.URL.Path, "/api/v1/ops/proposals/")
		parts := strings.Split(strings.Trim(rest, "/"), "/")
		if len(parts) != 2 {
			http.Error(w, "invalid proposal path", http.StatusBadRequest)
			return
		}
		id, verb := parts[0], parts[1]
		var body struct {
			Operator string `json:"operator"`
			Reason   string `json:"reason"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)

		switch verb {
		case "approve":
			prop, err := a.Approve(r.Context(), id, body.Operator)
			if err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error(), "proposal": prop})
				return
			}
			writeJSON(w, http.StatusOK, prop)
		case "reject":
			prop, err := a.Reject(id, body.Operator, body.Reason)
			if err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			writeJSON(w, http.StatusOK, prop)
		default:
			http.Error(w, "unknown action", http.StatusNotFound)
		}
	})
	return mux
}

// CoordinatorExecutor executes approved rebalance/scale-down proposals via coordinator HTTP API
// and delegates scale-up provisioning if a ShardProvisioner is wired.
type CoordinatorExecutor struct {
	CoordinatorURL string
	HTTPClient     *http.Client
	Provisioner    autoscaler.ShardProvisioner
}

// ExecuteProposal executes an approved proposal action.
func (e *CoordinatorExecutor) ExecuteProposal(ctx context.Context, p Proposal) (string, error) {
	client := e.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	switch p.Action {
	case ActionRebalance:
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.CoordinatorURL+"/internal/v1/rebalance", bytes.NewReader(nil))
		if err != nil {
			return "", err
		}
		resp, err := client.Do(req)
		if err != nil {
			return "", err
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusOK {
			return "", fmt.Errorf("rebalance HTTP %d: %s", resp.StatusCode, string(b))
		}
		return "rebalance completed: " + strings.TrimSpace(string(b)), nil

	case ActionScaleUp:
		if e.Provisioner == nil {
			return "", fmt.Errorf("no shard provisioner configured for scale_up")
		}
		if err := e.Provisioner.ProvisionShardGroup(ctx, p.TargetShardID); err != nil {
			return "", err
		}
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, e.CoordinatorURL+"/internal/v1/rebalance", nil)
		resp, err := client.Do(req)
		if err == nil {
			_ = resp.Body.Close()
		}
		return fmt.Sprintf("provisioned %s and triggered rebalance", p.TargetShardID), nil

	case ActionScaleDown:
		req, err := http.NewRequestWithContext(ctx, http.MethodDelete, e.CoordinatorURL+"/internal/v1/shards/"+p.TargetShardID, nil)
		if err != nil {
			return "", err
		}
		resp, err := client.Do(req)
		if err != nil {
			return "", err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return "", fmt.Errorf("drain %s HTTP %d", p.TargetShardID, resp.StatusCode)
		}
		if e.Provisioner != nil {
			_ = e.Provisioner.DecommissionShardGroup(ctx, p.TargetShardID)
		}
		return fmt.Sprintf("drained and removed %s", p.TargetShardID), nil

	default:
		return "no-op", nil
	}
}

func (a *Agent) fetchText(ctx context.Context, url string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return "", err
	}
	resp, err := a.cfg.HTTPClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("HTTP %d from %s", resp.StatusCode, url)
	}
	b, err := io.ReadAll(resp.Body)
	return string(b), err
}

func (a *Agent) fetchFiringAlerts(ctx context.Context) []string {
	raw, err := a.fetchText(ctx, a.cfg.AlertmanagerURL+"/api/v2/alerts?active=true")
	if err != nil {
		return nil
	}
	var alerts []struct {
		Labels map[string]string `json:"labels"`
	}
	if err := json.Unmarshal([]byte(raw), &alerts); err != nil {
		return nil
	}
	var names []string
	for _, al := range alerts {
		if n := al.Labels["alertname"]; n != "" {
			names = append(names, n)
		}
	}
	return names
}

func sumPromMetric(metricsText, prefix string) float64 {
	total := 0.0
	for _, line := range strings.Split(metricsText, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if strings.HasPrefix(line, prefix+"{") || strings.HasPrefix(line, prefix+" ") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				if v, err := strconv.ParseFloat(fields[len(fields)-1], 64); err == nil {
					total += v
				}
			}
		}
	}
	return total
}

func computeSkewRatio(shardKeys map[string]int) float64 {
	if len(shardKeys) < 2 {
		return 0
	}
	minK, maxK, sum := -1, 0, 0
	for _, c := range shardKeys {
		if minK == -1 || c < minK {
			minK = c
		}
		if c > maxK {
			maxK = c
		}
		sum += c
	}
	if sum == 0 {
		return 0
	}
	avg := float64(sum) / float64(len(shardKeys))
	return float64(maxK-minK) / avg
}

func normalizeHTTP(addr string) string {
	addr = strings.TrimRight(addr, "/")
	if !strings.HasPrefix(addr, "http://") && !strings.HasPrefix(addr, "https://") {
		addr = "http://" + addr
	}
	return addr
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
