package autoscaler

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/vasenka88/cloudarch/pkg/api"
	"github.com/vasenka88/cloudarch/pkg/observability"
)

// ShardProvisioner provisions and decommissions shard groups during scaling events.
type ShardProvisioner interface {
	ProvisionShardGroup(ctx context.Context, shardID string) error
	DecommissionShardGroup(ctx context.Context, shardID string) error
}

// Config configures the latency-driven autoscaler.
type Config struct {
	CoordinatorURL      string
	ScaleUpP99Threshold time.Duration
	ScaleDownP99Thresh  time.Duration
	ScaleUpConsecutive  int
	ScaleDownCooldown   time.Duration
	MinShards           int
	MaxShards           int
	EvalInterval        time.Duration
	Provisioner         ShardProvisioner
	HTTPClient          *http.Client
	Logger              *slog.Logger
	NowFunc             func() time.Time
}

// Action represents a scaling decision taken during an evaluation tick.
type Action string

const (
	ActionNone      Action = "none"
	ActionScaleUp   Action = "scale_up"
	ActionScaleDown Action = "scale_down"
)

// Decision records the outcome of a single autoscaler evaluation cycle.
type Decision struct {
	Timestamp     time.Time     `json:"timestamp"`
	P99Latency    time.Duration `json:"p99Latency"`
	ActiveGroups  int           `json:"activeGroups"`
	Action        Action        `json:"action"`
	TargetShardID string        `json:"targetShardId,omitempty"`
	Reason        string        `json:"reason"`
}

// Autoscaler monitors coordinator p99 latency and scales shard groups horizontally.
type Autoscaler struct {
	cfg             Config
	mu              sync.Mutex
	prevBuckets     map[float64]float64
	consecutiveHigh int
	lowSince        time.Time
	nextShardNum    int
	history         []Decision
}

// New creates a latency-based Autoscaler.
func New(cfg Config) *Autoscaler {
	if cfg.CoordinatorURL == "" {
		cfg.CoordinatorURL = "http://localhost:8080"
	}
	cfg.CoordinatorURL = strings.TrimRight(cfg.CoordinatorURL, "/")
	if cfg.ScaleUpP99Threshold <= 0 {
		cfg.ScaleUpP99Threshold = 50 * time.Millisecond
	}
	if cfg.ScaleDownP99Thresh <= 0 {
		cfg.ScaleDownP99Thresh = 15 * time.Millisecond
	}
	if cfg.ScaleUpConsecutive <= 0 {
		cfg.ScaleUpConsecutive = 2
	}
	if cfg.ScaleDownCooldown <= 0 {
		cfg.ScaleDownCooldown = 5 * time.Minute
	}
	if cfg.MinShards <= 0 {
		cfg.MinShards = 2
	}
	if cfg.MaxShards <= 0 {
		cfg.MaxShards = 4
	}
	if cfg.EvalInterval <= 0 {
		cfg.EvalInterval = 10 * time.Second
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 5 * time.Second}
	}
	if cfg.Logger == nil {
		cfg.Logger = observability.NewJSONLogger("autoscaler", os.Stdout)
	}
	if cfg.NowFunc == nil {
		cfg.NowFunc = time.Now
	}
	return &Autoscaler{
		cfg:          cfg,
		prevBuckets:  make(map[float64]float64),
		nextShardNum: cfg.MinShards + 1,
	}
}

// Run starts the periodic evaluation loop until ctx is cancelled.
func (a *Autoscaler) Run(ctx context.Context) {
	ticker := time.NewTicker(a.cfg.EvalInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := a.EvaluateOnce(ctx); err != nil {
				a.cfg.Logger.Warn("autoscaler_eval_error", "error", err.Error())
			}
		}
	}
}

// History returns a copy of recorded scaling decisions.
func (a *Autoscaler) History() []Decision {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]Decision, len(a.history))
	copy(out, a.history)
	return out
}

// EvaluateOnce scrapes coordinator /metrics & /internal/v1/shards and applies scaling rules.
func (a *Autoscaler) EvaluateOnce(ctx context.Context) (Decision, error) {
	metricsText, err := a.fetchText(ctx, a.cfg.CoordinatorURL+"/metrics")
	if err != nil {
		return Decision{}, fmt.Errorf("scrape metrics: %w", err)
	}
	groups, err := a.fetchShardGroups(ctx)
	if err != nil {
		return Decision{}, fmt.Errorf("fetch shard groups: %w", err)
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	now := a.cfg.NowFunc()
	currBuckets := ParseHistogramBuckets(metricsText, "kv_http_request_duration_seconds_bucket")
	deltaBuckets := computeDeltaBuckets(a.prevBuckets, currBuckets)
	a.prevBuckets = currBuckets

	p99Sec, ok := ComputeHistogramQuantile(deltaBuckets, 0.99)
	p99Dur := time.Duration(p99Sec * float64(time.Second))

	decision := Decision{
		Timestamp:    now,
		P99Latency:   p99Dur,
		ActiveGroups: len(groups),
		Action:       ActionNone,
		Reason:       "within target latency band",
	}

	if !ok {
		decision.Reason = "insufficient request samples"
		a.history = append(a.history, decision)
		return decision, nil
	}

	if p99Dur > a.cfg.ScaleUpP99Threshold {
		a.consecutiveHigh++
		a.lowSince = time.Time{}

		if a.consecutiveHigh >= a.cfg.ScaleUpConsecutive {
			if len(groups) >= a.cfg.MaxShards {
				decision.Reason = fmt.Sprintf("p99 %v > %v, but active shards %d at max_shards=%d", p99Dur, a.cfg.ScaleUpP99Threshold, len(groups), a.cfg.MaxShards)
			} else {
				targetID := fmt.Sprintf("shard-%d", a.nextShardNum)
				for containsGroup(groups, targetID) {
					a.nextShardNum++
					targetID = fmt.Sprintf("shard-%d", a.nextShardNum)
				}
				a.nextShardNum++
				a.consecutiveHigh = 0

				if a.cfg.Provisioner != nil {
					if err := a.cfg.Provisioner.ProvisionShardGroup(ctx, targetID); err != nil {
						return decision, fmt.Errorf("provision %s: %w", targetID, err)
					}
					_ = a.triggerRebalance(ctx)
				}
				decision.Action = ActionScaleUp
				decision.TargetShardID = targetID
				decision.Reason = fmt.Sprintf("p99 latency %v exceeded threshold %v for %d consecutive intervals", p99Dur, a.cfg.ScaleUpP99Threshold, a.cfg.ScaleUpConsecutive)
				a.cfg.Logger.Info("autoscaler_scale_up", "target_shard", targetID, "p99_ms", float64(p99Dur.Microseconds())/1000.0, "active_groups", len(groups)+1)
			}
		} else {
			decision.Reason = fmt.Sprintf("p99 %v > %v (%d/%d consecutive checks)", p99Dur, a.cfg.ScaleUpP99Threshold, a.consecutiveHigh, a.cfg.ScaleUpConsecutive)
		}
	} else if p99Dur < a.cfg.ScaleDownP99Thresh {
		a.consecutiveHigh = 0
		if a.lowSince.IsZero() {
			a.lowSince = now
		}

		elapsed := now.Sub(a.lowSince)
		if elapsed >= a.cfg.ScaleDownCooldown {
			if len(groups) <= a.cfg.MinShards {
				decision.Reason = fmt.Sprintf("p99 %v < %v, at min_shards=%d", p99Dur, a.cfg.ScaleDownP99Thresh, a.cfg.MinShards)
			} else {
				sort.Strings(groups)
				targetID := groups[len(groups)-1]
				a.lowSince = time.Time{}

				if err := a.drainShard(ctx, targetID); err != nil {
					return decision, fmt.Errorf("drain %s: %w", targetID, err)
				}
				if a.cfg.Provisioner != nil {
					_ = a.cfg.Provisioner.DecommissionShardGroup(ctx, targetID)
				}
				decision.Action = ActionScaleDown
				decision.TargetShardID = targetID
				decision.Reason = fmt.Sprintf("p99 latency %v remained below %v for %v cooldown", p99Dur, a.cfg.ScaleDownP99Thresh, elapsed)
				a.cfg.Logger.Info("autoscaler_scale_down", "target_shard", targetID, "p99_ms", float64(p99Dur.Microseconds())/1000.0, "active_groups", len(groups)-1)
			}
		} else {
			decision.Reason = fmt.Sprintf("p99 %v < %v, cooling down (%v/%v)", p99Dur, a.cfg.ScaleDownP99Thresh, elapsed, a.cfg.ScaleDownCooldown)
		}
	} else {
		a.consecutiveHigh = 0
		a.lowSince = time.Time{}
	}

	a.history = append(a.history, decision)
	return decision, nil
}

func (a *Autoscaler) fetchText(ctx context.Context, url string) (string, error) {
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

func (a *Autoscaler) fetchShardGroups(ctx context.Context) ([]string, error) {
	raw, err := a.fetchText(ctx, a.cfg.CoordinatorURL+"/internal/v1/shards")
	if err != nil {
		return nil, err
	}
	var shards []api.ShardInfo
	if err := json.Unmarshal([]byte(raw), &shards); err != nil {
		return nil, err
	}
	seen := make(map[string]bool)
	for _, s := range shards {
		if s.Status != "unhealthy" {
			seen[s.ShardID] = true
		}
	}
	out := make([]string, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}
	sort.Strings(out)
	return out, nil
}

func (a *Autoscaler) triggerRebalance(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.cfg.CoordinatorURL+"/internal/v1/rebalance", bytes.NewReader(nil))
	if err != nil {
		return err
	}
	resp, err := a.cfg.HTTPClient.Do(req)
	if err != nil {
		return err
	}
	_ = resp.Body.Close()
	return nil
}

func (a *Autoscaler) drainShard(ctx context.Context, shardID string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, a.cfg.CoordinatorURL+"/internal/v1/shards/"+shardID, nil)
	if err != nil {
		return err
	}
	resp, err := a.cfg.HTTPClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP %d draining %s", resp.StatusCode, shardID)
	}
	return nil
}

func containsGroup(groups []string, id string) bool {
	for _, g := range groups {
		if g == id {
			return true
		}
	}
	return false
}

// ParseHistogramBuckets sums Prometheus histogram bucket counts across all label sets by `le`.
func ParseHistogramBuckets(metricsText, metricName string) map[float64]float64 {
	buckets := make(map[float64]float64)
	lines := strings.Split(metricsText, "\n")
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if !strings.HasPrefix(line, metricName+"{") {
			continue
		}
		leIdx := strings.Index(line, `le="`)
		if leIdx < 0 {
			continue
		}
		rest := line[leIdx+4:]
		endQuote := strings.IndexByte(rest, '"')
		if endQuote < 0 {
			continue
		}
		leStr := rest[:endQuote]
		var leVal float64
		if leStr == "+Inf" {
			leVal = math.Inf(1)
		} else {
			v, err := strconv.ParseFloat(leStr, 64)
			if err != nil {
				continue
			}
			leVal = v
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		cnt, err := strconv.ParseFloat(fields[len(fields)-1], 64)
		if err != nil {
			continue
		}
		buckets[leVal] += cnt
	}
	return buckets
}

func computeDeltaBuckets(prev, curr map[float64]float64) map[float64]float64 {
	if len(prev) == 0 {
		return curr
	}
	delta := make(map[float64]float64, len(curr))
	for le, c := range curr {
		d := c - prev[le]
		if d < 0 {
			d = c
		}
		delta[le] = d
	}
	return delta
}

// ComputeHistogramQuantile estimates quantile q (0..1) from cumulative Prometheus buckets.
func ComputeHistogramQuantile(buckets map[float64]float64, q float64) (float64, bool) {
	if len(buckets) == 0 {
		return 0, false
	}
	total := buckets[math.Inf(1)]
	if total <= 0 {
		return 0, false
	}

	bounds := make([]float64, 0, len(buckets))
	for le := range buckets {
		bounds = append(bounds, le)
	}
	sort.Float64s(bounds)

	rank := q * total
	prevBound := 0.0
	prevCount := 0.0
	for _, b := range bounds {
		cnt := buckets[b]
		if cnt >= rank {
			if math.IsInf(b, 1) {
				return prevBound, true
			}
			bucketCount := cnt - prevCount
			if bucketCount <= 0 {
				return b, true
			}
			frac := (rank - prevCount) / bucketCount
			return prevBound + (b-prevBound)*frac, true
		}
		prevBound = b
		prevCount = cnt
	}
	return prevBound, true
}
