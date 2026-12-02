package analyst

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/vasenka88/cloudarch/pkg/observability"
)

const defaultMaxSteps = 6

// Config configures the Agentic Analyst.
type Config struct {
	MCPClient  *Client
	LLMAPIURL  string
	LLMAPIKey  string
	LLMModel   string
	MaxSteps   int
	HTTPClient *http.Client
	Logger     *slog.Logger
}

// Agent answers natural-language questions using read-only MCP tool calls and attaches verifiable provenance.
type Agent struct {
	cfg        Config
	httpClient *http.Client
	logger     *slog.Logger
}

// NewAgent constructs an Analyst Agent with LLM or deterministic offline reasoning.
func NewAgent(cfg Config) *Agent {
	if cfg.MaxSteps <= 0 {
		cfg.MaxSteps = defaultMaxSteps
	}
	if strings.TrimSpace(cfg.LLMModel) == "" {
		cfg.LLMModel = "gpt-4o-mini"
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 30 * time.Second}
	}
	if cfg.Logger == nil {
		cfg.Logger = observability.NewJSONLogger("analyst-agent", os.Stderr)
	}
	return &Agent{
		cfg:        cfg,
		httpClient: cfg.HTTPClient,
		logger:     cfg.Logger,
	}
}

// Mode returns "llm" when an external OpenAI-compatible backend is configured, or "deterministic" otherwise.
func (a *Agent) Mode() string {
	if strings.TrimSpace(a.cfg.LLMAPIKey) != "" || strings.TrimSpace(a.cfg.LLMAPIURL) != "" {
		return "llm"
	}
	return "deterministic"
}

// Ask answers a question over store data exclusively via MCP tools and returns grounded citations.
func (a *Agent) Ask(ctx context.Context, question string) (*AnalystResponse, error) {
	q := strings.TrimSpace(question)
	if q == "" {
		return nil, fmt.Errorf("question is required")
	}
	if a.cfg.MCPClient == nil {
		return nil, fmt.Errorf("mcp client is not configured")
	}

	var (
		resp *AnalystResponse
		err  error
	)
	if a.Mode() == "llm" {
		resp, err = a.askLLM(ctx, q)
	} else {
		resp, err = a.askDeterministic(ctx, q)
	}
	if err != nil {
		return nil, err
	}
	if resp.Citations == nil {
		resp.Citations = []Citation{}
	}
	if resp.ToolCalls == nil {
		resp.ToolCalls = []ToolCallTrace{}
	}
	return resp, nil
}
