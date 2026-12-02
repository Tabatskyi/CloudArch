package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/vasenka88/cloudarch/pkg/analyst"
	"github.com/vasenka88/cloudarch/pkg/observability"
)

func main() {
	_ = analyst.LoadDotEnv(envOr("ENV_FILE", ".env"))

	var (
		mcpURL   = flag.String("mcp-url", envOr("MCP_URL", "http://localhost:8090/mcp"), "MCP server JSON-RPC HTTP endpoint")
		mcpToken = flag.String("mcp-token", envOr("MCP_AUTH_TOKEN", ""), "Bearer token for MCP HTTP server")
		mcpStdio = flag.Bool("mcp-stdio", false, "Spawn mcp-server subprocess in read-only stdio mode instead of HTTP")
		mcpBin   = flag.String("mcp-bin", envOr("MCP_BIN", "mcp-server"), "Path to mcp-server binary when --mcp-stdio is enabled")
		coordURL = flag.String("coordinator", envOr("COORDINATOR_URL", "http://localhost:8080"), "Coordinator URL passed to mcp-server when --mcp-stdio is enabled")
		listen   = flag.String("listen", envOr("ANALYST_LISTEN_ADDR", ":8096"), "HTTP listen address when --question is empty")
		question = flag.String("question", "", "Ask a single question via CLI and exit")
		jsonOut  = flag.Bool("json", false, "Emit JSON output in CLI --question mode")
		llmURL   = flag.String("llm-url", envOr("LLM_API_URL", ""), "OpenAI-compatible chat completions base URL")
		llmKey   = flag.String("llm-key", envOr("LLM_API_KEY", ""), "API key for OpenAI-compatible LLM endpoint")
		llmModel = flag.String("llm-model", envOr("LLM_MODEL", "gpt-4o-mini"), "Model name for LLM mode")
		maxSteps = flag.Int("max-steps", 6, "Maximum reasoning/tool-call steps per question")
	)
	flag.Parse()

	logger := observability.NewJSONLogger("analyst-agent", os.Stderr)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var (
		mcpClient *analyst.Client
		cmd       *exec.Cmd
	)
	if *mcpStdio {
		cmd = exec.CommandContext(ctx, *mcpBin, "-coordinator", *coordURL, "-scopes", "read")
		stdinPipe, err := cmd.StdinPipe()
		if err != nil {
			log.Fatalf("[analyst-agent] stdio stdin pipe: %v", err)
		}
		stdoutPipe, err := cmd.StdoutPipe()
		if err != nil {
			log.Fatalf("[analyst-agent] stdio stdout pipe: %v", err)
		}
		cmd.Stderr = os.Stderr
		if err := cmd.Start(); err != nil {
			log.Fatalf("[analyst-agent] start %s: %v", *mcpBin, err)
		}
		defer func() {
			_ = stdinPipe.Close()
			if cmd.Process != nil {
				_ = cmd.Wait()
			}
		}()
		mcpClient = analyst.NewStdioMCPClient(stdoutPipe, stdinPipe)
		if err := mcpClient.Initialize(ctx); err != nil {
			log.Fatalf("[analyst-agent] mcp stdio initialize: %v", err)
		}
	} else {
		mcpClient = analyst.NewHTTPMCPClient(*mcpURL, *mcpToken, nil)
	}

	agent := analyst.NewAgent(analyst.Config{
		MCPClient: mcpClient,
		LLMAPIURL: *llmURL,
		LLMAPIKey: *llmKey,
		LLMModel:  *llmModel,
		MaxSteps:  *maxSteps,
		Logger:    logger,
	})

	if strings.TrimSpace(*question) != "" {
		resp, err := agent.Ask(ctx, *question)
		if err != nil {
			log.Fatalf("[analyst-agent] ask failed: %v", err)
		}
		if *jsonOut {
			enc := json.NewEncoder(os.Stdout)
			enc.SetIndent("", "  ")
			enc.SetEscapeHTML(false)
			if err := enc.Encode(resp); err != nil {
				log.Fatalf("[analyst-agent] encode output: %v", err)
			}
			return
		}
		printHumanResponse(resp)
		return
	}

	httpSrv := &http.Server{
		Addr:    *listen,
		Handler: agent.HTTPHandler(),
	}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(shutdownCtx)
	}()

	logger.Info("analyst_agent_listening", "addr", *listen, "mode", agent.Mode(), "llm_model", *llmModel, "mcp_url", *mcpURL, "mcp_stdio", *mcpStdio)
	if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("[analyst-agent] HTTP error: %v", err)
	}
}

func printHumanResponse(resp *analyst.AnalystResponse) {
	fmt.Printf("Mode: %s\n", resp.Mode)
	fmt.Printf("Answer:\n%s\n\n", resp.Answer)
	fmt.Printf("Citations (%d):\n", len(resp.Citations))
	if len(resp.Citations) == 0 {
		fmt.Println("  (none)")
	}
	for i, c := range resp.Citations {
		fmt.Printf("  [%d] tool=%s table=%s partition_key=%s", i+1, c.Tool, c.Table, c.PartitionKey)
		if c.SortKey != "" {
			fmt.Printf(" sort_key=%s", c.SortKey)
		}
		if c.Version > 0 {
			fmt.Printf(" version=%d", c.Version)
		}
		if c.Timestamp > 0 {
			fmt.Printf(" timestamp=%d", c.Timestamp)
		}
		fmt.Printf(" trace_id=%s excerpt=%q\n", c.TraceID, c.Excerpt)
	}
	fmt.Printf("\nTool Calls (%d):\n", len(resp.ToolCalls))
	for i, tc := range resp.ToolCalls {
		fmt.Printf("  [%d] tool=%s trace_id=%s is_error=%t summary=%s\n", i+1, tc.Tool, tc.TraceID, tc.IsError, tc.Summary)
	}
}

func envOr(k, fallback string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return fallback
}
