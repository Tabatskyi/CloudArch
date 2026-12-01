package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/vasenka88/cloudarch/pkg/observability"
)

// Config configures the MCP server.
type Config struct {
	CoordinatorURL string
	AuthToken      string
	AllowedScopes  map[string]bool
	Logger         *slog.Logger
	HTTPClient     *http.Client
}

// ParseScopes parses a comma-separated list of allowed scopes (read, write, delete).
// Defaults to read,write when input is empty.
func ParseScopes(raw string) map[string]bool {
	scopes := make(map[string]bool)
	if strings.TrimSpace(raw) == "" {
		scopes["read"] = true
		scopes["write"] = true
		return scopes
	}
	for _, s := range strings.Split(raw, ",") {
		s = strings.ToLower(strings.TrimSpace(s))
		if s != "" {
			scopes[s] = true
		}
	}
	return scopes
}

// Server exposes the KV store over Model Context Protocol (JSON-RPC 2.0).
type Server struct {
	cfg        Config
	httpClient *http.Client
	logger     *slog.Logger
}

// NewServer constructs an MCP Server.
func NewServer(cfg Config) *Server {
	if cfg.CoordinatorURL == "" {
		cfg.CoordinatorURL = "http://localhost:8080"
	}
	cfg.CoordinatorURL = strings.TrimRight(cfg.CoordinatorURL, "/")
	if len(cfg.AllowedScopes) == 0 {
		cfg.AllowedScopes = ParseScopes("")
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 5 * time.Second}
	}
	if cfg.Logger == nil {
		cfg.Logger = observability.NewJSONLogger("mcp-server", os.Stderr)
	}
	return &Server{
		cfg:        cfg,
		httpClient: cfg.HTTPClient,
		logger:     cfg.Logger,
	}
}

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      any             `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcResponse struct {
	JSONRPC string    `json:"jsonrpc"`
	ID      any       `json:"id,omitempty"`
	Result  any       `json:"result,omitempty"`
	Error   *rpcError `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type toolDefinition struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	InputSchema map[string]any `json:"inputSchema"`
}

type callToolParams struct {
	Name      string         `json:"name"`
	Arguments map[string]any `json:"arguments"`
}

type toolContent struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type callToolResult struct {
	Content []toolContent `json:"content"`
	IsError bool          `json:"isError,omitempty"`
}

var toolDefinitions = []toolDefinition{
	{
		Name:        "kv_exists",
		Description: "Check whether a key exists in a table without returning its full payload. Requires 'read' scope.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"table":         map[string]any{"type": "string", "description": "Target table name"},
				"partition_key": map[string]any{"type": "string", "description": "Record partition key"},
				"sort_key":      map[string]any{"type": "string", "description": "Optional sort key"},
			},
			"required": []string{"table", "partition_key"},
		},
	},
	{
		Name:        "kv_read",
		Description: "Read a record by table, partition_key, and optional sort_key. Requires 'read' scope.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"table":         map[string]any{"type": "string", "description": "Target table name"},
				"partition_key": map[string]any{"type": "string", "description": "Record partition key"},
				"sort_key":      map[string]any{"type": "string", "description": "Optional sort key"},
			},
			"required": []string{"table", "partition_key"},
		},
	},
	{
		Name:        "kv_create",
		Description: "Create or update a record in a table. Requires 'write' scope.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"table":         map[string]any{"type": "string", "description": "Target table name"},
				"partition_key": map[string]any{"type": "string", "description": "Record partition key"},
				"sort_key":      map[string]any{"type": "string", "description": "Optional sort key"},
				"value":         map[string]any{"description": "JSON value payload to store"},
			},
			"required": []string{"table", "partition_key", "value"},
		},
	},
	{
		Name:        "kv_delete",
		Description: "Delete a record by table, partition_key, and optional sort_key. Requires 'delete' scope.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"table":         map[string]any{"type": "string", "description": "Target table name"},
				"partition_key": map[string]any{"type": "string", "description": "Record partition key"},
				"sort_key":      map[string]any{"type": "string", "description": "Optional sort key"},
			},
			"required": []string{"table", "partition_key"},
		},
	},
}

// ServeStdio runs the MCP JSON-RPC 2.0 loop over line-delimited stdio.
func (s *Server) ServeStdio(ctx context.Context, r io.Reader, w io.Writer) error {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
	enc := json.NewEncoder(w)

	for scanner.Scan() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		resp := s.HandleJSONRPC(ctx, line)
		if resp != nil {
			if err := enc.Encode(resp); err != nil {
				return err
			}
		}
	}
	return scanner.Err()
}

// HTTPHandler returns an HTTP handler for JSON-RPC 2.0 MCP requests with bearer token auth.
func (s *Server) HTTPHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if s.cfg.AuthToken != "" {
			auth := r.Header.Get("Authorization")
			expected := "Bearer " + s.cfg.AuthToken
			if auth != expected {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, 4*1024*1024))
		if err != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		resp := s.HandleJSONRPC(r.Context(), body)
		if resp == nil {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	})
}

// HandleJSONRPC processes a single JSON-RPC 2.0 message and returns a response (nil for notifications).
func (s *Server) HandleJSONRPC(ctx context.Context, raw []byte) *rpcResponse {
	var req rpcRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return &rpcResponse{
			JSONRPC: "2.0",
			Error:   &rpcError{Code: -32700, Message: "parse error"},
		}
	}

	// Notifications have no ID and expect no response
	if req.ID == nil && strings.HasPrefix(req.Method, "notifications/") {
		return nil
	}

	switch req.Method {
	case "initialize":
		return &rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"protocolVersion": "2024-11-05",
				"capabilities": map[string]any{
					"tools": map[string]any{},
				},
				"serverInfo": map[string]any{
					"name":    "cloudarch-kv-mcp",
					"version": "1.0.0",
				},
			},
		}
	case "ping":
		return &rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: map[string]any{}}
	case "tools/list":
		return &rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result:  map[string]any{"tools": toolDefinitions},
		}
	case "tools/call":
		var params callToolParams
		if err := json.Unmarshal(req.Params, &params); err != nil {
			return &rpcResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Error:   &rpcError{Code: -32602, Message: "invalid tools/call params"},
			}
		}
		res := s.executeTool(ctx, params)
		return &rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result:  res,
		}
	default:
		return &rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &rpcError{Code: -32601, Message: fmt.Sprintf("method not found: %s", req.Method)},
		}
	}
}

func (s *Server) executeTool(ctx context.Context, params callToolParams) callToolResult {
	traceID := observability.NewTraceID()
	requiredScope := scopeForTool(params.Name)
	table, _ := params.Arguments["table"].(string)
	pk, _ := params.Arguments["partition_key"].(string)
	sk, _ := params.Arguments["sort_key"].(string)

	audit := func(outcome string) {
		s.logger.Info("mcp_audit",
			"trace_id", traceID,
			"tool", params.Name,
			"scope", requiredScope,
			"table", table,
			"partition_key", pk,
			"outcome", outcome,
		)
	}

	if requiredScope == "" {
		audit("unknown_tool")
		return errorToolResult(fmt.Sprintf("unknown tool %q", params.Name))
	}
	if !s.cfg.AllowedScopes[requiredScope] {
		audit("forbidden")
		return errorToolResult(fmt.Sprintf("unauthorized: tool %q requires scope %q", params.Name, requiredScope))
	}
	if table == "" || pk == "" {
		audit("validation_error")
		return errorToolResult("validation error: 'table' and 'partition_key' are required non-empty strings")
	}

	switch params.Name {
	case "kv_exists":
		statusCode, _, err := s.doCoordinatorRequest(ctx, traceID, http.MethodHead, recordURL(s.cfg.CoordinatorURL, table, pk, sk), nil)
		if err != nil {
			audit("upstream_error")
			return errorToolResult(fmt.Sprintf("coordinator request failed: %v", err))
		}
		if statusCode == http.StatusOK {
			audit("ok")
			return jsonToolResult(map[string]any{"exists": true, "table": table, "partition_key": pk, "sort_key": sk, "trace_id": traceID})
		}
		if statusCode == http.StatusNotFound {
			audit("not_found")
			return jsonToolResult(map[string]any{"exists": false, "table": table, "partition_key": pk, "sort_key": sk, "trace_id": traceID})
		}
		audit(fmt.Sprintf("http_%d", statusCode))
		return errorToolResult(fmt.Sprintf("coordinator returned HTTP %d", statusCode))

	case "kv_read":
		statusCode, body, err := s.doCoordinatorRequest(ctx, traceID, http.MethodGet, recordURL(s.cfg.CoordinatorURL, table, pk, sk), nil)
		if err != nil {
			audit("upstream_error")
			return errorToolResult(fmt.Sprintf("coordinator request failed: %v", err))
		}
		if statusCode != http.StatusOK {
			audit(fmt.Sprintf("http_%d", statusCode))
			return errorToolResult(fmt.Sprintf("read failed (HTTP %d): %s", statusCode, strings.TrimSpace(string(body))))
		}
		audit("ok")
		var data any
		_ = json.Unmarshal(body, &data)
		return jsonToolResult(map[string]any{"record": data, "trace_id": traceID})

	case "kv_create":
		val, hasVal := params.Arguments["value"]
		if !hasVal {
			audit("validation_error")
			return errorToolResult("validation error: 'value' is required for kv_create")
		}
		payload, _ := json.Marshal(map[string]any{
			"partitionKey": pk,
			"sortKey":      sk,
			"value":        val,
		})
		target := fmt.Sprintf("%s/api/v1/tables/%s/records", s.cfg.CoordinatorURL, url.PathEscape(table))
		statusCode, body, err := s.doCoordinatorRequest(ctx, traceID, http.MethodPut, target, payload)
		if err != nil {
			audit("upstream_error")
			return errorToolResult(fmt.Sprintf("coordinator request failed: %v", err))
		}
		if statusCode < 200 || statusCode >= 300 {
			audit(fmt.Sprintf("http_%d", statusCode))
			return errorToolResult(fmt.Sprintf("create failed (HTTP %d): %s", statusCode, strings.TrimSpace(string(body))))
		}
		audit("ok")
		var data any
		_ = json.Unmarshal(body, &data)
		return jsonToolResult(map[string]any{"result": data, "trace_id": traceID})

	case "kv_delete":
		statusCode, body, err := s.doCoordinatorRequest(ctx, traceID, http.MethodDelete, recordURL(s.cfg.CoordinatorURL, table, pk, sk), nil)
		if err != nil {
			audit("upstream_error")
			return errorToolResult(fmt.Sprintf("coordinator request failed: %v", err))
		}
		if statusCode != http.StatusNoContent && statusCode != http.StatusOK {
			audit(fmt.Sprintf("http_%d", statusCode))
			return errorToolResult(fmt.Sprintf("delete failed (HTTP %d): %s", statusCode, strings.TrimSpace(string(body))))
		}
		audit("ok")
		return jsonToolResult(map[string]any{"deleted": true, "table": table, "partition_key": pk, "sort_key": sk, "trace_id": traceID})
	}

	return errorToolResult("unsupported tool")
}

func (s *Server) doCoordinatorRequest(ctx context.Context, traceID, method, targetURL string, body []byte) (int, []byte, error) {
	var bodyReader io.Reader
	if body != nil {
		bodyReader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, targetURL, bodyReader)
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set(observability.TraceIDHeader, traceID)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := s.httpClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, respBody, nil
}

func recordURL(baseURL, table, pk, sk string) string {
	u := fmt.Sprintf("%s/api/v1/tables/%s/records/%s", baseURL, url.PathEscape(table), url.PathEscape(pk))
	if sk != "" {
		u += "?sortKey=" + url.QueryEscape(sk)
	}
	return u
}

func scopeForTool(name string) string {
	switch name {
	case "kv_exists", "kv_read":
		return "read"
	case "kv_create":
		return "write"
	case "kv_delete":
		return "delete"
	default:
		return ""
	}
}

func jsonToolResult(v any) callToolResult {
	b, _ := json.Marshal(v)
	return callToolResult{
		Content: []toolContent{{Type: "text", Text: string(b)}},
	}
}

func errorToolResult(msg string) callToolResult {
	return callToolResult{
		Content: []toolContent{{Type: "text", Text: msg}},
		IsError: true,
	}
}
