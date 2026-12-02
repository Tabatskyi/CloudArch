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
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/vasenka88/cloudarch/pkg/api"
	"github.com/vasenka88/cloudarch/pkg/observability"
)

const (
	defaultQueryLimit = 25
	maxQueryLimit     = 100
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
		Name:        "kv_list_tables",
		Description: "List registered tables and their partition/sort key schemas. Requires 'read' scope.",
		InputSchema: map[string]any{
			"type":       "object",
			"properties": map[string]any{},
		},
	},
	{
		Name:        "kv_query",
		Description: "Query records within a single partition by prefix or sort-key bounds (default limit 25, hard cap 100). Requires 'read' scope.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"table":         map[string]any{"type": "string", "description": "Target table name"},
				"partition_key": map[string]any{"type": "string", "description": "Record partition key"},
				"prefix":        map[string]any{"type": "string", "description": "Optional sort key prefix"},
				"sort_key_from": map[string]any{"type": "string", "description": "Optional inclusive lower bound for sort_key"},
				"sort_key_to":   map[string]any{"type": "string", "description": "Optional inclusive upper bound for sort_key"},
				"limit":         map[string]any{"type": "integer", "description": "Maximum records to return (default 25, max 100)"},
			},
			"required": []string{"table", "partition_key"},
		},
	},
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
		return errorToolResultWithTrace(fmt.Sprintf("unknown tool %q", params.Name), traceID)
	}
	if !s.cfg.AllowedScopes[requiredScope] {
		audit("forbidden")
		return errorToolResultWithTrace(fmt.Sprintf("unauthorized: tool %q requires scope %q", params.Name, requiredScope), traceID)
	}

	requireTableAndPK := func() (callToolResult, bool) {
		if table == "" || pk == "" {
			audit("validation_error")
			return errorToolResultWithTrace("validation error: 'table' and 'partition_key' are required non-empty strings", traceID), false
		}
		return callToolResult{}, true
	}

	switch params.Name {
	case "kv_list_tables":
		target := fmt.Sprintf("%s/api/v1/tables", s.cfg.CoordinatorURL)
		statusCode, body, err := s.doCoordinatorRequest(ctx, traceID, http.MethodGet, target, nil)
		if err != nil {
			audit("upstream_error")
			return errorToolResultWithTrace(fmt.Sprintf("coordinator request failed: %v", err), traceID)
		}
		if statusCode != http.StatusOK {
			audit(fmt.Sprintf("http_%d", statusCode))
			return errorToolResultWithTrace(fmt.Sprintf("list tables failed (HTTP %d): %s", statusCode, strings.TrimSpace(string(body))), traceID)
		}
		var tables []api.TableDefinition
		if err := json.Unmarshal(body, &tables); err != nil {
			audit("decode_error")
			return errorToolResultWithTrace(fmt.Sprintf("invalid coordinator response: %v", err), traceID)
		}
		if tables == nil {
			tables = []api.TableDefinition{}
		}
		sort.Slice(tables, func(i, j int) bool {
			return tables[i].TableName < tables[j].TableName
		})
		audit("ok")
		return jsonToolResult(map[string]any{
			"tables":   tables,
			"count":    len(tables),
			"trace_id": traceID,
		})

	case "kv_query":
		if res, ok := requireTableAndPK(); !ok {
			return res
		}
		prefix, _ := params.Arguments["prefix"].(string)
		sortFrom, _ := params.Arguments["sort_key_from"].(string)
		sortTo, _ := params.Arguments["sort_key_to"].(string)
		effectiveLimit := parseQueryLimit(params.Arguments["limit"])

		target := queryURL(s.cfg.CoordinatorURL, table, pk, prefix, sortFrom, sortTo, effectiveLimit)
		statusCode, body, err := s.doCoordinatorRequest(ctx, traceID, http.MethodGet, target, nil)
		if err != nil {
			audit("upstream_error")
			return errorToolResultWithTrace(fmt.Sprintf("coordinator request failed: %v", err), traceID)
		}
		if statusCode != http.StatusOK {
			audit(fmt.Sprintf("http_%d", statusCode))
			return errorToolResultWithTrace(fmt.Sprintf("query failed (HTTP %d): %s", statusCode, strings.TrimSpace(string(body))), traceID)
		}
		var records []api.Record
		if err := json.Unmarshal(body, &records); err != nil {
			audit("decode_error")
			return errorToolResultWithTrace(fmt.Sprintf("invalid coordinator response: %v", err), traceID)
		}
		if records == nil {
			records = []api.Record{}
		}
		audit("ok")
		return jsonToolResult(map[string]any{
			"table":         table,
			"partition_key": pk,
			"records":       records,
			"count":         len(records),
			"limit":         effectiveLimit,
			"truncated":     len(records) >= effectiveLimit,
			"trace_id":      traceID,
		})

	case "kv_exists":
		if res, ok := requireTableAndPK(); !ok {
			return res
		}
		statusCode, _, err := s.doCoordinatorRequest(ctx, traceID, http.MethodHead, recordURL(s.cfg.CoordinatorURL, table, pk, sk), nil)
		if err != nil {
			audit("upstream_error")
			return errorToolResultWithTrace(fmt.Sprintf("coordinator request failed: %v", err), traceID)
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
		return errorToolResultWithTrace(fmt.Sprintf("coordinator returned HTTP %d", statusCode), traceID)

	case "kv_read":
		if res, ok := requireTableAndPK(); !ok {
			return res
		}
		statusCode, body, err := s.doCoordinatorRequest(ctx, traceID, http.MethodGet, recordURL(s.cfg.CoordinatorURL, table, pk, sk), nil)
		if err != nil {
			audit("upstream_error")
			return errorToolResultWithTrace(fmt.Sprintf("coordinator request failed: %v", err), traceID)
		}
		if statusCode != http.StatusOK {
			audit(fmt.Sprintf("http_%d", statusCode))
			return errorToolResultWithTrace(fmt.Sprintf("read failed (HTTP %d): %s", statusCode, strings.TrimSpace(string(body))), traceID)
		}
		audit("ok")
		var data any
		_ = json.Unmarshal(body, &data)
		return jsonToolResult(map[string]any{"record": data, "trace_id": traceID})

	case "kv_create":
		if res, ok := requireTableAndPK(); !ok {
			return res
		}
		val, hasVal := params.Arguments["value"]
		if !hasVal {
			audit("validation_error")
			return errorToolResultWithTrace("validation error: 'value' is required for kv_create", traceID)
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
			return errorToolResultWithTrace(fmt.Sprintf("coordinator request failed: %v", err), traceID)
		}
		if statusCode < 200 || statusCode >= 300 {
			audit(fmt.Sprintf("http_%d", statusCode))
			return errorToolResultWithTrace(fmt.Sprintf("create failed (HTTP %d): %s", statusCode, strings.TrimSpace(string(body))), traceID)
		}
		audit("ok")
		var data any
		_ = json.Unmarshal(body, &data)
		return jsonToolResult(map[string]any{"result": data, "trace_id": traceID})

	case "kv_delete":
		if res, ok := requireTableAndPK(); !ok {
			return res
		}
		statusCode, body, err := s.doCoordinatorRequest(ctx, traceID, http.MethodDelete, recordURL(s.cfg.CoordinatorURL, table, pk, sk), nil)
		if err != nil {
			audit("upstream_error")
			return errorToolResultWithTrace(fmt.Sprintf("coordinator request failed: %v", err), traceID)
		}
		if statusCode != http.StatusNoContent && statusCode != http.StatusOK {
			audit(fmt.Sprintf("http_%d", statusCode))
			return errorToolResultWithTrace(fmt.Sprintf("delete failed (HTTP %d): %s", statusCode, strings.TrimSpace(string(body))), traceID)
		}
		audit("ok")
		return jsonToolResult(map[string]any{"deleted": true, "table": table, "partition_key": pk, "sort_key": sk, "trace_id": traceID})
	}

	return errorToolResultWithTrace("unsupported tool", traceID)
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

func queryURL(baseURL, table, pk, prefix, sortFrom, sortTo string, limit int) string {
	q := url.Values{}
	q.Set("partitionKey", pk)
	q.Set("limit", strconv.Itoa(limit))
	if prefix != "" {
		q.Set("prefix", prefix)
	}
	if sortFrom != "" {
		q.Set("sortKeyFrom", sortFrom)
	}
	if sortTo != "" {
		q.Set("sortKeyTo", sortTo)
	}
	return fmt.Sprintf("%s/api/v1/tables/%s/query?%s", baseURL, url.PathEscape(table), q.Encode())
}

func parseQueryLimit(raw any) int {
	limit := defaultQueryLimit
	switch v := raw.(type) {
	case float64:
		if int(v) > 0 {
			limit = int(v)
		}
	case int:
		if v > 0 {
			limit = v
		}
	case int64:
		if int(v) > 0 {
			limit = int(v)
		}
	case json.Number:
		if n, err := v.Int64(); err == nil && n > 0 {
			limit = int(n)
		}
	}
	if limit > maxQueryLimit {
		limit = maxQueryLimit
	}
	return limit
}

func scopeForTool(name string) string {
	switch name {
	case "kv_list_tables", "kv_query", "kv_exists", "kv_read":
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

func errorToolResultWithTrace(msg, traceID string) callToolResult {
	b, _ := json.Marshal(map[string]any{
		"error":    msg,
		"trace_id": traceID,
	})
	return callToolResult{
		Content: []toolContent{{Type: "text", Text: string(b)}},
		IsError: true,
	}
}
