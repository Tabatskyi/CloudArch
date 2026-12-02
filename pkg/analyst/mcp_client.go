package analyst

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/vasenka88/cloudarch/pkg/api"
	"github.com/vasenka88/cloudarch/pkg/mcp"
)

var allowedReadOnlyTools = map[string]bool{
	"kv_list_tables": true,
	"kv_exists":      true,
	"kv_read":        true,
	"kv_query":       true,
}

// IsAllowedReadOnlyTool reports whether the tool name is permitted for the read-only analyst client.
func IsAllowedReadOnlyTool(name string) bool {
	return allowedReadOnlyTools[name]
}

type transport interface {
	roundTrip(ctx context.Context, rawReq []byte) ([]byte, error)
}

// Client communicates with an M4 MCP server using JSON-RPC 2.0 and enforces a strict read-only tool allowlist.
type Client struct {
	tr     transport
	nextID atomic.Int64
}

// NewHTTPMCPClient creates an MCP client communicating over HTTP JSON-RPC with optional Bearer token auth.
func NewHTTPMCPClient(endpoint, authToken string, httpClient *http.Client) *Client {
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 10 * time.Second}
	}
	normalized := normalizeMCPEndpoint(endpoint)
	return &Client{
		tr: &httpTransport{
			endpoint:   normalized,
			authToken:  authToken,
			httpClient: httpClient,
		},
	}
}

// NewInProcessMCPClient creates an MCP client directly backed by an in-process *mcp.Server.
func NewInProcessMCPClient(srv *mcp.Server) *Client {
	return &Client{
		tr: &inProcessTransport{srv: srv},
	}
}

// NewStdioMCPClient creates an MCP client speaking line-delimited JSON-RPC 2.0 over reader/writer streams.
func NewStdioMCPClient(r io.Reader, w io.Writer) *Client {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
	return &Client{
		tr: &stdioTransport{
			scanner: scanner,
			writer:  w,
		},
	}
}

func normalizeMCPEndpoint(endpoint string) string {
	endpoint = strings.TrimSpace(endpoint)
	if endpoint == "" {
		return "http://localhost:8090/mcp"
	}
	u, err := url.Parse(endpoint)
	if err != nil {
		return endpoint
	}
	if u.Path == "" || u.Path == "/" {
		u.Path = "/mcp"
	}
	return u.String()
}

type httpTransport struct {
	endpoint   string
	authToken  string
	httpClient *http.Client
}

func (t *httpTransport) roundTrip(ctx context.Context, rawReq []byte) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.endpoint, bytes.NewReader(rawReq))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if t.authToken != "" {
		req.Header.Set("Authorization", "Bearer "+t.authToken)
	}
	resp, err := t.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4*1024*1024))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("mcp http error (status %d): %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return body, nil
}

type inProcessTransport struct {
	srv *mcp.Server
}

func (t *inProcessTransport) roundTrip(ctx context.Context, rawReq []byte) ([]byte, error) {
	if t.srv == nil {
		return nil, fmt.Errorf("in-process mcp server is nil")
	}
	resp := t.srv.HandleJSONRPC(ctx, rawReq)
	if resp == nil {
		return nil, nil
	}
	return json.Marshal(resp)
}

type stdioTransport struct {
	mu      sync.Mutex
	scanner *bufio.Scanner
	writer  io.Writer
}

func (t *stdioTransport) roundTrip(ctx context.Context, rawReq []byte) ([]byte, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}

	line := append(bytes.TrimSpace(rawReq), '\n')
	if _, err := t.writer.Write(line); err != nil {
		return nil, err
	}

	type readResult struct {
		data []byte
		err  error
	}
	ch := make(chan readResult, 1)
	go func() {
		if t.scanner.Scan() {
			b := append([]byte(nil), t.scanner.Bytes()...)
			ch <- readResult{data: b}
			return
		}
		if err := t.scanner.Err(); err != nil {
			ch <- readResult{err: err}
			return
		}
		ch <- readResult{err: io.EOF}
	}()

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case res := <-ch:
		return res.data, res.err
	}
}

type rpcEnvelope struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      int64           `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  any             `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error,omitempty"`
}

func (c *Client) callRPC(ctx context.Context, method string, params any) (json.RawMessage, error) {
	reqID := c.nextID.Add(1)
	reqPayload := map[string]any{
		"jsonrpc": "2.0",
		"id":      reqID,
		"method":  method,
	}
	if params != nil {
		reqPayload["params"] = params
	}
	rawReq, err := json.Marshal(reqPayload)
	if err != nil {
		return nil, err
	}
	rawResp, err := c.tr.roundTrip(ctx, rawReq)
	if err != nil {
		return nil, err
	}
	var env rpcEnvelope
	if err := json.Unmarshal(rawResp, &env); err != nil {
		return nil, fmt.Errorf("invalid mcp json-rpc response: %w", err)
	}
	if env.Error != nil {
		return nil, fmt.Errorf("mcp rpc error %d: %s", env.Error.Code, env.Error.Message)
	}
	return env.Result, nil
}

// Initialize performs the MCP initialize handshake.
func (c *Client) Initialize(ctx context.Context) error {
	_, err := c.callRPC(ctx, "initialize", map[string]any{
		"protocolVersion": "2024-11-05",
		"capabilities":    map[string]any{},
		"clientInfo": map[string]any{
			"name":    "cloudarch-analyst",
			"version": "1.0.0",
		},
	})
	return err
}

// ListTools fetches MCP tools and filters them strictly to the read-only analyst allowlist.
func (c *Client) ListTools(ctx context.Context) ([]ToolSchema, error) {
	raw, err := c.callRPC(ctx, "tools/list", nil)
	if err != nil {
		return nil, err
	}
	var payload struct {
		Tools []ToolSchema `json:"tools"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return nil, fmt.Errorf("decode tools/list result: %w", err)
	}
	filtered := make([]ToolSchema, 0, len(payload.Tools))
	for _, t := range payload.Tools {
		if allowedReadOnlyTools[t.Name] {
			filtered = append(filtered, t)
		}
	}
	return filtered, nil
}

// CallTool invokes a read-only MCP tool and parses its response and provenance metadata.
func (c *Client) CallTool(ctx context.Context, name string, args map[string]any) (*ToolExecution, error) {
	if !allowedReadOnlyTools[name] {
		return nil, fmt.Errorf("forbidden tool %q: analyst client only allows read-only tools", name)
	}
	if args == nil {
		args = map[string]any{}
	}
	raw, err := c.callRPC(ctx, "tools/call", map[string]any{
		"name":      name,
		"arguments": args,
	})
	if err != nil {
		return nil, err
	}

	var result struct {
		Content []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
		IsError bool `json:"isError"`
	}
	if err := json.Unmarshal(raw, &result); err != nil {
		return nil, fmt.Errorf("decode tools/call result: %w", err)
	}

	var text strings.Builder
	for i, part := range result.Content {
		if i > 0 {
			text.WriteByte('\n')
		}
		text.WriteString(part.Text)
	}

	exec := &ToolExecution{
		Tool:           name,
		Arguments:      cloneArgs(args),
		RawText:        text.String(),
		IsError:        result.IsError,
		Citations:      []Citation{},
		TableCitations: []Citation{},
	}

	parseToolPayload(exec)
	return exec, nil
}

func cloneArgs(args map[string]any) map[string]any {
	if len(args) == 0 {
		return map[string]any{}
	}
	out := make(map[string]any, len(args))
	for k, v := range args {
		out[k] = v
	}
	return out
}

func parseToolPayload(exec *ToolExecution) {
	rawBytes := []byte(exec.RawText)
	var base struct {
		TraceID string `json:"trace_id"`
		Error   string `json:"error"`
	}
	_ = json.Unmarshal(rawBytes, &base)
	exec.TraceID = base.TraceID

	if exec.IsError {
		if base.Error != "" {
			exec.Summary = base.Error
		} else {
			exec.Summary = exec.RawText
		}
		return
	}

	tableArg, _ := exec.Arguments["table"].(string)
	pkArg, _ := exec.Arguments["partition_key"].(string)
	skArg, _ := exec.Arguments["sort_key"].(string)

	switch exec.Tool {
	case "kv_list_tables":
		var payload struct {
			Tables  []api.TableDefinition `json:"tables"`
			Count   int                   `json:"count"`
			TraceID string                `json:"trace_id"`
		}
		if err := json.Unmarshal(rawBytes, &payload); err != nil {
			exec.Summary = "listed tables (unstructured)"
			return
		}
		exec.Tables = payload.Tables
		for _, tbl := range payload.Tables {
			excerpt := fmt.Sprintf("partitionKey=%s", tbl.PartitionKey)
			if tbl.SortKey != "" {
				excerpt += fmt.Sprintf(", sortKey=%s", tbl.SortKey)
			}
			exec.TableCitations = append(exec.TableCitations, Citation{
				Tool:         "kv_list_tables",
				Table:        tbl.TableName,
				PartitionKey: tbl.PartitionKey,
				SortKey:      tbl.SortKey,
				TraceID:      payload.TraceID,
				Excerpt:      excerpt,
			})
		}
		exec.Summary = fmt.Sprintf("listed %d table(s)", len(payload.Tables))

	case "kv_exists":
		var payload struct {
			Exists       bool   `json:"exists"`
			Table        string `json:"table"`
			PartitionKey string `json:"partition_key"`
			SortKey      string `json:"sort_key"`
			TraceID      string `json:"trace_id"`
		}
		if err := json.Unmarshal(rawBytes, &payload); err != nil {
			exec.Summary = "checked existence"
			return
		}
		exists := payload.Exists
		exec.Exists = &exists
		tbl := firstNonEmpty(payload.Table, tableArg)
		pk := firstNonEmpty(payload.PartitionKey, pkArg)
		sk := firstNonEmpty(payload.SortKey, skArg)
		if exists {
			exec.Citations = append(exec.Citations, Citation{
				Tool:         "kv_exists",
				Table:        tbl,
				PartitionKey: pk,
				SortKey:      sk,
				TraceID:      payload.TraceID,
				Excerpt:      "exists=true",
			})
			exec.Summary = fmt.Sprintf("%s/%s exists=true", tbl, pk)
		} else {
			exec.Summary = fmt.Sprintf("%s/%s exists=false", tbl, pk)
		}

	case "kv_read":
		var payload struct {
			Record  *api.Record `json:"record"`
			TraceID string      `json:"trace_id"`
		}
		if err := json.Unmarshal(rawBytes, &payload); err != nil || payload.Record == nil {
			exec.Summary = "read record (empty)"
			return
		}
		rec := *payload.Record
		if rec.PartitionKey == "" {
			rec.PartitionKey = pkArg
		}
		if rec.SortKey == "" {
			rec.SortKey = skArg
		}
		exec.Records = []api.Record{rec}
		exec.Citations = append(exec.Citations, Citation{
			Tool:         "kv_read",
			Table:        tableArg,
			PartitionKey: rec.PartitionKey,
			SortKey:      rec.SortKey,
			Version:      rec.Version,
			Timestamp:    rec.Timestamp,
			TraceID:      payload.TraceID,
			Excerpt:      BuildExcerpt(rec.Value, 160),
		})
		exec.Summary = fmt.Sprintf("read %s/%s (v%d)", tableArg, rec.PartitionKey, rec.Version)

	case "kv_query":
		var payload struct {
			Table        string       `json:"table"`
			PartitionKey string       `json:"partition_key"`
			Records      []api.Record `json:"records"`
			Count        int          `json:"count"`
			Truncated    bool         `json:"truncated"`
			TraceID      string       `json:"trace_id"`
		}
		if err := json.Unmarshal(rawBytes, &payload); err != nil {
			exec.Summary = "queried partition (decode error)"
			return
		}
		tbl := firstNonEmpty(payload.Table, tableArg)
		exec.Records = payload.Records
		exec.Truncated = payload.Truncated
		for _, rec := range payload.Records {
			pk := firstNonEmpty(rec.PartitionKey, payload.PartitionKey, pkArg)
			exec.Citations = append(exec.Citations, Citation{
				Tool:         "kv_query",
				Table:        tbl,
				PartitionKey: pk,
				SortKey:      rec.SortKey,
				Version:      rec.Version,
				Timestamp:    rec.Timestamp,
				TraceID:      payload.TraceID,
				Excerpt:      BuildExcerpt(rec.Value, 160),
			})
		}
		exec.Summary = fmt.Sprintf("queried %s/%s (%d record(s), truncated=%t)", tbl, firstNonEmpty(payload.PartitionKey, pkArg), len(payload.Records), payload.Truncated)
	}
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}
