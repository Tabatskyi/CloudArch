package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/vasenka88/cloudarch/pkg/api"
	"github.com/vasenka88/cloudarch/pkg/coordinator"
	"github.com/vasenka88/cloudarch/pkg/observability"
	"github.com/vasenka88/cloudarch/pkg/shard"
)

func setupMCPWithCluster(t *testing.T, scopes string, authToken string) (*Server, *bytes.Buffer) {
	t.Helper()

	s1 := shard.NewServer(shard.Config{ShardID: "shard-1", ReplicaID: "rep-1", Role: "leader", GRPCListenAddr: "127.0.0.1:0"})
	if err := s1.StartGRPC(); err != nil {
		t.Fatalf("start s1: %v", err)
	}
	t.Cleanup(func() { _ = s1.Stop(context.Background()) })

	s2 := shard.NewServer(shard.Config{ShardID: "shard-1", ReplicaID: "rep-2", Role: "follower", GRPCListenAddr: "127.0.0.1:0"})
	if err := s2.StartGRPC(); err != nil {
		t.Fatalf("start s2: %v", err)
	}
	t.Cleanup(func() { _ = s2.Stop(context.Background()) })

	coord := coordinator.NewServer(coordinator.Config{})
	coord.SetQuorum(2, 2)
	coordTS := httptest.NewServer(coord)
	t.Cleanup(coordTS.Close)

	// Register table & shards
	tbl, _ := json.Marshal(api.TableDefinition{TableName: "users", PartitionKey: "id"})
	resp, err := http.Post(coordTS.URL+"/api/v1/tables", "application/json", bytes.NewReader(tbl))
	if err != nil || resp.StatusCode != http.StatusCreated {
		t.Fatalf("create table failed: %v", err)
	}
	_ = resp.Body.Close()

	_ = s1.Engine().CreateTable(api.TableDefinition{TableName: "users", PartitionKey: "id"})
	_ = s2.Engine().CreateTable(api.TableDefinition{TableName: "users", PartitionKey: "id"})

	for _, reg := range []api.ShardRegistration{
		{ShardID: "shard-1", ReplicaID: "rep-1", Role: "leader", GRPCAddress: s1.GRPCAddr()},
		{ShardID: "shard-1", ReplicaID: "rep-2", Role: "follower", GRPCAddress: s2.GRPCAddr()},
	} {
		b, _ := json.Marshal(reg)
		r, err := http.Post(coordTS.URL+"/internal/v1/shards", "application/json", bytes.NewReader(b))
		if err != nil || r.StatusCode != http.StatusOK {
			t.Fatalf("register shard failed: %v", err)
		}
		_ = r.Body.Close()
	}

	var logBuf bytes.Buffer
	mcpSrv := NewServer(Config{
		CoordinatorURL: coordTS.URL,
		AuthToken:      authToken,
		AllowedScopes:  ParseScopes(scopes),
		Logger:         observability.NewJSONLogger("mcp-test", &logBuf),
	})
	return mcpSrv, &logBuf
}

func TestMCP_ToolsListAndCRUD(t *testing.T) {
	srv, logBuf := setupMCPWithCluster(t, "read,write,delete", "")

	// 1. tools/list
	listResp := srv.HandleJSONRPC(context.Background(), []byte(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
	if listResp.Error != nil {
		t.Fatalf("tools/list error: %+v", listResp.Error)
	}
	rawList, _ := json.Marshal(listResp.Result)
	for _, tool := range []string{"kv_list_tables", "kv_query", "kv_exists", "kv_create", "kv_read", "kv_delete"} {
		if !strings.Contains(string(rawList), tool) {
			t.Fatalf("expected tool %s in tools/list", tool)
		}
	}

	// 2. kv_create
	createResp := srv.HandleJSONRPC(context.Background(), []byte(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"kv_create","arguments":{"table":"users","partition_key":"u1","value":{"name":"Ada"}}}}`))
	res := createResp.Result.(callToolResult)
	if res.IsError {
		t.Fatalf("kv_create failed: %s", res.Content[0].Text)
	}

	// 3. kv_exists -> true
	existsResp := srv.HandleJSONRPC(context.Background(), []byte(`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"kv_exists","arguments":{"table":"users","partition_key":"u1"}}}`))
	res = existsResp.Result.(callToolResult)
	if res.IsError || !strings.Contains(res.Content[0].Text, `"exists":true`) {
		t.Fatalf("expected exists:true, got %+v", res)
	}

	// 4. kv_read -> Ada
	readResp := srv.HandleJSONRPC(context.Background(), []byte(`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"kv_read","arguments":{"table":"users","partition_key":"u1"}}}`))
	res = readResp.Result.(callToolResult)
	if res.IsError || !strings.Contains(res.Content[0].Text, "Ada") {
		t.Fatalf("expected Ada in read response, got %+v", res)
	}

	// 5. kv_delete
	delResp := srv.HandleJSONRPC(context.Background(), []byte(`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"kv_delete","arguments":{"table":"users","partition_key":"u1"}}}`))
	res = delResp.Result.(callToolResult)
	if res.IsError || !strings.Contains(res.Content[0].Text, `"deleted":true`) {
		t.Fatalf("expected deleted:true, got %+v", res)
	}

	// 6. Verify audit log contains trace_id and mcp_audit
	if !strings.Contains(logBuf.String(), `"msg":"mcp_audit"`) || !strings.Contains(logBuf.String(), `"trace_id"`) {
		t.Fatalf("expected mcp_audit with trace_id in logs, got %s", logBuf.String())
	}
}

func TestMCP_AuthorizationAndScopes(t *testing.T) {
	srv, _ := setupMCPWithCluster(t, "read", "secret-token")

	// 1. HTTP without token -> 401
	req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
	rec := httptest.NewRecorder()
	srv.HTTPHandler().ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", rec.Code)
	}

	// 2. HTTP with valid token -> 200
	req = httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
	req.Header.Set("Authorization", "Bearer secret-token")
	rec = httptest.NewRecorder()
	srv.HTTPHandler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 with valid token, got %d", rec.Code)
	}

	// 3. Read-only scope blocks kv_create and kv_delete
	for _, tool := range []string{"kv_create", "kv_delete"} {
		call := `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"` + tool + `","arguments":{"table":"users","partition_key":"u1","value":"x"}}}`
		resp := srv.HandleJSONRPC(context.Background(), []byte(call))
		res := resp.Result.(callToolResult)
		if !res.IsError || !strings.Contains(res.Content[0].Text, "unauthorized") {
			t.Fatalf("expected unauthorized error for %s under read-only scope, got %+v", tool, res)
		}
	}

	// 4. Write-only scope blocks kv_list_tables and kv_query
	writeOnly := NewServer(Config{
		CoordinatorURL: srv.cfg.CoordinatorURL,
		AuthToken:      "secret-token",
		AllowedScopes:  ParseScopes("write"),
	})
	for _, call := range []string{
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"kv_list_tables","arguments":{}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"kv_query","arguments":{"table":"users","partition_key":"u1"}}}`,
	} {
		resp := writeOnly.HandleJSONRPC(context.Background(), []byte(call))
		res := resp.Result.(callToolResult)
		if !res.IsError || !strings.Contains(res.Content[0].Text, "unauthorized") {
			t.Fatalf("expected unauthorized error under write-only scope, got %+v", res)
		}
	}
}

func setupMCPWithSingleShardCluster(t *testing.T, scopes, authToken string) (*Server, string, *bytes.Buffer) {
	t.Helper()

	s1 := shard.NewServer(shard.Config{ShardID: "shard-1", ReplicaID: "rep-1", Role: "leader", GRPCListenAddr: "127.0.0.1:0"})
	if err := s1.StartGRPC(); err != nil {
		t.Fatalf("start s1: %v", err)
	}
	t.Cleanup(func() { _ = s1.Stop(context.Background()) })

	coord := coordinator.NewServer(coordinator.Config{})
	coord.SetQuorum(1, 1)
	coordTS := httptest.NewServer(coord)
	t.Cleanup(coordTS.Close)

	for _, def := range []api.TableDefinition{
		{TableName: "users", PartitionKey: "id"},
		{TableName: "orders", PartitionKey: "customerId", SortKey: "orderId"},
	} {
		b, _ := json.Marshal(def)
		resp, err := http.Post(coordTS.URL+"/api/v1/tables", "application/json", bytes.NewReader(b))
		if err != nil || resp.StatusCode != http.StatusCreated {
			t.Fatalf("create table %s failed: %v", def.TableName, err)
		}
		_ = resp.Body.Close()
		_ = s1.Engine().CreateTable(def)
	}

	regBytes, _ := json.Marshal(api.ShardRegistration{
		ShardID:     "shard-1",
		ReplicaID:   "rep-1",
		Role:        "leader",
		GRPCAddress: s1.GRPCAddr(),
	})
	regResp, err := http.Post(coordTS.URL+"/internal/v1/shards", "application/json", bytes.NewReader(regBytes))
	if err != nil || regResp.StatusCode != http.StatusOK {
		t.Fatalf("register shard failed: %v", err)
	}
	_ = regResp.Body.Close()

	var logBuf bytes.Buffer
	mcpSrv := NewServer(Config{
		CoordinatorURL: coordTS.URL,
		AuthToken:      authToken,
		AllowedScopes:  ParseScopes(scopes),
		Logger:         observability.NewJSONLogger("mcp-test", &logBuf),
	})
	return mcpSrv, coordTS.URL, &logBuf
}

func TestMCP_ListTablesAndBoundedQuery(t *testing.T) {
	srv, coordURL, logBuf := setupMCPWithSingleShardCluster(t, "read,write", "tok")

	// Seed records via coordinator
	for _, rec := range []api.Record{
		{PartitionKey: "cust-1", SortKey: "ord-001", Value: map[string]any{"amount": 25.0}},
		{PartitionKey: "cust-1", SortKey: "ord-002", Value: map[string]any{"amount": 75.0}},
		{PartitionKey: "cust-1", SortKey: "inv-001", Value: map[string]any{"amount": 10.0}},
	} {
		b, _ := json.Marshal(rec)
		req, _ := http.NewRequest(http.MethodPut, coordURL+"/api/v1/tables/orders/records", bytes.NewReader(b))
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil || resp.StatusCode >= 300 {
			t.Fatalf("seed record failed: %v", err)
		}
		_ = resp.Body.Close()
	}

	// 1. kv_list_tables
	listResp := srv.HandleJSONRPC(context.Background(), []byte(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"kv_list_tables","arguments":{}}}`))
	res := listResp.Result.(callToolResult)
	if res.IsError {
		t.Fatalf("kv_list_tables failed: %s", res.Content[0].Text)
	}
	var listPayload struct {
		Tables  []api.TableDefinition `json:"tables"`
		Count   int                   `json:"count"`
		TraceID string                `json:"trace_id"`
	}
	if err := json.Unmarshal([]byte(res.Content[0].Text), &listPayload); err != nil {
		t.Fatalf("unmarshal kv_list_tables: %v", err)
	}
	if listPayload.Count != 2 || listPayload.TraceID == "" {
		t.Fatalf("unexpected kv_list_tables payload: %+v", listPayload)
	}

	// 2. kv_query with prefix filter
	queryResp := srv.HandleJSONRPC(context.Background(), []byte(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"kv_query","arguments":{"table":"orders","partition_key":"cust-1","prefix":"ord-"}}}`))
	res = queryResp.Result.(callToolResult)
	if res.IsError {
		t.Fatalf("kv_query failed: %s", res.Content[0].Text)
	}
	var qPayload struct {
		Records   []api.Record `json:"records"`
		Count     int          `json:"count"`
		Limit     int          `json:"limit"`
		Truncated bool         `json:"truncated"`
		TraceID   string       `json:"trace_id"`
	}
	if err := json.Unmarshal([]byte(res.Content[0].Text), &qPayload); err != nil {
		t.Fatalf("unmarshal kv_query: %v", err)
	}
	if qPayload.Count != 2 || qPayload.TraceID == "" || qPayload.Limit != defaultQueryLimit || qPayload.Truncated {
		t.Fatalf("unexpected kv_query payload: %+v", qPayload)
	}
	for _, r := range qPayload.Records {
		if r.Version == 0 || r.Timestamp == 0 {
			t.Fatalf("expected non-zero version and timestamp in record %+v", r)
		}
	}

	// 3. kv_query sorts/range bounds (sort_key_from / sort_key_to)
	rangeResp := srv.HandleJSONRPC(context.Background(), []byte(`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"kv_query","arguments":{"table":"orders","partition_key":"cust-1","sort_key_from":"ord-002","sort_key_to":"ord-002"}}}`))
	res = rangeResp.Result.(callToolResult)
	if res.IsError {
		t.Fatalf("kv_query range failed: %s", res.Content[0].Text)
	}
	var rangePayload struct {
		Records []api.Record `json:"records"`
		Count   int          `json:"count"`
	}
	_ = json.Unmarshal([]byte(res.Content[0].Text), &rangePayload)
	if rangePayload.Count != 1 || rangePayload.Records[0].SortKey != "ord-002" {
		t.Fatalf("expected 1 record ord-002, got %+v", rangePayload)
	}

	// 4. Hard cap limit=250 -> forwarded as limit=100
	var capturedLimit string
	mockCoord := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capturedLimit = r.URL.Query().Get("limit")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[]`))
	}))
	defer mockCoord.Close()

	cappedSrv := NewServer(Config{
		CoordinatorURL: mockCoord.URL,
		AllowedScopes:  ParseScopes("read"),
	})
	capResp := cappedSrv.HandleJSONRPC(context.Background(), []byte(`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"kv_query","arguments":{"table":"orders","partition_key":"cust-1","limit":250}}}`))
	capRes := capResp.Result.(callToolResult)
	if capRes.IsError {
		t.Fatalf("kv_query capped call failed: %s", capRes.Content[0].Text)
	}
	if capturedLimit != "100" {
		t.Fatalf("expected forwarded limit=100, got %q", capturedLimit)
	}

	if !strings.Contains(logBuf.String(), `"tool":"kv_list_tables"`) || !strings.Contains(logBuf.String(), `"tool":"kv_query"`) {
		t.Fatalf("expected audit entries for kv_list_tables and kv_query, got %s", logBuf.String())
	}
}
