package analyst

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/vasenka88/cloudarch/pkg/api"
	"github.com/vasenka88/cloudarch/pkg/coordinator"
	"github.com/vasenka88/cloudarch/pkg/mcp"
	"github.com/vasenka88/cloudarch/pkg/observability"
	"github.com/vasenka88/cloudarch/pkg/shard"
)

func setupTestClusterWithMCP(t *testing.T, scopes, authToken string) (*mcp.Server, string, *bytes.Buffer) {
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
			t.Fatalf("create table %s: %v", def.TableName, err)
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
		t.Fatalf("register shard: %v", err)
	}
	_ = regResp.Body.Close()

	seedRecord := func(table string, rec api.Record) {
		b, _ := json.Marshal(rec)
		req, _ := http.NewRequest(http.MethodPut, coordTS.URL+"/api/v1/tables/"+table+"/records", bytes.NewReader(b))
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil || resp.StatusCode >= 300 {
			t.Fatalf("seed %s/%s: %v", table, rec.PartitionKey, err)
		}
		_ = resp.Body.Close()
	}

	seedRecord("users", api.Record{PartitionKey: "u1", Value: map[string]any{"name": "Ada Lovelace", "plan": "pro"}})
	seedRecord("orders", api.Record{PartitionKey: "cust-1", SortKey: "ord-1", Value: map[string]any{"amount": 40.5, "currency": "USD"}})
	seedRecord("orders", api.Record{PartitionKey: "cust-1", SortKey: "ord-2", Value: map[string]any{"amount": 59.5, "currency": "USD"}})

	var logBuf bytes.Buffer
	mcpSrv := mcp.NewServer(mcp.Config{
		CoordinatorURL: coordTS.URL,
		AuthToken:      authToken,
		AllowedScopes:  mcp.ParseScopes(scopes),
		Logger:         observability.NewJSONLogger("mcp-analyst-test", &logBuf),
	})
	return mcpSrv, coordTS.URL, &logBuf
}

func TestMCPClient_TransportsAndProvenance(t *testing.T) {
	srv, _, _ := setupTestClusterWithMCP(t, "read,write,delete", "secret-tok")

	mux := http.NewServeMux()
	mux.Handle("/mcp", srv.HTTPHandler())
	mcpTS := httptest.NewServer(mux)
	defer mcpTS.Close()

	// 1. HTTP client rejects bad token
	badClient := NewHTTPMCPClient(mcpTS.URL, "wrong-tok", nil)
	if err := badClient.Initialize(context.Background()); err == nil {
		t.Fatal("expected HTTP 401 with bad bearer token")
	}

	// 2. HTTP client with valid token (auto-appends /mcp)
	httpClient := NewHTTPMCPClient(mcpTS.URL, "secret-tok", nil)
	if err := httpClient.Initialize(context.Background()); err != nil {
		t.Fatalf("http Initialize: %v", err)
	}
	tools, err := httpClient.ListTools(context.Background())
	if err != nil {
		t.Fatalf("ListTools: %v", err)
	}
	if len(tools) != 4 {
		t.Fatalf("expected 4 read-only tools even when server has write/delete, got %d (%+v)", len(tools), tools)
	}
	for _, tool := range tools {
		if tool.Name == "kv_create" || tool.Name == "kv_delete" {
			t.Fatalf("write/delete tool %s leaked into analyst tool list", tool.Name)
		}
	}

	// Reject forbidden tool client-side
	if _, err := httpClient.CallTool(context.Background(), "kv_delete", map[string]any{"table": "users", "partition_key": "u1"}); err == nil {
		t.Fatal("expected client-side refusal for kv_delete")
	}

	// kv_list_tables
	listExec, err := httpClient.CallTool(context.Background(), "kv_list_tables", nil)
	if err != nil || listExec.IsError || listExec.TraceID == "" || len(listExec.TableCitations) != 2 {
		t.Fatalf("unexpected kv_list_tables exec: %+v err=%v", listExec, err)
	}

	// kv_exists true
	exExec, err := httpClient.CallTool(context.Background(), "kv_exists", map[string]any{"table": "users", "partition_key": "u1"})
	if err != nil || exExec.IsError || exExec.Exists == nil || !*exExec.Exists || len(exExec.Citations) != 1 || exExec.TraceID == "" {
		t.Fatalf("unexpected kv_exists exec: %+v err=%v", exExec, err)
	}

	// kv_read hit
	readExec, err := httpClient.CallTool(context.Background(), "kv_read", map[string]any{"table": "users", "partition_key": "u1"})
	if err != nil || readExec.IsError || len(readExec.Citations) != 1 {
		t.Fatalf("unexpected kv_read exec: %+v err=%v", readExec, err)
	}
	c := readExec.Citations[0]
	if c.Table != "users" || c.PartitionKey != "u1" || c.Version == 0 || c.Timestamp == 0 || c.TraceID == "" || !strings.Contains(c.Excerpt, "Ada Lovelace") {
		t.Fatalf("incomplete citation from kv_read: %+v", c)
	}

	// kv_read 404 still returns trace_id and 0 citations
	missExec, err := httpClient.CallTool(context.Background(), "kv_read", map[string]any{"table": "users", "partition_key": "missing"})
	if err != nil || !missExec.IsError || missExec.TraceID == "" || len(missExec.Citations) != 0 {
		t.Fatalf("unexpected kv_read miss exec: %+v err=%v", missExec, err)
	}

	// kv_query
	qExec, err := httpClient.CallTool(context.Background(), "kv_query", map[string]any{"table": "orders", "partition_key": "cust-1"})
	if err != nil || qExec.IsError || len(qExec.Citations) != 2 || qExec.TraceID == "" {
		t.Fatalf("unexpected kv_query exec: %+v err=%v", qExec, err)
	}

	// 3. In-process client
	inProc := NewInProcessMCPClient(srv)
	inRead, err := inProc.CallTool(context.Background(), "kv_read", map[string]any{"table": "users", "partition_key": "u1"})
	if err != nil || inRead.IsError || len(inRead.Citations) != 1 {
		t.Fatalf("in-process kv_read failed: %+v err=%v", inRead, err)
	}

	// 4. Stdio client wired via io.Pipe to ServeStdio
	c2sR, c2sW := io.Pipe()
	s2cR, s2cW := io.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.ServeStdio(ctx, c2sR, s2cW)
	}()

	stdioClient := NewStdioMCPClient(s2cR, c2sW)
	if err := stdioClient.Initialize(ctx); err != nil {
		t.Fatalf("stdio Initialize: %v", err)
	}
	stdioRead, err := stdioClient.CallTool(ctx, "kv_read", map[string]any{"table": "users", "partition_key": "u1"})
	if err != nil || stdioRead.IsError || len(stdioRead.Citations) != 1 {
		t.Fatalf("stdio kv_read failed: %+v err=%v", stdioRead, err)
	}
	_ = c2sW.Close()
	_ = s2cR.Close()
	cancel()
	<-done
}
