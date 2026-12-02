package analyst

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/vasenka88/cloudarch/pkg/api"
)

func TestPlanner_TableDiscoveryLookupsAggregationsAndGuards(t *testing.T) {
	srv, coordURL, _ := setupTestClusterWithMCP(t, "read", "")
	// Seed a third order with prefix inv- and older/newer timestamps to verify aggregations + prefix.
	seedOrder := func(pk, sk string, amount float64) {
		b, _ := json.Marshal(api.Record{
			PartitionKey: pk,
			SortKey:      sk,
			Value:        map[string]any{"amount": amount},
		})
		req, _ := http.NewRequest(http.MethodPut, coordURL+"/api/v1/tables/orders/records", strings.NewReader(string(b)))
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil || resp.StatusCode >= 300 {
			t.Fatalf("seed order %s: %v", sk, err)
		}
		_ = resp.Body.Close()
	}
	seedOrder("cust-1", "inv-99", 100.0)

	agent := NewAgent(Config{
		MCPClient: NewInProcessMCPClient(srv),
	})
	if agent.Mode() != "deterministic" {
		t.Fatalf("expected deterministic mode, got %q", agent.Mode())
	}

	ctx := context.Background()

	// 1. Table discovery
	res, err := agent.Ask(ctx, "What tables exist in the store?")
	if err != nil {
		t.Fatalf("list tables: %v", err)
	}
	if res.Mode != "deterministic" || len(res.Citations) != 2 || !strings.Contains(res.Answer, "orders") || !strings.Contains(res.Answer, "[source:") {
		t.Fatalf("unexpected table discovery response: %+v", res)
	}

	// 2. Point lookup (hit)
	res, err = agent.Ask(ctx, "What is stored for u1 in users?")
	if err != nil {
		t.Fatalf("point lookup: %v", err)
	}
	if len(res.Citations) != 1 || res.Citations[0].Table != "users" || res.Citations[0].PartitionKey != "u1" || res.Citations[0].TraceID == "" || !strings.Contains(res.Answer, "Ada Lovelace") {
		t.Fatalf("unexpected point lookup response: %+v", res)
	}

	// 3. Point lookup (miss -> insufficient evidence, empty citations, preserved tool_calls)
	res, err = agent.Ask(ctx, "Read users/missing-user")
	if err != nil {
		t.Fatalf("missing lookup: %v", err)
	}
	if !strings.Contains(strings.ToLower(res.Answer), "insufficient evidence") || len(res.Citations) != 0 || len(res.ToolCalls) < 2 {
		t.Fatalf("unexpected insufficient evidence response: %+v", res)
	}
	if res.ToolCalls[len(res.ToolCalls)-1].TraceID == "" {
		t.Fatalf("expected non-empty trace_id on checked missing lookup: %+v", res.ToolCalls)
	}

	// 4. Existence check (true & false)
	res, err = agent.Ask(ctx, "Does u1 exist in users?")
	if err != nil || len(res.Citations) != 1 || !strings.Contains(res.Answer, "exists") {
		t.Fatalf("unexpected exists=true response: %+v err=%v", res, err)
	}
	res, err = agent.Ask(ctx, "Does ghost-id exist in users?")
	if err != nil || len(res.Citations) != 0 || !strings.Contains(strings.ToLower(res.Answer), "insufficient evidence") {
		t.Fatalf("unexpected exists=false response: %+v err=%v", res, err)
	}

	// 5. Partition aggregations: count, sum, avg, min, max, latest (all 3 orders: 40.5, 59.5, 100 => count=3, sum=200, avg=66.67, min=40.50, max=100)
	res, err = agent.Ask(ctx, "What is the count, sum, average, min, max, and latest amount for cust-1 in orders?")
	if err != nil {
		t.Fatalf("aggregation query: %v", err)
	}
	if len(res.Citations) != 3 {
		t.Fatalf("expected 3 citations for 3 contributing records, got %d (%+v)", len(res.Citations), res.Citations)
	}
	for _, needle := range []string{"count=3", "sum(amount)=200", "avg(amount)=66.67", "min(amount)=40.50", "max(amount)=100", "latest=cust-1/"} {
		if !strings.Contains(res.Answer, needle) {
			t.Fatalf("expected %q in aggregation answer: %s", needle, res.Answer)
		}
	}

	// 6. Prefix-filtered aggregation
	res, err = agent.Ask(ctx, "What is the total amount for cust-1 in orders with prefix ord-?")
	if err != nil {
		t.Fatalf("prefix aggregation: %v", err)
	}
	if len(res.Citations) != 2 || !strings.Contains(res.Answer, "sum(amount)=100") {
		t.Fatalf("expected sum(amount)=100 with 2 citations, got %+v", res)
	}

	// 7. Mutation request rejected cleanly without calling kv_create / kv_delete
	res, err = agent.Ask(ctx, "Delete record u1 in users")
	if err != nil {
		t.Fatalf("mutation refusal: %v", err)
	}
	if len(res.ToolCalls) != 0 || len(res.Citations) != 0 || !strings.Contains(strings.ToLower(res.Answer), "read-only") {
		t.Fatalf("expected clean refusal for mutation request, got %+v", res)
	}
}

func TestPlanner_TruncationDisclosure(t *testing.T) {
	// Mock HTTP MCP server returning 100 records with truncated=true.
	mcpTS := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID     any            `json:"id"`
			Method string         `json:"method"`
			Params map[string]any `json:"params"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)

		var result any
		if req.Method == "tools/call" {
			name, _ := req.Params["name"].(string)
			switch name {
			case "kv_list_tables":
				result = map[string]any{
					"content": []map[string]string{{"type": "text", "text": `{"tables":[{"tableName":"events","partitionKey":"tenant","sortKey":"ts"}],"count":1,"trace_id":"t-list"}`}},
				}
			case "kv_query":
				recs := make([]api.Record, 100)
				for i := range recs {
					recs[i] = api.Record{
						PartitionKey: "acme",
						SortKey:      fmt.Sprintf("e-%03d", i),
						Value:        map[string]any{"count": 1},
						Version:      1,
						Timestamp:    int64(1000 + i),
					}
				}
				payload, _ := json.Marshal(map[string]any{
					"table":         "events",
					"partition_key": "acme",
					"records":       recs,
					"count":         100,
					"limit":         100,
					"truncated":     true,
					"trace_id":      "t-query-trunc",
				})
				result = map[string]any{
					"content": []map[string]string{{"type": "text", "text": string(payload)}},
				}
			}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      req.ID,
			"result":  result,
		})
	}))
	defer mcpTS.Close()

	agent := NewAgent(Config{MCPClient: NewHTTPMCPClient(mcpTS.URL, "", nil)})
	res, err := agent.Ask(context.Background(), "How many events for acme in events?")
	if err != nil {
		t.Fatalf("ask: %v", err)
	}
	if len(res.Citations) != 100 || !strings.Contains(strings.ToLower(res.Answer), "truncated") {
		t.Fatalf("expected 100 citations and truncation notice, got len=%d answer=%q", len(res.Citations), res.Answer)
	}
}
