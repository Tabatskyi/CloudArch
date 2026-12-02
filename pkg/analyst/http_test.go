package analyst

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestHTTPHandler_HealthAndAsk(t *testing.T) {
	srv, _, _ := setupTestClusterWithMCP(t, "read", "")
	agent := NewAgent(Config{MCPClient: NewInProcessMCPClient(srv)})
	handler := agent.HTTPHandler()

	// 1. GET /health
	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"mode":"deterministic"`) {
		t.Fatalf("unexpected /health response %d: %s", rec.Code, rec.Body.String())
	}

	// 2. Wrong method -> 405
	req = httptest.NewRequest(http.MethodGet, "/api/v1/analyst/ask", nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405 for GET ask, got %d", rec.Code)
	}

	// 3. Empty question -> 400
	req = httptest.NewRequest(http.MethodPost, "/api/v1/analyst/ask", strings.NewReader(`{"question":"  "}`))
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for empty question, got %d", rec.Code)
	}

	// 4. Valid ask -> 200 JSON with answer, citations, tool_calls, mode
	body, _ := json.Marshal(map[string]string{"question": "What is stored for u1 in users?"})
	req = httptest.NewRequest(http.MethodPost, "/api/v1/analyst/ask", bytes.NewReader(body))
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for ask, got %d: %s", rec.Code, rec.Body.String())
	}

	var parsed AnalystResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &parsed); err != nil {
		t.Fatalf("decode ask response: %v", err)
	}
	if parsed.Mode != "deterministic" || len(parsed.Citations) != 1 || len(parsed.ToolCalls) == 0 || !strings.Contains(parsed.Answer, "Ada Lovelace") {
		t.Fatalf("unexpected ask JSON response: %+v", parsed)
	}
}
