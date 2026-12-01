package observability

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

func TestHTTPTraceMiddleware_PropagatesSuppliedTraceID(t *testing.T) {
	var logBuf bytes.Buffer
	logger := NewJSONLogger("coordinator-test", &logBuf)

	handler := HTTPTraceMiddleware(logger, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got := TraceIDFromContext(r.Context())
		if got != "trace-abc-123" {
			t.Fatalf("expected trace_id in context to be trace-abc-123, got %q", got)
		}
		w.WriteHeader(http.StatusCreated)
	}))

	req := httptest.NewRequest(http.MethodPost, "/api/v1/tables", nil)
	req.Header.Set(TraceIDHeader, "trace-abc-123")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("expected status 201, got %d", rec.Code)
	}
	if got := rec.Header().Get(TraceIDHeader); got != "trace-abc-123" {
		t.Fatalf("expected response X-Trace-ID trace-abc-123, got %q", got)
	}

	var logEntry map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(logBuf.Bytes()), &logEntry); err != nil {
		t.Fatalf("expected valid JSON log, got %q: %v", logBuf.String(), err)
	}
	if logEntry["trace_id"] != "trace-abc-123" {
		t.Fatalf("expected log trace_id trace-abc-123, got %v", logEntry["trace_id"])
	}
	if logEntry["service"] != "coordinator-test" {
		t.Fatalf("expected log service coordinator-test, got %v", logEntry["service"])
	}
}

func TestHTTPTraceMiddleware_GeneratesTraceIDWhenOmitted(t *testing.T) {
	var logBuf bytes.Buffer
	logger := NewJSONLogger("coordinator-test", &logBuf)

	var ctxTraceID string
	handler := HTTPTraceMiddleware(logger, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctxTraceID = TraceIDFromContext(r.Context())
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest(http.MethodGet, "/api/v1/tables/users/records/k1", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	respTraceID := rec.Header().Get(TraceIDHeader)
	if respTraceID == "" {
		t.Fatal("expected generated X-Trace-ID header, got empty")
	}
	if respTraceID != ctxTraceID {
		t.Fatalf("expected header %q to match context %q", respTraceID, ctxTraceID)
	}
	if !strings.Contains(logBuf.String(), respTraceID) {
		t.Fatalf("expected log output to contain trace_id %q, got %s", respTraceID, logBuf.String())
	}
}

func TestGRPCTraceInterceptors_PropagateTraceID(t *testing.T) {
	var logBuf bytes.Buffer
	logger := NewJSONLogger("shard-test", &logBuf)

	ctx := ContextWithTraceID(context.Background(), "trace-grpc-999")
	outCtx := OutgoingGRPCContext(ctx)

	md, ok := metadata.FromOutgoingContext(outCtx)
	if !ok {
		t.Fatal("expected outgoing gRPC metadata")
	}
	vals := md.Get(TraceIDMetadataKey)
	if len(vals) != 1 || vals[0] != "trace-grpc-999" {
		t.Fatalf("expected metadata x-trace-id trace-grpc-999, got %v", vals)
	}

	inCtx := metadata.NewIncomingContext(context.Background(), md)
	srvInterceptor := GRPCUnaryServerInterceptor(logger)
	_, err := srvInterceptor(inCtx, "req", &grpc.UnaryServerInfo{FullMethod: "/cloudarch.v1.ShardService/GetRecord"}, func(c context.Context, req any) (any, error) {
		if got := TraceIDFromContext(c); got != "trace-grpc-999" {
			t.Fatalf("expected trace_id in server handler context, got %q", got)
		}
		return "ok", nil
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(logBuf.String(), `"trace_id":"trace-grpc-999"`) {
		t.Fatalf("expected server log to contain trace_id, got %s", logBuf.String())
	}
}
