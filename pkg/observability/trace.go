package observability

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"io"
	"log/slog"
	"net/http"
	"os"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	// TraceIDHeader is the HTTP header used to propagate request trace IDs.
	TraceIDHeader = "X-Trace-ID"
	// TraceIDMetadataKey is the gRPC metadata key used to propagate trace IDs.
	TraceIDMetadataKey = "x-trace-id"
)

type traceIDContextKey struct{}

// NewTraceID generates a random 16-byte hex-encoded trace identifier.
func NewTraceID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return hex.EncodeToString([]byte(time.Now().Format("20060102150405.000000000")))
	}
	return hex.EncodeToString(b[:])
}

// ContextWithTraceID attaches a trace ID to the given context.
func ContextWithTraceID(ctx context.Context, traceID string) context.Context {
	if traceID == "" {
		return ctx
	}
	return context.WithValue(ctx, traceIDContextKey{}, traceID)
}

// TraceIDFromContext extracts the trace ID from context, or returns "".
func TraceIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	if id, ok := ctx.Value(traceIDContextKey{}).(string); ok {
		return id
	}
	return ""
}

// NewJSONLogger constructs a structured JSON slog.Logger tagged with the service name.
func NewJSONLogger(serviceName string, w io.Writer) *slog.Logger {
	if w == nil {
		w = os.Stdout
	}
	handler := slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	})
	return slog.New(handler).With("service", serviceName)
}

// LoggerFromContext returns a child logger annotated with trace_id if present in ctx.
func LoggerFromContext(ctx context.Context, base *slog.Logger) *slog.Logger {
	if base == nil {
		base = slog.Default()
	}
	if traceID := TraceIDFromContext(ctx); traceID != "" {
		return base.With("trace_id", traceID)
	}
	return base
}

type statusResponseWriter struct {
	http.ResponseWriter
	statusCode int
}

func (w *statusResponseWriter) WriteHeader(code int) {
	w.statusCode = code
	w.ResponseWriter.WriteHeader(code)
}

// HTTPTraceMiddleware extracts or generates X-Trace-ID, echoes it on the response,
// attaches it to the request context, and emits a structured JSON access log.
func HTTPTraceMiddleware(logger *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		traceID := r.Header.Get(TraceIDHeader)
		if traceID == "" {
			traceID = NewTraceID()
		}

		ctx := ContextWithTraceID(r.Context(), traceID)
		w.Header().Set(TraceIDHeader, traceID)

		sw := &statusResponseWriter{ResponseWriter: w, statusCode: http.StatusOK}
		start := time.Now()
		next.ServeHTTP(sw, r.WithContext(ctx))
		dur := time.Since(start)

		if logger != nil && r.URL.Path != "/metrics" {
			logger.InfoContext(ctx, "http_request",
				"trace_id", traceID,
				"method", r.Method,
				"path", r.URL.Path,
				"status", sw.statusCode,
				"duration_ms", float64(dur.Microseconds())/1000.0,
			)
		}
	})
}

// OutgoingGRPCContext copies the trace_id from ctx into outgoing gRPC metadata.
func OutgoingGRPCContext(ctx context.Context) context.Context {
	if traceID := TraceIDFromContext(ctx); traceID != "" {
		return metadata.AppendToOutgoingContext(ctx, TraceIDMetadataKey, traceID)
	}
	return ctx
}

// GRPCUnaryClientInterceptor propagates trace_id from context into outgoing gRPC metadata.
func GRPCUnaryClientInterceptor() grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		return invoker(OutgoingGRPCContext(ctx), method, req, reply, cc, opts...)
	}
}

// GRPCStreamClientInterceptor propagates trace_id into outgoing gRPC stream metadata.
func GRPCStreamClientInterceptor() grpc.StreamClientInterceptor {
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		return streamer(OutgoingGRPCContext(ctx), desc, cc, method, opts...)
	}
}

// extractIncomingTraceID reads x-trace-id from incoming gRPC metadata or generates one.
func extractIncomingTraceID(ctx context.Context) string {
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		vals := md.Get(TraceIDMetadataKey)
		if len(vals) > 0 && vals[0] != "" {
			return vals[0]
		}
	}
	return TraceIDFromContext(ctx)
}

// GRPCUnaryServerInterceptor extracts x-trace-id from incoming gRPC metadata and logs the RPC.
func GRPCUnaryServerInterceptor(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		traceID := extractIncomingTraceID(ctx)
		if traceID != "" {
			ctx = ContextWithTraceID(ctx, traceID)
		}
		start := time.Now()
		resp, err := handler(ctx, req)
		dur := time.Since(start)

		if logger != nil {
			code := status.Code(err).String()
			logger.InfoContext(ctx, "grpc_request",
				"trace_id", traceID,
				"method", info.FullMethod,
				"code", code,
				"duration_ms", float64(dur.Microseconds())/1000.0,
			)
		}
		return resp, err
	}
}

type tracedServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *tracedServerStream) Context() context.Context {
	return s.ctx
}

// GRPCStreamServerInterceptor extracts x-trace-id from incoming gRPC stream metadata.
func GRPCStreamServerInterceptor(logger *slog.Logger) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		ctx := ss.Context()
		traceID := extractIncomingTraceID(ctx)
		if traceID != "" {
			ctx = ContextWithTraceID(ctx, traceID)
		}
		if logger != nil {
			logger.InfoContext(ctx, "grpc_stream_start",
				"trace_id", traceID,
				"method", info.FullMethod,
			)
		}
		return handler(srv, &tracedServerStream{ServerStream: ss, ctx: ctx})
	}
}
