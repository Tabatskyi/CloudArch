package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/vasenka88/cloudarch/pkg/mcp"
	"github.com/vasenka88/cloudarch/pkg/observability"
)

func main() {
	var (
		coordURL   = flag.String("coordinator", envOr("COORDINATOR_URL", "http://localhost:8080"), "Coordinator base URL")
		httpAddr   = flag.String("http", envOr("MCP_HTTP_ADDR", ""), "Listen address for HTTP JSON-RPC mode (empty = stdio mode)")
		authToken  = flag.String("token", envOr("MCP_AUTH_TOKEN", ""), "Bearer token required in HTTP mode")
		scopesFlag = flag.String("scopes", envOr("MCP_ALLOWED_SCOPES", "read,write"), "Comma-separated allowed scopes (read,write,delete)")
	)
	flag.Parse()

	logger := observability.NewJSONLogger("mcp-server", os.Stderr)
	srv := mcp.NewServer(mcp.Config{
		CoordinatorURL: *coordURL,
		AuthToken:      *authToken,
		AllowedScopes:  mcp.ParseScopes(*scopesFlag),
		Logger:         logger,
	})

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if *httpAddr != "" {
		mux := http.NewServeMux()
		mux.Handle("/mcp", srv.HTTPHandler())
		mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"ok","service":"mcp-server"}`))
		})
		httpSrv := &http.Server{
			Addr:    *httpAddr,
			Handler: mux,
		}
		go func() {
			<-ctx.Done()
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = httpSrv.Shutdown(shutdownCtx)
		}()
		logger.Info("mcp_http_listening", "addr", *httpAddr, "coordinator", *coordURL, "scopes", *scopesFlag)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("[mcp-server] HTTP error: %v", err)
		}
		return
	}

	logger.Info("mcp_stdio_started", "coordinator", *coordURL, "scopes", *scopesFlag)
	if err := srv.ServeStdio(ctx, os.Stdin, os.Stdout); err != nil && err != context.Canceled {
		log.Fatalf("[mcp-server] stdio error: %v", err)
	}
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
