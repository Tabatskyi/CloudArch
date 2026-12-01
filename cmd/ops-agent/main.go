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

	"github.com/vasenka88/cloudarch/pkg/observability"
	"github.com/vasenka88/cloudarch/pkg/opsagent"
)

func main() {
	var (
		coordURL        = flag.String("coordinator", envOr("COORDINATOR_URL", "http://localhost:8080"), "Coordinator base URL")
		alertmanagerURL = flag.String("alertmanager", envOr("ALERTMANAGER_URL", ""), "Optional Alertmanager base URL")
		listenAddr      = flag.String("listen", envOr("OPS_AGENT_ADDR", ":8095"), "Listen address for Ops Agent approval API")
		evalInterval    = flag.Duration("interval", 30*time.Second, "Automatic background analysis interval (0 to disable)")
	)
	flag.Parse()

	logger := observability.NewJSONLogger("ops-agent", os.Stdout)
	agent := opsagent.NewAgent(opsagent.Config{
		CoordinatorURL:  *coordURL,
		AlertmanagerURL: *alertmanagerURL,
		Logger:          logger,
	})

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if *evalInterval > 0 {
		go func() {
			ticker := time.NewTicker(*evalInterval)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					if _, err := agent.Analyze(ctx); err != nil {
						logger.Warn("ops_agent_analyze_error", "error", err.Error())
					}
				}
			}
		}()
	}

	httpSrv := &http.Server{
		Addr:    *listenAddr,
		Handler: agent.HTTPHandler(),
	}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(shutdownCtx)
	}()

	logger.Info("ops_agent_listening", "addr", *listenAddr, "coordinator", *coordURL)
	if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("[ops-agent] HTTP error: %v", err)
	}
}

func envOr(k, fallback string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return fallback
}
