#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

if [ -f "$ROOT_DIR/.env" ]; then
  set -a
  # shellcheck disable=SC1091
  source "$ROOT_DIR/.env"
  set +a
fi

DATA_DIR="${DATA_DIR:-/tmp/cloudarch-local-data}"
LOG_DIR="${LOG_DIR:-/tmp/cloudarch-local-logs}"
START_MONITORING=true
START_AUTOSCALER=false

for arg in "$@"; do
  case "$arg" in
    --no-monitoring) START_MONITORING=false ;;
    --with-autoscaler) START_AUTOSCALER=true ;;
    *) echo "Unknown flag: $arg (supported: --no-monitoring, --with-autoscaler)"; exit 1 ;;
  esac
done

mkdir -p "$ROOT_DIR/bin" "$DATA_DIR" "$LOG_DIR"

echo "==> Building Go binaries..."
go build -o "$ROOT_DIR/bin/coordinator" ./cmd/coordinator
go build -o "$ROOT_DIR/bin/shard" ./cmd/shard
go build -o "$ROOT_DIR/bin/ops-agent" ./cmd/ops-agent
go build -o "$ROOT_DIR/bin/mcp-server" ./cmd/mcp-server
go build -o "$ROOT_DIR/bin/analyst-agent" ./cmd/analyst-agent
go build -o "$ROOT_DIR/bin/autoscaler" ./cmd/autoscaler

PIDS=()
cleanup() {
  echo ""
  echo "==> Shutting down local CloudArch processes..."
  for pid in "${PIDS[@]:-}"; do
    if kill -0 "$pid" 2>/dev/null; then
      kill "$pid" 2>/dev/null || true
    fi
  done
  wait 2>/dev/null || true
}
trap cleanup EXIT INT TERM

if [ "$START_MONITORING" = true ] && command -v docker >/dev/null 2>&1; then
  echo "==> Starting Prometheus, Alertmanager, and Grafana..."
  (cd "$ROOT_DIR/infra/monitoring" && docker compose up -d)
fi

echo "==> Starting Coordinator on :8080..."
"$ROOT_DIR/bin/coordinator" -port 8080 -vnodes 200 -write-quorum 2 -read-quorum 2 \
  > "$LOG_DIR/coordinator.log" 2>&1 &
PIDS+=($!)

for _ in $(seq 1 30); do
  if curl -sf http://localhost:8080/health >/dev/null 2>&1; then
    break
  fi
  sleep 0.2
done

echo "==> Starting Shard Group 1 (leader :8081/:9091, followers :8082/:9092, :8083/:9093)..."
"$ROOT_DIR/bin/shard" -id shard-1 -replica-id shard-1-leader -role leader \
  -port 8081 -grpc-port 9091 -peers localhost:9092,localhost:9093 \
  -coord http://localhost:8080 -data-dir "$DATA_DIR" > "$LOG_DIR/shard-1-leader.log" 2>&1 &
PIDS+=($!)

"$ROOT_DIR/bin/shard" -id shard-1 -replica-id shard-1-f1 -role follower \
  -port 8082 -grpc-port 9092 -leader-addr localhost:9091 \
  -coord http://localhost:8080 -data-dir "$DATA_DIR" > "$LOG_DIR/shard-1-f1.log" 2>&1 &
PIDS+=($!)

"$ROOT_DIR/bin/shard" -id shard-1 -replica-id shard-1-f2 -role follower \
  -port 8083 -grpc-port 9093 -leader-addr localhost:9091 \
  -coord http://localhost:8080 -data-dir "$DATA_DIR" > "$LOG_DIR/shard-1-f2.log" 2>&1 &
PIDS+=($!)

echo "==> Starting Shard Group 2 (leader :8084/:9094, followers :8085/:9095, :8086/:9096)..."
"$ROOT_DIR/bin/shard" -id shard-2 -replica-id shard-2-leader -role leader \
  -port 8084 -grpc-port 9094 -peers localhost:9095,localhost:9096 \
  -coord http://localhost:8080 -data-dir "$DATA_DIR" > "$LOG_DIR/shard-2-leader.log" 2>&1 &
PIDS+=($!)

"$ROOT_DIR/bin/shard" -id shard-2 -replica-id shard-2-f1 -role follower \
  -port 8085 -grpc-port 9095 -leader-addr localhost:9094 \
  -coord http://localhost:8080 -data-dir "$DATA_DIR" > "$LOG_DIR/shard-2-f1.log" 2>&1 &
PIDS+=($!)

"$ROOT_DIR/bin/shard" -id shard-2 -replica-id shard-2-f2 -role follower \
  -port 8086 -grpc-port 9096 -leader-addr localhost:9094 \
  -coord http://localhost:8080 -data-dir "$DATA_DIR" > "$LOG_DIR/shard-2-f2.log" 2>&1 &
PIDS+=($!)

echo "==> Starting Ops Agent on :8095 and MCP Server on :8090..."
"$ROOT_DIR/bin/ops-agent" -coordinator http://localhost:8080 -listen :8095 \
  > "$LOG_DIR/ops-agent.log" 2>&1 &
PIDS+=($!)

"$ROOT_DIR/bin/mcp-server" -coordinator http://localhost:8080 -http :8090 -token "${MCP_AUTH_TOKEN:-dev-secret}" -scopes "${MCP_ALLOWED_SCOPES:-read,write,delete}" \
  > "$LOG_DIR/mcp-server.log" 2>&1 &
PIDS+=($!)

echo "==> Starting Agentic Analyst on :8096..."
"$ROOT_DIR/bin/analyst-agent" -mcp-url http://localhost:8090/mcp -mcp-token "${MCP_AUTH_TOKEN:-dev-secret}" -listen :8096 \
  > "$LOG_DIR/analyst-agent.log" 2>&1 &
PIDS+=($!)

if [ "$START_AUTOSCALER" = true ]; then
  echo "==> Starting Latency Autoscaler..."
  "$ROOT_DIR/bin/autoscaler" -coordinator http://localhost:8080 -interval 10s \
    > "$LOG_DIR/autoscaler.log" 2>&1 &
  PIDS+=($!)
fi

sleep 2
echo ""
echo "=========================================================="
echo " CloudArch Local Cluster Running!"
echo "----------------------------------------------------------"
echo " Coordinator API : http://localhost:8080  (/health, /version, /metrics)"
echo " Shards HTTP     : http://localhost:8081..8086"
echo " Ops Agent API   : http://localhost:8095  (/api/v1/ops/proposals)"
echo " MCP HTTP Server : http://localhost:8090/mcp (Bearer ${MCP_AUTH_TOKEN:-dev-secret})"
ANALYST_MODE="deterministic (offline)"
if [ -n "${LLM_API_KEY:-}" ] || [ -n "${LLM_API_URL:-}" ]; then
  ANALYST_MODE="llm (model=${LLM_MODEL:-gpt-4o-mini})"
fi
echo " Analyst Agent API : http://localhost:8096  (/api/v1/analyst/ask, /health) [$ANALYST_MODE]"
if [ "$START_MONITORING" = true ]; then
echo " Prometheus      : http://localhost:9090"
echo " Alertmanager    : http://localhost:9093"
echo " Grafana         : http://localhost:3000  (admin / admin)"
fi
echo " Logs            : $LOG_DIR/*.log"
echo "=========================================================="
echo "Press Ctrl+C to stop all local services."

wait
