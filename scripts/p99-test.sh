#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

TARGET="${TARGET_URL:-}"
KEYSPACE="${KEYSPACE:-1000}"
MODE="all"

while [ $# -gt 0 ]; do
  case "$1" in
    --target)
      TARGET="$2"
      shift 2
      ;;
    --keyspace)
      KEYSPACE="$2"
      shift 2
      ;;
    --spike-only)
      MODE="spike"
      shift
      ;;
    *)
      echo "Unknown flag: $1 (supported: --target <url>, --keyspace <n>, --spike-only)"
      exit 1
      ;;
  esac
done

if [ -z "$TARGET" ]; then
  if command -v minikube >/dev/null 2>&1 && minikube status >/dev/null 2>&1; then
    MK_IP="$(minikube ip 2>/dev/null || true)"
    if [ -n "$MK_IP" ] && curl -sf "http://${MK_IP}:30080/health" >/dev/null 2>&1; then
      TARGET="http://${MK_IP}:30080"
    fi
  fi
fi
TARGET="${TARGET:-http://localhost:8080}"

echo "==> Checking Coordinator health at ${TARGET}/health..."
if ! curl -sf "${TARGET}/health"; then
  echo ""
  echo "ERROR: Coordinator is not reachable at ${TARGET}"
  echo "Start it first with ./scripts/k8s-up.sh or ./scripts/dev-up.sh"
  exit 1
fi
echo ""

RUNNER_BIN="/tmp/cloudarch-ycsb-runner"
trap 'rm -f "$RUNNER_BIN"' EXIT
echo "==> Building YCSB runner..."
go build -o "$RUNNER_BIN" ./benchmarks/ycsb/runner.go

if [ "$MODE" = "all" ]; then
  echo ""
  echo "==> [Phase 1/3] Baseline Workload A (50/50 R/W, 8 threads, 3,000 ops)..."
  "$RUNNER_BIN" -target "$TARGET" -workload A -ops 3000 -threads 8 -keyspace "$KEYSPACE"
fi

echo ""
echo "==> [Phase 2/3] Latency Spike Workload A (50/50 R/W, 48 threads, 15,000 ops)..."
"$RUNNER_BIN" -target "$TARGET" -workload A -ops 15000 -threads 48 -keyspace "$KEYSPACE"

if [ "$MODE" = "all" ]; then
  echo ""
  echo "==> [Phase 3/3] Read-Heavy Sustained Workload B (95/5 R/W, 24 threads, 10,000 ops)..."
  "$RUNNER_BIN" -target "$TARGET" -workload B -ops 10000 -threads 24 -keyspace "$KEYSPACE"
fi

echo ""
echo "==> Coordinator /metrics summary:"
curl -sf "${TARGET}/metrics" | grep -E "^kv_(http_requests_total|http_errors_total|cluster_shards_active|cluster_shards_unhealthy)" | head -n 20 || true
