#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

echo "==> Checking Minikube cluster..."
if ! minikube status >/dev/null 2>&1; then
  minikube start --cpus=4 --memory=4096 --cni=calico
fi

echo "==> Building cloudarch-kv:local image inside Minikube..."
minikube image build -t cloudarch-kv:local .

echo "==> Applying namespace..."
kubectl apply -f infra/k8s/00-namespace.yaml

echo "==> Syncing monitoring ConfigMaps from infra/monitoring/..."
kubectl create configmap prometheus-alerts \
  --from-file=alerts.yml=infra/monitoring/alerts.yml \
  -n cloudarch-kv --dry-run=client -o yaml | kubectl apply -f -

kubectl create configmap alertmanager-config \
  --from-file=alertmanager.yml=infra/monitoring/alertmanager.yml \
  -n cloudarch-kv --dry-run=client -o yaml | kubectl apply -f -

kubectl create configmap grafana-datasources \
  --from-file=prometheus.yml=infra/monitoring/grafana/provisioning/datasources/prometheus.yml \
  -n cloudarch-kv --dry-run=client -o yaml | kubectl apply -f -

kubectl create configmap grafana-dashboards-prov \
  --from-file=dashboards.yml=infra/monitoring/grafana/provisioning/dashboards/dashboards.yml \
  -n cloudarch-kv --dry-run=client -o yaml | kubectl apply -f -

kubectl create configmap grafana-dashboard-json \
  --from-file=cluster-overview.json=infra/monitoring/grafana/dashboards/cluster-overview.json \
  -n cloudarch-kv --dry-run=client -o yaml | kubectl apply -f -

echo "==> Applying Kubernetes manifests..."
kubectl apply -f infra/k8s/

echo "==> Waiting for Coordinator, Shards, Monitoring, Ops Agent, and MCP Server..."
kubectl rollout status deployment/coordinator -n cloudarch-kv --timeout=120s
kubectl rollout status statefulset/shard-1 -n cloudarch-kv --timeout=180s
kubectl rollout status statefulset/shard-2 -n cloudarch-kv --timeout=180s
kubectl rollout status deployment/prometheus -n cloudarch-kv --timeout=120s
kubectl rollout status deployment/grafana -n cloudarch-kv --timeout=120s
kubectl rollout status deployment/ops-agent -n cloudarch-kv --timeout=120s
kubectl rollout status deployment/mcp-server -n cloudarch-kv --timeout=120s

MINIKUBE_IP="$(minikube ip)"
echo ""
echo "=========================================================="
echo " CloudArch Minikube Cluster Ready! (IP: $MINIKUBE_IP)"
echo "----------------------------------------------------------"
echo " Coordinator API : http://${MINIKUBE_IP}:30080  (or: minikube service coordinator -n cloudarch-kv --url)"
echo " Grafana         : http://${MINIKUBE_IP}:30300  (admin / admin)"
echo " Prometheus      : http://${MINIKUBE_IP}:30900"
echo " Alertmanager    : http://${MINIKUBE_IP}:30093"
echo " Ops Agent       : http://${MINIKUBE_IP}:30095"
echo " MCP Server      : http://${MINIKUBE_IP}:30090/mcp"
echo "=========================================================="
