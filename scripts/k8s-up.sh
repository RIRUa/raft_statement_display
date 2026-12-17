#!/usr/bin/env bash
# kind クラスタを用意し、イメージをビルドしてデプロイする。繰り返し実行してよい。
set -euo pipefail
cd "$(dirname "$0")/.."

# 普段使いの kubeconfig には触れない。
mkdir -p .kube
export KUBECONFIG="$PWD/.kube/config"
cluster=raft

if ! kind get clusters 2>/dev/null | grep -qx "$cluster"; then
  kind create cluster --name "$cluster"
fi
kind export kubeconfig --name "$cluster"

docker build -t raft-node:dev app
docker build -t raft-web:dev web
kind load docker-image --name "$cluster" raft-node:dev raft-web:dev

# Web から増減した後の台数を、マニフェストの初期値で上書きしない。
replicas=$(kubectl -n raft get statefulset raft -o jsonpath='{.spec.replicas}' 2>/dev/null || echo 5)
first_time=$(kubectl -n raft get deployment raft-web -o name 2>/dev/null || true)
kubectl kustomize manifest | sed "s/^  replicas: 5$/  replicas: ${replicas}/" | kubectl apply -f -

# タグが固定なので、更新時は Pod を作り直して新しいイメージを使わせる。
if [ -n "$first_time" ]; then
  kubectl -n raft rollout restart statefulset/raft deployment/raft-web
fi
kubectl -n raft rollout status statefulset/raft --timeout=180s
kubectl -n raft rollout status deployment/raft-web --timeout=180s
echo "完了。'mise run k8s:open' を実行して http://localhost:3100 を開いてください"
