#!/usr/bin/env bash
# Runs the acceptance scenarios in parallel namespaces of a dedicated kind
# cluster. It never reads or changes the default kubeconfig.
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
manifests=$root/test/e2e/manifests
router_chart=${ROUTER_CHART:-$root/../llm-d-router/config/charts/llm-d-router-standalone}
work=${E2E_WORKDIR:-/tmp/icanary-e2e}
cluster=icanary-e2e
kind=${KIND:-kind}
mkdir -p "$work"
export KUBECONFIG=$work/kubeconfig

load_image() {
  docker save --platform "linux/$(go env GOARCH)" "$1" -o "$work/$2.tar"
  "$kind" load image-archive "$work/$2.tar" --name "$cluster"
}

build_binary_image() {
  mkdir -p "$work/$2"
  CGO_ENABLED=0 go build -C "$root" -o "$work/$2/app" "$1"
  printf 'FROM scratch\nCOPY app /app\nUSER 65532:65532\nENTRYPOINT ["/app"]\n' > "$work/$2/Dockerfile"
  docker build -q -t "$3" "$work/$2"
  load_image "$3" "$2"
}

prepare() {
  if ! "$kind" get clusters | grep -qx "$cluster"; then
    "$kind" create cluster --name "$cluster" --image kindest/node:v1.31.12 --config "$manifests/kind.yaml" --kubeconfig "$KUBECONFIG" --wait 90s
    local loads=() load
    load_image ghcr.io/llm-d/llm-d-router-endpoint-picker:dev epp & loads+=($!)
    load_image ghcr.io/llm-d/llm-d-inference-sim:v1.1.0 sim & loads+=($!)
    load_image prom/prometheus:v3.17.0 prometheus & loads+=($!)
    load_image envoyproxy/envoy:distroless-v1.40.2 envoy & loads+=($!)
    for load in "${loads[@]}"; do wait "$load"; done
  fi
  build_binary_image ./cmd/manager manager inference-canary:e2e
  build_binary_image ./test/e2e/loadgen loadgen inference-canary-loadgen:e2e
  kubectl apply -f "$manifests/prometheus.yaml" -f "$root/config/crd"
  kubectl -n monitoring rollout status deployment/prometheus --timeout=120s
}

sim() {
  sed "s/VERSION/$1/g; s/REPLICAS/$2/" "$manifests/sim.yaml"
}

status() {
  kubectl -n "$1" get inferencecanary sim -o jsonpath="{.status.$2}"
}

wait_status() {
  local ns=$1 field=$2 want=$3 deadline=$((SECONDS + $4))
  until [[ $(status "$ns" "$field") =~ ^($want)$ ]]; do
    if ((SECONDS > deadline)); then
      echo "$ns: $field is '$(status "$ns" "$field")', want '$want': $(status "$ns" message)"
      return 1
    fi
    sleep 1
  done
}

install() {
  local ns=$1
  kubectl delete namespace "$ns" --ignore-not-found --wait
  kubectl create namespace "$ns"
  mkdir -p "$work/overlay-$ns"
  ln -sfn "$root/config" "$work/config"
  cat > "$work/overlay-$ns/kustomization.yaml" <<YAML
namespace: $ns
resources: [../config]
images: [{name: inference-canary, newTag: e2e}]
YAML
  kubectl kustomize --load-restrictor LoadRestrictionsNone "$work/overlay-$ns" | kubectl apply -f -
  helm upgrade --install router "$router_chart" -n "$ns" -f "$manifests/router-values.yaml" > /dev/null
  sim v1 2 | kubectl -n "$ns" apply -f -
  sim v2 0 | kubectl -n "$ns" apply -f -
  kubectl -n "$ns" apply -f "$manifests/stray.yaml" -f "$manifests/canary.yaml"
  kubectl -n "$ns" rollout status deployment/inference-canary deployment/router-epp deployment/sim-v1 --timeout=60s
  wait_status "$ns" phase Stable 60
  kubectl -n "$ns" apply -f "$manifests/loadgen.yaml"
  # Stable needs a warm cache and one full analysis window of traffic.
  sleep 45
}

start_rollout() {
  kubectl -n "$1" patch inferencecanary sim --type merge -p '{"spec":{"canary":{"deploymentRef":{"name":"sim-v2"}}}}'
}

degrade_canary() {
  local ns=$1 change=$2 pod
  for pod in $(kubectl -n "$ns" get pods -l revision=v2 -o name); do
    kubectl create --raw "/api/v1/namespaces/$ns/pods/${pod#pod/}:8000/proxy/admin/config" -f - <<< "$change" > /dev/null
  done
}

assert_stray_unused() {
  local served
  served=$(kubectl get --raw "/api/v1/namespaces/$1/pods/stray:8000/proxy/metrics" | awk '/^vllm:request_success_total/ {sum += $NF} END {print sum + 0}')
  [[ $served == 0 ]] || { echo "$1: the pending pod served $served requests"; return 1; }
}

assert_no_client_errors() {
  local results
  results=$(kubectl -n "$1" logs loadgen --tail=1)
  [[ $results == *"revision v2"* && $results != *error* ]] || { echo "$1: client results: $results"; return 1; }
}

assert_replicas() {
  local got
  got=$(kubectl -n "$1" get deployment "$2" -o jsonpath='{.spec.replicas}')
  [[ $got == "$3" ]] || { echo "$1: $2 has $got replicas, want $3"; return 1; }
}

healthy() {
  local ns=e2e-healthy
  install $ns
  start_rollout $ns
  wait_status $ns phase 'ScalingUp|Switching' 900
  kubectl -n $ns delete pod -l app.kubernetes.io/name=inference-canary --grace-period=0 --force
  wait_status $ns stable.version v2 240
  wait_status $ns phase Stable 240
  assert_replicas $ns sim-v1 0
  assert_replicas $ns sim-v2 2
  assert_no_client_errors $ns
  assert_stray_unused $ns
}

degraded() {
  local ns=$1 change=$2
  install "$ns"
  start_rollout "$ns"
  wait_status "$ns" currentStep 5 900
  degrade_canary "$ns" "$change"
  wait_status "$ns" phase RolledBack 600
  assert_replicas "$ns" sim-v1 2
  assert_replicas "$ns" sim-v2 0
  assert_stray_unused "$ns"
}

report() {
  kubectl -n "$1" get events --field-selector involvedObject.kind=InferenceCanary \
    --sort-by=.metadata.creationTimestamp -o custom-columns=TIME:.metadata.creationTimestamp,REASON:.reason,MESSAGE:.message
  kubectl -n "$1" logs loadgen --tail=1
}

prepare
healthy > "$work/healthy.log" 2>&1 & healthy_pid=$!
degraded e2e-slow '{"latencies":{"inter-token-latency":"15ms"}}' > "$work/slow.log" 2>&1 & slow_pid=$!
degraded e2e-errors '{"failure-injection-rate":40,"failure-types":["server_error"]}' > "$work/errors.log" 2>&1 & errors_pid=$!

result=0
for scenario in healthy slow errors; do
  pid=${scenario}_pid
  if wait "${!pid}"; then
    echo "PASS $scenario"
  else
    echo "FAIL $scenario: $(tail -n 3 "$work/$scenario.log")"
    result=1
  fi
  report "e2e-$scenario"
done
echo "delete the cluster with: $kind delete cluster --name $cluster"
exit $result
