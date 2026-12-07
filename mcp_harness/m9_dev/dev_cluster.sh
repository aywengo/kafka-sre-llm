#!/bin/bash
# The M9-3 development cluster: kind cluster kafka-sre-m9dev with Strimzi and the harness's Kafka, topics, users and
# clients (no Argo CD). Development only, never a gate. M9_CLUSTER_NAME names another cluster built the same way (G4's
# own cluster, for one): its context is kind-<name> and its kubeconfig work/m9_3_dev/<name>/kubeconfig. With the variable
# unset, the name is kafka-sre-m9dev, the context kind-kafka-sre-m9dev and the kubeconfig work/m9_3_dev/kubeconfig.
#   dev_cluster.sh up       create it (or finish a partial one) and wait until healthy
#   dev_cluster.sh health   one line per check; exit 0 when all pass
#   dev_cluster.sh env      print the two variables that point lib.sh and the fault scripts at this cluster
#   dev_cluster.sh argocd   add Argo CD v3.6.1 core, the git daemon and the kafka-topics Application (ARGOCD_CORE: the
#                           pinned core-install.yaml, checked against its lock entry by render_dev.py)
# The cluster has its own kubeconfig file (default work/m9_3_dev/kubeconfig, mode 600, git-ignored); every kubectl
# call names that file and the context kind-<name>, and kind writes only that file, so the current context of the
# default kubeconfig does not change. Images must already be in Docker (lib.sh's IMAGES; no download here).
# The operator manifest comes from STRIMZI_YAML (a Strimzi 1.3.1 install YAML) or STRIMZI_CHART (a local
# strimzi-kafka-operator chart archive, rendered with `helm template`, operator image 1.3.1).
set -uo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../.." && pwd)"
DEV_CLUSTER="${M9_CLUSTER_NAME:-kafka-sre-m9dev}"
[[ "$DEV_CLUSTER" =~ ^[a-z0-9]([-a-z0-9]{0,40}[a-z0-9])?$ ]] || { echo "M9_CLUSTER_NAME: not a kind cluster name" >&2; exit 2; }
if [ "$DEV_CLUSTER" = kafka-sre-m9dev ]; then DEV_KCFG="$REPO/work/m9_3_dev/kubeconfig"
else DEV_KCFG="$REPO/work/m9_3_dev/$DEV_CLUSTER/kubeconfig"; fi
export MCP_HARNESS_EXPECT_CONTEXT="kind-$DEV_CLUSTER"
export MCP_HARNESS_KUBECONFIG="${M9DEV_KUBECONFIG:-$DEV_KCFG}"
export MCP_HARNESS_GEN="${M9DEV_GEN:-$REPO/work/m9_3_dev}"
HARNESS_CTX_CHECK=defer  # the file may not exist yet (up); check_context runs before the first kubectl call
source "$HERE/../lib.sh"
DEV_IMAGES=(quay.io/strimzi/operator:1.3.1 quay.io/strimzi/kafka:1.3.1-kafka-4.3.2)
DEV_ARGO_IMAGES=(quay.io/argoproj/argocd:v3.6.1 public.ecr.aws/docker/library/redis:8.10.1-alpine)

kindnet_resources() {  # as cluster.sh: kindnet's CPU limit to 2 (see lib.sh, Cluster DNS)
  local cur
  cur=$(K -n kube-system get ds kindnet -o jsonpath='{.spec.template.spec.containers[0].resources.limits.cpu}' 2>/dev/null)
  [ "$cur" = 2 ] && return 0
  log "kindnet: CPU limit ${cur:-none} -> 2"
  K -n kube-system patch ds kindnet --type strategic --patch-file "$HARNESS/manifests/kindnet-resources.json" >/dev/null || return 1
  K -n kube-system rollout status ds/kindnet --timeout=180s >/dev/null
}

argo_installed() { K -n argocd get applications.argoproj.io kafka-topics -o name >/dev/null 2>&1; }
argo_synced() { [ "$(app_field '{.status.sync.status}')" = Synced ]; }
argo_healthy() { [ "$(app_field '{.status.health.status}')" = Healthy ]; }
argo_ok() { argo_synced && argo_healthy; }

load_images() {  # load_images IMAGE...: single-platform archives into the node (see cluster.sh); never a pull
  local i tar
  mkdir -p "$GEN/images"
  for i in "$@"; do
    docker image inspect "$i" >/dev/null 2>&1 || { echo "missing image $i: no download here; stop" >&2; return 1; }
    tar="$GEN/images/$(echo "$i" | tr '/:' '__').tar"
    [ -f "$tar" ] || docker save --platform linux/arm64 -o "$tar" "$i" || return 1
    log "loading $i into the node"; kind load image-archive --name "$DEV_CLUSTER" "$tar" || return 1
  done
}

kafka_ready() { [ "$(K -n kafka get kafka kafka -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}')" = True ]; }

healthy() {
  local ok=0 v
  check() { if eval "$2" >/dev/null 2>&1; then echo "  ok   $1"; else echo "  FAIL $1"; ok=1; fi; }
  check "operator ready" "deploy_ready kafka strimzi-cluster-operator"
  check "Kafka kafka Ready" kafka_ready
  check "3 broker pods ready" "[ \"\$(K -n kafka get pods -l strimzi.io/pool-name=broker -o jsonpath='{range .items[*]}{.status.containerStatuses[0].ready}{\"\\n\"}{end}' | grep -c true)\" = 3 ]"
  check "only pool broker" "[ \"\$(K -n kafka get kafkanodepools -o name | wc -l | tr -d ' ')\" = 1 ]"
  check "entity operator ready" "deploy_ready kafka kafka-entity-operator"
  check "producer ready" "deploy_ready kafka orders-producer"
  check "consumer ready" "deploy_ready kafka orders-consumer"
  check "topics orders, payments, inventory Ready" "[ \"\$(K -n kafka get kafkatopics orders payments inventory -o jsonpath='{range .items[*]}{.status.conditions[?(@.type==\"Ready\")].status}{\"\\n\"}{end}' | grep -c True)\" = 3 ]"
  check "no fault objects left" "[ -z \"\$(K -n kafka get kafkatopics,kafkanodepools,networkpolicies -l m9-dev/fault=true -o name)\" ]"
  check "no under-replicated partitions" "[ \"\$(urp_count)\" = 0 ]"
  v=$(group_lag orders-consumer); check "orders-consumer lag below 300 (now ${v:-unknown})" "[ -n \"$v\" ] && [ \"$v\" -lt 300 ]"
  if argo_installed; then
    check "git daemon ready" "deploy_ready argocd gitserver"
    check "Argo CD app Synced" argo_synced
    check "Argo CD app Healthy" argo_healthy
  fi
  return $ok
}

operator_manifest() {
  local out="$GEN/strimzi-operator.yaml"
  if [ -n "${STRIMZI_YAML:-}" ]; then
    "$PY" "$HERE/render_dev.py" --strimzi-yaml "$STRIMZI_YAML" "$out"
  elif [ -n "${STRIMZI_CHART:-}" ]; then
    helm template strimzi "$STRIMZI_CHART" --namespace kafka --include-crds \
      --set defaultImageTag=1.3.1 --set image.imagePullPolicy=IfNotPresent > "$GEN/strimzi-helm.yaml" || return 1
    "$PY" "$HERE/render_dev.py" --helm-template "$GEN/strimzi-helm.yaml" "$out"
  else
    echo "set STRIMZI_YAML (a Strimzi 1.3.1 install YAML) or STRIMZI_CHART (a local strimzi-kafka-operator chart)" >&2
    return 1
  fi
}

cmd_up() {
  local i tar
  for i in "${DEV_IMAGES[@]}" kindest/node:v1.32.2; do
    docker image inspect "$i" >/dev/null 2>&1 || { echo "missing image $i: no download here; stop" >&2; exit 1; }
  done
  mkdir -p "$GEN/images"
  operator_manifest || exit 1
  if kind get clusters 2>/dev/null | grep -qx "$DEV_CLUSTER"; then
    log "cluster $DEV_CLUSTER exists"
  else
    mkdir -p "$(dirname "$KCFG")"
    ( umask 077; kind create cluster --name "$DEV_CLUSTER" --config "$HARNESS/manifests/kind-config.yaml" --kubeconfig "$KCFG" ) || exit 1
  fi
  chmod 600 "$KCFG"
  check_context  # before the first kubectl call
  for i in "${DEV_IMAGES[@]}"; do
    tar="$GEN/images/$(echo "$i" | tr '/:' '__').tar"
    [ -f "$tar" ] || docker save --platform linux/arm64 -o "$tar" "$i" || exit 1
    log "loading $i into the node"; kind load image-archive --name "$DEV_CLUSTER" "$tar" || exit 1
  done
  kindnet_resources || exit 1
  K create namespace kafka --dry-run=client -o yaml | K apply -f - >/dev/null
  log "Strimzi operator (image 1.3.1)"
  K apply --server-side --force-conflicts -n kafka -f "$GEN/strimzi-operator.yaml" >/dev/null || exit 1
  wait_until 300 "operator ready" deploy_ready kafka strimzi-cluster-operator || exit 1
  log "Kafka cluster, topics and users"
  K apply -f "$HARNESS/manifests/kafka.yaml" >/dev/null || exit 1
  wait_until 900 "Kafka kafka Ready" kafka_ready || exit 1
  K apply -f "$HARNESS/manifests/gitops/kafka/topics.yaml" -f "$HARNESS/manifests/gitops/kafka/users.yaml" >/dev/null || exit 1
  wait_until 300 "secret app-consumer" K -n kafka get secret app-consumer -o name || exit 1
  K apply -f "$HARNESS/manifests/clients.yaml" >/dev/null || exit 1
  wait_until 600 "healthy" healthy || { healthy; exit 1; }
  log "up: done"
}

cmd_argocd() {
  check_context || exit 1
  local core="$GEN/argocd-core.yaml" i
  for i in "${DEV_ARGO_IMAGES[@]}"; do
    docker image inspect "$i" >/dev/null 2>&1 || { echo "missing image $i: no download here; stop" >&2; exit 1; }
  done
  if [ ! -f "$core" ]; then
    [ -n "${ARGOCD_CORE:-}" ] || { echo "set ARGOCD_CORE (the pinned Argo CD v3.6.1 core-install.yaml)" >&2; exit 1; }
    "$PY" "$HERE/render_dev.py" --argocd-core "$ARGOCD_CORE" "${DEV_ARGO_IMAGES[@]/#/--allow-image=}" "$core" || exit 1
  fi
  load_images "${DEV_ARGO_IMAGES[@]}" || exit 1
  K create namespace argocd --dry-run=client -o yaml | K apply -f - >/dev/null
  log "Argo CD v3.6.1 core"
  K apply --server-side --force-conflicts -n argocd -f "$core" >/dev/null || exit 1
  K -n argocd create configmap gitops-content --from-file="$HARNESS/manifests/gitops/kafka" --dry-run=client -o yaml \
    | K apply -f - >/dev/null || exit 1
  wait_until 300 "Argo CD repo server ready" deploy_ready argocd argocd-repo-server || exit 1
  K apply -f "$HARNESS/manifests/argocd.yaml" >/dev/null || exit 1
  wait_until 300 "git daemon ready" deploy_ready argocd gitserver || exit 1
  wait_until 600 "Argo CD app Synced and Healthy" argo_ok || { healthy; exit 1; }
  log "argocd: done"
}

case "${1:-}" in
  up) cmd_up ;;
  argocd) cmd_argocd ;;
  health) check_context && healthy ;;
  env) echo "MCP_HARNESS_EXPECT_CONTEXT=$CTX MCP_HARNESS_KUBECONFIG=$KCFG" ;;
  *) echo "usage: $0 up|health|env|argocd" >&2; exit 2 ;;
esac
