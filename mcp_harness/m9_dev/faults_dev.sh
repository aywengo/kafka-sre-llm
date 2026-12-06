#!/bin/bash
# The faults of the M9-3 development scenarios (development only; never a gate). Run against the dev cluster only:
# the caller sets MCP_HARNESS_EXPECT_CONTEXT=kind-kafka-sre-m9dev and MCP_HARNESS_KUBECONFIG=<the dev kubeconfig>
# (dev_cluster.sh env prints them; run_dev.py sets them), and lib.sh checks that context before any kubectl call.
#   faults_dev.sh inject|verify|revert VARIANT
# No fault cordons a node, changes an image, touches another namespace or deletes a PVC, a Secret, the Kafka resource
# or the node pool broker. Objects a fault creates carry the label m9-dev/fault=true; revert deletes them and puts
# changed objects back from mcp_harness/manifests.
set -u  # no pipefail: a predicate ending in grep -q must not fail on SIGPIPE upstream
source "$(dirname "$0")/../lib.sh"
action=${1:-} variant=${2:-}
M="$ROOT/mcp_harness/manifests"
ready_status() { K -n kafka get "$1" "$2" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null; }
consumer_pod() {  # the newest orders-consumer pod that is not terminating (kubectl's jsonpath has no negation)
  K -n kafka get pods -l app=orders-consumer --sort-by=.metadata.creationTimestamp \
    -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.metadata.deletionTimestamp}{"\n"}{end}' | awk 'NF == 1 { p = $1 } END { print p }'
}

case "$action:$variant" in
  inject:producer_scaled_to_zero) K -n kafka scale deploy orders-producer --replicas=0 >/dev/null ;;
  verify:producer_scaled_to_zero)
    [ "$(K -n kafka get deploy orders-producer -o jsonpath='{.spec.replicas}')" = 0 ] \
      && [ -z "$(K -n kafka get pods -l app=orders-producer -o name)" ] ;;
  revert:producer_scaled_to_zero) K -n kafka replace -f "$M/clients.yaml" >/dev/null ;;

  inject:topic_invalid_cleanup_policy)
    K -n kafka patch kafkatopic orders --type merge -p '{"spec":{"config":{"cleanup.policy":"compactt"}}}' >/dev/null ;;
  verify:topic_invalid_cleanup_policy|verify:topic_partitions_decrease) [ "$(ready_status kafkatopic orders)" = False ] ;;
  revert:topic_invalid_cleanup_policy|revert:topic_partitions_decrease)
    K -n kafka replace -f "$M/kafka.yaml" >/dev/null
    wait_until 180 "topic orders Ready" sh -c "[ \"\$(kubectl --kubeconfig '$KCFG' --context $CTX -n kafka get kafkatopic orders -o jsonpath='{.status.conditions[?(@.type==\"Ready\")].status}')\" = True ]" >/dev/null ;;

  inject:topic_rf_above_brokers)
    K apply -f - >/dev/null <<'EOF'
apiVersion: kafka.strimzi.io/v1
kind: KafkaTopic
metadata:
  name: audit-log
  namespace: kafka
  labels:
    strimzi.io/cluster: kafka
    m9-dev/fault: "true"
spec:
  partitions: 1
  replicas: 4
EOF
    ;;
  verify:topic_rf_above_brokers) [ "$(ready_status kafkatopic audit-log)" = False ] ;;
  revert:topic_rf_above_brokers) K -n kafka delete kafkatopic -l m9-dev/fault=true --ignore-not-found >/dev/null ;;

  inject:nodepool_wrong_cluster_label)
    K apply -f - >/dev/null <<'EOF'
apiVersion: kafka.strimzi.io/v1
kind: KafkaNodePool
metadata:
  name: pool-c
  namespace: kafka
  labels:
    strimzi.io/cluster: kafka-main
    m9-dev/fault: "true"
spec:
  replicas: 1
  roles: [broker]
  storage:
    type: ephemeral
  resources:
    requests: {cpu: 100m, memory: 640Mi}
    limits: {memory: 1Gi}
EOF
    ;;
  verify:nodepool_wrong_cluster_label)
    K -n kafka get kafkanodepool pool-c -o name >/dev/null 2>&1 && [ -z "$(K -n kafka get pods -l strimzi.io/pool-name=pool-c -o name)" ] ;;
  revert:nodepool_wrong_cluster_label) K -n kafka delete kafkanodepool -l m9-dev/fault=true --ignore-not-found >/dev/null ;;

  inject:consumer_egress_denied)
    K apply -f - >/dev/null <<'EOF'
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: deny-consumer-egress
  namespace: kafka
  labels:
    m9-dev/fault: "true"
spec:
  podSelector:
    matchLabels: {app: orders-consumer}
  policyTypes: [Egress]
  egress: []
EOF
    K -n kafka rollout restart deploy/orders-consumer >/dev/null ;;
  verify:consumer_egress_denied)  # the new pod's log (the old pod, also cut off, logs the same errors before it goes)
    pod=$(consumer_pod)
    [ -n "$pod" ] && K -n kafka logs "$pod" --tail=300 2>/dev/null \
      | grep -Eq "DNS resolution failed|resolvable|TimeoutException|disconnected|UnknownHost" \
      && ! group_has_members orders-consumer ;;
  revert:consumer_egress_denied)
    K -n kafka delete networkpolicy -l m9-dev/fault=true --ignore-not-found >/dev/null
    K -n kafka rollout restart deploy/orders-consumer >/dev/null ;;

  inject:consumer_oomkilled)
    K -n kafka set resources deploy/orders-consumer -c consumer --requests=memory=64Mi --limits=memory=64Mi >/dev/null
    K -n kafka set env deploy/orders-consumer KAFKA_HEAP_OPTS="-Xms128m -Xmx128m -XX:+AlwaysPreTouch" >/dev/null ;;
  verify:consumer_oomkilled) pod_waiting_reason app=orders-consumer | grep -q OOMKilled ;;
  revert:consumer_oomkilled) K -n kafka replace -f "$M/clients.yaml" >/dev/null ;;

  inject:consumer_scripts_configmap_missing)
    K -n kafka patch deploy orders-consumer --type json \
      -p '[{"op":"replace","path":"/spec/template/spec/volumes/0/configMap/name","value":"client-scripts-v2"}]' >/dev/null ;;
  verify:consumer_scripts_configmap_missing)
    pod=$(consumer_pod)
    [ -n "$pod" ] && K -n kafka get events --field-selector "reason=FailedMount,involvedObject.name=$pod" \
      -o jsonpath='{.items[*].message}' | grep -q client-scripts-v2 ;;
  revert:consumer_scripts_configmap_missing) K -n kafka replace -f "$M/clients.yaml" >/dev/null ;;

  inject:consumer_wrong_group_id) K -n kafka set env deploy/orders-consumer GROUP=orders-consumer-v2 >/dev/null ;;
  verify:consumer_wrong_group_id) pod_logs_match app=orders-consumer "GroupAuthorization|Not authorized to access group" ;;
  revert:consumer_wrong_group_id) K -n kafka replace -f "$M/clients.yaml" >/dev/null ;;

  inject:topic_partitions_decrease) K -n kafka patch kafkatopic orders --type merge -p '{"spec":{"partitions":1}}' >/dev/null ;;

  inject:consumer_security_protocol_invalid) K -n kafka set env deploy/orders-consumer SECURITY_PROTOCOL=TLS >/dev/null ;;
  verify:consumer_security_protocol_invalid)
    pod_logs_match app=orders-consumer "Invalid value TLS for configuration security.protocol" ;;
  revert:consumer_security_protocol_invalid) K -n kafka replace -f "$M/clients.yaml" >/dev/null ;;

  *) echo "usage: $0 inject|verify|revert producer_scaled_to_zero|topic_invalid_cleanup_policy|topic_rf_above_brokers|nodepool_wrong_cluster_label|consumer_egress_denied|consumer_oomkilled|consumer_scripts_configmap_missing|consumer_wrong_group_id|topic_partitions_decrease|consumer_security_protocol_invalid" >&2
     exit 2 ;;
esac
