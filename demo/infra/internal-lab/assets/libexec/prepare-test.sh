#!/usr/bin/env bash

set -euo pipefail

LAB_ROOT="${LAB_ROOT:-/opt/ckc-lab}"
LAB_ENV="${LAB_ROOT}/config/lab.env"
DEPLOYMENT_PROFILE_DIR="${LAB_ROOT}/state/materialized"
TEST_DIR="${LAB_ROOT}/state/materialized"
CURRENT_DEPLOYMENT_PATH="${LAB_ROOT}/config/current-deployment.env"

if [[ ! -f "${LAB_ENV}" ]]; then
  echo "Lab config was not found: ${LAB_ENV}" >&2
  echo "Run local demo/infra/internal-lab/scripts/update-lab.sh first." >&2
  exit 1
fi

REQUESTED_KAFKA_IMPLEMENTATION="${LAB_KAFKA_IMPLEMENTATION:-}"
REQUESTED_KAFKA_TOPOLOGY="${LAB_KAFKA_TOPOLOGY:-}"
REQUESTED_KAFKA_TRANSPORT="${LAB_KAFKA_TRANSPORT:-}"
REQUESTED_APPLICATION_NODE_SELECTOR="${LAB_APPLICATION_NODE_SELECTOR:-}"
REQUESTED_CONTROLLER_NODE_SELECTOR="${LAB_CONTROLLER_NODE_SELECTOR:-}"
# shellcheck disable=SC1090
source "${LAB_ENV}"
source "${LAB_ROOT}/libexec/lab-image-bindings.sh"
LAB_KAFKA_IMPLEMENTATION="${REQUESTED_KAFKA_IMPLEMENTATION:-${LAB_KAFKA_IMPLEMENTATION:-apache-kafka}}"
LAB_KAFKA_TOPOLOGY="${REQUESTED_KAFKA_TOPOLOGY:-${LAB_KAFKA_TOPOLOGY:-single}}"
LAB_KAFKA_TRANSPORT="${REQUESTED_KAFKA_TRANSPORT:-${LAB_KAFKA_TRANSPORT:-plaintext}}"
LAB_APPLICATION_NODE_SELECTOR="${REQUESTED_APPLICATION_NODE_SELECTOR:-${LAB_APPLICATION_NODE_SELECTOR:-}}"
LAB_CONTROLLER_NODE_SELECTOR="${REQUESTED_CONTROLLER_NODE_SELECTOR:-${LAB_CONTROLLER_NODE_SELECTOR:-}}"

DEPLOYMENT_PROFILE=""
TEST_DEFINITION=""
LAB_KAFKA_IMPLEMENTATION="${LAB_KAFKA_IMPLEMENTATION:-apache-kafka}"
PROCESSING_ENABLED="true"
AUDIT_LOG_ENABLED="true"
METRICS_IMPLEMENTATION="MICROMETER"
LETTUCE_METRICS_ENABLED="true"
WORKER_DISPATCHER_THREADS=""
STUB_REPLICA_COUNT=""
DEPLOYMENT_PLAN_PATH=""
AUDIT_RUN_ID="${AUDIT_RUN_ID:-local}"
ENV_OVERRIDES=()
POSITIONAL_ARGS=()

while [[ "$#" -gt 0 ]]; do
  case "$1" in
    --kafka-implementation)
      LAB_KAFKA_IMPLEMENTATION="${2:?--kafka-implementation requires redpanda or apache-kafka}"
      shift 2
      ;;
    --kafka-topology)
      LAB_KAFKA_TOPOLOGY="${2:?--kafka-topology requires single or cluster}"
      shift 2
      ;;
    --env)
      ENV_OVERRIDES+=("${2:?--env requires KEY=VALUE}")
      shift 2
      ;;
    --lettuce-metrics)
      LETTUCE_METRICS_ENABLED="${2:?--lettuce-metrics requires true or false}"
      shift 2
      ;;
    --stub-replicas)
      STUB_REPLICA_COUNT="${2:?--stub-replicas requires a positive integer}"
      shift 2
      ;;
    --deployment-plan)
      DEPLOYMENT_PLAN_PATH="${2:?--deployment-plan requires a path}"
      shift 2
      ;;
    -h|--help)
      echo "Usage: $0 deployment-profile test-definition [processing-enabled] [audit-log-enabled] [metrics-implementation] [worker-dispatcher-threads] [--lettuce-metrics true|false] [--stub-replicas count] [--kafka-implementation redpanda|apache-kafka] [--kafka-topology single|cluster] [--env KEY=VALUE ...]" >&2
      exit 0
      ;;
    *)
      POSITIONAL_ARGS+=("$1")
      shift
      ;;
  esac
done

DEPLOYMENT_PROFILE="${POSITIONAL_ARGS[0]:-}"
TEST_DEFINITION="${POSITIONAL_ARGS[1]:-}"
PROCESSING_ENABLED="${POSITIONAL_ARGS[2]:-${PROCESSING_ENABLED}}"
AUDIT_LOG_ENABLED="${POSITIONAL_ARGS[3]:-${AUDIT_LOG_ENABLED}}"
METRICS_IMPLEMENTATION="${POSITIONAL_ARGS[4]:-${METRICS_IMPLEMENTATION}}"
WORKER_DISPATCHER_THREADS="${POSITIONAL_ARGS[5]:-${WORKER_DISPATCHER_THREADS}}"

if [[ -z "${DEPLOYMENT_PROFILE}" || -z "${TEST_DEFINITION}" ]]; then
  echo "Usage: $0 deployment-profile test-definition [processing-enabled] [audit-log-enabled] [metrics-implementation] [worker-dispatcher-threads] [--lettuce-metrics true|false] [--stub-replicas count] [--kafka-implementation redpanda|apache-kafka] [--kafka-topology single|cluster] [--env KEY=VALUE ...]" >&2
  exit 1
fi
case "${LAB_KAFKA_IMPLEMENTATION}" in
  redpanda|rp) LAB_KAFKA_IMPLEMENTATION="redpanda" ;;
  apache-kafka|apache|kafka) LAB_KAFKA_IMPLEMENTATION="apache-kafka" ;;
  *)
    echo "kafka-implementation must be redpanda or apache-kafka: ${LAB_KAFKA_IMPLEMENTATION}" >&2
    exit 1
    ;;
esac
case "${LAB_KAFKA_TOPOLOGY}" in
  single) ;;
  cluster|three-node) LAB_KAFKA_TOPOLOGY="cluster" ;;
  *) echo "kafka-topology must be single or cluster: ${LAB_KAFKA_TOPOLOGY}" >&2; exit 1 ;;
esac
if [[ "${LAB_KAFKA_IMPLEMENTATION}" == "redpanda" && "${LAB_KAFKA_TOPOLOGY}" != "single" ]]; then
  echo "kafka-topology cluster requires apache-kafka." >&2
  exit 1
fi
case "${LAB_KAFKA_TRANSPORT}" in
  plaintext|PLAINTEXT) LAB_KAFKA_TRANSPORT="plaintext"; KAFKA_SECURITY_PROTOCOL="PLAINTEXT" ;;
  tls|TLS) LAB_KAFKA_TRANSPORT="tls"; KAFKA_SECURITY_PROTOCOL="SSL" ;;
  *) echo "kafka transport must be plaintext or tls: ${LAB_KAFKA_TRANSPORT}" >&2; exit 1 ;;
esac
if [[ "${LAB_KAFKA_TRANSPORT}" == "tls" && "${LAB_KAFKA_IMPLEMENTATION}" != "apache-kafka" ]]; then
  echo "kafka transport tls requires apache-kafka." >&2
  exit 1
fi
if [[ "${LAB_KAFKA_TOPOLOGY}" == "cluster" ]]; then
  KAFKA_BOOTSTRAP_K8S="ckc-external-kafka.ckc-perf.svc.cluster.local:9092,ckc-external-kafka.ckc-perf.svc.cluster.local:9093,ckc-external-kafka.ckc-perf.svc.cluster.local:9094"
else
  KAFKA_BOOTSTRAP_K8S="ckc-external-kafka.ckc-perf.svc.cluster.local:9092"
fi
if [[ "${LAB_KAFKA_TRANSPORT}" == "tls" ]]; then
  if [[ "${LAB_KAFKA_TOPOLOGY}" == "cluster" ]]; then
    KAFKA_BOOTSTRAP_K8S="ckc-external-kafka.ckc-perf.svc.cluster.local:19092,ckc-external-kafka.ckc-perf.svc.cluster.local:19093,ckc-external-kafka.ckc-perf.svc.cluster.local:19094"
  else
    KAFKA_BOOTSTRAP_K8S="ckc-external-kafka.ckc-perf.svc.cluster.local:19092"
  fi
fi
if [[ "${AUDIT_LOG_ENABLED}" != "true" && "${AUDIT_LOG_ENABLED}" != "false" ]]; then
  echo "audit-log-enabled must be true or false: ${AUDIT_LOG_ENABLED}" >&2
  exit 1
fi
if [[ "${METRICS_IMPLEMENTATION}" != "MICROMETER" && "${METRICS_IMPLEMENTATION}" != "NOOP" ]]; then
  echo "metrics-implementation must be MICROMETER or NOOP: ${METRICS_IMPLEMENTATION}" >&2
  exit 1
fi
if [[ "${PROCESSING_ENABLED}" != "true" && "${PROCESSING_ENABLED}" != "false" ]]; then
  echo "processing-enabled must be true or false: ${PROCESSING_ENABLED}" >&2
  exit 1
fi
if [[ "${LETTUCE_METRICS_ENABLED}" != "true" && "${LETTUCE_METRICS_ENABLED}" != "false" ]]; then
  echo "lettuce-metrics must be true or false: ${LETTUCE_METRICS_ENABLED}" >&2
  exit 1
fi
if [[ -n "${WORKER_DISPATCHER_THREADS}" ]] && ! [[ "${WORKER_DISPATCHER_THREADS}" =~ ^[1-9][0-9]*$ ]]; then
  echo "worker-dispatcher-threads must be a positive integer: ${WORKER_DISPATCHER_THREADS}" >&2
  exit 1
fi
if [[ -n "${STUB_REPLICA_COUNT}" ]] && ! [[ "${STUB_REPLICA_COUNT}" =~ ^[1-9][0-9]*$ ]]; then
  echo "stub-replicas must be a positive integer: ${STUB_REPLICA_COUNT}" >&2
  exit 1
fi

resolve_yaml() {
  local directory="$1"
  local value="$2"

  case "${value}" in
    */*|*\\*)
      if [[ "${value#/}" = "${value}" ]]; then
        printf "%s/%s\n" "${LAB_ROOT}" "${value}"
      else
        printf "%s\n" "${value}"
      fi
      ;;
    *.yaml) printf "%s/%s\n" "${directory}" "${value}" ;;
    *) printf "%s/%s.yaml\n" "${directory}" "${value}" ;;
  esac
}

DEPLOYMENT_PROFILE="$(resolve_yaml "${DEPLOYMENT_PROFILE_DIR}" "${DEPLOYMENT_PROFILE}")"
TEST_DEFINITION="$(resolve_yaml "${TEST_DIR}" "${TEST_DEFINITION}")"

if [[ ! -f "${DEPLOYMENT_PROFILE}" ]]; then
  echo "Deployment profile was not found: ${DEPLOYMENT_PROFILE}" >&2
  exit 1
fi
if ! grep -q '^lab:' "${DEPLOYMENT_PROFILE}"; then
  echo "Deployment profile is not enabled for internal lab: ${DEPLOYMENT_PROFILE}" >&2
  exit 1
fi
if [[ ! -f "${TEST_DEFINITION}" ]]; then
  echo "Test definition was not found: ${TEST_DEFINITION}" >&2
  exit 1
fi

ENV_FILE="${LAB_ROOT}/config/test.env"
DEFINITION_ENV_ARGS=(
  "${TEST_DEFINITION}" \
  --deployment-profile "${DEPLOYMENT_PROFILE}" \
  --processing-enabled "${PROCESSING_ENABLED}" \
  --audit-log-enabled "${AUDIT_LOG_ENABLED}" \
  --metrics-implementation "${METRICS_IMPLEMENTATION}" \
  --lettuce-metrics-enabled "${LETTUCE_METRICS_ENABLED}" \
  --repo-dir "${LAB_ROOT}"
)
if [[ -n "${WORKER_DISPATCHER_THREADS}" ]]; then
  DEFINITION_ENV_ARGS+=(--worker-dispatcher-threads "${WORKER_DISPATCHER_THREADS}")
fi
for override in "${ENV_OVERRIDES[@]}"; do
  DEFINITION_ENV_ARGS+=(--env "${override}")
done
python3 "${LAB_ROOT}/helpers/definition-env.py" "${DEFINITION_ENV_ARGS[@]}" > "${ENV_FILE}"
# shellcheck disable=SC1090
source "${ENV_FILE}"

kafka_runtime_memory() {
  local value="$1"
  if [[ "${value}" =~ ^([1-9][0-9]*)(Mi|Gi)$ ]]; then
    printf '%s%s\n' "${BASH_REMATCH[1]}" "${BASH_REMATCH[2],,}" | tr -d i
    return
  fi
  echo "Kafka memory values must use Mi or Gi: ${value}" >&2
  exit 1
}

if [[ "${LAB_KAFKA_TOPOLOGY}" == "cluster" ]]; then
  LAB_KAFKA_MEMORY_PER_BROKER="${LAB_KAFKA_MEMORY_PER_BROKER:-2Gi}"
  LAB_KAFKA_HEAP_PER_BROKER="${LAB_KAFKA_HEAP_PER_BROKER:-1Gi}"
else
  LAB_KAFKA_MEMORY_PER_BROKER="${LAB_KAFKA_MEMORY_PER_BROKER:-4Gi}"
  LAB_KAFKA_HEAP_PER_BROKER="${LAB_KAFKA_HEAP_PER_BROKER:-2Gi}"
fi
LAB_KAFKA_MEMORY_RUNTIME="$(kafka_runtime_memory "${LAB_KAFKA_MEMORY_PER_BROKER}")"
LAB_KAFKA_HEAP_RUNTIME="$(kafka_runtime_memory "${LAB_KAFKA_HEAP_PER_BROKER}")"
if [[ "${PROCESSING_ENABLED}" != "true" && "${PROCESSING_ENABLED}" != "false" ]]; then
  echo "PROCESSING_ENABLED must be true or false after overrides: ${PROCESSING_ENABLED}" >&2
  exit 1
fi
if [[ "${AUDIT_LOG_ENABLED}" != "true" && "${AUDIT_LOG_ENABLED}" != "false" ]]; then
  echo "AUDIT_LOG_ENABLED must be true or false after overrides: ${AUDIT_LOG_ENABLED}" >&2
  exit 1
fi
if [[ "${METRICS_IMPLEMENTATION}" != "MICROMETER" && "${METRICS_IMPLEMENTATION}" != "NOOP" ]]; then
  echo "METRICS_IMPLEMENTATION must be MICROMETER or NOOP after overrides: ${METRICS_IMPLEMENTATION}" >&2
  exit 1
fi
if [[ "${LETTUCE_METRICS_ENABLED}" != "true" && "${LETTUCE_METRICS_ENABLED}" != "false" ]]; then
  echo "LETTUCE_METRICS_ENABLED must be true or false after overrides: ${LETTUCE_METRICS_ENABLED}" >&2
  exit 1
fi
if [[ "${JDK_HTTP_CLIENT_EXECUTOR:-DEFAULT}" != "DEFAULT" && "${JDK_HTTP_CLIENT_EXECUTOR:-DEFAULT}" != "VIRTUAL" ]]; then
  echo "JDK_HTTP_CLIENT_EXECUTOR must be DEFAULT or VIRTUAL after overrides: ${JDK_HTTP_CLIENT_EXECUTOR:-}" >&2
  exit 1
fi
if [[ -n "${WORKER_DISPATCHER_THREADS}" ]] && ! [[ "${WORKER_DISPATCHER_THREADS}" =~ ^[1-9][0-9]*$ ]]; then
  echo "WORKER_DISPATCHER_THREADS must be a positive integer after overrides: ${WORKER_DISPATCHER_THREADS}" >&2
  exit 1
fi
if [[ -n "${WORKER_DISPATCHER_THREADS}" && "${PROCESSING_DISPATCHER_TYPE:-}" != "FIXED" ]]; then
  echo "WORKER_DISPATCHER_THREADS is only valid when PROCESSING_DISPATCHER_TYPE=FIXED." >&2
  exit 1
fi
if [[ -n "${KAFKA_CONSUMER_FETCH_MIN_BYTES:-}" ]] && ! [[ "${KAFKA_CONSUMER_FETCH_MIN_BYTES}" =~ ^[1-9][0-9]*$ ]]; then
  echo "KAFKA_CONSUMER_FETCH_MIN_BYTES must be a positive integer after overrides: ${KAFKA_CONSUMER_FETCH_MIN_BYTES}" >&2
  exit 1
fi
if [[ -n "${KAFKA_CONSUMER_FETCH_MAX_WAIT_MS:-}" ]] && ! [[ "${KAFKA_CONSUMER_FETCH_MAX_WAIT_MS}" =~ ^[1-9][0-9]*$ ]]; then
  echo "KAFKA_CONSUMER_FETCH_MAX_WAIT_MS must be a positive integer after overrides: ${KAFKA_CONSUMER_FETCH_MAX_WAIT_MS}" >&2
  exit 1
fi
if [[ -n "${KAFKA_CONSUMER_MAX_POLL_RECORDS:-}" ]] && ! [[ "${KAFKA_CONSUMER_MAX_POLL_RECORDS}" =~ ^[1-9][0-9]*$ ]]; then
  echo "KAFKA_CONSUMER_MAX_POLL_RECORDS must be a positive integer after overrides: ${KAFKA_CONSUMER_MAX_POLL_RECORDS}" >&2
  exit 1
fi
if [[ -n "${KAFKA_CONSUMER_MAX_POLL_INTERVAL_MS:-}" ]] && ! [[ "${KAFKA_CONSUMER_MAX_POLL_INTERVAL_MS}" =~ ^[1-9][0-9]*$ ]]; then
  echo "KAFKA_CONSUMER_MAX_POLL_INTERVAL_MS must be a positive integer after overrides: ${KAFKA_CONSUMER_MAX_POLL_INTERVAL_MS}" >&2
  exit 1
fi
CONSUMER_SIZE_ENV_NAMES=(
  KAFKA_CONSUMER_FETCH_MAX_BYTES KAFKA_CONSUMER_MAX_PARTITION_FETCH_BYTES
  ORDER_KAFKA_CONSUMER_FETCH_MIN_BYTES ORDER_KAFKA_CONSUMER_FETCH_MAX_WAIT_MS ORDER_KAFKA_CONSUMER_MAX_POLL_RECORDS ORDER_KAFKA_CONSUMER_FETCH_MAX_BYTES ORDER_KAFKA_CONSUMER_MAX_PARTITION_FETCH_BYTES
  BATCH_KAFKA_CONSUMER_FETCH_MIN_BYTES BATCH_KAFKA_CONSUMER_FETCH_MAX_WAIT_MS BATCH_KAFKA_CONSUMER_MAX_POLL_RECORDS BATCH_KAFKA_CONSUMER_FETCH_MAX_BYTES BATCH_KAFKA_CONSUMER_MAX_PARTITION_FETCH_BYTES
  TELEMETRY_KAFKA_CONSUMER_FETCH_MIN_BYTES TELEMETRY_KAFKA_CONSUMER_FETCH_MAX_WAIT_MS TELEMETRY_KAFKA_CONSUMER_MAX_POLL_RECORDS TELEMETRY_KAFKA_CONSUMER_FETCH_MAX_BYTES TELEMETRY_KAFKA_CONSUMER_MAX_PARTITION_FETCH_BYTES
)
for env_name in "${CONSUMER_SIZE_ENV_NAMES[@]}"; do
  env_value="${!env_name:-}"
  if [[ -n "${env_value}" ]] && ! [[ "${env_value}" =~ ^[1-9][0-9]*$ ]]; then
    echo "${env_name} must be a positive integer after overrides: ${env_value}" >&2
    exit 1
  fi
done

export KUBECONFIG="${KUBECONFIG:-${HOME}/.kube/config}"

CHAOS_STEPS_JSON="${CHAOS_STEPS_JSON:-[]}" \
  python3 "${LAB_ROOT}/helpers/run-chaos-steps.py" --reset-all >/dev/null 2>&1 || true

if [[ ! -f "${LAB_ROOT}/config/kubeconfig" && ! -s "${LAB_ROOT}/state/fingerprints/images/demo.fingerprint" ]]; then
  echo "Required lab image has not been built and loaded; run update-lab.sh first." >&2
  exit 1
fi
if [[ -z "${DEPLOYMENT_PLAN_PATH}" || ! -f "${DEPLOYMENT_PLAN_PATH}" ]]; then
  echo "A generated deployment plan is required: ${DEPLOYMENT_PLAN_PATH}" >&2
  exit 1
fi

CONSUMER_GROUPS="$(python3 - "${DEPLOYMENT_PLAN_PATH}" <<'PY'
import sys
import yaml

with open(sys.argv[1], encoding="utf-8") as stream:
    plan = yaml.safe_load(stream)
configuration = (plan.get("application") or {}).get("configuration") or {}
if configuration.get("deployment_mode") == "per_topic":
    print(",".join(
        str(values.get("group_id") or f"ckc-demo-{name}")
        for name, values in (configuration.get("workloads") or {}).items()
    ))
else:
    print("ckc-demo")
PY
)"

kubectl -n ckc-perf delete scaledobject -l ckc.dev/component=application --ignore-not-found=true 2>/dev/null || true
kubectl -n ckc-perf delete hpa -l ckc.dev/component=application --ignore-not-found=true 2>/dev/null || true
kubectl -n ckc-perf delete hpa \
  keda-hpa-ckc-demo-order keda-hpa-ckc-demo-batch keda-hpa-ckc-demo-telemetry \
  --ignore-not-found=true 2>/dev/null || true
kubectl -n ckc-perf delete deployment,service -l ckc.dev/component=application --ignore-not-found=true
# Compatibility cleanup for manifests created before application component labels existed.
kubectl -n ckc-perf delete deployment,service,hpa ckc-demo --ignore-not-found=true

if [[ -n "${STUB_REPLICA_COUNT}" ]]; then
  echo "stub replicas must be declared in the canonical experiment" >&2
  exit 1
fi
PROJECT_MANIFEST="$(dirname "${DEPLOYMENT_PLAN_PATH}")/project-deployment.yaml"
RENDER_ARGS=(
  "${DEPLOYMENT_PLAN_PATH}"
  --output "${PROJECT_MANIFEST}"
  --run-id "${AUDIT_RUN_ID}"
  --application-image "${LAB_IMAGE_APPLICATION}"
  --stubs-image "${LAB_IMAGE_STUBS}"
  --load-test-image "${LAB_IMAGE_LOAD_TEST}"
  --kafka-network-exporter-image "${LAB_IMAGE_KAFKA_NETWORK_EXPORTER}"
  --warmup-kafka-image "${LAB_IMAGE_WARMUP_KAFKA}"
  --kafka-bootstrap "${KAFKA_BOOTSTRAP_K8S}"
  --kafka-security-protocol "${KAFKA_SECURITY_PROTOCOL}"
  --redis-host ckc-external-redis.ckc-perf.svc.cluster.local
  --audit-host ckc-external-audit.ckc-perf.svc.cluster.local
  --namespace ckc-perf
  --load-test-namespace ckc-perf
  --pull-policy IfNotPresent
  --application-node-port 30080
  --autoscaling-metrics-url http://ckc-prometheus.ckc-perf.svc.cluster.local:9090
  --test-definition "$(basename "${TEST_DEFINITION}" .yaml)"
  --applications-only
)
if [[ "${LAB_KAFKA_TRANSPORT}" == "tls" ]]; then
  RENDER_ARGS+=(--kafka-ssl-truststore-certificates-file "${LAB_ROOT}/state/kafka-tls/ca.crt" --kafka-ssl-endpoint-identification-algorithm "")
fi
if [[ -n "${LAB_APPLICATION_NODE_SELECTOR:-}" ]]; then
  RENDER_ARGS+=(--application-node-selector "${LAB_APPLICATION_NODE_SELECTOR}")
fi
if [[ -n "${LAB_STUBS_NODE_SELECTOR:-${LAB_CONTROLLER_NODE_SELECTOR:-}}" ]]; then
  RENDER_ARGS+=(--support-node-selector "${LAB_STUBS_NODE_SELECTOR:-${LAB_CONTROLLER_NODE_SELECTOR}}")
fi
if printf '%s' "${DIAGNOSTIC_STEPS_JSON:-[]}" | grep -q '"type":"tcpdump"'; then
  RENDER_ARGS+=(--packet-capture)
fi
if printf '%s' "${DIAGNOSTIC_STEPS_JSON:-[]}" | grep -q '"type":"kafka-network-counters"'; then
  RENDER_ARGS+=(--network-counters)
fi
for override in "${ENV_OVERRIDES[@]}"; do
  RENDER_ARGS+=(--env "${override}")
done
python3 "${LAB_ROOT}/helpers/experiment_orchestration/render-project-manifests.py" "${RENDER_ARGS[@]}"
WARMUP_STATE="$(python3 - "${PROJECT_MANIFEST}" <<'PYCONFIG'
import sys
import yaml

with open(sys.argv[1], encoding="utf-8") as file:
    deployments = [item for item in yaml.safe_load_all(file) if item and item["kind"] == "Deployment"]
enabled = any(item["metadata"]["labels"].get("ckc.dev/component") == "warmup-kafka" for item in deployments)
traffic = any(
    entry["name"] == "TRAFFIC_WARMUP_ENABLED" and entry.get("value") == "true"
    for item in deployments if item["metadata"]["labels"].get("ckc.dev/component") == "application"
    for container in item["spec"]["template"]["spec"]["containers"] if container["name"] == "demo"
    for entry in container.get("env", [])
)
print(str(enabled).lower(), str(traffic).lower())
PYCONFIG
)"
read -r WARMUP_KAFKA_ENABLED TRAFFIC_WARMUP_ENABLED <<< "${WARMUP_STATE}"

if [[ "${WARMUP_KAFKA_ENABLED}" == "false" ]]; then
  # A warm target may have preceded this cold target on the same lab.
  kubectl -n ckc-perf delete deployment,service,pods -l ckc.dev/component=warmup-kafka \
    --ignore-not-found=true --wait=true --timeout=2m
fi

LAB_ROOT="${LAB_ROOT}" \
LAB_KAFKA_IMPLEMENTATION="${LAB_KAFKA_IMPLEMENTATION}" \
LAB_KAFKA_TOPOLOGY="${LAB_KAFKA_TOPOLOGY}" \
LAB_KAFKA_TRANSPORT="${LAB_KAFKA_TRANSPORT}" \
LAB_KAFKA_BROKER_COUNT="${LAB_KAFKA_BROKER_COUNT:-}" \
LAB_KAFKA_REPLICATION_FACTOR="${LAB_KAFKA_REPLICATION_FACTOR:-}" \
LAB_KAFKA_MIN_INSYNC_REPLICAS="${LAB_KAFKA_MIN_INSYNC_REPLICAS:-}" \
LAB_KAFKA_CPU_PER_BROKER="${LAB_KAFKA_CPU_PER_BROKER:-}" \
LAB_KAFKA_MEMORY_PER_BROKER="${LAB_KAFKA_MEMORY_PER_BROKER:-}" \
LAB_KAFKA_HEAP_PER_BROKER="${LAB_KAFKA_HEAP_PER_BROKER:-}" \
LAB_KAFKA_MEMORY_RUNTIME="${LAB_KAFKA_MEMORY_RUNTIME:-}" \
LAB_KAFKA_HEAP_RUNTIME="${LAB_KAFKA_HEAP_RUNTIME:-}" \
TOPIC_SPECS="${TOPIC_SPECS}" \
CONSUMER_GROUPS="ckc-demo,ckc-demo-order,ckc-demo-batch,ckc-demo-telemetry,${CONSUMER_GROUPS}" \
KAFKA_TOPIC_METADATA_FILE="${KAFKA_TOPIC_METADATA_FILE:-}" \
  "${LAB_ROOT}/libexec/reset-kafka-redis.sh" --reset-target

python3 "${LAB_ROOT}/helpers/experiment_orchestration/seed_telemetry_fleet.py" \
  --definition-path "${TEST_DEFINITION}" \
  --host 127.0.0.1 \
  --docker-container ckc-perf-redis

WARMUP_KAFKA_READY_PID=""
stop_warmup_kafka_wait() {
  if [[ -n "${WARMUP_KAFKA_READY_PID}" ]] && kill -0 "${WARMUP_KAFKA_READY_PID}" >/dev/null 2>&1; then
    kill "${WARMUP_KAFKA_READY_PID}" >/dev/null 2>&1 || true
    wait "${WARMUP_KAFKA_READY_PID}" >/dev/null 2>&1 || true
  fi
}
trap stop_warmup_kafka_wait EXIT
if [[ "${WARMUP_KAFKA_ENABLED}" == "true" ]]; then
  kubectl apply -f "${PROJECT_MANIFEST}" -l ckc.dev/component=warmup-kafka
  kubectl -n ckc-perf rollout status deployment/ckc-warmup-kafka --timeout=5m &
  WARMUP_KAFKA_READY_PID="$!"
fi

# Stubs are lab-scoped and have stable pod-template labels, so applying an
# unchanged target leaves their warmed JVMs intact. Their preparation can run
# while the optional warm-up Kafka deployment becomes ready.
kubectl apply -f "${PROJECT_MANIFEST}" -l ckc.dev/component=stubs
kubectl -n ckc-perf rollout status deployment/ckc-demo-stubs --timeout=10m
"${LAB_ROOT}/libexec/configure-stubs.sh" "${STUB_SETTINGS_JSON}"

if [[ -n "${WARMUP_KAFKA_READY_PID}" ]]; then
  if ! wait "${WARMUP_KAFKA_READY_PID}"; then
    echo "Warm-up Kafka did not become ready within 5m; applications will start and use cold fallback." >&2
  fi
  WARMUP_KAFKA_READY_PID=""
fi

python3 "${LAB_ROOT}/helpers/experiment_orchestration/apply_workload.py" "${PROJECT_MANIFEST}" \
  --selector ckc.dev/component=application --metrics-url http://127.0.0.1:30090

mapfile -t APPLICATION_DEPLOYMENTS < <(
  kubectl -n ckc-perf get deployment -l ckc.dev/component=application -o name | sort
)
if [[ "${#APPLICATION_DEPLOYMENTS[@]}" -eq 0 ]]; then
  echo "No application deployments were rendered." >&2
  exit 1
fi
for deployment in "${APPLICATION_DEPLOYMENTS[@]}"; do
  kubectl -n ckc-perf rollout status "${deployment}" --timeout=10m
done
kubectl -n ckc-perf get pods,svc,endpoints -o wide

cat > "${CURRENT_DEPLOYMENT_PATH}" <<EOF
APP_PROFILE='${APP_PROFILE}'
WARMUP_KAFKA_ENABLED='${WARMUP_KAFKA_ENABLED}'
TRAFFIC_WARMUP_ENABLED='${TRAFFIC_WARMUP_ENABLED}'
RUN_PROFILE='${RUN_PROFILE:-}'
RUN_PLAN_PATH='${RUN_PLAN_PATH:-}'
PROCESSING_DISPATCHER_TYPE='${PROCESSING_DISPATCHER_TYPE:-}'
LAB_KAFKA_IMPLEMENTATION='${LAB_KAFKA_IMPLEMENTATION}'
LAB_KAFKA_TOPOLOGY='${LAB_KAFKA_TOPOLOGY}'
LAB_KAFKA_BROKER_COUNT='${LAB_KAFKA_BROKER_COUNT:-}'
LAB_KAFKA_REPLICATION_FACTOR='${LAB_KAFKA_REPLICATION_FACTOR:-}'
LAB_KAFKA_MIN_INSYNC_REPLICAS='${LAB_KAFKA_MIN_INSYNC_REPLICAS:-}'
LAB_KAFKA_CPU_PER_BROKER='${LAB_KAFKA_CPU_PER_BROKER:-}'
LAB_KAFKA_MEMORY_PER_BROKER='${LAB_KAFKA_MEMORY_PER_BROKER:-}'
LAB_KAFKA_HEAP_PER_BROKER='${LAB_KAFKA_HEAP_PER_BROKER:-}'
LAB_KAFKA_MEMORY_RUNTIME='${LAB_KAFKA_MEMORY_RUNTIME:-}'
LAB_KAFKA_HEAP_RUNTIME='${LAB_KAFKA_HEAP_RUNTIME:-}'
PROCESSING_ENABLED='${PROCESSING_ENABLED}'
AUDIT_LOG_ENABLED='${AUDIT_LOG_ENABLED}'
METRICS_IMPLEMENTATION='${METRICS_IMPLEMENTATION}'
LETTUCE_METRICS_ENABLED='${LETTUCE_METRICS_ENABLED}'
JDK_HTTP_CLIENT_EXECUTOR='${JDK_HTTP_CLIENT_EXECUTOR:-DEFAULT}'
MODEL_SYNC_HTTP_CLIENT='${MODEL_SYNC_HTTP_CLIENT:-ARMERIA}'
EXPERIMENT_TARGET_NAME='${EXPERIMENT_TARGET_NAME:-}'
KAFKA_CONSUMER_FETCH_MIN_BYTES='${KAFKA_CONSUMER_FETCH_MIN_BYTES:-8192}'
KAFKA_CONSUMER_FETCH_MAX_WAIT_MS='${KAFKA_CONSUMER_FETCH_MAX_WAIT_MS:-250}'
KAFKA_CONSUMER_MAX_POLL_RECORDS='${KAFKA_CONSUMER_MAX_POLL_RECORDS:-500}'
KAFKA_CONSUMER_MAX_POLL_INTERVAL_MS='${KAFKA_CONSUMER_MAX_POLL_INTERVAL_MS:-1800000}'
WORKER_DISPATCHER_THREADS='${WORKER_DISPATCHER_THREADS}'
STUB_REPLICA_COUNT='${STUB_REPLICA_COUNT}'
TEST_DEFINITION_NAME='$(basename "${TEST_DEFINITION}" .yaml)'
TOPIC_SPECS='${TOPIC_SPECS}'
CONSUMER_GROUPS='${CONSUMER_GROUPS}'
BASE_TPS='${BASE_TPS}'
ORDER_PROCESSING_MODE='${ORDER_PROCESSING_MODE:-}'
BATCH_PROCESSING_MODE='${BATCH_PROCESSING_MODE:-}'
TELEMETRY_PROCESSING_MODE='${TELEMETRY_PROCESSING_MODE:-}'
EOF

echo "Lab test is prepared."
echo "  app_profile=${APP_PROFILE}"
echo "  kafka_implementation=${LAB_KAFKA_IMPLEMENTATION}"
echo "  kafka_topology=${LAB_KAFKA_TOPOLOGY}"
echo "  kafka_brokers=${LAB_KAFKA_BROKER_COUNT:-}"
echo "  kafka_replication_factor=${LAB_KAFKA_REPLICATION_FACTOR:-}"
echo "  kafka_min_insync_replicas=${LAB_KAFKA_MIN_INSYNC_REPLICAS:-}"
echo "  processing_enabled=${PROCESSING_ENABLED}"
echo "  audit_log_enabled=${AUDIT_LOG_ENABLED}"
echo "  metrics_implementation=${METRICS_IMPLEMENTATION}"
echo "  lettuce_metrics_enabled=${LETTUCE_METRICS_ENABLED}"
echo "  jdk_http_client_executor=${JDK_HTTP_CLIENT_EXECUTOR:-DEFAULT}"
echo "  model_sync_http_client=${MODEL_SYNC_HTTP_CLIENT:-ARMERIA}"
if [[ -n "${PROCESSING_DISPATCHER_TYPE:-}" ]]; then
  echo "  processing_dispatcher_type=${PROCESSING_DISPATCHER_TYPE}"
fi
if [[ -n "${WORKER_DISPATCHER_THREADS}" ]]; then
  echo "  worker_dispatcher_threads=${WORKER_DISPATCHER_THREADS}"
fi
if [[ -n "${STUB_REPLICA_COUNT}" ]]; then
  echo "  stub_replica_count=${STUB_REPLICA_COUNT}"
fi
echo "  topics=${TOPIC_SPECS}"
if [[ -n "${RUN_PLAN_PATH:-}" ]]; then
  echo "  run_plan=${RUN_PLAN_PATH}"
fi
echo "  test_definition=$(basename "${TEST_DEFINITION}" .yaml)"
