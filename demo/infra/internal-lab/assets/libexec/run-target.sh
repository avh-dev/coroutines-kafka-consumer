#!/usr/bin/env bash

set -eu

if [ "${CKC_EXPERIMENT_INTERNAL:-}" != "1" ]; then
  echo "run-target.sh is an internal experiment target executor; use 'lab experiment start <experiment>.yaml'." >&2
  exit 2
fi

LAB_ROOT="${LAB_ROOT:-/opt/ckc-lab}"
export KUBECONFIG="${KUBECONFIG:-${HOME}/.kube/config}"
LAB_ENV="${LAB_ROOT}/config/lab.env"
LOG_DIR="${LAB_ROOT}/logs"
PID_DIR="${LAB_ROOT}/state/pids"
RESULTS_DIR="${LAB_ROOT}/results"
AUDIT_LIVE_DIR="${RESULTS_DIR}/live/audit"
AUDIT_LIVE_FILE="${AUDIT_LIVE_DIR}/audit.log"
CURRENT_DEPLOYMENT_PATH="${LAB_ROOT}/config/current-deployment.env"
DEPLOYMENT_PROFILE_DIR="${LAB_ROOT}/state/materialized"
TEST_DIR="${LAB_ROOT}/state/materialized"
CONSUMER_PROFILES_PATH="${LAB_ROOT}/state/materialized/implementation-profiles.yaml"
DEPLOYMENT_PLAN_PATH=""
AUDIT_TCP_HOST="${AUDIT_TCP_HOST:-127.0.0.1}"
AUDIT_TCP_PORT="${AUDIT_TCP_PORT:-5170}"
AUDIT_HTTP_PORT="${AUDIT_HTTP_PORT:-2020}"
RUN_PREPARE=1
RUN_ANALYSIS=1
WAIT_FOR_CONSUMER_DRAIN="${WAIT_FOR_CONSUMER_DRAIN:-1}"
CONSUMER_DRAIN_TIMEOUT_SECONDS="${CONSUMER_DRAIN_TIMEOUT_SECONDS:-900}"
CONSUMER_DRAIN_REQUIRED="${CONSUMER_DRAIN_REQUIRED:-true}"
CONSUMER_DRAIN_STABLE_SECONDS="${CONSUMER_DRAIN_STABLE_SECONDS:-15}"
CONSUMER_DRAIN_POLL_SECONDS="${CONSUMER_DRAIN_POLL_SECONDS:-5}"
CONSUMER_DRAIN_IDLE_SECONDS="${CONSUMER_DRAIN_IDLE_SECONDS:-60}"
TEST_DEFINITION=""
DEPLOYMENT_PROFILE=""
RUN_PROFILE=""
EXPLICIT_RUN_PROFILE=0
BASE_TPS_OVERRIDE=""
REPLICA_COUNT=""
RUN_PARALLELISM=""
STUB_REPLICA_COUNT=""
ORDER_PROCESSING_MODE=""
BATCH_PROCESSING_MODE=""
TELEMETRY_PROCESSING_MODE=""
ORDER_PLANNING_LATENCY_MS=""
BATCH_PLANNING_LATENCY_MS=""
TELEMETRY_PLANNING_LATENCY_MS=""
PLAN_MANUAL_ARGS=()
PLAN_HELM_ARGS=()
DRY_RUN_PLAN=0
LAB_KAFKA_IMPLEMENTATION="${LAB_KAFKA_IMPLEMENTATION:-}"
LAB_KAFKA_TOPOLOGY="${LAB_KAFKA_TOPOLOGY:-}"
LAB_KAFKA_TRANSPORT="${LAB_KAFKA_TRANSPORT:-}"
PROCESSING_DISPATCHER_TYPE=""
PROCESSING_ENABLED=""
AUDIT_LOG_ENABLED=""
METRICS_IMPLEMENTATION=""
LETTUCE_METRICS_ENABLED=""
JDK_HTTP_CLIENT_EXECUTOR=""
WORKER_DISPATCHER_THREADS=""
START_ALIGNMENT="none"
MINIMUM_LEAD_TIME_SECONDS=0
CONSUMER_GROUPS="ckc-demo"
EXPLICIT_WORKER_DISPATCHER_THREADS=0
ENV_OVERRIDES=()
RUN_INTERRUPTED=0
THREAD_STATS_SNAPSHOT_ENABLED="${THREAD_STATS_SNAPSHOT_ENABLED:-true}"
THREAD_STATS_SNAPSHOT_INTERVAL_SECONDS="${THREAD_STATS_SNAPSHOT_INTERVAL_SECONDS:-60}"
THREAD_STATS_SNAPSHOT_NAMESPACE="${THREAD_STATS_SNAPSHOT_NAMESPACE:-ckc-perf}"
THREAD_STATS_SNAPSHOT_SELECTOR="${THREAD_STATS_SNAPSHOT_SELECTOR:-ckc.dev/component=application}"
THREAD_STATS_SNAPSHOT_PORT="${THREAD_STATS_SNAPSHOT_PORT:-8080}"
THREAD_STATS_SNAPSHOT_ENDPOINT="${THREAD_STATS_SNAPSHOT_ENDPOINT:-/actuator/threadstats}"
DIAGNOSTIC_STEPS_JSON="${DIAGNOSTIC_STEPS_JSON:-[]}"
EXPERIMENT_GRAFANA_ANNOTATIONS_ENABLED="${EXPERIMENT_GRAFANA_ANNOTATIONS_ENABLED:-false}"
EXPERIMENT_GRAFANA_RUN_ANNOTATIONS_ENABLED="${EXPERIMENT_GRAFANA_RUN_ANNOTATIONS_ENABLED:-true}"

progress_step() {
  [ -n "${EXPERIMENT_PROGRESS_FILE:-}" ] || return 0
  mark_target_start="${3:-}"
  extra_args=()
  [ "${mark_target_start}" = "mark-target-start" ] && extra_args+=(--mark-target-start)
  python3 "${LAB_ROOT}/helpers/experiment_progress.py" \
    --file "${EXPERIMENT_PROGRESS_FILE}" --step "$1" --label "$2" "${extra_args[@]}" >/dev/null 2>&1 || true
}

usage() {
  cat <<EOF
Usage: $0 [--skip-prepare] [--skip-drain-wait] [--skip-analysis] [--deployment profile]
          [--profile spring-profile] [--base-rate tps]
          [--replicas count] [--parallelism knobs] [--stub-replicas count]
          [--order-planning-latency-ms ms] [--batch-planning-latency-ms ms]
          [--telemetry-planning-latency-ms ms]
          [--demo-java-tool-options options]
          [--demo-cpu-request value] [--demo-memory-request value]
          [--demo-cpu-limit value] [--demo-memory-limit value]
          [--hpa-enabled true|false] [--hpa-min-replicas count]
          [--hpa-max-replicas count] [--hpa-target-cpu-utilization-percentage percent]
          [--hpa-scale-down-stabilization-window-seconds seconds]
          [--order-processing-mode mode] [--batch-processing-mode mode]
          [--telemetry-processing-mode mode] [--dry-run-plan]
          [--kafka-implementation redpanda|apache-kafka]
          [--kafka-topology single|cluster]
          [--processing-dispatcher-type DEFAULT|FIXED|IO|VIRTUAL]
          [--order-queue-capacity count] [--batch-queue-capacity count]
          [--telemetry-queue-capacity count]
          [--processing-enabled true|false] [--audit-log-enabled true|false]
          [--metrics-implementation MICROMETER|NOOP] [--lettuce-metrics true|false]
          [--jdk-http-client-executor DEFAULT|VIRTUAL]
          [--start-alignment none|utc_hour] [--minimum-lead-time-seconds seconds]
          [--env KEY=VALUE]
          [--consumer-profiles path]
          [--deployment-plan path]
          [--worker-dispatcher-threads positive-integer] [test-definition]

Selects an internal-lab consumer profile and test definition, prepares the lab when
needed, then runs the load-test generator as an indexed Kubernetes Job.

Options:
  --skip-prepare   Start only the Kubernetes load-test Job.
  --skip-drain-wait
                   Do not wait for Kafka consumer lag to reach zero before audit analysis.
  --skip-analysis  Finalize the raw audit log but leave analysis for a later step.
  --deployment     Select a Helm deployment profile without prompting.
                   Legacy mode. When omitted, a dynamic consumer profile is planned.
  --profile        Select a consumer profile without prompting.
  --base-rate      Override load_test.base_tps for this run plan and load test.
                   --base-tps is accepted as a compatibility alias.
  --replicas       Override generated deployment replica count for this run.
  --parallelism    Override generated planner knobs for all topics, for example
                   partitions,workers or partitions,workers,pollers.
  --stub-replicas  Override demo-stubs deployment replica count for this run.
  --order-planning-latency-ms, --batch-planning-latency-ms, --telemetry-planning-latency-ms
                   Set per-topic planning latency used to calculate generated parallelism.
  --order-processing-mode
                   Select processing mode for the order topic.
  --batch-processing-mode
                   Select processing mode for the batch topic.
  --telemetry-processing-mode
                   Select processing mode for the telemetry topic.
  --dry-run-plan   Print the computed run plan and exit before preparing the lab.
  --order-partitions, --batch-partitions, --telemetry-partitions
                   Manually override generated topic partition counts.
  --order-workers, --batch-workers, --telemetry-workers
                   Manually override generated app worker concurrency.
  --order-pollers, --batch-pollers, --telemetry-pollers
                   Manually override generated poll loop concurrency.
  --order-queue-capacity, --batch-queue-capacity, --telemetry-queue-capacity
                   Manually override generated work channel capacity.
  --demo-java-tool-options
                   Override generated demo Helm env.javaToolOptions.
  --demo-cpu-request, --demo-memory-request
                   Override generated demo pod resource requests.
  --demo-cpu-limit, --demo-memory-limit
                   Override generated demo pod resource limits.
  --hpa-*          Override generated application autoscaling values.
  --kafka-implementation
                    Select the host Kafka API broker implementation.
  --kafka-topology  Select the single-node or three-node cluster topology.
  --processing-dispatcher-type
                    Select the coroutine processing dispatcher when the profile supports it.
  --processing-enabled
                    Override demo processing with true or false. Use false for noop mode.
  --audit-log-enabled
                    Override consumer and load-generator audit logging with true or false.
  --metrics-implementation
                    Select MICROMETER or NOOP consumer metrics.
  --lettuce-metrics
                    Enable native Lettuce Redis client metrics with true or false.
  --jdk-http-client-executor
                    Select the sync JDK HTTP client executor mode.
  --worker-dispatcher-threads
                    Set the fixed worker dispatcher thread count.
  --env             Override any generated test environment value. Can be repeated.
  --consumer-profiles
                    Use the generated implementation catalog from a canonical experiment.
  --deployment-plan Use the generated Kubernetes desired state from a canonical experiment.
  -h, --help       Show this help.
EOF
}

while [ "$#" -gt 0 ]; do
  case "$1" in
    --skip-prepare)
      RUN_PREPARE=0
      shift
      ;;
    --skip-drain-wait)
      WAIT_FOR_CONSUMER_DRAIN=0
      shift
      ;;
    --skip-analysis)
      RUN_ANALYSIS=0
      shift
      ;;
    --deployment)
      DEPLOYMENT_PROFILE="${2:?--deployment requires a profile}"
      shift 2
      ;;
    --profile)
      RUN_PROFILE="${2:?--profile requires a profile}"
      EXPLICIT_RUN_PROFILE=1
      shift 2
      ;;
    --base-rate|--base-tps)
      BASE_TPS_OVERRIDE="${2:?$1 requires a positive integer}"
      shift 2
      ;;
    --replicas)
      REPLICA_COUNT="${2:?--replicas requires a positive integer}"
      shift 2
      ;;
    --parallelism)
      RUN_PARALLELISM="${2:?--parallelism requires a comma-separated knob list}"
      shift 2
      ;;
    --stub-replicas)
      STUB_REPLICA_COUNT="${2:?--stub-replicas requires a positive integer}"
      shift 2
      ;;
    --order-processing-mode)
      ORDER_PROCESSING_MODE="${2:?--order-processing-mode requires a mode}"
      shift 2
      ;;
    --batch-processing-mode)
      BATCH_PROCESSING_MODE="${2:?--batch-processing-mode requires a mode}"
      shift 2
      ;;
    --telemetry-processing-mode)
      TELEMETRY_PROCESSING_MODE="${2:?--telemetry-processing-mode requires a mode}"
      shift 2
      ;;
    --order-planning-latency-ms)
      ORDER_PLANNING_LATENCY_MS="${2:?--order-planning-latency-ms requires a positive number}"
      shift 2
      ;;
    --batch-planning-latency-ms)
      BATCH_PLANNING_LATENCY_MS="${2:?--batch-planning-latency-ms requires a positive number}"
      shift 2
      ;;
    --telemetry-planning-latency-ms)
      TELEMETRY_PLANNING_LATENCY_MS="${2:?--telemetry-planning-latency-ms requires a positive number}"
      shift 2
      ;;
    --order-partitions|--batch-partitions|--telemetry-partitions|--order-workers|--batch-workers|--telemetry-workers|--order-pollers|--batch-pollers|--telemetry-pollers|--order-queue-capacity|--batch-queue-capacity|--telemetry-queue-capacity)
      PLAN_MANUAL_ARGS+=("$1" "${2:?$1 requires a positive integer}")
      shift 2
      ;;
    --demo-java-tool-options=*)
      PLAN_HELM_ARGS+=("$1")
      shift
      ;;
    --demo-java-tool-options|--demo-cpu-request|--demo-memory-request|--demo-cpu-limit|--demo-memory-limit|--hpa-enabled|--hpa-min-replicas|--hpa-max-replicas|--hpa-target-cpu-utilization-percentage|--hpa-scale-down-stabilization-window-seconds)
      PLAN_HELM_ARGS+=("$1" "${2:?$1 requires a value}")
      shift 2
      ;;
    --dry-run-plan)
      DRY_RUN_PLAN=1
      shift
      ;;
    --kafka-implementation)
      LAB_KAFKA_IMPLEMENTATION="${2:?--kafka-implementation requires redpanda or apache-kafka}"
      shift 2
      ;;
    --kafka-topology)
      LAB_KAFKA_TOPOLOGY="${2:?--kafka-topology requires single or cluster}"
      shift 2
      ;;
    --processing-dispatcher-type)
      PROCESSING_DISPATCHER_TYPE="${2:?--processing-dispatcher-type requires DEFAULT, FIXED, IO, or VIRTUAL}"
      shift 2
      ;;
    --processing-enabled)
      PROCESSING_ENABLED="${2:?--processing-enabled requires true or false}"
      shift 2
      ;;
    --audit-log-enabled)
      AUDIT_LOG_ENABLED="${2:?--audit-log-enabled requires true or false}"
      shift 2
      ;;
    --metrics-implementation)
      METRICS_IMPLEMENTATION="${2:?--metrics-implementation requires MICROMETER or NOOP}"
      shift 2
      ;;
    --lettuce-metrics)
      LETTUCE_METRICS_ENABLED="${2:?--lettuce-metrics requires true or false}"
      shift 2
      ;;
    --jdk-http-client-executor)
      JDK_HTTP_CLIENT_EXECUTOR="${2:?--jdk-http-client-executor requires DEFAULT or VIRTUAL}"
      shift 2
      ;;
    --worker-dispatcher-threads)
      WORKER_DISPATCHER_THREADS="${2:?--worker-dispatcher-threads requires a positive integer}"
      EXPLICIT_WORKER_DISPATCHER_THREADS=1
      shift 2
      ;;
    --start-alignment)
      START_ALIGNMENT="${2:?--start-alignment requires none or utc_hour}"
      shift 2
      ;;
    --minimum-lead-time-seconds)
      MINIMUM_LEAD_TIME_SECONDS="${2:?--minimum-lead-time-seconds requires a non-negative integer}"
      shift 2
      ;;
    --env)
      ENV_OVERRIDES+=("${2:?--env requires KEY=VALUE}")
      shift 2
      ;;
    --consumer-profiles)
      CONSUMER_PROFILES_PATH="${2:?--consumer-profiles requires a path}"
      shift 2
      ;;
    --deployment-plan)
      DEPLOYMENT_PLAN_PATH="${2:?--deployment-plan requires a path}"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      if [ -n "${TEST_DEFINITION}" ]; then
        echo "Only one test definition can be provided." >&2
        usage >&2
        exit 1
      fi
      TEST_DEFINITION="$1"
      shift
      ;;
  esac
done

if [ ! -f "${LAB_ENV}" ]; then
  echo "Lab config was not found: ${LAB_ENV}" >&2
  echo "Run local demo/infra/internal-lab/scripts/update-lab.sh first." >&2
  exit 1
fi

REQUESTED_KAFKA_IMPLEMENTATION="${LAB_KAFKA_IMPLEMENTATION}"
REQUESTED_KAFKA_TOPOLOGY="${LAB_KAFKA_TOPOLOGY}"
REQUESTED_KAFKA_TRANSPORT="${LAB_KAFKA_TRANSPORT}"
# shellcheck disable=SC1090
. "${LAB_ENV}"
source "${LAB_ROOT}/libexec/lab-image-bindings.sh"
export LAB_HOST LAB_NODE_IP LAB_ROOT LAB_TOPOLOGY
export LAB_APPLICATION_LINK LAB_APPLICATION_HOST LAB_APPLICATION_TARGET
export LAB_APPLICATION_NODE_SELECTOR LAB_CONTROLLER_NODE_SELECTOR
LAB_WORKER_NODE_SELECTOR="${LAB_APPLICATION_NODE_SELECTOR:-}"

node_selector_for_placement() {
  local component="$1"
  local placement="$2"
  case "${placement}" in
    controller|"") printf '%s\n' "${LAB_CONTROLLER_NODE_SELECTOR}" ;;
    worker)
      if [[ -z "${LAB_APPLICATION_TARGET:-}" || -z "${LAB_WORKER_NODE_SELECTOR:-}" ]]; then
        echo "Target ${component} placement 'worker' requires a split internal lab with an application worker." >&2
        return 1
      fi
      printf '%s\n' "${LAB_WORKER_NODE_SELECTOR}"
      ;;
    *)
      echo "Unsupported target ${component} placement: ${placement}" >&2
      return 1
      ;;
  esac
}

if [[ -n "${EXPERIMENT_APPLICATION_PLACEMENT:-}" ]]; then
  LAB_APPLICATION_NODE_SELECTOR="$(node_selector_for_placement application "${EXPERIMENT_APPLICATION_PLACEMENT}")"
else
  LAB_APPLICATION_NODE_SELECTOR="${LAB_WORKER_NODE_SELECTOR:-${LAB_CONTROLLER_NODE_SELECTOR}}"
fi
LAB_STUBS_NODE_SELECTOR="$(node_selector_for_placement stubs "${EXPERIMENT_STUBS_PLACEMENT:-controller}")"
LAB_LOAD_TEST_NODE_SELECTOR="$(node_selector_for_placement generator "${EXPERIMENT_GENERATOR_PLACEMENT:-controller}")"
export LAB_APPLICATION_NODE_SELECTOR LAB_STUBS_NODE_SELECTOR LAB_LOAD_TEST_NODE_SELECTOR
LAB_KAFKA_IMPLEMENTATION="${REQUESTED_KAFKA_IMPLEMENTATION:-${LAB_KAFKA_IMPLEMENTATION:-}}"
LAB_KAFKA_TOPOLOGY="${REQUESTED_KAFKA_TOPOLOGY:-${LAB_KAFKA_TOPOLOGY:-}}"
LAB_KAFKA_TRANSPORT="${REQUESTED_KAFKA_TRANSPORT:-${LAB_KAFKA_TRANSPORT:-plaintext}}"

CURRENT_APP_PROFILE=""
CURRENT_KAFKA_IMPLEMENTATION="${LAB_KAFKA_IMPLEMENTATION:-apache-kafka}"
CURRENT_KAFKA_TOPOLOGY="${LAB_KAFKA_TOPOLOGY:-single}"
CURRENT_PROCESSING_ENABLED="true"
CURRENT_AUDIT_LOG_ENABLED="true"
CURRENT_METRICS_IMPLEMENTATION="MICROMETER"
CURRENT_LETTUCE_METRICS_ENABLED="true"
CURRENT_JDK_HTTP_CLIENT_EXECUTOR="DEFAULT"
CURRENT_PROCESSING_DISPATCHER_TYPE=""
CURRENT_WORKER_DISPATCHER_THREADS="8"
CURRENT_TEST_DEFINITION=""
CURRENT_RUN_PROFILE=""
CURRENT_BASE_TPS=""
CURRENT_REPLICA_COUNT=""
CURRENT_STUB_REPLICA_COUNT=""
CURRENT_ORDER_PROCESSING_MODE=""
CURRENT_BATCH_PROCESSING_MODE=""
CURRENT_TELEMETRY_PROCESSING_MODE=""
if [ -f "${CURRENT_DEPLOYMENT_PATH}" ]; then
  REQUESTED_RUN_PROFILE="${RUN_PROFILE}"
  REQUESTED_BASE_TPS_OVERRIDE="${BASE_TPS_OVERRIDE}"
  REQUESTED_REPLICA_COUNT="${REPLICA_COUNT}"
  REQUESTED_STUB_REPLICA_COUNT="${STUB_REPLICA_COUNT}"
  REQUESTED_ORDER_PROCESSING_MODE="${ORDER_PROCESSING_MODE}"
  REQUESTED_BATCH_PROCESSING_MODE="${BATCH_PROCESSING_MODE}"
  REQUESTED_TELEMETRY_PROCESSING_MODE="${TELEMETRY_PROCESSING_MODE}"
  REQUESTED_ORDER_PLANNING_LATENCY_MS="${ORDER_PLANNING_LATENCY_MS}"
  REQUESTED_BATCH_PLANNING_LATENCY_MS="${BATCH_PLANNING_LATENCY_MS}"
  REQUESTED_TELEMETRY_PLANNING_LATENCY_MS="${TELEMETRY_PLANNING_LATENCY_MS}"
  REQUESTED_PROCESSING_ENABLED="${PROCESSING_ENABLED}"
  REQUESTED_PROCESSING_DISPATCHER_TYPE="${PROCESSING_DISPATCHER_TYPE}"
  REQUESTED_KAFKA_IMPLEMENTATION="${LAB_KAFKA_IMPLEMENTATION}"
  REQUESTED_KAFKA_TOPOLOGY="${LAB_KAFKA_TOPOLOGY}"
  REQUESTED_AUDIT_LOG_ENABLED="${AUDIT_LOG_ENABLED}"
  REQUESTED_METRICS_IMPLEMENTATION="${METRICS_IMPLEMENTATION}"
  REQUESTED_LETTUCE_METRICS_ENABLED="${LETTUCE_METRICS_ENABLED}"
  REQUESTED_JDK_HTTP_CLIENT_EXECUTOR="${JDK_HTTP_CLIENT_EXECUTOR}"
  REQUESTED_WORKER_DISPATCHER_THREADS="${WORKER_DISPATCHER_THREADS}"
  REQUESTED_EXPLICIT_WORKER_DISPATCHER_THREADS="${EXPLICIT_WORKER_DISPATCHER_THREADS}"
  # shellcheck disable=SC1090
  . "${CURRENT_DEPLOYMENT_PATH}"
  CURRENT_APP_PROFILE="${APP_PROFILE:-}"
  CURRENT_KAFKA_IMPLEMENTATION="${LAB_KAFKA_IMPLEMENTATION:-apache-kafka}"
  CURRENT_KAFKA_TOPOLOGY="${LAB_KAFKA_TOPOLOGY:-single}"
  CURRENT_PROCESSING_ENABLED="${PROCESSING_ENABLED:-true}"
  CURRENT_AUDIT_LOG_ENABLED="${AUDIT_LOG_ENABLED:-true}"
  CURRENT_METRICS_IMPLEMENTATION="${METRICS_IMPLEMENTATION:-MICROMETER}"
  CURRENT_LETTUCE_METRICS_ENABLED="${LETTUCE_METRICS_ENABLED:-true}"
  CURRENT_JDK_HTTP_CLIENT_EXECUTOR="${JDK_HTTP_CLIENT_EXECUTOR:-DEFAULT}"
  CURRENT_PROCESSING_DISPATCHER_TYPE="${PROCESSING_DISPATCHER_TYPE:-}"
  CURRENT_WORKER_DISPATCHER_THREADS="${WORKER_DISPATCHER_THREADS:-8}"
  CURRENT_TEST_DEFINITION="${TEST_DEFINITION_NAME:-}"
  CURRENT_RUN_PROFILE="${RUN_PROFILE:-${APP_PROFILE:-}}"
  CURRENT_BASE_TPS="${BASE_TPS:-}"
  CURRENT_REPLICA_COUNT="${REPLICA_COUNT:-}"
  CURRENT_STUB_REPLICA_COUNT="${STUB_REPLICA_COUNT:-}"
  CURRENT_ORDER_PROCESSING_MODE="${ORDER_PROCESSING_MODE:-}"
  CURRENT_BATCH_PROCESSING_MODE="${BATCH_PROCESSING_MODE:-}"
  CURRENT_TELEMETRY_PROCESSING_MODE="${TELEMETRY_PROCESSING_MODE:-}"
  RUN_PROFILE="${REQUESTED_RUN_PROFILE}"
  BASE_TPS_OVERRIDE="${REQUESTED_BASE_TPS_OVERRIDE}"
  REPLICA_COUNT="${REQUESTED_REPLICA_COUNT}"
  STUB_REPLICA_COUNT="${REQUESTED_STUB_REPLICA_COUNT}"
  ORDER_PROCESSING_MODE="${REQUESTED_ORDER_PROCESSING_MODE}"
  BATCH_PROCESSING_MODE="${REQUESTED_BATCH_PROCESSING_MODE}"
  TELEMETRY_PROCESSING_MODE="${REQUESTED_TELEMETRY_PROCESSING_MODE}"
  ORDER_PLANNING_LATENCY_MS="${REQUESTED_ORDER_PLANNING_LATENCY_MS}"
  BATCH_PLANNING_LATENCY_MS="${REQUESTED_BATCH_PLANNING_LATENCY_MS}"
  TELEMETRY_PLANNING_LATENCY_MS="${REQUESTED_TELEMETRY_PLANNING_LATENCY_MS}"
  PROCESSING_ENABLED="${REQUESTED_PROCESSING_ENABLED}"
  PROCESSING_DISPATCHER_TYPE="${REQUESTED_PROCESSING_DISPATCHER_TYPE}"
  LAB_KAFKA_IMPLEMENTATION="${REQUESTED_KAFKA_IMPLEMENTATION}"
  LAB_KAFKA_TOPOLOGY="${REQUESTED_KAFKA_TOPOLOGY}"
  AUDIT_LOG_ENABLED="${REQUESTED_AUDIT_LOG_ENABLED}"
  METRICS_IMPLEMENTATION="${REQUESTED_METRICS_IMPLEMENTATION}"
  LETTUCE_METRICS_ENABLED="${REQUESTED_LETTUCE_METRICS_ENABLED}"
  JDK_HTTP_CLIENT_EXECUTOR="${REQUESTED_JDK_HTTP_CLIENT_EXECUTOR}"
  WORKER_DISPATCHER_THREADS="${REQUESTED_WORKER_DISPATCHER_THREADS}"
  EXPLICIT_WORKER_DISPATCHER_THREADS="${REQUESTED_EXPLICIT_WORKER_DISPATCHER_THREADS}"
fi

normalize_kafka_implementation() {
  case "$1" in
    redpanda|rp) printf "%s\n" "redpanda" ;;
    apache-kafka|apache|kafka) printf "%s\n" "apache-kafka" ;;
    *)
      echo "kafka-implementation must be redpanda or apache-kafka: $1" >&2
      exit 1
      ;;
  esac
}

normalize_kafka_topology() {
  case "$1" in
    single) printf "%s\n" "single" ;;
    cluster|three-node) printf "%s\n" "cluster" ;;
    *) echo "kafka-topology must be single or cluster: $1" >&2; exit 1 ;;
  esac
}

normalize_kafka_transport() {
  case "$1" in
    plaintext|PLAINTEXT) printf '%s\n' plaintext ;;
    tls|TLS) printf '%s\n' tls ;;
    *) echo "kafka transport must be plaintext or tls: $1" >&2; exit 1 ;;
  esac
}

select_file() {
  local title="$1"
  local directory="$2"
  local default_name="$3"
  shift 3
  local -a files=("$@")
  local index choice label default_index=""

  echo "${title}:" >&2
  for index in "${!files[@]}"; do
    label="$(basename "${files[$index]}" .yaml)"
    if [ "${label}" = "${default_name}" ]; then
      default_index="$((index + 1))"
      printf "  %2d) %s [current]\n" "$((index + 1))" "${label}" >&2
    else
      printf "  %2d) %s\n" "$((index + 1))" "${label}" >&2
    fi
  done

  if [ -n "${default_index}" ]; then
    read -r -p "Select number [${default_index}]: " choice
    choice="${choice:-${default_index}}"
  else
    read -r -p "Select number: " choice
  fi

  if ! [[ "${choice}" =~ ^[0-9]+$ ]] || (( choice < 1 || choice > ${#files[@]} )); then
    echo "Invalid selection: ${choice}" >&2
    exit 1
  fi
  printf "%s\n" "${files[$((choice - 1))]}"
}

select_value() {
  local title="$1"
  local default_value="$2"
  shift 2
  local -a values=("$@")
  local index choice default_index=""

  echo "${title}:" >&2
  for index in "${!values[@]}"; do
    if [ "${values[$index]}" = "${default_value}" ]; then
      default_index="$((index + 1))"
      printf "  %2d) %s [current]\n" "$((index + 1))" "${values[$index]}" >&2
    else
      printf "  %2d) %s\n" "$((index + 1))" "${values[$index]}" >&2
    fi
  done

  read -r -p "Select number [${default_index}]: " choice
  choice="${choice:-${default_index}}"
  if ! [[ "${choice}" =~ ^[0-9]+$ ]] || (( choice < 1 || choice > ${#values[@]} )); then
    echo "Invalid selection: ${choice}" >&2
    exit 1
  fi
  printf "%s\n" "${values[$((choice - 1))]}"
}

resolve_yaml() {
  local directory="$1"
  local value="$2"
  case "${value}" in
    */*|*\\*)
      if [ "${value#/}" = "${value}" ]; then
        printf "%s/%s\n" "${LAB_ROOT}" "${value}"
      else
        printf "%s\n" "${value}"
      fi
      ;;
    *.yaml) printf "%s/%s\n" "${directory}" "${value}" ;;
    *) printf "%s/%s.yaml\n" "${directory}" "${value}" ;;
  esac
}

list_run_profiles() {
  python3 "${LAB_ROOT}/helpers/plan-run.py" \
    --consumer-profiles "${CONSUMER_PROFILES_PATH}" \
    --list-profiles
}

run_profile_exists() {
  local profile="$1"
  list_run_profiles | grep -Fxq "${profile}"
}

profile_dispatcher_info() {
  local profile="$1"
  python3 "${LAB_ROOT}/helpers/plan-run.py" \
    --consumer-profiles "${CONSUMER_PROFILES_PATH}" \
    --profile "${profile}" \
    --profile-dispatchers
}

profile_planning_latency_info() {
  local profile="$1"
  python3 "${LAB_ROOT}/helpers/plan-run.py" \
    --consumer-profiles "${CONSUMER_PROFILES_PATH}" \
    --profile "${profile}" \
    --profile-planning-latencies
}

profile_processing_mode_info() {
  local profile="$1"
  python3 "${LAB_ROOT}/helpers/plan-run.py" \
    --consumer-profiles "${CONSUMER_PROFILES_PATH}" \
    --profile "${profile}" \
    --current-deployment-env "${CURRENT_DEPLOYMENT_PATH}" \
    --profile-processing-modes
}

definition_base_tps() {
  local definition="$1"
  python3 - "${definition}" <<'PY'
import sys
from pathlib import Path

try:
    import yaml
except ImportError as error:
    raise SystemExit("PyYAML is required. Install python3-yaml on the lab host.") from error

definition = yaml.safe_load(Path(sys.argv[1]).read_text(encoding="utf-8")) or {}
load_test = definition.get("load_test") or {}
print(load_test.get("base_tps", 10000))
PY
}

print_run_plan() {
  RUN_PLAN_PATH="${RUN_PLAN_PATH}" python3 - <<'PY'
import json
import os
from pathlib import Path

plan = json.loads(Path(os.environ["RUN_PLAN_PATH"]).read_text(encoding="utf-8"))
print("run_plan:")
print(f"  profile: {plan['profile']}")
print(f"  spring_profile: {plan['spring_profile']}")
print(f"  base_tps: {plan['base_tps']}")
print(f"  replicas: {plan['replica_count']}")
print(f"  processing_dispatcher_type: {plan.get('processing_dispatcher_type') or '-'}")
print(f"  jdk_http_client_executor: {plan.get('jdk_http_client_executor') or 'DEFAULT'}")
print("  topics:")
for topic in plan["topics"]:
    manual = topic.get("manual_overrides") or {}
    print(f"    {topic['name']}:")
    print(f"      kafka_topic: {topic['kafka_topic']}")
    print(f"      target_tps: {topic['target_tps']:.2f}")
    print(f"      average_processing_ms: {topic['average_processing_ms']:.2f}")
    print(f"      required_parallelism: {topic['required_parallelism']}")
    print(f"      processing_mode: {topic['processing_mode']}")
    print(f"      parallelism: {', '.join(topic['parallelism'])}")
    print(f"      partitions: {topic['partitions']}")
    if "workers" in topic.get("parallelism", []):
        print(f"      workers: {topic['worker_concurrency']}")
    if "pollers" in topic.get("parallelism", []):
        print(f"      pollers: {topic['poll_loop_concurrency']}")
    print(f"      work_channel_capacity: {topic['work_channel_capacity']}")
    if manual:
        print("      manual_overrides:")
        for key, value in manual.items():
            print(f"        {key}: {value}")
print(f"  values: {plan['values_path']}")
PY
}

edit_run_plan_args() {
  RUN_PLAN_PATH="${RUN_PLAN_PATH}" python3 - <<'PY'
import json
import os
import sys
from pathlib import Path

plan = json.loads(Path(os.environ["RUN_PLAN_PATH"]).read_text(encoding="utf-8"))
field_map = {
    "partitions": ("partitions", "partitions"),
    "workers": ("worker_concurrency", "workers"),
    "pollers": ("poll_loop_concurrency", "pollers"),
}
args: list[str] = []
try:
    input_stream = open("/dev/tty", "r", encoding="utf-8")
except OSError:
    input_stream = sys.stdin

def read_value(prompt: str) -> str:
    print(prompt, end="", file=sys.stderr, flush=True)
    value = input_stream.readline()
    print("", file=sys.stderr)
    if value == "":
        return ""
    return value.strip()

for topic in plan["topics"]:
    name = topic["name"]
    print(f"{name}:", file=sys.stderr)
    allowed_modes = list(topic.get("allowed_processing_modes") or [])
    current_mode = str(topic.get("processing_mode", ""))
    if allowed_modes:
        print(f"  processing_mode: {current_mode}", file=sys.stderr)
        for index, mode in enumerate(allowed_modes, start=1):
            suffix = " [current]" if mode == current_mode else ""
            print(f"    {index}) {mode}{suffix}", file=sys.stderr)
        value = read_value("    new mode number/name (Enter to keep): ")
        if value:
            if value.isdigit() and 1 <= int(value) <= len(allowed_modes):
                value = allowed_modes[int(value) - 1]
            if value not in allowed_modes:
                raise SystemExit(f"{name} processing_mode must be one of: {', '.join(allowed_modes)}")
            args.extend([f"--{name}-processing-mode", value])
    for knob in ("partitions", "workers", "pollers"):
        if knob not in topic.get("parallelism", []):
            continue
        field, suffix = field_map[knob]
        current = int(topic[field])
        print(f"  {knob}: {current}", file=sys.stderr)
        value = read_value("    new value (Enter to keep): ")
        if not value:
            continue
        if not value.isdigit() or int(value) <= 0:
            raise SystemExit(f"{name} {knob} must be a positive integer: {value}")
        args.extend([f"--{name}-{suffix}", value])
    print("", file=sys.stderr)
print("PLAN_MANUAL_ARGS_TEXT='" + " ".join(args) + "'")
PY
}

if [ -n "${DEPLOYMENT_PROFILE}" ] && [ -n "${RUN_PROFILE}" ]; then
  echo "--deployment and --profile cannot be used together." >&2
  exit 1
fi

if [ -z "${TEST_DEFINITION}" ]; then
  if [ ! -t 0 ]; then
    TEST_DEFINITION="${CURRENT_TEST_DEFINITION:?test definition is required without interactive input}"
    TEST_DEFINITION="$(resolve_yaml "${TEST_DIR}" "${TEST_DEFINITION}")"
  else
    mapfile -t TEST_DEFINITIONS < <(find "${TEST_DIR}" -maxdepth 1 -type f -name '*.yaml' | sort)
    TEST_DEFINITION="$(select_file "Available test definitions" "${TEST_DIR}" "${CURRENT_TEST_DEFINITION}" "${TEST_DEFINITIONS[@]}")"
  fi
else
  TEST_DEFINITION="$(resolve_yaml "${TEST_DIR}" "${TEST_DEFINITION}")"
fi

if [ ! -f "${TEST_DEFINITION}" ]; then
  echo "Test definition was not found: ${TEST_DEFINITION}" >&2
  exit 1
fi

if [ -n "${DEPLOYMENT_PROFILE}" ]; then
  DEPLOYMENT_PROFILE="$(resolve_yaml "${DEPLOYMENT_PROFILE_DIR}" "${DEPLOYMENT_PROFILE}")"
else
  if [ -z "${RUN_PROFILE}" ]; then
    if [ ! -t 0 ]; then
      RUN_PROFILE="${CURRENT_RUN_PROFILE:-ckc}"
      if ! run_profile_exists "${RUN_PROFILE}"; then
        RUN_PROFILE="ckc"
      fi
    else
      mapfile -t RUN_PROFILES < <(list_run_profiles)
      RUN_PROFILE_DEFAULT="${CURRENT_RUN_PROFILE:-ckc}"
      if ! printf '%s\n' "${RUN_PROFILES[@]}" | grep -Fxq "${RUN_PROFILE_DEFAULT}"; then
        RUN_PROFILE_DEFAULT="ckc"
      fi
      RUN_PROFILE="$(select_value "Available consumer profiles" "${RUN_PROFILE_DEFAULT}" "${RUN_PROFILES[@]}")"
    fi
  elif [ "${EXPLICIT_RUN_PROFILE}" -eq 0 ] && ! run_profile_exists "${RUN_PROFILE}"; then
    RUN_PROFILE="ckc"
  fi
fi

if [ -z "${LAB_KAFKA_IMPLEMENTATION}" ]; then
  if [ ! -t 0 ]; then
    LAB_KAFKA_IMPLEMENTATION="${CURRENT_KAFKA_IMPLEMENTATION}"
  else
    LAB_KAFKA_IMPLEMENTATION="$(select_value "Kafka broker implementation" "${CURRENT_KAFKA_IMPLEMENTATION}" apache-kafka redpanda)"
  fi
fi
LAB_KAFKA_IMPLEMENTATION="$(normalize_kafka_implementation "${LAB_KAFKA_IMPLEMENTATION}")"
if [ -z "${LAB_KAFKA_TOPOLOGY}" ]; then
  if [ ! -t 0 ] || [ "${LAB_KAFKA_IMPLEMENTATION}" = "redpanda" ]; then
    LAB_KAFKA_TOPOLOGY="${CURRENT_KAFKA_TOPOLOGY}"
  else
    LAB_KAFKA_TOPOLOGY="$(select_value "Kafka topology" "${CURRENT_KAFKA_TOPOLOGY}" single cluster)"
  fi
fi
LAB_KAFKA_TOPOLOGY="$(normalize_kafka_topology "${LAB_KAFKA_TOPOLOGY}")"
LAB_KAFKA_TRANSPORT="$(normalize_kafka_transport "${LAB_KAFKA_TRANSPORT}")"
if [ "${LAB_KAFKA_IMPLEMENTATION}" = "redpanda" ] && [ "${LAB_KAFKA_TOPOLOGY}" != "single" ]; then
  echo "kafka-topology cluster requires apache-kafka." >&2
  exit 1
fi
if [ "${LAB_KAFKA_TRANSPORT}" = "tls" ] && [ "${LAB_KAFKA_IMPLEMENTATION}" != "apache-kafka" ]; then
  echo "kafka transport tls requires apache-kafka." >&2
  exit 1
fi
KAFKA_SECURITY_PROTOCOL="PLAINTEXT"
if [ "${LAB_KAFKA_TRANSPORT}" = "tls" ]; then
  KAFKA_SECURITY_PROTOCOL="SSL"
fi
if [ "${LAB_KAFKA_TOPOLOGY}" = "cluster" ]; then
  KAFKA_BOOTSTRAP_HOST="127.0.0.1:9092,127.0.0.1:9093,127.0.0.1:9094"
  KAFKA_BOOTSTRAP_K8S="ckc-external-kafka.ckc-perf.svc.cluster.local:9092,ckc-external-kafka.ckc-perf.svc.cluster.local:9093,ckc-external-kafka.ckc-perf.svc.cluster.local:9094"
  APACHE_KAFKA_ADMIN_CONTAINER="ckc-perf-kafka-1"
else
  KAFKA_BOOTSTRAP_HOST="127.0.0.1:9092"
  KAFKA_BOOTSTRAP_K8S="ckc-external-kafka.ckc-perf.svc.cluster.local:9092"
  APACHE_KAFKA_ADMIN_CONTAINER="ckc-perf-kafka"
fi
if [ "${LAB_KAFKA_TRANSPORT}" = "tls" ]; then
  if [ "${LAB_KAFKA_TOPOLOGY}" = "cluster" ]; then
    KAFKA_BOOTSTRAP_HOST="127.0.0.1:19092,127.0.0.1:19093,127.0.0.1:19094"
    KAFKA_BOOTSTRAP_K8S="ckc-external-kafka.ckc-perf.svc.cluster.local:19092,ckc-external-kafka.ckc-perf.svc.cluster.local:19093,ckc-external-kafka.ckc-perf.svc.cluster.local:19094"
  else
    KAFKA_BOOTSTRAP_HOST="127.0.0.1:19092"
    KAFKA_BOOTSTRAP_K8S="ckc-external-kafka.ckc-perf.svc.cluster.local:19092"
  fi
fi

if [ -z "${PROCESSING_ENABLED}" ]; then
  if [ ! -t 0 ]; then
    PROCESSING_ENABLED="${CURRENT_PROCESSING_ENABLED}"
  else
    PROCESSING_ENABLED="$(select_value "Enable business processing" "${CURRENT_PROCESSING_ENABLED}" true false)"
  fi
fi
if [ "${PROCESSING_ENABLED}" != "true" ] && [ "${PROCESSING_ENABLED}" != "false" ]; then
  echo "processing-enabled must be true or false: ${PROCESSING_ENABLED}" >&2
  exit 1
fi

if [ -n "${DEPLOYMENT_PLAN_PATH}" ]; then
  # The canonical deployment plan owns project resource replicas. Do not turn
  # the persisted interactive-run value into an out-of-band override.
  STUB_REPLICA_COUNT=""
elif [ -z "${STUB_REPLICA_COUNT}" ]; then
  if [ ! -t 0 ]; then
    STUB_REPLICA_COUNT="${CURRENT_STUB_REPLICA_COUNT}"
  else
    STUB_REPLICA_DEFAULT="${CURRENT_STUB_REPLICA_COUNT:-1}"
    read -r -p "Demo stubs replicas [${STUB_REPLICA_DEFAULT}]: " STUB_REPLICA_COUNT
    STUB_REPLICA_COUNT="${STUB_REPLICA_COUNT:-${STUB_REPLICA_DEFAULT}}"
  fi
fi
if [ -n "${STUB_REPLICA_COUNT}" ] && ! [[ "${STUB_REPLICA_COUNT}" =~ ^[1-9][0-9]*$ ]]; then
  echo "stub-replicas must be a positive integer: ${STUB_REPLICA_COUNT}" >&2
  exit 1
fi

if [ -z "${DEPLOYMENT_PROFILE}" ]; then
  if [ -z "${BASE_TPS_OVERRIDE}" ]; then
    BASE_TPS_DEFAULT="$(definition_base_tps "${TEST_DEFINITION}")"
    if [ ! -t 0 ]; then
      BASE_TPS_OVERRIDE="${BASE_TPS_DEFAULT}"
    else
      read -r -p "Base rate TPS [${BASE_TPS_DEFAULT}]: " BASE_TPS_OVERRIDE
      BASE_TPS_OVERRIDE="${BASE_TPS_OVERRIDE:-${BASE_TPS_DEFAULT}}"
    fi
  fi
  if [ -n "${BASE_TPS_OVERRIDE}" ] && ! [[ "${BASE_TPS_OVERRIDE}" =~ ^[1-9][0-9]*$ ]]; then
    echo "base-tps must be a positive integer: ${BASE_TPS_OVERRIDE}" >&2
    exit 1
  fi
  if [ -n "${RUN_PROFILE}" ]; then
    eval "$(profile_planning_latency_info "${RUN_PROFILE}")"
    eval "$(profile_processing_mode_info "${RUN_PROFILE}")"
    ORDER_PLANNING_LATENCY_DEFAULT="${ORDER_PLANNING_LATENCY_DEFAULT:-}"
    BATCH_PLANNING_LATENCY_DEFAULT="${BATCH_PLANNING_LATENCY_DEFAULT:-}"
    TELEMETRY_PLANNING_LATENCY_DEFAULT="${TELEMETRY_PLANNING_LATENCY_DEFAULT:-}"
    if [ -z "${REPLICA_COUNT}" ]; then
      if [ ! -t 0 ]; then
        REPLICA_COUNT="${REPLICA_COUNT_DEFAULT}"
      else
        read -r -p "Replicas [${REPLICA_COUNT_DEFAULT}]: " REPLICA_COUNT
        REPLICA_COUNT="${REPLICA_COUNT:-${REPLICA_COUNT_DEFAULT}}"
      fi
    fi
    if ! [[ "${REPLICA_COUNT}" =~ ^[1-9][0-9]*$ ]]; then
      echo "replicas must be a positive integer: ${REPLICA_COUNT}" >&2
      exit 1
    fi
    if [ -z "${ORDER_PROCESSING_MODE}" ]; then
      if [ ! -t 0 ]; then
        ORDER_PROCESSING_MODE="${ORDER_PROCESSING_MODE_DEFAULT}"
      else
        # shellcheck disable=SC2206
        ORDER_PROCESSING_MODE_ALLOWED_VALUES=(${ORDER_PROCESSING_MODE_ALLOWED})
        ORDER_PROCESSING_MODE="$(select_value "Order processing mode" "${ORDER_PROCESSING_MODE_DEFAULT}" "${ORDER_PROCESSING_MODE_ALLOWED_VALUES[@]}")"
      fi
    fi
    if [ -z "${BATCH_PROCESSING_MODE}" ]; then
      if [ ! -t 0 ]; then
        BATCH_PROCESSING_MODE="${BATCH_PROCESSING_MODE_DEFAULT}"
      else
        # shellcheck disable=SC2206
        BATCH_PROCESSING_MODE_ALLOWED_VALUES=(${BATCH_PROCESSING_MODE_ALLOWED})
        BATCH_PROCESSING_MODE="$(select_value "Batch processing mode" "${BATCH_PROCESSING_MODE_DEFAULT}" "${BATCH_PROCESSING_MODE_ALLOWED_VALUES[@]}")"
      fi
    fi
    if [ -z "${TELEMETRY_PROCESSING_MODE}" ]; then
      if [ ! -t 0 ]; then
        TELEMETRY_PROCESSING_MODE="${TELEMETRY_PROCESSING_MODE_DEFAULT}"
      else
        # shellcheck disable=SC2206
        TELEMETRY_PROCESSING_MODE_ALLOWED_VALUES=(${TELEMETRY_PROCESSING_MODE_ALLOWED})
        TELEMETRY_PROCESSING_MODE="$(select_value "Telemetry processing mode" "${TELEMETRY_PROCESSING_MODE_DEFAULT}" "${TELEMETRY_PROCESSING_MODE_ALLOWED_VALUES[@]}")"
      fi
    fi
  fi

  if [ -z "${ORDER_PLANNING_LATENCY_MS}" ]; then
    if [ ! -t 0 ]; then
      ORDER_PLANNING_LATENCY_MS="${ORDER_PLANNING_LATENCY_DEFAULT:-}"
    else
      read -r -p "Order planning latency ms [${ORDER_PLANNING_LATENCY_DEFAULT:-}]: " ORDER_PLANNING_LATENCY_MS
      ORDER_PLANNING_LATENCY_MS="${ORDER_PLANNING_LATENCY_MS:-${ORDER_PLANNING_LATENCY_DEFAULT:-}}"
    fi
  fi
  if [ -z "${BATCH_PLANNING_LATENCY_MS}" ]; then
    if [ ! -t 0 ]; then
      BATCH_PLANNING_LATENCY_MS="${BATCH_PLANNING_LATENCY_DEFAULT:-}"
    else
      read -r -p "Batch planning latency ms [${BATCH_PLANNING_LATENCY_DEFAULT:-}]: " BATCH_PLANNING_LATENCY_MS
      BATCH_PLANNING_LATENCY_MS="${BATCH_PLANNING_LATENCY_MS:-${BATCH_PLANNING_LATENCY_DEFAULT:-}}"
    fi
  fi
  if [ -z "${TELEMETRY_PLANNING_LATENCY_MS}" ]; then
    if [ ! -t 0 ]; then
      TELEMETRY_PLANNING_LATENCY_MS="${TELEMETRY_PLANNING_LATENCY_DEFAULT:-}"
    else
      read -r -p "Telemetry planning latency ms [${TELEMETRY_PLANNING_LATENCY_DEFAULT:-}]: " TELEMETRY_PLANNING_LATENCY_MS
      TELEMETRY_PLANNING_LATENCY_MS="${TELEMETRY_PLANNING_LATENCY_MS:-${TELEMETRY_PLANNING_LATENCY_DEFAULT:-}}"
    fi
  fi
  for latency in \
    "order-planning-latency-ms:${ORDER_PLANNING_LATENCY_MS}" \
    "batch-planning-latency-ms:${BATCH_PLANNING_LATENCY_MS}" \
    "telemetry-planning-latency-ms:${TELEMETRY_PLANNING_LATENCY_MS}"; do
    key="${latency%%:*}"
    value="${latency#*:}"
    if [ -z "${value}" ]; then
      echo "${key} is required." >&2
      exit 1
    fi
    if ! [[ "${value}" =~ ^[0-9]+([.][0-9]+)?$ ]]; then
      echo "${key} must be a positive number: ${value}" >&2
      exit 1
    fi
  done

  if [ -n "${RUN_PROFILE}" ]; then
    eval "$(profile_dispatcher_info "${RUN_PROFILE}")"
    read -r -a PROCESSING_DISPATCHER_ALLOWED_VALUES <<< "${PROCESSING_DISPATCHER_ALLOWED:-}"
    PROCESSING_DISPATCHER_TYPE="$(printf '%s' "${PROCESSING_DISPATCHER_TYPE}" | tr '[:lower:]' '[:upper:]')"
    CURRENT_PROCESSING_DISPATCHER_TYPE="$(printf '%s' "${CURRENT_PROCESSING_DISPATCHER_TYPE}" | tr '[:lower:]' '[:upper:]')"
    if [ "${#PROCESSING_DISPATCHER_ALLOWED_VALUES[@]}" -eq 0 ]; then
      if [ -n "${PROCESSING_DISPATCHER_TYPE}" ]; then
        echo "processing-dispatcher-type is not supported for profile ${RUN_PROFILE}." >&2
        exit 1
      fi
      if [ -t 0 ]; then
        echo "Processing dispatcher: not supported for profile ${RUN_PROFILE}." >&2
      fi
      PROCESSING_DISPATCHER_TYPE=""
    else
      if [ -z "${PROCESSING_DISPATCHER_TYPE}" ]; then
        PROCESSING_DISPATCHER_DEFAULT="${PROCESSING_DISPATCHER_DEFAULT:-${PROCESSING_DISPATCHER_ALLOWED_VALUES[0]}}"
        if printf '%s\n' "${PROCESSING_DISPATCHER_ALLOWED_VALUES[@]}" | grep -Fxq "${CURRENT_PROCESSING_DISPATCHER_TYPE}"; then
          PROCESSING_DISPATCHER_DEFAULT="${CURRENT_PROCESSING_DISPATCHER_TYPE}"
        fi
        if [ ! -t 0 ]; then
          PROCESSING_DISPATCHER_TYPE="${PROCESSING_DISPATCHER_DEFAULT}"
        else
          PROCESSING_DISPATCHER_TYPE="$(select_value "Processing dispatcher" "${PROCESSING_DISPATCHER_DEFAULT}" "${PROCESSING_DISPATCHER_ALLOWED_VALUES[@]}")"
        fi
      elif ! printf '%s\n' "${PROCESSING_DISPATCHER_ALLOWED_VALUES[@]}" | grep -Fxq "${PROCESSING_DISPATCHER_TYPE}"; then
        echo "processing-dispatcher-type ${PROCESSING_DISPATCHER_TYPE} is not valid for profile ${RUN_PROFILE}." >&2
        echo "Allowed: ${PROCESSING_DISPATCHER_ALLOWED:-none}" >&2
        exit 1
      fi
    fi
    if [ "${PROCESSING_DISPATCHER_TYPE:-}" = "FIXED" ]; then
      if [ -z "${WORKER_DISPATCHER_THREADS}" ]; then
        if [ ! -t 0 ]; then
          WORKER_DISPATCHER_THREADS="${CURRENT_WORKER_DISPATCHER_THREADS}"
        else
          read -r -p "Worker dispatcher threads [${CURRENT_WORKER_DISPATCHER_THREADS}]: " WORKER_DISPATCHER_THREADS
          WORKER_DISPATCHER_THREADS="${WORKER_DISPATCHER_THREADS:-${CURRENT_WORKER_DISPATCHER_THREADS}}"
        fi
      fi
      if ! [[ "${WORKER_DISPATCHER_THREADS}" =~ ^[1-9][0-9]*$ ]]; then
        echo "worker-dispatcher-threads must be a positive integer: ${WORKER_DISPATCHER_THREADS}" >&2
        exit 1
      fi
    elif [ "${EXPLICIT_WORKER_DISPATCHER_THREADS}" -eq 1 ]; then
      echo "worker-dispatcher-threads is only valid with PROCESSING_DISPATCHER_TYPE=FIXED." >&2
      exit 1
    else
      WORKER_DISPATCHER_THREADS=""
    fi
  fi
fi

if [ -z "${AUDIT_LOG_ENABLED}" ]; then
  if [ ! -t 0 ]; then
    AUDIT_LOG_ENABLED="${CURRENT_AUDIT_LOG_ENABLED}"
  else
    AUDIT_LOG_ENABLED="$(select_value "Enable audit logging" "${CURRENT_AUDIT_LOG_ENABLED}" true false)"
  fi
fi
if [ "${AUDIT_LOG_ENABLED}" != "true" ] && [ "${AUDIT_LOG_ENABLED}" != "false" ]; then
  echo "audit-log-enabled must be true or false: ${AUDIT_LOG_ENABLED}" >&2
  exit 1
fi
if [ "${CONSUMER_DRAIN_REQUIRED}" != "true" ] && [ "${CONSUMER_DRAIN_REQUIRED}" != "false" ]; then
  echo "CONSUMER_DRAIN_REQUIRED must be true or false after overrides: ${CONSUMER_DRAIN_REQUIRED}" >&2
  exit 1
fi

if [ -z "${METRICS_IMPLEMENTATION}" ]; then
  if [ ! -t 0 ]; then
    METRICS_IMPLEMENTATION="${CURRENT_METRICS_IMPLEMENTATION}"
  else
    METRICS_IMPLEMENTATION="$(select_value "Consumer metrics implementation" "${CURRENT_METRICS_IMPLEMENTATION}" MICROMETER NOOP)"
  fi
fi
METRICS_IMPLEMENTATION="$(printf '%s' "${METRICS_IMPLEMENTATION}" | tr '[:lower:]' '[:upper:]')"
if [ "${METRICS_IMPLEMENTATION}" != "MICROMETER" ] && [ "${METRICS_IMPLEMENTATION}" != "NOOP" ]; then
  echo "metrics-implementation must be MICROMETER or NOOP: ${METRICS_IMPLEMENTATION}" >&2
  exit 1
fi

if [ -z "${LETTUCE_METRICS_ENABLED}" ]; then
  if [ ! -t 0 ]; then
    LETTUCE_METRICS_ENABLED="${CURRENT_LETTUCE_METRICS_ENABLED}"
  else
    LETTUCE_METRICS_ENABLED="$(select_value "Enable Lettuce Redis client metrics" "${CURRENT_LETTUCE_METRICS_ENABLED}" true false)"
  fi
fi
if [ "${LETTUCE_METRICS_ENABLED}" != "true" ] && [ "${LETTUCE_METRICS_ENABLED}" != "false" ]; then
  echo "lettuce-metrics must be true or false: ${LETTUCE_METRICS_ENABLED}" >&2
  exit 1
fi

if [ -z "${JDK_HTTP_CLIENT_EXECUTOR}" ]; then
  if [ ! -t 0 ]; then
    JDK_HTTP_CLIENT_EXECUTOR="${CURRENT_JDK_HTTP_CLIENT_EXECUTOR}"
  else
    CURRENT_JDK_HTTP_CLIENT_EXECUTOR="$(printf '%s' "${CURRENT_JDK_HTTP_CLIENT_EXECUTOR}" | tr '[:lower:]' '[:upper:]')"
    JDK_HTTP_CLIENT_EXECUTOR="$(select_value "Sync JDK HTTP client executor" "${CURRENT_JDK_HTTP_CLIENT_EXECUTOR}" DEFAULT VIRTUAL)"
  fi
fi
JDK_HTTP_CLIENT_EXECUTOR="$(printf '%s' "${JDK_HTTP_CLIENT_EXECUTOR}" | tr '[:lower:]' '[:upper:]')"
if [ "${JDK_HTTP_CLIENT_EXECUTOR}" != "DEFAULT" ] && [ "${JDK_HTTP_CLIENT_EXECUTOR}" != "VIRTUAL" ]; then
  echo "jdk-http-client-executor must be DEFAULT or VIRTUAL: ${JDK_HTTP_CLIENT_EXECUTOR}" >&2
  exit 1
fi

if [ -z "${DEPLOYMENT_PROFILE}" ]; then
  PLAN_OUTPUT_DIR="${LAB_ROOT}/state/generated"
  PLAN_ENV_FILE="${PLAN_OUTPUT_DIR}/run-plan.env"
  mkdir -p "${PLAN_OUTPUT_DIR}"
  PLAN_ARGS=(
    "${TEST_DEFINITION}"
    --profile "${RUN_PROFILE}"
    --consumer-profiles "${CONSUMER_PROFILES_PATH}"
    --output-dir "${PLAN_OUTPUT_DIR}"
    --current-deployment-env "${CURRENT_DEPLOYMENT_PATH}"
    --processing-enabled "${PROCESSING_ENABLED}"
    --repo-dir "${LAB_ROOT}"
  )
  if [ -n "${BASE_TPS_OVERRIDE}" ]; then
    PLAN_ARGS+=(--base-tps "${BASE_TPS_OVERRIDE}")
  fi
  if [ -n "${REPLICA_COUNT}" ]; then
    PLAN_ARGS+=(--replicas "${REPLICA_COUNT}")
  fi
  if [ -n "${RUN_PARALLELISM}" ]; then
    PLAN_ARGS+=(--parallelism "${RUN_PARALLELISM}")
  fi
  if [ -n "${PROCESSING_DISPATCHER_TYPE}" ]; then
    PLAN_ARGS+=(--processing-dispatcher-type "${PROCESSING_DISPATCHER_TYPE}")
  fi
  if [ -n "${JDK_HTTP_CLIENT_EXECUTOR}" ]; then
    PLAN_ARGS+=(--jdk-http-client-executor "${JDK_HTTP_CLIENT_EXECUTOR}")
  fi
  if [ -n "${ORDER_PROCESSING_MODE}" ]; then
    PLAN_ARGS+=(--order-processing-mode "${ORDER_PROCESSING_MODE}")
  fi
  if [ -n "${BATCH_PROCESSING_MODE}" ]; then
    PLAN_ARGS+=(--batch-processing-mode "${BATCH_PROCESSING_MODE}")
  fi
  if [ -n "${TELEMETRY_PROCESSING_MODE}" ]; then
    PLAN_ARGS+=(--telemetry-processing-mode "${TELEMETRY_PROCESSING_MODE}")
  fi
  if [ -n "${ORDER_PLANNING_LATENCY_MS}" ]; then
    PLAN_ARGS+=(--order-planning-latency-ms "${ORDER_PLANNING_LATENCY_MS}")
  fi
  if [ -n "${BATCH_PLANNING_LATENCY_MS}" ]; then
    PLAN_ARGS+=(--batch-planning-latency-ms "${BATCH_PLANNING_LATENCY_MS}")
  fi
  if [ -n "${TELEMETRY_PLANNING_LATENCY_MS}" ]; then
    PLAN_ARGS+=(--telemetry-planning-latency-ms "${TELEMETRY_PLANNING_LATENCY_MS}")
  fi
  if [ "${#PLAN_MANUAL_ARGS[@]}" -gt 0 ]; then
    PLAN_ARGS+=("${PLAN_MANUAL_ARGS[@]}")
  fi
  if [ "${#PLAN_HELM_ARGS[@]}" -gt 0 ]; then
    PLAN_ARGS+=("${PLAN_HELM_ARGS[@]}")
  fi
  python3 "${LAB_ROOT}/helpers/plan-run.py" "${PLAN_ARGS[@]}" > "${PLAN_ENV_FILE}"
  # shellcheck disable=SC1090
  . "${PLAN_ENV_FILE}"
  DEPLOYMENT_PROFILE="${RUN_PLAN_VALUES}"
fi

if [ ! -f "${DEPLOYMENT_PROFILE}" ]; then
  echo "Deployment profile was not found: ${DEPLOYMENT_PROFILE}" >&2
  exit 1
fi

if [ -n "${RUN_PROFILE}" ]; then
  echo "Consumer profile: ${RUN_PROFILE}"
else
  echo "Deployment profile: $(basename "${DEPLOYMENT_PROFILE}" .yaml)"
fi
echo "Kafka broker implementation: ${LAB_KAFKA_IMPLEMENTATION}"
echo "Kafka topology: ${LAB_KAFKA_TOPOLOGY}"
echo "Processing enabled: ${PROCESSING_ENABLED}"
echo "Audit logging enabled: ${AUDIT_LOG_ENABLED}"
echo "Consumer metrics implementation: ${METRICS_IMPLEMENTATION}"
echo "Lettuce metrics enabled: ${LETTUCE_METRICS_ENABLED}"
echo "JDK HTTP client executor: ${JDK_HTTP_CLIENT_EXECUTOR}"
echo "Thread Stats snapshots: ${THREAD_STATS_SNAPSHOT_ENABLED} every ${THREAD_STATS_SNAPSHOT_INTERVAL_SECONDS}s"
if [ -n "${PROCESSING_DISPATCHER_TYPE}" ]; then
  echo "Processing dispatcher: ${PROCESSING_DISPATCHER_TYPE}"
fi
if [ -n "${REPLICA_COUNT}" ]; then
  echo "Replicas: ${REPLICA_COUNT}"
fi
if [ -n "${STUB_REPLICA_COUNT}" ]; then
  echo "Demo stubs replicas: ${STUB_REPLICA_COUNT}"
fi
if [ "${PROCESSING_DISPATCHER_TYPE:-}" = "FIXED" ]; then
  echo "Worker dispatcher threads: ${WORKER_DISPATCHER_THREADS}"
fi
echo "Test definition: $(basename "${TEST_DEFINITION}" .yaml)"
if [ -n "${RUN_PLAN_PATH:-}" ]; then
  print_run_plan
  while [ -t 0 ] && [ "${DRY_RUN_PLAN}" -eq 0 ]; do
    read -r -p "Apply this run plan? [Y]es/[e]dit/[a]bort: " PLAN_DECISION
    PLAN_DECISION="${PLAN_DECISION:-y}"
    case "${PLAN_DECISION}" in
      y|Y|yes|YES)
        break
        ;;
      a|A|abort|ABORT)
        echo "Run plan was rejected; lab was not prepared and load test was not started."
        exit 130
        ;;
      e|E|edit|EDIT)
        PLAN_MANUAL_ENV_FILE="${PLAN_OUTPUT_DIR}/manual-plan.env"
        edit_run_plan_args > "${PLAN_MANUAL_ENV_FILE}"
        # shellcheck disable=SC1090
        . "${PLAN_MANUAL_ENV_FILE}"
        if [ -n "${PLAN_MANUAL_ARGS_TEXT:-}" ]; then
          read -r -a PLAN_MANUAL_ARGS <<< "${PLAN_MANUAL_ARGS_TEXT}"
          PLAN_ARGS+=("${PLAN_MANUAL_ARGS[@]}")
          python3 "${LAB_ROOT}/helpers/plan-run.py" "${PLAN_ARGS[@]}" > "${PLAN_ENV_FILE}"
          # shellcheck disable=SC1090
          . "${PLAN_ENV_FILE}"
          DEPLOYMENT_PROFILE="${RUN_PLAN_VALUES}"
          print_run_plan
        fi
        ;;
      *)
        echo "Invalid selection: ${PLAN_DECISION}" >&2
        ;;
    esac
  done
fi
if [ "${#ENV_OVERRIDES[@]}" -gt 0 ]; then
  echo "Environment overrides:"
  printf "  %s\n" "${ENV_OVERRIDES[@]}"
fi

if [ "${DRY_RUN_PLAN}" -eq 1 ]; then
  echo "Dry run requested; lab was not prepared and load test was not started."
  exit 0
fi

ENV_FILE="${LAB_ROOT}/config/test.env"
DEFINITION_ENV_ARGS=(
  "${TEST_DEFINITION}" \
  --deployment-profile "${DEPLOYMENT_PROFILE}" \
  --processing-enabled "${PROCESSING_ENABLED}" \
  --audit-log-enabled "${AUDIT_LOG_ENABLED}" \
  --metrics-implementation "${METRICS_IMPLEMENTATION}" \
  --lettuce-metrics-enabled "${LETTUCE_METRICS_ENABLED}" \
  --env "JDK_HTTP_CLIENT_EXECUTOR=${JDK_HTTP_CLIENT_EXECUTOR}" \
  --repo-dir "${LAB_ROOT}"
)
if [ -n "${WORKER_DISPATCHER_THREADS}" ]; then
  DEFINITION_ENV_ARGS+=(--worker-dispatcher-threads "${WORKER_DISPATCHER_THREADS}")
fi
if [ -n "${RUN_PLAN_PATH:-}" ] && [ -n "${BASE_TPS:-}" ]; then
  DEFINITION_ENV_ARGS+=(--env "BASE_TPS=${BASE_TPS}")
fi
for override in "${ENV_OVERRIDES[@]}"; do
  DEFINITION_ENV_ARGS+=(--env "${override}")
done
python3 "${LAB_ROOT}/helpers/definition-env.py" "${DEFINITION_ENV_ARGS[@]}" > "${ENV_FILE}"
# shellcheck disable=SC1090
. "${ENV_FILE}"
if [ "${PROCESSING_ENABLED}" != "true" ] && [ "${PROCESSING_ENABLED}" != "false" ]; then
  echo "PROCESSING_ENABLED must be true or false after overrides: ${PROCESSING_ENABLED}" >&2
  exit 1
fi
if [ "${AUDIT_LOG_ENABLED}" != "true" ] && [ "${AUDIT_LOG_ENABLED}" != "false" ]; then
  echo "AUDIT_LOG_ENABLED must be true or false after overrides: ${AUDIT_LOG_ENABLED}" >&2
  exit 1
fi
if [ "${METRICS_IMPLEMENTATION}" != "MICROMETER" ] && [ "${METRICS_IMPLEMENTATION}" != "NOOP" ]; then
  echo "METRICS_IMPLEMENTATION must be MICROMETER or NOOP after overrides: ${METRICS_IMPLEMENTATION}" >&2
  exit 1
fi
if [ "${LETTUCE_METRICS_ENABLED}" != "true" ] && [ "${LETTUCE_METRICS_ENABLED}" != "false" ]; then
  echo "LETTUCE_METRICS_ENABLED must be true or false after overrides: ${LETTUCE_METRICS_ENABLED}" >&2
  exit 1
fi
if [ "${JDK_HTTP_CLIENT_EXECUTOR}" != "DEFAULT" ] && [ "${JDK_HTTP_CLIENT_EXECUTOR}" != "VIRTUAL" ]; then
  echo "JDK_HTTP_CLIENT_EXECUTOR must be DEFAULT or VIRTUAL after overrides: ${JDK_HTTP_CLIENT_EXECUTOR}" >&2
  exit 1
fi
if [ -n "${WORKER_DISPATCHER_THREADS}" ] && ! [[ "${WORKER_DISPATCHER_THREADS}" =~ ^[1-9][0-9]*$ ]]; then
  echo "WORKER_DISPATCHER_THREADS must be a positive integer after overrides: ${WORKER_DISPATCHER_THREADS}" >&2
  exit 1
fi
if [ -n "${WORKER_DISPATCHER_THREADS}" ] && [ "${PROCESSING_DISPATCHER_TYPE:-}" != "FIXED" ]; then
  echo "WORKER_DISPATCHER_THREADS is only valid when PROCESSING_DISPATCHER_TYPE=FIXED." >&2
  exit 1
fi
if [ "${THREAD_STATS_SNAPSHOT_ENABLED}" != "true" ] && [ "${THREAD_STATS_SNAPSHOT_ENABLED}" != "false" ]; then
  echo "THREAD_STATS_SNAPSHOT_ENABLED must be true or false: ${THREAD_STATS_SNAPSHOT_ENABLED}" >&2
  exit 1
fi
if [ "${EXPERIMENT_GRAFANA_ANNOTATIONS_ENABLED}" != "true" ] && [ "${EXPERIMENT_GRAFANA_ANNOTATIONS_ENABLED}" != "false" ]; then
  echo "EXPERIMENT_GRAFANA_ANNOTATIONS_ENABLED must be true or false: ${EXPERIMENT_GRAFANA_ANNOTATIONS_ENABLED}" >&2
  exit 1
fi
if [ "${EXPERIMENT_GRAFANA_RUN_ANNOTATIONS_ENABLED}" != "true" ] && [ "${EXPERIMENT_GRAFANA_RUN_ANNOTATIONS_ENABLED}" != "false" ]; then
  echo "EXPERIMENT_GRAFANA_RUN_ANNOTATIONS_ENABLED must be true or false: ${EXPERIMENT_GRAFANA_RUN_ANNOTATIONS_ENABLED}" >&2
  exit 1
fi
for drain_setting in CONSUMER_DRAIN_TIMEOUT_SECONDS CONSUMER_DRAIN_STABLE_SECONDS CONSUMER_DRAIN_POLL_SECONDS CONSUMER_DRAIN_IDLE_SECONDS; do
  drain_value="${!drain_setting:-}"
  if ! [[ "${drain_value}" =~ ^[1-9][0-9]*$ ]]; then
    echo "${drain_setting} must be a positive integer: ${drain_value}" >&2
    exit 1
  fi
done
if ! [[ "${THREAD_STATS_SNAPSHOT_INTERVAL_SECONDS}" =~ ^[1-9][0-9]*$ ]]; then
  echo "THREAD_STATS_SNAPSHOT_INTERVAL_SECONDS must be a positive integer: ${THREAD_STATS_SNAPSHOT_INTERVAL_SECONDS}" >&2
  exit 1
fi

mkdir -p "${LOG_DIR}" "${PID_DIR}"
RUN_ID="$(date -u '+%Y%m%dT%H%M%SZ')"
ORCHESTRATION_STARTED_AT="$(date -u '+%Y-%m-%dT%H:%M:%SZ')"

reset_chaos_state() {
  CHAOS_STEPS_JSON="${CHAOS_STEPS_JSON:-[]}" \
    python3 "${LAB_ROOT}/helpers/run-chaos-steps.py" --reset-all >/dev/null 2>&1 || true
}

LOAD_TEST_JOB_PATH="${PID_DIR}/load-test.job"
CHAOS_PID_PATH="${PID_DIR}/chaos.pid"
DIAGNOSTICS_PID_PATH="${PID_DIR}/diagnostics.pid"
if [ -f "${LOAD_TEST_JOB_PATH}" ]; then
  existing_job="$(cat "${LOAD_TEST_JOB_PATH}")"
  if [ -n "${existing_job}" ] && kubectl -n ckc-perf get job "${existing_job}" >/dev/null 2>&1; then
    existing_job_complete="$(kubectl -n ckc-perf get job "${existing_job}" -o jsonpath='{.status.conditions[?(@.type=="Complete")].status}' 2>/dev/null || true)"
    existing_job_failed="$(kubectl -n ckc-perf get job "${existing_job}" -o jsonpath='{.status.conditions[?(@.type=="Failed")].status}' 2>/dev/null || true)"
    if [ "${existing_job_complete}" = "True" ] || [ "${existing_job_failed}" = "True" ]; then
      echo "Removing stale terminal load-test Job: ${existing_job}."
      kubectl -n ckc-perf delete job "${existing_job}" --ignore-not-found=true >/dev/null
    else
      echo "Load test Kubernetes Job already exists and is not terminal: ${existing_job}." >&2
      exit 1
    fi
  fi
  rm -f "${LOAD_TEST_JOB_PATH}"
fi
if [ -f "${CHAOS_PID_PATH}" ]; then
  existing_chaos_pid="$(cat "${CHAOS_PID_PATH}")"
  if [ -n "${existing_chaos_pid}" ] && kill -0 "${existing_chaos_pid}" >/dev/null 2>&1; then
    echo "Chaos executor is already running with pid ${existing_chaos_pid}." >&2
    exit 1
  fi
  rm -f "${CHAOS_PID_PATH}"
fi
if [ -f "${DIAGNOSTICS_PID_PATH}" ]; then
  existing_diagnostics_pid="$(cat "${DIAGNOSTICS_PID_PATH}")"
  if [ -n "${existing_diagnostics_pid}" ] && kill -0 "${existing_diagnostics_pid}" >/dev/null 2>&1; then
    echo "Diagnostics executor is already running with pid ${existing_diagnostics_pid}." >&2
    exit 1
  fi
  rm -f "${DIAGNOSTICS_PID_PATH}"
fi

IMAGE_OBSERVER_PID=""
IMAGE_OBSERVATIONS="${RESULTS_DIR}/runs/${RUN_ID}/image-observations.jsonl"
snapshot_run_images() {
  if [ -n "${IMAGE_OBSERVER_PID}" ]; then
    python3 "${LAB_ROOT}/helpers/observe-workload-images.py" "${RUN_ID}" "${IMAGE_OBSERVATIONS}" ||
      echo "Could not snapshot Kubernetes image identities for ${RUN_ID}." >&2
  fi
}

HPA_EVENT_COLLECTOR_PID=""
stop_target_observers() {
  if [ -n "${HPA_EVENT_COLLECTOR_PID}" ]; then
    kill "${HPA_EVENT_COLLECTOR_PID}" 2>/dev/null || true
    wait "${HPA_EVENT_COLLECTOR_PID}" 2>/dev/null || true
  fi
  if [ -n "${IMAGE_OBSERVER_PID}" ]; then
    kill "${IMAGE_OBSERVER_PID}" 2>/dev/null || true
    wait "${IMAGE_OBSERVER_PID}" 2>/dev/null || true
    unlink "${IMAGE_OBSERVER_READY}" 2>/dev/null || true
  fi
}

if [ -f "${LAB_ROOT}/config/kubeconfig" ]; then
  IMAGE_OBSERVER_READY="${RESULTS_DIR}/runs/${RUN_ID}/.image-observer-ready"
  mkdir -p "$(dirname "${IMAGE_OBSERVATIONS}")"
  python3 "${LAB_ROOT}/helpers/observe-workload-images.py" "${RUN_ID}" "${IMAGE_OBSERVATIONS}" \
    --ready "${IMAGE_OBSERVER_READY}" &
  IMAGE_OBSERVER_PID=$!
  trap stop_target_observers EXIT
  for _ in $(seq 1 60); do
    [ ! -f "${IMAGE_OBSERVER_READY}" ] || break
    kill -0 "${IMAGE_OBSERVER_PID}" 2>/dev/null || break
    sleep 0.2
  done
  if [ ! -f "${IMAGE_OBSERVER_READY}" ]; then
    echo "Could not start Kubernetes image observation for ${RUN_ID}." >&2
    exit 1
  fi
fi

if [ "${RUN_PREPARE}" -eq 1 ]; then
  echo
  echo "Preparing lab deployment and test."
  PREPARE_ARGS=(
    "${DEPLOYMENT_PROFILE}"
    "${TEST_DEFINITION}"
    "${PROCESSING_ENABLED}"
    "${AUDIT_LOG_ENABLED}"
    "${METRICS_IMPLEMENTATION}"
    --lettuce-metrics
    "${LETTUCE_METRICS_ENABLED}"
    --kafka-implementation
    "${LAB_KAFKA_IMPLEMENTATION}"
    --kafka-topology
    "${LAB_KAFKA_TOPOLOGY}"
  )
  if [ -n "${DEPLOYMENT_PLAN_PATH}" ]; then
    PREPARE_ARGS+=(--deployment-plan "${DEPLOYMENT_PLAN_PATH}")
  fi
  PREPARE_ARGS+=(--env "JDK_HTTP_CLIENT_EXECUTOR=${JDK_HTTP_CLIENT_EXECUTOR}")
  if [ -n "${STUB_REPLICA_COUNT}" ]; then
    PREPARE_ARGS+=(--stub-replicas "${STUB_REPLICA_COUNT}")
  fi
  if [ -n "${WORKER_DISPATCHER_THREADS}" ]; then
    PREPARE_ARGS=(
      "${DEPLOYMENT_PROFILE}"
      "${TEST_DEFINITION}"
      "${PROCESSING_ENABLED}"
      "${AUDIT_LOG_ENABLED}"
      "${METRICS_IMPLEMENTATION}"
      "${WORKER_DISPATCHER_THREADS}"
      --lettuce-metrics
      "${LETTUCE_METRICS_ENABLED}"
      --kafka-implementation
      "${LAB_KAFKA_IMPLEMENTATION}"
      --kafka-topology
      "${LAB_KAFKA_TOPOLOGY}"
    )
    if [ -n "${DEPLOYMENT_PLAN_PATH}" ]; then
      PREPARE_ARGS+=(--deployment-plan "${DEPLOYMENT_PLAN_PATH}")
    fi
    PREPARE_ARGS+=(--env "JDK_HTTP_CLIENT_EXECUTOR=${JDK_HTTP_CLIENT_EXECUTOR}")
    if [ -n "${STUB_REPLICA_COUNT}" ]; then
      PREPARE_ARGS+=(--stub-replicas "${STUB_REPLICA_COUNT}")
    fi
  fi
  for override in "${ENV_OVERRIDES[@]}"; do
    PREPARE_ARGS+=(--env "${override}")
  done
    AUDIT_RUN_ID="${RUN_ID}" \
      KAFKA_TOPIC_METADATA_FILE="${RESULTS_DIR}/runs/${RUN_ID}/diagnostics/kafka-metadata.json" \
      STUB_PREPARATION_EVIDENCE_FILE="${RESULTS_DIR}/runs/${RUN_ID}/diagnostics/stubs-preparation.json" \
      "${LAB_ROOT}/libexec/prepare-test.sh" "${PREPARE_ARGS[@]}"
  if [ -f "${CURRENT_DEPLOYMENT_PATH}" ]; then
    MODEL_SYNC_HTTP_CLIENT="$(sed -n "s/^MODEL_SYNC_HTTP_CLIENT='\([^']*\)'$/\1/p" "${CURRENT_DEPLOYMENT_PATH}" | tail -n 1)"
    CONSUMER_GROUPS="$(sed -n "s/^CONSUMER_GROUPS='\([^']*\)'$/\1/p" "${CURRENT_DEPLOYMENT_PATH}" | tail -n 1)"
    CONSUMER_GROUPS="${CONSUMER_GROUPS:-ckc-demo}"
  fi
  MODEL_SYNC_HTTP_CLIENT="${MODEL_SYNC_HTTP_CLIENT:-ARMERIA}"
else
  STUB_PREPARATION_EVIDENCE_FILE="${RESULTS_DIR}/runs/${RUN_ID}/diagnostics/stubs-preparation.json" \
    "${LAB_ROOT}/libexec/configure-stubs.sh" "${STUB_SETTINGS_JSON}"
fi

if [ -f "${CURRENT_DEPLOYMENT_PATH}" ]; then
  RUN_WARMUP_KAFKA_ENABLED="$(sed -n "s/^WARMUP_KAFKA_ENABLED='\([^']*\)'$/\1/p" "${CURRENT_DEPLOYMENT_PATH}" | tail -n 1)"
  RUN_TRAFFIC_WARMUP_ENABLED="$(sed -n "s/^TRAFFIC_WARMUP_ENABLED='\([^']*\)'$/\1/p" "${CURRENT_DEPLOYMENT_PATH}" | tail -n 1)"
fi

if [ -z "${DEPLOYMENT_PLAN_PATH:-}" ] || [ ! -f "${DEPLOYMENT_PLAN_PATH}" ]; then
  echo "A materialized deployment plan is required for the Kubernetes load-test Job." >&2
  echo "Start the workload through 'lab experiment start' so the shared plan is available." >&2
  exit 1
fi

RUN_DIR="${RESULTS_DIR}/runs/${RUN_ID}"
RUN_LOG_DIR="${RUN_DIR}/logs"
RUN_AUDIT_DIR="${RUN_DIR}/audit"
RUN_AUDIT_LOG_FILE="${RUN_AUDIT_DIR}/audit-${RUN_ID}.log"
AUDIT_ANALYZER_PROGRESS_FILE="${RUN_AUDIT_DIR}/analyzer-progress.log"
AUDIT_ANALYZER_SUMMARY_FILE="${RUN_AUDIT_DIR}/summary.yaml"
RUN_METADATA_FILE="${RUN_DIR}/run-metadata.json"
RUN_STATUS_FILE="${RUN_DIR}/run-status.json"
RUN_DIAGNOSTICS_DIR="${RUN_DIR}/diagnostics"
RUN_THREAD_STATS_DIR="${RUN_DIAGNOSTICS_DIR}/thread-stats"
RUN_THREAD_STATS_INDEX_FILE="${RUN_THREAD_STATS_DIR}/index.jsonl"
RUN_THREAD_STATS_SUMMARY_FILE="${RUN_THREAD_STATS_DIR}/summary.json"
RUN_THREAD_STATS_LOG_FILE="${RUN_THREAD_STATS_DIR}/collector.log"
RUN_PACKET_CAPTURE_DIR="${RUN_DIAGNOSTICS_DIR}/tcpdump"
RUN_NETWORK_COUNTERS_DIR="${RUN_DIAGNOSTICS_DIR}/network-counters"
RUN_EVENTS_FILE="${RUN_DIR}/experiment-events.jsonl"
LOAD_TEST_LOG_FILE="${RUN_LOG_DIR}/load-test.log"
LOAD_TEST_POD_LOG_DIR="${RUN_LOG_DIR}/load-test-pods"
LOAD_TEST_MANIFEST="${RUN_DIR}/generated/load-test-job.yaml"
LOAD_TEST_JOB_NAME="ckc-load-test-${RUN_ID,,}"
THREAD_STATS_SNAPSHOT_PID_PATH="${PID_DIR}/thread-stats-${RUN_ID}.pid"
mkdir -p "${RUN_AUDIT_DIR}" "${AUDIT_LIVE_DIR}" "${RUN_LOG_DIR}"
: > "${RUN_EVENTS_FILE}"
python3 "${LAB_ROOT}/helpers/collect-hpa-events.py" \
  "${RUN_DIAGNOSTICS_DIR}/hpa-events.jsonl" "${ORCHESTRATION_STARTED_AT}" &
HPA_EVENT_COLLECTOR_PID=$!
trap stop_target_observers EXIT
RUN_STARTED_AT="$(date -u '+%Y-%m-%dT%H:%M:%SZ')"

# Materialize load-generator defaults in evidence while retaining topic-level
# overrides as independent values that inherit from these shared settings.
KAFKA_PRODUCER_LINGER_MS="${KAFKA_PRODUCER_LINGER_MS:-20}"
KAFKA_PRODUCER_BATCH_SIZE="${KAFKA_PRODUCER_BATCH_SIZE:-65536}"
KAFKA_PRODUCER_COMPRESSION_TYPE="${KAFKA_PRODUCER_COMPRESSION_TYPE:-lz4}"
KAFKA_PRODUCER_BUFFER_MEMORY="${KAFKA_PRODUCER_BUFFER_MEMORY:-33554432}"

write_run_metadata() {
  export RUN_WARMUP_KAFKA_ENABLED RUN_TRAFFIC_WARMUP_ENABLED
  export RUN_METADATA_FILE RUN_ID RUN_STARTED_AT ORCHESTRATION_STARTED_AT RUN_PREPARE WAIT_FOR_CONSUMER_DRAIN
  export DEPLOYMENT_PROFILE TEST_DEFINITION LAB_KAFKA_IMPLEMENTATION LAB_KAFKA_TOPOLOGY KAFKA_BOOTSTRAP_HOST PROCESSING_ENABLED AUDIT_LOG_ENABLED METRICS_IMPLEMENTATION LETTUCE_METRICS_ENABLED JDK_HTTP_CLIENT_EXECUTOR MODEL_SYNC_HTTP_CLIENT WORKER_DISPATCHER_THREADS STUB_REPLICA_COUNT
  export LAB_KAFKA_BROKER_COUNT LAB_KAFKA_REPLICATION_FACTOR LAB_KAFKA_MIN_INSYNC_REPLICAS LAB_KAFKA_CPU_PER_BROKER LAB_KAFKA_MEMORY_PER_BROKER LAB_KAFKA_HEAP_PER_BROKER
  export RUN_PROFILE RUN_PLAN_PATH REPLICA_COUNT PROCESSING_DISPATCHER_TYPE ORDER_PROCESSING_MODE BATCH_PROCESSING_MODE TELEMETRY_PROCESSING_MODE
  export APP_PROFILE TOPIC_SPECS STUB_SETTINGS_JSON LOAD_TEST_SHARDS BASE_TPS ORDER_EVENT_PERCENT BATCH_EVENT_PERCENT CAULDRON_TELEMETRY_PERCENT
  export ORDER_TPS_PER_PRODUCER BATCH_TPS_PER_PRODUCER CAULDRON_TELEMETRY_TPS_PER_PRODUCER LOAD_TEST_METRICS_PORT
  export LOAD_PROFILE CAULDRON_COUNT MIN_ORDERS_PER_BATCH MAX_ORDERS_PER_BATCH MIN_BREWING_STEPS MAX_BREWING_STEPS MAX_BURST
  export STATS_LOG_INTERVAL_SECONDS DIAGNOSTICS_BLOB_SIZE TELEMETRY_SOURCE_MODE TELEMETRY_PUBLISH_INTERVAL_SECONDS PUBLISH_ENABLED LOAD_TEST_WORKERS LOAD_TEST_DISPATCHER_THREADS
  export KAFKA_PRODUCER_LINGER_MS KAFKA_PRODUCER_BATCH_SIZE KAFKA_PRODUCER_COMPRESSION_TYPE KAFKA_PRODUCER_BUFFER_MEMORY
  export ORDER_KAFKA_PRODUCER_LINGER_MS ORDER_KAFKA_PRODUCER_BATCH_SIZE ORDER_KAFKA_PRODUCER_COMPRESSION_TYPE ORDER_KAFKA_PRODUCER_BUFFER_MEMORY
  export BATCH_KAFKA_PRODUCER_LINGER_MS BATCH_KAFKA_PRODUCER_BATCH_SIZE BATCH_KAFKA_PRODUCER_COMPRESSION_TYPE BATCH_KAFKA_PRODUCER_BUFFER_MEMORY
  export TELEMETRY_KAFKA_PRODUCER_LINGER_MS TELEMETRY_KAFKA_PRODUCER_BATCH_SIZE TELEMETRY_KAFKA_PRODUCER_COMPRESSION_TYPE TELEMETRY_KAFKA_PRODUCER_BUFFER_MEMORY
  export KAFKA_CONSUMER_FETCH_MIN_BYTES KAFKA_CONSUMER_FETCH_MAX_WAIT_MS KAFKA_CONSUMER_MAX_POLL_RECORDS KAFKA_CONSUMER_MAX_POLL_INTERVAL_MS KAFKA_CONSUMER_FETCH_MAX_BYTES KAFKA_CONSUMER_MAX_PARTITION_FETCH_BYTES
  export ORDER_KAFKA_CONSUMER_FETCH_MIN_BYTES ORDER_KAFKA_CONSUMER_FETCH_MAX_WAIT_MS ORDER_KAFKA_CONSUMER_MAX_POLL_RECORDS ORDER_KAFKA_CONSUMER_FETCH_MAX_BYTES ORDER_KAFKA_CONSUMER_MAX_PARTITION_FETCH_BYTES
  export BATCH_KAFKA_CONSUMER_FETCH_MIN_BYTES BATCH_KAFKA_CONSUMER_FETCH_MAX_WAIT_MS BATCH_KAFKA_CONSUMER_MAX_POLL_RECORDS BATCH_KAFKA_CONSUMER_FETCH_MAX_BYTES BATCH_KAFKA_CONSUMER_MAX_PARTITION_FETCH_BYTES
  export TELEMETRY_KAFKA_CONSUMER_FETCH_MIN_BYTES TELEMETRY_KAFKA_CONSUMER_FETCH_MAX_WAIT_MS TELEMETRY_KAFKA_CONSUMER_MAX_POLL_RECORDS TELEMETRY_KAFKA_CONSUMER_FETCH_MAX_BYTES TELEMETRY_KAFKA_CONSUMER_MAX_PARTITION_FETCH_BYTES
  export CHAOS_STEPS_JSON DIAGNOSTIC_STEPS_JSON RUN_PACKET_CAPTURE_DIR RUN_EVENTS_FILE LOAD_TEST_LOG_FILE EXPERIMENT_GRAFANA_ANNOTATIONS_ENABLED EXPERIMENT_GRAFANA_RUN_ANNOTATIONS_ENABLED
  export EXPERIMENT_NAME EXPERIMENT_TARGET_NAME EXPERIMENT_TARGET_INDEX EXPERIMENT_TARGET_TOTAL EXPERIMENT_RUN_ANNOTATION_LABEL EXPERIMENT_APPLICATION_PLACEMENT EXPERIMENT_STUBS_PLACEMENT EXPERIMENT_GENERATOR_PLACEMENT
  export CONSUMER_DRAIN_TIMEOUT_SECONDS CONSUMER_DRAIN_REQUIRED CONSUMER_DRAIN_STABLE_SECONDS CONSUMER_DRAIN_POLL_SECONDS CONSUMER_DRAIN_IDLE_SECONDS
  export THREAD_STATS_SNAPSHOT_ENABLED THREAD_STATS_SNAPSHOT_INTERVAL_SECONDS RUN_THREAD_STATS_DIR RUN_THREAD_STATS_INDEX_FILE RUN_THREAD_STATS_SUMMARY_FILE RUN_THREAD_STATS_LOG_FILE
  python3 - <<'PY'
import json
import os
from pathlib import Path


def env(name: str, default: str = "") -> str:
    return os.environ.get(name, default)


def env_int(name: str) -> int | None:
    value = env(name).strip()
    return int(value) if value else None


def env_bool(name: str) -> bool:
    return env(name).lower() in {"1", "true", "yes", "y"}


def basename_without_yaml(value: str) -> str:
    return Path(value).stem if value else ""


def topic_specs(value: str) -> list[dict[str, int | str]]:
    result = []
    for item in value.split(","):
        if not item:
            continue
        name, _, partitions = item.partition(":")
        result.append({"name": name, "partitions": int(partitions) if partitions else 0})
    return result


def optional_json_file(path: str) -> dict | None:
    if not path:
        return None
    candidate = Path(path)
    if not candidate.is_file():
        return None
    return json.loads(candidate.read_text(encoding="utf-8"))


metadata = {
    "run_id": env("RUN_ID"),
    "orchestration_started_at": env("ORCHESTRATION_STARTED_AT"),
    "started_at": env("RUN_STARTED_AT"),
    "deployment": basename_without_yaml(env("DEPLOYMENT_PROFILE")),
    "test_definition": basename_without_yaml(env("TEST_DEFINITION")),
    "experiment": {
        "name": env("EXPERIMENT_NAME"),
        "target": env("EXPERIMENT_TARGET_NAME"),
        "target_index": env_int("EXPERIMENT_TARGET_INDEX"),
        "target_total": env_int("EXPERIMENT_TARGET_TOTAL"),
        "expected_duration_seconds": env_int("EXPERIMENT_TARGET_EXPECTED_SECONDS"),
        "annotation_label": env("EXPERIMENT_RUN_ANNOTATION_LABEL"),
    },
    "prepare_enabled": env_bool("RUN_PREPARE"),
    "drain_wait": {
        "enabled": env_bool("WAIT_FOR_CONSUMER_DRAIN"),
        "timeout_seconds": env_int("CONSUMER_DRAIN_TIMEOUT_SECONDS"),
        "required": env_bool("CONSUMER_DRAIN_REQUIRED"),
        "stable_seconds": env_int("CONSUMER_DRAIN_STABLE_SECONDS"),
        "poll_seconds": env_int("CONSUMER_DRAIN_POLL_SECONDS"),
        "idle_seconds": env_int("CONSUMER_DRAIN_IDLE_SECONDS"),
    },
    "application": {
        "profile": env("APP_PROFILE"),
        "run_profile": env("RUN_PROFILE"),
        "placement_requested": env("EXPERIMENT_APPLICATION_PLACEMENT"),
        "processing_enabled": env_bool("PROCESSING_ENABLED"),
        "audit_log_enabled": env_bool("AUDIT_LOG_ENABLED"),
        "metrics_implementation": env("METRICS_IMPLEMENTATION"),
        "lettuce_metrics_enabled": env_bool("LETTUCE_METRICS_ENABLED"),
        "jdk_http_client_executor": env("JDK_HTTP_CLIENT_EXECUTOR", "DEFAULT"),
        "model_http_client": env("MODEL_HTTP_CLIENT", "ARMERIA"),
        "model_sync_http_client": env("MODEL_SYNC_HTTP_CLIENT", "ARMERIA"),
        "replica_count": env_int("REPLICA_COUNT"),
        "stub_replica_count": env_int("STUB_REPLICA_COUNT"),
        "processing_dispatcher_type": env("PROCESSING_DISPATCHER_TYPE"),
        "worker_dispatcher_threads": env_int("WORKER_DISPATCHER_THREADS"),
        "processing_modes": {
            "order": env("ORDER_PROCESSING_MODE"),
            "batch": env("BATCH_PROCESSING_MODE"),
            "telemetry": env("TELEMETRY_PROCESSING_MODE"),
        },
    },
    "kafka": {
        "implementation": env("LAB_KAFKA_IMPLEMENTATION", "apache-kafka"),
        "topology": env("LAB_KAFKA_TOPOLOGY", "single"),
        "brokers": env_int("LAB_KAFKA_BROKER_COUNT"),
        "replication_factor": env_int("LAB_KAFKA_REPLICATION_FACTOR"),
        "min_insync_replicas": env_int("LAB_KAFKA_MIN_INSYNC_REPLICAS"),
        "resources": {
            "cpu_per_broker": float(env("LAB_KAFKA_CPU_PER_BROKER")) if env("LAB_KAFKA_CPU_PER_BROKER") else None,
            "memory_per_broker": env("LAB_KAFKA_MEMORY_PER_BROKER"),
            "heap_per_broker": env("LAB_KAFKA_HEAP_PER_BROKER"),
        },
        "bootstrap_servers": env("KAFKA_BOOTSTRAP_HOST", "127.0.0.1:9092"),
        "topics": topic_specs(env("TOPIC_SPECS")),
        "consumer": {
            "fetch_min_bytes": env_int("KAFKA_CONSUMER_FETCH_MIN_BYTES"),
            "fetch_max_wait_ms": env_int("KAFKA_CONSUMER_FETCH_MAX_WAIT_MS"),
            "max_poll_records": env_int("KAFKA_CONSUMER_MAX_POLL_RECORDS"),
            "max_poll_interval_ms": env_int("KAFKA_CONSUMER_MAX_POLL_INTERVAL_MS"),
            "fetch_max_bytes": env_int("KAFKA_CONSUMER_FETCH_MAX_BYTES"),
            "max_partition_fetch_bytes": env_int("KAFKA_CONSUMER_MAX_PARTITION_FETCH_BYTES"),
        },
        "topic_consumers": {
            topic.lower(): {
                "fetch_min_bytes": env_int(f"{topic}_KAFKA_CONSUMER_FETCH_MIN_BYTES"),
                "fetch_max_wait_ms": env_int(f"{topic}_KAFKA_CONSUMER_FETCH_MAX_WAIT_MS"),
                "max_poll_records": env_int(f"{topic}_KAFKA_CONSUMER_MAX_POLL_RECORDS"),
                "fetch_max_bytes": env_int(f"{topic}_KAFKA_CONSUMER_FETCH_MAX_BYTES"),
                "max_partition_fetch_bytes": env_int(f"{topic}_KAFKA_CONSUMER_MAX_PARTITION_FETCH_BYTES"),
            }
            for topic in ("ORDER", "BATCH", "TELEMETRY")
        },
    },
    "load_test": {
        "shards": env_int("LOAD_TEST_SHARDS"),
        "workers": env_int("LOAD_TEST_WORKERS"),
        "dispatcher_threads": env_int("LOAD_TEST_DISPATCHER_THREADS"),
        "base_tps": env_int("BASE_TPS"),
        "load_profile": env("LOAD_PROFILE"),
        "publish_enabled": env_bool("PUBLISH_ENABLED"),
        "traffic_percent": {
            "order_events": env_int("ORDER_EVENT_PERCENT"),
            "batch_events": env_int("BATCH_EVENT_PERCENT"),
            "cauldron_telemetry": env_int("CAULDRON_TELEMETRY_PERCENT"),
        },
        "producer_capacity_tps": {
            "order": env_int("ORDER_TPS_PER_PRODUCER"),
            "batch": env_int("BATCH_TPS_PER_PRODUCER"),
            "telemetry": env_int("CAULDRON_TELEMETRY_TPS_PER_PRODUCER"),
        },
        "metrics_port": env_int("LOAD_TEST_METRICS_PORT"),
        "cauldron_count": env_int("CAULDRON_COUNT"),
        "orders_per_batch": {
            "min": env_int("MIN_ORDERS_PER_BATCH"),
            "max": env_int("MAX_ORDERS_PER_BATCH"),
        },
        "brewing_steps": {
            "min": env_int("MIN_BREWING_STEPS"),
            "max": env_int("MAX_BREWING_STEPS"),
        },
        "max_burst": env_int("MAX_BURST"),
        "stats_log_interval_seconds": env_int("STATS_LOG_INTERVAL_SECONDS"),
        "diagnostics_blob_size": env_int("DIAGNOSTICS_BLOB_SIZE"),
        "telemetry_source_mode": env("TELEMETRY_SOURCE_MODE"),
        "telemetry_publish_interval_seconds": env_int("TELEMETRY_PUBLISH_INTERVAL_SECONDS"),
        "kafka_producer": {
            "linger_ms": env_int("KAFKA_PRODUCER_LINGER_MS"),
            "batch_size": env_int("KAFKA_PRODUCER_BATCH_SIZE"),
            "compression_type": env("KAFKA_PRODUCER_COMPRESSION_TYPE"),
            "buffer_memory": env_int("KAFKA_PRODUCER_BUFFER_MEMORY"),
        },
        "topic_kafka_producers": {
            topic.lower(): {
                "linger_ms": env_int(f"{topic}_KAFKA_PRODUCER_LINGER_MS"),
                "batch_size": env_int(f"{topic}_KAFKA_PRODUCER_BATCH_SIZE"),
                "compression_type": env(f"{topic}_KAFKA_PRODUCER_COMPRESSION_TYPE"),
                "buffer_memory": env_int(f"{topic}_KAFKA_PRODUCER_BUFFER_MEMORY"),
            }
            for topic in ("ORDER", "BATCH", "TELEMETRY")
        },
    },
    "stubs": json.loads(env("STUB_SETTINGS_JSON", "{}")),
    "placement": {
        "application": env("EXPERIMENT_APPLICATION_PLACEMENT"),
        "stubs": env("EXPERIMENT_STUBS_PLACEMENT"),
        "generator": env("EXPERIMENT_GENERATOR_PLACEMENT"),
    },
    "chaos_steps": json.loads(env("CHAOS_STEPS_JSON", "[]")),
    "diagnostic_steps": json.loads(env("DIAGNOSTIC_STEPS_JSON", "[]")),
    "experiment_events": {
        "file": env("RUN_EVENTS_FILE"),
        "load_test_log": env("LOAD_TEST_LOG_FILE"),
        "grafana_annotations_enabled": env_bool("EXPERIMENT_GRAFANA_ANNOTATIONS_ENABLED"),
        "grafana_run_annotations_enabled": env_bool("EXPERIMENT_GRAFANA_RUN_ANNOTATIONS_ENABLED"),
    },
    "packet_captures": {
        "enabled": bool(json.loads(env("DIAGNOSTIC_STEPS_JSON", "[]"))),
        "directory": env("RUN_PACKET_CAPTURE_DIR"),
    },
    "thread_stats_snapshots": {
        "enabled": env_bool("THREAD_STATS_SNAPSHOT_ENABLED"),
        "interval_seconds": env_int("THREAD_STATS_SNAPSHOT_INTERVAL_SECONDS"),
        "directory": env("RUN_THREAD_STATS_DIR"),
        "index_file": env("RUN_THREAD_STATS_INDEX_FILE"),
        "summary_file": env("RUN_THREAD_STATS_SUMMARY_FILE"),
        "collector_log_file": env("RUN_THREAD_STATS_LOG_FILE"),
    },
}
if env("RUN_WARMUP_KAFKA_ENABLED") in ("true", "false"):
    metadata["warmup_kafka_enabled"] = env("RUN_WARMUP_KAFKA_ENABLED") == "true"
if env("RUN_TRAFFIC_WARMUP_ENABLED") in ("true", "false"):
    metadata["traffic_warmup_enabled"] = env("RUN_TRAFFIC_WARMUP_ENABLED") == "true"

run_plan = optional_json_file(env("RUN_PLAN_PATH"))
if run_plan is not None:
    metadata["run_plan"] = run_plan

with Path(env("RUN_METADATA_FILE")).open("w", encoding="utf-8") as file:
    json.dump(metadata, file, indent=2, sort_keys=False)
    file.write("\n")
PY
}

write_run_metadata
snapshot_run_images
ENVIRONMENT_EVIDENCE_ARGS=(--metadata "${RUN_METADATA_FILE}")
if [[ -n "${CKC_HARDWARE_SNAPSHOT:-}" ]]; then
  ENVIRONMENT_EVIDENCE_ARGS+=(--hardware-snapshot "${CKC_HARDWARE_SNAPSHOT}")
elif [[ ! -f "${LAB_ROOT}/config/kubeconfig" ]]; then
  ENVIRONMENT_EVIDENCE_ARGS+=(--legacy-hardware)
fi
python3 "${LAB_ROOT}/helpers/capture-environment-evidence.py" "${ENVIRONMENT_EVIDENCE_ARGS[@]}"

write_run_status() {
  local status="$1"
  local exit_code="$2"
  local ended_at

  ended_at="$(date -u '+%Y-%m-%dT%H:%M:%SZ')"
  RUN_ID="${RUN_ID}" RUN_STARTED_AT="${RUN_STARTED_AT}" RUN_STATUS_FILE="${RUN_STATUS_FILE}" \
  RUN_STATUS="${status}" RUN_EXIT_CODE="${exit_code}" RUN_ENDED_AT="${ended_at}" RUN_ANALYSIS="${RUN_ANALYSIS}" python3 - <<'PY'
import json
import os
from pathlib import Path

document = {
    "run_id": os.environ["RUN_ID"],
    "status": os.environ["RUN_STATUS"],
    "exit_code": int(os.environ["RUN_EXIT_CODE"]),
    "started_at": os.environ["RUN_STARTED_AT"],
    "ended_at": os.environ["RUN_ENDED_AT"],
    "analysis_enabled": os.environ["RUN_ANALYSIS"] == "1",
}
Path(os.environ["RUN_STATUS_FILE"]).write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
PY
}

finish_cancelled() {
  echo "Experiment target cancelled; skipping drain, analysis, and result finalization."
  if [ "${AUDIT_LOG_ENABLED}" = "true" ]; then
    LAB_ROOT="${LAB_ROOT}" LAB_NODE_IP="${LAB_NODE_IP}" LAB_HOST="${LAB_HOST}" \
      docker compose -p ckc-internal-lab -f "${LAB_ROOT}/docker/compose/docker-compose.host-services.yml" \
      stop fluent-bit >/dev/null 2>&1 || true
  fi
  write_run_status "cancelled" 130
  trap - INT TERM
  exit 130
}

audit_collector_ready() {
  [ "$(curl -fsS "http://127.0.0.1:${AUDIT_HTTP_PORT}/api/v1/health" 2>/dev/null || true)" = "ok" ]
}

if [ "${AUDIT_LOG_ENABLED}" = "true" ]; then
  LAB_ROOT="${LAB_ROOT}" LAB_NODE_IP="${LAB_NODE_IP}" LAB_HOST="${LAB_HOST}" docker compose -p ckc-internal-lab -f "${LAB_ROOT}/docker/compose/docker-compose.host-services.yml" stop fluent-bit >/dev/null
  rm -f "${AUDIT_LIVE_FILE}"
  rm -f "${AUDIT_ANALYZER_PROGRESS_FILE}" "${AUDIT_ANALYZER_SUMMARY_FILE}"
  LAB_ROOT="${LAB_ROOT}" LAB_NODE_IP="${LAB_NODE_IP}" LAB_HOST="${LAB_HOST}" docker compose -p ckc-internal-lab -f "${LAB_ROOT}/docker/compose/docker-compose.host-services.yml" up -d --wait --wait-timeout 60 fluent-bit
  if ! audit_collector_ready; then
    echo "Audit collector is not ready after resetting Fluent Bit." >&2
    docker logs --tail 50 ckc-internal-fluent-bit >&2 || true
    exit 1
  fi
fi

progress_step "running_target" "running target workload" "mark-target-start"
case "${START_ALIGNMENT}" in
  none|utc_hour) ;;
  *) echo "start-alignment must be none or utc_hour: ${START_ALIGNMENT}" >&2; exit 1 ;;
esac
if ! [[ "${MINIMUM_LEAD_TIME_SECONDS}" =~ ^[0-9]+$ ]]; then
  echo "minimum-lead-time-seconds must be a non-negative integer: ${MINIMUM_LEAD_TIME_SECONDS}" >&2
  exit 1
fi
LOAD_TEST_STARTED_EPOCH_SECONDS="$(( $(date -u '+%s') + MINIMUM_LEAD_TIME_SECONDS ))"
if [ "${START_ALIGNMENT}" = "utc_hour" ]; then
  LOAD_TEST_STARTED_EPOCH_SECONDS="$(( ((LOAD_TEST_STARTED_EPOCH_SECONDS + 3599) / 3600) * 3600 ))"
fi
LOAD_TEST_STARTED_AT="$(date -u -d "@${LOAD_TEST_STARTED_EPOCH_SECONDS}" '+%Y-%m-%dT%H:%M:%SZ')"
echo "Creating load-test Job for scheduled start at ${LOAD_TEST_STARTED_AT} (${START_ALIGNMENT})."
mkdir -p "$(dirname "${LOAD_TEST_MANIFEST}")" "${LOAD_TEST_POD_LOG_DIR}"
LOAD_RENDER_ARGS=(
  "${DEPLOYMENT_PLAN_PATH}"
  --output "${LOAD_TEST_MANIFEST}"
  --run-id "${RUN_ID}"
  --application-image "${LAB_IMAGE_APPLICATION}"
  --stubs-image "${LAB_IMAGE_STUBS}"
  --load-test-image "${LAB_IMAGE_LOAD_TEST}"
  --kafka-network-exporter-image "${LAB_IMAGE_KAFKA_NETWORK_EXPORTER}"
  --warmup-kafka-image "${LAB_IMAGE_WARMUP_KAFKA}"
  --kafka-bootstrap "${KAFKA_BOOTSTRAP_K8S}"
  --kafka-security-protocol "${KAFKA_SECURITY_PROTOCOL}"
  --redis-host ckc-external-redis.ckc-perf.svc.cluster.local
  --audit-host ckc-external-audit.ckc-perf.svc.cluster.local
  --audit-port "${AUDIT_TCP_PORT}"
  --namespace ckc-perf
  --load-test-namespace ckc-perf
  --pull-policy IfNotPresent
  --autoscaling-metrics-url http://ckc-prometheus.ckc-perf.svc.cluster.local:9090
  --test-definition "$(basename "${TEST_DEFINITION}" .yaml)"
  --started-at "${RUN_STARTED_AT}"
  --active-deadline-seconds 86400
  --load-test-only
  --load-env "AUDIT_LOG_ENABLED=${AUDIT_LOG_ENABLED}"
)
if [[ "${LAB_KAFKA_TRANSPORT}" == "tls" ]]; then
  LOAD_RENDER_ARGS+=(--kafka-ssl-truststore-certificates-file "${LAB_ROOT}/state/kafka-tls/ca.crt" --kafka-ssl-endpoint-identification-algorithm "")
fi
if [[ -n "${LOAD_TEST_WORKERS:-}" ]]; then
  LOAD_RENDER_ARGS+=(--load-env "LOAD_TEST_WORKERS=${LOAD_TEST_WORKERS}")
fi
if [[ -n "${LOAD_TEST_DISPATCHER_THREADS:-}" ]]; then
  LOAD_RENDER_ARGS+=(--load-env "LOAD_TEST_DISPATCHER_THREADS=${LOAD_TEST_DISPATCHER_THREADS}")
fi
if [[ -n "${LAB_LOAD_TEST_NODE_SELECTOR:-}" ]]; then
  LOAD_RENDER_ARGS+=(--load-test-node-selector "${LAB_LOAD_TEST_NODE_SELECTOR}")
fi
if printf '%s' "${DIAGNOSTIC_STEPS_JSON}" | grep -q '"type":"tcpdump"'; then
  LOAD_RENDER_ARGS+=(--packet-capture)
fi
if printf '%s' "${DIAGNOSTIC_STEPS_JSON}" | grep -q '"type":"kafka-network-counters"'; then
  LOAD_RENDER_ARGS+=(--network-counters)
fi

cancel_starting_load_test_job() {
  kubectl -n ckc-perf delete job "${LOAD_TEST_JOB_NAME}" --ignore-not-found=true --wait=false >/dev/null 2>&1 || true
  rm -f "${LOAD_TEST_JOB_PATH}"
  exit 130
}

python3 "${LAB_ROOT}/helpers/experiment_orchestration/render-project-manifests.py" "${LOAD_RENDER_ARGS[@]}"
kubectl -n ckc-perf delete job "${LOAD_TEST_JOB_NAME}" --ignore-not-found=true >/dev/null
kubectl apply -f "${LOAD_TEST_MANIFEST}"
echo "${LOAD_TEST_JOB_NAME}" > "${LOAD_TEST_JOB_PATH}"
trap cancel_starting_load_test_job INT TERM
LOAD_TEST_PODS_READY=0
for _ in $(seq 1 120); do
  LOAD_TEST_POD_COUNT="$(kubectl -n ckc-perf get pods -l "job-name=${LOAD_TEST_JOB_NAME}" --no-headers 2>/dev/null | wc -l)"
  if [ "${LOAD_TEST_POD_COUNT}" -ge "${LOAD_TEST_SHARDS}" ]; then
    LOAD_TEST_PODS_READY=1
    break
  fi
  sleep 1
done
if [ "${LOAD_TEST_PODS_READY}" -ne 1 ] || ! kubectl -n ckc-perf wait \
  --for=condition=Ready pod -l "job-name=${LOAD_TEST_JOB_NAME}" --timeout=5m; then
  echo "Load-test pods did not become ready." >&2
  kubectl -n ckc-perf get pods -l "job-name=${LOAD_TEST_JOB_NAME}" -o wide >&2 || true
  kubectl -n ckc-perf describe job "${LOAD_TEST_JOB_NAME}" >&2 || true
  kubectl -n ckc-perf delete job "${LOAD_TEST_JOB_NAME}" --ignore-not-found=true --wait=false >/dev/null 2>&1 || true
  rm -f "${LOAD_TEST_JOB_PATH}"
  exit 1
fi
echo "Load-test generator ready; waiting for scheduled start at ${LOAD_TEST_STARTED_AT}."
snapshot_run_images
if ! python3 "${LAB_ROOT}/helpers/capture-environment-evidence.py" \
  --metadata "${RUN_METADATA_FILE}" --load-job "${LOAD_TEST_JOB_NAME}" --load-job-pods "${LOAD_TEST_SHARDS}"; then
  echo "Could not record load-test pod placement." >&2
  kubectl -n ckc-perf delete job "${LOAD_TEST_JOB_NAME}" --ignore-not-found=true --wait=false >/dev/null || true
  rm -f "${LOAD_TEST_JOB_PATH}"
  write_run_status "failed" 1
  exit 1
fi

if ! TEST_RUN_ID="${RUN_ID}" \
  EXPERIMENT_EVENTS_FILE="${RUN_EVENTS_FILE}" \
  EXPERIMENT_GRAFANA_RUN_ANNOTATIONS_ENABLED="${EXPERIMENT_GRAFANA_RUN_ANNOTATIONS_ENABLED}" \
  EXPERIMENT_GRAFANA_URL="${EXPERIMENT_GRAFANA_URL:-http://127.0.0.1:3000}" \
  python3 "${LAB_ROOT}/helpers/publish-run-start.py" --metadata "${RUN_METADATA_FILE}"; then
  echo "Warning: failed to record the run-start annotation." >&2
fi

CHAOS_LOG_PATH="${RUN_LOG_DIR}/chaos.log"
CHAOS_PID=""
if [ "${CHAOS_STEPS_JSON}" != "[]" ]; then
  mkdir -p "${RUN_LOG_DIR}"
  CHAOS_STEPS_JSON="${CHAOS_STEPS_JSON}" \
  LAB_KAFKA_IMPLEMENTATION="${LAB_KAFKA_IMPLEMENTATION}" LAB_KAFKA_TOPOLOGY="${LAB_KAFKA_TOPOLOGY}" \
  TEST_RUN_ID="${RUN_ID}" EXPERIMENT_EVENTS_FILE="${RUN_EVENTS_FILE}" \
  EXPERIMENT_GRAFANA_ANNOTATIONS_ENABLED="${EXPERIMENT_GRAFANA_ANNOTATIONS_ENABLED}" \
  EXPERIMENT_GRAFANA_URL="${EXPERIMENT_GRAFANA_URL:-http://127.0.0.1:3000}" \
  nohup python3 "${LAB_ROOT}/helpers/run-chaos-steps.py" \
    --start-epoch-seconds "${LOAD_TEST_STARTED_EPOCH_SECONDS}" \
    > "${CHAOS_LOG_PATH}" 2>&1 &
  CHAOS_PID="$!"
  echo "${CHAOS_PID}" > "${CHAOS_PID_PATH}"
fi

DIAGNOSTICS_LOG_PATH="${RUN_DIAGNOSTICS_DIR}/diagnostics-executor.log"
DIAGNOSTICS_PID=""
if [ "${DIAGNOSTIC_STEPS_JSON}" != "[]" ]; then
  resolve_kafka_capture_interface() {
    case "${LAB_KAFKA_IMPLEMENTATION}" in
      apache-kafka) kafka_container="${APACHE_KAFKA_ADMIN_CONTAINER}" ;;
      redpanda) kafka_container="ckc-perf-redpanda" ;;
      *) echo "Unsupported Kafka implementation for packet capture: ${LAB_KAFKA_IMPLEMENTATION}" >&2; return 1 ;;
    esac
    network_id="$(docker inspect --format '{{range .NetworkSettings.Networks}}{{.NetworkID}}{{"\n"}}{{end}}' "${kafka_container}" | sed -n '1p')"
    if [ -z "${network_id}" ]; then
      echo "Could not resolve the Docker network for ${kafka_container}." >&2
      return 1
    fi
    bridge_name="$(docker network inspect "${network_id}" --format '{{index .Options "com.docker.network.bridge.name"}}')"
    if [ -z "${bridge_name}" ] || [ "${bridge_name}" = "<no value>" ]; then
      bridge_name="br-$(printf '%s' "${network_id}" | cut -c1-12)"
    fi
    if ! ip link show dev "${bridge_name}" >/dev/null 2>&1; then
      echo "Resolved Kafka Docker bridge does not exist: ${bridge_name}" >&2
      return 1
    fi
    printf '%s\n' "${bridge_name}"
  }
  KAFKA_CAPTURE_INTERFACE="$(resolve_kafka_capture_interface)"
  mkdir -p "${RUN_DIAGNOSTICS_DIR}"
  TEST_RUN_ID="${RUN_ID}" EXPERIMENT_EVENTS_FILE="${RUN_EVENTS_FILE}" \
  EXPERIMENT_GRAFANA_ANNOTATIONS_ENABLED="${EXPERIMENT_GRAFANA_ANNOTATIONS_ENABLED}" \
  EXPERIMENT_GRAFANA_URL="${EXPERIMENT_GRAFANA_URL:-http://127.0.0.1:3000}" \
  nohup python3 "${LAB_ROOT}/helpers/run-diagnostic-steps.py" \
    --steps-json "${DIAGNOSTIC_STEPS_JSON}" \
    --start-epoch-seconds "${LOAD_TEST_STARTED_EPOCH_SECONDS}" \
    --output-dir "${RUN_DIAGNOSTICS_DIR}" \
    --load-test-backend kubernetes \
    --load-test-namespace ckc-perf \
    --load-test-selector "app.kubernetes.io/name=ckc-load-test,ckc.dev/test-run-id=${RUN_ID}" \
    --host-interface "${KAFKA_CAPTURE_INTERFACE}" \
    --host-address "${LAB_NODE_IP}" \
    --host-exclude-network 10.42.0.0/16 \
    > "${DIAGNOSTICS_LOG_PATH}" 2>&1 &
  DIAGNOSTICS_PID="$!"
  echo "${DIAGNOSTICS_PID}" > "${DIAGNOSTICS_PID_PATH}"
fi

THREAD_STATS_SNAPSHOT_PID=""

start_thread_stats_collector() {
  mkdir -p "${RUN_THREAD_STATS_DIR}"
  nohup python3 "${LAB_ROOT}/helpers/collect-thread-stats.py" \
    --output-dir "${RUN_THREAD_STATS_DIR}" \
    --interval-seconds "${THREAD_STATS_SNAPSHOT_INTERVAL_SECONDS}" \
    --namespace "${THREAD_STATS_SNAPSHOT_NAMESPACE}" \
    --selector "${THREAD_STATS_SNAPSHOT_SELECTOR}" \
    --port "${THREAD_STATS_SNAPSHOT_PORT}" \
    --endpoint "${THREAD_STATS_SNAPSHOT_ENDPOINT}" \
    >/dev/null 2>&1 &
  THREAD_STATS_SNAPSHOT_PID="$!"
  echo "${THREAD_STATS_SNAPSHOT_PID}" > "${THREAD_STATS_SNAPSHOT_PID_PATH}"
}

stop_thread_stats_collector() {
  if [ -n "${THREAD_STATS_SNAPSHOT_PID:-}" ] && kill -0 "${THREAD_STATS_SNAPSHOT_PID}" >/dev/null 2>&1; then
    kill "${THREAD_STATS_SNAPSHOT_PID}" >/dev/null 2>&1 || true
    wait "${THREAD_STATS_SNAPSHOT_PID}" >/dev/null 2>&1 || true
  fi
  rm -f "${THREAD_STATS_SNAPSHOT_PID_PATH}"
}

if [ "${THREAD_STATS_SNAPSHOT_ENABLED}" = "true" ]; then
  start_thread_stats_collector
fi

echo "Load test started as an indexed Kubernetes Job."
echo "  job=${LOAD_TEST_JOB_NAME}"
echo "  result=${RUN_DIR}"
echo "  audit=${RUN_AUDIT_DIR}"
if [ "${THREAD_STATS_SNAPSHOT_ENABLED}" = "true" ]; then
  echo "  thread_stats=${RUN_THREAD_STATS_DIR}"
fi
echo "  job_file=${LOAD_TEST_JOB_PATH}"
echo "  bootstrap=${KAFKA_BOOTSTRAP_HOST}"
echo "  kafka_implementation=${LAB_KAFKA_IMPLEMENTATION}"
echo "  kafka_topology=${LAB_KAFKA_TOPOLOGY}"
echo "  test_definition=$(basename "${TEST_DEFINITION}")"
if [ -n "${CHAOS_PID}" ]; then
  echo "  chaos_pid=${CHAOS_PID}"
  echo "  chaos_log=${CHAOS_LOG_PATH}"
fi
if [ -n "${DIAGNOSTICS_PID}" ]; then
  echo "  diagnostics_pid=${DIAGNOSTICS_PID}"
  echo "  packet_captures=${RUN_PACKET_CAPTURE_DIR}"
fi
echo
if [ -t 0 ]; then
  echo "Press q to stop the test early. Otherwise this script exits when the load-test process finishes."
else
  echo "No interactive input is attached; waiting until the load-test process finishes."
fi

stop_chaos() {
  if [ -n "${CHAOS_PID:-}" ] && kill -0 "${CHAOS_PID}" >/dev/null 2>&1; then
    kill "${CHAOS_PID}" >/dev/null 2>&1 || true
    for _ in 1 2 3 4 5; do
      if ! kill -0 "${CHAOS_PID}" >/dev/null 2>&1; then
        rm -f "${CHAOS_PID_PATH}"
        return
      fi
      sleep 1
    done
    kill -9 "${CHAOS_PID}" >/dev/null 2>&1 || true
  fi
  rm -f "${CHAOS_PID_PATH}"
  reset_chaos_state
}

stop_diagnostics() {
  if [ -n "${DIAGNOSTICS_PID:-}" ] && kill -0 "${DIAGNOSTICS_PID}" >/dev/null 2>&1; then
    kill "${DIAGNOSTICS_PID}" >/dev/null 2>&1 || true
    wait "${DIAGNOSTICS_PID}" >/dev/null 2>&1 || true
  fi
  rm -f "${DIAGNOSTICS_PID_PATH}"
}

collect_load_test_logs() {
  local pod pod_name
  : > "${LOAD_TEST_LOG_FILE}"
  while IFS= read -r pod; do
    [ -n "${pod}" ] || continue
    pod_name="${pod#pod/}"
    kubectl -n ckc-perf logs "${pod}" > "${LOAD_TEST_POD_LOG_DIR}/${pod_name}.log" 2>&1 || true
    {
      echo "===== ${pod_name} ====="
      cat "${LOAD_TEST_POD_LOG_DIR}/${pod_name}.log"
    } >> "${LOAD_TEST_LOG_FILE}"
  done < <(kubectl -n ckc-perf get pods -l "job-name=${LOAD_TEST_JOB_NAME}" -o name 2>/dev/null | sort)
}

stop_load_test_job() {
  snapshot_run_images
  kubectl -n ckc-perf delete job "${LOAD_TEST_JOB_NAME}" --ignore-not-found=true --wait=false >/dev/null 2>&1 || true
  rm -f "${LOAD_TEST_JOB_PATH}"
}

stop_process() {
  stop_thread_stats_collector
  stop_diagnostics
  stop_chaos
  collect_load_test_logs
  stop_load_test_job
}

request_stop() {
  RUN_INTERRUPTED=1
  stop_process
}

stop_requested() {
  key=""

  if [ ! -t 0 ]; then
    return 1
  fi

  if IFS= read -r -s -n 1 -t 1 key < /dev/tty; then
    [ "${key}" = "q" ] || [ "${key}" = "Q" ]
    return
  fi

  return 1
}

trap request_stop INT TERM

while true; do
  if ! kubectl -n ckc-perf get job "${LOAD_TEST_JOB_NAME}" >/dev/null 2>&1; then
    echo "Load test Kubernetes Job disappeared before completion: ${LOAD_TEST_JOB_NAME}" >&2
    LOAD_TEST_EXIT_CODE=1
    collect_load_test_logs
    stop_thread_stats_collector
    stop_diagnostics
    stop_chaos
    reset_chaos_state
    rm -f "${LOAD_TEST_JOB_PATH}"
    break
  fi
  LOAD_TEST_COMPLETE="$(kubectl -n ckc-perf get job "${LOAD_TEST_JOB_NAME}" -o jsonpath='{.status.conditions[?(@.type=="Complete")].status}' 2>/dev/null || true)"
  LOAD_TEST_FAILED="$(kubectl -n ckc-perf get job "${LOAD_TEST_JOB_NAME}" -o jsonpath='{.status.conditions[?(@.type=="Failed")].status}' 2>/dev/null || true)"
  if [ "${LOAD_TEST_COMPLETE}" = "True" ] || [ "${LOAD_TEST_FAILED}" = "True" ]; then
    LOAD_TEST_EXIT_CODE=0
    if [ "${LOAD_TEST_FAILED}" = "True" ]; then
      LOAD_TEST_EXIT_CODE=1
    fi
    collect_load_test_logs
    stop_thread_stats_collector
    stop_diagnostics
    stop_chaos
    reset_chaos_state
    stop_load_test_job
    echo "Load test finished."
    break
  fi

  if [ -n "${CHAOS_PID:-}" ] && ! kill -0 "${CHAOS_PID}" >/dev/null 2>&1; then
    rm -f "${CHAOS_PID_PATH}"
    CHAOS_EXIT_CODE=0
    wait "${CHAOS_PID}" || CHAOS_EXIT_CODE=$?
    CHAOS_PID=""
    if [ "${CHAOS_EXIT_CODE}" -ne 0 ]; then
      echo "Chaos executor exited with status ${CHAOS_EXIT_CODE}. Log: ${CHAOS_LOG_PATH}" >&2
      stop_process
      exit "${CHAOS_EXIT_CODE}"
    fi
  fi

  if [ -n "${DIAGNOSTICS_PID:-}" ] && ! kill -0 "${DIAGNOSTICS_PID}" >/dev/null 2>&1; then
    rm -f "${DIAGNOSTICS_PID_PATH}"
    DIAGNOSTICS_EXIT_CODE=0
    wait "${DIAGNOSTICS_PID}" || DIAGNOSTICS_EXIT_CODE=$?
    DIAGNOSTICS_PID=""
    if [ "${DIAGNOSTICS_EXIT_CODE}" -ne 0 ]; then
      echo "Diagnostics executor exited with status ${DIAGNOSTICS_EXIT_CODE}. Log: ${DIAGNOSTICS_LOG_PATH}" >&2
      stop_process
      exit "${DIAGNOSTICS_EXIT_CODE}"
    fi
  fi

  if [ "${AUDIT_LOG_ENABLED}" = "true" ] && ! audit_collector_ready; then
    echo "Audit collector became unhealthy during the run." >&2
    stop_process
    exit 1
  fi

  if stop_requested; then
    echo "Stopping load test by user request."
    request_stop
    break
  fi

  if [ ! -t 0 ]; then
    sleep 1
  fi
done

if [ "${RUN_INTERRUPTED}" -eq 1 ]; then
  finish_cancelled
fi

if [ "${LOAD_TEST_EXIT_CODE:-0}" -ne 0 ]; then
  echo "Load test exited with status ${LOAD_TEST_EXIT_CODE}." >&2
  write_run_status "failed" "${LOAD_TEST_EXIT_CODE}"
  exit "${LOAD_TEST_EXIT_CODE}"
fi

finalize_audit_log() {
  LAB_ROOT="${LAB_ROOT}" LAB_NODE_IP="${LAB_NODE_IP}" LAB_HOST="${LAB_HOST}" docker compose -p ckc-internal-lab -f "${LAB_ROOT}/docker/compose/docker-compose.host-services.yml" stop fluent-bit >/dev/null
  if [ ! -s "${AUDIT_LIVE_FILE}" ]; then
    echo "No audit records were written to ${AUDIT_LIVE_FILE} for run ${RUN_ID}." >&2
    docker logs --tail 50 ckc-internal-fluent-bit >&2 || true
    return 1
  fi

  rm -f "${RUN_AUDIT_LOG_FILE}" "${RUN_AUDIT_LOG_FILE}.gz"
  mv "${AUDIT_LIVE_FILE}" "${RUN_AUDIT_LOG_FILE}"
}

if [ "${RUN_INTERRUPTED}" -eq 0 ] && [ "${WAIT_FOR_CONSUMER_DRAIN}" -eq 1 ]; then
  echo
  echo "Waiting for demo consumer lag to drain before audit collection."
  progress_step "draining" "draining consumer lag"
  DRAIN_WAIT_EXIT_CODE=0
  CONSUMER_DRAIN_REPORT="${RUN_DIR}/consumer-drain.json" python3 "${LAB_ROOT}/helpers/wait-consumer-drain.py" \
    --prometheus-url "http://127.0.0.1:30090" \
    --kafka-implementation "${LAB_KAFKA_IMPLEMENTATION}" \
    --apache-kafka-container "${APACHE_KAFKA_ADMIN_CONTAINER}" \
    --groups "${CONSUMER_GROUPS}" \
    --timeout-seconds "${CONSUMER_DRAIN_TIMEOUT_SECONDS}" \
    --stable-seconds "${CONSUMER_DRAIN_STABLE_SECONDS}" \
    --idle-seconds "${CONSUMER_DRAIN_IDLE_SECONDS}" \
    --poll-seconds "${CONSUMER_DRAIN_POLL_SECONDS}" || DRAIN_WAIT_EXIT_CODE="$?"
  if [ "${RUN_INTERRUPTED}" -eq 1 ]; then
    finish_cancelled
  fi
  if [ "${DRAIN_WAIT_EXIT_CODE}" -ne 0 ]; then
    if [ "${CONSUMER_DRAIN_REQUIRED}" = "true" ]; then
      echo "Consumer drain failed; preserving final shutdown and audit evidence before failing the target."
    else
      echo "Consumer lag did not drain within ${CONSUMER_DRAIN_TIMEOUT_SECONDS}s; continuing because consumer_drain_required=false."
    fi
  fi
elif [ "${RUN_INTERRUPTED}" -eq 1 ]; then
  finish_cancelled
fi

delivery_container="${APACHE_KAFKA_ADMIN_CONTAINER}"
if [ "${LAB_KAFKA_IMPLEMENTATION}" = "redpanda" ]; then
  delivery_container="ckc-perf-redpanda"
fi
python3 "${LAB_ROOT}/helpers/finalize-delivery.py" \
  --groups "${CONSUMER_GROUPS}" --container "${delivery_container}" \
  --implementation "${LAB_KAFKA_IMPLEMENTATION}" --run-dir "${RUN_DIR}"

archive_analyzed_audit_log() {
  gzip -1 "${RUN_AUDIT_LOG_FILE}"
}

echo
if [ "${AUDIT_LOG_ENABLED}" = "true" ]; then
  progress_step "finalizing_target" "finalizing target evidence"
  echo "Finalizing Fluent Bit audit log."
  if ! finalize_audit_log; then
    if [ "${RUN_INTERRUPTED}" -eq 1 ]; then
      finish_cancelled
    fi
    write_run_status "failed" 1
    exit 1
  fi
  if [ "${RUN_INTERRUPTED}" -eq 1 ]; then
    finish_cancelled
  fi
  if [ "${RUN_ANALYSIS}" -eq 1 ]; then
    echo "Running audit analysis."
    if ! python3 "${LAB_ROOT}/helpers/audit/analyze-audit.py" \
      --input-file "${RUN_AUDIT_LOG_FILE}" \
      --metadata-file "${RUN_METADATA_FILE}" \
      --require-records \
      > "${AUDIT_ANALYZER_SUMMARY_FILE}" \
      2> >(tee "${AUDIT_ANALYZER_PROGRESS_FILE}" >&2); then
      if [ "${RUN_INTERRUPTED}" -eq 1 ]; then
        finish_cancelled
      fi
      echo "Audit analysis failed. Progress log: ${AUDIT_ANALYZER_PROGRESS_FILE}" >&2
      cat "${AUDIT_ANALYZER_PROGRESS_FILE}" >&2 || true
      write_run_status "failed" 1
      exit 1
    fi
    if [ "${RUN_INTERRUPTED}" -eq 1 ]; then
      finish_cancelled
    fi
    archive_analyzed_audit_log
    cat "${AUDIT_ANALYZER_SUMMARY_FILE}"
  else
    echo "Audit analysis skipped; raw audit log is ready: ${RUN_AUDIT_LOG_FILE}"
  fi
else
  echo "Audit logging disabled; skipping audit analysis."
fi

if printf '%s' "${DIAGNOSTIC_STEPS_JSON}" | grep -q '"type":"tcpdump"'; then
  echo "Running Kafka packet-capture analysis."
  RUN_PCAP_ANALYSIS_DIR="${RUN_DIAGNOSTICS_DIR}/pcap-analysis"
  mkdir -p "${RUN_PCAP_ANALYSIS_DIR}"
  if ! python3 "${LAB_ROOT}/helpers/pcap/analyze-pcap.py" "${RUN_DIR}" \
    --output-dir "${RUN_PCAP_ANALYSIS_DIR}" \
    > "${RUN_PCAP_ANALYSIS_DIR}/analyzer.log" 2>&1; then
    if [ "${RUN_INTERRUPTED}" -eq 1 ]; then
      finish_cancelled
    fi
    echo "Packet-capture analysis failed. Log: ${RUN_PCAP_ANALYSIS_DIR}/analyzer.log" >&2
    cat "${RUN_PCAP_ANALYSIS_DIR}/analyzer.log" >&2 || true
    write_run_status "failed" 1
    exit 1
  fi
  cat "${RUN_PCAP_ANALYSIS_DIR}/summary.txt"
fi

if printf '%s' "${DIAGNOSTIC_STEPS_JSON}" | grep -q '"type":"kafka-network-counters"'; then
  echo "Running Kafka network-counter analysis."
  if ! python3 "${LAB_ROOT}/helpers/network-counters/analyze-network-counters.py" \
    --snapshots-dir "${RUN_NETWORK_COUNTERS_DIR}" --audit-dir "${RUN_AUDIT_DIR}" \
    --output "${RUN_NETWORK_COUNTERS_DIR}/summary.json"; then
    echo "Kafka network-counter analysis failed." >&2
    write_run_status "failed" 1
    exit 1
  fi
fi

if [ "${RUN_INTERRUPTED}" -eq 1 ]; then
  finish_cancelled
fi
if [ "${DRAIN_WAIT_EXIT_CODE:-0}" -ne 0 ] && [ "${CONSUMER_DRAIN_REQUIRED}" = "true" ]; then
  write_run_status "failed" "${DRAIN_WAIT_EXIT_CODE}"
  exit "${DRAIN_WAIT_EXIT_CODE}"
fi
write_run_status "completed" 0
trap - INT TERM
