#!/usr/bin/env sh

set -eu

if [ -z "${LAB_NODE_IP:-}" ]; then
  echo "LAB_NODE_IP is required." >&2
  exit 1
fi

LAB_ROOT="${LAB_ROOT:-/opt/ckc-lab}"
LAB_HOST="${LAB_HOST:-${LAB_NODE_IP}}"
LAB_REDIS_ADDRESS="${LAB_REDIS_ADDRESS:-${LAB_NODE_IP}}"
K8S_DIR="${K8S_DIR:-${LAB_ROOT}/k8s}"
COMPOSE_DIR="${COMPOSE_DIR:-${LAB_ROOT}/docker/compose}"
GRAFANA_DIR="${GRAFANA_DIR:-${LAB_ROOT}/grafana}"
GENERATED_DIR="${LAB_ROOT}/state/generated"
export KUBECONFIG="${KUBECONFIG:-${HOME}/.kube/config}"
REDPANDA_PUBLIC_METRICS_JOB="ckc-redpanda-public-metrics"
KAFKA_THREAD_STATS_JOB="ckc-kafka-thread-stats"
LAB_KAFKA_IMPLEMENTATION="${LAB_KAFKA_IMPLEMENTATION:-apache-kafka}"
LAB_KAFKA_TOPOLOGY="${LAB_KAFKA_TOPOLOGY:-single}"
LAB_KAFKA_TRANSPORT="${LAB_KAFKA_TRANSPORT:-plaintext}"

normalize_kafka_implementation() {
  case "$1" in
    redpanda|rp) printf "%s\n" "redpanda" ;;
    apache-kafka|apache|kafka) printf "%s\n" "apache-kafka" ;;
    *)
      echo "Unsupported LAB_KAFKA_IMPLEMENTATION: $1" >&2
      echo "Expected redpanda or apache-kafka." >&2
      exit 1
      ;;
  esac
}

LAB_KAFKA_IMPLEMENTATION="$(normalize_kafka_implementation "${LAB_KAFKA_IMPLEMENTATION}")"
case "${LAB_KAFKA_TRANSPORT}" in
  plaintext|PLAINTEXT) LAB_KAFKA_TRANSPORT="plaintext"; LAB_KAFKA_SECURITY_PROTOCOL="PLAINTEXT" ;;
  tls|TLS) LAB_KAFKA_TRANSPORT="tls"; LAB_KAFKA_SECURITY_PROTOCOL="SSL" ;;
  *) echo "Unsupported LAB_KAFKA_TRANSPORT: ${LAB_KAFKA_TRANSPORT}. Expected plaintext or tls." >&2; exit 1 ;;
esac
case "${LAB_KAFKA_TOPOLOGY}" in
  single) ;;
  cluster|three-node) LAB_KAFKA_TOPOLOGY="cluster" ;;
  *)
    echo "Unsupported LAB_KAFKA_TOPOLOGY: ${LAB_KAFKA_TOPOLOGY}" >&2
    echo "Expected single or cluster." >&2
    exit 1
    ;;
esac
if [ "${LAB_KAFKA_IMPLEMENTATION}" = "redpanda" ] && [ "${LAB_KAFKA_TOPOLOGY}" != "single" ]; then
  echo "LAB_KAFKA_TOPOLOGY=cluster requires LAB_KAFKA_IMPLEMENTATION=apache-kafka." >&2
  exit 1
fi
if [ "${LAB_KAFKA_TRANSPORT}" = "tls" ] && [ "${LAB_KAFKA_IMPLEMENTATION}" != "apache-kafka" ]; then
  echo "LAB_KAFKA_TRANSPORT=tls currently requires LAB_KAFKA_IMPLEMENTATION=apache-kafka." >&2
  exit 1
fi

if [ "${LAB_KAFKA_IMPLEMENTATION}" = "redpanda" ]; then
  KAFKA_SERVICES="redpanda"
  KAFKA_CONTAINERS="ckc-perf-redpanda"
  KAFKA_BOOTSTRAP="${LAB_NODE_IP}:9092"
elif [ "${LAB_KAFKA_TOPOLOGY}" = "cluster" ]; then
  KAFKA_SERVICES="apache-kafka-1 apache-kafka-2 apache-kafka-3"
  KAFKA_CONTAINERS="ckc-perf-kafka-1 ckc-perf-kafka-2 ckc-perf-kafka-3"
  KAFKA_BOOTSTRAP="${LAB_NODE_IP}:9092,${LAB_NODE_IP}:9093,${LAB_NODE_IP}:9094"
else
  KAFKA_SERVICES="apache-kafka"
  KAFKA_CONTAINERS="ckc-perf-kafka"
  KAFKA_BOOTSTRAP="${LAB_NODE_IP}:9092"
fi
KAFKA_PROCESS_GROUP="${LAB_KAFKA_IMPLEMENTATION}"

prometheus_target_exists() {
  curl -fsS "http://127.0.0.1:30090/api/v1/targets" 2>/dev/null \
    | grep -F "\"job\":\"${REDPANDA_PUBLIC_METRICS_JOB}\"" >/dev/null 2>&1 \
    && curl -fsS "http://127.0.0.1:30090/api/v1/targets" 2>/dev/null \
    | grep -F "\"job\":\"${KAFKA_THREAD_STATS_JOB}\"" >/dev/null 2>&1
}

restart_prometheus() {
  kubectl -n ckc-perf rollout restart deployment/ckc-prometheus
  kubectl -n ckc-perf rollout status deployment/ckc-prometheus --timeout=5m
}

mkdir -p "${GENERATED_DIR}"
mkdir -p "${LAB_ROOT}/prometheus"
mkdir -p "${LAB_ROOT}/loki"

sed -e "s/__LAB_NODE_IP__/${LAB_NODE_IP}/g" \
  -e "s/__LAB_REDIS_ADDRESS__/${LAB_REDIS_ADDRESS}/g" \
  "${K8S_DIR}/external-services.yaml.tpl" \
  > "${GENERATED_DIR}/external-services.yaml"
sed "s#path: /opt/ckc-lab/prometheus#path: ${LAB_ROOT}/prometheus#" \
  "${K8S_DIR}/prometheus.yaml" > "${GENERATED_DIR}/prometheus.yaml"

kubectl apply -f "${K8S_DIR}/namespace.yaml"
kubectl apply -f "${K8S_DIR}/metrics-server.yaml"
kubectl apply -f "${GENERATED_DIR}/external-services.yaml"
kubectl -n ckc-perf delete service,endpoints ckc-external-demo-stubs --ignore-not-found=true
kubectl -n ckc-perf delete service,endpoints ckc-external-load-test --ignore-not-found=true
kubectl apply -f "${K8S_DIR}/node-exporter.yaml"
kubectl apply -f "${GENERATED_DIR}/prometheus.yaml"

helm repo add kedacore https://kedacore.github.io/charts --force-update >/dev/null
helm repo update kedacore >/dev/null
helm upgrade --install keda kedacore/keda \
  --version 2.21.0 \
  --namespace keda \
  --create-namespace \
  --set 'nodeSelector.ckc\.dev/role=controller' \
  --wait \
  --timeout 5m

kubectl -n kube-system rollout status deployment/metrics-server --timeout=5m
kubectl -n ckc-perf rollout status daemonset/ckc-node-exporter --timeout=5m
kubectl apply -f "${K8S_DIR}/warmup-kafka-state.yaml"
kubectl -n ckc-perf rollout status deployment/ckc-warmup-kafka-state --timeout=5m
# Reconcile process state as well as the ConfigMap. A previous deploy may have updated the
# mounted file without making Prometheus reread it, so equality of old/new ConfigMaps does
# not prove that the active process uses the desired scrape configuration.
restart_prometheus

mkdir -p "${GRAFANA_DIR}/provisioning/datasources" "${GRAFANA_DIR}/provisioning/dashboards"
mkdir -p "${LAB_ROOT}/results/live/audit"
sed "s/__LAB_NODE_IP__/${LAB_NODE_IP}/g" \
  "${GRAFANA_DIR}/templates/provisioning/datasources/prometheus.yml" \
  > "${GRAFANA_DIR}/provisioning/datasources/prometheus.yml"
cp "${GRAFANA_DIR}/templates/provisioning/datasources/loki.yml" \
  "${GRAFANA_DIR}/provisioning/datasources/loki.yml"

for container in ckc-perf-kafka ckc-perf-kafka-1 ckc-perf-kafka-2 ckc-perf-kafka-3 ckc-perf-redpanda ckc-perf-redis ckc-internal-fluent-bit ckc-internal-loki ckc-internal-grafana ckc-internal-kafka-exporter ckc-internal-cadvisor ckc-internal-process-exporter; do
  project="$(docker inspect -f '{{ index .Config.Labels "com.docker.compose.project" }}' "${container}" 2>/dev/null || true)"
  if [ -n "${project}" ] && [ "${project}" != "ckc-internal-lab" ]; then
    docker rm -f "${container}" >/dev/null
  fi
done

if [ "${LAB_KAFKA_IMPLEMENTATION}" = "apache-kafka" ]; then
  sh "${LAB_ROOT}/libexec/ensure-kafka-tls.sh"
fi

docker rm -f ckc-perf-demo-stubs >/dev/null 2>&1 || true

if [ "${LAB_KAFKA_IMPLEMENTATION}" = "redpanda" ]; then
  docker compose -p ckc-internal-lab -f "${COMPOSE_DIR}/docker-compose.host-services.yml" rm -f -s apache-kafka apache-kafka-1 apache-kafka-2 apache-kafka-3 >/dev/null 2>&1 || true
else
  if [ ! -f "${LAB_ROOT}/thread-stats/thread-stats-agent.jar" ]; then
    echo "Thread Stats agent jar is missing: ${LAB_ROOT}/thread-stats/thread-stats-agent.jar" >&2
    exit 1
  fi
  if [ ! -x "${LAB_ROOT}/thread-stats/start-broker.sh" ]; then
    echo "Kafka broker launcher is missing or not executable: ${LAB_ROOT}/thread-stats/start-broker.sh" >&2
    exit 1
  fi
  docker compose -p ckc-internal-lab -f "${COMPOSE_DIR}/docker-compose.host-services.yml" rm -f -s redpanda >/dev/null 2>&1 || true
  if [ "${LAB_KAFKA_TOPOLOGY}" = "cluster" ]; then
    docker compose -p ckc-internal-lab -f "${COMPOSE_DIR}/docker-compose.host-services.yml" rm -f -s apache-kafka >/dev/null 2>&1 || true
  else
    docker compose -p ckc-internal-lab -f "${COMPOSE_DIR}/docker-compose.host-services.yml" rm -f -s apache-kafka-1 apache-kafka-2 apache-kafka-3 >/dev/null 2>&1 || true
  fi
fi

LAB_ROOT="${LAB_ROOT}" LAB_NODE_IP="${LAB_NODE_IP}" LAB_HOST="${LAB_HOST}" LAB_KAFKA_SECURITY_PROTOCOL="${LAB_KAFKA_SECURITY_PROTOCOL}" LAB_KAFKA_TLS_PROTOCOLS="${LAB_KAFKA_TLS_PROTOCOLS:-TLSv1.3}" docker compose -p ckc-internal-lab -f "${COMPOSE_DIR}/docker-compose.host-services.yml" up -d --wait --wait-timeout 240 --remove-orphans ${KAFKA_SERVICES} redis fluent-bit loki grafana process-exporter
if [ "${LAB_KAFKA_IMPLEMENTATION}" = "apache-kafka" ]; then
  # Compose can reuse brokers when only the bind-mounted agent or properties changed.
  docker restart ${KAFKA_CONTAINERS} >/dev/null
  KAFKA_METRICS_PORTS="9414"
  [ "${LAB_KAFKA_TOPOLOGY}" = "cluster" ] && KAFKA_METRICS_PORTS="9414 9415 9416"
  for port in ${KAFKA_METRICS_PORTS}; do
    if ! timeout 45 sh -c "until curl -fsS 'http://127.0.0.1:${port}/prometheus' >/dev/null 2>&1; do sleep 2; done"; then
      echo "Kafka Thread Stats agent endpoint did not become ready on port ${port}." >&2
      for container in ${KAFKA_CONTAINERS}; do
        docker logs --since 5m "${container}" 2>&1 | grep -F 'Thread Stats agent' | tail -10 >&2
        docker logs --tail 80 "${container}" >&2 || true
      done
      exit 1
    fi
  done
fi
docker restart ckc-internal-grafana >/dev/null
if ! timeout 60 sh -c "until curl -fsS 'http://127.0.0.1:3000/api/health' >/dev/null 2>&1; do sleep 2; done"; then
  echo "Grafana did not become ready after provisioning refresh." >&2
  docker logs --tail 50 ckc-internal-grafana >&2 || true
  exit 1
fi
if [ "${LAB_KAFKA_IMPLEMENTATION}" = "redpanda" ]; then
  docker exec ckc-perf-redpanda rpk cluster config set enable_consumer_group_metrics '["group","partition","consumer_lag"]' >/dev/null
  docker exec ckc-perf-redpanda rpk cluster config set consumer_group_lag_collection_interval_sec 5 >/dev/null
fi
docker restart ckc-internal-process-exporter >/dev/null
if ! timeout 30 sh -c "until curl -fsS 'http://127.0.0.1:9256/metrics' 2>/dev/null | grep -F 'namedprocess_namegroup_num_procs{groupname=\"${KAFKA_PROCESS_GROUP}\"}' >/dev/null 2>&1; do sleep 2; done"; then
  echo "Process exporter did not expose the ${KAFKA_PROCESS_GROUP} process group within 30 seconds; continuing because it is observability-only." >&2
  docker logs --tail 50 ckc-internal-process-exporter >&2 || true
fi
LAB_ROOT="${LAB_ROOT}" LAB_NODE_IP="${LAB_NODE_IP}" LAB_HOST="${LAB_HOST}" docker compose -p ckc-internal-lab -f "${COMPOSE_DIR}/docker-compose.host-services.yml" up -d --no-deps kafka-exporter

if ! timeout 30 sh -c "until curl -fsS 'http://127.0.0.1:9308/metrics' >/dev/null 2>&1; do sleep 2; done"; then
  echo "Kafka exporter did not become ready within 30 seconds; continuing because it is observability-only." >&2
  docker logs --tail 50 ckc-internal-kafka-exporter >&2 || true
fi

if ! timeout 30 sh -c "until [ \"\$(curl -fsS 'http://127.0.0.1:2020/api/v1/health' || true)\" = 'ok' ]; do sleep 2; done"; then
  echo "Fluent Bit audit collector did not become ready within 30 seconds." >&2
  docker logs --tail 50 ckc-internal-fluent-bit >&2 || true
  exit 1
fi
if ! timeout 30 sh -c "until curl -fsS 'http://127.0.0.1:3100/ready' >/dev/null 2>&1; do sleep 2; done"; then
  echo "Loki did not become ready within 30 seconds." >&2
  docker logs --tail 50 ckc-internal-loki >&2 || true
  exit 1
fi
kubectl apply -f "${K8S_DIR}/alloy-logs.yaml"
kubectl -n ckc-perf rollout status deployment/ckc-log-collector --timeout=5m
echo "Base lab is ready."
echo "  app:        http://${LAB_HOST}:30080"
echo "  prometheus: http://${LAB_HOST}:30090"
echo "  autoscaling: KEDA 2.21.0"
echo "  grafana:    http://${LAB_HOST}:3000"
echo "  loki:       http://${LAB_HOST}:3100"
echo "  kafka:      ${KAFKA_BOOTSTRAP} (${LAB_KAFKA_IMPLEMENTATION}, ${LAB_KAFKA_TOPOLOGY}, ${LAB_KAFKA_TRANSPORT})"
echo "  redis:      ${LAB_REDIS_ADDRESS}:6379"
echo "  audit-tcp:  ${LAB_NODE_IP}:5170"
