#!/usr/bin/env sh

set -eu

REGION="${1:-us-east-1}"
ENVIRONMENT="${2:-dev}"
BUILD_WARMUP="${3:-false}"
SCRIPT_DIR="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)"
REPO_DIR="$(CDPATH= cd -- "${SCRIPT_DIR}/../../../../.." && pwd)"

ACCOUNT_ID="$(aws sts get-caller-identity --query Account --output text)"

if [ -z "${ACCOUNT_ID}" ]; then
  echo "Unable to resolve AWS account id." >&2
  exit 1
fi

REGISTRY="${ACCOUNT_ID}.dkr.ecr.${REGION}.amazonaws.com"
PREFIX="${REGISTRY}/ckc-load-lab-${ENVIRONMENT}"
DEMO_IMAGE="${PREFIX}/demo:latest"
DEMO_STUBS_IMAGE="${PREFIX}/demo-stubs:latest"
LOAD_TEST_IMAGE="${PREFIX}/load-test:latest"
KAFKA_NETWORK_EXPORTER_IMAGE="${PREFIX}/kafka-network-exporter:latest"
WARMUP_KAFKA_IMAGE="${PREFIX}/warmup-kafka:latest"
TARGET_PLATFORM="linux/amd64"

cd "${REPO_DIR}"

set -- \
  :ckc-demo:installDist \
  :ckc-demo-stubs:installDist \
  :ckc-demo-load-test:installDist
if [ "${BUILD_WARMUP}" = true ]; then
  set -- "$@" :ckc-warmup:stageWarmupBrokerCli :stageThreadStatsAgent
fi
./gradlew "$@"

set -- \
  "ckc-load-lab-${ENVIRONMENT}/demo" \
  "ckc-load-lab-${ENVIRONMENT}/demo-stubs" \
  "ckc-load-lab-${ENVIRONMENT}/load-test" \
  "ckc-load-lab-${ENVIRONMENT}/kafka-network-exporter"
if [ "${BUILD_WARMUP}" = true ]; then
  set -- "$@" "ckc-load-lab-${ENVIRONMENT}/warmup-kafka"
fi
aws ecr describe-repositories --region "${REGION}" --repository-names "$@" >/dev/null

aws ecr get-login-password --region "${REGION}" | docker login --username AWS --password-stdin "${REGISTRY}"

docker buildx build --platform "${TARGET_PLATFORM}" --push -f demo/ckc-demo/Dockerfile -t "${DEMO_IMAGE}" demo/ckc-demo

docker buildx build --platform "${TARGET_PLATFORM}" --push -f demo/ckc-demo-stubs/Dockerfile -t "${DEMO_STUBS_IMAGE}" demo/ckc-demo-stubs

docker buildx build --platform "${TARGET_PLATFORM}" --push -f demo/ckc-demo-load-test/Dockerfile -t "${LOAD_TEST_IMAGE}" demo/ckc-demo-load-test
docker buildx build --platform "${TARGET_PLATFORM}" --push -f demo/kafka-network-exporter/Dockerfile -t "${KAFKA_NETWORK_EXPORTER_IMAGE}" demo/kafka-network-exporter

if [ "${BUILD_WARMUP}" = true ]; then
  warmup_context="$(mktemp -d)"
  trap 'rm -rf -- "${warmup_context}"' EXIT
  cp -R demo/infra/shared/warmup-kafka/. "${warmup_context}/"
  mkdir -p "${warmup_context}/cli"
  cp -R ckc-warmup/build/warmup-broker-cli/. "${warmup_context}/cli/"
  thread_stats_version="$(sed -n 's/^threadStatsVersion=//p' gradle.properties)"
  cp "build/internal-lab/thread-stats-agent/${thread_stats_version}/thread-stats-agent.jar" "${warmup_context}/"
  docker buildx build --platform linux/arm64 --push -t "${WARMUP_KAFKA_IMAGE}" "${warmup_context}"
  printf 'Pushed %s\n' "${WARMUP_KAFKA_IMAGE}"
fi

printf 'Pushed images:\n'
printf '  %s\n' "${DEMO_IMAGE}"
printf '  %s\n' "${DEMO_STUBS_IMAGE}"
printf '  %s\n' "${LOAD_TEST_IMAGE}"
printf '  %s\n' "${KAFKA_NETWORK_EXPORTER_IMAGE}"
