#!/usr/bin/env bash

set -euo pipefail

# Kafka's Docker launcher supplies the broker CDS archive in the performance
# options. Keep it and any extra tuning while pinning a single GC selector.
upstream_performance_opts="${KAFKA_JVM_PERFORMANCE_OPTS:-}"
upstream_kafka_opts="${KAFKA_OPTS:-}"
read -r -a upstream_performance <<< "${upstream_performance_opts//$'\n'/ }"
read -r -a upstream_options <<< "${upstream_kafka_opts//$'\n'/ }"
performance=(
  -server -XX:+UseG1GC -XX:MaxGCPauseMillis=20 -XX:InitiatingHeapOccupancyPercent=35
  -XX:+ExplicitGCInvokesConcurrent -XX:MaxInlineLevel=15
)
agent_option="-javaagent:/opt/thread-stats/thread-stats-agent.jar=config=/opt/thread-stats/kafka-agent.properties"
broker_options=()
is_gc_selector() {
  case "$1" in
    -XX:[+-]UseSerialGC|-XX:[+-]UseParallelGC|-XX:[+-]UseG1GC|-XX:[+-]UseZGC|\
    -XX:[+-]UseShenandoahGC|-XX:[+-]UseEpsilonGC|-XX:[+-]UseConcMarkSweepGC) return 0 ;;
    *) return 1 ;;
  esac
}
for option in "${upstream_performance[@]}"; do
  if [[ "${option}" != -server ]] && ! is_gc_selector "${option}"; then
    performance+=("${option}")
  fi
done
for option in "${upstream_options[@]}"; do
  if [[ "${option}" != "${agent_option}" ]] && ! is_gc_selector "${option}"; then
    broker_options+=("${option}")
  fi
done
broker_options+=("${agent_option}")

KAFKA_JVM_PERFORMANCE_OPTS="${performance[*]}" KAFKA_OPTS="${broker_options[*]}" \
  exec /opt/kafka/bin/kafka-server-start-upstream.sh "$@"
