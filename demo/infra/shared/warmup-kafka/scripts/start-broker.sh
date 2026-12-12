#!/usr/bin/env bash

set -euo pipefail

agent_option="-javaagent:/opt/thread-stats/thread-stats-agent.jar=config=/opt/thread-stats/kafka-agent.properties"
KAFKA_OPTS="${KAFKA_OPTS:+${KAFKA_OPTS} }${agent_option}" \
  exec /opt/kafka/bin/kafka-server-start-upstream.sh "$@"
