#!/usr/bin/env bash
set -euo pipefail

export KAFKA_OPTS="${KAFKA_OPTS:-} -javaagent:/opt/jmx-exporter/jmx_prometheus_javaagent.jar=9404:/etc/jmx-exporter/kafka.yml"
exec /bin/bash /scripts/start-kafka-broker.sh
