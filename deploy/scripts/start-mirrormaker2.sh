#!/usr/bin/env bash
set -euo pipefail

umask 077
out=/tmp/mm2.properties
mirror_password="$(cat /run/secrets/mirror_password)"

cp /etc/mirror-maker2/mm2.properties "$out"
{
  printf 'security.protocol=SASL_SSL\n'
  printf 'sasl.mechanism=SCRAM-SHA-512\n'
  printf 'sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="mirror" password="%s";\n' "$mirror_password"
  printf 'ssl.truststore.location=/run/secrets/kafka_truststore\n'
  printf 'ssl.truststore.type=PEM\n'
  printf 'ssl.endpoint.identification.algorithm=https\n'
  for alias in primary secondary; do
    printf '%s.security.protocol=SASL_SSL\n' "$alias"
    printf '%s.sasl.mechanism=SCRAM-SHA-512\n' "$alias"
    printf '%s.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="mirror" password="%s";\n' "$alias" "$mirror_password"
    printf '%s.ssl.truststore.location=/run/secrets/kafka_truststore\n' "$alias"
    printf '%s.ssl.truststore.type=PEM\n' "$alias"
    printf '%s.ssl.endpoint.identification.algorithm=https\n' "$alias"
  done
} >> "$out"

export KAFKA_HEAP_OPTS="${KAFKA_HEAP_OPTS:--Xms128m -Xmx256m}"
exec /opt/kafka/bin/connect-mirror-maker.sh "$out"
