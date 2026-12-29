#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../deploy"

check() {
  awk -v name=products.raw -v parts=3 -v rf=3 -v isr=2 -f scripts/topic-settings.awk
}

topic=$'Topic: products.raw\tTopicId: abc\tPartitionCount: 3\tReplicationFactor: 3\tConfigs: cleanup.policy=delete,min.insync.replicas=2'
check <<<"$topic"
check <<<"$topic,retention.ms=60000"
for wrong in "${topic/raw/filtered}" "${topic/Count: 3/Count: 30}" "${topic/Factor: 3/Factor: 30}" \
             "${topic/replicas=2/replicas=20}" "${topic/min.insync.replicas/minXinsyncXreplicas}" "${topic%,*}"; do
  if check <<<"$wrong"; then echo "Unexpected success: $wrong" >&2; exit 1; fi
done
echo "PASS Kafka topic settings"
