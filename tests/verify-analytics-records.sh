#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../deploy"

reject() {
  if "$@"; then echo "Unexpected success: $*" >&2; exit 1; fi
}

# Never run real Docker if the project guard regresses.
docker() { echo "Unexpected Docker invocation" >&2; exit 90; }
export -f docker
for project in '' fsp-final; do
  rc=0
  FSP_ANALYTICS_PROJECT="$project" bash scripts/verify-analytics.sh 2>/dev/null || rc=$?
  [[ $rc == 1 ]]
done

check() { python -X utf8 scripts/analytics_records.py "$1" "$2" run; }
recommendation='{"client_id":"Елена","batch_id":"run","generated_at":"2026-12-28T12:00:00Z","product_ids":["product-005","product-002"]}'
first=$(printf 'Partition:0\tOffset:%d\tЕлена\t%s\n' 10 "$recommendation" 11 "$recommendation")
check recommendations recommendations:0:10 <<<"$first"
reject check recommendations recommendations:0:12 <<<"$first"
printf 'Partition:0\tOffset:12\tЕлена\t%s\n' "$recommendation" | check recommendations recommendations:0:12

topic=primary.products.filtered
snapshot=$(printf "$topic:%d:%d\n" 0 10 1 20 2 30)
products=$(printf 'Partition:1\tOffset:%d\tproduct-%03d\n' 20 1 21 2 22 3 23 4 24 5 25 6)
check "$topic" "$snapshot" <<<"$products"
reject check "$topic" "$topic:0:10" <<<"$products" 2>/dev/null
reject check "$topic" "${snapshot/1:20/1:26}" <<<"$products"
printf '%s\nPartition:2\tOffset:30\tproduct-007\n' "$products" | reject check "$topic" "$snapshot"

topic=primary.client.events
snapshot=$(printf "$topic:%d:%d\n" 0 10 1 20 2 30)
for fraction in 1234 12345 1234567; do
  event='{"event_id":"current","client_id":"Елена","event_type":"product_search","query":"Shulz Boys","matched_product_ids":["product-001"],"occurred_at":"2026-12-28T12:00:00.'$fraction'Z"}'
  records=$(printf 'Partition:2\tOffset:%d\tЕлена\t%s\n' 29 "${event/current/old}" 30 "$event")
  [[ $(check "$topic" "$snapshot" <<<"$records" | tr -d '\r') == current ]]
done
echo "PASS analytics record checks"
