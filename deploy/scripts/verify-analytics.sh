#!/usr/bin/env bash
set -euo pipefail
trap 'echo "verify-analytics.sh failed at line $LINENO" >&2' ERR
export MSYS_NO_PATHCONV=1

if (( $# > 1 )) || [[ $# == 1 && $1 != --single-batch ]]; then
  echo "Usage: bash scripts/verify-analytics.sh [--single-batch]" >&2
  exit 2
fi

deploy_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
project_dir="$(cd -- "$deploy_dir/.." && pwd)"
cd "$deploy_dir"
project="${FSP_ANALYTICS_PROJECT:?Set FSP_ANALYTICS_PROJECT to a separate test project}"
if [[ "$project" == fsp-final || ! "$project" =~ ^[a-z0-9][a-z0-9_-]*$ ]]; then
  echo "FSP_ANALYTICS_PROJECT must name a separate test project" >&2
  exit 1
fi
export COMPOSE_PROJECT_NAME="$project"
python=python
if ! command -v python >/dev/null; then python=python3; fi
"$python" -c 'import sys; sys.exit(sys.version_info < (3, 9))' || {
  echo "Python 3.9+ required" >&2
  exit 1
}
compose=(docker compose -p "$project"
  -f compose.yaml
  -f compose.analytics-check.yaml
  --profile analytics --profile applications --profile tools)
secondary=kafka-secondary:9092
run="verify-$(date +%Y%m%d%H%M%S)-$$"
tmp=$(mktemp -d)
readers=()

cleanup() {
  for pid in "${readers[@]}"; do kill "$pid" 2>/dev/null || true; done
  rm -rf "$tmp"
}
trap cleanup EXIT
trap 'exit 1' INT TERM

fail() { echo "FAIL $*" >&2; exit 1; }

wait_for() {
  local end=$1
  shift
  while (( SECONDS <= end )); do
    if "$@" && (( SECONDS <= end )); then return; fi
    sleep 1
  done
  fail "Timeout waiting for $*"
}

run_maven_verify() {
  local src="$project_dir/analytics/Marketplace.Analytics"
  local m2_cache="${TMPDIR:-/tmp}/fsp-final-m2-cache"
  mkdir -p "$m2_cache"
  if command -v cygpath >/dev/null 2>&1; then
    src="$(cygpath -m "$src")"
    m2_cache="$(cygpath -m "$m2_cache")"
  fi
  docker run --rm -v "$m2_cache:/root/.m2" -v "$src:/work" -w /work \
    maven:3.9.9-eclipse-temurin-11@sha256:8d3b35643e52d707b16a3e9b52698be1b75c2b45beb5d0e37d35e881f0a18ced \
    mvn -B verify
}

psql_scalar() {
  "${compose[@]}" exec -T postgres psql -U "${POSTGRES_USER:-marketplace}" -d "${POSTGRES_DB:-marketplace}" \
    --tuples-only --no-align --set ON_ERROR_STOP=1 -c "$1"
}

kafka() {
  local tool=$1 role=$2
  shift 2
  "${compose[@]}" exec -T kafka-verify "/opt/kafka/bin/kafka-$tool.sh" \
    --command-config "/run/client-configs/$role.properties" --bootstrap-server "$secondary" "$@"
}

observe() {
  local topic=$1 role=$2
  shift 2
  kafka console-consumer "$role" --topic "$topic" "$@" \
    --timeout-ms 600000 --command-property enable.auto.commit=false \
    --formatter-property print.partition=true --formatter-property print.offset=true \
    --formatter-property print.key=true >"$tmp/$topic" 2>"$tmp/$topic.err" &
  readers+=("$!")
}

filter_ready() {
  local id started
  id=$("${compose[@]}" ps -q filter-worker) || return 1
  [[ -n "$id" ]] || return 1
  started=$(docker inspect --format '{{.State.StartedAt}}' "$id") || return 1
  "${compose[@]}" logs --since "$started" filter-worker 2>/dev/null | grep 'Filter stream state RUNNING' >/dev/null
}

# Each upsert creates a new PostgreSQL row version even for an identical payload.
products_in_db() {
  [[ "$(psql_scalar "SELECT count(*), count(*) FILTER (WHERE product_id ~ '^product-00[1-6]$'
    AND xmin::text <> ALL ('$previous_products'::text[])) FROM products")" == "6|6" ]]
}

fresh_records() {
  "$python" -X utf8 scripts/analytics_records.py "$1" "$snapshot" "$run" <"$tmp/$1"
}

current_event() {
  fresh_records primary.client.events >"$tmp/event_id"
}

recommendation_stored() {
  [[ "$(psql_scalar "SELECT count(*) FROM recommendations WHERE client_id='Елена'
    AND batch_id='$run' AND xmin::text <> '$previous_recommendation'
    AND product_ids=CAST('[\"product-005\",\"product-002\"]' AS jsonb)")" == "1" ]]
}

check_batch() {
  local previous_recommendation snapshot rows recs
  previous_recommendation=$(psql_scalar "SELECT xmin FROM recommendations WHERE client_id='Елена'")
  snapshot=$(kafka get-offsets storage-recommendations --topic recommendations)
  "${compose[@]}" run --rm --no-deps spark-batch --batch-id "$run"
  wait_for "$((SECONDS + 90))" fresh_records recommendations
  wait_for "$((SECONDS + 90))" recommendation_stored
  rows=$(psql_scalar "SELECT count(*) FROM recommendations WHERE client_id='Елена'")
  [[ "$rows" == "1" ]] || fail "Unexpected recommendation row count: $rows"
  recs=$("${compose[@]}" run --rm --no-deps cli client recommendations Елена)
  "$python" -X utf8 -c 'import json,sys; data=json.load(sys.stdin); assert data == ["product-005", "product-002"], data' <<<"$recs"
}

"${compose[@]}" config --quiet
run_maven_verify
"${compose[@]}" up -d mirror-maker-2 postgres-init hdfs-init
init_ids=$("${compose[@]}" ps -aq kafka-main-init kafka-secondary-init postgres-init hdfs-init)
codes=$(docker wait $init_ids)
[[ $(wc -w <<<"$codes") == 4 ]] || fail "Missing init exit codes: $codes"
for code in $codes; do [[ "$code" == 0 ]] || fail "Init job exited with $code"; done

"${compose[@]}" build cli filter-worker storage-worker
ban_json=$("${compose[@]}" run --rm --no-deps cli ban list)
banned=$("$python" -X utf8 -c 'import json,sys; print("product-007" in json.load(sys.stdin)["product_ids"])' <<<"$ban_json")
if [[ "$banned" == False ]]; then
  "${compose[@]}" run --rm --no-deps cli ban add product-007 >/dev/null
  if [[ -n $("${compose[@]}" ps --status running -q filter-worker) ]]; then
    "${compose[@]}" restart filter-worker
  fi
fi
"${compose[@]}" up -d --no-deps filter-worker storage-worker kafka-verify
wait_for "$((SECONDS + 90))" filter_ready

observe primary.products.filtered spark --group "marketplace-spark-$run-products" --from-beginning --formatter-property print.value=false
observe primary.client.events spark --group "marketplace-spark-$run-events" --from-beginning
previous_products=$(psql_scalar "SELECT coalesce(array_agg(xmin::text), '{}') FROM products")
snapshot=$(kafka get-offsets spark --topic primary.products.filtered)
"${compose[@]}" run --rm --no-deps cli shop publish >/dev/null
wait_for "$((SECONDS + 60))" fresh_records primary.products.filtered
wait_for "$((SECONDS + 90))" products_in_db
snapshot=$(kafka get-offsets spark --topic primary.client.events)
search_out=$("${compose[@]}" run --rm --no-deps cli client search Елена "Shulz Boys")
"$python" -X utf8 -c 'import json,sys; data=json.load(sys.stdin); assert data and data[0]["product_id"] == "product-001", data' <<<"$search_out"
wait_for "$((SECONDS + 60))" current_event
event_id=$(tr -d '\r' <"$tmp/event_id")

observe recommendations storage-recommendations --partition 0 --offset earliest
check_batch
if [[ $# == 0 ]]; then
  check_batch
fi

parquet_check=$("${compose[@]}" run --rm --no-deps --entrypoint /opt/spark/bin/spark-sql spark-batch \
  --master 'local[2]' --conf spark.ui.enabled=false --conf spark.sql.session.timeZone=UTC -e "
CREATE TEMP VIEW snapshot USING parquet OPTIONS (path 'hdfs://namenode:9000/fsp-final/input/parquet/batch_id=$run');
SELECT 'PRODUCTS', COUNT(DISTINCT CAST(key AS STRING)), SUM(CASE WHEN key IS NULL OR value IS NULL OR timestamp IS NULL OR partition IS NULL OR offset IS NULL OR CAST(key AS STRING) NOT IN ('product-001','product-002','product-003','product-004','product-005','product-006') OR from_json(CAST(value AS STRING), 'product_id STRING').product_id IS NULL OR from_json(CAST(value AS STRING), 'product_id STRING').product_id <> CAST(key AS STRING) THEN 1 ELSE 0 END) FROM snapshot WHERE topic='primary.products.filtered';
SELECT 'EVENT', COUNT(*) FROM snapshot WHERE topic='primary.client.events' AND CAST(key AS STRING)='Елена' AND from_json(CAST(value AS STRING), 'event_id STRING').event_id='$event_id';
")
grep -E 'PRODUCTS[[:space:]]+6[[:space:]]+0' <<<"$parquet_check" >/dev/null || fail "Unexpected products in Parquet: $parquet_check"
grep -E 'EVENT[[:space:]]+1' <<<"$parquet_check" >/dev/null || fail "Current event missing in Parquet: $parquet_check"

if "${compose[@]}" run --rm --no-deps spark-batch >"$tmp/no-id.log" 2>&1; then
  fail "spark-batch without --batch-id unexpectedly succeeded"
fi
grep -Fq 'IllegalArgumentException: Expected --batch-id <id>' "$tmp/no-id.log" ||
  fail "spark-batch failed for an unexpected reason without --batch-id"

echo "verify-analytics.sh PASS batch_id=$run"
