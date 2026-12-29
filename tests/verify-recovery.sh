#!/usr/bin/env bash
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/../deploy"

project=${1:?Pass the isolated fsp-final-5-* test project name}
[[ $project =~ ^fsp-final-5-[a-z0-9-]+$ ]] || exit 2
compose() { docker compose -p "$project" "$@"; }
sql() {
  compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -Atc "$1"' sh "$1"
}
offsets() {
  compose exec -T kafka-main-1 /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server kafka-main-1:9092 --command-config /run/client-configs/storage-products.properties \
    --group marketplace-storage-products-v1 --describe |
    awk '$2 == "products.filtered" {
           if ($4 == "-" && $5 == "0") $4 = 0
           if ($4 !~ /^[0-9]+$/ || $5 !~ /^[0-9]+$/) exit 1
           n++; committed+=$4; end+=$5
         }
         END {if (n != 3) exit 1; print committed, end}'
}

# FilterWorker publishes asynchronously. Observe both ends of the storage group before proceeding.
wait_offsets() {
  local expected=$1 current deadline=$((SECONDS+90))
  while (( SECONDS <= deadline )); do
    current=$(offsets) || return 1
    if [[ $current == "$expected" ]] && (( SECONDS <= deadline )); then
      echo "$current"
      return
    fi
    sleep 1
  done
  echo "Expected offsets $expected, last observed $current" >&2
  return 1
}

run_id="fsp-final-recovery-$(date +%s)"
echo "$(date -Iseconds) $run_id"
[[ $(sql "SELECT count(*) FROM products WHERE product_id = 'product-001'") == 1 ]]
before=$(offsets)
read -r committed end <<<"$before"
[[ $committed == "$end" ]]
echo "Before outage: $before (committed, end)"

trap 'compose start postgres >/dev/null' EXIT
compose stop postgres
printf '%s\n' "product-001|{\"product_id\":\"product-001\",\"name\":\"Shulz Boys Don’t Cry\",\"category\":\"Велосипеды\",\"price\":{\"amount\":64990,\"currency\":\"RUB\"},\"run\":\"$run_id\"}" |
  compose exec -T kafka-main-1 /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server kafka-main-1:9092 --command-config /run/client-configs/shop.properties \
    --topic products.raw --reader-property parse.key=true --reader-property 'key.separator=|' \
    --command-property acks=all --command-property enable.idempotence=true \
    --command-property delivery.timeout.ms=20000 --command-property request.timeout.ms=12000
during=$(wait_offsets "$committed $((end+1))")
echo "PostgreSQL stopped: $during"
compose start postgres
trap - EXIT

deadline=$((SECONDS+90))
until [[ $(sql "SELECT payload->>'run' FROM products WHERE product_id='product-001'" 2>/dev/null) == "$run_id" ]]; do
  ((SECONDS < deadline)) || { echo "Timed out waiting for replay" >&2; exit 1; }
  sleep 1
done
after=$(wait_offsets "$((end+1)) $((end+1))")
echo "Replayed: $after"
compose restart storage-worker
[[ $(sql "SELECT count(*) FROM products WHERE product_id='product-002'") == 1 ]]
[[ $(sql "SELECT product_ids FROM recommendations WHERE client_id='Елена'") == '["product-005", "product-002"]' ]]
echo "$(date -Iseconds) PASS: persisted products and recommendations, delayed commit, replay in ${SECONDS}s"
