#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1

main=kafka-main-1:9092,kafka-main-2:9092,kafka-main-3:9092
secondary=kafka-secondary:9092
run="verify-$(date +%s)-$$"
tmp=$(mktemp -d)
negative=
stopped=0
readers=()

cleanup() {
  if (( stopped )); then docker compose start kafka-main-3 >&2; fi
  if [[ -n $negative ]]; then docker compose exec -T kafka-verify rm -rf -- "$negative"; fi
  for pid in "${readers[@]}"; do kill "$pid" 2>/dev/null || true; done
  rm -rf "$tmp"
}
trap cleanup EXIT
trap 'exit 1' INT TERM
fail() { echo "FAIL $*" >&2; exit 1; }

# The deadline includes time spent inside the last probe.
wait_for() {
  local end=$1
  shift
  while (( SECONDS <= end )); do
    if "$@" && (( SECONDS <= end )); then return; fi
    sleep 1
  done
  fail "Timeout waiting for $*"
}

kafka() {
  local tool=$1 role=$2 servers=$3
  shift 3
  docker compose exec -T kafka-verify "/opt/kafka/bin/kafka-$tool.sh" \
    --command-config "/run/client-configs/$role.properties" --bootstrap-server "$servers" "$@"
}

send() {
  printf '%s\n' "$3" | kafka console-producer "$1" "$main" --topic "$2" \
    --reader-property parse.key=true --reader-property 'key.separator=|' \
    --command-property acks=all --command-property enable.idempotence=true \
    --command-property delivery.timeout.ms=20000 --command-property request.timeout.ms=12000
}

publish() {
  local result
  result=$(send "$@" 2>&1) || fail "Send to $2 failed"
  if grep -qiE 'exception|error when sending' <<<"$result"; then fail "Send to $2 failed"; fi
}

offsets() {
  local values part
  values=$(kafka get-offsets broker "$main" --topic "$1") || return 1
  for part in 0 1 2; do
    grep -Eq "^$1:$part:[0-9]+$" <<<"$values" || return 1
  done
  sort <<<"$values"
}

denied() {
  local before after error
  before=$(offsets "$2")
  error=$(send "$1" "$2" "denied-$run|forbidden" 2>&1 || true)
  grep -q 'TopicAuthorizationException' <<<"$error" || fail "Expected ACL rejection for $1"
  after=$(offsets "$2")
  [[ $before == "$after" ]] || fail "Offsets changed in $2"
}

reject_connection() {
  local error
  if error=$(docker compose exec -T kafka-verify /opt/kafka/bin/kafka-topics.sh \
    --command-config "$1" --bootstrap-server "$2" --list 2>&1); then fail "Unexpected access for $1"; fi
  grep -qiE "$3" <<<"$error" || fail "Unexpected cause of connection failure for $1"
}

check_topics() {
  local descriptions name parts rf=$2 isr=$3
  descriptions=$(kafka topics admin "$1" --describe)
  shift 3
  for name in "$@"; do
    parts=3
    case "$name" in products.banned|recommendations) parts=1;; esac
    awk -v name="$name" -v parts="$parts" -v rf="$rf" -v isr="$isr" \
      -f scripts/topic-settings.awk <<<"$descriptions" || fail "Topic settings for $name"
  done
}

isr_ready() {
  local description
  description=$(kafka topics admin "$main" --describe --topic products.raw) || return 1
  awk -v expected="$1" '
    /Partition:/ {
      for (i=1; i<NF; i++) {
        if ($i=="Leader:" && ($(i+1)<0 || (expected==2 && $(i+1)==3))) exit 1
        if ($i=="Isr:" && split($(i+1), replicas, ",")==expected) ok++
      }
    }
    END {if (ok!=3) exit 1}' <<<"$description"
}

# Keep readers alive across the MM2 restart. Each run uses its own groups.
observe() {
  local topic=$1
  kafka console-consumer "$2" "$3" --topic "$topic" \
    --group "$4-$run-$topic" --from-beginning --timeout-ms 180000 \
    --command-property enable.auto.commit=false --formatter-property print.key=true \
    --formatter-property 'key.separator=|' >"$tmp/$topic" 2>"$tmp/$topic.err" </dev/null &
  readers+=("$!")
}

replicated() {
  grep -Fxq "$1|product" "$tmp/primary.products.filtered" && grep -Fxq "$1|event" "$tmp/primary.client.events"
}

verify_delivery() {
  local start=$SECONDS
  publish filter products.filtered "$1|product"
  publish client client.events "$1|event"
  wait_for "$((start+60))" replicated "$1"
  echo "PASS MM2 $1 in $((SECONDS-start))s"
}

echo "Checking Kafka $run"
docker compose config --quiet
docker compose ps --status running --services | grep -Fx mirror-maker-2 >/dev/null || fail "Start the stack first"
docker compose --profile tools up -d --no-deps kafka-verify
check_topics "$main" 3 2 products.raw products.filtered products.banned client.events
check_topics "$secondary" 1 1 primary.products.filtered primary.client.events recommendations
denied client products.raw
denied shop products.filtered

negative=$(docker compose exec -T kafka-verify mktemp -d)
docker compose exec -T kafka-verify bash -se -- "$negative" <<'EOF'
cd "$1"
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=fsp-final-untrusted-ca \
  -keyout /dev/null -out ca.crt 2>/dev/null
for role in shop spark; do
  config="/run/client-configs/$role.properties"
  sed "s|^ssl.truststore.location=.*|ssl.truststore.location=$PWD/ca.crt|" "$config" > "untrusted-$role.properties"
  sed 's/password="[^"]*"/password="invalid"/' "$config" > "bad-$role.properties"
done
cat > plaintext.properties <<'PROPERTIES'
security.protocol=PLAINTEXT
default.api.timeout.ms=6000
request.timeout.ms=4000
reconnect.backoff.ms=2000
reconnect.backoff.max.ms=5000
PROPERTIES
EOF

for broker in kafka-main-1 kafka-secondary; do
  if [[ $broker == kafka-main-1 ]]; then role=shop; cluster=main; else role=spark; cluster=secondary; fi
  container=$(docker compose ps -q "$broker")
  project=$(docker inspect --format '{{index .Config.Labels "com.docker.compose.project"}}' "$container")
  ip=$(docker inspect --format "{{(index .NetworkSettings.Networks \"${project}_$cluster\").IPAddress}}" "$container")
  reject_connection "$negative/plaintext.properties" "$broker:9092" 'disconnect|timeout|timed out'
  reject_connection "$negative/untrusted-$role.properties" "$broker:9092" 'SslAuthenticationException|SSL handshake failed|PKIX'
  reject_connection "$negative/bad-$role.properties" "$broker:9092" 'SaslAuthenticationException'
  reject_connection "/run/client-configs/$role.properties" "$ip:9092" 'No subject alternative names|hostname'
done
echo "PASS replication settings, ACL and TLS"

observe primary.products.filtered spark "$secondary" marketplace-spark
observe primary.client.events spark "$secondary" marketplace-spark
verify_delivery "$run"
topics=$(kafka topics broker "$secondary" --list)
if grep -E '^(primary\.)?products\.(raw|banned)$|^heartbeats$|checkpoints\.internal$' <<<"$topics"; then
  fail "Unexpected replication on secondary"
fi
docker compose restart mirror-maker-2
verify_delivery "$run-restart"

wait_for "$((SECONDS+60))" isr_ready 3
stopped=1
docker compose stop kafka-main-3
wait_for "$((SECONDS+90))" isr_ready 2
publish shop products.raw "$run|during-outage"
docker compose start kafka-main-3
stopped=0
wait_for "$((SECONDS+120))" isr_ready 3
observe products.raw filter "$main" marketplace-filter-v1
wait_for "$((SECONDS+45))" grep -Fxq "$run|during-outage" "$tmp/products.raw"
echo "PASS broker failure and recovery ($run)"
