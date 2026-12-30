#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
project=${COMPOSE_PROJECT_NAME:-fsp-final}
compose=(docker compose -p "$project" -f compose.yaml -f compose.monitoring.yaml --profile monitoring)
broker=${BROKER_SERVICE:-kafka-main-3}
fail() { echo "FAIL $*" >&2; exit 1; }

[[ "$broker" =~ ^kafka-(main-[123]|secondary)$ ]] || fail "Unsupported broker: $broker"
id=$("${compose[@]}" ps -q "$broker")
[[ -n "$id" ]] || fail "Missing $broker"
owner=$(docker inspect -f '{{index .Config.Labels "com.docker.compose.project"}} {{index .Config.Labels "com.docker.compose.service"}} {{.State.Running}}' "$id")
[[ "$owner" == "$project $broker true" ]] || fail "Unexpected project, service or state for $id"

endpoint() {
  local address
  address=$("${compose[@]}" port "$1" "$2") || return 1
  [[ "$address" =~ ^127\.0\.0\.1:[0-9]+$ ]] || fail "Expected a loopback port for $1"
  echo "http://$address"
}

check_stack() {
  # Docker may reassign dynamic host ports on restart.
  prom=$(endpoint prometheus 9090)
  am=$(endpoint alertmanager 9093)
  grafana=$(endpoint grafana 3000)
  wait_for 90 ready
}

wait_for() {
  local limit=$1 state=$2 start=$SECONDS result
  while (( SECONDS - start <= limit )); do
    if result=$(python -X utf8 scripts/monitoring.py "$state" "$broker:9404" "$prom" "$am" "$grafana" 2>&1) &&
       delivered "$state"; then
      (( SECONDS - start <= limit )) || break
      echo "PASS $state ($((SECONDS - start))s)"
      return 0
    fi
    sleep 2
  done
  fail "$state not confirmed within ${limit}s ${result:-}"
}

delivered() {
  case "$1" in
    firing|resolved)
      "${compose[@]}" logs --since "$since" --no-log-prefix webhook 2>&1 |
        grep -Fx "KafkaBrokerDown $broker:9404 $1" ;;
  esac
}

restore() {
  if [[ $(docker inspect -f '{{.State.Running}}' "$id") == false ]]; then
    docker start "$id" >/dev/null || echo "Failed to restore $id" >&2
  fi
}

check_stack
trap restore EXIT
trap 'exit 1' INT TERM HUP
since=$(date -u +%FT%TZ)
docker stop "$id" >/dev/null
wait_for 60 down
wait_for 90 firing
since=$(date -u +%FT%TZ)
docker start "$id" >/dev/null
trap - EXIT
wait_for 90 up
wait_for 90 resolved
"${compose[@]}" restart prometheus grafana alertmanager >/dev/null
check_stack
echo "PASS monitoring scenario: broker=$broker container=${id:0:12}"
