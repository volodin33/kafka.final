#!/usr/bin/env bash
bin=/opt/kafka/bin
admin_cfg=/run/client-configs/admin.properties
acl_cfg=/run/client-configs/broker.properties

create_topic() {
  local topic=$1 partitions=$2 replicas=$3 min_isr=$4 policy=$5
  "$bin/kafka-topics.sh" --bootstrap-server "$bootstrap" --command-config "$acl_cfg" \
    --create --if-not-exists --topic "$topic" --partitions "$partitions" --replication-factor "$replicas" \
    --config "min.insync.replicas=$min_isr" --config "cleanup.policy=$policy"
}

grant_acl() {
  local principal="$1" kind="$2" name="$3" pattern="$4"
  shift 4
  local args=(--bootstrap-server "$bootstrap" --command-config "$acl_cfg" --add --force --allow-principal "User:$principal")
  if [[ "$kind" == "cluster" ]]; then
    args+=(--cluster)
  else
    args+=("--$kind" "$name")
  fi
  if [[ -n "$pattern" ]]; then
    args+=(--resource-pattern-type "$pattern")
  fi
  local op
  for op in "$@"; do args+=(--operation "$op"); done
  "$bin/kafka-acls.sh" "${args[@]}"
}
