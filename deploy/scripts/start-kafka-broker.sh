#!/usr/bin/env bash
set -euo pipefail

umask 077

keystore_password="$(cat /run/secrets/kafka_keystore_password)"
broker_password="$(cat /run/secrets/broker_password)"
cluster_id="${CLUSTER_ID}"

config_file=/tmp/server.properties
jaas_file=/tmp/broker.jaas

cat > "$jaas_file" <<EOF
KafkaServer {
  org.apache.kafka.common.security.scram.ScramLoginModule required
    username="broker"
    password="$broker_password";
};
KafkaClient {
  org.apache.kafka.common.security.scram.ScramLoginModule required
    username="broker"
    password="$broker_password";
};
EOF

cat > "$config_file" <<EOF
process.roles=broker,controller
node.id=$KAFKA_NODE_ID
controller.quorum.voters=$KAFKA_CONTROLLER_QUORUM_VOTERS
listeners=INTERNAL://:9092,EXTERNAL://:$KAFKA_EXTERNAL_PORT,CONTROLLER://:9093
advertised.listeners=INTERNAL://$KAFKA_INTERNAL_HOST:9092,EXTERNAL://127.0.0.1:$KAFKA_EXTERNAL_PORT
inter.broker.listener.name=INTERNAL
controller.listener.names=CONTROLLER
listener.security.protocol.map=INTERNAL:SASL_SSL,EXTERNAL:SASL_SSL,CONTROLLER:SSL
sasl.mechanism.inter.broker.protocol=SCRAM-SHA-512
sasl.enabled.mechanisms=SCRAM-SHA-512
ssl.keystore.location=/run/secrets/kafka_keystore
ssl.keystore.type=PKCS12
ssl.keystore.password=$keystore_password
ssl.key.password=$keystore_password
ssl.truststore.location=/run/secrets/kafka_truststore
ssl.truststore.type=PEM
ssl.client.auth=none
listener.name.controller.ssl.client.auth=required
ssl.endpoint.identification.algorithm=https
log.dirs=/var/lib/kafka/data
num.partitions=1
auto.create.topics.enable=false
default.replication.factor=$KAFKA_DEFAULT_REPLICATION_FACTOR
min.insync.replicas=$KAFKA_MIN_INSYNC_REPLICAS
offsets.topic.replication.factor=$KAFKA_DEFAULT_REPLICATION_FACTOR
transaction.state.log.replication.factor=$KAFKA_DEFAULT_REPLICATION_FACTOR
transaction.state.log.min.isr=$KAFKA_MIN_INSYNC_REPLICAS
unclean.leader.election.enable=false
authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer
allow.everyone.if.no.acl.found=false
super.users=User:broker;User:CN=kafka-main-1;User:CN=kafka-main-2;User:CN=kafka-main-3;User:CN=kafka-secondary
EOF

scram_args=()
while IFS= read -r line || [[ -n "$line" ]]; do
  line="${line%$'\r'}"
  [[ -z "$line" ]] && continue
  scram_args+=(--add-scram "$line")
done < /run/secrets/kafka_scram_bootstrap

if ! /opt/kafka/bin/kafka-storage.sh format --ignore-formatted \
  -c "$config_file" -t "$cluster_id" "${scram_args[@]}" >/tmp/storage-format.log 2>&1; then
  tail -n 30 /tmp/storage-format.log >&2
  exit 1
fi

export KAFKA_OPTS="${KAFKA_OPTS:-} -Djava.security.auth.login.config=$jaas_file"
exec /opt/kafka/bin/kafka-server-start.sh "$config_file"
