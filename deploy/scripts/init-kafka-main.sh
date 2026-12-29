#!/usr/bin/env bash
set -euo pipefail

bootstrap=kafka-main-1:9092,kafka-main-2:9092,kafka-main-3:9092
source /scripts/init-kafka-common.sh
banlist_cfg=/run/client-configs/banlist.properties

# Topic, partitions, replicas, min ISR, cleanup policy
create_topic products.raw      3 3 2 delete
create_topic products.filtered 3 3 2 delete
create_topic client.events     3 3 2 delete
create_topic products.banned   1 3 2 compact

grant_acl admin topic '*' '' Create Describe Alter DescribeConfigs AlterConfigs
grant_acl admin group '*' '' Describe
grant_acl admin cluster '' '' Describe Alter DescribeConfigs

grant_acl shop topic products.raw '' Write
grant_acl shop cluster '' '' IdempotentWrite

grant_acl client topic client.events '' Write
grant_acl client cluster '' '' IdempotentWrite

grant_acl banlist topic products.banned '' Read Write
grant_acl banlist group fsp-final-banlist '' Describe
grant_acl banlist cluster '' '' IdempotentWrite

grant_acl filter topic products.raw '' Read
grant_acl filter topic products.banned '' Read
grant_acl filter topic products.filtered '' Write
grant_acl filter topic marketplace-filter-v1 PREFIXED Create Read Write Describe DescribeConfigs
grant_acl filter group marketplace-filter-v1 PREFIXED Read
grant_acl filter cluster '' '' IdempotentWrite

grant_acl storage-products topic products.filtered '' Read
grant_acl storage-products group marketplace-storage-products-v1 '' Read

grant_acl mirror topic products.filtered '' Read Describe
grant_acl mirror topic client.events '' Read Describe
grant_acl mirror group fsp-final-mm2 PREFIXED Read
grant_acl mirror topic fsp-final-mm2 PREFIXED Create Read Write Describe
grant_acl mirror topic mm2-offset-syncs.secondary.internal '' Create Write Describe DescribeConfigs
grant_acl mirror cluster '' '' Describe IdempotentWrite

# Verify the init admin identity can describe topics under StandardAuthorizer.
"$bin/kafka-topics.sh" --bootstrap-server "$bootstrap" --command-config "$admin_cfg" --describe --topic products.raw >/dev/null

offset_output="$("$bin/kafka-get-offsets.sh" --bootstrap-server "$bootstrap" --command-config "$admin_cfg" --topic products.banned --partitions 0)"
latest_offset="${offset_output##*:}"
if [[ "$latest_offset" == "0" ]]; then
  printf 'catalog:{"revision":1,"product_ids":[],"updated_at":"%s"}\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" |
    "$bin/kafka-console-producer.sh" \
      --bootstrap-server "$bootstrap" \
      --command-config "$banlist_cfg" \
      --topic products.banned \
      --reader-property parse.key=true \
      --reader-property key.separator=: \
      --command-property acks=all \
      --command-property enable.idempotence=true
fi
