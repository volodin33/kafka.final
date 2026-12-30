#!/usr/bin/env bash
set -euo pipefail

bootstrap=kafka-secondary:9092
source /scripts/init-kafka-common.sh

# Topic, partitions, replicas, min ISR, cleanup policy
create_topic primary.products.filtered 3 1 1 delete
create_topic primary.client.events     3 1 1 delete
create_topic recommendations           1 1 1 delete

grant_acl admin topic '*' '' Create Describe Alter DescribeConfigs AlterConfigs
grant_acl admin group '*' '' Describe
grant_acl admin cluster '' '' Describe Alter DescribeConfigs

grant_acl mirror topic primary.products.filtered '' Write Describe
grant_acl mirror topic primary.client.events '' Write Describe
grant_acl mirror topic fsp-final-mm2 PREFIXED Create Read Write Describe DescribeConfigs AlterConfigs
grant_acl mirror group fsp-final-mm2 PREFIXED Read
grant_acl mirror cluster '' '' Describe IdempotentWrite

grant_acl spark topic primary.products.filtered '' Read
grant_acl spark topic primary.client.events '' Read
grant_acl spark topic recommendations '' Write
grant_acl spark group marketplace-spark- PREFIXED Read
grant_acl spark cluster '' '' IdempotentWrite

grant_acl storage-recommendations topic recommendations '' Read
grant_acl storage-recommendations group marketplace-storage-recommendations-v1 '' Read

"$bin/kafka-topics.sh" --bootstrap-server "$bootstrap" --command-config "$admin_cfg" --describe --topic recommendations >/dev/null
