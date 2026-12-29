#!/usr/bin/env bash
set -euo pipefail

hdfs dfs -fs hdfs://namenode:9000 -mkdir -p /fsp-final/input /fsp-final/output
hdfs dfs -fs hdfs://namenode:9000 -chmod 777 /fsp-final /fsp-final/input /fsp-final/output
