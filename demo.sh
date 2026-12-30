#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/deploy"
export MSYS_NO_PATHCONV=1
# Each checkout has its own CA and passwords. Keep its Docker volumes separate too.
project="fsp-final-demo-$(pwd -P | cksum | cut -d ' ' -f1)"
echo "Compose project: $project"

case "$*" in
  down|'down --volumes')
    exec docker compose -p "$project" -f compose.yaml -f compose.analytics-check.yaml --profile '*' "$@"
    ;;
  '') ;;
  *) echo "Usage: bash demo.sh [down [--volumes]]" >&2; exit 2 ;;
esac

for tool in docker openssl xxd; do
  command -v "$tool" >/dev/null || { echo "Missing $tool" >&2; exit 1; }
done
docker compose version
docker info --format 'Docker {{.ServerVersion}}'
openssl kdf -help >/dev/null 2>&1 || { echo "OpenSSL 3 required" >&2; exit 1; }

bash scripts/prepare-secrets.sh
FSP_ANALYTICS_PROJECT="$project" bash scripts/verify-analytics.sh --single-batch
echo "Рекомендации для Елены"
docker compose -p "$project" run --rm --no-deps cli client recommendations Елена
