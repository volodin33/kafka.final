#!/usr/bin/env sh
set -eu

export PGPASSWORD="$(cat /run/secrets/postgres_password)"
exec psql \
  --host postgres \
  --username "$POSTGRES_USER" \
  --dbname "$POSTGRES_DB" \
  --set ON_ERROR_STOP=1 \
  --file /scripts/001-schema.sql
