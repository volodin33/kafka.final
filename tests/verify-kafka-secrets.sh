#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../deploy"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
mkdir "$tmp/scripts"
cp .env.example "$tmp/"
cp scripts/prepare-secrets.sh "$tmp/scripts/"
cd "$tmp"

bash scripts/prepare-secrets.sh
[[ ! -e .secrets/tls/untrusted-ca.crt && ! -e .secrets/passwords/bad-shop && ! -e .secrets/passwords/bad-spark ]]
if compgen -G '.secrets/clients/negative-*' >/dev/null; then exit 1; fi
[[ $(wc -l < .secrets/kafka/main-scram-bootstrap) == 8 ]]
[[ $(wc -l < .secrets/kafka/secondary-scram-bootstrap) == 5 ]]
for broker in kafka-main-1 kafka-main-2 kafka-main-3 kafka-secondary; do
  cert=".secrets/tls/cert-$broker.pem"
  openssl verify -CAfile .secrets/tls/ca.crt -purpose sslclient "$cert"
  openssl verify -CAfile .secrets/tls/ca.crt -purpose sslserver -verify_hostname "$broker" "$cert"
  openssl x509 -in "$cert" -noout -ext subjectAltName | grep -F "DNS:$broker, DNS:localhost, IP Address:127.0.0.1" >/dev/null
done

sha256sum .env .secrets/postgres_password .secrets/*/* > before
bash scripts/prepare-secrets.sh
sha256sum --check --quiet before
echo "PASS local Kafka secrets and repeat preparation"
