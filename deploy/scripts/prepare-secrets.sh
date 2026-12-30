#!/usr/bin/env bash
set -euo pipefail
export MSYS_NO_PATHCONV=1
trap 'echo "prepare-secrets.sh failed at line $LINENO" >&2' ERR

deploy_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
secrets_dir="$deploy_dir/.secrets"

if [[ ! -f "$deploy_dir/.env" ]]; then
  cp "$deploy_dir/.env.example" "$deploy_dir/.env"
fi

umask 077
mkdir -p "$secrets_dir/tls" "$secrets_dir/passwords" "$secrets_dir/clients" "$secrets_dir/kafka"
cd "$secrets_dir"
# Only the owner can traverse .secrets. Containers mount individual files or clients/.
chmod 700 .
chmod 755 clients

create_password() {
  local file="$1"
  if [[ ! -s "$file" ]]; then
    openssl rand -hex 32 | tr -d '\r\n' > "$file"
  fi
  chmod 644 "$file"
}

write_bootstrap() {
  local file="kafka/$1-scram-bootstrap" user salt_hex salt_b64 salted_b64
  shift
  if [[ ! -s "$file" ]]; then
    for user in "$@"; do
      salt_hex="$(openssl rand -hex 16 | tr -d '\r\n')"
      salt_b64="$(printf '%s' "$salt_hex" | xxd -r -p | openssl base64 -A)"
      salted_b64="$(openssl kdf -binary -keylen 64 -kdfopt digest:SHA512 \
        -kdfopt "pass:$(cat "passwords/$user")" -kdfopt "hexsalt:$salt_hex" \
        -kdfopt iter:4096 PBKDF2 | openssl base64 -A)"
      printf 'SCRAM-SHA-512=[name=%s,iterations=4096,salt="%s",saltedpassword="%s"]\n' \
        "$user" "$salt_b64" "$salted_b64"
    done > "$file.tmp"
    mv "$file.tmp" "$file"
  fi
  chmod 644 "$file"
}

create_password postgres_password
create_password tls/keystore_password

keystore_password="$(cat tls/keystore_password)"

ca_created=0
if [[ ! -s tls/ca.key || ! -s tls/ca.crt ]]; then
  openssl req -x509 -newkey rsa:2048 -nodes -days 3650 \
    -subj /CN=fsp-final-local-ca -addext basicConstraints=critical,CA:TRUE \
    -addext keyUsage=critical,keyCertSign,cRLSign \
    -keyout tls/ca.key -out tls/ca.crt 2>/dev/null
  ca_created=1
fi
chmod 600 tls/ca.key
chmod 644 tls/ca.crt

for broker in kafka-main-1 kafka-main-2 kafka-main-3 kafka-secondary; do
  p12="tls/keystore-$broker.p12"
  if [[ ! -s "$p12" || "$ca_created" -eq 1 ]]; then
    openssl req -newkey rsa:2048 -nodes -subj "/CN=$broker" \
      -keyout "tls/key-$broker.pem" -out "tls/$broker.csr" 2>/dev/null
    cat > "tls/$broker.ext" <<EOF
subjectAltName=DNS:$broker,DNS:localhost,IP:127.0.0.1
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth,clientAuth
EOF
    openssl x509 -req -in "tls/$broker.csr" \
      -CA tls/ca.crt -CAkey tls/ca.key \
      -set_serial "0x$(openssl rand -hex 16)" -days 825 \
      -extfile "tls/$broker.ext" -out "tls/cert-$broker.pem" 2>/dev/null
    openssl pkcs12 -export -name "$broker" \
      -inkey "tls/key-$broker.pem" -in "tls/cert-$broker.pem" \
      -out "$p12" -passout "pass:$keystore_password" 2>/dev/null
    rm -f "tls/key-$broker.pem" "tls/$broker.csr" "tls/$broker.ext"
  fi
  chmod 644 "$p12"
done

for user in admin broker shop client banlist filter storage-products storage-recommendations mirror spark; do
  create_password "passwords/$user"
  password="$(cat "passwords/$user")"
  cat > "clients/$user.properties" <<EOF
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="$user" password="$password";
ssl.truststore.location=/run/secrets/kafka_truststore
ssl.truststore.type=PEM
ssl.endpoint.identification.algorithm=https
request.timeout.ms=12000
EOF
  chmod 644 "clients/$user.properties"
done

write_bootstrap main admin broker shop client banlist filter storage-products mirror
write_bootstrap secondary admin broker storage-recommendations mirror spark
