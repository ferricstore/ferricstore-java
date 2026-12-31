#!/usr/bin/env bash
set -euo pipefail

repo_dir="$(cd "$(dirname "$0")/.." && pwd)"
cd "$repo_dir"

binary="$("$repo_dir/scripts/ensure-ferricstore2.sh")"
work_dir="$(mktemp -d /tmp/ferricstore-java-http-integration.XXXXXX)"
tls_dir="$work_dir/tls"
mkdir -p "$tls_dir"
username="sdk-http"
password="sdk-http-secret"
denied_username="sdk-http-denied"
denied_password="sdk-http-denied-secret"
integration_tests="${FERRICSTORE_INTEGRATION_TESTS:-FerricStoreIntegrationTest,FerricStoreRewindReasonIntegrationTest,FerricStoreFlowArgumentsIntegrationTest,FerricStoreConcurrencyIntegrationTest,DurableStepRecoveryIntegrationTest,BigPayloadIntegrationTest,ClaimPreferenceIntegrationTest,FlowReleaseIntegrationTest,TemporaryLoginIntegrationTest,WorkerHeartbeatIntegrationTest,FlowArchiveIntegrationTest,WorkerIntegrationTest}"
server_pid=""

cleanup() {
  status=$?
  if [ "$status" -ne 0 ] && [ -f "$work_dir/stderr.log" ]; then
    cat "$work_dir/stderr.log" >&2 || true
  fi
  if [ -n "$server_pid" ]; then
    kill "$server_pid" >/dev/null 2>&1 || true
    wait "$server_pid" >/dev/null 2>&1 || true
  fi
  case "$work_dir" in
    /tmp/ferricstore-java-http-integration.*) rm -rf "$work_dir" ;;
  esac
}
trap cleanup EXIT

for command in openssl curl grep sed mvn; do
  command -v "$command" >/dev/null || {
    echo "$command is required" >&2
    exit 1
  }
done

openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj "/CN=FerricStore SDK Test CA" -keyout "$tls_dir/ca.key" -out "$tls_dir/ca.pem" >/dev/null 2>&1
openssl req -newkey rsa:2048 -nodes -subj "/CN=localhost" -keyout "$tls_dir/server.key" -out "$tls_dir/server.csr" >/dev/null 2>&1
printf '%s\n' "subjectAltName=DNS:localhost,IP:127.0.0.1" "extendedKeyUsage=serverAuth" >"$tls_dir/extensions.cnf"
openssl x509 -req -in "$tls_dir/server.csr" -CA "$tls_dir/ca.pem" -CAkey "$tls_dir/ca.key" -CAcreateserial -days 1 -out "$tls_dir/server.pem" -extfile "$tls_dir/extensions.cnf" >/dev/null 2>&1
chmod 700 "$tls_dir"
chmod 600 "$tls_dir/ca.key" "$tls_dir/server.key"
chmod 644 "$tls_dir/ca.pem" "$tls_dir/server.pem"
rm -f "$tls_dir/ca.key" "$tls_dir/ca.srl" "$tls_dir/server.csr" "$tls_dir/extensions.cnf"

"$binary" \
  --data-dir "$work_dir/data" \
  --host 127.0.0.1 \
  --port 0 \
  --client-clock true \
  --http-enabled true \
  --http-bind 127.0.0.1 \
  --http-port 0 \
  --http-tls-enabled true \
  --http-tls-cert-file "$tls_dir/server.pem" \
  --http-tls-key-file "$tls_dir/server.key" \
  --http-auth-cache-enabled true \
  --http-auth-cache-ttl-ms 300000 \
  --http-auth-cache-max-entries 10000 \
  --http-max-body-bytes 4194304 \
  >"$work_dir/stdout.log" 2>"$work_dir/stderr.log" &
server_pid=$!

port=""
for _ in {1..120}; do
  if ! kill -0 "$server_pid" >/dev/null 2>&1; then
    echo "ferricstore2 exited before becoming ready" >&2
    exit 1
  fi
  if grep -q '^READY ' "$work_dir/stdout.log" 2>/dev/null; then
    port="$(sed -n 's/^READY .*http_port=\([0-9]*\).*/\1/p' "$work_dir/stdout.log" | head -n 1)"
    break
  fi
  sleep 0.1
done
[ -n "$port" ] || {
  echo "ferricstore2 HTTPS listener did not report http_port" >&2
  exit 1
}

ready=false
for _ in {1..120}; do
  if curl --silent --show-error --fail --cacert "$tls_dir/ca.pem" "https://127.0.0.1:$port/health" >/dev/null 2>&1; then
    ready=true
    break
  fi
  sleep 0.1
done
[ "$ready" = true ] || {
  echo "ferricstore2 HTTPS listener did not become ready" >&2
  exit 1
}

curl --silent --show-error --fail --cacert "$tls_dir/ca.pem" -u default: \
  "https://127.0.0.1:$port/v1/commands" \
  -H 'content-type: application/json' \
  -d '{"commands":[["ACL","SETUSER","sdk-http","on",">sdk-http-secret","+@all","~*"],["ACL","SETUSER","sdk-http-denied","on",">sdk-http-denied-secret","-@all","+ping","~*"]]}' \
  >/dev/null

body='{"commands":[["PING"]]}'
unauthenticated="$(curl --silent --show-error --output /dev/null --write-out '%{http_code}' --cacert "$tls_dir/ca.pem" -H 'content-type: application/json' --data "$body" "https://127.0.0.1:$port/v1/commands")"
[ "$unauthenticated" = 401 ] || {
  echo "unauthenticated HTTP request returned $unauthenticated, expected 401" >&2
  exit 1
}
denied_response="$(curl --silent --show-error --cacert "$tls_dir/ca.pem" --user "$denied_username:$denied_password" -H 'content-type: application/json' --data '{"commands":[["FLOW.CREATE","sdk:http:acl","TYPE","sdk_http_acl","STATE","queued"]]}' "https://127.0.0.1:$port/v1/commands")"
printf '%s' "$denied_response" | grep -Eq '"status"[[:space:]]*:[[:space:]]*"error"' || {
  echo "ACL authorization probe unexpectedly allowed FLOW.CREATE" >&2
  exit 1
}
printf '%s' "$denied_response" | grep -Eq '"code"[[:space:]]*:[[:space:]]*"noperm"' || {
  echo "ACL authorization probe did not return noperm: $denied_response" >&2
  exit 1
}
authenticated="$(curl --silent --show-error --output /dev/null --write-out '%{http_code}' --cacert "$tls_dir/ca.pem" --user "$username:$password" -H 'content-type: application/json' --data "$body" "https://127.0.0.1:$port/v1/commands")"
[ "$authenticated" = 200 ] || {
  echo "authenticated HTTP request returned $authenticated, expected 200" >&2
  exit 1
}

format="${FERRICSTORE_HTTP_FORMAT:-json}"
case "$format" in
  json|msgpack) ;;
  *)
    echo "FERRICSTORE_HTTP_FORMAT must be json or msgpack" >&2
    exit 1
    ;;
esac
version="${FERRICSTORE_HTTP_VERSION:-h1}"
case "$version" in
  h1) ;;
  *)
    echo "FERRICSTORE_HTTP_VERSION must be h1 (ferricstore2 serves HTTP/1.1)" >&2
    exit 1
    ;;
esac
echo "Running authenticated TLS HTTP/1.1 integration tests with $format" >&2
env \
  FERRICSTORE_INTEGRATION=1 \
  FERRICSTORE_URL="https://127.0.0.1:$port" \
  FERRICSTORE_USERNAME="$username" \
  FERRICSTORE_PASSWORD="$password" \
  FERRICSTORE_CA_FILE="$tls_dir/ca.pem" \
  FERRICSTORE_HTTP_FORMAT="$format" \
  FERRICSTORE_HTTP_VERSION="$version" \
  mvn -B -pl ferricstore-java -am \
    -Dtest="$integration_tests" test
