#!/usr/bin/env bash
set -euo pipefail

repo_dir="$(cd "$(dirname "$0")/.." && pwd)"
cd "$repo_dir"

binary="$("$repo_dir/scripts/ensure-ferricstore2.sh")"
host="${FERRICSTORE_HOST:-127.0.0.1}"
port="${FERRICSTORE_PORT:-6388}"
modules="${FERRICSTORE_INTEGRATION_MODULES:-ferricstore-java,ferricstore-examples}"
integration_tests="${FERRICSTORE_INTEGRATION_TESTS:-FerricStoreIntegrationTest,FerricStoreRewindReasonIntegrationTest,FerricStoreFlowArgumentsIntegrationTest,FerricStoreConcurrencyIntegrationTest,DurableStepRecoveryIntegrationTest,BigPayloadIntegrationTest,ClaimPreferenceIntegrationTest,FlowPushAndCompactCodecsIntegrationTest,FlowReleaseIntegrationTest,TemporaryLoginIntegrationTest,WorkerHeartbeatIntegrationTest,FlowArchiveIntegrationTest,WorkerIntegrationTest,FanoutExampleIntegrationTest,LargePayloadsExampleIntegrationTest,DocumentationProgramsTest}"
work_dir="$(mktemp -d /tmp/ferricstore-java-native-integration.XXXXXX)"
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
    /tmp/ferricstore-java-native-integration.*) rm -rf "$work_dir" ;;
  esac
}
trap cleanup EXIT

for command in grep sed mvn; do
  command -v "$command" >/dev/null || {
    echo "$command is required" >&2
    exit 1
  }
done

"$binary" \
  --data-dir "$work_dir/data" \
  --host "$host" \
  --port "$port" \
  --client-clock true \
  >"$work_dir/stdout.log" 2>"$work_dir/stderr.log" &
server_pid=$!

ready=false
for _ in {1..120}; do
  if ! kill -0 "$server_pid" >/dev/null 2>&1; then
    echo "ferricstore2 exited before becoming ready" >&2
    exit 1
  fi
  if grep -q '^READY ' "$work_dir/stdout.log" 2>/dev/null; then
    ready=true
    break
  fi
  sleep 0.1
done
[ "$ready" = true ] || {
  echo "ferricstore2 did not become ready at ${host}:${port}" >&2
  exit 1
}

bound_port="$(sed -n 's/^READY port=\([0-9]*\).*/\1/p' "$work_dir/stdout.log" | head -n 1)"
if [ -n "$bound_port" ]; then
  port="$bound_port"
fi

echo "Running native TCP integration tests against ferricstore2 at ferric://${host}:${port}" >&2
env \
  FERRICSTORE_INTEGRATION=1 \
  FERRICSTORE_URL="ferric://${host}:${port}" \
  FERRICSTORE_BINARY="$binary" \
  mvn -B -pl "$modules" -am \
    -Dtest="$integration_tests" \
    -Dsurefire.failIfNoSpecifiedTests=false test
