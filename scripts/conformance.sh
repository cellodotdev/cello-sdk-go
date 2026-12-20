#!/usr/bin/env bash
# Runs cello's protocol conformance suite against the worker in conformance/worker.
#   conformance.sh reference   the worker must pass every scenario
#   conformance.sh negative    faulty workers must fail the scenario that covers the fault: one that never
#                              heartbeats fails heartbeat, one that sends malformed results fails result
# The cello version comes from cello.version. By default the orchestrator and runner images are
# pulled from ghcr.io. With CELLO_SRC set to a cello checkout at that version
# they are built from it instead.
set -euo pipefail
cd "$(dirname "$0")/.."

mode="${1:-}"
case "$mode" in
reference | negative) ;;
*)
  echo "usage: scripts/conformance.sh <reference|negative>" >&2
  exit 2
  ;;
esac

TAG=$(tr -d '[:space:]' < cello.version)
ORCHESTRATOR="ghcr.io/cellodotdev/cello-orchestrator:$TAG"
RUNNER="ghcr.io/cellodotdev/cello-conformance:$TAG"
WORKER=cello-sdk-go-conformance-worker:local

mkdir -p .build/conformance
report=".build/conformance/$mode.txt"

# fail <message>: writes the reason where the CI artifact picks it up, and exits.
fail() {
  echo "conformance ($mode): $1" | tee "$report" >&2
  exit 1
}

if [ -n "${CELLO_SRC:-}" ]; then
  scripts/pin-cello.sh --check "$TAG" "$CELLO_SRC" || fail "the checkout $CELLO_SRC is not at $TAG, or the pinned files differ from it"
  docker build -q -f "$CELLO_SRC/docker/orchestrator.Dockerfile" -t "$ORCHESTRATOR" "$CELLO_SRC" || fail "cannot build the orchestrator image from $CELLO_SRC"
  docker build -q -f "$CELLO_SRC/docker/conformance.Dockerfile" -t "$RUNNER" "$CELLO_SRC" || fail "cannot build the runner image from $CELLO_SRC"
else
  docker pull -q "$ORCHESTRATOR" || fail "cannot pull $ORCHESTRATOR"
  docker pull -q "$RUNNER" || fail "cannot pull $RUNNER"
fi
docker build -q -f conformance/worker/Dockerfile -t "$WORKER" .

# run_runner <report> [runner flags...]: runs the runner and leaves its exit code in $status. The
# exit code is the result; it is kept while tee still writes the report.
run_runner() {
  local out=$1
  shift
  set +e
  docker run --rm -v /var/run/docker.sock:/var/run/docker.sock "$RUNNER" \
    --orchestrator-image "$ORCHESTRATOR" --worker-image "$WORKER" "$@" | tee "$out"
  status=${PIPESTATUS[0]}
  set -e
}

if [ "$mode" = reference ]; then
  run_runner "$report"
  if [ "$status" -ne 0 ]; then
    echo "conformance (reference): the runner exited $status; see $report" >&2
    exit 1
  fi
  echo "conformance (reference): ok"
  exit 0
fi

# negative_check <fault> <scenario>: a worker with the fault must fail the scenario.
negative_check() {
  local fault=$1 scenario=$2
  local out=".build/conformance/negative-$fault.txt"
  run_runner "$out" --worker-env "CONFORMANCE_FAULT=$fault" --scenario "$scenario"
  if [ "$status" -eq 0 ] || ! grep -q "^FAIL $scenario:" "$out"; then
    echo "conformance (negative): a worker with the $fault fault must fail the $scenario scenario (runner exit $status); see $out" >&2
    exit 1
  fi
  echo "conformance (negative): $fault fails $scenario"
}

negative_check no-heartbeat heartbeat
negative_check bad-result result
echo "conformance (negative): ok"
