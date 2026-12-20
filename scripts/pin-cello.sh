#!/usr/bin/env bash
# Pins the cello version the SDK is tested against: writes cello.version and refreshes
# the Pipeline CRD that test/crd validates against and the two OpenAPI documents that
# client/contract_test.go compares the client with. The checkout must be at the tag,
# so the pin always names exactly the code whose files get copied.
# With --check it verifies that the checkout is at the tag and that the pinned files are
# byte copies of the checkout's, which is what conformance.sh does before it builds
# cello from a local checkout.
# Usage: scripts/pin-cello.sh [--check] <tag> <cello checkout>
set -euo pipefail

check_only=false
if [ "${1:-}" = "--check" ]; then
  check_only=true
  shift
fi
if [ "$#" -ne 2 ]; then
  echo "usage: scripts/pin-cello.sh [--check] <tag> <cello checkout>" >&2
  exit 2
fi
tag=$1
src=$2
root=$(cd "$(dirname "$0")/.." && pwd)

if [[ "$tag" =~ ^sha-([0-9a-f]{7})$ ]]; then
  want=${BASH_REMATCH[1]}
  have=$(git -C "$src" rev-parse --short=7 HEAD)
  if [ "$have" != "$want" ]; then
    echo "pin-cello: checkout $src is at $have, not $want" >&2
    exit 1
  fi
elif [[ "$tag" =~ ^v?[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]]; then
  want=${tag#v}
  have=$(git -C "$src" describe --tags --exact-match 2>/dev/null || true)
  have=${have#v}
  if [ "$have" != "$want" ]; then
    echo "pin-cello: checkout $src is at tag '${have:-none}', not $tag" >&2
    exit 1
  fi
else
  echo "pin-cello: tag must be sha-<7 hex digits> or a semver, got '$tag'" >&2
  exit 2
fi

crd_src="$src/deploy/k8s/crds/cello.dev_pipelines.yaml"
crd_pin="$root/test/crd/testdata/cello.dev_pipelines.yaml"
orchestrator_src="$src/docs/protocol/orchestrator-v1.openapi.yaml"
orchestrator_pin="$root/test/contract/testdata/orchestrator-v1.openapi.yaml"
worker_src="$src/docs/protocol/worker-v1.openapi.yaml"
worker_pin="$root/test/contract/testdata/worker-v1.openapi.yaml"

if $check_only; then
  for pair in "$crd_pin:$crd_src" "$orchestrator_pin:$orchestrator_src" "$worker_pin:$worker_src"; do
    pinned=${pair%%:*}
    source=${pair#*:}
    if ! cmp -s "$pinned" "$source"; then
      echo "pin-cello: $pinned differs from $source" >&2
      exit 1
    fi
  done
  exit 0
fi

for source in "$crd_src" "$orchestrator_src" "$worker_src"; do
  if [ ! -f "$source" ]; then
    echo "pin-cello: $source does not exist; is $src a cello checkout?" >&2
    exit 1
  fi
done

printf '%s\n' "${tag#v}" > "$root/cello.version"
mkdir -p "$root/test/contract/testdata"
cp "$crd_src" "$crd_pin"
cp "$orchestrator_src" "$orchestrator_pin"
cp "$worker_src" "$worker_pin"
echo "pinned cello $tag"
