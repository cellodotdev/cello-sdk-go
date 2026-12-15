#!/usr/bin/env bash
# The core module must stay standard-library only (docs/adr/0001-stdlib-only-core.md).
set -euo pipefail

cd "$(dirname "$0")/.."

if grep -q '^require' go.mod; then
  echo "deps-check: go.mod has a require directive; the core module takes no dependencies" >&2
  exit 1
fi

foreign=$(go list -deps -f '{{if not .Standard}}{{.ImportPath}}{{end}}' ./... | grep -v '^github.com/cellodotdev/cello-sdk-go' || true)
if [ -n "$foreign" ]; then
  echo "deps-check: the core module imports packages outside the standard library:" >&2
  echo "$foreign" >&2
  exit 1
fi
