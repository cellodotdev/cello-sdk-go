# 0001. Standard-library-only core

- Status: Accepted
- Date: 2026-12-06

## Context

The SDK is imported by Go services that already carry their own dependency graphs. Every third-party module in the SDK's `go.mod` becomes a constraint on all of them, and a supply-chain surface in every worker image.

The worker protocol is defined by cello's `docs/protocol/worker-v1.md`. The SDK implements it and does not redefine it.

## Decision

- The root module `github.com/cellodotdev/cello-sdk-go` has no `require` directive. `scripts/deps-check.sh` and the depguard rule `core` enforce it in `make check`.
- Code that needs a third-party module lives in a nested module with its own `go.mod` (`contrib/*`, `test/crd`). Each such module is introduced by its own ADR and has its own depguard rule.
- Protocol behaviour follows `worker-v1.md` and `orchestrator-v1.openapi.yaml` in the cello repository; when the SDK and the document disagree, the document wins.

## Consequences

- Importing `worker`, `pipeline` or `client` adds no module to the consumer's `go.sum`.
- The SDK ships its own YAML writer for the fixed manifest shape instead of a YAML library.
- Integrations (Prometheus, OpenTelemetry) are separate modules that are tagged and versioned separately.
