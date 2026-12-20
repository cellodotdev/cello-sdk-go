# AGENTS.md

Single source of agent rules for this repo. Humans: see `README.md`.

## Project

`cello-sdk-go` is the Go SDK for Cello (`github.com/cellodotdev/cello`): a worker runtime, pipeline manifests declared in Go, and an orchestrator client.
Protocol behaviour is defined by cello's `docs/protocol/worker-v1.md` and `docs/protocol/orchestrator-v1.openapi.yaml`; the SDK follows those documents and does not redefine them.

## Repo map

```
doc.go errors.go credentials.go   package cello: error type and credentials shared by all packages
internal/httpapi/                 HTTP transport shared by worker and client
worker/                           worker runtime; worker/workertest is the in-memory orchestrator and handler test kit
pipeline/                         Pipeline types, validation and YAML manifest generation
client/                           orchestrator API client
examples/                         hello (worker), pipelines (manifest generator)
conformance/worker/               worker image for cello's protocol conformance runner
contrib/celloprom/                nested module: Prometheus metrics adapter
contrib/cellootel/                nested module: OpenTelemetry interceptor
test/crd/                         nested module: envtest validation of generated manifests
test/contract/                    OpenAPI documents pinned from cello, compared with client operations
docs/adr/                         architecture decision records
scripts/                          deps-check.sh, conformance.sh, pin-cello.sh
cello.version                     cello image tag the conformance job and CRD copy are pinned to
```

## Commands

`make check | lint | test | build | deps-check | fmt | test-crd | conformance | conformance-negative | pin-cello version=<tag> src=<checkout>`

Run `make check` before declaring work done; it must pass.

## Hard guardrails

MUST / NEVER. Violations are bugs.

- **Core dependencies:** the root module imports only the standard library and has no `require` directive. Third-party code lives in nested modules, each with an ADR in `docs/adr/` and its own depguard rule in `.golangci.yml`.
- **Protocol:** follow cello's `worker-v1.md`. Features negotiated at registration gate what the worker sends.
- **Secrets:** a credential is never logged, printed or put in an error message.
- **Packages:** NEVER create packages named `util`, `common`, `helpers`, `shared`, `misc`.
- **Generated files:** `go.sum` files are changed only by `go mod tidy`; `test/crd/testdata/*.yaml` and `test/contract/testdata/*.yaml` only by `scripts/pin-cello.sh`.

## Readability & change hygiene

- Small PRs, one concern each; one commit per issue in an epic.
- Functions do one thing; early returns; no nested ternaries.
- Comments explain why, not what.
- Delete dead code; never comment it out.
- No TODOs without an issue link.
- Update `README.md` when commands or layout change; record decisions as ADRs (copy `docs/adr/0000-template.md`).

## Conventions quick reference

- `context.Context` first parameter; wrap errors `fmt.Errorf("<pkg>: <op>: %w", err)` and check with `errors.Is/As`.
- `log/slog` only (no `fmt.Println`, no `log`), snake_case keys.
- No package-level mutable state; constructor injection.
- Table-driven tests with stdlib `testing`/`httptest`; runtime tests run inside `testing/synctest` against `worker/workertest`.
