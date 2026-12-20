# 0005. Pipeline manifests are declared in Go and checked against the pinned CRD

- Status: Accepted
- Date: 2026-12-06

## Context

Cello runs pipelines declared as `Pipeline` custom resources (`cello.dev/v1alpha1`). Go services want to declare them next to the code that owns them, with the same schedule, concurrency and worker counts, and to generate the manifests for GitOps. The declaration must not drift from what the orchestrator accepts.

## Decision

- The `pipeline` package declares pipelines as plain struct literals that mirror the CRD: `Pipeline`, `Stage`, `Worker`, `Replicas`, `Retry`, `Backoff`, `RateLimit`, `RateLimitPause`, `HistoryLimit`. Each field maps to one manifest path; the mapping is in the "Pipelines" section of `README.md`. Plain structs were chosen over a fluent builder because they map one to one to manifest fields and have nothing to keep in sync.
- The core/v1 types of the stage `worker` block (`ResourceRequirements`, `Toleration`, `PodSecurityContext`, `SecurityContext` and what they contain) are hand-written mirrors of the pinned CRD schema, as ADR 0001 requires of a stdlib-only core, not imports of `k8s.io/api`. Quantities are strings, and a scalar that may be false or 0 is a pointer so that the value is written. A CRD bump that changes these schemas is a change to these types.
- `Validate` checks the CRD's schema markers and CEL rules in Go, plus Kubernetes' rules for label and annotation keys and label values, and reports every violation, so a bad pipeline fails before anything is written.
- Manifests are rendered by a small built-in YAML writer for the fixed manifest shape. The core module must stay stdlib-only (ADR 0001), so no YAML library is used. Every string is a double-quoted JSON string literal, which is valid YAML and keeps values such as `yes` or strings with newlines from changing meaning. Strings that are not valid UTF-8 are rejected, and the characters that YAML and terminals render invisibly are escaped.
- Cron expressions are parsed by the SDK against the bounds of robfig/cron's standard parser, which cello uses (`cron.ParseStandard`). The `?` wildcard is accepted in every field because that parser accepts it. Descriptors such as `@hourly` and time zone prefixes (`TZ=`, `CRON_TZ=`) are rejected: the SDK emits plain UTC expressions only.
- The CRD's schema and CEL rules are checked by a real API server in the nested module `test/crd` (ADR 0001 allows nested modules for third-party code). `test/crd` starts envtest with the pinned CRD and creates each generated manifest with a dry run and strict field validation. The pinned CRD includes the stage `worker` block, so the test checks it like every other field.
- The pinned CRD is `test/crd/testdata/cello.dev_pipelines.yaml`, a byte copy of cello's CRD at the version in `cello.version`. `scripts/pin-cello.sh <tag> <checkout>` verifies that the checkout is at the tag, writes `cello.version` and copies the CRD. The tag is a cello release version.
- `make test-crd` installs envtest binaries and needs them; `make test` does not, so the default check stays free of them.

## Consequences

- A pipeline the SDK generates is accepted by the pinned CRD, and the test fails when a SDK change or a CRD bump breaks that.
- The pinned CRD includes the `worker` block, so manifests that set it are accepted by clusters running that CRD version.
- The cron validator duplicates a small part of robfig/cron's grammar. The CRD only requires a non-empty schedule, so the envtest does not check it; a table test covers the grammar, and a change in cello's parser has to be copied over by hand when the pin moves.
- Upgrading cello is one command plus a test run, and a CRD change that rejects existing SDK output surfaces in `make test-crd`.
