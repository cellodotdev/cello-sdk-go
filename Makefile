# Make tools resolvable without shell activation of mise.
MISE_PATH := $(shell mise bin-paths 2>/dev/null | paste -sd: -)
export PATH := $(if $(MISE_PATH),$(MISE_PATH):)$(PATH)

# GNU make 3.81 (macOS /usr/bin/make) execs shell-metachar-free recipe lines directly,
# searching the PATH it started with, not the one exported above. `env` does the lookup
# with the exported PATH, so mise tools win over rbenv/nvm shims of the same name.
EXEC := env

# Go modules of this repository that make lint, test and build visit.
MODULES := . contrib/celloprom contrib/cellootel

# test/crd is linted here but tested only by test-crd: its tests need envtest binaries,
# which make test must not require.
LINT_MODULES := $(MODULES) test/crd

# envtest runs the Pipeline CRD tests against a real API server (test-crd only).
ENVTEST_VERSION := v0.25.3
ENVTEST_K8S_VERSION := 1.37.0
SETUP_ENVTEST := $(EXEC) go run sigs.k8s.io/controller-runtime/tools/setup-envtest@$(ENVTEST_VERSION)

.DEFAULT_GOAL := help

.PHONY: help check lint test test-crd build deps-check fmt conformance conformance-negative pin-cello

help: ## Show this help
	@grep -hE '^[a-zA-Z_-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "} {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'

check: lint test build deps-check ## Lint, test and build everything

lint: ## Lint the Go code of every module
	@for m in $(LINT_MODULES); do (cd $$m && $(EXEC) golangci-lint run --config $(CURDIR)/.golangci.yml ./...) || exit 1; done

test: ## Run the tests of every module with the race detector
	@for m in $(MODULES); do (cd $$m && $(EXEC) go test -race ./...) || exit 1; done

test-crd: ## Run the envtest suite of test/crd against the pinned Pipeline CRD
	cd test/crd && KUBEBUILDER_ASSETS="$$($(SETUP_ENVTEST) use $(ENVTEST_K8S_VERSION) --bin-dir $(CURDIR)/.build/envtest -p path)" $(EXEC) go test -race ./...

build: ## Build every module
	@for m in $(MODULES); do (cd $$m && $(EXEC) go build ./...) || exit 1; done

deps-check: ## Fail when the core module imports anything outside the standard library
	scripts/deps-check.sh

fmt: ## Format the Go code
	$(EXEC) golangci-lint fmt --config $(CURDIR)/.golangci.yml

conformance: ## Run cello's conformance suite against the SDK worker (CELLO_SRC=<checkout> builds cello locally)
	scripts/conformance.sh reference

conformance-negative: ## Check that workers without heartbeats and with malformed results fail their scenarios
	scripts/conformance.sh negative

pin-cello: ## Pin the cello version: make pin-cello version=<tag> src=<checkout at that tag>
	scripts/pin-cello.sh $(version) $(src)
