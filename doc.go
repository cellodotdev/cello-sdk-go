// Package cello is the Go SDK for Cello, the Kubernetes pipeline orchestrator.
//
// The SDK has three areas, each in its own package:
//
//   - worker (with worker/workertest): the runtime for processes that handle tasks.
//   - pipeline: Pipeline manifests declared in Go code and written as YAML.
//   - client: a client for the orchestrator HTTP API.
//
// This package holds what they share: the error type of the orchestrator API
// and credentials. The worker runtime speaks worker protocol versions 1.0 and 1.1
// (docs/protocol/worker-v1.md in the cello repository). The core module imports
// only the standard library.
package cello
