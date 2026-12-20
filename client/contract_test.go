package client

import (
	"bufio"
	"os"
	"regexp"
	"strings"
	"testing"
)

// specOperation is an operation read from an OpenAPI document.
type specOperation struct{ id, method, path string }

var (
	pathLine      = regexp.MustCompile(`^  (/\S*):\s*$`)
	methodLine    = regexp.MustCompile(`^    (get|put|post|delete|patch):\s*$`)
	operationLine = regexp.MustCompile(`^      operationId: (\S+)\s*$`)
)

// readOperations scans the paths section of a pinned OpenAPI document. The documents are
// machine-written and regular, so a line scan stands in for a YAML parser, which the stdlib-only
// root module does not have (ADR 0001).
func readOperations(t *testing.T, file string) []specOperation {
	t.Helper()
	f, err := os.Open(file)
	if err != nil {
		t.Fatalf("open %s: %v (run scripts/pin-cello.sh)", file, err)
	}
	defer f.Close()

	var ops []specOperation
	var path, method string
	inPaths := false
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := sc.Text()
		switch {
		case line == "paths:":
			inPaths = true
		case strings.HasPrefix(line, "components:"):
			inPaths = false
		case !inPaths:
		case pathLine.MatchString(line):
			path, method = pathLine.FindStringSubmatch(line)[1], ""
		case methodLine.MatchString(line):
			method = methodLine.FindStringSubmatch(line)[1]
		case operationLine.MatchString(line):
			ops = append(ops, specOperation{id: operationLine.FindStringSubmatch(line)[1], method: strings.ToUpper(method), path: path})
		}
	}
	if err := sc.Err(); err != nil {
		t.Fatalf("read %s: %v", file, err)
	}
	return ops
}

// TestContract compares the operations table with the OpenAPI documents pinned from cello: the
// 13 operations of the orchestrator API and listWorkers of the worker API, which the client
// calls too.
func TestContract(t *testing.T) {
	const orchestratorOperations = 13
	orchestrator := readOperations(t, "../test/contract/testdata/orchestrator-v1.openapi.yaml")
	if len(orchestrator) != orchestratorOperations {
		t.Fatalf("orchestrator document has %d operations, want %d: update operations and this count together", len(orchestrator), orchestratorOperations)
	}
	var spec []specOperation
	spec = append(spec, orchestrator...)
	for _, op := range readOperations(t, "../test/contract/testdata/worker-v1.openapi.yaml") {
		if op.id == "listWorkers" {
			spec = append(spec, op)
		}
	}
	if len(spec) != orchestratorOperations+1 {
		t.Fatalf("found %d operations, want %d: listWorkers is missing from the worker document", len(spec), orchestratorOperations+1)
	}

	byID := make(map[string]operation, len(operations))
	for _, op := range operations {
		if _, dup := byID[op.id]; dup {
			t.Errorf("operations lists %s twice", op.id)
		}
		byID[op.id] = op
	}
	for _, want := range spec {
		got, ok := byID[want.id]
		if !ok {
			t.Errorf("operation %s %s %s is in the API but not in operations", want.id, want.method, want.path)
			continue
		}
		if got.method != want.method || got.path != want.path {
			t.Errorf("operation %s is %s %s in the client, %s %s in the API", want.id, got.method, got.path, want.method, want.path)
		}
		delete(byID, want.id)
	}
	for id := range byID {
		t.Errorf("operations has %s, which the API does not define", id)
	}
}
