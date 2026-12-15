package pipeline

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// examplePipeline mirrors examples/pipelines so the golden file is the example's
// output; package main cannot be imported here.
func examplePipeline() Pipeline {
	return Pipeline{
		Name:              "product-discovery",
		Namespace:         "default",
		Schedule:          "*/15 * * * *",
		ConcurrencyPolicy: Forbid,
		RunTimeout:        30 * time.Minute,
		Stages: []Stage{
			{
				Name:    "discover",
				Image:   "ghcr.io/cellodotdev/product-discovery:0.1.0",
				Command: []string{"/app/discover"},
				Timeout: 5 * time.Minute,
			},
			{
				Name:      "enrich",
				Image:     "ghcr.io/cellodotdev/product-discovery:0.1.0",
				Command:   []string{"/app/enrich"},
				FanOut:    PerItem,
				BatchSize: 50,
				Retry: &Retry{
					MaxAttempts: 3,
					Backoff:     &Backoff{Type: Exponential, Initial: 10 * time.Second, Max: 2 * time.Minute},
				},
				Timeout: 10 * time.Minute,
				Worker:  &Worker{Replicas: Replicas{Min: 1, Max: 5}, Capacity: 4},
			},
		},
	}
}

func TestMarshalMatchesGolden(t *testing.T) {
	want, err := os.ReadFile(filepath.Join("testdata", "example.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	got, err := Marshal(examplePipeline())
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("Marshal output differs from testdata/example.yaml:\n%s", got)
	}
}

func TestMarshalOmitsUnsetOptionalFields(t *testing.T) {
	out, err := Marshal(validBase())
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	text := string(out)
	for _, absent := range []string{"labels:", "annotations:", "schedule:", "suspend:", "historyLimit:", "runTimeout:", "worker:", "retry:", "imagePullSecrets:", "env:", "envFrom:"} {
		if strings.Contains(text, absent) {
			t.Errorf("output contains %q for an unset field:\n%s", absent, text)
		}
	}
}

func TestMarshalWorkerImagePullSecrets(t *testing.T) {
	p := validBase()
	p.Stages[0].Worker = &Worker{Replicas: Replicas{Min: 1, Max: 2}, ImagePullSecrets: []string{"ghcr", "registry.example.com"}}
	out, err := Marshal(p)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	want := "      worker:\n" +
		"        replicas:\n" +
		"          min: 1\n" +
		"          max: 2\n" +
		"        imagePullSecrets:\n" +
		"          - name: \"ghcr\"\n" +
		"          - name: \"registry.example.com\"\n"
	if !strings.Contains(string(out), want) {
		t.Fatalf("output does not contain the worker block:\n%s", out)
	}
}

func TestMarshalWorkerEnv(t *testing.T) {
	p := validBase()
	p.Stages[0].Worker = &Worker{
		Replicas: Replicas{Min: 1, Max: 2},
		Env: []EnvVar{
			{Name: "LOG_LEVEL", Value: "debug"},
			{Name: "API_TOKEN", ValueFrom: &EnvVarSource{SecretKeyRef: &KeyRef{Name: "api", Key: "token", Optional: true}}},
			{Name: "POD_NAME", ValueFrom: &EnvVarSource{FieldRef: &FieldRef{FieldPath: "metadata.name"}}},
			{Name: "MEM_LIMIT_MI", ValueFrom: &EnvVarSource{ResourceFieldRef: &ResourceFieldRef{Resource: "limits.memory", Divisor: "1Mi"}}},
		},
		EnvFrom: []EnvFromSource{
			{SecretRef: &SourceRef{Name: "db"}},
			{Prefix: "CFG_", ConfigMapRef: &SourceRef{Name: "settings", Optional: true}},
		},
	}
	out, err := Marshal(p)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	want := "        env:\n" +
		"          - name: \"LOG_LEVEL\"\n" +
		"            value: \"debug\"\n" +
		"          - name: \"API_TOKEN\"\n" +
		"            valueFrom:\n" +
		"              secretKeyRef:\n" +
		"                name: \"api\"\n" +
		"                key: \"token\"\n" +
		"                optional: true\n" +
		"          - name: \"POD_NAME\"\n" +
		"            valueFrom:\n" +
		"              fieldRef:\n" +
		"                fieldPath: \"metadata.name\"\n" +
		"          - name: \"MEM_LIMIT_MI\"\n" +
		"            valueFrom:\n" +
		"              resourceFieldRef:\n" +
		"                resource: \"limits.memory\"\n" +
		"                divisor: \"1Mi\"\n" +
		"        envFrom:\n" +
		"          - secretRef:\n" +
		"              name: \"db\"\n" +
		"          - prefix: \"CFG_\"\n" +
		"            configMapRef:\n" +
		"              name: \"settings\"\n" +
		"              optional: true\n"
	if !strings.Contains(string(out), want) {
		t.Fatalf("output does not contain the env blocks:\n%s", out)
	}
}

func TestMarshalRejectsInvalidPipeline(t *testing.T) {
	p := validBase()
	p.Name = ""
	if _, err := Marshal(p); err == nil {
		t.Fatal("Marshal of an invalid pipeline succeeded")
	}
}

func TestWriteSeparatesDocuments(t *testing.T) {
	second := validBase()
	second.Name = "second"
	var buf bytes.Buffer
	if err := Write(&buf, validBase(), second); err != nil {
		t.Fatalf("Write: %v", err)
	}
	text := buf.String()
	if got := strings.Count(text, "\n---\n"); got != 1 {
		t.Fatalf("found %d separators, want 1:\n%s", got, text)
	}
	if !strings.Contains(text, `name: "second"`) {
		t.Fatalf("second document missing:\n%s", text)
	}
}

func TestWriteWritesNothingWhenAnyPipelineIsInvalid(t *testing.T) {
	bad := validBase()
	bad.Name = ""
	var buf bytes.Buffer
	if err := Write(&buf, validBase(), bad); err == nil {
		t.Fatal("Write succeeded with an invalid pipeline")
	}
	if buf.Len() != 0 {
		t.Fatalf("Write wrote %d bytes before failing", buf.Len())
	}
}

func TestWriteDirFileNames(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "nested", "out")
	plain := validBase()
	plain.Name = "plain"
	plain.Namespace = ""
	namespaced := validBase()
	if err := WriteDir(dir, plain, namespaced); err != nil {
		t.Fatalf("WriteDir: %v", err)
	}
	for _, name := range []string{"plain.yaml", "default.demo.yaml"} {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			t.Errorf("missing %s: %v", name, err)
		}
	}
}

func TestWriteDirRejectsDuplicateFileNames(t *testing.T) {
	dir := t.TempDir()
	if err := WriteDir(dir, validBase(), validBase()); err == nil || !strings.Contains(err.Error(), "default.demo.yaml") {
		t.Fatalf("WriteDir = %v, want an error naming default.demo.yaml", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("WriteDir wrote %d files before failing", len(entries))
	}
}

func TestMainExitCodes(t *testing.T) {
	bad := validBase()
	bad.Name = ""
	fileAsDir := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(fileAsDir, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name string
		args []string
		ps   []Pipeline
		want int
	}{
		{name: "print to stdout", args: nil, ps: []Pipeline{validBase()}, want: 0},
		{name: "write to directory", args: []string{"-o", t.TempDir()}, ps: []Pipeline{validBase()}, want: 0},
		{name: "help", args: []string{"-h"}, ps: []Pipeline{validBase()}, want: 0},
		{name: "unknown flag", args: []string{"-x"}, ps: []Pipeline{validBase()}, want: 2},
		{name: "positional argument", args: []string{"extra"}, ps: []Pipeline{validBase()}, want: 2},
		{name: "invalid pipeline", args: nil, ps: []Pipeline{bad}, want: 1},
		{name: "directory is a file", args: []string{"-o", fileAsDir}, ps: []Pipeline{validBase()}, want: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if got := Main(tc.args, &stdout, &stderr, tc.ps...); got != tc.want {
				t.Fatalf("Main(%q) = %d, want %d; stderr: %s", tc.args, got, tc.want, stderr.String())
			}
		})
	}
}
