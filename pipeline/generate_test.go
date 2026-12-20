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
				Worker:  &Worker{Replicas: &Replicas{Min: 1, Max: 5}, Capacity: 4},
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
	p.Stages[0].Worker = &Worker{Replicas: &Replicas{Min: 1, Max: 2}, ImagePullSecrets: []string{"ghcr", "registry.example.com"}}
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
		Replicas: &Replicas{Min: 1, Max: 2},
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

func TestMarshalJobWorker(t *testing.T) {
	p := validBase()
	p.Stages[0].MaxParallel = 2
	p.Stages[0].Worker = &Worker{Mode: Job, Capacity: 1, TerminationGracePeriodSeconds: new(int64(60))}
	out, err := Marshal(p)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	want := "      worker:\n" +
		"        mode: \"Job\"\n" +
		"        capacity: 1\n" +
		"        terminationGracePeriodSeconds: 60\n"
	if !strings.Contains(string(out), want) {
		t.Fatalf("output does not contain the job worker block:\n%s", out)
	}
	if strings.Contains(string(out), "replicas:") {
		t.Fatalf("a Job worker writes replicas:\n%s", out)
	}
}

func TestMarshalWorkerPodSettings(t *testing.T) {
	p := validBase()
	p.Stages[0].Worker = &Worker{
		Replicas:           &Replicas{Min: 1, Max: 2},
		Resources:          &ResourceRequirements{Limits: map[string]string{"memory": "1Gi", "cpu": "500m"}, Requests: map[string]string{"cpu": "250m"}, Claims: []ResourceClaim{{Name: "gpu"}}},
		ServiceAccountName: "worker",
		NodeSelector:       map[string]string{"disk": "ssd"},
		Tolerations:        []Toleration{{Key: "dedicated", Operator: "Equal", Value: "cello", Effect: "NoExecute", TolerationSeconds: new(int64(0))}},
		PodLabels:          map[string]string{"team": "data"},
		PodAnnotations:     map[string]string{"note": "x"},
		PodSecurityContext: &PodSecurityContext{RunAsNonRoot: new(false), SupplementalGroups: []int64{1000, 2000}, FSGroup: new(int64(0)), Sysctls: []Sysctl{{Name: "net.core.somaxconn", Value: "1024"}}},
		SecurityContext: &SecurityContext{
			ReadOnlyRootFilesystem: new(true), AllowPrivilegeEscalation: new(false),
			Capabilities:   &Capabilities{Drop: []string{"ALL"}},
			SeccompProfile: &SeccompProfile{Type: "RuntimeDefault"},
		},
	}
	out, err := Marshal(p)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	for _, want := range []string{
		"        resources:\n          claims:\n            - name: \"gpu\"\n          limits:\n            \"cpu\": \"500m\"\n            \"memory\": \"1Gi\"\n          requests:\n            \"cpu\": \"250m\"\n",
		"        serviceAccountName: \"worker\"\n",
		"        nodeSelector:\n          \"disk\": \"ssd\"\n",
		"          - effect: \"NoExecute\"\n",
		"            tolerationSeconds: 0\n",
		"        podLabels:\n          \"team\": \"data\"\n",
		"          runAsNonRoot: false\n",
		"          fsGroup: 0\n",
		"          supplementalGroups:\n            - 1000\n            - 2000\n",
		"          allowPrivilegeEscalation: false\n",
		"          readOnlyRootFilesystem: true\n",
		"            drop:\n              - \"ALL\"\n",
		"            type: \"RuntimeDefault\"\n",
	} {
		if !strings.Contains(string(out), want) {
			t.Errorf("output lacks %q:\n%s", want, out)
		}
	}
}

func TestMainPrintsWarnings(t *testing.T) {
	p := validBase()
	p.Stages = append(p.Stages, Stage{Name: "spread", Image: "x", FanOut: PerAvailableWorker})
	var stdout, stderr strings.Builder
	if got := Main(nil, &stdout, &stderr, p); got != 0 {
		t.Fatalf("Main = %d, want 0; stderr: %s", got, stderr.String())
	}
	want := "warning: pipeline: demo: spec.stages[1].fanOut: PerAvailableWorker is deprecated; use PerItem with maxParallel\n"
	if stderr.String() != want {
		t.Fatalf("stderr = %q, want %q", stderr.String(), want)
	}
	if !strings.Contains(stdout.String(), `kind: "Pipeline"`) {
		t.Fatalf("stdout = %q, want the manifest", stdout.String())
	}
}
