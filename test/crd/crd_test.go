// Package crd checks the SDK's pipeline manifests against the Pipeline CRD that
// cello ships, using a real API server with strict field validation.
package crd

import (
	"os"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/yaml"

	"github.com/cellodotdev/cello-sdk-go/pipeline"
)

func TestPipelineCRD(t *testing.T) {
	c := startAPIServer(t)

	t.Run("manifests pass strict validation", func(t *testing.T) {
		for _, tc := range pipelineCases() {
			t.Run(tc.name, func(t *testing.T) {
				if err := createManifest(t, c, tc.p); err != nil {
					t.Fatalf("create: %v", err)
				}
			})
		}
	})
}

// startAPIServer boots envtest once with the pinned CRD. A missing KUBEBUILDER_ASSETS
// fails the test instead of skipping it, so validation cannot pass unchecked.
func startAPIServer(t *testing.T) client.Client {
	t.Helper()
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Fatal("KUBEBUILDER_ASSETS is not set; run make test-crd, which installs the envtest binaries")
	}
	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{"testdata"},
		ErrorIfCRDPathMissing: true,
	}
	cfg, err := env.Start()
	if err != nil {
		t.Fatalf("start envtest: %v", err)
	}
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Errorf("stop envtest: %v", err)
		}
	})
	c, err := client.New(cfg, client.Options{})
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	return c
}

// createManifest sends the manifest the SDK writes through a dry-run create with
// strict field validation, so the API server rejects unknown fields and fails CEL
// and schema rules without persisting anything.
func createManifest(t *testing.T, c client.Client, p pipeline.Pipeline) error {
	t.Helper()
	raw, err := pipeline.Marshal(p)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	u := &unstructured.Unstructured{}
	if err := yaml.Unmarshal(raw, &u.Object); err != nil {
		t.Fatalf("parse manifest: %v", err)
	}
	u.SetNamespace("default")
	return c.Create(t.Context(), u, client.DryRunAll, client.FieldValidation("Strict"))
}

type manifestCase struct {
	name string
	p    pipeline.Pipeline
}

// pipelineCases together set every field of Pipeline, Stage and the nested types.
func pipelineCases() []manifestCase {
	return []manifestCase{
		{name: "every field set", p: pipeline.Pipeline{
			Name:              "every-field",
			Namespace:         "default",
			Labels:            map[string]string{"team": "data", "yes": "true"},
			Annotations:       map[string]string{"owner": "pipelines@example.com"},
			Schedule:          "0 */6 * * 1-5",
			Suspend:           true,
			HistoryLimit:      &pipeline.HistoryLimit{Succeeded: new(0), Failed: new(3)},
			ConcurrencyPolicy: pipeline.Allow,
			RunTimeout:        2 * time.Hour,
			Stages: []pipeline.Stage{
				{
					Name:        "fetch",
					Image:       "example.com/fetch:1",
					Command:     []string{"/bin/fetch", "--verbose"},
					MaxParallel: 2,
					Timeout:     90 * time.Second,
					Worker: &pipeline.Worker{
						Replicas:         pipeline.Replicas{Min: 1, Max: 3},
						Capacity:         2,
						ImagePullSecrets: []string{"ghcr", "registry.example.com"},
						Env: []pipeline.EnvVar{
							{Name: "LOG_LEVEL", Value: "debug"},
							{Name: "API_TOKEN", ValueFrom: &pipeline.EnvVarSource{SecretKeyRef: &pipeline.KeyRef{Name: "api", Key: "token", Optional: true}}},
							{Name: "APP_CONFIG", ValueFrom: &pipeline.EnvVarSource{ConfigMapKeyRef: &pipeline.KeyRef{Name: "settings", Key: "app.yaml"}}},
							{Name: "POD_NAMESPACE", ValueFrom: &pipeline.EnvVarSource{FieldRef: &pipeline.FieldRef{FieldPath: "metadata.namespace"}}},
							{Name: "CPU_REQUEST_M", ValueFrom: &pipeline.EnvVarSource{ResourceFieldRef: &pipeline.ResourceFieldRef{Resource: "requests.cpu", Divisor: "1m"}}},
						},
						EnvFrom: []pipeline.EnvFromSource{
							{SecretRef: &pipeline.SourceRef{Name: "db", Optional: true}},
							{Prefix: "CFG_", ConfigMapRef: &pipeline.SourceRef{Name: "settings"}},
						},
					},
				},
				{
					Name:             "split",
					Image:            "example.com/split:1",
					FanOut:           pipeline.PerItem,
					BatchSize:        100,
					MaxParallel:      4,
					Retry:            &pipeline.Retry{MaxAttempts: 5, Backoff: &pipeline.Backoff{Type: pipeline.Exponential, Initial: time.Second, Max: time.Minute}},
					FailurePolicy:    pipeline.Continue,
					MaxFailedPercent: new(10),
					RateLimit: &pipeline.RateLimit{
						Max:    5,
						Period: time.Minute,
						Pause:  &pipeline.RateLimitPause{Initial: 10 * time.Second, Max: 2 * time.Minute},
					},
					Timeout: 5 * time.Minute,
				},
				{
					Name:          "merge",
					Image:         "example.com/merge:1",
					FanOut:        pipeline.PerAvailableWorker, //nolint:staticcheck // the CRD still accepts this deprecated mode, so the test covers it
					FailurePolicy: pipeline.FailFast,
					Timeout:       time.Hour,
				},
			},
		}},
		{name: "suspended with history limits", p: pipeline.Pipeline{
			Name:              "suspended",
			Namespace:         "default",
			Schedule:          "5 4 * * SUN",
			Suspend:           true,
			HistoryLimit:      &pipeline.HistoryLimit{Failed: new(1)},
			ConcurrencyPolicy: pipeline.Forbid,
			Stages:            []pipeline.Stage{{Name: "only", Image: "example.com/only:1"}},
		}},
		{name: "empty namespace", p: pipeline.Pipeline{
			Name:   "no-namespace",
			Stages: []pipeline.Stage{{Name: "only", Image: "example.com/only:1"}},
		}},
		{name: "fixed backoff and pause-only rate limit", p: pipeline.Pipeline{
			Name:      "fixed-backoff",
			Namespace: "default",
			Stages: []pipeline.Stage{{
				Name:      "retry",
				Image:     "example.com/retry:1",
				Retry:     &pipeline.Retry{MaxAttempts: 2, Backoff: &pipeline.Backoff{Type: pipeline.Fixed, Initial: 5 * time.Second}},
				RateLimit: &pipeline.RateLimit{Pause: &pipeline.RateLimitPause{Initial: 10 * time.Second, Max: time.Minute}},
			}},
		}},
	}
}
