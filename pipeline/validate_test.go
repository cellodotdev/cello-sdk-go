package pipeline

import (
	"strings"
	"testing"
	"time"
)

func validBase() Pipeline {
	return Pipeline{
		Name:      "demo",
		Namespace: "default",
		Stages: []Stage{
			{Name: "fetch", Image: "example.com/fetch:1"},
		},
	}
}

func TestValidate(t *testing.T) {
	cases := []struct {
		name string
		edit func(*Pipeline)
		want string // empty: the pipeline must be valid
	}{
		{name: "valid base", edit: func(*Pipeline) {}},
		{name: "name required", edit: func(p *Pipeline) { p.Name = "" }, want: "metadata.name"},
		{name: "name not a subdomain", edit: func(p *Pipeline) { p.Name = "Demo_1" }, want: "metadata.name"},
		{name: "namespace not a label", edit: func(p *Pipeline) { p.Namespace = "a.b" }, want: "metadata.namespace"},
		{name: "namespace empty is allowed", edit: func(p *Pipeline) { p.Namespace = "" }},
		{name: "schedule with four fields", edit: func(p *Pipeline) { p.Schedule = "*/3 * * *" }, want: "spec.schedule"},
		{name: "schedule valid", edit: func(p *Pipeline) { p.Schedule = "0 */6 * * 1-5" }},
		{name: "concurrency policy unknown", edit: func(p *Pipeline) { p.ConcurrencyPolicy = "Replace" }, want: "spec.concurrencyPolicy"},
		{name: "run timeout below one second", edit: func(p *Pipeline) { p.RunTimeout = 500 * time.Millisecond }, want: "spec.runTimeout"},
		{name: "history limit empty", edit: func(p *Pipeline) { p.HistoryLimit = &HistoryLimit{} }, want: "spec.historyLimit"},
		{name: "history limit negative", edit: func(p *Pipeline) { p.HistoryLimit = &HistoryLimit{Failed: new(-1)} }, want: "spec.historyLimit.failed"},
		{name: "history limit zero is allowed", edit: func(p *Pipeline) { p.HistoryLimit = &HistoryLimit{Succeeded: new(0)} }},
		{name: "no stages", edit: func(p *Pipeline) { p.Stages = nil }, want: "spec.stages"},
		{name: "duplicate stage names", edit: func(p *Pipeline) {
			p.Stages = append(p.Stages, Stage{Name: "fetch", Image: "x"})
		}, want: `duplicates stage "fetch"`},
		{name: "first stage fans out", edit: func(p *Pipeline) { p.Stages[0].FanOut = PerItem }, want: "first stage cannot fan out"},
		{name: "stage name not a task name", edit: func(p *Pipeline) { p.Stages[0].Name = "Fetch" }, want: "spec.stages[0].name"},
		{name: "stage image required", edit: func(p *Pipeline) { p.Stages[0].Image = "" }, want: "spec.stages[0].image"},
		{name: "max parallel negative", edit: func(p *Pipeline) { p.Stages[0].MaxParallel = -1 }, want: "maxParallel"},
		{name: "fan out unknown", edit: func(p *Pipeline) {
			p.Stages = append(p.Stages, Stage{Name: "split", Image: "x", FanOut: "Bogus"})
		}, want: "fanOut"},
		{name: "batch size needs per item", edit: func(p *Pipeline) {
			p.Stages = append(p.Stages, Stage{Name: "split", Image: "x", BatchSize: 10, FanOut: PerAvailableWorker})
		}, want: "batchSize: is only allowed with fanOut PerItem"},
		{name: "batch size above maximum", edit: func(p *Pipeline) {
			p.Stages = append(p.Stages, Stage{Name: "split", Image: "x", BatchSize: 10001, FanOut: PerItem})
		}, want: "batchSize: must be 1 to 10000"},
		{name: "batch size with per item is valid", edit: func(p *Pipeline) {
			p.Stages = append(p.Stages, Stage{Name: "split", Image: "x", BatchSize: 10, FanOut: PerItem})
		}},
		{name: "continue needs fan out", edit: func(p *Pipeline) {
			p.Stages[0].FailurePolicy = Continue
		}, want: "Continue is only allowed on a stage with fanOut"},
		{name: "max failed percent above 100", edit: func(p *Pipeline) {
			p.Stages = append(p.Stages, Stage{Name: "split", Image: "x", FanOut: PerItem, FailurePolicy: Continue, MaxFailedPercent: new(101)})
		}, want: "maxFailedPercent: must be 0 to 100"},
		{name: "max failed percent needs continue", edit: func(p *Pipeline) {
			p.Stages = append(p.Stages, Stage{Name: "split", Image: "x", FanOut: PerItem, MaxFailedPercent: new(5)})
		}, want: "maxFailedPercent: is only allowed with failurePolicy Continue"},
		{name: "retry attempts zero", edit: func(p *Pipeline) {
			p.Stages[0].Retry = &Retry{MaxAttempts: 0}
		}, want: "retry.maxAttempts: must be 1 to 100"},
		{name: "backoff type unknown", edit: func(p *Pipeline) {
			p.Stages[0].Retry = &Retry{MaxAttempts: 2, Backoff: &Backoff{Type: "Linear", Initial: time.Second}}
		}, want: "backoff.type"},
		{name: "backoff initial required", edit: func(p *Pipeline) {
			p.Stages[0].Retry = &Retry{MaxAttempts: 2, Backoff: &Backoff{Type: Fixed}}
		}, want: "backoff.initial: is required"},
		{name: "fixed backoff with max", edit: func(p *Pipeline) {
			p.Stages[0].Retry = &Retry{MaxAttempts: 2, Backoff: &Backoff{Type: Fixed, Initial: time.Second, Max: time.Minute}}
		}, want: "backoff.max: is only allowed with type Exponential"},
		{name: "exponential max below initial", edit: func(p *Pipeline) {
			p.Stages[0].Retry = &Retry{MaxAttempts: 2, Backoff: &Backoff{Type: Exponential, Initial: time.Minute, Max: time.Second}}
		}, want: "backoff.max: must be at least initial"},
		{name: "exponential backoff is valid", edit: func(p *Pipeline) {
			p.Stages[0].Retry = &Retry{MaxAttempts: 3, Backoff: &Backoff{Type: Exponential, Initial: 10 * time.Second, Max: 2 * time.Minute}}
		}},
		{name: "rate limit max without period", edit: func(p *Pipeline) {
			p.Stages[0].RateLimit = &RateLimit{Max: 5}
		}, want: "max and period are set together"},
		{name: "rate limit with neither max nor pause", edit: func(p *Pipeline) {
			p.Stages[0].RateLimit = &RateLimit{Period: time.Minute}
		}, want: "sets max and period, or pause"},
		{name: "rate limit pause max below initial", edit: func(p *Pipeline) {
			p.Stages[0].RateLimit = &RateLimit{Pause: &RateLimitPause{Initial: time.Minute, Max: time.Second}}
		}, want: "rateLimit.pause: max must be at least initial"},
		{name: "rate limit max and period valid", edit: func(p *Pipeline) {
			p.Stages[0].RateLimit = &RateLimit{Max: 5, Period: time.Minute}
		}},
		{name: "stage timeout below one second", edit: func(p *Pipeline) {
			p.Stages[0].Timeout = 999 * time.Millisecond
		}, want: "spec.stages[0].timeout: must be at least 1s"},
		{name: "worker min above max", edit: func(p *Pipeline) {
			p.Stages = append(p.Stages, Stage{Name: "enrich", Image: "x", Worker: &Worker{Replicas: &Replicas{Min: 3, Max: 1}}})
		}, want: "spec.stages[1].worker.replicas: min 3 is greater than max 1"},
		{name: "worker max zero", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Replicas: &Replicas{Min: 0, Max: 0}}
		}, want: "worker.replicas.max: must be 1 or more"},
		{name: "worker min negative", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Replicas: &Replicas{Min: -1, Max: 1}}
		}, want: "worker.replicas.min: must be 0 or more"},
		{name: "worker capacity above maximum", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Replicas: &Replicas{Min: 1, Max: 2}, Capacity: 1025}
		}, want: "worker.capacity: must be 1 to 1024"},
		{name: "worker capacity omitted is valid", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Replicas: &Replicas{Min: 1, Max: 2}}
		}},
		{name: "worker pull secret not a subdomain", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Replicas: &Replicas{Max: 1}, ImagePullSecrets: []string{"ghcr", "Bad_Name"}}
		}, want: "spec.stages[0].worker.imagePullSecrets[1].name"},
		{name: "worker pull secret empty", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Replicas: &Replicas{Max: 1}, ImagePullSecrets: []string{""}}
		}, want: "worker.imagePullSecrets[0].name"},
		{name: "worker pull secrets valid", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Replicas: &Replicas{Max: 1}, ImagePullSecrets: []string{"ghcr", "registry.example.com"}}
		}},
		{name: "worker env valid", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Replicas: &Replicas{Max: 1}, Env: []EnvVar{
				{Name: "LOG_LEVEL", Value: "debug"},
				{Name: "API_TOKEN", ValueFrom: &EnvVarSource{SecretKeyRef: &KeyRef{Name: "api", Key: "token", Optional: true}}},
				{Name: "APP_CONFIG", ValueFrom: &EnvVarSource{ConfigMapKeyRef: &KeyRef{Name: "settings", Key: "app.yaml"}}},
				{Name: "APP_NAME", ValueFrom: &EnvVarSource{FieldRef: &FieldRef{FieldPath: "metadata.labels['app.kubernetes.io/name']"}}},
				{Name: "MEM_LIMIT_MI", ValueFrom: &EnvVarSource{ResourceFieldRef: &ResourceFieldRef{Resource: "limits.memory", Divisor: "1Mi"}}},
				{Name: "EMPTY"},
			}, EnvFrom: []EnvFromSource{
				{SecretRef: &SourceRef{Name: "db"}},
				{Prefix: "CFG_", ConfigMapRef: &SourceRef{Name: "settings", Optional: true}},
			}}
		}},
		{name: "worker env name required", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Replicas: &Replicas{Max: 1}, Env: []EnvVar{{Value: "x"}}}
		}, want: "worker.env[0].name: is required"},
		{name: "worker env name with equals", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Replicas: &Replicas{Max: 1}, Env: []EnvVar{{Name: "A=B"}}}
		}, want: `worker.env[0].name: "A=B" must be printable ASCII without '='`},
		{name: "worker env name non-ascii", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Replicas: &Replicas{Max: 1}, Env: []EnvVar{{Name: "CAFÉ"}}}
		}, want: "worker.env[0].name"},
		{name: "worker env name reserved", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Replicas: &Replicas{Max: 1}, Env: []EnvVar{{Name: "CELLO_TOKEN", Value: "x"}}}
		}, want: `worker.env[0].name: "CELLO_TOKEN" starts with CELLO_`},
		{name: "worker env value and valueFrom", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Replicas: &Replicas{Max: 1}, Env: []EnvVar{{Name: "A", Value: "s3cr3t", ValueFrom: &EnvVarSource{SecretKeyRef: &KeyRef{Name: "a", Key: "b"}}}}}
		}, want: "worker.env[0].valueFrom: is not allowed when value is set"},
		{name: "worker env valueFrom empty", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Replicas: &Replicas{Max: 1}, Env: []EnvVar{{Name: "A", ValueFrom: &EnvVarSource{}}}}
		}, want: "sets none of"},
		{name: "worker env valueFrom two sources", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Replicas: &Replicas{Max: 1}, Env: []EnvVar{{Name: "A", ValueFrom: &EnvVarSource{
				SecretKeyRef: &KeyRef{Name: "a", Key: "b"},
				FieldRef:     &FieldRef{FieldPath: "metadata.name"},
			}}}}
		}, want: "sets more than one of"},
		{name: "worker env secret name invalid", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Replicas: &Replicas{Max: 1}, Env: []EnvVar{{Name: "A", ValueFrom: &EnvVarSource{SecretKeyRef: &KeyRef{Name: "Bad_Name", Key: "k"}}}}}
		}, want: "worker.env[0].valueFrom.secretKeyRef.name"},
		{name: "worker env configmap key required", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Replicas: &Replicas{Max: 1}, Env: []EnvVar{{Name: "A", ValueFrom: &EnvVarSource{ConfigMapKeyRef: &KeyRef{Name: "a"}}}}}
		}, want: "configMapKeyRef.key: is required"},
		{name: "worker env key starts with dots", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Replicas: &Replicas{Max: 1}, Env: []EnvVar{{Name: "A", ValueFrom: &EnvVarSource{SecretKeyRef: &KeyRef{Name: "a", Key: "..x"}}}}}
		}, want: "secretKeyRef.key"},
		{name: "worker env field path unknown", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Replicas: &Replicas{Max: 1}, Env: []EnvVar{{Name: "A", ValueFrom: &EnvVarSource{FieldRef: &FieldRef{FieldPath: "spec.hostname"}}}}}
		}, want: "fieldRef.fieldPath"},
		{name: "worker env field path bad label key", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Replicas: &Replicas{Max: 1}, Env: []EnvVar{{Name: "A", ValueFrom: &EnvVarSource{FieldRef: &FieldRef{FieldPath: "metadata.labels['a b']"}}}}}
		}, want: "fieldRef.fieldPath"},
		{name: "worker env resource unknown", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Replicas: &Replicas{Max: 1}, Env: []EnvVar{{Name: "A", ValueFrom: &EnvVarSource{ResourceFieldRef: &ResourceFieldRef{Resource: "limits.gpu"}}}}}
		}, want: "resourceFieldRef.resource"},
		{name: "worker env hugepages resource", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Replicas: &Replicas{Max: 1}, Env: []EnvVar{{Name: "A", ValueFrom: &EnvVarSource{ResourceFieldRef: &ResourceFieldRef{Resource: "limits.hugepages-2Mi", Divisor: "1Mi"}}}}}
		}},
		{name: "worker env cpu divisor", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Replicas: &Replicas{Max: 1}, Env: []EnvVar{{Name: "A", ValueFrom: &EnvVarSource{ResourceFieldRef: &ResourceFieldRef{Resource: "requests.cpu", Divisor: "1Mi"}}}}}
		}, want: `resourceFieldRef.divisor: "1Mi" is not supported with requests.cpu`},
		{name: "worker envFrom neither source", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Replicas: &Replicas{Max: 1}, EnvFrom: []EnvFromSource{{Prefix: "A_"}}}
		}, want: "worker.envFrom[0]: sets neither secretRef nor configMapRef"},
		{name: "worker envFrom both sources", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Replicas: &Replicas{Max: 1}, EnvFrom: []EnvFromSource{{SecretRef: &SourceRef{Name: "a"}, ConfigMapRef: &SourceRef{Name: "a"}}}}
		}, want: "sets both secretRef and configMapRef"},
		{name: "worker envFrom prefix reserved", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Replicas: &Replicas{Max: 1}, EnvFrom: []EnvFromSource{{Prefix: "CELLO_", SecretRef: &SourceRef{Name: "a"}}}}
		}, want: "worker.envFrom[0].prefix"},
		{name: "worker envFrom name empty", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Replicas: &Replicas{Max: 1}, EnvFrom: []EnvFromSource{{ConfigMapRef: &SourceRef{}}}}
		}, want: "worker.envFrom[0].configMapRef.name"},
		{name: "job worker valid", edit: func(p *Pipeline) {
			p.Stages[0].MaxParallel = 2
			p.Stages[0].Worker = &Worker{Mode: Job, Capacity: 1}
		}},
		{name: "job worker with replicas", edit: func(p *Pipeline) {
			p.Stages[0].MaxParallel = 2
			p.Stages[0].Worker = &Worker{Mode: Job, Replicas: &Replicas{Max: 1}}
		}, want: "spec.stages[0].worker.replicas: is not allowed with mode Job"},
		{name: "job worker capacity 2", edit: func(p *Pipeline) {
			p.Stages[0].MaxParallel = 2
			p.Stages[0].Worker = &Worker{Mode: Job, Capacity: 2}
		}, want: "spec.stages[0].worker.capacity: must be 1 with mode Job"},
		{name: "job worker without maxParallel", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Mode: Job}
		}, want: "spec.stages[0].maxParallel: is required with worker mode Job"},
		{name: "deployment worker without replicas", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Mode: Deployment}
		}, want: "spec.stages[0].worker.replicas: is required with mode Deployment"},
		{name: "default mode without replicas", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Capacity: 2}
		}, want: "spec.stages[0].worker.replicas: is required with mode Deployment"},
		{name: "unknown worker mode", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Mode: "Bogus", Replicas: &Replicas{Max: 1}}
		}, want: `spec.stages[0].worker.mode: "Bogus" is not Deployment or Job`},
		{name: "negative grace period", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Replicas: &Replicas{Max: 1}, TerminationGracePeriodSeconds: new(int64(-1))}
		}, want: "spec.stages[0].worker.terminationGracePeriodSeconds: must be 0 or more, is -1"},
		{name: "zero grace period is valid", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Replicas: &Replicas{Max: 1}, TerminationGracePeriodSeconds: new(int64(0))}
		}},
		{name: "file key ref without fields", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Replicas: &Replicas{Max: 1}, Env: []EnvVar{{Name: "A", ValueFrom: &EnvVarSource{FileKeyRef: &FileKeyRef{}}}}}
		}, want: "worker.env[0].valueFrom.fileKeyRef.volumeName: is required"},
		{name: "file key ref complete", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Replicas: &Replicas{Max: 1}, Env: []EnvVar{{Name: "A", ValueFrom: &EnvVarSource{FileKeyRef: &FileKeyRef{Key: "k", Path: "env", VolumeName: "v"}}}}}
		}},
		{name: "two env sources including file key ref", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Replicas: &Replicas{Max: 1}, Env: []EnvVar{{Name: "A", ValueFrom: &EnvVarSource{
				FieldRef: &FieldRef{FieldPath: "metadata.name"}, FileKeyRef: &FileKeyRef{Key: "k", Path: "p", VolumeName: "v"},
			}}}}
		}, want: "sets more than one of secretKeyRef, configMapKeyRef, fieldRef, resourceFieldRef and fileKeyRef"},
		{name: "pod label key not a qualified name", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Replicas: &Replicas{Max: 1}, PodLabels: map[string]string{"a b": "v"}}
		}, want: "spec.stages[0].worker.podLabels[a b]: the key is not a Kubernetes qualified name"},
		{name: "pod label value invalid", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Replicas: &Replicas{Max: 1}, PodLabels: map[string]string{"k": "x\ny"}}
		}, want: "spec.stages[0].worker.podLabels[k]"},
		{name: "pod annotation key not a qualified name", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Replicas: &Replicas{Max: 1}, PodAnnotations: map[string]string{"a b": "any text"}}
		}, want: "spec.stages[0].worker.podAnnotations[a b]: the key is not a Kubernetes qualified name"},
		{name: "service account name not a subdomain", edit: func(p *Pipeline) {
			p.Stages[0].Worker = &Worker{Replicas: &Replicas{Max: 1}, ServiceAccountName: "Bad_Name"}
		}, want: `spec.stages[0].worker.serviceAccountName: "Bad_Name" is not a DNS-1123 subdomain of at most 253 characters`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := validBase()
			tc.edit(&p)
			err := p.Validate()
			if tc.want == "" {
				if err != nil {
					t.Fatalf("Validate() = %v, want nil", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Validate() = %v, want an error containing %q", err, tc.want)
			}
		})
	}
}

func TestValidateReportsEveryViolation(t *testing.T) {
	p := Pipeline{Stages: []Stage{{Name: "Bad", Image: ""}}}
	err := p.Validate()
	if err == nil {
		t.Fatal("Validate() = nil, want violations")
	}
	for _, want := range []string{"metadata.name", "spec.stages[0].name", "spec.stages[0].image"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("Validate() = %v, missing %q", err, want)
		}
	}
}

func TestValidateEnvValueNotInError(t *testing.T) {
	p := validBase()
	p.Stages[0].Worker = &Worker{Replicas: &Replicas{Max: 1}, Env: []EnvVar{{Name: "A", Value: "s3cr3t", ValueFrom: &EnvVarSource{SecretKeyRef: &KeyRef{Name: "a", Key: "b"}}}}}
	err := p.Validate()
	if err == nil {
		t.Fatal("Validate() = nil, want a violation")
	}
	if strings.Contains(err.Error(), "s3cr3t") {
		t.Fatalf("Validate() error contains the env value: %v", err)
	}
}

func TestLabelAndAnnotationRules(t *testing.T) {
	long := strings.Repeat("a", 64)
	tests := []struct {
		name        string
		labels      map[string]string
		annotations map[string]string
		wantPath    string // empty: valid
	}{
		{name: "plain", labels: map[string]string{"team": "data", "yes": "true"}, annotations: map[string]string{"owner": "pipelines@example.com", "example.com/note": "any text: with\nnewlines"}},
		{name: "prefixed key", labels: map[string]string{"app.kubernetes.io/name": "cello"}},
		{name: "empty value", labels: map[string]string{"flag": ""}},
		{name: "key with a space", labels: map[string]string{"a b": "v"}, wantPath: "metadata.labels[a b]"},
		{name: "key with a colon", labels: map[string]string{"a: b": "v"}, wantPath: "metadata.labels[a: b]"},
		{name: "key too long", labels: map[string]string{long: "v"}, wantPath: "metadata.labels[" + long + "]"},
		{name: "empty name after prefix", labels: map[string]string{"example.com/": "v"}, wantPath: "metadata.labels[example.com/]"},
		{name: "bad prefix", labels: map[string]string{"Bad_Prefix/name": "v"}, wantPath: "metadata.labels[Bad_Prefix/name]"},
		{name: "value with a newline", labels: map[string]string{"k": "x\n  evil: true"}, wantPath: "metadata.labels[k]"},
		{name: "value too long", labels: map[string]string{"k": long}, wantPath: "metadata.labels[k]"},
		{name: "annotation key with a space", annotations: map[string]string{"a b": "v"}, wantPath: "metadata.annotations[a b]"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := validBase()
			p.Labels, p.Annotations = tt.labels, tt.annotations
			err := p.Validate()
			if tt.wantPath == "" {
				if err != nil {
					t.Fatalf("Validate = %v, want nil", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantPath) {
				t.Fatalf("Validate = %v, want an error naming %s", err, tt.wantPath)
			}
		})
	}
}

func TestWarnings(t *testing.T) {
	p := validBase()
	p.Stages = append(p.Stages, Stage{Name: "spread", Image: "x", FanOut: PerAvailableWorker}, Stage{Name: "each", Image: "x", FanOut: PerItem})
	if err := p.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	want := []string{"pipeline: demo: spec.stages[1].fanOut: PerAvailableWorker is deprecated; use PerItem with maxParallel"}
	got := p.Warnings()
	if len(got) != 1 || got[0] != want[0] {
		t.Fatalf("Warnings = %q, want %q", got, want)
	}
	if got := validBase().Warnings(); len(got) != 0 {
		t.Fatalf("Warnings of a clean pipeline = %q, want none", got)
	}
}
