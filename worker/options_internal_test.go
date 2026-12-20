package worker

import (
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestResolveDrainTimeout(t *testing.T) {
	tests := []struct {
		name    string
		env     string
		option  time.Duration
		want    time.Duration
		wantErr bool
	}{
		{"option without environment", "", 3 * time.Second, 3 * time.Second, false},
		{"negative option kept", "", -1, -1, false},
		{"environment wins over option", "7", 3 * time.Second, 7 * time.Second, false},
		{"environment one day", "86400", 0, 86400 * time.Second, false},
		{"environment zero", "0", 0, 0, true},
		{"environment too large", "86401", 0, 0, true},
		{"environment not a number", "soon", 0, 0, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(drainTimeoutEnv, tt.env)
			got, err := resolveDrainTimeout(tt.option)
			if (err != nil) != tt.wantErr {
				t.Fatalf("error = %v, want error %t", err, tt.wantErr)
			}
			if got != tt.want {
				t.Fatalf("drain timeout = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestResolveScope(t *testing.T) {
	option := &Scope{Namespace: "shop", Pipeline: "checkout"}
	tests := []struct {
		name      string
		envNS     string
		envPipe   string
		option    *Scope
		want      *Scope
		wantError string
	}{
		{"unscoped", "", "", nil, nil, ""},
		{"option only", "", "", option, &Scope{Namespace: "shop", Pipeline: "checkout"}, ""},
		{"environment wins over option", "blog", "posts", option, &Scope{Namespace: "blog", Pipeline: "posts"}, ""},
		{"environment only", "blog", "posts", nil, &Scope{Namespace: "blog", Pipeline: "posts"}, ""},
		{"namespace only", "blog", "", option, nil, "must be set together"},
		{"pipeline only", "", "posts", option, nil, "must be set together"},
		{"uppercase namespace", "", "", &Scope{Namespace: "Shop", Pipeline: "checkout"}, nil, `scope namespace "Shop" is not a DNS-1123 label`},
		{"empty pipeline", "", "", &Scope{Namespace: "shop"}, nil, `scope pipeline "" is not a DNS-1123 subdomain`},
		{"underscore pipeline", "", "", &Scope{Namespace: "shop", Pipeline: "bad_name"}, nil, `scope pipeline "bad_name" is not a DNS-1123 subdomain`},
		{"invalid environment", "Blog", "posts", nil, nil, `scope namespace "Blog" is not a DNS-1123 label`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(scopeNamespaceEnv, tt.envNS)
			t.Setenv(scopePipelineEnv, tt.envPipe)
			got, err := resolveScope(tt.option)
			if tt.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantError) {
					t.Fatalf("error = %v, want it to contain %q", err, tt.wantError)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("scope = %+v, want %+v", got, tt.want)
			}
			if got != nil && got == tt.option {
				t.Fatal("resolveScope returned the caller's pointer, not a copy")
			}
		})
	}
}
