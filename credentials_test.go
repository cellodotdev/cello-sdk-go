package cello_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	cello "github.com/cellodotdev/cello-sdk-go"
)

func TestStaticTokenNeverPrintsItsValue(t *testing.T) {
	const secret = "s3cr3t-token-value"
	token := cello.StaticToken(secret)

	var text, js bytes.Buffer
	slog.New(slog.NewTextHandler(&text, nil)).Info("auth", "token", token)
	slog.New(slog.NewJSONHandler(&js, nil)).Info("auth", "token", token)
	marshalled, err := json.Marshal(map[string]any{"token": token})
	if err != nil {
		t.Fatal(err)
	}
	outputs := map[string]string{
		"Sprint":    fmt.Sprint(token),
		"%v":        fmt.Sprintf("%v", token),
		"%q":        fmt.Sprintf("%q", token),
		"%#v":       fmt.Sprintf("%#v", token),
		"%+v":       fmt.Sprintf("%+v", map[string]cello.StaticToken{"t": token}),
		"slog":      text.String(),
		"slog JSON": js.String(),
		"json":      string(marshalled),
		"error":     fmt.Errorf("auth failed for %v", token).Error(),
	}
	for name, out := range outputs {
		if strings.Contains(out, secret) {
			t.Errorf("%s printed the token: %s", name, out)
		}
		if !strings.Contains(out, "REDACTED") {
			t.Errorf("%s = %q, want it to show REDACTED", name, out)
		}
	}
	got, err := token.Token(t.Context())
	if err != nil || got != secret {
		t.Fatalf("Token = %q, %v, want the token itself", got, err)
	}
}

func TestStaticTokenEmptyIsAnError(t *testing.T) {
	if _, err := cello.StaticToken("").Token(t.Context()); err == nil {
		t.Fatal("an empty static token would send \"Bearer \"; want an error")
	}
}

func TestTokenFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "token")
	src := cello.TokenFile(path)

	if _, err := src.Token(t.Context()); err == nil || !strings.Contains(err.Error(), "token") {
		t.Fatalf("missing file error = %v", err)
	}
	write := func(content string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("  \n")
	if _, err := src.Token(t.Context()); err == nil || !strings.Contains(err.Error(), path) {
		t.Fatalf("empty file error = %v, want it to name %s", err, path)
	}
	write("first\n")
	if got, err := src.Token(t.Context()); err != nil || got != "first" {
		t.Fatalf("Token = %q, %v, want first", got, err)
	}
	write("second\n")
	if got, err := src.Token(t.Context()); err != nil || got != "second" {
		t.Fatalf("Token after rewrite = %q, %v, want second", got, err)
	}
}

func TestCredentialsFromEnv(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(path, []byte("from-file"), 0o600); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name, file, token, want string
	}{
		{"nothing set", "", "", ""},
		{"static token", "", "from-env", "from-env"},
		{"static token with a trailing newline", "", "from-env\n", "from-env"},
		{"file wins over token", path, "from-env", "from-file"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("CELLO_TOKEN_FILE", tt.file)
			t.Setenv("CELLO_TOKEN", tt.token)
			src, err := cello.CredentialsFromEnv()
			if err != nil {
				t.Fatal(err)
			}
			if tt.want == "" {
				if src != nil {
					t.Fatalf("source = %v, want nil: no credentials", src)
				}
				return
			}
			if got, err := src.Token(context.Background()); err != nil || got != tt.want {
				t.Fatalf("Token = %q, %v, want %q", got, err, tt.want)
			}
		})
	}
}

func TestErrorClasses(t *testing.T) {
	tests := []struct {
		status int
		is     []error
		isNot  []error
	}{
		{http.StatusUnauthorized, []error{cello.ErrUnauthorized}, []error{cello.ErrForbidden, cello.ErrUnavailable, cello.ErrNotFound}},
		{http.StatusForbidden, []error{cello.ErrForbidden}, []error{cello.ErrUnauthorized, cello.ErrUnavailable}},
		{http.StatusNotFound, []error{cello.ErrNotFound}, []error{cello.ErrConflict, cello.ErrUnavailable}},
		{http.StatusConflict, []error{cello.ErrConflict}, []error{cello.ErrNotFound}},
		{http.StatusServiceUnavailable, []error{cello.ErrUnavailable}, []error{cello.ErrNotFound}},
		{http.StatusBadRequest, nil, []error{cello.ErrUnavailable, cello.ErrNotFound, cello.ErrConflict, cello.ErrUnauthorized}},
		{0, []error{cello.ErrUnavailable}, []error{cello.ErrNotFound}},
	}
	for _, tt := range tests {
		err := fmt.Errorf("call: %w", &cello.Error{Status: tt.status, Code: "x", Message: "m", Err: errors.New("dial")})
		for _, want := range tt.is {
			if !errors.Is(err, want) {
				t.Errorf("status %d: errors.Is(%v) = false, want true", tt.status, want)
			}
		}
		for _, not := range tt.isNot {
			if errors.Is(err, not) {
				t.Errorf("status %d: errors.Is(%v) = true, want false", tt.status, not)
			}
		}
	}
	if got := (&cello.Error{Status: 404, Code: "run_not_found", Message: "run not found"}).Error(); got != "orchestrator returned 404 run_not_found: run not found" {
		t.Errorf("Error() = %q", got)
	}
	if got := (&cello.Error{Err: errors.New("connection refused")}).Error(); got != "orchestrator unreachable: connection refused" {
		t.Errorf("Error() = %q", got)
	}
}
