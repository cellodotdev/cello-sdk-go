package client_test

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	cello "github.com/cellodotdev/cello-sdk-go"
	"github.com/cellodotdev/cello-sdk-go/client"
)

func TestClientSendsBearerToken(t *testing.T) {
	var got atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got.Store(r.Header.Get("Authorization"))
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"pipelines":[]}`))
	}))
	defer srv.Close()
	c, err := client.New(client.Options{BaseURL: srv.URL, Credentials: cello.StaticToken("s3cr3t")})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.ListPipelines(t.Context(), ""); err != nil {
		t.Fatal(err)
	}
	if got.Load() != "Bearer s3cr3t" {
		t.Fatalf("Authorization = %v, want the bearer token", got.Load())
	}
}

func TestClientReadsEnvironmentCredentials(t *testing.T) {
	t.Setenv("CELLO_TOKEN", "from-env")
	var got atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got.Store(r.Header.Get("Authorization"))
		_, _ = w.Write([]byte(`{"pipelines":[]}`))
	}))
	defer srv.Close()
	c, err := client.New(client.Options{BaseURL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.ListPipelines(t.Context(), ""); err != nil {
		t.Fatal(err)
	}
	if got.Load() != "Bearer from-env" {
		t.Fatalf("Authorization = %v, want the token from CELLO_TOKEN", got.Load())
	}
}

func TestClientRefusalIsTypedAndNotRetried(t *testing.T) {
	for _, tt := range []struct {
		status int
		want   error
	}{{http.StatusUnauthorized, cello.ErrUnauthorized}, {http.StatusForbidden, cello.ErrForbidden}} {
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			calls.Add(1)
			w.WriteHeader(tt.status)
			_, _ = w.Write([]byte(`{"code":"denied","error":"denied"}`))
		}))
		c, err := client.New(client.Options{BaseURL: srv.URL})
		if err != nil {
			t.Fatal(err)
		}
		_, err = c.GetRun(t.Context(), "00000000-0000-4000-8000-000000000001")
		srv.Close()
		if !errors.Is(err, tt.want) || errors.Is(err, cello.ErrUnavailable) {
			t.Fatalf("status %d: error = %v, want %v and not ErrUnavailable", tt.status, err, tt.want)
		}
		if calls.Load() != 1 {
			t.Fatalf("status %d: calls = %d, want 1", tt.status, calls.Load())
		}
	}
}
