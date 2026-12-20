package httpapi_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	cello "github.com/cellodotdev/cello-sdk-go"
	"github.com/cellodotdev/cello-sdk-go/internal/httpapi"
)

func TestParseBaseURL(t *testing.T) {
	tests := []struct {
		in, want, wantErr string
	}{
		{"http://orchestrator:8080/", "http://orchestrator:8080", ""},
		{"https://cello.example.com", "https://cello.example.com", ""},
		{"orchestrator:8080", "", "scheme must be http or https"},
		{"http://", "", "host is empty"},
		{"ftp://x", "", "scheme must be http or https"},
	}
	for _, tt := range tests {
		got, err := httpapi.ParseBaseURL(tt.in)
		if tt.wantErr != "" {
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("ParseBaseURL(%q) error = %v, want %q", tt.in, err, tt.wantErr)
			}
			continue
		}
		if err != nil || got != tt.want {
			t.Errorf("ParseBaseURL(%q) = %q, %v, want %q", tt.in, got, err, tt.want)
		}
	}
}

func TestDoClassifiesFailures(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/missing":
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"code":"run_not_found","error":"run not found"}`)
		case "/broken":
			w.WriteHeader(http.StatusBadGateway)
			_, _ = io.WriteString(w, "<html>bad gateway</html>")
		case "/slow":
			<-r.Context().Done()
		default:
			w.WriteHeader(http.StatusCreated)
		}
	}))
	defer srv.Close()
	c := &httpapi.Client{BaseURL: srv.URL, HTTP: srv.Client()}

	t.Run("non-2xx carries the protocol code", func(t *testing.T) {
		_, err := c.Do(t.Context(), httpapi.Request{Method: http.MethodGet, Path: "/missing"}, nil)
		var ce *cello.Error
		if !errors.As(err, &ce) || ce.Status != 404 || ce.Code != "run_not_found" || ce.Message != "run not found" || !errors.Is(err, cello.ErrNotFound) {
			t.Fatalf("error = %v, want 404 run_not_found classified as ErrNotFound", err)
		}
	})
	t.Run("5xx without a JSON body is unavailable", func(t *testing.T) {
		_, err := c.Do(t.Context(), httpapi.Request{Method: http.MethodGet, Path: "/broken"}, nil)
		if !errors.Is(err, cello.ErrUnavailable) || errors.Is(err, cello.ErrNotFound) {
			t.Fatalf("error = %v, want ErrUnavailable only", err)
		}
	})
	t.Run("2xx returns its status", func(t *testing.T) {
		status, err := c.Do(t.Context(), httpapi.Request{Method: http.MethodPost, Path: "/ok"}, nil)
		if err != nil || status != http.StatusCreated {
			t.Fatalf("Do = %d, %v, want 201", status, err)
		}
	})
	t.Run("a request timeout is unavailable", func(t *testing.T) {
		_, err := c.Do(t.Context(), httpapi.Request{Method: http.MethodGet, Path: "/slow", Timeout: 20 * time.Millisecond}, nil)
		if !errors.Is(err, cello.ErrUnavailable) {
			t.Fatalf("error = %v, want ErrUnavailable", err)
		}
	})
	t.Run("a cancelled context is not unavailable", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		time.AfterFunc(20*time.Millisecond, cancel)
		_, err := c.Do(ctx, httpapi.Request{Method: http.MethodGet, Path: "/slow"}, nil)
		if !errors.Is(err, context.Canceled) || errors.Is(err, cello.ErrUnavailable) {
			t.Fatalf("error = %v, want context.Canceled and not ErrUnavailable", err)
		}
	})
	t.Run("a closed server is unavailable", func(t *testing.T) {
		dead := httptest.NewServer(http.NotFoundHandler())
		dead.Close()
		_, err := (&httpapi.Client{BaseURL: dead.URL, HTTP: http.DefaultClient}).Do(t.Context(), httpapi.Request{Method: http.MethodGet, Path: "/"}, nil)
		if !errors.Is(err, cello.ErrUnavailable) {
			t.Fatalf("error = %v, want ErrUnavailable", err)
		}
	})
}

func TestDoReadsRetryAfter(t *testing.T) {
	tests := []struct {
		header string
		want   time.Duration
	}{
		{"5", 5 * time.Second},
		{" 5 ", 5 * time.Second},
		{"0", 0},
		{"-1", 0},
		{"+5", 0},
		{"abc", 0},
		{"Wed, 21 Oct 2026 07:28:00 GMT", 0},
		{"99999999999", 0},
		{"", 0},
	}
	for _, tt := range tests {
		t.Run(tt.header, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if tt.header != "" {
					w.Header().Set("Retry-After", tt.header)
				}
				w.WriteHeader(http.StatusServiceUnavailable)
			}))
			defer srv.Close()
			c := &httpapi.Client{BaseURL: srv.URL, HTTP: srv.Client()}
			_, err := c.Do(t.Context(), httpapi.Request{Method: http.MethodGet, Path: "/"}, nil)
			var ce *cello.Error
			if !errors.As(err, &ce) || ce.RetryAfter != tt.want {
				t.Fatalf("error = %v, want RetryAfter %v", err, tt.want)
			}
		})
	}
}
