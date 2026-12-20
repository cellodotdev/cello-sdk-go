package worker

import (
	"errors"
	"testing"
	"time"

	cello "github.com/cellodotdev/cello-sdk-go"
)

func TestPollRetryDelay(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want time.Duration
	}{
		{"network error", &cello.Error{Err: errors.New("refused")}, time.Second},
		{"bad gateway", &cello.Error{Status: 502}, time.Second},
		{"429", &cello.Error{Status: 429, RetryAfter: 9 * time.Second}, time.Second},
		{"503 with Retry-After", &cello.Error{Status: 503, RetryAfter: 7 * time.Second}, 7 * time.Second},
		{"503 shutting down", &cello.Error{Status: 503, Code: "shutting_down"}, time.Second},
		{"503 unavailable", &cello.Error{Status: 503, Code: "unavailable"}, 5 * time.Second},
		{"503 without a code", &cello.Error{Status: 503}, 5 * time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := pollRetryDelay(tt.err); got != tt.want {
				t.Fatalf("pollRetryDelay = %v, want %v", got, tt.want)
			}
		})
	}
}
