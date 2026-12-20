package worker

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func TestNewResultBody(t *testing.T) {
	boom := errors.New("boom")
	all := outcomeSupport{resultRetry: true, stagePause: true}
	tests := []struct {
		name          string
		output        any
		err           error
		support       outcomeSupport
		want          string
		wantDowngrade []downgrade
	}{
		{name: "succeeded", output: map[string]int{"n": 1}, support: all, want: `{"status":"succeeded","output":{"n":1}}`},
		{name: "nil output is JSON null", support: all, want: `{"status":"succeeded","output":null}`},
		{name: "failed", err: boom, support: all, want: `{"status":"failed","error":{"message":"boom"}}`},
		{name: "unencodable output", output: func() {}, support: all, want: `{"status":"failed","error":{"message":"encode output: func() does not encode as JSON"}}`},
		{name: "non-retryable", err: NonRetryable(boom), support: all, want: `{"status":"failed","error":{"message":"boom"},"retryable":false}`},
		{name: "wrapped non-retryable", err: fmt.Errorf("ctx: %w", NonRetryable(boom)), support: all, want: `{"status":"failed","error":{"message":"ctx: boom"},"retryable":false}`},
		{name: "joined non-retryable", err: errors.Join(errors.New("ctx"), NonRetryable(boom)), support: all, want: `{"status":"failed","error":{"message":"ctx\nboom"},"retryable":false}`},
		{name: "retry defaults", err: &RetryError{}, support: all, want: `{"status":"retry","error":{"message":"retry requested"}}`},
		{name: "retry with message", err: &RetryError{Err: boom}, support: all, want: `{"status":"retry","error":{"message":"boom"}}`},
		{name: "retry after rounds up", err: &RetryError{After: 1500 * time.Millisecond, Err: boom}, support: all, want: `{"status":"retry","error":{"message":"boom"},"retryAfterSeconds":2}`},
		{name: "retry after is clamped", err: Retry(48 * time.Hour), support: all, want: `{"status":"retry","error":{"message":"retry requested"},"retryAfterSeconds":86400,"countAttempt":false}`},
		{name: "uncounted", err: Retry(30 * time.Second), support: all, want: `{"status":"retry","error":{"message":"retry requested"},"retryAfterSeconds":30,"countAttempt":false}`},
		{name: "pause stage", err: RateLimited(10 * time.Second), support: all, want: `{"status":"retry","error":{"message":"retry requested"},"retryAfterSeconds":10,"countAttempt":false,"pauseStage":true}`},
		{
			name: "retry without result-retry is a plain failure", err: Retry(time.Second), support: outcomeSupport{},
			want:          `{"status":"failed","error":{"message":"retry requested"}}`,
			wantDowngrade: []downgrade{{"retry", "result-retry"}},
		},
		{
			name: "non-retryable without result-retry has no retryable field", err: NonRetryable(boom), support: outcomeSupport{},
			want:          `{"status":"failed","error":{"message":"boom"}}`,
			wantDowngrade: []downgrade{{"non_retryable", "result-retry"}},
		},
		{
			name: "pause without stage-pause is a plain retry", err: RateLimited(10 * time.Second), support: outcomeSupport{resultRetry: true},
			want:          `{"status":"retry","error":{"message":"retry requested"},"retryAfterSeconds":10,"countAttempt":false}`,
			wantDowngrade: []downgrade{{"pause_stage", "stage-pause"}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			body, downgrades := newResultBody(tt.output, tt.err, tt.support)
			got, err := json.Marshal(body)
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != tt.want {
				t.Fatalf("body = %s\nwant   %s", got, tt.want)
			}
			if !slices.Equal(downgrades, tt.wantDowngrade) {
				t.Fatalf("downgrades = %v, want %v", downgrades, tt.wantDowngrade)
			}
		})
	}
}

func TestNonRetryableOfNilIsNil(t *testing.T) {
	if err := NonRetryable(nil); err != nil {
		t.Fatalf("NonRetryable(nil) = %v, want nil", err)
	}
}

func TestMessageIsCutAtTheOrchestratorsLimit(t *testing.T) {
	// "é" is two bytes; 4095 ASCII bytes put it across the limit at byte 4096.
	long := errors.New(strings.Repeat("a", 4095) + "é" + strings.Repeat("b", 900))
	got := messageOf(long)
	if len(got) < maxMessageBytes-3 || len(got) > maxMessageBytes || !utf8.ValidString(got) {
		t.Fatalf("message has %d bytes, valid UTF-8 %t; want 4093 to 4096 bytes and valid", len(got), utf8.ValidString(got))
	}
	if got := messageOf(errors.New("short")); got != "short" {
		t.Fatalf("message = %q, want it unchanged", got)
	}
	body, _ := newResultBody(nil, long, outcomeSupport{})
	if len(body.Error.Message) > maxMessageBytes {
		t.Fatalf("result message has %d bytes, want at most %d", len(body.Error.Message), maxMessageBytes)
	}
}
