package worker

import (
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
