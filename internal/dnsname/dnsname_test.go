package dnsname

import (
	"strings"
	"testing"
)

func TestIsLabel(t *testing.T) {
	tests := []struct {
		in   string
		want bool
	}{
		{"shop", true},
		{"a", true},
		{"a-b1", true},
		{"", false},
		{"Shop", false},
		{"-a", false},
		{"a-", false},
		{"a.b", false},
		{strings.Repeat("a", 63), true},
		{strings.Repeat("a", 64), false},
	}
	for _, tt := range tests {
		if got := IsLabel(tt.in); got != tt.want {
			t.Errorf("IsLabel(%q) = %t, want %t", tt.in, got, tt.want)
		}
	}
}

func TestIsSubdomain(t *testing.T) {
	long := strings.Repeat(strings.Repeat("a", 62)+".", 4)
	tests := []struct {
		in   string
		want bool
	}{
		{"a.b-c.d", true},
		{"shop", true},
		{"", false},
		{"a..b", false},
		{"a.B", false},
		{long + "aa", false},
		{strings.TrimSuffix(long, "."), true},
	}
	for _, tt := range tests {
		if got := IsSubdomain(tt.in); got != tt.want {
			t.Errorf("IsSubdomain(%q) = %t, want %t", tt.in, got, tt.want)
		}
	}
}
