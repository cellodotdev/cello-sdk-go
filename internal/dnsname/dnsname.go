// Package dnsname checks the DNS-1123 names that Kubernetes and the orchestrator use for
// namespaces, pipelines and stages.
package dnsname

import (
	"regexp"
	"strings"
)

// Length limits of DNS-1123 names.
const (
	MaxLabel     = 63
	MaxSubdomain = 253
)

const labelPattern = `^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`

var label = regexp.MustCompile(labelPattern)

// LabelPattern is the grammar of a DNS-1123 label as a regular expression.
func LabelPattern() string { return labelPattern }

// IsLabel reports whether s is a DNS-1123 label of at most MaxLabel characters.
func IsLabel(s string) bool {
	return len(s) <= MaxLabel && label.MatchString(s)
}

// IsSubdomain reports whether s is a DNS-1123 subdomain: dot-separated labels, each a DNS-1123
// label, within MaxSubdomain characters.
func IsSubdomain(s string) bool {
	if len(s) > MaxSubdomain {
		return false
	}
	for _, l := range strings.Split(s, ".") {
		if !IsLabel(l) {
			return false
		}
	}
	return true
}
