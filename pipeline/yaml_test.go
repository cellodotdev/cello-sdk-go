package pipeline

import (
	"strings"
	"testing"
)

func TestQuote(t *testing.T) {
	cases := []struct {
		in, want string
	}{
		{"yes", `"yes"`},
		{`a"b`, `"a\"b"`},
		{`back\slash`, `"back\\slash"`},
		{"line\nbreak", `"line\nbreak"`},
		{"\u0085", `"\u0085"`},
		{"\ufeff", `"\ufeff"`},
		{"\ufffe\uffff", `"\ufffe\uffff"`}, // valid UTF-8, but not characters YAML accepts
		{"<&>", `"<&>"`},
	}
	for _, tc := range cases {
		got, err := quote(tc.in)
		if err != nil {
			t.Fatalf("quote(%q): %v", tc.in, err)
		}
		if got != tc.want {
			t.Errorf("quote(%q) = %s, want %s", tc.in, got, tc.want)
		}
	}
}

func TestQuoteRejectsInvalidUTF8(t *testing.T) {
	if _, err := quote("\xff"); err == nil {
		t.Fatal("quote of invalid UTF-8 succeeded, want an error")
	}
}

// The writer must keep hostile keys and values inert on its own; Marshal's validation rejects most
// of them before they get here (see TestLabelAndAnnotationRules), so the test calls marshal.
func TestHostileLabelsStayQuoted(t *testing.T) {
	p := validBase()
	p.Labels = map[string]string{
		"yes":    "true",
		"a: b":   "v",
		"inject": "x\n  evil: true",
	}
	out, err := marshal(p)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	text := string(out)
	for _, want := range []string{
		`    "yes": "true"` + "\n",
		`    "a: b": "v"` + "\n",
		`    "inject": "x\n  evil: true"` + "\n",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("output lacks %q:\n%s", want, text)
		}
	}
	for line := range strings.SplitSeq(text, "\n") {
		if line == "  evil: true" {
			t.Fatalf("label value escaped its quotes and became a field:\n%s", text)
		}
	}
}
