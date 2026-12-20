package pipeline

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"
)

// The manifest is written by a small emitter instead of a YAML library: the core
// module takes no dependencies (docs/adr/0001-stdlib-only-core.md), and the shape
// is fixed. The output is block style, two-space indented, with every string
// double-quoted.

// mapping is an ordered list of fields. Order is the order of the manifest.
type mapping []field

type field struct {
	key     string // a literal field name, or the raw text of a user map key
	userKey bool   // key is user-supplied and is quoted when written
	value   any    // string, int, int64, bool, mapping or sequence
}

// sequence is a list of scalars or mappings.
type sequence []any

func (m *mapping) put(key string, value any) {
	*m = append(*m, field{key: key, value: value})
}

// putUser adds an entry whose key comes from the user. Keys are quoted like values so
// that a key such as "yes" or one containing a colon stays a plain string.
func (m *mapping) putUser(key string, value any) {
	*m = append(*m, field{key: key, userKey: true, value: value})
}

// writeMapping writes m with its keys at column indent. When lead is set it replaces
// the indentation of the first line, which is how a sequence item's "- " joins its
// first key.
func writeMapping(b *strings.Builder, m mapping, indent int, lead string) error {
	for i, f := range m {
		prefix := strings.Repeat(" ", indent)
		if i == 0 && lead != "" {
			prefix = lead
		}
		if err := writeField(b, prefix, indent, f); err != nil {
			return err
		}
	}
	return nil
}

func writeField(b *strings.Builder, prefix string, indent int, f field) error {
	if f.userKey {
		q, err := quote(f.key)
		if err != nil {
			return fmt.Errorf("key %q: %w", f.key, err)
		}
		f.key = q
	}
	switch v := f.value.(type) {
	case string:
		q, err := quote(v)
		if err != nil {
			return fmt.Errorf("%s: %w", f.key, err)
		}
		b.WriteString(prefix + f.key + ": " + q + "\n")
	case int:
		b.WriteString(prefix + f.key + ": " + strconv.Itoa(v) + "\n")
	case int64:
		b.WriteString(prefix + f.key + ": " + strconv.FormatInt(v, 10) + "\n")
	case bool:
		b.WriteString(prefix + f.key + ": " + strconv.FormatBool(v) + "\n")
	case mapping:
		if len(v) == 0 {
			return nil
		}
		b.WriteString(prefix + f.key + ":\n")
		return writeMapping(b, v, indent+2, "")
	case sequence:
		if len(v) == 0 {
			return nil
		}
		b.WriteString(prefix + f.key + ":\n")
		return writeSequence(b, v, indent+2)
	default:
		return fmt.Errorf("yaml: %s: unsupported value %T", f.key, f.value)
	}
	return nil
}

// writeSequence writes items with their "- " at column indent.
func writeSequence(b *strings.Builder, s sequence, indent int) error {
	dash := strings.Repeat(" ", indent) + "- "
	for _, item := range s {
		switch v := item.(type) {
		case string:
			q, err := quote(v)
			if err != nil {
				return err
			}
			b.WriteString(dash + q + "\n")
		case int64:
			b.WriteString(dash + strconv.FormatInt(v, 10) + "\n")
		case mapping:
			if err := writeMapping(b, v, indent+2, dash); err != nil {
				return err
			}
		default:
			return fmt.Errorf("yaml: unsupported sequence item %T", item)
		}
	}
	return nil
}

// quote renders s as a double-quoted YAML scalar. encoding/json does the escaping;
// the few characters it leaves raw that YAML does not accept as printable are
// escaped here.
func quote(s string) (string, error) {
	if !utf8.ValidString(s) {
		return "", errors.New("string is not valid UTF-8")
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(s); err != nil {
		return "", err
	}
	out := strings.TrimSuffix(buf.String(), "\n")
	var b strings.Builder
	b.Grow(len(out))
	for _, r := range out {
		// C1 controls, the BOM, and U+FFFE and U+FFFF, which YAML reads as invalid characters.
		if (r >= 0x7f && r <= 0x9f) || r == 0xfeff || r == 0xfffe || r == 0xffff {
			fmt.Fprintf(&b, `\u%04x`, r)
			continue
		}
		b.WriteRune(r)
	}
	return b.String(), nil
}
