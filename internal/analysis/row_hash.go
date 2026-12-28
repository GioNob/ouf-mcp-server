package analysis

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"unicode/utf16"
)

// The v2 admission fingerprint covers Arguments only. The Gateway signs the
// complete dispatch separately, including TableContext where applicable.
func csvArgumentsHash(raw []byte) (string, error) {
	data, err := canonicalCSVArguments(raw)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", sha256.Sum256(data)), nil
}

func canonicalCSVArguments(raw []byte) ([]byte, error) {
	if !ValidEvidenceJSON(raw) {
		return nil, ErrInvalid
	}
	args := previewObject(raw)
	if args == nil {
		return nil, ErrInvalid
	}
	var b bytes.Buffer
	if err := appendRowJSON(&b, args); err != nil {
		return nil, err
	}
	return b.Bytes(), nil
}

// rowHash implements the integer-only canonical form of ouf.row-model.v1.
// encoding/json orders UTF-8 bytes and escapes HTML and line separators.
func rowHash(v any) (string, error) {
	var b bytes.Buffer
	if err := appendRowJSON(&b, v); err != nil {
		return "", err
	}
	return fmt.Sprintf("sha256:%x", sha256.Sum256(b.Bytes())), nil
}

func rowString(b *bytes.Buffer, s string) {
	b.WriteByte('"')
	for _, r := range s {
		switch r {
		case '"', '\\':
			b.WriteByte('\\')
			b.WriteRune(r)
		case '\n':
			b.WriteString("\\n")
		case '\r':
			b.WriteString("\\r")
		case '\t':
			b.WriteString("\\t")
		case '\b':
			b.WriteString("\\b")
		case '\f':
			b.WriteString("\\f")
		default:
			if r < 32 {
				fmt.Fprintf(b, "\\u%04x", r)
			} else {
				b.WriteRune(r)
			}
		}
	}
	b.WriteByte('"')
}

func appendRowJSON(b *bytes.Buffer, v any) error {
	switch x := v.(type) {
	case map[string]any:
		b.WriteByte('{')
		keys := slices.SortedFunc(maps.Keys(x), func(a, b string) int { return slices.Compare(utf16.Encode([]rune(a)), utf16.Encode([]rune(b))) })
		for i, k := range keys {
			if i > 0 {
				b.WriteByte(',')
			}
			rowString(b, k)
			b.WriteByte(':')
			if err := appendRowJSON(b, x[k]); err != nil {
				return err
			}
		}
		b.WriteByte('}')
	case []any:
		b.WriteByte('[')
		for i, e := range x {
			if i > 0 {
				b.WriteByte(',')
			}
			if err := appendRowJSON(b, e); err != nil {
				return err
			}
		}
		b.WriteByte(']')
	case string:
		rowString(b, x)
	case bool:
		b.WriteString(strconv.FormatBool(x))
	case nil:
		b.WriteString("null")
	case json.Number:
		n, err := x.Int64()
		if err != nil || n <= -(1<<53) || n >= 1<<53 {
			return ErrInvalid
		}
		b.WriteString(strconv.FormatInt(n, 10))
	default:
		return ErrInvalid
	}
	return nil
}
