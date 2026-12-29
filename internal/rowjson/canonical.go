// Package rowjson is the shared canonical encoding of public owner documents.
package rowjson

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"unicode/utf16"
)

var ErrInvalid = errors.New("invalid canonical JSON value")

// Hash implements the integer-only canonical form of ouf.row-model.v1.
// encoding/json orders UTF-8 bytes and escapes HTML and line separators.
func Hash(v any) (string, error) {
	var b bytes.Buffer
	if err := Append(&b, v); err != nil {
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

func Append(b *bytes.Buffer, v any) error {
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
			if err := Append(b, x[k]); err != nil {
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
			if err := Append(b, e); err != nil {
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
