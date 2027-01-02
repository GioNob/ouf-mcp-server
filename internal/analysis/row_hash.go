package analysis

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"github.com/GioNob/ouf-mcp-server/internal/rowjson"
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
	if err := rowjson.Append(&b, args); err != nil {
		return nil, ErrInvalid
	}
	return b.Bytes(), nil
}

func rowHash(v any) (string, error) {
	h, e := rowjson.Hash(v)
	if e != nil {
		return "", ErrInvalid
	}
	return h, nil
}
