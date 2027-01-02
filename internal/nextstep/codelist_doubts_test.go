package nextstep

import (
	"strings"
	"testing"
)

func TestDoubtsTruncationMessage(t *testing.T) {
	n := (Engine{}).doubtsNext(Object{}, Object{"valueCount": float64(301), "rowCount": float64(501), "columnsTruncated": true, "doubts": make([]any, 200)})
	msg, _ := n["userMessage"].(string)
	if !strings.Contains(msg, "almeno 200 colonne") || !strings.Contains(msg, "301 valori in 501 righe") {
		t.Fatal(msg)
	}
}
