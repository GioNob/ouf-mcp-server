package kernel

import (
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
)

func TestChatTellsHowMuchTooLargeAFileIs(t *testing.T) {
	const rows = "Il file CSV ha 120.000 righe, ma questa installazione ne accetta al massimo 100.000. Dividilo in file più piccoli e caricali uno alla volta, oppure chiedi all'amministratore di aumentare il limite."
	const cells = "Il file CSV ha 2.100.000 celle, contate come righe per colonne, ma questa installazione ne accetta al massimo 2.000.000. Dividilo in file più piccoli e caricali uno alla volta, oppure chiedi all'amministratore di aumentare il limite."
	for _, text := range []string{rows, cells} {
		page := nextstep.Object{"status": "FAILED", "errorCode": "ONB_FILE_LIMIT_EXCEEDED", "message": text}
		chatProjection(page)
		if page["message"] != text || page["errorCode"] != "ONB_FILE_LIMIT_EXCEEDED" {
			t.Fatal(page)
		}
	}
	// Any other text of the owner may hold what is in the file.
	for name, page := range map[string]nextstep.Object{
		"other text":   {"errorCode": "ONB_FILE_LIMIT_EXCEEDED", "message": "private-fixture"},
		"added before": {"errorCode": "ONB_FILE_LIMIT_EXCEEDED", "message": "private-fixture " + rows},
		"added after":  {"errorCode": "ONB_FILE_LIMIT_EXCEEDED", "message": rows + " private-fixture"},
		"added line":   {"errorCode": "ONB_FILE_LIMIT_EXCEEDED", "message": rows + "\n"},
		"other code":   {"errorCode": "ONB_FILE_PROFILE_FAILED", "message": rows},
		"no code":      {"message": rows},
		"not text":     {"errorCode": "ONB_FILE_LIMIT_EXCEEDED", "message": []any{rows}},
	} {
		chatProjection(page)
		if _, kept := page["message"]; kept {
			t.Fatal(name, page)
		}
	}
}
