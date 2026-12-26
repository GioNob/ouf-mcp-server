package nextstep

import (
	"fmt"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

func versionNumbers(c *analysis.CSVVersionCounts) string {
	return fmt.Sprintf("Oggetti riconosciuti %d, nuovi %d, rientrati %d, cessati %d. Per %d conserviamo l’ultima versione valida. Righe ferme %d.", c.Recognized, c.New, c.Returned, c.Ceased, c.Kept, c.HeldRows)
}

func CSVVersionReview(next Object, c *analysis.CSVVersionCounts) {
	if next["action"] != "WAIT_FOR_HUMAN" {
		return
	}
	setWaitMessage(next, need("Controlla le differenze nella pagina protetta prima di approvare."), extra(versionNumbers(c)))
}

func CSVVersionSummary(next Object, c *analysis.CSVVersionCounts) {
	if next["action"] != "DONE" || c == nil {
		return
	}
	msg, _ := next["userMessage"].(string)
	intro := "L’elenco è stato pubblicato. "
	if c.Destination.Mode == "REPLACE" {
		intro = "L’elenco è stato aggiornato. "
	}
	if runes(intro+versionNumbers(c)+" "+msg) <= csvMessageMax {
		next["userMessage"] = intro + versionNumbers(c) + " " + msg
	}
}
