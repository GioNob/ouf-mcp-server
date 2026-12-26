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

func csvAdviceRank(s analysis.CSVSummary) int {
	if s.VersionCounts != nil {
		return rankAdvice
	}
	return rankDo
}

func csvVersionPieces(c *analysis.CSVVersionCounts) []piece {
	verb := "pubblicato"
	if c.Destination.Mode == "REPLACE" {
		verb = "aggiornato"
	}
	out := []piece{says(rankVersion, "L’elenco è stato "+verb+".", "Elenco "+verb+".")}
	if held := countedRows(c.HeldRows, "riga ferma", "righe ferme"); held != "" {
		out = append(out, says(rankHeld, held+" in attesa di correzione.", held+"."))
	}
	add := func(rank int, n int64, one, many, detail string) {
		if n == 0 {
			return
		}
		long := countedRows(n, "oggetto "+one, "oggetti "+many)
		out = append(out, says(rank, long+detail+".", countedRows(n, one, many)+"."))
	}
	add(rankChanges, c.New, "nuovo", "nuovi", "")
	add(rankChanges, c.Ceased, "cessato", "cessati", "")
	add(rankChanges, c.Kept, "conservato", "conservati", " nell’ultima versione valida")
	add(rankRows, c.Recognized, "riconosciuto", "riconosciuti", "")
	add(rankRows, c.Returned, "rientrato", "rientrati", "")
	return out
}
