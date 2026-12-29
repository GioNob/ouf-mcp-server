package nextstep

import (
	"encoding/json"
	"fmt"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

// The observation is already projected: only counts and column titles.
func (e Engine) doubtsNext(input, obs Object) Object {
	notice := input["view"] == "NOTICE"
	values, rows := doubtCount(obs["valueCount"]), doubtCount(obs["rowCount"])
	if notice && obs["notice"] != true || values == 0 {
		message := "Non ci sono valori dubbi da decidere."
		if notice {
			message = "Nessun avviso sui valori dubbi. Prosegui senza parlarne."
		}
		return apiDone("DOUBTS_NONE", message, "SUCCEEDED")
	}
	found := fmt.Sprintf("Ci sono valori dubbi: %d valori in %d righe.", values, rows)
	if values == 1 {
		found = fmt.Sprintf("C’è un valore dubbio, in %d righe.", rows)
	}
	if obs["columnsTruncated"] == true {
		columns, _ := obs["doubts"].([]any)
		found += fmt.Sprintf(" I dubbi riguardano almeno %d colonne. L'elenco è incompleto.", len(columns))
	}
	if e.CanDecideDoubts == nil || !e.CanDecideDoubts() {
		return apiDone("DOUBTS_ASSIGNED", found+" Se ne occupa il responsabile dei vocabolari.", "SUCCEEDED")
	}
	origin := analysis.TableReviewOrigin()
	if origin == "" {
		return ManualBlock("DOUBTS_PAGE_UNAVAILABLE", found+" La scheda non è disponibile. Deve intervenire l’operatore.", "OPERATOR")
	}
	if notice {
		return apiDone("DOUBTS_NOTICE", found+" Puoi decidere nella scheda riservata.", "SUCCEEDED")
	}
	return apiDone("DOUBTS_PAGE", found+" Puoi deciderli qui: "+origin+"/trusted-human/codelist-doubts/", "SUCCEEDED")
}

func doubtCount(value any) int64 {
	switch n := value.(type) {
	case json.Number:
		count, _ := n.Int64()
		return count
	case float64:
		return int64(n)
	}
	return 0
}
