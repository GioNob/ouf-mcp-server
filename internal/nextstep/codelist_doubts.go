package nextstep

import (
	"encoding/json"
	"fmt"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

// The observation is already projected: only counts and column titles.
func doubtsNext(input, obs Object) Object {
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
	if notice {
		return apiDone("DOUBTS_NOTICE", found+" Puoi vederli e deciderli quando vuoi: basta chiedermelo.", "SUCCEEDED")
	}
	origin := analysis.TableReviewOrigin()
	if origin == "" {
		return ManualBlock("DOUBTS_PAGE_UNAVAILABLE", found+" L’indirizzo della scheda non è configurato in questa installazione.", "OPERATOR")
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
