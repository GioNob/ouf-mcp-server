package nextstep

import (
	"maps"
	"unicode/utf8"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// The alternatives are completed with the authorized anchor, type codes
// and page size. Neither alternative sends the inverse IRI to UDP.
func referenceDirections(input, owner Object) Object {
	d, _ := owner["definition"].(Object)
	main, _ := d["iri"].(string)
	inverse, _ := d["inverseIri"].(string)
	revision, _ := d["revisionId"].(string)
	pub, _ := input["publicationSetId"].(string)
	if owner["artifact_type"] != "RELATIONSHIP" || owner["status"] != "ACTIVE" || d["contract"] != "ReferenceDefinitionV1" ||
		!analysis.CanonicalUUID(revision) || !analysis.CanonicalUUID(pub) || owner["publication_set_id"] != pub || input["revisionId"] != revision || owner["revision_id"] != revision ||
		owner["semantic_id"] != input["semanticId"] || input["semanticId"] != main || !analysis.ValidCSVClassIRI(main) || !analysis.ValidCSVClassIRI(inverse) || main == inverse || utf8.RuneCountInString(main) > 256 || utf8.RuneCountInString(inverse) > 256 {
		return nil
	}
	const reason = "SEMANTIC_REFERENCE_READ"
	const tool = "urban.object.related_search"
	return draftDecision(reason, "Scegli il verso del collegamento e completa la ricerca con l’oggetto di partenza, i tipi autorizzati e il limite.", []Object{
		alternative(tool, Object{"relationIri": main, "direction": "OUTBOUND"}, reason, "Dall’oggetto di origine a quelli che cita."),
		alternative(tool, Object{"relationIri": main, "direction": "INBOUND"}, reason, "Per la relazione inversa parti dalla destinazione e cerca gli oggetti che la citano."),
	})
}

func ReferenceReview(next Object, practice string) {
	origin := orchestration.TableReviewOrigin()
	if origin == "" {
		return
	}
	msg, _ := next["userMessage"].(string)
	if practice != "" {
		if !analysis.CanonicalUUID(practice) {
			return
		}
		msg += " Per verificare e confermare le regole dei collegamenti apri la scheda riservata " + origin + "/trusted-human/onboarding/?practice=" + practice
	} else {
		msg += " Per esaminare i dubbi apri la pagina riservata " + origin + "/trusted-human/reference-doubts/"
	}
	next["userMessage"] = msg
}

func (e Engine) relatedPage(tool string, input, owner Object) Object {
	if owner["partial"] == true || owner["truncated"] == true {
		cursor, _ := owner["nextCursor"].(string)
		args := maps.Clone(input)
		args["continuation"] = cursor
		if cursor == "" || cursor == input["continuation"] || e.Valid == nil || !e.Valid(tool, args) {
			return ManualBlock("OWNER_RESULT_INVALID", "La consultazione è incompleta. Non posso verificare la pagina successiva.", "OPERATOR")
		}
		n := e.apiCall("UDP_NEXT_PAGE", tool, args)
		n["userMessage"] = "La consultazione è incompleta. Continuo dalla pagina successiva."
		return n
	}
	n := apiDone("RELATED_OBJECTS_READ", "Consultazione completata per i collegamenti confermati che puoi vedere.", "SUCCEEDED")
	ReferenceReview(n, "")
	return n
}
