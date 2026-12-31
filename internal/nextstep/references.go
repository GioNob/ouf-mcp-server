package nextstep

import (
	"maps"
	"strings"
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
	definition, _ := d["definitionId"].(string)
	pub, _ := input["publicationSetId"].(string)
	semanticID, _ := input["semanticId"].(string)
	// The pinned local artifact governs the relation. Its identifier is
	// neither the traversal selector nor evidence of the inverse.
	if owner["artifact_type"] != "RELATIONSHIP" || owner["status"] != "ACTIVE" || d["contract"] != "ReferenceDefinitionV1" ||
		!analysis.ReferenceUUID(definition) || !analysis.ReferenceUUID(revision) || !analysis.ReferenceUUID(pub) ||
		owner["publication_set_id"] != pub || input["revisionId"] != revision || owner["revision_id"] != revision ||
		!analysis.ValidTableReference(semanticID) || owner["semantic_id"] != semanticID ||
		!analysis.ValidCSVClassIRI(main) || !analysis.ValidCSVClassIRI(inverse) || main == inverse || utf8.RuneCountInString(main) > 256 || utf8.RuneCountInString(inverse) > 256 {
		return nil
	}
	const reason = "SEMANTIC_REFERENCE_READ"
	const tool = "urban.object.related_search"
	return draftDecision(reason, "Scegli il verso del collegamento e completa la ricerca con l’oggetto di partenza, i tipi autorizzati e il limite.", []Object{
		alternative(tool, Object{"relationIri": main, "direction": "OUTBOUND"}, reason, "Dall’oggetto di origine a quelli che cita."),
		alternative(tool, Object{"relationIri": main, "direction": "INBOUND"}, reason, "Per la relazione inversa parti dalla destinazione e cerca gli oggetti che la citano."),
	})
}

const referenceReviewPath = "/trusted-human/onboarding/references/?practice="

func ReferenceReview(next Object, practice string) {
	origin := orchestration.TableReviewOrigin()
	if origin == "" || !analysis.ReferenceUUID(practice) {
		return
	}
	msg, _ := next["userMessage"].(string)
	if next["action"] == "WAIT_FOR_HUMAN" {
		// In review the challenge already contains the questions. Keep
		// the signed wait, its expiry and the single authenticated link.
		human, _ := next["human"].(Object)
		if link, _ := human["reviewUrl"].(string); link != "" && human["decisionKind"] == "APPROVE_OR_REJECT" {
			msg = strings.TrimSpace(strings.TrimSuffix(msg, "\nLink: "+link))
			setWaitMessage(next, need(msg), need("Nella stessa scheda verifica anche i collegamenti fra elenchi."))
		}
		return
	}
	// The count that follows a publication is part of its ending.
	if next["action"] != "DONE" && (next["action"] != "CALL_TOOL" || next["reasonCode"] != "CSV_VISIBLE") {
		return
	}
	link := origin + referenceReviewPath + practice
	notice := says(rankPage, "Verifica i collegamenti fra elenchi nella pagina riservata "+link, "Verifica i collegamenti qui "+link)
	// When the full summary does not fit, preserve its management address.
	brief := publishedBrief
	if i := strings.LastIndexByte(msg, ' '); i >= 0 && analysis.PublishedDataLink(practice, msg[i+1:]) {
		brief += msg[i:]
	}
	next["userMessage"], _ = compose(messageMax, says(rankIntro, msg, brief), notice)
}

func (e Engine) relatedPage(tool string, input, owner Object) Object {
	_, hasCursor := owner["nextCursor"]
	if owner["truncated"] == true && owner["partial"] == false && !hasCursor {
		return apiDone("RELATED_OBJECTS_READ", "Elenco incompleto. Ci sono altri collegamenti, ma non è disponibile una pagina successiva.", "SUCCEEDED")
	}
	if owner["partial"] == true || owner["truncated"] == true {
		cursor, _ := owner["nextCursor"].(string)
		args := maps.Clone(input)
		args["continuation"] = cursor
		if cursor == "" || cursor == input["continuation"] || e.Valid == nil || !e.Valid(tool, args) {
			return ManualBlock("OWNER_RESULT_INVALID", "La consultazione è incompleta. Non posso verificare la pagina successiva.", "OPERATOR")
		}
		n := e.apiCall("UDP_NEXT_PAGE", tool, args)
		n["userMessage"] = "Elenco incompleto. Continuo dalla pagina successiva."
		return n
	}
	return apiDone("RELATED_OBJECTS_READ", "Consultazione completata per i collegamenti confermati che puoi vedere.", "SUCCEEDED")
}
