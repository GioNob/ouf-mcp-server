package analysis

import (
	"encoding/json"
	"strings"
	"unicode"
	"unicode/utf8"
)

type termUnit struct {
	Label string `json:"label"`
	IRI   string `json:"iri,omitempty"`
}

type termDetails struct {
	Datatype      string    `json:"datatype,omitempty"`
	Unit          *termUnit `json:"unit,omitempty"`
	VocabularyRef string    `json:"vocabularyRef,omitempty"`
}

func (u *termUnit) UnmarshalJSON(raw []byte) error {
	type wire termUnit
	if json.Unmarshal(raw, (*wire)(u)) != nil || strings.TrimSpace(u.Label) == "" || utf8.RuneCountInString(u.Label) > 256 || strings.ContainsFunc(u.Label, unicode.IsControl) {
		return ErrProfile
	}
	keys := []string{"label"}
	if u.IRI != "" {
		if !columnIRI(u.IRI) {
			return ErrProfile
		}
		keys = append(keys, "iri")
	}
	if _, ok := closedFields(raw, keys...); !ok {
		return ErrProfile
	}
	return nil
}

func (d termDetails) valid() bool {
	if d.VocabularyRef != "" {
		return columnIRI(d.VocabularyRef) && d.Datatype == "" && d.Unit == nil
	}
	return d.Datatype == "" && d.Unit == nil || columnIRI(d.Datatype)
}

func (h columnHit) closed(raw []byte, enabled bool) bool {
	keys := []string{"semanticId", "semanticVersion", "revisionId", "path", "label", "score", "reasons", "reader"}
	if enabled {
		if !h.termDetails.valid() {
			return false
		}
		if h.Datatype != "" {
			keys = append(keys, "datatype")
		}
		if h.Unit != nil {
			keys = append(keys, "unit")
		}
		if h.VocabularyRef != "" {
			keys = append(keys, "vocabularyRef")
		}
	}
	_, ok := closedFields(raw, keys...)
	return ok
}

// Keep the ordinary meaningOffers wire format. Only an artifact's own
// description is projected. Never expand a vocabulary or enumerate concepts.
func (d termDetails) describe(description string) string {
	var parts []string
	if d.Datatype != "" {
		name := d.Datatype[strings.LastIndexAny(d.Datatype, "/#:")+1:]
		switch name {
		case "integer", "int", "long", "nonNegativeInteger", "positiveInteger":
			name = "Numero intero"
		case "string":
			name = "Testo"
		case "decimal":
			name = "Numero decimale"
		}
		parts = append(parts, name)
		if d.Unit != nil {
			parts = append(parts, "Unità "+d.Unit.Label)
		}
	} else if d.VocabularyRef != "" {
		parts = append(parts, "Elenco")
	}
	if description != "" {
		parts = append(parts, description)
	}
	return strings.Join(parts, " · ")
}

func genericQuantity(label string) bool {
	switch meaningWords(columnHit{Label: label}.leafLabel()) {
	case "numero", "valore", "quantità", "quantita", "number", "value":
		return true
	}
	return false
}

const measureWarning = "Significato generico. Verifica che cosa misura il numero e in quale unità."
