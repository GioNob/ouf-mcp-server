package analysis

import (
	"testing"

	"github.com/google/uuid"
)

// The shared contract bounds labels only by length. Refusing one refuses the
// whole batch, so an ordinary colon must not look like an identifier.
func TestColumnLabels(t *testing.T) {
	h := columnHit{Path: []string{"urn:test:p"}, SemanticID: "urn:test:p", Revision: uuid.NewString(), Version: "1", Reader: textReader, Reasons: []string{"PROPERTY_LABEL"}}
	for label, want := range map[string]bool{
		"Stato:attivo": true, "Rapporto (uomini:donne)": true, "Scala:1:5000 → Foglio": true,
		"urn:test:p": false, "Vedi https://example.invalid/p": false, "(URN:test:p)": false, "PROPERTY_LABEL": false, "a\nb": false, " ": false,
	} {
		h.Label = label
		if h.valid(3, csvReaders[readerContract]) != want {
			t.Error(label)
		}
	}
}
