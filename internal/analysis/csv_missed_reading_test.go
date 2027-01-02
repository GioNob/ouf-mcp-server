package analysis

import (
	"encoding/json"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

func TestCSVMissedReading(t *testing.T) {
	t.Setenv(manifest.CodelistSetting, "true")
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(readerSetting, "true")
	const fix = " nel file la colonna può avere questo tipo"
	for _, tc := range []struct{ counts, want string }{
		{`{"nonNullCount":300,"DATE_DMY_V1":{"validCount":296,"invalidCount":4}}`, "testo: 4 celle su 300 non si leggono come data (giorno/mese/anno), correggendole" + fix},
		{`{"nonNullCount":50,"INTEGER_V1":{"validCount":49,"invalidCount":1}}`, "testo: 1 cella su 50 non si legge come numero intero, correggendola" + fix},
		// Accepted, fully read, mostly text, a code, an empty column.
		{`{"nonNullCount":300,"partial":true,"DATE_DMY_V1":{"validCount":298,"invalidCount":2}}`, ""},
		{`{"nonNullCount":300,"DATE_DMY_V1":{"validCount":300}}`, ""},
		{`{"nonNullCount":300,"INTEGER_V1":{"validCount":150,"invalidCount":150}}`, ""},
		{`{"nonNullCount":300,"INTEGER_V1":{"validCount":296,"invalidCount":4,"leadingZeroCount":12}}`, ""},
		{`{"nonNullCount":300,"INTEGER_V1":{"validCount":296,"invalidCount":4,"overLimitCount":1}}`, ""},
		{`{"nonNullCount":0}`, ""},
	} {
		var b CSVBinding
		if err := json.Unmarshal([]byte(`{"pin":{"typedColumns":{"contract":"ouf.csv-reader-proofs.v3","proofHash":"private"}},"readerProofs":{"columns":[`+tc.counts+`]}}`), &b); err != nil {
			t.Fatal(err)
		}
		open := []TableItem{{Disposition: TableDisposition{Kind: "OPEN"}}}
		if got := b.CSVMissedReading(0); got != tc.want || b.CSVReadings(open)[0].Reading != tc.want {
			t.Errorf("%s: %q", tc.counts, got)
		}
		if b.CSVReadings([]TableItem{{Disposition: TableDisposition{Kind: "EXCLUDE"}}})[0].Reading != "" || b.CSVMissedReading(1) != "" || (*CSVBinding)(nil).CSVMissedReading(0) != "" {
			t.Error("unwanted reading")
		}
	}
}
