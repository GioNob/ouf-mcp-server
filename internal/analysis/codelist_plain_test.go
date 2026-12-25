package analysis

import (
	"encoding/json"
	"testing"

	"github.com/google/uuid"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

// plainAnswer is the read of a checked table without vocabulary codes, as the
// private exchange returns it.
func plainAnswer(t *testing.T, analysis string, r CSVRevision, b *CSVBinding, status string) csvObject {
	t.Helper()
	plan, err := rowHash(previewObject(r.Basis)["plan"])
	if err != nil {
		t.Fatal(err)
	}
	return csvObject{"analysisId": analysis, "practiceRef": b.Pin.PracticeRef, "version": r.OwnerVersion + 1, "state": status,
		"evidenceVerified": true, "verifiedReceiptRef": uuid.NewString(), "verifiedCatalog": b.Pin.Catalog, "next": practiceDone("ROW_MODEL_RECORDED", "Stato della pratica aggiornato."),
		"model": csvObject{"contract": rowV2, "analysisId": b.ModelID, "revision": r.Revision, "result": csvObject{"status": status,
			"binding": csvObject{"basisHash": "sha256:" + Digest("private source"), "planHash": plan, "profileHash": b.Pin.ProfileHash}}}}
}

func TestPlainModelAttestation(t *testing.T) {
	t.Setenv(manifest.CodelistSetting, "true")
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://ths.invalid")
	d, items, reading := csvFixture(t)
	origin, err := BuildCSV(d, items, reading, nil)
	if err != nil {
		t.Fatal(err)
	}
	b := d.Start.CSV
	origin.OwnerVersion, origin.State = b.PracticeVersion+1, "VERIFYING"
	read := func(change func(csvObject)) (CSVRevision, error) {
		rev, reply := origin, plainAnswer(t, d.AnalysisID, origin, b, "PASS")
		if change != nil {
			change(reply)
		}
		raw, _ := json.Marshal(reply)
		return rev, rev.verified(d.Start, raw)
	}
	result := func(v csvObject) csvObject { return v["model"].(csvObject)["result"].(csvObject) }
	binding := func(v csvObject) csvObject { return result(v)["binding"].(csvObject) }

	for name, change := range map[string]func(csvObject){
		"plain": nil,
		"visibility": func(v csvObject) {
			v["visibilityUrl"] = "https://ths.invalid/trusted-human/published-data/?practice=" + b.Pin.PracticeRef
			v["publicColumns"] = 0
			v["closedByOther"] = "2026-12-25T10:00:00Z"
		},
		"published": func(v csvObject) {
			v["publishedDataUrl"] = "https://ths.invalid/trusted-human/published-data/?practice=" + b.Pin.PracticeRef
		},
		"blocked": func(v csvObject) { v["state"], result(v)["status"] = "BLOCKED", "BLOCKED" },
	} {
		if _, err := read(change); err != nil {
			t.Error(name, err)
		}
	}
	for name, change := range map[string]func(csvObject){
		"plan":     func(v csvObject) { binding(v)["planHash"] = "sha256:" + Digest("other") },
		"source":   func(v csvObject) { binding(v)["profileHash"] = "sha256:" + Digest("other") },
		"basis":    func(v csvObject) { binding(v)["basisHash"] = "other" },
		"status":   func(v csvObject) { result(v)["status"] = "BLOCKED" },
		"revision": func(v csvObject) { v["model"].(csvObject)["revision"] = 9 },
		"model":    func(v csvObject) { v["model"].(csvObject)["analysisId"] = uuid.NewString() },
		"extra":    func(v csvObject) { result(v)["approval"] = csvObject{} },
		"wrong origin": func(v csvObject) {
			v["visibilityUrl"] = "https://other.invalid/trusted-human/published-data/?practice=" + b.Pin.PracticeRef
		},
		"negative": func(v csvObject) { v["publicColumns"] = -1 },
		"too many": func(v csvObject) { v["publicColumns"] = origin.loadedColumns() + 1 },
		"fraction": func(v csvObject) { v["publicColumns"] = 0.5 },
		"unknown":  func(v csvObject) { v["unrecognized"] = true },
		"date":     func(v csvObject) { v["closedByOther"] = "PRIVATE" },
		"link":     func(v csvObject) { v["publishedDataUrl"] = 1 },
	} {
		if _, err := read(change); err == nil {
			t.Error("accepted", name)
		}
	}
	// The owner may check the same plan again under a later release.
	before := b.Pin.Catalog.PublicationSetID
	old := origin
	doc := previewObject(old.Basis)
	leaf := doc["plan"].(csvObject)["leaves"].([]any)[1].(csvObject)
	leaf["valueMapRef"] = "urn:test:map@" + before
	old.Basis, _ = json.Marshal(doc)
	later := *b
	later.Pin.Catalog.PublicationSetID = uuid.NewString()
	leaf["valueMapRef"] = "urn:test:map@" + later.Pin.Catalog.PublicationSetID
	next := old
	next.Basis, _ = json.Marshal(doc)
	raw, _ := json.Marshal(plainAnswer(t, d.AnalysisID, next, &later, "PASS"))
	var reply rowReadReply
	if json.Unmarshal(raw, &reply) != nil || old.verifyPlain(b, reply) != nil {
		t.Error("later release")
	}
	t.Setenv(manifest.CodelistSetting, "false")
	if _, err := read(nil); err == nil {
		t.Error("accepted while disabled")
	}
}
