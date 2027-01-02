package nextstep

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

func serviceWaitEngine(t *testing.T, now time.Time) Engine {
	t.Helper()
	e := csvTestEngine(t)
	e.Now, e.Binding, e.PollIntervalSeconds = func() time.Time { return now }, []byte("person"), 5
	e.Signer, _ = NewSigner(make([]byte, 32))
	return e
}

func requireServiceWait(t *testing.T, name string, next Object) {
	t.Helper()
	msg := fmt.Sprint(next["userMessage"])
	if action := next["action"]; action != "POLL" && action != "CALL_TOOL" {
		t.Error(name, "is not a continuation", next)
	}
	if !strings.Contains(msg, "in attesa di un servizio") || !strings.Contains(msg, "riparte da sola") {
		t.Error(name, msg)
	}
	for _, wrong := range []string{"operatore", "autorizzazioni", "Verifica il catalogo"} {
		if strings.Contains(msg, wrong) {
			t.Error(name, "sends the person elsewhere:", msg)
		}
	}
}

func TestServiceWaitIsReadableInEveryStation(t *testing.T) {
	now := time.Date(2026, 12, 23, 20, 0, 0, 0, time.UTC)
	e, id, end := serviceWaitEngine(t, now), strings.Repeat("a", 64), now.Add(48*time.Hour)
	for _, offers := range []*analysis.CSVMeaningOffers{nil, {}} {
		for _, r := range []analysis.CSVRevision{
			{State: analysis.CSVPrepared, ServiceWait: true, ConsecutiveFailures: 2},
			{State: analysis.CSVUncertain, ServiceWait: true, ConsecutiveFailures: 2},
			{State: "VERIFYING", ServiceWait: true, OwnerWait: true},
		} {
			r.MeaningOffers, r.Due = offers, now.Add(time.Minute)
			station, next := e.CSVNext(id, analysis.CSVPin{}, r, end)
			if station != "VERIFY" {
				t.Error(r.State, station)
			}
			requireServiceWait(t, r.State, next)
		}
		// The wait is over: the ordinary message returns.
		_, next := e.CSVNext(id, analysis.CSVPin{}, analysis.CSVRevision{State: "VERIFYING", ServiceWait: true, MeaningOffers: offers}, end)
		if strings.Contains(fmt.Sprint(next["userMessage"]), "attesa di un servizio") {
			t.Error("the wait outlived its cause", next["userMessage"])
		}
	}
	for _, retry := range []analysis.CSVMeaningRetry{
		{Attempts: 3, ServiceWait: true, Due: now.Add(time.Minute), Deadline: end},
		{Stop: "ANALYSIS_OPERATION_HELD", Deadline: end},
	} {
		d := analysis.TableDraft{AnalysisID: id}
		d.RowClass.MeaningRetry = &retry
		d.Items = []analysis.TableItem{{Name: "a", Disposition: analysis.TableDisposition{Kind: "CANDIDATE", ReasonCode: analysis.CSVMeaningLookup}}}
		if !d.Items[0].Disposition.NeedsMeaning() {
			t.Fatal("fixture")
		}
		requireServiceWait(t, "labels", e.CSVMeaningDecision(d))
	}
}

func TestCorrectionKeepsPublicReason(t *testing.T) {
	for reason, fragment := range map[string]string{
		"CSV_READER_LEADING_ZERO":  "zeri iniziali",
		"CSV_TYPED_NOT_NEGOTIATED": "non è abilitata",
		"UDP_STORE_FULL":           "spazio",
		"CSV_FUTURE_PUBLIC_REASON": "CSV_FUTURE_PUBLIC_REASON",
	} {
		if message := CSVCorrection(reason); !strings.Contains(message, fragment) || strings.Contains(message, "chiave locale") {
			t.Error(reason, message)
		}
	}
	if message := CSVCorrection("private row: 123"); strings.Contains(message, "123") {
		t.Fatal(message)
	}
}

func TestCSVStoredRefusalKeepsReason(t *testing.T) {
	for reason, fragment := range map[string]string{
		"CSV_READER_LIMIT":           "dimensioni della tabella e dei numeri",
		"CSV_POINT_REQUIRES_LAT_LON": "latitudine e longitudine",
		"GROUP_OVERLAP":              "più gruppi",
	} {
		message := csvRefusal(analysis.CSVRevision{State: analysis.CSVRefused, Reasons: []string{reason}})
		if !strings.Contains(message, fragment) || strings.Contains(message, "512") || !strings.Contains(message, "Rileggo") {
			t.Error(reason, message)
		}
	}
}

func TestExplainedRefusalNamesTheCorrection(t *testing.T) {
	now := time.Date(2026, 12, 23, 20, 0, 0, 0, time.UTC)
	e, id := serviceWaitEngine(t, now), strings.Repeat("a", 64)
	for _, state := range []string{analysis.CSVRefused, "STALE"} {
		for _, offers := range []*analysis.CSVMeaningOffers{nil, {}} {
			for code, want := range map[string]string{"KEY_INCOMPLETE": "distinguono le righe", "NODE_KEY": "oggetti collegati", "SEM_TERM_NOT_IN_RELEASE": "alcune colonne"} {
				station, next := e.CSVNext(id, analysis.CSVPin{}, analysis.CSVRevision{State: state, Reasons: []string{code}, MeaningOffers: offers}, now.Add(time.Hour))
				msg := fmt.Sprint(next["userMessage"])
				if station != "PROPOSE" || next["action"] == "BLOCKED" || !strings.Contains(msg, want) || !strings.Contains(msg, code) || !strings.Contains(msg, "conservate") {
					t.Error(state, code, offers != nil, station, msg)
				}
			}
		}
	}
	if msg := csvRefusal(analysis.CSVRevision{State: "STALE", Reasons: []string{"INTERNAL_DETAIL"}}); msg != "" {
		t.Error("an unknown reason reached the person", msg)
	}
}
