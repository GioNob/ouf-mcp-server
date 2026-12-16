package kernel

import (
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/google/uuid"
)

// Every read of the chat must leave more verified work than before, whatever
// the width of the table and the time between two reads. Both admission
// limits apply, proofs last 15 minutes and Semantic refuses the expired ones.
// The cost of a step grows with the table, so the widest tables run
// only with OUF_TEST_CSV_FULL=1. 511 columns and the code reach the limit.
func TestCSVPace(t *testing.T) {
	for _, k := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CSVMissingTermsSetting, manifest.CSVLocalKeySetting, analysis.FileUnitBatchSetting} {
		t.Setenv(k, "true")
	}
	for _, size := range []int{1, 12, 40, 100, 200, 511} {
		for _, published := range []string{"tutti", "zero"} {
			for _, pause := range []time.Duration{0, 10 * time.Second, 30 * time.Second, 2 * time.Minute} {
				if os.Getenv("OUF_TEST_CSV_FULL") == "" && (size > 40 || size == 40 && published == "zero" && pause < 30*time.Second) {
					continue
				}
				t.Run(fmt.Sprint(published, "/", size, "/", pause), func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) { csvPace(t, published, size, pause) })
				})
			}
		}
	}
}

func csvPace(t *testing.T, published string, size int, pause time.Duration) {
	table := newJourney(t, published, size)
	snap, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	// The checksum covers the whole manifest at every step. Keep what is used.
	snap.Capabilities = slices.DeleteFunc(snap.Capabilities, func(c manifest.Capability) bool {
		return !strings.HasPrefix(c.CapabilityID, "ouf.semantic.") && !strings.HasPrefix(c.CapabilityID, "ouf.managed-source.") && !strings.HasPrefix(c.CapabilityID, "ouf.onboarding.")
	})
	store, owner, i := table.store, table.owner, table.identity
	store.start.Authority = analysis.BatchAuthorityBinding(i)
	store.draft.Start.Authority = store.start.Authority
	store.items[0].Disposition = analysis.TableDisposition{Kind: "EXCLUDE", Reason: "Codice interno"}
	ctx := analysis.WithBatchMandateGateway(t.Context(), pathMandate{&mandateTestIssuer{}, store.csvStore})
	c := analysis.Coordinator{Manifest: snap, Store: store, Service: table.svc}
	cmd := &analysis.CSVCommand{Action: "PROPOSE", AnalysisID: table.id, ExpectedRevision: store.draft.Revision, CommandKey: uuid.NewString(),
		Reading: analysis.CSVReading{Grain: "Una riga per sede", Reason: "Il campo distingue le righe.", Key: []string{"campo_0"}}}
	began := time.Now()
	rev, err := c.CSVStep(ctx, i, store.start, cmd)
	if err != nil {
		t.Fatal(err)
	}
	verified, cards, idle, turns := 0, 0, 0, 0
	for ; rev.State != "PASS"; turns++ {
		if turns > 4000 || rev.State == "HELD" {
			t.Fatal("no end", turns, rev.State, rev.Reasons, store.draft.Terms.Stage, rev.Due, owner.calls, owner.cards, owner.decided)
		}
		if rev.Due.After(time.Now()) {
			time.Sleep(time.Until(rev.Due))
		}
		time.Sleep(pause)
		before := analysis.Digest(store.draft.Terms)
		calls := owner.calls
		if rev, err = c.CSVAdvance(ctx, i, store.start); err != nil {
			t.Fatal(turns, err)
		}
		j := store.draft.Terms
		if j == nil {
			continue
		}
		if owner.cards != cards {
			cards, verified = owner.cards, 0 // A new catalog asks for a new check.
		}
		switch j.Stage {
		case "ASSESS":
			if j.Index < verified {
				t.Fatal("verification restarted", verified, j.Index)
			}
			verified = j.Index
		case "REVIEW":
			if !owner.decided && rev.Terms != nil && !rev.Terms.ChallengeEnd.IsZero() {
				owner.approve()
			}
		}
		if idle++; owner.calls > calls || analysis.Digest(j) != before {
			idle = 0
		}
		if idle > 1 {
			t.Fatal("no progress", j.Stage, j.Index)
		}
	}
	want := map[string]int{"zero": size + 1}[published]
	if owner.proposals != 1 || owner.approved != want || rev.Attempts > 8 {
		t.Fatal("proposals", owner.proposals, "approved", owner.approved, "attempts", rev.Attempts)
	}
	t.Log("turns", turns, "calls", owner.calls, "cards", owner.cards, "waits", store.window.refused, "time", time.Since(began).Round(time.Second))
}
