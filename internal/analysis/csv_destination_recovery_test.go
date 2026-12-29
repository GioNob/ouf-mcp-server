package analysis

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

func TestCSVVersionClockChange(t *testing.T) {
	t.Setenv("OUF_DISPLAY_TIME_ZONE", "Europe/Rome")
	for _, month := range []time.Month{time.March, time.October} {
		for year := 2025; year <= 2028; year++ {
			last := time.Date(year, month+1, 0, 0, 30, 0, 0, time.UTC)
			at := last.AddDate(0, 0, -int(last.Weekday()))
			prefix := strings.Repeat("è", 256)
			a, b := listed(prefix+"a"), listed(prefix+"b")
			a.VisibleSince, b.VisibleSince = at.Format(time.RFC3339), at.Add(time.Hour).Format(time.RFC3339)
			lists, err := readCSVLists(wire255([]CSVList{a, b}))
			if err != nil {
				t.Fatal(err)
			}
			if !lists[0].since().Equal(at) || !lists[1].since().Equal(at.Add(time.Hour)) {
				t.Errorf("wrong labels at %v", at)
			}
		}
	}
}

func listed(name string) CSVList {
	return seenList(name, CSVDestination{"REPLACE", "csv-" + uuid.NewString(), uuid.NewString(), "bundle"})
}

func seenList(name string, d CSVDestination) CSVList {
	return CSVList{Destination: d, VisibleSince: "2026-12-26T17:03:09Z"}
}

func TestCSVVersionSameDate(t *testing.T) {
	a, b, d := listed("A"), listed("B"), listed("D")
	lists, err := readCSVLists(wire255([]CSVList{a, b, d}))
	if err != nil {
		t.Fatal(err)
	}
	s := CSVSelection{}
	s.offer(lists)
	if o := s.question("work", "").Options[1]; o.Number != 2 || o.Since.UTC().Format(time.RFC3339) != b.VisibleSince {
		t.Fatal(o)
	}
	good := string(wire255([]CSVList{d}))
	for _, change := range [][2]string{
		{`17:03:09Z`, `17:03:09.5Z`}, {`17:03:09Z`, `17:03:09+01:00`}, {`17:03:09Z`, `17:03Z`}, {`12-26T`, `02-30T`}, {`"2026-12-26T17:03:09Z"`, `null`}, {`,"visibleSince":"2026-12-26T17:03:09Z"`, ``},
	} {
		bad := strings.Replace(good, change[0], change[1], 1)
		if bad == good {
			t.Fatal("unchanged fixture", change)
		}
		if _, err := readCSVLists([]byte(bad)); err == nil {
			t.Error("accepted", change[1])
		}
	}
}

// Onboarding accepts these names. None may stop a person, and each list can
// still be chosen by its own token.
func TestCSVVersionAnyAcceptedName(t *testing.T) {
	id := uuid.NewString()
	names := []string{"export_" + id + ".csv", strings.Repeat("a", 64) + ".csv", id, "http: elenco", "pri\u200bmo.csv", "\u202egrid.csv", "\u200b", strings.Repeat("è", 255), "Primo", "Primo", "Primo (2)", "bundle"}
	var sent []map[string]any
	for _, n := range names {
		item := listed(n)
		sent = append(sent, map[string]any{"name": n, "visibleRows": 60, "destination": item.Destination, "visibleSince": item.VisibleSince})
	}
	lists, err := readCSVLists(wire255(sent))
	if err != nil || len(lists) != len(names) || strings.Contains(string(wire255(lists)), `"name"`) || strings.Contains(string(wire255(lists)), "visibleRows") {
		t.Fatal("private fields retained or list lost", err)
	}
	for n, item := range lists {
		s := CSVSelection{}
		s.offer(lists)
		if item.Destination != sent[n]["destination"] || !s.choose("work", s.token("work", item.Destination)) || *s.Selected != item.Destination {
			t.Fatal(n)
		}
	}
}

type interruptedStore struct {
	*selectionStore
	stop string
}

func (s *interruptedStore) SaveCSVSelection(ctx context.Context, scope Scope, b BatchStart, next CSVSelection) error {
	if next.State == s.stop {
		s.stop = ""
		return context.Canceled
	}
	return s.selectionStore.SaveCSVSelection(ctx, scope, b, next)
}

// The ledger has the answer, the opening does not. A restart closes with it.
func TestCSVVersionCurrentAfterCrash(t *testing.T) {
	vocabularies425(t, func(t *testing.T, profile string) {
		o, store, _ := versionFixture(t, profile)
		run := versionRun(t, o, &interruptedStore{store, "CURRENT"}, store)
		item := listed("Primo")
		d := item.Destination
		normal := o.execute
		opens := 0
		o.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			if r.RowOperation == orchestration.RowDestinations {
				return orchestration.GatewayResponse{Status: 200, Body: wire255([]CSVList{item})}, nil
			}
			if r.CapabilityID == csvOpen {
				opens++
				return liveResponse(csvObject{"state": "CURRENT", "sourceId": d.SourceID, "practiceRef": d.BasePracticeRef, "publicationRef": d.BasePublicationRef, "sequenceNo": 1}), nil
			}
			return normal(r)
		}
		_ = run("")
		var q *CSVQuestion
		if err := run(""); !errors.As(err, &q) {
			t.Fatal(err)
		}
		if err := run(q.Options[0].Token); !errors.Is(err, context.Canceled) || store.saved.Selection.State != "OPENING" {
			t.Fatal("not interrupted", err)
		}
		for range 2 {
			if err := run(q.Options[0].Token); !errors.Is(err, ErrCSVCurrent) || opens != 1 || store.saved.Selection.State != "CURRENT" {
				t.Fatal("lost outcome", err, opens, store.saved.Selection.State)
			}
		}
	})
}

// A success that is neither a practice nor the chosen list proves nothing. It
// must never read as CURRENT once the ledger has dropped its body.
func TestCSVVersionUnreadableOpening(t *testing.T) {
	vocabularies425(t, func(t *testing.T, profile string) {
		o, store, run := versionFixture(t, profile)
		item := listed("Primo")
		normal := o.execute
		o.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			if r.RowOperation == orchestration.RowDestinations {
				return orchestration.GatewayResponse{Status: 200, Body: wire255([]CSVList{item})}, nil
			}
			if r.CapabilityID == csvOpen {
				return liveResponse(csvObject{"state": "CURRENT", "sourceId": "csv-" + uuid.NewString(), "practiceRef": item.Destination.BasePracticeRef, "publicationRef": "bundle", "sequenceNo": 1}), nil
			}
			return normal(r)
		}
		_ = run("")
		var q *CSVQuestion
		if err := run(""); !errors.As(err, &q) {
			t.Fatal(err)
		}
		var wait *CSVOpeningWait
		if err := run(q.Options[0].Token); !errors.As(err, &wait) || store.saved.Selection.State != "OPENING" {
			t.Fatal("another list accepted", err, store.saved.Selection.State)
		}
	})
}

func TestCSVVersionTransientStatuses(t *testing.T) {
	for _, status := range []int{408, 425, 429, 500, 501, 502, 503, 504, 507, 599} {
		for _, opening := range []bool{false, true} {
			vocabularies425(t, func(t *testing.T, profile string) {
				synctest.Test(t, func(t *testing.T) {
					fixtureDay()
					o, store, run := versionFixture(t, profile)
					item := listed("Primo")
					source := item.Destination.SourceID
					oldSource := response255(owner255(t), "PIN_CSV_MIXED")["sourceId"].(string)
					normal := o.execute
					failed := 0
					fail := orchestration.GatewayResponse{Status: status, RetryAfter: "7", Body: []byte(`{"status":"WAITING","code":"SERVICE_UNAVAILABLE"}`)}
					o.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
						if (r.RowOperation == orchestration.RowDestinations) != opening && (opening && r.CapabilityID == csvOpen || !opening) && failed == 0 {
							failed++
							return fail, nil
						}
						if r.RowOperation == orchestration.RowDestinations {
							return orchestration.GatewayResponse{Status: 200, Body: wire255([]CSVList{item})}, nil
						}
						res, err := normal(r)
						res.Body = []byte(strings.ReplaceAll(string(res.Body), oldSource, source))
						return res, err
					}
					_ = run("")
					var wait *CSVOpeningWait
					var q *CSVQuestion
					err := run("")
					if !opening {
						if !errors.As(err, &wait) {
							t.Fatal(status, "lists", err, store.saved.Selection)
						}
						time.Sleep(time.Until(wait.Due()) + time.Second)
						err = run("")
					}
					if !errors.As(err, &q) {
						t.Fatal(status, "question", err)
					}
					err = run(q.Options[0].Token)
					if opening {
						if !errors.As(err, &wait) || store.saved.Selection.State != "OPENING" {
							t.Fatal(status, "opening", err, store.saved.Selection)
						}
						for n := range o.calls {
							if a := o.Attempt(uuid.MustParse(o.calls[n].AttemptID)); a != nil && a.AttemptState == "RUNNING" {
								a.AttemptState = "UNKNOWN" // Maintenance closes the lease.
							}
						}
						time.Sleep(time.Until(wait.Due()) + 2*time.Minute)
						err = run(q.Options[0].Token)
					}
					if err != nil || store.saved.CSV == nil {
						t.Fatal(status, "resume", err, store.saved.Selection)
					}
				})
			})
		}
	}
}

// The fixtures carry real dates. A bubble starts long before them.
func fixtureDay() { time.Sleep(time.Until(time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC))) }

func versionRun(t *testing.T, o *opening425, st Store, store *selectionStore) func(string) error {
	return func(choice string) error {
		_, err := versionStart(t, o, st, store, "", choice)
		return err
	}
}
