package analysis

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

// openingStore keeps every opening, like the database. The fixture has one.
type openingStore struct {
	*selectionStore
	stop   string // The save of this state is lost once.
	byID   map[string]BatchStart
	byKey  map[string]string
	active map[string]BatchMandateView
}

func (s *openingStore) load(id string) BatchStart {
	s.saved, s.selectionStore.active = s.byID[id], s.active[id]
	return s.saved
}
func (s *openingStore) keep() {
	s.byID[s.saved.ID], s.active[s.saved.ID] = s.saved, s.selectionStore.active
}
func (s *openingStore) LookupBatchStartCommand(_ context.Context, _ Scope, _, key, _ string) (BatchStart, bool, error) {
	id, found := s.byKey[key]
	if !found {
		return BatchStart{}, false, nil
	}
	return s.load(id), true, nil
}
func (s *openingStore) ReadBatchStart(_ context.Context, _ Scope, id, _ string) (BatchStart, error) {
	if _, found := s.byID[id]; !found {
		return BatchStart{}, ErrScope
	}
	return s.load(id), nil
}
func (s *openingStore) SaveBatchMandateStart(ctx context.Context, scope Scope, sum, key, intent string, b BatchStart, m BatchMandate) (BatchStart, error) {
	if old := s.load(b.ID); old.ID != "" && old.Mandate.StartRef != m.StartRef {
		return BatchStart{}, ErrConflict
	}
	out, err := s.selectionStore.SaveBatchMandateStart(ctx, scope, sum, key, intent, b, m)
	s.byKey[key] = b.ID
	s.keep()
	return out, err
}
func (s *openingStore) CommitBatchMandate(ctx context.Context, id string, m BatchMandate, v BatchMandateView, now time.Time) error {
	defer s.keep()
	return s.selectionStore.CommitBatchMandate(ctx, id, m, v, now)
}
func (s *openingStore) SaveCSVSelection(ctx context.Context, scope Scope, b BatchStart, next CSVSelection) error {
	s.load(b.ID)
	if next.State == s.stop {
		s.stop = ""
		return context.Canceled
	}
	defer s.keep()
	return s.selectionStore.SaveCSVSelection(ctx, scope, b, next)
}
func (s *openingStore) EarlierCSVAsked(context.Context, Scope, Profile) (bool, error) {
	for _, b := range s.byID {
		if b.Selection != nil && b.Selection.WasAsked() || b.Selection == nil && b.CSV != nil && (CSVSelection{Selected: b.CSV.Destination}).WasAsked() {
			return true, nil
		}
	}
	return false, nil
}

type openingChat struct {
	t     *testing.T
	o     *opening425
	st    *openingStore
	lists func() orchestration.GatewayResponse
	open  func() orchestration.GatewayResponse // Nil is the owner of the fixture.
	opens int
	first string
}

func newOpeningChat(t *testing.T, profile string, item CSVList) *openingChat {
	fixtureDay()
	o, store, _ := versionFixture(t, profile)
	chat := &openingChat{t: t, o: o, st: &openingStore{store, "", map[string]BatchStart{}, map[string]string{}, map[string]BatchMandateView{}}, first: uuid.NewString(),
		lists: func() orchestration.GatewayResponse {
			return orchestration.GatewayResponse{Status: 200, Body: wire255([]CSVList{item})}
		}}
	normal := o.execute
	o.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if r.RowOperation == orchestration.RowDestinations {
			return chat.lists(), nil
		}
		if r.CapabilityID == csvOpen {
			chat.opens++
			if chat.open != nil {
				return chat.open(), nil
			}
		}
		return normal(r)
	}
	return chat
}

func (c *openingChat) call(key, choice string) (BatchStart, error) {
	return versionStart(c.t, c.o, c.st, c.st.selectionStore, key, choice)
}

// ask repeats the command until the mandate is there and the question comes.
func (c *openingChat) ask(key string) *CSVQuestion {
	c.t.Helper()
	var err error
	var q *CSVQuestion
	for range 3 {
		if _, err = c.call(key, ""); errors.As(err, &q) {
			return q
		}
	}
	c.t.Fatal("no question", err)
	return nil
}

func restarted(t *testing.T, err error, code string) string {
	t.Helper()
	var refusal *CSVVersionRefusal
	if !errors.As(err, &refusal) || refusal.Code != code || refusal.Restart == "" {
		t.Fatalf("no way back to the file: %v, want %s", err, code)
	}
	if v, e := uuid.Parse(refusal.Restart); e != nil || v.Version() != 4 {
		t.Fatal("the contract of the plan refuses this key", refusal.Restart)
	}
	return refusal.Restart
}

// The mandate lasts a day and is never extended. An answer that comes later
// opens a new analysis of the same file, with a fresh proof and its own mandate.
func TestCSVVersionAnswerAfterMandate(t *testing.T) {
	vocabularies425(t, func(t *testing.T, profile string) {
		synctest.Test(t, func(t *testing.T) {
			c := newOpeningChat(t, profile, listed("Primo"))
			key, seen := c.first, map[string]bool{}
			old := c.ask(key).Options[0].Token
			for day := range 3 {
				before := c.st.saved
				seen[before.ID] = true
				time.Sleep(25 * time.Hour)
				_, err := c.call(key, old)
				next := restarted(t, err, CSVOpeningOver)
				if _, again := c.call(key, old); restarted(t, again, CSVOpeningOver) != next {
					t.Fatal("the way back changes")
				}
				issues := c.st.issues
				q := c.ask(next)
				after := c.st.saved
				if seen[after.ID] || c.st.issues != issues+1 || after.Mandate.StartRef == before.Mandate.StartRef || after.Mandate.Ref == before.Mandate.Ref || after.Reopened != day+1 {
					t.Fatal("not a new opening with its own mandate", day, c.st.issues-issues, after.Reopened)
				}
				if got := c.st.byID[before.ID].Mandate; got != before.Mandate {
					t.Fatal("the closed mandate has changed")
				}
				// The old command, or the file loaded again, leads to the open question.
				for _, choice := range []string{"", old} {
					if _, err = c.call(c.first, choice); restarted(t, err, CSVOpeningOver) != next {
						t.Fatal("two openings of one file")
					}
				}
				if _, err = c.call(uuid.NewString(), ""); restarted(t, err, CSVOpeningResumed) != next {
					t.Fatal("two openings of one file")
				}
				if _, err = c.call(next, old); !errors.As(err, &q) {
					t.Fatal("an old answer was taken", err)
				}
				key, old = next, q.Options[0].Token
			}
			if _, err := c.call(key, old); err != nil && errors.As(err, new(*CSVVersionRefusal)) || c.st.saved.Selection != nil && c.st.saved.Selection.State != "OPENING" {
				t.Fatal("the new answer was refused", err)
			}
		})
	})
}

// A long outage ends the opening too. Only the person starts it again.
func TestCSVVersionRestartAfterOutage(t *testing.T) {
	vocabularies425(t, func(t *testing.T, profile string) {
		synctest.Test(t, func(t *testing.T) {
			c := newOpeningChat(t, profile, listed("Primo"))
			back := c.lists
			c.lists = func() orchestration.GatewayResponse { return orchestration.GatewayResponse{Status: 503} }
			_, err := c.call(c.first, "") // The mandate.
			var wait *CSVOpeningWait
			for range 200 {
				if _, err = c.call(c.first, ""); !errors.As(err, &wait) {
					break
				}
				time.Sleep(time.Until(wait.Due()) + time.Second)
				wait = nil
			}
			next := restarted(t, err, "BUDGET_EXHAUSTED")
			if _, err = c.call(c.first, ""); restarted(t, err, "BUDGET_EXHAUSTED") != next {
				t.Fatal("the way back changes")
			}
			c.lists = back
			c.ask(next)
		})
	})
}

// The ledger already has the final answer, the process fell before saving it
// and comes back after the mandate. The answer is told first. Nothing is sent
// again and no mandate is issued.
func TestCSVVersionOutcomeBeforeExpiry(t *testing.T) {
	vocabularies425(t, func(t *testing.T, profile string) {
		for name, x := range map[string]struct {
			stop, code string
			failures   int
			state      string // The attempt, when it is not the one the owner left.
			response   func(CSVDestination) orchestration.GatewayResponse
		}{
			"current": {stop: "CURRENT", response: currentAnswer},
			"retry":   {failures: 1, stop: "CURRENT", response: currentAnswer},
			"several": {failures: 3, stop: "CURRENT", response: currentAnswer},
			"missing": {code: CSVOpeningOver},
			"saved":   {response: currentAnswer},
			"refused": {failures: 2, stop: "BLOCKED", code: "CSV_KEY_CHANGE", response: func(CSVDestination) orchestration.GatewayResponse {
				return orchestration.GatewayResponse{Status: 422, Body: []byte(`{"status":"REJECTED","code":"CSV_KEY_CHANGE"}`)}
			}},
			"in flight": {stop: "CURRENT", state: "RUNNING", response: currentAnswer},
			"unknown":   {failures: 2, stop: "CURRENT", state: "UNKNOWN", code: CSVOpeningOver, response: currentAnswer},
		} {
			t.Run(name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					item := listed("Primo")
					c := newOpeningChat(t, profile, item)
					c.open = func() orchestration.GatewayResponse {
						if c.opens <= x.failures {
							return orchestration.GatewayResponse{Status: 503}
						}
						return x.response(item.Destination)
					}
					token := c.ask(c.first).Options[0].Token
					for range x.failures {
						_, err := c.call(c.first, token)
						var wait *CSVOpeningWait
						if !errors.As(err, &wait) {
							t.Fatal(err)
						}
						for _, call := range c.o.calls {
							if call.CapabilityID == csvOpen {
								a := c.o.Attempt(uuid.MustParse(call.AttemptID))
								if a.AttemptState == "RUNNING" {
									a.AttemptState = "UNKNOWN"
								}
							}
						}
						time.Sleep(time.Until(wait.Due()) + 2*time.Minute)
					}
					c.st.stop = x.stop
					want := x.failures + 1
					if x.response == nil {
						b := c.st.saved
						s := *b.Selection
						if !s.choose(b.ID, token) {
							t.Fatal("choice")
						}
						s.State = "OPENING"
						b.Selection = &s
						c.st.byID[b.ID] = b
						want = 0
					} else if _, err := c.call(c.first, token); x.stop != "" && !errors.Is(err, context.Canceled) || c.opens != want {
						t.Fatal("not interrupted", err, c.opens)
					}
					issues, mandate := c.st.issues, c.st.saved.Mandate
					before := c.st.byID[c.st.saved.ID].Selection
					rows := c.o.Ledger.Count()
					time.Sleep(25 * time.Hour)
					if x.state != "" {
						for n := len(c.o.calls) - 1; n >= 0; n-- {
							call := c.o.calls[n]
							if call.CapabilityID == csvOpen {
								a := c.o.Attempt(uuid.MustParse(call.AttemptID))
								a.AttemptState, a.Observation.At = x.state, time.Now()
								break
							}
						}
					}
					for _, choice := range []string{token, ""} {
						_, err := c.call(c.first, choice)
						switch {
						case x.code != "":
							restarted(t, err, x.code)
						case x.state == "RUNNING":
							if !errors.As(err, new(*CSVOpeningWait)) {
								t.Fatal("an answer still on its way", err)
							}
						case !errors.Is(err, ErrCSVCurrent):
							t.Fatal("the outcome was lost", err)
						}
					}
					if c.o.Ledger.Count() != rows || c.opens != want || c.st.issues != issues || len(c.st.byID) != 1 || c.st.saved.Mandate != mandate || c.st.saved.Selection != before {
						t.Fatal("something was sent or opened", c.opens, c.st.issues-issues)
					}
				})
			})
		}
	})
}

func currentAnswer(d CSVDestination) orchestration.GatewayResponse {
	return liveResponse(csvObject{"state": "CURRENT", "sourceId": d.SourceID, "practiceRef": d.BasePracticeRef, "publicationRef": d.BasePublicationRef, "sequenceNo": 1})
}

// Who asked to update a list never ends up creating one because the list was
// withdrawn in the meantime. Who was never asked still opens without a question.
func TestCSVVersionReopeningAsksAgain(t *testing.T) {
	vocabularies425(t, func(t *testing.T, profile string) {
		for _, pending := range []string{"question", "answer", "epoch", "none"} {
			t.Run(pending, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					c := newOpeningChat(t, profile, listed("Primo"))
					none := func() orchestration.GatewayResponse {
						return orchestration.GatewayResponse{Status: 200, Body: []byte("[]")}
					}
					next, token := "", ""
					if pending == "none" {
						c.lists = func() orchestration.GatewayResponse { return orchestration.GatewayResponse{Status: 503} }
						_, _ = c.call(c.first, "")
						_, _ = c.call(c.first, "")
					} else {
						token = c.ask(c.first).Options[0].Token
					}
					if pending == "answer" {
						c.st.stop = "OPENING"
						if _, err := c.call(c.first, token); !errors.Is(err, context.Canceled) {
							t.Fatal(err)
						}
					}
					if pending == "epoch" {
						// New permissions: the file is opened again from its page.
						c.o.decision.BundleVersion++
						next = uuid.NewString()
					} else {
						time.Sleep(25 * time.Hour)
						_, err := c.call(c.first, token)
						next = restarted(t, err, CSVOpeningOver)
					}
					c.lists = none
					if pending == "none" {
						_, _ = c.call(next, "")
						if _, err := c.call(next, ""); errors.As(err, new(*CSVQuestion)) || c.opens != 1 {
							t.Fatal("a question nobody needs", err, c.opens)
						}
						return
					}
					q := c.ask(next)
					if q.State != "BASE_CHANGED" || len(q.Options) != 1 || c.opens != 0 {
						t.Fatal("created without asking", q, c.opens)
					}
					if _, err := c.call(next, q.Options[0].Token); errors.As(err, new(*CSVQuestion)) || c.opens != 1 {
						t.Fatal("the confirmation was not taken", err, c.opens)
					}
				})
			})
		}
	})
}
