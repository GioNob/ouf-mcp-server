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
	defer s.keep()
	return s.selectionStore.SaveCSVSelection(ctx, scope, b, next)
}

type openingChat struct {
	t     *testing.T
	o     *opening425
	st    *openingStore
	lists func() orchestration.GatewayResponse
	first string
}

func newOpeningChat(t *testing.T, profile string, item CSVList) *openingChat {
	fixtureDay()
	o, store, _ := versionFixture(t, profile)
	chat := &openingChat{t: t, o: o, st: &openingStore{store, map[string]BatchStart{}, map[string]string{}, map[string]BatchMandateView{}}, first: uuid.NewString(),
		lists: func() orchestration.GatewayResponse {
			return orchestration.GatewayResponse{Status: 200, Body: wire255([]CSVList{item})}
		}}
	normal := o.execute
	o.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if r.RowOperation == orchestration.RowDestinations {
			return chat.lists(), nil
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
