package analysis

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

func TestCSVVersionPageSelector(t *testing.T) {
	list := func(name string) CSVList {
		return CSVList{Name: name, Destination: CSVDestination{"REPLACE", "csv-" + uuid.NewString(), uuid.NewString(), "bundle"}}
	}
	a, b, c := list("Primo"), list("Secondo"), list("Terzo")
	s := CSVSelection{Hint: &c.Destination}
	s.offer([]CSVList{a, b, c})
	q := s.question("work", "")
	if s.Selected != nil || len(q.Options) != 4 || q.Options[0].Name != c.Name || !q.Options[3].More {
		t.Fatal(q)
	}
	more := q.Options[3].Token
	if s.choose("work", more) || s.question("work", more).Options[0].Name != a.Name {
		t.Fatal("pagination")
	}
	if !s.choose("work", q.Options[0].Token) || *s.Selected != c.Destination {
		t.Fatal("page choice")
	}
	next := c
	next.Destination.BasePublicationRef = "different"
	s = CSVSelection{Hint: &c.Destination}
	s.offer([]CSVList{next})
	if !s.Changed || s.Selected != nil || s.choose("work", q.Options[0].Token) {
		t.Fatal("unverified page")
	}
	a.Name = a.Destination.SourceID
	if lists, err := readCSVLists(wire255([]CSVList{a})); err != nil || strings.Contains(lists[0].Name, a.Destination.SourceID[4:]) {
		t.Fatal("technical label", err)
	}
}
func TestCSVVersionRevokedWhilePaused(t *testing.T) {
	vocabularies425(t, func(t *testing.T, profile string) {
		o, store, run := versionFixture(t, profile)
		normal := o.execute
		reads := 0
		o.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			if r.RowOperation == orchestration.RowDestinations {
				reads++
				return orchestration.GatewayResponse{Status: 429, RetryAfter: "90"}, nil
			}
			return normal(r)
		}
		if err := run(""); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		var wait *CSVOpeningWait
		if err := run(""); !errors.As(err, &wait) || reads != 1 {
			t.Fatal(err)
		}
		store.saved.Selection.Due = time.Now().Add(-time.Second)
		store.active.State = "REVOKED"
		if err := run(""); err == nil || reads != 1 || len(o.open) > 0 {
			t.Fatal("revocation", err, reads)
		}
	})
}
