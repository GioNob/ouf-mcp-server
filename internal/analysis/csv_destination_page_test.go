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
		return seenList(name, CSVDestination{"REPLACE", "csv-" + uuid.NewString(), uuid.NewString(), "bundle"})
	}
	a, b, c := list("Primo"), list("Secondo"), list("Terzo")
	s := CSVSelection{Hint: &c.Destination}
	s.offer([]CSVList{a, b, c})
	q := s.question("work", "")
	if s.Selected != nil || len(q.Options) != 3 || q.Options[0].Number != 1 || q.Options[0].Token != s.token("work", c.Destination) || !q.Options[2].More || q.PageToken == "" {
		t.Fatal(q)
	}
	more := q.Options[2].Token
	if s.choose("work", more) || s.question("work", more).Options[0].Number != 2 {
		t.Fatal("second page")
	}
	more = s.question("work", more).Options[2].Token
	if s.choose("work", more) || s.question("work", more).Options[0].Number != 3 || s.question("work", more).Options[0].Token != s.token("work", a.Destination) {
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
	if strings.Contains(string(wire255(q)), a.Destination.SourceID) {
		t.Fatal("technical label")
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
