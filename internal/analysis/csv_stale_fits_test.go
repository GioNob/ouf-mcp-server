package analysis

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

// secondMeaning gives the third column another destination that Semantic had
// already confirmed.
func (o *cardOwner) secondMeaning(t *testing.T) {
	t.Helper()
	o.alternateKey = "urn:geo:otherCode"
	pub := PublishedMatch{SemanticID: o.alternateKey, SemanticVersion: "1.0.0", RevisionID: uuid.NewString(), PublicationSetID: o.store.draft.Start.CSV.Pin.Catalog.PublicationSetID}
	o.active[o.alternateKey] = pub
	s := o.store.draft.RowClass.Pipeline.Columns[2]
	s.addFit(o.candidate(t, 2, &pub), "altro codice", []csvCatalogHop{{addressLink, addressClass}})
	if len(s.Fits) != 2 {
		t.Fatal("alternative", len(s.Fits))
	}
}

// outdated is the page of an owner that found an old proof in its check.
func (o *cardOwner) outdated() {
	p, rev := o.store.draft.Start.CSV.Pin, *o.store.rev
	version := int(rev.OwnerVersion) + 1
	o.page = csvObject{"sourceId": p.SourceID, "onboardingVersionId": p.PracticeRef, "profileHash": p.ProfileHash, "revision": int(rev.Revision), "basisHash": rev.BasisHash,
		"state": "STALE", "version": version, "lockVersion": version, "next": staleProofNext()}
}

// offeredProofs maps each offered destination of a column to its receipt.
func offeredProofs(r CSVRevision, n int) map[string]string {
	out := map[string]string{}
	for _, o := range r.MeaningOffers.Columns[n].Options {
		iri, _ := propertyTarget(previewObject(o.Leaf))["propertyIri"].(string)
		for _, raw := range o.Evidence {
			e := previewObject(raw)
			if id, _ := e["id"].(string); strings.HasPrefix(id, "assessment-") {
				out[iri], _ = e["ref"].(string)
			}
		}
	}
	return out
}

func (o *cardOwner) again(t *testing.T) CSVRevision {
	t.Helper()
	before := o.proposals
	for range 60 {
		o.store.rev.Due = time.Time{}
		if j := o.store.draft.Terms; j != nil {
			j.Due = time.Time{}
		}
		r, err := o.step(nil)
		if err != nil {
			t.Fatal(err, r.State)
		}
		if o.proposals > before {
			return *o.store.rev
		}
	}
	t.Fatal("not presented again", o.store.rev.State, o.store.draft.Terms)
	return CSVRevision{}
}

// The person may have chosen any meaning on the card. When the proofs are
// outdated, each offered meaning must come back with a new one.
func TestCSVStaleProofRenewsEveryMeaning(t *testing.T) {
	for name, vocabulary := range map[string]bool{"literal": false, "vocabulary": true} {
		t.Run(name, func(t *testing.T) {
			o := newCardOwner(t, vocabulary)
			o.secondMeaning(t)
			o.outdated()
			first := o.again(t)
			before := offeredProofs(first, 2)
			if len(before) != 2 {
				t.Fatal("the card must offer both meanings", before)
			}
			o.outdated()
			second := o.again(t)
			for n, col := range first.MeaningOffers.Columns {
				old, fresh := offeredProofs(first, n), offeredProofs(second, n)
				if len(second.MeaningOffers.Columns[n].Options) != len(col.Options) || second.MeaningOffers.Columns[n].Complete != col.Complete || len(old) != len(fresh) {
					t.Fatal("the card changed", n, old, fresh)
				}
				for iri, ref := range old {
					if fresh[iri] == "" || fresh[iri] == ref {
						t.Error("outdated proof offered again", n, iri)
					}
				}
				for k, option := range col.Options {
					next := second.MeaningOffers.Columns[n].Options[k]
					if string(option.Leaf) != string(next.Leaf) || option.Label != next.Label || option.Definition != next.Definition || !slices.Equal(option.Path, next.Path) {
						t.Error("another meaning", n, option.Label, next.Label)
					}
				}
			}
		})
	}
}

// A meaning that Semantic no longer confirms leaves the card, which says that
// the list is not complete. The others are still offered.
func TestCSVStaleProofDropsAnUnconfirmedMeaning(t *testing.T) {
	o := newCardOwner(t, false)
	o.secondMeaning(t)
	bridge := o.c.Service.Gateway.(*tableAdoptionBridge)
	send := bridge.execute
	bridge.execute = func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if req.CapabilityID == "ouf.semantic.discovery.assess" {
			if path := previewObject(req.Arguments)["target"].(csvObject)["path"].([]any); path[len(path)-1] == o.alternateKey {
				return semanticProblem(409, "CANDIDATE_EXPIRED"), nil
			}
		}
		return send(req)
	}
	o.outdated()
	r := o.again(t)
	col := r.MeaningOffers.Columns[2]
	if got := offeredProofs(r, 2); len(got) != 1 || got[o.alternateKey] != "" || col.Complete {
		t.Fatal(got, col.Complete)
	}
	if !r.MeaningOffers.Columns[1].Complete {
		t.Fatal("another column")
	}
}
