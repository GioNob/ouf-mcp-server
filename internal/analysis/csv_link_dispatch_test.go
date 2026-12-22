package analysis

import (
	"context"
	"encoding/base64"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

func linkDelegation(ttl time.Duration) string {
	return base64.RawURLEncoding.EncodeToString([]byte(fmt.Sprintf(`{"v":1,"purpose":"mcp-execute","exp":%d}`, time.Now().Add(ttl).Unix()))) + ".mac"
}

func linkDispatch(t *testing.T, ttl time.Duration) (*linkedRun, BatchWorker, *BatchDecisionAuthorities, context.Context) {
	t.Helper()
	r := newLinkedRun(t, linkedWorlds()["evento"], true)
	r.i.Delegation = linkDelegation(ttl)
	d := &r.store.draft
	d.Start.Authority = BatchAuthorityBinding(r.i)
	item := &r.store.items[1]
	item.Search.PublishedSearch = true
	item.Disposition = TableDisposition{Kind: "OPEN", ReasonCode: "NO_FIT_CANDIDATE"}
	j := newCSVTerms(*r.cmd, d.Start.CSV.Pin, time.Now(), 0)
	j.Stage, j.Index, j.Serial, j.CatalogDiscovery, j.Pin = "ASSESS", 1, 7, true, &d.Start.CSV.Pin
	j.AssessmentRevision, j.RowClass = d.Revision+1, d.RowClass.ClassRef
	j.Refreshed = make(map[int]TableCandidate)
	j.beginCatalogSearch(*d, *item)
	d.Terms = j
	r.catalog = func(csvObject) []csvCatalogTerm { return []csvCatalogTerm{} }
	w := BatchWorker{Store: &linkWorkerStore{liveStore: r.store}, Manifest: r.c.Manifest, Service: r.c.Service, Mandates: tableReviewMandateCheck{view: d.Start.Mandate.BoundView(), onRead: func() {}}}
	q := new(BatchDecisionAuthorities)
	return r, w, q, WithCSVLinks(WithBatchMandateGateway(t.Context(), w.Mandates), q)
}

func TestLinkDispatchShort(t *testing.T) {
	r, _, q, ctx := linkDispatch(t, batchCallTime-time.Second)
	d := &r.store.draft
	rev, err := r.c.CSVStep(ctx, r.i, d.Start, nil)
	if err != nil || rev.Terms.Background || d.Terms.Serial != 8 || d.Terms.CatalogReads != 1 || len(q.proofs) != 0 {
		t.Fatal(err, d.Terms.Serial, d.Terms.CatalogReads, len(q.proofs))
	}
}

func TestLinkDispatchShortAfterLong(t *testing.T) {
	r, _, q, ctx := linkDispatch(t, batchCallTime-time.Second)
	d := &r.store.draft
	prior := r.i
	prior.Delegation = linkDelegation(55 * time.Second)
	q.Observe(d.Start.ID, prior)
	rev, err := r.c.CSVStep(ctx, r.i, d.Start, nil)
	if err != nil || rev.Terms.Background || d.Terms.Serial != 8 {
		t.Fatal(err, d.Terms.Serial)
	}
}

func TestLinkDispatchLimits(t *testing.T) {
	for _, limit := range []string{"time", "turns", "pin"} {
		t.Run(limit, func(t *testing.T) {
			r, _, _, ctx := linkDispatch(t, 55*time.Second)
			d := &r.store.draft
			if limit == "pin" {
				d.Terms.Stage = "PIN"
			}
			if limit != "turns" {
				d.Terms.Frontier.End = time.Now().Add(-time.Second)
			} else {
				d.Terms.Frontier.Turns = csvLinkTurns
			}
			d.Terms.Due = time.Now().Add(time.Minute)
			rev, err := r.c.CSVStep(ctx, r.i, d.Start, nil)
			if err != nil || rev.Terms.Reason != CSVSearchIncomplete || d.Terms.Serial != 8 || d.Terms.CatalogReads != 0 {
				t.Fatal(err, d.Terms.Stage, d.Terms.Serial)
			}
		})
	}
}

func TestLinkBudgetAcrossCatalogChanges(t *testing.T) {
	r, _, _, _ := linkDispatch(t, time.Minute)
	d := &r.store.draft
	end := d.Terms.Frontier.End
	d.Terms.Frontier.Turns = csvLinkTurns - 2
	for turns := csvLinkTurns - 2; turns <= csvLinkTurns; turns++ {
		d.Terms.transitionTerms(reconcileTerms)
		r.store.restart(t)
		j := d.Terms
		j.transitionTerms(pinAssess)
		j.Index = 1
		j.beginCatalogSearch(*d, r.store.items[1])
		if f := j.Frontier; !f.End.Equal(end) || f.Turns != turns || !j.linkExpired(end) || j.linkExpired(end.Add(-time.Second)) != (turns == csvLinkTurns) {
			t.Fatalf("column budget reset after restart: %d / %d, deadline %v / %v", f.Turns, turns, f.End, end)
		}
		j.Frontier.Turns++
	}
}

func TestLinkStaleReplyAtLastTurn(t *testing.T) {
	r, _, _, ctx := linkDispatch(t, batchCallTime-time.Second)
	d := &r.store.draft
	d.Terms.Frontier.Turns = csvLinkTurns - 1
	reads := 0
	r.catalog = func(csvObject) []csvCatalogTerm {
		reads++
		return []csvCatalogTerm{{Status: "ACTIVE", PublicationSetID: uuid.NewString()}}
	}
	if _, err := r.c.CSVStep(ctx, r.i, d.Start, nil); err != nil || d.Terms.Stage != "PIN" || reads != 1 {
		t.Fatal(err, d.Terms.Stage, reads)
	}
	r.store.restart(t)
	rev, err := r.c.CSVStep(ctx, r.i, d.Start, nil)
	if err != nil || rev.Terms.Reason != CSVSearchIncomplete || rev.Terms.Index != 1 || reads != 1 {
		t.Fatal("stale response bypassed the column limit", err, d.Terms.Stage, d.Terms.Index, reads)
	}
}

func TestLinkDispatchWorkerLimit(t *testing.T) {
	r, w, q, ctx := linkDispatch(t, batchCallTime-time.Second)
	d := &r.store.draft
	d.Terms.Frontier.End = time.Now().Add(-time.Second)
	q.Observe(d.Start.ID, r.i)
	if ok, err := w.runCSVLink(ctx, q); err != nil || !ok || d.Terms.Reason != CSVSearchIncomplete || d.Terms.CatalogReads != 0 {
		t.Fatal(ok, err, d.Terms.Stage)
	}
}

func TestLinkDispatchEpoch(t *testing.T) {
	r, w, q, ctx := linkDispatch(t, 55*time.Second)
	d := &r.store.draft
	d.Start.Epoch = "previous"
	q.Observe(d.Start.ID, r.i)
	if _, err := w.runCSVLink(ctx, q); err != nil || d.Terms.Stage != "HELD" || d.Terms.Reason != ErrEpochChanged.Error() {
		t.Fatal(err, d.Terms.Stage, d.Terms.Reason)
	}
}

func TestLinkDispatchDenied(t *testing.T) {
	r, w, q, ctx := linkDispatch(t, 55*time.Second)
	d := &r.store.draft
	g := w.Mandates.(tableReviewMandateCheck)
	g.view.State = "REVOKED"
	w.Mandates = g
	q.Observe(d.Start.ID, r.i)
	if _, err := w.runCSVLink(ctx, q); err != nil {
		t.Error(err)
	}
	r.store.restart(t)
	rev, err := r.c.CSVAdvance(ctx, r.i, d.Start)
	if err != nil || rev.State != "HELD" || len(rev.Reasons) != 1 || rev.Reasons[0] != "MANDATE_REVOKED" || len(q.proofs) != 0 {
		t.Fatal(err, rev.State, rev.Reasons, len(q.proofs))
	}
}

func TestLinkDispatchSameStep(t *testing.T) {
	r, w, _, ctx := linkDispatch(t, 55*time.Second)
	d := &r.store.draft
	saved := reloadTerms(t, *d.Terms)
	var first string
	for range 2 {
		j := reloadTerms(t, saved)
		d.Terms = &j
		bridge := &tableAdoptionBridge{decision: r.c.Service.Auth.(*tableAdoptionBridge).decision, reply: liveResponse([]csvCatalogTerm{})}
		svc := *w.Service
		svc.Admission, svc.Gateway = bridge, bridge
		w.Service = &svc
		q := new(BatchDecisionAuthorities)
		q.Observe(d.Start.ID, r.i)
		if _, err := w.runCSVLink(ctx, q); err != nil || len(bridge.calls) != 1 {
			t.Fatal(err, len(bridge.calls))
		}
		key := bridge.calls[0].IdempotencyKey
		if !CanonicalUUID(key) || first != "" && first != key {
			t.Fatal(first, key)
		}
		first = key
	}
}

func TestLinkDispatchDirect(t *testing.T) {
	r, w, _, ctx := linkDispatch(t, 55*time.Second)
	d := &r.store.draft
	j := d.Terms
	j.Stage, j.Frontier, j.CatalogChanged = "ASSESS", nil, true
	j.Command.Reading = CSVReading{Fields: map[string]CSVField{}}
	published := d.Start.CSV.Pin
	published.Version++
	j.Pin = &published
	d.Start.CSV.Pin.Catalog.PublicationSetID = uuid.NewString()
	d.Start.CSV.Pin.Catalog.Hash = "sha256:" + Digest("prior catalog")
	d.CatalogHash = d.Start.CSV.catalog()
	r.store.items[1].Search.SearchCatalog = d.Start.CSV.Pin.SearchVersion()
	r.alternateKey = "urn:fixture:newProperty"
	pub := PublishedMatch{SemanticID: r.alternateKey, SemanticVersion: "1.0.0", RevisionID: uuid.NewString(), PublicationSetID: j.Pin.Catalog.PublicationSetID}
	r.active[r.alternateKey] = pub
	reads := 0
	r.catalog = func(a csvObject) []csvCatalogTerm {
		if a["domain"] != d.RowClass.ClassRef || a["type"] != "PROPERTY" {
			t.Fatal(a)
		}
		reads++
		term := testCSVTermDetail(pub, "PROPERTY", "Prova")
		term.Definition.DomainRefs = []string{d.RowClass.ClassRef}
		return []csvCatalogTerm{term}
	}
	sum, _ := w.Manifest.Checksum()
	for range 20 {
		if d.Terms.Index != 1 || !d.Terms.LinkWork() {
			break
		}
		if _, err := r.c.csvTermsStep(ctx, r.i, sum, *d, r.store.items, *d.Terms, nil); err != nil {
			t.Fatal(err)
		}
	}
	if reads == 0 || d.Terms.Index != 2 || d.Terms.Refreshed[1].TermRef != r.alternateKey {
		t.Fatal(reads, d.Terms.Stage, d.Terms.Reason, d.Terms.Index)
	}
}

type priorityReviewStore struct {
	*linkWorkerStore
	TableReviewEffects
	finished int
	cancel   context.CancelFunc
}

func (s *priorityReviewStore) ClaimTableReviewEffect(context.Context, Scope, string, string, time.Time) (TableReviewJob, error) {
	return TableReviewJob{Fence: "ready"}, nil
}

func (s *priorityReviewStore) FinishTableReviewEffect(context.Context, TableReviewJob, orchestration.Decision, time.Time) error {
	s.finished++
	if s.finished == 2 {
		s.cancel()
	}
	return nil
}

func TestLinkDispatchPriority(t *testing.T) {
	r, w, q, ctx := linkDispatch(t, 55*time.Second)
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	s := &priorityReviewStore{linkWorkerStore: w.Store.(*linkWorkerStore), cancel: cancel}
	w.Store = s
	reviews := new(BatchDecisionAuthorities)
	reviews.Observe(r.store.draft.Start.ID, r.i)
	q.Observe(r.store.draft.Start.ID, r.i)
	w.RunTableReviewEffects(ctx, slog.Default(), reviews)
	if s.finished != 2 || r.store.draft.Terms.Serial != 7 {
		t.Fatal(s.finished, r.store.draft.Terms.Serial)
	}
}
