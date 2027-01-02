package analysis

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

type csvLinksKey struct{}

func WithCSVLinks(ctx context.Context, links *BatchDecisionAuthorities) context.Context {
	return context.WithValue(ctx, csvLinksKey{}, links)
}

func csvQueue(ctx context.Context) *BatchDecisionAuthorities {
	q, _ := ctx.Value(csvLinksKey{}).(*BatchDecisionAuthorities)
	return q
}

// errShortDelegation leaves the work exactly as it was. Nothing was sent.
var errShortDelegation = errors.New("insufficient delegation lifetime")

// shortDelegation reports whether a background send could outlive the person's
// permission, which is also the deadline of the worker's turn. The owner would
// finish its work while nobody is allowed to read the outcome.
func shortDelegation(ctx context.Context) bool {
	end, ok := ctx.Deadline()
	if !ok || time.Until(end) > PracticeTimeout {
		return false
	}
	slog.InfoContext(ctx, "CSV_SEND_DEFERRED", "cause", "SHORT_DELEGATION")
	return true
}

// ObserveCSV hands a fresh permission to the background worker as soon as the
// person's chat calls, even when the call itself has nothing new to read.
func (s BatchStart) ObserveCSV(ctx context.Context, i orchestration.Identity) {
	if q := csvQueue(ctx); q != nil && s.CSV.ReviewMeanings() && s.Authority == BatchAuthorityBinding(i) {
		q.observe(s.ID, i, batchCallTime)
	}
}

// The review worker owns only the catalog submachine. All proposal, review
// and publication transitions stay with their existing callers.
func (j CSVTerms) LinkWork() bool {
	switch j.Stage {
	case "PIN", "ASSESS":
		return j.CatalogDiscovery || j.Frontier != nil || j.PinColumn != nil
	case "SEARCH", "EXPAND", "DISCOVERY":
		return j.Frontier != nil
	}
	return false
}

func (j CSVTerms) LinkProgress() string {
	if j.Frontier == nil {
		return "Verifico il catalogo per i collegamenti richiesti."
	}
	f := j.Frontier
	budget := fmt.Sprintf(" Restano al massimo %d passi per questa colonna.", max(0, csvLinkTurns-f.Turns))
	if f.DirectOnly {
		return fmt.Sprintf("Verifico la proprietà della colonna %d.", f.Ordinal+1) + budget
	}
	if j.Stage == "DISCOVERY" {
		done := 0
		if j.Mirror != nil {
			done = j.Mirror.Gap
		}
		return fmt.Sprintf("Cerco relazioni per la colonna %d. Percorsi esaminati %d, restano %d.", f.Ordinal+1, done, len(f.Gaps)-done) + budget
	}
	if j.Stage == "ASSESS" {
		return fmt.Sprintf("Verifico i collegamenti della colonna %d. Candidati esaminati %d, restano %d.", f.Ordinal+1, f.Checked, len(f.Options)-f.Checked) + budget
	}
	return fmt.Sprintf("Cerco collegamenti per la colonna %d. Percorsi esaminati %d, in coda %d.", f.Ordinal+1, f.Head, len(f.Queue)-f.Head) + budget
}

func (j *CSVTerms) enqueue(ctx context.Context, i orchestration.Identity, id string) bool {
	q := csvQueue(ctx)
	j.Background = false
	if q == nil || !j.LinkWork() || j.linkExpired() {
		return false
	}
	j.Background = q.observe(id, i, batchCallTime)
	return j.Background
}

// A queued identity is a short-lived wakeup only. Reload the fenced journal
// on every turn, including after a fresh delegation following restart.
func (w BatchWorker) runCSVLink(ctx context.Context, q *BatchDecisionAuthorities) (bool, error) {
	id, i, expiry := q.next(w.now())
	if id == "" {
		return false, nil
	}
	next, worked, err := w.csvLinkTurn(ctx, id, i, expiry)
	if errors.Is(err, errShortDelegation) {
		// Drop only this permission. A newer one may already be queued.
		next, worked, err = time.Time{}, false, nil
	}
	if ctx.Err() != nil {
		return false, ctx.Err()
	}
	if storeFault, _ := orchestration.StoreFault(err); storeFault {
		return false, err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if p, ok := q.proofs[id]; ok && p.expires.Equal(expiry) {
		p.resumeAt, p.failures = w.csvWakeResult(next, p.failures, err)
		if p.resumeAt.IsZero() {
			delete(q.proofs, id)
		} else {
			q.proofs[id] = p
		}
	}
	return worked || err != nil, nil
}

func (w BatchWorker) csvLinkTurn(ctx context.Context, id string, i orchestration.Identity, expiry time.Time) (time.Time, bool, error) {
	var next time.Time
	store, ok := w.Store.(CSVStore)
	base, valid := w.Store.(Store)
	if !ok || !valid || w.Mandates == nil {
		return next, false, ErrScope
	}
	ctx, cancel := context.WithDeadline(WithBatchMandateGateway(ctx, w.Mandates), expiry)
	defer cancel()
	sum, err := w.Manifest.Checksum()
	if err != nil {
		return next, false, err
	}
	d, items, prev, err := store.CSVSnapshot(ctx, IdentityScope(i), id, sum)
	if err == nil && d.Terms == nil && prev != nil && prev.followCard() {
		c := Coordinator{Store: base, Service: w.Service, Manifest: w.Manifest}
		next, err = c.followTargets(ctx, i, sum, d, items, *prev)
		return next, true, err
	}
	if err != nil || d.Terms == nil || !d.Terms.LinkWork() {
		return next, false, err
	}
	j := *d.Terms
	if !expiry.After(w.now().Add(batchCallTime)) && !j.linkExpired() {
		return next, false, nil
	}
	if gate := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Resume, Clock: w.now, SavedDue: j.Due}); gate.Action() == orchestration.Wait && !j.linkExpired() {
		next = gate.Due()
		return next, false, nil
	}
	c := Coordinator{Store: base, Service: w.Service, Manifest: w.Manifest}
	var r CSVRevision
	if err = c.csvLocalAuthority(ctx, i, d.Start); err != nil {
		if err == ErrScope || ctx.Err() != nil {
			return next, false, err
		}
		r, err = c.csvTermsFailure(ctx, i, sum, d, j, err)
	} else {
		r, err = c.csvTermsStep(ctx, i, sum, d, items, j, prev)
	}
	if err == nil && r.Terms != nil && r.Terms.LinkWork() {
		next = maxTime(w.now(), r.Due)
	}
	return next, true, err
}
