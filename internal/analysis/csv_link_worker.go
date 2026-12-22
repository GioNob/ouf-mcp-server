package analysis

import (
	"context"
	"fmt"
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

func (j CSVTerms) linkBudget() csvLinkBudget {
	if f := j.Frontier; f != nil {
		return csvLinkBudget{End: f.End, Turns: f.Turns}
	}
	if j.PinColumn != nil {
		return j.LinkBudgets[*j.PinColumn]
	}
	return csvLinkBudget{}
}

func (j CSVTerms) linkExpired(now time.Time) bool {
	b := j.linkBudget()
	return j.LinkWork() && (b.Turns >= csvLinkTurns || !b.End.IsZero() && !now.Before(b.End))
}

func (j *CSVTerms) endLinkSearch() {
	j.Due = time.Time{}
	if j.Stage != "ASSESS" && j.Stage != "PIN" {
		j.transitionTerms(assessCatalog)
	}
	j.transitionTerms(incompleteCatalog)
}

func (j CSVTerms) linkWake(next time.Time) time.Time {
	if b := j.linkBudget(); !b.End.IsZero() {
		return minTime(next, b.End)
	}
	return next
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
	if q == nil || !j.LinkWork() || j.linkExpired(time.Now()) {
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
	var next time.Time
	defer func() {
		q.mu.Lock()
		defer q.mu.Unlock()
		if p, ok := q.proofs[id]; ok && p.expires.Equal(expiry) {
			if next.IsZero() {
				delete(q.proofs, id)
			} else {
				p.resumeAt = next
				q.proofs[id] = p
			}
		}
	}()
	store, ok := w.Store.(CSVStore)
	base, valid := w.Store.(Store)
	if !ok || !valid || w.Mandates == nil {
		return false, ErrScope
	}
	ctx, cancel := context.WithDeadline(WithBatchMandateGateway(ctx, w.Mandates), expiry)
	defer cancel()
	sum, err := w.Manifest.Checksum()
	if err != nil {
		return false, err
	}
	d, items, prev, err := store.CSVSnapshot(ctx, IdentityScope(i), id, sum)
	if err != nil || d.Terms == nil || !d.Terms.LinkWork() {
		return false, err
	}
	j := *d.Terms
	if !expiry.After(w.now().Add(batchCallTime)) && !j.linkExpired(w.now()) {
		return false, nil
	}
	if gate := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Resume, Clock: w.now, SavedDue: j.Due}); gate.Action() == orchestration.Wait && !j.linkExpired(w.now()) {
		next = j.linkWake(gate.Due())
		return false, nil
	}
	c := Coordinator{Store: base, Service: w.Service, Manifest: w.Manifest}
	var r CSVRevision
	if err = c.csvLocalAuthority(ctx, i, d.Start); err != nil {
		if err == ErrScope || ctx.Err() != nil {
			return false, err
		}
		r, err = c.csvTermsFailure(ctx, i, sum, d, j, err)
	} else {
		r, err = c.csvTermsStep(ctx, i, sum, d, items, j, prev)
	}
	if err == nil && r.Terms != nil && r.Terms.LinkWork() {
		next = r.Terms.linkWake(maxTime(w.now(), r.Due))
	}
	return true, err
}
