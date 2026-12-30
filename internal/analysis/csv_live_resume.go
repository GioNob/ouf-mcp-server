package analysis

import (
	"context"
	"slices"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

type liveCatalogStore interface {
	SaveCSVLive(context.Context, Scope, string, TableDraft, *CSVRevision, []int) error
}

// A fresh review read or the existing delegated card observer drives a bounded
// burst. Neither a timer nor the persisted evidence is an authorization.
func (c Coordinator) advanceLive(ctx context.Context, i orchestration.Identity, sum string, d TableDraft, items []TableReviewItem, owner *CSVRevision) (bool, error) {
	store, ok := c.Store.(liveCatalogStore)
	p, b := d.RowClass.Pipeline, d.Start.CSV
	if !ok || !manifest.LiveCatalogsEnabled() || p == nil || b == nil || d.Terms != nil || d.Phase != "DRAFT" || d.Reason != "" || d.AdoptionPending || p.Root != d.RowClass.ClassRef || p.Version != b.Pin.SearchVersion() || !d.Start.CurrentCatalog(d.CatalogHash) {
		return false, nil
	}
	if owner == nil || d.CSVState != "IN_REVIEW" || owner.State != "IN_REVIEW" || owner.Closed() || owner.Revision < 1 || owner.Receipt == "" || owner.ChallengeRenewable || owner.MeaningTargets != nil || !owner.ReviewEnd.After(time.Now()) {
		return false, nil
	}
	end := minTime(time.UnixMilli(d.Start.Mandate.BoundView().ExpiresAtMs), owner.ReviewEnd)
	if limit, ok := ctx.Deadline(); ok {
		end = minTime(end, limit.Add(-250*time.Millisecond))
	}
	until := minTime(time.Now().Add(csvAdvanceWindow), end)
	w := BatchWorker{Service: c.Service, Manifest: c.Manifest, termsPinned: true}
	save := func(changed []int) error {
		p.LiveSerial++
		return store.SaveCSVLive(ctx, IdentityScope(i), sum, d, owner, changed)
	}
	d.Items = nil
	worked := false
	for turn := 0; turn < csvAdvanceCalls && time.Now().Before(until); turn++ {
		now := w.now()
		n := p.nextLive(items, now, owner)
		if n < 0 {
			break
		}
		s := p.Columns[n]
		l := s.Live
		if l.Stage == "DONE" && l.LocalOnlyReason == classificationPending {
			l.Stage, l.LocalOnlyReason = liveWaiting, ""
		}
		if l.exhausted(now) {
			l.Stage = "PAUSED"
			return true, save(nil)
		}
		if l.ModelRevision != 0 && l.ModelRevision != owner.Revision && l.Stage != "" && l.Stage != liveWaiting {
			// Never transplant a command, cursor or assessment to another model.
			l.finish("MEANING_METADATA_STALE")
			return true, save(nil)
		}
		l.ModelRevision = owner.Revision
		cut := minTime(minTime(end, until.Add(csvAdvanceGrace)), l.Started.Add(batchBudget))
		call, cancel := context.WithDeadline(orchestration.WithColumnSearchRetry(ctx), cut)

		// Reserve the attempt before dispatch. A crash retains that charge and
		// the exact request. Expiry allows another worker to take over by CAS.
		attempt := *l
		l.Attempts++
		p.LiveUntil = cut.UTC()
		if err := save(nil); err != nil {
			cancel()
			return worked, err
		}
		if call.Err() != nil {
			cancel()
			return worked, call.Err()
		}
		if err := c.csvAuthority(call, i, d.Start); err != nil {
			attempt.Attempts++
			attempt.refusal(orchestration.Result{}, err, w.now())
		} else {
			attempt.step(call, w, i, sum, d, items[n], s, p.Journal.AssessmentRevision)
		}
		cancel()
		if !time.Now().Before(cut) && attempt.Proposal != nil {
			return worked, ErrConflict
		}
		s.Live = &attempt
		p.LiveUntil = time.Time{}
		worked = true
		if attempt.Proposal != nil {
			offer := *s
			offer.Fits = append(slices.Clone(s.Fits), *attempt.Proposal)
			d.Items = []TableItem{{Ordinal: n, Disposition: offer.disposition(items[n])}}
			return true, save([]int{n})
		}
		if err := save(nil); err != nil {
			return false, err
		}
	}
	return worked, nil
}
