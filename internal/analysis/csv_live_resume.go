package analysis

import (
	"context"
	"log/slog"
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
		var refresh, replacement *liveCard
		current := d
		if v := l.V2; v != nil {
			card, valid := owner.liveCard(b.Pin)
			if !valid {
				// Without this line a card that lost one field stops every external search without a trace.
				slog.WarnContext(ctx, "external search needs a complete review card", "column", n)
				return worked, nil
			}
			prior := v.Card
			prior.ExpectedVersion = card.ExpectedVersion
			switch {
			case v.Card == (liveCard{}):
				v.Card = card
			case v.replacing(owner):
				if !v.reconciling() {
					l.reclassify(card, "DISCOVERY_CARD_STALE", s.Truncated)
					p.LiveNext = (n + 1) % len(items)
					return true, save(nil)
				}
				replacement = &card
				// Resolve the old command by key only. Neither a RECORDED nor an
				// UNKNOWN permits a POST against the replaced challenge.
			case prior != card || card.ExpectedVersion < v.Card.ExpectedVersion:
				l.stopDelivery("DISCOVERY_CARD_STALE")
				return true, save(nil)
			case card.ExpectedVersion > v.Card.ExpectedVersion:
				// Partial HUMAN saves advance the practice without replacing the
				// challenge. Resolve an uncertain dispatch at its original version.
				if v.Evidence.OperationID == "" {
					v.Card = card
				} else if !v.reconciling() {
					refresh = &card
				}
			}
			if release := v.Release; release != nil {
				binding := *b
				binding.Pin.Catalog, binding.Pin.Version, binding.Pin.Generation = release.Catalog, release.Version, release.Generation
				current.Start.CSV = &binding
				current.CatalogHash = binding.catalog()
			}
		}
		if l.Stage == "DONE" && l.LocalOnlyReason == classificationPending {
			l.Stage, l.LocalOnlyReason = liveWaiting, ""
		}
		if l.exhausted(now) {
			l.Stage = "PAUSED"
			return true, save(nil)
		}
		if !l.V2.reconciling() && l.ModelRevision != 0 && l.ModelRevision != owner.Revision && l.Stage != "" && l.Stage != liveWaiting {
			// Never transplant a command, cursor or assessment to another model.
			l.finish("MEANING_METADATA_STALE")
			return true, save(nil)
		}
		l.ModelRevision = owner.Revision
		cut := minTime(end, until.Add(csvAdvanceGrace))
		if l.V2 == nil {
			cut = minTime(cut, l.Started.Add(batchBudget))
		}
		call, cancel := context.WithDeadline(orchestration.WithColumnSearchRetry(ctx), cut)

		// Reserve the attempt before dispatch. A crash retains that charge and
		// the exact request. Expiry allows another worker to take over by CAS.
		dependency := l.dependency()
		if refresh != nil {
			dependency = "METADATA"
		}
		delivering := l.V2.pending() && refresh == nil
		lookup := false
		if delivering {
			out := l.V2.Delivery
			lookup = out.Phase == "RECONCILE_REQUIRED"
			if !lookup {
				out.Phase = "RECONCILE_REQUIRED"
				out.Dispatches++
			}
		}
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
			if delivering {
				if attempt.V2.State != "RETRY_WAIT" {
					attempt.stopDelivery(attempt.LocalOnlyReason)
				} else {
					out := attempt.V2.Delivery
					if !lookup {
						out.Phase = "PREPARED"
					}
					out.Failures++
					out.Due = attempt.Due
					attempt.V2.State = out.State
				}
			}
		} else if v := attempt.V2; v != nil && v.RefreshRelease {
			attempt.Attempts++
			pin, err := c.columnPin(call, i, sum, current.Start)
			switch {
			case err != nil:
				attempt.refusal(orchestration.Result{}, propagationDelay(err), w.now())
			case !sameCSVPin(pin, current.Start.CSV.Pin) && !current.Start.CSVSuccessor(pin):
				attempt.stopDelivery("MEANING_ORIGIN_DENIED")
			default:
				v.Release = &liveRelease{Catalog: pin.Catalog, Version: pin.Version, Generation: pin.Generation}
				v.RefreshRelease = false
				v.State = liveWaiting
				attempt.Failures = 0
			}
		} else if refresh != nil {
			attempt.Attempts++
			attempt.revalidate(call, c, i, sum, current.Start, n, *refresh)
		} else if delivering {
			attempt.Attempts++
			attempt.deliver(call, c, i, sum, current.Start, lookup, s.Truncated, replacement)
		} else {
			attempt.step(call, w, i, sum, current, items[n], s, p.Journal.AssessmentRevision)
		}
		cancel()
		if !time.Now().Before(cut) && (attempt.Proposal != nil || attempt.V2 != nil) {
			return worked, ErrConflict
		}
		s.Live = &attempt
		p.LiveUntil = time.Time{}
		worked = true
		if attempt.V2 != nil {
			p.LiveNext = (n + 1) % len(items)
			if !delivering || attempt.V2.Delivery != nil {
				p.trackLive(n, dependency, &attempt, w.now())
			}
			// Persist the result and dispatch together. Return to the delegated
			// observer for a fresh challenge and HUMAN choices before each send.
			if refresh != nil || !delivering && attempt.prepareDelivery(current.Start, "") {
				if attempt.V2.pending() {
					p.LiveNext = n
				}
				return true, save(nil)
			}
		} else if attempt.Proposal != nil {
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
