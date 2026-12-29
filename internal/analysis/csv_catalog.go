package analysis

import (
	"context"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// A worker cannot read the private pin on behalf of the operator. Resume
// through the next delegated table read, with the original operation clock.
const CSVCheckCatalog = "CSV_CHECK_CATALOG"

// OwnerRefusal keeps the answer of the service that refused a request.
type OwnerRefusal struct {
	Status int    `json:"status"`
	Code   string `json:"code,omitempty"`
}

type CSVCatalogCheck struct {
	TargetRequest string `json:"-"`
	TargetSerial  int64  `json:"-"`
	Ordinal       int
	Started       time.Time
	Attempts      int
	// The check waited for a service of ours, as in CSVRevision.
	ServiceWait bool `json:",omitempty"`
	// Refusal started the check. A practice saved before has none.
	Refusal *OwnerRefusal `json:",omitempty"`
	// Prior is the column's saved count, which the check never changes.
	Prior int `json:"-"`
	// What the person refused in the current correction. The new catalog
	// starts another search, which must not offer it again.
	Rejected map[int][]string `json:"-"`
}

type csvCatalogStore interface {
	SaveCSVCatalogCheck(context.Context, Scope, string, TableDraft, *CSVBinding) error
}

func (c Coordinator) ResumeCSVCatalog(ctx context.Context, i orchestration.Identity, sum string, d TableDraft) (TableDraft, error) {
	store, ok := c.Store.(csvCatalogStore)
	if !ok || !liveCSV(d.Start.CSV) || d.Reason != CSVCheckCatalog || d.CatalogCheck == nil {
		return d, ErrConflict
	}
	check := *d.CatalogCheck
	check.Rejected = d.RowClass.Pipeline.refusals()
	clock := CSVRevision{Started: check.Started, Attempts: check.Attempts, ServiceWait: check.ServiceWait, Due: d.Due}
	limit := MaxRetryAttempts
	if check.ServiceWait {
		limit = 0
	}
	gate := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Resume, SavedDue: d.Due, Deadline: clock.Deadline(d.Start), Number: clock.Attempts, Limit: limit, Timeout: PracticeTimeout})
	if gate.Action() == orchestration.Wait {
		return d, nil
	}
	var binding *CSVBinding
	if gate.Action() == orchestration.Stop {
		d.Phase, d.Reason, d.Due = "BLOCKED", gate.Code(), time.Time{}
	} else {
		call, cancel := context.WithDeadline(ctx, clock.Deadline(d.Start))
		defer cancel()
		err := c.csvAuthority(call, i, d.Start)
		var pin CSVPin
		if err == nil {
			pin, err = c.csvPin(call, i, d.Start.Profile, d.Start.Epoch, sum, d.Start)
			err = propagationDelay(err)
		}
		refused := false
		if err == nil {
			same := sameCSVPin(pin, d.Start.CSV.Pin)
			if !same && !d.Start.CSVSuccessor(pin) {
				err = ErrEpochChanged
			} else if same || pin.Catalog == d.Start.CSV.Pin.Catalog && pin.Generation == d.Start.CSV.Pin.Generation {
				// The new pin may still be on its way. Look again once, then
				// give up the refused candidate and not the practice.
				if refused = check.Attempts > check.Prior; !refused {
					err = &BatchMandateError{orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule})}
				}
			}
		}
		if refused {
			d.Phase, d.Reason, d.Due = "DISCOVERY", "", time.Now().UTC()
		} else if err == nil {
			var version int64
			version, err = c.csvPracticeVersion(call, i, sum, d.Start, pin)
			if err == nil {
				b := *d.Start.CSV
				b.Pin, b.PracticeVersion = pin, version
				binding = &b
				d.Phase, d.Reason, d.Due = "ROW_CLASSES", "", time.Now().UTC()
				d.CatalogHash = b.catalog()
				d.CatalogCheck = &check
				d.RowClass = TableRowClass{ClassRef: d.RowClass.ClassRef}
			}
		}
		if err != nil {
			decision := mandateDecision(err)
			if decision.Action() == orchestration.Wait {
				clock.pauseAfter(time.Now(), decision, check.Attempts-check.Prior+1)
				clock.checkDeadline(d.Start)
				check.Attempts, check.ServiceWait, d.Due = clock.Attempts, clock.ServiceWait, clock.Due
				d.CatalogCheck = &check
				if clock.State == "HELD" {
					d.Phase, d.Reason, d.Due = "BLOCKED", clock.Reasons[0], time.Time{}
				}
			} else {
				d.Phase, d.Reason, d.Due = "BLOCKED", TableErrorCode(err), time.Time{}
			}
		}
	}
	if err := store.SaveCSVCatalogCheck(ctx, IdentityScope(i), sum, d, binding); err != nil {
		return d, err
	}
	if binding != nil {
		d.Start.CSV = binding
		d.Items = nil
		d.SemanticCount = 0
		d.SemanticReviewRequired = false
		d.CatalogCheck = nil
	}
	d.Revision++
	return d, nil
}

// Recheck a selected destination with the new catalog, never its old proof.
func (w TableWorkState) RepinCSV(item TableReviewItem, pin CSVPin) TableWorkState {
	next := TableWorkState{Started: w.Started, Attempts: w.Attempts, Intent: w.Intent, Reformulations: w.Reformulations, FrameRestarts: w.FrameRestarts, Stage: BatchPublished, RejectedMeanings: w.RejectedMeanings}.onCSVCatalog(pin)
	c := item.Disposition.Preferred
	if c == nil && item.Disposition.Kind == "OPEN" && (item.Disposition.ReasonCode == "EVIDENCE_PENDING" || item.Disposition.ReasonCode == "ROW_CLASS_REQUIRED") && w.Stage == TableAssess && len(w.Options) == 1 {
		option := w.Options[0]
		if option.Target != nil && option.Target.Ordinal == item.Ordinal {
			if option.Publication != nil {
				pub := *option.Publication
				pub.PublicationSetID = pin.Catalog.PublicationSetID
				option.Publication = &pub
			}
			next.Stage = TableAssess
			next.Options = []TableWorkOption{option}
			next.Sources = next.Options
		}
		return next
	}
	if c == nil || c.Verdict != "FIT" {
		return next
	}
	target := c.AssessmentInput("", 0, item.Ordinal).Target
	option := TableWorkOption{TermRef: c.TermRef, RequestID: c.Origin.RequestID, CandidateID: c.Origin.CandidateID, Target: &target}
	if pub := item.Disposition.Publication; pub != nil && pub.SemanticID == c.TermRef {
		wanted := *pub
		wanted.PublicationSetID = pin.Catalog.PublicationSetID
		option.Publication = &wanted
		option.retainMeaning(item.Disposition)
		if option.Meaning != nil {
			next.MeaningOrigin = w.MeaningOrigin
		}
	} else if option.RequestID == "" || option.CandidateID == "" {
		return next
	}
	next.Stage = TableAssess
	next.Options = []TableWorkOption{option}
	next.Sources = next.Options
	return next
}

// Changing the subject invalidates the FIT, not the human's choice of
// property. The worker must prove the same destination for the new class.
func (item TableReviewItem) RecheckClass(pin CSVPin, class string) TableWorkState {
	next := item.Search.RepinCSV(item, pin)
	if len(next.Options) == 1 {
		target := *next.Options[0].Target
		target.SubjectRef = class
		next.Options[0].Target = &target
	}
	return next
}
