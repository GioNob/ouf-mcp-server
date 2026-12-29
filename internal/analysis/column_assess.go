package analysis

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// Hand off the whole set to TABLE_DRAFT. No v1 dispatch, including on
// reformulation. FinishTableWork still fences the mandate and draft.
func columnHandoff(job TableWork) []TableWorkResult {
	if !csvRowClass(job.ClassRef) || !liveCSV(job.Start.CSV) {
		return tableBlocked(job, InvalidOwner)
	}
	out := make([]TableWorkResult, len(job.Columns))
	for k, item := range job.Columns {
		state := item.State.onCSVCatalog(job.Start.CSV.Pin)
		state.PublishedSearch = true
		title := state.Intent
		if title == "" {
			title = item.Name
		}
		if !state.csvRepeated(title) {
			state.SearchedIntents = append(state.SearchedIntents, NormalizeBatchIntent(title))
		}
		if job.Start.CSV.ReviewMeanings() && job.Start.CSV.Pin.public() && UsableColumnName(title) {
			// Use the ordinary mandate-owned OntoPiA request (and its saved
			// idempotency key) before admitting the published batch.
			state.Stage, state.PublishedSearch = BatchRequest, false
			out[k] = TableWorkResult{Ordinal: item.Ordinal, State: state, Due: time.Now().UTC()}
			continue
		}
		out[k] = TableWorkResult{Ordinal: item.Ordinal, State: state, Disposition: TableDisposition{Kind: "OPEN", ReasonCode: CSVLocalMiss}}
	}
	return out
}

func (h columnHit) option(b *CSVBinding, item TableReviewItem, root string) (TableWorkOption, error) {
	pub := PublishedMatch{SemanticID: h.SemanticID, SemanticVersion: h.Version, RevisionID: h.Revision, PublicationSetID: b.Pin.Catalog.PublicationSetID}
	target := TableTarget{Ordinal: item.Ordinal, SubjectRef: root, Path: h.Path, Transform: csvText()}
	opt := TableWorkOption{TermRef: h.SemanticID, Publication: &pub, Target: &target}
	if h.Reader != textReader {
		target.Transform = b.csvTransform(item.Ordinal, opt, (CSVReading{}).TextOnly(item))
		if target.Transform.ID != h.Reader {
			// A reader known to the catalog can lack proof for this column.
			return TableWorkOption{}, unreadableProof{ErrProfile}
		}
	}
	return opt, nil
}

func (h columnHit) explain() *columnExplanation {
	var labels, reasons []string
	// The contract carries a single authorized label. Split local names
	// for the intervening links without sending a lookup for each hop.
	for _, iri := range h.Path[:len(h.Path)-1] {
		part := iri[strings.LastIndexAny(iri, "/#:")+1:]
		if part = ColumnIntent(part); part == "" {
			part = "collegamento"
		}
		labels = append(labels, part)
	}
	for _, code := range h.Reasons {
		reasons = append(reasons, columnReasons[code])
	}
	return &columnExplanation{Path: labels, PathLabel: strings.Join(append(slices.Clone(labels), h.Label), " → "), Reasons: h.Reasons, Explanation: strings.Join(reasons, " "), Score: h.Score}
}

func (s *csvColumnSearch) record(item TableReviewItem, h columnHit, c TableCandidate) error {
	if c.Verdict != "FIT" {
		if unavailableVocabulary(c) && len(s.Fits) == 0 {
			s.Cause = vocabularyUnavailable
		}
		s.refuse(h.Label, c)
		return nil
	}
	if c.TermRef != h.SemanticID || c.Origin.TermRef != h.Revision || !slices.Equal(c.Path, h.Path) || len(c.Terms) != 2*len(h.Path) {
		return unreadableProof{ErrProfile}
	}
	if rejectedMeaning(item.Search.RejectedMeanings, h.SemanticID, h.Path) || item.Search.excludesCSVTerm(h.SemanticID) {
		return nil
	}
	var hops []csvCatalogHop
	for k, rel := range h.Path[:len(h.Path)-1] {
		link, cl := c.Terms[1+2*k], c.Terms[2+2*k]
		if link.Role != "LINK" || link.SemanticID != rel || cl.Role != "RANGE_CLASS" {
			return unreadableProof{ErrProfile}
		}
		if !ValidCSVClassIRI(cl.SemanticID) || cl.SemanticID == owlThing || item.Search.excludesCSVTerm(cl.SemanticID) || item.Search.excludesCSVTerm(rel) {
			return nil
		}
		hops = append(hops, csvCatalogHop{Relation: rel, Class: cl.SemanticID})
	}
	before := len(s.Fits)
	s.addFit(c, h.Label, hops)
	if len(s.Fits) > before {
		s.Fits[before].Search = h.explain()
		s.Fits[before].Details = h.termDetails
		s.Fits[before].Generic = len(h.Path) == 1 && h.genericLeaf() || genericQuantity(h.Label)
		if s.keyed(item) {
			s.Fits[before].Search.Words = keyIntent
		}
	}
	return nil
}

// maxStaleProofs bounds the new questions about one proposal. The catalog is
// the same on each of them, so a further refusal concerns the proposal alone.
const maxStaleProofs = 5

type columnAdmissionsKey struct{}

type columnAssessFunc func(context.Context, TableReviewItem, TableWorkOption, TableAssessInput) (TableCandidate, error)

// Only one proposal per column in flight. Join before saving the revision,
// including successful siblings when an owner asks one column to wait.
func (p *CSVPipeline) assessColumns(ctx context.Context, d TableDraft, items []TableReviewItem, ordinals []int, assess columnAssessFunc) []error {
	errs := make([]error, len(ordinals))
	var group sync.WaitGroup
	for k, n := range ordinals {
		group.Go(func() {
			item := items[n]
			s := p.Columns[n]
			progress := s.Batch
			if progress.Revision < 1 || progress.Checked < 0 || progress.Checked >= len(progress.Result.Hits) || progress.Result.ID != progress.ID {
				errs[k] = ErrProfile
				return
			}
			h := progress.Result.Hits[progress.Checked]
			option, err := h.option(d.Start.CSV, item, p.Root)
			var c TableCandidate
			if err == nil {
				in := TableAssessInput{AnalysisID: d.AnalysisID, ExpectedRevision: progress.Revision, Candidate: TableCandidateRef{TermRef: h.Revision}, Target: *option.Target}
				call := orchestration.WithColumnAssessment(ctx, &progress.Slot)
				c, err = assess(context.WithValue(call, columnAdmissionsKey{}, &progress.Admissions), item, option, in)
			}
			if err == nil && !(len(h.Path) == 1 && h.genericLeaf() && meaningWords(h.leafLabel()) == "nome" && d.Start.CSV.mostlyTyped(n)) {
				err = s.record(item, h, c)
			}
			if errors.Is(err, ErrTableAssessBindingStale) && progress.Stale == maxStaleProofs {
				err = unreadableProof{err}
			}
			if err != nil && !withoutVerdict(err) {
				if errors.Is(err, ErrTableAssessBindingStale) {
					progress.Stale++
				}
				errs[k] = err
				return
			}
			// The card must not present an incomplete list as a complete one.
			s.Truncated = s.Truncated || withoutVerdict(err)
			progress.Checked++
			progress.Slot, progress.Stale = 0, 0
			progress.Admissions = csvAdmissions{}
			if progress.Checked == len(progress.Result.Hits) {
				s.Stage = 8
			}
		})
	}
	group.Wait()
	for _, err := range errs {
		if err == nil {
			p.Journal.CatalogChecks++
		}
	}
	return errs
}
