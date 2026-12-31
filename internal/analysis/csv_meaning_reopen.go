package analysis

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// Keep rejections with the search checkpoint, including when a national
// lookup hands control to the mandate worker. Never use review comments
// as search terms.
type meaningReopen struct {
	Version  int64
	Rejected map[int][]string
	Initial  map[int]string `json:",omitempty"`
}

func (d TableDraft) meaningCorrection() bool {
	return d.Start.CSV.ReviewMeanings() && d.CSVState == "CHANGES_REQUESTED"
}

func (p *CSVPipeline) reopenMeanings(items []TableReviewItem, prev *CSVRevision) ([]TableReviewItem, bool, error) {
	if prev == nil || prev.State != "CHANGES_REQUESTED" || !prev.validOffers() || prev.MeaningOffers == nil || len(prev.MeaningOffers.Columns) != len(items) {
		return nil, false, ErrConflict
	}
	scope := prev.TableScope()
	if scope == nil || scope.grain {
		return items, true, nil
	}
	if p.Review == nil || p.Review.Version != prev.OwnerVersion {
		if p.Review != nil && p.Review.Version > prev.OwnerVersion {
			return nil, false, ErrConflict
		}
		review := &meaningReopen{Version: prev.OwnerVersion, Rejected: map[int][]string{}}
		for n, item := range items {
			if !scope.allows(n) {
				continue
			}
			rejected := slices.Clone(item.Search.RejectedMeanings)
			if p.Review != nil {
				rejected = append(rejected, p.Review.Rejected[n]...)
			}
			column := &csvColumnSearch{Stage: 5, Reached: 4, Intent: csvIntent(item)}
			for _, note := range prev.Feedback {
				if note.Section == "FIELD" && note.Target == item.Name && note.Comment == countQuestion(item.Name) {
					if review.Initial == nil {
						review.Initial = map[int]string{}
					}
					review.Initial[n] = column.Intent
					column.Intent = tablePrefix("numero di "+ColumnIntent(item.Name), 256)
				}
			}
			if old := p.Columns[n]; old != nil {
				column.KeyFor = old.KeyFor
				if prev.MeaningOffers.localKey(n) {
					// A key that only told the rows apart hid these proposals from
					// the card. Nobody refused what nobody could see.
					column.Fits = old.Fits
				}
				if old.Frontier != nil {
					p.Journal.saveLinkBudget(old.Frontier)
				}
			}
			// Only the paths that survived the card's count and byte limits
			// were refused. A receipt can change without changing that path.
			for _, o := range prev.MeaningOffers.Columns[n].Options {
				term, path := o.propertyPath()
				if term == "" {
					continue
				}
				if !rejectedMeaning(rejected, term, path) {
					rejected = append(rejected, meaningPathKey(term, path))
				}
			}
			// A later live FIT was never on the issued card. Offer it through
			// the ordinary correction, only inside the owner's reopened scope.
			if old := p.Columns[n]; manifest.LiveCatalogsEnabled() && old != nil && old.Live != nil && old.Live.V2 == nil && old.Live.Proposal != nil && old.Live.ModelRevision == prev.Revision && column.Intent == csvIntent(item) {
				fit := *old.Live.Proposal
				c := fit.Candidate
				if old.Live.provider(c.Origin) != "" && c.ExpiresAt.After(time.Now()) && !item.Search.excludesCSVTerm(c.TermRef) && !rejectedMeaning(rejected, c.TermRef, c.Path) {
					column.Live, column.Stage, column.Reached = old.Live, 8, old.Reached
					column.Fits = []csvCatalogFit{fit}
				}
			}
			review.Rejected[n] = rejected
			p.Columns[n] = column
		}
		if len(review.Rejected) == 0 {
			return nil, false, ErrConflict
		}
		p.Stage, p.Review = 5, review
	}
	p.restartReworded(items)
	if !p.Pending() {
		return items, true, nil
	}
	items = slices.Clone(items)
	for n := range items {
		rejected, ok := p.Review.Rejected[n]
		if !ok {
			continue
		}
		items[n].Search.RejectedMeanings = slices.Concat(items[n].Search.RejectedMeanings, rejected)
		if v := items[n].Disposition; v.hasMeaning() || v.Kind == "EXCLUDE" {
			items[n].Disposition = TableDisposition{Kind: "OPEN"}
		}
	}
	return items, false, nil
}

// restartReworded searches again the reopened columns that got other words
// after their search had ended. What the person refused stays refused.
func (p *CSVPipeline) restartReworded(items []TableReviewItem) {
	for n := range p.Review.Rejected {
		s, intent := p.Columns[n], csvIntent(items[n])
		if original, ok := p.Review.Initial[n]; ok && original == intent {
			continue
		}
		if s == nil || s.Stage != 8 || s.Intent == intent || s.Intent == keyIntent && s.keyed(items[n]) {
			continue
		}
		p.Columns[n] = &csvColumnSearch{Stage: 5, Reached: 4, Intent: intent, Asked: s.Asked, KeyFor: s.KeyFor}
		p.Columns[n].keepGeneric(s, items[n])
		p.Stage = 5
	}
}

// localKey tells whether the card showed the column only as a row identifier.
func (a *CSVMeaningOffers) localKey(n int) bool {
	options := a.Columns[n].Options
	return len(options) == 1 && propertyTarget(previewObject(options[0].Leaf))["role"] == "LOCAL_KEY"
}

func (p *CSVPipeline) refusals() map[int][]string {
	if p == nil || p.Review == nil {
		return nil
	}
	return p.Review.Rejected
}

// The collective search may prune already resolved columns. Only hand
// it the requested frontiers, retaining the shared catalog and budgets.
func (p *CSVPipeline) scopedStep(ctx context.Context, w BatchWorker, i orchestration.Identity, sum string, d TableDraft, items []TableReviewItem, until time.Time) ([]int, error) {
	if !d.meaningCorrection() || p.Review == nil {
		return p.step(ctx, w, i, sum, d, items, until)
	}
	all := p.Columns
	p.Columns = map[int]*csvColumnSearch{}
	for n := range p.Review.Rejected {
		if col := all[n]; col != nil {
			p.Columns[n] = col
		}
	}
	changed, err := p.step(ctx, w, i, sum, d, items, until)
	for n := range p.Review.Rejected {
		delete(all, n)
	}
	for n, col := range p.Columns {
		all[n] = col
	}
	p.Columns = all
	return changed, err
}

// The draft revision and the owner version bind the one pending correction.
// No path, reading, or feedback text has to cross the chat boundary.
func meaningContinuation() CSVReading {
	return CSVReading{Grain: csvCitedGrain, Reason: "Riprendi la proposta con le colonne aggiornate.", Key: []string{"csvPlan"}}
}

func emptyContinuation() CSVReading {
	ref := meaningContinuation()
	ref.Reason = "Apri la scheda per decidere sulle colonne senza nuove proposte."
	return ref
}

func (m meaningPlan) emptyCorrections(items []TableReviewItem, prev *CSVRevision) []CSVColumnRef {
	if prev == nil || prev.MeaningOffers == nil || prev.State != "CHANGES_REQUESTED" {
		return nil
	}
	scope := prev.TableScope()
	if scope == nil || scope.grain {
		return nil
	}
	var missing []CSVColumnRef
	for n, col := range m.offers.Columns {
		if !scope.allows(n) || col.Use == "KEY" {
			continue
		}
		old := prev.MeaningOffers.Columns[n]
		if !slices.ContainsFunc(col.Options, func(o meaningOption) bool {
			a, left := o.propertyPath()
			return !slices.ContainsFunc(old.Options, func(was meaningOption) bool {
				b, right := was.propertyPath()
				return a == b && slices.Equal(left, right)
			})
		}) {
			missing = append(missing, propertyRef(items[n]))
		}
	}
	return missing
}

func (o meaningOption) propertyPath() (string, []string) {
	target := propertyTarget(previewObject(o.Leaf))
	term, _ := target["propertyIri"].(string)
	if term == "" || target["role"] == "LOCAL_KEY" {
		return "", nil
	}
	var path []string
	for _, raw := range o.Nodes {
		steps, _ := previewObject(raw)["path"].([]any)
		for _, step := range steps {
			hop, _ := step.(csvObject)
			iri, _ := hop["propertyIri"].(string)
			path = append(path, iri)
		}
	}
	path = append(path, term)
	return term, path
}

// Reduce an optional private note to a known search pattern before saving
// feedback. Neither a fragment of the note nor its instructions can escape.
func fieldQuestion(name, comment string) string {
	if len([]rune(comment)) <= 500 {
		text := strings.ToLower(strings.Join(strings.Fields(comment), " "))
		text = strings.TrimPrefix(text, "il ")
		prefix := "numero di " + strings.ToLower(name)
		if text == prefix || strings.HasPrefix(text, prefix+" ") || strings.HasPrefix(text, prefix+",") || strings.HasPrefix(text, prefix+".") {
			return countQuestion(name)
		}
	}
	return "Come va corretta la colonna “" + name + "”?"
}

func countQuestion(name string) string { return "La colonna “" + name + "” indica un conteggio?" }
