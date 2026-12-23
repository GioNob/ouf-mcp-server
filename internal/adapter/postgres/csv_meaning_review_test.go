package postgres

import (
	"errors"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/google/uuid"
)

func TestCSVPostgresMeaningReviewRestart(t *testing.T) {
	ctx, store, scope, sum, id, model, binding, _ := csvDraftFixture(t, false, true)
	binding.MeaningReview = true
	if _, err := store.pool.Exec(ctx, `update ouf_mcp.profile_analysis set profile=jsonb_set(profile,'{csv}',$2::jsonb) where analysis_id=$1`, id, binding); err != nil {
		t.Fatal(err)
	}
	d, _, _, err := store.CSVSnapshot(ctx, scope, id, sum)
	if err != nil || !d.Start.CSV.ReviewMeanings() {
		t.Fatal("opening mode", err)
	}
	d.RowClass.ClassRef = model.Plan.Roots["record"]
	d.CatalogHash = binding.Pin.Catalog.Hash[len("sha256:"):]
	var items []analysis.TableReviewItem
	for i, l := range model.Plan.Leaves {
		p := &analysis.PublishedMatch{SemanticID: l.Target["propertyIri"].(string), RevisionID: uuid.NewString(), PublicationSetID: model.Catalog.PublicationSetID, SemanticVersion: "1"}
		v := analysis.TableDisposition{Kind: "PUBLISHED", Publication: p, ReasonCode: analysis.CSVMeaningChosen, Reason: "Proposta.", MeaningOptions: []analysis.CSVMeaningOption{{TermRef: p.SemanticID, CSVMeaningText: analysis.CSVMeaningText{Label: l.Field}}}}
		items = append(items, analysis.TableReviewItem{Ordinal: i, Name: l.Field, Disposition: v})
	}
	r, err := analysis.BuildCSV(d, items, analysis.CSVReading{Grain: model.Plan.Grain, Key: []string{items[0].Name}, Reason: "Chiave."}, nil)
	if err != nil {
		t.Fatal(err)
	}
	r.State, r.Delivery, r.CommandKey, r.Started = analysis.CSVPrepared, analysis.DeliveryPrepared, uuid.NewString(), time.Now().UTC()
	if err = store.SaveCSV(ctx, scope, sum, d, nil, r); err != nil {
		t.Fatal(err)
	}
	t.Setenv("OUF_MCP_CSV_MEANING_REVIEW_ENABLED", "false")
	d, _, head, err := store.CSVSnapshot(ctx, scope, id, sum)
	if err != nil || !d.Start.CSV.ReviewMeanings() || head == nil || head.MeaningOffersHash != r.MeaningOffersHash || head.MeaningReview.Confirmed != 0 || head.MeaningOffers.Columns[1].Options[0].OptionID != r.MeaningOffers.Columns[1].Options[0].OptionID {
		t.Fatal("lost offer", err)
	}
	next := *head
	next.State, next.Delivery, next.Serial, next.Dispatches = analysis.CSVUncertain, analysis.DeliveryUncertain, 1, 1
	bad := next
	bad.MeaningOffersHash = "changed"
	if err = store.SaveCSV(ctx, scope, sum, d, head, bad); !errors.Is(err, analysis.ErrConflict) {
		t.Fatal("invalid digest", err)
	}
	if err = store.SaveCSV(ctx, scope, sum, d, head, next); err != nil {
		t.Fatal("jsonb checkpoint", err)
	}
	if err = store.SaveCSV(ctx, scope, sum, d, head, next); !errors.Is(err, analysis.ErrConflict) {
		t.Fatal("stale worker", err)
	}
}
