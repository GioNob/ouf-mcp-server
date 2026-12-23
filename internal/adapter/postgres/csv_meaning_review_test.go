package postgres

import (
	"encoding/json"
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

	received := next
	received.State, received.Delivery = "VERIFYING", analysis.CSVReceived
	received.Serial++
	received.OwnerVersion++
	if err = store.SaveCSV(ctx, scope, sum, d, &next, received); err != nil {
		t.Fatal("received", err)
	}
	for revision := int64(2); revision <= 3; revision++ {
		head, err = store.CSVHead(ctx, scope, id)
		if err != nil || head == nil || head.Revision != revision-1 {
			t.Fatal("resume", err)
		}
		advanced := *head
		advanced.Serial++
		advanced.OwnerVersion++
		advanced.Revision = revision
		if head.Meaning == nil {
			if err = json.Unmarshal([]byte("{}"), &advanced.Meaning); err != nil {
				t.Fatal(err)
			}
			advanced.Meaning.OriginRevision = head.Revision
			advanced.Meaning.OriginBasisHash = head.BasisHash
			advanced.Meaning.OriginBasis = head.Basis
		}
		var doc map[string]any
		if err = json.Unmarshal(advanced.Meaning.OriginBasis, &doc); err != nil {
			t.Fatal(err)
		}
		// This fixture has only integer numbers and ASCII member names.
		doc["revision"] = revision
		advanced.Basis, _ = json.Marshal(doc)
		advanced.BasisHash = "sha256:" + analysis.Digest(doc)
		bad := advanced
		doc["tenant"] = "changed"
		bad.Basis, _ = json.Marshal(doc)
		bad.BasisHash = "sha256:" + analysis.Digest(doc)
		if err = store.SaveCSV(ctx, scope, sum, d, head, bad); !errors.Is(err, analysis.ErrConflict) {
			t.Fatal("altered refresh", err)
		}
		if err = store.SaveCSV(ctx, scope, sum, d, head, advanced); err != nil {
			t.Fatal("refresh", revision, err)
		}
		if err = store.SaveCSV(ctx, scope, sum, d, head, advanced); !errors.Is(err, analysis.ErrConflict) {
			t.Fatal("lost save response", err)
		}
	}
	head, err = store.CSVHead(ctx, scope, id)
	if err != nil || head == nil || head.Revision != 3 || head.Meaning == nil || head.Meaning.OriginBasisHash != r.BasisHash || head.Meaning.Columns != nil {
		t.Fatal("refresh restart", err)
	}
}
