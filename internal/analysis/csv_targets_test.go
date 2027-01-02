package analysis

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

func TestTargetReviewWithoutRefusal(t *testing.T) {
	o := newCardOwner(t, false)
	o.publish()
	o.recheck(previewObject(o.origin.Basis), nil)
	o.attest(t, "CHANGES_REQUESTED")
	m := o.page["meaningRefresh"].(map[string]any)
	request := csvObject{"contract": "ouf.csv.meaning-targets.v1", "requestId": uuid.NewString(), "originRevision": 2, "originBasisHash": strings.TrimPrefix(m["basisHash"].(string), "sha256:"), "publicationSetId": o.serve(), "columns": []csvObject{{"ordinal": 2, "semanticId": "urn:test:posti", "semanticVersion": "1", "revisionId": uuid.NewString()}}}
	o.page["meaningTargets"] = request
	got, err := o.step(nil)
	if err != nil || got.State != "CHANGES_REQUESTED" || len(got.Feedback) != 0 {
		t.Fatal("target treated as a refusal", err, got.State)
	}
	raw, _ := json.Marshal(o.store.rev)
	if !strings.Contains(string(raw), request["requestId"].(string)) {
		t.Fatal("request lost")
	}
}

type targetWorkerStore struct {
	*liveStore
	BatchWorkerStore
}

func waitingTarget(t *testing.T, o *cardOwner) func() {
	t.Helper()
	o.recheck(previewObject(o.origin.Basis), nil)
	o.attest(t, "CHANGES_REQUESTED")
	m := o.page["meaningRefresh"].(map[string]any)
	o.alternateKey = "urn:test:requested"
	term := PublishedMatch{SemanticID: o.alternateKey, SemanticVersion: "1.0.0", RevisionID: uuid.NewString(), PublicationSetID: o.serve()}
	o.active[term.SemanticID] = term
	o.page["meaningTargets"] = csvObject{"contract": "ouf.csv.meaning-targets.v1", "requestId": uuid.NewString(), "originRevision": 2, "originBasisHash": strings.TrimPrefix(m["basisHash"].(string), "sha256:"), "publicationSetId": term.PublicationSetID, "columns": []csvObject{{"ordinal": 2, "semanticId": term.SemanticID, "semanticVersion": term.SemanticVersion, "revisionId": term.RevisionID}}}
	if _, err := o.step(nil); err != nil {
		t.Fatal(err)
	}
	sum, _ := o.c.Manifest.Checksum()
	return func() {
		t.Helper()
		o.store.restart(t)
		if _, err := o.c.followTargets(o.ctx, o.i, sum, o.store.draft, o.store.items, *o.store.rev); err != nil {
			t.Fatal(err, o.store.rev.State)
		}
	}
}

func TestTargetProofExpiry(t *testing.T) {
	for _, mode := range []string{"before", "prepared", "near", "incompatible", "gone", "catalog", "unknown", "received", "pending", "running", "outage"} {
		t.Run(mode, func(t *testing.T) {
			o := newCardOwner(t, false)
			step := waitingTarget(t, o)
			step()
			if mode == "before" {
				o.store.rev.TargetFits[0].Candidate.ExpiresAt = time.Now().Add(-time.Hour)
			}
			step()
			r := o.store.rev
			if r.State != CSVPrepared {
				t.Fatal("not prepared", r.State, r.TargetStop)
			}
			key, hash := r.CommandKey, r.RequestHash
			initial := *r
			old := offeredProofs(*r, 2)[o.alternateKey]
			bridge := o.c.Service.Gateway.(*tableAdoptionBridge)
			send := bridge.execute
			if mode == "running" || mode == "outage" {
				ledger := &faultyLedger{tableAdoptionBridge: bridge}
				o.c.Service.Admission = ledger
				bridge.execute = func(q orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
					if q.RowOperation == orchestration.RowPropose {
						if mode == "running" {
							ledger.reconcile = lostCommit{}
						}
						return orchestration.GatewayResponse{Status: 503, RetryAfter: "3600"}, nil
					}
					return send(q)
				}
				step()
				ledger.reconcile = nil
				r = o.store.rev
				if r.State != CSVUncertain || mode == "running" && !r.DispatchOpen || mode == "outage" && time.Until(r.Due) < 3599*time.Second {
					t.Fatal("lost dispatch", r.State, r.DispatchOpen, r.Due)
				}
				r.Due, r.ResendAt = time.Time{}, time.Time{}
			}
			if mode == "catalog" {
				o.publish()
			}
			if mode != "before" {
				for n, fit := range o.store.draft.RowClass.Pipeline.Columns[2].Fits {
					if fit.Requested {
						expiry := time.Now().Add(-24 * time.Hour)
						if mode == "near" {
							expiry = time.Now().Add(PracticeTimeout / 2)
						}
						o.store.draft.RowClass.Pipeline.Columns[2].Fits[n].Candidate.ExpiresAt = expiry
					}
				}
			}
			uncertain := mode == "received" || mode == "unknown" || mode == "pending"
			if uncertain {
				r.State, r.Delivery, r.Dispatches = CSVUncertain, DeliveryUncertain, 1
			}
			reads, assessments := 0, 0
			bridge.execute = func(q orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
				args := previewObject(q.Arguments)
				switch {
				case q.RowOperation == orchestration.RowReconcile:
					if args["commandKey"] != key || args["requestHash"] != hash {
						t.Fatal("reconciled another command")
					}
					reads++
					if mode == "received" {
						return liveResponse(csvObject{"status": "SUCCEEDED", "requestHash": hash, "practiceRef": o.pin["practiceRef"], "version": r.OwnerVersion + 1, "state": "VERIFYING"}), nil
					}
					if mode == "pending" {
						return liveResponse(csvObject{"status": "PENDING", "requestHash": hash}), nil
					}
					return liveResponse(csvObject{"status": "UNKNOWN", "requestHash": hash}), nil
				case q.CapabilityID == "ouf.semantic.discovery.assess":
					assessments++
					if uncertain && reads == 0 || args["previousProof"] != nil {
						t.Fatal("renewal without reconciliation or with old receipt")
					}
					if mode == "incompatible" {
						return liveResponse(csvObject{"verdict": "INCOMPATIBLE", "reasonCodes": []string{"RANGE_MISMATCH"}}), nil
					}
					if mode == "gone" {
						return semanticProblem(404, "SEM_ASSESS_PUBLISHED_TERM_NOT_FOUND"), nil
					}
				case q.RowOperation == orchestration.RowPropose:
					if args["targetStop"] != nil {
						if args["commandKey"] != key || args["targetStop"] != o.store.rev.TargetStop {
							t.Fatal("wrong stop")
						}
						return liveResponse(csvObject{"state": "TARGET_STOPPED", "targetStop": args["targetStop"], "owner": "HUMAN_THS", "requestId": key, "replacementChallengeId": uuid.NewString()}), nil
					}
					h, err := mutationHash("PROPOSE", args)
					if err != nil || h != o.store.rev.RequestHash || args["commandKey"] != key || o.store.rev.Revision != 3 {
						t.Fatal("changed identity or wrong digest")
					}
				}
				return send(q)
			}
			for range 6 {
				step()
				r = o.store.rev
				if r.TargetStop != "" || r.State != CSVPrepared && r.State != CSVUncertain || mode == "pending" {
					break
				}
				r.Due = time.Time{}
			}
			switch mode {
			case "incompatible", "gone", "catalog":
				want := "CATALOG_CHANGED"
				if mode == "incompatible" {
					want = "INCOMPATIBLE"
				}
				if r.TargetStop != want || !r.followCard() || o.proposals != 1 || assessments > 1 {
					t.Fatal("lost stop", r.State, r.TargetStop, assessments)
				}
				step()
				if o.store.rev.TargetReplacement == "" {
					t.Fatal("stop not delivered")
				}
			case "received", "pending":
				if reads != 1 || assessments != 0 || o.proposals != 1 || hash != r.RequestHash || mode == "received" && r.State != "VERIFYING" || mode == "pending" && r.State != CSVUncertain {
					t.Fatal("lost original", r.State, reads, assessments)
				}
			default:
				if assessments != 1 || r.State != "VERIFYING" || o.proposals != 2 || hash == r.RequestHash || old == "" || offeredProofs(*r, 2)[o.alternateKey] == old || (mode == "outage" || mode == "running") && (reads != 1 || r.Dispatches != 2) {
					t.Fatal("not renewed", r.State, r.Reasons, r.TargetStop, assessments, reads, o.proposals)
				}
				for n, col := range initial.MeaningOffers.Columns {
					for k, option := range col.Options {
						if carriedMeaning(option) != carriedMeaning(r.MeaningOffers.Columns[n].Options[k]) {
							t.Fatal("changed the person's choice", n, k)
						}
					}
				}
				if mode == "prepared" {
					renewed := initial
					if err := renewed.replaceProof(r.RenewedProofs[0]); err != nil {
						t.Fatal(err)
					}
					renewed.Serial++
					renewed.RequestHash = r.RequestHash
					if !initial.CanAdvance(renewed) {
						t.Fatal("unsent renewal rejected")
					}
					bad := renewed
					bad.CommandKey = uuid.NewString()
					if initial.CanAdvance(bad) {
						t.Fatal("command key changed")
					}
					initial.State, initial.Delivery = CSVUncertain, DeliveryUncertain
					if initial.CanAdvance(renewed) {
						t.Fatal("rewrote uncertain delivery")
					}
				}
			}
		})
	}
}

func TestTargetWideRenewal(t *testing.T) {
	synctest.Test(t, testTargetWideRenewal)
}

func testTargetWideRenewal(t *testing.T) {
	w := linkedWorld{root: "urn:geo:Office", key: "urn:geo:key"}
	for n := range 59 {
		property := fmt.Sprintf("urn:geo:p%d", n)
		w.columns = append(w.columns, linkedColumn{fmt.Sprintf("field%d", n), addressLink, addressClass, []string{property}, []string{property}})
	}
	run := newLinkedRun(t, w, true)
	run.cmd.Reading.Nodes, run.cmd.Reading.Fields = nil, nil
	o := startCard(t, run, false, nil)
	step := waitingTarget(t, o)
	s := &o.store.draft.Start
	s.Mandate.Binding = testCSVActiveBinding(s.Mandate, s.ID, time.Now().Add(48*time.Hour))
	o.ctx = WithBatchMandateGateway(t.Context(), tableReviewMandateCheck{view: s.Mandate.BoundView(), onRead: func() {}})
	step()
	step()
	time.Sleep(24 * time.Hour)
	o.paths = nil
	bridge := o.c.Service.Gateway.(*tableAdoptionBridge)
	send := bridge.execute
	limited := false
	bridge.execute = func(q orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if q.CapabilityID == "ouf.semantic.discovery.assess" && len(o.paths) == 30 && !limited {
			limited = true
			return orchestration.GatewayResponse{Status: 429, RetryAfter: "120", Problem: &orchestration.Problem{Status: 429, Code: "RATE_LIMITED"}}, nil
		}
		return send(q)
	}
	for range 65 {
		before := len(o.paths)
		step()
		if len(o.paths) > before+1 {
			t.Fatal("multiple assessments per turn")
		}
		if o.store.rev.State != CSVPrepared {
			break
		}
		if limited && len(o.paths) == 30 {
			if time.Until(o.store.rev.Due) < 120*time.Second {
				t.Fatal("lost Retry-After")
			}
			time.Sleep(time.Until(o.store.rev.Due))
			continue
		}
		time.Sleep(time.Minute)
	}
	// 60 original destinations and the requested alternative.
	if !limited || len(o.paths) != 61 || o.proposals != 2 || o.store.rev.State != "VERIFYING" {
		t.Fatal(o.store.rev.State, len(o.paths), o.proposals)
	}
}

func TestTargetWorkerDelivery(t *testing.T) {
	for _, mode := range []string{"current", "successor", "selective", "local", "alternative", "local-new", "local-restart", "wrong", "expired", "missing-target", "multi"} {
		t.Run(mode, func(t *testing.T) {
			refusal := mode == "wrong" || mode == "missing-target"
			multi := strings.HasPrefix(mode, "local-") || refusal || mode == "multi" || mode == "expired"
			var log bytes.Buffer
			if refusal {
				before := slog.Default()
				slog.SetDefault(slog.New(slog.NewTextHandler(&log, nil)))
				defer slog.SetDefault(before)
			}
			renew := mode == "successor" || mode == "selective" || multi
			var o *cardOwner
			if mode == "local" || multi && mode != "multi" {
				// The key only tells the rows apart. Every other column needs a current term.
				o, _ = localCard(t, false)
			} else {
				o = newCardOwner(t, false)
			}
			if renew {
				o.publish()
			}
			o.recheck(previewObject(o.origin.Basis), nil)
			o.attest(t, "CHANGES_REQUESTED")
			m := o.page["meaningRefresh"].(map[string]any)
			key := uuid.NewString()
			o.alternateKey = "urn:test:posti"
			term := PublishedMatch{SemanticID: o.alternateKey, SemanticVersion: "1.0.0", RevisionID: uuid.NewString(), PublicationSetID: o.serve()}
			o.active[term.SemanticID] = term
			o.page["meaningTargets"] = csvObject{"contract": "ouf.csv.meaning-targets.v1", "requestId": key, "originRevision": 2, "originBasisHash": strings.TrimPrefix(m["basisHash"].(string), "sha256:"), "publicationSetId": term.PublicationSetID, "columns": []csvObject{{"ordinal": 2, "semanticId": term.SemanticID, "semanticVersion": term.SemanticVersion, "revisionId": term.RevisionID}}}
			if _, err := o.c.CSVObserve(o.ctx, o.i, o.store.draft.Start, o.origin); err != nil || o.store.rev.Revision != 1 {
				t.Fatal("observation", err)
			}
			if seen, err := o.c.CSVAdvance(o.ctx, o.i, o.store.draft.Start); err != nil || seen.MeaningTargets == nil || o.store.rev.Revision != 1 || o.proposals != 1 {
				t.Fatal("chat consumed request", err)
			}
			o.paths = nil
			probes := 0
			prepared, checked, targetChecked := false, false, false
			var chosen string
			bridge := o.c.Service.Gateway.(*tableAdoptionBridge)
			send := bridge.execute
			bridge.execute = func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
				if prepared && req.CSVPublication && previewObject(req.Arguments)["semanticId"] == o.alternateKey {
					targetChecked = true
				}
				if prepared && req.CSVPublication && previewObject(req.Arguments)["semanticId"] == chosen {
					checked = true
				}
				if mode == "alternative" && req.CapabilityID == "ouf.semantic.consultation.read" && !req.CSVPublication && previewObject(req.Arguments)["semanticId"] == o.alternateKey {
					// A generic label comes after the property already in use, which stays in the basis.
					return liveResponse(testCSVTermDetail(o.active[o.alternateKey], "PROPERTY", "Descrizione")), nil
				}
				if req.CapabilityID == "ouf.semantic.discovery.assess" && previewObject(req.Arguments)["previousProof"] != nil {
					probes++
					if mode == "selective" {
						args := previewObject(req.Arguments)
						n, _ := args["target"].(csvObject)["ordinal"].(json.Number).Int64()
						d := o.store.draft
						old := reuseChoices(d.RowClass, o.store.items[n]).Preferred
						if n != 1 {
							return liveResponse(csvObject{"reuse": csvObject{"reusable": false, "reason": "REVISION_CHANGED"}}), nil
						}
						pub := o.active[old.TermRef]
						body := previewObject(o.assessment(int(n), &pub))
						body["expiresAt"] = old.ExpiresAt
						body["reuse"] = reuseAnswer(args["previousProof"], pub, d.Start.CSV.Pin.Catalog, RowCatalog{PublicationSetID: term.PublicationSetID, Hash: o.pin["catalog"].(csvObject)["hash"].(string)})
						return liveResponse(body), nil
					}
					if probes == 1 && !multi {
						return orchestration.GatewayResponse{Status: 503, RetryAfter: "90"}, nil
					}
					return orchestration.GatewayResponse{Status: 400}, nil
				}
				return send(req)
			}
			w := BatchWorker{Store: &targetWorkerStore{liveStore: o.store}, Service: o.c.Service, Manifest: o.c.Manifest, Mandates: o.ctx.Value(batchMandateContextKey{}).(BatchMandateGateway)}
			if renew {
				w.Store = &targetRenewStore{correctionStore: &correctionStore{pipelineStore: pipelineStore{o.store}, o: o, t: t}}
			}
			q := &BatchDecisionAuthorities{proofs: map[string]batchAuthority{o.store.draft.AnalysisID: {identity: o.i, expires: time.Now().Add(50 * time.Second)}}}
			for range 12 {
				if mode != "local-new" {
					o.store.restart(t)
				}
				// Advance the queue clock, never renew the delegation.
				entry, ok := q.proofs[o.store.draft.AnalysisID]
				if !ok {
					t.Fatal("worker lost its queue entry")
				}
				entry.resumeAt = time.Time{}
				q.proofs[o.store.draft.AnalysisID] = entry
				if _, err := w.runCSVLink(o.ctx, q); err != nil {
					t.Fatal(err, o.store.rev.State)
				}
				if multi && chosen == "" && w.Store.(*targetRenewStore).moved {
					chosen = twoOpenMeanings(t, o)
				}
				if multi && !prepared && o.store.rev.State == CSVPrepared {
					prepared = true
					v := &o.store.items[1].Disposition
					switch mode {
					case "wrong":
						other := v.MeaningOptions[1]
						different, ok := v.ChooseMeaning(o.store.items[1].Search, nil, TableChange{Action: "ADOPT", AssessRef: other.AssessRef, Reason: provisionalReason}, time.Now())
						if !ok || different.Preferred.TermRef == chosen {
							t.Fatal("expected a different current term")
						}
						*v = different
					case "missing-target":
						delete(o.store.draft.RowClass.Pipeline.Columns, 2)
					case "expired":
						v.Preferred.ExpiresAt = time.Now().Add(-time.Hour)
					}
				}
				if refusal {
					if o.store.rev.State == CSVRefused {
						if !prepared || o.proposals != 1 || o.store.rev.followCard() || !slices.Equal(o.store.rev.Reasons, []string{CSVTermUnverifiable}) || !strings.Contains(log.String(), "cause="+ErrProfile.Error()) || strings.Contains(log.String(), chosen) {
							t.Fatal("invalid refusal", o.store.rev.Reasons, log.String())
						}
						return
					}
				}
				if mode == "successor" && probes == 1 {
					if o.store.rev.Due.Before(time.Now().Add(89*time.Second)) || o.store.rev.TargetStop != "" || o.store.rev.TargetReuse == nil {
						t.Fatal("attesa per la prova", o.store.rev.TargetStop, o.store.rev.Due)
					}
					o.store.rev.Due = time.Now().Add(-time.Second)
					// The admission ledger has its own durable Retry-After.
					admission := bridge.Attempt(uuid.MustParse(bridge.calls[len(bridge.calls)-1].AttemptID))
					admission.Observation.Due = o.store.rev.Due
					if admission.AttemptState == "RUNNING" {
						admission.AttemptState = "UNKNOWN"
					}
				}
				if o.store.rev.State == "VERIFYING" && o.store.rev.CommandKey == key {
					break
				}
			}
			got := o.store.rev
			if multi && (!prepared || !checked || !targetChecked || probes == 0 || refusal) {
				t.Fatal("missing verification", prepared, checked, targetChecked, probes, got.State)
			}
			wantPaths := 1
			if mode == "expired" {
				wantPaths++
			}
			if !multi && probes != map[string]int{"current": 0, "local": 0, "alternative": 0, "successor": 2, "selective": len(o.store.items)}[mode] || o.proposals != 2 || got.CommandKey != key || got.Revision != 3 || len(o.paths) != wantPaths || o.paths[0] != o.alternateKey || got.MeaningReview.Confirmed != 0 || got.Meaning != nil {
				t.Fatalf("delivery: %d %s %d %d probes=%d", o.proposals, got.State, got.Revision, len(o.paths), probes)
			}
			carried := *got
			progress := CSVMeaningProgress{Total: len(got.MeaningOffers.Columns), Confirmed: 1}
			if err := carried.matchReview(o.store.draft.Start.CSV.Pin, nil, nil, nil, wire255(progress), got.Revision, got.OwnerVersion, got.BasisHash); err != nil || carried.MeaningReview.Confirmed != 1 || carried.Meaning != nil {
				t.Fatal("owner carry", err)
			}
			t.Setenv(manifest.LiveCatalogsSetting, "true")
			t.Setenv(manifest.ExternalDiscoverySetting, "false")
			ordinary := *got
			ordinary.MeaningReview = &CSVMeaningProgress{Total: len(got.MeaningOffers.Columns) + 1}
			if got.TargetOrigin.answersTargets(carried) || !got.TargetOrigin.answersTargets(*got) || !got.TargetOrigin.answersTargets(ordinary) {
				t.Fatal("ordinary review must start without confirmations")
			}
			t.Setenv(manifest.ExternalDiscoverySetting, "true")
			if !got.TargetOrigin.answersTargets(carried) || got.TargetOrigin.answersTargets(ordinary) {
				t.Fatal("owner kept a compatible choice")
			}
			carried.MeaningReview.Confirmed = carried.MeaningReview.Total + 1
			if got.TargetOrigin.answersTargets(carried) {
				t.Fatal("invalid progress")
			}
			if mode == "selective" && w.Store.(*targetRenewStore).reused != 1 {
				t.Fatal("prova attestata persa")
			}
			for n, col := range got.MeaningOffers.Columns {
				if n != 2 && (!renew && Digest(col) != Digest(o.origin.MeaningOffers.Columns[n]) || len(col.Options) == 0) {
					t.Fatal("unrelated change", n)
				}
				first := 0
				if mode == "alternative" {
					first = 1
				}
				if n == 2 && (len(col.Options) <= first || !renew && len(col.Options) != 2 || !strings.Contains(string(col.Options[first].Leaf), o.alternateKey)) {
					t.Fatal("missing alternative")
				}
			}
			if got.RefreshedBy != key || got.TargetOrigin == nil || got.TargetOrigin.MeaningTargets == nil || got.TargetOrigin.MeaningTargets.RequestID != key {
				t.Fatal("lost request identity")
			}
			if _, err := o.c.CSVStep(o.ctx, o.i, o.store.draft.Start, &CSVCommand{Action: "PROPOSE", AnalysisID: o.store.draft.AnalysisID, CommandKey: key, Reading: *got.Reading}); err == nil && o.proposals != 2 {
				t.Fatal("duplicate effect")
			}
			if o.proposals != 2 {
				t.Fatal("request replayed")
			}
		})
	}
}

type targetRenewStore struct {
	*correctionStore
	BatchWorkerStore
}

func TestTargetRestartAndNewOwnerVersion(t *testing.T) {
	o := newCardOwner(t, false)
	o.recheck(previewObject(o.origin.Basis), nil)
	o.attest(t, "CHANGES_REQUESTED")
	m := o.page["meaningRefresh"].(map[string]any)
	o.alternateKey = "urn:test:posti"
	term := PublishedMatch{SemanticID: o.alternateKey, SemanticVersion: "1.0.0", RevisionID: uuid.NewString(), PublicationSetID: o.serve()}
	o.active[term.SemanticID] = term
	o.page["meaningTargets"] = csvObject{"contract": "ouf.csv.meaning-targets.v1", "requestId": uuid.NewString(), "originRevision": 2, "originBasisHash": strings.TrimPrefix(m["basisHash"].(string), "sha256:"), "publicationSetId": term.PublicationSetID, "columns": []csvObject{{"ordinal": 2, "semanticId": term.SemanticID, "semanticVersion": term.SemanticVersion, "revisionId": term.RevisionID}}}
	if _, err := o.step(nil); err != nil {
		t.Fatal(err)
	}
	sum, _ := o.c.Manifest.Checksum()
	step := func() {
		t.Helper()
		o.store.restart(t)
		_, err := o.c.followTargets(o.ctx, o.i, sum, o.store.draft, o.store.items, *o.store.rev)
		if err != nil {
			t.Fatal(err)
		}
	}
	o.down = 1
	step()
	if o.store.rev.TargetWaitSince.IsZero() || !o.store.rev.Due.After(time.Now()) || o.store.rev.TargetStop != "" {
		t.Fatal("no durable pause", o.store.rev.TargetStop)
	}
	serial := o.store.rev.Serial
	step()
	if o.store.rev.Serial != serial {
		t.Fatal("retried before due")
	}
	o.store.rev.Due = time.Now().Add(-time.Second)
	o.store.rev.TargetWaitSince = time.Now().Add(-48 * time.Hour)
	o.store.rev.ConsecutiveFailures = MaxRetryAttempts
	o.down = 1
	step()
	if !o.store.rev.TargetIncident || o.store.rev.TargetStop != "" || o.store.rev.Due.After(time.Now().Add(15*time.Minute)) || !o.store.rev.Due.After(time.Now()) {
		t.Fatal("unbounded wait or exhaustion after outage")
	}
	o.store.rev.Due = time.Now().Add(-time.Second)
	step()
	if o.store.rev.TargetIncident {
		t.Fatal("incident still open after recovery")
	}
	if len(o.store.rev.TargetFits) != 1 || !o.store.rev.TargetWaitSince.IsZero() {
		t.Fatal("missing proof after pause", o.store.rev.TargetStop)
	}
	v := o.page["version"].(int) + 1
	o.page["version"], o.page["lockVersion"] = v, v
	step()
	if o.store.rev.TargetStop == "" || o.proposals != 1 {
		t.Fatal("obsolete request delivered")
	}
}

func TestTargetRefusals(t *testing.T) {
	o := newCardOwner(t, false)
	d := o.store.draft
	o.alternateKey = "urn:test:posti"
	term := PublishedMatch{SemanticID: o.alternateKey, SemanticVersion: "1.0.0", RevisionID: uuid.NewString(), PublicationSetID: d.Start.CSV.Pin.Catalog.PublicationSetID}
	o.active[term.SemanticID] = term
	col := meaningTarget{Ordinal: 2, SemanticID: term.SemanticID, SemanticVersion: term.SemanticVersion, RevisionID: term.RevisionID}
	sum, _ := o.c.Manifest.Checksum()
	bridge := o.c.Service.Gateway.(*tableAdoptionBridge)
	send := bridge.execute
	for _, mode := range []string{"inactive", "version", "revision", "class"} {
		t.Run(mode, func(t *testing.T) {
			target := col
			if mode == "version" {
				target.SemanticVersion = "2.0.0"
			}
			if mode == "revision" {
				target.RevisionID = uuid.NewString()
			}
			if mode == "class" {
				o.alternateKey = ""
			}
			bridge.execute = func(q orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
				result, err := send(q)
				if mode == "inactive" && q.CSVPublication {
					doc := previewObject(result.Body)
					doc["status"] = "RETIRED"
					return liveResponse(doc), nil
				}
				return result, err
			}
			if _, err := o.c.targetFit(o.ctx, o.i, sum, d, o.store.items[2], *o.origin.Reading, target); err == nil {
				t.Fatal("accepted unverifiable property")
			}
		})
	}
	if o.proposals != 1 {
		t.Fatal("unexpected proposal")
	}
}

func TestTargetEnvelopeClosed(t *testing.T) {
	col := csvObject{"ordinal": 0, "semanticId": "urn:test:posti", "semanticVersion": "1", "revisionId": uuid.NewString()}
	h := Digest("base")
	origin := CSVRevision{Revision: 2, BasisHash: "sha256:" + h, Reading: &CSVReading{}, Delivery: CSVReceived, MeaningOffers: &CSVMeaningOffers{Columns: []meaningColumn{{Ordinal: 0}}}}
	req := csvObject{"contract": "ouf.csv.meaning-targets.v1", "requestId": uuid.NewString(), "originRevision": 2, "originBasisHash": h, "publicationSetId": uuid.NewString(), "columns": []csvObject{col}}
	raw, _ := json.Marshal(req)
	r := origin
	if err := r.readTargets(raw, "CHANGES_REQUESTED", 3); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(csvObject){
		func(m csvObject) { m["originRevision"] = 1 },
		func(m csvObject) { m["originBasisHash"] = Digest("changed") },
		func(m csvObject) { m["columns"] = []csvObject{col, col} },
		func(m csvObject) { m["columns"] = []any{} },
		func(m csvObject) { m["requestId"] = "not-a-uuid" },
		func(m csvObject) { m["columns"].([]any)[0].(csvObject)["ordinal"] = 1 },
		func(m csvObject) { m["columns"].([]any)[0].(csvObject)["semanticVersion"] = strings.Repeat("x", 129) },
		func(m csvObject) { m["columns"].([]any)[0].(csvObject)["semanticVersion"] = "1 2" },
		func(m csvObject) { m["columns"].([]any)[0].(csvObject)["entries"] = []string{"CELLA_SENTINELLA"} },
		func(m csvObject) { m["frequency"] = 23 },
	} {
		r := origin
		doc := previewObject(raw)
		change(doc)
		body, _ := json.Marshal(doc)
		if err := r.readTargets(body, "CHANGES_REQUESTED", 3); err == nil || strings.Contains(err.Error(), "CELLA_SENTINELLA") || r.MeaningTargets != nil {
			t.Fatal("invalid request admitted or disclosed")
		}
	}
}

func TestNationalBeforePublished(t *testing.T) {
	_, store, _, _, _ := columnRun(t, 1)
	d := store.draft
	d.Start.CSV.MeaningReview = true
	d.Start.CSV.Pin.Verification = "PROFILE_VERIFIED"
	job := TableWork{Start: d.Start, ClassRef: d.RowClass.ClassRef, BeforePlan: true, Columns: []TableWorkItem{{Ordinal: 0, Name: "capienza_pubblico"}}}
	r := columnHandoff(job)[0]
	if r.State.Stage != BatchRequest || r.Due.IsZero() || r.State.PublishedSearch {
		t.Fatal("skipped national search")
	}
}

func TestGenericMeasureNeedsOtherWords(t *testing.T) {
	s := &csvColumnSearch{Stage: 8}
	for _, label := range []string{"numero", "valore"} {
		c := TableCandidate{TermRef: "urn:test:" + label, Path: []string{"urn:test:" + label}, TableAssessment: TableAssessment{Verdict: "FIT", AssessRef: uuid.NewString()}}
		s.addFit(c, label, nil)
	}
	v := s.disposition(TableReviewItem{Name: "posti"}).SafeMeanings()
	if !s.onlyGenericFits() || len(v.MeaningOptions) != 2 || !strings.Contains(v.MeaningOptions[0].Definition, "che cosa misura") {
		t.Fatal("generic considered safe")
	}
}

func TestTargetExistingReview(t *testing.T) {
	o := newCardOwner(t, false)
	o.recheck(previewObject(o.origin.Basis), nil)
	o.attest(t, "IN_REVIEW")
	seen, err := o.step(nil)
	if err != nil || seen.State != "IN_REVIEW" {
		t.Fatal(err, seen.State)
	}
	v := o.page["version"].(int) + 1
	o.page["version"], o.page["lockVersion"], o.page["state"] = v, v, "CHANGES_REQUESTED"
	o.page["meaningTargets"] = csvObject{"contract": "ouf.csv.meaning-targets.v1", "requestId": uuid.NewString(), "originRevision": seen.Revision, "originBasisHash": strings.TrimPrefix(seen.BasisHash, "sha256:"), "publicationSetId": o.serve(), "columns": []csvObject{{"ordinal": 2, "semanticId": "urn:test:posti", "semanticVersion": "1", "revisionId": uuid.NewString()}}}
	got, err := o.step(nil)
	if err != nil || got.MeaningTargets == nil || got.State != "CHANGES_REQUESTED" {
		t.Fatal("existing review", err, got.State)
	}
}

func TestTargetOnFullCard(t *testing.T) {
	s := csvColumnSearch{Fits: make([]csvCatalogFit, columnHits+1)}
	for k := range s.Fits {
		s.Fits[k].Candidate.Path = []string{"urn:test:p"}
	}
	s.Fits[columnHits].Generic = true
	s.Fits[columnHits].Requested = true
	ranked := s.orderedFits("posti")
	if len(ranked) != columnHits+1 || !ranked[columnHits-1].Requested || ranked[0].Requested {
		t.Fatal("lost requested alternative or changed preference")
	}
}

func TestTargetSearchCompleteness(t *testing.T) {
	_, store, _, _, _ := columnRun(t, 1)
	d := store.draft
	d.Start.CSV.MeaningReview = true
	d.Start.CSV.Pin.Verification = "PROFILE_VERIFIED"
	d.Start.CSV.ReaderProofs = json.RawMessage(`{"columns":[{"reader":"INTEGER_V1"}]}`)
	s := &csvColumnSearch{Intent: "capienza_pubblico", Stage: 8, RowChecked: true, Batch: &columnProgress{Result: &columnResult{Complete: true}}}
	item := TableReviewItem{Name: "capienza_pubblico"}
	item.Search.RequestID = uuid.NewString()
	q := s.rowQueries(d.Start.CSV, item, d.RowClass.ClassRef)
	if len(q) < 3 || q[1] != "posti" || q[2] != csvCatalogQuery(d.RowClass.ClassRef) {
		t.Fatal("missing synonym or class check")
	}
	d.RowClass.Pipeline = &CSVPipeline{Stage: 8, Columns: map[int]*csvColumnSearch{0: s}}
	offers := &CSVMeaningOffers{Columns: []meaningColumn{{Use: "VALUE", Complete: true}}}
	hint := func() string { return d.meaningHint(offers, []TableReviewItem{item}) }
	if hint() != "CAPACITY" {
		t.Fatal("complete search", hint())
	}
	s.Live = &liveCatalogSearch{V2: &liveDiscovery{State: "PARTIAL"}}
	t.Setenv(manifest.LiveCatalogsSetting, "true")
	t.Setenv(manifest.ExternalDiscoverySetting, "false")
	if hint() != "CAPACITY" {
		t.Fatal("disabled discovery changed ordinary hint", hint())
	}
	t.Setenv(manifest.ExternalDiscoverySetting, "true")
	if hint() != "INCOMPLETE" {
		t.Fatal("partial discovery suggested creation")
	}
	s.Live.V2.State = "NO_MATCH"
	if hint() != "INCOMPLETE" {
		t.Fatal("unreceived completion")
	}
	s.Live.V2.Delivery = &liveDelivery{State: "NO_MATCH", Phase: "RECORDED"}
	if hint() != "CAPACITY" {
		t.Fatal("recorded completion")
	}
	s.Truncated = true
	if hint() != "INCOMPLETE" {
		t.Fatal("absence inferred from incomplete search")
	}
	s.Truncated = false
	item.Search.RequestID = ""
	if hint() != "" {
		t.Fatal("no national proof")
	}
}

func TestColumnTermDetailsOptIn(t *testing.T) {
	q := columnRequest{Contract: columnContract, Publication: uuid.NewString(), Depth: 3, Limit: 5, Intents: []columnIntent{{ID: Digest("posti")}}}
	hit := csvObject{"semanticId": "urn:test:posti", "semanticVersion": "1", "revisionId": uuid.NewString(), "path": []string{"urn:test:posti"}, "label": "Posti", "score": 9000, "reasons": []string{"PROPERTY_LABEL"}, "reader": textReader, "datatype": "urn:test:integer", "unit": csvObject{"label": "posti"}}
	wire := func() []byte {
		b, _ := json.Marshal(csvObject{"contract": columnContract, "ruleVersion": columnRule, "publicationSetId": q.Publication, "results": []csvObject{{"intentId": q.Intents[0].ID, "state": "PROPOSALS", "complete": true, "hasMore": false, "hits": []csvObject{hit}}}})
		return b
	}
	if _, err := q.decode(wire(), 262144); err == nil {
		t.Fatal("details accepted without opt-in")
	}
	if err := json.Unmarshal([]byte(`{"includeTermDetails":true}`), &q); err != nil {
		t.Fatal(err)
	}
	if _, err := q.decode(wire(), 262144); err != nil {
		t.Fatal("missing term details", err)
	}
	results, err := q.decode(wire(), 262144)
	if err != nil || results[0].Hits[0].describe("") != "Numero intero · Unità posti" {
		t.Fatal("missing quantity projection")
	}
	hit["vocabularyRef"] = "urn:test:elenco"
	if _, err := q.decode(wire(), 262144); err == nil {
		t.Fatal("conflicting kinds")
	}
	unit := hit["unit"]
	delete(hit, "unit")
	delete(hit, "datatype")
	if _, err := q.decode(wire(), 262144); err != nil {
		t.Fatal("vocabulary", err)
	}
	delete(hit, "vocabularyRef")
	hit["datatype"], hit["unit"] = "urn:test:integer", unit
	hit["unit"].(csvObject)["entries"] = []string{"CELLA_SENTINELLA"}
	if _, err := q.decode(wire(), 262144); err == nil || strings.Contains(err.Error(), "CELLA_SENTINELLA") {
		t.Fatal("unsafe unit")
	}
}

func TestTargetStopDeliveryAfterRestart(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://ths.invalid")
	for name, reason := range map[string]string{
		"renewed": "INCOMPATIBLE", "swapped": "INCOMPATIBLE", "denied": "INCOMPATIBLE",
		"lost-renewed": "INCOMPATIBLE", "wrong-request": "INCOMPATIBLE",
		"legacy-renewed": "INCOMPATIBLE", "wrong-current": "INCOMPATIBLE", "wrong-origin": "INCOMPATIBLE",
		"wrong-replacement": "INCOMPATIBLE", "wrong-version": "INCOMPATIBLE",
		"paused": "INCOMPATIBLE", "chat": "INCOMPATIBLE",
		"incompatible": "INCOMPATIBLE", "catalog": "CATALOG_CHANGED", "verification": "VERIFICATION_FAILED", "lost": "INCOMPATIBLE", "revoked": "INCOMPATIBLE",
	} {
		t.Run(name, func(t *testing.T) {
			o := newCardOwner(t, false)
			o.recheck(previewObject(o.origin.Basis), nil)
			o.attest(t, "CHANGES_REQUESTED")
			m := o.page["meaningRefresh"].(map[string]any)
			key, replacement := uuid.NewString(), uuid.NewString()
			o.alternateKey = "urn:test:posti"
			term := PublishedMatch{SemanticID: o.alternateKey, SemanticVersion: "1.0.0", RevisionID: uuid.NewString(), PublicationSetID: o.serve()}
			o.active[term.SemanticID] = term
			hash := strings.TrimPrefix(m["basisHash"].(string), "sha256:")
			o.page["meaningTargets"] = csvObject{"contract": "ouf.csv.meaning-targets.v1", "requestId": key, "originRevision": 2, "originBasisHash": hash, "publicationSetId": term.PublicationSetID, "columns": []csvObject{{"ordinal": 2, "semanticId": term.SemanticID, "semanticVersion": term.SemanticVersion, "revisionId": term.RevisionID}}}
			if _, err := o.step(nil); err != nil {
				t.Fatal(err)
			}
			if name == "paused" || name == "chat" {
				now := time.Now()
				obs := orchestration.ObserveOwner(orchestration.GatewayResponse{Status: 503, RetryAfter: "3600"}, nil, now)
				wait := WithBatchMandateGateway(o.ctx, failedMandate{failure: &BatchMandateError{ownerDecision(orchestration.Mandate, obs, nil, now)}})
				if name == "paused" {
					sum, _ := o.c.Manifest.Checksum()
					if _, err := o.c.followTargets(wait, o.i, sum, o.store.draft, o.store.items, *o.store.rev); err != nil {
						t.Fatal(err)
					}
				} else if _, err := o.c.CSVStep(wait, o.i, o.store.draft.Start, nil); err != nil {
					t.Fatal(err)
				}
				o.store.restart(t)
				if o.store.rev.Due.Before(now.Add(time.Hour)) {
					t.Fatal("lost mandate Retry-After")
				}
				ctx := WithBatchMandateGateway(o.ctx, tableReviewMandateCheck{onRead: func() { t.Fatal("early mandate check") }})
				got, err := o.c.CSVStep(ctx, o.i, o.store.draft.Start, nil)
				if err != nil || got.ReviewURL != "" || Digest(got) != Digest(CSVRevision{State: CSVTargetWait, Due: o.store.rev.Due}) {
					t.Fatal("unsafe pause", err)
				}
				return
			}
			if reason == "CATALOG_CHANGED" {
				o.publish()
			}
			sum, _ := o.c.Manifest.Checksum()
			bridge := o.c.Service.Gateway.(*tableAdoptionBridge)
			send := bridge.execute
			sent, reads := 0, 0
			version := o.page["version"].(int)
			lost := name == "lost" || name == "lost-renewed"
			wrong := strings.HasPrefix(name, "wrong-")
			bridge.execute = func(q orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
				if q.CapabilityID == csvRead {
					reads++
				}
				if q.CapabilityID == "ouf.semantic.discovery.assess" {
					if reason == "INCOMPATIBLE" {
						return liveResponse(csvObject{"verdict": "INCOMPATIBLE", "reasonCodes": []string{"RANGE_MISMATCH"}}), nil
					}
					return liveResponse(csvObject{"secret": "PRIVATE"}), nil
				}
				if q.RowOperation == orchestration.RowPropose {
					s := o.store.draft.Start
					expected := csvObject{"practiceRef": s.CSV.Pin.PracticeRef, "analysisId": s.CSV.ModelID, "batchId": s.ID, "expectedVersion": version, "commandKey": key, "originRevision": 2, "originBasisHash": hash, "targetStop": reason}
					if q.IdempotencyKey != key || q.CapabilityID != csvReview || Digest(previewObject(q.Arguments)) != Digest(expected) || reads == 0 || o.store.rev.TargetStop != reason {
						t.Fatal("unfenced or invalid stop", string(q.Arguments))
					}
					reads = 0
					sent++
					if sent == 1 && name == "denied" {
						return semanticProblem(403, "ROW_DENIED"), nil
					}
					if sent == 1 && !lost {
						return orchestration.GatewayResponse{Status: 503, RetryAfter: "120"}, nil
					}
					delete(o.page, "meaningTargets")
					o.page["state"], o.page["version"], o.page["lockVersion"] = "IN_REVIEW", version+1, version+1
					o.page["challengeId"] = replacement
					o.page["reviewUrl"] = "https://ths.invalid/trusted-human/onboarding/?challenge=" + replacement
					o.page["challengeStatus"], o.page["humanReviewPending"], o.page["expiresAt"] = "CREATED", true, time.Now().Add(time.Hour)
					if lost {
						return orchestration.GatewayResponse{}, context.DeadlineExceeded
					}
					return liveResponse(csvObject{"state": "TARGET_STOPPED", "targetStop": reason, "owner": "HUMAN_THS", "requestId": key, "replacementChallengeId": replacement}), nil
				}
				return send(q)
			}
			for range 8 {
				o.store.restart(t)
				o.store.rev.Due = time.Time{}
				if name == "revoked" && o.store.rev.TargetStop != "" {
					view := o.store.draft.Start.Mandate.BoundView()
					view.State = "REVOKED"
					o.ctx = WithBatchMandateGateway(o.ctx, tableReviewMandateCheck{view: view, onRead: func() {}})
				}
				_, err := o.c.followTargets(o.ctx, o.i, sum, o.store.draft, o.store.items, *o.store.rev)
				if err != nil {
					t.Fatal(err)
				}
				if sent == 1 && name == "denied" {
					r := o.store.rev
					if !r.TargetHeld || r.TargetStop != reason || !slices.Equal(r.Reasons, []string{"ROW_DENIED"}) || r.followCard() {
						t.Fatal("delivery denial lost", r.Reasons)
					}
					next, ok := r.ReopenRights()
					if !ok || !next.followCard() || next.TargetDispatches != 1 || next.Serial != r.Serial+1 {
						t.Fatal("denial not reopened")
					}
					o.store.rev = &next
				} else if sent == 1 && !lost && time.Until(o.store.rev.Due) < 119*time.Second {
					t.Fatal("lost Retry-After", time.Until(o.store.rev.Due))
				}
				if (o.store.rev.TargetReplacement != "" || lost && sent == 1) && o.store.rev.MeaningTargets != nil && !o.store.rev.TargetHeld && (strings.HasSuffix(name, "renewed") || wrong || name == "swapped") {
					id := uuid.NewString()
					o.page["challengeId"], o.page["reviewUrl"] = id, "https://ths.invalid/trusted-human/onboarding/?challenge="+id
					if name != "swapped" {
						o.page["version"], o.page["lockVersion"] = version+2, version+2
						proof := csvObject{"requestId": key, "replacementChallengeId": replacement, "replacementVersion": version + 1}
						switch name {
						case "wrong-request":
							proof["requestId"] = uuid.NewString()
						case "wrong-replacement":
							proof["replacementChallengeId"] = uuid.NewString()
						case "wrong-version":
							proof["replacementVersion"] = version + 2
						case "wrong-current":
							proof["replacementChallengeId"] = id
						case "wrong-origin":
							proof["replacementVersion"] = version
						case "lost-renewed":
							o.page["version"], o.page["lockVersion"] = version+4, version+4
						}
						if name != "legacy-renewed" {
							o.page["reviewRenewal"] = proof
						}
					}
				}
				if o.store.rev.TargetStop != "" && o.store.rev.MeaningTargets != nil {
					late := *o.store.rev
					late.Serial++
					late.TargetFits = append(late.TargetFits, csvCatalogFit{})
					if o.store.rev.CanAdvance(late) {
						t.Fatal("late positive checkpoint admitted during stop")
					}
					if o.store.rev.Admit(key, Digest(o.store.rev.MeaningTargets)) == nil {
						t.Fatal("positive delivery admitted during stop")
					}
				}
				if o.store.rev.State == "IN_REVIEW" {
					break
				}
			}
			got := o.store.rev
			if name == "revoked" {
				if sent != 0 || !got.TargetHeld {
					t.Fatal("sent with revoked mandate", sent, got.TargetHeld)
				}
				if _, err := o.c.CSVStep(o.ctx, o.i, o.store.draft.Start, nil); err == nil {
					t.Fatal("showed a revoked result")
				}
				return
			}
			want := 2
			if name == "swapped" || wrong {
				if !got.TargetHeld || sent != 2 {
					t.Fatal("unproven replacement accepted")
				}
				return
			}
			if strings.HasSuffix(name, "renewed") {
				version++
				if name == "lost-renewed" {
					version += 2
				}
				page, e := o.step(nil)
				if e != nil || got.TargetReplacement != replacement || page.ReviewURL != o.page["reviewUrl"] {
					t.Fatal("renewal lost", got.State, got.TargetHeld)
				}
			}
			if lost {
				want = 1
			}
			if got.TargetReplacement != replacement || got.TargetRequest != key || sent != want || reads == 0 || got.TargetStop != reason || got.MeaningTargets != nil || got.State != "IN_REVIEW" || got.OwnerVersion != int64(version+1) {
				t.Fatalf("posts %d reads %d state %s reason %s", sent, reads, got.State, got.TargetStop)
			}
		})
	}
}

func twoOpenMeanings(t *testing.T, o *cardOwner) string {
	t.Helper()
	item := &o.store.items[1]
	v := item.Disposition
	other := PublishedMatch{SemanticID: "urn:test:other", RevisionID: uuid.NewString(), SemanticVersion: "1.0.0", PublicationSetID: o.store.draft.Start.CSV.Pin.Catalog.PublicationSetID}
	o.active[other.SemanticID] = other
	search := csvColumnSearch{Stage: 8, Reached: 5, Intent: item.Name}
	search.addFit(*v.Preferred, item.Name, nil)
	search.addFit(o.candidate(t, 1, &other), "Altro", nil)
	item.Disposition = search.disposition(*item)
	if item.Disposition.Kind != "CANDIDATE" || len(item.Disposition.MeaningOptions) != 2 || item.Disposition.Publication != nil {
		t.Fatal("expected two open meanings")
	}

	return item.Disposition.Preferred.TermRef
}

func TestFirstPreparedMeaningRestart(t *testing.T) {
	o, _ := localCard(t, false)
	d := o.store.draft
	d.RowClass.Pipeline = nil
	chosen := twoOpenMeanings(t, o)
	rev, err := BuildCSV(d, o.store.items, o.cmd.Reading, nil)
	if err != nil {
		t.Fatal(err)
	}
	rev.State, rev.Delivery, rev.CommandKey, rev.Reading, rev.Started = CSVPrepared, DeliveryPrepared, uuid.NewString(), &o.cmd.Reading, time.Now()
	rev.RequestHash, err = mutationHash("PROPOSE", rev.proposal(d.Start))
	if err != nil {
		t.Fatal(err)
	}
	o.store.rev, o.store.draft = &rev, d
	o.store.items[1].Disposition.Preferred.ExpiresAt = time.Now().Add(-time.Hour)
	o.store.restart(t)
	bridge := o.c.Service.Gateway.(*tableAdoptionBridge)
	send := bridge.execute
	checked := false
	bridge.execute = func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if req.CSVPublication && previewObject(req.Arguments)["semanticId"] == chosen {
			checked = true
		}
		return send(req)
	}
	before := o.proposals
	got, err := o.step(nil)
	if err != nil || got.State != CSVPrepared || got.RequestHash == rev.RequestHash || got.CommandKey != rev.CommandKey || o.proposals != before {
		t.Fatal("ordinary renewal", err, got.State)
	}
	got, err = o.step(nil)
	if err != nil || got.State != "VERIFYING" || o.proposals != before+1 || !checked {
		t.Fatal(err, got.State, o.proposals, checked)
	}
}
