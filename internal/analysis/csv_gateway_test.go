package analysis

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

// Gateway b4baf92, tests/fixtures/csv-chat-v1.json, original Onboarding cases.
func gatewayCases(t *testing.T) map[string]map[string]json.RawMessage {
	t.Helper()
	raw, err := os.ReadFile("../testdata/csv-chat-v1.json")
	var fixture struct {
		Cases []struct {
			Route, Variant string
			Expected       json.RawMessage
		}
	}
	if err != nil || fmt.Sprintf("%x", sha256.Sum256(raw)) != "0b52b169b830d35ba83bc55179a49215439b4391276104b687e8a689c712da38" || json.Unmarshal(raw, &fixture) != nil || len(fixture.Cases) != 24 {
		t.Fatal("Gateway fixture drift", err)
	}
	out := map[string]map[string]json.RawMessage{}
	for _, v := range fixture.Cases {
		if out[v.Variant] == nil {
			out[v.Variant] = map[string]json.RawMessage{}
		}
		if v.Variant == "512-columns" {
			var doc any
			if json.Unmarshal(v.Expected, &doc) != nil {
				t.Fatal("compressed case")
			}
			v.Expected = wire255(expandGateway(doc, 0))
		}
		out[v.Variant][v.Route] = v.Expected
	}
	return out
}

// Same repeat template as tests/test_gateway_1058.py.
func expandGateway(value any, i int) any {
	switch x := value.(type) {
	case string:
		if x == "$i" {
			return i
		}
		return strings.ReplaceAll(x, "$i", fmt.Sprint(i))
	case map[string]any:
		o := map[string]any{}
		if x["repeat"] == float64(512) {
			var a []any
			for k := range 512 {
				item := expandGateway(x["item"], k)
				if x["kind"] == "map" {
					o[expandGateway(x["key"], k).(string)] = item
				} else {
					a = append(a, item)
				}
			}
			if a != nil {
				return a
			}
		} else {
			for k, v := range x {
				o[k] = expandGateway(v, i)
			}
		}
		return o
	}
	return value
}

func gatewayStart(t *testing.T, data map[string]json.RawMessage) BatchStart {
	t.Helper()
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(manifest.CodelistV3Setting, "true")
	b := &CSVBinding{ModelID: uuid.NewString(), PracticeVersion: 1, Source: data["SOURCE_CHAT"], ColumnMeaningRule: columnRule, MeaningReview: true}
	if err := json.Unmarshal(data["PIN_CHAT"], &b.Pin); err != nil {
		t.Fatal(err)
	}
	if b.Pin.TypedColumns != nil {
		var env struct {
			Source, ReaderProofs json.RawMessage
			Contract             string
		}
		if json.Unmarshal(b.Source, &env) != nil || env.Contract != b.Pin.readerContract() {
			t.Fatal("source envelope")
		}
		b.Source, b.ReaderProofs, b.ReaderRevision = env.Source, env.ReaderProofs, new(int64)
	}
	u := b.Pin.Unit
	p := Profile{AssetID: b.Pin.AssetID, ProfileID: u.ProfileID, Version: u.Version, UnitRef: u.UnitRef, SchemaHash: u.SchemaHash, ColumnCount: b.Pin.ColumnCount}
	if err := b.Validate(b.Pin.Tenant, p); err != nil {
		t.Fatal("owner projection", err)
	}
	return BatchStart{ID: Digest("batch"), CSV: b, Profile: p}
}

// mandated binds an active mandate to the start. A pin needs one.
func mandated(ctx context.Context, s *BatchStart) context.Context {
	m := BatchMandate{StartRef: uuid.NewString(), Ref: uuid.NewString(), Generation: 1, Version: 1, State: "ACTIVE"}
	m.Binding = testCSVActiveBinding(m, s.ID, time.Now())
	raw, _ := json.Marshal(BatchStartBinding{Installation: "fixture", Workload: "mcp", Issuer: "issuer", Scope: []string{"ouf.semantic.search"}, TableDiscoveryVersion: 1, TableMandate: true})
	m.StartBinding = base64.RawURLEncoding.EncodeToString(raw) + "." + strings.Repeat("A", 43)
	s.Mandate = m
	return WithBatchMandateGateway(ctx, tableReviewMandateCheck{view: m.BoundView(), onRead: func() {}})
}

func TestGatewayCSVProjections(t *testing.T) {
	for variant, data := range gatewayCases(t) {
		if data["PIN_CHAT"] == nil {
			continue
		}
		t.Run(variant, func(t *testing.T) {
			s := gatewayStart(t, data)
			b := s.CSV
			var items []TableReviewItem
			for n, name := range b.snapshot().Projection.Header {
				items = append(items, TableReviewItem{Ordinal: n, Name: name})
			}
			q, err := b.columnInputs("urn:test:row", items, []string{"it"})
			if err != nil {
				t.Fatal(err)
			}
			raw, _ := json.Marshal(q)
			for _, key := range []string{"rowCount", "nullCount", "distinctCount", "verification", "profileBinding", "practiceRef", "profileHash", "ordinal"} {
				if strings.Contains(string(raw), `"`+key+`":`) {
					t.Fatal("unexpected", key)
				}
			}
			h := columnHit{SemanticID: "urn:test:p", Revision: uuid.NewString(), Version: "1", Path: []string{"urn:test:p"}, Label: "Proposta", Score: 20, Reasons: []string{"PROPERTY_LABEL"}, Reader: textReader}
			q.Intents = q.Intents[:1]
			for _, bad := range []string{"short page", "wrong reader", "null hits"} {
				r := columnResult{ID: q.Intents[0].ID, State: "PROPOSALS", Complete: true, Hits: []columnHit{h}}
				switch bad {
				case "short page":
					r.More = true
				case "wrong reader":
					r.Hits[0].Reader = integerReader
					if q.Intents[0].Summary.Readers["reader"] == integerReader {
						r.Hits[0].Reader = dateReader
					}
				case "null hits":
					r.Hits = nil
					r.State = "NONE"
				}
				if _, err = q.decode(columnReply(q, []columnResult{r}).Body, 262144); err == nil {
					t.Error("accepted", bad)
				}
			}
		})
	}
}

func TestGatewayCSVRestart(t *testing.T) {
	c, _, i, ctx, bridge := columnRun(t, 2)
	data := gatewayCases(t)["one-cell"]
	s := gatewayStart(t, data)
	i.TenantID = s.CSV.Pin.Tenant
	ctx = mandated(ctx, &s)
	d := TableDraft{Start: s}
	cap, _ := Find(c.Manifest, BatchTool)
	limits, err := PublishedLimits(cap)
	if err != nil {
		t.Fatal(err)
	}
	q, err := s.CSV.columnInputs("urn:test:row", []TableReviewItem{{Name: s.CSV.snapshot().Projection.Header[0]}}, limits.Languages)
	if err != nil {
		t.Fatal(err)
	}
	calls := ""
	bridge.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if r.RowOperation == orchestration.RowPin {
			calls += "P"
			return orchestration.GatewayResponse{Status: 200, Body: data["PIN_CHAT"]}, nil
		}
		if r.CapabilityID != "ouf.semantic.search.batch" {
			t.Fatal("route")
		}
		calls += "B"
		return orchestration.GatewayResponse{Status: 503, RetryAfter: "7", Problem: &orchestration.Problem{Status: 503, Code: "CSV_PROFILE_REQUIRED"}}, nil
	}
	w := BatchWorker{Service: c.Service, Manifest: c.Manifest}
	now := time.Now()
	_, err = w.searchColumns(ctx, i, "sum", d, q, limits, &columnSearchWindow{remaining: 2})
	if calls != "PB" || err == nil || orchestration.DecisionFromError(err).Due().Before(now.Add(7*time.Second)) {
		t.Fatal("expected fresh pin and scheduled retry", calls, err)
	}
	p := newPipeline(d, now)
	p.columnFailures(now, []error{err})
	p = restartPipeline(t, p)
	if p.Retry.Stop != "" || p.Retry.Due.Before(now.Add(7*time.Second)) {
		t.Fatal("lost expiry wait")
	}
	// New worker, no proof or saved transport. A refusal of a different
	// practice must not reopen an unlimited wait, even without owner text.
	c, _, _, ctx, bridge = columnRun(t, 2)
	ctx = mandated(ctx, &d.Start)
	bridge.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if r.RowOperation == orchestration.RowPin {
			calls += "P"
			return orchestration.GatewayResponse{Status: 200, Body: data["PIN_CHAT"]}, nil
		}
		calls += "B"
		return orchestration.GatewayResponse{Status: 403, Problem: &orchestration.Problem{Status: 403}}, nil
	}
	w = BatchWorker{Service: c.Service, Manifest: c.Manifest}
	_, err = w.searchColumns(ctx, i, "sum", d, q, limits, &columnSearchWindow{remaining: 2})
	p.columnFailures(p.Retry.Due, []error{err})
	if calls != "PBPB" || err == nil || p.Retry.Stop == "" || p.Retry.Stop == unnamedCode {
		t.Fatal("wrong practice did not stop", calls, err, p.Retry.Stop)
	}
}

func TestGatewayCSVContinuations(t *testing.T) {
	cases := gatewayCases(t)
	start := gatewayStart(t, cases["mixed"])
	private := previewObject(cases["mixed"]["PIN_SEMANTIC"])
	if Digest(private["csvPin"]) != Digest(previewObject(cases["mixed"]["PIN_CHAT"])) || Digest(private["csvSource"]) != Digest(previewObject(cases["mixed"]["SOURCE_CHAT"])) || Digest(previewObject(start.CSV.ReaderProofs)) != Digest(previewObject(cases["mixed"]["READER_PROOFS"])) {
		t.Fatal("different projections")
	}
	for _, raw := range []json.RawMessage{cases["verified"]["ROW_READ"], cases["doubt"]["ROW_READ"], cases["resume"]["source.onboarding.read"], cases["replace"]["source.onboarding.create"]} {
		c, ok := orchestration.ReadCSVContinuation(raw)
		if !ok || c == nil || c.Resume == nil || c.Terminal {
			t.Error("lost practice continuation")
		}
	}
	if lists, err := readCSVLists(cases["replace"]["DESTINATIONS"]); err != nil || len(lists) != 1 {
		t.Error("destinations", err)
	}
	for _, variant := range []string{"doubt", "legacy"} {
		raw := cases[variant]["CODELIST_SUMMARIES"]
		var rows []json.RawMessage
		if variant == "legacy" {
			var summary struct{ Codelists []json.RawMessage }
			if json.Unmarshal(raw, &summary) != nil {
				t.Fatal("legacy summaries")
			}
			rows = summary.Codelists
		} else if json.Unmarshal(raw, &rows) != nil {
			t.Fatal("summaries")
		}
		if len(rows) != 1 {
			t.Fatal("missing summary")
		}
		if _, err := parseSummary(rows[0], map[string]bool{"titolo": true, "f1": true}); err != nil {
			t.Fatal(variant, err)
		}
	}
	// The owner vector is a projection. The Gateway wraps the summary
	// in the RETURNED continuation defined in csv_chat.continuations.
	doc := previewObject(cases["replace"]["source.onboarding.create"])
	refusal := previewObject(cases["incompatible"]["CODELIST_ABSTAIN"])
	doc["code"], doc["state"], doc["codelistSummaries"] = refusal["code"], "RETURNED", refusal["codelists"]
	doc["next"] = csvObject{"contract": "ouf.next-step.v1", "action": "BLOCKED", "actor": "AGENT", "alternatives": []any{}, "reasonCode": refusal["code"], "userMessage": "Rivedi il vocabolario della colonna indicata e ripresenta la proposta."}
	if _, err := abstention(wire255(doc), map[string]bool{"f1": true}, true, true); err != nil {
		t.Error("returned", err)
	}
	doc["basisHash"], doc["receiptRef"] = "sha256:"+Digest("basis"), uuid.NewString()
	if _, err := abstention(wire255(doc), map[string]bool{"f1": true}, true, true); err != nil {
		t.Error("returned with receipt", err)
	}
	doc["other"] = true
	if _, err := abstention(wire255(doc), map[string]bool{"f1": true}, true, true); err == nil {
		t.Error("unexpected receipt member")
	}
}

func TestGatewayCSVInvalidAnswerWithExchange(t *testing.T) {
	t.Setenv(manifest.CodelistV3Setting, "true")
	checkColumnRefusal(t, &orchestration.Problem{Status: 502, Code: orchestration.ColumnAnswerInvalid})
}

type profileGateway func(context.Context, orchestration.GatewayRequest) orchestration.GatewayResponse

func (g profileGateway) Execute(ctx context.Context, r orchestration.GatewayRequest, _ time.Duration) (orchestration.GatewayResponse, error) {
	return g(ctx, r), nil
}

func TestGatewayCSVProfileWindow(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	synctest.Test(t, func(t *testing.T) {
		time.Sleep(time.Until(now)) // The fixture pin has an eligibleFrom date.
		data := gatewayCases(t)["mixed"]
		s := gatewayStart(t, data)
		c, _, i, ctx, _ := columnRun(t, 2)
		i.TenantID = s.CSV.Pin.Tenant
		ctx = mandated(ctx, &s)
		cap, _ := Find(c.Manifest, BatchTool)
		limits, err := PublishedLimits(cap)
		if err != nil {
			t.Fatal(err)
		}
		var items []TableReviewItem
		for n, name := range s.CSV.snapshot().Projection.Header {
			items = append(items, TableReviewItem{Ordinal: n, Name: name})
		}
		q, err := s.CSV.columnInputs("urn:test:row", items, limits.Languages)
		if err != nil || len(q.Intents) < 2 {
			t.Fatal("missing groups", err)
		}
		var calls, proof string
		c.Service.Gateway = profileGateway(func(ctx context.Context, r orchestration.GatewayRequest) orchestration.GatewayResponse {
			if r.RowOperation == orchestration.RowPin {
				calls += "P"
				now := time.Now().Unix()
				proof = base64.RawURLEncoding.EncodeToString(wire255(csvObject{"iat": now, "exp": now + 30})) + "." + strings.Repeat("A", 43)
				CaptureCSVProfile(ctx, []string{proof})
				return orchestration.GatewayResponse{Status: 200, Body: data["PIN_CHAT"]}
			}
			calls += "B"
			got, _, _, err := TakeCSVProfile(ctx, r.Arguments, s.ID)
			if err != nil || got != proof || got == "" {
				t.Fatal("wrong proof", err)
			}
			var batch columnRequest
			if json.Unmarshal(r.Arguments, &batch) != nil || len(batch.Intents) != 1 {
				t.Fatal("wrong group")
			}
			return columnReply(batch, []columnResult{{ID: batch.Intents[0].ID, State: "NONE", Complete: true, Hits: []columnHit{}}})
		})
		w := BatchWorker{Service: c.Service, Manifest: c.Manifest}
		window := columnSearchWindow{remaining: 6}
		search := func(index int) error {
			batch := q
			batch.Intents = q.Intents[index : index+1]
			_, err := w.searchColumns(ctx, i, "sum", TableDraft{Start: s}, batch, limits, &window)
			return err
		}
		for n, delay := range []time.Duration{0, 29 * time.Second, time.Second} {
			time.Sleep(delay)
			if err := search(n % 2); err != nil {
				t.Fatal(n, err)
			}
		}
		time.Sleep(30 * time.Second)
		if err := search(1); err != errColumnWindow || calls != "PBBPB" || window.remaining != 1 {
			t.Fatal("pin lifetime or call limit", calls, window.remaining, err)
		}
	})
}

func TestGatewayCSVWorkerRefresh(t *testing.T) {
	data := gatewayCases(t)["mixed"]
	s := gatewayStart(t, data)
	var items []TableReviewItem
	for n, name := range s.CSV.snapshot().Projection.Header {
		items = append(items, TableReviewItem{Ordinal: n, Name: name})
	}
	q, err := s.CSV.columnInputs("urn:test:row", items, []string{"it"})
	if err != nil {
		t.Fatal(err)
	}
	d := TableDraft{Start: s, RowClass: TableRowClass{ClassRef: q.Class}}
	p := newPipeline(d, time.Now())
	p.prepareColumns(q, items, 1)
	var firstHash string
	for turn := range 3 {
		c, _, i, ctx, _ := columnRun(t, 2)
		i.TenantID = s.CSV.Pin.Tenant
		ctx = mandated(ctx, &d.Start)
		cap, _ := Find(c.Manifest, BatchTool)
		limits, e := PublishedLimits(cap)
		if e != nil {
			t.Fatal(e)
		}
		now := time.Now().Unix()
		proof := base64.RawURLEncoding.EncodeToString(wire255(csvObject{"iat": now, "exp": now + 30, "sequence": turn})) + "." + strings.Repeat("A", 43)
		calls := ""
		c.Service.Gateway = profileGateway(func(ctx context.Context, r orchestration.GatewayRequest) orchestration.GatewayResponse {
			if r.RowOperation == orchestration.RowPin {
				calls += "P"
				a := previewObject(r.Arguments)
				if len(a) != 6 || a["batchId"] != s.ID || a["analysisId"] != s.CSV.ModelID || a["practiceRef"] != s.CSV.Pin.PracticeRef {
					t.Fatal("lost frozen selector")
				}
				if turn != 0 {
					CaptureCSVProfile(ctx, []string{proof})
				}
				return orchestration.GatewayResponse{Status: 200, Body: data["PIN_CHAT"]}
			}
			calls += "B"
			got, practice, hash, e := TakeCSVProfile(ctx, r.Arguments, "")
			if e != nil || turn == 0 && got != "" || turn > 0 && (got != proof || practice != s.CSV.Pin.PracticeRef || hash != s.CSV.Pin.ProfileHash) {
				t.Fatal("lost or crossed credential")
			}
			if turn == 0 {
				firstHash = r.RequestHash
			}
			if firstHash == "" || r.RequestHash != firstHash || strings.Contains(string(wire255(r)), proof) {
				t.Fatal("credential in request identity")
			}
			if turn < 2 {
				return orchestration.GatewayResponse{Status: 503, RetryAfter: "5", Problem: &orchestration.Problem{Status: 503}}
			}
			var rows []columnResult
			for _, in := range q.Intents {
				rows = append(rows, columnResult{ID: in.ID, State: "NONE", Complete: true, Hits: []columnHit{}})
			}
			return columnReply(q, rows)
		})
		w := BatchWorker{Service: c.Service, Manifest: c.Manifest}
		rows, e := w.searchColumns(ctx, i, "sum", d, q, limits, &columnSearchWindow{remaining: 2})
		if calls != "PB" || turn < 2 && (e == nil || !p.columnFailures(time.Now(), []error{e}) || p.Retry.Stop != "" || !p.Retry.Due.After(time.Now())) || turn == 2 && (e != nil || len(rows) != len(items)) {
			t.Fatal(turn, calls, e)
		}
		p = restartPipeline(t, p)
		if strings.Contains(string(wire255(p)), proof) {
			t.Fatal("credential in checkpoint")
		}
	}
}
