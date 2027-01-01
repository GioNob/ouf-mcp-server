package kernel

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/jsonschema-go/jsonschema"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type journeyStore struct {
	*csvStore
	window *journeyWindow
}

// journeyWindow applies both admission rules of the PostgreSQL store. Within a
// calendar minute the third equal read is refused, and so is a call over the
// budget of its policy. A replay of the same command costs nothing.
type journeyWindow struct {
	beforeTermsSave func() error
	start           time.Time
	equal           map[string]int
	calls           map[string]int64
	seen            map[string]bool
	refused         int
	stopAt          string // Stop once at this stage, as a spent budget would.
}

func (s journeyStore) Reserve(ctx context.Context, in orchestration.AdmissionRequest) (orchestration.AdmissionDecision, error) {
	w, now := s.window, time.Now()
	if w.seen[in.CapabilityID+in.IdempotencyKey] {
		return s.csvStore.Reserve(ctx, in)
	}
	if start := now.Truncate(in.Window); !start.Equal(w.start) {
		w.start, w.equal, w.calls = start, map[string]int{}, map[string]int64{}
	}
	policy, maximum, err := orchestration.AdmissionWindowBudget(in)
	if err != nil {
		return orchestration.AdmissionDecision{}, err
	}
	cost := in.Maximum.ToolCalls
	if in.InternalWaitRead {
		cost = 0
	}
	if w.calls[policy]+cost > maximum.ToolCalls {
		w.refused++
		return orchestration.AdmissionDecision{}, orchestration.NewWindowBudgetError(errors.New("ADMISSION_BUDGET_EXHAUSTED"), "ADMISSION_WINDOW_BUDGET_EXHAUSTED", "TOOL_CALLS", now, w.start.Add(in.Window))
	}
	key := in.CapabilityID + in.SemanticFingerprint
	if !in.StatusRead && w.equal[key]+1 >= in.RetryThreshold {
		w.refused++
		return orchestration.AdmissionDecision{}, orchestration.NewWindowBudgetError(orchestration.ErrToolSelectionStall, "TOOL_SELECTION_STALL", "EQUIVALENT_ATTEMPTS", now, w.start.Add(in.Window))
	}
	w.equal[key]++
	w.calls[policy] += cost
	if w.seen == nil {
		w.seen = map[string]bool{}
	}
	w.seen[in.CapabilityID+in.IdempotencyKey] = true
	return s.csvStore.Reserve(ctx, in)
}

// The session decides the identity that opened the practice.
func (s journeyStore) ReadBatchStart(ctx context.Context, scope analysis.Scope, id, sum string) (analysis.BatchStart, error) {
	if i, ok := ctx.Value(identityKey{}).(requestIdentity); ok && s.start.Authority == "" {
		s.start.Authority = analysis.BatchAuthorityBinding(i.Identity)
		s.draft.Start.Authority = s.start.Authority
	}
	return s.csvStore.ReadBatchStart(ctx, scope, id, sum)
}

func (s journeyStore) ApplyTableCommand(_ context.Context, _ analysis.Scope, id, _, _ string, cmd analysis.TableCommand, _ time.Time) (analysis.TableReceipt, error) {
	d := &s.draft
	if id != d.AnalysisID || cmd.Revision != d.Revision || len(cmd.Changes) == 0 || d.Terms != nil && d.Terms.Active() {
		return analysis.TableReceipt{}, analysis.ErrConflict
	}
	for _, c := range cmd.Changes {
		if c.Action != "EXCLUDE" || c.Reason == "" {
			return analysis.TableReceipt{}, analysis.ErrInvalid
		}
		s.items[*c.Ordinal].Disposition = analysis.TableDisposition{Kind: "EXCLUDE", ReasonCode: "EXCLUDED_BY_REVIEW", Reason: c.Reason}
	}
	d.Revision++
	return analysis.TableReceipt{AnalysisID: id, ReviewID: d.ReviewID, Revision: d.Revision, Phase: d.Phase}, nil
}

func (s journeyStore) SaveCSVTerms(_ context.Context, _ analysis.Scope, _ string, d analysis.TableDraft, j analysis.CSVTerms) error {
	if f := s.window.beforeTermsSave; f != nil {
		s.window.beforeTermsSave = nil
		if err := f(); err != nil {
			return err
		}
	}
	if old := s.draft.Terms; d.Revision != s.draft.Revision || old != nil && j.Serial != old.Serial+1 {
		return analysis.ErrConflict
	}
	s.draft.TakeCSVPlan(j)
	if j.Installs(s.draft.Terms) {
		if err := j.Install(&s.draft, s.items); err != nil {
			return err
		}
		s.start.CSV, j.Refreshed = s.draft.Start.CSV, nil
	}
	raw, _ := json.Marshal(j)
	s.draft.Terms = nil
	if err := json.Unmarshal(raw, &s.draft.Terms); err != nil {
		return err
	}
	if t := s.draft.Terms; s.window.stopAt != "" && t.Stage == s.window.stopAt {
		s.window.stopAt = ""
		t.StoppedAt, t.Stage, t.Reason, t.Due = t.Stage, "HELD", orchestration.AttemptBudgetCode, time.Time{}
	}
	return nil
}

func (s journeyStore) SaveCSV(ctx context.Context, scope analysis.Scope, sum string, d analysis.TableDraft, prev *analysis.CSVRevision, next analysis.CSVRevision) error {
	if err := s.csvStore.SaveCSV(ctx, scope, sum, d, prev, next); err != nil {
		return err
	}
	if next.NewProposal() {
		s.draft.Terms = nil
	}
	return nil
}

func journeyHash(v any) string {
	raw, _ := json.Marshal(v)
	return fmt.Sprintf("sha256:%x", sha256.Sum256(raw))
}

// One realistic table goes from the first next to the confirmation in THS.
// The client uses only next. It composes only the plan, when next asks for it.
func TestCSVJourneyFollowsOnlyNext(t *testing.T) {
	for _, k := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CSVMissingTermsSetting, manifest.CSVLocalKeySetting, analysis.FileUnitBatchSetting} {
		t.Setenv(k, "true")
	}
	for _, published := range []string{"zero", "alcuni", "tutti"} {
		t.Run(published, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { csvJourney(t, published, false, 0, 0) })
		})
	}
	// The plan is larger than a page and the work stops twice.
	t.Run("piano largo", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) { csvJourney(t, "zero", true, 0, 0) })
	})
}

// The steps follow each other without a pause, under the real limit of equal
// reads. The verification must reach the proposal without starting again.
func TestCSVJourneyUnderReadLimit(t *testing.T) {
	for _, k := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CSVMissingTermsSetting, manifest.CSVLocalKeySetting, analysis.FileUnitBatchSetting} {
		t.Setenv(k, "true")
	}
	for _, published := range []string{"zero", "tutti"} {
		for _, size := range []int{1, 3, 12} {
			for _, reads := range []int{0, 3} {
				if size < 12 && reads == 0 && os.Getenv("OUF_TEST_CSV_FULL") == "" {
					continue // TestCSVPace walks the narrow tables without other reads.
				}
				t.Run(fmt.Sprint(published, "/", size, "/", reads), func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) { csvJourney(t, published, false, size, reads) })
				})
			}
		}
	}
}

type journeyColumn struct {
	name, property string
	distinct, null int
}

type journeyTable struct {
	columns  []journeyColumn
	store    journeyStore
	owner    *journeyOwner
	svc      *orchestration.Service
	identity orchestration.Identity
	scope    analysis.Scope
	scopes   []string
	id       string
}

// journeyPolicy replaces the policy service of the next journeys.
var journeyPolicy func(orchestration.AuthorizationPort) orchestration.AuthorizationPort

// journeyFile names another uploaded file, with its own profile, for the next
// journeys. Empty means the file of every other fixture.
var journeyFile string

// newJourney prepares a table in its draft, with the assessments returned by
// the worker. size replaces the table with a code and that many columns.
func newJourney(t *testing.T, published string, size int) journeyTable {
	// A code without a property, two telephones, leading zeros, one personal
	// column, one empty column and three without a property.
	columns := []journeyColumn{
		{"codice", "", 40, 0}, {"denominazione", "nome", 38, 0}, {"telefono", "telefono", 30, 2}, {"telefono_2", "telefono", 12, 20},
		{"cap", "cap", 9, 0}, {"comune", "comune", 6, 0}, {"indirizzo", "indirizzo", 39, 0}, {"email_referente", "email", 35, 1},
		{"note", "", 11, 10}, {"fax", "", 0, 40}, {"ufficio_rif", "", 4, 0}, {"stato_pratica", "", 3, 0},
	}
	if size > 0 {
		columns = columns[:1]
		for n := range size {
			c := columns[0]
			c.name = fmt.Sprintf("campo_%d", n)
			c.property = c.name
			columns = append(columns, c)
		}
	}
	return journeyWithColumns(t, published, columns)
}

func journeyWithColumns(t *testing.T, published string, columns []journeyColumn) journeyTable {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid")
	type obj = nextstep.Object
	const root = "urn:specimen:Sede"
	data, err := os.ReadFile("../../contracts/ouf.row-model.v2/esempi/liste.json")
	if err != nil {
		t.Fatal(err)
	}
	var doc analysis.RowModel
	var source struct{ Source obj }
	if json.Unmarshal(data, &doc) != nil || json.Unmarshal(data, &source) != nil {
		t.Fatal("fixture")
	}
	src := source.Source
	header, fields, observed := []any{}, obj{}, obj{}
	for _, c := range columns {
		header = append(header, c.name)
		fields[c.name] = obj{"type": "string", "description": c.name, "nullable": c.null > 0}
		observed[c.name] = obj{"nullCount": c.null, "distinctCount": c.distinct, "frequenciesHash": journeyHash(c.name)}
	}
	src["projection"].(obj)["header"], src["projection"].(obj)["columns"] = header, fields
	src["observed"].(obj)["rowCount"], src["observed"].(obj)["columns"] = 40, observed
	src["schemaHash"] = journeyHash(obj{"schemaVersion": src["schemaVersion"], "projection": src["projection"]})
	unit, asset := doc.Source.UnitProfileRef, unitAsset
	if journeyFile != "" {
		asset, unit.ProfileID = journeyFile, uuid.NewString()
		src["unitProfileRef"].(obj)["profileId"] = unit.ProfileID
	}
	unit.SchemaHash = src["schemaHash"].(string)
	src["unitProfileRef"].(obj)["schemaHash"] = unit.SchemaHash
	raw, _ := json.Marshal(src)

	pin := analysis.CSVPin{Tenant: doc.Tenant, SourceID: doc.Source.SourceID, PracticeRef: uuid.NewString(), AssetID: asset, Unit: unit, ProfileHash: journeyHash(src), FileHash: src["observed"].(obj)["fileHash"].(string),
		Contracts: []string{doc.Contract, "ouf.mapping-bundle.v1", "ouf.lot-outcome.v1"}, Catalog: doc.Catalog, Generation: "generation", Version: 1, State: "ACTIVE", EligibleFrom: time.Now().UTC().Add(-time.Hour),
		AccessPolicyRef: "urn:ouf:csv:access:v1", Classifications: []json.RawMessage{}, Points: []json.RawMessage{}, SharedLists: []json.RawMessage{}}
	var readerProofs json.RawMessage
	if manifest.CodelistEnabled() {
		// The owner hashes the full source but only sends the reduced profile.

		// A local key on a reduced profile needs the owner's typed reader proofs.
		const contract = "ouf.csv-reader-proofs.v1"
		var stats []obj
		for n, col := range columns {
			count := 40 - col.null
			stats = append(stats, obj{"ordinal": n, "nullCount": col.null, "blankCount": 0, "nonNullCount": count, "columnHash": journeyHash(col.name),
				"INTEGER_V1":  obj{"validCount": 0, "invalidCount": count, "leadingZeroCount": 0, "outsideIntCount": 0, "overLimitCount": 0},
				"DATE_ISO_V1": obj{"validCount": 0, "invalidCount": count}})
		}
		readerProofs, _ = json.Marshal(obj{"contract": contract, "unitProfileRef": unit, "profileHash": pin.ProfileHash, "fileHash": pin.FileHash, "rowCount": 40, "columns": stats})
		var proof obj
		if err := json.Unmarshal(readerProofs, &proof); err != nil {
			t.Fatal(err)
		}
		marker, _ := json.Marshal(obj{"contract": contract, "proofHash": journeyHash(proof)})
		if err := json.Unmarshal(marker, &pin.TypedColumns); err != nil {
			t.Fatal(err)
		}
		pin.Extensions = []string{"ouf.codelist.v1"}
		pin.FileHash, pin.SharedLists, pin.Points, pin.Generation = "", nil, nil, "urn:release"
		delete(src["observed"].(obj), "fileHash")
		for name := range fields {
			delete(fields[name].(obj), "description")
			delete(observed[name].(obj), "frequenciesHash")
		}
		raw, _ = json.Marshal(src)
	}
	scopes := []string{"ouf.managed-source.onboarding.create", "ouf.managed-source.preview", "ouf.semantic.discovery", "ouf.managed-source.onboarding.read", "ouf.semantic.consultation.read", "ouf.managed-source.onboarding.review.prepare",
		"ouf.semantic.proposal.read", "ouf.semantic.approval.request", "ouf.semantic.review.prepare", "ouf.onboarding.ths-links.semantic-review", "ouf.semantic.discovery.assess"}
	slices.Sort(scopes)
	identity := orchestration.Identity{Issuer: "issuer", Audience: "gateway", PrincipalID: "actor", TenantID: doc.Tenant, ServicePrincipalID: "client", ActorType: "HUMAN", AuthenticationContextRef: "1", Claims: &orchestration.IdentityClaims{ExternalRoleRefs: []string{}, Acr: "1"}, Delegation: "test", Scopes: scopes}
	scope := analysis.IdentityScope(identity)

	active := map[string]analysis.PublishedMatch{}
	publish := func(id string) {
		active[id] = analysis.PublishedMatch{SemanticID: id, SemanticVersion: "1.0.0", RevisionID: uuid.NewString(), PublicationSetID: pin.Catalog.PublicationSetID}
	}
	publicationOf := func(id string) (*analysis.PublishedMatch, json.RawMessage) {
		p, ok := active[id]
		if !ok {
			return nil, json.RawMessage("null")
		}
		raw, _ := json.Marshal(obj{"semanticId": p.SemanticID, "semanticVersion": p.SemanticVersion, "revisionId": p.RevisionID, "publicationSetId": p.PublicationSetID})
		return &p, raw
	}
	for n, c := range columns {
		if c.property != "" && (published == "tutti" || published == "alcuni" && n < 4) {
			if len(active) == 0 {
				publish(root)
			}
			if id := root + ":" + c.property; active[id].SemanticID == "" {
				publish(id)
			}
		}
	}
	proofs := map[string]time.Time{}
	assess := func(property string) analysis.TableAssessment {
		end := time.Now().UTC().Add(15 * time.Minute)
		term := func(id, kind, role string) analysis.CSVTerm {
			_, pub := publicationOf(id)
			ref := uuid.NewString()
			proofs[ref] = end
			return analysis.CSVTerm{SemanticID: id, ArtifactType: kind, Role: role, Published: pub, AssessRef: ref, BindingHash: analysis.Digest(id)}
		}
		class, col := term(root, "CLASS", "ROW_CLASS"), term(property, "PROPERTY", "COLUMN")
		return analysis.TableAssessment{Published: col.Published, Terms: []analysis.CSVTerm{class, col}, Verdict: "FIT", AssessRef: col.AssessRef, BindingHash: col.BindingHash, ExpiresAt: end, Evidence: []json.RawMessage{json.RawMessage("{}")}}
	}

	mandateRef := uuid.NewString()
	// Use the client that a person would use. The analysis is already in
	// its draft, with the assessments returned by the worker.
	start := analysis.BatchStart{CSV: &analysis.CSVBinding{Pin: pin, Source: raw, PracticeVersion: 1, ModelID: uuid.NewString()}, Seeded: true, CreatedAt: time.Now(), TableDiscoveryVersion: 1, FileContracts: analysis.RowContracts{Model: doc.Contract, Bundle: "ouf.mapping-bundle.v1", Outcome: "ouf.lot-outcome.v1"}}
	if readerProofs != nil {
		start.CSV.ReaderProofs, start.CSV.ReaderRevision = readerProofs, new(int64)
	}
	start.Profile.AssetID = asset
	start.Profile.ProfileID, start.Profile.Version, start.Profile.UnitRef, start.Profile.SchemaHash, start.Profile.ColumnCount = unit.ProfileID, unit.Version, unit.UnitRef, unit.SchemaHash, len(columns)
	start.Epoch = analysis.Digest([]any{"fixture-bundle", 1})
	id := analysis.BatchIDForVersion(scope, start.Profile, start.Epoch, start.TableDiscoveryVersion)
	start.ID = id
	start.Mandate.CommandKey = uuid.NewString()
	binding, _ := json.Marshal(analysis.BatchStartBinding{Installation: "fixture", Workload: "mcp-workload", Issuer: identity.Issuer, Audience: identity.Audience, Tenant: identity.TenantID, Subject: identity.PrincipalID, Client: identity.ServicePrincipalID,
		StartRef: mandateRef, Mode: analysis.BatchMode, AssetID: asset, ProfileID: unit.ProfileID, SchemaHash: strings.TrimPrefix(unit.SchemaHash, "sha256:"), CommandKey: start.Mandate.CommandKey, UnitProfileRef: &unit, Scope: scopes, TableDiscoveryVersion: 1, TableMandate: true})
	signed := testMandateBinding("start-binding", json.RawMessage(binding))
	view := testActiveMandate(analysis.BatchMandateIssue{Ref: mandateRef, AnalysisID: id, StartBinding: signed})
	start.Mandate = analysis.BatchMandate{CommandKey: start.Mandate.CommandKey, StartRef: mandateRef, StartBinding: signed, Ref: view.Ref, State: view.State, Version: view.Version, Generation: view.Generation, Binding: view.MandateBinding}
	store := journeyStore{&csvStore{sourceSeen: true, batchSDKStore: &batchSDKStore{scope: scope, start: start}}, &journeyWindow{}}
	class, classPub := publicationOf(root)
	catalog := strings.TrimPrefix(pin.Catalog.Hash, "sha256:")
	store.draft = analysis.TableDraft{AnalysisID: id, ReviewID: uuid.NewString(), Revision: 7, Phase: "DRAFT", Created: time.Now(), Start: start, CatalogHash: catalog,
		RowClass: analysis.TableRowClass{ClassRef: root, State: "SELECT", Candidates: []analysis.TableClassCandidate{{ClassRef: root, Publication: class, Published: classPub, Definition: json.RawMessage(`{"text":"Una sede di un servizio."}`)}}}}
	for n, c := range columns {
		item := analysis.TableReviewItem{Ordinal: n, Name: c.name, InvalidCount: new(int64), Disposition: analysis.TableDisposition{Kind: "OPEN"}, Search: analysis.TableWorkState{PublishedSearch: true, Started: time.Now()}}
		if c.name == "email_referente" {
			item.AccessLabel = "RESTRICTED"
		}
		if c.property != "" {
			iri := root + ":" + c.property
			pub, _ := publicationOf(iri)
			item.Disposition = analysis.TableDisposition{Kind: "CANDIDATE", Publication: pub}
			origin := analysis.TableCandidateRef{RequestID: uuid.NewString(), CandidateID: uuid.NewString()}
			if pub != nil {
				item.Disposition.Kind, origin = "PUBLISHED", analysis.TableCandidateRef{TermRef: pub.RevisionID}
			}
			item.Disposition.Preferred = &analysis.TableCandidate{TermRef: iri, SubjectRef: root, Path: []string{iri}, Transform: analysis.TableTransform{ID: "IDENTITY", Version: 1, Args: json.RawMessage(`{}`)}, TableAssessment: assess(iri), Origin: origin,
				AssessmentBinding: analysis.TableAssessmentBinding{ProfileDigest: strings.TrimPrefix(pin.ProfileHash, "sha256:"), CatalogHash: catalog, RowClassRef: root, AuthorizationGeneration: start.Mandate.Generation}}
			item.Disposition.ReasonCode, item.Disposition.Reason = analysis.CSVMeaningChosen, "Etichetta verificata."
			item.Disposition.MeaningOptions = []analysis.CSVMeaningOption{{TermRef: iri, AssessRef: item.Disposition.Preferred.AssessRef, CSVMeaningText: analysis.CSVMeaningText{Label: item.Name}}}
		}
		store.items = append(store.items, item)
	}

	done := obj{"action": "DONE", "contract": "ouf.next-step.v1", "reasonCode": "ROW_MODEL_RECORDED", "userMessage": "Stato della pratica aggiornato.", "outcome": "SUCCEEDED"}
	owner := &journeyOwner{t: t, store: store, pin: &pin, active: active, assess: assess, done: done, version: 1, state: "PINNED", batch: uuid.NewString(), proofs: proofs, runs: map[string]string{}, pending: map[string]analysis.PublishedMatch{}}
	svc := &orchestration.Service{Auth: mandateTestAuth{csvAuth{}}, Admission: store, Gateway: worksheetBatchGateway(owner.execute), RequireDelegation: true, FingerprintKey: make([]byte, 32)}
	if journeyPolicy != nil {
		svc.Auth = journeyPolicy(svc.Auth)
	}
	return journeyTable{columns, store, owner, svc, identity, scope, scopes, id}
}

// connect opens the client that a person would use.
func (table journeyTable) connect(t *testing.T) *mcp.ClientSession {
	granted := strings.Join(table.scopes, " ")
	handler, err := NewGovernedHTTPHandlerWithFilePicker(slog.New(slog.NewTextHandler(io.Discard, nil)), table.svc, "https://picker.invalid/trusted-human/managed-files/")
	if err != nil {
		t.Fatal(err)
	}
	handler = governedTestHandler(handler, table.scope, granted, mandateTestIngress(t, pathMandate{&mandateTestIssuer{}, table.store.csvStore}, table.scope, granted, true))
	return connectRevisionSession(t, "http://fixture.invalid", &http.Client{Transport: inProcessMCPTransport{handler}})
}

// reads adds status reads between two steps.
func csvJourney(t *testing.T, published string, wide bool, size, reads int) {
	type obj = nextstep.Object
	table := newJourney(t, published, size)
	columns, store, owner, id := table.columns, table.store, table.owner, table.id
	if wide {
		store.window.stopAt = "ADD"
	}
	session := table.connect(t)
	defer session.Close()
	list, err := session.ListTools(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	schemas := map[string]*jsonschema.Resolved{}
	for _, tool := range list.Tools {
		raw, _ := json.Marshal(tool.InputSchema)
		var schema jsonschema.Schema
		if json.Unmarshal(raw, &schema) != nil {
			t.Fatal(tool.Name)
		}
		if schemas[tool.Name], err = schema.Resolve(nil); err != nil {
			t.Fatal(tool.Name, err)
		}
	}
	contract := nextContract(t)
	step := obj{"tool": "source.analysis.read", "arguments": obj{"analysisId": id, "view": "TABLE_DRAFT"}}
	var trail []string
	counted, composed := false, 0
	plan := obj{"grain": "Una riga per sede", "reason": "Il codice distingue le righe.", "key": []any{"codice"}}
	if wide {
		reasons := obj{}
		for _, c := range columns {
			reasons[c.name] = obj{"reason": c.name + strings.Repeat(" motivo", 280)}
		}
		plan["fields"] = reasons
	}
	var last any
	cited, proposalStopped := 0, false
	turns := 120 + 16*size
	verified, restarts := 0, 0
	for n := range turns {
		if j := store.draft.Terms; j != nil && size > 0 {
			done := 0
			if j.Stage == "ASSESS" {
				done = j.Index
			} else if j.Stage == "READY" {
				done = len(columns)
			}
			if done < verified && j.Stage != "CONTEXT" {
				restarts++
			}
			verified = done
		}
		for range reads {
			res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "source.analysis.read", Arguments: obj{"analysisId": id, "view": "ROW_MODEL"}})
			if err != nil {
				t.Fatal(err)
			}
			checkTermScope(t, ownerObject(res))
			// Any read may show the card. The person decides from there.
			if next, _ := ownerObject(res)["next"].(obj); next["reasonCode"] == "CSV_TERMS_WAIT" && !owner.decided {
				owner.approve()
			}
		}
		tool, _ := step["tool"].(string)
		var args obj
		raw, _ := json.Marshal(step["arguments"])
		if json.Unmarshal(raw, &args) != nil || schemas[tool] == nil {
			t.Fatalf("step %d not executable: %v\n%s", n, step, strings.Join(trail, "\n"))
		}
		if err := schemas[tool].Validate(args); err != nil {
			t.Fatalf("step %d: %v\n%v", n, err, step)
		}
		if p := args["csvPlan"]; p != nil {
			last = p
			if grain := p.(obj)["grain"]; grain != plan["grain"] {
				cited++
			}
		}
		res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: tool, Arguments: args})
		if err != nil {
			t.Fatal(err)
		}
		// A wait can answer at its limit while its last read is still saving.
		synctest.Wait()
		body := ownerObject(res)
		checkTermScope(t, body)
		if res.IsError {
			// A refused command must carry its own way out.
			wire, _ := json.Marshal(body["next"])
			step = nil
			if json.Unmarshal(wire, &step) != nil || contract.Validate(step) != nil {
				t.Fatalf("step %d %s: %v\n%s", n, tool, body, strings.Join(trail, "\n"))
			}
		} else {
			step = checkNext(t, contract, res)
		}
		msg, _ := step["userMessage"].(string)
		trail = append(trail, fmt.Sprint(n, " ", tool, " ", step["reasonCode"], " ", step["action"], " ", msg))
		if strings.Contains(msg, "ancora da verificare") {
			counted = true
		}
		for _, c := range columns {
			if strings.Contains(msg, "0"+c.name) {
				t.Fatal("value in a message", msg)
			}
		}
		switch step["action"] {
		case "BLOCKED":
			options, _ := step["alternatives"].([]any)
			if step["reasonCode"] == "CSV_PLAN_REQUIRED" && options[0].(obj)["action"] == "WAIT_FOR_HUMAN" && composed < 2 {
				composed++
				draft := body["tableDraft"].(obj)
				step = options[0].(obj)
				args := step["arguments"].(obj)
				if args["commandKey"] != draft["proposalKey"] {
					t.Fatal("inconsistent proposal key")
				}
				args["csvPlan"] = plan
				continue
			}
			if step["actor"] != "AGENT" || len(options) == 0 || options[0].(obj)["tool"] != "source.analysis.decide" {
				t.Fatalf("no way out: %v\n%s", step, strings.Join(trail, "\n"))
			}
			step = options[0].(obj)
			if step["action"] == "WAIT_FOR_HUMAN" {
				step["arguments"].(obj)["csvPlan"] = last
			}
		case "POLL", "CALL_TOOL":
			if r := store.head; wide && !proposalStopped && r != nil && r.State == "VERIFYING" {
				proposalStopped = true
				r.StoppedAt, r.State, r.Reasons, r.Due = r.State, "HELD", []string{orchestration.AttemptBudgetCode}, time.Time{}
			}
			if due := step["notBefore"]; due != nil {
				if at, err := time.Parse(time.RFC3339Nano, fmt.Sprint(due)); err == nil && time.Now().Before(at) {
					time.Sleep(time.Until(at))
				}
			}
		case "WAIT_FOR_HUMAN":
			if step["reasonCode"] == "CSV_REVIEW_WAIT" {
				for _, line := range trail {
					t.Log(line)
				}
				if size > 0 {
					// Only new publications may ask for a second verification.
					want := map[string]int{"zero": size + 1}[published]
					if owner.proposals != 1 || owner.approved != want || restarts > 0 {
						t.Fatal("proposals", owner.proposals, "approved", owner.approved, "restarts", restarts)
					}
					return
				}
				excluded := 0
				for n, item := range store.items {
					if item.Disposition.Kind == "EXCLUDE" {
						excluded++
						if strings.TrimSpace(item.Disposition.Reason) == "" {
							t.Error("silent exclusion", n)
						}
					}
				}
				telephones := 0
				for _, n := range []int{2, 3} {
					if store.items[n].Disposition.Kind != "EXCLUDE" {
						telephones++
					}
				}
				if excluded != 5 || telephones != 1 || store.items[0].Disposition.Kind != "OPEN" || !strings.Contains(string(store.head.Basis), "LOCAL_KEY") || owner.proposals != 1 {
					t.Fatal("wrong model", excluded, telephones, owner.proposals)
				}
				if want := map[string]int{"zero": 7, "alcuni": 4, "tutti": 0}[published]; owner.approved != want {
					t.Fatal("terms approved", owner.approved, want)
				}
				// Only the original continuation cites the saved plan. Neither
				// legacy budget hold should ask the agent to submit it again.
				if wide && (store.window.stopAt != "" || !proposalStopped || cited != 1 || composed != 2) {
					t.Fatal("wide plan", store.window.stopAt, proposalStopped, cited, composed)
				}
				if !counted {
					t.Fatal("no progress count")
				}
				return
			}
			// A short wait can repeat the same card before its first due read.
			if !owner.decided {
				owner.approve()
			}
		default:
			t.Fatalf("%v\n%s", step, strings.Join(trail, "\n"))
		}
	}
	t.Fatal("no finite path\n" + strings.Join(trail, "\n"))
}

// journeyOwner plays Semantic and Onboarding without faults. Other tests
// cover losses, conflicts and expiry.
type journeyOwner struct {
	t                   *testing.T
	store               journeyStore
	pin                 *analysis.CSVPin
	active, pending     map[string]analysis.PublishedMatch
	assess              func(string) analysis.TableAssessment
	done                nextstep.Object
	version             int
	state, batch        string
	runs                map[string]string
	proofs              map[string]time.Time
	calls, cards        int
	collection, rest    []analysis.CSVTermUse
	next                string
	decided             bool
	proposals, approved int
	receipt             nextstep.Object
	relationships       map[string]bool
}

func (o *journeyOwner) approve() {
	if len(o.collection) == 0 || o.decided {
		o.t.Fatal("nothing to approve")
	}
	o.decided = true
	o.approved += len(o.collection)
	o.pin.Version++
	o.pin.Catalog.PublicationSetID, o.pin.Catalog.Hash = uuid.NewString(), journeyHash(o.pin.Version)
	for _, term := range o.collection {
		o.active[term.SemanticID] = o.pending[term.SemanticID]
	}
	for id, p := range o.active {
		p.PublicationSetID = o.pin.Catalog.PublicationSetID
		o.active[id] = p
	}
	o.version++
	o.state = "STALE"
	o.cards++
}

func (o *journeyOwner) page(offset int) nextstep.Object {
	type obj = nextstep.Object
	state, action, status, count := "COLLECTING", "SUBMIT_REVIEW", "COLLECTED", "collected"
	stage := o.store.draft.Terms.Stage
	if stage == "SUBMIT" {
		// A card holds at most 100 terms. The others stay in a new collection.
		o.collection, o.rest, o.next = o.collection[:min(len(o.collection), 100)], o.collection[min(len(o.collection), 100):], uuid.NewString()
	}
	if o.decided && stage == "CHECK" {
		o.collection, o.rest, o.batch, o.decided = o.rest, nil, o.next, false
	}
	if stage == "REVIEW" || stage == "SUBMIT" {
		state, action, status, count = "UNDER_REVIEW", "WAIT_HUMAN_DECISION", "UNDER_REVIEW", "underReview"
	}
	if o.decided {
		state, action, status, count = "DECIDED", "NONE", "PUBLISHED", "published"
	}
	items := []obj{}
	for n, term := range o.collection {
		item := obj{"revisionId": term.RevisionID, "rowVersion": 0, "currentValidationRunId": o.runs[term.RevisionID], "discoveryRequestId": uuid.NewSHA1(uuid.Nil, []byte(term.RevisionID)), "semanticId": term.SemanticID, "artifactType": term.ArtifactType, "itemState": status}
		if state != "COLLECTING" {
			item["position"] = n + 1
		}
		if o.decided {
			item["publication"] = obj{"semanticVersion": "1.0.0", "publicationSetId": o.pin.Catalog.PublicationSetID}
		}
		items = append(items, item)
	}
	counts := obj{"collected": 0, "underReview": 0, "published": 0, "changesRequested": 0, "rejected": 0, "expired": 0, "notReady": 0}
	counts[count] = len(items)
	b := obj{"kind": "REVIEW_BATCH", "state": state, "itemCount": len(items), "reviewContextRef": o.store.draft.AnalysisID, "maxItems": 100, "allowedActions": []string{action}, "items": items, "counts": counts, "reviewBatchId": o.batch}
	if len(items) == 0 {
		b["state"], b["allowedActions"] = "NONE", []string{"NONE"}
		delete(b, "reviewBatchId")
	}
	if stage == "SUBMIT" || stage == "REVIEW" {
		if len(o.rest) > 0 {
			b["remainingBatchId"], b["remainingCount"] = o.next, len(o.rest)
		}
	}
	end := o.store.draft.Created.Add(24 * time.Hour).UTC()
	switch state {
	case "UNDER_REVIEW":
		b["pollAfterSeconds"] = 5
		b["currentChallenge"] = obj{"challengeId": o.batch, "challengeStatus": "OPEN", "expiresAt": end}
	case "DECIDED":
		b["publicationSetId"] = o.pin.Catalog.PublicationSetID
		b["currentChallenge"] = obj{"challengeId": o.batch, "challengeStatus": "DECIDED", "expiresAt": end}
	}
	b["version"] = analysis.Digest(b)
	b["itemsOffset"], b["items"] = offset, items[offset:min(offset+10, len(items))]
	if offset+10 < len(items) {
		b["nextItemsOffset"] = offset + 10
	}
	return b
}

func (o *journeyOwner) execute(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
	type obj = nextstep.Object
	var a obj
	_ = json.Unmarshal(r.Arguments, &a)
	o.calls++
	time.Sleep(200 * time.Millisecond)
	receipt := func(v obj) (orchestration.GatewayResponse, error) {
		v["receiptSemantics"], v["runtimeAuthorityIssued"], v["notReleaseAcceptance"] = "DURABLE_COMMAND_RESULT_NOT_CURRENT_STATE", false, true
		return batchDecisionOwnerReply(v)
	}
	p, h, j := o.pin, o.store.head, o.store.draft.Terms
	switch r.RowOperation {
	case orchestration.RowPin:
		if manifest.CodelistEnabled() {
			raw, _ := json.Marshal(p)
			var reduced obj
			if err := json.Unmarshal(raw, &reduced); err != nil {
				o.t.Fatal(err)
			}
			delete(reduced, "fileHash")
			delete(reduced, "sharedLists")
			delete(reduced, "points")
			return batchDecisionOwnerReply(reduced)
		}
		return batchDecisionOwnerReply(p)
	case orchestration.RowPropose:
		if a["expectedVersion"] != float64(o.version) {
			o.t.Fatal("wrong proposal version", a["expectedVersion"], o.version)
		}
		o.proposals++
		o.version++
		o.state = "VERIFYING"
		return batchDecisionOwnerReply(obj{"practiceRef": p.PracticeRef, "state": o.state, "version": o.version, "next": o.done})
	case orchestration.RowRead:
		if o.receipt == nil {
			o.version++
			o.state = "VERIFIED"
			var model obj
			_ = json.Unmarshal(h.Basis, &model)
			model["result"] = obj{"status": "PASS", "rules": []obj{{"code": "CSV_MAPPING", "owner": "SEMANTIC", "phase": "FIELDS", "fields": []string{}, "status": "PASS", "severity": "INFO", "proof": []string{"file"}}},
				"binding": obj{"planHash": journeyHash(model["plan"]), "basisHash": h.BasisHash, "profileHash": p.ProfileHash}}
			o.receipt = obj{"analysisId": o.store.start.ID, "practiceRef": p.PracticeRef, "model": model, "version": o.version, "next": o.done, "evidenceVerified": true, "verifiedReceiptRef": uuid.NewString(), "verifiedCatalog": p.Catalog, "state": "PASS"}
		}
		return batchDecisionOwnerReply(o.receipt)
	}
	switch r.CapabilityID {
	case semanticLinkID:
		return batchDecisionOwnerReply(obj{"reviewUrl": "https://review.invalid/terms", "expiresAt": time.Now().Add(time.Hour).UTC().Format(time.RFC3339)})
	case "ouf.managed-source.onboarding.review.prepare":
		o.version++
		o.state = "IN_REVIEW"
		fallthrough
	case "ouf.managed-source.onboarding.read":
		if o.state == "VERIFYING" {
			// The verification ends while the chat is idle.
			if _, err := o.execute(orchestration.GatewayRequest{RowOperation: orchestration.RowRead, Arguments: json.RawMessage(`{}`)}); err != nil {
				return orchestration.GatewayResponse{}, err
			}
		}
		v := obj{"sourceId": p.SourceID, "onboardingVersionId": p.PracticeRef, "profileHash": p.ProfileHash, "version": o.version, "lockVersion": o.version, "revision": 0, "state": o.state, "next": o.done}
		if h != nil {
			v["revision"], v["basisHash"] = h.Revision, h.BasisHash
		}

		if o.receipt != nil {
			v["receiptRef"], v["configurationHash"] = o.receipt["verifiedReceiptRef"], "sha256:"+analysis.Digest(o.receipt["model"])
		}
		if o.state == "IN_REVIEW" {
			v["reviewUrl"], v["expiresAt"], v["challengeStatus"], v["humanReviewPending"] = "https://review.invalid/card", time.Now().Add(time.Hour), "CREATED", true
		}
		return batchDecisionOwnerReply(v)
	}
	if id, ok := a["semanticId"].(string); ok {
		pub := o.active[id]
		if pub.SemanticID == "" || a["revisionId"] != pub.RevisionID || a["publicationSetId"] != p.Catalog.PublicationSetID {
			return orchestration.GatewayResponse{Status: 404, Problem: &orchestration.Problem{Status: 404, Code: "SEMANTIC_REFERENCE_NOT_FOUND"}}, nil
		}
		kind := "PROPERTY"
		if !strings.Contains(strings.TrimPrefix(id, "urn:specimen:"), ":") {
			kind = "CLASS"
		}
		if o.relationships[id] {
			kind = "RELATIONSHIP"
		}
		if !r.CSVPublication {
			return batchDecisionOwnerReply(obj{"semantic_id": id, "semantic_version": pub.SemanticVersion, "revision_id": pub.RevisionID,
				"publication_set_id": pub.PublicationSetID, "artifact_type": kind, "status": "ACTIVE", "label": obj{"it": "Definizione di prova"}})
		}
		return batchDecisionOwnerReply(obj{"semanticId": id, "semanticVersion": pub.SemanticVersion, "revisionId": pub.RevisionID, "publicationSetId": pub.PublicationSetID, "artifactType": kind, "status": "ACTIVE"})
	}
	if j == nil {
		if target, ok := a["target"].(obj); ok {
			path := target["path"].([]any)
			return batchDecisionOwnerReply(o.fit(path[len(path)-1].(string), r.TableContext))
		}
		o.t.Fatal("unexpected call", r.CapabilityID, string(r.Arguments))
	}
	offset := 0
	if v, ok := a["itemsOffset"].(float64); ok {
		offset = int(v)
	}
	switch j.Stage {
	case "ASSESS":
		path := a["target"].(obj)["path"].([]any)
		return batchDecisionOwnerReply(o.fit(path[len(path)-1].(string), r.TableContext))
	case "ADOPT":
		if r.CapabilityID == "ouf.semantic.discovery.assess" {
			path := a["target"].(obj)["path"].([]any)
			return batchDecisionOwnerReply(o.fit(path[len(path)-1].(string), r.TableContext))
		}
		term := j.Missing[j.Index]
		if end, ok := o.proofs[term.AssessRef]; !ok || !time.Now().Before(end) {
			return orchestration.GatewayResponse{Status: 409, Problem: &orchestration.Problem{Status: 409, Code: "SEM_ASSESS_BINDING_STALE"}}, nil
		}
		req, candidate := uuid.NewString(), uuid.NewString()
		if term.Role == "COLUMN" {
			origin := o.store.items[term.Ordinal].Disposition.Preferred.Origin
			req, candidate = origin.RequestID, origin.CandidateID
		}
		pub := analysis.PublishedMatch{SemanticID: term.SemanticID, RevisionID: uuid.NewString(), SemanticVersion: "1.0.0"}
		o.pending[pub.SemanticID] = pub
		return receipt(obj{"requestId": req, "candidateId": candidate, "artifactId": uuid.NewString(), "revisionId": pub.RevisionID, "semanticVersion": pub.SemanticVersion, "semanticId": pub.SemanticID, "origin": "DISCOVERY", "status": "DRAFT", "targetOrdinal": term.Ordinal, "bindingHash": term.BindingHash, "assessRef": term.AssessRef, "expectedRowVersion": 0,
			"provenance": obj{"providerId": "ONTOPIA_MIRROR", "canonicalUri": pub.SemanticID, "sourceLocation": "urn:ouf:ontopia:checkout:" + analysis.Digest("checkout") + "/Ontologie/Fixture/v1.0/model.ttl", "publisher": "https://example.test/fixture", "license": nil, "licenseWarning": "licenza mancante", "snapshotId": uuid.NewString(), "rdfSha256": analysis.Digest(pub.SemanticID), "ontologySha256": analysis.Digest("ontology")}})
	case "VALIDATE":
		id := a["revisionId"].(string)
		run := uuid.NewString()
		o.runs[id] = run
		v := obj{"revisionId": id, "rowVersion": 0, "currentValidationRunId": run, "state": "VALIDATED", "allowedActions": []string{"REQUEST_APPROVAL"}}
		v["version"] = analysis.Digest(v)
		for k, x := range (obj{"revision_id": id, "validated_row_version": 0, "status": "PASS", "validation_run_id": run, "issues": []any{}, "error_count": 0, "warning_count": 0, "validator_version": "1", "validated_content_hash": analysis.Digest(id), "created_at": time.Now().UTC(), "created_by_subject": "actor"}) {
			v[k] = x
		}
		return receipt(v)
	case "ADD":
		o.collection = append(o.collection, j.Missing[j.Index])
		return batchDecisionOwnerReply(o.page(offset))
	case "CONTEXT", "CHECK", "SUBMIT", "REVIEW":
		return batchDecisionOwnerReply(o.page(offset))
	}
	o.t.Fatal("unexpected stage", j.Stage, r.CapabilityID)
	return orchestration.GatewayResponse{}, analysis.ErrScope
}

// fit returns the evidence of a direct literal property.
func (o *journeyOwner) fit(property string, context json.RawMessage) nextstep.Object {
	type obj = nextstep.Object
	a := o.assess(property)
	raw, _ := json.Marshal(a)
	var out, tc obj
	if json.Unmarshal(raw, &out) != nil || json.Unmarshal(context, &tc) != nil {
		o.t.Fatal("assessment context")
	}
	target := tc["targetProfile"].(obj)
	triple := func(code, predicate, object string) obj {
		return obj{"code": code, "ordinal": nil, "details": obj{"triple": obj{"subject": a.Terms[1].SemanticID, "predicate": predicate, "object": object, "release": "urn:example:release:1"}}}
	}
	out["reasonCodes"], out["gaps"] = []string{}, []string{}
	out["evidence"] = []obj{
		{"code": "IDENTITY_TRANSFORM", "ordinal": target["ordinal"], "details": obj{"version": 1}},
		{"code": "TYPED_TARGET_PROFILE", "ordinal": target["ordinal"], "details": obj{"dataType": target["dataType"], "nonNullCount": target["nonNullCount"], "invalidCount": target["invalidCount"], "targetContextDigest": tc["targetContextDigest"]}},
		triple("ASSERTED_DOMAIN", "http://www.w3.org/2000/01/rdf-schema#domain", a.Terms[0].SemanticID),
		triple("ASSERTED_RANGE", "http://www.w3.org/2000/01/rdf-schema#range", "http://www.w3.org/2001/XMLSchema#"+strings.ToLower(target["dataType"].(string))),
		triple("ASSERTED_PROPERTY_TYPE", "http://www.w3.org/1999/02/22-rdf-syntax-ns#type", "http://www.w3.org/2002/07/owl#DatatypeProperty"),
	}
	return out
}

type countedTable struct {
	journeyStore
	reads, charges int
}

func (s *countedTable) RecordBatchPreviewCall(context.Context, analysis.Scope, analysis.Profile) error {
	return nil
}
func (s *countedTable) RecordBatchChatCall(_ context.Context, _ analysis.Scope, _, op string, _ int) error {
	if op == "read" {
		s.reads++
	}
	return nil
}
func (s *countedTable) ChargeWait(context.Context, orchestration.Identity, string, int) error {
	s.charges++
	return nil
}

func TestCSVReviewDetailAfterRestart(t *testing.T) {
	for _, k := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CSVMissingTermsSetting, manifest.CSVLocalKeySetting, analysis.FileUnitBatchSetting} {
		t.Setenv(k, "true")
	}
	synctest.Test(t, func(t *testing.T) {
		type obj = nextstep.Object
		table := newJourney(t, "tutti", 2)
		store := table.store
		store.items[0].Disposition = analysis.TableDisposition{Kind: "EXCLUDE", Reason: "Codice interno"}
		plan := analysis.CSVReading{Grain: "Una riga per sede", Reason: "Identificativo della sede", Key: []string{"campo_0"}}
		first, err := analysis.BuildCSV(store.draft, store.items, plan, nil)
		if err != nil {
			t.Fatal(err)
		}
		first.CommandKey, first.Started, first.Delivery = uuid.NewString(), time.Now(), analysis.CSVReceived
		first.State, first.OwnerVersion = "CHANGES_REQUESTED", 4
		first.Feedback = []analysis.CSVFeedback{{Section: "FIELD", Target: "campo_1", Comment: "Togli gli spazi superflui."}}
		store.head, store.draft.Revision = &first, 81
		table.owner.version, table.owner.state = 4, first.State
		counts := &countedTable{journeyStore: store}
		table.svc.Admission = counts
		session := table.connect(t)
		res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "source.analysis.read", Arguments: obj{"analysisId": table.id, "view": "TABLE_DRAFT"}})
		session.Close()
		if err != nil || res.IsError {
			t.Fatal(err, res)
		}
		next := checkNext(t, nextContract(t), res)
		opts, _ := next["alternatives"].([]any)
		if counts.reads != 1 || counts.charges != 1 {
			t.Fatal("local reads and charges", counts.reads, counts.charges)
		}
		if next["reasonCode"] != "CSV_REVIEW_COLUMNS" || len(opts) != 2 {
			t.Fatal(next)
		}
		propose := opts[1].(obj)
		args := propose["arguments"].(obj)
		key := ownerObject(res)["tableDraft"].(obj)["proposalKey"]
		if key == nil || args["commandKey"] != key || args["expectedRevision"] != float64(81) || args["rowAction"] != "PROPOSE" {
			t.Fatal(args)
		}
		plan.Fields = map[string]analysis.CSVField{"campo_1": {Transformations: []string{"SPACES_V1"}}}
		if _, err := analysis.BuildCSV(store.draft, store.items, plan, &first); err == nil {
			t.Fatal("accepted correction without answer")
		}
		plan.Answer = "Ho tolto gli spazi superflui."
		args["csvPlan"] = plan
		session = table.connect(t)
		defer session.Close()
		step := propose
		for range 30 {
			res, err = session.CallTool(t.Context(), &mcp.CallToolParams{Name: step["tool"].(string), Arguments: step["arguments"]})
			synctest.Wait()
			if err != nil || res.IsError {
				t.Fatal(err, res)
			}
			if store.head.Revision == 2 {
				break
			}
			step = checkStep(t, res)
			if step["tool"] != "source.analysis.read" && step["tool"] != "ouf.wait" {
				t.Fatal(step)
			}
		}
		head := store.head
		if head.Revision != 2 || head.CommandKey != key || store.items[2].Search.Reformulations != 0 {
			t.Fatal(head.Revision, head.CommandKey, ownerObject(res))
		}
		var model analysis.RowModel
		if json.Unmarshal(head.Basis, &model) != nil || model.Plan.Leaves[2].Target["propertyIri"] != store.items[2].Disposition.Publication.SemanticID || !strings.Contains(string(head.Basis), "SPACES_V1") {
			t.Fatal("lost property or transformation")
		}
	})
}

func TestCSVCorrectionWaitForPredecessor(t *testing.T) {
	for _, k := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CSVMissingTermsSetting, manifest.CSVLocalKeySetting, analysis.FileUnitBatchSetting} {
		t.Setenv(k, "true")
	}
	synctest.Test(t, func(t *testing.T) {
		type obj = nextstep.Object
		table := newJourney(t, "tutti", 2)
		store, owner := table.store, table.owner
		store.items[0].Disposition = analysis.TableDisposition{Kind: "EXCLUDE", Reason: "Codice interno"}
		plan := analysis.CSVReading{Grain: "Una riga per sede", Reason: "Identificativo della sede", Key: []string{"campo_0"}}
		store.draft.Revision = 75
		first, err := analysis.BuildCSV(store.draft, store.items, plan, nil)
		if err != nil {
			t.Fatal(err)
		}
		first.CommandKey, first.Started, first.Delivery = uuid.NewString(), time.Now(), analysis.CSVReceived
		first.State, first.OwnerVersion = "CHANGES_REQUESTED", 4
		first.Feedback = []analysis.CSVFeedback{{Section: "IDENTITY", Target: "all", Comment: "Verificare la chiave"}}
		store.head, store.draft.Revision = &first, 81
		plan.Answer, plan.Key = "Uso il codice stabile", []string{"campo_1"}
		owner.version, owner.state = 4, first.State
		empty, busy := true, true
		table.svc.Gateway = worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			if busy && r.RowOperation == orchestration.RowPin {
				busy = false
				return orchestration.GatewayResponse{Status: 503, Problem: &orchestration.Problem{Status: 503, Code: "OWNER_UNAVAILABLE"}}, nil
			}
			if empty && r.CapabilityID == "ouf.managed-source.onboarding.read" {
				p := owner.pin
				return batchDecisionOwnerReply(obj{"sourceId": p.SourceID, "onboardingVersionId": p.PracticeRef, "profileHash": p.ProfileHash, "version": 1, "lockVersion": 1, "revision": 0, "state": "DRAFT", "next": owner.done})
			}
			return owner.execute(r)
		})
		session := table.connect(t)
		defer session.Close()
		key := uuid.NewString()
		var args any = analysis.CSVCommand{AnalysisID: table.id, ExpectedRevision: 81, Action: "PROPOSE", Reading: plan, CommandKey: key}
		tool := "source.analysis.decide"
		waited, reread := false, false
		for range 30 {
			// A mandate read can time out before any owner dispatch.
			if waited && !reread && tool == "source.analysis.read" {
				store.mandateErr = context.DeadlineExceeded
			}
			result, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: tool, Arguments: args})
			if err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			body := ownerObject(result)
			if store.mandateErr != nil {
				store.mandateErr, reread = nil, true
				next := body["next"].(obj)
				// The fault is saved as a wait of the same draft: no error reaches the chat.
				if result.IsError || store.draft.Terms == nil || store.draft.Terms.Stage != "READY" || owner.proposals != 0 || next["action"] != "POLL" || next["tool"] != "ouf.wait" {
					t.Fatal("lost read retry", body["code"], next["action"], next["reasonCode"])
				}
				tool, args = "ouf.wait", next["arguments"]
				continue
			}
			if result.IsError {
				t.Fatalf("%s: %v", tool, body["code"])
			}
			next := checkStep(t, result)
			if tool == "ouf.wait" {
				waited = true
				if next["action"] == "CALL_TOOL" {
					time.Sleep(time.Minute) // Start the direct read in a fresh admission window.
				}
			}
			if j := store.draft.Terms; empty && j != nil && j.Attempts > 1 {
				if tool == "ouf.wait" {
					body, _ = body["observation"].(obj)
				}
				if j.Stage != "READY" || owner.proposals != 0 || body["revisionScope"] != "TABLE_DRAFT" || fmt.Sprint(body["revision"]) != "81" || next["action"] != "POLL" {
					t.Fatal("lost draft while waiting", j.Stage, body["revisionScope"], next["reasonCode"])
				}
				empty = false
			}
			if owner.proposals > 0 {
				var model analysis.RowModel
				if json.Unmarshal(store.head.Basis, &model) != nil || model.Plan.Change == nil || model.Plan.Change.PreviousBasisHash != first.BasisHash ||
					!waited || !reread || empty || owner.proposals != 1 || store.head.Revision != 2 || store.head.CommandKey != key {
					t.Fatal("invalid correction", waited, reread, empty, store.head.Revision)
				}
				return
			}
			tool, _ = next["tool"].(string)
			args = next["arguments"]
			if tool == "" {
				t.Fatal(next["reasonCode"])
			}
		}
		t.Fatal("correction did not resume")
	})
}

func TestCSVProposalAfterExclusionAndExpiredCursor(t *testing.T) {
	testCSVProposalConflict(t, "citation")
}

func TestCSVProposalAfterExclusionAndConcurrentCheckpoint(t *testing.T) {
	testCSVProposalConflict(t, "concurrent")
}

func TestCSVProposalConflictDoesNotConsumeKey(t *testing.T) {
	testCSVProposalConflict(t, "unchanged")
}

func testCSVProposalConflict(t *testing.T, conflict string) {
	t.Helper()
	for _, k := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CSVMissingTermsSetting, manifest.CSVLocalKeySetting, analysis.FileUnitBatchSetting} {
		t.Setenv(k, "true")
	}
	synctest.Test(t, func(t *testing.T) {
		type obj = nextstep.Object
		table := newJourney(t, "tutti", 12)
		d := &table.store.draft
		d.Revision = 77
		item := &table.store.items[2]
		item.Disposition = analysis.TableDisposition{Kind: "OPEN"}
		item.Search.Reformulations = analysis.MaxColumnReformulations
		plan := analysis.CSVReading{Grain: "Sede", Reason: strings.Repeat("motivo ", 100), Key: []string{"codice"}, Fields: map[string]analysis.CSVField{
			"codice":  {Target: json.RawMessage(`{"node":"record","role":"LOCAL_KEY","direction":"FORWARD"}`)},
			item.Name: {DependsOn: []string{"campo_0"}, Reason: "dipendenza"},
		}}
		old := uuid.NewString()
		session := table.connect(t)
		defer session.Close()
		contract := nextContract(t)
		call := func(step obj, failure bool) (obj, obj) {
			t.Helper()
			res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: step["tool"].(string), Arguments: step["arguments"]})
			if err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			body := ownerObject(res)
			if res.IsError != failure {
				t.Fatalf("unexpected result: %v", body)
			}
			if failure {
				return body, body["next"].(obj)
			}
			return body, checkNext(t, contract, res)
		}
		read := func(step obj, code string) obj {
			t.Helper()
			for page := 0; page < 20; page++ {
				body, next := call(step, false)
				if next["reasonCode"] == code {
					opt := next["alternatives"].([]any)[0].(obj)
					args := opt["arguments"].(obj)
					if code == "CSV_PLAN_REQUIRED" && (page == 0 || opt["action"] != "CALL_TOOL" || args["rowAction"] != "PROPOSE" || args["commandKey"] != body["tableDraft"].(obj)["proposalKey"]) {
						t.Fatal(page, next)
					}
					return opt
				}
				if next["tool"] != "source.analysis.read" {
					t.Fatal(next)
				}
				step = next
			}
			t.Fatal("pagination loop")
			return nil
		}
		call(obj{"tool": "source.analysis.decide", "arguments": analysis.CSVCommand{AnalysisID: table.id, ExpectedRevision: d.Revision, Action: "PROPOSE", Reading: plan, CommandKey: old}}, false)
		if d.Terms == nil || d.Terms.Intent == "" || d.Terms.Reason != "NO_FIT_CANDIDATE" {
			t.Fatal("initial proposal not recorded")
		}
		exclude := read(obj{"tool": "source.analysis.read", "arguments": obj{"analysisId": table.id, "view": "TABLE_DRAFT"}}, "NO_FIT_CANDIDATE")
		_, next := call(exclude, false)
		if item.Disposition.Kind != "EXCLUDE" || d.Revision != 78 {
			t.Fatal(exclude)
		}
		first := read(next, "CSV_PLAN_REQUIRED")
		args := first["arguments"].(obj)
		if args["expectedRevision"] != float64(78) {
			t.Fatal(args)
		}
		serial := d.Terms.Serial
		switch conflict {
		case "citation":
			args["csvPlan"].(obj)["reason"] = "sha256:" + strings.Repeat("0", 64)
		case "concurrent":
			// A competing save wins the serial fence, without editing the draft.
			table.store.window.beforeTermsSave = func() error {
				winner := *d.Terms
				winner.Serial++
				d.Terms = &winner
				serial++
				return nil
			}
		case "unchanged":
			table.store.window.beforeTermsSave = func() error { return analysis.ErrConflict }
		}
		body, next := call(first, true)
		if body["code"] != "ANALYSIS_REVISION_CONFLICT" || d.Revision != 78 || d.Terms.Serial != serial || d.Terms.Command.CommandKey != old || d.Terms.PriorIntents[args["commandKey"].(string)] != "" {
			t.Fatal(body)
		}
		if conflict == "unchanged" {
			if next["action"] != "BLOCKED" || next["reasonCode"] != body["code"] || contract.Validate(next) != nil {
				t.Fatal(next)
			}
			for _, alt := range next["alternatives"].([]any) {
				if alt.(obj)["action"] == "CALL_TOOL" {
					t.Fatal("unchanged conflict offered another call", next)
				}
			}
			// After the obstacle clears, an explicit resubmission must run.
			call(first, false)
			if d.Terms.Serial != serial+1 || d.Terms.Command.CommandKey != args["commandKey"] {
				t.Fatal("conflict consumed the key")
			}
			call(first, false)
			if d.Terms.Serial != serial+1 {
				t.Fatal("accepted proposal executed twice")
			}
			return
		}
		if next["action"] != "CALL_TOOL" || next["reasonCode"] != "ANALYSIS_CURSOR_EXPIRED" || next["arguments"].(obj)["view"] != "TABLE_DRAFT" {
			t.Fatal(next)
		}
		retry := read(next, "CSV_PLAN_REQUIRED")
		if retry["arguments"].(obj)["expectedRevision"] != float64(78) || conflict == "concurrent" && analysis.Digest(retry["arguments"].(obj)["csvPlan"]) != analysis.Digest(args["csvPlan"]) {
			t.Fatal("unexpected revision or plan", retry)
		}
		key := retry["arguments"].(obj)["commandKey"].(string)
		body, next = call(retry, false)
		if body["station"] != "TERMS" || next["reasonCode"] == "ANALYSIS_CURSOR_EXPIRED" || d.Terms == nil || !d.Terms.Active() || d.Terms.Serial != serial+1 || d.Terms.Command.CommandKey != key || len(d.Terms.Command.Reading.Fields[item.Name].DependsOn) != 0 {
			t.Fatal("corrected plan not accepted", body)
		}
		if uuid.MustParse(key).Version() != 4 || key == old || key == args["commandKey"] || key == exclude["arguments"].(obj)["commandKey"] {
			t.Fatal("proposal key reused")
		}
	})
}

func checkTermScope(t *testing.T, body nextstep.Object) {
	t.Helper()
	type obj = nextstep.Object
	data, _ := body["data"].(obj)
	if obs, ok := body["observation"].(obj); ok {
		body, data = obs, obs
	}
	if data["status"] == "CSV_TERMS" && body["revisionScope"] != "TABLE_DRAFT" {
		t.Fatal("wrong term revision scope", body["revisionScope"])
	}
}
