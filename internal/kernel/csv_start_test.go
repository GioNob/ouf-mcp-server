package kernel

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/adapter/httpclient"
	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/GioNob/ouf-mcp-server/internal/testutil/attemptledger"
	"github.com/GioNob/ouf-mcp-server/internal/testutil/onboarding"
	"github.com/google/jsonschema-go/jsonschema"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type csvStore struct {
	delayRead      string
	delayStatus    bool
	searchHit      *analysis.PublishedMatch
	mandateErr     error
	savedPlan      func() error // The fault of the next search of a saved practice.
	preview        []analysis.BatchPreviewColumn
	pinWait        time.Time
	crashAt        string
	deniedProposal bool
	dropRefusal    bool
	overtaken      bool // Another reader saves the same step first.
	attemptledger.Ledger
	proposalID uuid.UUID
	pinReads   int
	firstPin   string
	sourceSeen bool
	*batchSDKStore
	draft        analysis.TableDraft
	items        []analysis.TableReviewItem
	head         *analysis.CSVRevision
	firstOpenKey string
	firstOpenID  uuid.UUID
}

func (s *csvStore) SaveBatchPreviewPage(_ context.Context, _ analysis.Scope, _, _, _ string, _ analysis.Profile, _ int, cols []analysis.BatchPreviewColumn) error {
	s.preview = append(s.preview, cols...)
	return nil
}
func (s *csvStore) Reserve(ctx context.Context, in orchestration.AdmissionRequest) (orchestration.AdmissionDecision, error) {
	if s.delayRead != "" && in.CapabilityID == s.delayRead {
		s.delayRead = ""
		return orchestration.AdmissionDecision{}, orchestration.NewWindowBudgetError(orchestration.ErrToolSelectionStall, "TOOL_SELECTION_STALL", "EQUIVALENT_ATTEMPTS", time.Now(), time.Now().Add(time.Second))
	}
	if in.CapabilityID == "ouf.managed-source.onboarding.review.prepare" {
		s.proposalID = in.AttemptID
	}
	if in.CapabilityID == "ouf.managed-source.onboarding.review.prepare" && s.deniedProposal {
		return orchestration.AdmissionDecision{}, orchestration.NewWindowBudgetError(orchestration.ErrToolSelectionStall, "TOOL_SELECTION_STALL", "EQUIVALENT_ATTEMPTS", time.Now(), time.Now().Add(time.Minute))
	}
	if in.CapabilityID == "ouf.onboarding.row-model.pin.read" {
		if in.SemanticFingerprint == s.firstPin || s.firstPin == "" {
			s.pinReads++
		}
		if !s.pinWait.IsZero() {
			return orchestration.AdmissionDecision{}, orchestration.NewWindowBudgetError(orchestration.ErrToolSelectionStall, "TOOL_SELECTION_STALL", "EQUIVALENT_ATTEMPTS", time.Now(), s.pinWait)
		}
		if s.firstPin == "" {
			s.firstPin = in.SemanticFingerprint
		} else if !s.sourceSeen {
			if s.firstPin == in.SemanticFingerprint {
				return orchestration.AdmissionDecision{}, orchestration.ErrToolSelectionStall
			}
			s.sourceSeen = true
		}
	}
	if in.CapabilityID == "ouf.managed-source.onboarding.create" {
		if s.firstOpenKey == in.IdempotencyKey {
			row := s.Attempt(s.firstOpenID)
			if row.AttemptState == "RUNNING" && !time.Now().Before(row.Observation.Due) {
				row.AttemptState = "UNKNOWN" // simulate maintenance after lease expiry
			}
		}
		if s.firstOpenKey == "" {
			s.firstOpenKey = in.IdempotencyKey
			s.firstOpenID = in.AttemptID
		}
	}
	return s.Ledger.Reserve(ctx, in)
}
func (s *csvStore) CommitBatchMandate(ctx context.Context, id string, m analysis.BatchMandate, v analysis.BatchMandateView, now time.Time) error {
	if err := s.batchSDKStore.CommitBatchMandate(ctx, id, m, v, now); err != nil {
		return err
	}
	s.start.Mandate.Version = v.Version
	return nil
}
func (s *csvStore) CSVSnapshot(_ context.Context, _ analysis.Scope, id, _ string) (analysis.TableDraft, []analysis.TableReviewItem, *analysis.CSVRevision, error) {
	if id != s.draft.AnalysisID {
		return analysis.TableDraft{}, nil, nil, analysis.ErrScope
	}
	return s.draft, s.items, s.head, nil
}
func (s *csvStore) CSVHead(context.Context, analysis.Scope, string) (*analysis.CSVRevision, error) {
	return s.head, nil
}

func (s *csvStore) SaveCSVKey(_ context.Context, _ analysis.Scope, _ string, d analysis.TableDraft) error {
	if d.Revision != s.draft.Revision {
		return analysis.ErrConflict
	}
	s.draft.ConfirmedKey = d.ConfirmedKey
	return nil
}

func (s *csvStore) SaveCSV(ctx context.Context, scope analysis.Scope, sum string, d analysis.TableDraft, prev *analysis.CSVRevision, next analysis.CSVRevision) error {
	if s.overtaken {
		s.overtaken = false
		if err := s.SaveCSV(ctx, scope, sum, d, prev, next); err != nil {
			return err
		}
		return analysis.ErrConflict
	}
	if s.dropRefusal && (next.State == analysis.CSVRefused || next.State == "HELD") {
		s.dropRefusal = false
		return context.Canceled
	}
	if d.Revision != s.draft.Revision {
		return analysis.ErrConflict
	}
	if prev != nil {
		valid := prev.CanAdvance(next)
		if next.NewProposal() {
			valid = analysis.CSVEditable(prev.State) && next.Revision == prev.NextRevision() && next.CommandKey != prev.CommandKey && next.OwnerVersion == prev.OwnerVersion
		}
		if !valid {
			return analysis.ErrConflict
		}
	}
	if next.NewProposal() {
		s.draft.Revision++
	}
	if next.ReplacementPin != nil {
		b := *s.draft.Start.CSV
		b.Pin = *next.ReplacementPin
		s.draft.Start.CSV = &b
		s.draft.CatalogHash = strings.TrimPrefix(b.Pin.Catalog.Hash, "sha256:")
		s.draft.Phase = "ROW_CLASSES"
		s.draft.Revision++
	}
	s.head = &next
	if s.crashAt == next.State {
		s.crashAt = ""
		return context.Canceled
	}
	return nil
}

type csvMandate struct {
	*mandateTestIssuer
	view analysis.BatchMandateView
}

func (m csvMandate) Read(context.Context, analysis.BatchMandateKey) (analysis.BatchMandateView, error) {
	return m.view, nil
}

type pausedMandate struct {
	csvMandate
	calls int
}

func (m *pausedMandate) Read(context.Context, analysis.BatchMandateKey) (analysis.BatchMandateView, error) {
	m.calls++
	return analysis.BatchMandateView{}, &analysis.BatchMandateError{Decision: orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Mandate, Result: orchestration.Result{Observation: orchestration.OwnerObservation{Status: 503, Code: "ANALYSIS_CLOCK_UNVERIFIED", Due: time.Now().Add(time.Duration(m.calls) * time.Minute)}}})}
}

type csvAuth struct{}

func (csvAuth) Authorize(_ context.Context, r orchestration.AuthorizationRequest) (orchestration.AuthorizationDecision, error) {
	return orchestration.AuthorizationDecision{Allowed: slices.Contains(r.Identity.Scopes, r.CapabilityID), DecisionRef: "fixture"}, nil
}
func fixtureCSVProperty(name string, p *analysis.PublishedMatch, c *analysis.TableCandidate) analysis.TableDisposition {
	o := analysis.CSVMeaningOption{TermRef: p.SemanticID, CSVMeaningText: analysis.CSVMeaningText{Label: name}}
	if c != nil {
		o.AssessRef = c.AssessRef
	}
	return analysis.TableDisposition{Kind: "PUBLISHED", Publication: p, Preferred: c, ReasonCode: analysis.CSVMeaningChosen, Reason: "Etichetta verificata.", MeaningOptions: []analysis.CSVMeaningOption{o}}
}

func recordedCSVStep() map[string]string {
	return map[string]string{"action": "DONE", "contract": "ouf.next-step.v1", "outcome": "SUCCEEDED", "reasonCode": "ROW_MODEL_RECORDED"}
}

func TestCSVStartWithoutEnvironmentAndLostCreate(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(analysis.FileUnitBatchSetting, "true")
	t.Setenv(analysis.RowUnitsSetting, "")
	t.Setenv(analysis.TableCatalogSetting, "")
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid")
	// Exercise the short opening explicitly. Reader negotiation no longer
	// depends on codelists. The typed case below checks the extended selectors.
	for _, v := range []string{"V1", "V2", "V3"} {
		t.Setenv("OUF_MCP_CSV_READER_PROOFS_"+v+"_ENABLED", "false")
	}
	// All scenarios use the same read-only contract. Keep their mutable
	// owner data, ledger, identity and recovery state independent.
	snapshot, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile("../../contracts/ouf.row-model.v2/esempi/liste.json")
	if err != nil {
		t.Fatal(err)
	}
	for _, scenario := range []string{"matrix", "page", "duplicate", "normal", "discovery", "historical", "typed", "width", "lost", "pinned", "path", "prepared", "claimed", "oversize", "refused", "refused-after-crash", "iam", "uncertain-iam", "window", "postgres", "access", "local-path", "search", "search-off", "search-local", "node", "wide-local", "excluded", "excluded-wide"} {
		t.Run(scenario, func(t *testing.T) {
			snapshot := snapshot
			typed := scenario == "typed"
			normal := scenario == "normal" || scenario == "discovery"
			if typed {
				for _, v := range []string{"V1", "V2", "V3"} {
					t.Setenv("OUF_MCP_CSV_READER_PROOFS_"+v+"_ENABLED", "true")
				}
			}
			excluded := scenario == "excluded" || scenario == "excluded-wide"
			localPath := scenario == "local-path" || scenario == "search-local"
			pinned := scenario == "pinned"
			if localPath || pinned || scenario == "wide-local" || excluded {
				setting := manifest.CSVLocalKeySetting
				if pinned {
					setting = manifest.CSVMissingTermsSetting
				}
				t.Setenv(setting, "true")
				if snapshot, err = manifest.Load(); err != nil {
					t.Fatal(err)
				}
			}
			path := scenario == "path" || localPath || strings.HasPrefix(scenario, "search")
			lost := scenario == "lost"
			rejected := scenario == "iam" || scenario == "oversize" || scenario == "refused" || scenario == "refused-after-crash"
			if scenario == "postgres" && os.Getenv("MCP_TEST_DATABASE_URL") == "" {
				t.Skip("requires isolated PostgreSQL")
			}
			var doc analysis.RowModel
			var model struct{ Source json.RawMessage }
			if json.Unmarshal(data, &doc) != nil || json.Unmarshal(data, &model) != nil {
				t.Fatal("invalid CSV fixture")
			}
			var src struct {
				Observed   struct{ FileHash string }
				Projection struct {
					Header    []string
					Delimiter string
				}
			}
			if json.Unmarshal(model.Source, &src) != nil {
				t.Fatal("source")
			}
			practice := uuid.NewString()
			decisions := []string{"COMPLETE_UNIQUE", "COMPLETE_UNIQUE", "REPEATED"}
			preview, pin, source := onboarding.CSV(doc, unitAsset, practice, src.Projection.Delimiter, src.Projection.Header, decisions, typed)
			u := pin.Unit
			// A historical owner might still append counts. They must not
			// reach the preview or replace the verified key decisions.
			for _, column := range preview.Columns {
				column["invalidCount"] = 99
				column["keyEvidence"] = map[string]any{"scope": "FULL_PROFILE", "rows": 99, "distinct": 99, "nulls": 0}
			}
			var typedModel, typedBatch string
			scopes := []string{"ouf.managed-source.onboarding.create", "ouf.managed-source.preview", "ouf.semantic.discovery", "ouf.managed-source.onboarding.read", "ouf.semantic.consultation.read", "ouf.managed-source.onboarding.review.prepare", "urban.object.search"}
			if scenario == "discovery" {
				scopes = append(scopes, "ouf.semantic.discovery.status", "ouf.semantic.discovery.candidates", "ouf.semantic.discovery.assess")
			}
			if scenario == "matrix" {
				// Valid on both the owner clock and synctest's clock (2000-01-01).
				pin.EligibleFrom = time.Date(1999, 12, 31, 0, 0, 0, 0, time.UTC)
				scopes = append(scopes, "ouf.semantic.proposal.read")
			}
			identity := orchestration.Identity{Issuer: "issuer", Audience: "gateway", PrincipalID: "actor", TenantID: doc.Tenant, ServicePrincipalID: "client", ActorType: "HUMAN", AuthenticationContextRef: "1", Claims: &orchestration.IdentityClaims{ExternalRoleRefs: []string{}, Acr: "1"}, Delegation: "test", Scopes: scopes}
			if scenario == "postgres" {
				// CI runs this fixture twice against the same database. Isolate
				// both the admission window and the batch used by KeyConfirmation.
				// The same subject and command survive the restart below.
				identity.PrincipalID = uuid.NewString()
			}
			store := &csvStore{batchSDKStore: &batchSDKStore{}}
			class := analysis.PublishedMatch{SemanticID: doc.Plan.Roots["record"], SemanticVersion: "1.0.0", PublicationSetID: pin.Catalog.PublicationSetID, RevisionID: uuid.NewString()}
			prop := class
			prop.SemanticID = doc.Plan.Leaves[0].Target["propertyIri"].(string)
			prop.RevisionID = uuid.NewString()
			proposals, reads := 0, 0
			var tokenKey string
			var failure orchestration.GatewayResponse
			rejectShape := false
			creates := 0
			var createBody, firstBody, firstKey string
			var progress map[string]any
			var attestation map[string]any

			sources, modelReads := 0, 0
			gateway := worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
				var args map[string]any
				if !analysis.ValidEvidenceJSON(r.Arguments) || json.Unmarshal(r.Arguments, &args) != nil {
					t.Fatal("invalid input")
				}
				check := func(keys ...string) {
					if len(args) != len(keys) {
						t.Fatal(args)
					}
					for _, k := range keys {
						if args[k] == nil {
							t.Fatal(k)
						}
					}
				}
				switch r.CapabilityID {
				case "ouf.semantic.discovery.adopt", "ouf.semantic.proposal.read":
					return failure, nil
				case scopes[0]:
					if rejectShape {
						return orchestration.GatewayResponse{Status: 400, Problem: &orchestration.Problem{Status: 400}}, nil
					}
					if typed {
						check("assetId", "contract", "unitProfileRef", "commandKey", "readerProofsContract", "batchId", "analysisId", "expectedRevision")
						typedModel, typedBatch = args["analysisId"].(string), args["batchId"].(string)
						if args["readerProofsContract"] != onboarding.ReaderContract || args["expectedRevision"] != float64(1) || typedBatch != store.start.ID || !analysis.CanonicalUUID(typedModel) {
							t.Fatal("reader opening")
						}
					} else {
						check("assetId", "contract", "unitProfileRef", "commandKey")
					}
					if r.IdempotencyKey != args["commandKey"] || r.IdempotencyKey != store.firstOpenKey || args["contract"] != doc.Contract || args["assetId"] != unitAsset || len(args["unitProfileRef"].(map[string]any)) != 4 {
						t.Fatal(args)
					}
					creates++
					if creates == 1 {
						createBody = string(r.Arguments)
					}
					if createBody != string(r.Arguments) {
						t.Fatal("create changed on recovery")
					}
					if path && creates == 1 {
						return orchestration.GatewayResponse{Status: 503, RetryAfter: "20", Problem: &orchestration.Problem{Status: 503, Code: "ANALYSIS_OWNER_OUTCOME_UNCERTAIN"}}, nil
					}
					if lost && creates == 1 {
						return orchestration.GatewayResponse{}, io.ErrUnexpectedEOF
					}
					return batchDecisionOwnerReply(map[string]any{"sourceId": pin.SourceID, "onboardingVersionId": practice, "version": 1, "state": "DRAFT", "profileHash": pin.ProfileHash, "next": map[string]string{"contract": "ouf.next-step.v1", "action": "DONE", "outcome": "SUCCEEDED", "reasonCode": "ROW_DRAFT_OPEN", "userMessage": "Pratica aperta. Avvia la verifica della tabella."}})
				case scopes[4]:
					if !r.CSVPublication {
						t.Error("publication routed to public plane")
					}
					if rejectShape {
						return orchestration.GatewayResponse{Status: 400, Problem: &orchestration.Problem{Status: 400}}, nil
					}
					check("semanticId", "revisionId", "publicationSetId")
					selected, kind := class, "CLASS"
					if args["semanticId"] == prop.SemanticID {
						selected, kind = prop, "PROPERTY"
					}
					if args["revisionId"] != selected.RevisionID || args["publicationSetId"] != selected.PublicationSetID || args["semanticId"] != selected.SemanticID {
						t.Fatal("unbound publication")
					}
					reads++
					return batchDecisionOwnerReply(map[string]any{"semanticId": selected.SemanticID, "semanticVersion": selected.SemanticVersion, "revisionId": selected.RevisionID, "publicationSetId": selected.PublicationSetID, "artifactType": kind, "status": "ACTIVE"})
				case scopes[5]:
					if scenario == "matrix" {
						proposals++
						return failure, nil
					}
					check("analysisId", "batchId", "practiceRef", "commandKey", "expectedVersion", "basis")
					// The canonical RowIntent preserves literal &, < and >.
					var canonical bytes.Buffer
					encoder := json.NewEncoder(&canonical)
					encoder.SetEscapeHTML(false)
					if encoder.Encode([]any{"PROPOSE", args}) != nil || store.head.RequestHash != "sha256:"+analysis.BatchEvidenceHash(bytes.TrimSpace(canonical.Bytes())) {
						t.Error("CSV proposal digest does not match RowIntent.original")
					}
					if scenario == "uncertain-iam" {
						if tokenKey == "" {
							tokenKey = r.IdempotencyKey
							return orchestration.GatewayResponse{}, io.ErrUnexpectedEOF
						}
						if r.IdempotencyKey != tokenKey {
							t.Fatal("lost original key")
						}
						if store.head.Dispatches == 2 {
							return orchestration.GatewayResponse{CredentialWait: true, Status: 503, RetryAfter: "60", Problem: &orchestration.Problem{Status: 503, Code: "ANALYSIS_AUTHORITY_UNAVAILABLE"}}, nil
						}
						return orchestration.GatewayResponse{Status: 422, Problem: &orchestration.Problem{Status: 422, Code: "CSV_REQUEST_SHAPE_REJECTED"}}, nil
					}
					if scenario == "iam" && proposals == 0 {
						if tokenKey == "" {
							tokenKey = r.IdempotencyKey
							return orchestration.GatewayResponse{CredentialWait: true, Status: 429, RetryAfter: "60", Problem: &orchestration.Problem{Status: 429, Code: "ANALYSIS_AUTHORITY_UNAVAILABLE"}}, nil
						}
						if r.IdempotencyKey != tokenKey {
							t.Fatal("owner key changed after token wait")
						}
					}
					proposals++
					if proposals == 1 {
						firstBody, firstKey = string(r.Arguments), r.IdempotencyKey
					}
					if rejected && proposals == 1 {
						if scenario == "oversize" {
							// Metadata alone pushes the otherwise valid proposal over the wire limit.
							client, _ := httpclient.NewGateway("https://gateway.invalid/execute", "synthetic")
							r.AuthorizationDecisionRef = strings.Repeat("x", 2<<20)
							return client.Execute(t.Context(), r, time.Second)
						}
						// HTTP normalizes the owner code before orchestration sees it.
						reason := analysis.CSVRejection(r.RowOperation, 422, "DUPLICATE_DEFAULT")
						return orchestration.GatewayResponse{Status: 422, Problem: &orchestration.Problem{Status: 422, Code: reason.Error()}}, nil
					}
					if lost && (firstKey != r.IdempotencyKey || firstBody != string(r.Arguments)) {
						t.Fatal("proposal changed across retry")
					}
					if rejected && (firstKey == r.IdempotencyKey || store.head.Revision != 1) {
						t.Fatal("correction must keep owner revision and change key")
					}
					if r.RowOperation != orchestration.RowPropose || args["basis"].(map[string]any)["result"] != nil || args["analysisId"] != store.draft.Start.CSV.ModelID || args["batchId"] != store.draft.AnalysisID || args["practiceRef"] != practice || (reads != 2 && !rejected) || store.head.State != analysis.CSVUncertain {
						t.Fatal("proposal")
					}
					if lost && proposals == 1 {
						return orchestration.GatewayResponse{}, io.ErrUnexpectedEOF
					}
					return batchDecisionOwnerReply(map[string]any{"practiceRef": practice, "version": store.head.OwnerVersion + 1, "state": "VERIFYING", "next": recordedCSVStep()})
				case scopes[3]:
					if r.RowOperation == orchestration.RowReconcile {
						check("batchId", "analysisId", "commandKey", "operation", "requestHash", "practiceRef")
						if r.MaxResultBytes != 2<<20 {
							t.Error("wrong reconciliation result limit")
						}
						if args["requestHash"] != store.head.RequestHash || args["commandKey"] != store.head.CommandKey || args["operation"] != "PROPOSE" || args["practiceRef"] != practice {
							t.Fatal("wrong reconciliation")
						}
						if proposals == 0 { // the claim survived, the request never left
							raw, _ := json.Marshal(map[string]any{"status": "UNKNOWN", "requestHash": args["requestHash"]})
							return orchestration.GatewayResponse{Body: raw, Status: 200}, nil
						}
						raw, _ := json.Marshal(map[string]any{"status": "SUCCEEDED", "requestHash": args["requestHash"], "practiceRef": practice, "version": 2, "state": "VERIFYING"})
						return orchestration.GatewayResponse{Body: raw, Status: 200}, nil
					}
					if r.RowOperation == orchestration.RowRead {
						check("analysisId", "batchId", "practiceRef", "unitProfileRef", "contract", "view")
						if args["analysisId"] != store.draft.Start.CSV.ModelID || args["batchId"] != store.draft.AnalysisID || args["practiceRef"] != practice || args["contract"] != doc.Contract || args["view"] != "ROW_MODEL" || len(args["unitProfileRef"].(map[string]any)) != 4 || r.MaxResultBytes != 2<<20 || r.OperationClass != "READ" {
							t.Fatal("invalid CSV read")
						}
						modelReads++
						if attestation != nil {
							return batchDecisionOwnerReply(attestation)
						}
						return batchDecisionOwnerReply(map[string]any{"analysisId": store.draft.AnalysisID, "practiceRef": practice, "version": 2, "state": "VERIFYING", "next": recordedCSVStep()})
					}
					check("sourceId", "onboardingVersionId")
					if progress != nil {
						if args["sourceId"] != pin.SourceID || args["onboardingVersionId"] != practice {
							t.Fatal("wrong practice")
						}
						return batchDecisionOwnerReply(progress)
					}
					if args["sourceId"] != pin.SourceID || args["onboardingVersionId"] != practice {
						t.Fatal("recovery")
					}
					if scenario == "duplicate" {
						return batchDecisionOwnerReply(map[string]any{"visibilityUrl": "https://review.invalid/trusted-human/published-data/?practice=" + practice, "sourceId": pin.SourceID, "onboardingVersionId": practice, "practiceRef": practice, "version": 1, "lockVersion": 1, "revision": 0, "state": "DRAFT", "profileHash": pin.ProfileHash,
							"challengeStatus": "NONE", "terminal": true, "workflowState": "HELD", "reasonCode": "NONE", "allowedActions": []any{"NONE"}, "next": map[string]any{"contract": "ouf.next-step.v1", "action": "BLOCKED", "actor": "OPERATOR", "alternatives": []any{}, "reasonCode": "CSV_DUPLICATE", "userMessage": "I dati di questo file sono già pubblicati da una tua pratica precedente, che resta valida."}})
					}
					state := "DRAFT"
					if pinned {
						state = "PINNED"
					}
					return batchDecisionOwnerReply(map[string]any{"sourceId": pin.SourceID, "onboardingVersionId": practice, "version": 1, "lockVersion": 1, "revision": 0, "profileHash": pin.ProfileHash, "workflowState": "DRAFT", "state": state, "next": recordedCSVStep()})
				case "ouf.onboarding.row-model.pin.read":
					if typed && r.RowOperation == orchestration.RowPin {
						check("profileId", "profileVersion", "practiceRef", "analysisId", "batchId", "expectedRevision")
						if args["analysisId"] != typedModel || args["batchId"] != typedBatch || args["practiceRef"] != practice || args["expectedRevision"] != float64(1) {
							t.Fatal("unbound reader pin")
						}
					} else {
						check("profileId", "profileVersion")
					}
					if (lost || path) && creates != 2 || (!lost && !path) && creates != 1 || args["profileId"] != u.ProfileID || args["profileVersion"] != float64(u.Version) {
						t.Fatal("pin")
					}
					if pinned && r.RowOperation == orchestration.RowSource && sources == 0 {
						sources++
						return orchestration.GatewayResponse{}, io.ErrUnexpectedEOF
					}
					if r.RowOperation == orchestration.RowSource {
						if r.MaxResultBytes != 2<<20 || r.OperationClass != "READ" {
							t.Fatal("source budget")
						}
						sources++
						return orchestration.GatewayResponse{Body: source, Status: 200}, nil
					}
					if r.RowOperation != orchestration.RowPin {
						t.Fatal("unexpected pin operation")
					}
					if scenario == "access" && (progress["state"] == "APPROVED" || progress["state"] == "REJECTED" || progress["state"] == "VISIBLE") {
						return orchestration.GatewayResponse{Status: 409, Problem: &orchestration.Problem{Status: 409, Code: "ROW_STALE_VERSION"}}, nil
					}
					raw, _ := json.Marshal(pin)
					return orchestration.GatewayResponse{Body: raw, Status: 200}, nil
				case scopes[1]:
					check("view", "assetId", "unitRef", "profileId", "limit", "offset")
					if scenario == "page" && args["offset"] == float64(1) {
						return attemptledger.Response(503, "OWNER_REQUEST_FAILED", "120"), nil
					}
					return batchDecisionOwnerReply(preview.Page(int(args["offset"].(float64)), int(args["limit"].(float64))))
				}
				t.Fatal("unexpected dispatch", r.CapabilityID)
				return orchestration.GatewayResponse{}, analysis.ErrScope
			})
			service := &orchestration.Service{Auth: mandateTestAuth{csvAuth{}}, Admission: store, Gateway: gateway, RequireDelegation: true, FingerprintKey: make([]byte, 32)}
			if path {
				checkCSVPath(t, service, store, &pin, src.Projection.Header, preview, class, prop, scopes, scenario)
				return
			}
			coordinator := analysis.Coordinator{Service: service, Store: store, Manifest: snapshot}
			key := uuid.NewString()
			signedScopes := slices.Clone(scopes)
			slices.Sort(signedScopes)
			b := analysis.BatchStartBinding{Mode: analysis.BatchMode, TableDiscoveryVersion: 1, CommandKey: key, StartRef: key, Installation: "fixture", Workload: "mcp", Issuer: identity.Issuer, Audience: identity.Audience, Subject: identity.PrincipalID, Tenant: doc.Tenant, Client: identity.ServicePrincipalID, Scope: signedScopes, AssetID: unitAsset, UnitProfileRef: &u, ProfileID: u.ProfileID, SchemaHash: strings.TrimPrefix(u.SchemaHash, "sha256:")}
			b.TableMandate = true
			ctx := analysis.WithBatchMandateGateway(t.Context(), &mandateTestIssuer{})
			if typed {
				ctx = analysis.WithBatchMandateGateway(ctx, pathMandate{&mandateTestIssuer{}, store})
			}
			if scenario == "width" {
				// A self-consistent pin with the wrong width must fail before
				// requesting a source or storing any preview columns.
				pin.ColumnCount--
				pin.KeyDecisions = pin.KeyDecisions[:pin.ColumnCount]
				_, err := coordinator.StartBatch(ctx, identity, unitAsset, "", "", key, testMandateBinding("start-proof", b), &u, analysis.BatchDiscoveryContext{TableDiscoveryVersion: 1})
				if !errors.Is(err, analysis.ErrProfile) || sources != 0 || len(store.preview) != 0 || creates != 1 {
					t.Fatal("mismatched pin", err)
				}
				return
			}
			if scenario == "page" || scenario == "duplicate" {
				server, err := newWorkflowServer(mcp.NewServer(&mcp.Implementation{Name: "fixture", Version: "1"}, nil), snapshot, make([]byte, 32))
				if err != nil {
					t.Fatal(err)
				}
				server.summaryLimits.PreviewPageSize = 1
				cap, _ := analysis.Find(snapshot, "source.analysis.plan")
				registerAnalysisTool(server, cap, snapshot, service)
				call := context.WithValue(ctx, identityKey{}, requestIdentity{Identity: identity, BatchStartProof: testMandateBinding("start-proof", b)})
				raw, _ := json.Marshal(map[string]any{"assetId": unitAsset, "unitProfileRef": u, "mode": analysis.BatchMode, "commandKey": key, "tableDiscoveryVersion": 1})
				floor := time.Now().Add(120 * time.Second)
				result, err := server.tools[cap.ToolName].run(call, &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Arguments: raw}})
				if scenario == "duplicate" {
					// Stop at the opening. The same command is the way back.
					next, _ := result.Meta[batchNextMeta].(nextstep.Object)
					alts, _ := next["alternatives"].([]nextstep.Object)
					if err != nil || result.IsError || sources != 0 || creates != 1 || next["action"] != "BLOCKED" || next["reasonCode"] != "CSV_DUPLICATE" || !strings.HasSuffix(fmt.Sprint(next["userMessage"]), "https://review.invalid/trusted-human/published-data/?practice="+practice) || len(alts) != 1 {
						t.Fatalf("duplicate: %v, sources %d, creates %d, next %v", err, sources, creates, next)
					}
					if args, _ := alts[0]["arguments"].(nextstep.Object); alts[0]["tool"] != cap.ToolName || args["commandKey"] != key || !server.valid(cap.ToolName, args) {
						t.Fatal("way back", alts)
					}
					return
				}
				if err != nil || len(store.preview) != 1 || sources != 1 || creates != 1 {
					t.Fatalf("page setup: %v, pages %d, sources %d, creates %d, result %+v", err, len(store.preview), sources, creates, result)
				}
				checkAttemptWait(t, call, server, result.Meta[batchNextMeta], floor, cap.ToolName)
				return
			}
			if scenario == "matrix" {
				m8 := analysis.WithBatchMandateGateway(ctx, clockPrepare{&mandateTestIssuer{}})
				now := time.Now()
				_, err := coordinator.StartBatch(m8, identity, unitAsset, "", "", key, testMandateBinding("start-proof", b), &u, analysis.BatchDiscoveryContext{TableDiscoveryVersion: 1})
				var pause *analysis.CSVOpeningWait
				if !errors.As(err, &pause) || pause.Due().Before(now.Add(5*time.Second)) || creates != 0 {
					t.Errorf("M8 prepare: %v", err)
				}
			}
			t.Run("invalid-shape", func(t *testing.T) {
				rejectShape = true
				_, err := coordinator.StartBatch(ctx, identity, unitAsset, "", "", key, testMandateBinding("start-proof", b), &u, analysis.BatchDiscoveryContext{TableDiscoveryVersion: 1})
				if analysis.SafeError(err) != "CSV_REQUEST_SHAPE_REJECTED" {
					t.Errorf("shape became %v", analysis.SafeError(err))
				}
				rejectShape = false
				store.firstOpenKey = ""
				store.Ledger = attemptledger.Ledger{} // independent invalid-shape fixture
				if typed {
					store.batchSDKStore = &batchSDKStore{}
				}
			})
			var id string
			for round := range 2 {
				start, err := coordinator.StartBatch(ctx, identity, unitAsset, "", "", key, testMandateBinding("start-proof", b), &u, analysis.BatchDiscoveryContext{TableDiscoveryVersion: 1})
				if pinned && round == 0 {
					if err == nil || sources != 1 {
						t.Fatal("missing crash", err)
					}
					continue
				}
				if pinned && round == 1 {
					if err != nil || start.CSV == nil || start.CSV.PracticeVersion != 1 || creates != 1 || sources != 2 {
						t.Fatal("replay PINNED", err, creates, sources)
					}
					return
				}
				if lost && round == 0 {
					pause, ok := err.(*analysis.CSVOpeningWait)
					if !ok || !pause.Due().After(time.Now()) || creates != 1 {
						t.Fatal("lost create not paused", err)
					}
					// A restart cannot bypass the saved wait. After a day the
					// opening slows down without losing the original admission.
					savedOpen := store.Attempt(store.firstOpenID)
					if !savedOpen.Observation.Due.Equal(pause.Due()) {
						t.Fatal("missing recorded wait")
					}
					_, early := coordinator.StartBatch(ctx, identity, unitAsset, "", "", key, testMandateBinding("start-proof", b), &u, analysis.BatchDiscoveryContext{TableDiscoveryVersion: 1})
					if saved, ok := early.(*analysis.CSVOpeningWait); !ok || !saved.Due().Equal(pause.Due()) || creates != 1 {
						t.Fatal("lost persisted clock", early, creates)
					}
					savedOpen.Observation.At = time.Now().Add(-25 * time.Hour)
					before := time.Now()
					_, delayed := coordinator.StartBatch(ctx, identity, unitAsset, "", "", key, testMandateBinding("start-proof", b), &u, analysis.BatchDiscoveryContext{TableDiscoveryVersion: 1})
					if slow, ok := delayed.(*analysis.CSVOpeningWait); !ok || slow.Due().Before(before.Add(orchestration.SlowRetry)) || creates != 1 {
						t.Fatal("lost slow wait", delayed, creates)
					}
					savedOpen.Observation.Due = time.Time{}
					// Reopen the prior admission as UNKNOWN after the saved wait.
					start, err = coordinator.StartBatch(ctx, identity, unitAsset, "", "", key, testMandateBinding("start-proof", b), &u, analysis.BatchDiscoveryContext{TableDiscoveryVersion: 1})
				}
				if err != nil || start.CSV == nil || start.CSV.PracticeVersion != 1 || start.CSV.Pin.PracticeRef != practice || sources != 1 || round > 0 && id != start.CSV.ModelID {
					t.Fatal(round, lost, err, creates)
				}
				if len(store.preview) != len(pin.KeyDecisions) || !slices.Equal(start.CSV.Pin.KeyDecisions, pin.KeyDecisions) {
					t.Fatal("lost verified key decisions")
				}
				for _, col := range store.preview {
					if col.KeyEvidence != nil || col.InvalidCount != nil {
						t.Fatal("counts from historical preview")
					}
				}
				id = start.CSV.ModelID
				if typed {
					if start.CSV.ReaderRevision == nil || *start.CSV.ReaderRevision != 1 || id != typedModel || len(start.CSV.ReaderProofs) == 0 || start.ReaderOpening || !start.Seeded {
						t.Fatal("lost typed opening")
					}
					continue
				}
				if round == 0 {
					continue
				}
				// These saved practices predate public schema pages. Only the
				// historical contract carries counts and node counterexamples.
				historical := scenario == "historical"
				if historical || scenario == "node" {

					var prior map[string]any
					if err := json.Unmarshal(model.Source, &prior); err != nil {
						t.Fatal(err)
					}
					prior["unitProfileRef"], prior["sourceId"] = u, pin.SourceID
					frozen, err := json.Marshal(prior)
					if err != nil {
						t.Fatal(err)
					}
					pin = analysis.CSVPin{Tenant: doc.Tenant, SourceID: pin.SourceID, PracticeRef: practice, AssetID: unitAsset, Unit: u, ProfileHash: onboarding.Hash(prior), FileHash: src.Observed.FileHash, Contracts: pin.Contracts, Catalog: doc.Catalog, Generation: "generation", Version: 1, State: "ACTIVE", EligibleFrom: pin.EligibleFrom, Classifications: []json.RawMessage{}, Points: []json.RawMessage{}, SharedLists: []json.RawMessage{}}
					start.CSV = &analysis.CSVBinding{Pin: pin, ModelID: id, Source: frozen, PracticeVersion: 1}
					if err := start.CSV.Validate(doc.Tenant, start.Profile); err != nil {
						t.Fatal("historical binding", err)
					}
					store.start = start
				}
				store.draft = analysis.TableDraft{AnalysisID: start.ID, Start: start, Phase: "DRAFT", Revision: 1, CatalogHash: strings.TrimPrefix(pin.Catalog.Hash, "sha256:"), RowClass: analysis.TableRowClass{ClassRef: class.SemanticID, Candidates: []analysis.TableClassCandidate{{ClassRef: class.SemanticID, Publication: &class}}}}
				for n, name := range src.Projection.Header {
					disp := analysis.TableDisposition{Kind: "OPEN"}
					if n == 0 {
						disp = fixtureCSVProperty(name, &prop, nil)
					}
					store.items = append(store.items, analysis.TableReviewItem{Ordinal: n, Name: name, Disposition: disp})
				}
				cmd := analysis.CSVCommand{Action: "PROPOSE", AnalysisID: start.ID, ExpectedRevision: 1, CommandKey: uuid.NewString(), Reading: analysis.CSVReading{Grain: doc.Plan.Grain, Key: src.Projection.Header[:1], Reason: "unique"}}
				bound := analysis.WithBatchMandateGateway(ctx, csvMandate{&mandateTestIssuer{}, start.Mandate.BoundView()})
				if normal {
					_, err := coordinator.CSVStep(bound, identity, start, &cmd)
					var ask *analysis.CSVKeyPropertyError
					if !errors.As(err, &ask) || ask.RowKey == nil || ask.RowKey.Question == nil || ask.RowKey.Question.Decision != "COMPLETE_UNIQUE" || proposals != 0 || store.head != nil {
						t.Fatal("missing confirmation for public key", err)
					}
				}
				cmd.CommandKey = cmd.KeyConfirmation(cmd.Reading.Key)
				if excluded {
					store.draft.ReviewID = uuid.NewString()
					item := &store.items[1]
					item.Search.PublishedSearch = true
					item.Disposition = analysis.TableDisposition{Kind: "EXCLUDE", Reason: "Codice interno, non pubblicato"}
					first, err := coordinator.CSVStep(bound, identity, start, &cmd)
					if err != nil || first.Revision != 1 || first.State != "VERIFYING" || proposals != 1 {
						t.Fatal(err, first.State)
					}
					reads = 0
					cmd.CommandKey = uuid.NewString()
					first.State = "CHANGES_REQUESTED"
					first.Feedback = []analysis.CSVFeedback{{Section: "FIELD", Target: item.Name, Comment: "Usare come chiave."}}
					store.head = &first
					cmd.ExpectedRevision = store.draft.Revision
					cmd.Reading.Key = []string{item.Name}
					cmd.CommandKey = cmd.KeyConfirmation(cmd.Reading.Key)
					cmd.Reading.Answer = "Distinguo le righe senza pubblicare il codice."
					if scenario == "excluded-wide" {
						cmd.Reading.Fields = map[string]analysis.CSVField{}
						for _, col := range store.items {
							cmd.Reading.Fields[col.Name] = analysis.CSVField{Reason: strings.Repeat("&", 240)}
						}
					}
					s, _, _, _ := csvSearchFixture(t)
					bound = context.WithValue(bound, identityKey{}, requestIdentity{Identity: identity})
					if scenario == "excluded" {
						testCSVKeyOffers(t, s, bound, coordinator, identity, store, cmd)
					}
					result := s.csvStation(bound, coordinator, identity, start, &cmd, nil)
					step := result.Meta[batchNextMeta].(nextstep.Object)
					opts, _ := step["alternatives"].([]nextstep.Object)
					if len(opts) < 2 || !strings.Contains(step["userMessage"].(string), "senza pubblicarla") {
						t.Fatal(step)
					}
					args := opts[0]["arguments"].(nextstep.Object)
					search := opts[1]["arguments"].(nextstep.Object)
					if !s.valid("source.analysis.decide", search) || search["decisions"].([]nextstep.Object)[0]["ordinal"] != item.Ordinal {
						t.Fatal(search)
					}
					if scenario == "excluded-wide" {
						if args["rowAction"] != manifest.CSVProposeLocal || args["csvPlan"] != nil {
							t.Fatal(step)
						}
						args["csvPlan"] = cmd.Reading
					} else if args["csvPlan"] == nil {
						t.Fatal(step)
					}
					raw, _ := json.Marshal(args)
					var input nextstep.Object
					if json.Unmarshal(raw, &input) != nil || !s.valid("source.analysis.decide", input) {
						t.Fatal(args)
					}
					got := s.decideAnalysisBatch(bound, coordinator, identity, input, raw)
					if got.IsError || store.head.Revision != 2 || proposals != 2 || store.head.State != "VERIFYING" {
						t.Fatal(got.StructuredContent, store.head.State)
					}
					if !strings.Contains(string(store.head.Basis), `"previousBasisHash":"`+first.BasisHash+`"`) {
						t.Fatal("lost original revision")
					}
					var model analysis.RowModel
					if json.Unmarshal(store.head.Basis, &model) != nil || item.Disposition.Kind != "EXCLUDE" || len(model.Plan.Leaves) != len(store.items) {
						t.Fatal("lost exclusion")
					}
					leaf := model.Plan.Leaves[1]
					if leaf.Field != item.Name || leaf.Target["role"] != "LOCAL_KEY" || leaf.DataAccessLabel != "RESTRICTED" || !strings.Contains(leaf.Reason, item.Disposition.Reason) {
						t.Fatal(leaf)
					}
					prev := *store.head
					prev.State, prev.Feedback = "CHANGES_REQUESTED", first.Feedback
					if scenario == "excluded" {
						store.head = &prev
						cmd.CommandKey, cmd.ExpectedRevision = uuid.NewString(), store.draft.Revision
						t.Run("previous-local", func(t *testing.T) {
							testCSVKeyOffers(t, s, bound, coordinator, identity, store, cmd)
						})
					}
					t.Setenv(manifest.CSVMissingTermsSetting, "true")
					var reading analysis.CSVReading
					encoded, _ := json.Marshal(input["csvPlan"])
					if err := json.Unmarshal(encoded, &reading); err != nil {
						t.Fatal(err)
					}
					reading.Fields = map[string]analysis.CSVField{item.Name: {Target: json.RawMessage(`{"node":"record","role":"LOCAL_KEY","direction":"FORWARD"}`)}}
					prev.Reading = &reading
					if got := store.draft.WithCSVReviewCorrection(store.items, prev); got.CSVPlan != nil || len(got.CSVReviewColumns) != 1 {
						t.Error("unchanged excluded local key treated as corrected")
					}
					return
				}
				if scenario == "wide-local" {
					testWideLocal(t, bound, identity, store, coordinator, cmd)
					return
				}
				if scenario == "node" {
					type obj = map[string]any

					store.draft.ReviewID = uuid.NewString()
					term := prop
					term.SemanticID, term.RevisionID = "urn:fixture:prisma:codice", uuid.NewString()
					fit := &analysis.TableCandidate{TermRef: term.SemanticID, SubjectRef: class.SemanticID, Path: []string{term.SemanticID}, Origin: analysis.TableCandidateRef{TermRef: term.RevisionID},
						TableAssessment: analysis.TableAssessment{Verdict: "FIT", AssessRef: "urn:assessment:2", BindingHash: strings.Repeat("a", 64), ExpiresAt: time.Now().Add(time.Hour)}}
					store.items[1].Disposition = fixtureCSVProperty(store.items[1].Name, &term, fit)
					fit.AssessmentBinding = analysis.TableAssessmentBinding{ProfileDigest: strings.TrimPrefix(pin.ProfileHash, "sha256:"), CatalogHash: store.draft.CatalogHash, RowClassRef: class.SemanticID, AuthorizationGeneration: start.Mandate.Generation}
					fit.Transform.ID = "IDENTITY"
					cmd.Reading.Nodes = json.RawMessage(`[{"id":"ente","parent":"record","portion":"","reason":"Ente","evidenceRefs":["file"],"path":[{"propertyIri":"urn:prop:ente","classIri":"urn:class:Ente","direction":"FORWARD","key":["lista"],"optionalKey":true}]}]`)
					cmd.Reading.Fields = map[string]analysis.CSVField{"lista": {Node: "ente"}}
					h, err := analysis.BuildCSV(store.draft, store.items, cmd.Reading, nil)
					if err != nil {
						t.Fatal(err)
					}
					h.State, h.Delivery, h.Started, h.CommandKey, h.Attempts, h.Dispatches = "VERIFYING", analysis.CSVReceived, time.Now(), cmd.CommandKey, 3, 1
					store.head = &h
					store.draft.Revision++
					var basis obj
					json.Unmarshal(h.Basis, &basis)
					rule := obj{"code": "NODE_KEY_REPEATED", "owner": "SEMANTIC", "phase": "VALUES", "fields": []string{}, "severity": "ERROR", "status": "FAIL", "counterexample": "NODE_1_STEP_1 COLUMNS [2]"}
					basis["result"] = obj{"status": "BLOCKED", "binding": obj{"profileHash": pin.ProfileHash, "planHash": "sha256:" + analysis.Digest(basis["plan"]), "basisHash": h.BasisHash}, "rules": []obj{rule}}
					attestation = obj{"state": "BLOCKED", "version": 3, "analysisId": start.ID, "practiceRef": practice, "verifiedCatalog": pin.Catalog, "verifiedReceiptRef": uuid.NewString(), "evidenceVerified": true, "next": obj{"contract": "ouf.next-step.v1", "action": "DONE"}, "model": basis}
					server, err := newWorkflowServer(mcp.NewServer(&mcp.Implementation{Name: "fixture", Version: "1"}, nil), snapshot, make([]byte, 32))
					if err != nil {
						t.Fatal(err)
					}
					cap, _ := analysis.Find(snapshot, "source.analysis.decide")
					registerAnalysisTool(server, cap, snapshot, service)
					read, _ := analysis.Find(snapshot, "source.analysis.read")
					registerAnalysisTool(server, read, snapshot, service)
					engine := server.engine(bound)
					var selected analysis.CSVCommand
					for _, want := range []int{3, 2} {
						got, err := coordinator.CSVStep(bound, identity, start, nil)
						if err != nil || got.State != "BLOCKED" || got.Attempts != 3 || got.Dispatches != 1 || proposals != 0 || modelReads != 1 {
							t.Fatal("blocked", err, got.State)
						}
						_, next := engine.CSVNext(start.ID, pin, got, got.Deadline(start))
						wire, _ := json.Marshal(next)
						var decoded obj
						if json.Unmarshal(wire, &decoded) != nil || nextContract(t).Validate(decoded) != nil || strings.Contains(string(wire), "COLUMNS") || strings.Contains(string(wire), "observed") {
							t.Fatal("invalid or private next")
						}
						options, _ := next["alternatives"].([]obj)
						if next["action"] != "BLOCKED" || next["reasonCode"] != "NODE_KEY_REPEATED" || len(options) != want || !strings.Contains(next["userMessage"].(string), "stesso oggetto") {
							t.Fatal("personal choice", next)
						}
						if want == 3 {
							testRepeatedPages(t, bound, server, start, got)
						}
						for _, option := range options {
							a := option["arguments"].(obj)
							if a["expectedRevision"] != store.draft.Revision || a["commandKey"] == cmd.CommandKey {
								t.Fatal("wrong correction binding")
							}
							if a["csvPlan"] == nil {
								changes := a["decisions"].([]obj)
								if a["batchId"] != store.draft.ReviewID || len(changes) != 1 || changes[0]["ordinal"] != 1 || changes[0]["action"] != "EXCLUDE" || changes[0]["reason"] == "" {
									t.Fatal("missing exclusion")
								}
								continue
							}
							var reading analysis.CSVReading
							raw, _ := json.Marshal(a["csvPlan"])
							if json.Unmarshal(raw, &reading) != nil {
								t.Fatal("reading")
							}
							corrected, err := analysis.BuildCSV(store.draft, store.items, reading, &got)
							if err != nil || corrected.Revision != 2 || strings.Contains(string(reading.Nodes), `"key":["lista"]`) {
								t.Fatal("correction", err)
							}
							if want == 2 {
								if reading.Fields["lista"].Node != "ente" || !strings.Contains(string(reading.Nodes), `"optionalKey":false`) {
									t.Fatal("wrong node")
								}
								raw, _ := json.Marshal(a)
								if json.Unmarshal(raw, &selected) != nil {
									t.Fatal("command")
								}
							}
						}
						raw, _ := json.Marshal(store.head)
						store.head = new(analysis.CSVRevision)
						if json.Unmarshal(raw, store.head) != nil {
							t.Fatal("restart")
						}
						fit.SubjectRef = "urn:other"
						progress = obj{"sourceId": pin.SourceID, "onboardingVersionId": practice, "version": 3, "lockVersion": 3, "revision": 1, "basisHash": h.BasisHash, "profileHash": pin.ProfileHash, "state": "BLOCKED", "receiptRef": got.Receipt, "next": attestation["next"]}
					}
					store.crashAt = analysis.CSVPrepared
					if _, err := coordinator.CSVStep(bound, identity, start, &selected); !errors.Is(err, context.Canceled) || store.head.Revision != 2 || store.head.CommandKey != selected.CommandKey || store.head.Attempts != 0 || store.head.Dispatches != 0 || proposals != 0 {
						t.Fatal("only the chosen correction may start a proposal", err)
					}
					return
				}
				if scenario == "matrix" {
					testInteractivePreflight(t, bound, identity, *service, snapshot, store)
					t.Run("success", func(t *testing.T) {
						testAdoptionFence(t, bound, identity, *service, snapshot, store.draft, false, "", false)
					})
					pg, sum := csvFenceStore(t, bound, snapshot)
					for _, tc := range attemptledger.Cases {
						t.Run(tc.Code+tc.After, func(t *testing.T) {
							failure = attemptledger.Response(tc.Status, tc.Code, tc.After)
							testAdoptionFence(t, bound, identity, *service, snapshot, store.draft, tc.Uncertain, tc.Code, tc.Wait)
							t.Run("Postgres", func(t *testing.T) {
								testPostgresFence(t, bound, identity, *service, snapshot, pg, sum, store.draft, store.preview, tc.Uncertain)
							})
							if tc.Status != 403 && tc.Status != 409 {
								store.head = nil
								cmd.CommandKey = uuid.NewString()
								cmd.ExpectedRevision = store.draft.Revision
								if store.draft.ConfirmedKey == nil {
									cmd.CommandKey = cmd.KeyConfirmation(cmd.Reading.Key)
								}
								calls := proposals
								rev, err := coordinator.CSVStep(bound, identity, start, &cmd)
								// On a CSV dispatch every owner 5xx waits for reconciliation,
								// including an unusable Retry-After or an untrusted code.
								wait := tc.Wait || tc.Status >= 500 && tc.Status < 600
								if proposals != calls+1 || rev.Due.After(time.Now()) != wait || (err == nil) != wait || (rev.Delivery == analysis.DeliveryUncertain) != tc.Uncertain {
									t.Fatalf("proposal: %s %s %v %v", rev.State, rev.Delivery, rev.Due, err)
								}
								if tc.Status == 503 && tc.After == "" {
									t.Run("slow reconciliation", func(t *testing.T) {
										synctest.Test(t, func(t *testing.T) {
											store.head.Revision = 2
											store.head.Due = time.Time{}
											store.head.Started = time.Now().Add(-48 * time.Hour)
											slow := *service
											calls := 0
											slow.Gateway = worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
												if r.RowOperation == orchestration.RowReconcile {
													calls++
													time.Sleep(2500 * time.Millisecond)
													return batchDecisionOwnerReply(map[string]any{"status": "UNKNOWN", "requestHash": store.head.RequestHash})
												}
												if r.RowOperation == orchestration.RowPropose {
													if calls != 1 || r.IdempotencyKey != store.head.CommandKey {
														t.Fatal("proposal changed or skipped receipt")
													}
													return orchestration.GatewayResponse{Status: 503, Problem: &orchestration.Problem{Status: 503}}, nil
												}
												return service.Gateway.Execute(bound, r, time.Second)
											})
											resume := coordinator
											resume.Service = &slow
											held, e := resume.CSVStep(bound, identity, start, nil)
											if e != nil || calls != 1 || held.State == "HELD" || held.Due.Before(time.Now()) {
												t.Fatalf("calls=%d state=%s reasons=%v err=%v", calls, held.State, held.Reasons, e)
											}
										})
									})
								}
								return
							}
							want := analysis.ErrConflict
							if tc.Status == 403 {
								want = analysis.ErrScope
							}
							server, err := newWorkflowServer(nil, snapshot, make([]byte, 32))
							if err != nil {
								t.Fatal(err)
							}
							cap, _ := analysis.Find(snapshot, "source.analysis.read")
							var schema jsonschema.Schema
							if err = json.Unmarshal(cap.InputSchema, &schema); err != nil {
								t.Fatal(err)
							}
							input, err := schema.Resolve(nil)
							if err != nil {
								t.Fatal(err)
							}
							server.tools[cap.ToolName] = registeredTool{capability: cap, input: input}
							for _, crash := range []bool{false, true} {
								store.head = nil
								cmd.CommandKey = uuid.NewString()
								cmd.ExpectedRevision = store.draft.Revision
								if store.draft.ConfirmedKey == nil {
									cmd.CommandKey = cmd.KeyConfirmation(cmd.Reading.Key)
								}
								store.dropRefusal = crash
								calls := proposals
								rev, err := coordinator.CSVStep(bound, identity, start, &cmd)
								if crash {
									if err != context.Canceled {
										t.Fatal("missed crash", err)
									}
									store.head.Due = time.Time{}
									rev, err = coordinator.CSVStep(bound, identity, start, nil)
								}
								_, savedErr := coordinator.CSVStep(bound, identity, start, &cmd)
								if !errors.Is(savedErr, want) {
									t.Errorf("saved proposal: %v", savedErr)
								}
								result := server.tableMCPError(bound, start.ID, err)
								wire, _ := json.Marshal(result)
								if !strings.Contains(string(wire), want.Error()) || strings.Contains(string(wire), "source.analysis.read") != (want == analysis.ErrConflict) {
									t.Errorf("continuation: %.500s", wire)
								}
								if !errors.Is(err, want) || analysis.SafeError(err) != want.Error() || proposals != calls+1 || len(rev.Reasons) != 1 || rev.Reasons[0] != want.Error() {
									t.Errorf("proposal crash=%t: %v %v", crash, err, rev.Reasons)
								}
							}
						})
					}
					return
				}
				if scenario == "postgres" {
					pg, sum := csvFenceStore(t, ctx, snapshot)
					service.Admission = pg
					var clock time.Time
					if err = pg.Pool().QueryRow(ctx, "select clock_timestamp()").Scan(&clock); err != nil {
						t.Fatal(err)
					}
					if left := clock.Truncate(time.Minute).Add(time.Minute).Sub(clock); left < 5*time.Second {
						time.Sleep(left + 100*time.Millisecond)
					}
					args, _ := json.Marshal(map[string]any{"profileId": u.ProfileID, "profileVersion": u.Version})
					// Our own checks are not repeated questions of the agent: only
					// the calls of the whole window stop them.
					for range orchestration.DefaultAdmissionCallsPerMinute {
						res, e := service.Call(bound, orchestration.Invocation{Identity: identity, CapabilityID: "ouf.onboarding.row-model.pin.read", AuthorizationCapabilityID: scopes[1], Owner: "onboarding", OperationClass: "READ", GatewayBindingRef: "capability://ouf.onboarding.row-model.pin.read", RowOperation: orchestration.RowPin, ServerCheck: true, ManifestChecksum: sum, Arguments: args, IdempotencyKey: uuid.NewString(), CorrelationID: uuid.NewString(), Window: time.Minute, RetryThreshold: 3, Timeout: 3 * time.Second, Maximum: orchestration.Cost{ToolCalls: 1, DistinctObjects: 1, ResultBytes: 65536}})
						if e != nil || res.Problem != nil {
							t.Fatal("precharge", e)
						}
					}
				}
				if normal || historical {
					rejectShape = true
					if refused, e := coordinator.CSVStep(bound, identity, start, &cmd); e != nil || refused.Delivery != analysis.DeliveryRefused || proposals != 0 {
						t.Fatal("publication shape", e)
					}
					cmd.CommandKey = uuid.NewString()
					cmd.ExpectedRevision = store.draft.Revision
					rejectShape = false
					store.pinWait = time.Now().Add(time.Minute)
				}
				if scenario == "prepared" {
					store.crashAt = analysis.CSVPrepared
				}
				if scenario == "claimed" {
					store.crashAt = analysis.CSVUncertain
				}
				store.deniedProposal = scenario == "window"
				store.dropRefusal = scenario == "refused-after-crash"
				initialPins := store.pinReads
				rev, e := coordinator.CSVStep(bound, identity, start, &cmd)
				if scenario == "access" {
					if e != nil || rev.State != "VERIFYING" || proposals != 1 {
						t.Fatal("proposal", e)
					}
					store.head.State, store.head.Receipt, store.head.OwnerVersion = "IN_REVIEW", uuid.NewString(), 4
					type obj = map[string]any
					var basis obj
					if json.Unmarshal(rev.Basis, &basis) != nil {
						t.Fatal("fixture")
					}
					basis["revision"] = 2
					plan := basis["plan"].(obj)
					leaf := plan["leaves"].([]any)[0].(obj)
					leaf["dataAccessLabel"], leaf["accessReason"] = "OPEN", "Apertura esplicita in THS."
					hash := onboarding.Hash(basis)
					progress = obj{"sourceId": pin.SourceID, "onboardingVersionId": practice, "version": 5, "lockVersion": 5, "revision": 2, "basisHash": hash, "profileHash": pin.ProfileHash, "state": "VERIFYING", "next": obj{"contract": "ouf.next-step.v1", "action": "DONE"}, "accessRevision": obj{"originRevision": 1, "originBasisHash": rev.BasisHash, "openOrdinals": []int{0}}}
					origin := *store.head
					pending, err := coordinator.CSVStep(bound, identity, start, nil)
					if err != nil || pending.Revision != 2 || pending.Receipt != "" || pending.Attempts != rev.Attempts || pending.Due.IsZero() || modelReads != 0 {
						t.Fatal("THS wait", err)
					}
					early, err := coordinator.CSVStep(bound, identity, start, nil)
					if err != nil || early.Serial != pending.Serial {
						t.Fatal("early retry", err)
					}
					raw, _ := json.Marshal(pending)
					store.head = new(analysis.CSVRevision)
					if json.Unmarshal(raw, store.head) != nil {
						t.Fatal("restart")
					}
					store.head.Due = time.Time{}
					progress["state"], progress["version"], progress["lockVersion"], progress["receiptRef"] = "IN_REVIEW", 7, 7, uuid.NewString()
					attestation = obj{"state": "PASS", "version": 7, "analysisId": start.ID, "practiceRef": practice, "verifiedCatalog": pin.Catalog, "verifiedReceiptRef": uuid.NewString(), "evidenceVerified": true, "next": recordedCSVStep(), "model": onboarding.Model(basis, pin.ProfileHash, "PASS")}
					if _, err = coordinator.CSVStep(bound, identity, start, nil); err == nil || store.head.State != "VERIFYING" {
						t.Fatal("wrong receipt accepted")
					}
					attestation["verifiedReceiptRef"] = progress["receiptRef"]
					done, err := coordinator.CSVStep(bound, identity, start, nil)
					if err != nil || done.State != "IN_REVIEW" || done.Receipt != progress["receiptRef"] || done.CommandKey != rev.CommandKey || done.RequestHash != rev.RequestHash || done.Attempts != rev.Attempts || !done.Started.Equal(rev.Started) || modelReads != 2 || proposals != 1 {
						t.Fatal("review after restart", err, done.State, modelReads, proposals)
					}
					for _, state := range []string{"VERIFYING", "VERIFIED", "IN_REVIEW", "EXPIRED", "CHANGES_REQUESTED", "REJECTED", "APPROVED", "STALE", "BLOCKED", "EXECUTION_BLOCKED", "HELD", "CANDIDATE_FROZEN", "RESERVED", "PUBLISHED", "INSTALLED", "AUTHORIZED", "OUTCOME_READY", "VISIBLE"} {
						t.Run(state, func(t *testing.T) {
							savedDraft, savedPin := store.draft, pin
							defer func() { store.draft, pin = savedDraft, savedPin }()
							restart := func(head analysis.CSVRevision) analysis.CSVRevision {
								t.Helper()
								body, _ := json.Marshal(head)
								store.head = new(analysis.CSVRevision)
								if json.Unmarshal(body, store.head) != nil {
									t.Fatal("restart")
								}
								store.head.Due = time.Time{}
								c := analysis.Coordinator{Service: service, Store: store, Manifest: snapshot}
								got, e := c.CSVStep(bound, identity, store.draft.Start, nil)
								wantAttempts := head.Attempts
								if state == "HELD" {
									wantAttempts++
								}
								if e != nil || proposals != 1 || got.RequestHash != origin.RequestHash || got.Attempts != wantAttempts || got.Revision != 2 {
									t.Fatal("resume", e, got.State)
								}
								return got
							}
							base := pending
							originalProgress := progress
							progress = make(obj)
							for k, v := range originalProgress {
								progress[k] = v
							}
							defer func() { progress = originalProgress }()
							progress["state"] = state
							want := state
							before := modelReads
							switch state {
							case "VERIFYING":
								progress["version"], progress["lockVersion"] = 5, 5
								delete(progress, "receiptRef")
							case "STALE":
								base = origin
								delete(progress, "receiptRef")
								pin.Version++
								pin.Generation = "urn:ouf:catalog:new"
								pin.Catalog.Hash = "sha256:" + strings.Repeat("c", 64)
							case "VERIFIED":
								want = "PASS"
							case "EXPIRED":
								want = "IN_REVIEW"
								progress["state"], progress["challengeStatus"], progress["challengeExpired"], progress["challengeRenewable"], progress["expiresAt"] = want, "EXPIRED", true, true, time.Now().Add(-time.Hour)
							case "CHANGES_REQUESTED":
								progress["reviewFeedback"] = []analysis.CSVFeedback{{Section: "FIELD", Target: src.Projection.Header[0], Reason: "CHANGES_REQUESTED"}}
							case "BLOCKED":
								old := attestation["model"]
								defer func() { attestation["model"], attestation["state"] = old, "PASS"; delete(attestation, "failedRules") }()
								attestation["state"] = "BLOCKED"
								attestation["model"] = onboarding.Model(basis, pin.ProfileHash, "BLOCKED")
								attestation["failedRules"] = []orchestration.FailedRule{{Code: "CSV_MAPPING", Ordinals: []int{0}}}
							case "EXECUTION_BLOCKED":
								progress["state"] = "BLOCKED"
							case "VISIBLE":
								progress["publicationRef"], progress["canonicalType"] = uuid.NewString()+":1:sha256:"+strings.Repeat("e", 64), "MOD"
							}
							got := restart(base)
							if got.State != want || store.head.State != want || got.ChallengeRenewable != (state == "EXPIRED") {
								t.Fatal("checkpoint", got.State)
							}
							if state == "STALE" {
								if got.PreviousPin == nil || store.draft.Phase != "ROW_CLASSES" || store.draft.Start.CSV.Pin.Generation != "urn:ouf:catalog:new" {
									t.Fatal("lost successor")
								}
								bad := got
								bad.RequestHash = "other"
								if origin.CanAdvance(bad) {
									t.Fatal("changed command")
								}
								// CSVSnapshot becomes readable after the successor draft is rebuilt.
								store.draft.Phase = "DRAFT"
								again := restart(*store.head)
								if again.State != "STALE" || again.PreviousPin == nil || again.PreviousPin.Generation != savedPin.Generation || again.ReplacementPin != nil ||
									again.Serial != got.Serial || again.Dispatches != got.Dispatches || !again.Started.Equal(got.Started) || modelReads != before ||
									store.draft.Start.CSV.Pin.Generation != "urn:ouf:catalog:new" || store.draft.Phase != "DRAFT" {
									t.Fatal("lost stale checkpoint or replayed replacement")
								}
								return
							}
							if state == "REJECTED" && modelReads != before {
								t.Fatal("model closed")
							}
							if again := restart(*store.head); again.State != want || again.Receipt != got.Receipt {
								t.Fatal("lost on restart")
							}
						})
					}
					continue
				}
				checkPins := func() {
					t.Helper()
					if reads := store.pinReads - initialPins; reads > 1 {
						t.Fatal("duplicate pin read during a single step", reads)
					}
					initialPins = store.pinReads
				}
				checkPins()
				if scenario == "uncertain-iam" {
					if e != nil || rev.State != analysis.CSVUncertain {
						t.Fatal("expected lost dispatch", e)
					}
					store.head.Due = time.Time{}
					rev, e = coordinator.CSVStep(bound, identity, start, nil)
					if e != nil || rev.State != analysis.CSVUncertain || !rev.EarlierUnknown || rev.Due.Before(time.Now().Add(59*time.Second)) || store.Attempt(store.proposalID).AttemptState != "FAILED" {
						t.Fatal("lost earlier uncertainty at issuer", e)
					}
					store.head.Due = time.Time{}
					rev, e = coordinator.CSVStep(bound, identity, start, nil)
					if !errors.Is(e, analysis.ErrCSVShape) || rev.Delivery != analysis.DeliveryUncertain || rev.Admit(uuid.NewString(), "correction") == nil {
						t.Fatal("new key after unknown", e, rev.Delivery)
					}
					return
				}
				if scenario == "iam" {
					if e != nil || rev.State != analysis.CSVPrepared || proposals != 0 || rev.Due.Before(time.Now().Add(59*time.Second)) || rev.EarlierUnknown {
						t.Fatal("unsent proposal", e, rev.State)
					}
					store.head.Due = time.Time{}
					rev, e = coordinator.CSVStep(bound, identity, start, nil)
					checkPins()
				}
				if scenario == "refused-after-crash" {
					if e != context.Canceled || proposals != 1 || store.Attempt(store.proposalID).Observation.Code != "CSV_REQUEST_SHAPE_REJECTED" || !store.head.DispatchOpen {
						t.Fatal("crash after recorded refusal", e)
					}
					store.head.Due = time.Time{}
					restarted := analysis.Coordinator{Service: service, Store: store, Manifest: snapshot}
					rev, e = restarted.CSVStep(bound, identity, start, nil)
					checkPins()
					if e != nil || proposals != 1 {
						t.Fatal("refusal replay", e, proposals)
					}
				}
				if scenario == "prepared" || scenario == "claimed" {
					if e != context.Canceled || proposals != 0 || store.head == nil {
						t.Fatal("checkpoint crash", e)
					}
				} else if e != nil {
					t.Fatal("propose", e)
				}
				if historical || scenario == "postgres" || normal || scenario == "window" {
					if rev.State != analysis.CSVPrepared || rev.Due.Before(store.pinWait) || rev.Due.IsZero() || proposals != 0 || len(rev.Verified) != 2 {
						t.Fatal("admission", rev.State, e)
					}
					store.pinWait = time.Time{}
					store.deniedProposal = false
				}
				if rejected {
					if rev.State != analysis.CSVRefused || rev.Delivery != analysis.DeliveryRefused {
						t.Fatal("refusal", rev.State)
					}
					cmd.CommandKey = uuid.NewString()
					cmd.ExpectedRevision = store.draft.Revision
					cmd.Reading.Reason = "corrected"
					rev, e = coordinator.CSVStep(bound, identity, start, &cmd)
				} else {
					if lost && (rev.State != analysis.CSVUncertain || rev.Due.IsZero()) {
						t.Fatal(rev.State)
					}
					raw, _ := json.Marshal(store.head)
					var saved analysis.CSVRevision
					if json.Unmarshal(raw, &saved) != nil {
						t.Fatal("restart")
					}
					if scenario == "postgres" {
						time.Sleep(time.Until(saved.Due) + 100*time.Millisecond)
					} else {
						saved.Due = time.Time{}
					}
					store.head = &saved
					restarted := analysis.Coordinator{Service: service, Store: store, Manifest: snapshot}
					if scenario == "prepared" {
						reader := &pausedMandate{csvMandate: csvMandate{&mandateTestIssuer{}, start.Mandate.BoundView()}}
						paused := analysis.WithBatchMandateGateway(ctx, reader)
						waited, err := restarted.CSVStep(paused, identity, start, nil)
						if err != nil || proposals != 0 || waited.State != analysis.CSVPrepared || store.head.Attempts != 1 || store.head.Due.Before(time.Now().Add(59*time.Second)) {
							t.Fatal("mandate wait", err)
						}
						early, err := restarted.CSVStep(paused, identity, start, nil)
						if err != nil || reader.calls != 1 || early.Serial != waited.Serial || !early.Due.Equal(waited.Due) {
							t.Fatal("early mandate read", reader.calls, err)
						}
						store.head.Due = time.Time{}
						later, err := restarted.CSVStep(paused, identity, start, nil)
						if err != nil || reader.calls != 2 || later.Attempts != 2 || later.Due.Before(time.Now().Add(119*time.Second)) || proposals != 0 {
							t.Fatal("lost longer mandate wait", err)
						}
						store.head.Due = time.Time{}
					}
					rev, e = restarted.CSVStep(bound, identity, start, nil)
				}
				checkPins()
				want := 1
				if lost || rejected {
					want = 2
				}
				if e != nil || rev.State != "VERIFYING" || rev.Delivery != analysis.CSVReceived || proposals != want {
					t.Fatal("recovery", e, rev.State, proposals)
				}
				if _, e = coordinator.CSVStep(bound, identity, start, &cmd); e != nil || proposals != want {
					t.Fatal("duplicate proposal", e)
				}
				if !normal && !lost && !historical {
					continue
				}
				attempts := rev.Attempts
				progress = map[string]any{"sourceId": pin.SourceID, "onboardingVersionId": practice, "version": rev.OwnerVersion, "lockVersion": rev.OwnerVersion, "revision": rev.Revision, "basisHash": rev.BasisHash, "profileHash": pin.ProfileHash, "state": "VERIFYING", "next": recordedCSVStep()}
				store.pinWait = time.Now().Add(time.Minute)
				rev, e = coordinator.CSVStep(bound, identity, start, nil)
				if e != nil || rev.State != "VERIFYING" || store.head.Due.Before(store.pinWait) || store.head.Attempts != attempts+1 || modelReads != 0 {
					t.Fatal("admission window not checkpointed", e)
				}
				rev, e = coordinator.CSVStep(bound, identity, start, nil)
				if e != nil || rev.Attempts != attempts+1 || modelReads != 0 {
					t.Fatal("repeated pause", e)
				}
				store.pinWait = time.Time{}
				store.head.Due = time.Now().Add(-time.Second)
				if !historical {
					progress["state"], progress["version"], progress["lockVersion"], progress["receiptRef"] = "VERIFIED", 3, 3, uuid.NewString()
					var verifiedBasis map[string]any
					if err := json.Unmarshal(rev.Basis, &verifiedBasis); err != nil {
						t.Fatal(err)
					}
					attestation = map[string]any{"state": "PASS", "version": 3, "analysisId": start.ID, "practiceRef": practice, "verifiedCatalog": pin.Catalog, "verifiedReceiptRef": progress["receiptRef"], "evidenceVerified": true, "next": recordedCSVStep(), "model": onboarding.Model(verifiedBasis, pin.ProfileHash, "PASS")}
				}
				rev, e = coordinator.CSVStep(bound, identity, start, nil)
				if e != nil || historical && (rev.State != "VERIFYING" || rev.Due.IsZero()) || !historical && (rev.State != "PASS" || rev.Receipt != progress["receiptRef"]) || modelReads != 1 || proposals != want {
					t.Fatal("read after proposal", e, rev.State, modelReads)
				}
				if scenario == "discovery" {
					checkCSVDiscoveryWait(t, service, store, identity)
					return
				}
				// Close chat with the last verified head and open a fresh coordinator.
				store.head.State = "IN_REVIEW"
				store.head.Due = time.Time{}
				if historical {
					store.head.Receipt = uuid.NewString()
				}
				progress = map[string]any{"sourceId": pin.SourceID, "onboardingVersionId": practice, "version": 5, "lockVersion": 5, "revision": rev.Revision, "basisHash": rev.BasisHash, "receiptRef": store.head.Receipt, "profileHash": pin.ProfileHash, "state": "APPROVED", "next": map[string]string{"contract": "ouf.next-step.v1", "action": "DONE"}}
				resume := func() analysis.CSVRevision {
					t.Helper()
					var saved analysis.CSVRevision
					raw, _ := json.Marshal(store.head)
					if json.Unmarshal(raw, &saved) != nil {
						t.Fatal("checkpoint")
					}
					store.head = &saved
					fresh := analysis.Coordinator{Service: service, Store: store, Manifest: snapshot}
					got, err := fresh.CSVStep(bound, identity, start, nil)
					if err != nil {
						t.Fatal(err)
					}
					return got
				}
				if lost {
					progress["state"] = "STALE"
					delete(progress, "receiptRef")
					pin.Version++
					pin.Generation = "urn:ouf:catalog:next"
					pin.Catalog.PublicationSetID = uuid.NewString()
					pin.Catalog.Hash = "sha256:" + strings.Repeat("c", 64)
					if got := resume(); got.State != "STALE" || store.draft.Start.CSV.Pin.Catalog != pin.Catalog || store.draft.Phase != "ROW_CLASSES" {
						t.Fatal("new catalog not installed", got.State)
					}
					continue
				}
				if got := resume(); got.State != "APPROVED" {
					t.Fatal("approval")
				}
				if got := resume(); got.Due.IsZero() || got.Attempts != rev.Attempts {
					t.Fatal("lost pause")
				}
				progress["state"] = "VISIBLE"
				progress["version"] = 8
				progress["lockVersion"] = 8
				progress["publicationRef"] = uuid.NewString() + ":1:sha256:" + strings.Repeat("e", 64)
				progress["canonicalType"] = "MOD"
				if got := resume(); got.State != "APPROVED" {
					t.Fatal("early poll")
				}
				store.head.Due = time.Now().Add(-time.Second)
				if got := resume(); got.State != "VISIBLE" || got.PublicationRef != progress["publicationRef"] {
					t.Fatal("resume")
				}
				t.Run("visibility-without-mandate", func(t *testing.T) {
					saved, draft := store.head, store.draft
					defer func() { store.head, store.draft = saved, draft }()
					call := analysis.WithBatchMandateGateway(ctx, &pausedMandate{})
					state := coordinator.CSVMissing(call, identity, pin.PracticeRef, pin.SourceID, saved.PublicationRef, saved.CanonicalType, false)
					if state.Step != analysis.CSVMissingWait || state.AnalysisID == "" || store.head != saved {
						t.Errorf("a finished load waits for a mandate: %v", state.Step)
					}
				})
				t.Run("PublishedDataPostgres", func(t *testing.T) {
					checkPublishedDataPostgres(t, bound, identity, *service, snapshot, store)
				})
				t.Run("ComparisonPostgres", func(t *testing.T) {
					t.Setenv(manifest.CSVVersionSetting, "true")
					checkComparisonPostgres(t, bound, identity, *service, store)
				})
				for _, mode := range []string{"comparison", "comparison-fast", "comparison-service", "comparison-ended", "comparison-unknown", "next-only"} {
					t.Run(mode, func(t *testing.T) {
						saved, gateway, ledger, draft, pin := *store.head, service.Gateway, store.Ledger, store.draft, store.start.CSV.Pin
						defer func() {
							store.head, service.Gateway, store.Ledger, store.draft, store.start.CSV.Pin = &saved, gateway, ledger, draft, pin
						}()
						store.Ledger = attemptledger.Ledger{}
						t.Setenv(manifest.CSVVersionSetting, strconv.FormatBool(mode != "next-only"))
						checkCSVChat(t, service, store, identity, mode)
					})
				}

			}
		})
	}
}

type clockPrepare struct{ *mandateTestIssuer }

func (clockPrepare) Prepare(context.Context, string) (analysis.BatchMandateView, error) {
	return analysis.BatchMandateView{}, &analysis.BatchMandateError{Decision: orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Mandate, Result: orchestration.Result{Observation: orchestration.ObserveOwner(attemptledger.Response(503, "ANALYSIS_CLOCK_UNVERIFIED", ""), nil, time.Now())}})}
}

type adoptionFixture struct {
	analysis.TableAssessmentStore
	attemptledger.Ledger
	draft      analysis.TableDraft
	pending    string
	origin     analysis.TableCandidateRef
	lease      time.Time
	receiptDue time.Time
	crash      bool
}

func (f *adoptionFixture) ReadOwnerObservation(context.Context, orchestration.Identity, string) (orchestration.OwnerObservation, error) {
	return orchestration.OwnerObservation{Due: f.receiptDue}, nil
}

func (f *adoptionFixture) ReadTableAdoptionCandidate(context.Context, analysis.Scope, string, string, string) (analysis.TableDraft, int, analysis.TableCandidate, error) {
	d := f.draft
	c := analysis.TableCandidate{Origin: f.origin, TableAssessment: analysis.TableAssessment{Verdict: "FIT", AssessRef: "urn:assess:1", ExpiresAt: time.Now().Add(time.Hour)}, AssessmentBinding: analysis.TableAssessmentBinding{ProfileDigest: strings.TrimPrefix(d.Start.CSV.Pin.ProfileHash, "sha256:"), CatalogHash: d.CatalogHash, RowClassRef: d.RowClass.ClassRef, AuthorizationGeneration: d.Start.Mandate.Generation}}
	return d, 0, c, nil
}
func (f *adoptionFixture) BeginTableAdoption(_ context.Context, _ analysis.TableDraft, binding string, until time.Time) (string, bool, error) {
	prior := f.pending
	f.lease = until
	if prior != "" && prior != binding {
		return "", false, analysis.ErrConflict
	}
	f.pending = binding
	return uuid.NewString(), prior != "", nil
}
func (f *adoptionFixture) FinishTableAdoption(context.Context, string, string) error {
	if f.crash {
		return context.Canceled
	}
	f.pending = ""
	return nil
}
func testAdoptionFence(t *testing.T, ctx context.Context, i orchestration.Identity, service orchestration.Service, snapshot *manifest.Snapshot, d analysis.TableDraft, uncertain bool, code string, wait bool) {
	f := &adoptionFixture{draft: d, crash: !uncertain && code != ""}
	if code == "" {
		f.origin = analysis.TableCandidateRef{RequestID: uuid.NewString(), CandidateID: uuid.NewString()}
	}
	service.Admission = f
	calls, reads := 0, 0
	var attempt uuid.UUID
	gateway := service.Gateway
	service.Gateway = worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		switch r.CapabilityID {
		case "ouf.semantic.discovery.adopt":
			attempt = uuid.MustParse(r.AttemptID)
			calls++
			if code == "" {
				return batchDecisionOwnerReply(map[string]any{"status": "DRAFT", "revisionId": uuid.NewString(), "assessRef": "urn:assess:1", "targetOrdinal": 0, "requestId": f.origin.RequestID, "candidateId": f.origin.CandidateID, "rowVersion": 1})
			}
		case "ouf.semantic.proposal.read":
			reads++
		}
		return gateway.Execute(ctx, r, time.Second)
	})
	ctx = context.WithValue(ctx, identityKey{}, requestIdentity{Identity: i})
	args := map[string]any{"analysisId": d.AnalysisID, "commandKey": uuid.NewString(), "assessRef": "urn:assess:1"}
	for n := range 2 {
		server, err := newWorkflowServer(nil, snapshot, make([]byte, 32))
		if err != nil {
			t.Fatal(err)
		}
		cap, _ := analysis.Find(snapshot, "semantic.discovery.adopt")
		var schema jsonschema.Schema
		if err := json.Unmarshal(cap.InputSchema, &schema); err != nil {
			t.Fatal(err)
		}
		input, err := schema.Resolve(nil)
		if err != nil {
			t.Fatal(err)
		}
		server.tools[cap.ToolName] = registeredTool{capability: cap, input: input}
		result := server.adoptTableAssessment(ctx, &service, args)
		if code == "" {
			body, _ := result.StructuredContent.(map[string]any)
			if result.IsError || body["status"] != "DRAFT" || result.Meta[batchNextMeta] == nil || f.pending != "" || calls != 1 || reads != 0 || f.Attempt(attempt).AttemptState != "SUCCEEDED" {
				t.Fatal("lost verified outcome")
			}
			return
		}
		if n == 0 {
			if wait {
				floor := time.Now()
				if uncertain {
					floor = f.lease
				}
				checkAttemptWait(t, ctx, server, result.Meta[batchNextMeta], floor, "semantic.discovery.adopt")
			} else {
				want := code
				if uncertain {
					want = analysis.ErrTableAdoptionReceiptRequired.Error()
				}
				wire, _ := json.Marshal(result)
				if !result.IsError || !strings.Contains(string(wire), want) || strings.Contains(string(wire), "ouf.wait") {
					t.Errorf("missing diagnosis %s: %.240s", want, wire)
				}
			}
		}
		f.crash = false
		if calls == 1 {
			row := f.Attempt(attempt)
			want := "FAILED"
			if uncertain {
				want = []string{"RUNNING", "UNKNOWN"}[n]
			}
			if row.AttemptState != want {
				t.Errorf("ledger: %s", row.AttemptState)
			}
			if uncertain {
				row.AttemptState = "UNKNOWN"
			} else if code == "RATE_LIMITED" {
				// The draft lease outlives Retry-After. A lookup can walk
				// past this slot but must neither send nor retain the lock.
				row.Observation.Due = time.Now().Add(-time.Second)
			}
		}
		raw, _ := json.Marshal(result)
		if calls != 1 || reads != 0 || (f.pending != "") != (n == 0 || uncertain) || code == "SERVICE_CREDENTIAL_REJECTED" && !strings.Contains(string(raw), code) {
			t.Errorf("restart %d: calls %d reads %d bound %t result %.300s", n, calls, reads, f.pending != "", raw)
		}
	}
}

func checkAttemptWait(t *testing.T, ctx context.Context, server *workflowServer, value any, floor time.Time, tool string) {
	t.Helper()
	next, _ := value.(map[string]any)
	args, _ := next["arguments"].(map[string]any)
	token, _ := args["waitRef"].(string)
	ref, err := server.waits.signer.Open(token, waitBinding(ctx))
	due, parseErr := time.Parse(time.RFC3339Nano, ref.NotBefore)
	if next["tool"] != "ouf.wait" || err != nil || parseErr != nil || ref.Read != tool || due.Before(floor) || ref.Reason == "" {
		t.Errorf("continuation %v %v, due %v want >= %v (%v)", next["action"], next["tool"], due, floor, err)
	}
}

type preflightStore struct {
	*csvStore
	analysis.TableAssessmentStore
	window time.Time
}

func (f *preflightStore) ReadTableAssessmentTarget(_ context.Context, _ analysis.Scope, _ string, in *analysis.TableAssessInput) (analysis.TableDraft, analysis.TableWorkItem, analysis.TableWorkOption, error) {
	if in.Target.Ordinal == 999 {
		return f.draft, analysis.TableWorkItem{}, analysis.TableWorkOption{}, analysis.ErrInvalid
	}
	in.Target.SubjectRef = f.draft.RowClass.ClassRef
	return f.draft, analysis.TableWorkItem{}, analysis.TableWorkOption{}, nil
}
func (f *preflightStore) ReadTableAdoptionCandidate(ctx context.Context, s analysis.Scope, sum, id, ref string) (analysis.TableDraft, int, analysis.TableCandidate, error) {
	return (&adoptionFixture{draft: f.draft}).ReadTableAdoptionCandidate(ctx, s, sum, id, ref)
}
func (f *preflightStore) BeginTableAdoption(context.Context, analysis.TableDraft, string, time.Time) (string, bool, error) {
	return uuid.NewString(), false, nil
}
func (f *preflightStore) FinishTableAdoption(context.Context, string, string) error { return nil }
func (f *preflightStore) Reserve(ctx context.Context, in orchestration.AdmissionRequest) (orchestration.AdmissionDecision, error) {
	if !f.window.IsZero() && in.CapabilityID == "ouf.semantic.discovery.adopt" {
		return orchestration.AdmissionDecision{}, orchestration.NewWindowBudgetError(orchestration.ErrToolSelectionStall, "TOOL_SELECTION_STALL", "EQUIVALENT_ATTEMPTS", time.Now(), f.window)
	}
	return f.csvStore.Reserve(ctx, in)
}

type thsReviewStore struct {
	*csvStore
	analysis.TableMappingStore
	window   time.Time
	selector string
	saved    orchestration.OwnerObservation
}

func (s *thsReviewStore) Reserve(ctx context.Context, in orchestration.AdmissionRequest) (orchestration.AdmissionDecision, error) {
	if !s.window.IsZero() {
		return orchestration.AdmissionDecision{}, orchestration.NewWindowBudgetError(orchestration.ErrToolSelectionStall, "TOOL_SELECTION_STALL", "EQUIVALENT_ATTEMPTS", time.Now(), s.window)
	}
	return s.csvStore.Reserve(ctx, in)
}

func (s *thsReviewStore) Reconcile(ctx context.Context, id uuid.UUID, cost orchestration.Cost, outcome orchestration.AttemptOutcome) error {
	if err := s.csvStore.Reconcile(ctx, id, cost, outcome); err != nil {
		return err
	}
	s.selector, s.saved = outcome.ObservationSelector, outcome.Observation()
	return nil
}

func (s *thsReviewStore) ReadOwnerObservation(_ context.Context, _ orchestration.Identity, selector string) (orchestration.OwnerObservation, error) {
	if selector != "" && selector == s.selector {
		return s.saved, nil
	}
	return orchestration.OwnerObservation{}, nil
}

func (s thsReviewStore) ReadTableDraft(context.Context, analysis.Scope, string, string, string, int, int, int64) (analysis.TableDraft, error) {
	return s.draft, nil
}
func (s thsReviewStore) TableConfirmationItems(context.Context, analysis.Scope, string, string, int64) (analysis.TableDraft, []analysis.TableReviewItem, error) {
	return s.draft, s.items, nil
}

func testRepeatedPages(t *testing.T, ctx context.Context, s *workflowServer, start analysis.BatchStart, rev analysis.CSVRevision) {
	type obj = map[string]any
	const tool = "source.analysis.read"
	contract := nextContract(t)
	// Use the widest positive int for all five positions as an upper bound.
	rev.Repeated = []analysis.CSVNodeKey{{Node: math.MaxInt, Step: math.MaxInt, Columns: []int{math.MaxInt, math.MaxInt - 1, math.MaxInt - 2}}}
	input := obj{"analysisId": start.ID, "view": "ROW_MODEL"}
	original := *rev.NodeChoices
	for mask := 7; mask >= 0; mask-- {
		c := original
		if mask&1 == 0 {
			c.Separate = nil
		}
		if mask&2 == 0 {
			c.Property = nil
		}
		if mask&4 == 0 {
			c.Exclude = nil
		}
		rev.NodeChoices = &c
		page := func() obj {
			raw := s.csvPage(ctx, start, rev, input)
			delete(raw.Meta, batchResultMeta)
			result := s.finalizeBatch(tool, s.decorateResult(ctx, s.tools[tool], input, raw, true))
			body := assertBatchWire(t, contract, result)
			next := body["next"].(obj)
			msg, _ := next["userMessage"].(string)
			if result.IsError || next["reasonCode"] != analysis.CSVNodeKeyRepeated || !strings.Contains(msg, "stesso oggetto") || !strings.Contains(msg, strconv.Itoa(math.MaxInt-2)) {
				t.Fatalf("choices %d lost diagnosis: %v", mask, body["code"])
			}
			return next
		}
		full := page()
		labels := full["alternatives"].([]any)
		if len(labels) != max(1, bits.OnesCount(uint(mask))) {
			t.Fatalf("choices %d: unexpected alternative count %d", mask, len(labels))
		}
		if mask&3 == 0 {
			continue
		}
		enlarge := func(plan *analysis.CSVReading) *analysis.CSVReading {
			if plan == nil {
				return nil
			}
			large := *plan
			large.Grain = strings.Repeat("<", 2048) // JSON escaping alone exceeds 8192 bytes.
			return &large
		}
		c.Separate, c.Property = enlarge(c.Separate), enlarge(c.Property)
		compact := page()
		options := compact["alternatives"].([]any)
		if compact["userMessage"] != full["userMessage"] || len(options) != len(labels) {
			t.Fatalf("choices %d changed on overflow", mask)
		}
		for i, raw := range options {
			label, option := labels[i].(obj), raw.(obj)
			if label["action"] != "CALL_TOOL" || option["action"] != "WAIT_FOR_HUMAN" || option["userMessage"] != label["userMessage"] || option["arguments"] != nil || option["tool"] != nil {
				t.Fatalf("choices %d: missing or partial alternative %d", mask, i)
			}
		}
	}
}

func testReviewWaits(t *testing.T, ctx context.Context, i orchestration.Identity, service orchestration.Service, snapshot *manifest.Snapshot, fixture *csvStore) {
	fixtureGateway := service.Gateway
	store := *fixture
	service.Admission = &store
	server, err := newWorkflowServer(mcp.NewServer(&mcp.Implementation{Name: "fixture", Version: "1"}, nil), snapshot, make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	server.analysisService = &service
	const prepare = "source.onboarding.review.prepare"
	for _, name := range []string{"source.analysis.read", prepare} {
		cap, _ := analysis.Find(snapshot, name)
		registerGovernedTool(server, cap, snapshot, &service)
	}
	t.Run("draft-reason", func(t *testing.T) {
		d := store.draft
		d.Phase, d.Start.Mandate.State = "BLOCKED", "EXPIRED"
		for _, code := range []string{analysis.TableBatchDisabled, "OWNER_REQUEST_FAILED"} {
			d.Reason = code
			if next := server.tableNext(ctx, d); next["reasonCode"] != code {
				t.Error(next)
			}
		}
	})
	for _, state := range []string{"PASS", "IN_REVIEW"} {
		t.Run(state, func(t *testing.T) {
			store.Ledger = attemptledger.Ledger{}
			store.head = &analysis.CSVRevision{State: state, Started: time.Now(), Revision: 1, OwnerVersion: 3, ChallengeRenewable: true, Delivery: analysis.CSVReceived}
			reads, sends := 0, 0
			service.Gateway = worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
				switch r.CapabilityID {
				case "ouf.managed-source.onboarding.read":
					reads++
					return attemptledger.Response(503, "OWNER_REQUEST_FAILED", "90"), nil
				case "ouf.managed-source.onboarding.review.prepare":
					sends++
					return batchDecisionOwnerReply(map[string]any{})
				}
				return fixtureGateway.Execute(ctx, r, time.Second)
			})
			next := server.engine(ctx).CSVReview(store.start.ID, store.start.CSV.Pin, 3, 0)
			raw, _ := json.Marshal(next["arguments"])
			floor := time.Now().Add(90 * time.Second)
			for range 2 {
				res, err := server.tools[prepare].run(ctx, &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Arguments: raw}})
				if err != nil || res == nil {
					t.Fatal(err)
				}
				checkAttemptWait(t, ctx, server, res.Meta[batchNextMeta], floor, "source.analysis.read")
				if reads != 1 || sends != 0 || store.head.Due.Before(floor) {
					t.Errorf("reads %d sends %d due %v result %v", reads, sends, store.head.Due, res.StructuredContent)
				}
			}
		})
	}
	i.Scopes = append(slices.Clone(i.Scopes), "ouf.source.analysis.table-review.read", "ouf.source.analysis.table-review.patch", "ouf.source.analysis.table-review.submit", "ouf.source.analysis.table-review.confirm", "ouf.semantic.search")
	t.Setenv(analysis.TableCatalogSetting, store.draft.CatalogHash)
	for _, scenario := range []string{"patch", "submit", "confirm", "denied", "availability", "read", "submit-timeout", "confirm-timeout", "submit-window", "confirm-window", "confirm-400"} {
		t.Run(scenario, func(t *testing.T) {
			action, failure, _ := strings.Cut(scenario, "-")
			store.Ledger = attemptledger.Ledger{}
			review := &thsReviewStore{csvStore: &store}
			service.Admission = review
			d := &store.draft
			d.Start.CSV = nil
			d.Phase, d.SemanticPrepared, d.SemanticBatchID, d.MappingHash = "SUBMITTED", true, uuid.NewString(), "mapping"
			reads := 0
			service.Gateway = worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
				reads++
				if failure == "400" {
					if r.CapabilityID != "ouf.semantic.consultation.read" || r.CSVPublication {
						t.Fatalf("expected historical semantic.get, got %s CSV=%t", r.CapabilityID, r.CSVPublication)
					}
					return attemptledger.Response(http.StatusBadRequest, "OWNER_REQUEST_FAILED", ""), nil
				}
				if failure == "timeout" {
					return orchestration.GatewayResponse{}, context.DeadlineExceeded
				}
				return attemptledger.Response(503, "OWNER_REQUEST_FAILED", "60"), nil
			})
			call := ctx
			cmd := analysis.TableCommand{Key: uuid.NewString(), Revision: d.Revision}
			path, method := "/"+action, http.MethodPost
			d.Reason = ""
			switch action {
			case "read":
				path, method = "", http.MethodGet
			case "availability":
				path, d.Reason = "/submit", analysis.TableBatchDisabled
			case "patch", "denied":
				path = "/patch"
				cmd.Changes = []analysis.TableChange{{Action: "REOPEN", Ordinal: new(int)}}
				if action == "patch" {
					call = analysis.WithBatchMandateGateway(ctx, &pausedMandate{})
				} else {
					call = analysis.WithBatchMandateGateway(ctx, &mandateTestIssuer{})
				}
			case "confirm":
				cmd.MappingHash = d.MappingHash
			}
			raw, _ := json.Marshal(cmd)
			url := TableReviewOwnerPath + uuid.NewString() + path
			seconds := 60
			if failure == "timeout" {
				seconds = orchestration.PollIntervalSeconds
			}
			floor := time.Now().Add(time.Duration(seconds) * time.Second)
			if failure == "window" {
				review.window = floor
			}
			request := func() time.Time {
				t.Helper()
				req := httptest.NewRequestWithContext(call, method, url, strings.NewReader(string(raw)))
				rec := httptest.NewRecorder()
				started := time.Now()
				server.tableReviewHTTP(rec, req, requestIdentity{Identity: i})
				var body struct {
					Code      string
					Retryable bool
					NotBefore string
				}
				if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
					t.Fatal(err)
				}
				if failure == "400" {
					if reads != 1 || rec.Code != http.StatusConflict || body.Code != "ANALYSIS_CAPABILITY_INACTIVE" || body.Retryable || rec.Header().Get("Retry-After") != "" {
						t.Error(reads, rec.Code, rec.Body)
					}
					return time.Time{}
				}
				if action == "denied" {
					if rec.Code != 403 || body.Retryable || rec.Header().Get("Retry-After") != "" {
						t.Error(rec.Code, rec.Body)
					}
					return time.Time{}
				}
				delay, _ := strconv.Atoi(rec.Header().Get("Retry-After"))
				due, _ := time.Parse(time.RFC3339Nano, body.NotBefore)
				retry := time.Duration(delay) * time.Second
				if rec.Code != 503 || !body.Retryable || due.Before(floor) || delay < 1 || retry < time.Until(due) || retry > due.Sub(started)+time.Second {
					t.Error(rec.Code, rec.Body, delay)
				}
				return due
			}
			first := request()
			if failure == "window" {
				if reads != 0 || !first.Equal(review.window) {
					t.Errorf("reads %d due %v window %v", reads, first, review.window)
				}
			} else if action != "patch" && action != "denied" && failure != "400" {
				if second := request(); reads != 1 || !second.Equal(first) || !first.Equal(review.saved.Due) {
					t.Errorf("reads %d due %v then %v saved %v", reads, first, second, review.saved.Due)
				}
			}
		})
	}
}

func testInteractivePreflight(t *testing.T, ctx context.Context, i orchestration.Identity, service orchestration.Service, snapshot *manifest.Snapshot, store *csvStore) {
	t.Helper()
	ctx = context.WithValue(ctx, identityKey{}, requestIdentity{Identity: i})
	t.Run("review", func(t *testing.T) { testReviewWaits(t, ctx, i, service, snapshot, store) })
	server, err := newWorkflowServer(mcp.NewServer(&mcp.Implementation{Name: "fixture", Version: "1"}, nil), snapshot, make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	cap, _ := analysis.Find(snapshot, "semantic.discovery.assess")
	registerTableAssess(server, cap, snapshot, &service)
	t.Run("assessment-path", func(t *testing.T) {
		prior := service.Admission
		defer func() { service.Admission = prior }()
		service.Admission = &preflightStore{csvStore: store}
		checkAssessmentPathCorrection(t, ctx, server, store.draft.AnalysisID)
	})
	adopt, _ := analysis.Find(snapshot, "semantic.discovery.adopt")
	var schema jsonschema.Schema
	if err = json.Unmarshal(adopt.InputSchema, &schema); err != nil {
		t.Fatal(err)
	}
	input, err := schema.Resolve(nil)
	if err != nil {
		t.Fatal(err)
	}
	server.tools[adopt.ToolName] = registeredTool{capability: adopt, input: input}
	read, _ := analysis.Find(snapshot, "source.analysis.read")
	registerAnalysisTool(server, read, snapshot, &service)
	t.Run("inventory-mandate-wait", func(t *testing.T) {
		server.analysisService = &service
		defer func() { server.analysisService = nil }()
		preview, _ := analysis.Find(snapshot, "source.file.preview")
		var schema jsonschema.Schema
		if err := json.Unmarshal(preview.InputSchema, &schema); err != nil {
			t.Fatal(err)
		}
		input, err := schema.Resolve(nil)
		if err != nil {
			t.Fatal(err)
		}
		server.tools[preview.ToolName] = registeredTool{capability: preview, input: input}
		t.Run("projection255l", func(t *testing.T) {
			type obj = nextstep.Object
			p := store.start.Profile
			item := obj{"assetId": p.AssetID, "profileId": p.ProfileID, "sourceId": store.start.CSV.Pin.SourceID}
			page := obj{"items": []any{item}, "hasMore": true, "nextAfterAssetId": p.AssetID}
			checkProjection255(t, server.engine(ctx), page, func(obs obj, wait bool) obj {
				next := server.csvResume(ctx, obj{"view": "ASSETS"}, obs, nil)
				if next["action"] != "CALL_TOOL" || next["tool"] != preview.ToolName {
					t.Fatalf("inventory: %v", next)
				}
				return next
			})
		})
		call := analysis.WithBatchMandateGateway(ctx, &pausedMandate{})
		floor := time.Now().Add(time.Minute)
		item := map[string]any{"assetId": store.start.Profile.AssetID}
		next := server.csvResume(call, map[string]any{"view": "ASSETS"}, map[string]any{"items": []any{item}, "hasMore": false}, nil)
		checkAttemptWait(t, call, server, next, floor, preview.ToolName)
		if item["analysisId"] != nil {
			t.Fatal("unverified analysis exposed")
		}
	})
	t.Run("mandate-before-proposal", func(t *testing.T) {
		call := analysis.WithBatchMandateGateway(ctx, &pausedMandate{})
		floor := time.Now().Add(time.Minute)
		c := analysis.Coordinator{Service: &service, Store: store, Manifest: snapshot}
		checkProjection255(t, server.engine(call), nextstep.Object{"analysisId": store.draft.Start.ID, "view": "ROW_MODEL", "offset": 0}, func(input nextstep.Object, wait bool) nextstep.Object {
			result := server.csvStation(call, c, i, store.draft.Start, nil, input)
			checkAttemptWait(t, call, server, result.Meta[batchNextMeta], floor, read.ToolName)
			return result.Meta[batchNextMeta].(nextstep.Object)
		})
	})
	gateway := service.Gateway
	for _, saved := range []bool{false, true} {
		t.Run(map[bool]string{true: "saved-receipt", false: "live-receipt"}[saved], func(t *testing.T) {
			f := &adoptionFixture{draft: store.draft}
			service.Admission = f
			calls, reads := 0, 0
			var attempt uuid.UUID
			service.Gateway = worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
				switch r.CapabilityID {
				case "ouf.semantic.discovery.adopt":
					calls++
					attempt = uuid.MustParse(r.AttemptID)
					return attemptledger.Response(503, "OWNER_REQUEST_FAILED", "20"), nil
				case "ouf.semantic.proposal.read":
					reads++
					return attemptledger.Response(503, "OWNER_REQUEST_FAILED", "120"), nil
				}
				return gateway.Execute(ctx, r, time.Second)
			})
			args := map[string]any{"analysisId": store.draft.AnalysisID, "commandKey": uuid.NewString(), "assessRef": "urn:assess:1"}
			first := server.adoptTableAssessment(ctx, &service, args)
			checkAttemptWait(t, ctx, server, first.Meta[batchNextMeta], f.lease, adopt.ToolName)
			row := f.Attempt(attempt)
			row.AttemptState = "UNKNOWN"
			row.Observation.Due = time.Now().Add(-time.Second)
			f.lease = row.Observation.Due
			floor := time.Now().Add(120 * time.Second)
			if saved {
				f.receiptDue = time.Now().Add(time.Second)
			}
			result := server.adoptTableAssessment(ctx, &service, args)
			if saved {
				floor = f.lease
			}
			checkAttemptWait(t, ctx, server, result.Meta[batchNextMeta], floor, adopt.ToolName)
			if calls != 1 || reads != map[bool]int{true: 0, false: 1}[saved] || f.pending == "" {
				t.Fatalf("adopt %d receipt %d bound %t", calls, reads, f.pending != "")
			}
		})
	}
	for _, mode := range []string{"pin", "mandate", "window"} {
		t.Run(mode, func(t *testing.T) {
			call := ctx
			floor := time.Now().Add(time.Minute)
			if mode == "mandate" {
				call = analysis.WithBatchMandateGateway(ctx, &pausedMandate{})
			}
			f := &preflightStore{csvStore: store}
			if mode == "window" {
				f.window = floor
			}
			service.Admission = f
			service.Gateway = worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
				if mode == "pin" && r.CapabilityID == "ouf.onboarding.row-model.pin.read" {
					return attemptledger.Response(503, "OWNER_REQUEST_FAILED", "60"), nil
				}
				return gateway.Execute(call, r, time.Second)
			})
			id := store.draft.AnalysisID
			args := map[string]any{"analysisId": id, "commandKey": uuid.NewString(), "assessRef": "urn:assess:1"}
			result := server.adoptTableAssessment(call, &service, args)
			checkAttemptWait(t, call, server, result.Meta[batchNextMeta], floor, adopt.ToolName)
			if mode == "window" {
				return
			}
			raw, _ := json.Marshal(analysis.TableAssessInput{AnalysisID: id, ExpectedRevision: 1, Target: analysis.TableTarget{TargetRef: strings.Repeat("a", 64)}})
			result, err := server.tools[cap.ToolName].run(call, &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Arguments: raw}})
			if err != nil {
				t.Fatal(err)
			}
			checkAttemptWait(t, call, server, result.Meta[batchNextMeta], floor, cap.ToolName)
		})
	}
}
