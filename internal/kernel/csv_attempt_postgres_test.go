package kernel

import (
	"context"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/adapter/postgres"
	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

// Interrupt only the final fenced write. All claims, observations, draft
// reads and recovery after lease expiry pass through the PostgreSQL store.
type interruptedAdoption struct{ *postgres.Store }

func (*interruptedAdoption) FinishTableAdoption(context.Context, string, string) error {
	return context.Canceled
}

// Migrate and install the manifest once for the matrix. Each case still
// creates its own subject, mandate, draft and attempt.
func csvFenceStore(t *testing.T, ctx context.Context, snapshot *manifest.Snapshot) (*postgres.Store, string) {
	t.Helper()
	dsn := os.Getenv("MCP_TEST_DATABASE_URL")
	if dsn == "" {
		return nil, ""
	}
	pg, err := postgres.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pg.Close)
	if err := postgres.Migrate(ctx, pg.Pool()); err != nil {
		t.Fatal(err)
	}
	sum, err := snapshot.Checksum()
	if err != nil {
		t.Fatal(err)
	}
	payload, err := snapshot.CanonicalPayload()
	if err != nil {
		t.Fatal(err)
	}
	if err := pg.EnsureManifest(ctx, sum, snapshot.Version, "mcp-manifest-v1", payload); err != nil {
		t.Fatal(err)
	}
	return pg, sum
}

func checkComparisonPostgres(t *testing.T, ctx context.Context, i orchestration.Identity, service orchestration.Service, fixture *csvStore) {
	snapshot, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	pg, sum := csvFenceStore(t, ctx, snapshot)
	i, id, _ := seedCSVPractice(t, ctx, i, pg, sum, fixture.draft, fixture.preview)
	start, err := pg.ReadBatchStart(ctx, analysis.IdentityScope(i), id, sum)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = pg.Pool().Exec(ctx, "update ouf_mcp.analysis_table_draft set phase='DRAFT',pending=0,due_at=null,row_class=$2 where analysis_id=$1", id, fixture.draft.RowClass); err != nil {
		t.Fatal(err)
	}
	head := *fixture.head
	head.CommandKey, head.Started, head.OwnerVersion, head.State, head.PublicationRef, head.CanonicalType = uuid.NewString(), time.Now(), 3, "PASS", "", ""
	if _, err = pg.Pool().Exec(ctx, "insert into ouf_mcp.csv_row_revision(analysis_id,revision,command_key,checkpoint) values($1,$2,$3,$4)", id, head.Revision, head.CommandKey, head); err != nil {
		t.Fatal(err)
	}
	service.Admission = pg
	store := &csvStore{batchSDKStore: &batchSDKStore{start: start}, head: &head}
	checkCSVChat(t, &service, store, i, "postgres")
	var count int
	if err = pg.Pool().QueryRow(ctx, "select count(*) from ouf_mcp.tool_attempt where principal_id=$1 and capability_id='ouf.managed-source.onboarding.review.prepare' and state='SUCCEEDED'", i.PrincipalID).Scan(&count); err != nil || count != 2 {
		t.Fatal("preparations", count, err)
	}
}

func checkPublishedDataPostgres(t *testing.T, ctx context.Context, i orchestration.Identity, service orchestration.Service, snapshot *manifest.Snapshot, store *csvStore) {
	t.Setenv(manifest.ReferencesSetting, "true")
	pg, sum := csvFenceStore(t, ctx, snapshot)
	i, id, _ := seedCSVPractice(t, ctx, i, pg, sum, store.draft, store.preview)
	head := *store.head
	head.CommandKey = uuid.NewString()
	head.Outcome = &analysis.CSVOutcome{Unreadable: 2}
	if _, err := pg.Pool().Exec(ctx, `insert into ouf_mcp.csv_row_revision(analysis_id,revision,command_key,checkpoint) values($1,$2,$3,$4)`, id, head.Revision, head.CommandKey, head); err != nil {
		t.Fatal(err)
	}
	p := store.draft.Start.CSV.Pin
	link := "https://review.invalid/trusted-human/published-data/?practice=" + p.PracticeRef
	reads := 0
	service.Admission = pg
	service.Gateway = worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if r.RowOperation != orchestration.RowRead {
			t.Fatal("unexpected owner call")
		}
		reads++
		body := map[string]any{"analysisId": id, "practiceRef": p.PracticeRef, "state": "PASS", "version": head.OwnerVersion, "next": map[string]string{"action": "DONE", "contract": "ouf.next-step.v1"}}
		if reads == 1 {
			body["publishedDataUrl"] = link
			body["referenceReviewPending"] = true
		}
		return batchDecisionOwnerReply(body)
	})
	for _, want := range []string{link, ""} {
		c := analysis.Coordinator{Service: &service, Store: pg, Manifest: snapshot}
		summary := c.CSVPublishedSummary(ctx, i, p.PracticeRef, p.SourceID, head.PublicationRef, head.CanonicalType)
		if summary.Link != want || summary.ReferenceReview != (want != "") {
			t.Fatal("stale or missing projection")
		}
	}
	var unchanged bool
	if err := pg.Pool().QueryRow(ctx, `select checkpoint=$2::jsonb from ouf_mcp.csv_row_revision where analysis_id=$1`, id, head).Scan(&unchanged); err != nil || !unchanged || reads != 2 {
		t.Fatal("publication read changed checkpoint or skipped refresh", err)
	}
	t.Run("PublicLinksRevision", func(t *testing.T) {
		t.Setenv(manifest.CSVPublicLinksSetting, "true")
		current, err := manifest.Load()
		if err != nil {
			t.Fatal(err)
		}
		db, checksum := csvFenceStore(t, ctx, current)
		user, batch, _ := seedCSVPractice(t, ctx, i, db, checksum, store.draft, store.preview)
		head.Basis = []byte(`{"plan":{"nodes":[{}]}}`)
		head.CommandKey = uuid.NewString()
		if _, err := db.Pool().Exec(ctx, `insert into ouf_mcp.csv_row_revision(analysis_id,revision,command_key,checkpoint) values($1,$2,$3,$4)`, batch, head.Revision, head.CommandKey, head); err != nil {
			t.Fatal(err)
		}
		service.Admission = db
		version := head.OwnerVersion
		service.Gateway = worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			if r.RowOperation != orchestration.RowRead {
				t.Fatal("unexpected owner read")
			}
			return batchDecisionOwnerReply(map[string]any{"analysisId": batch, "practiceRef": p.PracticeRef, "state": "PASS", "version": version, "publishedDataUrl": link, "next": map[string]string{"action": "DONE", "contract": "ouf.next-step.v1"}})
		})
		c := analysis.Coordinator{Service: &service, Store: db, Manifest: current}
		for _, expected := range []bool{true, false} {
			summary := c.CSVPublishedSummary(ctx, user, p.PracticeRef, p.SourceID, head.PublicationRef, head.CanonicalType)
			if summary.Linked != expected || (summary.Link == link) != expected || summary.Outcome == nil || !reflect.DeepEqual(summary.Outcome, head.Outcome) {
				t.Fatal("stale publication projection")
			}
			version++
		}
	})
}

func seedCSVPractice(t *testing.T, ctx context.Context, i orchestration.Identity, pg *postgres.Store, sum string, d analysis.TableDraft, preview []analysis.BatchPreviewColumn) (orchestration.Identity, string, analysis.BatchMandateView) {
	if pg == nil {
		t.Skip("requires isolated PostgreSQL")
	}
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	i.PrincipalID = uuid.NewString()
	scope := analysis.IdentityScope(i)
	start := d.Start
	id := analysis.BatchIDForVersion(scope, start.Profile, start.Epoch, 1)
	start.ID, start.Authority = id, analysis.BatchAuthorityBinding(i)
	b, ok := analysis.DecodeBatchStartBinding(start.Mandate.StartBinding)
	if !ok {
		t.Fatal("binding")
	}
	b.Subject, b.StartRef, b.CommandKey = i.PrincipalID, uuid.NewString(), uuid.NewString()
	pending := analysis.BatchMandate{StartRef: b.StartRef, StartBinding: testMandateBinding("start-binding", b), Generation: 1, CommandKey: b.CommandKey}
	view := testActiveMandate(analysis.BatchMandateIssue{Ref: b.StartRef, AnalysisID: id, StartBinding: pending.StartBinding})
	start.Mandate = analysis.BatchMandate{}
	check(pg.SaveBatchPreviewPage(ctx, scope, id, sum, start.Epoch, start.Profile, 0, preview))
	_, err := pg.SaveBatchMandateStart(ctx, scope, sum, b.CommandKey, analysis.Digest(b), start, pending)
	check(err)
	check(pg.CommitBatchMandate(ctx, id, pending, view, time.Now()))
	return i, id, view
}

func testPostgresFence(t *testing.T, ctx context.Context, i orchestration.Identity, service orchestration.Service, snapshot *manifest.Snapshot, pg *postgres.Store, sum string, d analysis.TableDraft, preview []analysis.BatchPreviewColumn, uncertain bool) {
	i, id, view := seedCSVPractice(t, ctx, i, pg, sum, d, preview)
	start := d.Start
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	_, err := pg.Pool().Exec(ctx, `update ouf_mcp.analysis_table_draft set phase='DRAFT',pending=0,due_at=null,row_class=$2 where analysis_id=$1`, id, d.RowClass)
	check(err)
	c := analysis.TableCandidate{TableAssessment: analysis.TableAssessment{Verdict: "FIT", AssessRef: "urn:assess:1", ExpiresAt: time.Now().Add(time.Hour)}, AssessmentBinding: analysis.TableAssessmentBinding{ProfileDigest: strings.TrimPrefix(start.CSV.Pin.ProfileHash, "sha256:"), CatalogHash: d.CatalogHash, RowClassRef: d.RowClass.ClassRef, AuthorizationGeneration: 1}}
	_, err = pg.Pool().Exec(ctx, `update ouf_mcp.analysis_table_item set work=$2 where analysis_id=$1 and ordinal=0`, id, analysis.TableWorkState{Assessments: []analysis.TableCandidate{c}})
	check(err)
	ctx = analysis.WithBatchMandateGateway(context.WithValue(ctx, identityKey{}, requestIdentity{Identity: i}), csvMandate{&mandateTestIssuer{}, view})
	args := map[string]any{"analysisId": id, "commandKey": uuid.NewString(), "assessRef": c.AssessRef}
	gateway := service.Gateway
	var calls, reads int
	var attempt string
	service.Gateway = worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		switch r.CapabilityID {
		case "ouf.semantic.discovery.adopt":
			calls++
			attempt = r.AttemptID
		case "ouf.semantic.proposal.read":
			reads++
		}
		return gateway.Execute(ctx, r, time.Second)
	})
	service.Admission = pg
	if !uncertain {
		service.Admission = &interruptedAdoption{pg}
	}
	for n := range 2 {
		server := &workflowServer{waits: &waitService{}, manifest: snapshot, manifestChecksum: sum}
		result := server.adoptTableAssessment(ctx, &service, args)
		if calls != 1 || reads != 0 {
			t.Fatalf("round %d calls %d reads %d: %v", n, calls, reads, result.StructuredContent)
		}
		var held bool
		var state string
		check(pg.Pool().QueryRow(ctx, `select d.arguments_hash is not null,a.state from ouf_mcp.analysis_table_draft d cross join ouf_mcp.tool_attempt a where d.analysis_id=$1 and a.attempt_id=$2`, id, attempt).Scan(&held, &state))
		if held != (n == 0 || uncertain) || uncertain && state != "RUNNING" || !uncertain && state != "FAILED" {
			t.Fatalf("round %d held=%t state=%s", n, held, state)
		}
		if n == 0 {
			_, err = pg.Pool().Exec(ctx, `update ouf_mcp.tool_attempt set owner_due=clock_timestamp()-interval '1 second' where attempt_id=$1 and owner_status=429`, attempt)
			check(err)
			_, err = pg.Pool().Exec(ctx, `update ouf_mcp.analysis_table_draft set lease_until=clock_timestamp()-interval '1 second' where analysis_id=$1`, id)
			check(err)
			service.Admission = pg
		}
	}
}
