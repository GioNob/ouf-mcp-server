package analysis

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

func TestEpochVerdict(t *testing.T) {
	for n := range 32 {
		f := epochFacts{foreign: n&1 != 0, closed: n&2 != 0, changed: n&4 != 0, denied: n&8 != 0, unanswered: n&16 != 0}
		want := epochMoves
		switch {
		case f.foreign:
			want = epochForeign
		case f.unanswered:
			want = epochWaits
		case f.denied:
			want = epochHeld
		case !f.changed:
			want = epochSame
		case f.closed:
			want = epochClosed
		}
		if got := f.verdict(); got != want || got == epochMoves && f != (epochFacts{changed: true}) {
			t.Errorf("%+v: got %d, want %d", f, got, want)
		}
	}
}

type epochAuth struct {
	version int64
	denied  string
	reason  string
	every   int
	asked   []string
	err     error
}

func (a *epochAuth) Authorize(_ context.Context, in orchestration.AuthorizationRequest) (orchestration.AuthorizationDecision, error) {
	if a.err != nil {
		return orchestration.AuthorizationDecision{}, a.err
	}
	a.asked = append(a.asked, in.CapabilityID)
	if a.every > 0 && len(a.asked)%a.every == 0 {
		a.version++
	}
	d := orchestration.AuthorizationDecision{Allowed: true, DecisionCode: "ALLOW", DecisionRef: "decision", BundleID: "bundle", BundleVersion: a.version}
	if in.CapabilityID == a.denied {
		d.Allowed, d.DecisionCode = false, a.reason
	}
	return d, nil
}

type epochTestStore struct {
	BatchStore
	Store
	start BatchStart
	stage EpochStage
	race  string
	moves int
}

func (s *epochTestStore) ReadBatchStart(context.Context, Scope, string, string) (BatchStart, error) {
	return s.start, nil
}
func (s *epochTestStore) ReadEpochStage(context.Context, Scope, string) (EpochStage, error) {
	return s.stage, nil
}
func (s *epochTestStore) MoveBatchEpoch(_ context.Context, _ Scope, _ string, start BatchStart, to string) (BatchStart, error) {
	if s.race != "" { // Another reader saved first.
		s.start.Opened, s.start.Epoch, s.race = s.start.OpeningEpoch(), s.race, ""
		return s.start, nil
	}
	if s.start.Epoch == start.Epoch {
		s.start.Opened, s.start.Epoch = s.start.OpeningEpoch(), to
		s.moves++
	}
	return s.start, nil
}

func epochVersion(n int64) string { return Digest([]any{"bundle", n}) }

func epochCase(t *testing.T, unit string) (Coordinator, orchestration.Identity, *epochTestStore, *epochAuth) {
	t.Helper()
	snap, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	i := orchestration.Identity{ActorType: "HUMAN", PrincipalID: "person", TenantID: "body", ServicePrincipalID: "chat", Delegation: "token"}
	for n, cap := range snap.Capabilities {
		if cap.CapabilityID == "ouf.source.api.read" || cap.CapabilityID == "ouf.source.api.prepare" {
			snap.Capabilities[n].PublicationState = "ACTIVE"
		}
		i.Scopes = append(i.Scopes, cap.RequiredAuthorization)
	}
	store := &epochTestStore{start: BatchStart{ID: Digest("analysis"), Epoch: epochVersion(1), Authority: BatchAuthorityBinding(i), Seeded: true, Profile: Profile{UnitRef: unit}}}
	auth := &epochAuth{version: 2, reason: "NO_APPLICABLE_GRANT"}
	return Coordinator{Manifest: snap, Store: store, Service: &orchestration.Service{Auth: auth, FingerprintKey: make([]byte, 32), RequireDelegation: true}}, i, store, auth
}

// Files in batches and vertical APIs follow the same decision as CSV files.
func TestSettleEpochOutsideCSV(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	for _, kind := range []struct {
		name, unit, preview, needed string
		row                         *RowProgress
	}{
		{"batch", "table:0", "ouf.managed-source.preview", "ouf.semantic.search", nil},
		{"api", "collection:0", "ouf.source.api.read", "ouf.source.api.prepare", &RowProgress{Contracts: RowContracts{Model: rowV2}}},
	} {
		t.Run(kind.name, func(t *testing.T) {
			c, i, store, auth := epochCase(t, kind.unit)
			store.start.Row = kind.row
			for _, denied := range []string{kind.preview, kind.needed} {
				auth.denied = denied
				held := (*RightsHeldError)(nil)
				if start, err := c.SettleEpoch(t.Context(), i, store.start); !errors.As(err, &held) || held.CapabilityID != denied || !errors.Is(err, orchestration.ErrUnauthorized) || start.Opened != "" || store.moves != 0 {
					t.Fatal(denied, err, store.moves)
				}
			}
			auth.denied = ""
			start, err := c.SettleEpoch(t.Context(), i, store.start)
			if err != nil || start.Epoch != epochVersion(2) || start.OpeningEpoch() != epochVersion(1) || store.moves != 1 {
				t.Fatal(start.Epoch, err)
			}
			// A settled version asks only for the preview, as before.
			auth.asked = nil
			if _, err = c.SettleEpoch(t.Context(), i, start); err != nil || store.moves != 1 || !slices.Equal(auth.asked, []string{kind.preview}) {
				t.Fatal(auth.asked, err)
			}
		})
	}
}

func TestSettleEpochFailsClosed(t *testing.T) {
	c, i, store, auth := epochCase(t, "table:0")
	for _, change := range []func(*orchestration.Identity){
		func(i *orchestration.Identity) { i.PrincipalID = "another person" },
		func(i *orchestration.Identity) { i.TenantID = "another body" },
		func(i *orchestration.Identity) { i.Scopes = i.Scopes[1:] },
	} {
		other := i
		change(&other)
		if _, err := c.SettleEpoch(t.Context(), other, store.start); !errors.Is(err, ErrScope) || len(auth.asked) != 0 {
			t.Fatal("another authority", err, auth.asked)
		}
	}
	old := store.start
	old.Authority = ""
	if _, err := c.SettleEpoch(t.Context(), i, old); !errors.Is(err, ErrEpochChanged) {
		t.Fatal("no recorded authority", err)
	}
	waits := func(name string) {
		t.Helper()
		start, err := c.SettleEpoch(t.Context(), i, store.start)
		if orchestration.DecisionFromError(err).Action() != orchestration.Wait || start.Epoch != epochVersion(1) || store.moves != 0 {
			t.Fatal(name, err, store.moves)
		}
	}
	auth.denied, auth.reason = "ouf.semantic.search", "STALE_POLICY_BUNDLE"
	waits("policy service without a current policy")
	auth.denied, auth.err = "", context.DeadlineExceeded
	waits("silent policy service")
	auth.err, auth.every = nil, 1
	waits("a new version at every answer")
}

// The loser of a race looks at the version that the winner saved.
func TestSettleEpochAfterARace(t *testing.T) {
	c, i, store, _ := epochCase(t, "table:0")
	store.race = epochVersion(2)
	if start, err := c.SettleEpoch(t.Context(), i, store.start); err != nil || start.Epoch != epochVersion(2) || store.moves != 0 {
		t.Fatal("same version", start.Epoch, store.moves, err)
	}
	c, i, store, _ = epochCase(t, "table:0")
	store.race = epochVersion(9) // Already replaced by the one of now.
	if start, err := c.SettleEpoch(t.Context(), i, store.start); err != nil || start.Epoch != epochVersion(2) || start.OpeningEpoch() != epochVersion(1) || store.moves != 1 {
		t.Fatal("older version", start.Epoch, store.moves, err)
	}
}

type epochWorkerStore struct {
	BatchWorkerStore
	*epochTestStore
}

// The worker of a batch goes on, stops or waits like a read of the analysis.
func TestBatchWorkerSettlesEpoch(t *testing.T) {
	c, i, store, auth := epochCase(t, "table:0")
	w := BatchWorker{Manifest: c.Manifest, Service: c.Service, Store: epochWorkerStore{epochTestStore: store}}
	job := BatchWork{AnalysisID: store.start.ID, Epoch: store.start.Epoch, Profile: store.start.Profile, Stage: BatchPublished, Columns: []BatchWorkColumn{{}}, Fence: uuid.NewString()}
	auth.err = context.DeadlineExceeded
	results, pause, err := w.execute(t.Context(), i, "", job, BatchLimits{})
	if err != nil || pause == nil && len(results) == 0 {
		t.Fatal("silence", results, pause, err)
	}
	for _, r := range results {
		if r.State == "BLOCKED" || r.State == "HELD" {
			t.Fatal("silence closed the column", r)
		}
	}
	auth.err = nil
	if epoch, err := w.settledEpoch(t.Context(), c, i, "", job); err != nil || epoch != epochVersion(2) || store.moves != 1 {
		t.Fatal(epoch, err)
	}
}

type refusedMandate struct {
	tableWorkerFixtureGateway
	reply orchestration.GatewayResponse
}

func (g *refusedMandate) Dispatch(context.Context, BatchMandateDispatch, int64) (orchestration.GatewayResponse, string, error) {
	g.requests++
	return g.reply, "", nil
}

// Onboarding still binds a mandate to the version of its opening. After the
// plan the search waits. Before it, the stop lets the chat reopen the file. A
// removed right stops the search in both cases.
func TestTableWorkerMandateOfPreviousVersion(t *testing.T) {
	snap, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	catalog := Digest("catalog")
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	now := time.Now().UTC()
	id := Digest("analysis")
	signed := BatchMandateView{Ref: uuid.NewString(), Generation: 1, Version: 1, State: "ACTIVE", AnalysisID: id, ExpiresAtMs: now.Add(30 * time.Hour).UnixMilli()}
	m := BatchMandate{StartRef: uuid.NewString(), Ref: signed.Ref, Generation: 1, Version: 1, State: "ACTIVE"}
	raw, _ := json.Marshal(struct {
		BatchMandateView
		StartRef string
	}{signed, m.StartRef})
	m.Binding = base64.RawURLEncoding.EncodeToString(raw) + "." + base64.RawURLEncoding.EncodeToString(make([]byte, 32))
	binding := new(CSVBinding)
	binding.Pin.Catalog.Hash = "sha256:" + catalog
	for _, c := range []struct {
		code   string
		before bool
		waits  bool
	}{{"POLICY_EPOCH_CHANGED", false, true}, {"POLICY_CHANGED", false, true}, {"POLICY_EPOCH_CHANGED", true, false}, {"CURRENT_RIGHTS_DENIED", false, false}} {
		g := &refusedMandate{tableWorkerFixtureGateway: tableWorkerFixtureGateway{view: signed}, reply: orchestration.GatewayResponse{Status: 403, Problem: &orchestration.Problem{Status: 403, Code: c.code}}}
		job := TableWork{Start: BatchStart{ID: id, Mandate: m, CSV: binding, FileContracts: rowV2Contracts()}, CatalogHash: catalog, Lease: now.Add(BatchLease), BeforePlan: c.before, ClassRef: "https://example.org/onto/Sede", Fence: uuid.NewString(),
			Columns: []TableWorkItem{{State: TableWorkState{Stage: BatchStatus, RequestID: uuid.NewString()}}}}
		result, err := BatchWorker{Manifest: snap, Mandates: g, Now: func() time.Time { return now }}.tableWork(t.Context(), new(tableWorkerFixtureStore), job, BatchLimits{})
		if err != nil || len(result) != 1 || g.requests != 1 || (result[0].BlockCode == "") != c.waits || c.waits != result[0].Due.After(now) || !c.waits && result[0].BlockCode != c.code {
			t.Fatal(c, result, g.requests, err)
		}
	}
}
