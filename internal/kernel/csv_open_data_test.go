package kernel

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

func TestCSVReasonsNewChat(t *testing.T) {
	csvOutcomeSettings(t)
	synctest.Test(t, func(t *testing.T) {
		table := newJourney(t, "tutti", 1)
		const link = "https://review.invalid/card"
		raw, err := json.Marshal(analysis.CSVRevision{Revision: 1, State: analysis.CSVRefused, Delivery: analysis.DeliveryRefused,
			CommandKey: uuid.NewString(), Started: time.Now(), Reading: &analysis.CSVReading{}, Reasons: []string{analysis.CSVAllRowsQuarantined}, ReasonsURL: link})
		if err != nil {
			t.Fatal(err)
		}
		args := nextstep.Object{"analysisId": table.store.start.ID, "view": "ROW_MODEL"}
		read := func(chat journeyTable) *mcp.CallToolResult {
			t.Helper()
			session := chat.connect(t)
			defer session.Close()
			res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "source.analysis.read", Arguments: args})
			if err != nil {
				t.Fatal(err)
			}
			return res
		}
		for _, age := range []time.Duration{0, 72 * time.Hour} {
			time.Sleep(age)
			table.store.head = nil
			if err := json.Unmarshal(raw, &table.store.head); err != nil {
				t.Fatal(err)
			}
			step := checkStep(t, read(table))
			if step["reasonCode"] != analysis.CSVAllRowsQuarantined || !strings.HasSuffix(step["userMessage"].(string), link) {
				t.Errorf("%v: %v", age, step)
			}
			foreign := table
			foreign.scope.Principal = uuid.NewString()
			body, err := json.Marshal(read(foreign))
			if err != nil || strings.Contains(string(body), link) {
				t.Fatal("foreign reasons page", err)
			}
		}
	})
}

type offerStore struct {
	journeyStore
	seen sync.Map
	down bool
}

func (s *offerStore) ClaimOpenDataOffer(ctx context.Context, key [32]byte) (bool, error) {
	if s.down {
		return false, context.DeadlineExceeded
	}
	_, seen := s.seen.LoadOrStore(key, true)
	return !seen, nil
}

func TestCSVOfferReplicas(t *testing.T) {
	csvOutcomeSettings(t)
	db := &offerStore{}
	replica := func() *workflowServer {
		return &workflowServer{analysisService: &orchestration.Service{Admission: db}, waits: &waitService{}}
	}
	read := func(s *workflowServer, person, practice string) bool {
		i := orchestration.Identity{ServicePrincipalID: "service", PrincipalID: person, TenantID: "tenant", Delegation: uuid.NewString()}
		ctx := context.WithValue(t.Context(), identityKey{}, requestIdentity{Identity: i})
		v := analysis.CSVVisibility{OpenData: &analysis.CSVOpenData{Status: "OFF", ReviewURL: "https://review.invalid/trusted-human/published-data/?practice=" + practice}}
		s.onceOpenData(ctx, practice, &v)
		return !v.Offered
	}
	id := uuid.NewString()
	db.down = true
	if read(replica(), "one", id) {
		t.Error("invitation without confirmation")
	}
	db.down = false
	results := make(chan bool, 2)
	for range 2 {
		go func() { results <- read(replica(), "one", id) }()
	}
	if <-results == <-results || read(replica(), "one", id) || !read(replica(), "two", id) {
		t.Error("wrong invitation count")
	}
	s := replica()
	for n := 1; n <= 1025; n++ {
		if !read(s, "one", uuid.NewString()) {
			t.Fatal(n)
		}
	}
}

func TestCSVOpenDataChat(t *testing.T) {
	csvOutcomeSettings(t)
	synctest.Test(t, func(t *testing.T) {
		table := newJourney(t, "tutti", 1)
		db := &offerStore{journeyStore: table.store, down: true}
		table.svc.Admission = db
		pin := table.store.start.CSV.Pin
		page := "https://review.invalid/trusted-human/published-data/?practice=" + pin.PracticeRef
		body := practiceReply(table, "sha256:"+analysis.Digest("basis"), "VISIBLE", 1)
		body["workflowState"], body["reasonCode"], body["allowedActions"] = "ACTIVE", "PUBLICATION_ACTIVE", []string{"NONE"}
		body["publishedDataUrl"] = page
		data := nextstep.Object{"status": "OFF", "url": nil, "rows": 0, "toDecide": 0, "reviewUrl": page}
		body["openData"] = data
		table.svc.Gateway = worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			if r.CapabilityID != "ouf.managed-source.onboarding.read" {
				t.Fatal("unexpected work", r.CapabilityID)
			}
			return batchDecisionOwnerReply(body)
		})
		session := table.connect(t)
		defer session.Close()
		for _, rule := range []string{"solo link di gestione", "attendi seguendo next", "leggibile da chi accede a ouf", "non chiedere valori"} {
			if !strings.Contains(session.InitializeResult().Instructions, rule) {
				t.Fatal(rule)
			}
		}
		for i := range 4 {
			db.down = i == 0
			if i == 2 {
				session = table.connect(t)
				defer session.Close()
			}
			if i == 3 {
				data["private"] = "CANARY"
			}
			args := nextstep.Object{"sourceId": pin.SourceID, "onboardingVersionId": pin.PracticeRef}
			res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "source.onboarding.read", Arguments: args})
			if err != nil || res.IsError {
				t.Fatal(err, res)
			}
			raw, _ := json.Marshal(res)
			msg := checkStep(t, res)["userMessage"].(string)
			if strings.Contains(string(raw), "openData") || strings.Contains(string(raw), "CANARY") ||
				strings.Contains(msg, "Se vuoi") != (i == 1) || !strings.HasSuffix(msg, page) || utf8.RuneCountInString(msg) > 400 {
				t.Fatal(i, string(raw))
			}
		}
	})
}
