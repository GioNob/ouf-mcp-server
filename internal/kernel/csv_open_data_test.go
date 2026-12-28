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
		link := "https://review.invalid/trusted-human/onboarding/?practice=" + table.store.start.CSV.Pin.PracticeRef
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
		for _, tc := range []struct {
			age     time.Duration
			mandate string
		}{{0, "ACTIVE"}, {72 * time.Hour, "ACTIVE"}, {0, "EXPIRED"}, {0, "REVOKED"}, {0, "HELD"}} {
			age := tc.age
			time.Sleep(age)
			table.store.start.Mandate.State = tc.mandate
			table.store.head = nil
			if err := json.Unmarshal(raw, &table.store.head); err != nil {
				t.Fatal(err)
			}
			step := checkStep(t, read(table))
			if tc.mandate == "REVOKED" || tc.mandate == "HELD" {
				if strings.Contains(step["userMessage"].(string), link) {
					t.Error("reasons page without a right", tc.mandate)
				}
			} else if step["reasonCode"] != analysis.CSVAllRowsQuarantined || !strings.HasSuffix(guidedBody(t, step["userMessage"].(string)), link) {
				t.Errorf("%v %s: %v", age, tc.mandate, step)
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
	if first := <-results; first == <-results || read(replica(), "one", id) || !read(replica(), "two", id) {
		t.Error("wrong invitation count")
	}
	s := replica()
	for n := 1; n <= 1025; n++ {
		if !read(s, "one", uuid.NewString()) {
			t.Fatal(n)
		}
	}
}

// The invitation is spent only by the message that carries it, and it belongs
// to the person: another chat client does not repeat it.
func TestCSVOfferSpentWhenShown(t *testing.T) {
	csvOutcomeSettings(t)
	t.Setenv(analysis.OpenDataBaseSetting, "https://public.invalid/prefix")
	synctest.Test(t, func(t *testing.T) {
		table := newJourney(t, "tutti", 1)
		db := &offerStore{journeyStore: table.store}
		table.svc.Admission = db
		pin := table.store.start.CSV.Pin
		page := "https://review.invalid/trusted-human/published-data/?practice=" + pin.PracticeRef
		body := practiceReply(table, "sha256:"+analysis.Digest("basis"), "VISIBLE", 1)
		body["allowedActions"] = []string{"NONE"}
		body["openData"] = nextstep.Object{"status": "OFF", "url": nil, "rows": 0, "reviewUrl": page}
		table.svc.Gateway = worksheetBatchGateway(func(orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			return batchDecisionOwnerReply(body)
		})
		session := table.connect(t)
		defer session.Close()
		for n, state := range []string{"APPROVED", "ACTIVE", "ACTIVE"} {
			body["workflowState"], body["reasonCode"] = state, "PUBLICATION_ACTIVE"
			args := nextstep.Object{"sourceId": pin.SourceID, "onboardingVersionId": pin.PracticeRef}
			res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "source.onboarding.read", Arguments: args})
			if err != nil {
				t.Fatal(err)
			}
			raw, _ := json.Marshal(res)
			if strings.Contains(string(raw), "Se vuoi, puoi anche pubblicarli") != (n == 1) {
				t.Error(n, state, string(raw))
			}
		}
	})
	shown := 0
	s := &workflowServer{analysisService: &orchestration.Service{Admission: &offerStore{}}, waits: &waitService{}}
	id := uuid.NewString()
	for _, client := range []string{"one", "two"} {
		i := orchestration.Identity{ServicePrincipalID: client, PrincipalID: "person", TenantID: "tenant", Delegation: "x"}
		v := analysis.CSVVisibility{OpenData: &analysis.CSVOpenData{Status: "OFF", ReviewURL: "https://review.invalid/trusted-human/published-data/?practice=" + id}}
		if s.onceOpenData(context.WithValue(t.Context(), identityKey{}, requestIdentity{Identity: i}), id, &v); !v.Offered {
			shown++
		}
	}
	if shown != 1 {
		t.Error("invitations to one person:", shown)
	}
}

// Without the public address the installation has no open data to propose.
func TestCSVOpenDataInstructions(t *testing.T) {
	csvOutcomeSettings(t)
	for _, base := range []string{"", "https://public.invalid/prefix"} {
		t.Setenv(analysis.OpenDataBaseSetting, base)
		synctest.Test(t, func(t *testing.T) {
			session := newJourney(t, "tutti", 1).connect(t)
			defer session.Close()
			text := session.InitializeResult().Instructions
			for _, want := range []string{"aggiornare l’elenco", "source.file.upload", "Adesso:"} {
				if !strings.Contains(text, want) {
					t.Error("missing", want)
				}
			}
			if strings.Contains(text, "Proponi la pubblicazione su internet") != (base != "") || strings.Contains(text, "la pubblicazione su internet non è attiva") != (base == "") {
				t.Errorf("wrong instructions with base %q", base)
			}
		})
	}
}

func TestCSVOpenDataChat(t *testing.T) {
	csvOutcomeSettings(t)
	t.Setenv(analysis.OpenDataBaseSetting, "https://public.invalid/prefix")
	synctest.Test(t, func(t *testing.T) {
		table := newJourney(t, "tutti", 1)
		table.scopes = append(table.scopes, "ouf.wait")
		db := &offerStore{journeyStore: table.store, down: true}
		table.svc.Admission = db
		pin := table.store.start.CSV.Pin
		page := "https://review.invalid/trusted-human/published-data/?practice=" + pin.PracticeRef
		body := practiceReply(table, "sha256:"+analysis.Digest("basis"), "VISIBLE", 1)
		body["workflowState"], body["reasonCode"], body["allowedActions"] = "ACTIVE", "PUBLICATION_ACTIVE", []string{"NONE"}
		body["publishedDataUrl"] = page
		data := nextstep.Object{"status": "OFF", "url": nil, "rows": 0, "reviewUrl": page}
		body["openData"] = data
		table.svc.Gateway = worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			if r.CapabilityID != "ouf.managed-source.onboarding.read" {
				t.Fatal("unexpected work", r.CapabilityID)
			}
			return batchDecisionOwnerReply(body)
		})
		session := table.connect(t)
		defer session.Close()
		for _, rule := range []string{"motivi delle esclusioni", "non mostrare valori, codici", "solo link di gestione", "attendi seguendo next", "leggibile da chi accede a ouf", "non chiedere valori", "ognuno è sul suo oggetto"} {
			if !strings.Contains(session.InitializeResult().Instructions, rule) {
				t.Fatal(rule)
			}
		}
		var pending nextstep.Object
		for i := range 5 {
			db.down = i == 0
			if i == 2 {
				session = table.connect(t)
				defer session.Close()
			}
			if i == 3 {
				data["private"] = "CANARY"
			} else if i == 4 {
				delete(data, "private")
				data["status"] = "ACTIVE"
				data["url"] = "https://public.invalid/prefix/test"
				data["rows"] = 40
				data["excludedByPerson"] = 1
				data["excludedByRule"] = 1
				data["toDecide"] = 0
			}
			args := nextstep.Object{"sourceId": pin.SourceID, "onboardingVersionId": pin.PracticeRef}
			call := &mcp.CallToolParams{Name: "source.onboarding.read", Arguments: args}
			if i == 4 {
				time.Sleep(time.Minute)
				call = &mcp.CallToolParams{Name: "ouf.wait", Arguments: pending["arguments"]}
			}
			res, err := session.CallTool(t.Context(), call)
			if err != nil || res.IsError {
				t.Fatal(err, res)
			}
			raw, _ := json.Marshal(res)
			step := checkStep(t, res)
			msg := step["userMessage"].(string)
			if i == 3 {
				pending = step
				if step["action"] != "POLL" || !strings.Contains(msg, page) || strings.Contains(string(raw), "CANARY") {
					t.Fatal(string(raw))
				}
				body["openData"] = nil
				time.Sleep(2 * time.Minute)
				retry, e := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "ouf.wait", Arguments: pending["arguments"]})
				if e != nil {
					t.Fatal(e)
				}
				pending = checkStep(t, retry)
				if pending["action"] != "POLL" || pending["deadline"] != step["deadline"] {
					t.Fatal("renewed window", pending)
				}
				body["openData"] = data
				continue
			}
			if i == 4 && !strings.Contains(msg, "1 per scelta di una persona") {
				t.Fatal(msg)
			}
			if strings.Contains(string(raw), "openData") || strings.Contains(string(raw), "CANARY") ||
				strings.Contains(msg, "Se vuoi") != (i == 1) || !strings.HasSuffix(guidedBody(t, msg), page) || utf8.RuneCountInString(msg) > 400 {
				t.Fatal(i, string(raw))
			}
		}

		time.Sleep(15 * time.Minute) // An optional summary never holds the chat for longer.
		expired, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "ouf.wait", Arguments: pending["arguments"]})
		if err != nil {
			t.Fatal(err)
		}
		done := checkStep(t, expired)
		if done["action"] != "DONE" || !strings.Contains(done["userMessage"].(string), "Non ho ancora il riepilogo") {
			t.Fatal(done)
		}
	})
}
