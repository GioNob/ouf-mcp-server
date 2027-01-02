package postgres

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

func captureAdmissionLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	return &buf
}

func TestAdmissionRefusalLog(t *testing.T) {
	buf := captureAdmissionLog(t)
	s := new(Store)
	in := semanticReadRequest("secret-manifest", "secret-tenant")
	in.Identity.PrincipalID = "secret-person"
	in.IdempotencyKey = "secret-key"
	in.SemanticFingerprint = "secret-fingerprint"
	in.RequestHash = "secret-hash"
	now := time.Now().Truncate(time.Minute)
	end := now.Add(time.Minute)
	r := admissionRefusal{reason: "WINDOW", dimension: "RESULT_BYTES", reserved: 123, consumed: 456, maximum: 789}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			req := in
			req.IdempotencyKey = uuid.NewString()
			s.logRefusal(t.Context(), req, now, end, r)
		})
	}
	wg.Wait()
	in.ServerCheck = true
	s.logRefusal(t.Context(), in, now, end, r)
	s.logRefusal(t.Context(), in, end, end.Add(time.Minute), r)
	in.CapabilityID = "ouf.secret-value"
	in.BudgetProfile = "secret-profile"
	s.logRefusal(t.Context(), in, end, end.Add(time.Minute), r)
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 4 || strings.Contains(buf.String(), "secret") {
		t.Fatal(buf.String())
	}
	var event map[string]any
	if json.Unmarshal([]byte(lines[0]), &event) != nil || event["capability"] != "ouf.semantic.search" || event["profile"] != "ouf.semantic-read-budget.v1" ||
		event["dimension"] != "RESULT_BYTES" || event["origin"] != "AGENT" || event["reserved"] != float64(123) || event["consumed"] != float64(456) ||
		event["maximum"] != float64(789) || event["windowEnd"] != end.UTC().Format(time.RFC3339) || !strings.Contains(lines[1], "INTERNAL") {
		t.Fatal(buf.String())
	}
}

func TestAdmissionRefusalBeforeSavedWait(t *testing.T) {
	ctx, s, manifest := controlStore(t)
	buf := captureAdmissionLog(t)
	req := semanticReadRequest(manifest, "private-"+uuid.NewString())
	for n := range 6 {
		req.AttemptID, req.IdempotencyKey = uuid.New(), uuid.NewString()
		d, err := s.Reserve(ctx, req)
		if n < 2 {
			if err != nil {
				t.Fatal(err)
			}
			if err = settleControlAdmission(ctx, s, d); err != nil {
				t.Fatal(err)
			}
			continue
		}
		wait := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.ReadOwner, Err: err})
		if !errors.Is(err, orchestration.ErrToolSelectionStall) || wait.Action() != orchestration.Wait || wait.Due().IsZero() {
			t.Fatal("expected a pre-dispatch wait", err)
		}
	}
	var event map[string]any
	if json.Unmarshal(buf.Bytes(), &event) != nil || event["dimension"] != "EQUIVALENT_ATTEMPTS" ||
		event["consumed"] != float64(2) || event["maximum"] != float64(2) || strings.Contains(buf.String(), "private-") ||
		strings.Contains(buf.String(), req.SemanticFingerprint) || strings.Contains(buf.String(), manifest) {
		t.Fatal("expected one safe refusal for the minute")
	}
}
