package analysis

import (
	"context"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

type expiringBatchAuthority struct{ now *time.Time }

func (a expiringBatchAuthority) Authorize(context.Context, orchestration.AuthorizationRequest) (orchestration.AuthorizationDecision, error) {
	*a.now = (*a.now).Add(2 * time.Second)
	return orchestration.AuthorizationDecision{}, context.DeadlineExceeded
}

func TestBatchBudgetExpiresDuringAuthorityCheck(t *testing.T) {
	snapshot, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	worker := BatchWorker{Manifest: snapshot, Service: &orchestration.Service{Auth: expiringBatchAuthority{&now}}, Now: func() time.Time { return now }}
	job := BatchWork{Stage: BatchPublished, Columns: []BatchWorkColumn{
		{Ordinal: 0, RetryStarted: now.Add(-batchBudget + time.Second), RetryAttempts: 1},
		{Ordinal: 1, RetryStarted: now, RetryAttempts: 1},
		{Ordinal: 2, RetryStarted: now, RetryAttempts: 127},
	}}
	result, _, err := worker.execute(t.Context(), orchestration.Identity{ActorType: "HUMAN", Delegation: "fixture", ServicePrincipalID: "s", PrincipalID: "p", TenantID: "t"}, "", job, BatchLimits{})
	if err != nil || len(result) != 3 || result[2].RetryAttempts != 128 || !result[2].Due.Equal(now.Add(15*time.Minute)) || result[0].State != "PENDING" || result[1].State != "PENDING" || result[0].Due.Before(now.Add(15*time.Minute)) || !result[1].Due.Before(result[0].Due) {
		t.Fatalf("incorrect independent retry clocks: %+v, %v", result, err)
	}
}
