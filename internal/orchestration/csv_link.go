package orchestration

import (
	"context"

	"github.com/google/uuid"
)

type csvLinkSlot struct{}
type csvSearchRetry struct{}
type columnAssessmentKey struct{}
type columnSearchKey struct{}

// Column search honors valid owner delays even across multi-day outages.
func WithColumnSearchRetry(ctx context.Context) context.Context {
	return context.WithValue(WithCSVSearchRetry(ctx), columnSearchKey{}, true)
}

// One private cursor per assessment. Only a ledger decision to retry
// advances it. The owner command key and authorization never change.
func WithColumnAssessment(ctx context.Context, slot *int) context.Context {
	return context.WithValue(ctx, columnAssessmentKey{}, slot)
}

func ColumnAssessmentSlot(ctx context.Context) *int {
	slot, _ := ctx.Value(columnAssessmentKey{}).(*int)
	return slot
}

// WithCSVSearchRetry scopes transport normalization to the CSV pipeline.
func WithCSVSearchRetry(ctx context.Context) context.Context {
	return context.WithValue(ctx, csvSearchRetry{}, true)
}

// CSVLinkFailures is checkpointed with the current relationship intent.
// The zero value reuses the original claim, including pre-upgrade receipts.
type CSVLinkFailures int

func (n CSVLinkFailures) Context(ctx context.Context) context.Context {
	return context.WithValue(ctx, csvLinkSlot{}, int(n)+1)
}

// IAM waits and in-flight or successful replays retain the slot.
func (n *CSVLinkFailures) Record(r Result, d Decision) {
	if d.action == Wait && d.state != Running && r.AttemptID != uuid.Nil && r.AttemptState != "SUCCEEDED" {
		(*n)++
	}
}
