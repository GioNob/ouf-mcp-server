package orchestration

import (
	"context"

	"github.com/google/uuid"
)

type csvLinkSlot struct{}
type csvSearchRetry struct{}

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
