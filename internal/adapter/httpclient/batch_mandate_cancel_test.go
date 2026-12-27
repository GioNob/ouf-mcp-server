package httpclient

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// A local cancellation says nothing about the owner. It must leave the same
// wait as a timeout, or a mandate that was already granted becomes unreachable.
func TestMandateCallCancelledLocallyIsTransient(t *testing.T) {
	for _, partial := range []bool{false, true} {
		for _, receipt := range []bool{false, true} {
			entered, release := make(chan struct{}), make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if partial {
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte("{"))
					w.(http.Flusher).Flush()
				}
				close(entered)
				<-release
			}))
			c := &BatchMandateClient{endpoint: server.URL + "/", client: server.Client()}
			ctx, cancel := context.WithCancel(t.Context())
			go func() { <-entered; time.Sleep(20 * time.Millisecond); cancel() }()
			call := c.Issue
			if receipt {
				call = c.ReadStartReceipt
			}
			_, err := call(ctx, analysis.BatchMandateIssue{CommandKey: uuid.NewString()})
			close(release)
			server.Close()
			var failure *analysis.BatchMandateError
			if !errors.As(err, &failure) || failure.Decision.Action() != orchestration.Wait {
				t.Errorf("partial=%t receipt=%t: cancellation became final: %v", partial, receipt, err)
			}
		}
	}
}
