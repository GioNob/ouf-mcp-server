package postgres

import (
	"fmt"
	"os"
	"sort"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestBudgetReserveP95Under25msLANProfileFixture(t *testing.T) {
	s, ctx, checksum := concurrencyFixture(t)
	const n, rounds, target = 80, 3, 25 * time.Millisecond
	// A busy shared runner can delay one round. A real slowdown exceeds the target in every round.
	var measured []time.Duration
	for round := range rounds {
		durations := make([]time.Duration, 0, n)
		for i := range n {
			req := concurrencyRequest(checksum, "tenant-perf-"+uuid.NewString(), "v1:hmac-sha256:"+fmt.Sprintf("%064x", round*n+i+1000))
			req.Maximum.DistinctObjects = 0
			start := time.Now()
			if _, err := s.Reserve(ctx, req); err != nil {
				t.Fatal(err)
			}
			durations = append(durations, time.Since(start))
		}
		sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
		p95 := durations[(n*95)/100-1]
		if p95 < target {
			return
		}
		measured = append(measured, p95)
	}
	msg := fmt.Sprintf("budget Reserve p95=%v target<%s in every round, local PostgreSQL LAN-profile fixture", measured, target)
	// Shared runners say nothing about latency (D-164): the figure is a warning unless the gate is requested.
	fmt.Println("::warning::" + msg)
	if os.Getenv("OUF_PERF_GATE") == "1" {
		t.Fatal(msg)
	}
}
