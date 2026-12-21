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
	const n = 80
	durations := make([]time.Duration, 0, n)
	for i := 0; i < n; i++ {
		req := concurrencyRequest(checksum, "tenant-perf-"+uuid.NewString(), "v1:hmac-sha256:"+fmt.Sprintf("%064x", i+1000))
		req.Maximum.DistinctObjects = 0
		start := time.Now()
		decision, err := s.Reserve(ctx, req)
		durations = append(durations, time.Since(start))
		if err != nil {
			t.Fatal(err)
		}
		if decision.AttemptID == uuid.Nil || decision.Replay {
			t.Fatalf("Reserve sample %d did not return a fresh attempt", i+1)
		}
	}
	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	// Nearest rank, rounded up for non-integral ranks.
	percentile := func(p int) time.Duration { return durations[(n*p-1)/100] }
	p95 := percentile(95)
	t.Logf("budget Reserve n=%d p50=%s p95=%s p99=%s", n, percentile(50), p95, percentile(99))
	if p95 >= 25*time.Millisecond {
		msg := fmt.Sprintf("budget Reserve p95=%s target<25ms in local PostgreSQL LAN-profile fixture", p95)
		fmt.Println("::warning::" + msg)
		if os.Getenv("OUF_PERF_GATE") == "1" {
			t.Fatal(msg)
		}
	}
}
