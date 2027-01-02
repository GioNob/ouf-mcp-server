package main

import (
	"context"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/probe"
)

type dependency struct {
	ready   atomic.Bool
	outage  probe.Outage
	journal probe.Journal
}

func (d *dependency) watch(ctx context.Context, check func(context.Context) error, threshold int) {
	d.outage.Poll(ctx, d.journal, 30*time.Second, check, func(failures int, _ error) bool {
		if failures == 0 {
			d.ready.Store(true)
		} else if failures >= threshold {
			d.ready.Store(false)
		}
		return true
	})
}

func waitForSchema(ctx context.Context, check func(context.Context) error, j probe.Journal) {
	var outage probe.Outage
	outage.Poll(ctx, j, 30*time.Second, check, func(failures int, _ error) bool { return failures != 0 })
}

// once closes the server only until it can work for the first time. Later every tool
// answers for itself, and a person reads its own message instead of a bare 503.
func once(ready func() bool) func() bool {
	var opened atomic.Bool
	return func() bool {
		if !opened.Load() && ready() {
			opened.Store(true)
		}
		return opened.Load()
	}
}

func barrier(next http.Handler, ready func() bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/health/live" && r.URL.Path != "/health/ready" && r.URL.Path != "/metrics" && !ready() {
			w.Header().Set("Retry-After", "5")
			http.Error(w, "not ready", http.StatusServiceUnavailable)
			return
		}
		next.ServeHTTP(w, r)
	})
}
