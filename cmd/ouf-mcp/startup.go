package main

import (
	"context"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/probe"
)

type dependency struct {
	ready  atomic.Bool
	outage probe.Outage
}

func (d *dependency) watch(ctx context.Context, check func(context.Context) error, threshold int) {
	poll(ctx, check, func(failures int) bool {
		d.outage.Observe(failures)
		if failures == 0 {
			d.ready.Store(true)
		} else if failures >= threshold {
			d.ready.Store(false)
		}
		return true
	})
}

func waitForSchema(ctx context.Context, check func(context.Context) error) {
	poll(ctx, check, func(failures int) bool { return failures != 0 })
}

func poll(ctx context.Context, check func(context.Context) error, again func(int) bool) {
	failures := 0
	for ctx.Err() == nil {
		attempt, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := check(attempt)
		cancel()
		wait := 30 * time.Second
		if err == nil {
			failures = 0
		} else {
			failures++
			wait = probe.Delay(failures, err)
		}
		if !again(failures) {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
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
