package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/probe"
)

func TestDependencyRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var db dependency
		var down atomic.Bool
		down.Store(true)
		go db.watch(ctx, func(context.Context) error {
			if down.Load() {
				return errors.New("offline")
			}
			return nil
		}, 2)
		h := barrier(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) }), db.ready.Load)
		check := func(d time.Duration, want int) {
			time.Sleep(d)
			synctest.Wait()
			for _, path := range []string{"/mcp", "/health/live"} {
				w := httptest.NewRecorder()
				h.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
				expected := want
				if path == "/health/live" {
					expected = 204
				}
				if w.Code != expected {
					t.Fatalf("%s got %d want %d", path, w.Code, expected)
				}
			}
		}
		check(0, 503)
		down.Store(false)
		check(6*time.Second, 204)
		down.Store(true)
		check(31*time.Second, 204)
		check(6*time.Second, 503)
		check(48*time.Hour, 503)
		if !db.outage.Open() {
			t.Fatal("missing database incident")
		}
		down.Store(false)
		check(15*time.Minute, 204)
		if db.outage.Open() {
			t.Fatal("database incident still open")
		}
	})
}

func TestBarrierOpensOnceAndLeavesLaterOutagesToTheTools(t *testing.T) {
	ready := false
	h := barrier(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) }), once(func() bool { return ready }))
	for _, step := range []struct {
		ready bool
		want  int
	}{{false, 503}, {true, 204}, {false, 204}} {
		ready = step.ready
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("POST", "/mcp", nil))
		if w.Code != step.want {
			t.Fatalf("got %d want %d", w.Code, step.want)
		}
	}
}

func TestProbeDelayHonoursOnlyAUsableHint(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for hint, want := range map[string]time.Duration{"soon": 0, "120": 120 * time.Second, "7200": 2 * time.Hour, time.Now().Add(2 * time.Minute).UTC().Format(http.TimeFormat): 2 * time.Minute} {
			err := probe.Failed(errors.New("offline"), http.Header{"Retry-After": {hint}})
			for n, base := range []time.Duration{5, 15, 60, 300, 900} {
				d := probe.Delay(n+1, err)
				if d < max(want, base*time.Second) || d > max(want, min(15*time.Minute, base*time.Second*6/5)) {
					t.Fatal(hint, d)
				}
			}
		}
	})
}

func TestWorkerWaitsForSchema(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		calls := 0
		go func() {
			waitForSchema(ctx, func(context.Context) error { calls++; return errors.New("offline") }, probe.Journal{})
		}()
		time.Sleep(19 * time.Second)
		synctest.Wait()
		if calls != 2 {
			t.Fatal(calls)
		}
		cancel()
		synctest.Wait()
		time.Sleep(time.Hour)
		if calls != 2 {
			t.Fatal("retried after shutdown")
		}
	})
}

func TestWorkloadRejectsMissingLocalSecret(t *testing.T) {
	t.Setenv("MCP_OIDC_TOKEN_ENDPOINT", "https://issuer.invalid/token")
	t.Setenv("MCP_OIDC_CLIENT_ID", "workload")
	t.Setenv("MCP_OIDC_CLIENT_SECRET_FILE", t.TempDir()+"/missing")
	if _, err := workloadTokenSource(); err == nil {
		t.Fatal("missing local secret treated as an issuer outage")
	}
}
