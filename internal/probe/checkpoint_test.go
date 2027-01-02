package probe

import (
	"context"
	"errors"
	"os"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

type memoryProbe struct {
	state   State
	offline atomic.Bool
}

func (m *memoryProbe) ReadProbe(context.Context) (State, error) {
	if m.offline.Load() {
		return State{}, errors.New("offline")
	}
	return m.state, nil
}
func (m *memoryProbe) SaveProbe(_ context.Context, s State) (bool, error) {
	if m.offline.Load() {
		return false, errors.New("offline")
	}
	if m.state.Version != s.Version-1 {
		return false, nil
	}
	m.state = s
	return true, nil
}

func TestProbeRestart(t *testing.T) {
	for _, mode := range []string{"database", "iam", "publication interrupted"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				j := Journal{Path: t.TempDir() + "/probe.json"}
				db := new(memoryProbe)
				if mode != "database" {
					j.Shared = db
				}
				var calls atomic.Int32
				check := func(context.Context) error {
					if calls.Add(1) == 1 {
						db.offline.Store(mode == "publication interrupted")
						return Failure{errors.New("PRIVATE"), "172800"}
					}
					return nil
				}
				again := func(_ int, _ error) bool { return true }
				run := func() (*Outage, context.CancelFunc) {
					ctx, cancel := context.WithCancel(t.Context())
					o := new(Outage)
					go o.Poll(ctx, j, time.Minute, check, again)
					synctest.Wait()
					return o, cancel
				}
				_, stop := run()
				time.Sleep(20 * time.Hour)
				stop()
				synctest.Wait()
				if mode == "iam" {
					j.Path = t.TempDir() + "/other.json"
				}
				db.offline.Store(false)
				o, stop := run()
				time.Sleep(4 * time.Hour)
				synctest.Wait()
				if !o.Open() || calls.Load() != 1 {
					t.Fatal("lost original outage", calls.Load())
				}
				time.Sleep(24*time.Hour - time.Second)
				synctest.Wait()
				if calls.Load() != 1 {
					t.Fatal("early check", calls.Load())
				}
				time.Sleep(time.Second)
				synctest.Wait()
				if calls.Load() != 2 || o.Open() {
					t.Fatal("recovery", calls.Load(), o.Open())
				}
				stop()
				synctest.Wait()
				_, stop = run()
				stop()
				synctest.Wait()
				if calls.Load() != 3 {
					t.Fatal("stale wait after recovery")
				}
			})
		})
	}
}

// The pause survives a restart, so its length is how long a person finds the
// service closed after the dependency is already back.
func TestProbeReturnsWithinAMinuteOrSoAfterALongOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var down atomic.Bool
		down.Store(true)
		j := Journal{Path: t.TempDir() + "/probe.json"}
		start := func(ctx context.Context) *Outage {
			o := new(Outage)
			go o.Poll(ctx, j, time.Minute, func(context.Context) error {
				if down.Load() {
					return errors.New("offline")
				}
				return nil
			}, func(int, error) bool { return true })
			return o
		}
		first, stop := context.WithCancel(ctx)
		start(first)
		time.Sleep(40 * time.Minute)
		stop()
		synctest.Wait()
		down.Store(false)
		start(ctx)
		time.Sleep(72 * time.Second)
		synctest.Wait()
		s, err := j.read()
		if err != nil || s.Failures != 0 {
			t.Fatal("still paused after the dependency returned", s, err)
		}
	})
}

func TestBrokenProbeFileBlocksChecks(t *testing.T) {
	j := Journal{Path: t.TempDir() + "/probe.json"}
	if err := os.WriteFile(j.Path, []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		go new(Outage).Poll(ctx, j, time.Minute, func(context.Context) error { t.Error("probe escaped"); return nil }, func(int, error) bool { return false })
		time.Sleep(time.Hour)
		cancel()
		synctest.Wait()
	})
}

func TestProbeFenceAndLateCompletion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		store := new(memoryProbe)
		j := Journal{Shared: store}
		first, ok, err := j.claim(ctx, State{})
		if err != nil || !ok {
			t.Fatal(first, err)
		}
		if _, ok, err = j.claim(ctx, State{}); err != nil || ok {
			t.Fatal("concurrent owner")
		}
		time.Sleep(16 * time.Second)
		second, ok, err := j.claim(ctx, State{})
		if !ok || err != nil || second.Version <= first.Version {
			t.Fatal("orphaned reservation")
		}
		now := time.Now()
		pause := State{Version: second.Version + 1, Failures: 1, Since: now, Due: now.Add(48 * time.Hour)}
		if ok, err = store.SaveProbe(ctx, pause); !ok || err != nil {
			t.Fatal("not saved")
		}
		if ok, err = store.SaveProbe(ctx, State{Version: first.Version + 1}); ok || err != nil {
			t.Fatal("late success")
		}
		if got, ok, err := j.claim(ctx, State{}); ok || err != nil || got != pause {
			t.Fatal("wait bypassed", got)
		}
	})
}
