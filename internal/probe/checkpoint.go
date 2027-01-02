package probe

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"time"
)

// State contains only scheduling information. A policy or grant must
// always be obtained afresh after restart.
type State struct {
	Version           int64
	Failures          int
	Since, Due, Lease time.Time
}

func (s State) valid() bool {
	if s.Version < 0 || s.Failures < 0 {
		return false
	}
	if s.Failures == 0 {
		return s.Since.IsZero() && s.Due.IsZero()
	}
	return !s.Since.IsZero() && s.Due.After(s.Since)
}

type Store interface {
	ReadProbe(context.Context) (State, error)
	SaveProbe(context.Context, State) (bool, error) // replace only version-1
}

// Each process has an exclusive persistent directory. IAM additionally
// fences checks across replicas through the shared database.
type Journal struct {
	Path      string
	Shared    Store
	Available func() bool
}

const DataDir = "/var/lib/ouf-mcp"

func CheckDataDir() error {
	info, err := os.Lstat(DataDir)
	if err != nil || !info.IsDir() || info.Mode().Perm() != 0700 || !owned(info) {
		return fmt.Errorf("required private persistent directory %s, owner service user, mode 0700", DataDir)
	}
	f, err := os.CreateTemp(DataDir, ".write-test-*")
	if err != nil {
		return fmt.Errorf("persistent directory %s must be writable", DataDir)
	}
	if err = f.Close(); err != nil {
		return err
	}
	return os.Remove(f.Name())
}

func (j Journal) read() (State, error) {
	var s State
	if j.Path == "" {
		return s, nil
	}
	info, err := os.Lstat(j.Path)
	if errors.Is(err, os.ErrNotExist) {
		return s, nil
	}
	if err != nil || !info.Mode().IsRegular() || !owned(info) || runtime.GOOS != "windows" && info.Mode().Perm() != 0600 || info.Size() > 2048 {
		return s, errors.New("invalid probe file")
	}
	f, err := os.Open(j.Path)
	if err != nil {
		return s, err
	}
	defer f.Close()
	dec := json.NewDecoder(io.LimitReader(f, 2049))
	dec.DisallowUnknownFields()
	if dec.Decode(&s) != nil || dec.Decode(new(any)) != io.EOF || !s.valid() || s.Version == 0 {
		return State{}, errors.New("invalid probe checkpoint")
	}
	return s, nil
}

func (j Journal) write(s State) error {
	if j.Path == "" {
		return nil
	}
	dir := filepath.Dir(j.Path)
	f, err := os.CreateTemp(dir, ".probe-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	err = json.NewEncoder(f).Encode(s)
	if err == nil {
		err = f.Sync()
	}
	if e := f.Close(); err == nil {
		err = e
	}
	if err == nil {
		err = os.Rename(f.Name(), j.Path)
	}
	if err != nil || runtime.GOOS == "windows" {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func (o *Outage) restore(s State) {
	if s.Failures == 0 {
		o.threshold.Store(nil)
		return
	}
	at := s.Since.Add(24 * time.Hour)
	if s.Failures >= 128 {
		at = s.Since
	}
	o.threshold.Store(&at)
}

// No shared transaction survives a database call. A failed publication
// remains on disk with the version reserved by this process. It can only
// complete that very reservation, never overwrite a later result.
func (j Journal) claim(ctx context.Context, local State) (State, bool, error) {
	if j.Shared == nil {
		return local, !time.Now().Before(local.Due), nil
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	s, err := j.Shared.ReadProbe(ctx)
	if err != nil {
		return local, false, err
	}
	if !s.valid() {
		return local, false, errors.New("invalid shared probe record")
	}
	if local.Version > s.Version {
		if local.Version != s.Version+1 || s.Lease.IsZero() {
			return local, false, errors.New("probe generation mismatch")
		}
		ok, err := j.Shared.SaveProbe(ctx, local)
		if !ok || err != nil {
			return local, false, err
		}
		s = local
	}
	now := time.Now()
	if now.Before(s.Due) || now.Before(s.Lease) {
		return s, false, nil
	}
	claim := s
	claim.Version++
	claim.Lease = now.Add(15 * time.Second)
	ok, err := j.Shared.SaveProbe(ctx, claim)
	if !ok || err != nil {
		return s, false, err
	}
	return claim, true, nil
}

// Poll is for liveness dependencies only. The thresholds raise a single
// alert while low-frequency checks continue until recovery.
func (o *Outage) Poll(ctx context.Context, j Journal, interval time.Duration, check func(context.Context) error, again func(int, error) bool) {
	var s State
	var loaded, dirty bool
	faults := 0
	var wait time.Duration
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		if ctx.Err() != nil {
			return
		}
		failed := func() {
			faults++
			if faults == 1 {
				slog.Error("dependency checkpoint unavailable; checks paused")
			}
			wait = Delay(faults, nil)
		}
		if !loaded {
			var err error
			s, err = j.read()
			if err != nil {
				failed()
				continue
			}
			loaded = true
			o.restore(s)
		}
		if dirty {
			if j.write(s) != nil {
				failed()
				continue
			}
			dirty = false
		}
		// The database monitor owns its own durable retry schedule. Do
		// not probe it from IAM. Reconcile promptly once it comes back,
		// even if the IAM result on disk imposes a much longer pause.
		if j.Available != nil && !j.Available() {
			wait = 5 * time.Second
			continue
		}
		current, ok, err := j.claim(ctx, s)
		if err != nil {
			failed()
			continue
		}
		faults = 0
		if !ok {
			if current.Version != s.Version && (s.Failures > 0 || current.Failures > 0) {
				dirty = true
			}
			s = current
			o.restore(s)
			wait = max(time.Until(s.Due), time.Until(s.Lease))
			if wait <= 0 {
				wait = 5 * time.Second
			}
			if dirty {
				wait = 0
			}
			continue
		}
		s = current
		attempt, cancel := context.WithTimeout(ctx, 5*time.Second)
		err = check(attempt)
		cancel()
		if ctx.Err() != nil && errors.Is(err, context.Canceled) {
			return
		}
		now := time.Now().UTC()
		previous := s.Failures
		s = State{Version: s.Version + 1, Failures: s.Failures, Since: s.Since}
		wait = interval
		if err != nil {
			if s.Failures == 0 {
				s.Since = now
			}
			s.Failures++
			// A local, cheap check. A longer pause would outlast the outage, even across a restart.
			wait = DelayCapped(s.Failures, err, time.Minute)
			s.Due = now.Add(wait)
		} else {
			s.Failures = 0
			s.Since = time.Time{}
		}
		o.restore(s)
		// Write through on every outage change, including recovery. Do not
		// churn a healthy local disk for periodic successful probes.
		dirty = s.Failures > 0 || previous > 0
		if dirty && j.write(s) == nil {
			dirty = false
		}
		if j.Shared != nil {
			finish, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
			saved, e := j.Shared.SaveProbe(finish, s)
			stop()
			if e != nil || !saved {
				failed()
			}
		}
		if !again(s.Failures, err) {
			return
		}
		if dirty {
			failed()
		}
	}
}
