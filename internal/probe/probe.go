package probe

import (
	"errors"
	"math/rand/v2"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"
)

type Failure struct {
	Err  error
	Hint string
}

func (f Failure) Error() string      { return f.Err.Error() }
func (f Failure) Unwrap() error      { return f.Err }
func (f Failure) RetryAfter() string { return f.Hint }

func Failed(err error, h http.Header) error {
	if len(h.Values("Retry-After")) != 1 {
		return err
	}
	return Failure{err, h.Get("Retry-After")}
}

// Outage exposes the existing probe's single alert even when the dependency
// needed to persist checkpoints is down. It never schedules a request.
type Outage struct{ threshold atomic.Pointer[time.Time] }

func (o *Outage) Observe(failures int) {
	if failures == 0 {
		o.threshold.Store(nil)
	} else if failures == 1 {
		at := time.Now().Add(24 * time.Hour)
		o.threshold.Store(&at)
	} else if failures == 128 && !o.Open() {
		at := time.Now()
		o.threshold.Store(&at)
	}
}

func (o *Outage) Open() bool {
	at := o.threshold.Load()
	return at != nil && !time.Now().Before(*at)
}

// Local availability checks only. Never replay a business operation here.
func Delay(failures int, err error) time.Duration {
	base := [...]time.Duration{5, 15, 60, 300, 900}[min(max(failures-1, 0), 4)] * time.Second
	wait := min(15*time.Minute, base+time.Duration(rand.Int64N(int64(base/5))))
	var hint interface{ RetryAfter() string }
	if errors.As(err, &hint) {
		raw := hint.RetryAfter()
		if n, e := strconv.ParseUint(raw, 10, 64); e == nil {
			return max(wait, time.Duration(min(n, uint64((1<<63-1)/time.Second)))*time.Second)
		}
		if date, e := http.ParseTime(raw); e == nil {
			return max(wait, time.Until(date))
		}
	}
	return wait
}
