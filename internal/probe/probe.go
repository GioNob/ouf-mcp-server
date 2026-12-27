package probe

import (
	"errors"
	"math/rand/v2"
	"net/http"
	"strconv"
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

// Local availability checks only. Never replay a business operation here.
func Delay(failures int, err error) time.Duration {
	base := [...]time.Duration{5, 15, 60}[min(failures-1, 2)] * time.Second
	wait := base + time.Duration(rand.Int64N(int64(base/5)))
	var hint interface{ RetryAfter() string }
	if errors.As(err, &hint) {
		raw := hint.RetryAfter()
		if n, e := strconv.ParseUint(raw, 10, 64); e == nil {
			return max(wait, time.Duration(min(n, 300))*time.Second)
		}
		if date, e := http.ParseTime(raw); e == nil {
			return max(wait, min(time.Until(date), 5*time.Minute))
		}
	}
	return wait
}
