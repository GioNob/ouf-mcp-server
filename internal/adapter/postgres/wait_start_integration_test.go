package postgres

import (
	"crypto/sha256"
	"os"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/google/uuid"
)

func TestWaitStartRestartAndConcurrency(t *testing.T) {
	ctx, s, _ := controlStore(t)
	id := sha256.Sum256([]byte(uuid.NewString()))
	now := time.Now().UTC().Truncate(time.Microsecond)
	type result struct {
		start time.Time
		err   error
	}
	replies := make(chan result, 8)
	for i := range cap(replies) {
		go func() {
			start, err := s.FirstWaitStart(ctx, id, now.Add(time.Duration(i)*time.Microsecond))
			replies <- result{start, err}
		}()
	}
	signer, err := nextstep.NewSigner(make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	var first time.Time
	for range cap(replies) {
		r := <-replies
		if r.err != nil || r.start.Before(now) || r.start.After(now.Add(7*time.Microsecond)) || !first.IsZero() && !r.start.Equal(first) {
			t.Fatal(r)
		}
		clock := now
		e := nextstep.Engine{Signer: signer, Now: func() time.Time { return clock }, FirstWaitStart: func([32]byte, time.Time) (time.Time, error) {
			clock = now.Add(8 * time.Microsecond)
			return r.start, r.err
		}}
		if !e.WithAnalysisStart("analysis", time.Time{}).WaitStarted.Equal(r.start) {
			t.Fatal("concurrent start rejected")
		}
		first = r.start
	}
	_, err = s.Pool().Exec(ctx, `insert into ouf_mcp.wait_start select sha256(($1::text || n::text)::bytea),clock_timestamp() from generate_series(1,4097) as n`, uuid.NewString())
	if err != nil {
		t.Fatal(err)
	}
	s.Close()
	restarted, err := Open(ctx, os.Getenv("MCP_TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Close()
	got, err := restarted.FirstWaitStart(ctx, id, now.Add(6*time.Hour))
	if err != nil || !got.Equal(first) {
		t.Fatal(got, first, err)
	}
}
