package postgres

import (
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/probe"
)

func TestIAMProbeGeneration(t *testing.T) {
	ctx, admin, _, _, snapshot := analysisFixture(t, 1)
	sum, err := snapshot.Checksum()
	if err != nil {
		t.Fatal(err)
	}
	s, _ := isolatedTableDraftStore(t, ctx, admin, snapshot, sum)
	before, err := s.ReadProbe(ctx)
	if err != nil || before.Version != 0 {
		t.Fatal(before, err)
	}
	now := time.Now().UTC().Truncate(time.Microsecond)
	claim := probe.State{Version: 1, Lease: now.Add(15 * time.Second)}
	if ok, e := s.SaveProbe(ctx, claim); !ok || e != nil {
		t.Fatal(ok, e)
	}
	wait := probe.State{Version: 2, Failures: 1, Since: now, Due: now.Add(48*time.Hour + time.Nanosecond)}
	if ok, e := s.SaveProbe(ctx, wait); !ok || e != nil {
		t.Fatal(ok, e)
	}
	if ok, e := s.SaveProbe(ctx, probe.State{Version: 2}); ok || e != nil {
		t.Fatal("late success", ok, e)
	}
	got, e := s.ReadProbe(ctx)
	if e != nil || got.Due.Before(wait.Due) || !got.Since.Equal(now) || got.Failures != 1 || !got.Lease.IsZero() {
		t.Fatal(got, e)
	}
}
