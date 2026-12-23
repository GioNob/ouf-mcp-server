package analysis

import (
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

func TestCSVResultLimitFollowsTheRoute(t *testing.T) {
	for _, c := range []struct {
		id   string
		op   orchestration.RowOperation
		v2   bool
		want int64
	}{
		{csvRead, 0, false, 65536},
		{csvRead, 0, true, 1 << 20},
		{csvReview, 0, true, 1 << 20},
		{csvOpen, 0, true, 2 << 20},
		{csvRead, orchestration.RowRead, true, 2 << 20},
		{csvRead, orchestration.RowReconcile, false, 2 << 20},
		{csvReview, orchestration.RowPropose, true, 2 << 20},
	} {
		if got := csvResultLimit(c.id, c.op, c.v2, 1); got != c.want {
			t.Errorf("%s/%v v2=%v: %d, want %d", c.id, c.op, c.v2, got, c.want)
		}
	}
}
