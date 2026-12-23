package analysis

import (
	"testing"

	"github.com/google/uuid"
)

func TestReviewAcceptsTheDerivedCSVModel(t *testing.T) {
	version, random := uuid.NewString(), uuid.NewString()
	derived := csvCommandKey([]any{readerContract, "batch"})
	for _, c := range []struct {
		id   string
		csv  bool
		want bool
	}{
		{random, false, true}, {random, true, true},
		{derived, true, true}, {derived, false, false},
		{version, true, false}, {uuid.Nil.String(), true, false}, {"model", true, false},
	} {
		if got := validReviewModel(c.id, version, c.csv); got != c.want {
			t.Errorf("%s csv=%v: %v", c.id, c.csv, got)
		}
	}
}
