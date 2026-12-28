package orchestration

import (
	"encoding/json"
	"log/slog"
)

// csvRowOutcome holds the counts of ouf.csv-row-outcome.v1. Every row of the
// file is in exactly one of the five.
type csvRowOutcome struct {
	Contract                                                   string
	Rows, Entered, Held, IdenticalCopies, NotRecords, Excluded *int64
}

type CSVRowCounts struct{ Rows, Entered, Held, IdenticalCopies, NotRecords, Excluded int64 }

// ReadRowOutcome accepts the object only whole: counts that do not add up
// would tell the person something false about the file.
func ReadRowOutcome(raw json.RawMessage) (CSVRowCounts, bool) {
	var out CSVRowCounts
	if len(raw) == 0 || string(raw) == "null" {
		return out, false
	}
	var reply csvRowOutcome
	valid := json.Unmarshal(raw, &reply) == nil && reply.Contract == "ouf.csv-row-outcome.v1"
	for _, field := range []struct {
		from *int64
		to   *int64
	}{{reply.Rows, &out.Rows}, {reply.Entered, &out.Entered}, {reply.Held, &out.Held}, {reply.IdenticalCopies, &out.IdenticalCopies}, {reply.NotRecords, &out.NotRecords}, {reply.Excluded, &out.Excluded}} {
		if valid = valid && field.from != nil && *field.from >= 0 && *field.from <= 999_999_999; valid {
			*field.to = *field.from
		}
	}
	if !valid || out.Rows != out.Entered+out.Held+out.IdenticalCopies+out.NotRecords+out.Excluded {
		slog.Warn("CSV_ROW_OUTCOME_IGNORED")
		return CSVRowCounts{}, false
	}
	return out, true
}
