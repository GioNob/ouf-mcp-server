package orchestration

import (
	"encoding/json"
	"regexp"
	"strconv"
)

// KeyReturn is what Onboarding says when it sends a proposal back, once, to
// ask the person about its keys. The code alone does not tell this question
// from a wrong key that the check has refused: the counts do.
type KeyReturn struct {
	Keys []KeyCount `json:"keys,omitempty"`
	// Rows without the code of a linked object that could be optional.
	Missing int64 `json:"missing,omitempty"`
}

// KeyCount compares the key of one group with the column that lets most rows
// in. Names of columns and counts of rows, never a cell.
type KeyCount struct {
	Key        string `json:"key"` // The columns as Onboarding joins them.
	Entered    int64  `json:"entered"`
	Rows       int64  `json:"rows"`
	Better     string `json:"better"`
	BetterRows int64  `json:"betterRows"`
}

const (
	keyRepeated   = "KEY_UNIQUENESS_OR_MINIMALITY"
	keyIncomplete = "KEY_INCOMPLETE"
	// One sentence for each group of the plan. The person reads the first.
	keyReturnGroups = 8
)

// The owner writes the counts only in its sentences. They are read here, and
// the sentences go no further. The reader checks the names against the plan.
var (
	keyCounts   = regexp.MustCompile(`Con la chiave «(.+?)» entrano (\d{1,9}) righe su (\d{1,9})\. Con «(.+?)» ne entrerebbero (\d{1,9})\.`)
	keyAbsences = regexp.MustCompile(`(?:^| )In (\d{1,9}) rig(?:a|he) manca il codice di un elemento collegato\.`)
)

func readKeyReturn(code string, body []byte) *KeyReturn {
	if code != keyRepeated && code != keyIncomplete {
		return nil
	}
	var reply struct{ Next struct{ UserMessage string } }
	if json.Unmarshal(body, &reply) != nil {
		return nil
	}
	count := func(digits string) int64 {
		n, _ := strconv.ParseInt(digits, 10, 64)
		return n
	}
	var out KeyReturn
	for _, m := range keyCounts.FindAllStringSubmatch(reply.Next.UserMessage, keyReturnGroups) {
		out.Keys = append(out.Keys, KeyCount{Key: m[1], Entered: count(m[2]), Rows: count(m[3]), Better: m[4], BetterRows: count(m[5])})
	}
	if m := keyAbsences.FindStringSubmatch(reply.Next.UserMessage); m != nil {
		out.Missing = count(m[1])
	}
	if code == keyRepeated && len(out.Keys) == 0 || code == keyIncomplete && out.Missing == 0 {
		return nil
	}
	return &out
}
