package nextstep

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

// The link takes the place of the words when both do not fit.
func TestCSVPublishedDataMessageLimit(t *testing.T) {
	const origin = "https://review.invalid"
	const practice = "12345678-4321-4321-8321-123456789012"
	const link = origin + "/trusted-human/published-data/?practice=" + practice
	const suffix = " Puoi vedere i dati qui: " + link
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", origin)
	limit := messageMax - runes(doneLine)
	for _, size := range []int{limit, limit + 1, 4000} {
		message := strings.Repeat("è", size-runes(suffix))
		next := apiDone("READ_VERIFIED", message, "SUCCEEDED")
		AddCSVSummary(next, practice, analysis.CSVSummary{CSVVisibility: analysis.CSVVisibility{Link: link}})
		msg := next["userMessage"].(string)
		if runes(msg) > messageMax || !strings.HasSuffix(msg, link) || size == limit && msg != message+suffix || size > limit+1 && msg != publishedBrief+suffix {
			t.Error(size, msg)
		}
	}
}

// Whatever the lengths are, the message holds in this order the page, what to
// do, the numbers and the explanations: nothing leaves while something less
// important is still there, and nothing leaves that would fit in fewer words.
func TestCSVSummaryOfAnyLength(t *testing.T) {
	const practice = "12345678-4321-4321-8321-123456789012"
	const path = "/trusted-human/published-data/?practice=" + practice
	r := rand.New(rand.NewPCG(638, 9))
	number := func() int64 {
		n := r.Int64N(1_000_000_000)
		for range r.IntN(9) {
			n /= 10
		}
		return n
	}
	full, lost := 0, map[string]int{}
	for turn := range 120_000 {
		// The host has labels, so that the address stays valid at any length.
		host := strings.Repeat("a", 1+r.IntN(60))
		maxHost := 300
		if turn >= 60_000 {
			maxHost = 190 // Leave room for the whole page even with the last label.
		}
		for wanted := r.IntN(maxHost); len(host) < wanted; {
			host += "." + strings.Repeat("b", 1+r.IntN(60))
		}
		origin := "https://" + host + ".invalid"
		t.Setenv("MCP_TABLE_REVIEW_ORIGIN", origin)
		page := origin + path
		if turn == 0 && !publishedDataLink(practice, page) {
			t.Fatal(page)
		}
		count := func() *int64 { n := number(); return &n }
		o := &analysis.CSVOutcome{Entered: number(), Held: number(), Copies: number(), NotRecords: number(), Excluded: number(), Unreadable: number(), Pending: number()}
		if r.IntN(3) == 0 {
			o.Columns = []analysis.CSVUnreadable{{Name: strings.Repeat("nome ", r.IntN(30)), Cells: number()}}
		}
		s := analysis.CSVSummary{Numbered: r.IntN(2) == 0, Outcome: o}
		if r.IntN(2) == 0 {
			n := int(number())
			s.PublicColumns = &n
		}
		if r.IntN(3) == 0 {
			s.ClosedByOther = time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)
		}
		public, address := "", page
		switch kind := r.IntN(8); kind {
		case 0:
			s.Link = page
		case 1:
			s.VisibilityURL = page
		case 2:
			s.VisibilityURL, s.OpenDataOff = page, true
		case 3:
			s.Passing, address = true, ""
		default:
			d := &analysis.CSVOpenData{Status: []string{"OFF", "ACTIVE", "HELD", "STOPPED"}[kind-4], ReviewURL: page, Rows: number()}
			if kind == 5 || kind == 6 {
				public = "https://open.invalid/" + strings.Repeat("x", r.IntN(200))
				d.URL, d.ExcludedByPerson, d.ToDecide = public, count(), count()
				if r.IntN(2) == 0 {
					d.ExcludedByRule = count()
				}
			}
			s.OpenData, s.Offered = d, r.IntN(2) == 0
		}
		held := o.Held
		reload, receipt := r.IntN(2) == 0, ""
		advice, brief := csvReloadAdvice, "Non ricaricare il file corretto."
		if r.IntN(2) == 0 {
			advice, brief = csvAdviceUpdate, "Se lo ricarichi, scegli di aggiornarlo."
		}
		msg := fmt.Sprintf("Con le tue autorizzazioni puoi leggere %d oggetti.", number())
		if reload && o.Held > 0 {
			receipt = heldReceipt(o.Held)
			msg = strings.TrimSuffix(msg, ".") + receipt
			if o.Entered > 0 {
				receipt = "" // The rows of the file say it.
			} else {
				o.Held = 0 // As the caller does: the receipt has told them.
			}
		}
		if reload {
			msg += advice
		}
		if turn >= 60_000 {
			c := &analysis.CSVVersionCounts{New: number(), Ceased: number(), Kept: number(), Recognized: number(), Returned: number(), HeldRows: held}
			c.Destination.Mode = []string{"NEW", "REPLACE"}[turn%2]
			s.VersionCounts = c
		}
		next := apiDone("READ_VERIFIED", msg, "SUCCEEDED")
		AddCSVSummary(next, practice, s)
		told := next["userMessage"].(string)
		if runes(told) > messageMax || strings.Contains(told, "  ") || told != strings.TrimSpace(told) {
			t.Fatal(runes(told), told)
		}

		// What the message must hold, from the most important, with the
		// shortest words for each.
		type wanted struct {
			name  string
			short int
			there bool
		}
		var list []wanted
		if address != "" {
			list = append(list, wanted{"page", runes(address), strings.HasSuffix(told, address)})
		}
		if c := s.VersionCounts; c != nil {
			verb := "pubblicato"
			if c.Destination.Mode == "REPLACE" {
				verb = "aggiornato"
			}
			list = append(list, wanted{"version", runes("Elenco " + verb + "."), strings.Contains(told, verb+".")})
			if held > 0 {
				rows := countedRows(held, "riga ferma", "righe ferme")
				list = append(list, wanted{"held", runes(rows + "."), strings.Contains(told, rows)})
			}
			if heldReceiptText.MatchString(told) || strings.Contains(told, "quarantena") ||
				strings.Count(told, " ferm") > 1 {
				t.Fatal("duplicate held rows", told)
			}
		} else if public != "" {
			list = append(list, wanted{"public", runes("Su internet: " + public + "."), strings.Contains(told, public)})
		}
		if reload {
			list = append(list, wanted{"reload", runes(brief), strings.Contains(told, strings.TrimSpace(advice)) || strings.Contains(told, brief)})
		}
		if address == "" {
			list = append(list, wanted{"later", 59, strings.Contains(told, "rileggere la pratica")})
		}
		if c := s.VersionCounts; c != nil {
			check := func(n int64, one, many string) {
				if n > 0 {
					short := countedRows(n, one, many) + "."
					long := countedRows(n, "oggetto "+one, "oggetti "+many)
					list = append(list, wanted{short, runes(short), strings.Contains(told, short) || strings.Contains(told, long)})
				}
			}
			check(c.New, "nuovo", "nuovi")
			check(c.Ceased, "cessato", "cessati")
			check(c.Kept, "conservato", "conservati")
		} else {
			if !s.ClosedByOther.IsZero() && address != "" && s.Link == "" {
				list = append(list, wanted{"closure", runes(csvClosurePiece(s.ClosedByOther).forms[1]), strings.Contains(told, "un collega")})
			}
			if receipt = strings.TrimPrefix(receipt, "; "); receipt != "" {
				list = append(list, wanted{"receipt", runes(receipt), strings.Contains(told, receipt)})
			}
			rows, short := csvRowsPiece(*o), 0
			if len(rows.forms) > 0 {
				short = runes(rows.forms[len(rows.forms)-1])
				there := true
				for _, n := range []int64{o.Entered, o.Held, o.Copies, o.NotRecords, o.Excluded} {
					there = there && (n == 0 || o.Entered == 0 || strings.Contains(told, fmt.Sprint(n, " ")))
				}
				if o.Entered == 0 {
					there = strings.Contains(told, rows.forms[0])
				}
				list = append(list, wanted{"rows", short, there})
			}
		}
		room := messageMax - runes(doneLine)
		for _, w := range list {
			if room -= w.short + 1; room+1 < 0 {
				break
			}
			if !w.there {
				t.Fatalf("%s is missing with room %d of %+v: %d %s", w.name, room, s, runes(told), told)
			}
		}
		if cells := csvCellsPiece(*o); len(cells.forms) > 0 && !strings.Contains(told, " "+strings.Fields(cells.forms[len(cells.forms)-1])[0]) {
			lost["cells"]++
			// Then nothing less important may remain in its place.
			if s.Numbered && strings.Contains(told, csvNumbered) && runes(cells.forms[len(cells.forms)-1]) <= runes(csvNumbered) {
				t.Fatal("an explanation took the place of a number", told)
			}
		}
		if s.Numbered && strings.Contains(told, csvNumbered) {
			full++
		}
	}
	if full == 0 || lost["cells"] == 0 {
		t.Fatal("the lengths do not reach both ends", full, lost)
	}
}

func TestCSVVersionSummaryLengths(t *testing.T) {
	const origin = "https://review.invalid"
	const practice = "12345678-4321-4321-8321-123456789012"
	const page = origin + "/trusted-human/published-data/?practice=" + practice
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", origin)
	counts := &analysis.CSVVersionCounts{New: 1}
	s := analysis.CSVSummary{CSVVisibility: analysis.CSVVisibility{Link: page}, VersionCounts: counts}
	message := func(advice string) string {
		next := apiDone("READ_VERIFIED", advice, "SUCCEEDED")
		AddCSVSummary(next, practice, s)
		msg := next["userMessage"].(string)
		t.Log(runes(msg), msg)
		return msg
	}
	if got := message(""); got != "L’elenco è stato pubblicato. 1 oggetto nuovo. Puoi vedere i dati qui: "+page {
		t.Fatal(got)
	}
	counts.Destination.Mode = "REPLACE"
	counts.HeldRows, counts.New, counts.Ceased, counts.Kept = 3, 4, 1, 2
	counts.Recognized, counts.Returned = 9, 1
	if got := message(csvAdviceUpdate); !strings.Contains(got, "9 oggetti riconosciuti. 1 oggetto rientrato.") {
		t.Fatal(got)
	}
	counts.New, counts.Recognized = 444, 1_000_000
	if got := message(csvAdviceUpdate); runes(got)+runes(doneLine) > messageMax || !strings.HasSuffix(got, page) || !strings.Contains(got, "444 oggetti nuovi") {
		t.Fatal(got)
	}
}

// The two messages of the review: a numbered list with large counts, and an
// address that leaves little room.
func TestCSVSummaryTellsAllInFewerWords(t *testing.T) {
	const practice = "12345678-4321-4321-8321-123456789012"
	const path = "/trusted-human/published-data/?practice=" + practice
	for name, tc := range map[string]struct {
		origin  string
		outcome analysis.CSVOutcome
		words   []string
	}{
		"numbered": {"https://api.banco.test:59443", analysis.CSVOutcome{Entered: 96_000, Held: 1200, NotRecords: 1400, Excluded: 1400, Unreadable: 1678, Pending: 1789},
			[]string{"96000 caricate", "1200 ferme", "1400 che non sono dati", "1400 escluse", "1678", "1789", csvNumbered}},
		"long address": {"https://" + strings.Repeat("a", 60) + "." + strings.Repeat("b", 60) + "." + strings.Repeat("c", 51) + ".invalid", analysis.CSVOutcome{Entered: 91234, Held: 1234, Copies: 1345, NotRecords: 1456, Excluded: 1567, Unreadable: 1678, Pending: 1789},
			[]string{"91234 caricate", "1234 ferme", "1345 copie", "1456 non sono dati", "1567 escluse"}},
	} {
		t.Setenv("MCP_TABLE_REVIEW_ORIGIN", tc.origin)
		link := tc.origin + path
		next := apiDone("CSV_VISIBLE", "Il caricamento è concluso e i dati sono pubblicati.", "SUCCEEDED")
		AddCSVSummary(next, practice, analysis.CSVSummary{CSVVisibility: analysis.CSVVisibility{Link: link}, Outcome: &tc.outcome, Numbered: true})
		msg := next["userMessage"].(string)
		if runes(msg) > messageMax || !strings.HasSuffix(msg, link) {
			t.Error(name, runes(link), runes(msg), msg)
		}
		for _, words := range tc.words {
			if !strings.Contains(msg, words) {
				t.Error(name, "missing", words, msg)
			}
		}
	}
}
