package nextstep

import (
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// messageMax is the limit of the next-step contract, in characters. A longer
// message would replace the whole step with a stop for the operator.
const messageMax = 400

// messagePart is a piece of a message. The needed pieces tell what happened
// and what to do. An extra piece completes them when there is room.
type messagePart struct {
	text  string
	extra bool
}

func need(text string) messagePart  { return messagePart{text: text} }
func extra(text string) messagePart { return messagePart{text: text, extra: true} }

// fitMessage is the only rule that shortens a message:
//  1. the names between «» are shortened, never below 24 characters, so that
//     the names of our own buttons stay whole. Two names never look the same;
//  2. the extra pieces leave, one sentence at a time, starting from the last;
//  3. only for a text that nobody divided into pieces, the sentences in the
//     middle leave: the first tells the cause and the last the thing to do.
func fitMessage(limit int, parts ...messagePart) string {
	msg, ok := fitWhole(limit, parts...)
	if ok {
		return msg
	}
	list := sentences(msg)
	last := list[len(list)-1]
	for list = list[:len(list)-1]; len(list) > 0; list = list[:len(list)-1] {
		if msg = strings.Join(list, " ") + " " + last; runes(msg) <= limit {
			return msg
		}
	}
	if room := limit - runes(last) - 1; room > 24 {
		return clip(msg, room) + " " + last
	}
	return clip(last, limit)
}

// fitWhole applies the rule without touching the needed sentences. It returns
// the shortest text it can reach and whether that fits.
func fitWhole(limit int, parts ...messagePart) (string, bool) {
	msg, ok := fitNames(limit, parts...)
	if ok {
		return msg, true
	}
	parts = slices.Clone(parts)
	for n := len(parts) - 1; n >= 0; n-- {
		if !parts[n].extra {
			continue
		}
		for list := sentences(parts[n].text); len(list) > 0; {
			list = list[:len(list)-1]
			parts[n].text = strings.Join(list, " ")
			if msg, ok = fitNames(limit, parts...); ok {
				return msg, true
			}
		}
	}
	return msg, false
}

func joinParts(parts []messagePart) string {
	var texts []string
	for _, p := range parts {
		if text := strings.TrimSpace(p.text); text != "" {
			texts = append(texts, text)
		}
	}
	return strings.Join(texts, " ")
}

// fitNames shortens only the names.
func fitNames(limit int, parts ...messagePart) (string, bool) {
	text := joinParts(parts)
	msg, names := text, shownName.FindAllString(text, -1)
	for n, name := range names {
		names[n] = strings.Trim(name, "«»")
	}
	shown := names
	for _, width := range []int{100, 60, 40, 24} {
		if runes(msg) <= limit {
			return msg, true
		}
		shown = shortNames(names, width)
		n := -1
		msg = shownName.ReplaceAllStringFunc(text, func(string) string {
			n++
			return "«" + shown[n] + "»"
		})
	}
	return msg, runes(msg) <= limit
}

// shortNames keeps the start and the end of each name: the columns of a file
// often begin with the same words. Reserve literal names first. For a
// collision show the differing middle, then a number if still necessary.
func shortNames(names []string, width int) []string {
	short := make([]string, len(names))
	used, labels := map[string]string{}, map[string]string{}
	for _, name := range names {
		if runes(name) <= width {
			used[name], labels[name] = name, name
		}
	}
	for n, name := range names {
		if label, ok := labels[name]; ok {
			short[n] = label
			continue
		}
		r := []rune(name)
		head := width / 2
		label := string(r[:head]) + "…" + string(r[len(r)-(width-1-head):])
		if other, ok := used[label]; ok {
			at, prior := 0, []rune(other)
			for at < len(prior) && at < len(r) && prior[at] == r[at] {
				at++
			}
			start := min(max(0, at-head+1), len(r)-width+2)
			label = "…" + string(r[start:start+width-2]) + "…"
			for i := 1; ; i++ {
				if _, taken := used[label]; !taken {
					break
				}
				suffix := "…#" + strconv.Itoa(i)
				label = string(r[:width-runes(suffix)]) + suffix
			}
		}
		short[n], labels[name], used[label] = label, label, name
	}
	return short
}

// withPremise puts a premise before a message that is already complete. Only
// the premise is shortened, or left out: the message may name the columns that
// the person is about to confirm.
func withPremise(premise, msg string) string {
	msg = fitMessage(messageMax, need(msg))
	if short, ok := fitWhole(messageMax-runes(msg)-1, extra(premise)); ok && short != "" {
		return short + " " + msg
	}
	return msg
}

// fitList names as many items as it can, from all of them to one. The text of
// render must tell how many items it leaves out.
func fitList(limit, count int, render func(n int) []messagePart) (string, int) {
	// An item takes at least a quoted letter and a comma: more never fit.
	for n := min(count, limit/4); n > 1; n-- {
		if msg, ok := fitNames(limit, render(n)...); ok {
			return msg, n
		}
	}
	return fitMessage(limit, render(1)...), 1
}

// FitMessages applies the rule to a step that is about to leave the server, so
// that no message can break the contract, whoever wrote it.
func FitMessages(next Object) {
	fit := func(step Object) {
		for _, field := range []string{"userMessage", "intentHint"} {
			if text, ok := step[field].(string); ok && runes(text) > messageMax {
				step[field] = fitMessage(messageMax, need(text))
			}
		}
	}
	fit(next)
	switch options := next["alternatives"].(type) {
	case []Object:
		for _, option := range options {
			fit(option)
		}
	case []any:
		for _, option := range options {
			if step, ok := option.(Object); ok {
				fit(step)
			}
		}
	}
}

var shownName = regexp.MustCompile(`«[^«»]*»`)

func runes(s string) int { return utf8.RuneCountInString(s) }

func clip(s string, limit int) string {
	if r := []rune(s); len(r) > limit {
		return strings.TrimSpace(string(r[:limit-1])) + "…"
	}
	return s
}

// sentences never divides a name: a header may contain a full stop.
func sentences(text string) []string {
	var out []string
	r := []rune(strings.TrimSpace(text))
	start, quoted := 0, false
	for n, c := range r {
		switch {
		case c == '«':
			quoted = true
		case c == '»':
			quoted = false
		case !quoted && strings.ContainsRune(".?!", c) && n+2 < len(r) && r[n+1] == ' ' && !unicode.IsLower(r[n+2]):
			out = append(out, string(r[start:n+1]))
			start = n + 2
		}
	}
	return append(out, string(r[start:]))
}

// piece is a part of a message about published data. Its forms go from the
// longest to the shortest. Those after full say less: they are used only when
// the piece would leave the message. The lowest rank is the most important.
type piece struct {
	rank  int
	forms []string
	full  int // Zero: every form says all.
}

// The order of what a person needs: where to go, what to do, the numbers and
// then the explanations.
const (
	rankPage     = iota // The page that manages the data.
	rankVersion         // Publication or update.
	rankHeld            // Rows waiting for correction.
	rankAdvice          // What to do about this version.
	rankChanges         // New, ceased and retained objects.
	rankPublic          // The public address of the file.
	rankDo              // What the person must do, or must not do.
	rankRows            // Where the rows of the file went.
	rankInternet        // What is on the internet and what is not.
	rankCells           // The values left empty or in doubt.
	rankIntro           // What happened, in general.
	rankColumns         // How many columns are public.
	rankMore            // Everything else.
	rankLeast
)

func says(rank int, forms ...string) piece { return piece{rank: rank, forms: forms} }

// compose is the only rule for these messages. The pieces are in reading order:
//  1. everything is told, in its shortest form. While it does not fit, the
//     least important piece leaves;
//  2. what is left grows again, one form at a time, the most important first.
//
// An address is always whole. The second result tells which pieces are there.
func compose(limit int, pieces ...piece) (string, []bool) {
	at, order := make([]int, len(pieces)), make([]int, len(pieces))
	for n, p := range pieces {
		order[n], at[n] = n, len(p.forms)-1
		if p.full > 0 {
			at[n] = p.full - 1
		}
	}
	slices.SortStableFunc(order, func(a, b int) int { return pieces[a].rank - pieces[b].rank })
	join := func() string {
		var parts []messagePart
		for n, p := range pieces {
			if at[n] >= 0 && at[n] < len(p.forms) {
				parts = append(parts, need(p.forms[at[n]]))
			}
		}
		return joinParts(parts)
	}
	for _, n := range slices.Backward(order) {
		for runes(join()) > limit && at[n] < len(pieces[n].forms) {
			at[n]++
		}
	}
	for grown := true; grown; {
		grown = false
		for _, n := range order {
			if at[n] < 1 {
				continue
			}
			if at[n]--; runes(join()) > limit {
				at[n]++
			} else {
				grown = true
			}
		}
	}
	shown := make([]bool, len(pieces))
	for n, p := range pieces {
		shown[n] = at[n] >= 0 && at[n] < len(p.forms)
	}
	return join(), shown
}

// pageForms leads to an address with one of these invitations, or with fewer
// words when there is no room.
func pageForms(link string, invitations ...string) piece {
	p := piece{rank: rankPage}
	for _, words := range append(invitations, "Gestione: ", "") {
		p.forms = append(p.forms, words+link)
	}
	return p
}

const copyTurn = "apri il link, fai la scelta sulle copie, poi torna qui e scrivi «fatto»"
const copyLine = "\nAdesso: " + copyTurn
const doneTurn = "hai finito"
const doneLine = "\nAdesso: " + doneTurn

// Guide finishes the checked step only. Alternatives are button labels or
// instructions for the agent, never additional turns for the person.
func Guide(next Object) {
	msg, _ := next["userMessage"].(string)
	human, _ := next["human"].(Object)
	link, _ := human["reviewUrl"].(string)
	reason, _ := next["reasonCode"].(string)
	if CSVHuman(reason) && next["action"] != "BLOCKED" || reason == "CSV_FILE_CHANGED" || reason == "CSV_PROPOSAL_REQUIRED" || reason == "CSV_COMMAND_UNKNOWN" {
		return
	}
	turn := "aspetta, ti scrivo io qui"
	switch next["action"] {
	case "DONE":
		if (reason == "CSV_VISIBLE" || reason == "READ_VERIFIED") && strings.Contains(msg, referenceReviewPath) {
			// Loading is done, but the separate review remains actionable.
			return
		}
		turn = doneTurn
		switch reason {
		case "DOUBTS_ASSIGNED":
			turn = "non devi fare nulla"
		case "DOUBTS_PAGE":
			turn = "apri la scheda per decidere"
		case "DOUBTS_NOTICE":
			turn = "puoi chiedermi la scheda"
		}
	case "BLOCKED":
		turn = "rispondi qui a questa domanda sulla pratica"
		switch next["reasonCode"] {
		case "PRIVATE_INPUT_REQUIRED", "WAIT_START_UNAVAILABLE":
			turn = "rispondi qui a verifica conclusa"
		case "TABLE_REVIEW_DISABLED":
			turn = "scegli il file CSV da caricare"
		case BackgroundWait:
			turn = "ouf continua da solo in sottofondo. Non devi rifare nulla. Puoi scrivere «come va?» quando vuoi."
			if options, _ := next["alternatives"].([]Object); len(options) == 1 && options[0]["tool"] == "ouf.wait" || lookup(next, "alternatives.0.tool") == "ouf.wait" {
				turn = "scrivi «come va?» per riprendere appena possibile. Non devi rifare nulla."
			}
		case CSVOtherWords:
			turn = "aspetta, ti scrivo io qui"
		case "CSV_PLAN_REQUIRED":
			if !strings.Contains(msg, "?") {
				turn = "aspetta, ti scrivo io qui"
			}
		case "REJECTED", "REVOKED", "CANCELLED":
			turn = doneTurn
		case "DESTINATION_REQUIRED", "BASE_CHANGED", "CSV_VERSION_RESPONSE_INVALID":
			turn = "rispondi qui a questa domanda sull’elenco"
			if reason == "DESTINATION_REQUIRED" && (link != "" || strings.Contains(msg, "https://")) {
				turn = "apri il link, scegli lì e poi torna in chat"
			}
		case "IDENTICAL_ROWS":
			if strings.Contains(msg, "https://") {
				turn = copyTurn
			} else {
				turn = "rispondi qui a questa domanda: vuoi rivedere la chiave?"
			}
		default:
			if next["actor"] == "OPERATOR" || next["actor"] == "HUMAN_THS" {
				turn = "rispondi qui a verifica conclusa"
			}
		}
	case "WAIT_FOR_HUMAN":
		if next["reasonCode"] == CSVHeaderWait {
			turn = "apri il link e conferma la prima riga. Riparto da solo."
			break
		}
		turn = "rispondi qui a questa domanda sulla pratica"
		if link != "" {
			task := "la scelta nella pagina"
			switch human["decisionKind"] {
			case "CHOOSE_FILE":
				task = "il caricamento del file"
			case "APPROVE_OR_REJECT", "APPROVE_EACH_ROW":
				task = "la revisione della proposta"
			}
			turn = "apri il link, fai " + task + ", poi torna qui e scrivi «fatto»"
		}
	}
	if next["action"] == "BLOCKED" && strings.HasSuffix(msg, " Non riparto da solo.") {
		turn = "rispondi qui a verifica conclusa"
	}
	line := "\nAdesso: " + turn
	msg = strings.TrimSuffix(msg, line)
	msg = strings.ReplaceAll(msg, "Adesso:", "Adesso –")
	room := messageMax - runes(line)
	if link != "" {
		msg = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(strings.Replace(msg, link, "", 1)), "Link:"))
		shown := "\nLink: " + link
		if runes(shown) < room {
			room -= runes(shown)
			msg = fitMessage(room, need(msg)) + shown
		} else if msg == "" {
			msg = "Il collegamento è nella scheda."
		} else {
			msg = fitMessage(room, need(msg))
		}
	} else if runes(msg) > room {
		msg = fitMessage(room, need(msg))
	}
	next["userMessage"] = strings.TrimSpace(msg) + line
}
