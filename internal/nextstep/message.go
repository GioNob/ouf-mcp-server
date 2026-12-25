package nextstep

import (
	"regexp"
	"slices"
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
		shown = shortNames(names, shown, width)
		n := -1
		msg = shownName.ReplaceAllStringFunc(text, func(string) string {
			n++
			return "«" + shown[n] + "»"
		})
	}
	return msg, runes(msg) <= limit
}

// shortNames keeps the start and the end of each name: the columns of a file
// often begin with the same words. Names that would still look the same stay
// as they are shown now.
func shortNames(names, shown []string, width int) []string {
	short, whole, same := make([]string, len(names)), map[string]string{}, map[string]bool{}
	for n, name := range names {
		short[n] = name
		if r := []rune(name); len(r) > width {
			head := width / 2
			short[n] = string(r[:head]) + "…" + string(r[len(r)-(width-1-head):])
		}
		if first, ok := whole[short[n]]; ok && first != name {
			same[short[n]] = true
		}
		whole[short[n]] = name
	}
	for n := range short {
		if same[short[n]] {
			short[n] = shown[n]
		}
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
