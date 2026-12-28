package nextstep

import (
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/codelistv2"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

// A generated message. The text keep must survive any shortening.
type messageCase struct {
	name, keep string
	next       Object
}

// messageScale gives every field of a message its value: short, or the
// longest that the field accepts.
type messageScale struct {
	columns int
	count   int64
	field   func(n, limit int) string
}

var shortScale = messageScale{columns: 1, count: 2, field: func(n, _ int) string { return fmt.Sprintf("Campo %d", n) }}

// Headers have no limit of their own. They may contain full stops.
var longScale = messageScale{columns: 256, count: math.MaxInt64, field: func(n, limit int) string {
	return string([]rune(fmt.Sprintf("Cod. %d ", n) + strings.Repeat("Descrizione estesa. ", limit/10+1))[:limit])
}}

const headerSize = 600

func (s messageScale) refs() (out []analysis.CSVColumnRef) {
	for n := range s.columns {
		out = append(out, analysis.CSVColumnRef{Ordinal: n, Name: s.field(n, headerSize), Node: s.field(n, headerSize)})
	}
	return out
}

func (s messageScale) names() (out []string) {
	for _, c := range s.refs() {
		out = append(out, c.Name)
	}
	return out
}

func (s messageScale) iri(n int) string {
	return "https://example.test/" + strings.ReplaceAll(s.field(n, headerSize), " ", "-")
}

func messageJSON(t *testing.T, target any, v any) {
	t.Helper()
	raw, err := json.Marshal(v)
	if err == nil {
		err = json.Unmarshal(raw, target)
	}
	if err != nil {
		t.Fatal(err)
	}
}

// messageCases runs every producer of the CSV path in every state.
func messageCases(t *testing.T, e Engine, s messageScale) (out []messageCase) {
	id, now := strings.Repeat("a", 64), e.clock()
	end := now.Add(time.Hour)
	add := func(name, keep string, next Object) {
		if next != nil {
			out = append(out, messageCase{name, keep, next})
		}
	}
	refs, names := s.refs(), s.names()
	cmd := analysis.CSVCommand{AnalysisID: id, ExpectedRevision: 7, CommandKey: uuid.NewString(), Reading: analysis.CSVReading{Grain: "Riga", Reason: "Identità", Key: []string{"id"}}}
	plan := &cmd.Reading
	schemes := []analysis.CodelistScheme{{Label: s.field(1, 256)}, {Label: s.field(2, 256)}}

	// A journal stopped or at work on a column with a missing relation.
	journal := func(relation bool) *analysis.CSVTerms {
		j := &analysis.CSVTerms{Stage: "CHANGE", Command: cmd, Limit: 100}
		if relation {
			hops := []Object{{"Class": "urn:a"}, {"Class": "urn:b"}}
			messageJSON(t, j, Object{"Mirror": Object{}, "CatalogLabels": Object{"urn:a": s.field(1, 256), "urn:b": s.field(2, 256)},
				"Frontier": Object{"Column": names[0], "Checked": s.columns, "Head": s.columns, "Gaps": []Object{{"Path": hops}}}})
		}
		return j
	}
	draft := func(attempts int) analysis.TableDraft {
		d := analysis.TableDraft{AnalysisID: id, ReviewID: uuid.NewString(), Revision: 7, Phase: "DRAFT", Start: analysis.BatchStart{CSV: &analysis.CSVBinding{}}}
		d.RowClass.ClassRef = "urn:test:Cosa"
		for _, c := range refs {
			d.Items = append(d.Items, analysis.TableItem{Ordinal: c.Ordinal, Name: c.Name, RemainingAttempts: attempts, Disposition: analysis.TableDisposition{Kind: "OPEN"}})
		}
		return d
	}

	// The practice, from the proposal to the published data.
	summaries := map[string][]analysis.CodelistSummary{"none": nil}
	for _, status := range []string{"AMBIGUOUS_SCHEME", "NO_MATCH", "INCOMPATIBLE", "NO_EVIDENCE", "STALE", "VERIFIED_PARTIAL"} {
		summaries["v1 "+status] = []analysis.CodelistSummary{{Field: names[0], Status: status}}
	}
	for _, status := range []string{"VERIFIED_PARTIAL", "ABSTAINED", "UNVERIFIED"} {
		n := s.count
		summaries["v2 "+status] = []analysis.CodelistSummary{{Field: names[0], Status: status, Contract: codelistv2.Contract, Aggregate: codelistv2.Summary{Status: status, Route: "IDENTIFIER", Reason: "INSUFFICIENT_SUPPORT",
			Rows: codelistv2.Counts{Total: n, Matched: n, Unmatched: n, Missing: n, Ambiguous: n / 4, Conflicting: n / 4, OutOfPeriod: n / 4}}}}
		counts := codelistv2.CountsV3{Total: n, Positive: n, Negative: n, Doubt: n, Missing: n}
		summaries["v3 "+status] = []analysis.CodelistSummary{{Field: names[0], Status: status, Contract: codelistv2.ContractV3, ThreeClasses: codelistv2.SummaryV3{Status: status, Rows: counts, Distinct: counts}}}
	}
	pin := analysis.CSVPin{SourceID: "source", PracticeRef: uuid.NewString(), Extensions: []string{"ouf.codelist.v2"}}
	for state := range csvMessages {
		for summary, list := range summaries {
			for _, reasons := range [][]string{nil, {"CSV_LOCAL_KEY_USAGE"}, {"CSV_RECORD_PROPERTY_REQUIRED"}, {analysis.TableAssessBindingStale}, {"NODE_KEY"}, {analysis.CSVNodeKeyRepeated}, {analysis.ErrRowNumberMixed.Error()}, {analysis.ErrRowNumberUsage.Error()}} {
				r := analysis.CSVRevision{State: state, Revision: 7, OwnerVersion: 3, CodelistSummaries: list, Reasons: reasons, Basis: json.RawMessage(`{"plan":{"nodes":[{"id":"n1"}]}}`), Confirmed: now, ReviewURL: "https://gateway.example.test/trusted-human/onboarding/" + uuid.NewString(), ReviewEnd: end, BasisHash: id, PublicationRef: "p", CanonicalType: "t"}
				_, next := e.CSVNext(id, pin, r, end)
				keep := ""
				if len(reasons) == 0 && (state == "PASS" || state == "IN_REVIEW") && !strings.HasPrefix(summary, "v1") {
					keep = csvMessages[state]
				}
				add(fmt.Sprintf("practice %s %s %v", state, summary, reasons), keep, next)
			}
		}
	}

	// The collection of the missing terms, and the stops it can reach.
	for _, stage := range []string{"PIN", "ASSESS", "SEARCH", "EXPAND", "DISCOVERY", "CONTEXT", "ADOPT", "VALIDATE", "ADD", "CHECK", "SUBMIT", "REVIEW", "READY"} {
		for n := range 16 {
			relation, missing, background, paused := n&1 != 0, n&2 != 0, n&4 != 0, n&8 != 0
			j := journal(relation)
			j.Stage, j.Background, j.Serial, j.ColumnsReady, j.ColumnsLeft, j.ChallengeEnd, j.BatchID = stage, background, s.count, s.columns, s.columns, end, uuid.NewString()
			j.Command.Reading.Nodes = json.RawMessage(`[{"id":"n1"}]`)
			r := analysis.CSVRevision{State: "CSV_TERMS", Revision: 7, Terms: j, BasisHash: id}
			if missing {
				j.Missing = make([]analysis.CSVTermUse, s.columns)
			}
			if paused {
				r.Due, j.ConsecutiveFailures = end, 1
			}
			_, next := e.CSVNext(id, pin, r, end)
			add(fmt.Sprintf("terms %s %d", stage, n), "", next)
		}
	}
	reasons := []string{analysis.NoFitCandidate, analysis.CSVSearchIncomplete, analysis.CSVLinkedChoice, analysis.CSVTermUnverifiable, analysis.CSVMeaningLookup, "CSV_TERMS_EXPIRED", "CSV_TERMS_REJECTED", "CSV_TERM_PROOF_REQUIRED", analysis.ErrCSVRowKey.Error()}
	for _, reason := range reasons {
		for n := range 32 {
			relation, key, spent, local, all := n&1 != 0, n&2 != 0, n&4 != 0, n&8 != 0, n&16 != 0
			j := journal(relation)
			j.Reason, j.Unproven = reason, s.iri(1)
			j.Missing = []analysis.CSVTermUse{{Ordinal: 0, Outcome: "REJECTED", CSVTerm: analysis.CSVTerm{SemanticID: "urn:refused"}}}
			if key {
				j.Command.Reading.Key = names[:1]
			}
			if local {
				j.PlanOption = plan
			}
			d := draft(map[bool]int{true: 0, false: 3}[spent])
			d.Terms = j
			if !all {
				d.Items = d.Items[:1]
			}
			for i := range d.Items[0].Disposition.Alternatives {
				d.Items[0].Disposition.Alternatives[i].Verdict = "FIT"
			}
			add(fmt.Sprintf("choice %s %d", reason, n), "", e.CSVTermAlternatives(d))
			_, next := e.CSVNext(id, pin, analysis.CSVRevision{State: "CSV_TERMS", Revision: 7, Terms: j}, end)
			add(fmt.Sprintf("stop %s %d", reason, n), "", next)
			if relation {
				choice := analysis.CSVCatalogChoice{AssessRef: uuid.NewString(), Selection: id, Meaning: s.field(1, 240), Role: "Lo stesso oggetto descritto da «" + s.field(2, 45) + "»"}
				for _, choices := range [][]analysis.CSVCatalogChoice{{choice}, {choice, choice, choice, choice}} {
					add(fmt.Sprintf("catalog %s %d", reason, n), "", e.CSVCatalogChoicePage(id, d.ReviewID, 7, *j, choices, 0))
				}
			}
		}
	}

	// The questions on the draft.
	for n := range 128 {
		pipeline, planned, open, review, refused, offers, dated := n&1 != 0, n&2 != 0, n&4 != 0, n&8 != 0, n&16 != 0, n&32 != 0, n&64 != 0
		d := draft(map[bool]int{true: 3, false: 0}[open])
		d.Created = now
		d.CSVPrevious.HasProperty = true
		if pipeline {
			d.RowClass.Pipeline = &analysis.CSVPipeline{Stage: 8}
		}
		if planned {
			d.CSVPlan = plan
		}
		if review {
			d.CSVReviewColumns = refs[:min(len(refs), 8)]
		}
		if refused {
			d.Items[0].Disposition.ReasonCode = analysis.CSVCandidateRefused
		}
		if offers {
			for _, name := range names {
				d.CSVPrevious.VocabularyOffers = append(d.CSVPrevious.VocabularyOffers, analysis.CSVVocabularyOffer{Name: name, Schemes: schemes, Truncated: true})
			}
		}
		if dated {
			columns := Object{}
			for _, name := range names[:min(len(names), 8)] {
				columns[name] = Object{"type": "date"}
			}
			messageJSON(t, &d.Start.CSV.Source, Object{"projection": Object{"header": names, "columns": columns}})
		}
		for version, extensions := range map[string][]string{"v1": nil, "v2": {codelistv2.Contract}} {
			d.Start.CSV.Pin.Extensions = extensions
			add(fmt.Sprintf("draft %s %d", version, n), "", e.CSVDecision(d))
		}
	}
	for n := range 8 {
		d := draft(0)
		d.Phase = "CLASS_CHOICE"
		d.RowClass.ClassRef, d.RowClass.Hint = "", s.field(1, 256)
		if n&1 != 0 {
			d.RowClass.Reason, d.RowClass.Hint = analysis.CSVCandidateRefused, ""
			if n&4 != 0 {
				d.RowClass.Refusal = &analysis.OwnerRefusal{Status: 409, Code: s.field(3, 64)}
			}
		}
		if n&2 != 0 {
			for i := range 5 {
				definition, _ := json.Marshal(Object{"text": s.field(1, headerSize)})
				d.RowClass.Candidates = append(d.RowClass.Candidates, analysis.TableClassCandidate{ClassRef: s.iri(1) + fmt.Sprint(i), Published: json.RawMessage("null"), Definition: definition})
			}
		}
		add(fmt.Sprintf("class %d", n), "", e.CSVDecision(d))
		for _, code := range []error{analysis.ErrCSVClassNotOffered, analysis.ErrCSVClassReason, analysis.ErrCSVClassRepeated} {
			add("class refused "+code.Error(), "", e.CSVClassRefused(d, code.Error()))
		}
		add("column refused", "", e.CSVColumnRefused(d, 0, analysis.ErrCSVLocalTerm.Error()))
	}
	for options := range 6 {
		d := draft(3)
		for n := range d.Items {
			v := analysis.TableDisposition{Kind: "CANDIDATE", ReasonCode: analysis.CSVMeaningRequired}
			for range options {
				v.MeaningOptions = append(v.MeaningOptions, analysis.CSVMeaningOption{TermRef: s.iri(1), AssessRef: uuid.NewString(), CSVMeaningText: analysis.CSVMeaningText{Label: s.field(1, 90), Definition: s.field(2, 130), FromCatalog: true}})
			}
			d.Items[n].Disposition, d.Items[n].Reading = v, s.field(n, 200)
		}
		add(fmt.Sprintf("meaning %d", options), "", e.CSVMeaningDecision(d))
		add(fmt.Sprintf("meaning short %d", options), "", e.CSVMeaningDecision(d, 8))
	}
	for _, refusal := range []string{"", s.field(1, 80)} {
		d := draft(3)
		for _, c := range refs[:min(len(refs), analysis.OtherWordsWidth)] {
			if refusal != "" {
				c.Refusal = analysis.ColumnRefusal{Label: refusal, Code: "VALUE_EVIDENCE_MISSING"}.Text()
			}
			d.OtherWordsColumns, d.RefusedColumns = append(d.OtherWordsColumns, c), append(d.RefusedColumns, c)
		}
		add("other words", "Non devi fare nulla", e.meaningPlan(d, Object{}))
		d.OtherWordsColumns = nil
		add("refused columns", "", e.meaningPlan(d, Object{}))
	}
	add("unrecognized", "Preparo la scheda", ManualBlock("CSV_REFUSED", unrecognizedMessage(names), "AGENT"))

	// The keys that the plan cannot use.
	causes := []error{nil, analysis.ErrRecordPropertyRequired, analysis.ErrLocalKeyUsage, analysis.ErrLocalKeyInvalid, analysis.ErrCSVKeyExcluded, analysis.ErrCSVVocabulary, analysis.ErrCSVPropertyRepeated, analysis.ErrCSVPropertyType, analysis.ErrCSVPropertyRule, analysis.ErrCSVPropertyAccess, analysis.ErrCSVNodeKey, analysis.ErrCSVNodeEvidence, analysis.ErrRowNumberMixed, analysis.ErrRowNumberUsage}
	for _, cause := range causes {
		for n := range 64 {
			key := &analysis.CSVKeyPropertyError{Cause: cause, Column: names[0], ReviewID: uuid.NewString(), ClassSearch: n&1 != 0, Combinable: n&2 != 0}
			key.Search.Missing, key.Search.OpenCount = names[:min(len(names), 8)], s.columns
			key.Search.HasProperty = n&4 != 0
			if n&8 != 0 {
				key.OtherPlan, key.OmitOther = &analysis.CSVReading{Grain: "Riga", Reason: "Identità", Key: names[:1]}, true
			}
			switch n >> 4 {
			case 1:
				key.Excluded, key.CanSearch = true, true
			case 2:
				key.LocalPlan, key.Intent = plan, s.field(1, 80)
			case 3:
				key.Repeated = []analysis.CSVColumnRef{refs[0], refs[len(refs)-1]}
				if cause == analysis.ErrCSVNodeKey || cause == analysis.ErrCSVNodeEvidence {
					key.Repeated, key.NodeColumns, key.NodePlan = nil, refs, plan
				}
			}
			add(fmt.Sprintf("key %v %d", cause, n), "", e.CSVKeyDecision(cmd, key, false))
		}
	}
	for _, fault := range []analysis.CSVRowKey{{Fault: analysis.RowKeyRepeats}, {Fault: analysis.RowKeyMissing}, {Fault: analysis.RowKeyRedundant}} {
		for _, unique := range [][]analysis.CSVColumnRef{nil, refs[:1], refs} {
			fault.Columns, fault.Unique = refs, unique
			add("row key", "Chiedi alla persona", e.CSVKeyDecision(cmd, &analysis.CSVKeyPropertyError{Cause: analysis.ErrCSVRowKey, RowKey: &fault, Combinable: len(unique) == 0}, false))
		}
	}

	for _, q := range []analysis.CSVKeyQuestion{{Rows: s.count}, {Rows: s.count, Other: names[0], OtherDistinct: s.count - 1}, {Rows: s.count, Other: names[0], OtherDistinct: s.count}} {
		q.NoCode = true
		add("no code", "Se non c’è, ouf numera le righe.", e.CSVKeyDecision(cmd, &analysis.CSVKeyPropertyError{Cause: analysis.ErrCSVRowKey, RowKey: &analysis.CSVRowKey{Question: &q}}, false))
		q.NoCode = false
		add("doubtful key", "", e.CSVKeyDecision(cmd, &analysis.CSVKeyPropertyError{Cause: analysis.ErrCSVRowKey, RowKey: &analysis.CSVRowKey{Columns: refs[:min(len(refs), 8)], Question: &q}}, false))
	}

	// The end of the practice.
	outcome := &analysis.CSVOutcome{Excluded: s.count, Unreadable: s.count, Pending: s.count}
	for _, c := range refs {
		outcome.Columns = append(outcome.Columns, analysis.CSVUnreadable{Name: c.Name, Cells: s.count})
	}
	done := apiDone("READ_VERIFIED", "Il caricamento è terminato.", "SUCCEEDED")
	AddCSVSummary(done, "", analysis.CSVSummary{Outcome: outcome})
	add("published", "", done)
	for name, o := range map[string]*analysis.CSVOutcome{"counts": outcome, "clean": nil} {
		numbered := apiDone("READ_VERIFIED", "Il caricamento è terminato.", "SUCCEEDED")
		AddCSVSummary(numbered, "", analysis.CSVSummary{Outcome: o, Numbered: true})
		add("published numbered "+name, "", numbered)
	}
	add("reserved", "", csvReserved("", analysis.CSVSummary{Outcome: outcome}))
	for capability := range rightNames {
		add("right "+capability, "", e.RightsHeld(id, capability, "AUTHORIZATION_DENIED"))
	}
	return out
}

func messagesOf(next Object) (out []string) {
	collect := func(step Object) {
		for _, field := range []string{"userMessage", "intentHint"} {
			if text, ok := step[field].(string); ok {
				out = append(out, text)
			}
		}
	}
	collect(next)
	options, _ := next["alternatives"].([]Object)
	for _, option := range options {
		collect(option)
	}
	return out
}

// Every message of the CSV path stays within the contract with the longest
// values of every field. The test does not run the last check of the server:
// each message must be complete before it.
func TestCSVMessagesWithTheLongestValues(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://gateway.example.test")
	check := contractCheck(t)
	settings := map[string][]string{
		"plain":            nil,
		"row numbers":      {manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CSVRowNumberSetting, manifest.CSVPublicLinksSetting},
		"codelist":         {manifest.CodelistSetting},
		"codelist 3":       {manifest.CodelistSetting, manifest.CodelistV2Setting, manifest.CodelistV3Setting},
		"codelist 3 links": {manifest.CodelistSetting, manifest.CodelistV2Setting, manifest.CodelistV3Setting, manifest.CSVPublicLinksSetting},
	}
	for _, name := range slices.Sorted(maps.Keys(settings)) {
		t.Run(name, func(t *testing.T) {
			e := csvTestEngine(t)
			for _, key := range settings[name] {
				t.Setenv(key, "true")
			}
			e.Signer, _ = NewSigner(make([]byte, 32))
			e.Binding, e.PollIntervalSeconds = []byte("person"), 5
			e.Valid = func(string, Object) bool { return true }
			e.Issue = func(r manifest.Rule, args, obs Object) Object {
				link, _ := obs["reviewUrl"].(string)
				if link == "" {
					link = "https://gateway.example.test/trusted-human/semantic/" + uuid.NewString()
				}
				return e.Signer.Issue(e.Binding, r, args, obs, OwnerLink(link, obs["expiresAt"].(string), time.Now()), time.Now())
			}
			broken := map[string]bool{}
			for scale, s := range map[string]messageScale{"short": shortScale, "long": longScale} {
				for _, c := range messageCases(t, e, s) {
					texts := messagesOf(c.next)
					CSVResumed(c.next) // It adds a sentence of its own.
					for _, text := range append(texts, messagesOf(c.next)...) {
						if text == "" || runes(text) > messageMax {
							family, _, _ := strings.Cut(c.name, " ")
							if key := scale + family; !broken[key] {
								t.Errorf("%s, %s: %d characters: %s", scale, c.name, runes(text), clip(text, 700))
							}
							broken[scale+family] = true
						}
					}
					if msg, _ := c.next["userMessage"].(string); !strings.Contains(msg, c.keep) {
						t.Errorf("%s, %s: the thing to do is lost: %s", scale, c.name, msg)
					}
					check(t, c.next)
				}
			}
		})
	}
}

// The premise about the missing relation never takes the place of the columns
// that the person has to decide on, and never breaks the contract.
func TestCSVRelationPremiseWithinTheLimit(t *testing.T) {
	check := contractCheck(t)
	e := csvTestEngine(t)
	title := func(n int) string { return fmt.Sprintf("Titolo %d ", n) + strings.Repeat("t", 51) }
	for _, c := range []struct {
		columns, size int
		had           bool
	}{{3, 24, false}, {8, 12, false}, {1, 60, true}, {3, 60, false}, {1, 5, false}} {
		j := &analysis.CSVTerms{Stage: "CHANGE", Reason: "NO_FIT_CANDIDATE", Command: analysis.CSVCommand{Reading: analysis.CSVReading{Key: []string{"codice"}}}}
		messageJSON(t, j, Object{"Mirror": Object{}, "CatalogLabels": Object{"urn:a": title(1), "urn:b": title(2)},
			"Frontier": Object{"HadRelation": c.had, "Gaps": []Object{{"Path": []Object{{"Class": "urn:a"}, {"Class": "urn:b"}}}}}})
		d := analysis.TableDraft{AnalysisID: strings.Repeat("a", 64), ReviewID: uuid.NewString(), Revision: 3, Terms: j}
		for n := range c.columns {
			name := fmt.Sprintf("c%d ", n) + strings.Repeat("x", c.size-3)
			d.Items = append(d.Items, analysis.TableItem{Ordinal: n, Name: name, RemainingAttempts: 3})
		}
		next := e.CSVTermAlternatives(d)
		msg := next["userMessage"].(string)
		if runes(msg) > messageMax || !strings.Contains(msg, "Posso lasciare fuori «c0 ") {
			t.Errorf("%+v: %d characters: %s", c, runes(msg), msg)
		}
		if c.size == 5 && !strings.HasPrefix(msg, j.RelationMessage()) {
			t.Errorf("the premise fits but is missing: %s", msg)
		}
		check(t, next)
	}
}

// The rule keeps the cause and the thing to do, and says how it shortened.
func TestFitMessage(t *testing.T) {
	name := "«" + strings.Repeat("Nome. Lungo ", 60) + "»"
	msg := fitMessage(messageMax, need("Manca una proprietà per "+name+"."), extra(strings.Repeat("Un dettaglio. ", 40)), need("Scegli una colonna."))
	if runes(msg) > messageMax || !strings.HasPrefix(msg, "Manca una proprietà per «Nome. Lungo") || !strings.HasSuffix(msg, "Scegli una colonna.") || !strings.Contains(msg, "…ome. Lungo »") {
		t.Fatal(msg)
	}
	next := Object{"userMessage": "Causa. " + strings.Repeat("Un dettaglio. ", 40) + "Azione.", "alternatives": []any{Object{"userMessage": strings.Repeat("x", 500)}}}
	FitMessages(next)
	msg = next["userMessage"].(string)
	if runes(msg) > messageMax || !strings.HasPrefix(msg, "Causa. ") || !strings.HasSuffix(msg, " Azione.") {
		t.Fatal(msg)
	}
	if got := runes(next["alternatives"].([]any)[0].(Object)["userMessage"].(string)); got > messageMax {
		t.Fatal(got)
	}
	if text := strings.Repeat("y", messageMax); fitMessage(messageMax, need(text)) != text {
		t.Fatal("a message within the limit has changed")
	}
}
