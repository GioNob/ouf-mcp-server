package orchestration

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
)

// The bodies come from the tests of Onboarding, on synthetic files.
func onboardingAnswers(t *testing.T) map[string]json.RawMessage {
	t.Helper()
	var out map[string]json.RawMessage
	raw, err := os.ReadFile("testdata/onboarding-held-rows.json")
	if err != nil || json.Unmarshal(raw, &out) != nil {
		t.Fatal(err)
	}
	return out
}

func TestKeyReturnKeepsOnlyTheCounts(t *testing.T) {
	const repeated, incomplete = "KEY_UNIQUENESS_OR_MINIMALITY", "KEY_INCOMPLETE"
	answers := onboardingAnswers(t)
	for name, c := range map[string]struct{ code, want string }{
		"key-first":  {repeated, `{"keys":[{"key":"sigla","entered":1,"rows":4,"better":"titolo","betterRows":4}]}`},
		"both":       {repeated, `{"keys":[{"key":"tipo","entered":0,"rows":4,"better":"codice","betterRows":3}]}`},
		"pair":       {repeated, `{"keys":[{"key":"a» e «b","entered":1,"rows":3,"better":"c","betterRows":3}]}`},
		"better-301": {repeated, `{"keys":[{"key":"quartiere","entered":0,"rows":301,"better":"codice","betterRows":293}]}`},
		"missing-1":  {incomplete, `{"missing":1,"missingKey":["via"],"rows":4}`},
		"missing-2":  {incomplete, `{"missing":2,"missingKey":["via"],"rows":4}`},
		// The same code, but the key itself is wrong: sending it again is useless.
		"invalid-key": {incomplete, ""},
	} {
		want := ""
		if c.want != "" {
			want = `{"code":"` + c.code + `","keyReturn":` + c.want + `}`
		}
		if got := string(RefusalCard(RowPropose, 422, c.code, answers[name])); got != want {
			t.Errorf("%s: %s", name, got)
		}
	}
	body := answers["key-first"]
	for name, got := range map[string][]byte{
		"another status":    RefusalCard(RowPropose, 409, repeated, body),
		"another operation": RefusalCard(RowReconcile, 422, repeated, body),
		"another code":      RefusalCard(RowPropose, 422, "GROUP_MISSING", body),
		"prose only":        RefusalCard(RowPropose, 422, repeated, []byte(`{"next":{"userMessage":"Con la chiave «sigla» entrano 1 righe su 4. Con «SENTINEL» ne entrerebbero 4."}}`)),
		"no text":           RefusalCard(RowPropose, 422, repeated, []byte(`{"code":"`+repeated+`"}`)),
		"not a text":        RefusalCard(RowPropose, 422, repeated, []byte(`{"next":{"userMessage":[1]}}`)),
		"huge count":        RefusalCard(RowPropose, 422, repeated, []byte(strings.Replace(string(body), `"rows":4`, `"rows":99999999999`, 1))),
	} {
		if got != nil {
			t.Error(name, string(got))
		}
	}
	// A key return that the owner writes by itself is not read.
	forged := `{"code":"CSV_ALL_ROWS_QUARANTINED","reviewUrl":"https://review.invalid/card","keyReturn":{"missing":3}}`
	if got := string(RefusalCard(RowPropose, 422, "CSV_ALL_ROWS_QUARANTINED", []byte(forged))); strings.Contains(got, "keyReturn") {
		t.Error(got)
	}
}

func TestKeyReturnGroupAlternatives(t *testing.T) {
	body := onboardingAnswers(t)["key-first"]
	var reply struct{ RowOutcome map[string]any }
	if err := json.Unmarshal(body, &reply); err != nil {
		t.Fatal(err)
	}
	q := reply.RowOutcome["questions"].([]any)
	var other map[string]any
	raw, _ := json.Marshal(q[0])
	json.Unmarshal(raw, &other)
	other["key"], other["alternative"] = []string{"other"}, "new"
	reply.RowOutcome["questions"], reply.RowOutcome["questionCount"] = append(q, other), 2
	raw, _ = json.Marshal(reply)
	k := readKeyReturn(keyRepeated, raw)
	if k == nil || !k.Page || len(k.Keys) != 2 || k.Keys[1].Better != "new" {
		t.Fatal(k)
	}
}
