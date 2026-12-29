package analysis

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestLegacyListIsNeverAChoice(t *testing.T) {
	lists, err := readCSVLists([]byte(`[{"name":"Scuole","reasonCode":"CSV_BEFORE_VERSIONS"}]`))
	if err != nil {
		t.Fatal(err)
	}
	var s CSVSelection
	s.offer(lists)
	q := s.question("job", "")
	if len(q.Options) != 1 || q.Options[0].Number != 0 || !q.LegacyLists {
		t.Fatal(q)
	}
	d := CSVDestination{Mode: "REPLACE", SourceID: "csv-" + uuid.NewString(), BasePracticeRef: uuid.NewString(), BasePublicationRef: "bundle"}
	mixed, err := readCSVLists(wire255([]any{map[string]string{"name": "Scuole", "reasonCode": "CSV_BEFORE_VERSIONS"}, seenList("Parchi", d)}))
	if err != nil {
		t.Fatal(err)
	}
	s.offer(mixed)
	q = s.question("job", "")
	if len(q.Options) != 2 || q.Options[0].Number != 1 || !q.LegacyLists || !s.choose("job", q.Options[0].Token) || *s.Selected != d {
		t.Fatal(q)
	}
}

func TestCSVVersionSelection(t *testing.T) {
	a := CSVDestination{Mode: "REPLACE", SourceID: "csv-" + uuid.NewString(), BasePracticeRef: uuid.NewString(), BasePublicationRef: "bundle-a"}
	b := CSVDestination{Mode: "REPLACE", SourceID: "csv-" + uuid.NewString(), BasePracticeRef: uuid.NewString(), BasePublicationRef: "bundle-b"}
	for _, list := range [][]CSVList{{seenList("Primo", a)}, {seenList("Primo", a), seenList("Secondo", b)}} {
		raw, _ := json.Marshal(list)
		options, err := readCSVLists(raw)
		if err != nil {
			t.Fatal(err)
		}
		s := CSVSelection{Revision: 1}
		s.offer(options)
		if s.Selected != nil || s.State != "DESTINATION_REQUIRED" {
			t.Fatal("automatic replacement")
		}
		token := s.token("job", a)
		if !s.choose("job", token) || *s.Selected != a || s.State != "DESTINATION_SELECTED" {
			t.Fatal("lost selection")
		}
		saved, _ := json.Marshal(s)
		var resumed CSVSelection
		if json.Unmarshal(saved, &resumed) != nil || *resumed.Selected != a {
			t.Fatal("restart")
		}
		fresh := a
		fresh.BasePublicationRef = "bundle-c"
		s = CSVSelection{Changed: true, Revision: 3}
		s.offer([]CSVList{{Destination: fresh}})
		if s.choose("job", token) || s.Selected != nil {
			t.Fatal("stale answer")
		}
		if !s.choose("job", s.token("job", CSVDestination{Mode: "NEW"})) || s.Selected.Mode != "NEW" {
			t.Fatal("explicit NEW")
		}
	}
	for _, raw := range []string{"null", "{}", `[{"name":"A","destination":{"mode":"NEW"}}]`, `[{"destination":{},"name":"A","key":"private"}]`, `[{"name":"A","name":"B"}]`} {
		if _, err := readCSVLists([]byte(raw)); err == nil {
			t.Fatal(raw)
		}
	}
	for _, changed := range []bool{false, true} {
		s := CSVSelection{Changed: changed}
		s.offer([]CSVList{})
		if s.Selected != nil || s.State != "DESTINATION_REQUIRED" || !s.choose("file", s.question("file", "").Options[0].Token) {
			t.Fatal("empty list after change", s)
		}
	}
	p := Profile{AssetID: uuid.NewString(), ProfileID: uuid.NewString(), Version: 1, UnitRef: "table:0", SchemaHash: "sha256:" + strings.Repeat("a", 64)}
	key := func(d CSVDestination) any { return csvCreate(p, "tenant", d)["commandKey"] }
	if key(a) != key(a) || key(a) == key(b) || key(a) == key(CSVDestination{Mode: "NEW"}) || key(a) == csvCreate(p, "tenant")["commandKey"] {
		t.Fatal("idempotency")
	}
	b = a
	b.BasePublicationRef = "changed"
	if key(a) == key(b) {
		t.Fatal("base omitted")
	}
}
func TestCSVVersionWait(t *testing.T) {
	now := time.Now().UTC()
	s := CSVSelection{Attempts: 1, Deadline: now.Add(24 * time.Hour)}
	s.pause(now, now.Add(2*time.Hour))
	if s.Due.Before(now.Add(2*time.Hour)) || s.State == "BLOCKED" {
		t.Fatal(s)
	}
	s.Attempts = MaxRetryAttempts
	s.pause(now, time.Time{})
	if s.State != "WAITING" || !s.Due.Equal(now.Add(15*time.Minute)) {
		t.Fatal("attempts")
	}
	s = CSVSelection{Attempts: 1, Deadline: now.Add(time.Hour)}
	s.pause(now, now.Add(2*time.Hour))
	if s.State != "WAITING" || !s.Due.Equal(now.Add(2*time.Hour)) {
		t.Fatal("deadline")
	}
}

func TestMixedDestinations780(t *testing.T) {
	a, b, c := listed("A"), listed("B"), listed("C")
	b.VisibleSince = "invalid"
	lists, err := readCSVLists(wire255([]CSVList{a, b, c}))
	if err == nil || len(lists) != 2 || lists[0].Destination != a.Destination || lists[1].Destination != c.Destination {
		t.Fatal("valid siblings lost")
	}
}
