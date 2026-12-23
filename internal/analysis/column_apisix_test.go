package analysis

import (
	"bufio"
	"encoding/json"
	"os"
	"slices"
	"testing"
)

// Use the sanitized trace of a single successful APISIX run. One JSON
// object per line, in request order, with only path, status, arguments
// and the batch response body. Omit headers, identities and assess bodies.
func TestColumnMeaningAPISIXTwentyByFive(t *testing.T) {
	path := os.Getenv("OUF_TEST_COLUMN_APISIX_TRACE")
	if path == "" {
		t.Skip("requires a sanitized APISIX trace")
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal("trace unavailable")
	}
	defer f.Close()
	scanner := bufio.NewScanner(f)
	scanner.Buffer(nil, 512<<10)
	var batches []int
	var expected []columnResult
	var publication, root string
	var seen [20]int
	for scanner.Scan() {
		var entry struct {
			Path            string
			Status          int
			Arguments, Body json.RawMessage
		}
		if json.Unmarshal(scanner.Bytes(), &entry) != nil || entry.Status != 200 {
			t.Fatal("unexpected response")
		}
		switch entry.Path {
		case "/semantic/consultation/search-batch":
			var q columnRequest
			if json.Unmarshal(entry.Arguments, &q) != nil || q.Contract != columnContract || q.Depth != 3 || q.Limit != 5 || len(q.Intents) < 1 || len(q.Intents) > 8 || !CanonicalUUID(q.Publication) || !columnIRI(q.Class) {
				t.Fatal("wrong batch")
			}
			if len(batches) == 0 {
				publication, root = q.Publication, q.Class
			}
			if q.Publication != publication || q.Class != root {
				t.Fatal("mixed catalog")
			}
			for _, in := range q.Intents {
				if in.Title == "" || in.ID == "" || !csvDataType(in.Summary.Type) || in.Type != "PROPERTY" {
					t.Fatal("missing intent")
				}
			}
			rows, err := q.decode(entry.Body, 262144)
			if err != nil {
				t.Fatal("invalid batch response")
			}
			for _, row := range rows {
				if !row.Complete || len(row.Hits) != 5 {
					t.Fatal("requires five proposals per column")
				}
			}
			batches = append(batches, len(rows))
			expected = append(expected, rows...)
		case "/semantic/discovery/assess":
			var in TableAssessInput
			if json.Unmarshal(entry.Arguments, &in) != nil || !in.Valid() {
				t.Fatal("invalid assessment")
			}
			n := in.Target.Ordinal
			if n < 0 || n >= len(seen) || n >= len(expected) || seen[n] >= 5 {
				t.Fatal("unexpected assessment")
			}
			h := expected[n].Hits[seen[n]]
			if in.Target.SubjectRef != root || in.Candidate.TermRef != h.Revision || !slices.Equal(in.Target.Path, h.Path) || in.Target.Transform.ID != h.Reader {
				t.Fatal("assessment differs from ordered proposal", n)
			}
			seen[n]++
		default:
			t.Fatal("unexpected semantic operation")
		}
	}
	if scanner.Err() != nil || !slices.Equal(batches, []int{8, 8, 4}) {
		t.Fatal("incomplete trace")
	}
	for n, total := range seen {
		if total != 5 {
			t.Fatal("missing assessments", n)
		}
	}
}
