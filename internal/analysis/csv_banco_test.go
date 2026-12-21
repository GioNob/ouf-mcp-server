package analysis

import (
	"encoding/csv"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

var bancoWord = regexp.MustCompile(`[\pL\pN]+`)

func bancoGrams(s string) map[string]bool {
	g := map[string]bool{}
	for _, w := range bancoWord.FindAllString(strings.ToLower(s), -1) {
		r := []rune("  " + w + " ")
		for i := 3; i <= len(r); i++ {
			g[string(r[i-3:i])] = true
		}
	}
	return g
}
func bancoSimilar(a, b map[string]bool) bool {
	n := 0
	for k := range a {
		if b[k] {
			n++
		}
	}
	return n*10 >= 3*(len(a)+len(b)-n)
}

// The mirror has no publication state. Treat its classes and properties as active,
// using labels, comments and named RDF references as the searchable projection.
func TestBanco(t *testing.T) {
	base := os.Getenv("OUF_BANCO")
	if base == "" {
		t.Skip("set OUF_BANCO to the offline fixture directory")
	}
	open := func(p string) *os.File {
		f, e := os.Open(filepath.Join(base, p))
		if e != nil {
			t.Fatal(e)
		}
		t.Cleanup(func() { f.Close() })
		return f
	}
	const session = "sessioni/A-201900/"
	c := csv.NewReader(open(session + "dati.csv"))
	c.Comma = ';'
	cols, e := c.Read()
	if e != nil {
		t.Fatal(e)
	}
	cols[0] = strings.TrimPrefix(cols[0], "\ufeff")
	var plan struct {
		Meaning map[string]string
		Search  map[string][]string
	}
	log := json.NewDecoder(open(session + "registro.jsonl"))
	for log.More() {
		if e := log.Decode(&plan); e != nil {
			t.Fatal(e)
		}
	}
	d, items, _ := csvFixture(t)
	d.RowClass.ClassRef = "https://w3id.org/italia/onto/School/PuntoDiErogazioneDelServizio"
	var columns []TableReviewItem
	var j CSVTerms
	item := items[0]
	for _, col := range cols {
		item.Name = col
		item.Search.SearchCatalog = d.Start.CSV.Pin.SearchVersion()
		item.Search.Intent = plan.Meaning[col]
		item.Search.SearchedIntents = plan.Search[col]
		columns = append(columns, item)
		j = CSVTerms{Stage: "ASSESS"}
		j.beginCatalogSearch(d, item)
		t.Log(col, j.Frontier.Queries)
	}
	item = columns[2]
	j = CSVTerms{Stage: "ASSESS"}
	j.beginCatalogSearch(d, item, columns...)
	t.Log("linked values", j.Frontier.LeafQueries)
	type entry struct {
		term              csvCatalogTerm
		labels            []string
		words, iri, local map[string]bool
	}
	var entries []entry
	parents := map[string][]string{}
	refs := regexp.MustCompile(`#(domain|range|subClassOf)> <([^>]+)>`)
	dec := json.NewDecoder(open("ontopia/696a5b5-3631fc8-default/resources.json"))
	if _, e := dec.Token(); e != nil {
		t.Fatal(e)
	}
	for dec.More() {
		var r struct {
			URI, Type, RDF   string
			Labels, Comments map[string][]string
		}
		if e := dec.Decode(&r); e != nil {
			t.Fatal(e)
		}
		if r.Type != "PROPERTY" && r.Type != "CLASS" {
			continue
		}
		a := entry{words: map[string]bool{}}
		x := &a.term
		x.SemanticID = r.URI
		x.ArtifactType = r.Type
		x.Label = map[string]string{}
		for _, m := range refs.FindAllStringSubmatch(r.RDF, -1) {
			switch m[1] {
			case "domain":
				x.Definition.DomainRefs = append(x.Definition.DomainRefs, m[2])
			case "range":
				x.Definition.RangeRefs = append(x.Definition.RangeRefs, m[2])
			case "subClassOf":
				parents[r.URI] = append(parents[r.URI], m[2])
			}
		}
		for k, v := range r.Labels {
			x.Label[k] = strings.Join(v, " ")
			a.labels = append(a.labels, v...)
		}
		labels := slices.Clone(a.labels)
		for _, v := range r.Comments {
			a.labels = append(a.labels, v...)
		}
		for _, v := range a.labels {
			for _, w := range bancoWord.FindAllString(strings.ToLower(v), -1) {
				a.words[w] = true
			}
		}
		a.labels = labels
		a.iri = bancoGrams(r.URI)
		a.local = bancoGrams(r.URI[strings.LastIndexAny(r.URI, "/#")+1:])
		entries = append(entries, a)
	}
	via := func(arg any, refs []string) string {
		if arg == nil {
			return "-"
		}
		queue := []string{arg.(string)}
		for i := 0; i < len(queue); i++ {
			v := queue[i]
			if slices.Contains(refs, v) {
				return v
			}
			for _, p := range parents[v] {
				if !slices.Contains(queue, p) {
					queue = append(queue, p)
				}
			}
		}
		if slices.Contains(refs, "http://www.w3.org/2002/07/owl#Thing") {
			return "http://www.w3.org/2002/07/owl#Thing"
		}
		return ""
	}
	search := func(args csvObject) (out []csvCatalogTerm, err error) {
		q := strings.ToLower(args["q"].(string))
		g := bancoGrams(q)
		words := bancoWord.FindAllString(q, -1)
		for _, a := range entries {
			x := a.term
			if args["type"] != nil && args["type"] != x.ArtifactType {
				continue
			}
			if args["domain"] != nil && x.ArtifactType == "CLASS" {
				continue
			}
			if !strings.Contains(strings.ToLower(x.SemanticID), q) && !slices.ContainsFunc(a.labels, func(l string) bool { return strings.HasPrefix(strings.ToLower(l), q) }) && slices.ContainsFunc(words, func(w string) bool { return !a.words[w] }) && !bancoSimilar(g, a.iri) && !bancoSimilar(g, a.local) {
				continue
			}
			v := via(args["domain"], x.Definition.DomainRefs)
			if v == "" || via(args["range"], x.Definition.RangeRefs) == "" {
				continue
			}
			if v != "-" {
				x.ApplicableVia = v
			}
			out = append(out, x)
		}
		if len(out) > 0 && j.CatalogReads < 12 {
			t.Log(q, len(out), out[0].SemanticID)
		}
		return out, nil
	}
	old, _ := search(csvObject{"q": d.RowClass.ClassRef, "domain": d.RowClass.ClassRef})
	if len(old) < csvCatalogPage {
		t.Fatal("expected saturated URL probe", len(old))
	}
	f := j.Frontier
	for j.Stage != "ASSESS" || f.Direct {
		if j.Stage == "ASSESS" {
			f.Direct = false
			f.Head = 0
			f.Options = nil
			f.Truncated = f.Truncated || f.SeedTruncated
			j.transitionTerms(expandCatalog)
		} else if e := j.catalogSearchStep(d, item, search); e != nil {
			t.Fatal(e)
		}
	}
	t.Log(j.CatalogReads, len(f.Queue), len(f.Options), len(f.Gaps), f.Truncated)
	const clv = "https://w3id.org/italia/onto/CLV/"
	want := []csvCatalogHop{{clv + "hasAddress", clv + "Address"}, {clv + "hasCity", clv + "City"}}
	for _, o := range f.Options {
		if slices.Equal(o.Path, want) && o.Property.TermRef == "https://w3id.org/italia/onto/l0/name" && !f.Truncated {
			t.Log(o.Path, o.Property.TermRef)
			return
		}
	}
	t.Fatal("missing or incomplete path to the linked name")
}
