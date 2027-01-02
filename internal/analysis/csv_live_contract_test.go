package analysis

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

func TestExternalV2SourceInventory(t *testing.T) {
	f, _, _ := externalDocuments(t)
	page := f["page"].(csvObject)
	sources := []string{"ONTOPIA_MIRROR"}
	for n := range 16 {
		sources = append(sources, fmt.Sprintf("catalog-%c", 'a'+n))
	}
	check := func(ids []string) bool {
		page["sourceProviderIds"] = ids
		l := liveCatalogSearch{Stage: BatchStatus, RequestID: page["requestId"].(string), V2: &liveDiscovery{}}
		return l.observe(wire255(page), time.Now()) && l.candidates(wire255(page)) && len(l.Offers) == 1 && len(l.V2.Providers) == len(ids)
	}
	if !check(sources[:2]) || !check(sources) {
		t.Fatal("consulted mirror rejected")
	}
	if check(append(sources[1:], "extra")) || check([]string{"OTHER_MIRROR"}) {
		t.Fatal("unrecognized inventory")
	}
	c := page["candidates"].([]any)[0].(csvObject)
	c["providerId"] = "ONTOPIA_MIRROR"
	c["provenance"].([]any)[0].(csvObject)["providerId"] = "ONTOPIA_MIRROR"
	if check(sources) {
		t.Fatal("mirror became an external offer")
	}
}

func TestExternalV2EmptyReason(t *testing.T) {
	f, _, _ := externalDocuments(t)
	for _, field := range []string{"", "truncated", "excludedCandidates", "completedCandidateCount", "hasMore", "reasonCode", "nonempty"} {
		page := previewObject(wire255(f["page"]))
		page["reasonCode"] = "NO_CREDIBLE_CANDIDATE"
		if field != "nonempty" {
			page["candidateCount"], page["candidates"], page["adoptableCandidateIds"] = 0, []any{}, []any{}
		}
		if field != "" && field != "nonempty" {
			page[field] = map[string]any{"truncated": true, "excludedCandidates": map[string]int{"CANDIDATE_RDF_INVALID": 1}, "completedCandidateCount": 1, "hasMore": true, "reasonCode": "SEARCH_INCOMPLETE"}[field]
		}
		l := liveCatalogSearch{Stage: BatchStatus, RequestID: page["requestId"].(string), V2: &liveDiscovery{}}
		if !l.observe(wire255(page), time.Now()) || !l.candidates(wire255(page)) {
			t.Fatal("empty page", field)
		}
		l.Checked = len(l.Offers)
		l.finish("")
		if (l.V2.State == "NO_MATCH") != (field == "") || l.V2.noMatchRecorded() {
			t.Errorf("field %q: %s", field, l.V2.State)
		}
	}
}

func TestExternalV2AllPages(t *testing.T) {
	f, _, _ := externalDocuments(t)
	page := f["page"].(csvObject)
	l := &liveCatalogSearch{Stage: BatchCandidates, RequestID: page["requestId"].(string), V2: &liveDiscovery{}}
	page["candidateCount"] = 256
	c := page["candidates"].([]any)[0].(csvObject)
	for n := range 256 {
		id := uuid.NewString()
		provider := fmt.Sprintf("catalog-%c", 'a'+n/16)
		c["candidateId"], c["providerId"], c["canonicalUri"] = id, provider, fmt.Sprintf("https://v.invalid/ns/p%d", n)
		c["provenance"].([]any)[0].(csvObject)["providerId"] = provider
		page["sourceProviderIds"], page["adoptableCandidateIds"] = []string{provider}, []string{id}
		if n < 255 {
			page["nextCursor"] = uuid.NewString()
		} else {
			delete(page, "nextCursor")
		}
		if !l.candidates(wire255(page)) {
			t.Fatalf("candidate %d, cursors %d", n+1, len(l.V2.LastCursor))
		}
		if n == 127 {
			l = restartPipeline(t, &CSVPipeline{Columns: map[int]*csvColumnSearch{0: {Live: l}}}).Columns[0].Live
		}
	}
	if !l.V2.VerifiedPage || l.V2.Incomplete || len(l.Offers) != 256 || l.Stage != TableAssess {
		t.Fatal("missing last page")
	}
	l.Checked = 256
	l.finish("")
	if l.V2.State != "NO_MATCH" {
		t.Fatal(l.V2.State)
	}
	id := uuid.NewString()
	c["candidateId"], page["adoptableCandidateIds"] = id, []string{id}
	if l.candidates(wire255(page)) {
		t.Fatal("candidate 257")
	}
}

func TestExternalV2LongPoll(t *testing.T) {
	f, _, _ := externalDocuments(t)
	wait := f["waiting"].(csvObject)
	now := time.Date(2026, 12, 30, 10, 0, 0, 123456000, time.UTC)
	for _, seconds := range []int64{108000, 10_000_000_000, -1, 1<<63 - 1} {
		wait["pollAfterSeconds"] = seconds
		l := &liveCatalogSearch{Stage: BatchStatus, RequestID: wait["requestId"].(string), V2: &liveDiscovery{}}
		ok := l.observe(wire255(wait), now)
		if seconds < 0 || seconds == 1<<63-1 {
			if ok {
				t.Error("unrepresentable delay", seconds)
			}
			continue
		}
		want := time.Unix(now.Unix()+seconds, int64(now.Nanosecond())).UTC()
		if !ok || !l.Due.Equal(want) {
			t.Errorf("delay %d: %v, want %v", seconds, l.Due, want)
			continue
		}
		p := restartPipeline(t, &CSVPipeline{Stage: 8, Columns: map[int]*csvColumnSearch{0: {Stage: 8, Live: l}}})
		items := []TableReviewItem{{Ordinal: 0}}
		if p.nextLive(items, want.Add(-time.Nanosecond), nil) != -1 || p.nextLive(items, want, nil) != 0 {
			t.Fatal("poll time lost on restart")
		}
	}
}

func TestExternalV2ReplacementDuringWait(t *testing.T) {
	f, g, start := externalDocuments(t)
	now := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
	card := liveCard{ChallengeID: uuid.NewString(), Revision: 2, ExpectedVersion: 7, PublicationSetID: start.CSV.Pin.Catalog.PublicationSetID}
	card.ConfigurationHash, _ = rowHash(g["config"])
	l := &liveCatalogSearch{Started: now, Attempts: 177, V2: &liveDiscovery{Card: card}}
	metadata := wire255(g["metadata"])
	l.classify(orchestration.Result{Body: metadata}, start, 1, now, Scope{})
	wait := f["waiting"].(csvObject)
	wait["pollAfterSeconds"] = 108000
	if !l.observe(wire255(wait), now) {
		t.Fatal("owner wait")
	}
	p := &CSVPipeline{Stage: 8, Columns: map[int]*csvColumnSearch{1: {Stage: 8, Live: l}}}
	p.trackLive(1, "REQUEST", l, now)
	incident := p.LiveIncidents["PROVIDER:catalog-a"]
	items := []TableReviewItem{{Ordinal: 0}, {Ordinal: 1}}
	owner := &CSVRevision{LiveChallenge: uuid.NewString(), OwnerVersion: 8}
	if p.nextLive(items, now.Add(8*time.Hour), owner) != 1 {
		t.Fatal("replacement hidden behind poll")
	}
	card.ChallengeID, card.ExpectedVersion = owner.LiveChallenge, owner.OwnerVersion
	l.reclassify(card, "DISCOVERY_CARD_STALE", false)
	p = restartPipeline(t, p)
	l = p.Columns[1].Live
	if l.Attempts != 177 || !l.Started.Equal(now) || l.RequestID != "" || l.V2.Evidence.OperationID != "" || l.V2.Delivery != nil || l.V2.State != liveWaiting || len(l.V2.History) != 1 || incident.ID == "" || p.LiveIncidents["PROVIDER:catalog-a"] != incident {
		t.Fatal("lost history or incident")
	}
	l.classify(orchestration.Result{Body: metadata}, start, 1, now.Add(8*time.Hour), Scope{})
	if l.Stage != liveWaiting || l.prepareDelivery(start, "") {
		t.Fatal("old permission reused")
	}
	doc := previewObject(metadata)
	doc["classificationGeneration"], doc["operationId"] = json.Number("4"), uuid.NewString()
	delete(doc, "evidenceHash")
	doc["evidenceHash"], _ = rowHash(doc)
	l.classify(orchestration.Result{Body: wire255(doc)}, start, 1, now.Add(9*time.Hour), Scope{})
	if l.Stage != BatchRequest || p.nextLive(items, now.Add(29*time.Hour), owner) != -1 || p.nextLive(items, now.Add(30*time.Hour), owner) != 1 {
		t.Fatal("lost owner deadline")
	}
	card.ChallengeID, card.ExpectedVersion = uuid.NewString(), 9
	l.reclassify(card, "DISCOVERY_CARD_STALE", false)
	p = restartPipeline(t, p)
	l = p.Columns[1].Live
	doc["classificationGeneration"], doc["operationId"] = json.Number("5"), uuid.NewString()
	delete(doc, "evidenceHash")
	doc["evidenceHash"], _ = rowHash(doc)
	l.classify(orchestration.Result{Body: wire255(doc)}, start, 1, now.Add(16*time.Hour), Scope{})
	if l.Stage != BatchRequest || !l.Due.Equal(now.Add(30*time.Hour)) {
		t.Fatal("second renewal")
	}
	page := f["page"].(csvObject)
	if !l.observe(wire255(page), now.Add(30*time.Hour)) {
		t.Fatal("provider did not recover")
	}
	p.trackLive(1, "REQUEST", l, now.Add(30*time.Hour))
	if len(p.LiveIncidents) != 0 {
		t.Fatal("recovered provider still open")
	}
	l.stopDelivery("DISCOVERY_CARD_STALE")
	owner.LiveChallenge, owner.OwnerVersion = uuid.NewString(), 10
	if p.nextLive(items, now.Add(31*time.Hour), owner) != 1 {
		t.Fatal("stale checkpoint stranded")
	}
	l.stopDelivery("MEANING_ORIGIN_DENIED")
	if p.nextLive(items, now.Add(31*time.Hour), owner) != -1 {
		t.Fatal("denial revived")
	}
}

func TestExternalV2Bounds(t *testing.T) {
	for _, mode := range []string{"mirror", "page", "iri", "label"} {
		t.Run(mode, func(t *testing.T) {
			f, _, _ := externalDocuments(t)
			page := f["page"].(csvObject)
			c := page["candidates"].([]any)[0].(csvObject)
			read := func(size int) *liveCatalogSearch {
				raw := wire255(page)
				if size > 0 {
					raw = append(raw, strings.Repeat(" ", size-len(raw))...)
				}
				l := &liveCatalogSearch{Stage: BatchCandidates, RequestID: page["requestId"].(string), V2: &liveDiscovery{}}
				if !l.candidates(raw) {
					return nil
				}
				return l
			}
			switch mode {
			case "mirror":
				page["sourceProviderIds"] = []string{"ONTOPIA_MIRROR", "catalog-a"}
				page["candidateCount"] = 0
				c["providerId"] = "ONTOPIA_MIRROR"
				c["provenance"].([]any)[0].(csvObject)["providerId"] = "ONTOPIA_MIRROR"
				l := read(0)
				if l == nil || len(l.Offers) != 0 || len(l.V2.Providers) != 2 {
					t.Fatal("local source")
				}
				l.finish("")
				if l.V2.State != "NO_MATCH" {
					t.Fatal(l.V2.State)
				}
				page["missingProviderIds"] = []string{"ONTOPIA_MIRROR"}
				if l = read(0); l == nil || l.V2.State != "PARTIAL" || l.Stage != BatchStatus {
					t.Fatal("missing local evidence")
				}
			case "page":
				if read(16384) == nil || read(16385) != nil {
					t.Fatal("single candidate limit")
				}
				page["candidates"] = []any{c, c}
				if read(4096) == nil || read(4097) != nil {
					t.Fatal("multiple candidate limit")
				}
			case "iri", "label":
				field, value := "canonicalUri", "urn:"+strings.Repeat("x", 2044)
				if mode == "label" {
					field, value = "label", strings.Repeat("\U00010400", 90)
				}
				c[field] = value
				l := read(0)
				if l == nil || len(l.Offers) != 1 || mode == "label" && l.Offers[0].Label != value {
					t.Fatal("valid boundary lost")
				}
				c[field] = value + "x"
				l = read(0)
				if l == nil || len(l.Offers) != 0 || !l.V2.Incomplete {
					t.Fatal("over limit accepted")
				}
				if mode == "iri" {
					good := previewObject(wire255(c))
					good["canonicalUri"], good["candidateId"] = "urn:valid", uuid.NewString()
					page["candidates"] = []any{c, good}
					page["adoptableCandidateIds"] = []string{c["candidateId"].(string), good["candidateId"].(string)}
					l = read(0)
					if l == nil || l.OversizedIRIs != 1 || len(l.Offers) != 1 || l.Offers[0].CanonicalURI != "urn:valid" {
						t.Fatal("sibling candidate lost")
					}
				}
			}
		})
	}
}

func TestExternalV2TransientStatuses(t *testing.T) {
	externalDocuments(t)
	now := time.Now()
	for status := 408; status <= 599; status++ {
		if status < 500 && status != 408 && status != 425 && status != 429 {
			continue
		}
		l := liveCatalogSearch{Started: now.Add(-48 * time.Hour), Attempts: 256, Stage: BatchStatus, V2: &liveDiscovery{}}
		due := now.Add(30 * time.Hour)
		l.refusal(orchestration.Result{Observation: orchestration.OwnerObservation{Status: status, Due: due}}, nil, now)
		if l.V2.State != "RETRY_WAIT" || l.Due.Before(due) || l.exhausted(due) {
			t.Fatal(status, l.V2.State)
		}
	}
}
