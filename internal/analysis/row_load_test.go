package analysis

import (
	"compress/gzip"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis/rowload"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

// This is an isolated station benchmark, not an owner or database emulator.
// Expand a verified fixture in memory. Never present it as a signed snapshot.
func loadModel(t *testing.T, profile rowload.Profile) (*RowModel, RowProgress) {
	t.Helper()
	read := rowFixture
	contract := rowV1
	if profile.Version == "v2" {
		read = rowV2Fixture
		contract = rowV2
	}
	var fixture struct{ Model json.RawMessage }
	var catalog RowCatalog
	raw := read(t, "catalogo")
	if json.Unmarshal(raw, &catalog) != nil || json.Unmarshal(read(t, "casi-riferimento/prima"), &fixture) != nil {
		t.Fatal("fixture")
	}
	catalog.Hash, _ = rowHash(previewObject(raw))
	m, err := parseRowModel(fixture.Model, catalog, contract)
	if err != nil {
		t.Fatal(err)
	}
	leaf := m.Plan.Leaves[0]
	for len(m.Plan.Leaves) < profile.Fields {
		clone := leaf
		clone.Field = fmt.Sprintf("/field%04d", len(m.Plan.Leaves))
		m.Fields[clone.Field] = m.Fields[leaf.Field]
		if contract == rowV2 {
			m.LeafByField[clone.Field] = m.LeafByField[leaf.Field]
		}
		m.Plan.Leaves = append(m.Plan.Leaves, clone)
	}
	p := m.progress()
	if !p.Contracts.Enabled() {
		t.Fatal("incorrect flag selection")
	}
	return m, p
}

// Three independent preconditions, one sampled comparison page per process.
// Reuse production transitions, projection and receipt serialization. The
// fixed snapshots are immutable across workers. No human think time.
func localResponse(m *RowModel, p RowProgress, class string, id, offset int) error {
	a := RowAction{ExpectedRevision: p.Current.Revision}
	switch class {
	case "status":
		a.View = "STATUS"
	case "page":
		a.View = "COMPARE"
		a.Offset = offset
		p.Current.Station = "COMPARE"
	case "decision":
		p.Current.Station = "PROPOSE"
		a.RowAction = "PROPOSE"
		a.Reason = "synthetic"
		a.BasisHash = p.Current.BasisHash
		a.CommandKey = fmt.Sprintf("00000000-0000-4000-8000-%012d", id)
		a.ReadingHash = p.PlanHash
	}
	wire, err := json.Marshal(a)
	if err != nil {
		return err
	}
	var request RowAction
	if err = json.Unmarshal(wire, &request); err != nil {
		return err
	}
	before := p
	if err = p.advance(m, request); err != nil {
		return err
	}
	var response any = p.Current
	if class == "page" {
		items := (RowResult{Model: m, Progress: p}).Items(request)
		end := min(offset+BatchMaxItems, len(items))
		for ; end > offset; end-- {
			page := map[string]any{"items": items[offset:end], "offset": offset, "revision": p.Current.Revision, "hasMore": end < len(items)}
			raw, err := json.Marshal(page)
			if err != nil {
				return err
			}
			if len(raw) <= BatchMaxResultBytes {
				return nil
			}
		}
		return ErrCapacity
	}
	if class == "decision" && p.Contracts.Model == rowV2 {
		start := BatchStart{ID: Digest(id), Row: &before}
		before.Proposal = RowCommand{a.CommandKey, Digest([]any{SchemaMode, start.ID, a})}
		if err = before.PinMutation(start, request); err != nil {
			return err
		}
		if _, err = before.MutationArguments(start); err != nil {
			return err
		}
	}
	_, err = json.Marshal(response)
	return err
}

func stationRun(profile rowload.Profile, m *RowModel, p RowProgress, count int) ([]rowload.Sample, int64, int64) {
	samples := make([]rowload.Sample, count*3)
	jobs := make(chan int)
	var wg sync.WaitGroup
	start := time.Now()
	for range profile.Users {
		wg.Go(func() {
			for id := range jobs {
				rng := rand.New(rand.NewPCG(uint64(profile.Seed), uint64(id)))
				offset := rng.IntN(profile.Fields/BatchMaxItems) * BatchMaxItems
				for n, class := range []string{"status", "page", "decision"} {
					delay := time.Duration(profile.RTTms+rng.IntN(profile.JitterMS+1)) * time.Millisecond
					at := time.Now()
					time.Sleep(delay / 2)
					err := localResponse(m, p, class, id, offset)
					time.Sleep(delay - delay/2)
					ns := time.Since(at).Nanoseconds()
					outcome := "ok"
					if err != nil {
						outcome = "error"
					}
					samples[(id-1)*3+n] = rowload.Sample{Process: id, Class: class, Outcome: outcome, NS: ns}
				}
			}
		})
	}
	for i := 1; i <= count; i++ {
		jobs <- i
	}
	close(jobs)
	drain := time.Now()
	wg.Wait()
	end := time.Now()
	return samples, end.Sub(start).Nanoseconds(), end.Sub(drain).Nanoseconds()
}

func TestRowLoadOffline(t *testing.T) {
	dir := os.Getenv("MCP_TEST_ROW_LOAD_OUTPUT")
	if dir == "" {
		t.Skip("opt in with an empty synthetic output directory")
	}
	t.Setenv(manifest.RowModelSetting, "true")
	for _, version := range []string{"v1", "v2"} {
		t.Setenv(manifest.RowModelV2Setting, fmt.Sprint(version == "v2"))
		profile := rowload.Profile{Run: "station-33", Scope: "local", Version: version, Processes: 3000, Users: 100, Fields: 1000, Seed: 33, RTTms: 80, JitterMS: 20, Warmup: 100, Database: "memory", Restart: "not measured"}
		m, p := loadModel(t, profile)
		warm, duration, _ := stationRun(profile, m, p, profile.Warmup)
		for _, s := range warm {
			if s.Outcome != "ok" {
				t.Fatal("warmup", s)
			}
		}
		profile.WarmupNS = duration
		samples, elapsed, drain := stationRun(profile, m, p, profile.Processes)
		profile.DurationNS, profile.DrainNS = elapsed, drain
		trace := rowload.Trace{Profile: profile, Samples: samples}
		report, err := rowload.Reduce(trace)
		if err != nil {
			t.Fatal(err)
		}
		f, err := os.OpenFile(filepath.Join(dir, version+".json.gz"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			t.Fatal(err)
		}
		z := gzip.NewWriter(f)
		encodeErr := json.NewEncoder(z).Encode(trace)
		zipErr := z.Close()
		if err = f.Close(); encodeErr != nil || zipErr != nil || err != nil {
			t.Fatal(encodeErr, zipErr, err)
		}
		for _, class := range rowload.Classes[:3] {
			stat := report.Operations[class]
			if stat.Completed != profile.Processes {
				t.Error(version, class, stat)
			} else {
				t.Log(version, class, *stat.P99)
			}
		}
	}
}
