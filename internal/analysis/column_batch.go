package analysis

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// Check the signed generation immediately before obtaining the detached pin.
func (c Coordinator) columnPin(ctx context.Context, i orchestration.Identity, sum string, s BatchStart) (CSVPin, error) {
	if err := VerifyTableMandate(ctx, s); err != nil {
		return CSVPin{}, err
	}
	return c.csvPin(ctx, i, s.Profile, s.Epoch, sum, s)
}

const (
	columnRule     = "D187-v1"
	columnContract = "ouf.semantic.published-batch.v2"
	columnWidth    = 8
	columnHits     = 5
	columnDepth    = 3
)

// A private draft checkpoint, never part of a public tool schema.
type columnProgress struct {
	ID         string
	Result     *columnResult
	Checked    int
	Revision   int64
	Slot       int
	Admissions csvAdmissions `json:",omitzero"`
	Split      int
	Stale      int `json:",omitempty"` // refusals of the current proposal under an unchanged pin
}

type columnExplanation struct {
	PathLabel   string
	Path        []string
	Reasons     []string
	Explanation string
	Score       int
	Words       string `json:",omitempty"` // Not the title, when OUF chose others.
}

type columnRequest struct {
	IncludeTermDetails bool           `json:"includeTermDetails,omitempty"`
	Contract           string         `json:"contract"`
	Publication        string         `json:"publicationSetId"`
	Class              string         `json:"rowClassRef"`
	Rows               int64          `json:"rowCount,omitempty"`
	Depth              int            `json:"maxDepth"`
	Limit              int            `json:"limitPerIntent"`
	Intents            []columnIntent `json:"intents"`
	readers            []csvReader
}

type columnIntent struct {
	ID        string        `json:"intentId"`
	Title     string        `json:"intent"`
	Languages []string      `json:"preferredLanguages"`
	Type      string        `json:"requestedArtifactType"`
	Summary   columnSummary `json:"summary"`
}

func (s columnSummary) MarshalJSON() ([]byte, error) {
	if s.Public {
		v := csvObject{"dataType": s.Type}
		if s.Readers != nil {
			v["readers"] = s.Readers
		}
		return json.Marshal(v)
	}
	type wire columnSummary
	return json.Marshal(wire(s))
}

type columnSummary struct {
	Public   bool      `json:"-"`
	Type     string    `json:"dataType"`
	Null     int64     `json:"nullCount"`
	Distinct int64     `json:"distinctCount"`
	Readers  csvObject `json:"readers,omitempty"`
}

type columnResult struct {
	ID       string      `json:"intentId"`
	State    string      `json:"state"`
	More     bool        `json:"hasMore"`
	Complete bool        `json:"complete"`
	Hits     []columnHit `json:"hits"`
}

type columnHit struct {
	termDetails
	SemanticID string   `json:"semanticId"`
	Version    string   `json:"semanticVersion"`
	Revision   string   `json:"revisionId"`
	Path       []string `json:"path"`
	Label      string   `json:"label"`
	Score      int      `json:"score"`
	Reasons    []string `json:"reasons"`
	Reader     string   `json:"reader"`
}

// Only the counts in the verified proof belong on the wire.
func columnCounts(readers []csvReader, c readerColumn) csvObject {
	out := csvObject{"blankCount": c.BlankCount, "nonNullCount": c.NonNullCount}
	for _, r := range readers {
		out[r.ID] = r.wire(c)
	}
	return out
}

func (b CSVBinding) columnInputs(root string, items []TableReviewItem, languages []string) (columnRequest, error) {
	src := b.snapshot()
	req := columnRequest{Contract: columnContract, Publication: b.Pin.Catalog.PublicationSetID, Class: root, Rows: src.Observed.RowCount, Depth: columnDepth, Limit: columnHits, readers: b.Pin.readers()}
	proofs, err := b.readers(src)
	if err != nil || !CanonicalUUID(req.Publication) || !csvRowClass(root) || !columnIRI(root) || req.Rows < 0 || req.Rows >= 1<<53 || len(items) != len(src.Projection.Header) {
		return req, ErrProfile
	}
	if b.Pin.public() && b.ReviewMeanings() {
		req.IncludeTermDetails, req.Rows = true, 0
	}
	for n, item := range items {
		if item.Ordinal != n || item.Name != src.Projection.Header[n] {
			return req, ErrProfile
		}
		name := item.Name
		title := columnTitle(item)
		stats, ok := src.Observed.Columns[name]
		summary := columnSummary{Type: strings.ToUpper(src.Projection.Columns[name].Type), Null: stats.NullCount, Distinct: stats.DistinctCount}
		if req.IncludeTermDetails {
			summary.Null, summary.Distinct = 0, 0
		}
		if !ok && !b.Pin.public() || title == "" || !csvDataType(summary.Type) || summary.Null < 0 || summary.Distinct < 0 || summary.Distinct > req.Rows-summary.Null {
			return req, ErrProfile
		}
		if b.Pin.public() {
			summary.Public = true
			if proofs.Columns != nil {
				c := proofs.Columns[n]
				summary.Readers = csvObject{"reader": c.Reader}
				if c.Reader != textReader {
					summary.Readers["partial"] = c.Partial
				}
				if c.RequiresBigInteger {
					summary.Readers["requiresBigInteger"] = true
				}
				if c.RequiresConfirmation {
					summary.Readers["requiresConfirmation"] = true
				}
			}
		} else if proofs.Columns != nil {
			summary.Readers = columnCounts(req.readers, proofs.Columns[n])
			if partialColumns(proofs.Contract) {
				summary.Readers["partial"] = proofs.Columns[n].Partial
			}
		}
		in := columnIntent{Title: title, Languages: languages, Type: "PROPERTY", Summary: summary}
		// Ordinal also disambiguates two physically distinct, identical projections.
		in.ID = Digest([]any{columnRule, req.Publication, root, req.Rows, req.Depth, n, in})
		req.Intents = append(req.Intents, in)
	}
	return req, nil
}

func columnIRI(s string) bool {
	return generationIRI.MatchString(s) && utf8.RuneCountInString(s) <= 2048 && !strings.ContainsFunc(s, func(r rune) bool { return unicode.IsControl(r) || unicode.IsSpace(r) })
}

var columnReasons = map[string]string{
	"PROPERTY_LABEL":          "Il titolo richiama il nome della proprietà.",
	"LINK_LABEL":              "Il titolo richiama un collegamento del percorso.",
	"CLASS_LABEL":             "Il titolo indica il tipo di oggetto descritto.",
	"IDENTIFYING_SUBPROPERTY": "La proprietà aiuta a identificare l’oggetto.",
	"SOLE_PROPERTY":           "È l’unica proprietà disponibile per questo oggetto.",
	"CLASS_NAMED_PROPERTY":    "La proprietà prende il nome dal tipo di oggetto.",
	"GENERIC_NAME":            "La proprietà esprime il nome dell’oggetto.",
	"GENERIC_IDENTIFIER":      "La proprietà esprime l’identificativo dell’oggetto.",
	"TYPE_COMPATIBLE":         "Il tipo di dato è compatibile con la proprietà.",
	"CODE_SHAPE":              "Il formato suggerisce un codice.",
	"TEXT_SHAPE":              "Il formato suggerisce un testo.",
	"ABBREVIATION":            "Il titolo contiene un’abbreviazione riconosciuta.",
}

func (h columnHit) valid(depth int, readers []csvReader) bool {
	_, typed := findReader(readers, h.Reader)
	if !CanonicalUUID(h.Revision) || h.Version == "" || utf8.RuneCountInString(h.Version) > 128 || len(h.Path) < 1 || len(h.Path) > depth+1 || h.Path[len(h.Path)-1] != h.SemanticID ||
		strings.TrimSpace(h.Label) == "" || utf8.RuneCountInString(h.Label) > 90 || strings.ContainsFunc(h.Label, unicode.IsControl) ||
		h.Score < 0 || h.Score > 13000 || len(h.Reasons) < 1 || len(h.Reasons) > 6 || h.Reader != textReader && !typed {
		return false
	}
	for _, word := range strings.Fields(h.Label) {
		id := strings.ToLower(strings.Trim(word, "()<>«»"))
		if strings.Contains(id, "://") || strings.HasPrefix(id, "urn:") || columnReasons[word] != "" {
			return false
		}
	}
	for n, v := range h.Path {
		if !columnIRI(v) || slices.Contains(h.Path[:n], v) {
			return false
		}
	}
	for n, v := range h.Reasons {
		if columnReasons[v] == "" || slices.Contains(h.Reasons[:n], v) {
			return false
		}
	}
	return true
}

func (h columnHit) before(next columnHit) bool {
	if h.Score != next.Score {
		return h.Score > next.Score
	}
	if len(h.Path) != len(next.Path) {
		return len(h.Path) < len(next.Path)
	}
	return slices.Compare(h.Path, next.Path) < 0
}

// Validate the entire ordered envelope before advancing any one column.
func (q columnRequest) decode(raw []byte, limit int64) ([]columnResult, error) {
	if int64(len(raw)) > min(limit, 262144) || !ValidEvidenceJSON(raw) {
		return nil, ErrProfile
	}
	fields, ok := closedFields(raw, "contract", "ruleVersion", "publicationSetId", "results")
	var contract, rule, pin string
	var rows []json.RawMessage
	if !ok || json.Unmarshal(fields["contract"], &contract) != nil || contract != columnContract || json.Unmarshal(fields["ruleVersion"], &rule) != nil || rule != columnRule ||
		json.Unmarshal(fields["publicationSetId"], &pin) != nil || !CanonicalUUID(pin) || json.Unmarshal(fields["results"], &rows) != nil || len(rows) != len(q.Intents) {
		return nil, ErrProfile
	}
	if pin != q.Publication {
		return nil, ErrTableAssessBindingStale
	}
	out := make([]columnResult, len(rows))
	for n, row := range rows {
		r := &out[n]
		f, ok := closedFields(row, "intentId", "state", "hasMore", "complete", "hits")
		var hits []json.RawMessage
		if !ok || json.Unmarshal(row, r) != nil || r.ID != q.Intents[n].ID || json.Unmarshal(f["hits"], &hits) != nil || len(hits) > q.Limit || r.More && len(hits) < q.Limit {
			return nil, ErrProfile
		}
		switch r.State {
		case "NONE":
			if !r.Complete || r.More || len(hits) != 0 {
				return nil, ErrProfile
			}
		case "PROPOSALS":
			if !r.Complete || len(hits) == 0 {
				return nil, ErrProfile
			}
		case "INCOMPLETE":
			if r.Complete {
				return nil, ErrProfile
			}
		default:
			return nil, ErrProfile
		}
		for k, h := range r.Hits {
			// A reduced summary proves only its own reader, never all
			// readers of the negotiated contract.
			if q.Rows == 0 && h.Reader != textReader && q.Intents[n].Summary.Readers["reader"] != h.Reader {
				return nil, ErrProfile
			}
			if !h.closed(hits[k], q.IncludeTermDetails) || !h.valid(q.Depth, q.readers) || k > 0 && h.before(r.Hits[k-1]) {
				return nil, ErrProfile
			}
			for _, prev := range r.Hits[:k] {
				if prev.Revision == h.Revision && slices.Equal(prev.Path, h.Path) {
					return nil, ErrProfile
				}
			}
		}
	}
	return out, nil
}
