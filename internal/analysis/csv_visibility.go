package analysis

import (
	"encoding/json"
	"net/url"
	"os"
	"strings"
	"time"
	"unicode"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

type CSVVisibility struct {
	OpenData                                    *CSVOpenData
	SummaryInvalid                              bool
	OpenDataOff                                 bool // The installation has no public base URL.
	Offered                                     bool
	Link, VisibilityURL                         string
	PublicColumns                               *int
	PublicNames, RestrictedNames, ExcludedNames []string
	ClosedByOther                               time.Time
}

func PublishedDataLink(practice, link string) bool {
	u, err := url.Parse(link)
	return err == nil && CanonicalUUID(practice) && AtReviewOrigin(TableReviewOrigin(), link) &&
		!strings.Contains(link, "#") && u.RequestURI() == "/trusted-human/published-data/?practice="+practice
}

func (r CSVRevision) visibility(fields map[string]any, practice string) (CSVVisibility, bool) {
	var v CSVVisibility
	var ignored string
	var valid bool
	v.OpenData, ignored, valid = csvOpenData(fields, practice)
	v.SummaryInvalid = !valid && strings.TrimSpace(os.Getenv(OpenDataBaseSetting)) != ""
	if !valid { // A malformed summary cannot attest counts, but the page has its own identity.
		obj, _ := fields["openData"].(csvObject)
		link, _ := obj["reviewUrl"].(string)
		if PublishedDataLink(practice, link) {
			v.VisibilityURL = link
		}
	}
	openDataIgnored(ignored)
	for k, target := range map[string]*string{"publishedDataUrl": &v.Link, "visibilityUrl": &v.VisibilityURL} {
		if raw, exists := fields[k]; exists {
			link, ok := raw.(string)
			if !ok || !PublishedDataLink(practice, link) {
				return CSVVisibility{}, false
			}
			*target = link
		}
	}
	if raw, exists := fields["publicColumns"]; exists {
		number, ok := raw.(json.Number)
		n, err := number.Int64()
		loaded := r.loadedColumns()
		if !ok || err != nil || n < 0 || loaded >= 0 && n > int64(loaded) {
			return CSVVisibility{}, false
		}
		count := int(n)
		v.PublicColumns = &count
	}
	if v.PublicColumns != nil {
		v.columnNames(r.Basis, fields["publicColumnOrdinals"])
	}
	if raw, exists := fields["closedByOther"]; exists {
		stamp, _ := raw.(string)
		at, err := time.Parse(time.RFC3339Nano, stamp)
		if err != nil || !strings.HasSuffix(stamp, "Z") || v.VisibilityURL == "" {
			return CSVVisibility{}, false
		}
		v.ClosedByOther = at
	}
	v.OpenDataOff = strings.TrimSpace(os.Getenv(OpenDataBaseSetting)) == ""
	if v.OpenDataOff && v.OpenData != nil {
		if v.VisibilityURL == "" {
			v.VisibilityURL = v.OpenData.ReviewURL
		}
		v.OpenData = nil
	}
	return v, true
}

// A duplicate can point to the earlier practice. Accept only the exact
// published-data page supplied by the owner, never a URL from its prose.
func duplicatePage(body []byte) string {
	if !ValidEvidenceJSON(body) {
		return ""
	}
	return CSVDuplicateLink(previewObject(body)["visibilityUrl"])
}

// CSVDuplicateLink also checks a saved link against the current origin.
func CSVDuplicateLink(value any) string {
	link, _ := value.(string)
	u, err := url.Parse(link)
	if err != nil || !PublishedDataLink(u.Query().Get("practice"), link) {
		return ""
	}
	return link
}

type CSVDuplicateError struct{ Link string }

func (*CSVDuplicateError) Error() string { return ErrCSVDuplicate.Error() }
func (*CSVDuplicateError) Unwrap() error { return ErrCSVDuplicate }

func CSVReasonsLink(practice, link string) bool { return orchestration.CSVReasonsLink(practice, link) }

// Only the current visibility snapshot can identify a partial public set.
// The original access labels may have changed since approval.
func (v *CSVVisibility) columnNames(basis json.RawMessage, raw any) {
	var b struct {
		Plan struct {
			Leaves []struct{ Field, Action string }
		}
	}
	if json.Unmarshal(basis, &b) != nil {
		return
	}
	seen := map[string]bool{}
	var included []int
	var excluded []string
	leaves := b.Plan.Leaves
	for i, l := range leaves {
		if !UsableColumnName(l.Field) || strings.ContainsFunc(l.Field, unicode.IsControl) || seen[l.Field] {
			return
		}
		seen[l.Field] = true
		switch l.Action {
		case "INCLUDE":
			included = append(included, i)
		case "EXCLUDE":
			excluded = append(excluded, l.Field)
		default:
			return
		}
	}
	v.ExcludedNames = excluded
	count := *v.PublicColumns
	public := map[int]bool{}
	if raw != nil {
		list, ok := raw.([]any)
		if !ok || len(list) != count {
			return
		}
		for _, value := range list {
			number, ok := value.(json.Number)
			n, err := number.Int64()
			if !ok || err != nil || n < 0 || n >= int64(len(leaves)) || leaves[n].Action != "INCLUDE" || public[int(n)] {
				return
			}
			public[int(n)] = true
		}
	} else if count != 0 && count != len(included) {
		return
	}
	for _, i := range included {
		if public[i] || count == len(included) {
			v.PublicNames = append(v.PublicNames, leaves[i].Field)
		} else {
			v.RestrictedNames = append(v.RestrictedNames, leaves[i].Field)
		}
	}
}
