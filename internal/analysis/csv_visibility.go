package analysis

import (
	"encoding/json"
	"net/url"
	"strings"
	"time"
)

type CSVVisibility struct {
	OpenData            *CSVOpenData
	OpenDataOff         bool // The owner has the page of the data and no open data at all.
	Offered             bool
	Link, VisibilityURL string
	PublicColumns       *int
	ClosedByOther       time.Time
}

func PublishedDataLink(practice, link string) bool {
	u, err := url.Parse(link)
	return err == nil && CanonicalUUID(practice) && AtReviewOrigin(TableReviewOrigin(), link) &&
		!strings.Contains(link, "#") && u.RequestURI() == "/trusted-human/published-data/?practice="+practice
}

func (r CSVRevision) visibility(fields map[string]any, practice string) (CSVVisibility, bool) {
	var v CSVVisibility
	var ignored string
	v.OpenData, ignored, _ = csvOpenData(fields, practice)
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
	if raw, exists := fields["closedByOther"]; exists {
		stamp, _ := raw.(string)
		at, err := time.Parse(time.RFC3339Nano, stamp)
		if err != nil || !strings.HasSuffix(stamp, "Z") || v.VisibilityURL == "" {
			return CSVVisibility{}, false
		}
		v.ClosedByOther = at
	}
	_, offered := fields["openData"]
	v.OpenDataOff = !offered && (v.Link != "" || v.VisibilityURL != "")
	return v, true
}

// A duplicate can point to the earlier practice. Accept only the exact
// published-data page supplied by the owner, never a URL from its prose.
func duplicatePage(body []byte) string {
	if !ValidEvidenceJSON(body) {
		return ""
	}
	link, _ := previewObject(body)["visibilityUrl"].(string)
	u, err := url.Parse(link)
	if err != nil || !PublishedDataLink(u.Query().Get("practice"), link) {
		return ""
	}
	return link
}

type CSVDuplicateError struct{ Link string }

func (*CSVDuplicateError) Error() string { return ErrCSVDuplicate.Error() }
func (*CSVDuplicateError) Unwrap() error { return ErrCSVDuplicate }
