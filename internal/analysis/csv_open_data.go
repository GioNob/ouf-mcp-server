package analysis

import (
	"encoding/json"
	"net/url"
	"os"
	"regexp"
	"strings"
)

// OpenDataBaseSetting is the public address of the open data. Without it the
// installation has none.
const OpenDataBaseSetting = "MCP_OPEN_DATA_PUBLIC_BASE_URL"

// CSVOpenData belongs only to the current Onboarding read.
type CSVOpenData struct {
	Status, URL, ReviewURL string
	Rows, ToDecide         int64
}

var openDataName = regexp.MustCompile(`^[a-z0-9]+(-[a-z0-9]+)*$`)

func publicDataset(link string) bool {
	base := strings.TrimSuffix(os.Getenv(OpenDataBaseSetting), "/")
	u, err := url.Parse(base)
	if err != nil || !AtReviewOrigin(base, link) || strings.ContainsAny(base, "?#%\\") || u.EscapedPath() != u.Path {
		return false
	}
	for _, part := range strings.Split(u.Path, "/") {
		if part == "." || part == ".." {
			return false
		}
	}
	name, ok := strings.CutPrefix(link, base+"/")
	return ok && len(name) <= 80 && name != "catalogo" && name != "ente" && name != "ufficio" && openDataName.MatchString(name)
}

// Unknown states and incomplete projections are silent even at attestation.
// Malformed complete objects fail the closed attestation. A summary can
// always discard the entire optional object without losing the OUF result.
func csvOpenData(fields csvObject, practice string) (*CSVOpenData, bool) {
	raw, present := fields["openData"]
	if !present {
		return nil, true
	}
	obj, ok := raw.(csvObject)
	if !ok {
		return nil, false
	}
	for key := range obj {
		switch key {
		case "status", "url", "rows", "toDecide", "reviewUrl":
		default:
			return nil, false
		}
	}
	if len(obj) != 5 {
		return nil, true
	}
	status, _ := obj["status"].(string)
	switch status {
	case "OFF", "ACTIVE", "HELD", "STOPPED":
	default:
		return nil, true
	}
	review, _ := obj["reviewUrl"].(string)
	rows, _ := obj["rows"].(json.Number)
	waiting, _ := obj["toDecide"].(json.Number)
	n, e1 := rows.Int64()
	w, e2 := waiting.Int64()
	if e1 != nil || e2 != nil || n < 0 || w < 0 || !PublishedDataLink(practice, review) {
		return nil, false
	}
	link, _ := obj["url"].(string)
	if status == "ACTIVE" || status == "HELD" {
		// After a column is closed UDP removes the file until the next one is
		// ready. Without our own base no link can be checked: say nothing.
		if link != "" && os.Getenv(OpenDataBaseSetting) == "" {
			return nil, true
		}
		if obj["url"] != nil && !publicDataset(link) {
			return nil, false
		}
	} else if obj["url"] != nil {
		return nil, false
	}
	return &CSVOpenData{Status: status, URL: link, ReviewURL: review, Rows: n, ToDecide: w}, true
}
