package analysis

import (
	"encoding/json"
	"errors"
	"log/slog"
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
	Status, URL, ReviewURL                     string
	Rows                                       int64
	ExcludedByPerson, ExcludedByRule, ToDecide *int64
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

var errOpenData = errors.New("invalid open data summary")

// The management page must belong to this practice. A different public
// origin can be a local configuration mismatch: never forward its URL.
func csvOpenData(fields csvObject, practice string) (*CSVOpenData, string, bool) {
	raw, present := fields["openData"]
	if !present {
		return nil, "", true
	}
	obj, ok := raw.(csvObject)
	if !ok {
		return nil, "", false
	}
	review, _ := obj["reviewUrl"].(string)
	status, _ := obj["status"].(string)
	public := status == "ACTIVE" || status == "HELD"
	if !PublishedDataLink(practice, review) || (!public && status != "OFF" && status != "STOPPED") {
		return nil, "", false
	}
	if _, ok := obj["url"]; !ok {
		return nil, "", false
	}
	out := &CSVOpenData{ReviewURL: review, Status: status}
	for key, raw := range obj {
		switch key {
		case "status", "url", "reviewUrl":
			continue
		case "rows", "toDecide":
		case "excludedByPerson", "excludedByRule":
			if status != "ACTIVE" {
				return nil, "", false
			}
		default:
			return nil, "", false
		}
		number, _ := raw.(json.Number)
		n, err := number.Int64()
		if err != nil || n < 0 {
			return nil, "", false
		}
		switch key {
		case "rows":
			out.Rows = n
		case "toDecide":
			out.ToDecide = &n
		case "excludedByPerson":
			out.ExcludedByPerson = &n
		case "excludedByRule":
			out.ExcludedByRule = &n
		}
	}
	if _, ok := obj["rows"]; !ok || out.ExcludedByRule != nil && (out.ExcludedByPerson == nil || out.ToDecide == nil) {
		return nil, "", false
	}
	if obj["url"] != nil {
		link, ok := obj["url"].(string)
		if !public || !ok || link == "" {
			return nil, "", false
		}
		if !publicDataset(link) {
			return out, "url", true
		}
		out.URL = link
	}
	return out, "", true
}

// openDataIgnored writes one line without values. An address that differs
// usually means that OpenDataBaseSetting is not the one of UDP.
func openDataIgnored(field string) {
	if field != "" {
		slog.Warn("CSV_OPEN_DATA_IGNORED", "field", field, "setting", OpenDataBaseSetting)
	}
}
