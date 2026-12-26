package analysis

import (
	"encoding/json"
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

// csvOpenData separates what binds the answer from what informs the person.
//
// The management page names the practice, and there the person decides what is
// visible. A page that is not the one of this practice means that the answer
// belongs to something else: it is refused, like publishedDataUrl.
//
// The state, the public address and the counts prove nothing. No decision of
// ours uses them, and a changed setting is enough to make them differ. They
// never stop a practice: what cannot be told is left out, and the page stays.
// The second result names the field left out, for whoever runs the service.
func csvOpenData(fields csvObject, practice string) (*CSVOpenData, string, bool) {
	raw, present := fields["openData"]
	if !present {
		return nil, "", true
	}
	obj, ok := raw.(csvObject)
	if !ok {
		return nil, "openData", true
	}
	page, present := obj["reviewUrl"]
	review, _ := page.(string)
	if !present {
		return nil, "reviewUrl", true
	}
	if !PublishedDataLink(practice, review) {
		return nil, "reviewUrl", false
	}
	for _, key := range []string{"status", "url", "rows", "toDecide"} {
		if _, present = obj[key]; !present {
			return nil, key, true
		}
	}
	// Without a state the message shows only the page.
	out := &CSVOpenData{ReviewURL: review}
	if len(obj) != 5 {
		return out, "unknown", true
	}
	status, _ := obj["status"].(string)
	public := status == "ACTIVE" || status == "HELD"
	if !public && status != "OFF" && status != "STOPPED" {
		return nil, "status", true
	}
	for _, count := range []struct {
		key string
		to  *int64
	}{{"rows", &out.Rows}, {"toDecide", &out.ToDecide}} {
		number, _ := obj[count.key].(json.Number)
		n, err := number.Int64()
		if err != nil || n < 0 {
			return out, count.key, true
		}
		*count.to = n
	}
	// After a column is closed UDP removes the file until the next one is
	// ready: then the address is null, and nothing is wrong.
	link, _ := obj["url"].(string)
	switch {
	case obj["url"] == nil:
	case !public:
		return out, "url", true // The state and the address contradict each other.
	case !publicDataset(link):
		out.Status = status
		return out, "url", true
	}
	out.Status, out.URL = status, link
	return out, "", true
}

// openDataIgnored writes one line without values. An address that differs
// usually means that OpenDataBaseSetting is not the one of UDP.
func openDataIgnored(field string) {
	if field != "" {
		slog.Warn("CSV_OPEN_DATA_IGNORED", "field", field, "setting", OpenDataBaseSetting)
	}
}
