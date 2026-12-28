package orchestration

import (
	"net"
	"net/url"
	"os"
	"strings"

	"github.com/google/uuid"
)

func validPractice(s string) bool {
	id, err := uuid.Parse(s)
	return err == nil && id != uuid.Nil && id.String() == s
}

func TableReviewOrigin() string {
	origin, err := url.Parse(os.Getenv("MCP_TABLE_REVIEW_ORIGIN"))
	if err != nil || origin.Scheme != "https" || origin.Hostname() == "" || origin.User != nil ||
		(origin.Path != "" && origin.Path != "/") || origin.RawQuery != "" || origin.Fragment != "" || origin.ForceQuery {
		return ""
	}
	origin.Path = ""
	return origin.String()
}

// AtReviewOrigin tells whether a link is a page of the site at origin. The same
// site may be written in two ways: capital letters in the name, or the port 443
// that https implies. Any other difference is another site.
func AtReviewOrigin(origin, link string) bool {
	site := func(address string) string {
		u, err := url.Parse(address)
		if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil {
			return ""
		}
		port := u.Port()
		if port == "" {
			port = "443"
		}
		// Only A-Z: outside ASCII a small letter may turn another name into ours.
		host := strings.Map(func(r rune) rune {
			if r >= 'A' && r <= 'Z' {
				return r + 'a' - 'A'
			}
			return r
		}, u.Hostname())
		return net.JoinHostPort(host, port)
	}
	own := site(origin)
	return own != "" && own == site(link)
}

// CSVReasonsLink accepts only the protected rejection page of this practice.
func CSVReasonsLink(practice, link string) bool {
	u, err := url.Parse(link)
	return err == nil && validPractice(practice) && AtReviewOrigin(TableReviewOrigin(), link) && !strings.Contains(link, "#") && u.RequestURI() == "/trusted-human/onboarding/?practice="+practice
}
