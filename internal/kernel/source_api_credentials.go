package kernel

import (
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"unicode"

	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
)

const sourceAPIPlaintext = "ONB_API_PLAINTEXT_FORBIDDEN"

var credentialValue = regexp.MustCompile(`(?i)(?:^|[\s;,])(?:bearer|basic)\s+\S|(?:api[_ -]?key|access[_ -]?token|password|secret|credential|authorization)\s*[:=]\s*\S|-----BEGIN [A-Z ]*PRIVATE KEY-----|(?:^|\W)eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+`)
var endpointHost = regexp.MustCompile(`(?i)^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)+$`)

func credentialField(key string) bool {
	key = strings.Map(func(r rune) rune {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			return unicode.ToLower(r)
		}
		return -1
	}, key)
	switch key {
	case "credential", "credentials", "credentialref", "password", "passwd", "passphrase", "secret", "clientsecret", "secretref", "token", "apitoken", "oauthtoken", "bearertoken", "accesstoken", "refreshtoken", "apikey", "xapikey", "privatekey", "authorization", "proxyauthorization", "headers", "cookie", "setcookie", "username", "userinfo":
		return true
	}
	return false
}

func credentialText(value string) bool {
	if credentialValue.MatchString(value) || strings.HasPrefix(strings.ToLower(value), "secret://") {
		return true
	}
	u, err := url.Parse(value)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") {
		return false
	}
	// Endpoint/link parameters are opaque to MCP. A supplied query or
	// fragment could contain an unlabelled credential.
	return u.User != nil || u.RawQuery != "" || u.ForceQuery || strings.Contains(value, "#") || credentialValue.MatchString(u.Path)
}

func containsCredential(value any) bool {
	switch v := value.(type) {
	case string:
		return credentialText(v)
	case nextstep.Object:
		for key, item := range v {
			if credentialField(key) || containsCredential(item) {
				return true
			}
		}
	case []any:
		for _, item := range v {
			if containsCredential(item) {
				return true
			}
		}
	}
	return false
}

func publicAPIEndpoint(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.Opaque != "" || credentialText(raw) || len(raw) > 271 ||
		(u.EscapedPath() != "" && u.EscapedPath() != "/") || strings.ContainsAny(raw, "\\ \r\n\t") {
		return false
	}
	// The Gateway owns admission, DNS resolution, address pinning and TLS
	// at the approved origin.
	if port := u.Port(); port != "" {
		if n, err := strconv.ParseUint(port, 10, 16); err != nil || n == 0 {
			return false
		}
	}
	if strings.Contains(u.Host, "%") || strings.HasSuffix(u.Host, ":") {
		return false
	}
	host := strings.ToLower(u.Hostname())
	lastLabel := host[strings.LastIndex(host, ".")+1:]
	if len(host) > 253 || !endpointHost.MatchString(host) || strings.Trim(lastLabel, "0123456789") == "" {
		return false
	}
	for _, suffix := range []string{".localhost", ".local", ".internal", ".lan", ".home.arpa"} {
		if strings.HasSuffix(host, suffix) {
			return false
		}
	}
	return true
}

func sourceAPIArgumentCode(tool string, args nextstep.Object) string {
	if containsCredential(args) {
		return sourceAPIPlaintext
	}
	if tool == "source.api.registration.prepare" {
		if endpoint, ok := args["endpoint"].(string); ok && !publicAPIEndpoint(endpoint) {
			return "SOURCE_API_ENDPOINT_INVALID"
		}
	} else {
		for _, value := range args {
			if s, ok := value.(string); ok && (strings.HasPrefix(strings.ToLower(s), "https://") || strings.HasPrefix(strings.ToLower(s), "http://")) {
				return "INVALID_TOOL_ARGUMENTS"
			}
		}
	}
	return ""
}

func sourceAPIContinuationInput(tool string, args nextstep.Object) bool {
	switch tool {
	case "urban.object.search", "ouf.ingestion.status":
		return args["practiceRef"] != nil || args["publicationRef"] != nil
	case "source.onboarding.create", "source.onboarding.review.prepare", "source.onboarding.revision.prepare":
		ref, _ := args["unitProfileRef"].(nextstep.Object)
		return ref["unitRef"] == "collection:0" || args["incidentKey"] != nil
	}
	return false
}
