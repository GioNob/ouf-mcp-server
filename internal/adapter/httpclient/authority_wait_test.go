package httpclient

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// A service that cannot answer now is not one that refuses. The difference
// does not depend on the optional parts of the installation.
func TestAuthorityFaultsWithoutCodelists(t *testing.T) {
	t.Setenv(manifest.CodelistSetting, "")
	for status, passing := range map[int]bool{408: true, 425: true, 429: true, 500: true, 503: true, 400: false, 401: false, 403: false, 404: false} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Retry-After", "30")
			w.WriteHeader(status)
		}))
		endpoint, _ := url.Parse(srv.URL)
		secret := t.TempDir() + "/test"
		if err := os.WriteFile(secret, []byte("fixture"), 0600); err != nil {
			t.Fatal(err)
		}
		for name, source := range map[string]TokenSource{
			"decision":   StaticTokenSource("fixture"),
			"credential": &ClientCredentialsTokenSource{endpoint: endpoint, clientID: "fixture", secretFile: secret, client: srv.Client(), clock: time.Now},
		} {
			client := AuthorizationClient{Endpoint: endpoint, Client: srv.Client(), TokenSource: source}
			_, err := client.Authorize(t.Context(), orchestration.AuthorizationRequest{})
			var wait *orchestration.AuthorityUnavailable
			if errors.As(err, &wait) != passing || passing && wait.RetryAfter != "30" || err == nil {
				t.Error(name, status, err)
			}
		}
		srv.Close()
	}
}
