package analysis

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
)

// Opt-in only. Use an isolated APISIX loopback fixture with a JSON echo
// upstream on the private proposal route and synthetic identity fixtures.
func TestCSVMeaningOffersAPISIX(t *testing.T) {
	endpoint := os.Getenv("OUF_TEST_CSV_APISIX_ECHO")
	if endpoint == "" {
		t.Skip("requires isolated APISIX echo fixture")
	}
	base, e := url.Parse(endpoint)
	if e != nil || base.Hostname() != "127.0.0.1" || base.Scheme != "http" || base.Port() == "" || base.User != nil || base.RawQuery != "" || base.Fragment != "" {
		t.Fatal("expected isolated loopback fixture")
	}
	base.Path = "/api/internal/v2/onboarding/row-model/propose"
	client := http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	for _, enabled := range []bool{false, true} {
		d, items, reading := csvFixture(t)
		if enabled {
			d, items, reading = reviewFixture(t)
		}
		rev, err := BuildCSV(d, items, reading, nil)
		if err != nil {
			t.Fatal(err)
		}
		rev.CommandKey = uuid.NewString()
		args := rev.proposal(d.Start)
		hash, _ := mutationHash("PROPOSE", args)
		raw, _ := json.Marshal(csvObject{"Owner": "onboarding", "OperationClass": "COMMAND", "CapabilityID": csvReview, "Arguments": args, "IdempotencyKey": rev.CommandKey, "Identity": csvObject{"ActorType": "HUMAN"}})
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, base.String(), bytes.NewReader(raw))
		if err != nil {
			t.Fatal("request")
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", rev.CommandKey)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal("APISIX transport")
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
		resp.Body.Close()
		got := previewObject(body)
		returned, _ := got["Arguments"].(csvObject)
		digest, e := mutationHash("PROPOSE", returned)
		if err != nil || resp.StatusCode != 200 || e != nil || digest != hash || (returned["meaningOffers"] != nil) != enabled {
			t.Fatal("APISIX proposal did not round-trip", resp.StatusCode)
		}
	}
}
