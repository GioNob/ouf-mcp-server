package httpclient

import (
	"encoding/json"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

func TestExchangeBounds(t *testing.T) {
	s, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	routes := map[string]int{"mcp-source-api-prepare": 250, "mcp-source-api-collections-read": 40, "mcp-source-api-registration-prepare": 40}
	if file := os.Getenv("OUF_EXCHANGE_DEADLINES"); file != "" {
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		var contract struct {
			Profiles []struct {
				Routes                                      []string
				CallerSeconds, GatewaySeconds, OwnerSeconds int
			}
		}
		if err = json.Unmarshal(data, &contract); err != nil {
			t.Fatal(err)
		}
		seen := map[string]bool{}
		for _, p := range contract.Profiles {
			for _, route := range p.Routes {
				if want, ok := routes[route]; ok {
					if seen[route] || p.CallerSeconds != want || p.GatewaySeconds >= want || p.OwnerSeconds >= p.GatewaySeconds {
						t.Errorf("invalid profile %s", route)
					}
					seen[route] = true
				}
			}
		}
		if len(seen) != len(routes) {
			t.Fatal("missing deadline")
		}
	}
	gateway, err := NewGateway("https://gateway.invalid", "")
	if err != nil {
		t.Fatal(err)
	}
	client := gateway.Client
	header := client.Transport.(*http.Transport).ResponseHeaderTimeout
	related := false
	for _, c := range s.Capabilities {
		if c.CapabilityID == "urban.object.related_search" {
			related = true
			var schema struct {
				Properties map[string]struct{ MaxLength int }
			}
			if json.Unmarshal(c.InputSchema, &schema) != nil || schema.Properties["relationIri"].MaxLength != 256 {
				t.Errorf("relationIri limit %d", schema.Properties["relationIri"].MaxLength)
			}
		}
		route := "mcp-" + strings.ReplaceAll(c.ToolName, ".", "-")
		seconds, ok := routes[route]
		if !ok {
			continue
		}
		delete(routes, route)
		want := time.Duration(seconds) * time.Second
		var cost struct{ HardMaxElapsedMs int64 }
		if json.Unmarshal(c.BaseCostEnvelope, &cost) != nil || cost.HardMaxElapsedMs != want.Milliseconds() || c.OwnerTimeout() != want || header < want || client.Timeout != 0 && client.Timeout < want {
			t.Errorf("%s: dispatch %v, envelope %d ms, headers %v, want %v", route, c.OwnerTimeout(), cost.HardMaxElapsedMs, header, want)
		}
	}
	if !related || len(routes) > 0 {
		t.Fatal("missing capabilities", routes)
	}
}
