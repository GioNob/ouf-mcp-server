package authorization

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

func TestGrantValidityWire(t *testing.T) {
	const prefix = `{"validFrom":"2026-01-01T00:00:00Z"`
	var g Grant
	if !ValidPermissionWindow("2026-01-01t00:00:00z", "2099-01-01T00:59:59.999999999+01:00") {
		t.Fatal("rejected last instant before reserved range")
	}
	for _, end := range []string{`"UNTIL_REVOKED"`, `"2027-01-01T01:00:00.123+01:00"`} {
		if err := json.Unmarshal([]byte(prefix+`,"validUntil":`+end+`}`), &g); err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(g)
		if err != nil || !strings.Contains(string(raw), `"validUntil":`+end) {
			t.Fatal("lost expiry", string(raw), err)
		}
	}
	for _, raw := range []string{
		prefix + `}`, prefix + `,"validUntil":null}`, prefix + `,"validUntil":""}`,
		prefix + `,"validUntil":"until_revoked"}`, prefix + `,"validUntil":" UNTIL_REVOKED"}`,
		prefix + `,"validUntil":true}`, prefix + `,"validUntil":"2026-02-29T00:00:00Z"}`,
		prefix + `,"validUntil":"2026-01-01T01:00:00+01:00"}`,
		prefix + `,"validUntil":"2027-01-01T00:00:00+24:00"}`,
		prefix + `,"validUntil":"2099-01-01T00:00:00Z"}`,
		prefix + `,"validUntil":"2098-12-31T23:00:00-01:00"}`,
		prefix + `,"validUntil":"9999-12-31T23:59:59Z"}`,
		`{"validFrom":"2099-01-01T00:00:00Z","validUntil":"UNTIL_REVOKED"}`,
		prefix + `,"validUntil":"UNTIL_REVOKED","unknown":true}`,
		`{"validFrom":"UNTIL_REVOKED","validUntil":"UNTIL_REVOKED"}`,
		`{"validUntil":"UNTIL_REVOKED"}`,
	} {
		if json.Unmarshal([]byte(raw), &g) == nil {
			t.Errorf("accepted %s", raw)
		}
	}
}

func TestUntilRevokedRequiresFreshPolicy(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, actor := range []string{"HUMAN", "SERVICE"} {
		t.Run(actor, func(t *testing.T) {
			source := &bundleSourceFixture{bundle: validBundle(start)}
			g := &source.bundle.Bundle.Grants[0]
			if actor == "SERVICE" {
				g.SubjectID, g.ServicePrincipalID = "", "service:mcp"
			}
			if !g.parseWindow(start.Format(time.RFC3339), UntilRevoked) {
				t.Fatal("invalid fixture")
			}
			cache := NewCache(source)
			now := start.Add(-time.Second)
			cache.now = func() time.Time { return now }
			req := orchestration.AuthorizationRequest{
				Identity: orchestration.Identity{PrincipalID: "user-a", ServicePrincipalID: "service:mcp",
					TenantID: "tenant-a", ActorType: actor, AuthenticationContextRef: "mfa",
					Issuer: "issuer", Audience: "ouf", Scopes: []string{"operations.status.read"}},
				CapabilityID: g.CapabilityID, OperationClass: "READ",
			}
			check := func(want bool) {
				t.Helper()
				if err := cache.Refresh(t.Context()); err != nil {
					t.Fatal(err)
				}
				d, err := cache.Authorize(t.Context(), req)
				if err != nil || d.Allowed != want {
					t.Fatalf("at %v: %+v %v", now, d, err)
				}
			}
			check(false)
			for _, day := range []int{0, 59, 60, 89, 90, 91, 365} {
				now = start.AddDate(0, 0, day)
				check(true)
			}
			now = now.Add(300 * time.Second)
			if _, err := cache.Authorize(t.Context(), req); cache.Ready() || !errors.Is(err, ErrPolicyUnavailable) {
				t.Fatal("permanent grant extended cache freshness", err)
			}
			check(true)
			source.bundle.Bundle.Grants = nil
			if cache.Refresh(t.Context()) == nil {
				t.Fatal("accepted change at same version")
			}
			source.bundle.BundleVersion++
			source.bundle.Bundle.Version++
			source.bundle.ActivatedAt = now
			check(false)
		})
	}
}

func TestUntilRevokedRoleKeepsAuthenticationAndTemporaryDenial(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	bundle := validBundle(start).Bundle
	allow := &bundle.Grants[0]
	age := int64(60)
	allow.SubjectID = ""
	allow.Constraints = &GrantConstraints{ExternalRoleRef: "reader", MaxAuthenticationAgeSeconds: &age}
	if !allow.parseWindow(start.Format(time.RFC3339), UntilRevoked) {
		t.Fatal("invalid fixture")
	}
	deny := validBundle(start).Bundle.Grants[0]
	deny.GrantID = "temporary-denial"
	deny.ValidUntil = start.Add(30 * time.Second)
	deny.Constraints = &GrantConstraints{Effect: "DENY"}
	bundle.Grants = append(bundle.Grants, deny)
	if err := bundle.Validate(); err != nil {
		t.Fatal(err)
	}
	p := orchestration.Identity{PrincipalID: "user-a", TenantID: "tenant-a", ActorType: "HUMAN",
		Scopes: []string{"operations.status.read"}, Claims: &orchestration.IdentityClaims{
			ExternalRoleRefs: []string{"reader"}, AuthenticatedAt: start,
		}}
	for seconds, want := range map[int]string{29: "EXPLICIT_DENY", 30: "ALLOW", 60: "NO_APPLICABLE_GRANT"} {
		at := start.Add(time.Duration(seconds) * time.Second)
		d := evaluate(bundle, p, orchestration.ResourceContext{TenantID: p.TenantID}, "ouf.system.status", "READ", at)
		if d.DecisionCode != want {
			t.Errorf("at %v: got %s, want %s", at, d.DecisionCode, want)
		}
	}
}
