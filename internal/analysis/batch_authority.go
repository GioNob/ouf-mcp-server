package analysis

import (
	"encoding/base64"
	"encoding/json"
	"strings"
	"sync"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// BatchDecisionAuthorities serves explicit HUMAN decision effects.
// Work admitted by D-104 does not consult this cache.
type BatchDecisionAuthorities struct {
	mu     sync.Mutex
	proofs map[string]batchAuthority
}

type batchAuthority struct {
	identity orchestration.Identity
	expires  time.Time
	lastUsed time.Time
	resumeAt time.Time
	failures int
}

func BatchAuthorityBinding(i orchestration.Identity) string {
	return visibilityDigest(i, orchestration.AuthorizationDecision{})
}

func (a *BatchDecisionAuthorities) Observe(id string, i orchestration.Identity) {
	a.observe(id, i, 0)
}

func (a *BatchDecisionAuthorities) observe(id string, i orchestration.Identity, reserve time.Duration) bool {
	expires, ok := delegationExpiry(id, i)
	now := time.Now()
	if !ok || !expires.After(now.Add(reserve)) || expires.After(now.Add(time.Minute)) {
		return false
	}
	return a.remember(id, i, now, expires)
}

func delegationExpiry(id string, i orchestration.Identity) (time.Time, bool) {
	payload, mac, ok := strings.Cut(i.Delegation, ".")
	if !ok || mac == "" || i.ActorType != "HUMAN" || !IdentityScope(i).Valid() || ValidateID(id) != nil {
		return time.Time{}, false
	}
	raw, err := base64.RawURLEncoding.DecodeString(payload)
	var claims struct {
		Version int    `json:"v"`
		Expiry  int64  `json:"exp"`
		Purpose string `json:"purpose"`
	}
	if err != nil || json.Unmarshal(raw, &claims) != nil || claims.Version != 1 || claims.Purpose != "mcp-execute" {
		return time.Time{}, false
	}
	// The Gateway verifies the MAC on every owner invocation. This expiry
	// only limits local retention and does not confer dispatch authority.
	return time.Unix(claims.Expiry, 0), true
}

func (a *BatchDecisionAuthorities) remember(id string, i orchestration.Identity, now, expires time.Time) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.proofs == nil {
		a.proofs = make(map[string]batchAuthority)
	}
	a.prune(now)
	prior, present := a.proofs[id]
	if !present && len(a.proofs) >= 4096 {
		return false
	}
	if !expires.After(prior.expires) {
		return BatchAuthorityBinding(prior.identity) == BatchAuthorityBinding(i)
	}
	a.proofs[id] = batchAuthority{identity: i, expires: expires, lastUsed: prior.lastUsed, resumeAt: prior.resumeAt, failures: prior.failures}
	return true
}

func (a *BatchDecisionAuthorities) HasProof(id string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return time.Now().Before(a.proofs[id].expires)
}

func (a *BatchDecisionAuthorities) prune(now time.Time) {
	for id, proof := range a.proofs {
		if !proof.expires.After(now) {
			delete(a.proofs, id)
		}
	}
}

func (a *BatchDecisionAuthorities) next(now time.Time) (string, orchestration.Identity, time.Time) {
	return a.nextBefore(now, time.Time{})
}

func (a *BatchDecisionAuthorities) nextBefore(now, before time.Time) (string, orchestration.Identity, time.Time) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.prune(now)
	var selected string
	var first batchAuthority
	for id, proof := range a.proofs {
		if proof.resumeAt.After(now) || !before.IsZero() && !proof.lastUsed.Before(before) {
			continue
		}
		if selected == "" || proof.lastUsed.Before(first.lastUsed) || (proof.lastUsed.Equal(first.lastUsed) && id < selected) {
			selected, first = id, proof
		}
	}
	if selected != "" {
		first.lastUsed = now
		a.proofs[selected] = first
	}
	return selected, first.identity, first.expires
}
