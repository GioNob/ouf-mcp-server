package analysis

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"strings"
	"sync/atomic"
	"time"
)

// A single pin read and its immediately following column lookup. Never
// attached to a draft, authority queue, observation, request hash or result.
type csvProfileKey struct{}

type csvProfileExchange struct {
	practice, hash, publication, batch string
	proof                              atomic.Pointer[string]
}

// WithCSVProfile allocates a fresh, single-use exchange for a frozen pin.
func WithCSVProfile(ctx context.Context, pin CSVPin, batch string) context.Context {
	return context.WithValue(ctx, csvProfileKey{}, &csvProfileExchange{practice: pin.PracticeRef, hash: pin.ProfileHash, publication: pin.Catalog.PublicationSetID, batch: batch})
}

// CaptureCSVProfile is called only by the private GET adapter. An absent header is
// the pre-binding protocol. Keep duplicates distinct from that legacy case.
func CaptureCSVProfile(ctx context.Context, values []string) {
	x, _ := ctx.Value(csvProfileKey{}).(*csvProfileExchange)
	if x == nil {
		return
	}
	if len(values) == 0 {
		x.proof.Store(nil)
		return
	}
	var proof string
	if len(values) == 1 && len(values[0]) <= 4140 {
		proof = values[0]
	}
	x.proof.Store(&proof)
}

// TakeCSVProfile consumes the detached proof even on failure. The Gateway
// alone authenticates it. Inspect the lifetime only to avoid sending stale
// evidence, and use the independently checked pin for both selectors.
func TakeCSVProfile(ctx context.Context, args json.RawMessage, batch string) (proof, practice, hash string, err error) {
	x, _ := ctx.Value(csvProfileKey{}).(*csvProfileExchange)
	if x == nil {
		return
	}
	raw := x.proof.Swap(nil)
	if raw == nil {
		return
	}
	var a struct {
		Contract, PublicationSetID string
		RowCount                   json.RawMessage
	}
	if json.Unmarshal(args, &a) != nil || a.Contract != columnContract || a.RowCount != nil {
		return
	}
	if a.PublicationSetID != x.publication || batch != "" && batch != x.batch || !CanonicalUUID(x.practice) || !unitHash.MatchString(x.hash) {
		return "", "", "", ErrProfile
	}
	if _, err := csvProfileExpiry(*raw); err != nil {
		return "", "", "", err
	}
	return *raw, x.practice, x.hash, nil
}

func csvProfileExpiry(raw string) (time.Time, error) {
	encoded, sig, ok := strings.Cut(raw, ".")
	if !ok || len(encoded) > 4096 || len(sig) != 43 || strings.ContainsAny(raw, "\r\n") {
		return time.Time{}, ErrProfile
	}
	var lifetime struct{ Iat, Exp int64 }
	data, payloadErr := base64.RawURLEncoding.DecodeString(encoded)
	mac, macErr := base64.RawURLEncoding.DecodeString(sig)
	now := time.Now().Unix()
	if payloadErr != nil || macErr != nil || len(mac) != 32 || !ValidEvidenceJSON(data) || json.Unmarshal(data, &lifetime) != nil ||
		lifetime.Iat <= 0 || lifetime.Iat > now || lifetime.Exp <= lifetime.Iat || lifetime.Exp-lifetime.Iat > 30 {
		return time.Time{}, ErrProfile
	}
	if now >= lifetime.Exp {
		return time.Time{}, ErrUnavailable
	}
	return time.Unix(lifetime.Exp, 0), nil
}
