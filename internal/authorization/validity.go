package authorization

import (
	"bytes"
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"time"
)

const UntilRevoked = "UNTIL_REVOKED"

// time.Parse alone also accepts a one-digit hour, comma fractions and +24:00.
const InstantPattern = `^[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt]([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]([.][0-9]{1,9})?([Zz]|[+-]((0[0-9]|1[0-7]):[0-5][0-9]|18:00))$`

var instant = regexp.MustCompile(InstantPattern)

// Same reserved range as the Authorization SDK. Compare instants, not local years.
var reserved = time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC)

func (g Grant) validWindow() bool {
	if g.ValidFrom.IsZero() || !g.ValidFrom.Before(reserved) {
		return false
	}
	if g.untilRevoked {
		return g.ValidUntil.IsZero()
	}
	return !g.ValidUntil.IsZero() && g.ValidUntil.After(g.ValidFrom) && g.ValidUntil.Before(reserved)
}

func permissionInstant(text string) time.Time {
	if !instant.MatchString(text) {
		return time.Time{}
	}
	value, err := time.Parse(time.RFC3339, strings.ToUpper(text))
	if err != nil {
		return time.Time{}
	}
	return value
}

func (g *Grant) parseWindow(from, until string) bool {
	g.ValidFrom = permissionInstant(from)
	g.untilRevoked = until == UntilRevoked
	if g.untilRevoked {
		g.ValidUntil = time.Time{}
	} else {
		g.ValidUntil = permissionInstant(until)
	}
	return g.validWindow()
}

// ValidPermissionWindow applies the same contract to proposals and role assignments.
func ValidPermissionWindow(from, until string) bool {
	var g Grant
	return g.parseWindow(from, until)
}

// A zero time alone never grants indefinite access. Keep the explicit choice
// through the cache's JSON copy without manufacturing a timestamp.
type plainGrant Grant

func (g *Grant) UnmarshalJSON(raw []byte) error {
	var wire struct {
		plainGrant
		From  string `json:"validFrom"`
		Until string `json:"validUntil"`
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&wire); err != nil {
		return err
	}
	decoded := Grant(wire.plainGrant)
	if !decoded.parseWindow(wire.From, wire.Until) {
		return errors.New("invalid grant validity window")
	}
	*g = decoded
	return nil
}

func (g Grant) MarshalJSON() ([]byte, error) {
	if !g.untilRevoked {
		return json.Marshal(plainGrant(g))
	}
	return json.Marshal(struct {
		plainGrant
		Until string `json:"validUntil"`
	}{plainGrant(g), UntilRevoked})
}
