package nextstep

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

// CellField is shared by live continuations, cached schemas and chat projection.
func CellField(name string) bool {
	switch strings.ToLower(name) {
	case "entries", "values", "cells", "when", "evidence", "examples", "evidencerefs", "rows", "valuemaps", "localmap", "typedcolumns", "readerproofs", "codelistproposals",
		"sampledata", "samplerows", "distinctvalues", "distinctvaluescomplete", "distinctvaluescursor", "samplevalues", "samples", "sample", "counterexample", "sentinels", "enum", "original", "originalvalue",
		"coderesolutions", "codehash", "frequencies", "histogram", "diagnostic", "evidenceref", "observations", "unresolvedvalues", "residualcodes", "redactedsample":
		return true
	}
	return false
}

// Inspect the wire form, including typed slices and embedded RawMessage.
func PrivateArguments(args Object) bool {
	if !manifest.CodelistEnabled() {
		return false
	}
	raw, err := json.Marshal(args)
	if err != nil {
		return true
	}
	var value any
	if json.Unmarshal(raw, &value) != nil {
		return true
	}
	return containsCells(value)
}

func containsCells(value any) bool {
	switch v := value.(type) {
	case Object:
		for key, child := range v {
			// A projected observation may keep a subset of these containers.
			// Command arguments must round-trip intact, so keep them server-side.
			switch strings.ToLower(key) {
			case "columns":
				// Discovery work carries only column ordinals.
				ordinals, ok := child.([]any)
				if !ok {
					return true
				}
				for _, x := range ordinals {
					if n, ok := x.(float64); !ok || n < 0 || n >= 1024 || n != float64(int(n)) {
						return true
					}
				}
			case "model", "diagnostics", "disposition", "tabledetail", "detail", "codelistevidence", "codelistverification", "codelistreceipt", "codelistsummaries", "unresolved":
				return true
			}
			if CellField(key) || containsCells(child) {
				return true
			}
		}
	case []any:
		for _, child := range v {
			if containsCells(child) {
				return true
			}
		}
	}
	return false
}

// Keep ciphertext only. The signed wait carries a random lookup key, bound
// to the same principal. Missing, expired or consumed entries fail closed.
type privateInput struct {
	sealed []byte
	end    time.Time
}
type privateInputs struct {
	sync.Mutex
	items map[string]privateInput
	bytes int
}

var errPrivateInput = errors.New("private wait input unavailable")

func (s *Signer) retain(ref *WaitRef, binding []byte) error {
	raw, err := json.Marshal(ref.Args)
	if err != nil {
		return err
	}
	nonce := make([]byte, s.cipher.NonceSize())
	if _, err = rand.Read(nonce); err != nil {
		return err
	}
	id := rand.Text()
	sealed := s.cipher.Seal(nonce, nonce, raw, privateBinding(id+ref.Read, binding))
	end, err := time.Parse(time.RFC3339Nano, ref.Deadline)
	if err != nil {
		due, _ := time.Parse(time.RFC3339Nano, ref.NotBefore)
		end = due.Add(DefaultWaitMaxSeconds * time.Second)
	}
	now := time.Now()
	p := &s.inputs
	p.Lock()
	defer p.Unlock()
	if p.items == nil {
		p.items = make(map[string]privateInput)
	}
	for k, item := range p.items {
		if !now.Before(item.end) {
			p.remove(k)
		}
	}
	if len(p.items) >= 1024 || p.bytes+len(sealed) > 64<<20 || !now.Before(end) {
		return errPrivateInput
	}
	p.items[id] = privateInput{sealed, end}
	p.bytes += len(sealed)
	ref.InputID = id
	return nil
}

func privateBinding(id string, binding []byte) []byte {
	return []byte("ouf.private.wait/" + id + "/" + base64.RawURLEncoding.EncodeToString(binding))
}

func (p *privateInputs) remove(id string) {
	p.bytes -= len(p.items[id].sealed)
	delete(p.items, id)
}

func (s *Signer) restore(ref *WaitRef, binding []byte) error {
	raw, err := s.input(ref.InputID, ref.Read, binding, false)
	if err != nil {
		return err
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	return d.Decode(&ref.Args)
}

// Only the due command exposes the random ID. Authenticate both tool and
// principal before consuming it. Competing callers cannot dispatch twice.
func (s *Signer) ClaimCommand(id, tool string, binding []byte) ([]byte, error) {
	return s.input(id, tool, binding, true)
}

func (s *Signer) input(id, tool string, binding []byte, consume bool) ([]byte, error) {
	if s == nil || len(binding) == 0 || !manifest.CodelistEnabled() {
		return nil, errPrivateInput
	}
	p := &s.inputs
	p.Lock()
	item, ok := p.items[id]
	p.Unlock()
	if !ok || !time.Now().Before(item.end) {
		return nil, errPrivateInput
	}
	n := s.cipher.NonceSize()
	raw, err := s.cipher.Open(nil, item.sealed[:n], item.sealed[n:], privateBinding(id+tool, binding))
	if err != nil {
		return nil, errPrivateInput
	}
	if consume {
		p.Lock()
		defer p.Unlock()
		if _, ok := p.items[id]; !ok || !time.Now().Before(item.end) {
			return nil, errPrivateInput
		}
		p.remove(id)
	}
	return raw, nil
}
