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

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

// CellField is shared by live continuations, cached schemas and chat projection.
func CellField(name string) bool {
	if manifest.CodelistV2Enabled() && strings.EqualFold(name, "placeholders") {
		return true
	}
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

// The cache preserves exact inputs (including proposals refused before
// admission). Only a read selector survives eviction in the signed token.
type privateInput struct {
	sealed []byte
	end    time.Time
}
type privateInputs struct {
	sync.Mutex
	items map[string]privateInput
	bytes int
}

var ErrPrivateInput = errors.New("private wait input unavailable")

func (r WaitRef) selector() (string, Object) {
	id, _ := r.Args["analysisId"].(string)
	key, _ := r.Args["commandKey"].(string)
	if r.Read == "semantic.propose" && key != "" {
		args := Object{"commandKey": key}
		if analysis.ValidateID(id) == nil {
			args["analysisId"] = id
		}
		return "semantic.proposal.read", args
	}
	if analysis.ValidateID(id) == nil {
		return "source.analysis.read", Object{"analysisId": id, "view": "ROW_MODEL"}
	}
	return "", nil
}

func (r WaitRef) RecoverPrivate(e Engine) Object {
	tool, args := r.selector()
	message := "Non ho più i dati della richiesta. Verifica prima l’esito nella pratica. Solo se non è stata eseguita, ripresenta la richiesta a " + r.Read + " con gli stessi dati e la stessa chiave. Non incollare dati riservati in chat."
	if tool == "" || e.Valid != nil && !e.Valid(tool, args) {
		return ManualBlock("PRIVATE_INPUT_REQUIRED", message, "AGENT")
	}
	var obs Object
	if r.NotBefore != "" {
		obs = Object{"notBefore": r.NotBefore}
	}
	next := (WaitRef{Read: tool, Args: args}).Refresh(e, obs)
	if next["action"] == "BLOCKED" {
		return next
	}
	next["userMessage"] = "Non ho più i dati della richiesta. Rileggo la pratica per riprendere dall’ultimo passaggio registrato."
	if tool == "semantic.proposal.read" {
		next["userMessage"] = "Verifica la ricevuta e segui il passo indicato. Se il servizio conferma che la proposta manca, ripeti la richiesta originale a semantic.propose con la stessa chiave."
	}
	return next
}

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
		return ErrPrivateInput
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

// A wait cannot be used as a command. Only ResumeCommand issues a token
// under this binding, after the admission floor. Keyed commands can be
// repeated with identical input through the normal owner deduplication.
func (s *Signer) ClaimCommand(token, tool string, binding []byte) (WaitRef, error) {
	if len(binding) == 0 || !manifest.CodelistEnabled() {
		return WaitRef{}, errors.New("invalid command reference")
	}
	ref, err := s.open(token, privateBinding(tool, binding))
	if err != nil || ref.Read != tool || ref.InputID == "" {
		return WaitRef{}, errors.New("invalid command reference")
	}
	err = s.restore(&ref, binding, true)
	return ref, err
}

func (s *Signer) restore(ref *WaitRef, binding []byte, command bool) error {
	if s == nil || len(binding) == 0 || !manifest.CodelistEnabled() {
		return ErrPrivateInput
	}
	id, tool := ref.InputID, ref.Read
	p := &s.inputs
	p.Lock()
	item, ok := p.items[id]
	p.Unlock()
	if !ok || !time.Now().Before(item.end) {
		return ErrPrivateInput
	}
	n := s.cipher.NonceSize()
	raw, err := s.cipher.Open(nil, item.sealed[:n], item.sealed[n:], privateBinding(id+tool, binding))
	if err != nil {
		return err
	}
	// Decode into a fresh map: the recovery selector is not command input.
	var args Object
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if err := d.Decode(&args); err != nil {
		return err
	}
	if key, _ := args["commandKey"].(string); command && key == "" {
		p.Lock()
		defer p.Unlock()
		if _, ok := p.items[id]; !ok || !time.Now().Before(item.end) {
			return ErrPrivateInput
		}
		p.remove(id)
	}
	ref.Args = args
	return nil
}
