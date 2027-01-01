package nextstep

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

const CSVHeaderWait = "CSV_HEADER_CONFIRMATION_REQUIRED"

type WaitRef struct {
	Successor      string        `json:"cs,omitempty"`
	CSVVersion     int64         `json:"cv,omitempty"`
	ResumeCall     bool          `json:"br,omitempty"`
	Since          int64         `json:"z,omitempty"`
	Progress       string        `json:"p,omitempty"`
	Message        string        `json:"m,omitempty"`
	InputID        string        `json:"pi,omitempty"`
	NotBefore      string        `json:"n,omitempty"`
	Terminal       []string      `json:"t,omitempty"`
	ArgsHash       string        `json:"h,omitempty"`
	Read           string        `json:"r"`
	Args           Object        `json:"a"`
	State          string        `json:"s,omitempty"`
	Version        string        `json:"v"`
	Resource       string        `json:"i,omitempty"`
	Deadline       string        `json:"d"`
	URL            string        `json:"u"`
	Decision       string        `json:"k"`
	Reason         string        `json:"c"`
	LinkEnd        string        `json:"e,omitempty"`
	LinkOwner      string        `json:"o,omitempty"`
	Incident       string        `json:"ik,omitempty"`
	ObservedSchema string        `json:"os,omitempty"`
	RevisionParent string        `json:"rp,omitempty"`
	Summary        *SummaryRetry `json:"sr,omitempty"`
	Attempt        int           `json:"ra,omitempty"` // Retries of the same step already waited (D-155).
	LocalRetry     bool          `json:"lr,omitempty"` // The poll has no external expiry.
}

type Signer struct {
	startMu           sync.Mutex
	starts            map[[32]byte]time.Time
	order             [][32]byte
	inputs            privateInputs
	cipher            cipher.AEAD
	batchPollNonceKey []byte
}

// Only keyed commands are replays. A user asking for status again gets a
// fresh clock. Keep no input or owner data in the bounded fallback.
func (e Engine) commandWait(tool string, input, obs Object) Engine {
	key, _ := input["commandKey"].(string)
	if key == "" || e.Signer == nil || !e.WaitStarted.IsZero() {
		return e
	}
	now := e.clock()
	result, _ := obs["result"].(Object)
	for _, source := range []Object{obs, result} {
		for _, name := range []string{"startedAt", "createdAt"} {
			raw, _ := source[name].(string)
			if at, err := time.Parse(time.RFC3339Nano, raw); err == nil && !at.After(now) {
				e.WaitStarted = at
				return e
			}
		}
	}
	return e.firstSeen(now, tool, Object{"commandKey": key})
}

func (e Engine) firstSeen(now time.Time, tool string, input Object) Engine {
	// A receipt may acquire new metadata between reads of the same command.
	raw, err := json.Marshal([]any{e.Binding, tool, input})
	if err != nil || e.Signer == nil {
		e.waitStartFailed = true
		return e
	}
	id := sha256.Sum256(raw)
	if e.FirstWaitStart != nil {
		start, err := e.FirstWaitStart(id, now)
		if err != nil || start.IsZero() || start.After(e.clock()) {
			e.waitStartFailed = true
			return e
		}
		e.WaitStarted = start
		return e
	}
	s := e.Signer
	s.startMu.Lock()
	defer s.startMu.Unlock()
	if s.starts == nil {
		s.starts = make(map[[32]byte]time.Time)
	}
	if at, ok := s.starts[id]; ok {
		e.WaitStarted = at
		return e
	}
	if len(s.order) == 4096 {
		delete(s.starts, s.order[0])
		s.order = s.order[1:]
	}
	s.starts[id] = now
	s.order = append(s.order, id)
	e.WaitStarted = now
	return e
}

func NewSigner(key []byte) (*Signer, error) {
	if len(key) != 32 {
		return nil, errors.New("wait signing key must contain 32 bytes")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte("ouf.next-step.v1/batch-poll/nonce"))
	return &Signer{cipher: aead, batchPollNonceKey: mac.Sum(nil)}, nil
}

func Version(obs Object) string {
	if obs["state"] == "REVISION_PENDING" {
		if fingerprint, ok := obs["comparisonFingerprint"].(string); ok && fingerprint != "" {
			raw, _ := json.Marshal([]any{fingerprint, obs["observationVersion"]})
			sum := sha256.Sum256(raw)
			return base64.RawURLEncoding.EncodeToString(sum[:])
		}
	}
	// Both owner validators cover the complete authorized decision projection.
	if v, ok := get(obs, nil, "observationVersion|version").(string); ok && v != "" {
		return v
	}
	obs = recoveryObservation(obs)
	version := get(obs, nil, "stateVersion|lockVersion|rowVersion|expectedRowVersion|expectedVersion|control_version|revision")
	if version == nil {
		return ""
	}
	// Activation phases and human eligibility can change at the same lock version.
	fields := []any{version}
	for _, field := range []string{"state", "status", "challengeId", "challengeStatus", "lifecycleStatus", "runState", "run_state", "decisionDeadline", "recoveryAction", "error_code", "allowedActions", "activationProgress.readiness_phase", "activationProgress.readiness_generation", "activationProgress.humanRecheckAllowed"} {
		fields = append(fields, lookup(obs, field))
	}
	raw, _ := json.Marshal(fields)
	sum := sha256.Sum256(raw)
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

func ObservedState(obs Object) string {
	state, _ := get(obs, nil, "state|workflowState|runState|run_state|status").(string)
	return state
}

func Resource(obs Object) string {
	s, _ := get(obs, nil, "runId|job_ref").(string)
	return s
}

// Exact selectors remain in the signed read arguments. A conditional receipt
// may omit them; an owner returning a conflicting selector cannot advance it.
func (r WaitRef) MatchesResource(obs Object) bool {
	if obs == nil {
		return false
	}
	if r.Reason == CSVHeaderWait {
		// Header confirmation changes neither the profile ID nor its version.
		return obs["format"] == "CSV" && obs["assetId"] == r.Args["assetId"] &&
			obs["profileId"] == r.Args["profileId"] && fmt.Sprint(obs["profileVersion"]) == r.Version
	}
	if r.Incident != "" && obs["incidentKey"] != r.Incident {
		return false
	}
	for _, field := range []string{"requestId", "jobId", "analysisId", "handoffId", "sourceId", "onboardingVersionId", "commandKey", "proposalId", "reviewBatchId", "practiceRef", "collection", "publicationRef", "incidentKey"} {
		if expected, bound := r.Args[field]; bound {
			if current, present := obs[field]; present {
				s, ok := current.(string)
				if !ok || expected != s {
					return false
				}
			}
		}
	}
	if r.Reason == ReviewBatch {
		if obs["changed"] == false && Version(obs) == r.Version && obs["reviewBatchId"] == nil {
			return true
		}
		return r.Resource != "" && obs["reviewBatchId"] == r.Resource
	}
	return r.Resource == "" || Resource(obs) == r.Resource
}

func (r WaitRef) Block(reason, message string) Object {
	if PrivateArguments(r.Args) {
		return ManualBlock(reason, message, "OPERATOR")
	}
	s := Block(reason, r.Read, message)
	s["alternatives"].([]Object)[0]["arguments"] = r.Args
	if reason == "WAIT_DEADLINE_EXPIRED" && r.Read == "source.file.upload.status" {
		s["userMessage"] = "L’attesa è scaduta. Rileggi l’esito registrato oppure, su richiesta dell’utente, apri un nuovo selettore."
		s["alternatives"] = append(s["alternatives"].([]Object), Object{"action": "CALL_TOOL", "tool": "source.file.upload", "arguments": Object{}, "reasonCode": reason, "userMessage": "Apri un nuovo selettore su richiesta dell’utente."})
	}
	return s
}

type LinkStatus uint8

const (
	LinkPermanent LinkStatus = iota // Missing configuration or invalid owner response.
	LinkAvailable
	LinkDenied
	LinkTransient
)

type LinkResult struct {
	Status     LinkStatus
	Capability string
	Reason     string
	RetryAfter string
	URL        string
	ExpiresAt  string
}

func validReviewURL(link string) bool {
	u, err := url.Parse(link)
	return err == nil && u.Scheme == "https" && u.Hostname() != "" && u.User == nil
}

// reviewLinkFault tells why the link of a card cannot be shown, or nothing. A
// card is shown only at the address of our own THS, taken from the
// configuration of this installation: an owner could send any other site.
func reviewLinkFault(link string) string {
	const remedy = " Avvisa chi gestisce l’installazione: ricontrollo da solo."
	switch origin := analysis.TableReviewOrigin(); {
	case link == "":
		return ""
	case origin == "":
		return "In questa installazione l’indirizzo della THS manca o non è valido, quindi non mostro la scheda." + remedy
	case !analysis.AtReviewOrigin(origin, link):
		return "L’indirizzo della scheda non è quello della nostra THS, quindi non lo mostro." + remedy
	}
	return ""
}

// publishedDataLink accepts only the page of this practice on our THS.
func publishedDataLink(practice, link string) bool {
	return analysis.PublishedDataLink(practice, link)
}

func OwnerLink(link, end string, now time.Time) LinkResult {
	exp, err := time.Parse(time.RFC3339Nano, end)
	if !validReviewURL(link) || err != nil || !now.Before(exp) {
		return LinkResult{}
	}
	return LinkResult{Status: LinkAvailable, URL: link, ExpiresAt: end}
}

func (s *Signer) Issue(binding []byte, r manifest.Rule, args, obs Object, onboardingLink LinkResult, now time.Time) (step Object) {
	run := r.Tool == "ouf.ingestion.status"
	semantic := r.Tool == "semantic.proposal.read" || r.Reason == CSVTermsWait && r.Tool == "source.analysis.read"
	const unavailable = "La lavorazione è ferma. Il collegamento di recupero non è disponibile. "
	if (run || semantic) && onboardingLink.Status == LinkDenied {
		step = PermissionDenied(onboardingLink.Capability, onboardingLink.Reason)
		if run {
			step["userMessage"] = unavailable + step["userMessage"].(string)
		}
		return step
	}
	if run {
		// All terminal fallbacks without a link need the operator, including
		// an expired polling window. Preserve signed polls and valid actions.
		defer func() {
			if step["action"] == "BLOCKED" && (onboardingLink.Status != LinkAvailable || step["reasonCode"] == "OWNER_REVIEW_LINK_REQUIRED") {
				step = ManualBlock(step["reasonCode"].(string), unavailable+"Deve intervenire il responsabile operativo.", "OPERATOR")
			}
		}()
	}
	exp := get(obs, nil, "currentChallenge.expiresAt|expiresAt|expires_at|deadline")
	if r.Decision == "CHOOSE_FILE" {
		exp = obs["waitUntil"]
	}
	if semantic && exp == nil && onboardingLink.ExpiresAt != "" {
		exp = onboardingLink.ExpiresAt
	}
	if run {
		exp = obs["decisionDeadline"]
	}
	if r.Decision == "RECHECK" && lookup(obs, "activationProgress.budgetExpiresAt") != nil {
		exp = lookup(obs, "activationProgress.budgetExpiresAt")
	}
	deadline, err := time.Parse(time.RFC3339Nano, fmt.Sprint(exp))
	// Owners can publish a monitoring cutoff earlier than the decision itself.
	if cutoff, ok := obs["waitUntil"].(string); ok && r.Decision != "CHOOSE_FILE" {
		end, parseErr := time.Parse(time.RFC3339Nano, cutoff)
		if parseErr != nil {
			return ManualBlock("WAIT_OBSERVATION_REQUIRED", "Verifica la scadenza comunicata dall’owner.", "OPERATOR")
		}
		if err != nil || end.Before(deadline) {
			deadline, err = end, nil
		}
	}
	if err == nil && !now.Before(deadline) {
		closed := (WaitRef{Read: r.Tool, Args: args}).Block("WAIT_DEADLINE_EXPIRED", "La finestra è scaduta. Verifica lo stato corrente.")
		if r.Actor != "" {
			closed["actor"] = r.Actor
		}
		return closed
	}
	var link, linkEnd string
	if run || semantic {
		switch onboardingLink.Status {
		case LinkTransient:
			due, ok := orchestration.OwnerDue(obs, now, now.Add(time.Duration(orchestration.PollIntervalSeconds)*time.Second), onboardingLink.RetryAfter)
			if !ok {
				return ManualBlock("RETRY_WINDOW_UNAVAILABLE", "Chiedi all’operatore di verificare la finestra di ripresa.", "OPERATOR")
			}
			next := call("POLL", "OWNER_REVIEW_LINK_UNAVAILABLE", r.Tool, args)
			next["terminalStates"] = []string{"WAIT_FOR_HUMAN", "BLOCKED", "DONE", "CALL_TOOL"}
			if exp != nil {
				if err != nil || !due.Before(deadline) {
					return ManualBlock("RETRY_WINDOW_UNAVAILABLE", "Verifica la decisione nella THS. La finestra disponibile non consente un’altra lettura.", "HUMAN_THS")
				}
				next["deadline"] = deadline.UTC().Format(time.RFC3339Nano)
			}
			return s.issuePoll(binding, next, obs, now, due, 0)
		case LinkAvailable:
			link, linkEnd = onboardingLink.URL, onboardingLink.ExpiresAt
		}
	} else {
		link, _ = get(obs, nil, "currentChallenge.reviewUrl|reviewUrl|approvalPath").(string)
		if r.Decision == "CHOOSE_FILE" && r.Reason != CSVHeaderWait {
			link, _ = obs["pickerUrl"].(string)
		}
	}
	linkExpiry, parseErr := time.Parse(time.RFC3339Nano, linkEnd)
	if !validReviewURL(link) || ((run || semantic) && (parseErr != nil || !now.Before(linkExpiry))) {
		return ManualBlock("OWNER_REVIEW_LINK_REQUIRED", "Apri la THS e verifica la decisione con il responsabile della revisione.", "HUMAN_THS")
	}
	manual := func(code, message string) Object {
		blocked := Block(code, r.Tool, message)
		blocked["actor"] = "HUMAN_THS"
		alts := blocked["alternatives"].([]Object)
		alts[0]["arguments"] = args
		human := Object{"reviewUrl": link, "decisionKind": r.Decision}
		if linkEnd != "" {
			human["expiresAt"] = linkEnd
		}
		instruction := "Apri la pagina indicata per esaminare la decisione."
		if r.Action == "BLOCKED" {
			instruction = r.Message
		}
		blocked["alternatives"] = append([]Object{{
			"action": "WAIT_FOR_HUMAN", "reasonCode": r.Reason, "userMessage": instruction,
			"human": human,
		}}, alts...)
		return blocked
	}
	version := Version(obs)
	if r.Reason == CSVHeaderWait {
		version = fmt.Sprint(obs["profileVersion"])
	}
	if r.Action == "BLOCKED" {
		return manual(r.Reason, r.Message)
	}
	if err != nil || version == "" || (r.Tool == "ouf.ingestion.status" && Resource(obs) == "") {
		return manual("WAIT_OBSERVATION_REQUIRED", "Verifica versione, risorsa e scadenza della decisione.")
	}
	if s == nil || len(binding) == 0 {
		return manual("WAIT_CONFIGURATION_REQUIRED", "Verifica la configurazione dell’attesa e l’identità del chiamante.")
	}
	ref := WaitRef{
		Read: r.Tool, Args: args, Version: version, Resource: Resource(obs),
		Deadline: deadline.UTC().Format(time.RFC3339Nano), URL: link,
		Decision: r.Decision, Reason: r.Reason, LinkEnd: linkEnd,
	}
	if r.Tool == apiDelta || r.Tool == apiRead {
		// These read selectors identify the practice or incident. The run can
		// legitimately change when the human decision is applied.
		ref.Resource = ""
	}
	if r.Tool == apiDelta {
		ref.Incident, _ = obs["incidentKey"].(string)
		ref.ObservedSchema, _ = obs["observedSchemaRef"].(string)
		ref.RevisionParent, _ = obs["parentVersionId"].(string)
	}
	ref.State = ObservedState(obs)
	if CSVHuman(r.Reason) {
		ref.CSVVersion, _ = obs["csvVersion"].(int64)
		if r.Reason == orchestration.CSVRename || r.Reason == CSVAnomalies {
			ref.Successor, _ = obs["successor"].(string)
		}
	}
	if r.Reason == ReviewBatch {
		ref.Resource, _ = obs["reviewBatchId"].(string)
	}
	if semantic {
		ref.LinkOwner = "onboarding"
	}
	if original, ok := exp.(string); ok {
		if parsed, err := time.Parse(time.RFC3339Nano, original); err == nil && deadline.Equal(parsed) {
			ref.Deadline = original
		}
	}
	at, valid := orchestration.OwnerDue(obs, now, time.Time{}, "")
	if !valid {
		return manual("RETRY_WINDOW_UNAVAILABLE", "Verifica la finestra di ripresa.")
	}
	if at.After(now) {
		ref.NotBefore = at.UTC().Format(time.RFC3339Nano)
	}
	tokenRef := ref
	if args["projection"] == analysis.BatchMode {
		tokenRef.URL = ""
	}
	token, err := s.sealWait(tokenRef, binding, true)
	if err != nil {
		return manual("WAIT_REFERENCE_LIMIT", "Consulta lo stato della decisione.")
	}
	return ref.Next(token)
}

// After a pending observation, space further checks by half the elapsed
// time, between 30 seconds and 5 minutes.
const (
	pickerFirstCheck   = 30 * time.Second
	pickerLongestCheck = 5 * time.Minute
)

func PickerCheckDelay(issued, now time.Time) time.Duration {
	waited := now.Sub(issued)
	if issued.IsZero() || waited < 0 {
		waited = 0
	}
	return min(max(waited/2, pickerFirstCheck), pickerLongestCheck).Round(time.Second)
}

// LocalCheckAt leaves room for one last observation. In the last second
// wait for expiry instead of issuing an immediately due retry in a loop.
// Apply owner and admission bounds only after limiting the local pause.
func LocalCheckAt(now, at, deadline time.Time) time.Time {
	if deadline.IsZero() || at.Before(deadline) {
		return at
	}
	last := deadline.Add(-time.Second)
	if !last.After(now) {
		return deadline
	}
	return last
}

// PickerCheckAt keeps a later owner bound even if the link will expire first.
func PickerCheckAt(obs Object, now, owner, deadline time.Time) time.Time {
	issued, _ := time.Parse(time.RFC3339Nano, fmt.Sprint(obs["issuedAt"]))
	at := LocalCheckAt(now, now.Add(PickerCheckDelay(issued, now)), deadline)
	if owner.After(at) {
		return owner
	}
	return at
}

func (s *Signer) seal(ref WaitRef, binding []byte) (string, error) {
	return s.sealWait(ref, binding, false)
}

func (s *Signer) sealWait(ref WaitRef, binding []byte, stable bool) (string, error) {
	if s == nil || len(binding) == 0 {
		return "", errors.New("missing wait configuration")
	}
	if ref.InputID != "" || PrivateArguments(ref.Args) {
		if ref.InputID == "" {
			if err := s.retain(&ref, binding); err != nil {
				return "", err
			}
		}
		_, ref.Args = ref.selector()
		ref.ArgsHash = ""
	}
	body, err := json.Marshal(ref)
	if err != nil {
		return "", err
	}
	nonce := make([]byte, s.cipher.NonceSize())
	if stable {
		// Stable waits repeat the ciphertext only for identical data and
		// identity binding. Derive the nonce using a separate key.
		mac := hmac.New(sha256.New, s.batchPollNonceKey)
		mac.Write(binary.BigEndian.AppendUint64(nil, uint64(len(binding))))
		mac.Write(binding)
		mac.Write(body)
		copy(nonce, mac.Sum(nil))
	} else if _, err := rand.Read(nonce); err != nil {
		return "", err
	}
	token := base64.RawURLEncoding.EncodeToString(s.cipher.Seal(nonce, nonce, body, binding))
	if len(token) > 1024 {
		return "", errors.New("wait reference exceeds limit")
	}
	return token, nil
}

func argumentDigest(args Object) string {
	raw, _ := json.Marshal(args)
	sum := sha256.Sum256(raw)
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

// Machine observations may have no owner-supplied version. A digest of
// the bounded projection still identifies a changed result in that case.
func PollVersion(obs Object) string {
	if version := Version(obs); version != "" {
		return version
	}
	return argumentDigest(obs)
}

// Large inputs travel alongside the reference. Only the signed digest can
// restore them, including the original command key and exact JSON numbers.
func (r *WaitRef) RestoreArgs(args Object) bool {
	if r.ArgsHash == "" {
		return args == nil
	}
	if args == nil || argumentDigest(args) != r.ArgsHash {
		return false
	}
	r.Args = args
	return true
}

type pollOptions struct {
	summary    *SummaryRetry
	localRetry bool
}

func (s *Signer) issuePoll(binding []byte, next, obs Object, now, due time.Time, attempt int, options ...pollOptions) Object {
	read := next["tool"].(string)
	if read == "ouf.wait" {
		return ManualBlock("WAIT_OBSERVATION_REQUIRED", "Recupera il riferimento all’osservazione originale.", "OPERATOR")
	}
	args := next["arguments"].(Object)
	reason := next["reasonCode"].(string)
	stable := !PrivateArguments(args)
	deadline, _ := next["deadline"].(string)
	ref := WaitRef{Since: now.UnixMilli(), Read: read, Args: args, Reason: reason, Terminal: next["terminalStates"].([]string),
		NotBefore: due.UTC().Format(time.RFC3339Nano), Deadline: deadline, State: ObservedState(obs), Version: PollVersion(obs), Attempt: attempt}
	if len(options) > 0 {
		ref.Summary, ref.LocalRetry = options[0].summary, options[0].localRetry
	}
	if read == "ouf.ingestion.status" {
		ref.Resource = Resource(obs)
	}
	ref.observe(obs, now)
	token, err := s.sealWait(ref, binding, stable)
	if err != nil && ref.Progress != "" && !errors.Is(err, ErrPrivateInput) {
		ref.Progress = ""
		token, err = s.sealWait(ref, binding, stable)
	}
	if errors.Is(err, ErrPrivateInput) {
		return ref.RecoverPrivate(Engine{Signer: s, Binding: binding})
	}
	if err != nil && s != nil && len(binding) != 0 && !PrivateArguments(args) {
		ref.ArgsHash, ref.Args = argumentDigest(args), nil
		token, err = s.sealWait(ref, binding, stable)
		ref.Args = args
	}
	if err != nil {
		return ManualBlock("WAIT_CONFIGURATION_REQUIRED", "Verifica la configurazione dell’attesa e l’identità del chiamante.", "OPERATOR")
	}
	return ref.pollNext(token, now)
}

// Postpone the same observation after a governed admission refusal. Preserve
// both the original lower bound and the original expiration.
func (s *Signer) Postpone(binding []byte, ref WaitRef, due, expiry time.Time) Object {
	if previous, err := time.Parse(time.RFC3339Nano, ref.NotBefore); err == nil && previous.After(due) {
		due = previous
	}
	if (IsBatchStatusPoll(ref.Reason) || ref.Args["projection"] == analysis.BatchMode) && !due.Before(expiry) {
		return ref.Block("WAIT_DEADLINE_EXPIRED", "Rileggi lo stato dell’analisi alla scadenza della finestra.")
	}
	ref.NotBefore = due.UTC().Format(time.RFC3339Nano)
	if previous, err := time.Parse(time.RFC3339Nano, ref.Deadline); err != nil || !previous.Equal(expiry) {
		ref.Deadline = expiry.UTC().Format(time.RFC3339Nano)
	}
	args := ref.Args
	if ref.ArgsHash != "" && !PrivateArguments(args) {
		ref.Args = nil
	}
	token, err := s.sealWait(ref, binding, true)
	if errors.Is(err, ErrPrivateInput) {
		return ref.RecoverPrivate(Engine{Signer: s, Binding: binding})
	}
	if err != nil {
		return ManualBlock("WAIT_REFERENCE_LIMIT", "Verifica la finestra di ammissione.", "OPERATOR")
	}
	ref.Args = args
	return ref.Next(token)
}

// Producers can customize the message after ownerNext signed the clock.
// Remember the final wording for the next wait, within the existing token limit.
func (s *Signer) BindPollMessage(binding []byte, next Object) {
	s.ContinuePoll(binding, next, WaitRef{}, nil)
}

// Carry only owner progress across transport windows, never retry clocks or revisions.
func (s *Signer) ContinuePoll(binding []byte, next Object, previous WaitRef, obs Object) {
	if next["action"] != "POLL" || next["tool"] != "ouf.wait" {
		return
	}
	args, _ := next["arguments"].(Object)
	token, _ := args["waitRef"].(string)
	message, _ := next["userMessage"].(string)
	ref, err := s.open(token, binding)
	if err != nil || len(ref.Terminal) == 0 {
		return
	}
	if previous.Since != 0 {
		ref.Since, ref.Progress = previous.Since, previous.Progress
	}
	old := ref.Progress
	ref.observe(obs, time.Now())
	if previous.Since == 0 && ref.Progress == old && (message == "" || message == ref.Next(token)["userMessage"]) {
		return
	}
	if message != ref.Next(token)["userMessage"] {
		ref.Message = message
	}
	if updated, err := s.sealWait(ref, binding, true); err == nil {
		args["waitRef"] = updated
	} else if previous.Since != 0 {
		ref.Message = ""
		updated, err := s.sealWait(ref, binding, true)
		if err != nil {
			ref.Progress = ""
			updated, err = s.sealWait(ref, binding, true)
		}
		if err == nil {
			args["waitRef"] = updated
		}
	}
}

func (r WaitRef) pollNext(token string, now time.Time) Object {
	args := Object{"waitRef": token}
	if r.ArgsHash != "" && !PrivateArguments(r.Args) {
		args["resumeArguments"] = r.Args
	}
	next := call("POLL", r.Reason, "ouf.wait", args)
	at, _ := time.Parse(time.RFC3339Nano, r.NotBefore)
	remaining := min(max(at.Sub(now), 0), time.Hour)
	next["pollAfterSeconds"] = max(1, int((remaining+time.Second-1)/time.Second))
	next["terminalStates"] = r.Terminal
	next["userMessage"] = "Chiama subito ouf.wait. Il server attende il momento indicato per proseguire."
	if manifest.RowModelV2Enabled() {
		next["userMessage"] = "L’elaborazione continua. Controllo io il prossimo aggiornamento, senza che tu debba scrivere."
	}
	if r.Deadline != "" {
		next["deadline"] = r.Deadline
	}
	if r.Message != "" {
		next["userMessage"] = r.Message
	}
	if r.Read == "ouf.ingestion.status" && r.Reason == "OWNER_REVIEW_LINK_UNAVAILABLE" {
		next["userMessage"] = "La lavorazione è ferma. Il collegamento di recupero non è disponibile. Ricontrollo io."
	}
	return next
}

// Only current owner-issued validators have these shapes. Legacy observations
// use our base64 digest and therefore take the unconditional read path.
func (r WaitRef) ReadArgs() Object {
	args := maps.Clone(r.Args)
	if len(r.Terminal) != 0 {
		return args
	}
	switch r.Read {
	case "source.onboarding.read":
		if len(r.Version) == 71 && strings.HasPrefix(r.Version, "sha256:") {
			args["ifObservationVersion"] = r.Version
		}
	case "semantic.proposal.read":
		if len(r.Version) == 64 {
			args["expectedVersion"] = r.Version
		}
	}
	return args
}

// The link was shown on entry. A new transport window keeps the
// original signed selector and deadline without inviting the person again.
func (r WaitRef) CSVWaiting(token string, interval time.Duration) Object {
	r.Terminal = []string{"DONE", "BLOCKED", "CALL_TOOL"}
	now := time.Now()
	r.NotBefore = now.Add(interval).Format(time.RFC3339Nano)
	r.Message = "Attendo la decisione nella scheda già indicata."
	return r.pollNext(token, now)
}

func (r WaitRef) Next(token string) Object {
	if len(r.Terminal) != 0 {
		return r.pollNext(token, time.Now())
	}
	if r.Args["projection"] == analysis.BatchMode && r.URL == "" {
		r.Terminal = []string{"DECIDED", "EXPIRED", "ACTIVE", "BLOCKED"}
		return r.pollNext(token, time.Now())
	}
	s := call("WAIT_FOR_HUMAN", r.Reason, "ouf.wait", Object{"waitRef": token})
	s["deadline"] = r.Deadline
	s["human"] = Object{"reviewUrl": r.URL, "decisionKind": r.Decision, "expiresAt": r.Deadline}
	if r.LinkEnd != "" {
		s["human"].(Object)["expiresAt"] = r.LinkEnd
	}
	s["userMessage"] = "La scheda è pronta per la revisione."
	if r.Decision == "CHOOSE_FILE" {
		s["userMessage"] = "Il selettore OUF è pronto per il file."
		// The person sees the link first; the server holds ouf.wait until the next check.
		if at, err := time.Parse(time.RFC3339Nano, r.NotBefore); err == nil {
			s["pollAfterSeconds"] = int(max(time.Until(at), 0).Round(time.Second) / time.Second)
		}
	}
	if CSVHuman(r.Reason) {
		s["actor"] = "HUMAN_THS"
		if r.Reason != CSVPartial && r.Reason != orchestration.CSVTermRecheck {
			delete(s["human"].(Object), "expiresAt")
		}
		switch r.Reason {
		case orchestration.CSVTermRecheck:
			s["userMessage"] = "La verifica dei termini è in attesa. Quando il registro torna disponibile, aggiorna la scheda nella THS."
		case orchestration.CSVRename:
			s["userMessage"] = "Conferma nella pagina privata quali colonne hanno cambiato nome. Dopo la conferma riprendo la verifica."
		case CSVPartial:
			s["userMessage"] = csvPartialMessage
		case CSVAnomalies:
			s["userMessage"] = "I dati sono pubblicati con anomalie. Verificale nella scheda THS e scegli «Prosegui con i dati pubblicati» per continuare."
		default:
			s["userMessage"] = "Tutte le righe sono in quarantena. Controllale nella scheda THS. Dopo la risposta riprendo questa pratica."
		}
	}
	if r.Reason == CSVHeaderWait {
		s["actor"] = "HUMAN_THS"
		s["userMessage"] = "Controlla in OUF che la prima riga del CSV contenga solo nomi di colonne."
	}
	if r.Decision == "ENTER_SOURCE_CREDENTIAL" {
		s["userMessage"] = "Apri il form autenticato della THS e inserisci lì la credenziale. Non incollarla in chat."
	}
	if r.Decision == "CONFIRM_SOURCE_TIME_ZERO" {
		s["userMessage"] = "Apri la THS e conferma se vuoi avviare ora la prima acquisizione della collezione."
	}
	if r.Reason == manifest.PracticeProposalPublication {
		// Voce 115: approving and publishing are two acts of the person.
		s["userMessage"] = "La proposta è approvata. Pubblicarla spetta a te: apri il link nella THS, seleziona di nuovo la proposta e premi «Pubblica». La chat attende la pubblicazione."
	}
	if r.Reason == "HUMAN_ACTIVATION_REQUIRED" {
		s["userMessage"] = "Apri la revisione della fonte nella THS e conferma l’attivazione. La chat attenderà il nuovo stato."
	}
	setWaitMessage(s, need(s["userMessage"].(string)))
	return s
}

func setWaitMessage(s Object, parts ...messagePart) {
	s["userMessage"] = fitMessage(messageMax, parts...)
	if s["action"] != "WAIT_FOR_HUMAN" {
		return
	}
	human, _ := s["human"].(Object)
	link, _ := human["reviewUrl"].(string)
	// A chat that only relays this message and then waits must still show the link.
	// A link that does not fit stays in human.reviewUrl.
	shown := "\nLink: " + link
	if message, ok := fitWhole(messageMax-runes(shown), parts...); link != "" && ok {
		s["userMessage"] = message + shown
	} else if link != "" && runes(link) <= messageMax {
		s["userMessage"] = link
		if short := "Apri il link per continuare.\n" + link; runes(short) <= messageMax {
			s["userMessage"] = short
		}
	}
}

func TableObservationVersion(id string, revision int64, phase string) string {
	return analysis.Digest([]any{"ouf.analysis.table-review.v1", id, revision, phase})
}

func (s *Signer) TableReview(binding []byte, id string, revision int64, phase, link string, expiry time.Time) Object {
	if s == nil || len(binding) == 0 || !validReviewURL(link) || !time.Now().Before(expiry) {
		return BatchBlock("TABLE_REVIEW_WAIT_UNAVAILABLE")
	}
	ref := WaitRef{
		Read: "source.analysis.read", Args: Object{"analysisId": id, "view": "STATUS"},
		Version: TableObservationVersion(id, revision, phase), URL: link,
		Deadline: expiry.UTC().Format(time.RFC3339Nano), Reason: analysis.TableReviewRequired,
		Decision: "APPROVE_EACH_ROW",
	}
	token, err := s.sealWait(ref, binding, true)
	if err != nil {
		return BatchBlock("TABLE_REVIEW_WAIT_UNAVAILABLE")
	}
	next := ref.Next(token)
	next["actor"] = "HUMAN_THS"
	return next
}

func (r WaitRef) Refresh(e Engine, obs Object) Object {
	s := e.ownerCall("REFRESH_REVIEW_OBSERVATION", r.Read, r.Args, obs)
	if s["action"] == "CALL_TOOL" {
		s["userMessage"] = "Rileggi la decisione per aggiornare il collegamento di revisione."
	}
	return s
}

func (r WaitRef) ResumeCommand(e Engine) Object {
	args := r.Args
	if r.InputID != "" {
		token, err := e.Signer.seal(r, privateBinding(r.Read, e.Binding))
		if err != nil {
			return r.RecoverPrivate(e)
		}
		args = Object{"resumeRef": token}
	}
	next := e.ownerCall(r.Reason, r.Read, args, Object{"notBefore": r.NotBefore})
	if next["action"] == "CALL_TOOL" {
		next["userMessage"] = "La finestra è aperta. Riprendi il passo indicato."
	}
	return next
}

func (s *Signer) Open(token string, binding []byte) (WaitRef, error) {
	ref, err := s.open(token, binding)
	if err == nil && ref.InputID != "" {
		err = s.restore(&ref, binding, false)
	}
	// A legacy poll proves no elapsed idle time. ContinuePoll carries this
	// first observation forward without changing the signed retry deadline.
	if err == nil && len(ref.Terminal) > 0 && ref.Since <= 0 {
		ref.Since = time.Now().UnixMilli()
	}
	return ref, err
}

func (s *Signer) open(token string, binding []byte) (WaitRef, error) {
	var ref WaitRef
	if s == nil || len(binding) == 0 || len(token) < 32 || len(token) > 1024 {
		return ref, errors.New("invalid wait reference")
	}
	b, err := base64.RawURLEncoding.Strict().DecodeString(token)
	if err != nil || len(b) <= s.cipher.NonceSize() {
		return ref, errors.New("invalid wait reference")
	}
	n := s.cipher.NonceSize()
	plain, err := s.cipher.Open(nil, b[:n], b[n:], binding)
	decoder := json.NewDecoder(bytes.NewReader(plain))
	decoder.UseNumber()
	if err != nil || decoder.Decode(&ref) != nil {
		return WaitRef{}, errors.New("invalid wait reference")
	}
	return ref, nil
}

// The first successful observation sets the baseline. Only a change in owner
// state or work completed moves the idle clock. A station alone (e.g. a CSV
// read deferred after a 503), retry clocks and revisions prove no progress.
func (r *WaitRef) observe(obs Object, now time.Time) {
	if mark := progressMark(obs); mark != "" {
		if r.Progress != "" && mark != r.Progress {
			r.Since = now.UnixMilli()
		}
		r.Progress = mark
	}
}

func progressMark(obs Object) string {
	if obs["unchanged"] == true || obs["changed"] == false || obs["retryable"] == true ||
		obs["analysisId"] != nil && obs["revision"] == nil && obs["phase"] == nil && obs["station"] == nil && obs["mode"] == analysis.BatchMode {
		return ""
	}
	fields := Object{}
	for _, key := range []string{"phase", "state", "workflowState", "status", "stage", "percent", "percentage", "progressPercent", "processed", "completed", "loaded", "published", "total", "counts", "unitSummary", "progress",
		"runState", "run_state", "activationProgress.readiness_phase", "challengeStatus", "recoveryState", "recoveryAction", "scheduleRecoveryAction", "outcome",
		"lifecycle_state", "lifecycleState", "classification", "lifecycleStatus", "revisionStatus", "udpHandoffConfirmed",
		"candidateCount", "completedCandidateCount", "candidateDisposition", "count",
		"data.status", "data.phase", "data.counts", "data.progress",
		"data.confirmedCounts", "data.columnsVerified", "data.columnsToVerify", "data.batchNumber", "data.missingTerms",
		"rowsProcessed", "processedRows", "rowsLoaded", "progressPct", "data.percentage", "data.percent"} {
		v := lookup(obs, key)
		switch value := v.(type) {
		case nil:
			continue
		case string:
			if strings.TrimSpace(value) == "" {
				continue
			}
		case Object:
			if len(value) == 0 {
				continue
			}
		case []any:
			if len(value) == 0 {
				continue
			}
		}
		if key == "status" || key == "data.status" {
			if _, ok := v.(string); !ok {
				continue
			}
		}
		fields[key] = v
	}
	if len(fields) == 0 {
		return ""
	}
	for _, key := range []string{"station", "data.station"} {
		if station, _ := lookup(obs, key).(string); station != "" {
			fields[key] = station
		}
	}
	return argumentDigest(fields)[:16]
}

const BackgroundWait = "WAIT_BACKGROUND"

// Only the chat clock restarts on the next request. Keep the signed owner
// floor, expiry, attempt, input reference and command key intact.
func (s *Signer) BackgroundCommand(binding []byte, ref WaitRef, args Object, message string) Object {
	resume := ref
	resume.Since = 0
	resume.ResumeCall = true
	if token, err := s.sealWait(resume, binding, true); err == nil {
		args = maps.Clone(args)
		args["waitRef"] = token
	}
	ref.Read, ref.Args = "ouf.wait", args
	return ref.Background(message, true)
}

func (r WaitRef) Background(message string, readable bool) Object {
	message, _, _ = strings.Cut(message, "\nAdesso:")
	message = strings.ReplaceAll(message, "THS", "pagina di approvazione")
	if message == "" || strings.Contains(message, "ouf.wait") {
		message = "Attendo un aggiornamento della pratica."
	}
	lower := strings.ToLower(message)
	advice := ""
	if strings.Contains(message, csvHoldMessage("ACCESS")) || strings.Contains(message, csvHoldMessage("CONFIGURATION")) ||
		strings.Contains(lower, "permesso") && (strings.Contains(lower, "manca") || strings.Contains(lower, "negato") || strings.Contains(lower, "non hai")) ||
		strings.Contains(lower, "configurazione") && (strings.Contains(lower, "errata") || strings.Contains(lower, "manca") || strings.Contains(lower, "correggere") || strings.Contains(lower, "non valida") || strings.Contains(lower, "non è valida")) {
		advice = " Avvisa l’amministratore."
	}
	msg := "Non ci sono novità."
	if r.Since > 0 {
		msg = "Dalle " + display(time.UnixMilli(r.Since), displayTime) + " non ci sono novità."
	}
	msg += advice + " " + message
	next := ManualBlock(BackgroundWait, msg, "AGENT")
	if readable && !PrivateArguments(r.Args) {
		next = Block(BackgroundWait, r.Read, msg)
		alt := next["alternatives"].([]Object)[0]
		alt["arguments"] = r.Args
		alt["userMessage"] = "Quando chiedi «come va?» controllo lo stato aggiornato."
		if r.Read == "ouf.wait" {
			alt["userMessage"] = "Quando chiedi «come va?» riprendo lo stesso passaggio appena possibile."
		}
	}
	Guide(next)
	return next
}
