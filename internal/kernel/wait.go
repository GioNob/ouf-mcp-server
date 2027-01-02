package kernel

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"golang.org/x/sync/singleflight"
)

type internalWaitReadKey struct{}
type machineWaitReadKey struct{}

// A direct status read omits the URL. Retain only the encrypted receipt
// for the same principal, handoff and lifetime. Signed waits stand alone.
type pickerReceipt struct {
	token string
	end   time.Time
}

func (w *waitService) pickerMessage(binding []byte, id string, next nextstep.Object) {
	if id == "" || len(binding) == 0 || next["reasonCode"] != "FILE_SELECTION_PENDING" {
		return
	}
	end, err := time.Parse(time.RFC3339Nano, fmt.Sprint(next["deadline"]))
	if err != nil || !time.Now().Before(end) {
		return
	}
	key := sha256.Sum256(append(binding, []byte(id)...))
	w.mu.Lock()
	if next["action"] == "WAIT_FOR_HUMAN" {
		defer w.mu.Unlock()
		if w.pickers == nil {
			w.pickers = make(map[[32]byte]pickerReceipt)
		}
		if len(w.pickers) >= 1024 {
			for k, v := range w.pickers {
				if !time.Now().Before(v.end) {
					delete(w.pickers, k)
				}
			}
		}
		args, _ := next["arguments"].(nextstep.Object)
		if token, _ := args["waitRef"].(string); token != "" && len(w.pickers) < 1024 {
			w.pickers[key] = pickerReceipt{token, end}
		}
		return
	}
	cached := w.pickers[key]
	w.mu.Unlock()
	if next["action"] != "POLL" || !cached.end.Equal(end) {
		return
	}
	ref, err := w.signer.Open(cached.token, binding)
	if err == nil && ref.Args["handoffId"] == id && ref.Decision == "CHOOSE_FILE" {
		next["userMessage"] = ref.Next(cached.token)["userMessage"]
	}
}

type waitAdmission interface {
	ChargeWait(context.Context, orchestration.Identity, string, int) error
	ClaimWaitRead(context.Context, orchestration.Identity, string, time.Duration, time.Time) (time.Duration, error)
}

type waitService struct {
	maxSeconds, callsPerMinute int
	charge                     func(context.Context, orchestration.Identity) error
	claimRead                  func(context.Context, orchestration.Identity, string, time.Duration, time.Time) (time.Duration, error)
	signer                     *nextstep.Signer
	idle                       time.Duration
	interval, duration         time.Duration
	principalLimit             int
	totalLimit                 int
	reads                      readGate
	group                      singleflight.Group
	mu                         sync.Mutex
	pickers                    map[[32]byte]pickerReceipt
	active                     map[string]int
	total                      int
}

// Consume a slot at dispatch time. A delayed process cannot spend a backlog
// of reservations in one burst when its goroutines wake up together.
type readGate struct {
	mu     sync.Mutex
	next   time.Time
	gap    time.Duration
	recent map[string]time.Time
}

func (g *readGate) Wait(ctx context.Context) error {
	return g.waitFor(ctx, "", 0, 0, false)
}

func (g *readGate) waitFor(ctx context.Context, scope string, gap, interval time.Duration, reserve bool) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		g.mu.Lock()
		now := time.Now()
		delay := max(g.next.Sub(now), g.recent[scope].Add(gap).Sub(now))
		if delay <= 0 {
			g.next = now.Add(g.gap)
			if reserve {
				if g.recent == nil {
					g.recent = make(map[string]time.Time)
				}
				for key, at := range g.recent {
					if now.Sub(at) >= interval {
						delete(g.recent, key)
					}
				}
				g.recent[scope] = now
			}
			g.mu.Unlock()
			return nil
		}
		g.mu.Unlock()
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func setting(name string, def, low, high int) (int, error) {
	v, set := os.LookupEnv(name)
	if !set {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < low || n > high {
		return 0, fmt.Errorf("%s must be in [%d,%d]", name, low, high)
	}
	return n, nil
}

func configuredWait(installationKey []byte) (*waitService, error) {
	interval, e1 := setting("OUF_WAIT_INTERVAL_SECONDS", orchestration.PollIntervalSeconds, orchestration.PollIntervalSeconds, 45)
	duration, e2 := setting("OUF_WAIT_DURATION_SECONDS", 45, 5, 45)
	principal, e3 := setting("OUF_WAIT_PER_PRINCIPAL", 2, 1, 100)
	total, e4 := setting("OUF_WAIT_MAX_ACTIVE", 100, 1, 100)
	rps, e5 := setting("OUF_WAIT_OWNER_READS_PER_SECOND", 20, 1, 20)
	maximum, e6 := setting("OUF_WAIT_MAX_SECONDS", nextstep.DefaultWaitMaxSeconds, 1, nextstep.DefaultWaitMaxSeconds)
	calls, e7 := setting("OUF_ADMISSION_CALLS_PER_MINUTE", orchestration.DefaultAdmissionCallsPerMinute, 1, 2147483647)
	idle, e8 := setting("OUF_WAIT_NO_PROGRESS_SECONDS", 600, 1, 86400)
	if err := errors.Join(e1, e2, e3, e4, e5, e6, e7, e8); err != nil {
		return nil, err
	}
	if duration <= interval {
		return nil, errors.New("OUF wait duration must exceed the read interval")
	}
	w := &waitService{idle: time.Duration(idle) * time.Second, maxSeconds: maximum, callsPerMinute: calls, interval: time.Duration(interval) * time.Second, duration: time.Duration(duration) * time.Second,
		principalLimit: principal, totalLimit: total, active: map[string]int{},
		reads: readGate{gap: (time.Second + time.Duration(rps) - 1) / time.Duration(rps)}}
	if key, set := os.LookupEnv("OUF_WAIT_KEY_BASE64"); set {
		decoded, err := base64.StdEncoding.Strict().DecodeString(key)
		if err != nil {
			return nil, errors.New("invalid OUF_WAIT_KEY_BASE64")
		}
		w.signer, err = nextstep.NewSigner(decoded)
		if err != nil {
			return nil, err
		}
	} else if len(installationKey) >= 32 {
		// Domain separation keeps wait tokens independent of request fingerprints.
		mac := hmac.New(sha256.New, installationKey)
		mac.Write([]byte("ouf.next-step.v1/waitref/aes-256-gcm"))
		var err error
		w.signer, err = nextstep.NewSigner(mac.Sum(nil))
		if err != nil {
			return nil, err
		}
	}
	return w, nil
}

func (w *waitService) admit(scope string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.total >= w.totalLimit || w.active[scope] >= w.principalLimit {
		return false
	}
	w.active[scope]++
	w.total++
	return true
}

func (w *waitService) release(scope string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.total--
	w.active[scope]--
	if w.active[scope] == 0 {
		delete(w.active, scope)
	}
}

type safeWaitProjection struct{}

const waitProjectionMeta = "ouf/internalWaitProjection"

func waitProjection() mcp.Meta {
	return mcp.Meta{waitProjectionMeta: safeWaitProjection{}}
}
func waitResult(changed bool, observation, next nextstep.Object) *mcp.CallToolResult {
	out := nextstep.Object{"changed": changed, "observation": observation, "next": next}
	// The structured result is authoritative. Text-only clients can also
	// consume the same envelope, subject to the serialized result budget.
	b, _ := json.Marshal(out)
	return &mcp.CallToolResult{Meta: waitProjection(), Content: []mcp.Content{&mcp.TextContent{Text: string(b)}}, StructuredContent: out}
}

func waitError(result *mcp.CallToolResult, next nextstep.Object) *mcp.CallToolResult {
	body := ownerObject(result)
	if body == nil {
		body = nextstep.Object{}
	}
	body["changed"], body["observation"], body["next"] = false, nil, next
	if code, _ := body["code"].(string); code != "" {
		if class, _, _ := nextstep.ClassifyFailure(code); class == nextstep.FailureRetry {
			body["retryable"] = next["action"] == "POLL"
		}
	}
	wire, _ := json.Marshal(body)
	meta := waitProjection()
	if reason, ok := result.Meta[onboardingReasonMeta].(string); ok {
		meta[onboardingReasonMeta] = reason
	}
	return &mcp.CallToolResult{Meta: meta, IsError: true, StructuredContent: body, Content: []mcp.Content{&mcp.TextContent{Text: string(wire)}}}
}

func (s *workflowServer) registerWait(c manifest.Capability) {
	var schema jsonschema.Schema
	if err := json.Unmarshal(c.InputSchema, &schema); err != nil {
		panic(err)
	}
	s.register(&mcp.Tool{Name: c.ToolName, Description: c.Description(), InputSchema: &schema, Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true}},
		func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			var input struct{ WaitRef string }
			if json.Unmarshal(req.Params.Arguments, &input) != nil {
				return errorResult("INVALID_TOOL_ARGUMENTS", false), nil
			}
			return s.wait(ctx, req, input.WaitRef), nil
		})
}

// The choices live in the paged draft. A wait observation carries only the status.
func (s *workflowServer) classChoiceRead(ctx context.Context, body, projected nextstep.Object) nextstep.Object {
	id, ok := body["analysisId"].(string)
	if !ok || !manifest.RowModelV2Enabled() || body["phase"] != "CLASS_CHOICE" || body["tableDraft"] == nil || projected["reasonCode"] != "TABLE_ROW_CLASS_REQUIRED" {
		return projected
	}
	projected = s.engine(ctx).BatchPageNext(tableReadArgs(id), false)
	projected["userMessage"] = "Esamino le interpretazioni disponibili per capire che cosa rappresenta una riga."
	return projected
}

// A chain of signed reads spends one chat admission and one transport window.
type waitWindow struct {
	until       time.Time
	expiry      time.Time
	scope       string
	observed    nextstep.Object
	last        nextstep.Object
	interrupted bool
}

func (s *workflowServer) wait(ctx context.Context, req *mcp.CallToolRequest, token string) *mcp.CallToolResult {
	var window waitWindow
	defer func() {
		if window.scope != "" {
			s.waits.release(window.scope)
		}
	}()
	binding := waitBinding(ctx)
	ref, err := s.waits.signer.Open(token, binding)
	var input struct{ ResumeArguments nextstep.Object }
	decoder := json.NewDecoder(bytes.NewReader(req.Params.Arguments))
	decoder.UseNumber()
	decodeErr := decoder.Decode(&input)
	if decodeErr == nil && err == nextstep.ErrPrivateInput && manifest.CodelistEnabled() && input.ResumeArguments == nil {
		return waitResult(false, nil, ref.RecoverPrivate(s.engine(ctx)))
	}
	if err != nil || decodeErr != nil || !ref.RestoreArgs(input.ResumeArguments) {
		return errorResult("WAIT_REFERENCE_INVALID", false)
	}
	for {
		window.observed = nil
		result := s.waitObservation(ctx, req, token, ref, &window)
		body, _ := result.StructuredContent.(nextstep.Object)
		next, _ := body["next"].(nextstep.Object)
		if next["action"] != "POLL" || next["tool"] != "ouf.wait" {
			return result
		}
		// A coalesced read may share its projection with another waiter.
		next = maps.Clone(next)
		args, _ := next["arguments"].(nextstep.Object)
		args = maps.Clone(args)
		next["arguments"] = args
		body["next"] = next
		s.waits.signer.ContinuePoll(binding, next, ref, window.observed)
		updated, _ := args["waitRef"].(string)
		follow, openErr := s.waits.signer.Open(updated, binding)
		// Silence during a scheduled retry is expected, even when the owner
		// asks for more time than the chat's no-progress window.
		retryClass, _, _ := nextstep.ClassifyFailure(follow.Reason)
		if openErr == nil && retryClass != nextstep.FailureRetry && !follow.LocalRetry && follow.Since != 0 && s.waits.idle > 0 && !time.Now().Before(time.UnixMilli(follow.Since).Add(s.waits.idle)) {
			resume, _ := args["resumeArguments"].(nextstep.Object)
			class := s.tools[follow.Read].capability.OperationClass
			readable := class == "READ" && follow.RestoreArgs(resume)
			message, _ := next["userMessage"].(string)
			obs, _ := body["observation"].(nextstep.Object)
			if class == "COMMAND" || class == "SEARCH" {
				return waitResult(false, obs, s.waits.signer.BackgroundCommand(binding, follow, args, message))
			}
			return waitResult(false, obs, follow.Background(message, readable))
		}
		wire, _ := json.Marshal(body)
		result.Content = []mcp.Content{&mcp.TextContent{Text: string(wire)}}
		if window.interrupted || result.IsError || len(ref.Terminal) == 0 || next["reasonCode"] != ref.Reason ||
			next["userMessage"] != ref.Next(token)["userMessage"] || !time.Now().Before(window.until) || ctx.Err() != nil {
			return result
		}
		obs, _ := body["observation"].(nextstep.Object)
		state := nextstep.ObservedState(obs)
		if state == "" {
			state, _ = obs["phase"].(string)
		}
		if slices.Contains(ref.Terminal, state) || state == "SUCCEEDED" || state == "FAILED" || state == "CANCELLED" || state == "REVOKED" {
			return result
		}
		token = updated
		resume, _ := args["resumeArguments"].(nextstep.Object)
		if openErr != nil || len(follow.Terminal) == 0 || follow.Reason != ref.Reason || follow.Message != ref.Message ||
			!follow.RestoreArgs(resume) || follow.Resource != ref.Resource {
			return result
		}
		// Ingestion binds the run separately from its source selector.
		selector := ref
		selector.Resource = ""
		if !selector.MatchesResource(follow.Args) {
			return result
		}
		ref = follow
		window.last = obs
	}
}

func (s *workflowServer) waitObservation(ctx context.Context, req *mcp.CallToolRequest, token string, ref nextstep.WaitRef, window *waitWindow) (response *mcp.CallToolResult) {
	w := s.waits
	binding := waitBinding(ctx)
	first := window.until.IsZero()
	t, ok := s.tools[ref.Read]
	machine := len(ref.Terminal) != 0
	if !ok || (!machine && t.capability.OperationClass != "READ") || ref.Read == "ouf.wait" || !s.valid(ref.Read, ref.Args) {
		return errorResult("WAIT_REFERENCE_INVALID", false)
	}
	if a := s.access(ctx, t.capability); a.reason != "" {
		denied := a.denial(t.capability)
		return waitError(denied, ownerObject(denied)["next"].(nextstep.Object))
	}
	if ref.Reason == analysis.TableReviewRequired && !analysis.TableReviewEnabled() {
		return waitResult(true, nil, tableReviewDisabled())
	}
	if machine && ref.Read == "source.file.upload.status" {
		defer func() {
			body, _ := response.StructuredContent.(nextstep.Object)
			next, _ := body["next"].(nextstep.Object)
			id, _ := ref.Args["handoffId"].(string)
			if next["reasonCode"] == "FILE_SELECTION_PENDING" {
				w.pickerMessage(binding, id, next)
				wire, _ := json.Marshal(body)
				response.Content = []mcp.Content{&mcp.TextContent{Text: string(wire)}}
			}
		}()
	}
	batchStatus := machine && nextstep.IsBatchStatusPoll(ref.Reason) && ref.Read == "source.analysis.read" && ref.Args["view"] == "STATUS"
	batchReview := ref.Read == "semantic.proposal.read" && ref.Args["projection"] == analysis.BatchMode
	class, _, _ := nextstep.ClassifyFailure(ref.Reason)
	csvWait := ref.Read == "source.analysis.read" && ref.Args["view"] == "ROW_MODEL" && (nextstep.CSVHuman(ref.Reason) || ref.Reason == nextstep.CSVProgress || ref.Reason == nextstep.CSVReviewWait || ref.Reason == nextstep.CSVTermsWait || machine && class == nextstep.FailureRetry)
	batch := batchStatus || s.batchReadSelector(ctx, ref.Read, ref.Args)
	defer func() {
		if batch {
			markBatchResult(response)
			id, _ := ref.Args["analysisId"].(string)
			if body, ok := response.StructuredContent.(nextstep.Object); ok && analysis.ValidateID(id) == nil {
				body["analysisId"] = id
			}
		}
	}()
	stop := func(code string) *mcp.CallToolResult {
		next := ref.Block(code, "Consulta lo stato aggiornato della decisione.")
		if machine {
			next = nextstep.ManualBlock(code, "Verifica la disponibilità dell’attesa prima di riprendere il lavoro.", "OPERATOR")
		}
		result := waitResult(false, nil, next)
		result.IsError = true
		return result
	}
	requestCtx := ctx
	expired := func(last nextstep.Object) *mcp.CallToolResult {
		if ref.LocalRetry {
			if next := s.engine(requestCtx).ResumeLocalRead(ref); next != nil {
				window.interrupted = true
				return waitResult(false, last, next)
			}
		}
		if ref.Summary != nil {
			return waitResult(true, last, nextstep.CSVSummaryExpired())
		}
		if machine && class == nextstep.FailureRetry && nextstep.CSVPublicationRead(ref.Read, ref.Args) {
			return waitResult(false, last, nextstep.CSVReadExpired())
		}
		if ref.InputID != "" && manifest.CodelistEnabled() {
			return waitResult(false, nil, ref.RecoverPrivate(s.engine(requestCtx)))
		}
		if csvWait && !machine {
			return waitResult(true, last, s.engine(requestCtx).BatchPageNext(ref.Args, false))
		}
		if batchReview && ref.Resource != "" {
			return waitResult(true, last, s.engine(requestCtx).BatchReviewExpiredRead(ref.Args, ref.Resource))
		}
		return stop("WAIT_DEADLINE_EXPIRED")
	}
	due, _ := time.Parse(time.RFC3339Nano, ref.NotBefore)
	exp, err := time.Parse(time.RFC3339Nano, ref.Deadline)
	if machine && ref.Deadline == "" && !due.IsZero() {
		// A reference without an owner cutoff is usable for one finite window after it is due.
		exp, err = due.Add(time.Duration(w.maxSeconds)*time.Second), nil
	}
	if ref.Summary != nil && ref.Summary.Until.Before(exp) {
		exp = ref.Summary.Until
	}
	// A later continuation cannot extend an earlier signed cutoff.
	if !first && window.expiry.Before(exp) {
		exp = window.expiry
	}
	window.expiry = exp
	if err != nil || !time.Now().Before(exp) {
		return expired(nil)
	}
	linkEnd, _ := time.Parse(time.RFC3339Nano, ref.LinkEnd)
	// Refresh from a complete authorized observation before exposing a new
	// link. Earlier semantic references could carry a URL supplied by Semantic.
	refreshLink := func() bool {
		return !machine && ref.Read == "semantic.proposal.read" && ref.LinkOwner != "onboarding" ||
			!linkEnd.IsZero() && !time.Now().Before(linkEnd)
	}
	scope := string(binding)
	identity := ctx.Value(identityKey{}).(requestIdentity)
	if first && !w.admit(scope) {
		return stop("WAIT_CAPACITY_REACHED")
	}
	if first {
		window.scope = scope
		duration := w.duration
		if extend, ok := ctx.Value(responseDeadlineKey{}).(func(time.Time) error); ok && duration > 10*time.Second {
			// The production HTTP server has a 15s write deadline. Some metrics
			// writers do not expose ResponseController; use shorter wait slices.
			if err := extend(time.Now().Add(duration + 2*time.Second)); err != nil {
				duration = 10 * time.Second
			}
		}
		if !machine && w.interval >= duration {
			return stop("WAIT_TRANSPORT_WINDOW_TOO_SHORT")
		}
		window.until = time.Now().Add(duration)
	}
	if exp.Before(window.until) {
		window.until = exp
	}
	if ref.Since != 0 && w.idle > 0 {
		limit := time.UnixMilli(ref.Since).Add(w.idle)
		if limit.After(time.Now()) && limit.Before(window.until) && due.After(limit) {
			window.until = limit
		}
	}
	until := window.until
	ctx, cancel := context.WithDeadline(ctx, until)
	defer cancel()

	// Our own database did not answer once. The work goes on without this wait,
	// so the same reference is asked again a little later, until its own end.
	localCheck := func() time.Time {
		now := time.Now()
		return nextstep.LocalCheckAt(now, now.Add(w.interval), exp)
	}
	unread := func(code string, err error, last nextstep.Object) *mcp.CallToolResult {
		// Admission or observation was incomplete. A fresh call must pass
		// all gates again, even if Postpone retains the same message.
		window.interrupted = true
		if passing, _ := orchestration.StoreFault(err); !passing || !time.Now().Before(exp) {
			return stop(code)
		}
		ref.Attempt++
		due := nextstep.LocalCheckAt(time.Now(), time.Now().Add(nextstep.RetryWait(ref.Attempt-1)), exp)
		return waitResult(false, last, w.signer.Postpone(binding, ref, due, exp))
	}
	windowRefusal := func(result *mcp.CallToolResult) *mcp.CallToolResult {
		body := ownerObject(result)
		end, err := time.Parse(time.RFC3339Nano, fmt.Sprint(body["windowEndsAt"]))
		if err != nil || body["retryable"] != true {
			return stop("WAIT_ADMISSION_UNAVAILABLE")
		}
		end, valid := orchestration.OwnerDue(body, time.Now(), end, "")
		if !valid {
			return stop("RETRY_WINDOW_UNAVAILABLE")
		}
		// A refused wait cannot use another owner's quota. Pace even this response,
		// under the same local concurrency and transport limits as an admitted wait.
		timer := time.NewTimer(time.Until(end))
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			if ctx.Err() == context.Canceled {
				return stop("WAIT_OBSERVATION_UNAVAILABLE")
			}
		}
		if !time.Now().Before(exp) {
			return expired(nil)
		}
		next := w.signer.Postpone(binding, ref, end, exp)
		return waitError(result, next)
	}
	if first && w.charge != nil {
		if err := w.charge(ctx, identity.Identity); err != nil {
			var refusal *orchestration.WindowBudgetExhaustedError
			if !errors.As(err, &refusal) {
				return unread("WAIT_ADMISSION_UNAVAILABLE", err, nil)
			}
			return windowRefusal(governedCallErrorResult(err))
		}
	}
	if first && (batchStatus || csvWait) && s.analysisService != nil {
		store, _ := s.analysisService.Admission.(analysis.BatchStore)
		id, _ := ref.Args["analysisId"].(string)
		if store != nil {
			start, err := store.ReadBatchStart(ctx, analysis.IdentityScope(identity.Identity), id, s.manifestChecksum)
			if err != nil {
				return unread("WAIT_OBSERVATION_UNAVAILABLE", err, nil)
			}
			if analysis.FileBatchUnit(start.Profile.UnitRef) {
				if err := s.recordBatchChatCall(ctx, identity.Identity, id, "wait"); err != nil {
					return unread("WAIT_ADMISSION_UNAVAILABLE", err, nil)
				}
				start.ObserveCSV(ctx, identity.Identity)
			}
		}
	}
	args := ref.ReadArgs()
	if refreshLink() {
		args = ref.Args
	}
	if !s.valid(ref.Read, args) {
		return stop("WAIT_READ_SCHEMA_CHANGED")
	}
	raw, _ := json.Marshal(args)
	read := *req
	params := *req.Params
	params.Name, params.Arguments = ref.Read, raw
	read.Params = &params

	i := identity
	// A new authorized observation needs a fresh read attempt, including
	// when the outer request has its own idempotency key.
	i.IdempotencyKey = ""
	ctx = context.WithValue(ctx, identityKey{}, i)
	// Machine observations traverse the normal target admission and owner budgets.
	ctx = context.WithValue(ctx, internalWaitReadKey{}, !machine)
	ctx = context.WithValue(ctx, machineWaitReadKey{}, machine)
	// Only a retry of a failed step advances the backoff. An ordinary
	// pending observation starts the next failure streak at zero.
	attempt := 0
	if class == nextstep.FailureRetry {
		attempt = ref.Attempt + 1
	}
	if ref.Summary != nil {
		summary := *ref.Summary
		if summary.Waiting {
			attempt = 0
		}
		summary.Waiting = false
		ctx = context.WithValue(ctx, summaryRetryKey{}, &summary)
	}
	ctx = context.WithValue(ctx, retryAttemptKey{}, attempt)
	if machine && ref.Deadline != "" && (batch || nextstep.CSVPublicationRead(ref.Read, args) && class == nextstep.FailureRetry && (ref.Summary == nil || !ref.Summary.Waiting)) {
		ctx = context.WithValue(ctx, retryDeadlineKey{}, exp)
	}
	// Equivalent signed reads may have distinct encryption nonces.
	shared := ref
	shared.Since, shared.Progress = 0, ""
	authority, _ := json.Marshal([]any{scope, i.Delegation, i.AuthenticationContextRef, i.Claims, i.Scopes, shared, args})
	key := fmt.Sprintf("%x", sha256.Sum256(authority))

	// Bind the cadence to the principal and read selector, including overlapping tranches.
	selector, _ := json.Marshal([]any{scope, ref.Read, ref.Args})
	readScope := fmt.Sprintf("%x", sha256.Sum256(selector))
	last := window.last
	finish := func() *mcp.CallToolResult {
		if !time.Now().Before(exp) {
			return expired(last)
		}
		if ctx.Err() == context.Canceled || time.Now().Before(until) || !machine && ref.Reason != nextstep.CSVHeaderWait && last == nil && due.Before(until) {
			return stop("WAIT_OBSERVATION_UNAVAILABLE")
		}
		if ref.URL == "" && batchReview || refreshLink() && !time.Now().Before(due) {
			return waitResult(false, last, ref.Refresh(s.engine(ctx), nextstep.Object{"notBefore": due.UTC().Format(time.RFC3339Nano)}))
		}
		if batchStatus && !due.After(time.Now()) {
			return waitResult(false, last, w.signer.Postpone(binding, ref, localCheck(), exp))
		}
		if ref.ArgsHash != "" && nextstep.PrivateArguments(ref.Args) {
			// Upgrade pre-enable digest waits without asking for the input again.
			return waitResult(false, last, w.signer.Postpone(binding, ref, due, exp))
		}
		if nextstep.CSVHuman(ref.Reason) {
			return waitResult(false, last, ref.CSVWaiting(token, w.interval))
		}
		return waitResult(false, last, ref.Next(token))
	}
	// Resume immediately unless the owner or a previous check set a floor.
	checkClock := s.analysisService != nil && (t.capability.OperationClass == "READ" || t.capability.OperationClass == "SEARCH")
	ownerClock := func() (orchestration.OwnerObservation, error) {
		return s.analysisService.SavedObservation(ctx, identity.Identity, t.capability.CapabilityID, t.capability.OperationClass, raw)
	}
	timer := time.NewTimer(time.Until(due))
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
		case <-timer.C:
		}
		timer.Reset(w.interval)
		if ctx.Err() != nil || !time.Now().Before(until) {
			return finish()
		}
		if checkClock {
			// Do not reserve a tick while an owner delay is already known.
			saved, err := ownerClock()
			if err != nil {
				return unread("OWNER_CLOCK_UNAVAILABLE", err, last)
			}
			if saved.Due.After(time.Now()) {
				return waitResult(false, last, w.signer.Postpone(binding, ref, saved.Due, exp))
			}
		}
		if machine && (t.capability.OperationClass == "COMMAND" || ref.ResumeCall && t.capability.OperationClass == "SEARCH") {
			// Resume through the public entry point with the original arguments and admission gates.
			return waitResult(false, nil, ref.ResumeCommand(s.engine(ctx)))
		}
		// Allow a first observation halfway between ordinary polls.
		gap := w.interval
		if last == nil || machine && !batchStatus {
			gap /= 2
		}
		ch := w.group.DoChan(key, func() (any, error) {
			// With shared admission only the database reserves the selector.
			if err := w.reads.waitFor(ctx, readScope, gap, w.interval, w.claimRead == nil); err != nil {
				return nil, err
			}
			if w.claimRead != nil {
				delay, err := w.claimRead(ctx, identity.Identity, readScope, gap, exp)
				if err != nil || delay > 0 {
					return delay, err
				}
			}
			// A previous read may have published a later floor during admission.
			if checkClock {
				saved, err := ownerClock()
				if err != nil || saved.Due.After(time.Now()) {
					return saved, err
				}
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return t.run(ctx, &read)
		})
		select {
		case <-ctx.Done():
			return finish()
		case response := <-ch:
			if !time.Now().Before(exp) {
				return expired(last)
			}
			if saved, ok := response.Val.(orchestration.OwnerObservation); ok {
				if response.Err != nil {
					return unread("OWNER_CLOCK_UNAVAILABLE", response.Err, last)
				}
				return waitResult(false, last, w.signer.Postpone(binding, ref, saved.Due, exp))
			}
			if retry, ok := response.Val.(time.Duration); ok && response.Err == nil {
				timer.Reset(retry)
				continue
			}
			if passing, _ := orchestration.StoreFault(response.Err); passing {
				return unread("WAIT_OBSERVATION_UNAVAILABLE", response.Err, last)
			}
			result, ok := response.Val.(*mcp.CallToolResult)
			if response.Err != nil || !ok || result == nil {
				return finish()
			}
			batch = batch || freshBatch(result)
			body := ownerObject(result)
			obs := nextstep.Observation(ref.Read, ref.Args, body)
			if !result.IsError {
				window.observed = obs
			}
			readNext := func() nextstep.Object {
				next, _, _ := s.resultNext(ctx, s.observedEngine(ctx, result), t.capability, args, body, result, batch || batchReview)
				return next
			}
			if batchStatus {
				projected, _ := result.Meta[batchNextMeta].(nextstep.Object)
				if result.IsError {
					return waitError(result, readNext())
				}
				if body["analysisId"] != ref.Args["analysisId"] {
					return stop("WAIT_RESOURCE_CHANGED")
				}
				if body["mode"] != analysis.BatchMode || projected == nil {
					return stop("WAIT_OBSERVATION_UNAVAILABLE")
				}
				// A deferred STATUS has no new snapshot. Honor its signed clock
				// instead of polling again on the previous interval.
				if body["revision"] == nil && projected["action"] == "POLL" {
					return waitResult(false, last, projected)
				}
				last = nextstep.Object{"analysisId": body["analysisId"], "phase": body["phase"], "revisionScope": body["revisionScope"], "revision": body["revision"], "counts": body["counts"]}
				if body["budget"] != nil {
					last["budget"] = body["budget"]
				}
				projected = s.classChoiceRead(ctx, body, projected)
				return waitResult(true, last, projected)
			}
			if result.IsError {
				if code, ok := body["code"].(string); ok && nextstep.AdmissionWindowCode(code) {
					return windowRefusal(result)
				}
				if nextstep.CSVHuman(ref.Reason) && (body["code"] == "CSV_FILE_CHANGED" || body["Code"] == "CSV_FILE_CHANGED") {
					return waitResult(true, nil, nextstep.CSVFileChanged())
				}
				if ref.Reason == nextstep.CSVHeaderWait || nextstep.CSVHuman(ref.Reason) {
					// Keep the signed profile version and cutoff across an outage.
					// A new machine poll would lose both.
					status, _ := strconv.Atoi(fmt.Sprint(body["Status"]))
					if status == 404 || status == 410 || status == 409 {
						return stop("WAIT_RESOURCE_CHANGED")
					}
					if orchestration.ExchangeTransient(status, nil) && body["retryable"] != false || status == 0 && body["retryable"] == true {
						now := time.Now()
						delay := nextstep.RetryWait(ref.Attempt)
						local := nextstep.LocalCheckAt(now, now.Add(min(nextstep.RetryLongestWait, delay+rand.N(delay/5))), exp)
						due, ok := orchestration.OwnerDue(body, now, local, "")
						if !ok {
							return stop("RETRY_WINDOW_UNAVAILABLE")
						}
						ref.Attempt++
						return waitResult(false, last, w.signer.Postpone(binding, ref, due, exp))
					}
				}
				if machine && summaryInput(ref.Read, ref.Args) && (!batch || body["code"] == analysis.ErrExpired.Error()) {
					// The typed continuation retains the owner-clock check for validation.
					structured, _ := result.StructuredContent.(nextstep.Object)
					if projected, ok := structured["next"].(nextstep.Object); ok {
						return waitError(result, projected)
					}
				}
				return waitError(result, readNext())
			}
			if nextstep.CSVHuman(ref.Reason) && !csvWait {
				raw, _ := json.Marshal(body)
				current, valid := orchestration.ReadCSVContinuation(raw)
				publication, _ := body["publicationRef"].(string)
				if !valid || current == nil || current.Version < ref.CSVVersion {
					return stop("WAIT_RESOURCE_CHANGED")
				}
				same := nextstep.CSVWaitBinding(current, publication, ref.Reason) == ref.Version
				renamed := ref.Reason == orchestration.CSVRename && current.Version > ref.CSVVersion && nextstep.RenameBinding(current, current.Revision) == ref.Successor
				// The choices of the person open a new revision of the same practice,
				// with its own card. The wait goes on from there.
				moved := ref.Reason != nextstep.CSVAnomalies && ref.Reason != orchestration.CSVRename && current.Version > ref.CSVVersion
				withdrawn := ref.Reason == nextstep.CSVAnomalies && body["publicationRef"] == nil && body["canonicalType"] == nil && analysis.CSVWithdrawal(current) && nextstep.CSVWaitBinding(current, "", "") == ref.Successor
				if !same && !renamed && !moved && !withdrawn {
					return stop("WAIT_RESOURCE_CHANGED")
				}
				// Before confirmation a plain read still offers preparation of the same card.
				preparing := same && ref.Reason == orchestration.CSVRename && current.State == "VERIFIED" && current.Next.Action == "CALL_TOOL" && current.Next.Tool == "source.onboarding.review.prepare" && current.Next.Reason == "PREPARE_SOURCE_REVIEW"
				step, public, _ := s.resultNext(ctx, s.observedEngine(ctx, result), t.capability, args, body, result, false)
				if preparing || step["action"] == "WAIT_FOR_HUMAN" && step["reasonCode"] == ref.Reason && public["reviewUrl"] == ref.URL {
					delete(public, "reviewUrl")
					last = public
					at, ok := orchestration.OwnerDue(obs, time.Now(), time.Time{}, "")
					if !ok {
						return stop("RETRY_WINDOW_UNAVAILABLE")
					}
					if at.After(time.Now()) {
						return waitResult(false, last, w.signer.Postpone(binding, ref, at, exp))
					}
					continue
				}
				return waitResult(true, public, step)
			}
			if machine && body["next"] != nil && (summaryInput(ref.Read, ref.Args) || batch) {
				structured, _ := result.StructuredContent.(nextstep.Object)
				if projected, ok := structured["next"].(nextstep.Object); ok {
					return waitResult(true, obs, projected)
				}
			}
			if csvWait {
				projected, ok := result.Meta[batchNextMeta].(nextstep.Object)
				if !ok || body["analysisId"] != ref.Args["analysisId"] {
					return stop("WAIT_RESOURCE_CHANGED")
				}
				if body["basisHash"] == nil {
					// The read is delayed and saw no practice. Its own next says when to retry.
					return waitResult(false, last, projected)
				}
				data, _ := body["data"].(nextstep.Object)
				last = nextstep.Object{"analysisId": body["analysisId"], "revisionScope": body["revisionScope"], "revision": body["revision"], "station": body["station"], "status": data["status"]}
				if nextstep.CSVHuman(ref.Reason) && data["terminal"] != nil {
					// Keep the owner revision separate from the local draft number.
					summary := nextstep.Object{}
					for _, key := range []string{"practiceRef", "onboardingVersionId", "sourceId", "revision", "version", "state", "workflowState", "reasonCode", "allowedActions", "challengeStatus", "basisHash", "profileHash", "receiptRef", "verifiedReceiptRef", "outcomeReceiptRef", "anomalyReviewPending", "publicationRef", "canonicalType", "terminal", "resume", "rowOutcome", "loadOutcome", "failedRules"} {
						if value, ok := data[key]; ok {
							summary[key] = value
						}
					}
					last["data"] = summary
				}
				if nextstep.CSVHuman(ref.Reason) && projected["action"] == "WAIT_FOR_HUMAN" && projected["reasonCode"] == ref.Reason {
					human, _ := projected["human"].(nextstep.Object)
					if human["reviewUrl"] == ref.URL {
						continue
					}
				}
				if !machine && body["basisHash"] == ref.Version && projected["action"] == "WAIT_FOR_HUMAN" {
					continue
				}
				// Only an immediate call is replaced by the full page. A stop and
				// a wait already say what a direct read says.
				if status, _ := data["status"].(string); projected["action"] == "CALL_TOOL" && (analysis.CSVEditable(status) || status == "PASS" || data["hasMore"] == true) {
					projected = s.engine(ctx).BatchPageNext(nextstep.Object{"analysisId": body["analysisId"], "view": "ROW_MODEL", "expectedRevision": body["revision"]}, false)
					projected["userMessage"] = "Rileggo la proposta e tutte le osservazioni sulla revisione."
					if status == "CHANGES_REQUESTED" {
						projected["userMessage"] = "Hai chiesto una modifica nella scheda. Leggo la tua segnalazione e controllo le scelte collegate."
					}
				}
				return waitResult(true, last, projected)
			}
			if ref.Reason == nextstep.RowReviewRequired && ref.Read == "source.analysis.read" {
				projected, ok := result.Meta[batchNextMeta].(nextstep.Object)
				if ok && body["analysisId"] == ref.Args["analysisId"] && (body["station"] == "CHANGES_REQUESTED" || body["station"] == "INVALIDATED" || body["station"] == "PROJECTED" || body["station"] == "DA_RIVEDERE") {
					return waitResult(true, nextstep.Object{"analysisId": body["analysisId"], "station": body["station"]}, projected)
				}
				if !ok || body["analysisId"] != ref.Args["analysisId"] || body["basisHash"] == nil {
					return stop("WAIT_RESOURCE_CHANGED")
				}
				last = nextstep.Object{"analysisId": body["analysisId"], "revisionScope": body["revisionScope"], "revision": body["revision"], "station": body["station"]}
				if body["basisHash"] == ref.Version && body["station"] == "THS" {
					continue
				}
				if body["station"] == "ATTESA_LOTTO" {
					data, _ := body["data"].(nextstep.Object)
					last["obligations"], last["receiptRef"] = data["obligations"], data["receiptRef"]
				}
				return waitResult(true, last, projected)
			}
			if !ref.MatchesResource(obs) {
				return stop("WAIT_RESOURCE_CHANGED")
			}
			headerPending := ref.Reason == nextstep.CSVHeaderWait && analysis.HeaderPending(obs)
			if ref.Reason == nextstep.CSVHeaderWait {
				if headerPending {
					if obs["reviewUrl"] != ref.URL || obs["waitUntil"] == nil {
						return stop("WAIT_RESOURCE_CHANGED")
					}
				} else if obs["reasonCode"] != "PROFILE_READY" || obs["workflowState"] != "PROFILE_AVAILABLE" || obs["columns"] == nil || obs["schemaHash"] == nil {
					return stop("WAIT_OBSERVATION_UNAVAILABLE")
				}
			}
			if ref.Decision == "CHOOSE_FILE" && obs["legacy"] != true && obs["waitUntil"] != nil {
				ownerEnd, err := time.Parse(time.RFC3339Nano, fmt.Sprint(obs["waitUntil"]))
				if err != nil || !ownerEnd.Equal(exp) {
					return stop("WAIT_DEADLINE_CHANGED")
				}
			}
			last = obs
			state := nextstep.ObservedState(obs)
			// Ingestion can still report the frozen block while the THS
			// reviews the same observed schema and parent.
			if ref.Read == "ouf.ingestion.delta.read" && ref.State == "REVISION_PENDING" && state == "SCHEMA_CHANGED" &&
				ref.ObservedSchema != "" && obs["observedSchemaRef"] == ref.ObservedSchema && obs["parentVersionId"] == ref.RevisionParent {
				continue
			}
			stateChanged := obs["unchanged"] != true && obs["changed"] != false && ref.State != "" && state != "" && ref.State != state
			invalidHandoff := ref.Decision == "CHOOSE_FILE" && (obs["legacy"] == true || obs["waitUntil"] == nil)
			version := nextstep.Version(obs)
			if machine && version == "" {
				version = nextstep.PollVersion(obs)
			}
			changed := version != ref.Version || stateChanged || invalidHandoff
			if ref.Reason == nextstep.CSVHeaderWait {
				changed = !headerPending
				if headerPending {
					ref.Attempt = 0
				}
			}
			pendingPicker := ref.Decision == "CHOOSE_FILE" && (!changed || state == "PENDING" && !invalidHandoff)
			if !machine && (!changed || pendingPicker) {
				at, valid := orchestration.OwnerDue(obs, time.Now(), time.Time{}, "")
				if !valid {
					return stop("RETRY_WINDOW_UNAVAILABLE")
				}
				if at.After(time.Now()) {
					return waitResult(false, obs, w.signer.Postpone(binding, ref, at, exp))
				}
			}
			if pendingPicker {
				// Voce 108: the person is still choosing. Space the next check
				// more and more, keeping the same link, until it expires.
				return waitResult(false, obs, w.signer.Postpone(binding, ref, nextstep.PickerCheckAt(obs, time.Now(), time.Time{}, exp), exp))
			}
			if refreshLink() && (obs["unchanged"] == true || obs["changed"] == false) && len(args) != len(ref.Args) {
				return waitResult(changed, obs, ref.Refresh(s.engine(ctx), obs))
			}
			if machine || changed || refreshLink() {
				next := readNext()
				if batch || batchReview {
					next = s.classChoiceRead(ctx, body, next)
				}
				if obs["schema"] == sourceAPIConversation {
					issueSourceAPICommandKey(obs, next)
				}
				return waitResult(changed, obs, next)
			}
		}
	}
}
