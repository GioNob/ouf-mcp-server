package kernel

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/contracts"
	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/fileprivacy"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/jsonschema-go/jsonschema"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type rawTool func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error)

type registeredTool struct {
	capability manifest.Capability
	input      *jsonschema.Resolved
	decision   *jsonschema.Resolved
	forms      []string
	limit      int
	run        rawTool
	invoke     rawTool
}

type workflowServer struct {
	analysisService    *orchestration.Service
	publishedLanguages []string
	*mcp.Server
	manifest         *manifest.Snapshot
	manifestChecksum string
	nextSchema       *jsonschema.Resolved
	toolInputs       *toolInputCache
	tools            map[string]registeredTool
	waits            *waitService
	summaryLimits    analysis.Limits
	thsLinks         map[string]linkLookup
	key              []byte
}

func newWorkflowServer(sdk *mcp.Server, snapshot *manifest.Snapshot, installationKey []byte) (*workflowServer, error) {
	waits, err := configuredWait(installationKey)
	if err != nil {
		return nil, err
	}
	if _, err = nextstep.DisplayZone(); err != nil {
		return nil, err
	}
	if len(installationKey) < 32 {
		installationKey = make([]byte, 32)
		rand.Read(installationKey)
	}
	schema, err := contracts.NextStepSchema()
	if err != nil {
		return nil, err
	}
	limits, err := configuredSummary(snapshot)
	if err != nil {
		return nil, err
	}
	checksum, err := snapshot.Checksum()
	if err != nil {
		return nil, err
	}
	var langs []string
	if cap, ok := analysis.Find(snapshot, analysis.BatchTool); ok && cap.PublicationState == "ACTIVE" {
		policy, err := analysis.PublishedLimits(cap)
		if err != nil {
			return nil, err
		}
		langs = policy.Languages
	}
	if sdk != nil {
		sdk.AddReceivingMiddleware(workflowResultWire)
	}
	return &workflowServer{publishedLanguages: langs, summaryLimits: limits, Server: sdk, nextSchema: schema, manifest: snapshot, manifestChecksum: checksum, tools: map[string]registeredTool{}, waits: waits, key: installationKey}, nil
}

// A pseudorandom UUIDv4 for this intent. Reprojecting the same observation
// after a lost read response must not open a second owner command.
func (s *workflowServer) commandKey(ctx context.Context, tool string, args, obs, input nextstep.Object) string {
	mac := hmac.New(sha256.New, s.key)
	seed := []any{"ouf.next-step.v1/command-key", waitBinding(ctx), tool, args}
	if tool == "source.analysis.plan" && s.analysisService != nil {
		i, _ := ctx.Value(identityKey{}).(requestIdentity)
		c := analysis.Coordinator{Service: s.analysisService, Manifest: s.manifest}
		unit, _ := args["unitProfileRef"].(nextstep.Object)
		unitRef, _ := unit["unitRef"].(string)
		if epoch, err := c.Epoch(ctx, i.Identity, unitRef); err == nil && epoch != "" {
			seed = append(seed, epoch)
		}
	}
	if tool == "source.api.prepare" {
		seed = append(seed, obs["profileId"], obs["profileVersion"], obs["schemaHash"], obs["schemaVersion"], obs["fieldsSha256"], obs["epoch"])
	} else if tool != "source.analysis.plan" && tool != "source.analysis.step" &&
		!(tool == "source.onboarding.revision.prepare" && args["incidentKey"] != nil) {
		seed = append(seed, nextstep.Version(obs), obs["challengeId"], input["commandKey"])
	}
	_ = json.NewEncoder(mac).Encode(seed)
	var id uuid.UUID
	copy(id[:], mac.Sum(nil))
	id[6] = id[6]&0x0f | 0x40
	id[8] = id[8]&0x3f | 0x80
	return id.String()
}

func (s *workflowServer) valid(name string, args nextstep.Object) bool {
	t, ok := s.tools[name]
	if !ok || args == nil {
		return false
	}
	if manifest.CodelistEnabled() && t.capability.OperationClass == "COMMAND" && len(args) == 1 {
		if id, ok := args["resumeRef"].(string); ok {
			return len(id) == 26 || len(id) >= 32 && len(id) <= 1024
		}
	}
	// Validate JSON values, including nested typed slices built by the planner.
	raw, err := json.Marshal(args)
	var v map[string]any
	if err != nil || exceedsOnboardingArgumentLimit(t.capability, len(raw)) || json.Unmarshal(raw, &v) != nil || t.input.Validate(v) != nil {
		return false
	}
	if name == "authorization.permissions.propose" {
		_, valid := permissionWindows(v)
		return valid
	}
	return name != "source.analysis.decide" || recoveryInput(name, v) || v["rowAction"] != nil || validBatchDecisionEnvelope(v, raw)
}

// Keep argument diagnostics inside the tool result. Typed SDK registration
// otherwise rejects a oneOf before the application's handler can supply next.
func addWorkflowTool[T any](s *workflowServer, tool *mcp.Tool, handle func(context.Context, *mcp.CallToolRequest, T) (*mcp.CallToolResult, any, error)) {
	var output *jsonschema.Resolved
	if schema, ok := tool.OutputSchema.(*jsonschema.Schema); ok {
		var err error
		output, err = schema.Resolve(nil)
		if err != nil {
			panic(err)
		}
	}
	s.register(tool, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var input T
		if err := json.Unmarshal(req.Params.Arguments, &input); err != nil {
			return errorResult("INVALID_TOOL_ARGUMENTS", false), nil
		}
		publicDiscovery := s.analysisService != nil && (tool.Name == "semantic.discovery.status" || tool.Name == "semantic.discovery.candidates")
		if publicDiscovery {
			args, _ := any(input).(nextstep.Object)
			if request, ok := args["requestId"].(string); ok {
				selector, legacySelector := orchestration.DiscoveryObservationSelectors(s.analysisService.FingerprintKey, request)
				ctx = analysis.WithPublicObservation(ctx, selector, legacySelector, request)
			}
		}
		result, structured, err := handle(ctx, req, input)
		if publicDiscovery && result != nil && result.IsError && ownerObject(result)["code"] == analysis.ErrObservationInterval.Error() {
			// Keep the saved transport clock attached by invoke. The normal
			// error policy signs the wait for this retryable pre-dispatch refusal.
			result.Content = errorResult(analysis.ErrObservationInterval.Error(), true).Content
		}
		if structured != nil && err == nil {
			body, e := json.Marshal(structured)
			var v map[string]any
			if e != nil || json.Unmarshal(body, &v) != nil || (output != nil && output.Validate(v) != nil) {
				return errorResult("OWNER_RESULT_INVALID", false), nil
			}
			result.StructuredContent = structured
		}
		return result, err
	})
}

func (s *workflowServer) register(tool *mcp.Tool, run rawTool) {
	name := tool.Name
	source := name
	if name == "source.file.upload.status" || name == "source.file.attachment_origin_probe" {
		source = "source.file.upload"
	}
	var c manifest.Capability
	for _, candidate := range s.manifest.Capabilities {
		if candidate.ToolName == source {
			c = candidate
			break
		}
	}
	// Keep the owner manifest pinned, but retire value-bearing input
	// forms from both tools/list and the validator used for next.
	schema := tool.InputSchema.(*jsonschema.Schema)
	if name == "source.file.preview" || name == "source.file.profile" || name == "semantic.discovery.request" {
		public := *schema
		public.Properties = maps.Clone(schema.Properties)
		delete(public.Properties, "distinctValuesCursor")
		delete(public.Properties, "sampleValues")
		delete(public.Properties, "readOptions")
		if name == "source.file.profile" {
			public.Defs = nil
		}
		if view := public.Properties["view"]; view != nil {
			v := *view
			v.Enum = slices.DeleteFunc(slices.Clone(view.Enum), func(value any) bool { return value == "GEOMETRY" })
			public.Properties["view"] = &v
		}
		public.OneOf = slices.DeleteFunc(slices.Clone(schema.OneOf), func(branch *jsonschema.Schema) bool {
			view := branch.Properties["view"]
			return slices.Contains(branch.Required, "distinctValuesCursor") || view != nil && view.Const != nil && *view.Const == "GEOMETRY"
		})
		tool.InputSchema = &public
		schema = &public
	}
	if name == "urban.object.related_search" && manifest.ReferencesEnabled() {
		schema.Properties["anchorTypeCode"].MaxLength = new(referenceTypeLimit)
		schema.Properties["targetTypeCodes"].Items.MaxLength = new(referenceTypeLimit)
		tool.Description += " Usa la relazione principale di semantic.get. Per l’inversa dichiarata parti dalla destinazione e usa INBOUND. Segui next anche se la pagina è vuota. I dubbi si esaminano solo nella pagina riservata."
	}
	switch name {
	case "authorization.permissions.propose":
		permissionSchema(schema)
		tool.Description += " Per permessi e assegnazioni di persone e servizi usa validUntil=UNTIL_REVOKED (fino a revoca). Usa un istante RFC 3339 solo se è richiesta una scadenza. validFrom resta un istante RFC 3339."
	case "authorization.permissions.read", "authorization.proposal.read":
		tool.Description += " Mostra validUntil=UNTIL_REVOKED come «fino a revoca». La scadenza della proposta è separata."
	case "source.file.upload", "source.file.profile", "source.file.preview", "source.file.upload.status":
		tool.Description += " Usa solo lo schema pubblico. Con headerConfirmationRequired sospendi la ricerca e chiedi la conferma in THS. Per Excel seleziona il foglio in THS e riparti dai riferimenti del nuovo CSV. Leggi tutte le pagine della stessa versione."
	case "source.analysis.plan", "source.analysis.read", "source.analysis.decide", "source.onboarding.read", "source.onboarding.review.prepare":
		tool.Description += " Usa intestazioni confermate, tipi e ordinali da zero. Non chiedere valori o conteggi. COMPLETE_UNIQUE indica una candidata, UNKNOWN non prova nulla. Chiedi quale chiave usa la fonte e conferma i formati incerti. Per rowOutcome segui answeredIn, mostra alla persona solo il link THS ricevuto. Con CODELIST_ABSTAIN proponi testo o esclusione. VISIBLE da solo non esclude anomalie."
	}
	if manifest.RowModelV2Enabled() {
		switch name {
		case "source.onboarding.create":
			tool.Description += " Per il CSV conserva practiceRef e segui next per rileggere la bozza. L’apertura non conclude la pratica."
		case "source.onboarding.read", "source.analysis.read", "source.analysis.decide", "source.onboarding.review.prepare", "ouf.wait":
			tool.Description += " Per il CSV segui next. Mostra una sola volta il messaggio con il link THS e chiama subito ouf.wait. Alla risposta riprendi la stessa pratica con resume. Solo terminal=true chiude il lavoro. Con anomalyReviewPending attendi la decisione sui dati già pubblicati."
		}
		if tool.OutputSchema == nil {
			switch name {
			case "source.onboarding.create", "source.onboarding.read", "source.onboarding.review.prepare":
				tool.OutputSchema = &jsonschema.Schema{Type: "object", AnyOf: csvOutputBranches()}
			case "ouf.wait":
				tool.OutputSchema = &jsonschema.Schema{Type: "object", Properties: map[string]*jsonschema.Schema{
					"changed": {Type: "boolean"}, "next": {Type: "object"}, "observation": {AnyOf: csvOutputBranches(), Properties: map[string]*jsonschema.Schema{"data": {AnyOf: csvOutputBranches()}}},
				}}
			}
		}
	}
	compiled := s.toolInputs.compile(schema)
	var budget struct{ HardMaxResultBytes int }
	if json.Unmarshal(c.BaseCostEnvelope, &budget) != nil || budget.HardMaxResultBytes < 1024 {
		panic("missing result budget: " + name)
	}
	if manifest.RowModelV2Enabled() && !strings.HasSuffix(tool.Description, manifest.FollowNext) {
		switch name {
		case "source.file.upload":
			tool.Description += " Per iniziare chiedi alla persona di scegliere il file nel selettore protetto. Se la selezione è già aperta usa il riferimento ricevuto."
		case "source.file.upload.status":
			tool.Description += " Dopo la scelta verifica se il file è disponibile. Se è ancora in attesa chiedi solo di completare la selezione già aperta."
		}
	}
	if !strings.HasSuffix(tool.Description, manifest.FollowNext) {
		tool.Description += " " + manifest.FollowNext
	}
	c.ToolName = name
	if name == "source.file.upload.status" {
		// The predecessor Gateway route uses the upload envelope. Its bound handoff operation is read-only.
		c.OperationClass = "READ"
	}
	privateCommands := manifest.CodelistEnabled() && c.OperationClass == "COMMAND"
	if privateCommands {
		closed := &jsonschema.Schema{Not: &jsonschema.Schema{}}
		resume := &jsonschema.Schema{Type: "object", Required: []string{"resumeRef"}, AdditionalProperties: closed,
			Properties: map[string]*jsonschema.Schema{"resumeRef": {Type: "string", Pattern: "^([A-Z2-7]{26}|[A-Za-z0-9_-]{32,1024})$"}}}
		tool.InputSchema = &jsonschema.Schema{Type: "object", Defs: schema.Defs, AnyOf: []*jsonschema.Schema{schema, resume}}
	}
	t := registeredTool{c, compiled.input, compiled.decision, compiled.forms, budget.HardMaxResultBytes, run, nil}
	t.invoke = func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		if a := s.access(ctx, c); a.reason != "" {
			return a.denial(c), nil
		}
		var args map[string]any
		var result *mcp.CallToolResult
		var finish func(context.Context, int, int, bool) error
		var invalid nextstep.Object // names of the rejected arguments, never their values
		if len(req.Params.Arguments) == 0 {
			req.Params.Arguments = json.RawMessage("{}")
		}
		if privateCommands {
			var envelope map[string]json.RawMessage
			if json.Unmarshal(req.Params.Arguments, &envelope) == nil && envelope["resumeRef"] != nil {
				var id string
				if len(envelope) != 1 || json.Unmarshal(envelope["resumeRef"], &id) != nil || !validJCSInput(req.Params.Arguments) {
					return s.validateNextFor(ctx, name, s.decorate(ctx, t, nil, errorResult("INVALID_TOOL_ARGUMENTS", false))), nil
				}
				ref, err := s.waits.signer.ClaimCommand(id, name, waitBinding(ctx))
				if len(id) == 26 {
					// Legacy opaque IDs carry no selector. They can only
					// name the original tool, never authorize dispatch.
					ref.Read, err = name, nextstep.ErrPrivateInput
				}
				if err == nextstep.ErrPrivateInput {
					return s.validateNextFor(ctx, name, workflowError(nextstep.Object{"code": "PRIVATE_INPUT_REQUIRED", "next": ref.RecoverPrivate(s.engine(ctx))})), nil
				}
				if err != nil {
					return s.validateNextFor(ctx, name, s.decorate(ctx, t, nil, errorResult("WAIT_REFERENCE_INVALID", false))), nil
				}
				// Original input still traverses schema, authorization and admission.
				request, params := *req, *req.Params
				params.Arguments, _ = json.Marshal(ref.Args)
				if class, _, _ := nextstep.ClassifyFailure(ref.Reason); class == nextstep.FailureRetry {
					ctx = context.WithValue(ctx, retryAttemptKey{}, ref.Attempt+1)
					if end, err := time.Parse(time.RFC3339Nano, ref.Deadline); err == nil {
						ctx = context.WithValue(ctx, retryDeadlineKey{}, end)
					}
				}
				request.Params = &params
				req = &request
			}
		}
		decide := name == "source.analysis.decide"
		validArgs := !exceedsOnboardingArgumentLimit(c, len(req.Params.Arguments)) &&
			(!decide || len(req.Params.Arguments) <= maxBatchDecisionArgumentsBytes) &&
			json.Unmarshal(req.Params.Arguments, &args) == nil && args != nil

		if validArgs {
			if decide && args["rowAction"] == nil && !recoveryInput(name, args) {
				validArgs = validBatchDecisionEnvelope(args, req.Params.Arguments)
			} else if err := t.input.Validate(args); err != nil {
				validArgs, invalid = false, nextstep.ArgumentProblems(err.Error())
			} else if name == "authorization.permissions.propose" {
				_, validArgs = permissionWindows(args)
			}
		}
		if args != nil {
			code := ""
			if c.NextPolicy == "sourceAPI" {
				code = sourceAPIArgumentCode(name, args)
			} else if sourceAPIContinuationInput(name, args) && containsCredential(args) {
				code = sourceAPIPlaintext
			}
			if code != "" {
				result = errorResult(code, false)
				if code == sourceAPIPlaintext {
					result = s.sourceAPICredentialRefusal(ctx, args)
				}
			}
		}
		if result != nil {
			args = nil
		} else if !validArgs || c.NextPolicy == "sourceAPI" && !validJCSInput(req.Params.Arguments) {
			result = invalidArgumentsResult(invalid)
			if s.batchReadSelector(ctx, name, args) {
				result = markBatchResult(result)
			} else if summaryInput(name, args) {
				inputErr := analysis.ErrInvalid
				id, _ := args["analysisId"].(string)
				if token, ok := args["cursor"].(string); ok && args["view"] == "SUMMARY" && len(args) == 3 &&
					analysis.ValidateID(id) == nil && (len(token) < 32 || len(token) > 1024) {
					inputErr = analysis.ErrCursor
				}
				result = s.summaryFailureFor(ctx, inputErr, id, nil, invalid)
			}
		} else if (recoveryInput(name, args) || summaryInput(name, args) || name == "source.analysis.plan" || name == "source.analysis.decide") && !validJCSInput(req.Params.Arguments) {
			if s.batchReadSelector(ctx, name, args) {
				result = markBatchResult(errorResult("ANALYSIS_INPUT_INVALID", false))
			} else {
				result = s.summaryFailure(ctx, analysis.ErrInvalid, "")
			}
		} else {
			var err error
			if name == "source.analysis.step" && s.analysisService != nil {
				finish, err = s.admitPublishedStep(ctx, c, args, t.limit)
				if err != nil {
					result = windowAdmissionErrorResult(err)
					if result == nil {
						result = analysisReadError(err)
					}
				}
			}
			if result == nil {
				result, err = run(ctx, req)
			} else {
				err = nil
			}
			if err != nil || result == nil {
				result = errorResult("TOOL_EXECUTION_FAILED", false)
			}
		}
		if validArgs && recoveryInput(name, args) && !result.IsError {
			return s.validateNextFor(ctx, name, result), nil
		}
		// Keep numeric command arguments exact when returning a same-key retry.
		if args != nil {
			decoder := json.NewDecoder(bytes.NewReader(req.Params.Arguments))
			decoder.UseNumber()
			_ = decoder.Decode(&args)
		}
		if (name == "ouf.wait" || summaryInput(name, args)) && (result.StructuredContent != nil || !result.IsError) {
			projectCachedChat(result)
		}
		batch := batchInput(name, args) || freshBatch(result)
		delete(result.Meta, batchResultMeta)
		if batch {
			if name != "ouf.wait" || result.StructuredContent == nil {
				result = s.decorateResult(ctx, t, args, result, true)
			}
			return markBatchResult(s.finalizeBatchFor(ctx, name, result)), nil
		}
		if (name == "ouf.wait" || summaryInput(name, args)) && result.StructuredContent != nil {
			result = s.boundedResult(result, t)
		} else {
			result = s.decorate(ctx, t, args, result)
		}
		result = s.validateNextFor(ctx, name, result)
		if finish != nil {
			wire, _ := json.Marshal(result)
			end, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
			defer stop()
			if err := finish(end, len(wire), 1, !result.IsError); err != nil {
				return s.validateNextFor(ctx, name, s.decorate(ctx, t, args, analysisReadError(err))), nil
			}
		}
		return result, nil
	}
	s.tools[name] = t
	s.Server.AddTool(tool, mcp.ToolHandler(t.invoke))
}

func (s *workflowServer) validateNext(name string, result *mcp.CallToolResult) *mcp.CallToolResult {
	return s.validateNextFor(context.Background(), name, result)
}

func (s *workflowServer) validateNextFor(ctx context.Context, name string, result *mcp.CallToolResult) *mcp.CallToolResult {
	reason, _ := result.Meta[onboardingReasonMeta].(string)
	delete(result.Meta, onboardingReasonMeta)
	body, _ := result.StructuredContent.(nextstep.Object)
	raw, err := json.Marshal(body["next"])
	var next nextstep.Object
	if err == nil && json.Unmarshal(raw, &next) == nil && next != nil {
		// A message too long is shortened: the step it belongs to is still good.
		nextstep.FitMessages(next)
	}
	if next != nil && s.nextSchema.Validate(next) == nil {
		if next["action"] == "CALL_TOOL" {
			original, _ := body["next"].(nextstep.Object)
			if !nextstep.CheckedOwnerCall(original) {
				stop := nextstep.ManualBlock("OWNER_CLOCK_UNCHECKED", "Verifica il percorso di osservazione.", "OPERATOR")
				nextstep.Guide(stop)
				return workflowError(nextstep.Object{"code": "OWNER_CLOCK_UNCHECKED", "next": stop})
			}
		}
		// Preserve exact integers in any retained command arguments.
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.UseNumber()
		_ = decoder.Decode(&next)
		nextstep.FitMessages(next)
		available := func(tool string) bool { return s.available(ctx, tool) }
		checked := nextstep.CheckAvailableTargets(next, available, func(tool string, args nextstep.Object, decision bool) bool {
			t, ok := s.tools[tool]
			if !ok {
				return false
			}
			if decision && t.decision != nil {
				encoded, err := json.Marshal(args)
				var value nextstep.Object
				return err == nil && !exceedsOnboardingArgumentLimit(t.capability, len(encoded)) && json.Unmarshal(encoded, &value) == nil && t.decision.Validate(value) == nil
			}
			return s.valid(tool, args)
		})
		if message, ok := checked["userMessage"].(string); ok {
			checked["userMessage"] = s.activeText(ctx, message)
		}
		options, _ := checked["alternatives"].([]nextstep.Object)
		for _, option := range options {
			if message, ok := option["userMessage"].(string); ok {
				option["userMessage"] = s.activeText(ctx, message)
			}
		}
		// Target checks can turn an automatic step into a manual stop.
		// Review preparation already has a validated, constraint-specific remedy.
		if name != "source.onboarding.review.prepare" || reason != "ONB_GOVERNED_IDENTITY_INVALID" {
			explainOnboarding(reason, checked)
		}
		nextstep.Guide(checked)
		updated, _ := json.Marshal(checked)
		if !bytes.Equal(raw, updated) {
			body["next"] = checked
			// Text-only clients must see the same checked alternatives.
			if original := ownerObject(&mcp.CallToolResult{Content: result.Content}); original["next"] != nil {
				original["next"] = checked
				wire, _ := json.Marshal(original)
				result.Content = []mcp.Content{&mcp.TextContent{Text: string(wire)}}
			}
		}
		return result
	}
	const code = "NEXT_CONTRACT_INVALID"
	fallback := nextstep.ManualBlock(code, "Chiedi all’operatore di verificare il passo successivo.", "OPERATOR")
	nextstep.Guide(fallback)
	body = nextstep.Object{"code": code, "next": fallback}
	if name == "ouf.wait" {
		body["changed"], body["observation"] = false, nil
	}
	return workflowError(body)
}

func workflowError(body nextstep.Object) *mcp.CallToolResult {
	wire, _ := json.Marshal(body)
	return &mcp.CallToolResult{IsError: true, StructuredContent: body, Content: []mcp.Content{&mcp.TextContent{Text: string(wire)}}}
}

func attachObservation(out *mcp.CallToolResult, obs orchestration.OwnerObservation) {
	if out == nil || obs.Reason == "" {
		return
	}
	if out.Meta == nil {
		out.Meta = mcp.Meta{}
	}
	if previous, ok := out.Meta["ouf/ownerObservation"].(orchestration.OwnerObservation); ok && previous.Due.After(obs.Due) {
		return
	}
	out.Meta["ouf/ownerObservation"] = obs
	if !obs.Due.IsZero() {
		out.Meta["ouf/ownerNotBefore"] = obs.Due.UTC().Format(time.RFC3339Nano)
	}
}

func ownerObject(result *mcp.CallToolResult) nextstep.Object {
	var raw []byte
	if result.StructuredContent != nil {
		raw, _ = json.Marshal(result.StructuredContent)
	} else if len(result.Content) == 1 {
		if t, ok := result.Content[0].(*mcp.TextContent); ok {
			raw = []byte(t.Text)
		}
	}
	if !json.Valid(raw) {
		return nil
	}
	if trimmed := bytes.TrimSpace(raw); trimmed[0] == '[' {
		var items []any
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.UseNumber()
		if decoder.Decode(&items) == nil {
			return nextstep.Object{"legacyList": true, "items": items}
		}
		return nil
	}
	var obj map[string]any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if decoder.Decode(&obj) == nil {
		retainPublicProjections(result.StructuredContent, obj)
		if at, ok := result.Meta["ouf/ownerNotBefore"].(string); ok && obj != nil {
			obj["transportNotBefore"] = at
		}
		return obj
	}
	return nil
}

// retryAttemptKey carries the retries of a step already waited by ouf.wait.
type retryAttemptKey struct{}
type retryDeadlineKey struct{}
type summaryRetryKey struct{}

func (s *workflowServer) engine(ctx context.Context) nextstep.Engine {
	var firstStart func([32]byte, time.Time) (time.Time, error)
	if s.analysisService != nil {
		if store, ok := s.analysisService.Admission.(interface {
			FirstWaitStart(context.Context, [32]byte, time.Time) (time.Time, error)
		}); ok {
			firstStart = func(id [32]byte, now time.Time) (time.Time, error) {
				ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
				defer cancel()
				return store.FirstWaitStart(ctx, id, now)
			}
		}
	}
	waitRead, _ := ctx.Value(internalWaitReadKey{}).(bool)
	attempt, _ := ctx.Value(retryAttemptKey{}).(int)
	deadline, _ := ctx.Value(retryDeadlineKey{}).(time.Time)
	summary, _ := ctx.Value(summaryRetryKey{}).(*nextstep.SummaryRetry)
	return nextstep.Engine{FirstWaitStart: firstStart, Summary: summary, WaitRead: waitRead, RetryAttempt: attempt, RetryDeadline: deadline, SavedObservation: func(tool string, args nextstep.Object) (orchestration.OwnerObservation, error) {
		if s.analysisService == nil {
			return orchestration.OwnerObservation{}, nil
		}
		c := s.tools[tool].capability
		if c.OperationClass != "READ" && c.OperationClass != "SEARCH" {
			return orchestration.OwnerObservation{}, nil
		}
		identity, _ := ctx.Value(identityKey{}).(requestIdentity)
		raw, err := json.Marshal(args)
		if err != nil {
			return orchestration.OwnerObservation{}, err
		}
		return s.analysisService.SavedObservation(ctx, identity.Identity, c.CapabilityID, c.OperationClass, raw)
	}, Signer: s.waits.signer, Binding: waitBinding(ctx), CanPropose: func() bool {
		return s.canProposeSemantic(ctx)
	}, CanDecideDoubts: func() bool {
		return s.canDecideDoubts(ctx)
	}, DecisionKeys: func(id, request string) (string, string, error) {
		if s.analysisService != nil {
			if store, ok := s.analysisService.Admission.(analysis.DecisionKeyStore); ok {
				identity, _ := ctx.Value(identityKey{}).(requestIdentity)
				checksum, err := s.manifest.Checksum()
				if err != nil {
					return "", "", err
				}
				return store.DecisionKeys(ctx, analysis.IdentityScope(identity.Identity), id, checksum, request)
			}
		}
		return uuid.NewString(), uuid.NewString(), nil
	}, ReformulationColumn: func(id, request string) (int, bool) {
		if s.analysisService == nil {
			return 0, false
		}
		store, ok := s.analysisService.Admission.(analysis.ReformulationStore)
		if !ok {
			return 0, false
		}
		identity, _ := ctx.Value(identityKey{}).(requestIdentity)
		checksum, err := s.manifest.Checksum()
		if err != nil {
			return 0, false
		}
		column, available, err := store.ReformulationColumn(ctx, analysis.IdentityScope(identity.Identity), id, checksum, request, s.summaryLimits.MaxColumnReformulations)
		return column, available && err == nil
	}, Available: func(tool string) bool {
		return s.available(ctx, tool)
	}, PublishedLanguages: s.publishedLanguages, BatchActive: len(s.publishedLanguages) > 0, WaitMaxSeconds: s.waits.maxSeconds, PollIntervalSeconds: int(s.waits.interval / time.Second), Errors: s.manifest.NextErrors, Valid: s.valid, Now: time.Now, Issue: func(r manifest.Rule, args, obs nextstep.Object) nextstep.Object {
		if r.Reason == nextstep.CSVPartial && r.Tool == "source.onboarding.read" && manifest.ExternalDiscoveryEnabled() {
			practice, _ := args["onboardingVersionId"].(string)
			source, _ := args["sourceId"].(string)
			read, err := s.csvReviewRead(ctx, practice, source)
			if passing, _ := orchestration.StoreFault(err); passing {
				return s.engine(ctx).CSVPracticeRetry(source, practice)
			}
			if read != nil {
				r.Tool, args = "source.analysis.read", read
			}
		}
		t, ok := s.tools[r.Tool]
		if !ok || t.capability.OperationClass != "READ" || r.Tool == "ouf.wait" {
			return nextstep.Block("WAIT_READ_REQUIRED", r.Tool, "Controlla la lettura associata alla decisione.")
		}
		var link nextstep.LinkResult
		linkTool := r.Tool
		if r.Reason == nextstep.CSVTermsWait && r.Tool == "source.analysis.read" {
			linkTool = "semantic.proposal.read"
		}
		switch linkTool {
		case "source.api.read", "ouf.ingestion.delta.read":
			if _, ok := s.tools["ouf.wait"]; !ok {
				return nextstep.ManualBlock("WAIT_UNAVAILABLE", "Consulta la decisione nella THS.", "HUMAN_THS")
			}
		case "ouf.ingestion.status":
			if fetch := s.thsLinks[recoveryLinkID]; fetch != nil {
				version := obs["expectedVersion"]
				if version == nil {
					version = obs["control_version"]
				}
				link = fetch(ctx, nextstep.Object{"sourceId": args["sourceId"], "runId": nextstep.Resource(obs), "expectedVersion": version})
			}
		case "semantic.proposal.read":
			if fetch := s.thsLinks[semanticLinkID]; fetch != nil {
				challenge := obs
				if current, ok := obs["currentChallenge"].(nextstep.Object); ok {
					challenge = current
				}
				link = fetch(ctx, nextstep.Object{"challengeId": challenge["challengeId"]})
			}
		}
		if args["projection"] == analysis.BatchMode {
			link = compactReviewLink(link)
		}
		return s.waits.signer.Issue(waitBinding(ctx), r, args, obs, link, time.Now())
	}, CommandKey: func(tool string, args, obs, input nextstep.Object) string {
		return s.commandKey(ctx, tool, args, obs, input)
	}, AnalysisID: func(asset, profile string) string {
		identity, _ := ctx.Value(identityKey{}).(requestIdentity)
		scope := analysis.IdentityScope(identity.Identity)
		if !scope.Valid() {
			return ""
		}
		if s.analysisService == nil {
			return analysis.AnalysisID(scope, analysis.Profile{AssetID: asset, ProfileID: profile})
		}
		c := analysis.Coordinator{Service: s.analysisService, Manifest: s.manifest}
		epoch, err := c.Epoch(ctx, identity.Identity)
		if err != nil {
			return ""
		}
		return analysis.AnalysisID(scope, analysis.Profile{AssetID: asset, ProfileID: profile}, epoch)
	}}
}

func (s *workflowServer) observedEngine(ctx context.Context, result *mcp.CallToolResult) nextstep.Engine {
	engine := s.engine(ctx)
	engine.Observed, _ = result.Meta["ouf/ownerObservation"].(orchestration.OwnerObservation)
	return engine
}

func (s *workflowServer) evaluateNext(engine nextstep.Engine, c manifest.Capability, args, obs nextstep.Object, failed, batch bool) nextstep.Object {
	if failed && c.ToolName == "source.onboarding.revision.prepare" && obs["code"] == "ONB_REVISION_PRECONDITION" {
		return revisionPrecondition()
	}
	if batch {
		return engine.BatchNext(c.ToolName, args, obs, failed)
	}
	return engine.Evaluate(c, s.manifest.NextPolicies[c.NextPolicy], args, obs, failed)
}

func (s *workflowServer) decorate(ctx context.Context, t registeredTool, args map[string]any, result *mcp.CallToolResult) *mcp.CallToolResult {
	return s.decorateResult(ctx, t, args, result, false)
}

// An invitation to decide on a partial quarantine is bound to the same
// practice, challenge and deadline in both parts of the public reply.
func sameQuarantineReview(input, obs nextstep.Object) bool {
	step, _ := obs["next"].(nextstep.Object)
	args, _ := step["arguments"].(nextstep.Object)
	human, _ := step["human"].(nextstep.Object)
	practice, _ := obs["onboardingVersionId"].(string)
	url, _ := obs["reviewUrl"].(string)
	expires, _ := obs["expiresAt"].(string)
	_, challenge, ok := strings.Cut(url, "/trusted-human/onboarding/?challenge=")
	return ok && analysis.CanonicalUUID(challenge) && analysis.AtReviewOrigin(analysis.TableReviewOrigin(), url) &&
		analysis.CanonicalUUID(practice) && input["onboardingVersionId"] == practice && obs["sourceId"] == input["sourceId"] &&
		step["contract"] == nextstep.Contract && step["action"] == "WAIT_FOR_HUMAN" && step["tool"] == "ouf.wait" &&
		args["practiceRef"] == practice && args["view"] == "OPEN" && human["decisionKind"] == "APPROVE_OR_REJECT" &&
		human["reviewUrl"] == url && expires != "" && step["deadline"] == expires && human["expiresAt"] == expires
}

// resultNext uses a private owner observation. Wait readers may share result
// through singleflight, so only the direct caller consumes its metadata.
func (s *workflowServer) resultNext(ctx context.Context, engine nextstep.Engine, c manifest.Capability, args, obs nextstep.Object, result *mcp.CallToolResult, batch bool) (nextstep.Object, nextstep.Object, bool) {
	if c.ToolName == "source.onboarding.read" || c.ToolName == "source.onboarding.create" || c.ToolName == "source.onboarding.review.prepare" {
		if obs["code"] == "CSV_FILE_CHANGED" || obs["Code"] == "CSV_FILE_CHANGED" {
			return nextstep.CSVFileChanged(), nextstep.Object{"code": "CSV_FILE_CHANGED"}, true
		}
		if !result.IsError && (obs["terminal"] != nil || obs["resume"] != nil || obs["anomalyReviewPending"] != nil) {
			next, public, private := declaredCSV(engine, args, obs)
			return engine.CSVPublished(public, s.csvProposalNext(ctx, engine, public, next)), public, private
		}
	}
	var practiceState analysis.CSVPracticeState
	var practiceBody []byte
	if manifest.RowModelV2Enabled() && c.ToolName == "source.onboarding.read" && !result.IsError {
		raw, _ := json.Marshal(obs)
		practiceBody = raw
		practiceState = analysis.ReadCSVPracticeState(raw)
		if practiceState.Stop == analysis.CSVAllRowsQuarantined {
			delete(obs, "reviewUrl")
		}
		// Only validated links, dates and counts reach the next message.
		for _, key := range []string{"visibilityUrl", "publishedDataUrl", "publicColumns", "publicColumnOrdinals", "closedByOther", "openData", "unreadableColumns"} {
			delete(obs, key)
		}
	}
	filteredRows := stripRowOutcomes(obs)
	if filteredRows && c.ToolName == "source.onboarding.read" {
		delete(obs, "message")
		delete(obs, "userMessage")
		delete(obs, "reviewFeedback")
		delete(obs, "unreadableColumns")
	}
	if manifest.CodelistEnabled() {
		projectChatPage(obs, freshTableDetail(result))
	}
	csvRead := false
	if manifest.RowModelV2Enabled() && c.ToolName == "source.onboarding.read" && !result.IsError {
		hash, _ := obs["profileHash"].(string)
		version, versionOK := obs["version"].(json.Number)
		lock, lockOK := obs["lockVersion"].(json.Number)
		csvRead = csvVisibleHash.MatchString(hash) && obs["revision"] != nil && versionOK && lockOK && lock == version
		if csvRead {
			delete(obs, "message")
			delete(obs, "userMessage")
			delete(obs, "reviewFeedback")
			raw, _ := json.Marshal(obs)
			obs = fileprivacy.Decode(projectCSVOnboarding(raw))
			if practiceState.Comparison != "" && obs["reasonCode"] == "CSV_REQUIREMENTS_COMPILED" {
				delete(obs, "reasonCode")
			}
		}
	}
	structured := map[string]any{}
	for k, v := range obs {
		structured[k] = v
	}
	_, localReplay := result.Meta[replayMeta].(replayProjection)
	onboarding := !result.IsError && (c.ToolName == "source.onboarding.read" || c.ToolName == "source.onboarding.review.prepare" || c.ToolName == "source.onboarding.create") && !localReplay
	if onboarding {
		// Owner feedback is private here. The revision-bound THS note is
		// presented separately by csvPage after checking the field and section.
		delete(structured, "next")
		restrictHistory(structured, "observation")
		if sections, ok := obs["missingSections"].([]any); ok {
			structured["missingSections"] = nextstep.ProposalSections(sections)
		}
	}
	engine.AnalysisSuccessor, _ = result.Meta["ouf/analysisSuccessor"].(*analysis.TaskResume)
	successorUnavailable, _ := result.Meta["ouf/analysisSuccessorUnavailable"].(bool)
	if !result.IsError && c.NextPolicy == "sourceAPI" && c.ToolName != sourceNoticesTool && args["practiceRef"] == nil {
		obs = s.sourceAPIPlanObservation(ctx, obs)
	}
	if !result.IsError && c.ToolName == "ouf.ingestion.delta.read" {
		obs = s.sourceAPIRevisionParent(ctx, obs)
	}
	var next nextstep.Object
	localBatchNext, _ := result.Meta[batchNextMeta].(nextstep.Object)
	// Legacy waits predate the row-model projection and use BatchNext.
	if _, waiting := ctx.Value(machineWaitReadKey{}).(bool); waiting && !manifest.RowModelV2Enabled() && args["projection"] != analysis.BatchMode {
		localBatchNext = nil
	}
	csvID, _ := result.Meta["ouf/csvReview"].(string)
	if csvID != "" {
		next = engine.BatchPageNext(nextstep.Object{"analysisId": csvID, "view": "ROW_MODEL"}, false)
		if next["action"] == "CALL_TOOL" {
			next["userMessage"] = "Rileggo la pratica per verificare se la scheda è disponibile nella THS."
		}
	} else if batch && localBatchNext != nil {
		next = localBatchNext
	} else if !result.IsError && successorUnavailable {
		id, _ := args["analysisId"].(string)
		next = engine.AnalysisSuccessorFallback(id)
	} else {
		next = s.evaluateNext(engine, c, args, obs, result.IsError, batch)
		verified := !result.IsError && next["reasonCode"] == "READ_VERIFIED" && manifest.RowModelV2Enabled()
		links := manifest.CSVPublicLinksEnabled() && c.ToolName == "urban.object.related_search" && args["canonicalType"] != nil
		rows := c.ToolName == "urban.object.search"
		missing := result.IsError && (rows || links) && nextstep.CSVMissingCode(obs)
		if s.analysisService != nil && (verified || missing) && (rows || links) {
			i, _ := ctx.Value(identityKey{}).(requestIdentity)
			store, _ := s.analysisService.Admission.(analysis.Store)
			coordinator := analysis.Coordinator{Service: s.analysisService, Store: store, Manifest: s.manifest}
			practice, _ := args["practiceRef"].(string)
			source, _ := args["sourceId"].(string)
			publication, _ := args["publicationRef"].(string)
			canonical, _ := args["canonicalType"].(string)
			if missing {
				state := coordinator.CSVMissing(ctx, i.Identity, practice, source, publication, canonical, nextstep.FailureCode(obs) == nextstep.CSVGenerationChanged)
				if state.Summary.RetryAt.After(engine.Observed.Due) {
					engine.Observed.Due = state.Summary.RetryAt
					if engine.Observed.Reason == "" {
						engine.Observed.Reason = "TRANSIENT_OWNER_WAIT"
					}
					next = s.evaluateNext(engine, c, args, obs, result.IsError, batch)
				}
				next = engine.CSVMissingNext(args, state, next)
			} else {
				summary := coordinator.CSVPublishedSummary(ctx, i.Identity, practice, source, publication, canonical)
				if o := summary.Outcome; rows && o != nil && o.Entered == 0 && o.Held > 0 && nextstep.CSVHeldTold(obs) == o.Held {
					// The receipt of the data has just told the same rows.
					told := *o
					told.Held = 0
					summary.Outcome = &told
				}
				if wait := engine.CSVLinkWait(c.ToolName, args, summary); wait != nil {
					next = wait
				} else {
					s.onceOpenData(ctx, practice, &summary.CSVVisibility)
					if !rows || summary.VersionCounts != nil && summary.VersionCounts.HeldRows != nextstep.CSVHeldTold(obs) {
						summary.VersionCounts = nil
					}
					nextstep.AddCSVSummary(next, practice, summary)
				}
				if summary.Linked && rows {
					next = engine.CSVLinkCount(args, next)
				}
				if summary.ReferenceReview && next["action"] == "DONE" {
					nextstep.ReferenceReview(next, practice)
				}
			}
		} else if missing {
			next = engine.CSVMissingNext(args, analysis.CSVMissing{}, next)
		}
		if csvRead {
			practice, _ := obs["onboardingVersionId"].(string)
			fault := s.csvPlanDetails(ctx, practice, obs, &practiceState, practiceBody)
			var wait nextstep.Object
			if fault != nil {
				wait = engine.CSVPlanWait(args, obs, practiceState)
			}
			if wait != nil {
				next = wait
			} else {
				s.onceOpenData(ctx, practice, &practiceState.Visibility)
				next = engine.CSVPracticeNext(args, obs, practiceState, next)
			}
		}
		if !result.IsError && !batch {
			next = s.publishedNext(ctx, c.ToolName, args, obs, next)
			if manifest.RowModelV2Enabled() && c.ToolName == "source.file.preview" && args["view"] == "ASSETS" {
				next = s.csvResume(ctx, args, structured, next)
			}
		}
	}
	if code, _ := obs["reasonCode"].(string); csvRead && practiceState.Comparison == "" && (code == "CSV_REQUIREMENTS_REMAIN" || code == "CSV_REQUIREMENTS_COMPILED") {
		message := "Restano da verificare i requisiti indicati nella pratica. Riprendi la scheda CSV dall’analisi del file."
		if code == "CSV_REQUIREMENTS_COMPILED" {
			message = "L’Onboarding compila i dati richiesti per il caricamento. Riprendi la scheda CSV dall’analisi del file."
		}
		next = nextstep.ManualBlock(code, message, "AGENT")
		if id, _ := args["analysisId"].(string); analysis.ValidateID(id) == nil {
			next = engine.BatchPageNext(nextstep.Object{"analysisId": id, "view": "ROW_MODEL"}, false)
			next["userMessage"] = "Rileggo la scheda CSV per continuare la pratica."
		}
	}
	if onboarding && c.ToolName == "source.onboarding.read" {
		rows, _ := obs["rowOutcome"].(nextstep.Object)
		if rows["status"] == "PARTIAL" && obs["humanReviewPending"] == true && !sameQuarantineReview(args, obs) {
			delete(structured, "reviewUrl")
			next = nextstep.ManualBlock("OWNER_STATE_UNKNOWN", "Rileggi la pratica per verificare la scheda di quarantena prima di proseguire.", "AGENT")
		} else {
			next = engine.PublicPractice(args, obs, next)
		}
	}
	if onboarding && (next["reasonCode"] == "WAIT_DEADLINE_EXPIRED" || obs["challengeExpired"] == true) {
		delete(structured, "reviewUrl")
	}
	if c.ToolName == "source.file.upload" || c.ToolName == "source.file.upload.status" {
		id, _ := obs["handoffId"].(string)
		if id == "" {
			id, _ = args["handoffId"].(string)
		}
		s.waits.pickerMessage(waitBinding(ctx), id, next)
	}
	return next, structured, csvRead || filteredRows || onboarding
}

// Match the owner's counts to the plan sent by this person.
func (s *workflowServer) csvPlanDetails(ctx context.Context, practice string, obs nextstep.Object, state *analysis.CSVPracticeState, body []byte) error {
	if s.analysisService == nil || !state.Published && !state.AwaitSummary {
		return nil
	}
	i, _ := ctx.Value(identityKey{}).(requestIdentity)
	store, ok := s.analysisService.Admission.(analysis.Store)
	if !ok {
		return nil
	}
	source, _ := obs["sourceId"].(string)
	return analysis.Coordinator{Service: s.analysisService, Store: store, Manifest: s.manifest}.CSVPlanDetails(ctx, i.Identity, practice, source, state, body)
}

type openDataOfferStore interface {
	ClaimOpenDataOffer(context.Context, [32]byte) (bool, error)
}

// Only a confirmed insert permits the invitation. On timeout, including
// lost commit confirmation, keep the management link. The next eligible
// read can safely try the same key again. The service is the chat client: the
// key leaves it out, because the invitation is for the person.
func (s *workflowServer) onceOpenData(ctx context.Context, practice string, v *analysis.CSVVisibility) {
	if v.OpenData == nil || v.OpenData.Status != "OFF" {
		return
	}
	v.Offered = true
	if s.analysisService == nil || !analysis.PublishedDataLink(practice, v.OpenData.ReviewURL) {
		return
	}
	store, ok := s.analysisService.Admission.(openDataOfferStore)
	i, _ := ctx.Value(identityKey{}).(requestIdentity)
	scope := analysis.IdentityScope(i.Identity)
	if !ok || !scope.Valid() || i.Delegation == "" {
		return
	}
	binding, _ := json.Marshal([]string{scope.Tenant, scope.Principal, practice})
	ctx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()
	first, err := store.ClaimOpenDataOffer(ctx, sha256.Sum256(binding))
	v.Offered = err != nil || !first
}

func (s *workflowServer) decorateResult(ctx context.Context, t registeredTool, args map[string]any, result *mcp.CallToolResult, batch bool) *mcp.CallToolResult {
	c := t.capability
	obs := ownerObject(result)
	var permanent bool
	if !result.IsError && c.Owner == "authorization" {
		var valid bool
		permanent, valid = permissionWindows(obs)
		if !valid {
			result = errorResult("OWNER_RESULT_INVALID", false)
			obs = ownerObject(result)
		}
	}
	_, hasOpenData := obs["openData"]
	definition, _ := obs["definition"].(nextstep.Object)
	references := manifest.ReferencesEnabled() && (strings.HasPrefix(c.ToolName, "source.onboarding.") ||
		c.ToolName == "semantic.get" && definition["contract"] == "ReferenceDefinitionV1")
	_, replay := result.Meta[replayMeta]
	pending := references && !replay && !result.IsError && c.ToolName == "source.onboarding.read" && obs["referenceReviewPending"] == true
	hideReview := references && stripReferenceReview(obs)

	engine := s.observedEngine(ctx, result)
	next, structured, csvRead := s.resultNext(ctx, engine, c, args, obs, result, batch)
	if pending && csvRead {
		referencePractice(next, args, obs)
	}
	freshDetail := freshTableDetail(result)
	delete(result.Meta, tableProjectionMeta)
	delete(result.Meta, "ouf/analysisSuccessor")
	delete(result.Meta, "ouf/analysisSuccessorUnavailable")
	delete(result.Meta, replayMeta)
	delete(result.Meta, "ouf/ownerObservation")
	delete(result.Meta, batchNextMeta)
	csvID, _ := result.Meta["ouf/csvReview"].(string)
	delete(result.Meta, "ouf/csvReview")
	if result.Meta["ouf/ownerNotBefore"] != nil {
		delete(structured, "transportNotBefore")
	}
	if result.IsError && obs["reasonCode"] == "NO_APPLICABLE_GRANT" {
		if structured["requiredCapability"] == nil {
			structured["requiredCapability"] = c.RequiredAuthorization
		}
		if isAcquisitionRead(c.CapabilityID) {
			identity, _ := ctx.Value(identityKey{}).(requestIdentity)
			raw, _ := json.Marshal(args)
			_, resource, err := acquisitionReadAuthorization(c, raw, identity.TenantID)
			if err == nil {
				structured["requestedConstraints"] = map[string]any{
					"resourceType": resource.ResourceType, "resourceId": resource.ResourceID,
					"resourceAttributes": resource.Attributes,
				}
			}
		}
	}
	if result.IsError && obs["code"] == "INVALID_TOOL_ARGUMENTS" {
		forms := t.forms
		if !batch {
			forms = legacyInputForms(forms)
		}
		structured["allowedForms"] = forms
	}
	if !result.IsError && !batch && c.ToolName == "source.analysis.plan" {
		if tasks, _ := structured["tasks"].([]any); len(tasks) > nextstep.AnalysisPlanPageSize {
			// Use the full predecessor-sized page for task selection. Publish
			// its first tasks in the same order and projection as read.
			structured["tasks"], structured["hasMore"] = tasks[:nextstep.AnalysisPlanPageSize], true
			wire, _ := json.Marshal(structured)
			result.Content = []mcp.Content{&mcp.TextContent{Text: string(wire)}}
		}
	}
	issueSourceAPICommandKey(structured, next)
	if result.IsError {
		if next["action"] == "POLL" {
			reason, _ := result.Meta[onboardingReasonMeta].(string)
			explainOnboarding(reason, next)
		}
		s.waits.signer.BindPollMessage(waitBinding(ctx), next)
	} else {
		s.waits.signer.ContinuePoll(waitBinding(ctx), next, nextstep.WaitRef{}, nextstep.Observation(c.ToolName, args, obs))
	}
	structured["next"] = next
	if permanent {
		structured["validUntilMeaning"] = "UNTIL_REVOKED significa «fino a revoca»."
	}
	if batch && result.IsError && c.ToolName == "source.analysis.read" {
		structured["retryable"] = next["action"] == "POLL"
	}
	if batch && structured["analysisId"] == nil {
		if id, _ := args["analysisId"].(string); analysis.ValidateID(id) == nil {
			structured["analysisId"] = id
		}
	}
	if result.IsError && structured["code"] == nil {
		structured["code"] = structured["next"].(nextstep.Object)["reasonCode"]
	}
	if c.ToolName == "ouf.wait" {
		structured["changed"], structured["observation"] = false, nil
	}
	if manifest.CodelistEnabled() {
		projectChatPage(structured, freshDetail)
	}
	result.StructuredContent = structured
	if batch {
		return result
	}
	pickerIssued := c.ToolName == "source.file.upload" && obs["pickerUrl"] != nil
	conversation := hideReview || permanent || csvRead || manifest.RowModelV2Enabled() && c.ToolName == "source.file.preview" && args["view"] == "ASSETS" || csvID != "" || c.NextPolicy == "sourceAPI" || obs["schema"] == sourceAPIConversation || c.ToolName == "urban.object.search" && args["practiceRef"] != nil
	conversation = conversation || manifest.ReferencesEnabled() && (c.ToolName == "urban.object.related_search" || c.ToolName == "semantic.get" && next["reasonCode"] == "SEMANTIC_REFERENCE_READ")
	conversation = conversation || manifest.LiveCatalogsEnabled() && strings.HasPrefix(c.ToolName, "semantic.discovery.")
	conversation = conversation || manifest.CSVPublicLinksEnabled() && c.ToolName == "urban.object.related_search" && args["canonicalType"] != nil
	if c.ToolName == "source.onboarding.read" && hasOpenData {
		// Rebuild text even if the response lacked a complete CSV envelope.
		delete(structured, "openData")
		conversation = true
	}
	if result.IsError {
		// Keep the original public text projection. Only the validated
		// continuation is needed by clients that omit structured content.
		message := ownerObject(&mcp.CallToolResult{Content: result.Content})
		if c.ToolName == "source.onboarding.read" {
			delete(message, "openData")
			delete(message, "unreadableColumns")
			delete(message, "reviewFeedback")
			delete(message, "message")
			delete(message, "userMessage")
		}
		stripRowOutcomes(message)
		if message == nil {
			message = nextstep.Object{"code": structured["code"]}
		}
		if manifest.CodelistEnabled() || hideReview {
			message = structured
		}
		message["next"] = structured["next"]
		if key := structured["nextCommandKey"]; key != nil {
			message["nextCommandKey"] = key
		}
		wire, _ := json.Marshal(message)
		result.Content = []mcp.Content{&mcp.TextContent{Text: string(wire)}}
	} else if pickerIssued || conversation || strings.HasPrefix(c.ToolName, "source.file.") || manifest.CodelistEnabled() && strings.HasPrefix(c.ToolName, "urban.object.") {
		body, _ := json.Marshal(structured)
		result.Content = []mcp.Content{&mcp.TextContent{Text: string(body)}}
	}
	if manifest.CodelistEnabled() {
		projectChatText(result)
	}
	out := s.boundedResult(result, t)
	if out != result && (pickerIssued || conversation) && !result.IsError {
		compact := *result
		compact.Content = []mcp.Content{&mcp.TextContent{Text: "Il risultato e il passo successivo sono in structuredContent."}}
		bounded := s.boundedResult(&compact, t)
		if bounded.IsError && c.ToolName == "source.api.prepare" {
			next := s.evaluateNext(engine, c, args, nextstep.Object{"code": "SOURCE_API_RECEIPT_REQUIRED"}, true, false)
			return workflowError(nextstep.Object{"code": "TOOL_RESULT_LIMIT", "next": next})
		}
		return bounded
	}
	if out != result && !result.IsError && c.ToolName == "source.file.preview" {
		// A wave-2 column page can occupy 768 KiB on its own. Keep the
		// complete structured page when duplicating it as text exceeds the
		// wire limit. Older, unpaged owner receipts keep their text form.
		if args["view"] == "UNIT" || args["view"] == "UNITS" || args["view"] == "COLUMNS" {
			page := *result
			page.Content = []mcp.Content{&mcp.TextContent{Text: "La pagina del profilo e il passo successivo sono in structuredContent."}}
			return s.boundedResult(&page, t)
		}
	}
	return out
}

// Measure the final wire result (including escaping and legacy text) before
// release. A command whose owner effect already happened must be reconciled.
func (s *workflowServer) boundedResult(result *mcp.CallToolResult, t registeredTool) *mcp.CallToolResult {
	if body, err := json.Marshal(result); err == nil && len(body) <= t.limit {
		return result
	}
	if !result.IsError {
		structured, _ := result.StructuredContent.(nextstep.Object)
		var batch nextstep.Object
		switch t.capability.ToolName {
		case "semantic.approval.request", "semantic.proposal.read":
			batch = structured
		case "ouf.wait":
			batch, _ = structured["observation"].(nextstep.Object)
		}
		if nextstep.IsReviewBatch(batch) {
			compact := *result
			compact.Content = []mcp.Content{&mcp.TextContent{Text: nextstep.ReviewBatchText}}
			if wire, err := json.Marshal(&compact); err == nil && len(wire) <= t.limit {
				return &compact
			}
		}
	}
	const message = "Consulta la risorsa con una lettura circoscritta."
	read := s.manifest.NextPolicies[t.capability.NextPolicy].Read
	next := nextstep.Block("TOOL_RESULT_LIMIT", read, message)
	if read == t.capability.ToolName {
		next = nextstep.ManualBlock("TOOL_RESULT_LIMIT", message, "OPERATOR")
	}
	body := map[string]any{"code": "TOOL_RESULT_LIMIT", "retryable": false, "next": next}
	if t.capability.ToolName == "ouf.wait" {
		body["changed"], body["observation"] = false, nil
	}
	return workflowError(body)
}

func waitBinding(ctx context.Context) []byte {
	i, ok := ctx.Value(identityKey{}).(requestIdentity)
	if !ok || i.PrincipalID == "" || i.TenantID == "" || i.Delegation == "" {
		return nil
	}
	b, _ := json.Marshal([]string{nextstep.Contract, i.Issuer, i.Audience, i.ActorType, i.ServicePrincipalID, i.TenantID, i.PrincipalID})
	return b
}

func validPublicOutcome(key string, value any) bool {
	raw, err := json.Marshal(value)
	if err != nil {
		return false
	}
	switch key {
	case "rowOutcome":
		return orchestration.PublicRows(raw, analysis.CSVMaxColumns) != nil
	case "loadOutcome":
		return orchestration.PublicLoad(raw, analysis.CSVMaxColumns) != nil
	case "failedRules":
		return orchestration.PublicRules(raw, analysis.CSVMaxColumns) != nil
	}
	return false
}

func stripRowOutcomes(value any) (removed bool) {
	switch obj := value.(type) {
	case nextstep.Object:
		for key, v := range obj {
			if key == "rowOutcome" || key == "loadOutcome" || key == "failedRules" {
				if validPublicOutcome(key, v) {
					continue
				}
				delete(obj, key)
				removed = true
				continue
			}
			if strings.EqualFold(key, "rowOutcome") || strings.EqualFold(key, "loadOutcome") || strings.EqualFold(key, "failedRules") {
				delete(obj, key)
				removed = true
				continue
			}
			removed = stripRowOutcomes(v) || removed
		}
	case []any:
		for _, v := range obj {
			removed = stripRowOutcomes(v) || removed
		}
	}
	return removed
}
