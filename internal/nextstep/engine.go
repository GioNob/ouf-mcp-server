// Package nextstep projects owner observations into the versioned workflow contract.
package nextstep

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"math/big"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

type Object = map[string]any

const Contract = "ouf.next-step.v1"

const DefaultWaitMaxSeconds = 3600

type Engine struct {
	Observed            orchestration.OwnerObservation
	AnalysisSuccessor   *analysis.TaskResume
	SavedObservation    func(string, Object) (orchestration.OwnerObservation, error)
	Signer              *Signer
	Binding             []byte
	CanPropose          func() bool
	CanDecideDoubts     func() bool
	DecisionKeys        func(string, string) (string, string, error)
	ReformulationColumn func(string, string) (int, bool)
	WaitRead            bool // Evaluating the result of a signed internal wait read.
	PublishedLanguages  []string
	WaitMaxSeconds      int
	PollIntervalSeconds int
	Errors              []manifest.Rule
	Valid               func(string, Object) bool
	Available           func(string) bool
	BatchActive         bool
	Issue               func(manifest.Rule, Object, Object) Object
	Now                 func() time.Time
	AnalysisID          func(string, string) string
	CommandKey          func(string, Object, Object, Object) string
	Summary             *SummaryRetry
	RetryAttempt        int       // Retries of the same step already waited (D-155).
	RetryDeadline       time.Time // Original cutoff from the signed read.
	batchPollStart      time.Time
	WaitStarted         time.Time // Recorded start of a replayable command.
	FirstWaitStart      func([32]byte, time.Time) (time.Time, error)
	waitStartFailed     bool
}

func step(action, reason, message string) Object {
	return Object{"contract": Contract, "action": action, "reasonCode": reason, "userMessage": message}
}

type manualOption struct {
	tool, reason, message string
	args                  Object
}

func Block(reason, tool, message string, options ...manualOption) Object {
	s := step("BLOCKED", reason, message)
	alts := []Object{}
	if tool != "" {
		alts = append(alts, Object{"action": "CALL_TOOL", "reasonCode": reason, "tool": tool, "userMessage": message})
	}
	for _, option := range options {
		if option.tool != "" {
			alts = append(alts, Object{"action": "CALL_TOOL", "reasonCode": option.reason, "tool": option.tool, "userMessage": option.message, "arguments": option.args})
		}
	}
	s["actor"], s["alternatives"] = "AGENT", alts
	return s
}

func lookup(obj Object, path string) any {
	var value any = obj
	for _, k := range strings.Split(path, ".") {
		switch v := value.(type) {
		case Object:
			value = v[k]
		case []any:
			i, err := strconv.Atoi(k)
			if err != nil || i < 0 || i >= len(v) {
				return nil
			}
			value = v[i]
		default:
			return nil
		}
	}
	return value
}

func resumablePlanTask(item any) Object {
	task, _ := item.(Object)
	if predecessor, blocked := task["predecessor"].(Object); blocked {
		return predecessor
	}
	return task
}

func get(obs, input Object, paths string) any {
	switch paths {
	case "executionProposalRequired":
		if required, ok := obs[paths].(bool); ok {
			return required
		}
		return nil
	case "#ownerTiming":
		now := time.Now()
		at, valid := orchestration.OwnerDue(obs, now, time.Time{}, "")
		return !valid || at.After(now)
	case "#emptyCandidates":
		items, ok := obs["candidates"].([]any)
		if !ok || len(items) != 0 {
			return false
		}
		request, _ := input["requestId"].(string)
		raw, err := json.Marshal(obs)
		return err == nil && analysis.EmptyCandidatePage(request, raw)
	case "#incompleteColumn":
		return false // Historical manifest rule for cell pages.
	case "#fileUnitBatchEnabled":
		return analysis.FileUnitBatchEnabled()
	case "#tableDiscoveryEnabled":
		unit, _ := obs["unitRef"].(string)
		return (analysis.CSVTable(unit) || analysis.TableReviewEnabled() && analysis.ValidTableCatalogHash(analysis.TableCatalogHash())) && analysis.TableReviewOrigin() != ""
	case "#distinctCursor", "#afterCursorColumn":
		return nil
	case "#readyTask", "#timedTask":
		tasks, _ := obs["tasks"].([]any)
		for _, item := range tasks {
			task := resumablePlanTask(item)
			switch task["state"] {
			case "PLANNED", "READY", "PENDING":
				if paths == "#readyTask" {
					return task["taskId"]
				}
			case "WAITING":
				if paths == "#timedTask" {
					id, _ := task["taskId"].(string)
					if id == "" {
						continue
					}
					due, valid := orchestration.OwnerDue(task, time.Now(), time.Time{}, "")
					if !valid || !due.IsZero() {
						return id
					}
				}
			}
		}
		return nil
	case "#resumeTask", "#allTerminal", "#nextTaskOffset":
		tasks, ok := obs["tasks"].([]any)
		if !ok || len(tasks) == 0 {
			return nil
		}
		if paths == "#nextTaskOffset" {
			offset, err := strconv.Atoi(fmt.Sprint(obs["offset"]))
			if obs["hasMore"] == true && err == nil && offset >= 0 {
				return offset + len(tasks)
			}
			return nil
		}
		terminal := true
		for _, item := range tasks {
			task, _ := item.(Object)
			if paths == "#resumeTask" {
				task = resumablePlanTask(item)
			}
			switch task["state"] {
			case "COMPLETED", "SUCCEEDED":
				continue
			case "WAITING", "RUNNING":
				if paths == "#resumeTask" {
					return task["taskId"]
				}
			case "HELD", "FAILED":
				if paths == "#resumeTask" && task["retryable"] == true {
					return task["taskId"]
				}
			}
			terminal = false
		}
		if paths == "#allTerminal" {
			// A caller can resume on a later page. The owner's totals cover
			// the whole plan, including tasks that are not in this page.
			if planned := lookup(obs, "budget.plannedCalls"); planned != nil &&
				fmt.Sprint(planned) != fmt.Sprint(lookup(obs, "budget.completedTasks")) {
				return false
			}
			return terminal && obs["hasMore"] != true
		}
		return nil
	}
	for _, path := range strings.Split(paths, "|") {
		if strings.HasPrefix(path, "=") {
			return path[1:]
		}
		source := obs
		if strings.HasPrefix(path, "@") {
			source, path = input, path[1:]
		}
		if value := lookup(source, path); value != nil && value != "" {
			return value
		}
	}
	return nil
}

func matches(when map[string]string, obs, input Object) bool {
	for path, alternatives := range when {
		value := get(obs, input, path)
		allowed := strings.Split(alternatives, "|")
		found := value != nil && slices.Contains(allowed, "?")
		switch v := value.(type) {
		case nil:
			found = slices.Contains(allowed, "-")
		case []any:
			for _, item := range v {
				if s, ok := item.(string); ok && slices.Contains(allowed, s) {
					found = true
				}
			}
		case string, bool:
			found = found || slices.Contains(allowed, fmt.Sprint(v))
		case json.Number, float64, float32, int, int64, int32, int16, int8, uint, uint64, uint32, uint16, uint8:
			if found {
				continue
			}
			number, ok := new(big.Rat).SetString(fmt.Sprint(v))
			for _, literal := range allowed {
				want, valid := new(big.Rat).SetString(literal)
				if ok && valid && number.Cmp(want) == 0 {
					found = true
					break
				}
			}
		}
		if !found {
			return false
		}
	}
	return true
}

// Plan only from column metadata. The coordinator generates the durable job
// keys. Wider profiles require the existing paged analysis workflow.
func (e Engine) discoveryWork(obs Object) any {
	langs := e.PublishedLanguages
	if len(langs) == 0 {
		langs = []string{"it"}
	}
	columns, ok := obs["columns"].([]any)
	if !ok || len(columns) == 0 || len(columns) > analysis.MaxPlanBatch {
		return nil
	}
	work := make([]Object, 0, len(columns))
	offset := 0
	if raw := obs["offset"]; raw != nil {
		var err error
		offset, err = strconv.Atoi(fmt.Sprint(raw))
		if err != nil || offset < 0 || offset > 1024-len(columns) {
			return nil
		}
	}
	for i, col := range columns {
		column, _ := col.(Object)
		name, ok := column["name"].(string)
		if !ok || !analysis.UsableColumnName(name) {
			continue
		}
		intent := analysis.ColumnIntent(name)
		if intent == "" {
			continue
		}
		work = append(work, Object{"tool": "semantic.discovery.request", "columns": []int{offset + i}, "intentHint": intentHint(obs, column, name), "arguments": Object{
			"intent": intent, "preferredLanguages": langs, "requestedArtifactType": "PROPERTY",
		}})
	}
	return work
}

func (e Engine) project(r manifest.Rule, obs, input Object) Object {
	args := Object{}
	if r.CopyInput {
		maps.Copy(args, input)
	}
	for k, selector := range r.Args {
		value := get(obs, input, selector)
		switch selector {
		case "#deferredAssetRef":
			value = nil
			if lookup(obs, "deferredReaderChecks.0.fieldName") != nil && (obs["sourceId"] == nil || obs["sourceId"] == input["sourceId"]) {
				ref := draftAssetRef(input)
				if ref == nil {
					ref = draftAssetRef(obs)
				}
				if ref != nil {
					value = ref
				}
			}
		case "#batchItem":
			value = batchItem(obs, input)
		case "#true":
			value = true
		case "#uuid":
			continue
		case "#decisionKey":
			// The agent has not authored the intent yet. Allocate a key for
			// this offered command; retries use the completed arguments.
			value = uuid.NewString()
		case "#zero":
			value = 0
		case "#one":
			value = 1
		case "#unitProfileRef":
			value = profileRef(obs)
		case "#batchSchemaHash":
			if hash, ok := obs["schemaHash"].(string); ok {
				value = strings.TrimPrefix(hash, "sha256:")
			}
		case "#discovery":
			value = e.discoveryWork(obs)
		}
		if value != nil {
			args[k] = value
		}
	}
	if r.Tool == "source.onboarding.create" {
		if p, ok := obs["profile"].(Object); ok && p["unitRef"] != nil {
			args["unitProfileRef"] = profileRef(p)
			delete(args, "assetId")
			delete(args, "profileId")
		}
	}
	if r.Args["commandKey"] == "#uuid" {
		if e.CommandKey != nil {
			args["commandKey"] = e.CommandKey(r.Tool, args, obs, input)
		} else {
			args["commandKey"] = uuid.NewString()
		}
	}
	return args
}

func call(action, reason, tool string, args Object) Object {
	s := step(action, reason, "Prosegui con la capability indicata.")
	s["tool"], s["arguments"] = tool, args
	return s
}

// AnalysisPlanPageSize bounds the first public task page of source.analysis.plan.
const AnalysisPlanPageSize = 8

// UDP verifies the publication only when it can show an object. An empty
// partial page provides a continuation, never a receipt for the publication.
func MatchesPublicationPage(page Object, publication, current string) bool {
	if ref, present := page["publicationRef"]; present {
		return ref == publication
	}
	items, ok := page["items"].([]any)
	cursor, _ := page["nextCursor"].(string)
	return ok && len(items) == 0 && page["partial"] == true && cursor != "" && cursor != current
}

func (e Engine) Evaluate(c manifest.Capability, policy manifest.Policy, input, owner Object, failed bool) Object {
	obs := owner
	if !failed {
		e = e.commandWait(c.ToolName, input, owner)
		obs = observationAt(c.ToolName, input, owner, e.clock())
		if c.ToolName == "ouf.ingestion.status" {
			obs = recoveryObservation(obs)
		}
	}
	if !failed && (c.ToolName == "urban.object.search" || c.ToolName == "semantic.search") {
		if items, ok := owner["items"].([]any); ok && len(items) == 0 && (owner["nextCursor"] != nil && owner["nextCursor"] != "" || owner["hasMore"] == true || owner["truncated"] == true) {
			cursor, _ := owner["nextCursor"].(string)
			publication, _ := input["publicationRef"].(string)
			current, _ := input["cursor"].(string)
			if c.ToolName == "urban.object.search" && input != nil && input["canonicalType"] == nil && cursor != "" && cursor != current && (publication == "" || MatchesPublicationPage(owner, publication, current)) {
				args := maps.Clone(input)
				args["cursor"] = cursor
				if e.Valid != nil && e.Valid(c.ToolName, args) {
					return ensureProgress(c.ToolName, input, e.ownerNext(e.apiCall("UDP_NEXT_PAGE", c.ToolName, args), policy.Read, obs))
				}
			}
			return e.ownerNext(ManualBlock("OWNER_RESULT_INVALID", "La ricerca è incompleta. La pagina è vuota, ma non posso verificare tutti i risultati.", "AGENT"), policy.Read, obs)
		}
	}
	next := e.evaluate(c, policy, input, obs, failed)
	if !failed && manifest.LiveCatalogsEnabled() && c.ToolName == "semantic.discovery.candidates" {
		if choice := e.discoveryChoice(input, owner); choice != nil {
			next = choice
		}
	}
	if !failed && input["analysisId"] == nil && (c.ToolName == "semantic.discovery.status" || c.ToolName == "semantic.discovery.request") {
		if continuation := e.discoveryContinuation(input, owner); continuation != nil {
			next = continuation
		}
	}
	if failed && obs["code"] == analysis.ErrCSVShape.Error() {
		next = BatchBlock(analysis.ErrCSVShape.Error())
	}
	if c.ToolName == "urban.object.related_search" && input["canonicalType"] != nil && manifest.CSVPublicLinksEnabled() {
		if !failed {
			number, ok := owner["count"].(json.Number)
			count, err := number.Int64()
			if !ok || err != nil || count < 0 || owner["unit"] != "LINKS" {
				next = ManualBlock("OWNER_RESULT_INVALID", "Non posso verificare il numero di collegamenti.", "OPERATOR")
			} else {
				msg := csvLinksPlace
				switch {
				case owner["truncated"] == true && count == 0:
					msg += "L'elenco dei collegamenti pubblici è incompleto."
				case owner["truncated"] == true && count == 1:
					msg += "C'è almeno un collegamento pubblico."
				case owner["truncated"] == true:
					msg += fmt.Sprintf("Ci sono almeno %d collegamenti pubblici.", count)
				case count == 0:
					msg += "Non ci sono collegamenti pubblici." + csvLinksAdvice
				case count == 1:
					msg += "C’è un collegamento pubblico."
				default:
					msg += fmt.Sprintf("Ci sono %d collegamenti pubblici.", count)
				}
				next = apiDone("READ_VERIFIED", msg, "SUCCEEDED")
			}
		}
	} else if c.ToolName == "urban.object.search" && input["canonicalType"] != nil {
		if !failed && owner["publicationRef"] == input["publicationRef"] && owner["state"] == "VISIBLE" {
			count := fmt.Sprint(owner["count"])
			noun := " elementi."
			if count == "1" {
				noun = " elemento."
			}
			amount := count
			if owner["truncated"] == true {
				amount = "almeno " + count
			}
			msg := "I dati appena caricati sono consultabili. " + csvReadable + amount + noun
			if held := CSVHeldTold(owner); held > 0 {
				// The count is what this person can read, not all the data.
				objects := "oggetti"
				if count == "1" {
					objects = "oggetto"
				}
				msg = csvReadable + amount + " " + objects + heldReceipt(held) + csvUpdateAdvice()
			}
			next = apiDone("READ_VERIFIED", msg, "SUCCEEDED")
		}
	} else if !failed && c.ToolName == "urban.object.search" {
		next = e.apiSearchNext(input, owner, next)
		if next["reasonCode"] == "NO_OBJECTS" && manifest.RowModelV2Enabled() {
			// Say the same for every empty search. It must not reveal data
			// that the person cannot see.
			next["userMessage"] = csvEmptySearch
		}
	}
	if !failed && manifest.ReferencesEnabled() && c.ToolName == "semantic.get" && input["analysisId"] == nil {
		if directions := referenceDirections(input, owner); directions != nil {
			next = directions
		}
	}
	if manifest.ReferencesEnabled() && c.ToolName == "urban.object.related_search" && input["canonicalType"] == nil {
		if !failed {
			next = e.relatedPage(c.ToolName, input, owner)
		} else if FailureCode(obs) == "REFERENCE_CURSOR_STALE" {
			next = ManualBlock("REFERENCE_CURSOR_STALE", "I collegamenti sono cambiati. Riparti dalla prima pagina con i permessi correnti.", "AGENT")
		}
	}
	if !failed && c.ToolName == "source.file.upload.status" && owner["status"] == "REJECTED" {
		if refused := uploadRefused(owner["code"]); refused != nil {
			next = refused
		}
	}
	if !failed && obs["schema"] == apiConversation && obs["state"] == "TIME_ZERO_COMPLETE" &&
		next["action"] == "CALL_TOOL" && next["tool"] == "urban.object.search" {
		// A confirmed UDP handoff ends the acquisition poll. Its last retry
		// timing does not govern the independent read of published objects.
		obs = nil
		e.Observed = orchestration.OwnerObservation{}
	}
	if manifest.RowModelV2Enabled() && next["action"] == "CALL_TOOL" {
		switch next["reasonCode"] {
		case "ASSET_AVAILABLE":
			next["userMessage"] = "Ho ricevuto il file. Ne controllo la struttura."
		case "SOURCE_UNIT_READY":
			next["userMessage"] = "La tabella è pronta. Leggo le colonne del file."
		case "PLAN_COLUMN_DISCOVERY":
			if input["unitRef"] == "table:0" {
				next["userMessage"] = "Avvio l’analisi della tabella e apro la pratica per questo file."
			}
		}
	}
	return ensureProgress(c.ToolName, input, pickerPending(e.ownerNext(next, policy.Read, obs)))
}

// uploadRefused gives the reason recorded with the refusal. The upload page has already shown the exact limit.
func uploadRefused(code any) Object {
	var reason, message string
	switch code {
	case "SIZE_INVALID":
		reason, message = "FILE_SIZE_REFUSED", "Il file è vuoto oppure supera un limite di questa installazione: la pagina di caricamento dice quale. "+
			"Se è troppo grande, dividilo in file più piccoli oppure chiedi all’amministratore di aumentare il limite. Poi carica il nuovo file."
	case "FORMAT_UNSUPPORTED":
		reason, message = "FILE_FORMAT_REFUSED", "Il formato del file non è fra quelli accettati: la pagina di caricamento li elenca. "+
			"Salva il file in uno di quei formati, poi caricalo di nuovo."
	default:
		return nil
	}
	return Block(reason, "source.file.upload", message)
}

// pickerPending tells the person that the chat keeps checking by itself.
func pickerPending(next Object) Object {
	if next["action"] == "POLL" && next["reasonCode"] == "FILE_SELECTION_PENDING" {
		next["userMessage"] = "La scelta del file è ancora aperta. Continuo a controllare finché arriva il file o scade il tempo."
	}
	return next
}

func (e Engine) AnalysisSuccessorFallback(id string) Object {
	const tool = "source.analysis.read"
	args := Object{"analysisId": id}
	if e.Valid == nil || !e.Valid(tool, args) {
		return ManualBlock("ANALYSIS_OBSERVATION", "Verifica il riferimento al piano.", "OPERATOR")
	}
	return e.ownerCall("ANALYSIS_OBSERVATION", tool, args, nil)
}

// Compare decoded JSON numbers by value, including 1, 1.0 and 1e0.
// Float64 would also merge distinct integer versions above 2^53.
func sameJSON(a, b any) bool {
	switch x := a.(type) {
	case Object:
		y, ok := b.(Object)
		return ok && maps.EqualFunc(x, y, sameJSON)
	case []any:
		y, ok := b.([]any)
		return ok && slices.EqualFunc(x, y, sameJSON)
	case json.Number:
		y, ok := b.(json.Number)
		if !ok || x == y {
			return ok
		}
		left, ok := new(big.Rat).SetString(x.String())
		right, valid := new(big.Rat).SetString(y.String())
		return ok && valid && left.Cmp(right) == 0
	default:
		return a == b
	}
}

func wireArgumentsEqual(input Object, args any) bool {
	decode := func(v any) (Object, error) {
		raw, err := json.Marshal(v)
		if err != nil {
			return nil, err
		}
		var obj Object
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.UseNumber()
		err = decoder.Decode(&obj)
		return obj, err
	}
	a, err := decode(input)
	b, otherErr := decode(args)
	return err != nil || otherErr != nil || sameJSON(a, b)
}

// A missing argument list on a same-tool hint cannot identify a different
// request. Compare wire values so typed maps, integers and decoded JSON agree.
func ensureProgress(tool string, input, next Object) Object {
	same := func(target Object) bool {
		if target["tool"] != tool {
			return false
		}
		delay, _ := target["pollAfterSeconds"].(int)
		states, _ := target["terminalStates"].([]string)
		if target["action"] == "POLL" && delay > 0 && len(states) > 0 {
			return false
		}
		if target["arguments"] == nil {
			if next["action"] == "BLOCKED" && next["actor"] == "AGENT" && (apiInteractiveRetry(next["reasonCode"], tool) || correctionRetry(next)) {
				return false
			}
			return true
		}
		return wireArgumentsEqual(input, target["arguments"])
	}
	reason := next["reasonCode"].(string)
	if same(next) {
		return ManualBlock(reason, "Il passo indicato ripete la richiesta. Chiedi all’operatore di verificare lo stato.", "OPERATOR")
	}
	if alts, ok := next["alternatives"].([]Object); ok {
		remaining := slices.DeleteFunc(alts, same)
		if len(alts) > 0 && len(remaining) == 0 {
			actor, _ := next["actor"].(string)
			if actor == "AGENT" || reason == "WAIT_DEADLINE_EXPIRED" {
				actor = "OPERATOR"
			}
			message := next["userMessage"].(string)
			return ManualBlock(reason, message, actor)
		}
		next["alternatives"] = remaining
	}
	return next
}

func ManualBlock(reason, message, actor string) Object {
	s := Block(reason, "", message)
	s["actor"] = actor
	s["alternatives"] = []Object{{"action": "WAIT_FOR_HUMAN", "reasonCode": reason, "userMessage": message}}
	FitMessages(s)
	return s
}

// A fallback read is a concrete call. Keep only the reference used by that
// read, even when the failed command carried a much larger input.
func readReference(tool string, obs, input Object) Object {
	args := Object{}
	var fields []string
	switch tool {
	case "source.analysis.read":
		fields = []string{"analysisId"}
	case "semantic.proposal.read":
		fields = []string{"commandKey", "analysisId"}
	case "authorization.proposal.read":
		fields = []string{"proposalId"}
	}
	for _, field := range fields {
		if v := get(obs, input, field+"|@"+field); v != nil {
			args[field] = v
		}
	}
	return args
}

func (e Engine) blockTarget(reason, tool string, args Object, message, actor string) Object {
	if tool == "" || e.Valid == nil || !e.Valid(tool, args) {
		if actor == "" || actor == "AGENT" {
			actor = "OPERATOR"
			if tool == "authorization.proposal.read" {
				actor = "HUMAN_THS"
			}
		}
		return ManualBlock(reason, message, actor)
	}
	s := Block(reason, tool, message)
	if len(args) > 0 {
		s["alternatives"].([]Object)[0]["arguments"] = args
	}
	if actor != "" {
		s["actor"] = actor
	}
	return s
}

// Neither a denial nor a catalogue entry supplies a user's grant interval,
// grant ID or intended role changes. Read the complete role catalogue before
// preparing a role proposal, preserving unrelated entries and assignments.
func PermissionDenied(capability, reason string) Object {
	message := "Manca il permesso " + capability + ". Chiedilo all’amministratore dei permessi."
	s := Block(reason, "", message)
	s["actor"] = "HUMAN_THS"
	read := func(view, instruction string) Object {
		return Object{"action": "CALL_TOOL", "tool": "authorization.permissions.read", "arguments": Object{"view": view},
			"reasonCode": reason, "userMessage": instruction}
	}
	s["alternatives"] = []Object{
		read("CAPABILITIES", "Verifica se il catalogo include il permesso "+capability+"."),
		read("ROLES", "Leggi ruoli e assegnazioni per preparare la modifica con authorization.permissions.propose."),
	}
	return s
}

// ProposalSections projects only contract section names into the receipt and message.
func ProposalSections(values []any) []string {
	sections := []string{}
	for _, value := range values {
		name, _ := value.(string)
		switch name {
		case "semanticBindings", "semanticPublicationSetRef", "udp.resolution", "udp.materialization", "limits":
			if !slices.Contains(sections, name) {
				sections = append(sections, name)
			}
		}
	}
	return sections
}

func acquisitionCorrection(template string, obs Object) string {
	name, _ := obs["limit"].(string)
	// The wire decoder preserves integers as json.Number.
	integer := func(key string) (int64, bool) {
		switch value := obs[key].(type) {
		case json.Number:
			n, err := value.Int64()
			return n, err == nil
		case int64:
			return value, true
		case int:
			return int64(value), true
		case float64:
			n := int64(value)
			return n, float64(n) == value
		default:
			return 0, false
		}
	}
	observed, ok := integer("observed")
	ceiling, bounded := integer("ceiling")
	if !AcquisitionLimit(name) || !ok || !bounded || observed < 0 || ceiling < 1 || observed > ceiling {
		return "Ometti il limite segnalato e ripeti con la nuova commandKey."
	}
	return strings.NewReplacer("{limit}", name, "{observed}", strconv.FormatInt(observed, 10), "{ceiling}", strconv.FormatInt(ceiling, 10)).Replace(template)
}

func (e Engine) blockedRule(r manifest.Rule, obs, input Object) Object {
	switch r.Reason {
	case "ONB_GOVERNED_IDENTITY_INVALID":
		constraint, _ := obs["constraint"].(string)
		if message, ok := IdentityConstraintMessage(constraint); ok {
			r.Message = message + " Mantieni il resto della proposta e ripeti con la nuova commandKey."
		}
	case "ONB_ACQUISITION_LIMIT_BELOW_PROFILE":
		r.Message = acquisitionCorrection(r.Message, obs)
	case "ONB_ACQUISITION_LIMIT_INSTALLATION_EXCEEDED":
		return e.installationLimitDecision(r)
	}
	if strings.Contains(r.Message, "{missingSections}") {
		sections, _ := obs["missingSections"].([]any)
		label := strings.Join(ProposalSections(sections), ", ")
		if label == "" {
			label = "le sezioni richieste della proposta esecutiva"
		}
		r.Message = strings.ReplaceAll(r.Message, "{missingSections}", label)
	}
	if len(r.Alternatives) == 0 {
		args := readReference(r.Tool, obs, input)
		if len(r.Args) > 0 || r.CopyInput {
			args = e.project(r, obs, input)
		}
		if r.Decision != "" && e.Issue != nil && e.Valid(r.Tool, args) {
			return e.Issue(r, args, obs)
		}
		return e.blockTarget(r.Reason, r.Tool, args, r.Message, r.Actor)
	}
	alts := make([]Object, 0, len(r.Alternatives))
	for _, option := range r.Alternatives {
		alt := Object{"action": "CALL_TOOL", "tool": option.Tool, "reasonCode": r.Reason, "userMessage": option.Message}
		args := e.project(option, obs, input)
		if option.CopyInput && !e.Valid(option.Tool, args) {
			continue
		}
		if len(args) > 0 {
			alt["arguments"] = args
		}
		alts = append(alts, alt)
	}
	s := Block(r.Reason, "", r.Message)
	s["alternatives"] = alts
	if r.Actor != "" {
		s["actor"] = r.Actor
	}
	return s
}

func (e Engine) evaluate(c manifest.Capability, policy manifest.Policy, input, obs Object, failed bool) Object {
	// Only an explicit human wait may precede the header privacy barrier.
	// Older owners and unconfirmed sheets still need manual confirmation.
	if !failed && (c.NextPolicy == "profile" || c.NextPolicy == "preview") && analysis.HeaderPending(obs) &&
		(len(policy.Rules) == 0 || policy.Rules[0].Action != "WAIT_FOR_HUMAN" || !matches(policy.Rules[0].When, obs, input)) {
		if obs["reasonCode"] == "WAIT_DEADLINE_EXPIRED" {
			return ManualBlock("WAIT_DEADLINE_EXPIRED", "L’attesa automatica è terminata. Se il file è ancora disponibile, puoi controllarlo in OUF.", "HUMAN_THS")
		}
		msg := "Conferma le intestazioni nella pagina di caricamento di ouf prima di continuare."
		if obs["format"] == "XLSX" || obs["unitKind"] == "SHEET" || obs["units"] != nil {
			msg = "Seleziona il foglio e conferma le intestazioni nella scheda THS. Riprendi dal nuovo profilo CSV della tabella."
		}
		return ManualBlock("HEADER_CONFIRMATION_REQUIRED", msg, "HUMAN_THS")
	}
	if c.ToolName == apiNotices && !failed {
		return e.apiNoticePage(input, obs)
	}
	if c.ToolName == manifest.CodelistDoubtsTool && !failed {
		return e.doubtsNext(input, obs)
	}
	if conversation := apiConversationObservation(c.ToolName, input, obs); conversation != nil {
		next := e.apiConversationResult(c.ToolName, input, conversation)
		if failed && obs["code"] == "ONB_API_PLAINTEXT_FORBIDDEN" && next["action"] == "WAIT_FOR_HUMAN" {
			next["reasonCode"] = obs["code"]
		}
		return next
	}
	if failed {
		// D-155 (voce 111): a refusal reaches the operator only for a fault
		// that a person must repair. See failureTable.
		code := FailureCode(obs)
		class, repair, _ := ClassifyFailure(code)
		next := e.failure(c, policy, input, obs)
		switch failureRoute(code, next) {
		case FailureCorrect:
			problems, _ := obs["invalidArguments"].(Object)
			return Correction(code, c.ToolName, problems)
		case FailureRepair:
			return ManualBlock(code, repair, "OPERATOR")
		}
		if problems, ok := obs["invalidArguments"].(Object); ok && class == FailureCorrect && next["action"] == "BLOCKED" && next["actor"] == "AGENT" {
			// Name the arguments to correct, keeping the rule's ways to recover them.
			corrected := Correction(code, c.ToolName, problems)
			alts, _ := next["alternatives"].([]Object)
			corrected["alternatives"] = append(corrected["alternatives"].([]Object), alts[:min(len(alts), 4)]...)
			return corrected
		}
		return next
	}
	if c.ToolName == "source.analysis.step" && e.AnalysisSuccessor != nil {
		rule := manifest.Rule{Tool: c.ToolName, Args: map[string]string{"analysisId": "@analysisId", "taskId": "@taskId", "commandKey": "#uuid"}}
		args := e.project(rule, obs, Object{"analysisId": input["analysisId"], "taskId": e.AnalysisSuccessor.ID})
		if e.Valid == nil || !e.Valid(c.ToolName, args) {
			return ManualBlock("PLANNED_STEP", "Verifica i riferimenti del prossimo compito nel piano.", "OPERATOR")
		}
		return call("CALL_TOOL", "PLANNED_STEP", c.ToolName, args)
	}
	if next := e.apiResult(c.ToolName, input, obs); next != nil {
		return next
	}
	if c.ToolName == onboardingRead && input["view"] == "LATEST" {
		if next := e.afterDraftRecoveryRead(input, obs); next != nil {
			return next
		}
	}
	if c.ToolName == "source.file.upload.status" || c.ToolName == "source.file.upload" {
		if obs["legacy"] == true {
			return (WaitRef{Read: "source.file.upload", Args: Object{}}).Block("HANDOFF_NOT_ISSUED", "Apri un nuovo selettore per scegliere il file.")
		}
		if obs["state"] == "EXPIRED" || obs["status"] == "EXPIRED" {
			args := Object{"handoffId": get(obs, input, "@handoffId|handoffId")}
			return (WaitRef{Read: "source.file.upload.status", Args: args}).Block("WAIT_DEADLINE_EXPIRED", "Rileggi l’esito registrato.")
		}
		waitUntil, _ := obs["waitUntil"].(string)
		if waitUntil == "" && (obs["handoffId"] != nil || c.ToolName == "source.file.upload.status" || obs["status"] == "AWAITING_FILE_SELECTION") {
			return ManualBlock("HANDOFF_DEADLINE_REQUIRED", "Aggiorna l’owner Onboarding per ottenere la scadenza del selettore.", "OPERATOR")
		}
		if c.ToolName == "source.file.upload.status" && obs["state"] == "PENDING" && obs["pickerUrl"] == nil {
			end, err := time.Parse(time.RFC3339Nano, waitUntil)
			if err == nil && !e.clock().Before(end) {
				return (WaitRef{Read: c.ToolName, Args: input}).Block("WAIT_DEADLINE_EXPIRED", "L’attesa è scaduta.")
			}
			// Voce 108: the person is still choosing. Check again by itself,
			// more and more spaced, until the link expires; never ask to write.
			args := Object{"handoffId": get(obs, input, "@handoffId|handoffId")}
			if err != nil || e.Valid == nil || !e.Valid(c.ToolName, args) {
				return Block("HANDOFF_REFERENCE_REQUIRED", "source.file.upload", "Apri un nuovo selettore per scegliere il file.")
			}
			now := e.clock()
			next := call("POLL", "FILE_SELECTION_PENDING", c.ToolName, args)
			next["pollAfterSeconds"] = int(PickerCheckAt(obs, now, time.Time{}, end).Sub(now).Round(time.Second) / time.Second)
			next["terminalStates"] = []string{"STAGED", "PROFILED", "QUARANTINED", "REJECTED", "ERROR", "EXPIRED"}
			return next
		}
	}
	if obs["replay"] == true {
		tool, _ := obs["readTool"].(string)
		args, _ := obs["readArguments"].(Object)
		pickerReceipt := c.ToolName == "source.file.upload" && tool == "source.file.upload.status"
		if (tool == policy.Read || pickerReceipt) && args != nil && e.Valid(tool, args) {
			if id := input["analysisId"]; id != nil {
				contextual := maps.Clone(args)
				contextual["analysisId"] = id
				if e.Valid(tool, contextual) {
					args = contextual
				}
			}
			return call("CALL_TOOL", "READ_ORIGINAL_RECEIPT", tool, args)
		}
		return ManualBlock("READ_ORIGINAL_RECEIPT", "Verifica la ricevuta del comando originale.", "OPERATOR")
	}
	if batchTool(c.ToolName) {
		if IsReviewBatch(obs) {
			return e.reviewBatch(c.ToolName, input, obs)
		}
		if input["reviewBatchId"] != nil || input["reviewContextRef"] != nil || input["batchAction"] != nil ||
			(obs["reviewBatchId"] != nil && obs["items"] != nil) {
			if c.ToolName == proposalRead && obs["changed"] == false && input["expectedVersion"] != nil {
				return e.batchUnchanged(input, obs)
			}
			return unknownBatch()
		}
	}
	for path, allowed := range policy.Vocabulary {
		if path == "activationProgress.readiness_phase" && obs["allowedActions"] != nil {
			continue
		}
		for _, field := range strings.Split(path, "|") {
			if v := lookup(obs, field); v != nil {
				state, ok := v.(string)
				if !ok || !slices.Contains(allowed, state) {
					return e.blockTarget("OWNER_STATE_UNKNOWN", policy.Read, readReference(policy.Read, obs, input), "Lo stato ricevuto richiede una nuova lettura.", "")
				}
				break
			}
		}
	}
	// Keep the job or request reference when continuing directly from schema.
	if (c.NextPolicy == "profile" || c.NextPolicy == "preview") && obs["columns"] != nil && get(obs, input, "profileId") == nil {
		if id := get(obs, input, "resultRef|@profileId"); id != nil {
			obs = maps.Clone(obs)
			obs["profileId"] = id
		}
	}
	for _, r := range policy.Rules {
		if !matches(r.When, obs, input) {
			continue
		}
		if r.Reason == "SOURCE_UNIT_SELECTION_REQUIRED" {
			return e.unitSelection(input, obs, r)
		}
		switch r.Action {
		case "BLOCKED":
			if c.ToolName == "semantic.discovery.candidates" && r.Reason == "DISCOVERY_NO_CANDIDATES" {
				return e.emptyCandidates(input)
			}
			if r.Reason == "EXECUTION_PROPOSAL_REQUIRED" && lookup(obs, "deferredReaderChecks.0.fieldName") != nil {
				r.Message = "Completa {missingSections} coi quattro pin di semantic.get e usa publicationSetId per semanticPublicationSetRef. L’Onboarding calcola i limiti dal profilo del file. Usa limits solo per restringerli, mai sotto i valori reali. Verifica deferredReaderChecks in preparazione. Per un CSV puoi usare IDENTITY."
			}
			return e.blockedRule(r, obs, input)
		case "DONE":
			msg := "La lettura degli oggetti è completata."
			if r.Outcome != "SUCCEEDED" {
				msg = "Il flusso si è concluso senza pubblicare altri dati."
			}
			if r.Message != "" {
				msg = r.Message
			}
			s := step("DONE", r.Reason, msg)
			s["outcome"] = r.Outcome
			return s
		}
		args := e.project(r, obs, input)
		if c.ToolName == "source.analysis.plan" && r.Reason == "ANALYSIS_NEXT_PAGE" {
			tasks, _ := obs["tasks"].([]any)
			if len(tasks) > AnalysisPlanPageSize {
				// Plan starts at offset zero. Bind the read (or its wait)
				// to the first task outside the public page.
				args["offset"] = AnalysisPlanPageSize
			}
		}
		if r.Tool == "source.analysis.read" && args["analysisId"] == nil && e.AnalysisID != nil {
			for _, pair := range []any{obs["nextAction"], obs["assetRef"], obs, input["assetRef"], input} {
				source, _ := pair.(Object)
				asset, _ := source["assetId"].(string)
				profile, _ := source["profileId"].(string)
				if uuid.Validate(asset) == nil && uuid.Validate(profile) == nil {
					args["analysisId"] = e.AnalysisID(asset, profile)
					break
				}
			}
		}
		if !e.Valid(r.Tool, args) {
			actor := "OPERATOR"
			if r.Action == "WAIT_FOR_HUMAN" {
				actor = "HUMAN_THS"
			}
			return ManualBlock(r.Reason, "Verifica i riferimenti mancanti per il passo indicato.", actor)
		}
		if r.Action == "WAIT_FOR_HUMAN" {
			if e.Issue != nil {
				return e.Issue(r, args, obs)
			}
			return e.blockTarget("WAIT_UNAVAILABLE", r.Tool, args, "Consulta lo stato della decisione.", "HUMAN_THS")
		}
		s := call(r.Action, r.Reason, r.Tool, args)
		if r.Args["work"] == "#discovery" {
			s["userMessage"] = planIntentMessage
		}
		if r.Message != "" {
			s["userMessage"] = r.Message
		}
		if r.Action == "POLL" {
			s["terminalStates"] = r.Terminal
		}
		return s
	}
	return e.blockTarget("OWNER_STATE_UNKNOWN", policy.Read, readReference(policy.Read, obs, input), "Lo stato ricevuto richiede una nuova lettura.", "")
}

// This in-process witness serializes as the public contract string. It binds
// the checked destination and arguments until the final MCP emission boundary.
type checkedOwnerCall struct {
	tool, arguments string
}

func (checkedOwnerCall) MarshalJSON() ([]byte, error) { return json.Marshal(Contract) }

func CheckedOwnerCall(next Object) bool {
	proof, ok := next["contract"].(checkedOwnerCall)
	args, valid := next["arguments"].(Object)
	return ok && valid && next["tool"] == proof.tool && argumentDigest(args) == proof.arguments
}

// ownerCall constructs a direct continuation using the observation that led to it.
func (e Engine) ownerCall(reason, tool string, args, obs Object) Object {
	return e.ownerNext(call("CALL_TOOL", reason, tool, args), tool, obs)
}

func (e Engine) ownerPoll(reason, tool string, args, obs Object, terminal []string) Object {
	next := call("POLL", reason, tool, args)
	if class, _, _ := ClassifyFailure(reason); class == FailureRetry {
		next["pollAfterSeconds"] = int(RetryWait(e.RetryAttempt) / time.Second)
		if !e.RetryDeadline.IsZero() {
			next["deadline"] = e.RetryDeadline.UTC().Format(time.RFC3339Nano)
		}
	}
	next["terminalStates"] = terminal
	return e.ownerNext(next, tool, obs)
}

// ownerNext is the emission boundary for automatic continuations. POLL
// supplies a local floor. A CALL_TOOL needs a wait only for a future bound.
func (e Engine) ownerNext(next Object, read string, obs Object) Object {
	action := next["action"]
	if (action != "POLL" && action != "CALL_TOOL") || next["tool"] == "ouf.wait" {
		return next
	}
	now := e.clock()
	start := e.WaitStarted
	if start.IsZero() || start.After(now) {
		start = now
	}
	pollStart := start
	if !e.batchPollStart.IsZero() {
		pollStart = e.batchPollStart
	}
	var floor time.Time
	if action == "POLL" {
		interval := time.Duration(max(orchestration.PollIntervalSeconds, e.PollIntervalSeconds)) * time.Second
		if !e.batchPollStart.IsZero() && e.WaitMaxSeconds > 0 {
			window := time.Duration(e.WaitMaxSeconds) * time.Second
			if interval >= window {
				// Leave time to read STATUS before the signed window expires.
				interval = window / 2
			}
		}
		floor = pollStart.Add(interval)
		if seconds, ok := next["pollAfterSeconds"].(int); ok {
			explicit := start.Add(time.Duration(seconds) * time.Second)
			if explicit.After(floor) {
				floor = explicit
			}
		}
	}
	reason, _ := next["reasonCode"].(string)
	admission := AdmissionWindowCode(reason) && next["deadline"] != nil
	if admission {
		// For admission the window end is a lower bound, not an expiry.
		floor, _ = time.Parse(time.RFC3339Nano, fmt.Sprint(next["deadline"]))
		delete(next, "deadline")
	}
	args := next["arguments"].(Object)
	tool, _ := next["tool"].(string)
	if successor := e.AnalysisSuccessor; successor != nil && tool == "source.analysis.step" && args["taskId"] == successor.ID {
		obs = Object{"notBefore": successor.NotBefore.UTC().Format(time.RFC3339Nano), "state": successor.State}
	}
	end, deadlineValid := e.machineDeadline(obs)
	if action == "POLL" && !admission {
		floor = LocalCheckAt(now, floor, end)
	}
	ownerReason, _ := obs["ownerDueReason"].(string)
	if e.Observed.Reason != "" {
		ownerReason = e.Observed.Reason
		if e.Observed.Due.After(floor) {
			floor = e.Observed.Due
		}
	}
	if e.SavedObservation != nil {
		saved, err := e.SavedObservation(tool, args)
		if passing, _ := orchestration.StoreFault(err); passing {
			// Our database did not say when. A short pause of ours is always safe.
			saved, err = orchestration.OwnerObservation{Due: now.Add(time.Duration(orchestration.PollIntervalSeconds) * time.Second)}, nil
		}
		if err != nil {
			return ManualBlock("OWNER_CLOCK_UNAVAILABLE", "Verifica il termine registrato per la lettura.", "OPERATOR")
		}
		if saved.Due.After(floor) {
			floor, ownerReason = saved.Due, saved.Reason
		}
	}
	origin := e.Observed.At
	if origin.IsZero() {
		origin = now
	}
	due, valid := orchestration.OwnerDue(obs, origin, floor, "")
	valid = valid && ownerReason != "RETRY_WINDOW_UNAVAILABLE" && e.Observed.Reason != "RETRY_WINDOW_UNAVAILABLE"
	if valid && next["tool"] == "source.analysis.step" {
		// A plan may select one task from a page of independent clocks.
		tasks, _ := obs["tasks"].([]any)
		for _, item := range tasks {
			task := resumablePlanTask(item)
			if task["taskId"] != nil && task["taskId"] == args["taskId"] {
				due, valid = orchestration.OwnerDue(task, now, due, "")
				break
			}
		}
	}
	if !valid {
		return ManualBlock("RETRY_WINDOW_UNAVAILABLE", "Verifica la finestra di ripresa con il proprietario.", "OPERATOR")
	}
	if action == "CALL_TOOL" && !due.After(now) && !PrivateArguments(args) {
		next["contract"] = checkedOwnerCall{tool: tool, arguments: argumentDigest(args)}
		return next
	}
	if due.IsZero() {
		due = now
	}
	if e.waitStartFailed {
		return ManualBlock("WAIT_START_UNAVAILABLE", "Non posso verificare da quando il lavoro è in attesa. Chiedi all’operatore di ripristinare lo storico, poi rileggi lo stato della pratica senza reinviare il comando.", "OPERATOR")
	}
	// The signed batch reason selects the durable STATUS observation in ouf.wait.
	if reason != AnalysisRunning && (ownerReason == "OWNER_TIMEOUT" || ownerReason == "TRANSIENT_OWNER_WAIT") && due.After(now) && !admission {
		next["reasonCode"] = ownerReason
	}
	if next["terminalStates"] == nil {
		next["terminalStates"] = []string{"SUCCEEDED", "FAILED", "CANCELLED"}
	}
	// A new signed observation can outlive a local escalation clock.
	// Separate owner and authority cutoffs below still win.
	localRetry := false
	if class, _, _ := ClassifyFailure(fmt.Sprint(next["reasonCode"])); class == FailureRetry && !admission && (CSVPublicationRead(tool, args) || tool == "source.analysis.read") {
		localRetry = end.IsZero() && deadlineValid
		until := e.RetryDeadline
		if until.IsZero() {
			until = now.Add(24 * time.Hour)
		}
		if !due.Before(until) {
			until = due.Add(24 * time.Hour)
		}
		if e.Summary != nil && e.Summary.Optional {
			localRetry = false
			until = e.Summary.Until
			if !due.Before(until) {
				return CSVSummaryExpired()
			}
		} else if e.Summary != nil && !due.Before(e.Summary.Until) {
			summary := *e.Summary
			summary.Until = until
			e.Summary = &summary
		}
		next["deadline"] = until.UTC().Format(time.RFC3339Nano)
	}
	explicitPoll := action == "POLL" && !admission && next["deadline"] != nil
	if explicitPoll {
		explicit, err := time.Parse(time.RFC3339Nano, fmt.Sprint(next["deadline"]))
		deadlineValid = deadlineValid && err == nil
		if end.IsZero() || explicit.Before(end) {
			end = explicit
		}
	}
	if !deadlineValid {
		return ManualBlock("RETRY_WINDOW_UNAVAILABLE", "Verifica la scadenza del lavoro con l’owner.", "OPERATOR")
	}
	if !end.IsZero() && !admission {
		if !now.Before(end) || ((reason == AnalysisRunning || explicitPoll) && !due.Before(end)) {
			if next["tool"] == read {
				return (WaitRef{Read: read, Args: args}).Block("WAIT_DEADLINE_EXPIRED", "L’attesa è scaduta. Rileggi l’esito registrato su richiesta dell’utente.")
			}
			return ManualBlock("WAIT_DEADLINE_EXPIRED", "L’attesa è scaduta. Verifica l’esito del lavoro con l’operatore.", "OPERATOR")
		}
		next["deadline"] = end.UTC().Format(time.RFC3339Nano)
	}
	attempt := 0
	if class, _, _ := ClassifyFailure(fmt.Sprint(next["reasonCode"])); class == FailureRetry {
		attempt = e.RetryAttempt
	}
	return e.Signer.issuePoll(e.Binding, next, obs, start, due, attempt, pollOptions{summary: e.Summary, localRetry: localRetry})
}

// ResumeLocalRead issues a fresh observation after the caller passes access
// checks again. It cannot renew a mandate, a human choice or an owner deadline.
func (e Engine) ResumeLocalRead(ref WaitRef) Object {
	if !ref.LocalRetry || len(ref.Terminal) == 0 || ref.Decision != "" || ref.InputID != "" ||
		(ref.Read != "source.analysis.read" && !CSVPublicationRead(ref.Read, ref.Args)) ||
		e.Valid == nil || !e.Valid(ref.Read, ref.Args) {
		return nil
	}
	if class, _, _ := ClassifyFailure(ref.Reason); class != FailureRetry {
		return nil
	}
	e.RetryAttempt, e.Summary = ref.Attempt, ref.Summary
	e.RetryDeadline, e.WaitStarted = time.Time{}, time.Time{}
	return e.ownerPoll(ref.Reason, ref.Read, ref.Args, Object{"notBefore": ref.NotBefore}, ref.Terminal)
}

func (e Engine) machineDeadline(obs Object) (time.Time, bool) {
	maximum := e.WaitMaxSeconds
	if maximum == 0 {
		maximum = DefaultWaitMaxSeconds
	}
	var earliest time.Time
	receipt, _ := obs["result"].(Object)
	for _, source := range []Object{obs, receipt} {
		for _, field := range []string{"deadline", "waitUntil", "expiresAt", "decisionDeadline", "budgetDeadline", "activationProgress.budgetExpiresAt", "createdAt", "startedAt"} {
			raw := lookup(source, field)
			if raw == nil {
				continue
			}
			end, err := time.Parse(time.RFC3339Nano, fmt.Sprint(raw))
			if err != nil {
				return time.Time{}, false
			}
			if field == "createdAt" || field == "startedAt" {
				end = end.Add(time.Duration(maximum) * time.Second)
			}
			if earliest.IsZero() || end.Before(earliest) {
				earliest = end
			}
		}
	}
	return earliest, true
}

func (e Engine) clock() time.Time {
	if e.Now != nil {
		return e.Now()
	}
	return time.Now()
}

// Only a single visible source in a complete page can select a run. Preserve
// any source filter the caller supplied.
func Observation(tool string, args, body Object) Object {
	return observationAt(tool, args, body, time.Now())
}

func observationAt(tool string, args, body Object, now time.Time) Object {
	if tool == "ouf.ingestion.status" && body["items"] != nil {
		items, _ := body["items"].([]any)
		if len(items) == 1 && body["partial"] != true {
			row, _ := items[0].(Object)
			source, _ := get(row, nil, "sourceId|source_ref").(string)
			selected, _ := args["sourceId"].(string)
			if source != "" && (selected == "" || source == selected) {
				// A collection-level HTTP or body delay applies to the selected row.
				due, valid := orchestration.OwnerDue(body, now, time.Time{}, "")
				if !valid || !due.IsZero() {
					row = maps.Clone(row)
					row["transportNotBefore"] = due.UTC().Format(time.RFC3339Nano)
					if !valid {
						row["transportNotBefore"] = "invalid"
					}
				}
				return row
			}
		}
		return nil
	}
	return body
}

var reasonPattern = regexp.MustCompile(`^[A-Z][A-Z0-9_]{2,79}$`)

// A status row can describe a run and a schedule. A run recovery takes
// precedence. A terminal schedule has no recovery work, even while the run is active.
func recoveryObservation(obs Object) Object {
	schedule, action := obs["scheduleRecoveryAction"], obs["recoveryAction"]
	if schedule == nil || schedule == "NONE" || schedule == "TERMINAL" || (action != nil && action != "NONE") {
		return obs
	}
	row := maps.Clone(obs)
	row["recoveryAction"] = schedule
	row["decisionDeadline"] = obs["scheduleDecisionDeadline"]
	row["retryAt"] = get(obs, nil, "scheduleRetryAt|retryAt")
	return row
}

func (e Engine) failure(c manifest.Capability, p manifest.Policy, args, obs Object) Object {
	code, _ := get(obs, nil, "reasonCode|code|Code").(string)
	if !reasonPattern.MatchString(code) {
		code = "OWNER_REQUEST_FAILED"
	}
	status := fmt.Sprint(get(obs, nil, "Status|status"))
	if obs["authorizationPhase"] == "OWNER" && (orchestration.OwnerDenial(code) || code == "OWNER_AUTHORIZATION_DENIED") {
		return BatchBlock(code)
	}
	if next := e.semanticDenial(c.ToolName, code, args, obs); next != nil {
		return next
	}
	if next := e.apiFailure(c, code, args, obs); next != nil {
		return next
	}
	if c.ToolName == "source.analysis.plan" {
		switch code {
		case analysis.ErrEpochChanged.Error():
			if id, ok := obs["analysisId"].(string); ok && analysis.ValidateID(id) == nil {
				return e.ReplanNext(id, code)
			}
		case analysis.ErrReformulationTermTooLong.Error():
			message := "Riprova con un termine di 1–3 parole."
			var retry Object
			if args["replanOf"] != nil {
				retry = Object{"replanOf": args["replanOf"], "requestId": args["requestId"], "column": args["column"], "commandKey": uuid.NewString()}
			} else {
				message = "Ripeti il piano con un termine di 1–3 parole in work.arguments.intent per ogni nuova ricerca di una colonna già cercata."
				retry = Object{"assetId": args["assetId"], "profileId": args["profileId"], "expectedRevision": args["expectedRevision"]}
				if args["commandKey"] != nil {
					retry["commandKey"] = uuid.NewString()
				}
			}
			return draftDecision(code, message, []Object{reformulationOption(c.ToolName, retry, code, message)})
		case analysis.ErrReformulationExhausted.Error():
			input := Object{"analysisId": args["replanOf"], "requestId": args["requestId"]}
			if input["analysisId"] == nil {
				input = Object{"analysisId": obs["analysisId"], "requestId": obs["requestId"]}
			}
			return e.discoveryDecisions(input, code, "Hai esaurito i tentativi per questa colonna.", false)
		}
	}
	if id, ok := args["analysisId"].(string); ok && (c.ToolName == "source.analysis.step" || c.ToolName == "source.analysis.read") {
		if code == analysis.ErrEpochChanged.Error() || (obs["authorizationPhase"] == "OWNER" && analysis.PermissionHold(code)) {
			return e.ReplanNext(id, code)
		}
	}
	if c.ToolName == "source.analysis.plan" && code == analysis.ErrPolicyUnchanged.Error() {
		return permissionHold(code, "Attendi la conferma della correzione dei permessi nella THS.")
	}
	if obs["authorizationPhase"] == "OWNER" {
		switch code {
		case "SEM_READ_RECEIPT_INVALID", "SEM_DISCOVERY_RECEIPT_INVALID":
			return ManualBlock(code, "La ricevuta di lettura è invalida. Chiedi all’operatore di verificare la piattaforma.", "OPERATOR")
		case "CAPABILITY_NOT_DECLARED", "SCOPE_MISSING", "ACTOR_NOT_ALLOWED", "EXPLICIT_DENY":
			return PermissionDenied(c.RequiredAuthorization, code)
		}
	}
	if c.ToolName == "semantic.discovery.adopt" && obs["authorizationPhase"] == nil {
		httpStatus, _ := strconv.Atoi(status)
		message := orchestration.AdoptionRefusal(httpStatus, code)
		if obs["recordedRefusal"] == true {
			message = orchestration.RecordedAdoptionRefusal(code)
		}
		if message != "" {
			list := Object{"requestId": args["requestId"], "includeState": true}
			exclude := Object{"commandKey": uuid.NewString()}
			propose := Object{"commandKey": uuid.NewString()}
			if id := args["analysisId"]; id != nil {
				list["analysisId"], exclude["analysisId"], propose["analysisId"] = id, id, id
			}
			options := []Object{
				alternative("semantic.discovery.candidates", list, code, "Consulta gli altri candidati della stessa richiesta."),
				alternative(onboardingCreate, exclude, code, "Nel mapping imposta extractionDecision a EXCLUDE per la colonna e motiva la scelta all’utente. Completa gli altri campi con le evidenze del profilo."),
			}
			if e.CanPropose != nil && e.CanPropose() {
				options = append(options, alternative("semantic.propose", propose, code, "Prepara una proposta semantica per la colonna."))
			}
			return draftDecision(code, message+" Scegli come proseguire per questa colonna.", options)
		}
		if httpStatus != 0 || code == "SEMANTIC_ADOPTION_UNAVAILABLE" {
			read := readReference(p.Read, obs, args)
			if e.Valid(p.Read, read) {
				return call("CALL_TOOL", code, p.Read, read)
			}
		}
	}
	if next := e.reviewBatchFailure(c.ToolName, code, args, obs); next != nil {
		return next
	}
	if next := e.draftFailure(c.ToolName, code, status, args, obs); next != nil {
		return next
	}
	if c.ToolName == "source.file.upload" && code == "HANDOFF_DEADLINE_REQUIRED" {
		return ManualBlock(code, "Aggiorna l’owner Onboarding per ottenere la scadenza del selettore.", "OPERATOR")
	}
	if c.ToolName == "source.file.upload.status" && code == "ONB_HANDOFF_UNKNOWN" {
		return (WaitRef{Read: "source.file.upload", Args: Object{}}).Block(code, "Apri un nuovo selettore per scegliere il file.")
	}
	if AdmissionWindowCode(code) {
		// The admission store refused before dispatch. It knows the exact
		// remaining window even for a command with no owner commandKey.
		delay, err := strconv.Atoi(fmt.Sprint(obs["retryAfterSeconds"]))
		end, _ := obs["windowEndsAt"].(string)
		deadline, dateErr := time.Parse(time.RFC3339Nano, end)
		if obs["retryable"] == true && err == nil && delay > 0 && delay <= 3600 && dateErr == nil && !deadline.IsZero() && e.Valid(c.ToolName, args) {
			s := call("POLL", code, c.ToolName, args)
			s["pollAfterSeconds"], s["deadline"], s["terminalStates"] = delay, end, []string{"ADMITTED", "BLOCKED"}
			return s
		}
		return ManualBlock(code, "Verifica il budget di ammissione e la disponibilità di una finestra di ripresa.", "OPERATOR")
	}
	retryable := obs["retryable"] == true
	switch observedFailureClass(FailureCode(obs), obs) {
	case FailureRetry:
		retryable = true
	case FailureFinal:
		retryable = false
	default:
		if obs["retryable"] == nil {
			retryable = status == "503" || status == "429"
			if c.ToolName == "source.onboarding.read" ||
				args["canonicalType"] != nil && (c.ToolName == "urban.object.search" || c.ToolName == "urban.object.related_search") ||
				manifest.CodelistEnabled() && (PrivateArguments(args) || c.ToolName == "semantic.proposal.read" && args["commandKey"] != nil) {
				httpStatus, _ := strconv.Atoi(status)
				retryable = orchestration.ExchangeTransient(httpStatus, nil)
			}
		}
	}
	safe := c.OperationClass == "READ" || c.OperationClass == "SEARCH" || (args["commandKey"] != nil && args["commandKey"] != "")
	flags := Object{}
	maps.Copy(flags, obs)
	flags["code"], flags["tool"], flags["retryable"], flags["safeToRepeat"] = code, c.ToolName, retryable, safe
	if c.ToolName == "authorization.permissions.propose" {
		if id := obs["proposalId"]; id != nil {
			read := Object{"proposalId": id}
			if e.Valid(p.Read, read) {
				if state, _ := obs["state"].(string); state != "" {
					return e.evaluate(c, p, args, obs, false)
				}
				return call("CALL_TOOL", code, p.Read, read)
			}
		}
		flags["applicationRejection"] = obs["applicationRejection"] == true || status == "400" || status == "422" || code == "ONB_BAD_REQUEST" || code == "AUTH_ROLE_CAPABILITY_INVALID" || code == "AUTH_GRANT_CONSTRAINTS_INAPPLICABLE"
	}
	for _, r := range e.Errors {
		if !matches(r.When, flags, args) {
			continue
		}
		target := r.Tool
		switch target {
		case "$read":
			target = p.Read
		case "$self":
			target = c.ToolName
		}
		if r.Action == "BLOCKED" {
			if target == "source.file.upload" && analysis.OwnerUnitError(code) != nil {
				if c.ToolName == target {
					return ManualBlock(code, r.Message, "AGENT")
				}
				return Block(code, target, r.Message)
			}
			if c.ToolName == "authorization.permissions.propose" && target == "authorization.proposal.read" {
				return ManualBlock(code, "Verifica nella THS l’esito della proposta prima di inviare altri comandi.", "HUMAN_THS")
			}
			if code == "NO_APPLICABLE_GRANT" && target == "authorization.permissions.propose" {
				capability := c.RequiredAuthorization
				if required, ok := obs["requiredCapability"].(string); ok && (obs["authorizationPhase"] == "MCP_PRE_ADMISSION" || obs["authorizationPhase"] == "OWNER") {
					capability = required
				}
				if c.ToolName == "authorization.permissions.read" {
					return ManualBlock(code, "Manca il permesso per "+capability+". Chiedi a un responsabile autorizzato di preparare la modifica con authorization.permissions.propose.", "HUMAN_THS")
				}
				return PermissionDenied(capability, code)
			}
			r.Tool, r.Reason = target, code
			return e.blockedRule(r, obs, args)
		}
		projected := e.project(r, obs, args)
		if r.Action == "POLL" {
			projected = args
		}
		if !e.Valid(target, projected) {
			if code == "INVALID_TOOL_ARGUMENTS" {
				continue
			}
			return ManualBlock(code, "Verifica i riferimenti necessari per proseguire.", "OPERATOR")
		}
		s := call(r.Action, code, target, projected)
		if code == "ONB_UNIT_REJECTED" {
			rejection, _ := lookup(obs, "rejection.code").(string)
			if message := UnitRejectionMessage(rejection); message != "" {
				s["userMessage"] = message
			}
		}
		if r.Action == "POLL" {
			if previous := projected["pollDeadline"]; target == "ouf.ingestion.status" && previous != nil {
				// A transient response may omit the deadline for the current poll.
				if obs["deadline"] == nil {
					obs = maps.Clone(obs)
					obs["deadline"] = previous
				}
				return e.apiPoll(code, target, maps.Clone(projected), obs, previous, r.Terminal...)
			}
			s["terminalStates"] = r.Terminal
			if r.When["retryable"] == "true" {
				// The rule has already established a safe, transient read. A raw
				// upstream code may not itself be a classified retry reason.
				if _, _, known := ClassifyFailure(code); !known && CSVPublicationRead(target, projected) {
					s["reasonCode"] = "TRANSIENT_OWNER_WAIT"
				}
				// Waits grow with each retry of the same step (D-155).
				s["pollAfterSeconds"] = int(RetryWait(e.RetryAttempt) / time.Second)
			}
		}
		return s
	}
	return e.blockTarget(code, p.Read, readReference(p.Read, obs, args), "Verifica il motivo del rifiuto.", "")
}

func AdmissionWindowCode(code string) bool {
	return code == "TOOL_SELECTION_STALL" || strings.HasSuffix(code, "_WINDOW_BUDGET_EXHAUSTED")
}

// CSVHeldTold is the positive count included in a verified UDP row receipt.
func CSVHeldTold(owner Object) int64 {
	n, ok := ownerInt(owner["heldRows"])
	if !ok || n <= 0 {
		return 0
	}
	return n
}
