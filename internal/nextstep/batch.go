package nextstep

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

const (
	BatchUnavailable            = "ANALYSIS_BATCH_NOT_AVAILABLE"
	BatchResultLimit            = "ANALYSIS_BATCH_RESULT_LIMIT"
	AnalysisRunning             = "ANALYSIS_RUNNING"
	ReviewBatchCollecting       = "SEMANTIC_REVIEW_BATCH_COLLECTING"
	ReviewBatchEmpty            = "SEMANTIC_REVIEW_BATCH_EMPTY"
	ReviewSingleRequired        = "SEMANTIC_REVIEW_SINGLE_REQUIRED"
	ReviewBatchItemsNotReady    = "SEMANTIC_REVIEW_BATCH_ITEMS_NOT_READY"
	ReviewBatch                 = "SEMANTIC_REVIEW_BATCH"
	ReviewBatchChangesRequested = "SEMANTIC_REVIEW_BATCH_CHANGES_REQUESTED"
	ReviewBatchExpired          = "SEMANTIC_REVIEW_BATCH_EXPIRED"
	ReviewBatchPublished        = "SEMANTIC_REVIEW_BATCH_PUBLISHED"
)

const ownerPermissionMessage = "Il servizio ha negato l’accesso. Chiedi all’amministratore dei permessi di verificare la tua autorizzazione. Puoi riprendere solo quando sarà di nuovo valida."

func BatchBlock(code string) Object {
	if orchestration.OwnerDenial(code) || code == "OWNER_AUTHORIZATION_DENIED" {
		return ManualBlock(code, ownerPermissionMessage, "HUMAN_THS")
	}
	message := "L’analisi non può proseguire. L’operatore può verificare la disponibilità del servizio."
	switch code {
	case "SERVICE_CREDENTIAL_REJECTED":
		message = "La credenziale del servizio è stata rifiutata. L’operatore può verificare il client e gli scope configurati."
	case "ANALYSIS_CAPABILITY_INACTIVE":
		message = "L’operazione richiesta non è attiva. L’operatore può verificarne la disponibilità."
	case "CSV_REQUEST_SHAPE_REJECTED":
		message = "Il servizio ha rifiutato il formato della richiesta. L’operatore può controllare il collegamento tra i servizi."
	case "CSV_VOCABULARY_UNVERIFIED":
		if manifest.CodelistEnabled() {
			message = CSVCorrection(code)
			break
		}
		message = "Il vocabolario non è ancora verificato. Posso mantenere il valore originale della colonna."
	case BatchUnavailable:
		message = "Questa operazione non è disponibile. L’operatore può verificare il servizio."
	case BatchResultLimit:
		message = "La risposta supera il limite previsto. L’operatore può verificare le dimensioni della pagina."
	}
	if !manifest.RowModelV2Enabled() {
		message = "Verifica le condizioni per proseguire l’analisi a lotti."
		switch code {
		case BatchUnavailable:
			message = "Questa operazione dell’analisi a lotti non è ancora disponibile."
		case BatchResultLimit:
			message = "La risposta dell’analisi a lotti supera il limite configurato."
		}
	}
	return ManualBlock(code, message, "OPERATOR")
}

func (e Engine) batchFailure(obs Object) Object {
	code, _ := get(obs, nil, "reasonCode|code|Code").(string)
	if !reasonPattern.MatchString(code) {
		code = "OWNER_REQUEST_FAILED"
	}
	if code == "NO_APPLICABLE_GRANT" {
		capability, _ := obs["requiredCapability"].(string)
		return PermissionDenied(capability, code)
	}
	if orchestration.OwnerDenial(code) {
		return BatchBlock(code)
	}
	if analysis.PermissionHold(code) || code == analysis.ErrEpochChanged.Error() {
		return ManualBlock(code, "Verifica l’autorità corrente nella THS.", "HUMAN_THS")
	}
	return BatchBlock(code)
}

func IsBatchStatusPoll(reason string) bool {
	switch reason {
	case AnalysisRunning, orchestration.StoreUnavailable, "SEM_DISCOVERY_RATE_LIMITED", "SEM_CANDIDATES_RATE_LIMITED", "SEM_BATCH_RATE_LIMITED":
		return true
	}
	return false
}

// WithAnalysisStart shares the original wait across plan replays and reads by ID.
// Explicit STATUS requests leave the conversation clock unset.
func (e Engine) WithAnalysisStart(id string, createdAt time.Time) Engine {
	now := e.clock()
	if createdAt.IsZero() || createdAt.After(now) {
		return e.firstSeen(now, "source.analysis.plan", Object{"analysisId": id})
	}
	e.WaitStarted = createdAt
	return e
}

func (e Engine) BatchStatusNext(id, reason string, createdAt time.Time, observationDue ...time.Time) Object {
	const read = "source.analysis.read"
	if reason == orchestration.DiscoveryFrameWait {
		reason = AnalysisRunning
	}
	args := Object{"analysisId": id}
	switch reason {
	case "ANALYSIS_CONTINUE", analysis.ErrBatchOfferInProgress.Error():
		args["view"] = "BATCH"
	case "ANALYSIS_SUMMARY":
		args["view"] = "SUMMARY"
	case AnalysisRunning, orchestration.StoreUnavailable, "SEM_DISCOVERY_RATE_LIMITED", "SEM_CANDIDATES_RATE_LIMITED", "SEM_BATCH_RATE_LIMITED":
		args["view"] = "STATUS"
		if e.Valid == nil || !e.Valid(read, args) {
			return BatchBlock(BatchUnavailable)
		}
		maximum := e.WaitMaxSeconds
		if maximum == 0 {
			maximum = DefaultWaitMaxSeconds
		}
		window := time.Duration(maximum) * time.Second
		now := e.clock()
		if !e.WaitStarted.IsZero() {
			createdAt = e.WaitStarted
		}
		start := now
		if !createdAt.IsZero() && !createdAt.After(now) {
			// All readers of this running analysis share a finite issuance window.
			// A new authorized STATUS read can issue the next window after expiry.
			start = createdAt.Add(now.Sub(createdAt) / window * window)
		}
		e.batchPollStart = start
		deadline := start.Add(window)
		obs := Object{"deadline": deadline.UTC().Format(time.RFC3339Nano)}
		if len(observationDue) > 0 && observationDue[0].After(now) {
			if !observationDue[0].Before(deadline) {
				obs["deadline"] = observationDue[0].Add(window).UTC().Format(time.RFC3339Nano)
			}
			obs["notBefore"] = observationDue[0].UTC().Format(time.RFC3339Nano)
		}
		return e.ownerPoll(reason, read, args, obs,
			[]string{"READY_FOR_DECISION", "COMPLETE", "PARTIAL", "BLOCKED"})
	default:
		next := e.batchFailure(Object{"code": reason})
		if e.Valid != nil && e.Valid(read, args) {
			msg := "Rileggi lo stato corrente."
			reread := Block(reason, read, msg)["alternatives"].([]Object)
			reread[0]["arguments"] = args
			next["alternatives"] = append(next["alternatives"].([]Object), reread...)
		}
		return next
	}
	if e.Valid != nil && e.Valid(read, args) {
		return e.ownerCall(reason, read, args, nil)
	}
	return BatchBlock(BatchUnavailable)
}

func (e Engine) BatchDecisionNext(id, batchID string, revision int64, ordinal int, cursor string, codes ...string) Object {
	const read = "source.analysis.read"
	reason := analysis.DiscoveryDecisionRequired
	if len(codes) > 0 && reasonPattern.MatchString(codes[0]) {
		reason = codes[0]
	}
	next := Block(reason, "", "Valuta le colonne offerte e scegli tra le azioni ammesse per ciascuna voce.")
	options := make([]Object, 0, 3)
	if e.CommandKey != nil {
		const decide = "source.analysis.decide"
		args := Object{"analysisId": id, "batchId": batchID, "expectedRevision": revision}
		args["commandKey"] = e.CommandKey(decide, args, nil, nil)
		options = append(options, alternative(decide, args, reason, "Indica le azioni scelte per gli ordinali del lotto."))
	}
	if cursor != "" {
		args := Object{"analysisId": id, "view": "CANDIDATES", "batchId": batchID, "ordinal": ordinal, "cursor": cursor}
		options = append(options, alternative(read, args, "ANALYSIS_NEXT_PAGE", "Leggi altri dati della colonna."))
	}
	options = append(options, alternative(read, Object{"analysisId": id, "view": "BATCH"}, reason, "Rileggi il lotto corrente."))
	next["alternatives"] = options
	return next
}

// A preparation answered while the practice was held produced no card. After
// each release the command needs another key, or the ledger would repeat that
// answer without asking the owner.
func (e Engine) CSVReview(id string, p analysis.CSVPin, version int64, releases int) Object {
	const tool = "source.onboarding.review.prepare"
	raw, _ := json.Marshal(p.Unit)
	var ref Object
	_ = json.Unmarshal(raw, &ref)
	args := Object{"sourceId": p.SourceID, "onboardingVersionId": p.PracticeRef, "analysisId": id, "unitProfileRef": ref, "expectedVersion": version}
	if e.CommandKey != nil {
		var held Object
		if releases > 0 {
			held = Object{"commandKey": fmt.Sprintf("release:%d", releases)}
		}
		args["commandKey"] = e.CommandKey(tool, args, nil, held)
	}
	if e.Valid != nil && e.Valid(tool, args) {
		return e.ownerCall("ROW_MODEL_VERIFIED", tool, args, nil)
	}
	return BatchBlock(BatchUnavailable)
}

func (e Engine) PracticeProposalPage(id string, offset int) Object {
	return e.ownerCall("ANALYSIS_NEXT_PAGE", "semantic.proposal.read", Object{"analysisId": id, "proposalOffset": offset}, nil)
}

func (e Engine) BatchPageNext(args Object, expired bool) Object {
	const read = "source.analysis.read"
	reason := "ANALYSIS_NEXT_PAGE"
	if expired {
		reason = "ANALYSIS_CURSOR_EXPIRED"
	}
	if e.Valid != nil && e.Valid(read, args) {
		next := e.ownerCall(reason, read, args, nil)
		if manifest.RowModelV2Enabled() && next["action"] == "CALL_TOOL" {
			switch args["view"] {
			case "TABLE_DRAFT":
				next["userMessage"] = "Controllo le scelte per le colonne della tabella."
			case "ROW_MODEL":
				next["userMessage"] = "Controllo lo stato della proposta per il file scelto."
			}
		}
		return next
	}
	return BatchBlock(BatchUnavailable)
}

// A preflight failure has no command receipt. Reopen the current draft
// after the owner window without issuing a mutation on the user's behalf.
func (e Engine) TableReadWait(id string, d orchestration.Decision) Object {
	if d.Action() != orchestration.Wait {
		return BatchBlock(BatchUnavailable)
	}
	e.Observed = d.Observation()
	return e.batchCall(d.Reason(), "source.analysis.read", Object{"analysisId": id, "view": "STATUS"}, Object{"notBefore": d.Due().UTC().Format(time.RFC3339Nano)})
}

func (e Engine) TableAttemptWait(d orchestration.Decision, args Object, adopt bool) Object {
	if d.Action() != orchestration.Wait {
		return BatchBlock(BatchUnavailable)
	}
	tool := "semantic.discovery.assess"
	if adopt {
		tool = "semantic.discovery.adopt"
	}
	e.Observed = d.Observation()
	return e.batchCall(d.Reason(), tool, args, Object{"notBefore": d.Due().UTC().Format(time.RFC3339Nano)})
}

func (e Engine) TableAssessNext(args Object) Object {
	const reason = analysis.TableAssessBindingStale
	const tool = "semantic.discovery.assess"
	if e.Valid != nil && e.Valid(tool, args) {
		return e.ownerCall(reason, tool, args, nil)
	}
	return BatchBlock(reason)
}

// Recovery only chains reads. A stop is always a human decision.
func (e Engine) MinePage(args Object) Object {
	if e.Valid == nil || !e.Valid("source.analysis.read", args) {
		return BatchBlock(BatchUnavailable)
	}
	n := e.ownerCall("ANALYSIS_NEXT_PAGE", "source.analysis.read", args, nil)
	n["userMessage"] = "Controllo le tue analisi attive."
	return n
}

func BatchAnalysisDone() Object {
	next := step("DONE", "ANALYSIS_COMPLETE", "Ogni colonna ha un esito verificato.")
	next["outcome"] = "SUCCEEDED"
	return next
}

// BatchMappingNext uses only receipt identifiers. Selection and application
// still run through the existing revision-bound batch offer and decision.
func (e Engine) BatchMappingNext(id string, items []json.RawMessage, pageCursor func(first, last int) string) Object {
	const read, reason = "source.analysis.read", "MAPPING_DECISION_REQUIRED"
	args := Object{"analysisId": id, "view": "BATCH"}
	if e.Valid == nil || !e.Valid(read, args) {
		return BatchBlock(BatchUnavailable)
	}
	type column struct {
		ordinal int
		pair    string
	}
	var columns []column
	for _, raw := range items[:min(len(items), analysis.BatchMaxItems)] {
		var row struct {
			Ordinal    int
			RequestID  string
			State      string
			Candidates []analysis.BatchCandidate
		}
		if json.Unmarshal(raw, &row) != nil || !analysis.CanonicalUUID(row.RequestID) ||
			(row.State != "CANDIDATES_READY" && row.State != "NO_CANDIDATES") {
			continue
		}
		entry := column{ordinal: row.Ordinal}
		if len(row.Candidates) > 0 && analysis.CanonicalUUID(row.Candidates[0].ID) {
			entry.pair = fmt.Sprintf("%d: %s/%s", row.Ordinal, row.RequestID, row.Candidates[0].ID)
		}
		columns = append(columns, entry)
	}
	options := make([]manualOption, 0, 2)
	for start := 0; start < len(columns); start += 4 {
		group := columns[start:min(start+4, len(columns))]
		first, last := group[0].ordinal, group[len(group)-1].ordinal
		target := Object{"analysisId": id, "view": "BATCH", "cursor": pageCursor(first, last)}
		if !e.Valid(read, target) {
			return BatchBlock(BatchUnavailable)
		}
		message := fmt.Sprintf("Colonne %d–%d.", first, last)
		var pairs []string
		for _, col := range group {
			if col.pair != "" {
				pairs = append(pairs, col.pair)
			}
		}
		if len(pairs) > 0 {
			message += " Ordinale e coppia requestId/candidateId: " + strings.Join(pairs, ", ")
		}
		options = append(options, manualOption{tool: read, reason: reason, args: target, message: message})
	}
	if len(options) == 0 {
		options = append(options, manualOption{tool: read, reason: reason, args: args, message: "Apri le decisioni sulle colonne dell’analisi."})
	}
	return Block(reason, "", "Confronta le evidenze e scegli come proseguire per ogni colonna.", options...)
}

func (e Engine) BatchDecisionReadNext(id, reason string) Object {
	const read = "source.analysis.read"
	args := Object{"analysisId": id}
	if e.Valid != nil && e.Valid(read, args) {
		return e.ownerCall(reason, read, args, nil)
	}
	return BatchBlock(reason)
}

// BatchNext projects the continuation for a batch analysis result.
func (e Engine) BatchNext(tool string, input, obs Object, failed bool) Object {
	if tool == reviewRead || tool == reviewCommand {
		if !failed {
			e = e.commandWait(tool, input, obs)
		}
		return e.BatchReviewNext(tool, input, obs, failed)
	}
	if failed {
		// Batch reads bypass evaluate. Keep the same signed read and retry
		// count here too. Never construct a replay of a failed command.
		code, _ := get(obs, nil, "reasonCode|code|Code").(string)
		if tool == analysis.TableAssess && code == analysis.ErrInvalid.Error() {
			return AssessmentCorrection("target.path")
		}
		if tool == "source.analysis.read" && observedFailureClass(code, obs) == FailureRetry && e.Valid != nil && e.Valid(tool, input) {
			if e.RetryDeadline.IsZero() {
				e.RetryDeadline = e.clock().Add(24 * time.Hour)
			}
			return e.ownerPoll(code, tool, input, obs, []string{"SUCCEEDED", "FAILED", "CANCELLED"})
		}
		return e.batchFailure(obs)
	}
	if tool != "source.file.preview" {
		return BatchBlock(BatchUnavailable)
	}
	const plan = "source.analysis.plan"
	rule := manifest.Rule{Tool: plan, Args: map[string]string{
		"assetId": "assetId", "profileId": "profileId", "schemaHash": "schemaHash",
		"mode": "=" + analysis.BatchMode, "commandKey": "#uuid",
	}}
	args := e.project(rule, obs, input)
	if hash, ok := args["schemaHash"].(string); ok {
		args["schemaHash"] = strings.TrimPrefix(hash, "sha256:")
	}
	if e.Valid == nil || !e.Valid(plan, args) {
		return BatchBlock("ANALYSIS_PROFILE_CHANGED")
	}
	// The preview is complete for this projection. Its transport clock does
	// not delay a local plan command.
	e.Observed = orchestration.OwnerObservation{}
	return e.ownerCall("PLAN_COLUMN_DISCOVERY", plan, args, nil)
}
