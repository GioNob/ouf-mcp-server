package kernel

import (
	"context"
	"encoding/json"
	"maps"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/jsonschema-go/jsonschema"
)

// The same tools also return non-CSV results with different version types.
func csvOutputBranches() []*jsonschema.Schema {
	return []*jsonschema.Schema{
		{Not: &jsonschema.Schema{Type: "object", Required: []string{"terminal"}}},
		{Type: "object", Required: []string{"terminal"}, Properties: csvControls()},
	}
}

// Advertise the public control fields without changing the owner manifest.
func csvControls() map[string]*jsonschema.Schema {
	return map[string]*jsonschema.Schema{
		"sourceId":            {Type: "string"},
		"onboardingVersionId": {Type: "string", Format: "uuid"},
		"revision":            {Type: "integer", Description: "Revisione della proposta. La bozza iniziale ha revisione zero."},
		"version":             {Type: "integer", Description: "Versione della pratica."},
		"state":               {Type: "string"},
		"challengeStatus":     {Type: "string", Description: "Stato della conferma della proposta."},
		"profileHash":         {Type: "string", Description: "Impronta del profilo del file."},
		"basisHash":           {Type: "string", Description: "Impronta della proposta registrata."},
		"receiptRef":          {Type: "string", Format: "uuid", Description: "Ricevuta della verifica della proposta."},
		"next":                {Type: "object", Description: "Passo da seguire adesso."},
		"practiceRef":         {Type: "string", Format: "uuid", Description: "Pratica da riprendere, uguale a onboardingVersionId."},
		"terminal":            {Type: "boolean", Description: "Solo true chiude la pratica, anche se i dati sono già visibili."},
		"resume": {Type: "object", Description: "Lettura della stessa pratica dopo l’intervento indicato da next.", Required: []string{"tool", "arguments"}, Properties: map[string]*jsonschema.Schema{
			"tool":      {Type: "string", Enum: []any{"source.onboarding.read"}},
			"arguments": {Type: "object", Required: []string{"sourceId", "onboardingVersionId"}, Properties: map[string]*jsonschema.Schema{"sourceId": {Type: "string"}, "onboardingVersionId": {Type: "string", Format: "uuid"}}},
		}},
		"anomalyReviewPending": {Type: "boolean", Description: "La persona deve ancora decidere sulle anomalie dei dati pubblicati."},
		"outcomeReceiptRef":    {Type: "string", Format: "uuid", Description: "Ricevuta del lotto pubblicato."},
	}
}

// Only the analysis that sent the proposal can observe this card. Sign its
// ROW_MODEL selector so each wait rechecks the caller and the current mandate.
func (s *workflowServer) csvReviewRead(ctx context.Context, practice, source string) (nextstep.Object, error) {
	i, _ := ctx.Value(identityKey{}).(requestIdentity)
	if s.analysisService == nil || i.ActorType != "HUMAN" || i.Delegation == "" || !s.available(ctx, "source.analysis.read") {
		return nil, nil
	}
	store, ok := s.analysisService.Admission.(interface {
		CSVAnalysis(context.Context, analysis.Scope, string, string) (string, error)
	})
	if !ok {
		return nil, nil
	}
	id, err := store.CSVAnalysis(ctx, analysis.IdentityScope(i.Identity), practice, source)
	read := nextstep.Object{"analysisId": id, "view": "ROW_MODEL"}
	if err != nil || !s.valid("source.analysis.read", read) {
		return nil, err
	}
	return read, nil
}

// The owner asks the agent for a proposal, but only the analysis can compile
// one. Its row model holds the notes of the person and the next choice.
func (s *workflowServer) csvProposalNext(ctx context.Context, engine nextstep.Engine, obs, next nextstep.Object) nextstep.Object {
	code, _ := next["reasonCode"].(string)
	if next["action"] != "BLOCKED" || next["actor"] != "AGENT" || obs["terminal"] != false || s.analysisService == nil {
		return next
	}
	if code != "CSV_PROPOSAL_REQUIRED" {
		if obs["workflowState"] != "DRAFT" || obs["reasonCode"] != "CSV_REQUIREMENTS_REMAIN" || (obs["state"] != "STALE" && obs["state"] != "BLOCKED") ||
			!(analysis.CSVCorrectable(code) || code == analysis.CSVNodeKeyRepeated || code == analysis.TableAssessBindingStale || code == "CSV_REVISION_REQUIRED" || code == "CSV_REVIEW_TERMS_BLOCKED") {
			return next
		}
	} else if obs["workflowState"] != "DRAFT" && obs["workflowState"] != "CHANGES_REQUESTED" {
		return next
	}
	i, _ := ctx.Value(identityKey{}).(requestIdentity)
	store, _ := s.analysisService.Admission.(analysis.Store)
	practice, _ := obs["onboardingVersionId"].(string)
	source, _ := obs["sourceId"].(string)
	profile, _ := obs["profileHash"].(string)
	id, model, err := analysis.Coordinator{Service: s.analysisService, Store: store, Manifest: s.manifest}.CSVPracticeAnalysis(ctx, i.Identity, practice, source, profile)
	if err != nil || id == "" {
		if passing, _ := orchestration.StoreFault(err); passing {
			return engine.CSVPracticeRetry(source, practice)
		}
		return nextstep.ManualBlock(code, "Riprendi l’analisi del file per controllare le colonne e preparare la proposta.", "AGENT")
	}
	if !model {
		return engine.BatchPageNext(nextstep.Object{"analysisId": id, "view": "STATUS"}, false)
	}
	return engine.CSVProposal(id)
}

func declaredCSV(engine nextstep.Engine, args, obs nextstep.Object) (nextstep.Object, nextstep.Object, bool) {
	obs = maps.Clone(obs)
	raw, _ := json.Marshal(obs)
	c, valid := orchestration.ReadCSVContinuation(raw)
	if !valid || c == nil || args["sourceId"] != nil && args["sourceId"] != c.SourceID || args["onboardingVersionId"] != nil && args["onboardingVersionId"] != c.PracticeRef ||
		obs["lockVersion"] != nil && obs["version"] != obs["lockVersion"] || obs["verifiedReceiptRef"] != nil && obs["verifiedReceiptRef"] != c.ReceiptRef ||
		c.State == "VISIBLE" && !analysis.CSVPublication(obs["publicationRef"], obs["canonicalType"]) {
		return nextstep.ManualBlock("OWNER_STATE_UNKNOWN", "Rileggi la pratica per verificare la revisione e la scheda.", "AGENT"), nextstep.Object{}, true
	}
	for _, k := range []string{"rowOutcome", "loadOutcome", "failedRules"} {
		if value, ok := obs[k]; ok {
			raw, _ := json.Marshal(value)
			var public any
			if json.Unmarshal(orchestration.CSVOutcomeFields(k, raw), &public) == nil && validPublicOutcome(k, public) {
				obs[k] = public
			} else {
				delete(obs, k)
			}
		}
	}
	if c.ReviewURL != "" {
		obs["reviewUrl"] = c.ReviewURL
	}
	next := engine.CSVDeclared(args, obs, c)
	if stamp, ok := obs["expiresAt"].(string); ok {
		if _, err := time.Parse(time.RFC3339Nano, stamp); err != nil {
			delete(obs, "expiresAt")
		}
	} else {
		delete(obs, "expiresAt")
	}
	if c.State != "VISIBLE" {
		delete(obs, "publicationRef")
		delete(obs, "canonicalType")
	}
	for _, key := range []string{"challengeRenewable", "challengeExpired", "humanReviewPending"} {
		if _, ok := obs[key].(bool); !ok {
			delete(obs, key)
		}
	}
	if status, ok := obs["status"].(string); !ok || (status != "UNKNOWN" && status != "PENDING" && status != "SUCCEEDED" && status != "REJECTED") {
		delete(obs, "status")
	}
	if code, _ := obs["code"].(string); code != c.Next.Reason {
		delete(obs, "code")
	}
	// Rebuild both text and structured results from the same public fields.
	out := nextstep.Object{}
	for _, key := range []string{"state", "workflowState", "status", "code", "reasonCode", "allowedActions", "version", "lockVersion", "revision", "practiceRef", "onboardingVersionId", "sourceId", "basisHash", "profileHash", "receiptRef", "verifiedReceiptRef", "outcomeReceiptRef", "challengeStatus", "challengeExpired", "challengeRenewable", "challengeId", "expiresAt", "humanReviewPending", "changesRequested", "anomalyReviewPending", "terminal", "resume", "rowOutcome", "failedRules", "loadOutcome", "publicationRef", "canonicalType", "meaningReview"} {
		if v, ok := obs[key]; ok {
			out[key] = v
		}
	}
	if next["action"] == "WAIT_FOR_HUMAN" {
		out["reviewUrl"] = obs["reviewUrl"]
	}
	restrictHistory(out, "observation")
	return next, out, true
}
