package kernel

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/displaytime"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func recoveryInput(name string, args nextstep.Object) bool {
	return name == "source.analysis.read" && args["view"] == "MINE" || name == "source.analysis.decide" && args["stopConfirmed"] != nil
}

// Keep stored manifest checksums stable, as for the other chat-only forms.
func recoverySchema(tool *mcp.Tool) {
	read := tool.Name == "source.analysis.read"
	if !read && tool.Name != "source.analysis.decide" {
		return
	}
	schema := tool.InputSchema.(*jsonschema.Schema)
	closed := &jsonschema.Schema{Not: &jsonschema.Schema{}}
	idSchema := *schema.Properties["analysisId"]
	props := map[string]*jsonschema.Schema{"analysisId": &idSchema}
	form := &jsonschema.Schema{Type: "object", AdditionalProperties: closed, Properties: props}
	if read {
		props["view"] = &jsonschema.Schema{Const: new(any("MINE"))}
		afterSchema := idSchema
		props["afterAnalysisId"] = &afterSchema
		form.Required = []string{"view"}
		tool.Description += " Per fermare una propria analisi anche da una nuova chat usa view MINE senza identificatori. Segui nextAfterAnalysisId con afterAnalysisId. Mostra nomi, date e avanzamento come dati. Chiedi quale se più di una. Rileggi MINE con analysisId scelto e lo stesso afterAnalysisId della pagina e chiedi conferma esplicita prima di fermare."
	} else {
		props["stopConfirmed"] = &jsonschema.Schema{Const: new(any(true))}
		props["confirmUntil"] = &jsonschema.Schema{Type: "integer", Minimum: new(1.0), Maximum: new(9007199254740991.0)}
		keySchema := *schema.Properties["commandKey"]
		props["commandKey"] = &keySchema
		form.Required = []string{"analysisId", "stopConfirmed", "confirmUntil", "commandKey"}
		tool.Description += " Usa stopConfirmed=true con i parametri della singola analisi scelta in MINE solo dopo la conferma esplicita della persona. Non confermare automaticamente."
	}
	original := *schema
	original.Defs = nil
	*schema = jsonschema.Schema{Type: "object", Defs: schema.Defs, AnyOf: []*jsonschema.Schema{&original, form}}
	if output, ok := tool.OutputSchema.(*jsonschema.Schema); ok {
		defs := output.Defs
		output.Defs = nil
		recovery := &jsonschema.Schema{Type: "object", Required: []string{"outcome", "next"}, Properties: map[string]*jsonschema.Schema{
			"outcome":             {Type: "string"},
			"next":                {Type: "object"},
			"items":               {Type: "array", MaxItems: new(5), Items: &jsonschema.Schema{Type: "object", Required: []string{"analysisId", "name", "startedAt", "progress"}}},
			"confirmation":        {Type: "object", Required: []string{"analysisId", "confirmUntil", "commandKey"}},
			"nextAfterAnalysisId": {Type: "string"},
		}}
		tool.OutputSchema = &jsonschema.Schema{Type: "object", Defs: defs, AnyOf: []*jsonschema.Schema{output, recovery}}
	}
}

const stopRemains = " I dati già pubblicati restano disponibili. Le righe ferme restano ferme. Un caricamento già affidato alla fonte va verificato nella pratica."

var recoveryMessages = map[string]string{
	"AUTH_REQUIRED":   "Accedi di nuovo per vedere e fermare le tue analisi. Per intervenire come operatore usa la pagina dei recuperi.",
	"UNAVAILABLE":     "Non riesco a verificare le tue analisi. Riapri l’elenco prima di procedere.",
	"UNVERIFIED":      "Non posso confermare se l’analisi si è fermata. Verifica di nuovo lo stato prima di decidere.",
	"SYNC_PENDING":    "Il mandato non è più attivo. Devo ancora verificare lo stato del lavoro.",
	"FINISHED":        "L’analisi è già conclusa o il mandato è scaduto. Non serve fermarla.",
	"REVOKED":         "Ho revocato l’autorizzazione. L’analisi si ferma." + stopRemains,
	"ALREADY_REVOKED": "L’autorizzazione risulta già revocata." + stopRemains,
	"EMPTY":           "Non risultano tue analisi attive.",
	"END":             "Fine dell'elenco. Quale delle analisi già mostrate vuoi fermare?",
	"LIST":            "Quale delle tue analisi vuoi fermare?",
	"MORE":            "Ci sono altre analisi da verificare. Continua l’elenco prima di chiedere quale fermare.",
	"CONFIRM":         "Confermi di voler fermare questa analisi?" + stopRemains,
	"STALE":           "Rileggi l’analisi scelta e chiedi una nuova conferma.",
}

func recoveryResult(outcome string, body nextstep.Object) *mcp.CallToolResult {
	if body == nil {
		body = nextstep.Object{}
	}
	msg := recoveryMessages[outcome]
	step := nextstep.ManualBlock("ANALYSIS_"+outcome, msg, "AGENT")
	if outcome == "CONFIRM" {
		option := step["alternatives"].([]nextstep.Object)[0]
		option["tool"] = "source.analysis.decide"
		option["arguments"] = body["confirmation"]
	}
	switch outcome {
	case "FINISHED", "REVOKED", "ALREADY_REVOKED", "EMPTY":
		step = nextstep.Object{"contract": nextstep.Contract, "action": "DONE", "reasonCode": "ANALYSIS_" + outcome, "userMessage": msg, "outcome": "SUCCEEDED"}
	}
	body["outcome"], body["next"] = outcome, step
	return &mcp.CallToolResult{StructuredContent: body, Content: []mcp.Content{&mcp.TextContent{Text: msg}}}
}

func (s *workflowServer) stopKey(ctx context.Context, w analysis.RecoveryWork, until int64) string {
	return s.commandKey(ctx, "source.analysis.decide", nextstep.Object{"analysisId": w.ID, "mandate": w.Mandate.BoundView(), "confirmUntil": until, "stopConfirmed": true}, nil, nil)
}

func (s *workflowServer) recoverAnalysis(ctx context.Context, c analysis.Coordinator, i requestIdentity, name string, args nextstep.Object) *mcp.CallToolResult {
	unavailable := func() *mcp.CallToolResult { return recoveryResult("UNAVAILABLE", nil) }
	if i.recoveryBearer == "" || !time.Now().Before(i.recoveryDeadline) {
		return recoveryResult("AUTH_REQUIRED", nil)
	}
	ctx, cancel := context.WithDeadline(ctx, i.recoveryDeadline)
	defer cancel()
	g, store, err := c.Recovery(ctx, i.Identity, name)
	if err != nil {
		return unavailable()
	}
	scope := analysis.IdentityScope(i.Identity)
	id, _ := args["analysisId"].(string)
	lookup := func(id string) (analysis.RecoveryWork, bool) {
		w, err := store.RecoveryWork(ctx, scope, s.manifestChecksum, "", id)
		return w, err == nil && w.ID == id && w.Owned(i.Identity)
	}
	if name == "source.analysis.decide" {
		w, ok := lookup(id)
		if !ok {
			return unavailable()
		}
		expiry, _ := args["confirmUntil"].(float64)
		until := int64(expiry)
		if args["stopConfirmed"] != true || args["commandKey"] != s.stopKey(ctx, w, until) || until <= time.Now().UnixMilli() {
			return recoveryResult("STALE", nil)
		}
		return recoveryResult(w.Stop(ctx, g, store, i.recoveryBearer), nil)
	}
	var cursor analysis.MineCursor
	after, _ := args["afterAnalysisId"].(string)
	if after != "" {
		w, ok := lookup(after)
		if !ok {
			return unavailable()
		}
		v := w.Mandate.BoundView()
		cursor = analysis.MineCursor{After: v.Ref, Expiry: v.ExpiresAtMs}
	}
	var selected analysis.RecoveryWork
	if id != "" {
		w, ok := lookup(id)
		if !ok {
			return unavailable()
		}
		selected = w
		if w.Mandate.State == "REVOKED" {
			return recoveryResult("ALREADY_REVOKED", nil)
		}
		if w.Finished || w.Mandate.State == "EXPIRED" {
			return recoveryResult("FINISHED", nil)
		}
	}
	page, err := g.Mine(ctx, i.recoveryBearer, cursor)
	if err != nil || page.CanWrite {
		return unavailable()
	}
	items := []nextstep.Object{}
	body := nextstep.Object{}
	for n, item := range page.Items {
		if id != "" && item.ID != selected.Mandate.Ref {
			continue
		}
		w, err := store.RecoveryWork(ctx, scope, s.manifestChecksum, item.ID, "")
		if errors.Is(err, analysis.ErrScope) {
			continue
		}
		if err != nil || !w.Owned(i.Identity) {
			return unavailable()
		}
		if id != "" && w.ID != id {
			continue
		}
		if w.Finished || !w.Matches(item) || item.ExpiresAtMs <= time.Now().UnixMilli() {
			continue
		}
		row := nextstep.Object{"analysisId": w.ID, "startedAt": w.CreatedAt.UTC().Format(time.RFC3339), "progress": w.Progress, "name": recoveryName(w)}
		items = append(items, row)
		if id != "" {
			until := min(time.Now().Add(5*time.Minute).UnixMilli(), item.ExpiresAtMs)
			body["confirmation"] = nextstep.Object{"analysisId": id, "confirmUntil": until, "commandKey": s.stopKey(ctx, w, until)}
			break
		}
		// The next-step contract permits at most five alternatives.
		if len(items) == 5 {
			if n < len(page.Items)-1 || page.Truncated {
				body["nextAfterAnalysisId"] = w.ID
			}
			break
		}
	}
	if len(items) == 0 {
		if id != "" {
			return recoveryResult(selected.ReconcileStop(ctx, g, store), nil)
		}
		if page.Truncated {
			return unavailable()
		}
		if after != "" {
			return recoveryResult("END", nil)
		}
		return recoveryResult("EMPTY", nil)
	}

	body["items"] = items
	if id != "" {
		return recoveryResult("CONFIRM", body)
	}
	if page.Truncated && body["nextAfterAnalysisId"] == nil {
		body["nextAfterAnalysisId"] = items[len(items)-1]["analysisId"]
	}
	if next := body["nextAfterAnalysisId"]; next != nil {
		result := recoveryResult("MORE", body)
		body["next"] = s.engine(ctx).MinePage(nextstep.Object{"view": "MINE", "afterAnalysisId": next})
		return result
	}
	result := recoveryResult("LIST", body)
	options := []nextstep.Object{}
	for _, item := range items {
		selection := nextstep.Object{"view": "MINE", "analysisId": item["analysisId"]}
		if after != "" {
			selection["afterAnalysisId"] = after
		}
		if len(items) == 1 && after == "" {
			body["next"] = s.engine(ctx).MinePage(selection)
			break
		}
		options = append(options, nextstep.Object{"action": "WAIT_FOR_HUMAN", "reasonCode": "ANALYSIS_LIST", "tool": "source.analysis.read", "arguments": selection, "userMessage": "Seleziona questa analisi solo se indicata dalla persona."})
	}
	if len(options) > 0 {
		body["next"].(nextstep.Object)["alternatives"] = options
	}
	return result
}

// The public file contract deliberately omits original filenames.
func recoveryName(w analysis.RecoveryWork) string {
	kind := "File"
	switch {
	case w.Profile.UnitRef == "table:0":
		kind = "Tabella CSV"
	case w.Profile.UnitRef == "collection:0":
		kind = "Fonte API"
	case strings.HasPrefix(w.Profile.UnitRef, "sheet:"):
		n, _ := strconv.Atoi(strings.TrimPrefix(w.Profile.UnitRef, "sheet:"))
		kind = fmt.Sprintf("Foglio Excel %d", n+1)
	}
	label := kind + " del " + displaytime.Format(w.CreatedAt, "02/01/2006 alle 15:04:05")
	if n := w.Profile.ColumnCount; n == 1 {
		label += " · 1 colonna"
	} else if n > 1 {
		label += fmt.Sprintf(" · %d colonne", n)
	}
	return label
}
