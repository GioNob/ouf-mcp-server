package kernel

import (
	"context"
	"maps"
	"os"
	"regexp"
	"slices"
	"strings"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Only the authorization service knows which OAuth scope the current
// deployment binds to a capability. A manifest scope is an additional gate.
type scopePolicy interface {
	ToolScope(id, operation, actor string) (string, int64, bool)
}

type toolAccess struct {
	scopes  []string
	missing string
	reason  string
	version int64
}

func (s *workflowServer) access(ctx context.Context, c manifest.Capability) toolAccess {
	a := toolAccess{scopes: []string{}}
	i, ok := ctx.Value(identityKey{}).(requestIdentity)
	if !ok || s.analysisService == nil {
		return a
	}
	if len(c.AllowedActors) > 0 && !slices.Contains(c.AllowedActors, i.ActorType) {
		a.reason = "ACTOR_NOT_ALLOWED"
	}
	if c.RequiredScope != "" {
		a.scopes = append(a.scopes, c.RequiredScope)
	}
	// The probe never dispatches an upload. Wait rechecks the signed read.
	policy, governed := s.analysisService.Auth.(scopePolicy)
	if governed && c.ToolName != "ouf.wait" && c.ToolName != "source.file.attachment_origin_probe" {
		id, op := c.CapabilityID, c.OperationClass
		switch {
		case strings.HasPrefix(c.ToolName, "source.analysis."):
			id, op = c.RequiredAuthorization, "READ"
		case c.ToolName == "source.file.upload.status":
			op = "COMMAND" // upload envelope on the predecessor route
		case c.NextPolicy == "sourceAPI", isAcquisitionRead(id), c.ToolName == analysis.TableAssess,
			c.ToolName == "ouf.ingestion.status", c.ToolName == "ouf.ingestion.history", c.ToolName == "ouf.operations.explain":
			id = c.RequiredAuthorization
		}
		scope, version, allowed := policy.ToolScope(id, op, i.ActorType)
		a.version = version
		if scope == "" {
			a.reason = "CAPABILITY_NOT_DECLARED"
		} else if !allowed {
			a.reason = "ACTOR_NOT_ALLOWED"
		} else if !slices.Contains(a.scopes, scope) {
			a.scopes = append(a.scopes, scope)
		}
	}
	for _, scope := range a.scopes {
		if !slices.Contains(i.Scopes, scope) {
			a.reason, a.missing = "SCOPE_MISSING", scope
			break
		}
	}
	return a
}

func (s *workflowServer) available(ctx context.Context, name string) bool {
	t, ok := s.tools[name]
	return ok && s.access(ctx, t.capability).reason == ""
}

func (a toolAccess) denial(c manifest.Capability) *mcp.CallToolResult {
	permission := a.missing
	if permission == "" {
		permission = c.RequiredAuthorization
	}
	msg := "Manca il permesso " + permission + ". Chiedilo all’amministratore dei permessi."
	if a.reason == "CAPABILITY_NOT_DECLARED" {
		msg = "Il permesso " + permission + " non è disponibile. L’amministratore deve verificare la configurazione."
	}
	step := nextstep.ManualBlock(a.reason, msg, "OPERATOR")
	nextstep.Guide(step)
	body := nextstep.Object{"code": "authorization denied", "authorizationPhase": "MCP_PRE_ADMISSION", "reasonCode": a.reason, "retryable": false, "next": step}
	if a.version > 0 {
		body["evaluatedPolicyVersion"] = a.version
	}
	if a.missing != "" {
		body["requiredScope"] = a.missing
	}
	return workflowError(body)
}

// SDK tool pointers are shared across clients. Project copies for this
// request only, including after a token or a policy change.
func (s *workflowServer) catalogue(next mcp.MethodHandler) mcp.MethodHandler {
	return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
		result, err := next(ctx, method, req)
		if err != nil {
			return result, err
		}
		switch res := result.(type) {
		case *mcp.InitializeResult:
			res.Instructions = s.instructions(ctx)
		case *mcp.DiscoverResult:
			res.Cacheable = mcp.Cacheable{CacheScope: "private"}
			res.Instructions = s.instructions(ctx)
		case *mcp.ListToolsResult:
			res.Cacheable = mcp.Cacheable{CacheScope: "private"}
			visible := make([]*mcp.Tool, 0, len(res.Tools))
			for _, tool := range res.Tools {
				t, ok := s.tools[tool.Name]
				if !ok {
					continue
				}
				a := s.access(ctx, t.capability)
				if a.reason != "" {
					continue
				}
				copy := *tool
				copy.Meta = maps.Clone(tool.Meta)
				if copy.Meta == nil {
					copy.Meta = mcp.Meta{}
				}
				copy.Meta["ouf/requiredScopes"] = a.scopes
				if tool.Name == "ouf.wait" {
					copy.Meta["ouf/boundRead"] = true
				}
				copy.Description = s.activeText(ctx, tool.Description)
				visible = append(visible, &copy)
			}
			res.Tools = visible
		}
		return result, nil
	}
}

// Keep links intact even if their path contains the name of a tool.
var toolWord = regexp.MustCompile(`https?://\S+|\b(?:source|semantic|urban|ouf|authorization)(?:\.[a-z][a-z0-9_-]*)+\b`)

func (s *workflowServer) activeText(ctx context.Context, message string) string {
	if !toolWord.MatchString(message) {
		return message
	}
	// A historical description can also mention an inactive alternative.
	// Drop that instruction as a whole, not just the tool name.
	sentences := strings.SplitAfter(message, ". ")
	kept := slices.DeleteFunc(sentences, func(sentence string) bool {
		for _, word := range toolWord.FindAllString(sentence, -1) {
			if strings.Contains(word, "://") || s.available(ctx, word) {
				continue
			}
			if word == "source.file.upload.status" || word == "source.file.attachment_origin_probe" || word == manifest.CodelistDoubtsTool {
				return true
			}
			for _, c := range s.manifest.Capabilities {
				if c.ToolName == word {
					return true
				}
			}
		}
		return false
	})
	if len(kept) == 0 {
		return "Questo passaggio non è disponibile. Chiedi al responsabile come proseguire."
	}
	return strings.Join(kept, "")
}

func (s *workflowServer) instructions(ctx context.Context) string {
	available := func(name string) bool { return s.available(ctx, name) }
	instructions := "Usa solo gli strumenti disponibili. Non chiedere credenziali in chat. Non eseguire SQL o richieste di rete arbitrarie. Mostra solo lo stato operativo, mai i log. "
	if available("source.api.read") {
		instructions += "Per una sorgente API inizia con source.api.read in vista OPEN. Chiedi solo l’indirizzo pubblico. Le credenziali si inseriscono nella scheda riservata. "
	}
	if available(sourceNoticesTool) {
		instructions += "All’inizio della conversazione e prima di lavorare su una sorgente chiama source.onboarding.notices.read e mostra gli avvisi aperti. "
	}
	if available("source.analysis.read") && manifest.RowModelV2Enabled() && strings.TrimSpace(os.Getenv(analysis.OpenDataBaseSetting)) != "" {
		instructions += "Per i CSV, aperta significa leggibile da chi accede a ouf. Se la persona chiede di pubblicare su internet, mettere tra i dati aperti, cambiare o togliere da internet, segui la pratica con source.analysis.read in vista ROW_MODEL e next. Se il caricamento è in corso attendi seguendo next, senza rifiutare. Solo per queste operazioni, appena disponibile mostra il solo link di gestione dei dati aperti della pratica, intero su una riga prima di Adesso:. Per queste operazioni non usare il link pubblico del file. Non decidere, non chiedere valori e non dire se la tabella riguarda persone. Proponi la pubblicazione su internet una sola volta per pratica, senza insistere. Per lo stato e i motivi delle esclusioni riporta il messaggio corrente di next.userMessage con i conteggi e il link di gestione. Non aprire il file pubblico, non dedurre conteggi mancanti e non mostrare valori, codici o altri dati delle righe. Se chiede perché il CSV e i file per le macchine sono diversi: nel CSV i valori degli oggetti collegati stanno nella riga, in Turtle e JSON-LD ognuno è sul suo oggetto. "
	} else if available("source.analysis.read") && manifest.RowModelV2Enabled() {
		instructions += "Per i CSV, aperta significa leggibile da chi accede a ouf. In questa installazione la pubblicazione su internet non è attiva. Non proporla come passo successivo. "
	}
	if manifest.RowModelV2Enabled() {
		instructions += "Prima dell’approvazione le righe che entrano sono provvisorie, perché le risposte nella pagina le cambiano: dillo e non presentarle come definitive. A caricamento concluso riporta tutte le righe raccontate da next.userMessage, senza confrontarle con i numeri di prima. "
	}
	if available(manifest.CodelistDoubtsTool) {
		instructions += "All’inizio di una conversazione chiama una sola volta source.values.doubts.read con view NOTICE. Se notice è true riporta l’avviso in una frase e prosegui con la richiesta. Se è false non parlarne. "
	}
	if available("source.file.upload") {
		instructions += "Per caricare un nuovo elenco CSV usa source.file.upload e segui next. "
		if manifest.CSVVersionEnabled() {
			instructions += "Per aggiornare l’elenco segui la scelta di destinazione della pratica. "
		} else {
			instructions += "Non è possibile aggiornare l’elenco già pubblicato. Il caricamento crea un nuovo elenco. "
		}
	}
	instructions += "La gestione dei dati pubblicati riguarda solo la pubblicazione su internet. Chiudi ogni messaggio guidato con la sola riga Adesso: già pronta in next.userMessage, copiata alla lettera. Non aggiungere altre azioni. Con WAIT_BACKGROUND mostra il messaggio e concludi subito il turno. Solo quando la persona chiede «come va?» esegui la lettura indicata o rileggi lo stato della pratica e segui il nuovo next. Per BLOCKED spiega la causa indicata. Con CSV_HEADER_CONFIRMATION_REQUIRED, CSV_ALL_ROWS_QUARANTINED, CSV_PARTIAL_REVIEW, CSV_REVIEW_TERMS_WAITING, CSV_RENAME o CSV_VISIBLE_ANOMALIES in WAIT_FOR_HUMAN mostra una sola volta il messaggio con il link completo e chiama ouf.wait con next.arguments nello stesso turno, senza aspettare una risposta in chat. Ripeti ouf.wait senza ripetere il link finché l’attesa continua, poi segui il nuovo next. Per gli altri link per la persona, rispondi subito con il link per intero e concludi il turno: non chiamare altri strumenti, neanche ouf.wait. Quando la persona scrive «fatto» riprendi dal passo indicato da next. Senza link da mostrare segui POLL e CALL_TOOL fino al cambio di azione o alla scadenza, anche dopo diversi minuti, senza chiedere di scrivere per continuare. Comunica solo le novità, senza ripetere le stime né segnalare errori interni se next prosegue automaticamente. "
	return instructions + manifest.FollowNext
}
