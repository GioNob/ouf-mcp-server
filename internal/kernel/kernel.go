package kernel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/GioNob/ouf-mcp-server/internal/adapter/hostfiles"
	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/GioNob/ouf-mcp-server/internal/trustedclaims"
	"github.com/google/jsonschema-go/jsonschema"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	ProtocolVersion = "2026-07-28"
	maxRequestBytes = 4 << 20
)

type unavailableResult struct {
	Code      string `json:"code"`
	Retryable bool   `json:"retryable"`
}

type objectSearchInput struct {
	Type           string `json:"type"`
	PageSize       *int   `json:"pageSize,omitempty"`
	Cursor         string `json:"cursor,omitempty"`
	PublicationRef string `json:"publicationRef,omitempty"`
}

type relatedSearchInput struct {
	AnchorObjectID        string   `json:"anchorObjectId"`
	AnchorTypeCode        string   `json:"anchorTypeCode"`
	RelationIRI           string   `json:"relationIri"`
	Direction             string   `json:"direction"`
	TargetTypeCodes       []string `json:"targetTypeCodes"`
	Limit                 int      `json:"limit"`
	ApplicationSessionRef string   `json:"applicationSessionRef,omitempty"`
}

type operationalInput struct {
	Coverage       bool   `json:"coverage,omitempty"`
	ResumeFrom     string `json:"resumeFrom,omitempty"`
	Snapshot       bool   `json:"snapshot,omitempty"`
	Cursor         string `json:"cursor,omitempty"`
	IncidentID     string `json:"incidentId,omitempty"`
	SourceID       string `json:"sourceId,omitempty"`
	PublicationID  string `json:"publicationId,omitempty"`
	PublicationRef string `json:"publicationRef,omitempty"`
	RunID          string `json:"runId,omitempty"`
	State          string `json:"state,omitempty"`
	Since          string `json:"since,omitempty"`
	Limit          int    `json:"limit,omitempty"`
}

func NewHTTPHandler(logger *slog.Logger) (http.Handler, error) {
	return newHTTPHandler(logger, nil, nil, false)
}
func NewGovernedHTTPHandler(logger *slog.Logger, service *orchestration.Service) (http.Handler, error) {
	if service == nil {
		return nil, fmt.Errorf("governed service is required")
	}
	return newHTTPHandler(logger, service, nil, false)
}
func NewGovernedHTTPHandlerWithHostFiles(logger *slog.Logger, service *orchestration.Service, fetcher *hostfiles.Fetcher) (http.Handler, error) {
	if service == nil || fetcher == nil {
		return nil, fmt.Errorf("governed service and host attachment origin are required")
	}
	return newHTTPHandler(logger, service, fetcher, false)
}

// The origin probe advertises the file parameter and reports only its host
// origin. Its widget may read bytes inside ChatGPT; the MCP server never
// fetches them and the probe never invokes the Gateway upload.
func NewGovernedHTTPHandlerWithHostOriginProbe(logger *slog.Logger, service *orchestration.Service) (http.Handler, error) {
	if service == nil {
		return nil, fmt.Errorf("governed service is required")
	}
	return newHTTPHandler(logger, service, nil, true)
}

// Picker mode retains the one source.file.upload tool. The browser chooses a
// local file on the first-party OUF site; MCP never receives its bytes or URL.
func NewGovernedHTTPHandlerWithFilePicker(logger *slog.Logger, service *orchestration.Service, pickerURL string) (http.Handler, error) {
	if service == nil {
		return nil, fmt.Errorf("governed service is required")
	}
	u, err := url.Parse(pickerURL)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Path != "/trusted-human/managed-files/" {
		return nil, fmt.Errorf("invalid first-party managed-file picker URL")
	}
	return newHTTPHandlerWithPicker(logger, service, pickerURL)
}

func newHTTPHandlerWithPicker(logger *slog.Logger, service *orchestration.Service, pickerURL string) (http.Handler, error) {
	return newHTTPHandlerMode(logger, service, nil, false, pickerURL)
}

func newHTTPHandler(logger *slog.Logger, service *orchestration.Service, fetcher *hostfiles.Fetcher, originProbe bool) (http.Handler, error) {
	return newHTTPHandlerMode(logger, service, fetcher, originProbe, "")
}

func newHTTPHandlerMode(logger *slog.Logger, service *orchestration.Service, fetcher *hostfiles.Fetcher, originProbe bool, pickerURL string) (http.Handler, error) {
	snapshot, err := manifest.Load()
	if err != nil {
		return nil, fmt.Errorf("load capability manifest: %w", err)
	}
	return handlerWithManifest(logger, service, fetcher, originProbe, pickerURL, snapshot)
}

func handlerWithManifest(logger *slog.Logger, service *orchestration.Service, fetcher *hostfiles.Fetcher, originProbe bool, pickerURL string, snapshot *manifest.Snapshot) (http.Handler, error) {
	instructions := "For acquisition from a vertical API, begin with source.api.read and view OPEN when available. Ask only for the public endpoint. Tell the user never to paste credentials in chat and to enter them exclusively in the authenticated THS form. Governed OUF capabilities only. No SQL or arbitrary network access. Operational awareness exposes bounded semantic state, never raw logs. "
	for _, capability := range snapshot.ToolEligible() {
		if capability.ToolName == sourceNoticesTool {
			instructions = "At the start of a conversation and before working on a source, call source.onboarding.notices.read. Show the user any open notices and their available next steps. " + instructions
			break
		}
	}
	if manifest.RowModelV2Enabled() && strings.TrimSpace(os.Getenv(analysis.OpenDataBaseSetting)) != "" {
		instructions += "Per i CSV, aperta significa leggibile da chi accede a ouf. Se la persona chiede di pubblicare su internet, mettere tra i dati aperti, cambiare o togliere da internet, segui la pratica con source.analysis.read in vista ROW_MODEL e next. Se il caricamento è in corso attendi seguendo next, senza rifiutare. Solo per queste operazioni, appena disponibile mostra il solo link di gestione dei dati aperti della pratica, intero su una riga prima di Adesso:. Per queste operazioni non usare il link pubblico del file. Non decidere, non chiedere valori e non dire se la tabella riguarda persone. Proponi la pubblicazione su internet una sola volta per pratica, senza insistere. Per lo stato e i motivi delle esclusioni riporta il messaggio corrente di next.userMessage con i conteggi e il link di gestione. Non aprire il file pubblico, non dedurre conteggi mancanti e non mostrare valori, codici o altri dati delle righe. Se chiede perché il CSV e i file per le macchine sono diversi: nel CSV i valori degli oggetti collegati stanno nella riga, in Turtle e JSON-LD ognuno è sul suo oggetto. "
	} else if manifest.RowModelV2Enabled() {
		instructions += "Per i CSV, aperta significa leggibile da chi accede a ouf. In questa installazione la pubblicazione su internet non è attiva. Non proporla come passo successivo. "
	}
	if manifest.RowModelV2Enabled() {
		instructions += "Prima dell’approvazione le righe che entrano sono provvisorie, perché le risposte nella pagina le cambiano: dillo e non presentarle come definitive. A caricamento concluso riporta tutte le righe raccontate da next.userMessage, senza confrontarle con i numeri di prima. "
	}
	if manifest.CodelistDoubtsEnabled() {
		instructions += "All’inizio di una conversazione chiama una sola volta source.values.doubts.read con view NOTICE. Se notice è true riporta l’avviso in una frase e prosegui con la richiesta. Se è false non parlarne. "
	}
	instructions += "Per aggiornare l’elenco con un CSV (anche «voglio aggiornare l’elenco») chiama source.file.upload e mostra il link di caricamento. La gestione dei dati pubblicati riguarda solo la pubblicazione su internet. Chiudi ogni messaggio guidato con la sola riga Adesso: già pronta in next.userMessage, copiata alla lettera. Non aggiungere altre azioni. Con WAIT_BACKGROUND mostra il messaggio e concludi subito il turno. Solo quando la persona chiede «come va?» esegui la lettura indicata o rileggi lo stato della pratica e segui il nuovo next. Per BLOCKED spiega la causa indicata. Quando una risposta contiene un link per la persona, rispondi subito con il link per intero e concludi il turno: non chiamare altri strumenti, neanche ouf.wait. Quando la persona scrive «fatto» riprendi dal passo indicato da next. Senza link da mostrare segui POLL e CALL_TOOL fino al cambio di azione o alla scadenza, anche dopo diversi minuti, senza chiedere di scrivere per continuare. Comunica solo le novità, senza ripetere le stime né segnalare errori interni se next prosegue automaticamente. "
	sdk := mcp.NewServer(&mcp.Implementation{Name: "ouf-mcp-server", Version: "0.1.0"}, &mcp.ServerOptions{Capabilities: &mcp.ServerCapabilities{}, Instructions: instructions + manifest.FollowNext, Logger: logger})
	var installationKey []byte
	if service != nil {
		installationKey = service.FingerprintKey
	}
	server, err := newWorkflowServer(sdk, snapshot, installationKey)
	if err != nil {
		return nil, err
	}
	server.toolInputs = &handlerToolInputs
	if service != nil {
		server.analysisService = service
		service.AdmissionCallsPerMinute = server.waits.callsPerMinute
		admission, hasWaitAdmission := service.Admission.(waitAdmission)
		if hasWaitAdmission {
			server.waits.claimRead = admission.ClaimWaitRead
		}
		server.waits.charge = func(ctx context.Context, identity orchestration.Identity) error {
			if !hasWaitAdmission {
				return fmt.Errorf("WAIT_ADMISSION_UNAVAILABLE")
			}
			return admission.ChargeWait(ctx, identity, server.manifestChecksum, server.waits.callsPerMinute)
		}
		if err := server.bindTHSLinks(service); err != nil {
			return nil, err
		}
	}
	for _, capability := range snapshot.ToolEligible() {
		if capability.ToolName == "ouf.wait" {
			server.registerWait(capability)
			continue
		}
		if capability.ToolName == "source.file.upload" {
			if service != nil && pickerURL != "" {
				registerPickerUploadWidget(sdk, pickerURL)
				index := slices.IndexFunc(snapshot.Capabilities, func(c manifest.Capability) bool {
					return c.CapabilityID == orchestration.HandoffIssueCapability && c.MCPClass == "MCP_INTERNAL" && c.PublicationState == "ACTIVE" && c.OperationClass == "COMMAND" && !c.ToolEligible
				})
				if index < 0 {
					return nil, fmt.Errorf("missing governed handoff emission")
				}
				registerPickerUploadTool(server, snapshot.Capabilities[index], service)
				registerPickerHandoffStatusTool(server, capability, service)
			} else if service != nil && originProbe {
				registerHostOriginProbe(server, capability.InputSchema)
			} else if service != nil && fetcher != nil {
				registerUploadTool(server, capability, service, fetcher)
			}
			continue
		}
		if isValueTypeTool(capability.ToolName) {
			registerValueTypeTool(server, capability, snapshot, service)
		} else if capability.ToolName == "source.onboarding.revision.read" {
			registerSourceRevisionRead(server, capability, snapshot, service)
		} else if service == nil {
			registerUnavailableTool(server, capability)
		} else {
			registerGovernedTool(server, capability, snapshot, service)
		}
	}
	streamable := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return sdk }, &mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true, MaxRequestBodyBytes: maxRequestBytes, PropagateRequestCancellation: true})
	modern := modernOnly(streamable)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, TableReviewOwnerPath) {
			identity, err := verifiedGatewayIdentity(r)
			if err != nil {
				http.Error(w, "trusted Gateway context required", http.StatusUnauthorized)
				return
			}
			server.tableReviewHTTP(w, r, identity)
			return
		}
		modern.ServeHTTP(w, r)
	}), nil
}

func pickerDescription(historical, csv string) string {
	if manifest.RowModelV2Enabled() {
		return csv
	}
	return historical
}

func registerPickerUploadTool(server *workflowServer, capability manifest.Capability, service *orchestration.Service) {
	var schema jsonschema.Schema
	if err := json.Unmarshal([]byte(`{"type":"object","additionalProperties":false,"properties":{}}`), &schema); err != nil {
		panic(err)
	}
	addWorkflowTool(server, &mcp.Tool{
		Name:        "source.file.upload",
		Description: "Apri il selettore protetto di ouf. Per CSV, Excel (XLS e XLSX) e GeoPackage (GPKG) fanno fede solo i formati abilitati ed elencati nella pagina di questa installazione. Chiedi alla persona di scegliere il file lì, senza inserirne il contenuto in chat. Usa handoffId per verificare la scelta.",
		InputSchema: &schema,
		Meta:        mcp.Meta{"ui": map[string]any{"resourceUri": pickerHandoffURI, "visibility": []string{"model", "app"}}, "openai/widgetAccessible": true},
	}, func(ctx context.Context, _ *mcp.CallToolRequest, input map[string]any) (*mcp.CallToolResult, any, error) {
		identity, ok := ctx.Value(identityKey{}).(requestIdentity)
		if !ok || identity.Delegation == "" || identity.ActorType != "HUMAN" {
			return actorOrDelegationDenial(identity, ok), nil, nil
		}
		key := uuid.NewString()
		if identity.IdempotencyKey != "" {
			key = server.commandKey(ctx, capability.CapabilityID, nil, nil, map[string]any{"commandKey": identity.IdempotencyKey})
		}
		identity.IdempotencyKey = key
		ctx = context.WithValue(ctx, identityKey{}, identity)
		args, _ := json.Marshal(map[string]string{"commandKey": key})
		result, _, err := invoke(ctx, capability, server.manifestChecksum, args, service, 1, 4096)
		if err == nil && result != nil && !result.IsError {
			owner := ownerObject(result)
			if waitUntil, _ := owner["waitUntil"].(string); waitUntil == "" && owner["replay"] != true {
				return errorResult("HANDOFF_DEADLINE_REQUIRED", false), nil, nil
			}
		}
		return result, nil, err
	})
}

// This result read uses the upload capability's existing governed execution.
// It has no widget template, so calling it cannot launch a second picker.
func registerPickerHandoffStatusTool(server *workflowServer, capability manifest.Capability, service *orchestration.Service) {
	var schema jsonschema.Schema
	if err := json.Unmarshal(capability.HandoffInputSchema, &schema); err != nil {
		panic(err)
	}
	addWorkflowTool(server, &mcp.Tool{
		Name:        "source.file.upload.status",
		Description: pickerDescription("Read the result of a first-party OUF file selection using the handoffId returned by source.file.upload. Call after the user completes the picker; PENDING means the file has not arrived yet. The owner is checked by OUF.", "Controlla l’esito della scelta già avviata. Se la persona sta ancora scegliendo, segui l’attesa indicata da next."),
		InputSchema: &schema,
		Meta:        mcp.Meta{"ui": map[string]any{"visibility": []string{"model", "app"}}, "openai/widgetAccessible": true},
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
	}, func(ctx context.Context, _ *mcp.CallToolRequest, input map[string]any) (*mcp.CallToolResult, any, error) {
		identity, ok := ctx.Value(identityKey{}).(requestIdentity)
		if !ok || identity.Delegation == "" || identity.ActorType != "HUMAN" {
			return actorOrDelegationDenial(identity, ok), nil, nil
		}
		value, ok := input["handoffId"].(string)
		if !ok || uuid.Validate(value) != nil {
			return errorResult("HANDOFF_ID_INVALID", false), nil, nil
		}
		args, _ := json.Marshal(map[string]string{"handoffId": value})
		return invoke(ctx, capability, server.manifestChecksum, args, service, 1, 4096)
	})
}

func registerHostOriginProbe(server *workflowServer, inputSchema json.RawMessage) {
	var schema jsonschema.Schema
	if err := json.Unmarshal(inputSchema, &schema); err != nil {
		panic(err)
	}
	registerAttachmentProbeWidget(server.Server)
	addWorkflowTool(server, &mcp.Tool{
		Name:        "source.file.attachment_origin_probe",
		Description: "Inspect the origin and file ID of a ChatGPT-hosted CSV attachment. Its read-only widget checks whether the browser can read the bytes, without sending them to OUF. Never creates an asset or returns the private URL.",
		InputSchema: &schema,
		Meta:        mcp.Meta{"openai/fileParams": []string{"file"}, "ui": map[string]any{"resourceUri": attachmentProbeURI}},
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
	}, func(ctx context.Context, _ *mcp.CallToolRequest, input map[string]any) (*mcp.CallToolResult, any, error) {
		identity, ok := ctx.Value(identityKey{}).(requestIdentity)
		if !ok || identity.Delegation == "" || identity.ActorType != "HUMAN" {
			return errorResult("UNAUTHENTICATED", false), nil, nil
		}
		raw, _ := json.Marshal(input["file"])
		var descriptor hostfiles.Input
		if err := json.Unmarshal(raw, &descriptor); err != nil {
			return errorResult("ATTACHMENT_INVALID", false), nil, nil
		}
		origin, err := hostfiles.DescriptorOrigin(descriptor)
		if err != nil {
			return errorResult("ATTACHMENT_INVALID", false), nil, nil
		}
		body, _ := json.Marshal(map[string]string{"origin": origin, "fileId": descriptor.FileID})
		return &mcp.CallToolResult{
			Content:           []mcp.Content{&mcp.TextContent{Text: string(body)}},
			StructuredContent: map[string]any{"origin": origin, "fileId": descriptor.FileID},
		}, nil, nil
	})
}

func registerUploadTool(server *workflowServer, c manifest.Capability, service *orchestration.Service, fetcher *hostfiles.Fetcher) {
	var schema jsonschema.Schema
	if err := json.Unmarshal(c.InputSchema, &schema); err != nil {
		panic(err)
	}
	addWorkflowTool(server, &mcp.Tool{Name: c.ToolName, Description: c.Description(), InputSchema: &schema,
		Meta: mcp.Meta{"openai/fileParams": []string{"file"}}},
		func(ctx context.Context, _ *mcp.CallToolRequest, input map[string]any) (out *mcp.CallToolResult, structured any, outErr error) {
			identity, ok := ctx.Value(identityKey{}).(requestIdentity)
			if !ok || identity.Delegation == "" || identity.ActorType != "HUMAN" {
				return actorOrDelegationDenial(identity, ok), nil, nil
			}
			raw, _ := json.Marshal(input["file"])
			var descriptor hostfiles.Input
			if err := json.Unmarshal(raw, &descriptor); err != nil {
				return errorResult("ATTACHMENT_INVALID", false), nil, nil
			}
			staged, err := fetcher.Fetch(ctx, descriptor)
			if err != nil {
				return errorResult(hostfiles.FailureCode(err), false), nil, nil
			}
			defer staged.CloseAndRemove()
			descriptorArgs := map[string]any{"fileId": descriptor.FileID, "contentHash": staged.SHA256, "sizeBytes": staged.Size}
			// CSV already has a deployed idempotency fingerprint.
			if mediaType := descriptor.MediaType(); mediaType != "text/csv" {
				descriptorArgs["mediaType"] = mediaType
			}
			args, _ := json.Marshal(descriptorArgs)
			if identity.CorrelationID == "" {
				identity.CorrelationID = uuid.NewString()
			}
			identity.IdempotencyKey = "upload:" + descriptor.FileID
			result, err := service.Call(ctx, orchestration.Invocation{Identity: identity.Identity, CapabilityID: c.CapabilityID,
				Owner: c.Owner, OperationClass: c.OperationClass, GatewayBindingRef: c.GatewayBindingRef,
				ManifestChecksum: server.manifestChecksum, Arguments: args, IdempotencyKey: identity.IdempotencyKey,
				CorrelationID: identity.CorrelationID, Window: orchestration.AdmissionWindow, Timeout: 30 * time.Second,
				RetryThreshold: orchestration.AdmissionRetryThreshold, Maximum: orchestration.Cost{ToolCalls: 1, DistinctObjects: 1, ResultBytes: 4096},
				Upload: &orchestration.UploadStream{Reader: staged.File, Size: staged.Size, SHA256: staged.SHA256, FileID: descriptor.FileID}})
			defer func() { attachObservation(out, result.Observation) }()
			if err != nil {
				return governedCallErrorResult(err), nil, nil
			}
			if result.Replay {
				return replayResult(c, args, result), nil, nil
			}

			if denial := ownerDenialResult(result.Problem, c.RequiredAuthorization); denial != nil {
				return denial, nil, nil
			}
			if result.Problem != nil {
				return ownerProblemResult(result.Problem, result.Body), nil, nil
			}
			safe, ok := safeUploadAsset(result.Body)
			if !ok {
				return errorResult("UPLOAD_OWNER_RESPONSE_INVALID", false), nil, nil
			}
			return ownerContent(safe, result.RetryAfter), nil, nil
		})
}

func safeUploadAsset(body []byte) ([]byte, bool) {
	var response struct {
		AssetID string `json:"assetId"`
		Status  string `json:"status"`
	}
	if err := json.Unmarshal(body, &response); err != nil {
		return nil, false
	}
	if _, err := uuid.Parse(response.AssetID); err != nil {
		return nil, false
	}
	if response.Status != "STAGED" && response.Status != "PROFILED" && response.Status != "QUARANTINED" {
		return nil, false
	}
	filtered, _ := json.Marshal(map[string]string{"assetId": response.AssetID, "status": response.Status})
	return filtered, true
}

type responseDeadlineKey struct{}
type identityKey struct{}
type requestIdentity struct {
	orchestration.Identity
	CorrelationID, IdempotencyKey string
	BatchStartProof               string
}

func registerGovernedTool(server *workflowServer, c manifest.Capability, snapshot *manifest.Snapshot, service *orchestration.Service) {
	if c.ToolName == analysis.TableAssess {
		registerTableAssess(server, c, snapshot, service)
		return
	}
	if c.NextPolicy == "sourceAPI" {
		registerSourceAPI(server, c, snapshot, service)
		return
	}
	if strings.HasPrefix(c.ToolName, "source.analysis.") {
		registerAnalysisTool(server, c, snapshot, service)
		return
	}
	if c.ToolName == manifest.CodelistDoubtsTool {
		registerCodelistDoubts(server, c, service)
		return
	}
	if isAcquisitionRead(c.CapabilityID) {
		registerAcquisitionReadTool(server, c, service)
		return
	}
	if strings.HasPrefix(c.ToolName, "semantic.") || strings.HasPrefix(c.ToolName, "authorization.") || strings.HasPrefix(c.ToolName, "source.file.") || c.ToolName == "source.onboarding.review.prepare" || c.ToolName == "source.onboarding.read" {
		var inputSchema jsonschema.Schema
		if err := json.Unmarshal(c.InputSchema, &inputSchema); err != nil {
			panic(err)
		}
		addWorkflowTool(server, &mcp.Tool{Name: c.ToolName, Description: c.Description(), InputSchema: &inputSchema, Annotations: &mcp.ToolAnnotations{ReadOnlyHint: c.OperationClass == "READ"}}, func(ctx context.Context, _ *mcp.CallToolRequest, input map[string]any) (*mcp.CallToolResult, any, error) {
			if _, assessed := input["assessRef"]; assessed && c.ToolName == "semantic.discovery.adopt" {
				return server.adoptTableAssessment(ctx, service, input), nil, nil
			}
			analysisID, _ := input["analysisId"].(string)
			if c.ToolName == "semantic.proposal.read" && analysisID != "" && len(input) == 1 && manifest.RowModelV2Enabled() {
				return server.practiceProposals(ctx, c, service, analysisID), nil, nil
			}
			projectedBatch := batchInput(c.ToolName, input)
			reviewContext, _ := input["reviewContextRef"].(string)
			contextReview := reviewContext != "" && (c.ToolName == "semantic.approval.request" || c.ToolName == "semantic.proposal.read")
			if projectedBatch || contextReview {
				if c.ToolName == "source.file.preview" {
					return server.batchPreview(ctx, c, server.manifestChecksum, input, service)
				}
				i, ok := ctx.Value(identityKey{}).(requestIdentity)
				if !ok || i.Delegation == "" || i.ActorType != "HUMAN" {
					return actorOrDelegationDenial(i, ok), nil, nil
				}
				store, _ := service.Admission.(analysis.Store)
				coordinator := analysis.Coordinator{Store: store, Service: service, Manifest: snapshot}
				id := analysisID
				if !projectedBatch {
					id = reviewContext
				}
				start, batch, err := server.batchStartForRead(ctx, coordinator, i.Identity, id)
				if err != nil {
					return server.startFailure(ctx, id, err), nil, nil
				}
				if !batch && contextReview && input["batchAction"] == "ADD" && analysis.ValidateID(reviewContext) == nil {
					// The context stays reserved even when the caller uses a different client identity.
					if contexts, ok := service.Admission.(analysis.TableReviewContextStore); ok {
						reserved, err := contexts.IsTableReviewContext(ctx, reviewContext)
						if err != nil {
							return batchReadFailure(id, err), nil, nil
						}
						if reserved {
							return batchReadFailure(id, analysis.ErrScope), nil, nil
						}
					}
				}
				if projectedBatch || batch {
					if !batch || !start.Seeded {
						return batchReadFailure(id, analysis.ErrScope), nil, nil
					}
					if !projectedBatch {
						if analysisID == "" {
							input["analysisId"] = id
						}
						input["projection"] = analysis.BatchMode
						if !server.valid(c.ToolName, input) {
							return batchReadFailure(id, analysis.ErrInvalid), nil, nil
						}
					}
					return server.callBatchReview(ctx, c, server.manifestChecksum, input, service, i, start), nil, nil
				}
			}
			if analysisID != "" && c.ToolName == "semantic.review.prepare" {
				i, ok := ctx.Value(identityKey{}).(requestIdentity)
				store, _ := service.Admission.(analysis.Store)
				coordinator := analysis.Coordinator{Store: store, Service: service, Manifest: snapshot}
				if ok && store != nil {
					start, batch, err := server.batchStartForRead(ctx, coordinator, i.Identity, analysisID)
					if batch && err != nil {
						return server.startFailure(ctx, analysisID, err), nil, nil
					}
					if batch && start.Seeded && i.ActorType == "HUMAN" && i.Delegation != "" {
						return server.prepareBatchReview(ctx, c, server.manifestChecksum, input, service), nil, nil
					}
				}
			}
			if analysisID != "" && (c.ToolName == "semantic.discovery.status" || c.ToolName == "semantic.discovery.candidates") {
				request, _ := input["requestId"].(string)
				if _, _, err := server.publishedHint(ctx, analysisID, request, false); err != nil {
					return analysisReadError(err), nil, nil
				}
			}
			if inputSchema.Properties["analysisId"] != nil {
				delete(input, "analysisId")
			}
			if key, ok := input["commandKey"].(string); ok && (c.ToolName == "source.file.profile" || c.ToolName == "authorization.permissions.propose") {
				if identity, present := ctx.Value(identityKey{}).(requestIdentity); present {
					identity.IdempotencyKey = key
					ctx = context.WithValue(ctx, identityKey{}, identity)
				}
				delete(input, "commandKey")
			}
			args, _ := json.Marshal(input)
			maxObjects, maxBytes := 200, 1<<20
			if strings.HasPrefix(c.ToolName, "semantic.") {
				maxObjects, maxBytes = 1, 262144
				if c.ToolName == "semantic.search" || (strings.HasPrefix(c.ToolName, "semantic.discovery.") && c.ToolName != "semantic.discovery.adopt") {
					maxObjects = 100
				}
			}
			if c.ToolName == "source.onboarding.review.prepare" || c.ToolName == "source.onboarding.read" {
				maxObjects, maxBytes = 1, 65536
			}
			if c.ToolName == "source.onboarding.review.prepare" {
				store, _ := service.Admission.(analysis.Store)
				coordinator := analysis.Coordinator{Store: store, Service: service, Manifest: snapshot}
				i, _ := ctx.Value(identityKey{}).(requestIdentity)
				var csv bool
				var bindingWait orchestration.Decision
				result, structured, err := invokeBound(ctx, c, server.manifestChecksum, args, service, maxObjects, maxBytes, func(raw json.RawMessage) (json.RawMessage, error) {
					bound, e := coordinator.BindFileReview(ctx, i.Identity, analysisID, server.manifestChecksum, raw)
					bindingWait = orchestration.DecisionFromError(e)
					if e == nil && manifest.RowModelV2Enabled() {
						var request struct {
							RowModelBinding struct{ BatchID, Contract string }
						}
						csv = json.Unmarshal(bound, &request) == nil && request.RowModelBinding.Contract == "ouf.row-model.v2" && request.RowModelBinding.BatchID == analysisID
					}
					return bound, e
				})
				if bindingWait.Action() == orchestration.Wait {
					return localBatchResult(nextstep.Object{"analysisId": analysisID}, server.engine(ctx).TableReadWait(analysisID, bindingWait)), nil, nil
				}
				if csv && result != nil && !result.IsError {
					if result.Meta == nil {
						result.Meta = mcp.Meta{}
					}
					result.Meta["ouf/csvReview"] = analysisID
				}
				return result, structured, err
			}
			result, structured, err := invoke(ctx, c, server.manifestChecksum, args, service, maxObjects, maxBytes)
			if err == nil && analysisID != "" && (c.ToolName == "semantic.discovery.status" || c.ToolName == "semantic.discovery.candidates") {
				request, _ := input["requestId"].(string)
				if e := recordAnalysisRead(ctx, service, snapshot, analysisID, c.ToolName, request, result); e != nil {
					return analysisReadError(e), nil, nil
				}
			}
			return result, structured, err
		})
		return
	}
	if strings.HasPrefix(c.ToolName, "ouf.") {
		registerOperationalTool(server, c, service)
		return
	}
	if c.CapabilityID == "urban.object.search" {
		registerObjectSearchTool(server, c, service)
		return
	}
	var inputSchema jsonschema.Schema
	if err := json.Unmarshal(c.InputSchema, &inputSchema); err != nil {
		panic(err)
	}
	addWorkflowTool(server, &mcp.Tool{Name: c.ToolName, Description: c.Description(), InputSchema: &inputSchema}, func(ctx context.Context, req *mcp.CallToolRequest, input relatedSearchInput) (*mcp.CallToolResult, any, error) {
		if manifest.CSVPublicLinksEnabled() {
			raw := req.Params.Arguments
			var fields map[string]json.RawMessage
			if !analysis.ValidEvidenceJSON(raw) || json.Unmarshal(raw, &fields) != nil {
				return errorResult("INVALID_TOOL_ARGUMENTS", false), nil, nil
			}
			if fields["canonicalType"] != nil {
				return invoke(ctx, c, server.manifestChecksum, raw, service, 1, 4096)
			}
		}
		args, _ := json.Marshal(input)
		return invoke(ctx, c, server.manifestChecksum, args, service, 200, 1<<20)
	})
}

func registerObjectSearchTool(server *workflowServer, c manifest.Capability, service *orchestration.Service) {
	var inputSchema jsonschema.Schema
	if err := json.Unmarshal(c.InputSchema, &inputSchema); err != nil {
		panic(err)
	}
	addWorkflowTool(server, &mcp.Tool{Name: c.ToolName, Description: c.Description(), InputSchema: &inputSchema, Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true}}, func(ctx context.Context, req *mcp.CallToolRequest, input objectSearchInput) (*mcp.CallToolResult, any, error) {
		if input.Type == "" && manifest.RowModelV2Enabled() {
			if !analysis.ValidEvidenceJSON(req.Params.Arguments) {
				return errorResult("INVALID_TOOL_ARGUMENTS", false), nil, nil
			}
			return invoke(ctx, c, server.manifestChecksum, req.Params.Arguments, service, 1, 4096)
		}
		args, _ := json.Marshal(input)
		result, structured, err := invoke(ctx, c, server.manifestChecksum, args, service, 100, 262144)
		if input.PublicationRef != "" && err == nil && result != nil && !result.IsError && ownerObject(result)["publicationRef"] != input.PublicationRef {
			return errorResult("OWNER_RESULT_INVALID", false), nil, nil
		}
		return result, structured, err
	})
}

func registerOperationalTool(server *workflowServer, c manifest.Capability, service *orchestration.Service) {
	var inputSchema jsonschema.Schema
	if err := json.Unmarshal(c.InputSchema, &inputSchema); err != nil {
		panic(err)
	}
	addWorkflowTool(server, &mcp.Tool{Name: c.ToolName, Description: c.Description(), InputSchema: &inputSchema}, func(ctx context.Context, req *mcp.CallToolRequest, input operationalInput) (*mcp.CallToolResult, any, error) {
		args, _ := json.Marshal(input)
		if c.CapabilityID == "ouf.operations.explain" {
			return invoke(ctx, c, server.manifestChecksum, args, service, 1, 128<<10)
		}
		result, structured, err := invoke(ctx, c, server.manifestChecksum, args, service, 200, 512<<10)
		if c.ToolName != "ouf.ingestion.status" || err != nil || result == nil || result.IsError {
			return result, structured, err
		}
		var selectors nextstep.Object
		_ = json.Unmarshal(req.Params.Arguments, &selectors)
		out := ownerObject(result)
		if out["schema"] != sourceAPIConversation {
			out = nativeAPIIngestion(c.ToolName, selectors, out, time.Now(), server.waits.maxSeconds)
		}
		if out == nil && selectors["runId"] == nil && selectors["publicationRef"] == nil && selectors["publicationId"] == nil {
			return result, structured, err
		}
		if out == nil || !apiConversationMatches(selectors, out) {
			return errorResult("OWNER_RESULT_INVALID", false), nil, nil
		}
		return sourceAPIResult(out), nil, nil
	})
}

// Measure both the incoming arguments (before schema validation) and the
// serialized arguments sent to the Gateway, which may contain JSON escapes.
func exceedsOnboardingArgumentLimit(c manifest.Capability, size int) bool {
	if c.NextPolicy == "sourceAPI" {
		var limits struct{ MaxArgumentsBytes int }
		return json.Unmarshal(c.OperationalLimits, &limits) != nil || size > limits.MaxArgumentsBytes
	}
	switch c.CapabilityID {
	case "ouf.managed-source.onboarding.create", "ouf.managed-source.onboarding.review.prepare":
		var limits struct{ MaxArgumentsBytes int }
		return json.Unmarshal(c.OperationalLimits, &limits) != nil || size > limits.MaxArgumentsBytes
	}
	return false
}

func invoke(ctx context.Context, c manifest.Capability, checksum string, args []byte, service *orchestration.Service, maxObjects, maxBytes int) (out *mcp.CallToolResult, structured any, outErr error) {
	return invokeBound(ctx, c, checksum, args, service, maxObjects, maxBytes, nil)
}

func invokeBound(ctx context.Context, c manifest.Capability, checksum string, args []byte, service *orchestration.Service, maxObjects, maxBytes int, bind func(json.RawMessage) (json.RawMessage, error)) (out *mcp.CallToolResult, structured any, outErr error) {
	identity, ok := ctx.Value(identityKey{}).(requestIdentity)
	if !ok {
		return errorResult("UNAUTHENTICATED", false), nil, nil
	}
	if len(c.AllowedActors) > 0 && !slices.Contains(c.AllowedActors, identity.ActorType) {
		return governedCallErrorResult(&orchestration.AuthorizationDeniedError{ReasonCode: "ACTOR_NOT_ALLOWED"}), nil, nil
	}
	if c.RequiredScope != "" && !slices.Contains(identity.Scopes, c.RequiredScope) {
		return governedCallErrorResult(&orchestration.AuthorizationDeniedError{ReasonCode: "SCOPE_MISSING"}), nil, nil
	}
	if identity.CorrelationID == "" {
		identity.CorrelationID = uuid.NewString()
	}
	if identity.IdempotencyKey == "" {
		identity.IdempotencyKey = uuid.NewString()
	}
	if orchestration.IsOperationalControlRead(c.CapabilityID, c.OperationClass) {
		maxObjects = 100
	}
	if exceedsOnboardingArgumentLimit(c, len(args)) {
		return errorResult("INVALID_TOOL_ARGUMENTS", false), nil, nil
	}
	argumentLimit := 65536
	if len(args) > argumentLimit && orchestration.IsValueMapProposal(c.CapabilityID, args) {
		argumentLimit = maxValueMapArgumentsBytes
	}
	if (isSemanticProposalCapability(c.CapabilityID) || isSourceRevisionCapability(c.CapabilityID) || c.CapabilityID == "ouf.managed-source.onboarding.read") && len(args) > argumentLimit {
		return errorResult("OWNER_COMMAND_ARGUMENTS_TOO_LARGE", false), nil, nil
	}
	authorizationCapability, resource, err := ingestionReadAuthorization(c, args, identity.TenantID)
	csvRows := c.ToolName == "urban.object.search" && manifest.RowModelV2Enabled()
	csvLinks := c.ToolName == "urban.object.related_search" && manifest.CSVPublicLinksEnabled()
	if csvRows || csvLinks {
		var selector struct{ SourceID, CanonicalType string }
		if json.Unmarshal(args, &selector) == nil && selector.CanonicalType != "" {
			resource = orchestration.ResourceContext{TenantID: identity.TenantID, Attributes: map[string]string{"sourceRef": selector.SourceID}}
		} else {
			csvRows, csvLinks = false, false
		}
	}
	if c.CapabilityID == orchestration.HandoffIssueCapability {
		authorizationCapability = c.RequiredAuthorization
	}
	if c.CapabilityID == "ouf.managed-source.preview" {
		authorizationCapability, resource, err = managedProfileJobAuthorization(c, args, identity.TenantID)
	}
	if c.CapabilityID == doubtsCapability {
		// No single source here. The owner applies source and label to every column.
		authorizationCapability = c.RequiredAuthorization
		resource = orchestration.ResourceContext{ResourceType: "codelist-doubt", TenantID: identity.TenantID, OwnerFiltered: true}
	}
	if isAcquisitionRead(c.CapabilityID) {
		authorizationCapability, resource, err = acquisitionReadAuthorization(c, args, identity.TenantID)
	}
	if isSemanticProposalCapability(c.CapabilityID) {
		authorizationCapability, resource, err = semanticProposalAuthorization(c, args, identity.TenantID)
		if c.OperationClass == "COMMAND" {
			var command struct {
				CommandKey string `json:"commandKey"`
			}
			if parseErr := json.Unmarshal(args, &command); parseErr != nil || command.CommandKey == "" {
				return errorResult("SEMANTIC_COMMAND_KEY_REQUIRED", false), nil, nil
			}
			identity.IdempotencyKey = command.CommandKey
		}
	}
	if isSourceReviewCapability(c.CapabilityID) {
		authorizationCapability, resource, err = sourceReviewAuthorization(c, args, identity.TenantID)
	}
	if isSourcePreparationCapability(c.CapabilityID) {
		var command struct {
			CommandKey string `json:"commandKey"`
		}
		if parseErr := json.Unmarshal(args, &command); parseErr != nil || command.CommandKey == "" {
			return errorResult("SOURCE_REVIEW_COMMAND_KEY_REQUIRED", false), nil, nil
		}
		identity.IdempotencyKey = command.CommandKey
	}
	if err != nil {
		code := "INVALID_INGESTION_READ_CONTEXT"
		if c.CapabilityID == "ouf.managed-source.preview" {
			code = "INVALID_MANAGED_PROFILE_JOB_CONTEXT"
		}
		if isAcquisitionRead(c.CapabilityID) {
			code = "INVALID_ACQUISITION_READ_CONTEXT"
		}
		if isSemanticProposalCapability(c.CapabilityID) {
			code = "INVALID_SEMANTIC_PROPOSAL_CONTEXT"
		}
		if isSourceReviewCapability(c.CapabilityID) {
			code = "INVALID_SOURCE_REVIEW_CONTEXT"
		}
		return errorResult(code, false), nil, nil
	}
	timeout := 3 * time.Second
	if isAcquisitionRead(c.CapabilityID) || c.CapabilityID == doubtsCapability {
		timeout = 12 * time.Second
	}
	if isSourcePreparationCapability(c.CapabilityID) || c.CapabilityID == "ouf.managed-source.preview" || c.CapabilityID == "ouf.managed-source.onboarding.create" {
		timeout = 10 * time.Second
	}
	internalRead, _ := ctx.Value(internalWaitReadKey{}).(bool)
	machineRead, _ := ctx.Value(machineWaitReadKey{}).(bool)
	batchReview, _ := ctx.Value(batchReviewCallKey{}).(bool)
	in := orchestration.Invocation{MachineWaitRead: machineRead, InternalWaitRead: internalRead, AuthorizationCapabilityID: authorizationCapability, Resource: resource, Identity: identity.Identity, CapabilityID: c.CapabilityID, Owner: c.Owner, OperationClass: c.OperationClass, GatewayBindingRef: c.GatewayBindingRef, ManifestChecksum: checksum, Arguments: args, IdempotencyKey: identity.IdempotencyKey, CorrelationID: identity.CorrelationID, Window: orchestration.AdmissionWindow, Timeout: timeout, RetryThreshold: orchestration.AdmissionRetryThreshold, Maximum: orchestration.Cost{ToolCalls: 1, DistinctObjects: int64(maxObjects), ResultBytes: int64(maxBytes)}}
	if c.ToolName == "semantic.proposal.read" && c.OperationClass == "READ" &&
		(batchReview || internalRead && analysis.CanonicalUUID(resource.ResourceID)) {
		in.BudgetProfile = orchestration.ReviewBatchReadBudgetProfile
		in.Maximum.DistinctObjects = orchestration.ReviewBatchPageSize
	}
	if c.ToolName == "semantic.discovery.adopt" {
		return callDiscoveryAdoption(ctx, service, in), nil, nil
	}
	in.CSVReceiptRead = csvRows || csvLinks
	in.BindFileReview = bind
	result, err := service.Call(ctx, in)
	// Restart only a scoped UDP read. A resumed wait already spent its immediate retry.
	if err == nil && !result.Replay && (csvRows || csvLinks) && !internalRead && !machineRead && result.Problem != nil && (result.Problem.Status == 404 || result.Problem.Status == 409) && result.Problem.RetryAfter == "" && ctx.Err() == nil {
		// A new read needs a fresh admission. Replaying the failed receipt cannot observe a newer generation.
		in.IdempotencyKey = uuid.NewString()
		result, err = service.Call(ctx, in)
	}
	defer func() { attachObservation(out, result.Observation) }()
	if err != nil {
		return governedCallErrorResult(err), nil, nil
	}
	if result.Replay {
		if csvLinks || csvRows {
			return errorResult("OWNER_RESULT_INVALID", false), nil, nil
		}
		return replayResult(c, args, result), nil, nil
	}
	if csvLinks {
		if p := result.Problem; p != nil {
			code := "OWNER_RESULT_INVALID"
			switch {
			case p.Status == 400:
				code = "INVALID_TOOL_ARGUMENTS"
			case p.Status == 403:
				return errorResult("NOT_AUTHORIZED", false), nil, nil
			case p.Status == 404:
				code = nextstep.CSVGenerationNotVisible
			case p.Status == 409:
				code = nextstep.CSVGenerationChanged
			case p.Status >= 500 && p.Status < 600:
				code = "OWNER_REQUEST_FAILED"
			}
			return ownerProblemAt(&orchestration.Problem{Status: p.Status, Code: code, RetryAfter: p.RetryAfter}, nil, result.Observation.At), nil, nil
		}
		if !validCSVLinks(result.Body) {
			return errorResult("OWNER_RESULT_INVALID", false), nil, nil
		}
	}
	if c.CapabilityID == "ouf.managed-source.onboarding.review.prepare" && len(result.Body) != 0 {
		var reply struct{ RowModelBinding json.RawMessage }
		if json.Unmarshal(result.Body, &reply) == nil && reply.RowModelBinding != nil {
			return errorResult("OWNER_RESULT_INVALID", false), nil, nil
		}
	}
	if c.ToolName == "urban.object.search" && manifest.RowModelV2Enabled() {
		var selector struct{ CanonicalType, PublicationRef string }
		if json.Unmarshal(args, &selector) == nil && selector.CanonicalType != "" {
			if p := result.Problem; p != nil && (p.Status == 404 || p.Status == 409) {
				code := nextstep.CSVGenerationChanged
				if p.Status == 404 {
					code = nextstep.CSVGenerationNotVisible
				}
				return ownerProblemAt(&orchestration.Problem{Status: p.Status, Code: code, RetryAfter: p.RetryAfter}, nil, result.Observation.At), nil, nil
			}
			if result.Problem == nil {
				body, ok := csvReceipt(result.Body, selector.PublicationRef)
				if !ok {
					return errorResult("OWNER_RESULT_INVALID", false), nil, nil
				}
				result.Body = body
			}
		}
	}
	if p := result.Problem; p != nil && (p.Code == analysis.ErrServiceCredential.Error() || p.Code == analysis.ErrCSVShape.Error() || p.Code == analysis.ErrUnavailable.Error()) {
		return errorResult(p.Code, false), nil, nil
	}
	if denial := ownerDenialResult(result.Problem, c.RequiredAuthorization); denial != nil {
		return denial, nil, nil
	}
	if result.Problem != nil {
		if c.CapabilityID == orchestration.HandoffIssueCapability && (result.Problem.Status == http.StatusNotFound || result.Problem.Status == http.StatusMethodNotAllowed) {
			return errorResult("HANDOFF_DEADLINE_REQUIRED", false), nil, nil
		}
		if c.CapabilityID == "ouf.onboarding.revision.prepare" && result.Problem.Status == http.StatusUnprocessableEntity && result.Problem.Code == "ONB_REVISION_CSV_INCOMPATIBLE" {
			return revisionCSVError(result.Body), nil, nil
		}
		problem := result.Problem
		if batchReview {
			return batchReviewProblem(problem, result.Body, result.Observation.At), nil, nil
		}
		if projected := reviewBatchProblem(c.ToolName, problem, result.Body); projected != nil {
			return projected, nil, nil
		}
		if projected := onboardingProblem(c.ToolName, problem, result.Body); projected != nil {
			return projected, nil, nil
		}
		if isValueTypeTool(c.ToolName) && (problem.Status == http.StatusBadRequest || problem.Status == http.StatusUnprocessableEntity) {
			// Owner validation details can contain source data. Preserve the
			// stable problem fields and the existing error envelope.
			problem = &orchestration.Problem{Status: problem.Status, Code: problem.Code, RetryAfter: problem.RetryAfter}
			if problem.Code == "" {
				problem.Code = "OWNER_ARGUMENTS_REJECTED"
			}
		}
		return ownerProblemAt(problem, result.Body, result.Observation.At), nil, nil
	}
	if c.ToolName == "source.file.preview" {
		body, err := projectUnitPreview(args, result.Body)
		if err != nil {
			return errorResult("OWNER_RESULT_INVALID", false), nil, nil
		}
		if err := recordBatchUnitPreview(ctx, service.Admission, args, body); err != nil {
			return analysisReadError(err), nil, nil
		}
		result.Body = body
	} else if c.ToolName == "source.file.profile" || c.ToolName == "source.file.upload" || c.ToolName == "source.file.upload.status" {
		body, err := projectFileProfile(result.Body)
		if err != nil {
			return errorResult("OWNER_RESULT_INVALID", false), nil, nil
		}
		result.Body = body
	}
	if isSourceAPITransitionTool(c.ToolName) {
		var err error
		result.Body, err = projectAPITransition(c.ToolName, args, result.Body)
		if err != nil {
			return errorResult("OWNER_RESULT_INVALID", false), nil, nil
		}
	}
	content := ownerContent(result.Body, result.RetryAfter)
	if content.IsError {
		return content, nil, nil
	}
	if isSourceRevisionCapability(c.CapabilityID) {
		return content, json.RawMessage(result.Body), nil
	}
	return content, nil, nil
}

var onboardingReaderCode = regexp.MustCompile(`^[A-Z][A-Z0-9_]{0,63}$`)
var onboardingSourceID = regexp.MustCompile(`^[A-Za-z0-9_.:-]{1,160}$`)

type readerDiagnostic struct {
	FieldName         string   `json:"fieldName"`
	Transform         string   `json:"transform"`
	AllowedTransforms []string `json:"allowedTransforms"`
}

// Only schema names and array indices can be returned in a diagnostic pointer.
var identityPath = regexp.MustCompile(`^/executionProposal(/(udp|resolution|strategyId|strategyVersion|policyRef|governedIdentity|ref|version|tenantId|canonicalClass|sourceId|maxCandidates|allowAutoNew|signals|sufficientRules|distinctRules|category|id|semanticRef|comparator|excludesOnDisagreement|uniqueWithinScope|assertionRef|signalIds|semanticPublicationSetRef|materialization|properties|propertyIri|0|[1-9][0-9]*))*$`)

func propertyIRI(value string) bool {
	if utf8.RuneCountInString(value) > 2048 || strings.ContainsAny(value, "<>\"{}|\\^`") || strings.IndexFunc(value, func(r rune) bool {
		return unicode.IsControl(r) || unicode.IsSpace(r)
	}) >= 0 {
		return false
	}
	if _, err := url.PathUnescape(value); err != nil {
		return false
	}
	iri, err := url.Parse(value)
	return err == nil && iri.IsAbs() && len(value) > len(iri.Scheme)+1
}

func projectIdentityProblem(body []byte, out map[string]any) bool {
	var fields map[string]json.RawMessage
	if json.Unmarshal(body, &fields) != nil || fields == nil {
		return false
	}
	if _, typed := fields["constraint"]; !typed {
		return true // Pre-59b owner.
	}
	var constraint, path string
	if json.Unmarshal(fields["constraint"], &constraint) != nil || json.Unmarshal(fields["path"], &path) != nil ||
		len(path) > 512 || !identityPath.MatchString(path) {
		return false
	}
	if _, known := nextstep.IdentityConstraintMessage(constraint); !known {
		return false
	}
	out["constraint"], out["path"] = constraint, path

	needsProperties := slices.Contains([]string{"SIGNAL_NOT_MAPPED", "SIGNAL_DUPLICATE", "SIGNAL_FLAGS", "SIGNAL_COMPARATOR", "SIGNAL_SEMANTIC_REF", "SIGNALS_INCOMPLETE"}, constraint)
	if needsProperties || fields["propertyIris"] != nil || fields["propertyCount"] != nil {
		var iris []string
		var count *int
		if json.Unmarshal(fields["propertyIris"], &iris) != nil || iris == nil || len(iris) > 64 ||
			json.Unmarshal(fields["propertyCount"], &count) != nil || count == nil || *count < len(iris) {
			return false
		}
		for _, iri := range iris {
			if !propertyIRI(iri) {
				return false
			}
		}
		out["propertyIris"], out["propertyCount"] = iris, *count
	}
	if fields["expectedSignals"] != nil || constraint == "SIGNALS_INCOMPLETE" || constraint == "SIGNAL_COMPARATOR" || constraint == "SIGNAL_SEMANTIC_REF" {
		var signals []map[string]string
		if json.Unmarshal(fields["expectedSignals"], &signals) != nil || signals == nil || len(signals) > 64 {
			return false
		}
		for _, signal := range signals {
			id := signal["id"]
			set, ok := strings.CutPrefix(signal["semanticRef"], id+"@")
			if len(signal) != 3 || !ok || !propertyIRI(id) || len(set) != 36 || uuid.Validate(set) != nil ||
				!slices.Contains([]string{"CONCEPT", "TEXT_V1", "DECIMAL_V1", "JSON_V1"}, signal["comparator"]) {
				return false
			}
		}
		out["expectedSignals"] = signals
	}
	if fields["ruleIds"] != nil || constraint == "RULE_DUPLICATE" || constraint == "RULE_MEMBERS" || constraint == "DISTINCT_RULE_MEMBERS" {
		var ids []string
		if json.Unmarshal(fields["ruleIds"], &ids) != nil || ids == nil || len(ids) > 32 {
			return false
		}
		for _, id := range ids {
			if strings.TrimSpace(id) == "" || utf8.RuneCountInString(id) > 2048 || strings.IndexFunc(id, unicode.IsControl) >= 0 {
				return false
			}
		}
		out["ruleIds"] = ids
	}
	return true
}

func projectAcquisitionLimit(body []byte, out map[string]any, code string) bool {
	var problem struct {
		Limit               string `json:"limit"`
		Observed            *int64 `json:"observed"`
		Ceiling             *int64 `json:"ceiling"`
		InstallationMaximum *int64 `json:"installationMaximum"`
	}
	if json.Unmarshal(body, &problem) != nil || !nextstep.AcquisitionLimit(problem.Limit) || problem.Observed == nil || *problem.Observed < 0 {
		return false
	}
	out["limit"], out["observed"] = problem.Limit, *problem.Observed
	if code == "ONB_ACQUISITION_LIMIT_BELOW_PROFILE" {
		if problem.Ceiling == nil || *problem.Ceiling < 1 || *problem.Ceiling < *problem.Observed {
			return false
		}
		out["ceiling"] = *problem.Ceiling
	} else {
		if problem.InstallationMaximum == nil || *problem.InstallationMaximum < 1 || *problem.Observed <= *problem.InstallationMaximum {
			return false
		}
		out["installationMaximum"] = *problem.InstallationMaximum
	}
	return true
}

var batchContextRef = regexp.MustCompile(`^[a-f0-9]{64}$`)

// Decode fields independently. Neither public representation may contain raw
// owner text, even if one of the typed fields is malformed.
func reviewBatchProblem(tool string, p *orchestration.Problem, body []byte) *mcp.CallToolResult {
	if p == nil || (tool != "semantic.approval.request" && tool != "semantic.proposal.read") || !strings.HasPrefix(p.Code, "SEM_REVIEW_BATCH_") {
		return nil
	}
	if !onboardingReaderCode.MatchString(p.Code) {
		return errorResult("OWNER_PROBLEM_INVALID", false)
	}
	out := map[string]any{"code": p.Code, "status": p.Status}
	projectReviewProblem(out, body)
	return workflowError(out)
}

func projectReviewProblem(out nextstep.Object, body []byte) {
	var fields map[string]json.RawMessage
	if json.Unmarshal(body, &fields) != nil {
		return
	}
	readString := func(raw json.RawMessage) string {
		var value string
		if json.Unmarshal(raw, &value) != nil {
			return ""
		}
		return value
	}
	isID := func(id string) bool { return len(id) == 36 && uuid.Validate(id) == nil }
	version := func(raw json.RawMessage) (int64, bool) {
		var n *int64
		if json.Unmarshal(raw, &n) != nil || n == nil || *n < 0 || *n > 1<<53-1 {
			return 0, false
		}
		return *n, true
	}
	for _, key := range []string{"reviewBatchId", "successorBatchId", "revisionId", "validationRunId"} {
		if id := readString(fields[key]); isID(id) {
			out[key] = id
		}
	}
	if ref := readString(fields["reviewContextRef"]); batchContextRef.MatchString(ref) {
		out["reviewContextRef"] = ref
	}
	if n, ok := version(fields["expectedRowVersion"]); ok {
		out["expectedRowVersion"] = n
	}
	switch typ := readString(fields["artifactType"]); typ {
	case "CLASS", "PROPERTY", "RELATIONSHIP", "CONCEPT", "VOCABULARY", "DATATYPE", "VALUE_MAP", "ONTOLOGY":
		out["artifactType"] = typ
	}
	switch state := readString(fields["state"]); state {
	case "COLLECTING", "UNDER_REVIEW", "DECIDED", "EXPIRED", "DISCARDED", "NONE":
		out["state"] = state
	}
	var rows []json.RawMessage
	if json.Unmarshal(fields["items"], &rows) == nil && rows != nil && len(rows) <= 100 {
		items := make([]any, 0, len(rows))
		for _, raw := range rows {
			var row map[string]json.RawMessage
			if json.Unmarshal(raw, &row) != nil {
				continue
			}
			id := readString(row["revisionId"])
			n, ok := version(row["rowVersion"])
			if !isID(id) || !ok {
				continue
			}
			switch reason := readString(row["reason"]); reason {
			case "ROW_VERSION_CHANGED", "VALIDATION_NOT_CURRENT", "NOT_DRAFT", "UNRESOLVED_DEPENDENCY":
				item := nextstep.Object{"revisionId": id, "reason": reason, "rowVersion": n}
				for _, key := range []string{"position", "expectedRowVersion"} {
					if value, ok := version(row[key]); ok {
						item[key] = value
					}
				}
				for _, key := range []string{"validationRunId", "discoveryRequestId"} {
					if value := readString(row[key]); isID(value) {
						item[key] = value
					}
				}
				switch state := readString(row["itemState"]); state {
				case "COLLECTED", "NOT_READY", "UNDER_REVIEW", "PUBLISHED", "CHANGES_REQUESTED", "REJECTED", "EXPIRED":
					item["itemState"] = state
				}
				items = append(items, item)
			}
		}
		out["items"] = items
	}
}

// Each Onboarding refusal has its own public diagnostic. Never include the
// owner's free-form problem detail, even on an internal review failure.
func permissionApplicationRejection(problem *orchestration.Problem) bool {
	switch problem.Status {
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusRequestTimeout, http.StatusTooEarly, http.StatusTooManyRequests:
		return false
	}
	return problem.Status == http.StatusBadRequest || problem.Status == http.StatusUnprocessableEntity ||
		(problem.Status >= 400 && problem.Status < 500 && (strings.HasPrefix(problem.Code, "AUTH_") || strings.HasPrefix(problem.Code, "ONB_")))
}

func revisionPrecondition() nextstep.Object {
	return nextstep.ManualBlock("ONB_REVISION_PRECONDITION", "La versione della fonte non corrisponde più a quella prevista. Prima di preparare la revisione serve rileggere la fonte aggiornata. Vuoi rileggerla?", "AGENT")
}

func onboardingProblem(tool string, p *orchestration.Problem, body []byte) *mcp.CallToolResult {
	out := map[string]any{"code": p.Code, "Status": p.Status}
	var fields struct {
		MissingSections []any  `json:"missingSections"`
		Index           *int   `json:"index"`
		SemanticRef     string `json:"semanticRef"`
	}
	switch {
	case tool == "authorization.permissions.propose" && permissionApplicationRejection(p):
		var rejection struct {
			ProposalID   string
			State        string
			Status       json.RawMessage
			ApprovalPath string
			ReviewURL    string
			ExpiresAt    string
			Violations   []struct {
				Role                     string `json:"role,omitempty"`
				GrantID                  string `json:"grantId,omitempty"`
				CapabilityID             string `json:"capabilityId,omitempty"`
				Field                    string `json:"field,omitempty"`
				MissingResourceAttribute string `json:"missingResourceAttribute,omitempty"`
			} `json:"violations"`
		}
		out["applicationRejection"] = true
		if json.Unmarshal(body, &rejection) == nil {
			if rejection.ProposalID != "" {
				out["proposalId"] = rejection.ProposalID
				state := rejection.State
				if state == "" {
					_ = json.Unmarshal(rejection.Status, &state)
				}
				out["state"], out["approvalPath"] = state, rejection.ApprovalPath
				out["reviewUrl"], out["expiresAt"] = rejection.ReviewURL, rejection.ExpiresAt
			}
			if p.Code == "AUTH_GRANT_CONSTRAINTS_INAPPLICABLE" && rejection.Violations != nil {
				out["violations"] = rejection.Violations
			}
		}
	case tool == "source.onboarding.review.prepare" && p.Status == 422 && p.Code == "ONB_GOVERNED_IDENTITY_INVALID":
		if !projectIdentityProblem(body, out) {
			return errorResult("OWNER_PROBLEM_INVALID", false)
		}
	case tool == "source.onboarding.review.prepare" && p.Status == 422 && (p.Code == "ONB_ACQUISITION_LIMIT_BELOW_PROFILE" || p.Code == "ONB_ACQUISITION_LIMIT_INSTALLATION_EXCEEDED"):
		if !projectAcquisitionLimit(body, out, p.Code) {
			return errorResult("OWNER_PROBLEM_INVALID", false)
		}
	case tool == "source.onboarding.review.prepare" && p.Status == 422 && p.Code == "ONB_EXECUTION_PROPOSAL_REQUIRED":
		if json.Unmarshal(body, &fields) != nil {
			return errorResult("OWNER_PROBLEM_INVALID", false)
		}
		out["missingSections"] = nextstep.ProposalSections(fields.MissingSections)
	case tool == "source.onboarding.create" && p.Status == 422 && p.Code == "ONB_SEMANTIC_REF_FORM_INVALID":
		if json.Unmarshal(body, &fields) != nil || fields.Index == nil || *fields.Index < 0 {
			return errorResult("OWNER_PROBLEM_INVALID", false)
		}
		out["index"] = *fields.Index
	case tool == "source.onboarding.review.prepare" && p.Status == 422 && p.Code == "ONB_SEMANTIC_REF_VERSION_MISMATCH":
		if json.Unmarshal(body, &fields) != nil || fields.SemanticRef == "" {
			return errorResult("OWNER_PROBLEM_INVALID", false)
		}
		out["semanticRef"] = fields.SemanticRef
	case tool == "source.onboarding.create" && p.Status == 422 && p.Code == "ONB_READER_UNSUPPORTED",
		tool == "source.onboarding.review.prepare" && p.Status == 422 && p.Code == "ONB_DATATYPE_UNRESOLVED",
		tool == "source.onboarding.create" && p.Status == 409 && p.Code == "ONB_REVISION_ASSET_SOURCE_CONFLICT":
		var problem struct {
			Fields        []readerDiagnostic `json:"fields"`
			FieldName     string             `json:"fieldName"`
			Resolutions   []string           `json:"resolutions"`
			BoundSourceID string             `json:"boundSourceId"`
		}
		if json.Unmarshal(body, &problem) != nil {
			return errorResult("OWNER_PROBLEM_INVALID", false)
		}
		if p.Status == 422 && problem.Fields != nil {
			for _, f := range problem.Fields {
				if f.FieldName == "" || utf8.RuneCountInString(f.FieldName) > 256 || !onboardingReaderCode.MatchString(f.Transform) || f.AllowedTransforms == nil ||
					slices.ContainsFunc(f.AllowedTransforms, func(reader string) bool { return !onboardingReaderCode.MatchString(reader) }) {
					return errorResult("OWNER_PROBLEM_INVALID", false)
				}
			}
			out["fields"] = problem.Fields
		}
		if p.Code == "ONB_READER_UNSUPPORTED" {
			if problem.Fields == nil {
				if problem.FieldName == "" {
					return errorResult("OWNER_PROBLEM_INVALID", false)
				}
				out["fieldName"] = problem.FieldName // Pre-52d owner.
			}
			break
		}
		actions := slices.DeleteFunc(problem.Resolutions, func(action string) bool {
			return action != "CREATE_REVISION" && action != "UPLOAD_NEW_FILE" && !(p.Code == "ONB_DATATYPE_UNRESOLVED" && action == "REPLACE_DRAFT")
		})
		if len(actions) > 0 {
			out["resolutions"] = actions
		}
		if slices.Contains(actions, "CREATE_REVISION") && onboardingSourceID.MatchString(problem.BoundSourceID) {
			out["boundSourceId"] = problem.BoundSourceID
		}
	case tool == "source.onboarding.revision.prepare" && p.Status == http.StatusPreconditionFailed:
		out["code"], out["next"] = "ONB_REVISION_PRECONDITION", revisionPrecondition()
	case tool == "source.onboarding.create" && p.Status == 412 && p.Code == "ONB_REVIEW_STALE_VERSION":
	case tool == "source.onboarding.review.prepare" && p.Status == 500 && p.Code == "ONB_REVIEW_INTERNAL_ERROR":
	default:
		return nil
	}
	return workflowError(out)
}

// Keep successful response bytes intact for receipt validation and evidence.
func ownerContent(body []byte, header string) *mcp.CallToolResult {
	content := &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: string(body)}}}
	if header != "" {
		due, valid := orchestration.OwnerDue(nil, time.Now(), time.Time{}, header)
		if !valid {
			return errorResult("OWNER_PROBLEM_INVALID", false)
		}
		content.Meta = mcp.Meta{"ouf/ownerNotBefore": due.UTC().Format(time.RFC3339Nano)}
	}
	return content
}

func ownerProblemResult(problem *orchestration.Problem, body []byte) *mcp.CallToolResult {
	return ownerProblemAt(problem, body, time.Now())
}

func ownerProblemAt(problem *orchestration.Problem, body []byte, now time.Time) *mcp.CallToolResult {
	if projected := unitProblem(problem, body); projected != nil {
		return projected
	}
	// Only typed timing fields may accompany an owner problem on the retry rail.
	type timing struct {
		Retryable         *bool      `json:"retryable,omitempty"`
		PollAfterSeconds  *int       `json:"pollAfterSeconds,omitempty"`
		RetryAfterSeconds *int       `json:"retryAfterSeconds,omitempty"`
		NotBefore         *time.Time `json:"notBefore,omitempty"`
		NextAttemptAt     *time.Time `json:"nextAttemptAt,omitempty"`
		WaitUntil         *time.Time `json:"waitUntil,omitempty"`
		Deadline          *time.Time `json:"deadline,omitempty"`
		ExpiresAt         *time.Time `json:"expiresAt,omitempty"`
		CreatedAt         *time.Time `json:"createdAt,omitempty"`
		StartedAt         *time.Time `json:"startedAt,omitempty"`
		BudgetDeadline    *time.Time `json:"budgetDeadline,omitempty"`
	}
	var flags timing
	if json.Valid(body) && json.Unmarshal(body, &flags) != nil {
		return errorResult("OWNER_PROBLEM_INVALID", false)
	}
	// Preserve the lower bound of the whole error (including a nested receipt)
	// while exposing only typed fields from the owner's body.
	var obs map[string]any
	if !json.Valid(body) || json.Unmarshal(body, &obs) == nil {
		at, valid := orchestration.OwnerDue(obs, now, time.Time{}, problem.RetryAfter)
		if !valid {
			return errorResult("OWNER_PROBLEM_INVALID", false)
		}
		if at.After(now) {
			flags.NotBefore = &at
		}
	}
	projected := struct {
		Status        int
		Code          string
		PolicyVersion *int64 `json:"policyVersion,omitempty"`
		timing
	}{problem.Status, chatProblemCode(problem.Code), problem.PolicyVersion, flags}
	if projected.Code == "" {
		projected.Code = "OWNER_REQUEST_FAILED"
	}
	raw, _ := json.Marshal(projected)
	return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: string(raw)}}, IsError: true}
}

// invalidArgumentsResult names the rejected arguments so that the agent can
// correct its own request (D-155).
func invalidArgumentsResult(problems map[string]any) *mcp.CallToolResult {
	if len(problems) == 0 {
		return errorResult("INVALID_TOOL_ARGUMENTS", false)
	}
	body, _ := json.Marshal(map[string]any{"code": "INVALID_TOOL_ARGUMENTS", "retryable": false, "invalidArguments": problems})
	return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: string(body)}}, IsError: true}
}

func errorResult(code string, retryable bool) *mcp.CallToolResult {
	body, _ := json.Marshal(unavailableResult{Code: code, Retryable: retryable})
	return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: string(body)}}, IsError: true}
}

// Project only schema differences from the owner, in the reported order.
func revisionCSVError(body []byte) *mcp.CallToolResult {
	var problem struct {
		Code        string `json:"code"`
		Diagnostics []struct {
			Code     string          `json:"code"`
			Column   *string         `json:"column"`
			Expected json.RawMessage `json:"expected"`
			Actual   json.RawMessage `json:"actual"`
		} `json:"diagnostics"`
	}
	if json.Unmarshal(body, &problem) != nil || len(problem.Diagnostics) == 0 {
		return errorResult("SOURCE_REVISION_DIAGNOSTICS_INVALID", false)
	}
	for _, d := range problem.Diagnostics {
		if d.Code == "" {
			return errorResult("SOURCE_REVISION_DIAGNOSTICS_INVALID", false)
		}
		for _, value := range []json.RawMessage{d.Expected, d.Actual} {
			if len(value) > 0 && (value[0] == '{' || value[0] == '[') {
				return errorResult("SOURCE_REVISION_DIAGNOSTICS_INVALID", false)
			}
		}
	}
	filtered, _ := json.Marshal(problem)
	return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: string(filtered)}}, IsError: true}
}

func registerUnavailableTool(server *workflowServer, c manifest.Capability) {
	var inputSchema jsonschema.Schema
	if err := json.Unmarshal(c.InputSchema, &inputSchema); err != nil {
		panic(fmt.Sprintf("validated schema for %s cannot be decoded: %v", c.ToolName, err))
	}
	addWorkflowTool(server, &mcp.Tool{Name: c.ToolName, Description: c.Description(), InputSchema: &inputSchema}, func(context.Context, *mcp.CallToolRequest, map[string]any) (*mcp.CallToolResult, any, error) {
		body, _ := json.Marshal(unavailableResult{Code: "MCP_1A_BACKEND_NOT_BOUND", Retryable: false})
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: string(body)}}, IsError: true}, nil, nil
	})
}

func modernOnly(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if r.Method != http.MethodPost {
			http.Error(w, "MCP modern profile accepts POST only", http.StatusMethodNotAllowed)
			return
		}
		if r.Header.Get("Mcp-Session-Id") != "" {
			http.Error(w, "transport sessions are disabled", http.StatusBadRequest)
			return
		}
		if r.Header.Get("Mcp-Protocol-Version") != ProtocolVersion {
			http.Error(w, "unsupported MCP protocol version", http.StatusBadRequest)
			return
		}
		if strings.TrimSpace(r.Header.Get("Mcp-Method")) == "" {
			http.Error(w, "missing Mcp-Method", http.StatusBadRequest)
			return
		}
		identity, err := verifiedGatewayIdentity(r)
		if err != nil {
			status := http.StatusBadRequest
			if errors.Is(err, orchestration.ErrUnauthorized) {
				status = http.StatusUnauthorized
			}
			http.Error(w, err.Error(), status)
			return
		}
		ctx := context.WithValue(r.Context(), identityKey{}, identity)
		ctx = context.WithValue(ctx, responseDeadlineKey{}, http.NewResponseController(w).SetWriteDeadline)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func verifiedGatewayIdentity(r *http.Request) (requestIdentity, error) {
	if r.Header.Get("X-OUF-Gateway-Verified") != "true" {
		return requestIdentity{}, orchestration.ErrUnauthorized
	}
	delegation := r.Header.Get("X-OUF-Delegation")
	if len(delegation) > 16384 || strings.ContainsAny(delegation, "\r\n") {
		return requestIdentity{}, errors.New("invalid delegation context")
	}
	startProof := r.Header.Values(analysis.BatchStartHeader)
	if len(startProof) > 1 || len(r.Header.Get(analysis.BatchStartHeader)) > 16384 {
		return requestIdentity{}, errors.New("invalid batch start context")
	}
	identity := requestIdentity{
		Identity: orchestration.Identity{
			Delegation:               delegation,
			ServicePrincipalID:       r.Header.Get("X-OUF-Service-Principal"),
			PrincipalID:              r.Header.Get("X-OUF-Principal-ID"),
			TenantID:                 r.Header.Get("X-OUF-Tenant-ID"),
			ActorType:                r.Header.Get("X-OUF-Actor-Type"),
			AuthenticationContextRef: r.Header.Get("X-OUF-Authentication-Context-Ref"),
			Issuer:                   r.Header.Get("X-OUF-Token-Issuer"),
			Audience:                 r.Header.Get("X-OUF-Token-Audience"),
			Scopes:                   strings.Fields(r.Header.Get("X-OUF-Granted-Scopes")),
		},
		CorrelationID:   r.Header.Get("X-Correlation-ID"),
		IdempotencyKey:  r.Header.Get("Idempotency-Key"),
		BatchStartProof: r.Header.Get(analysis.BatchStartHeader),
	}
	claims, err := trustedclaims.Read(r)
	if err != nil {
		return requestIdentity{}, errors.New("invalid trusted claims")
	}
	identity.Identity.Claims = claims
	return identity, nil
}
