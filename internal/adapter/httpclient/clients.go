package httpclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/contracts"
	"github.com/GioNob/ouf-mcp-server/internal/adapter/hostfiles"
	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/fileprivacy"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/GioNob/ouf-mcp-server/internal/probe"
	"github.com/GioNob/ouf-mcp-server/internal/recovery"
)

type AuthorizationClient struct {
	Endpoint    *url.URL
	Client      *http.Client
	TokenSource TokenSource
}

func NewAuthorization(endpoint string, token string) (*AuthorizationClient, error) {
	return NewAuthorizationWithTokenSource(endpoint, StaticTokenSource(token))
}
func NewAuthorizationWithTokenSource(endpoint string, source TokenSource) (*AuthorizationClient, error) {
	u, e := governed(endpoint)
	if e != nil {
		return nil, e
	}
	if source == nil {
		return nil, errors.New("workload token source is required")
	}
	return &AuthorizationClient{u, sharedClient(), source}, nil
}
func (c *AuthorizationClient) Authorize(ctx context.Context, in orchestration.AuthorizationRequest) (orchestration.AuthorizationDecision, error) {
	body, _ := json.Marshal(in)
	req, e := http.NewRequestWithContext(ctx, http.MethodPost, c.Endpoint.String(), bytes.NewReader(body))
	if e != nil {
		return orchestration.AuthorizationDecision{}, e
	}
	token, e := c.TokenSource.Token(ctx)
	if e != nil {
		var wait *csvTokenWait
		if errors.As(e, &wait) {
			return orchestration.AuthorizationDecision{}, &orchestration.AuthorityUnavailable{RetryAfter: wait.retryAfter}
		}
		return orchestration.AuthorizationDecision{}, e
	}
	headers(req, token, "", "", "")
	res, e := c.Client.Do(req)
	if e != nil {
		return orchestration.AuthorizationDecision{}, e
	}
	defer res.Body.Close()
	unavailable := &orchestration.AuthorityUnavailable{}
	if len(res.Header.Values("Retry-After")) == 1 {
		unavailable.RetryAfter = res.Header.Get("Retry-After")
	}
	if orchestration.ExchangeTransient(res.StatusCode, nil) {
		return orchestration.AuthorizationDecision{}, unavailable
	}
	if res.StatusCode/100 != 2 {
		return orchestration.AuthorizationDecision{}, errors.New("authorization service denied request")
	}
	var out orchestration.AuthorizationDecision
	if manifest.CodelistEnabled() && (in.Owner == "semantic" || in.Owner == "onboarding" || in.CapabilityID == "ouf.managed-source.onboarding.review.prepare" || in.CapabilityID == "ouf.managed-source.onboarding.create" || in.CapabilityID == "ouf.managed-source.onboarding.read" || in.CapabilityID == "ouf.managed-source.preview") {
		// A missing decision is different from a valid, explicit refusal.
		raw, err := io.ReadAll(io.LimitReader(res.Body, (64<<10)+1))
		if err != nil {
			return out, err
		}
		var wire struct{ Allowed *bool }
		if len(raw) > 64<<10 || !analysis.ValidEvidenceJSON(raw) || json.Unmarshal(raw, &wire) != nil || wire.Allowed == nil || json.Unmarshal(raw, &out) != nil || out.Allowed && strings.TrimSpace(out.DecisionRef) == "" {
			return orchestration.AuthorizationDecision{}, unavailable
		}
		return out, nil
	}
	e = json.NewDecoder(io.LimitReader(res.Body, 64<<10)).Decode(&out)
	return out, e
}

type GatewayClient struct {
	Endpoint         *url.URL
	Client           *http.Client
	TokenSource      TokenSource
	privateEndpoint  *url.URL
	exchangeEndpoint *url.URL
	exchangeRoutes   map[string]contracts.ExchangeRoute
	csvTokens        map[string]*ClientCredentialsTokenSource
}

var uploadID = regexp.MustCompile(`^file_[A-Za-z0-9_-]{1,128}$`)
var uploadHash = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
var uploadHandoff = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

type RecoveryClient struct {
	Endpoint    *url.URL
	Client      *http.Client
	TokenSource TokenSource
}

func NewRecovery(endpoint, token string) (*RecoveryClient, error) {
	return NewRecoveryWithTokenSource(endpoint, StaticTokenSource(token))
}
func NewRecoveryWithTokenSource(endpoint string, source TokenSource) (*RecoveryClient, error) {
	u, e := governed(endpoint)
	if e != nil {
		return nil, e
	}
	if source == nil {
		return nil, errors.New("workload token source is required")
	}
	return &RecoveryClient{u, sharedClient(), source}, nil
}
func recoveryTransport(err error) error {
	// A worker that is stopping leaves the attempt to the next cycle.
	if err != nil && !errors.Is(err, context.Canceled) && !orchestration.TransientTransport(err) {
		return orchestration.ErrTransportPermanent
	}
	return err
}

// readAnswer separates an answer damaged on its way, which can be asked for
// again, from a readable one of the wrong shape.
func readAnswer(body io.Reader, out any) error {
	err := json.NewDecoder(io.LimitReader(body, 64<<10)).Decode(out)
	var shape *json.UnmarshalTypeError
	if err == nil || errors.As(err, &shape) {
		return err
	}
	return fmt.Errorf("%w: %w", orchestration.ErrAnswerUnreadable, err)
}

func (c *RecoveryClient) QueryOutcome(ctx context.Context, in recovery.OwnerQuery) (recovery.OwnerEvidence, error) {
	body, _ := json.Marshal(in)
	req, e := http.NewRequestWithContext(ctx, http.MethodPost, c.Endpoint.String(), bytes.NewReader(body))
	if e != nil {
		return recovery.OwnerEvidence{}, recoveryTransport(e)
	}
	token, e := c.TokenSource.Token(ctx)
	if e != nil {
		var rejected credentialRejection
		if errors.As(e, &rejected) {
			logRejection(ctx, in.CapabilityID, c.Endpoint.Path, in.CorrelationID, rejected.status, recovery.ErrCredentialRejected)
			return recovery.OwnerEvidence{}, recovery.ErrCredentialRejected
		}
		var wait *csvTokenWait
		if errors.As(e, &wait) {
			return recovery.OwnerEvidence{}, probe.Failure{Err: wait, Hint: wait.retryAfter}
		}
		return recovery.OwnerEvidence{}, recoveryTransport(e)
	}
	headers(req, token, in.CorrelationID, "", "")
	res, e := c.Client.Do(req)
	if e != nil {
		return recovery.OwnerEvidence{}, recoveryTransport(e)
	}
	defer res.Body.Close()
	switch res.StatusCode {
	case http.StatusUnauthorized, http.StatusForbidden:
		logRejection(ctx, in.CapabilityID, c.Endpoint.Path, in.CorrelationID, res.StatusCode, recovery.ErrCredentialRejected)
		return recovery.OwnerEvidence{}, recovery.ErrCredentialRejected
	case http.StatusBadRequest, http.StatusNotFound, http.StatusMethodNotAllowed, http.StatusGone, http.StatusNotImplemented:
		logRejection(ctx, in.CapabilityID, c.Endpoint.Path, in.CorrelationID, res.StatusCode, recovery.ErrRouteUnavailable)
		return recovery.OwnerEvidence{}, recovery.ErrRouteUnavailable
	}
	if res.StatusCode/100 != 2 {
		return recovery.OwnerEvidence{}, probe.Failed(errors.New("owner recovery query rejected"), res.Header)
	}
	var out recovery.OwnerEvidence
	e = readAnswer(res.Body, &out)
	if e != nil {
		return out, probe.Failed(recoveryTransport(e), res.Header)
	}
	if out.Outcome == "UNKNOWN" && len(res.Header.Values("Retry-After")) == 1 {
		out.NotBefore, _ = orchestration.OwnerDue(nil, time.Now(), time.Time{}, res.Header.Get("Retry-After"))
	}
	return out, nil
}

func (c *GatewayClient) EnableCodelistGateway(raw string) error {
	u, err := governed(raw)
	if err != nil || u.Scheme != "https" || u.ForceQuery {
		return errors.New("MCP_CODELIST_GATEWAY_ENDPOINT requires a private HTTPS endpoint")
	}
	routes, err := contracts.MCPExchangeRoutes()
	if err != nil {
		return err
	}
	c.exchangeEndpoint, c.exchangeRoutes = u, routes
	return nil
}

func NewGateway(endpoint string, token string) (*GatewayClient, error) {
	return NewGatewayWithTokenSource(endpoint, StaticTokenSource(token))
}
func NewGatewayWithTokenSource(endpoint string, source TokenSource) (*GatewayClient, error) {
	u, e := governed(endpoint)
	if e != nil {
		return nil, e
	}
	if source == nil {
		return nil, errors.New("workload token source is required")
	}
	client := sharedClient()
	client.Transport.(*http.Transport).ResponseHeaderTimeout = manifest.GatewayTimeout
	return &GatewayClient{Endpoint: u, Client: client, TokenSource: source}, nil
}
func (c *GatewayClient) Execute(ctx context.Context, in orchestration.GatewayRequest, timeout time.Duration) (orchestration.GatewayResponse, error) {
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if in.CapabilityID == "ouf.managed-source.file.upload" && in.Upload == nil {
		var args map[string]string
		if json.Unmarshal(in.Arguments, &args) != nil || len(args) != 1 || !uploadHandoff.MatchString(args["handoffId"]) {
			return orchestration.GatewayResponse{}, errors.New("managed upload requires a verified stream or exact handoff")
		}
	}
	// The receipt lookup has no exchange route. The ordinary one requires the attempt key,
	// and so does a definitive stop of the chosen meanings on either channel.
	keyless := in.CodelistExchange && in.RowOperation != orchestration.RowReconcile &&
		!(in.RowOperation == orchestration.RowPropose && orchestration.PrivateProposal(in.Arguments))
	var body []byte
	if keyless && in.OperationClass == "READ" {
		in.IdempotencyKey = ""
	}
	if in.CodelistExchange || orchestration.IsValueMapProposal(in.CapabilityID, in.Arguments) {
		// Encode the metadata separately so a second JSON encoding cannot
		// change the validated UTF-8 arguments used for the request hash.
		envelope, err := json.Marshal(struct {
			orchestration.GatewayRequest
			Arguments json.RawMessage `json:"Arguments,omitempty"`
		}{GatewayRequest: in})
		if err != nil {
			return orchestration.GatewayResponse{}, err
		}
		body = append(envelope[:len(envelope)-1], `,"Arguments":`...)
		body = append(body, in.Arguments...)
		body = append(body, '}')
	} else {
		body, _ = json.Marshal(in)
	}
	if in.CodelistExchange && in.CapabilityID == "ouf.managed-source.onboarding.create" && len(body) > 65536 {
		return orchestration.GatewayResponse{}, orchestration.ErrResultLimit
	}
	if in.CapabilityID == "ouf.managed-source.onboarding.review.prepare" {
		var review struct{ RowModelBinding json.RawMessage }
		if json.Unmarshal(in.Arguments, &review) != nil || review.RowModelBinding != nil &&
			(len(body) == 0 || len(body) > 65536 || in.Owner != "onboarding" || in.OperationClass != "COMMAND" ||
				in.Identity.ActorType != "HUMAN" || in.Identity.Delegation == "") {
			return orchestration.GatewayResponse{}, errors.New("invalid private managed row envelope")
		}
	}
	csv := in.RowOperation != 0 && in.Owner == "onboarding" && in.Identity.ActorType == "HUMAN" && in.Identity.Delegation != "" && ((in.RowOperation == orchestration.RowPin || in.RowOperation == orchestration.RowSource) && in.CapabilityID == csvPinScope && in.OperationClass == "READ" ||
		in.RowOperation == orchestration.RowPropose && in.CapabilityID == "ouf.managed-source.onboarding.review.prepare" && in.OperationClass == "COMMAND" ||
		(in.RowOperation == orchestration.RowRead || in.RowOperation == orchestration.RowReconcile || in.RowOperation.DestinationRead() && manifest.CSVVersionEnabled()) && in.CapabilityID == "ouf.managed-source.onboarding.read" && in.OperationClass == "READ")
	versioned := orchestration.CSVVersionRequest(in.RowOperation, in.CapabilityID, in.Arguments)
	maxEnvelope := 65536
	// The historical gateway caps read and reconcile requests at 64 KiB.
	// The private v2 exchange uses 2 MiB for both directions.
	if csv && in.RowOperation == orchestration.RowPropose || in.CodelistV2 && in.CodelistExchange {
		maxEnvelope = 2 << 20
	}
	if csv && in.RowOperation == orchestration.RowPropose && orchestration.PrivateProposal(in.Arguments) {
		maxEnvelope = 65536
	}
	if csv && in.MaxResultBytes > 2<<20 {
		return orchestration.GatewayResponse{}, orchestration.ErrResultLimit
	}
	if in.RowOperation != 0 && (len(body) == 0 || len(body) > maxEnvelope) {
		if csv && in.RowOperation == orchestration.RowPropose {
			// The complete envelope includes metadata unavailable to the planner.
			return rejectedRequest(ctx, in, "/api/internal/v2/onboarding/row-model/propose", 413, 413, analysis.ErrCSVShape), nil
		}
		return orchestration.GatewayResponse{}, errors.New("invalid private row envelope")
	}
	if in.CapabilityID == "ouf.semantic.search.batch" {
		limit := in.MaxRequestBytes
		if limit == 0 {
			limit = 65536
		}
		if limit < 1 || limit > 65536 {
			return orchestration.GatewayResponse{}, errors.New("invalid published batch limit")
		}
		if len(body) > limit {
			return orchestration.GatewayResponse{Status: 413, Problem: &orchestration.Problem{Status: 413, Code: "SEM_BATCH_REQUEST_TOO_LARGE"}}, nil
		}
	}
	endpoint := *c.Endpoint
	scope := csvPrivateScope(in, csv)
	if in.CodelistExchange && scope == "" {
		return orchestration.GatewayResponse{}, analysis.ErrScope
	}
	if scope != "" {
		if c.privateEndpoint == nil || c.csvTokens[scope] == nil || in.Identity.ActorType != "HUMAN" || in.Identity.PrincipalID == "" || strings.TrimSpace(in.Identity.Delegation) == "" || scope != csvPinScope && !slices.Contains(in.Identity.Scopes, scope) {
			return orchestration.GatewayResponse{}, analysis.ErrScope
		}
		endpoint = *c.privateEndpoint
	}
	if !csv && in.RowOperation != 0 && in.CapabilityID != "ouf.source.api.prepare" && in.CapabilityID != "ouf.source.api.read" {
		return orchestration.GatewayResponse{}, errors.New("invalid private row capability")
	}
	switch in.CapabilityID {
	case "ouf.ingestion.status", "ouf.ingestion.history", "ouf.ingestion.acquisition.read", "urban.acquisition.read":
		endpoint.Path = strings.TrimRight(endpoint.Path, "/") + "/" + in.CapabilityID
	case "ouf.operations.summary", "ouf.operations.incidents", "ouf.operations.explain",
		"ouf.ingestion.operations.summary", "ouf.ingestion.operations.incidents",
		"ouf.gateway.operations.summary", "ouf.gateway.operations.incidents":
		endpoint.Path = strings.TrimRight(endpoint.Path, "/") + "/" + in.CapabilityID
	case "ouf.semantic.discovery.adopt", "ouf.semantic.propose", "ouf.semantic.review.prepare", "ouf.semantic.approval.request", "ouf.semantic.proposal.read":
		mode := map[string]string{"ouf.semantic.discovery.adopt": "discovery/adopt", "ouf.semantic.propose": "create", "ouf.semantic.review.prepare": "validate", "ouf.semantic.approval.request": "review", "ouf.semantic.proposal.read": "read"}[in.CapabilityID]
		endpoint.Path = strings.TrimRight(endpoint.Path, "/") + "/semantic/" + mode
	case "authorization.permissions.read", "authorization.permissions.propose", "authorization.proposal.read":
		mode := map[string]string{"authorization.permissions.read": "read", "authorization.permissions.propose": "propose", "authorization.proposal.read": "status"}[in.CapabilityID]
		endpoint.Path = strings.TrimRight(endpoint.Path, "/") + "/authorization/" + mode
	case "ouf.semantic.search.batch":
		endpoint.Path = strings.TrimRight(endpoint.Path, "/") + "/semantic/consultation/search-batch"
	case "ouf.semantic.search":
		endpoint.Path = strings.TrimRight(endpoint.Path, "/") + "/semantic/search"
	case "ouf.semantic.consultation.read":
		endpoint.Path = strings.TrimRight(endpoint.Path, "/") + "/semantic/get"
	case "ouf.semantic.discovery":
		endpoint.Path = strings.TrimRight(endpoint.Path, "/") + "/semantic/discovery/request"
	case "ouf.semantic.discovery.assess":
		endpoint.Path = strings.TrimRight(endpoint.Path, "/") + "/semantic/discovery/assess"
	case "ouf.semantic.discovery.status":
		endpoint.Path = strings.TrimRight(endpoint.Path, "/") + "/semantic/discovery/status"
	case "ouf.semantic.discovery.candidates":
		endpoint.Path = strings.TrimRight(endpoint.Path, "/") + "/semantic/discovery/candidates"
	case "urban.object.search", "urban.object.related_search", "codelist.doubt.count":
		endpoint.Path = strings.TrimRight(endpoint.Path, "/") + "/" + in.CapabilityID
	case "ouf.managed-source.file.profile":
		endpoint.Path = strings.TrimRight(endpoint.Path, "/") + "/managed.file/profile"
	case "ouf.source.api.bindings.read":
		endpoint.Path = strings.TrimRight(endpoint.Path, "/") + "/source.api/bindings"
	case "ouf.source.api.collections.read":
		endpoint.Path = strings.TrimRight(endpoint.Path, "/") + "/source.api/collections"
	case "ouf.source.api.prepare", "ouf.source.api.read":
		if in.RowOperation != 0 {
			path, err := rowModelPath(in)
			if err != nil {
				return orchestration.GatewayResponse{}, err
			}
			endpoint.Path, endpoint.RawPath = path, ""
		} else {
			endpoint.Path = strings.TrimRight(endpoint.Path, "/") + "/source.api/" + strings.TrimPrefix(in.CapabilityID, "ouf.source.api.")
		}
	case "ouf.source.api.registration.prepare":
		endpoint.Path = strings.TrimRight(endpoint.Path, "/") + "/source.api/registration/prepare"
	case "ouf.source.api.collections.select":
		endpoint.Path = strings.TrimRight(endpoint.Path, "/") + "/source.api/collections/select"
	case "ouf.source.api.cadence.set":
		endpoint.Path = strings.TrimRight(endpoint.Path, "/") + "/source.api/cadence/set"
	case "ouf.ingestion.delta.read":
		endpoint.Path = strings.TrimRight(endpoint.Path, "/") + "/ouf.ingestion.delta.read"
	case "ouf.onboarding.schema-notices.read":
		endpoint.Path = strings.TrimRight(endpoint.Path, "/") + "/source.onboarding/notices/read"
	case "ouf.managed-source.preview":
		endpoint.Path = strings.TrimRight(endpoint.Path, "/") + "/managed.file/preview"
	case "ouf.onboarding.ths-links.ingestion-run-recovery", "ouf.onboarding.ths-links.semantic-review":
		endpoint.Path = strings.TrimRight(endpoint.Path, "/") + "/" + in.CapabilityID
	case "ouf.onboarding.revision.prepare":
		endpoint.Path = strings.TrimRight(endpoint.Path, "/") + "/source.revision/prepare"
	case "ouf.onboarding.revision.read":
		endpoint.Path = strings.TrimRight(endpoint.Path, "/") + "/source.revision/read"
	case "ouf.managed-source.onboarding.review.prepare":
		endpoint.Path = strings.TrimRight(endpoint.Path, "/") + "/managed.file/review-prepare"
	case "ouf.managed-source.onboarding.read":
		endpoint.Path = strings.TrimRight(endpoint.Path, "/") + "/managed.file/review-read"
	case "ouf.managed-source.onboarding.create":
		endpoint.Path = strings.TrimRight(endpoint.Path, "/") + "/managed.file/create"
		if in.CodelistExchange && scope == in.CapabilityID {
			endpoint.Path, endpoint.RawPath = "/api/internal/v1/onboarding/managed-file-mcp/create", ""
		}
	case orchestration.HandoffIssueCapability:
		if !orchestration.ValidHandoffIssue(in.Identity, in.OperationClass, in.IdempotencyKey, in.Arguments) {
			return orchestration.GatewayResponse{}, errors.New("invalid governed handoff issue")
		}
		endpoint.Path = strings.TrimRight(endpoint.Path, "/") + "/managed.file/handoff-issue"
	case "ouf.managed-source.file.upload":
		if in.Upload == nil {
			endpoint.Path = strings.TrimRight(endpoint.Path, "/") + "/managed.file/handoff"
		} else {
			endpoint.Path = strings.TrimRight(endpoint.Path, "/") + "/managed.file/upload"
		}
	}
	method := http.MethodPost
	var reader io.Reader = bytes.NewReader(body)
	if csv {
		const root = "/api/internal/v2/onboarding/row-model/"
		endpoint.RawPath = ""
		switch in.RowOperation {
		case orchestration.RowDestinations, orchestration.RowDestinationSelection:
			if !versioned || !orchestration.DestinationArguments(in.RowOperation, in.Arguments) || in.MaxResultBytes < 1 || in.MaxResultBytes > fileprivacy.DestinationLimit || in.GatewayBindingRef != "capability://"+in.CapabilityID {
				return orchestration.GatewayResponse{}, analysis.ErrInvalid
			}
			endpoint.Path, endpoint.RawQuery = root+"destinations", ""
			if in.RowOperation == orchestration.RowDestinationSelection {
				endpoint.Path = root + "destination-selection"
			}
		case orchestration.RowPin, orchestration.RowSource:

			var q struct {
				ProfileID                        string
				ProfileVersion                   int
				PracticeRef, BatchID, AnalysisID string
				ExpectedRevision                 *int32
			}
			var fields map[string]json.RawMessage
			if !analysis.ValidEvidenceJSON(in.Arguments) || json.Unmarshal(in.Arguments, &fields) != nil || len(fields) != 2 && len(fields) != 6 || fields["profileId"] == nil || fields["profileVersion"] == nil || json.Unmarshal(in.Arguments, &q) != nil || !analysis.CanonicalUUID(q.ProfileID) || q.ProfileVersion < 1 || q.ProfileVersion > 2147483647 {
				return orchestration.GatewayResponse{}, analysis.ErrInvalid
			}
			endpoint.Path = root + "pin"
			if in.RowOperation == orchestration.RowSource {
				endpoint.Path = root + "source"
			}
			endpoint.RawQuery = url.Values{"profileId": {q.ProfileID}, "profileVersion": {fmt.Sprint(q.ProfileVersion)}}.Encode()
			if len(fields) == 6 {
				if (!in.CodelistExchange && !manifest.RowModelV2Enabled()) || in.RowOperation != orchestration.RowPin || fields["practiceRef"] == nil || fields["batchId"] == nil || fields["analysisId"] == nil || fields["expectedRevision"] == nil || !analysis.CanonicalUUID(q.PracticeRef) || !analysis.CanonicalUUID(q.AnalysisID) || !analysis.ValidBatchHash(q.BatchID) || q.ExpectedRevision == nil || *q.ExpectedRevision < 0 {
					return orchestration.GatewayResponse{}, analysis.ErrInvalid
				}
				endpoint.RawQuery += fmt.Sprintf("&practiceRef=%s&batchId=%s&analysisId=%s&expectedRevision=%d", q.PracticeRef, q.BatchID, q.AnalysisID, *q.ExpectedRevision)
				if len(endpoint.RawQuery) > 270 {
					return orchestration.GatewayResponse{}, analysis.ErrInvalid
				}
			}
			method, reader = http.MethodGet, nil
		case orchestration.RowRead:
			endpoint.Path = root + "read"
		case orchestration.RowReconcile:
			endpoint.Path = root + "reconcile"
		case orchestration.RowPropose:
			endpoint.Path = root + "propose"
		}
	}
	if in.Upload != nil {
		if in.CapabilityID != "ouf.managed-source.file.upload" || in.Upload.Size < 1 || in.Upload.Size > 10*1024*1024 || !uploadID.MatchString(in.Upload.FileID) || !uploadHash.MatchString(in.Upload.SHA256) || in.Identity.Delegation == "" {
			return orchestration.GatewayResponse{}, errors.New("invalid governed upload")
		}
		reader = in.Upload.Reader
	}
	if in.CodelistExchange && scope != "" {
		for _, route := range c.exchangeRoutes {
			if route.Method == method && route.Path == endpoint.Path && route.Scope == scope {
				endpoint.Host = c.exchangeEndpoint.Host
				break
			}
		}
	}
	req, e := http.NewRequestWithContext(callCtx, method, endpoint.String(), reader)
	if e != nil {
		return orchestration.GatewayResponse{}, e
	}
	client := c.Client
	var token string
	if scope != "" {
		source := c.csvTokens[scope]
		token, client, e = source.boundToken(callCtx, in.Identity)
	} else {
		token, e = c.TokenSource.Token(callCtx)
	}
	// Nothing was sent to the owner. Until the issuer answers again the
	// request waits, whichever credential it needs.
	var wait *csvTokenWait
	if errors.As(e, &wait) {
		status, code := http.StatusServiceUnavailable, "ANALYSIS_AUTHORITY_UNAVAILABLE"
		switch wait.status {
		case http.StatusRequestTimeout:
			status, code = wait.status, "ANALYSIS_REQUEST_TIMEOUT"
		case http.StatusTooManyRequests:
			status = wait.status
		}
		problem := &orchestration.Problem{Status: status, Code: code, RetryAfter: wait.retryAfter}
		return orchestration.GatewayResponse{CredentialWait: true, Status: status, Problem: problem, RetryAfter: wait.retryAfter}, nil
	}
	if e != nil && !errors.Is(e, analysis.ErrServiceCredential) {
		out, _, err := batchNetworkFailure(e)
		if err == nil {
			out.CredentialWait, out.Problem.Code = true, "ANALYSIS_AUTHORITY_UNAVAILABLE"
			return out, nil
		}
		if scope != "" {
			return rejectedRequest(ctx, in, endpoint.Path, 0, http.StatusUnauthorized, analysis.ErrServiceCredential), nil
		}
	}
	if e != nil {
		var rejected credentialRejection
		if errors.As(e, &rejected) {
			return rejectedRequest(ctx, in, endpoint.Path, rejected.status, 401, analysis.ErrServiceCredential), nil
		}
		return orchestration.GatewayResponse{}, e
	}
	headers(req, token, in.CorrelationID, in.IdempotencyKey, in.AttemptID)
	if keyless {
		req.Header.Del("Idempotency-Key")
	}
	if method == http.MethodGet {
		req.Header.Del("Content-Type")
		req.Header.Del("Idempotency-Key")
		req.Header.Del("X-Tool-Attempt-ID")
	}
	replacingAsset := false
	if in.CapabilityID == "ouf.onboarding.revision.prepare" {
		var revision struct {
			UnitProfileRef  json.RawMessage `json:"unitProfileRef"`
			AssetRef        json.RawMessage `json:"assetRef"`
			ExpectedVersion *int64          `json:"expectedVersion"`
		}
		if err := json.Unmarshal(in.Arguments, &revision); err != nil {
			return orchestration.GatewayResponse{}, errors.New("invalid revision arguments")
		}
		replacingAsset = revision.AssetRef != nil || revision.UnitProfileRef != nil
		if replacingAsset {
			if revision.ExpectedVersion == nil {
				return orchestration.GatewayResponse{}, errors.New("missing revision expectedVersion")
			}
			req.Header.Set("If-Match", fmt.Sprintf(`W/"ov:%d"`, *revision.ExpectedVersion))
		}
	}
	if in.Upload != nil {
		req.ContentLength = in.Upload.Size
		var metadata struct{ MediaType string }
		if len(in.Arguments) > 0 && json.Unmarshal(in.Arguments, &metadata) != nil {
			return orchestration.GatewayResponse{}, errors.New("invalid upload metadata")
		}
		switch metadata.MediaType {
		case "", "text/csv":
			req.Header.Set("Content-Type", "text/csv")
		case hostfiles.XLSXMediaType, hostfiles.GeoPackageMediaType:
			req.Header.Set("Content-Type", metadata.MediaType)
		default:
			return orchestration.GatewayResponse{}, errors.New("unsupported upload media type")
		}
		req.Header.Set("X-Content-SHA256", in.Upload.SHA256)
		req.Header.Set("X-OUF-File-ID", in.Upload.FileID)
	}
	if in.Identity.Delegation != "" {
		req.Header.Set("X-OUF-Delegation", in.Identity.Delegation)
	}
	limit := in.MaxResultBytes
	if limit < 1 {
		limit = 1 << 20
	}
	var out orchestration.GatewayResponse
	if in.CapabilityID == "ouf.semantic.search.batch" && in.Owner == "semantic" && in.OperationClass == "READ" {
		proof, practice, hash, err := analysis.TakeCSVProfile(ctx, in.Arguments, "")
		if err != nil {
			return profileFailure(err), nil
		}
		if proof != "" {
			req.Header.Set("X-OUF-CSV-Profile-Binding", proof)
			req.Header.Set("X-OUF-CSV-Practice-Ref", practice)
			req.Header.Set("X-OUF-CSV-Profile-Hash", hash)
		}
	}
	res, e := client.Do(req)
	if e == nil {
		defer res.Body.Close()
		out.Status, out.RetryAfter, out.BackendRequestID = res.StatusCode, res.Header.Get("Retry-After"), res.Header.Get("X-Backend-Request-ID")
		if versioned && out.Status >= 400 && out.Status < 500 && !orchestration.ExchangeTransient(out.Status, nil) {
			out.Body, _ = io.ReadAll(io.LimitReader(res.Body, limit+1))
			return orchestration.CSVVersionResponse(out), nil
		}
		// Only a complete, closed Gateway refusal can override a 502.
		if out.Status == http.StatusBadGateway && in.RowOperation != orchestration.RowDestinationSelection && (versioned || in.CodelistExchange || in.CapabilityID == "ouf.managed-source.onboarding.read") {
			if body, err := io.ReadAll(io.LimitReader(res.Body, min(limit, 512)+1)); err == nil && int64(len(body)) <= min(limit, 512) {
				out.Body = body
			}
		}
		if (versioned || csv || in.CSVReceiptRead || in.RowOperation != 0 || in.CapabilityID == "ouf.managed-source.onboarding.read") && orchestration.ExchangeTransient(out.Status, nil) {
			if len(res.Header.Values("Retry-After")) != 1 {
				out.RetryAfter = ""
			}
			out.RetryAfter = orchestration.UsableDelay(out.RetryAfter)
			out.Problem = &orchestration.Problem{Status: out.Status, RetryAfter: out.RetryAfter}
			return out, nil
		}
		out.Body, e = io.ReadAll(io.LimitReader(res.Body, limit+1))
	}
	if e != nil {
		out.Body = nil // A truncated response is never usable owner evidence.
		if (csv || scope != "") && in.OperationClass == "COMMAND" {
			if _, _, err := batchNetworkFailure(e); err == nil {
				return out, orchestration.ErrIdempotencyOutcomeUnknown
			}
			return out, orchestration.ErrTransportPermanent
		}
		if in.CSVReceiptRead || method == http.MethodGet || (csv || scope != "") && in.OperationClass == "READ" {
			failure, _, err := batchNetworkFailure(e)
			return failure, err
		}
		if replacingAsset {
			// The owner may have prepared the revision before the response was lost.
			return out, errors.New("SOURCE_REVIEW_READ_REQUIRED")
		}
		return out, e
	}
	if in.CodelistExchange {
		if len(res.Header.Values("Retry-After")) != 1 {
			out.RetryAfter = ""
		}
		if in.CodelistV2 && (out.Status == 401 || out.Status == 403 || out.Status == 404) {
			p := decodeOwnerProblem(out.Body, out.Status)
			if int64(len(out.Body)) > limit || !analysis.ValidEvidenceJSON(out.Body) {
				p.Code = ""
			}
			out.Body = nil
			out.Problem = &orchestration.Problem{Status: out.Status, Code: p.Code, RetryAfter: out.RetryAfter}
			return out, nil
		}
		if orchestration.ExchangeTransient(out.Status, nil) {
			out.Body = nil
			out.Problem = &orchestration.Problem{Status: out.Status, RetryAfter: out.RetryAfter}
			return out, nil
		}
		if out.Status == 422 {
			if int64(len(out.Body)) > limit {
				return orchestration.GatewayResponse{}, orchestration.ErrResultLimit
			}
			out.Problem = &orchestration.Problem{Status: 422}
			return out, nil
		}
	}
	if (csv || in.CodelistExchange) && int64(len(out.Body)) > limit {
		return orchestration.GatewayResponse{}, orchestration.ErrResultLimit
	}
	if csv && in.RowOperation == orchestration.RowPin && res.StatusCode == http.StatusOK {
		analysis.CaptureCSVProfile(ctx, res.Header.Values("X-OUF-CSV-Profile-Binding"))
	}
	if res.StatusCode/100 != 2 {
		p := decodeOwnerProblem(out.Body, res.StatusCode)
		if in.CapabilityID == "ouf.semantic.search.batch" && p.Code == orchestration.ColumnAnswerInvalid {
			// Only the Gateway's complete diagnostic can split a column
			// group. An unavailable backend can never trigger that split.
			var fields map[string]json.RawMessage
			if res.StatusCode != http.StatusBadGateway || !analysis.ValidEvidenceJSON(out.Body) ||
				json.Unmarshal(out.Body, &fields) != nil || string(fields["code"]) != `"SEM_BATCH_RESPONSE_INVALID"` ||
				len(fields) != 1 && (len(fields) != 2 || string(fields["reason"]) != `"Risultati non conformi agli intenti, ai lettori o ai dettagli richiesti."`) {
				p.Code = ""
			}
		}
		if in.CapabilityID == "ouf.semantic.search.batch" {
			// Only a closed diagnostic and the transport delay may leave this route.
			code := p.Code
			switch code {
			case "SEM_BATCH_REQUEST_FAILED", "SEM_BATCH_RESULT_TOO_LARGE", "SEM_BATCH_REQUEST_TOO_LARGE", "SEM_BATCH_RATE_LIMITED", orchestration.DiscoveryFrameWait, orchestration.ColumnAnswerInvalid, "SEM_BATCH_CATALOG_CHANGED", "CATALOG_CHANGED", "SEMANTIC_REFERENCE_NOT_FOUND", analysis.TableAssessBindingStale:
				if !analysis.ValidEvidenceJSON(out.Body) {
					code = ""
				}
			default:
				if res.StatusCode != http.StatusForbidden || !analysis.ValidEvidenceJSON(out.Body) {
					code = ""
				} else {
					code = orchestration.SafeDenialReason(code, "")
				}
			}
			p = orchestration.Problem{Code: code, PolicyVersion: p.PolicyVersion}
			out.Body = nil
		}
		// On the pinned Semantic routes a typed miss identifies a resource.
		// An absent route (including an untyped 404) remains inactive.
		missing := res.StatusCode == http.StatusNotFound && manifest.CSVMissingTermsEnabled() && in.Owner == "semantic" && analysis.ValidEvidenceJSON(out.Body) &&
			(in.CSVPublication && in.CapabilityID == "ouf.semantic.consultation.read" && in.OperationClass == "READ" && p.Code == "SEMANTIC_REFERENCE_NOT_FOUND" ||
				len(in.TableContext) > 0 && in.CapabilityID == "ouf.semantic.discovery.assess" && p.Code == "SEM_ASSESS_PUBLISHED_TERM_NOT_FOUND")
		if !missing && (scope != "" || csv || in.CapabilityID == "ouf.managed-source.onboarding.read" && manifest.RowModelV2Enabled()) {
			if reason := analysis.CSVRejection(in.RowOperation, res.StatusCode, p.Code); reason != nil {
				if reason != orchestration.ErrCSVConfiguration {
					refused := rejectedRequest(ctx, in, endpoint.Path, res.StatusCode, res.StatusCode, reason)
					if in.RowOperation == orchestration.RowPropose && p.Code == orchestration.IdenticalRows && res.StatusCode == 422 {
						refused.Problem.Code = p.Code
					}
					if in.RowOperation == orchestration.RowPropose && reason == orchestration.ErrCSVShape {
						// A local shape diagnosis is not an owner reason.
						refused.Problem.Code = ""
						if analysis.CSVCorrectable(p.Code) {
							refused.Problem.Code = p.Code
						}
					}
					refused.Body = orchestration.RefusalCard(in.RowOperation, res.StatusCode, p.Code, out.Body)
					return refused, nil
				}
				// Preserve the allowlisted pre-effect code and Retry-After for the
				// admission ledger. Discard all other owner content.
				out.Body = nil
				p = orchestration.Problem{Code: p.Code}
			}
		}
		if replacingAsset && res.StatusCode == http.StatusServiceUnavailable {
			p.Code = "SOURCE_REVIEW_READ_REQUIRED"
		}
		p.RetryAfter = out.RetryAfter
		p.Status = res.StatusCode
		out.Problem = &p
	}
	return out, nil
}

// Only a route path and locally selected codes enter diagnostics. In
// particular never include the query, response, bearer or delegation.
func logRejection(ctx context.Context, capability, path, correlation string, status int, reason error) {
	slog.WarnContext(ctx, reason.Error(), "capability", capability, "route", path, "status", status, "correlationId", correlation)
}

func rejectedRequest(ctx context.Context, in orchestration.GatewayRequest, path string, status, problemStatus int, reason error) orchestration.GatewayResponse {
	logRejection(ctx, in.CapabilityID, path, in.CorrelationID, status, reason)
	return orchestration.GatewayResponse{Status: problemStatus, Problem: &orchestration.Problem{Status: problemStatus, Code: reason.Error()}}
}

func rowModelPath(in orchestration.GatewayRequest) (string, error) {
	const root = "/api/internal/v2/onboarding/row-model/"
	if in.Owner == "onboarding" && in.Identity.ActorType == "HUMAN" && in.Identity.Delegation != "" {
		switch in.RowOperation {
		case orchestration.RowRead, orchestration.RowReconcile:
			if in.CapabilityID == "ouf.source.api.read" && in.OperationClass == "READ" {
				if in.RowOperation == orchestration.RowReconcile {
					return root + "reconcile", nil
				}
				return root + "read", nil
			}
		case orchestration.RowProject, orchestration.RowPropose:
			if in.CapabilityID == "ouf.source.api.prepare" && in.OperationClass == "COMMAND" {
				if in.RowOperation == orchestration.RowProject {
					return root + "project", nil
				}
				return root + "propose", nil
			}
		}
	}
	return "", errors.New("invalid private row model binding")
}

func decodeOwnerProblem(payload []byte, status int) orchestration.Problem {
	var p orchestration.Problem
	var problem struct {
		*orchestration.Problem
		Version json.RawMessage `json:"policyVersion"`
		Reason  json.RawMessage `json:"reason"`
	}
	problem.Problem = &p
	if err := json.Unmarshal(payload, &problem); err == nil && status == http.StatusForbidden {
		var version *int64
		if json.Unmarshal(problem.Version, &version) == nil && version != nil && *version >= 0 {
			p.PolicyVersion = version
		}
	}
	var reason string
	if json.Unmarshal(problem.Reason, &reason) == nil {
		p.ConflictReason = orchestration.ConflictReason(status, reason)
	}
	return p
}

func governed(raw string) (*url.URL, error) {
	u, e := url.Parse(raw)
	if e != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("invalid governed service endpoint")
	}
	if u.Scheme != "https" && !(u.Scheme == "http" && (u.Hostname() == "localhost" || u.Hostname() == "127.0.0.1")) {
		return nil, errors.New("governed endpoint requires HTTPS")
	}
	return u, nil
}
func sharedClient() *http.Client {
	return &http.Client{Transport: &http.Transport{MaxIdleConns: 32, MaxIdleConnsPerHost: 16, MaxConnsPerHost: 32, IdleConnTimeout: 30 * time.Second, ResponseHeaderTimeout: analysis.AssessmentTimeout}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}
func headers(r *http.Request, token, correlation, idempotency, attempt string) {
	r.Header.Set("Content-Type", "application/json")
	if strings.TrimSpace(token) != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	r.Header.Set("X-Correlation-ID", correlation)
	r.Header.Set("Idempotency-Key", idempotency)
	r.Header.Set("X-Tool-Attempt-ID", attempt)
}

// Select only row-model traffic. The generic managed-file and semantic
// operations share capability names with these private routes.
func csvPrivateScope(in orchestration.GatewayRequest, csv bool) string {
	if !manifest.RowModelV2Enabled() && in.RowOperation != orchestration.RowPin && in.RowOperation != orchestration.RowSource {
		return ""
	}
	if csv || in.CodelistExchange && in.RowOperation != 0 && (in.CapabilityID == "ouf.source.api.prepare" || in.CapabilityID == "ouf.source.api.read") {
		return in.CapabilityID
	}
	switch in.CapabilityID {
	case "ouf.semantic.discovery.assess", "ouf.semantic.discovery.adopt":
		if len(in.TableContext) > 0 {
			return "ouf.semantic.discovery"
		}
	case "ouf.managed-source.onboarding.create", "ouf.managed-source.onboarding.review.prepare":
		var a struct {
			Contract        string
			RowModelBinding struct{ Contract string }
		}
		if json.Unmarshal(in.Arguments, &a) == nil && (a.Contract == "ouf.row-model.v2" || a.RowModelBinding.Contract == "ouf.row-model.v2") {
			return in.CapabilityID
		}
	case "ouf.semantic.consultation.read":
		if in.CSVPublication {
			return in.CapabilityID
		}
	}
	return ""
}
