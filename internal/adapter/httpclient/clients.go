package httpclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/adapter/hostfiles"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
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
		return orchestration.AuthorizationDecision{}, e
	}
	headers(req, token, "", "", "")
	res, e := c.Client.Do(req)
	if e != nil {
		return orchestration.AuthorizationDecision{}, e
	}
	defer res.Body.Close()
	if res.StatusCode/100 != 2 {
		return orchestration.AuthorizationDecision{}, errors.New("authorization service denied request")
	}
	var out orchestration.AuthorizationDecision
	e = json.NewDecoder(io.LimitReader(res.Body, 64<<10)).Decode(&out)
	return out, e
}

type GatewayClient struct {
	Endpoint    *url.URL
	Client      *http.Client
	TokenSource TokenSource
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
func (c *RecoveryClient) QueryOutcome(ctx context.Context, in recovery.OwnerQuery) (recovery.OwnerEvidence, error) {
	body, _ := json.Marshal(in)
	req, e := http.NewRequestWithContext(ctx, http.MethodPost, c.Endpoint.String(), bytes.NewReader(body))
	if e != nil {
		return recovery.OwnerEvidence{}, e
	}
	token, e := c.TokenSource.Token(ctx)
	if e != nil {
		return recovery.OwnerEvidence{}, e
	}
	headers(req, token, in.CorrelationID, "", "")
	res, e := c.Client.Do(req)
	if e != nil {
		return recovery.OwnerEvidence{}, e
	}
	defer res.Body.Close()
	if res.StatusCode/100 != 2 {
		return recovery.OwnerEvidence{}, errors.New("owner recovery query rejected")
	}
	var out recovery.OwnerEvidence
	e = json.NewDecoder(io.LimitReader(res.Body, 64<<10)).Decode(&out)
	return out, e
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
	return &GatewayClient{u, sharedClient(), source}, nil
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
	var body []byte
	if orchestration.IsValueMapProposal(in.CapabilityID, in.Arguments) {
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
	if in.CapabilityID == "ouf.managed-source.onboarding.review.prepare" {
		var review struct{ RowModelBinding json.RawMessage }
		if json.Unmarshal(in.Arguments, &review) != nil || review.RowModelBinding != nil &&
			(len(body) == 0 || len(body) > 65536 || in.Owner != "onboarding" || in.OperationClass != "COMMAND" ||
				in.Identity.ActorType != "HUMAN" || in.Identity.Delegation == "") {
			return orchestration.GatewayResponse{}, errors.New("invalid private managed row envelope")
		}
	}
	if in.RowOperation != 0 && (len(body) == 0 || len(body) > 65536) {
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
	if in.RowOperation != 0 && in.CapabilityID != "ouf.source.api.prepare" && in.CapabilityID != "ouf.source.api.read" {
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
	case "urban.object.search", "urban.object.related_search":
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
	var reader io.Reader = bytes.NewReader(body)
	if in.Upload != nil {
		if in.CapabilityID != "ouf.managed-source.file.upload" || in.Upload.Size < 1 || in.Upload.Size > 10*1024*1024 || !uploadID.MatchString(in.Upload.FileID) || !uploadHash.MatchString(in.Upload.SHA256) || in.Identity.Delegation == "" {
			return orchestration.GatewayResponse{}, errors.New("invalid governed upload")
		}
		reader = in.Upload.Reader
	}
	req, e := http.NewRequestWithContext(callCtx, http.MethodPost, endpoint.String(), reader)
	if e != nil {
		return orchestration.GatewayResponse{}, e
	}
	token, e := c.TokenSource.Token(callCtx)
	if e != nil {
		return orchestration.GatewayResponse{}, e
	}
	headers(req, token, in.CorrelationID, in.IdempotencyKey, in.AttemptID)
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
	res, e := c.Client.Do(req)
	if e == nil {
		defer res.Body.Close()
		out.Status, out.RetryAfter, out.BackendRequestID = res.StatusCode, res.Header.Get("Retry-After"), res.Header.Get("X-Backend-Request-ID")
		out.Body, e = io.ReadAll(io.LimitReader(res.Body, limit+1))
	}
	if e != nil {
		out.Body = nil // A truncated response is never usable owner evidence.
		if replacingAsset {
			// The owner may have prepared the revision before the response was lost.
			return out, errors.New("SOURCE_REVIEW_READ_REQUIRED")
		}
		return out, e
	}
	if res.StatusCode/100 != 2 {
		var p orchestration.Problem
		if replacingAsset && res.StatusCode == http.StatusServiceUnavailable {
			p.Code = "SOURCE_REVIEW_READ_REQUIRED"
		} else {
			p = decodeOwnerProblem(out.Body, res.StatusCode)
		}
		p.RetryAfter = out.RetryAfter
		p.Status = res.StatusCode
		out.Problem = &p
	}
	return out, nil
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
	}
	problem.Problem = &p
	if err := json.Unmarshal(payload, &problem); err == nil && status == http.StatusForbidden {
		var version *int64
		if json.Unmarshal(problem.Version, &version) == nil && version != nil && *version >= 0 {
			p.PolicyVersion = version
		}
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
	return &http.Client{Transport: &http.Transport{MaxIdleConns: 32, MaxIdleConnsPerHost: 16, MaxConnsPerHost: 32, IdleConnTimeout: 30 * time.Second, ResponseHeaderTimeout: 10 * time.Second}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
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
