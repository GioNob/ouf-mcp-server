package httpclient

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

type TokenSource interface {
	Token(context.Context) (string, error)
}

type StaticTokenSource string

func (s StaticTokenSource) Token(context.Context) (string, error) {
	token := strings.TrimSpace(string(s))
	if token == "" {
		return "", errors.New("workload token is empty")
	}
	return token, nil
}

type ClientCredentialsTokenSource struct {
	endpoint   *url.URL
	clientID   string
	secretFile string
	client     *http.Client
	mu         sync.Mutex
	token      string
	expiresAt  time.Time
	refreshErr error
	clock      func() time.Time
	scope      string
	leafHash   string
	reload     func() (*http.Client, error)
	audience   string
	baseScopes string
}

const csvPinScope = "ouf.onboarding.row-model.pin.read"
const BundleScope = "authorization.bundle.read"
const RecoveryScope = "mcp.attempt.recover"

type credentialRejection struct{ status int }

func (credentialRejection) Error() string { return analysis.ErrServiceCredential.Error() }
func (credentialRejection) Unwrap() error { return analysis.ErrServiceCredential }

// Return temporary issuer failures to the existing bounded workflow. The
// credential cache never sleeps or retries a request itself.
type csvTokenWait struct {
	status     int
	retryAfter string
}

func (w *csvTokenWait) RetryAfter() string { return w.retryAfter }
func (*csvTokenWait) Error() string        { return "CSV workload credential temporarily unavailable" }

// Private routes share the TLS transport, never bearer credentials across scopes.
func (c *GatewayClient) EnableCSVPrivate(endpoint, caFile, certFile, keyFile, audience string) error {
	if audience == "" || strings.ContainsAny(audience, " \t\n\r") {
		return errors.New("private CSV requires a single Gateway audience")
	}
	u, err := governed(endpoint)
	base, ok := c.TokenSource.(*ClientCredentialsTokenSource)
	if err != nil || u.Scheme != "https" || u.ForceQuery || !ok || base.endpoint.Scheme != "https" || caFile == "" || certFile == "" || keyFile == "" {
		return errors.New("private CSV requires HTTPS, client TLS files and renewable workload credentials")
	}
	reload := rotatingClient(caFile, certFile, keyFile, 0)
	_, err = reload()
	if err != nil {
		return err
	}
	u.Path, u.RawPath = "/internal/capabilities/v1/execute", ""
	c.privateEndpoint = u
	c.csvTokens = map[string]*ClientCredentialsTokenSource{}
	for _, scope := range []string{csvPinScope, "ouf.source.api.prepare", "ouf.source.api.read", "ouf.managed-source.onboarding.create", "ouf.managed-source.onboarding.review.prepare", "ouf.managed-source.onboarding.read", "ouf.semantic.discovery", "ouf.semantic.consultation.read"} {
		c.csvTokens[scope] = &ClientCredentialsTokenSource{
			endpoint: base.endpoint, clientID: base.clientID, secretFile: base.secretFile, clock: base.clock,
			reload: reload, scope: scope, audience: audience,
		}
	}
	return nil
}

func NewClientCredentialsTokenSource(endpoint, clientID, secretFile string) (*ClientCredentialsTokenSource, error) {
	return NewWorkloadTokenSource(endpoint, clientID, secretFile, BundleScope)
}

// Base scopes are an unordered set. Private CSV grants always use the
// separate single-scope cache and certificate-bound claim checks.
func NewWorkloadTokenSource(endpoint, clientID, secretFile, scopes string) (*ClientCredentialsTokenSource, error) {
	fields := strings.Fields(scopes)
	if len(fields) == 0 {
		return nil, errors.New("workload scope is required")
	}
	for _, field := range fields {
		for _, c := range field {
			if c < 0x21 || c > 0x7e || c == '"' || c == '\\' {
				return nil, errors.New("invalid workload scope")
			}
		}
	}
	slices.Sort(fields)
	u, err := governed(endpoint)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(clientID) == "" {
		return nil, errors.New("OIDC client id is required")
	}
	if strings.TrimSpace(secretFile) == "" {
		return nil, errors.New("OIDC client secret file is required")
	}
	return &ClientCredentialsTokenSource{
		endpoint: u, clientID: clientID, secretFile: secretFile,
		client: sharedClient(), clock: time.Now, baseScopes: strings.Join(slices.Compact(fields), " "),
	}, nil
}

func (s *ClientCredentialsTokenSource) Token(ctx context.Context) (string, error) {
	return s.tokenFor(ctx, orchestration.Identity{})
}

func (s *ClientCredentialsTokenSource) tokenFor(ctx context.Context, identity orchestration.Identity) (string, error) {
	token, _, err := s.boundToken(ctx, identity, "")
	return token, err
}

// Return the exact transport that obtained the token even if another call rotates it.
func (s *ClientCredentialsTokenSource) boundToken(ctx context.Context, identity orchestration.Identity, rejected string) (value string, transport *http.Client, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	// Late refusals share the replacement or its failure. A new operation
	// without a rejected bearer can still resume after an issuer outage.
	if rejected != "" {
		if s.token == "" && s.refreshErr != nil {
			return "", nil, s.refreshErr
		}
		if s.discardLocked(ctx, rejected) {
			defer func() { s.refreshErr = err }()
		}
	}
	if s.reload != nil {
		client, err := s.reload()
		if err != nil {
			return "", nil, &csvTokenWait{status: http.StatusServiceUnavailable}
		}
		if client != s.client {
			cfg := client.Transport.(*http.Transport).TLSClientConfig
			digest := sha256.Sum256(cfg.Certificates[0].Certificate[0]) // RFC 8705
			hash := base64.RawURLEncoding.EncodeToString(digest[:])
			if hash != s.leafHash {
				s.token = ""
				s.expiresAt = time.Time{}
			}
			s.client, s.leafHash = client, hash
		}
	}
	token, err := s.tokenLocked(ctx, identity)
	return token, s.client, err
}

func (s *ClientCredentialsTokenSource) tokenLocked(ctx context.Context, identity orchestration.Identity) (string, error) {
	now := s.clock()
	if s.token != "" && now.Add(30*time.Second).Before(s.expiresAt) {
		if s.scope != "" && s.csvExpiry(s.token, identity, now).IsZero() {
			return "", credentialRejection{0}
		}
		return s.token, nil
	}
	secretRaw, err := os.ReadFile(s.secretFile)
	if err != nil {
		return "", credentialRejection{0}
	}
	secret := strings.TrimSpace(string(secretRaw))
	if secret == "" {
		return "", credentialRejection{0}
	}
	form := url.Values{}
	form.Set("grant_type", "client_credentials")
	form.Set("client_id", s.clientID)
	form.Set("client_secret", secret)
	requested := s.scope
	if requested == "" {
		requested = s.baseScopes
	}
	if requested == "" {
		requested = BundleScope
	}
	form.Set("scope", requested)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.endpoint.String(), strings.NewReader(form.Encode()))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	res, err := s.client.Do(req)
	if err != nil {
		return "", err
	}
	defer res.Body.Close()
	if res.StatusCode/100 != 2 {
		if orchestration.ExchangeTransient(res.StatusCode, nil) {
			delay := ""
			if len(res.Header.Values("Retry-After")) == 1 {
				delay = orchestration.UsableDelay(res.Header.Get("Retry-After"))
			}
			return "", &csvTokenWait{res.StatusCode, delay}
		}
		return "", credentialRejection{res.StatusCode}
	}
	var payload struct {
		AccessToken string          `json:"access_token"`
		ExpiresIn   int64           `json:"expires_in"`
		TokenType   string          `json:"token_type"`
		Scope       json.RawMessage `json:"scope"`
	}
	if err := readAnswer(res.Body, &payload); errors.Is(err, orchestration.ErrAnswerUnreadable) {
		// The issuer refuses with a status or with a readable answer. A damaged
		// one decides nothing about the credential.
		return "", &csvTokenWait{status: http.StatusServiceUnavailable}
	} else if err != nil {
		return "", credentialRejection{res.StatusCode}
	}
	if strings.TrimSpace(payload.AccessToken) == "" || payload.ExpiresIn <= 0 {
		return "", credentialRejection{res.StatusCode}
	}
	if payload.TokenType != "" && !strings.EqualFold(payload.TokenType, "Bearer") {
		return "", credentialRejection{res.StatusCode}
	}
	expiry := now.Add(time.Duration(payload.ExpiresIn) * time.Second)
	if s.scope == "" && payload.Scope != nil {
		var granted string
		if json.Unmarshal(payload.Scope, &granted) != nil {
			return "", credentialRejection{res.StatusCode}
		}
		got := strings.Fields(granted)
		for _, scope := range strings.Fields(requested) {
			if !slices.Contains(got, scope) {
				return "", credentialRejection{res.StatusCode}
			}
		}
	}
	if s.scope != "" {
		limit := s.csvExpiry(payload.AccessToken, identity, s.clock())
		var granted string
		if limit.IsZero() || !expiry.After(s.clock()) || payload.Scope != nil && (json.Unmarshal(payload.Scope, &granted) != nil || granted != s.scope) {
			return "", credentialRejection{res.StatusCode}
		}
		if limit.Before(expiry) {
			expiry = limit
		}
	}
	s.token, s.expiresAt, s.refreshErr = payload.AccessToken, expiry, nil
	return s.token, nil
}

// Rejection only. Gateway authenticates the JWT and pins the mTLS peer;
// Onboarding checks the current rule and owner on every read.
func (s *ClientCredentialsTokenSource) csvExpiry(token string, identity orchestration.Identity, now time.Time) time.Time {
	parts := strings.Split(token, ".")
	if len(parts) != 3 || parts[0] == "" || parts[2] == "" {
		return time.Time{}
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[1])
	var claims map[string]any
	if err != nil || !analysis.ValidEvidenceJSON(raw) || json.Unmarshal(raw, &claims) != nil {
		return time.Time{}
	}
	_, source := claims["source_id"]
	client, ok := claims["azp"]
	if !ok {
		client = claims["client_id"]
	}
	sub, _ := claims["sub"].(string)
	if source || client != s.clientID || claims["ouf_actor_type"] != "SERVICE" || strings.TrimSpace(sub) == "" ||
		claims["scope"] != s.scope || identity.TenantID == "" || claims["tenant_id"] != identity.TenantID ||
		s.audience == "" || !slices.Contains(strings.Fields(identity.Audience), s.audience) || identity.Issuer != "" && claims["iss"] != identity.Issuer {
		return time.Time{}
	}
	if id, present := claims["client_id"]; present && id != s.clientID {
		return time.Time{}
	}
	aud, _ := claims["aud"].([]any)
	if claims["aud"] != s.audience && !slices.Contains(aud, any(s.audience)) {
		return time.Time{}
	}
	if proof, present := claims["cnf"]; present {
		cnf, _ := proof.(map[string]any)
		if cnf["x5t#S256"] != s.leafHash {
			return time.Time{}
		}
	}
	exp, _ := claims["exp"].(float64)
	if exp <= float64(now.Unix()) || exp > 1<<53 || exp != float64(int64(exp)) {
		return time.Time{}
	}
	if value, present := claims["nbf"]; present {
		nbf, ok := value.(float64)
		if !ok || nbf > float64(now.Unix()) {
			return time.Time{}
		}
	}
	return time.Unix(int64(exp), 0)
}
