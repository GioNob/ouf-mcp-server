package httpclient

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/authorization"
	"github.com/GioNob/ouf-mcp-server/internal/probe"
	"github.com/google/uuid"
)

type PolicyBundleClient struct {
	Endpoint    *url.URL
	Client      *http.Client
	TokenSource TokenSource
}

func NewPolicyBundle(endpoint, token string) (*PolicyBundleClient, error) {
	return NewPolicyBundleWithTokenSource(endpoint, StaticTokenSource(token))
}

func NewPolicyBundleWithTokenSource(endpoint string, source TokenSource) (*PolicyBundleClient, error) {
	u, err := governed(endpoint)
	if err != nil {
		return nil, err
	}
	if source == nil {
		return nil, errors.New("workload token source is required")
	}
	return &PolicyBundleClient{Endpoint: u, Client: sharedClient(), TokenSource: source}, nil
}

func (c *PolicyBundleClient) FetchActive(ctx context.Context) (authorization.ActivePolicyBundle, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.Endpoint.String(), nil)
	if err != nil {
		return authorization.ActivePolicyBundle{}, err
	}
	correlation := uuid.NewString()
	token, err := c.TokenSource.Token(ctx)
	if err != nil {
		var rejected credentialRejection
		if errors.As(err, &rejected) {
			logRejection(ctx, BundleScope, c.Endpoint.Path, correlation, rejected.status, analysis.ErrServiceCredential)
		}
		return authorization.ActivePolicyBundle{}, err
	}
	headers(req, token, correlation, "", "")
	res, err := c.Client.Do(req)
	if err != nil {
		return authorization.ActivePolicyBundle{}, err
	}
	defer res.Body.Close()
	if res.StatusCode == 401 || res.StatusCode == 403 {
		logRejection(ctx, BundleScope, c.Endpoint.Path, correlation, res.StatusCode, analysis.ErrServiceCredential)
		return authorization.ActivePolicyBundle{}, analysis.ErrServiceCredential
	}
	if res.StatusCode/100 != 2 {
		return authorization.ActivePolicyBundle{}, probe.Failed(errors.New("authorization policy bundle fetch rejected"), res.Header)
	}
	const maximum = 5*1024*1024 + 65536
	raw, err := io.ReadAll(io.LimitReader(res.Body, maximum+1))
	if err != nil {
		return authorization.ActivePolicyBundle{}, err
	}
	if len(raw) > maximum {
		return authorization.ActivePolicyBundle{}, errors.New("authorization envelope too large")
	}
	var out authorization.ActivePolicyBundle
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&out); err != nil {
		return authorization.ActivePolicyBundle{}, err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return authorization.ActivePolicyBundle{}, errors.New("trailing authorization content")
	}
	var envelope struct {
		Bundle json.RawMessage `json:"bundle"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return authorization.ActivePolicyBundle{}, err
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, envelope.Bundle); err != nil {
		return authorization.ActivePolicyBundle{}, err
	}
	sum := sha256.Sum256(compact.Bytes())
	if out.ContentHash != hex.EncodeToString(sum[:]) {
		return authorization.ActivePolicyBundle{}, errors.New("authorization bundle hash mismatch")
	}
	if err := out.Validate(); err != nil {
		return authorization.ActivePolicyBundle{}, err
	}
	return out, nil
}
