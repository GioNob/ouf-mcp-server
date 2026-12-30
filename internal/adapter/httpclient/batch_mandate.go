package httpclient

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

const batchMandatePath = "/internal/analysis-batch/v1/"

type BatchMandateClient struct {
	endpoint string
	client   *http.Client
	reload   func() (*http.Client, error)
}

func NewBatchMandateClient(endpoint, caFile, certFile, keyFile string) (*BatchMandateClient, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil ||
		u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.RawPath != "" ||
		(u.Path != "" && u.Path != "/" && u.Path != batchMandatePath) {
		return nil, errors.New("invalid batch mandate Gateway endpoint")
	}
	reload := rotatingClient(caFile, certFile, keyFile, analysis.AssessmentTimeout)
	_, err = reload()
	if err != nil {
		return nil, err
	}
	u.Path = batchMandatePath
	return &BatchMandateClient{endpoint: u.String(), reload: reload}, nil
}

// Keep in-flight calls on their original transport. Never mutate a live tls.Config.
func rotatingClient(caFile, certFile, keyFile string, timeout time.Duration) func() (*http.Client, error) {
	var mu sync.Mutex
	var current *http.Client
	return func() (*http.Client, error) {
		mu.Lock()
		defer mu.Unlock()
		cfg, err := BatchMutualTLS(caFile, certFile, keyFile)
		if err != nil {
			return nil, err
		}
		if current != nil {
			old := current.Transport.(*http.Transport).TLSClientConfig
			if old.RootCAs.Equal(cfg.RootCAs) && slices.EqualFunc(old.Certificates[0].Certificate, cfg.Certificates[0].Certificate, bytes.Equal) {
				return current, nil
			}
			current.CloseIdleConnections()
		}
		current = sharedClient()
		current.Timeout = timeout
		tr := current.Transport.(*http.Transport)
		tr.TLSClientConfig = cfg
		if timeout != 0 {
			tr.MaxIdleConnsPerHost = 4
		}
		return current, nil
	}
}

func BatchMutualTLS(caFile, certFile, keyFile string) (*tls.Config, error) {
	ca, err := os.ReadFile(caFile)
	roots := x509.NewCertPool()
	if err != nil || !roots.AppendCertsFromPEM(ca) {
		return nil, errors.New("invalid batch mandate CA")
	}
	pair, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, errors.New("invalid batch mandate TLS identity")
	}
	return &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots, Certificates: []tls.Certificate{pair}}, nil
}

func (c *BatchMandateClient) Prepare(ctx context.Context, proof string) (analysis.BatchMandateView, error) {
	return c.command(ctx, "prepare", map[string]string{"startProof": proof}, orchestration.Mandate)
}

func (c *BatchMandateClient) Issue(ctx context.Context, input analysis.BatchMandateIssue) (analysis.BatchMandateView, error) {
	return c.command(ctx, "issue", input, orchestration.Mandate)
}

// M8 uses the original issue key without startProof for receipt lookup.
// The read route requires the mandate binding returned by that receipt.
func (c *BatchMandateClient) ReadStartReceipt(ctx context.Context, input analysis.BatchMandateIssue) (analysis.BatchMandateView, error) {
	input.StartProof = ""
	return c.command(ctx, "issue", input, orchestration.MandateReceipt)
}

func (c *BatchMandateClient) Read(ctx context.Context, key analysis.BatchMandateKey) (analysis.BatchMandateView, error) {
	return c.command(ctx, "read", key, orchestration.Mandate)
}

func (c *BatchMandateClient) Expire(ctx context.Context, key analysis.BatchMandateKey, version int) (analysis.BatchMandateView, error) {
	return c.command(ctx, "expire", struct {
		analysis.BatchMandateKey
		Version int `json:"expectedVersion"`
	}{key, version}, orchestration.Mandate)
}

func (c *BatchMandateClient) command(ctx context.Context, action string, input any, op orchestration.AttemptOperation) (analysis.BatchMandateView, error) {
	ctx, cancel := context.WithTimeout(ctx, manifest.StandardTimeout)
	defer cancel()
	response, _, err := c.post(ctx, action, input, 32768)
	var view analysis.BatchMandateView
	if err == nil && response.Problem != nil {
		err = &analysis.BatchMandateError{Decision: orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: op, Result: orchestration.Result{Observation: orchestration.ObserveOwner(response, nil, time.Now().UTC())}})}
	}
	if err == nil && (response.Status != http.StatusOK || json.Unmarshal(response.Body, &view) != nil) {
		err = errors.New("invalid batch mandate Gateway response")
	}
	return view, err
}

func (c *BatchMandateClient) Dispatch(ctx context.Context, input analysis.BatchMandateDispatch, limit int64) (orchestration.GatewayResponse, string, error) {
	// Resolve the binding before the optional private profile wraps the
	// request. The discovery request tool uses its family capability.
	id := "ouf." + input.Operation
	if input.Operation == "semantic.discovery.request" {
		id = "ouf.semantic.discovery"
	}
	ctx, cancel := context.WithTimeout(ctx, manifest.OwnerTimeout(id, false))
	defer cancel()
	if input.Operation == analysis.BatchTool {
		proof, practice, _, err := analysis.TakeCSVProfile(ctx, input.Arguments, input.AnalysisID)
		if err != nil {
			return profileFailure(err), "", nil
		}
		if proof != "" {
			// Only the mTLS wire envelope can contain the proof. In
			// particular Arguments and the mandate checkpoint cannot.
			return c.post(ctx, "dispatch", struct {
				analysis.BatchMandateDispatch
				ProfileBinding string `json:"profileBinding"`
				PracticeRef    string `json:"practiceRef"`
			}{input, proof, practice}, limit)
		}
	}
	return c.post(ctx, "dispatch", input, limit)
}

// CSVTarget requests a one-turn proof on the existing authenticated channel.
// It cannot issue, renew or extend a mandate.
func (c *BatchMandateClient) CSVTarget(ctx context.Context, key analysis.BatchMandateKey, wake analysis.CSVTargetWake) (orchestration.GatewayResponse, error) {
	response, _, err := c.post(ctx, "csv-target", struct {
		analysis.BatchMandateKey
		analysis.CSVTargetWake
	}{key, wake}, 16384)
	return response, err
}

func profileFailure(err error) orchestration.GatewayResponse {
	if errors.Is(err, analysis.ErrUnavailable) {
		return orchestration.GatewayResponse{Status: http.StatusServiceUnavailable, RetryAfter: "5", Problem: &orchestration.Problem{Status: http.StatusServiceUnavailable, Code: "CSV_PROFILE_REQUIRED"}}
	}
	return orchestration.GatewayResponse{Status: http.StatusForbidden, Problem: &orchestration.Problem{Status: http.StatusForbidden, Code: "CSV_PROFILE_PROJECTION_MISMATCH"}}
}

func (c *BatchMandateClient) post(ctx context.Context, action string, input any, limit int64) (orchestration.GatewayResponse, string, error) {
	return c.postWithHuman(ctx, action, input, limit, "")
}

func (c *BatchMandateClient) postWithHuman(ctx context.Context, action string, input any, limit int64, bearer string) (orchestration.GatewayResponse, string, error) {
	raw, err := json.Marshal(input)
	if err != nil || len(raw) > 65536 {
		return orchestration.GatewayResponse{}, "", analysis.ErrInvalid
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint+action, bytes.NewReader(raw))
	if err != nil {
		return orchestration.GatewayResponse{}, "", analysis.ErrInvalid
	}
	req.Header.Set("Content-Type", "application/json")
	if bearer != "" {
		if action != "mine" && action != "revoke" {
			return orchestration.GatewayResponse{}, "", analysis.ErrInvalid
		}
		req.Header.Set("Authorization", bearer)
	}
	client := c.client
	if c.reload != nil {
		client, err = c.reload()
		if err != nil {
			return batchInterrupted()
		}
	}
	res, err := client.Do(req)
	if err != nil {
		return batchNetworkFailure(err)
	}
	defer res.Body.Close()
	out := orchestration.GatewayResponse{Status: res.StatusCode, RetryAfter: res.Header.Get("Retry-After")}
	if manifest.CodelistEnabled() && orchestration.ExchangeTransient(out.Status, nil) {
		if len(res.Header.Values("Retry-After")) != 1 {
			out.RetryAfter = ""
		}
		out.Problem = &orchestration.Problem{Status: out.Status, RetryAfter: out.RetryAfter}
		return out, "", nil
	}
	readLimit := limit
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		readLimit = 16384
	}
	out.Body, err = io.ReadAll(io.LimitReader(res.Body, readLimit+1))
	if err != nil {
		return batchNetworkFailure(err)
	}
	if int64(len(out.Body)) > readLimit {
		return orchestration.GatewayResponse{}, "", orchestration.ErrResultLimit
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		var body struct{ Code, Reason string }
		_ = json.Unmarshal(out.Body, &body)
		out.Problem = &orchestration.Problem{Status: res.StatusCode, Code: body.Code, RetryAfter: out.RetryAfter, ConflictReason: orchestration.ConflictReason(res.StatusCode, body.Reason)}
	}
	var binding string
	values := res.Header.Values(analysis.BatchDiscoveryBindingHeader)
	if len(values) == 1 && len(values[0]) <= 16384 && !strings.Contains(values[0], ",") {
		binding = values[0]
	}
	return out, binding, nil
}

func batchNetworkFailure(err error) (orchestration.GatewayResponse, string, error) {
	// A local cancellation is no evidence of a permanent transport fault.
	if orchestration.TransientTransport(err) || errors.Is(err, context.Canceled) || certificateWait(err) {
		return batchInterrupted()
	}
	return orchestration.GatewayResponse{}, "", orchestration.ErrTransportPermanent
}

func certificateWait(err error) bool {
	var verify *tls.CertificateVerificationError
	if errors.As(err, &verify) {
		var ca x509.UnknownAuthorityError
		var invalid x509.CertificateInvalidError
		return errors.As(err, &ca) || errors.As(err, &invalid) && invalid.Reason == x509.Expired
	}
	// crypto/tls wraps peer alerts in net.OpError with an unexported alert type.
	var op *net.OpError
	if errors.As(err, &op) && op.Op == "remote error" && op.Err != nil {
		switch op.Err.Error() {
		case "tls: bad certificate", "tls: expired certificate", "tls: unknown certificate authority", "tls: certificate required":
			return true
		}
	}
	return false
}

func batchInterrupted() (orchestration.GatewayResponse, string, error) {
	p := &orchestration.Problem{Status: 503, Code: "MCP_BATCH_GATEWAY_INTERRUPTED"}
	return orchestration.GatewayResponse{Status: p.Status, Problem: p}, "", nil
}
