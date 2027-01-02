package httpclient

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// A late refusal must not evict another call's replacement.
func (s *ClientCredentialsTokenSource) discardLocked(ctx context.Context, token string) bool {
	if token == "" || s.token != token {
		return false
	}
	s.token, s.expiresAt = "", time.Time{}
	slog.WarnContext(ctx, "service credential rejected, cached token discarded")
	return true
}

type workload struct {
	source  TokenSource
	client  *http.Client
	private *orchestration.Identity
}

func (w *workload) token(ctx context.Context, rejected string) (string, error) {
	source, ok := w.source.(*ClientCredentialsTokenSource)
	if !ok {
		return w.source.Token(ctx)
	}
	var identity orchestration.Identity
	if w.private != nil {
		identity = *w.private
	}
	token, client, err := source.boundToken(ctx, identity, rejected)
	if w.private != nil {
		w.client = client
	}
	return token, err
}

// Keep issuer failures separate from potentially ambiguous owner I/O.
func (w *workload) send(req *http.Request, token string) (response *http.Response, transportErr, credentialErr error) {
	res, err := w.client.Do(req)
	source, ok := w.source.(*ClientCredentialsTokenSource)
	if err != nil || !ok || !workloadRefused(res) {
		return res, err, nil
	}
	// Streaming uploads may have no way to reproduce the original bytes.
	if req.Context().Err() != nil || req.Body != nil && req.GetBody == nil {
		source.mu.Lock()
		source.discardLocked(req.Context(), token)
		source.mu.Unlock()
		return res, nil, nil
	}
	res.Body.Close()
	fresh, err := w.token(req.Context(), token)
	if err != nil {
		return nil, nil, err
	}
	retry := req.Clone(req.Context())
	if req.Body != nil {
		retry.Body, err = req.GetBody()
		if err != nil {
			return nil, err, nil
		}
	}
	retry.Header.Set("Authorization", "Bearer "+fresh)
	res, err = w.client.Do(retry)
	return res, err, nil
}

func doWorkload(req *http.Request, client *http.Client, source TokenSource, correlation string) (*http.Response, error) {
	w := workload{source: source, client: client}
	token, err := w.token(req.Context(), "")
	if err != nil {
		return nil, err
	}
	headers(req, token, correlation, "", "")
	res, err, issuerErr := w.send(req, token)
	if issuerErr != nil {
		return nil, issuerErr
	}
	return res, err
}

type refusalBody struct {
	io.Reader
	io.Closer
}

// Only Gateway authentication failures precede dispatch. Preserve all other
// answers for the caller, including oversized and interrupted bodies.
func workloadRefused(res *http.Response) bool {
	if res.StatusCode != 401 && res.StatusCode != 403 || res.Header.Get("X-Backend-Request-ID") != "" {
		return false
	}
	// The mark of RFC 6750. The Gateway answers a retired signing key this way, with an HTML page.
	if res.StatusCode == 401 && strings.Contains(res.Header.Get("WWW-Authenticate"), `error="invalid_token"`) {
		return true
	}
	const limit = 16384
	body := bufio.NewReaderSize(res.Body, limit+1)
	res.Body = refusalBody{body, res.Body}
	raw, err := body.Peek(limit + 1)
	if err != io.EOF {
		return false
	}
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || bytes.Equal(raw, []byte("Unauthorized")) {
		return res.StatusCode == 401
	}
	var fields map[string]json.RawMessage
	if !analysis.ValidEvidenceJSON(raw) || json.Unmarshal(raw, &fields) != nil || fields == nil {
		return false
	}
	if len(fields) == 0 {
		return res.StatusCode == 401
	}
	var code string
	if fields["reason"] != nil || fields["error"] != nil || json.Unmarshal(fields["code"], &code) != nil {
		return false
	}
	return code == "SERVICE_CREDENTIAL_REJECTED" || code == "INVALID_TOKEN"
}
