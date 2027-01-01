package httpclient

import (
	"context"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/GioNob/ouf-mcp-server/internal/recovery"
	"github.com/google/uuid"
)

// recoveryLedger offers one attempt until its outcome is known or closed.
type recoveryLedger struct {
	candidate recovery.Candidate
	applied   []recovery.OwnerEvidence
}

func (l *recoveryLedger) MarkStaleAndClaim(context.Context, time.Time, time.Time, string, time.Duration, int) ([]recovery.Candidate, error) {
	if n := len(l.applied); n > 0 && l.applied[n-1].Outcome != "UNKNOWN" {
		return nil, nil
	}
	return []recovery.Candidate{l.candidate}, nil
}
func (l *recoveryLedger) HoldRecovery(context.Context, uuid.UUID, string) error {
	panic("transient owner fault held permanently")
}

func (l *recoveryLedger) ApplyOwnerEvidence(_ context.Context, _ uuid.UUID, _ string, e recovery.OwnerEvidence) error {
	l.applied = append(l.applied, e)
	return nil
}
func (l *recoveryLedger) CloseLostReads(context.Context, time.Time, int) (int, error) {
	return 0, nil
}
func (l *recoveryLedger) ExpireUnknown(context.Context, time.Time, time.Time, int) (int, error) {
	return 0, nil
}

func missingName() error {
	return &net.OpError{Op: "dial", Net: "tcp", Err: &net.DNSError{Err: "no such host", Name: "gw.invalid", IsNotFound: true}}
}

func answer(status int, body string) (*http.Response, error) {
	return &http.Response{StatusCode: status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body))}, nil
}

// recoverAfter runs one maintenance cycle during the fault and one after it.
func recoverAfter(t *testing.T, during func() (*http.Response, error)) []recovery.OwnerEvidence {
	t.Helper()
	c, err := NewRecovery("https://gw.invalid/recovery", "synthetic")
	if err != nil {
		t.Fatal(err)
	}
	cycles := 0
	c.Client.Transport = csvTransport(func(*http.Request) (*http.Response, error) {
		if cycles == 0 {
			return during()
		}
		return answer(200, `{"BackendRequestID":"backend","Outcome":"SUCCEEDED","OutcomeCode":"OK","ActualToolCalls":1}`)
	})
	ledger := &recoveryLedger{candidate: recovery.Candidate{AttemptID: uuid.New(), BackendRequestID: "backend", Owner: "udp", CapabilityID: "cap", CorrelationID: "corr"}}
	worker := recovery.Service{Store: ledger, Owner: c, WorkerID: "worker", Lease: time.Minute, AdmissionGrace: time.Minute, MaxUnknownHold: time.Hour, Batch: 1}
	for ; cycles < 2; cycles++ {
		if _, err := worker.RunOnce(t.Context(), time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	return ledger.applied
}

func TestRecoveryResumesAfterPassingFault(t *testing.T) {
	for name, during := range map[string]func() (*http.Response, error){
		"name not found": func() (*http.Response, error) { return nil, missingName() },
		"not reachable": func() (*http.Response, error) {
			return nil, &net.OpError{Op: "dial", Err: errors.New("no route")}
		},
		"connection lost": func() (*http.Response, error) { return nil, &net.OpError{Op: "read", Err: errors.New("reset")} },
		"cancelled":       func() (*http.Response, error) { return nil, context.Canceled },
		"not JSON":        func() (*http.Response, error) { return answer(200, "<html>starting</html>") },
		"empty":           func() (*http.Response, error) { return answer(200, "") },
		"cut short":       func() (*http.Response, error) { return answer(200, `{"BackendRequestID":"back`) },
		"body lost":       func() (*http.Response, error) { return &http.Response{StatusCode: 200, Body: csvBrokenBody{}}, nil },
		"gateway 502":     func() (*http.Response, error) { return answer(502, "") },
	} {
		t.Run(name, func(t *testing.T) {
			got := recoverAfter(t, during)
			if len(got) != 2 || got[0].Outcome != "UNKNOWN" || got[1].Outcome != "SUCCEEDED" {
				t.Errorf("recovery did not resume: %+v", got)
			}
		})
	}
}

func TestRecoveryKeepsRealRefusals(t *testing.T) {
	for name, during := range map[string]func() (*http.Response, error){
		"certificate": func() (*http.Response, error) { return nil, x509.UnknownAuthorityError{} },
		"TLS alert":   func() (*http.Response, error) { return nil, &net.OpError{Op: "remote error", Err: errors.New("tls")} },
		"address": func() (*http.Response, error) {
			return nil, &net.OpError{Op: "dial", Err: &net.AddrError{Err: "missing port"}}
		},
		"wrong shape":  func() (*http.Response, error) { return answer(200, `{"Outcome":7}`) },
		"unrecognized": func() (*http.Response, error) { return nil, errors.New("unclassified") },
		"denied":       func() (*http.Response, error) { return answer(403, "") },
	} {
		t.Run(name, func(t *testing.T) {
			if got := recoverAfter(t, during); len(got) != 1 || got[0].Outcome != "UNRESOLVED" {
				t.Errorf("refusal retried: %+v", got)
			}
		})
	}
}

// The same fault has the same meaning with the vocabularies on and off.
func TestGatewayFaultsShareOneClassifier(t *testing.T) {
	for _, on := range []string{"false", "true"} {
		t.Setenv(manifest.RowModelSetting, "true")
		t.Setenv(manifest.RowModelV2Setting, "true")
		t.Setenv(manifest.CodelistSetting, on)
		for name, c := range map[string]struct {
			err  error
			wait bool
		}{
			"name not found": {missingName(), true},
			"no route":       {&net.OpError{Op: "dial", Err: errors.New("no route")}, true},
			"certificate":    {x509.UnknownAuthorityError{}, false},
			"TLS alert":      {&net.OpError{Op: "remote error", Err: errors.New("tls")}, false},
		} {
			out, _, err := batchNetworkFailure(&url.Error{Op: "Post", URL: "https://gw.invalid", Err: c.err})
			if (err == nil && out.Status == 503) != c.wait || !c.wait && !errors.Is(err, orchestration.ErrTransportPermanent) {
				t.Errorf("vocabularies %s, %s: %d %v", on, name, out.Status, err)
			}
		}
	}
}
