package analysis

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

type selectionStore struct{ *readerStart255 }

func (s *selectionStore) SaveCSVSelection(_ context.Context, _ Scope, b BatchStart, next CSVSelection) error {
	if b.Selection.Revision != s.saved.Selection.Revision {
		return ErrConflict
	}
	var copy CSVSelection
	if err := json.Unmarshal(wire255(next), &copy); err != nil {
		return err
	}
	s.saved.Selection = &copy
	return nil
}
func (s *selectionStore) EarlierCSVAsked(context.Context, Scope, Profile) (bool, error) {
	return false, nil
}
func versionFixture(t *testing.T, profile string) (*opening425, *selectionStore, func(string) error) {
	t.Setenv(manifest.CSVVersionSetting, "true")
	o := newOpening425(t, profile)
	store := &selectionStore{o.st}
	bind, _ := DecodeBatchStartBinding(store.prepared.StartBinding)
	bind.Scope = append(bind.Scope, csvReview)
	slices.Sort(bind.Scope)
	store.prepared.StartBinding = signedStart(bind)
	run := func(choice string) error {
		_, err := versionStart(t, o, store, store, "", choice)
		return err
	}
	return o, store, run
}
func signedStart(bind BatchStartBinding) string {
	return base64.RawURLEncoding.EncodeToString(wire255(bind)) + "." + strings.Repeat("A", 43)
}

// versionStart is one call of the chat. Without a key it repeats the first command.
func versionStart(t *testing.T, o *opening425, st Store, store *selectionStore, key, choice string) (BatchStart, error) {
	bind, _ := DecodeBatchStartBinding(store.prepared.StartBinding)
	if key != "" && key != bind.CommandKey {
		bind.CommandKey, bind.StartRef = key, uuid.NewString()
		store.prepared.StartBinding, store.prepared.Ref = signedStart(bind), bind.StartRef
		store.prepared.ExpiresAtMs = time.Now().Add(time.Hour).UnixMilli()
	}
	i := orchestration.Identity{PrincipalID: bind.Subject, ServicePrincipalID: bind.Client, ActorType: "HUMAN", Delegation: "test", TenantID: bind.Tenant, Issuer: bind.Issuer, Audience: bind.Audience, Scopes: bind.Scope}
	snap, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	c := Coordinator{Manifest: snap, Store: st, PreviewPageSize: 3, Service: &orchestration.Service{Auth: o, Admission: o, Gateway: o, FingerprintKey: make([]byte, 32)}, CSVChoice: choice}
	return c.StartBatch(WithBatchMandateGateway(t.Context(), store), i, bind.AssetID, bind.ProfileID, bind.SchemaHash, bind.CommandKey, "proof", bind.UnitProfileRef, BatchDiscoveryContext{TableDiscoveryVersion: 1})
}

func TestDestinationUnavailable780(t *testing.T) {
	vocabularies425(t, func(t *testing.T, profile string) {
		for _, status := range []int{404, 502} {
			o, _, run := versionFixture(t, profile)
			normal := o.execute
			o.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
				if r.RowOperation == orchestration.RowDestinations {
					if status == 404 {
						return orchestration.GatewayResponse{Status: status}, nil
					}
					return orchestration.GatewayResponse{Status: status, Body: []byte(`{"code":"CSV_VERSION_RESPONSE_INVALID","status":"REJECTED"}`)}, nil
				}
				if r.CapabilityID == csvOpen {
					t.Fatal("silent opening")
				}
				return normal(r)
			}
			if err := run(""); !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			var q *CSVQuestion
			if err := run(""); !errors.As(err, &q) || len(q.Options) != 1 {
				t.Errorf("%d: %v", status, err)
			}
		}
	})
}

func TestCSVVersionGatewayRestart(t *testing.T) {
	vocabularies425(t, func(t *testing.T, profile string) {
		o, store, run := versionFixture(t, profile)
		d := CSVDestination{Mode: "REPLACE", SourceID: "csv-" + uuid.NewString(), BasePracticeRef: uuid.NewString(), BasePublicationRef: "bundle-a"}
		reads, opens := 0, 0
		var sent []csvObject
		normal := o.execute
		o.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			switch {
			case r.RowOperation == orchestration.RowDestinations:
				reads++
				if r.CapabilityID != csvRead || string(r.Arguments) != "{}" || r.GatewayBindingRef != "capability://"+csvRead || r.MaxResultBytes != 65536 {
					t.Fatal("route", r.CapabilityID, r.GatewayBindingRef)
				}
				if reads == 1 {
					return orchestration.GatewayResponse{Status: 503, RetryAfter: "90"}, nil
				}
				return orchestration.GatewayResponse{Status: 200, Body: wire255([]CSVList{seenList("Primo", d)})}, nil
			case r.CapabilityID == csvOpen:
				opens++
				args := previewObject(r.Arguments)
				sent = append(sent, args)
				if args["destination"].(csvObject)["basePublicationRef"] != d.BasePublicationRef || len(args) != 9 {
					t.Fatal(args)
				}
				if opens == 1 {
					return orchestration.GatewayResponse{Status: 409, Body: []byte(`{"status":"REJECTED","code":"CSV_BASE_CHANGED"}`)}, nil
				}
				if opens == 2 {
					return orchestration.GatewayResponse{Status: 422, Body: []byte(`{"status":"REJECTED","code":"CSV_KEY_CHANGE","instruction":"private"}`)}, nil
				}
				t.Fatal("unexpected opening")
			}
			return normal(r)
		}
		if err := run(""); !errors.Is(err, context.Canceled) {
			t.Fatal("fixture mandate checkpoint", err)
		}
		var wait *CSVOpeningWait
		if err := run(""); !errors.As(err, &wait) || reads != 1 || opens != 0 || time.Until(wait.Due()) < 80*time.Second {
			t.Fatal("outage", err, reads, opens, store.saved.Selection)
		}
		if err := run(""); !errors.As(err, &wait) || reads != 1 {
			t.Fatal("early retry", err)
		}
		store.saved.Selection.Due = time.Now().Add(-time.Second)
		var q *CSVQuestion
		if err := run(""); !errors.As(err, &q) || opens != 0 || len(q.Options) != 2 {
			t.Fatal("question", err, reads, opens, store.saved.Selection)
		}
		first := q.Options[0].Token
		old := o.execute
		o.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			result, err := old(r)
			if opens == 1 {
				d.BasePublicationRef = "bundle-b"
			}
			return result, err
		}
		if err := run(first); !errors.As(err, &q) || q.State != "BASE_CHANGED" || opens != 1 || reads != 3 {
			t.Fatal("changed", err, reads, opens, store.saved.Selection)
		}
		if err := run(first); !errors.As(err, &q) || opens != 1 {
			t.Fatal("old choice", err)
		}
		var refused *CSVVersionRefusal
		if err := run(q.Options[0].Token); !errors.As(err, &refused) || refused.Code != "CSV_KEY_CHANGE" || opens != 2 || sent[0]["commandKey"] == sent[1]["commandKey"] {
			t.Fatal("key change", err, opens)
		}
		if err := run(""); !errors.As(err, &refused) || opens != 2 || reads != 3 {
			t.Fatal("terminal", err)
		}
	})
}

func TestCSVVersionSuccessfulOpening(t *testing.T) {
	vocabularies425(t, func(t *testing.T, profile string) {
		for _, mode := range []string{"NEW", "REPLACE"} {
			t.Run(mode, func(t *testing.T) {
				o, store, run := versionFixture(t, profile)
				source := "csv-" + uuid.NewString()
				previous := CSVDestination{"REPLACE", source, uuid.NewString(), "bundle"}
				oldSource := response255(owner255(t), "PIN_CSV_MIXED")["sourceId"].(string)
				normal := o.execute
				calls := 0
				o.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
					if r.RowOperation == orchestration.RowDestinations {
						calls++
						lists := []CSVList{}
						if mode == "REPLACE" {
							lists = append(lists, seenList("Primo", previous))
						}
						return orchestration.GatewayResponse{Status: 200, Body: wire255(lists)}, nil
					}
					res, err := normal(r)
					res.Body = []byte(strings.ReplaceAll(string(res.Body), oldSource, source))
					return res, err
				}
				if err := run(""); !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
				o.failPin = true
				var q *CSVQuestion
				if err := run(""); !errors.As(err, &q) || len(o.open) != 0 {
					t.Fatal("before selection", err)
				}
				err := run(q.Options[0].Token)
				if err == nil || len(o.open) != 1 || store.saved.Selection.State != "OPENING" {
					t.Fatal("interrupted", err, len(o.open))
				}
				if err = run(""); err != nil || store.saved.CSV == nil || store.saved.CSV.Destination.Mode != mode || !store.saved.Seeded || calls != 1 || len(o.open) != 1 {
					t.Fatal("resume", err, calls, len(o.open))
				}
				if err = run(""); err != nil || len(o.open) != 1 || calls != 1 {
					t.Fatal("duplicate completion", err)
				}
			})
		}
	})
}
