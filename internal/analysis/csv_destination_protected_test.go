package analysis

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/fileprivacy"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

func destinationSample(t *testing.T, name string) []byte {
	t.Helper()
	v, err := os.ReadFile("testdata/b-destination-" + name + ".json")
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestB3DestinationSamples(t *testing.T) {
	for _, mode := range []string{"new", "replace"} {
		var d CSVDestination
		if json.Unmarshal(destinationSample(t, mode), &d) != nil || !d.valid() {
			t.Fatal(mode)
		}
		if mode == "replace" {
			raw := wire255([]any{seenList("", d), json.RawMessage(destinationSample(t, "legacy"))})
			lists, err := readCSVLists(fileprivacy.Destinations(raw))
			if err != nil || len(lists) != 2 || lists[0].Destination != d || lists[1].ReasonCode != "CSV_BEFORE_VERSIONS" {
				t.Error("lost publication or legacy entry")
			}
			for _, bad := range []string{"bundle:1:sha256:abcd", "bundle:1:sha256:" + strings.Repeat("A", 64), "a/b", "a\x01", strings.Repeat("a", 513)} {
				d.BasePublicationRef = bad
				if d.valid() {
					t.Error("invalid publication accepted")
				}
			}
		}
	}
}

func TestB3DestinationProtected(t *testing.T) {
	vocabularies425(t, func(t *testing.T, profile string) {
		for _, reason := range []string{"same-minute", "same-second", "legacy", "size", "ROW_SIZE"} {
			t.Run(reason, func(t *testing.T) {
				o, store, run := versionFixture(t, profile)
				normal := o.execute
				creates := 0
				o.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
					if r.RowOperation == orchestration.RowDestinations {
						a, b := listed(""), listed("")
						b.VisibleSince = "2026-12-26T17:03:59Z"
						body := wire255([]CSVList{a, b})
						switch reason {
						case "same-second":
							body = wire255([]CSVList{a, listed("")})
						case "legacy":
							body = wire255([]any{json.RawMessage(destinationSample(t, "legacy"))})
						case "size":
							body = []byte("[]" + strings.Repeat(" ", 65535))
						case "ROW_SIZE":
							return orchestration.GatewayResponse{Status: 413, Body: []byte(`{"status":"REJECTED","code":"ROW_SIZE"}`)}, nil
						}
						return orchestration.GatewayResponse{Status: 200, Body: body}, nil
					}
					if r.CapabilityID == csvRead {
						creates++
						return orchestration.GatewayResponse{Status: 503, RetryAfter: "90"}, nil
					}
					return normal(r)
				}
				if err := run(""); !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
				var wait *CSVOpeningWait
				if err := run(""); !errors.As(err, &wait) || creates != 1 || time.Until(wait.Due()) < 80*time.Second || store.saved.Selection.Selected != nil {
					t.Fatal("expected protected selection and durable wait", err, creates)
				}
			})
		}
	})
}

// A new coordinator handles every call. The owner command survives a
// lost answer, while the subsequent read carries only the saved reference.
func TestB3DestinationResume(t *testing.T) {
	vocabularies425(t, func(t *testing.T, profile string) {
		for _, mode := range []string{"new", "replace"} {
			t.Run(mode, func(t *testing.T) {
				o, store, run := versionFixture(t, profile)
				var dest CSVDestination
				if json.Unmarshal(destinationSample(t, mode), &dest) != nil {
					t.Fatal("sample")
				}
				if mode == "replace" {
					dest.SourceID = o.sourceID
				}
				normal := o.execute
				const ref = "00000000-0000-4000-8000-000000000022"
				var command string
				var revision int64
				calls := 0
				o.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
					switch r.RowOperation {
					case orchestration.RowDestinations:
						return orchestration.GatewayResponse{Status: 200, Body: []byte("[]" + strings.Repeat(" ", 65534))}, nil
					case orchestration.RowDestinationSelection:
						calls++
						if r.CapabilityID != csvRead || r.OperationClass != "READ" || r.Identity.Delegation == "" || r.CodelistExchange || !orchestration.DestinationArguments(r.RowOperation, r.Arguments) {
							t.Fatal("invalid binding")
						}
						receipt := csvObject{"selectionRef": ref, "state": "PENDING", "expiresAt": time.Now().UTC().Add(14 * time.Minute), "destination": nil}
						switch calls {
						case 1:
							command = string(r.Arguments)
							revision = store.saved.Selection.Page.Revision
							args := previewObject(r.Arguments)
							if args["analysisId"] != store.saved.ID || !strings.Contains(command, `"selectionRevision":`+string(wire255(revision))) {
								t.Fatal("wrong plan or revision")
							}
							return orchestration.GatewayResponse{Status: 502, Body: []byte(`{"status":"REJECTED","code":"CSV_VERSION_RESPONSE_INVALID"}`), RetryAfter: "20"}, nil
						case 2:
							if string(r.Arguments) != command {
								t.Fatal("new key on retry")
							}
						case 3:
							if string(r.Arguments) != `{"selectionRef":"`+ref+`"}` {
								t.Fatal("wrong read")
							}
							receipt["state"], receipt["destination"] = "SELECTED", dest
						default:
							t.Fatal("unexpected lookup")
						}
						return liveResponse(receipt), nil
					}
					return normal(r)
				}
				_ = run("")
				var q *CSVQuestion
				if err := run(""); !errors.As(err, &q) || len(q.Options) != 1 || q.PageToken == "" || calls != 0 {
					t.Fatal("65536 bytes", err)
				}
				old := q.Options[0].Token
				var wait *CSVOpeningWait
				if err := run(q.PageToken); !errors.As(err, &wait) || time.Until(wait.Due()) < 19*time.Second {
					t.Fatal("retry", err)
				}
				if err := run(""); !errors.As(err, &wait) || calls != 1 {
					t.Fatal("early retry", err)
				}
				store.saved.Selection.Due = time.Now().Add(-time.Second)
				if err := run(""); !errors.As(err, &q) || q.SelectionRef != ref || len(q.Options) != 0 || calls != 2 {
					t.Fatal("pending", err)
				}
				if err := run(old); !errors.As(err, &q) || calls != 2 || len(o.open) != 0 {
					t.Fatal("old answer", err)
				}
				o.failPin = true
				if err := run(""); err == nil || calls != 3 || len(o.open) != 1 || store.saved.Selection.Answer != Digest([]any{"csv-destination", store.saved.ID, revision, dest}) {
					t.Fatal("lost selection", err, calls)
				}
				if err := run(""); err != nil || store.saved.CSV == nil || *store.saved.CSV.Destination != dest || len(o.open) != 1 || calls != 3 {
					t.Fatal("resume", err)
				}
			})
		}
	})
}

func TestB3DestinationStale(t *testing.T) {
	vocabularies425(t, func(t *testing.T, profile string) {
		for _, reason := range []string{"EXPIRED", "STALE", "CSV_WITHDRAWN", "wrong-ref", "revoked", "budget", "tenant", "issuer", "subject"} {
			t.Run(reason, func(t *testing.T) {
				o, store, run := versionFixture(t, profile)
				normal := o.execute
				ref := uuid.NewString()
				calls := 0
				o.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
					switch r.RowOperation {
					case orchestration.RowDestinations:
						return orchestration.GatewayResponse{Status: 200, Body: wire255([]any{json.RawMessage(destinationSample(t, "legacy"))})}, nil
					case orchestration.RowDestinationSelection:
						calls++
						state := "PENDING"
						if calls == 2 {
							switch reason {
							case "CSV_WITHDRAWN":
								return orchestration.GatewayResponse{Status: 410, Body: []byte(`{"status":"REJECTED","code":"CSV_WITHDRAWN"}`)}, nil
							case "wrong-ref":
								ref = uuid.NewString()
							case "STALE":
								state = reason
							default:
								t.Fatal("unexpected dispatch")
							}
						}
						return liveResponse(csvObject{"selectionRef": ref, "state": state, "expiresAt": time.Now().UTC().Add(time.Hour), "destination": nil}), nil
					}
					return normal(r)
				}
				_ = run("")
				var q *CSVQuestion
				if err := run(""); !errors.As(err, &q) || !q.LegacyLists || q.SelectionRef != ref || time.Until(store.saved.Selection.Page.ExpiresAt) < 30*time.Minute {
					t.Fatal("legacy", err)
				}
				switch reason {
				case "EXPIRED":
					store.saved.Selection.Page.ExpiresAt = time.Now()
				case "revoked":
					store.active.State = "REVOKED"
				case "budget":
					store.saved.Selection.Attempts = MaxRetryAttempts
				case "tenant", "issuer", "subject":
					bind, _ := DecodeBatchStartBinding(store.prepared.StartBinding)
					switch reason {
					case "tenant":
						bind.Tenant = "other"
					case "issuer":
						bind.Issuer = "other"
					case "subject":
						bind.Subject = "other"
					}
					store.prepared.StartBinding = signedStart(bind)
				}
				err := run("")
				if len(o.open) > 0 || store.saved.Selection.Selected != nil {
					t.Fatal("opened without choice")
				}
				switch reason {
				case "revoked", "budget", "tenant", "issuer", "subject":
					if err == nil || calls != 1 {
						t.Fatal("not fenced", err)
					}
				case "wrong-ref":
					var blocked *CSVVersionRefusal
					if !errors.As(err, &blocked) || blocked.Code != "CSV_REF" {
						t.Fatal("accepted another reference", err)
					}
				default:
					if !errors.As(err, &q) || q.PageToken == "" || q.SelectionRef != "" || len(q.Options) != 0 {
						t.Fatal("expected new selector", err)
					}
					prev := store.saved.Selection.Revision
					ref = uuid.NewString()
					if reason == "EXPIRED" {
						calls = 0
					}
					if err = run(q.PageToken); !errors.As(err, &q) || q.SelectionRef != ref || store.saved.Selection.Page.Revision <= prev {
						t.Fatal("not renewed", err)
					}
				}
			})
		}
	})
}

func TestB3DestinationLargeList(t *testing.T) {
	var rows []CSVList
	for n := range 240 {
		item := listed("")
		item.VisibleSince = item.since().Add(time.Duration(n) * time.Minute).Format(time.RFC3339)
		rows = append(rows, item)
	}
	raw := wire255(rows)
	if len(raw) > 65536 {
		t.Fatal("fixture too large")
	}
	lists, err := readCSVLists(fileprivacy.Destinations(raw))
	if err != nil || len(lists) != len(rows) {
		t.Fatal("lost entries", err)
	}
	s := CSVSelection{Revision: 1}
	s.offer(lists)
	if s.needsPage() {
		t.Fatal("distinct labels")
	}
	cursor := ""
	for _, row := range rows {
		q := s.question("plan", cursor)
		if len(q.Options) != 3 || q.PageToken == "" || q.Options[0].Token != s.token("plan", row.Destination) || !q.Options[2].More || s.choose("plan", q.PageToken) || s.choose("other", q.Options[0].Token) {
			t.Fatal("cursor or plan binding")
		}
		cursor = q.Options[2].Token
	}
}

func TestB3DestinationDisabled(t *testing.T) {
	t.Setenv(manifest.CSVVersionSetting, "false")
	p := Profile{AssetID: "00000000-0000-4000-8000-000000000001", ProfileID: "00000000-0000-4000-8000-000000000002", UnitRef: "table:0", Version: 1, SchemaHash: "sha256:" + strings.Repeat("a", 64)}
	args, b, err := openingCommand("fixture", "", p, "")
	// Opening captured from the pre-B3 code, including its command identity.
	const want = `{"assetId":"00000000-0000-4000-8000-000000000001","commandKey":"ebe77562-d934-5227-a8e6-69acfd750981","contract":"ouf.row-model.v2","unitProfileRef":{"profileId":"00000000-0000-4000-8000-000000000002","profileVersion":1,"unitRef":"table:0","schemaHash":"sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}}`
	if err != nil || b.Destination != nil || string(wire255(args)) != want {
		t.Fatal("legacy opening changed", err)
	}
	if _, _, err = openingCommand("fixture", "", p, "", CSVDestination{Mode: "NEW"}); err == nil {
		t.Fatal("disabled versioning")
	}
}

type selectionCommitLost struct {
	*selectionStore
	fail bool
}

func (s *selectionCommitLost) SaveCSVSelection(ctx context.Context, scope Scope, b BatchStart, next CSVSelection) error {
	if err := s.selectionStore.SaveCSVSelection(ctx, scope, b, next); err != nil {
		return err
	}
	if s.fail && next.State == "PENDING" {
		s.fail = false
		return sqlFault("08006")
	}
	return nil
}

func TestB3DestinationLostCommit(t *testing.T) {
	vocabularies425(t, func(t *testing.T, profile string) {
		o, store, _ := versionFixture(t, profile)
		run := versionRun(t, o, &selectionCommitLost{store, true}, store)
		normal := o.execute
		creates, reads := 0, 0
		ref := uuid.NewString()
		o.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			switch r.RowOperation {
			case orchestration.RowDestinations:
				return orchestration.GatewayResponse{Status: 200, Body: wire255([]CSVList{listed(""), listed("")})}, nil
			case orchestration.RowDestinationSelection:
				if previewObject(r.Arguments)["selectionRef"] == ref {
					reads++
				} else {
					creates++
				}
				return liveResponse(csvObject{"selectionRef": ref, "state": "PENDING", "expiresAt": time.Now().UTC().Add(10 * time.Minute), "destination": nil}), nil
			}
			return normal(r)
		}
		_ = run("")
		var wait *CSVOpeningWait
		if err := run(""); !errors.As(err, &wait) || !wait.Due().After(time.Now()) || strings.Contains(err.Error(), "private") {
			t.Fatal("failed commit must wait")
		}
		var q *CSVQuestion
		if err := run(""); !errors.As(err, &q) || q.SelectionRef != ref || creates != 1 || reads != 1 || len(o.open) > 0 {
			t.Fatal("lost commit not reconciled", err)
		}
	})
}
