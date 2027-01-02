package kernel

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/adapter/hostfiles"
	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/authorization"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const examplePicker = "https://picker.invalid/trusted-human/managed-files/"

func catalogueSession(t *testing.T, s *workflowServer, scopes string) *mcp.ClientSession {
	t.Helper()
	h := governedTestHandler(s.httpHandler(), analysis.Scope{Service: "mcp", Principal: "person", Tenant: "tenant"}, scopes)
	return connectRevisionSession(t, "http://fixture.invalid", &http.Client{Transport: inProcessMCPTransport{h}})
}

// There are four upload registrations and four effective row/version
// profiles. The API and notices can be activated independently in fixtures.
func TestCatalogueCombinations(t *testing.T) {
	for row := range 4 {
		for flags := range 8 {
			t.Run(fmt.Sprintf("rows%d-flags%d", row, flags), func(t *testing.T) {
				t.Setenv(manifest.RowModelSetting, strconv.FormatBool(row > 0))
				t.Setenv(manifest.RowModelV2Setting, strconv.FormatBool(row > 1))
				t.Setenv(manifest.CSVVersionSetting, strconv.FormatBool(row == 3))
				t.Setenv(manifest.CodelistDoubtsSetting, strconv.FormatBool(flags&1 != 0))
				snapshot, err := manifest.Load()
				if err != nil {
					t.Fatal(err)
				}
				for j, c := range snapshot.Capabilities {
					if strings.HasPrefix(c.ToolName, "source.api.") && flags&2 != 0 || (c.ToolName == sourceNoticesTool || c.ToolName == "ouf.ingestion.delta.read") && flags&4 != 0 {
						snapshot.Capabilities[j].PublicationState = "ACTIVE"
					}
				}
				for mode := range 4 {
					var fetcher *hostfiles.Fetcher
					var picker string
					if mode == 1 {
						fetcher = &hostfiles.Fetcher{}
					}
					if mode == 2 {
						picker = examplePicker
					}
					s, err := serverWithManifest(nil, &orchestration.Service{Auth: analysisSDKAuth{}, FingerprintKey: make([]byte, 32)}, fetcher, mode == 3, picker, snapshot)
					if err != nil {
						t.Fatal(err)
					}
					const scopes = "mcp.connect ouf.semantic.discovery codelist.doubt.count ouf.onboarding.schema-notices.read"
					session := catalogueSession(t, s, scopes)
					list, err := session.ListTools(t.Context(), nil)
					if err != nil {
						t.Fatal(err)
					}
					names := map[string]bool{}
					for _, tool := range list.Tools {
						reg, ok := s.tools[tool.Name]
						if !ok || reg.invoke == nil || names[tool.Name] {
							t.Fatalf("unregistered or duplicate %s", tool.Name)
						}
						names[tool.Name] = true
					}
					if len(names) != len(s.tools) || names["source.file.upload"] != (mode == 1 || mode == 2) || names["source.file.upload.status"] != (mode == 2) || names["source.file.attachment_origin_probe"] != (mode == 3) {
						t.Fatalf("mode %d: unexpected tools %v", mode, names)
					}
					check := func(msg string) {
						t.Helper()
						for _, word := range toolWord.FindAllString(msg, -1) {
							if names[word] {
								continue
							}
							for _, c := range snapshot.Capabilities {
								if c.ToolName == word {
									t.Fatalf("mode %d mentions %s", mode, word)
								}
							}
							if word == "source.file.upload.status" || word == "source.file.attachment_origin_probe" {
								t.Fatal(word)
							}
						}
					}
					instructions := session.InitializeResult().Instructions
					check(instructions)
					for _, name := range []string{"source.api.read", sourceNoticesTool, manifest.CodelistDoubtsTool, "source.file.upload", "ouf.wait"} {
						if strings.Contains(instructions, name) != names[name] {
							t.Fatalf("mode %d instruction for %s", mode, name)
						}
					}
					if names["source.file.upload"] && strings.Contains(instructions, "Non è possibile aggiornare") != (row != 3) {
						t.Fatal("version guidance")
					}
					ctx := context.WithValue(t.Context(), identityKey{}, requestIdentity{Identity: orchestration.Identity{ActorType: "HUMAN", Scopes: strings.Fields(scopes)}})
					for _, open := range []string{"", "https://public.invalid/prefix"} {
						t.Setenv(analysis.OpenDataBaseSetting, open)
						for _, page := range []string{"", "true"} {
							t.Setenv(analysis.TableReviewSetting, page)
							check(s.instructions(ctx))
						}
					}
					for _, tool := range list.Tools {
						check(tool.Description)
						// No effects: a rejected argument exercises each registered handler,
						// including correction alternatives without complete arguments.
						res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: tool.Name, Arguments: nextstep.Object{"unknownField": true}})
						if err != nil || !res.IsError {
							t.Fatalf("%s invalid request: %v", tool.Name, err)
						}
						n := checkNext(t, nextContract(t), res)
						wire, _ := json.Marshal(n)
						check(string(wire))
						checkTarget := func(step nextstep.Object) {
							if target, ok := step["tool"].(string); ok && !names[target] {
								t.Fatalf("%s suggests %s", tool.Name, target)
							}
						}
						checkTarget(n)
						alternatives, _ := n["alternatives"].([]any)
						for _, alt := range alternatives {
							checkTarget(alt.(nextstep.Object))
						}
					}
					session.Close()
				}
			})
		}
	}
}

// The fixture binds scopes different from the capability names. The same
// server serves clients with and without those scopes, in both orders.
func TestCataloguePolicyScopes(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(manifest.CodelistDoubtsSetting, "true")
	snapshot, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	b := authorization.PolicyBundle{BundleID: "fixture", Version: 1, PublishedAt: now}
	scopes := []string{"mcp.connect", "ouf.semantic.discovery", "codelist.doubt.count"}
	required := map[string]string{}
	for _, c := range snapshot.ToolEligible() {
		if c.ToolName == "ouf.wait" {
			continue
		}
		id, op := c.RequiredAuthorization, c.OperationClass
		switch c.ToolName {
		case "ouf.system.status", "ouf.operations.summary", "ouf.operations.incidents":
			id = c.CapabilityID
		case "source.analysis.plan", "source.analysis.read", "source.analysis.step", "source.analysis.decide":
			op = "READ"
		}
		scope := "test." + id
		required[c.ToolName] = scope
		if slices.Contains(scopes, scope) {
			continue
		}
		scopes = append(scopes, scope)
		b.Capabilities = append(b.Capabilities, authorization.CapabilityDescriptor{CapabilityID: id, Operation: op, RequiredScope: scope, AllowedActors: []string{"HUMAN"}})
	}
	required["source.file.upload.status"] = required["source.file.upload"]
	cache := authorization.NewCache(&ingestionBundleSource{authorization.ActivePolicyBundle{BundleID: b.BundleID, BundleVersion: 1, ActivatedAt: now, Bundle: b}})
	if err := cache.Refresh(t.Context()); err != nil {
		t.Fatal(err)
	}
	s, err := serverWithManifest(nil, &orchestration.Service{Auth: cache, FingerprintKey: make([]byte, 32)}, nil, false, examplePicker, snapshot)
	if err != nil {
		t.Fatal(err)
	}
	for _, granted := range []string{strings.Join(scopes, " "), "mcp.connect", strings.Join(scopes, " ")} {
		client := catalogueSession(t, s, granted)
		list, err := client.ListTools(t.Context(), nil)
		if err != nil {
			t.Fatal(err)
		}
		if list.CacheScope != "private" || list.TTLMs != 0 {
			t.Fatal("the catalogue must not be shared between tokens")
		}
		if granted == "mcp.connect" {
			if len(list.Tools) != 1 || list.Tools[0].Name != "ouf.wait" || strings.Contains(client.InitializeResult().Instructions, "source.") {
				t.Fatal("restricted catalogue")
			}
			ctx := context.WithValue(t.Context(), identityKey{}, requestIdentity{Identity: orchestration.Identity{ActorType: "HUMAN", Scopes: []string{"mcp.connect"}}})
			for name, scope := range required {
				// Corrections with no arguments used to bypass target validation.
				correction := nextstep.Block("INVALID_TOOL_ARGUMENTS", name, "Verifica gli argomenti di "+name+".")
				result := s.validateNextFor(ctx, name, workflowError(nextstep.Object{"next": correction}))
				wire, _ := json.Marshal(result)
				if strings.Contains(string(wire), name) {
					t.Fatalf("unavailable correction %s", name)
				}
				denied, err := client.CallTool(t.Context(), &mcp.CallToolParams{Name: name, Arguments: nextstep.Object{}})
				if err != nil || !denied.IsError {
					t.Fatal(name, err)
				}
				step := checkNext(t, nextContract(t), denied)
				if explicit := s.tools[name].capability.RequiredScope; explicit != "" {
					scope = explicit
				}
				if step["reasonCode"] != "SCOPE_MISSING" || !strings.Contains(step["userMessage"].(string), scope) || !strings.Contains(step["userMessage"].(string), "amministratore") {
					t.Fatal(name, step)
				}
			}
			continue
		}
		if len(list.Tools) != len(required)+1 {
			t.Fatalf("listed %d of %d", len(list.Tools), len(required)+1)
		}
		for _, tool := range list.Tools {
			claimed, ok := tool.Meta["ouf/requiredScopes"].([]any)
			if !ok {
				t.Fatal(tool.Name, "missing scope inventory")
			}
			if tool.Name == "ouf.wait" {
				if len(claimed) != 0 || tool.Meta["ouf/boundRead"] != true {
					t.Fatal("bound read")
				}
				continue
			}
			if !slices.Contains(claimed, any(required[tool.Name])) {
				t.Fatal(tool.Name, claimed)
			}
			if explicit := s.tools[tool.Name].capability.RequiredScope; explicit != "" && !slices.Contains(claimed, any(explicit)) {
				t.Fatal(tool.Name, "missing explicit scope")
			}
		}
	}
}
