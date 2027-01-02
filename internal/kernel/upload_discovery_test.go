package kernel

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/adapter/hostfiles"
	"github.com/GioNob/ouf-mcp-server/internal/adapter/httpclient"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestHostFileToolIsOptInAndAdvertisesFileParameter(t *testing.T) {
	h, err := NewGovernedHTTPHandlerWithHostFiles(slog.New(slog.NewTextHandler(io.Discard, nil)), &orchestration.Service{}, hostfiles.New())
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Header.Set("X-OUF-Gateway-Verified", "true")
		h.ServeHTTP(w, r)
	}))
	defer server.Close()
	client := mcp.NewClient(&mcp.Implementation{Name: "upload-discovery-test", Version: "1"}, nil)
	session, err := client.Connect(context.Background(), &mcp.StreamableClientTransport{Endpoint: server.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	list, err := session.ListTools(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tool := range list.Tools {
		if tool.Name == "source.file.upload" {
			files, ok := tool.Meta["openai/fileParams"].([]any)
			if !ok || len(files) != 1 || files[0] != "file" {
				t.Fatalf("missing host fileParams: %#v", tool.Meta)
			}
			return
		}
	}
	t.Fatal("host-enabled upload tool not discovered")
}

func TestPickerModeUsesSameUploadToolWithoutHostFileParameter(t *testing.T) {
	const picker = "https://widget.example.invalid/trusted-human/managed-files/"
	const ownerURL = "https://widget.example.invalid/trusted-human/managed-files/?handoff=11111111-1111-4111-8111-111111111111"
	const id = "11111111-1111-4111-8111-111111111111"
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var in orchestration.GatewayRequest
		var args map[string]string
		if json.NewDecoder(r.Body).Decode(&in) != nil || json.Unmarshal(in.Arguments, &args) != nil || len(args) != 1 || uuid.Validate(args["commandKey"]) != nil || args["commandKey"] != in.IdempotencyKey || r.Header.Get("X-OUF-Delegation") != "human-proof" || r.URL.Path != "/internal/capabilities/v1/execute/managed.file/handoff-issue" {
			t.Error("invalid delegated issue request")
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"handoffId": id, "pickerUrl": ownerURL, "state": "PENDING", "observationVersion": "1", "issuedAt": time.Now().UTC().Format(time.RFC3339), "waitUntil": time.Now().Add(time.Hour).UTC().Format(time.RFC3339)})
	}))
	defer gateway.Close()
	clientGateway, err := httpclient.NewGateway(gateway.URL+"/internal/capabilities/v1/execute", "fixture")
	if err != nil {
		t.Fatal(err)
	}
	service := &orchestration.Service{RequireDelegation: true, Auth: analysisSDKAuth{}, Gateway: clientGateway, Admission: &statusAdmission{}, FingerprintKey: make([]byte, 32)}
	h, err := NewGovernedHTTPHandlerWithFilePicker(slog.New(slog.NewTextHandler(io.Discard, nil)), service, picker)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Header.Set("X-OUF-Gateway-Verified", "true")
		r.Header.Set("X-OUF-Service-Principal", "mcp")
		r.Header.Set("X-OUF-Principal-ID", "reader")
		r.Header.Set("X-OUF-Tenant-ID", "tenant")
		r.Header.Set("X-OUF-Delegation", "human-proof")
		r.Header.Set("X-OUF-Actor-Type", "HUMAN")
		h.ServeHTTP(w, r)
	}))
	defer server.Close()
	client := mcp.NewClient(&mcp.Implementation{Name: "picker-test", Version: "1"}, nil)
	session, err := client.Connect(context.Background(), &mcp.StreamableClientTransport{Endpoint: server.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	list, err := session.ListTools(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	found := 0
	statusFound := 0
	for _, tool := range list.Tools {
		if tool.Name == "source.file.attachment_origin_probe" {
			t.Fatal("legacy origin probe exposed")
		}
		if tool.Name == "source.file.upload" {
			found++
			ui, ok := tool.Meta["ui"].(map[string]any)
			if !ok || ui["resourceUri"] != pickerHandoffURI {
				t.Fatal("picker handoff widget missing")
			}
			if tool.Meta != nil && tool.Meta["openai/fileParams"] != nil {
				t.Fatal("picker must not request a ChatGPT attachment")
			}
			if tool.Meta["openai/widgetAccessible"] != true {
				t.Fatal("picker widget must be allowed to call tools")
			}
		}
		if tool.Name == "source.file.upload.status" {
			statusFound++
			ui, ok := tool.Meta["ui"].(map[string]any)
			if !ok || ui["resourceUri"] != nil || tool.Meta["openai/widgetAccessible"] != true {
				t.Fatal("status must be a widget-accessible data tool without a template")
			}
			visibility, ok := ui["visibility"].([]any)
			if !ok || len(visibility) != 2 || visibility[0] != "model" || visibility[1] != "app" {
				t.Fatalf("status must be available to MCP models and apps: %#v", ui)
			}
		}
	}
	if found != 1 || statusFound != 1 {
		t.Fatalf("expected one upload tool and one app-only status tool, got %d and %d", found, statusFound)
	}
	result, err := session.CallTool(context.Background(), &mcp.CallToolParams{Name: "source.file.upload", Arguments: map[string]any{}})
	if err != nil || result == nil || result.IsError {
		t.Fatalf("invalid picker result: %+v %v", result, err)
	}
	structured, ok := result.StructuredContent.(map[string]any)
	if !ok || structured["pickerUrl"] != ownerURL || structured["handoffId"] != id {
		t.Fatal("owner receipt lost", structured)
	}
	next := checkNext(t, nextContract(t), result)
	if next["action"] != "WAIT_FOR_HUMAN" || next["human"].(map[string]any)["reviewUrl"] != ownerURL {
		t.Fatal(next)
	}
}

func TestPickerRejectsUntrustedURL(t *testing.T) {
	for _, raw := range []string{"http://api.ouf-lab.it/trusted-human/managed-files/", "https://example.com/other", "https://api.ouf-lab.it/trusted-human/managed-files/?target=evil"} {
		if _, err := NewGovernedHTTPHandlerWithFilePicker(slog.New(slog.NewTextHandler(io.Discard, nil)), &orchestration.Service{}, raw); err == nil {
			t.Fatalf("accepted invalid picker URL %s", raw)
		}
	}
}

func TestHostOriginProbeReportsOnlyOriginWithoutFetchingOrUploading(t *testing.T) {
	h, err := NewGovernedHTTPHandlerWithHostOriginProbe(slog.New(slog.NewTextHandler(io.Discard, nil)), &orchestration.Service{})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Header.Set("X-OUF-Gateway-Verified", "true")
		r.Header.Set("X-OUF-Delegation", "human-proof")
		r.Header.Set("X-OUF-Actor-Type", "HUMAN")
		h.ServeHTTP(w, r)
	}))
	defer server.Close()
	client := mcp.NewClient(&mcp.Implementation{Name: "host-origin-test", Version: "1"}, nil)
	session, err := client.Connect(context.Background(), &mcp.StreamableClientTransport{Endpoint: server.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	list, err := session.ListTools(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	probeFound := false
	for _, tool := range list.Tools {
		if tool.Name == "source.file.upload" {
			t.Fatal("upload action must not be advertised in probe mode")
		}
		if tool.Name == "source.file.attachment_origin_probe" {
			probeFound = true
			ui, ok := tool.Meta["ui"].(map[string]any)
			if !ok || ui["resourceUri"] != attachmentProbeURI {
				t.Fatal("read-only attachment widget was not linked")
			}
			if tool.Annotations == nil || !tool.Annotations.ReadOnlyHint {
				t.Fatal("origin probe must be read-only")
			}
			files, ok := tool.Meta["openai/fileParams"].([]any)
			if !ok || len(files) != 1 || files[0] != "file" {
				t.Fatalf("probe missing host file parameter: %#v", tool.Meta)
			}
		}
	}
	if !probeFound {
		t.Fatal("origin probe not advertised")
	}
	result, err := session.CallTool(context.Background(), &mcp.CallToolParams{Name: "source.file.attachment_origin_probe", Arguments: map[string]any{
		"file": map[string]any{"file_id": "file_attached", "download_url": "https://files.example.org/private?token=sensitive", "mime_type": "text/csv"},
	}})
	if err != nil || result.IsError || len(result.Content) != 1 {
		t.Fatalf("invalid probe result: %+v %v", result, err)
	}
	encoded, _ := json.Marshal(result.Content)
	if !bytes.Contains(encoded, []byte("file_attached")) || !bytes.Contains(encoded, []byte("https://files.example.org")) || bytes.Contains(encoded, []byte("sensitive")) || bytes.Contains(encoded, []byte("/private")) {
		t.Fatalf("probe did not isolate origin: %s", encoded)
	}
}

func TestUploadResultProjectsOnlySafeAssetIdentity(t *testing.T) {
	const asset = `00000000-0000-4000-8000-000000000001`
	filtered, ok := safeUploadAsset([]byte(`{"assetId":"` + asset + `","status":"STAGED","staging_ref":"object://private","download_url":"https://secret"}`))
	if !ok || bytes.Contains(filtered, []byte("staging_ref")) || bytes.Contains(filtered, []byte("download_url")) {
		t.Fatal("upload result leaked owner fields")
	}
	for _, bad := range []string{`{"assetId":"other","status":"STAGED"}`, `{"assetId":"` + asset + `","status":"ACTIVE"}`} {
		if _, ok := safeUploadAsset([]byte(bad)); ok {
			t.Fatal("invalid upload result accepted")
		}
	}
}
