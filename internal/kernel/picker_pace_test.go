package kernel

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Voce 108: after the picker link the chat keeps checking by itself. The
// first check comes after about 30 seconds, the next ones are spaced more
// and more, until the link expires. A direct status read of a pending
// selection never asks the person to come back and write in the chat.
func TestPickerPendingIsPacedUntilTheLinkExpires(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		snapshot, err := manifest.Load()
		if err != nil {
			t.Fatal(err)
		}
		sdk := mcp.NewServer(&mcp.Implementation{Name: "fixture", Version: "1"}, nil)
		s, err := newWorkflowServer(sdk, snapshot, make([]byte, 32))
		if err != nil {
			t.Fatal(err)
		}
		for _, c := range snapshot.ToolEligible() {
			switch c.ToolName {
			case "source.file.upload":
				registerPickerUploadTool(s, c, nil)
				registerPickerHandoffStatusTool(s, c, nil)
			case "ouf.wait":
				s.registerWait(c)
			case "source.file.profile":
				registerUnavailableTool(s, c)
			}
		}
		identity := requestIdentity{Identity: orchestration.Identity{ActorType: "HUMAN", TenantID: "t", PrincipalID: "reader", Delegation: "fixture"}}
		ctx := context.WithValue(context.Background(), identityKey{}, identity)
		contract := nextContract(t)
		const read = "source.file.upload.status"
		const id = "11111111-1111-4111-8111-111111111111"
		start := time.Now()
		until := start.Add(10 * time.Minute).Format(time.RFC3339)
		const link = "https://owner.invalid/choose"
		pending := func(issued time.Time) nextstep.Object {
			return nextstep.Object{"handoffId": id, "state": "PENDING", "status": "PENDING",
				"issuedAt": issued.Format(time.RFC3339), "waitUntil": until, "observationVersion": "1"}
		}
		project := func(tool string, input, owner nextstep.Object) nextstep.Object {
			t.Helper()
			return checkNext(t, contract, s.decorate(ctx, s.tools[tool], input, &mcp.CallToolResult{StructuredContent: owner}))
		}

		// The link comes first: the person sees it, then the chat waits.
		issued := pending(start)
		issued["pickerUrl"] = link
		next := project("source.file.upload", nextstep.Object{}, issued)
		human, _ := next["human"].(nextstep.Object)
		if next["action"] != "WAIT_FOR_HUMAN" || next["tool"] != "ouf.wait" || human["reviewUrl"] != link || next["pollAfterSeconds"] != float64(30) {
			t.Fatal("the link must be shown before a wait whose first check is after 30 seconds", next)
		}
		token := next["arguments"].(nextstep.Object)["waitRef"].(string)

		// A status read of a pending selection continues the wait.
		for _, c := range []struct {
			issued time.Time
			after  float64
		}{{start, 30}, {start.Add(-2 * time.Minute), 60}, {start.Add(-10 * time.Minute), 300}} {
			next = project(read, nextstep.Object{"handoffId": id}, pending(c.issued))
			deadline, _ := time.Parse(time.RFC3339Nano, fmt.Sprint(next["deadline"]))
			if !strings.Contains(next["userMessage"].(string), link) || next["action"] != "POLL" || next["tool"] != "ouf.wait" || next["pollAfterSeconds"] != c.after || !deadline.Equal(start.Add(10*time.Minute).Truncate(time.Second)) {
				t.Fatal("a pending selection must be checked again with ouf.wait", c.after, next)
			}
		}

		// ouf.wait reads the owner only from the first check onwards and
		// postpones the following check, keeping the same link.
		var req mcp.CallToolRequest
		if err := json.Unmarshal([]byte(`{"params":{"name":"ouf.wait","arguments":{}}}`), &req); err != nil {
			t.Fatal(err)
		}
		var reads []time.Duration
		reg := s.tools[read]
		reg.run = func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			reads = append(reads, time.Since(start))
			return &mcp.CallToolResult{StructuredContent: pending(start)}, nil
		}
		s.tools[read] = reg
		var after float64
		for range 3 {
			result := s.wait(ctx, &req, token)
			next = checkNext(t, contract, result)
			human, _ = next["human"].(nextstep.Object)
			if next["action"] != "WAIT_FOR_HUMAN" || human["reviewUrl"] != link || !strings.Contains(next["userMessage"].(string), link) {
				t.Fatal("the pending wait must keep the picker link", next)
			}
			after, _ = next["pollAfterSeconds"].(float64)
			token = next["arguments"].(nextstep.Object)["waitRef"].(string)
		}
		if len(reads) == 0 || reads[0] < 30*time.Second {
			t.Fatal("the first check must come after 30 seconds", reads)
		}
		for i := 2; i < len(reads); i++ {
			if reads[i]-reads[i-1] < reads[i-1]-reads[i-2] {
				t.Fatal("checks must be spaced more and more", reads)
			}
		}
		if len(reads) > 3 || after < 30 {
			t.Fatal("a pending check must postpone the next one", reads, after)
		}

		// The wait offered by a direct status read also keeps checking.
		next = project(read, nextstep.Object{"handoffId": id}, pending(start))
		before := len(reads)
		for range 10 {
			next = checkNext(t, contract, s.wait(ctx, &req, next["arguments"].(nextstep.Object)["waitRef"].(string)))
			if len(reads) > before {
				break
			}
		}
		if !strings.Contains(next["userMessage"].(string), link) || len(reads) != before+1 || next["action"] != "POLL" || next["tool"] != "ouf.wait" || next["reasonCode"] != "FILE_SELECTION_PENDING" {
			t.Fatal("a pending status wait must be followed by another wait", next)
		}
	})
}
