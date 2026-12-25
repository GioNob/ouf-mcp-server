package kernel

import (
	"net"
	"net/url"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// A service whose name does not resolve for a moment is a wait for the chat,
// and its address stays out of the answer.
func TestUnresolvedServiceIsAWaitInChat(t *testing.T) {
	err := &url.Error{Op: "Post", URL: "https://private.invalid", Err: &net.OpError{Op: "dial", Err: &net.DNSError{Err: "no such host", Name: "private.invalid", IsNotFound: true}}}
	text := governedCallErrorResult(err).Content[0].(*mcp.TextContent).Text
	if text != errorResult("OWNER_NETWORK_INTERRUPTED", true).Content[0].(*mcp.TextContent).Text {
		t.Error("not a wait", text)
	}
	if got := classifyLink("cap", orchestration.Result{}, err); got.Status != nextstep.LinkTransient {
		t.Error("link not transient", got.Status)
	}
}
