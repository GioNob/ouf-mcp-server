// Command profile emits the single-column preview shared by both MCP images.
package main

import (
	"encoding/json"
	"os"

	"github.com/GioNob/ouf-mcp-server/internal/testutil/onboarding"
)

func main() {
	// The owner binds these two selectors separately for every request.
	page := onboarding.Flat("", "", 1, []string{"tipologia"}).Page(0, 1)
	delete(page, "assetId")
	delete(page, "profileId")
	if err := json.NewEncoder(os.Stdout).Encode(page); err != nil {
		panic(err)
	}
}
