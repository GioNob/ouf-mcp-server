package analysis

import "github.com/GioNob/ouf-mcp-server/internal/strictjson"

func ValidEvidenceJSON(raw []byte) bool { return strictjson.Valid(raw) }
