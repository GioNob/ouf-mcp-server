package statusview

import (
	"strings"
	"time"
)

// Only the tenant summary and incident view carry recovery guidance.
// Rebuild the message from typed fields. Never forward producer text.
type Recovery struct {
	AutoCloseAt     *time.Time `json:"autoCloseAt,omitempty"`
	RecoveryOwners  []string   `json:"recoveryOwners,omitempty"`
	AwaitingReceipt bool       `json:"awaitingReceipt,omitempty"`
}

func (r Recovery) Reason() string {
	var parts []string
	if len(r.RecoveryOwners) > 0 {
		var services []string
		for _, owner := range r.RecoveryOwners {
			switch owner {
			case "semantic", "udp", "onboarding", "gateway", "authorization", "ingestion", "mcp":
				services = append(services, owner)
			default:
				services = append(services, "MCP")
			}
		}
		parts = append(parts, "Serve un operatore ("+strings.Join(services, ", ")+"). Verificare la richiesta originale con il proprietario e fornire a MCP un riscontro verificato. Evitare nuovi invii.")
	}
	if r.AutoCloseAt != nil {
		parts = append(parts, "Letture in attesa di riscontro. Chiusura automatica al primo ciclo di manutenzione dopo la scadenza. Ultima scadenza prevista entro il "+r.AutoCloseAt.UTC().Format(time.RFC3339)+".")
	} else if r.AwaitingReceipt {
		parts = append(parts, "In attesa del riscontro del proprietario.")
	}
	return strings.Join(parts, " ")
}
