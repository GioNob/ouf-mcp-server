package httpclient

import (
	"context"
	"encoding/json"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/strictjson"
)

func (c *BatchMandateClient) humanCommand(ctx context.Context, action, bearer string, input, out any) error {
	if !analysis.ValidRecoveryBearer(bearer) {
		return analysis.ErrInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, manifest.StandardTimeout)
	defer cancel()
	response, _, err := c.postWithHuman(ctx, action, input, 32768, bearer)
	if err != nil || response.Status != 200 || !strictjson.Valid(response.Body) || json.Unmarshal(response.Body, out) != nil {
		return analysis.ErrUnavailable
	}
	return nil
}

func (c *BatchMandateClient) Mine(ctx context.Context, bearer string, cursor analysis.MineCursor) (analysis.MinePage, error) {
	var p analysis.MinePage
	if err := c.humanCommand(ctx, "mine", bearer, cursor, &p); err != nil {
		return analysis.MinePage{}, err
	}
	if p.Items == nil || p.CanWrite || len(p.Items) > 50 || p.Truncated && len(p.Items) != 50 {
		return analysis.MinePage{}, analysis.ErrInvalid
	}
	for _, item := range p.Items {
		if !analysis.ValidBatchAttempt(item.ID) || !analysis.CanonicalUUID(item.ProfileID) || item.AssetID != "" && !analysis.CanonicalUUID(item.AssetID) || item.Generation <= 0 || item.Version <= 0 || item.ExpiresAtMs <= 0 ||
			item.ExpiresAtMs < cursor.Expiry || item.ExpiresAtMs == cursor.Expiry && item.ID <= cursor.After {
			return analysis.MinePage{}, analysis.ErrInvalid
		}
		cursor = analysis.MineCursor{After: item.ID, Expiry: item.ExpiresAtMs}
	}
	return p, nil
}

func (c *BatchMandateClient) Revoke(ctx context.Context, bearer string, v analysis.BatchMandateView) (analysis.BatchMandateView, error) {
	var out analysis.BatchMandateView
	err := c.humanCommand(ctx, "revoke", bearer, map[string]any{"mandateRef": v.Ref, "generation": v.Generation, "expectedVersion": v.Version}, &out)
	return out, err
}
