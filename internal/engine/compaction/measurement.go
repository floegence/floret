package compaction

import (
	"math"

	"github.com/floegence/floret/v7/internal/provider"
	"github.com/floegence/floret/v7/internal/requestestimate"
	"github.com/floegence/floret/v7/internal/requestmeasure"
)

// Measurement is native usage for a complete, validated frozen input boundary.
type Measurement struct {
	Prefix                 requestmeasure.Prefix
	Tokens                 int64
	Provider, Model, Scope string
}

func (g ProviderSummaryGenerator) measuredPrefixInput(req provider.Request, frozen provider.PreparedRequest) (int64, bool) {
	prepared, ok := frozen.(requestmeasure.Prepared)
	if !ok || len(g.Measurements) == 0 || req.PromptScopeID == "" {
		return 0, false
	}
	for _, m := range req.Messages {
		if len(m.Attachments) > 0 || m.ToolResult != nil && len(m.ToolResult.Attachments) > 0 {
			return 0, false
		}
	}
	for i := len(g.Measurements) - 1; i >= 0; i-- {
		base := g.Measurements[i]
		if base.Provider != req.Provider || base.Model != req.Model || base.Scope != req.PromptScopeID || base.Tokens <= 0 || !base.Prefix.Valid() || base.Prefix.Boundary != "input" {
			continue
		}
		suffix, matches := prepared.MeasurementSuffix(base.Prefix)
		if !matches {
			continue
		}
		if len(suffix) == 0 {
			return base.Tokens, true
		}
		delta, err := requestestimate.Count(req.Provider, req.Model, base.Prefix.Format, suffix)
		if err != nil || delta.Media > 0 || delta.Breakdown.OpaqueBytes > 0 {
			return 0, false
		}
		extra := delta.Prefix + delta.Messages + delta.Tools
		if extra <= 0 || extra > math.MaxInt64-base.Tokens {
			return 0, false
		}
		return base.Tokens + extra, true
	}
	return 0, false
}
