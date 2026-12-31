package compaction

import (
	"math"

	"github.com/floegence/floret/v7/internal/provider"
	"github.com/floegence/floret/v7/internal/requestestimate"
	"github.com/floegence/floret/v7/internal/requestmeasure"
)

// Measurement binds native usage to a validated frozen input boundary.
// An execution reference can only raise a local estimate for capacity checks.
type Measurement struct {
	ExecutionReference     bool
	Prefix                 requestmeasure.Prefix
	Tokens                 int64
	Provider, Model, Scope string
}

func (g ProviderSummaryGenerator) measuredPrefixInput(req provider.Request, frozen provider.PreparedRequest) (SummaryInput, bool) {
	prepared, ok := frozen.(requestmeasure.Prepared)
	if !ok || len(g.Measurements) == 0 || req.PromptScopeID == "" {
		return SummaryInput{}, false
	}
	for _, m := range req.Messages {
		if len(m.Attachments) > 0 || m.ToolResult != nil && len(m.ToolResult.Attachments) > 0 {
			return SummaryInput{}, false
		}
	}
	for i := len(g.Measurements) - 1; i >= 0; i-- {
		base := g.Measurements[i]
		if base.Provider != req.Provider || base.Model != req.Model || base.Scope != req.PromptScopeID || base.Tokens <= 0 || !base.Prefix.Valid() || base.Prefix.Boundary != "input" {
			continue
		}
		if base.ExecutionReference && len(req.HostedTools) > 0 {
			continue
		}
		suffix, matches := prepared.MeasurementSuffix(base.Prefix)
		if !matches {
			continue
		}
		input := SummaryInput{Tokens: base.Tokens, Source: "native_prefix_suffix_estimate"}
		if len(suffix) > 0 {
			delta, err := requestestimate.Count(req.Provider, req.Model, base.Prefix.Format, suffix)
			if err != nil || delta.Media > 0 || delta.Breakdown.OpaqueBytes > 0 {
				return SummaryInput{}, false
			}
			extra := delta.Prefix + delta.Messages + delta.Tools
			if extra <= 0 || extra > math.MaxInt64-base.Tokens {
				return SummaryInput{}, false
			}
			input.Tokens += extra
		}
		if base.ExecutionReference {
			if input.Tokens <= frozen.TokenEstimate().EstimatedInputTokens {
				return SummaryInput{}, false
			}
			input.Source = "execution_prefix_suffix_estimate"
		}
		return input, true
	}
	return SummaryInput{}, false
}
