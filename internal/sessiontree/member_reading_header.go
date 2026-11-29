package sessiontree

import (
	"time"

	"github.com/floegence/floret/v7/observation"
)

type ReadingUsageSample struct {
	Available    bool      `json:"available"`
	Measured     bool      `json:"measured"`
	Tokens       int64     `json:"tokens"`
	WindowTokens int64     `json:"window_tokens"`
	Threshold    int64     `json:"threshold"`
	UsedRatio    float64   `json:"used_ratio"`
	ObservedAt   time.Time `json:"observed_at"`
}

type ReadingContext struct {
	Confirmed *ReadingUsageSample     `json:"confirmed,omitempty"`
	Estimate  *ReadingUsageSample     `json:"estimate,omitempty"`
	Totals    *ThreadTokenUsageTotals `json:"totals,omitempty"`
	Policy    ThreadContextPolicy     `json:"policy,omitzero"`
}

func readingContext(value ThreadContextSnapshot) ReadingContext {
	out := ReadingContext{Totals: value.UsageTotals, Policy: value.Policy}
	sample := func(source *observation.ContextStatus) *ReadingUsageSample {
		if source == nil {
			return nil
		}
		accounting, _ := observation.ReconcileContextStatus(*source)
		pressure := source.ContextPressure
		result := &ReadingUsageSample{Available: accounting.Available && accounting.Measured, Measured: accounting.Measured, Tokens: accounting.InputTokens, WindowTokens: pressure.ContextWindowTokens, Threshold: pressure.ThresholdTokens, UsedRatio: source.UsedRatio, ObservedAt: source.ObservedAt}
		if source.Phase == observation.ContextPhaseProjectedRequest && pressure.Signal == "projected_request" && pressure.Source != "" {
			result.Available, result.Tokens = true, pressure.ProjectedInputTokens
		}
		return result
	}
	if value.ContextUsage != nil {
		out.Confirmed, out.Estimate = sample(value.ContextUsage.Confirmed), sample(value.ContextUsage.Estimate)
	}
	return out
}
