package sessiontree

import (
	"github.com/floegence/floret/v7/observation"
	"testing"
)

func TestUsageCoverageNativeScopeAndPartialReports(t *testing.T) {
	var totals ThreadTokenUsageTotals
	s := observation.ContextStatus{Provider: "test", Model: "one", Usage: observation.ProviderUsage{Available: true, InputTokensReported: true, Source: "native", InputTokenScope: "request_input", InputTokens: 70, CacheWriteTokens: 20, CacheReadTokens: 810, OutputTokensReported: true}}
	s.ContextPressure.ContextWindowTokens = 2000
	totals.observeFinal(s)
	s.Model = "two"
	s.ContextPressure.ContextWindowTokens = 150
	s.Usage.CacheReadTokens = 0
	s.Usage.CacheWriteTokens = 0
	s.Usage.InputTokens = 100
	s.Usage.CacheReadTokensReported = true
	totals.observeFinal(s)
	c := totals.Coverage
	if !c.MixedModels || c.MissingCache || c.MissingInput || c.MissingWindow || c.CacheCoveredInput != 1000 || c.RequestInput != 1000 || c.CacheHits != 810 || c.Peak.Model != "two" || c.Peak.InputTokens != 100 || c.Peak.WindowTokens != 150 {
		t.Fatal(c)
	}
	s.Usage.CacheReadTokensReported = false
	totals.observeFinal(s)
	s.Usage.InputTokenScope = "provider_execution"
	s.Usage.InputTokens = 8000
	totals.observeFinal(s)
	c = totals.Coverage
	if !c.MissingCache || !c.MissingWindow || c.RequestInput != 1100 || c.CacheCoveredInput != 1000 || c.ExecutionInput != 8000 || c.Peak.InputTokens != 100 {
		t.Fatal(c)
	}
}
