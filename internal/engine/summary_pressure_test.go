package engine

import (
	"context"
	"strings"
	"testing"

	"github.com/floegence/floret/v7/internal/memory"
	"github.com/floegence/floret/v7/internal/provider"
	"github.com/floegence/floret/v7/internal/provider/cache"
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/session/compaction"
	"github.com/floegence/floret/v7/internal/session/contextpolicy"
)

type headroomProvider struct {
	budgetControlProvider
	inputs []provider.Request
	count  int64
}
type headroomPrepared struct {
	budgetControlPrepared
	count int64
}

func (p *headroomPrepared) TokenEstimate() provider.TokenEstimate {
	return provider.TokenEstimate{EstimatedInputTokens: p.count}
}
func (p *headroomProvider) PrepareRequest(_ context.Context, req provider.Request) (provider.PreparedRequest, error) {
	p.inputs = append(p.inputs, req)
	return &headroomPrepared{count: p.count}, nil
}

func TestSummaryHeadroomDoesNotDeductWriterOutputFromEveryTurn(t *testing.T) {
	policy := contextpolicy.Normalize(contextpolicy.Policy{ContextWindowTokens: 128000, ModelMaxOutputTokens: 64000, ReservedSummaryTokens: 20000, RecentTailTokens: 1})
	history := []session.Message{{EntryID: "head", Role: session.User, Content: "old facts"}, {EntryID: "tail", Role: session.Assistant, Content: "private-to-tail"}}
	for _, count := range []int64{100000, 106719, 106720, 110000} {
		wire := &headroomProvider{count: count}
		eng := &Engine{provider: wire, memory: &memory.Manager{SystemPrompt: "fixed"}}
		req := provider.Request{Messages: assembleMessages("fixed", history), Cache: cache.CachePolicy{Enabled: true}, RawPlan: cache.RawPlan{CanonicalMessageCount: len(history)}, ContextPolicy: policy, ContextPressure: contextpolicy.ContextPressure{ProjectedInputTokens: 114000, OutputControl: "client", ThresholdTokens: 115200}, MaxOutputTokens: 12720}
		if err := eng.reserveSummaryOutput(t.Context(), Options{}, history, &req); err != nil {
			t.Fatal(err)
		}
		if req.ContextPressure.CompactionNeeded != (count >= 106720) || req.MaxOutputTokens != 12720 || len(wire.inputs) != 1 {
			t.Fatalf("count=%d pressure=%+v probes=%d", count, req.ContextPressure, len(wire.inputs))
		}
		probe := wire.inputs[0]
		if len(probe.Messages) != 3 || probe.Messages[1].EntryID != "head" || strings.Contains(probe.Messages[2].Content, "private-to-tail") || probe.MaxOutputTokens != 20000 || !probe.DisableProviderState {
			t.Fatal("incorrect planning probe")
		}
	}
}

func TestEphemeralSummaryDoesNotConsultOrPrepareBusinessHistory(t *testing.T) {
	wire := &headroomProvider{}
	engine := &Engine{provider: wire}
	opts := Options{SupplementalContext: []TurnSupplementalContextItem{{Text: "synthetic ephemeral sentinel"}}}
	request, _, reason, err := engine.summaryPrefix(opts, 1, nil, compaction.ReasonManual)(t.Context(), 1, provider.Request{})
	if err != nil || reason != "ephemeral_overlay" || len(request.Messages) != 0 || len(wire.inputs) != 0 {
		t.Fatal("ephemeral boundary reached provider preparation")
	}
}
