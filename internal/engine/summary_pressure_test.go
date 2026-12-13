package engine

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/floegence/floret/v7/internal/memory"
	"github.com/floegence/floret/v7/internal/provider"
	"github.com/floegence/floret/v7/internal/provider/cache"
	"github.com/floegence/floret/v7/internal/requestmeasure"
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/session/compaction"
	"github.com/floegence/floret/v7/internal/session/contextpolicy"
)

type headroomProvider struct {
	budgetControlProvider
	inputs     []provider.Request
	count      int64
	measured   int64
	lifetime   context.Context
	countCalls int
	server     bool
}
type headroomPrepared struct {
	budgetControlPrepared
	count   int64
	wire    *headroomProvider
	payload []byte
}

func (wire *headroomProvider) OutputTokenControl() string {
	if wire.server {
		return "server"
	}
	return "client"
}

func (handle *headroomPrepared) CountPreparedInput(ctx context.Context) (int64, bool) {
	handle.wire.countCalls++
	return handle.wire.measured, handle.wire.measured > 0
}

func (handle *headroomPrepared) InputMeasurementPrefix() requestmeasure.Prefix {
	prefix, _ := requestmeasure.RenderedPrefix(handle.payload, "openai_responses", "fixture", "input")
	return prefix
}

func (handle *headroomPrepared) MeasurementSuffix(prefix requestmeasure.Prefix) ([]byte, bool) {
	return requestmeasure.RenderedSuffix(handle.payload, "openai_responses", "fixture", prefix)
}

func (handle *headroomPrepared) Stream(context.Context) (<-chan provider.StreamEvent, error) {
	return nil, errors.New("local failure before dispatch")
}

func (handle *headroomPrepared) WithMaxOutputTokens(context.Context, int64) (provider.PreparedRequest, error) {
	clone := *handle
	return &clone, nil
}

func (p *headroomPrepared) TokenEstimate() provider.TokenEstimate {
	estimate := p.budgetControlPrepared.TokenEstimate()
	estimate.EstimatedInputTokens, estimate.MessageTokens = p.count, p.count
	return estimate
}
func (p *headroomProvider) PrepareRequest(ctx context.Context, req provider.Request) (provider.PreparedRequest, error) {
	p.inputs = append(p.inputs, req)
	p.lifetime = ctx
	if !p.server && req.Reasoning.BudgetTokens > 0 && req.Reasoning.BudgetTokens >= req.MaxOutputTokens {
		return nil, errors.New("reasoning exceeds output")
	}
	payload, err := json.Marshal(map[string]any{"input": req.Messages})
	return &headroomPrepared{count: p.count, wire: p, payload: payload}, err
}

func TestSummaryProbeNeverOverridesLegalOrdinaryRequest(t *testing.T) {
	for _, item := range []struct {
		name                                          string
		window, output, reasoning, estimate, measured int64
		server                                        bool
	}{
		{"no_server_headroom", 128000, 128000, 0, 100, 0, true},
		{"reasoning_does_not_fit_writer", 128000, 64000, 20000, 106705, 0, false},
		{"verified_below_threshold", 322700, 128000, 0, 368225, 289000, false},
		{"probe_lifetime", 128000, 64000, 0, 110000, 99000, false},
	} {
		t.Run(item.name, func(t *testing.T) {
			wire := &headroomProvider{server: item.server, count: item.estimate, measured: item.measured}
			policy := contextpolicy.Policy{ContextWindowTokens: item.window, ModelMaxOutputTokens: item.output}
			engine, err := New(Config{Provider: wire, Options: Options{Model: "fixture", ProviderName: "fixture", RunID: "run", ThreadID: "thread", TurnID: "turn", ContextPolicy: policy, Reasoning: provider.ReasoningSelection{BudgetTokens: item.reasoning}}})
			if err != nil {
				t.Fatal(err)
			}
			history := []session.Message{{Role: session.User, EntryID: "first", Content: "old"}, {Role: session.Assistant, EntryID: "reply", Content: "reply"}, {Role: session.User, EntryID: "new", Content: "continue"}}
			tracker := NewContextPressureTracker(engine.options.PromptScopeID)
			req, _, compacted, err := engine.prepareOrdinaryRequest(t.Context(), engine.options, 1, history, tracker, nil, nil)
			if err != nil || compacted || req.ContextPressure.CompactionNeeded {
				t.Fatalf("ordinary request blocked: %v %+v", err, req.ContextPressure)
			}
			defer closePreparedRequest(req)
			if item.name == "probe_lifetime" {
				if len(wire.inputs) != 2 || wire.lifetime.Err() == nil || wire.countCalls != 1 {
					t.Fatalf("probe lifetime=%v prepares=%d counts=%d", wire.lifetime.Err(), len(wire.inputs), wire.countCalls)
				}
			} else if len(wire.inputs) != 1 {
				t.Fatalf("ineligible probe: %d", len(wire.inputs))
			}
		})
	}
}

func TestSummaryHeadroomDoesNotDeductWriterOutputFromEveryTurn(t *testing.T) {
	policy := contextpolicy.Normalize(contextpolicy.Policy{ContextWindowTokens: 128000, ModelMaxOutputTokens: 64000, ReservedSummaryTokens: 20000, RecentTailTokens: 1})
	history := []session.Message{{EntryID: "head", Role: session.User, Content: "old facts"}, {EntryID: "tail", Role: session.Assistant, Content: "private-to-tail"}}
	for _, count := range []int64{100000, 106719, 106720, 110000} {
		wire := &headroomProvider{count: count}
		eng := &Engine{provider: wire, memory: &memory.Manager{SystemPrompt: "fixed"}}
		req := provider.Request{Messages: assembleMessages("fixed", history), Cache: cache.CachePolicy{Enabled: true}, RawPlan: cache.RawPlan{CanonicalMessageCount: len(history)}, ContextPolicy: policy, ContextPressure: contextpolicy.ContextPressure{ProjectedInputTokens: 114000, OutputControl: "client", ThresholdTokens: 115200}, MaxOutputTokens: 12720}
		early, err := eng.summaryHeadroomReached(t.Context(), Options{}, history, req)
		if err != nil {
			t.Fatal(err)
		}
		if early != (count >= 106720) || req.ContextPressure.CompactionNeeded || req.ContextPressure.ThresholdTokens != 115200 || req.MaxOutputTokens != 12720 || len(wire.inputs) != 1 {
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
	engine := &Engine{provider: wire, prompt: cache.NewMemoryStore()}
	opts := Options{SupplementalContext: []TurnSupplementalContextItem{{Text: "synthetic ephemeral sentinel"}}}
	plan, err := engine.planSummaryPrefix(t.Context(), opts, 1, nil, compaction.ReasonManual, opts.ContextPolicy)
	if err != nil || plan.isolation != "ephemeral_overlay" || len(plan.base.Messages) != 0 || len(wire.inputs) != 0 {
		t.Fatal("ephemeral boundary reached provider preparation")
	}
}

func TestSummaryRequiresMatchingCommittedAttemptAndLabelsOnlyCoveredImages(t *testing.T) {
	wire := &headroomProvider{count: 100}
	policy := contextpolicy.Policy{ContextWindowTokens: 128000, ModelMaxOutputTokens: 64000}
	engine, err := New(Config{Provider: wire, Options: Options{ProviderName: "fixture", Model: "fixture", RunID: "run", ThreadID: "thread", TurnID: "turn", ContextPolicy: policy}})
	if err != nil {
		t.Fatal(err)
	}
	images := []session.MessageAttachment{{ResourceRef: "private-upload", Name: "same.png", MIMEType: "image/png", SizeBytes: 12}, {ResourceRef: "private-tool", Name: "same.png", MIMEType: "image/png", SizeBytes: 20}, {ResourceRef: "private-tail", Name: "tail.png", MIMEType: "image/png", SizeBytes: 42}}
	history := []session.Message{
		{Role: session.User, EntryID: "first", Content: "old", Attachments: images[:1]},
		{Role: session.Assistant, EntryID: "call", ToolName: "view", ToolCallID: "read", ToolArgs: "{}"},
		{Role: session.Tool, EntryID: "result", ToolName: "view", ToolCallID: "read", Content: "ok", ToolResult: &session.ToolResultView{Attachments: images[1:2]}},
		{Role: session.User, EntryID: "new", Content: "continue", Attachments: images[2:]},
	}
	ctx, opts := t.Context(), engine.options
	req, err := engine.buildProjectedProviderRequest(ctx, opts, 1, history, NewContextPressureTracker(opts.PromptScopeID), 1, false, true)
	if err != nil {
		t.Fatal(err)
	}
	_, _, _, _, err = engine.sendProviderRequestWithRetry(ctx, opts, 1, req, nil)
	if err == nil || !strings.Contains(err.Error(), "local failure") {
		t.Fatalf("unexpected dispatch result: %v", err)
	}
	prior, found, err := cache.LatestProviderRequest(ctx, engine.prompt, opts.PromptScopeID)
	if err != nil || !found {
		t.Fatalf("request missing: %v", err)
	}
	response := cache.ProviderResponseRecord{RequestID: prior.ID, PromptScopeID: prior.PromptScopeID, ThreadID: prior.ThreadID, TurnID: prior.TurnID, RunID: prior.RunID, AttemptID: prior.AttemptID, AttemptEpoch: prior.AttemptEpoch, MeasurementCommitted: true}
	for _, scenario := range []string{"unsent", "wrong_attempt", "uncommitted", "committed"} {
		t.Run(scenario, func(t *testing.T) {
			current := response
			if scenario == "wrong_attempt" {
				current.AttemptID = "unrelated"
			}
			if scenario == "uncommitted" {
				current.MeasurementCommitted = false
			}
			if scenario != "unsent" {
				if err := engine.prompt.AppendProviderResponse(ctx, current); err != nil {
					t.Fatal(err)
				}
			}
			plan, err := engine.planSummaryPrefix(ctx, opts, 2, history, compaction.ReasonManual, opts.ContextPolicy)
			if err != nil {
				t.Fatal(err)
			}
			summary, proof, reason, err := plan.request(ctx, 3, provider.Request{MaxOutputTokens: 20000, Messages: []session.Message{{Role: session.User, Content: "summarize"}}})
			if err != nil {
				t.Fatal(err)
			}
			if scenario != "committed" {
				if reason == "" || proof.Valid() || plan.headBudget != 0 || plan.previous.CanonicalMessageCount != 0 {
					t.Fatal("accepted an unconfirmed prefix")
				}
				return
			}
			if reason != "" || !proof.Valid() {
				t.Fatalf("confirmed prefix not shared: %s", reason)
			}
			instruction := summary.Messages[len(summary.Messages)-1].Content
			first := strings.Index(instruction, session.AttachmentLabel(images[0]))
			second := strings.Index(instruction, session.AttachmentLabel(images[1]))
			if first < 0 || second <= first || strings.Count(instruction, "media:v1:") != 2 || strings.Contains(instruction, "private-") || strings.Contains(instruction, "tail.png") {
				t.Fatalf("incorrect image mapping: %s", instruction)
			}
		})
	}
}
