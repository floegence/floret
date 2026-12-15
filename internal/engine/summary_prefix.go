package engine

import (
	"context"

	writer "github.com/floegence/floret/v7/internal/engine/compaction"
	"github.com/floegence/floret/v7/internal/provider"
	"github.com/floegence/floret/v7/internal/provider/cache"
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/session/compaction"
	"github.com/floegence/floret/v7/internal/session/contextpolicy"
)

// Resolve the same frozen surface as an ordinary request without publishing a
// business request or clearing its state. The session layer owns the actual cut.
func (e *Engine) summaryBase(ctx context.Context, opts Options, step int, history []session.Message, reason compaction.Reason) (provider.Request, error) {
	opts.providerState = nil
	if reason == compaction.ReasonContextLineage {
		// The old projection cannot enter the current prompt ledger.
		return provider.Request{Provider: opts.ProviderName, Model: opts.Model, Messages: assembleMessages(systemPromptForOptions(e, opts), nil), Tools: appendControlToolDefinitions(opts.toolDefinitions, opts.ControlSpec), Reasoning: opts.Reasoning}, nil
	}
	req, err := e.providerRequest(ctx, cache.NewPreparedStore(e.prompt), opts, step, history)
	if err != nil {
		return provider.Request{}, err
	}
	return summarySurface(req), nil
}

func summarySurface(req provider.Request) provider.Request {
	base := provider.Request{Provider: req.Provider, Model: req.Model, Reasoning: req.Reasoning, Tools: req.Tools, HostedTools: req.HostedTools, Cache: req.Cache, PreviousState: req.PreviousState, PromptScopeID: req.PromptScopeID}
	if len(req.Messages) > 0 && req.Messages[0].Role == session.System {
		base.Messages = req.Messages[:1:1]
	}
	if req.EphemeralUser != nil || req.RawPlan.CanonicalLineageReset {
		base.PreviousState = nil
		base.Cache = cache.CachePolicy{Retention: cache.RetentionNone}
	}
	return base
}

func (e *Engine) summaryHeadroomReached(ctx context.Context, opts Options, history []session.Message, req provider.Request) (bool, error) {
	policy := contextpolicy.Normalize(req.ContextPolicy)
	pressure := req.ContextPressure
	if pressure.CompactionNeeded || policy.ModelMaxOutputTokens <= 0 || len(opts.SupplementalContext) != 0 {
		return false, nil
	}
	cap, reserve := contextpolicy.SummaryOutputBudget(policy, pressure.OutputControl == "server")
	limit := contextpolicy.SummaryInputLimit(policy, reserve, opts.MaxInputTokens)
	if _, ok := e.provider.(provider.RequestPreparer); !ok || limit == 0 || req.Reasoning.BudgetTokens >= cap {
		return false, nil
	}
	generator := writer.ProviderSummaryGenerator{Base: summarySurface(req), Provider: e.provider, PromptOptions: opts.CompactionPrompt, Model: req.Model, ProviderName: req.Provider}
	instruction := generator.Instruction(policy, cap, req.Messages)
	cost := contextpolicy.EstimateMessageTokens(instruction)
	if pressure.ProjectedInputTokens < limit-cost || fixedInputTokens(req.RequestEstimate) >= limit-cost {
		return false, nil
	}
	count := compaction.ProjectedSummaryPrefix(history, compactionPolicyForUsage(policy, contextpolicy.EstimateMessageContext(systemPromptForOptions(e, opts), history, policy)), opts.supplementalAnchorEntryID)
	offset := len(req.Messages) - req.RawPlan.CanonicalMessageCount
	if count == 0 || offset < 0 || count > req.RawPlan.CanonicalMessageCount {
		return false, nil
	}
	prep := compaction.Preparation{Request: compaction.Request{CompactionID: req.RunID, Step: req.Step, Details: map[string]string{"thread_id": req.ThreadID, "turn_id": req.TurnID, "prompt_scope_id": req.PromptScopeID, "trace_id": req.TraceID}}}
	probe := generator.BatchRequest(prep, "", req.Messages[offset:offset+count], policy, cap)
	if !writer.WithinSummaryProbeBudget(probe.Messages) {
		return false, nil
	}
	probeCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	frozen, input, err := generator.PrepareSummaryRequest(probeCtx, probe)
	if err != nil {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		// Only positive capacity evidence can interrupt a legal ordinary
		// request. Actual compaction propagates preparation failures.
		return provider.IsCapacityOverflow(err), nil
	}
	return input.Tokens >= limit, frozen.Close()
}
