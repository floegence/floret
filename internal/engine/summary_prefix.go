package engine

import (
	"context"
	"time"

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
		return provider.Request{Provider: opts.ProviderName, Model: opts.Model, Messages: assembleMessages(systemPromptForOptions(e, opts), nil), Tools: appendControlToolDefinitions(opts.toolDefinitions, opts.ControlSpec),
			HostedTools: hostedToolDefinitions(convertHostedToolDefinitions(opts.HostedToolDefinitions)), PromptScopeID: opts.PromptScopeID, Reasoning: opts.Reasoning}, nil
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
	generator := writer.ProviderSummaryGenerator{Base: summarySurface(req), Provider: e.provider, Reasoning: opts.SummaryReasoning, PromptOptions: opts.CompactionPrompt, Model: req.Model, ProviderName: req.Provider}
	instruction := generator.Instruction(policy, cap, req.Messages)
	cost := contextpolicy.EstimateMessageTokens(instruction)
	if pressure.ProjectedInputTokens < limit-cost || fixedInputTokens(req.RequestEstimate) >= limit-cost {
		return false, nil
	}
	head := projectedSummaryHead(e, opts, history, req, policy)
	if len(head) == 0 {
		return false, nil
	}
	prep := summaryProbePreparation(req, req.RunID)
	probe := generator.BatchRequest(prep, "", head, policy, cap)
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

// Speculation is restricted to automatic pressure within this run. The ordinary
// request is already prepared. A foreground cut still resolves canonical history,
// checks the new wire surface and validates the rebuilt request before installation.
func (e *Engine) startSummaryCandidate(ctx context.Context, opts Options, history []session.Message, req provider.Request) {
	p := req.ContextPressure
	policy := contextpolicy.Normalize(req.ContextPolicy)
	if e.compactor == nil || req.EphemeralUser != nil || req.RawPlan.CanonicalLineageReset || req.RawPlan.CanonicalHistoryPrefixHash == "" || req.PromptScopeID == "" ||
		p.CompactionNeeded || policy.ModelMaxOutputTokens <= 0 || p.OutputControl != "client" || p.ProjectedInputTokens < policy.ContextWindowTokens/5*4 || req.RequestEstimate.Breakdown.OpaqueBytes != 0 {
		return
	}
	if _, ok := e.provider.(provider.RequestPreparer); !ok {
		return
	}
	head := projectedSummaryHead(e, opts, history, req, policy)
	if len(head) == 0 || !writer.WithinSummaryProbeBudget(head) || session.ValidateToolHistory(head) != nil {
		return
	}
	for _, msg := range head {
		if len(msg.Attachments) > 0 || msg.ToolResult != nil && len(msg.ToolResult.Attachments) > 0 {
			return
		}
	}
	g := writer.ProviderSummaryGenerator{Base: summarySurface(req), Provider: e.provider, ProviderName: req.Provider, Model: req.Model,
		Reasoning: opts.SummaryReasoning, PromptOptions: opts.CompactionPrompt, TimeoutPolicy: opts.ProviderRequestTimeoutPolicy, InputLimit: opts.MaxInputTokens}
	cap, _ := contextpolicy.SummaryOutputBudget(policy, false)
	probe := g.BatchRequest(summaryProbePreparation(req, req.RunID+":background"), "", head, policy, cap)
	probe.LogicalRequestID = probe.RunID + ":batch:0"
	probe.AttemptID, probe.Attempt, probe.AttemptEpoch = probe.LogicalRequestID+":generation:0:attempt:1", 1, 1
	e.candidate = g.StartCandidate(ctx, probe)
	if e.candidate != nil {
		e.candidateHistory = cache.ProviderRequestRecord{CanonicalHistoryPrefixHash: req.RawPlan.CanonicalHistoryPrefixHash, CanonicalMessageCount: req.RawPlan.CanonicalMessageCount}
	}
}

func (e *Engine) candidateForHistory(history []session.Message, trigger compaction.Trigger, reason compaction.Reason, attempt int) *writer.Candidate {
	if e.candidate == nil || attempt != 1 || trigger != compaction.TriggerPreRequest || (reason != compaction.ReasonThreshold && reason != compaction.ReasonSummaryHeadroom) || !cache.MatchesCanonicalHistoryPrefix(e.candidateHistory, history) {
		return nil
	}
	return e.candidate
}

func (e *Engine) finishSummaryCandidate(opts Options) {
	if e.candidate == nil {
		return
	}
	facts := e.candidate.Finish()
	e.emitCompactionDebug(opts, 0, opts.RunID+":background", "summary_progress", ContextCompactDebugStatusOK, compaction.TriggerPreRequest, compaction.ReasonThreshold, contextpolicy.ContextPressure{}, contextpolicy.Usage{}, ManualCompactionRequest{}, facts, nil, time.Time{})
	e.candidate = nil
}

func projectedSummaryHead(e *Engine, opts Options, history []session.Message, req provider.Request, policy contextpolicy.Policy) []session.Message {
	base := summarySurface(req)
	count := compaction.ProjectedSummaryPrefix(history, compaction.Request{
		Policy:                    compactionPolicyForUsage(policy, contextpolicy.EstimateMessageContext(systemPromptForOptions(e, opts), history, policy)),
		SupplementalAnchorEntryID: opts.supplementalAnchorEntryID,
		NativeHistory:             base.PreviousState != nil && base.PreviousState.CanReplayCompaction(),
	})
	offset := len(req.Messages) - req.RawPlan.CanonicalMessageCount
	if count == 0 || offset < 0 || count > req.RawPlan.CanonicalMessageCount {
		return nil
	}
	return req.Messages[offset : offset+count]
}

func summaryProbePreparation(req provider.Request, id string) compaction.Preparation {
	return compaction.Preparation{Request: compaction.Request{CompactionID: id, Step: req.Step, Details: map[string]string{"thread_id": req.ThreadID, "turn_id": req.TurnID, "prompt_scope_id": req.PromptScopeID, "trace_id": req.TraceID}}}
}
