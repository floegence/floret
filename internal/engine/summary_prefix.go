package engine

import (
	"context"
	"errors"
	"reflect"

	"github.com/floegence/floret/v7/internal/provider"
	"github.com/floegence/floret/v7/internal/provider/cache"
	"github.com/floegence/floret/v7/internal/requestmeasure"
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/session/compaction"
	"github.com/floegence/floret/v7/internal/session/contextpolicy"
)

func (e *Engine) reserveSummaryOutput(ctx context.Context, opts Options, history []session.Message, req *provider.Request) error {
	policy := contextpolicy.Normalize(req.ContextPolicy)
	pressure := &req.ContextPressure
	if pressure.CompactionNeeded || policy.ModelMaxOutputTokens <= 0 || len(req.HostedTools) > 0 || req.EphemeralUser != nil || !req.Cache.Enabled {
		return nil
	}
	cap, reserve := contextpolicy.SummaryOutputBudget(policy, pressure.OutputControl == "server")
	limit := policy.ContextWindowTokens - contextpolicy.SafetyMargin(policy.ContextWindowTokens) - reserve
	instruction := session.Message{Role: session.User, Content: compaction.PrefixSummaryInstruction(policy, cap, opts.CompactionPrompt)}
	if max(pressure.ProjectedInputTokens, req.RequestEstimate.EstimatedInputTokens)+contextpolicy.EstimateMessageTokens(instruction) < limit {
		return nil
	}
	count := compaction.ProjectedSummaryPrefix(history, compactionPolicyForUsage(policy, contextpolicy.EstimateMessageContext(systemPromptForOptions(e, opts), history, policy)), opts.supplementalAnchorEntryID)
	offset := len(req.Messages) - req.RawPlan.CanonicalMessageCount
	if count == 0 || offset < 0 || count > req.RawPlan.CanonicalMessageCount {
		return nil
	}
	probe := *req
	probe.Messages = append(req.Messages[:offset+count:offset+count], instruction)
	probe.PreviousState, probe.Prepared, probe.PromptStore = nil, nil, nil
	probe.RawPlan, probe.DisableProviderState, probe.Cache.PreferContinuation = cache.RawPlan{}, true, false
	probe.MaxOutputTokens = cap
	if pressure.OutputControl == "server" {
		probe.MaxOutputTokens = 0
	}
	preparer, ok := e.provider.(provider.RequestPreparer)
	if !ok {
		return nil
	}
	frozen, err := preparer.PrepareRequest(ctx, probe)
	if err != nil && !provider.IsCapacityOverflow(err) {
		return err
	}
	if err == nil {
		if frozen == nil {
			return errors.New("nil summary headroom probe")
		}
		input := frozen.TokenEstimate().EstimatedInputTokens
		if err := frozen.Close(); err != nil {
			return err
		}
		if input <= 0 {
			return errors.New("invalid summary headroom estimate")
		}
		if input < limit {
			return nil
		}
	}
	pressure.CompactionNeeded = true
	pressure.ThresholdTokens = min(pressure.ThresholdTokens, pressure.ProjectedInputTokens)
	return nil
}

func (e *Engine) summaryPrefix(opts Options, step int, history []session.Message, reason compaction.Reason) func(context.Context, int, provider.Request) (provider.Request, requestmeasure.Prefix, string, error) {
	return func(ctx context.Context, count int, auxiliary provider.Request) (req provider.Request, prefix requestmeasure.Prefix, isolation string, err error) {
		preparer, ok := e.provider.(provider.RequestPreparer)
		if !ok || reason == compaction.ReasonContextLineage || count <= 0 {
			return req, prefix, "no_frozen_prefix", nil
		}
		if len(opts.SupplementalContext) != 0 {
			return req, prefix, "ephemeral_overlay", nil
		}
		previous, found, err := cache.LatestProviderRequest(ctx, e.prompt, opts.PromptScopeID)
		if err != nil {
			return req, prefix, "", err
		}
		if !found {
			return req, prefix, "no_request", nil
		}
		if previous.HasEphemeralOverlay {
			return req, prefix, "ephemeral_predecessor", nil
		}
		if !previous.MeasurementPrefix.Valid() || previous.MeasurementPrefix.Boundary != "input" {
			return req, prefix, "unmeasurable_predecessor", nil
		}
		if previous.CanonicalMessageCount < count {
			return req, prefix, "unseen_head", nil
		}
		local := opts
		local.providerState, local.PreviousProviderState = nil, nil
		base, err := e.providerRequest(ctx, cache.NewPreparedStore(e.prompt), local, step, history)
		if err != nil {
			return req, prefix, "", err
		}
		if len(base.HostedTools) != 0 {
			return req, prefix, "hosted_tools", nil
		}
		if !base.Cache.Enabled {
			return req, prefix, "cache_disabled", nil
		}
		switch {
		case base.EphemeralUser != nil:
			return req, prefix, "ephemeral_overlay", nil
		case base.RawPlan.CanonicalLineageReset:
			return req, prefix, "lineage_reset", nil
		case base.TurnSurface.StateCompatibilityKey != previous.TurnSurface.StateCompatibilityKey || base.Provider != previous.Provider || base.Model != previous.Model:
			return req, prefix, "route_changed", nil
		case base.Cache.Namespace != previous.CacheNamespace || base.Cache.Retention != previous.CacheRetention:
			return req, prefix, "cache_policy_changed", nil
		case base.RawPlan.RenderLineageKey != previous.RenderLineageKey:
			switch {
			case base.TurnSurface.SystemPrompt != previous.TurnSurface.SystemPrompt:
				return req, prefix, "system_changed", nil
			case !reflect.DeepEqual(base.TurnSurface.Tools, previous.TurnSurface.Tools):
				return req, prefix, "tool_surface_changed", nil
			default:
				return req, prefix, "render_lineage_changed", nil
			}
		}
		if base.Reasoning.BudgetTokens >= auxiliary.MaxOutputTokens {
			return req, prefix, "reasoning_budget", nil
		}
		offset := len(base.Messages) - base.RawPlan.CanonicalMessageCount
		if offset < 0 || previous.CanonicalMessageCount > base.RawPlan.CanonicalMessageCount {
			return req, prefix, "history_changed", nil
		}
		base.RawPlan, base.PreviousState = cache.RawPlan{}, nil
		base.DisableProviderState, base.Cache.PreferContinuation = true, false
		base.MaxOutputTokens = auxiliary.MaxOutputTokens
		base.RunID, base.TraceID = auxiliary.RunID, auxiliary.TraceID
		base.Attempt, base.AttemptID, base.AttemptEpoch, base.LogicalRequestID = auxiliary.Attempt, auxiliary.AttemptID, auxiliary.AttemptEpoch, auxiliary.LogicalRequestID
		freeze := func(length int) (provider.PreparedRequest, error) {
			probe := base
			if ctl, ok := e.provider.(provider.OutputController); ok && ctl.OutputTokenControl() == "server" {
				probe.MaxOutputTokens = 0
			}
			probe.Messages = base.Messages[: offset+length : offset+length]
			return preparer.PrepareRequest(ctx, probe)
		}
		old, err := freeze(previous.CanonicalMessageCount)
		if err != nil {
			return req, prefix, "", err
		}
		if old == nil {
			return req, prefix, "", errors.New("nil business request projection")
		}
		defer func() {
			if closeErr := old.Close(); closeErr != nil {
				err = closeErr
			}
		}()
		oldWire, ok := old.(requestmeasure.Prepared)
		if !ok || oldWire.InputMeasurementPrefix() != previous.MeasurementPrefix {
			return req, prefix, "wire_surface_changed", nil
		}
		head, err := freeze(count)
		if err != nil {
			return req, prefix, "", err
		}
		if head == nil {
			return req, prefix, "", errors.New("nil summary prefix reconstruction")
		}
		defer func() {
			if closeErr := head.Close(); closeErr != nil {
				err = closeErr
			}
		}()
		headWire, ok := head.(requestmeasure.Prepared)
		if !ok {
			return req, prefix, "unmeasurable_head", nil
		}
		prefix = headWire.InputMeasurementPrefix()
		if !prefix.Valid() || prefix.ItemCount == 0 || prefix.ItemCount > previous.MeasurementPrefix.ItemCount {
			return req, prefix, "unmeasurable_head", nil
		}
		if _, ok := oldWire.MeasurementSuffix(prefix); !ok {
			return req, prefix, "wire_head_changed", nil
		}
		base.Messages = append(base.Messages[:offset+count:offset+count], auxiliary.Messages[len(auxiliary.Messages)-1])
		return base, prefix, "", nil
	}
}
