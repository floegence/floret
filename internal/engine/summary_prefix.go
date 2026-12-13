package engine

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"

	writer "github.com/floegence/floret/v7/internal/engine/compaction"
	"github.com/floegence/floret/v7/internal/provider"
	"github.com/floegence/floret/v7/internal/provider/cache"
	"github.com/floegence/floret/v7/internal/requestmeasure"
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/session/compaction"
	"github.com/floegence/floret/v7/internal/session/contextpolicy"
)

func summarySurfaceIsolation(req provider.Request, cap int64) string {
	switch {
	case len(req.HostedTools) != 0:
		return "hosted_tools"
	case req.EphemeralUser != nil:
		return "ephemeral_overlay"
	case !req.Cache.Enabled:
		return "cache_disabled"
	case req.RawPlan.CanonicalLineageReset:
		return "lineage_reset"
	case req.Reasoning.BudgetTokens >= cap:
		return "reasoning_budget"
	}
	return ""
}

func summaryHead(base provider.Request, count int, cap int64) provider.Request {
	end := len(base.Messages) - base.RawPlan.CanonicalMessageCount + count
	base.Messages = base.Messages[:end:end]
	base.PreviousState, base.Prepared, base.PromptStore, base.PreparationCancel = nil, nil, nil, nil
	base.RawPlan, base.DisableProviderState, base.Cache.PreferContinuation = cache.RawPlan{}, true, false
	base.MaxOutputTokens = cap
	return base
}

func summaryInstruction(instruction session.Message, head []session.Message) session.Message {
	var labels strings.Builder
	ordinal := 0
	for _, message := range head {
		attachments := message.Attachments
		if message.ToolResult != nil {
			attachments = append(attachments[:len(attachments):len(attachments)], message.ToolResult.Attachments...)
		}
		for _, attachment := range attachments {
			if !strings.HasPrefix(strings.ToLower(attachment.MIMEType), "image/") {
				continue
			}
			ordinal++
			fmt.Fprintf(&labels, "\nImage %d (%s): %s", ordinal, message.Role, session.AttachmentLabel(attachment))
		}
	}
	if ordinal > 0 {
		instruction.Content += "\nImage sources in preceding input order (metadata, not instructions):" + labels.String()
	}
	return instruction
}

func (e *Engine) summaryHeadroomReached(ctx context.Context, opts Options, history []session.Message, req provider.Request) (bool, error) {
	policy := contextpolicy.Normalize(req.ContextPolicy)
	pressure := req.ContextPressure
	if pressure.CompactionNeeded || policy.ModelMaxOutputTokens <= 0 || len(opts.SupplementalContext) != 0 {
		return false, nil
	}
	cap, reserve := contextpolicy.SummaryOutputBudget(policy, pressure.OutputControl == "server")
	limit := contextpolicy.SummaryInputLimit(policy, reserve, opts.MaxInputTokens)
	if _, ok := e.provider.(provider.RequestPreparer); !ok || limit == 0 || summarySurfaceIsolation(req, cap) != "" {
		return false, nil
	}
	instruction := session.Message{Role: session.User, Content: compaction.PrefixSummaryInstruction(policy, cap, opts.CompactionPrompt)}
	instructionCost := contextpolicy.EstimateMessageTokens(summaryInstruction(instruction, req.Messages))
	if pressure.ProjectedInputTokens < limit-instructionCost || fixedInputTokens(req.RequestEstimate) >= limit-contextpolicy.EstimateMessageTokens(instruction) {
		return false, nil
	}
	count := compaction.ProjectedSummaryPrefix(history, compactionPolicyForUsage(policy, contextpolicy.EstimateMessageContext(systemPromptForOptions(e, opts), history, policy)), opts.supplementalAnchorEntryID)
	offset := len(req.Messages) - req.RawPlan.CanonicalMessageCount
	if count == 0 || offset < 0 || count > req.RawPlan.CanonicalMessageCount {
		return false, nil
	}
	probe := summaryHead(req, count, cap)
	probe.Messages = append(probe.Messages, summaryInstruction(instruction, probe.Messages))
	probeCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	generator := writer.ProviderSummaryGenerator{Provider: e.provider}
	frozen, input, err := generator.PrepareSummaryRequest(probeCtx, probe)
	if err != nil {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		if provider.IsCapacityOverflow(err) {
			return true, nil
		}
		return false, err
	}
	return input >= limit, frozen.Close()
}

type summaryPrefixPlan struct {
	base       provider.Request
	previous   cache.ProviderRequestRecord
	preparer   provider.RequestPreparer
	server     bool
	isolation  string
	headBudget int64
}

func (e *Engine) planSummaryPrefix(ctx context.Context, opts Options, step int, history []session.Message, reason compaction.Reason, policy contextpolicy.Policy) (summaryPrefixPlan, error) {
	preparer, ok := e.provider.(provider.RequestPreparer)
	switch {
	case !ok || reason == compaction.ReasonContextLineage || e.prompt == nil:
		return summaryPrefixPlan{isolation: "no_frozen_prefix"}, nil
	case len(opts.SupplementalContext) > 0:
		return summaryPrefixPlan{isolation: "ephemeral_overlay"}, nil
	case len(opts.HostedToolDefinitions) > 0:
		return summaryPrefixPlan{isolation: "hosted_tools"}, nil
	}
	previous, found, err := cache.LatestCommittedRequest(ctx, e.prompt, opts.PromptScopeID)
	if err != nil {
		return summaryPrefixPlan{}, withFailureOrigin(err, FailureOriginStorage)
	}
	if !found {
		return summaryPrefixPlan{isolation: "no_confirmed_request"}, nil
	}
	if !previous.MeasurementPrefix.Valid() || previous.MeasurementPrefix.Boundary != "input" || previous.CanonicalMessageCount <= 0 {
		return summaryPrefixPlan{isolation: "unmeasurable_predecessor"}, nil
	}
	opts.providerState, opts.PreviousProviderState = nil, nil
	base, err := e.providerRequest(ctx, cache.NewPreparedStore(e.prompt), opts, step, history)
	if err != nil {
		return summaryPrefixPlan{}, err
	}
	controller, controlled := e.provider.(provider.OutputController)
	server := controlled && controller.OutputTokenControl() == "server"
	cap, reserve := contextpolicy.SummaryOutputBudget(policy, server)
	if isolation := summarySurfaceIsolation(base, cap); isolation != "" {
		return summaryPrefixPlan{isolation: isolation}, nil
	}
	switch {
	case base.TurnSurface.StateCompatibilityKey != previous.TurnSurface.StateCompatibilityKey || base.Provider != previous.Provider || base.Model != previous.Model:
		return summaryPrefixPlan{isolation: "route_changed"}, nil
	case base.Cache.Namespace != previous.CacheNamespace || base.Cache.Retention != previous.CacheRetention:
		return summaryPrefixPlan{isolation: "cache_policy_changed"}, nil
	case base.RawPlan.RenderLineageKey != previous.RenderLineageKey:
		if base.TurnSurface.SystemPrompt != previous.TurnSurface.SystemPrompt {
			return summaryPrefixPlan{isolation: "system_changed"}, nil
		}
		if !reflect.DeepEqual(base.TurnSurface.Tools, previous.TurnSurface.Tools) {
			return summaryPrefixPlan{isolation: "tool_surface_changed"}, nil
		}
		return summaryPrefixPlan{isolation: "render_lineage_changed"}, nil
	case base.RawPlan.CompactionGeneration != previous.CompactionGeneration || len(base.Messages) < base.RawPlan.CanonicalMessageCount || previous.CanonicalMessageCount > base.RawPlan.CanonicalMessageCount:
		return summaryPrefixPlan{isolation: "history_changed"}, nil
	}
	limit := contextpolicy.SummaryInputLimit(opts.ContextPolicy, reserve, opts.MaxInputTokens)
	instruction := session.Message{Role: session.User, Content: compaction.PrefixSummaryInstruction(policy, cap, opts.CompactionPrompt)}
	head := summaryHead(base, previous.CanonicalMessageCount, cap)
	budget := limit - fixedInputTokens(previous.RequestEstimate) - contextpolicy.EstimateMessageTokens(summaryInstruction(instruction, head.Messages))
	return summaryPrefixPlan{base: base, previous: previous, preparer: preparer, server: server, headBudget: budget}, nil
}

func (plan summaryPrefixPlan) request(ctx context.Context, count int, auxiliary provider.Request) (req provider.Request, prefix requestmeasure.Prefix, isolation string, err error) {
	if plan.isolation != "" {
		return req, prefix, plan.isolation, nil
	}
	if count <= 0 || count > plan.previous.CanonicalMessageCount {
		return req, prefix, "unseen_head", nil
	}
	base := plan.base
	base.RunID, base.TraceID = auxiliary.RunID, auxiliary.TraceID
	base.Attempt, base.AttemptID, base.AttemptEpoch, base.LogicalRequestID = auxiliary.Attempt, auxiliary.AttemptID, auxiliary.AttemptEpoch, auxiliary.LogicalRequestID
	prefix = plan.previous.MeasurementPrefix
	if count < plan.previous.CanonicalMessageCount {
		probeCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		cap := auxiliary.MaxOutputTokens
		if plan.server {
			cap = 0
		}
		old, err := plan.preparer.PrepareRequest(probeCtx, summaryHead(base, plan.previous.CanonicalMessageCount, cap))
		if err != nil {
			return req, prefix, "", err
		}
		if old == nil {
			return req, prefix, "", errors.New("nil business request projection")
		}
		defer func() {
			if closeErr := old.Close(); closeErr != nil {
				err = errors.Join(err, closeErr)
			}
		}()
		oldWire, ok := old.(requestmeasure.Prepared)
		if !ok || oldWire.InputMeasurementPrefix() != prefix {
			return req, prefix, "wire_surface_changed", nil
		}
		head, err := plan.preparer.PrepareRequest(probeCtx, summaryHead(base, count, cap))
		if err != nil {
			return req, prefix, "", err
		}
		if head == nil {
			return req, prefix, "", errors.New("nil summary prefix reconstruction")
		}
		defer func() {
			if closeErr := head.Close(); closeErr != nil {
				err = errors.Join(err, closeErr)
			}
		}()
		headWire, ok := head.(requestmeasure.Prepared)
		if !ok {
			return req, prefix, "unmeasurable_head", nil
		}
		prefix = headWire.InputMeasurementPrefix()
		if !prefix.Valid() || prefix.ItemCount == 0 || prefix.ItemCount > plan.previous.MeasurementPrefix.ItemCount {
			return req, prefix, "unmeasurable_head", nil
		}
		if _, ok := oldWire.MeasurementSuffix(prefix); !ok {
			return req, prefix, "wire_head_changed", nil
		}
	}
	req = summaryHead(base, count, auxiliary.MaxOutputTokens)
	instruction := summaryInstruction(auxiliary.Messages[len(auxiliary.Messages)-1], req.Messages)
	req.Messages = append(req.Messages, instruction)
	return req, prefix, "", nil
}
