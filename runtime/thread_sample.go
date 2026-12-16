package runtime

import (
	"context"
	"errors"
	"strings"
	"unicode/utf8"

	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/agentharness"
	"github.com/floegence/floret/v7/internal/configbridge"
	"github.com/floegence/floret/v7/internal/provider"
	"github.com/floegence/floret/v7/internal/provider/cache"
	"github.com/floegence/floret/v7/internal/providerattempt"
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/sessiontree"
	publicprovider "github.com/floegence/floret/v7/provider"
)

// ThreadSampler is an optional ThreadService capability. The host supplies a
// freshly authorized Agent for one auxiliary request. Its gateway may opt into
// source prefix reuse via provider.ThreadSampleGateway. No turn or tool is admitted.
type ThreadSampler interface {
	Sample(context.Context, *Agent, ThreadSampleInput) (ThreadSampleResult, error)
}

// ThreadSampleInput pins a completed execution. Instruction is request-local.
type ThreadSampleInput struct {
	ThreadID        identity.ThreadID
	ExpectedTurnID  identity.TurnID
	ExpectedRunID   identity.RunID
	Instruction     string
	MaxOutputTokens int64
}

// ThreadSampleResult belongs to the caller. Usage is separate from thread totals.
type ThreadSampleResult struct {
	SourceTurnID identity.TurnID
	SourceRunID  identity.RunID
	Text         string
	Usage        publicprovider.Usage
}

func (service *threadRuntimeService) Sample(ctx context.Context, agent *Agent, input ThreadSampleInput) (ThreadSampleResult, error) {
	var empty ThreadSampleResult
	if ctx == nil || agent == nil || agent.gateway == nil || input.ExpectedRunID == "" || input.ExpectedTurnID == "" ||
		strings.TrimSpace(input.Instruction) == "" || !utf8.ValidString(input.Instruction) || input.MaxOutputTokens <= 0 {
		return empty, errors.New("invalid thread sample request")
	}
	if _, err := identity.ParseThreadID(input.ThreadID.String()); err != nil {
		return empty, err
	}
	policy := agent.configuration.Context
	if policy.ModelMaxOutputTokens > 0 && input.MaxOutputTokens > policy.ModelMaxOutputTokens ||
		policy.MaxOutputTokens > 0 && input.MaxOutputTokens > policy.MaxOutputTokens {
		return empty, errors.New("thread sample exceeds output budget")
	}
	if err := service.host.requireExecution(); err != nil {
		return empty, err
	}
	ctx, finish, err := service.host.store.beginOperationContext(ctx)
	if err != nil {
		return empty, runtimeHostError(err)
	}
	defer finish()
	leaf, err := service.sampleLeaf(ctx, input)
	if err != nil {
		return empty, err
	}
	history, err := service.sampleHistory(ctx, input.ThreadID.String(), leaf)
	if err != nil {
		return empty, runtimeHostError(err)
	}
	messages, _, err := session.ProjectProviderHistory(history, "")
	if err != nil {
		return empty, err
	}
	opts := agent.turnExecutionOptions()
	id, err := randomIdentity("sample")
	if err != nil {
		return empty, err
	}
	request := provider.Request{
		ThreadID: input.ThreadID.String(), TurnID: input.ExpectedTurnID.String(),
		RunID: id, TraceID: id, PromptScopeID: input.ThreadID.String(),
		LogicalRequestID: id, AttemptID: id + ":attempt:1", AttemptEpoch: 1, Attempt: 1, Step: 1,
		Provider: opts.modelGatewayIdentity.Provider, Model: opts.modelGatewayIdentity.Model,
		Reasoning:       provider.ShortRequestReasoningSelection(configbridge.ReasoningCapability(*opts.modelGatewayCapabilities.Reasoning)),
		MaxOutputTokens: input.MaxOutputTokens, DisableProviderState: true, Cache: cache.CachePolicy{Enabled: true, Namespace: input.ThreadID.String()},
	}
	system := opts.config.SystemPrompt
	reuse := false
	if samples, ok := agent.gateway.(publicprovider.ThreadSampleGateway); ok {
		ref := cache.PromptScopeRef{ThreadID: request.ThreadID, PromptScopeID: request.PromptScopeID, TurnID: request.TurnID, RunID: input.ExpectedRunID.String()}
		surface, matched, err := cache.SampleSurface(ctx, service.host.store.prompt, ref, request.Provider, request.Model, opts.modelGatewayIdentity.StateCompatibilityKey, messages)
		if err != nil {
			return empty, runtimeHostError(err)
		}
		if matched {
			if err := applySampleSurface(&request, surface); err != nil {
				return empty, err
			}
			system = surface.SystemPrompt
			previous, err := agentharness.ProviderStateForLeaf(ctx, service.host.store.repo, request.ThreadID, leaf, surface.StateCompatibilityKey)
			if err != nil {
				return empty, runtimeHostError(err)
			}
			if previous != nil && previous.ReusePolicy == provider.StateReuseCanonicalHistory {
				request.PreviousState = previous
				request.DisableProviderState = false
			}
			reuse = true
			opts.modelGateway = agentGatewayAdapter{gateway: sampleStream{samples, input.Instruction}, executionGate: agent.executionGate}
		}
	}
	if system != "" {
		messages = append([]session.Message{{Role: session.System, Content: system}}, messages...)
	}
	if !reuse {
		messages = append(messages, session.Message{Role: session.User, Content: input.Instruction})
	}
	request.Messages = messages
	gateway, err := projectedModelProvider(opts.config, opts.modelGateway, opts.modelGatewayIdentity, opts.modelGatewayCapabilities)
	if err != nil {
		return empty, err
	}
	// Never hold an actor lock or a storage transaction across provider I/O.
	result, err := collectThreadSample(ctx, gateway, request, agent.providerRequestTimeoutPolicy)
	if err != nil {
		return empty, err
	}
	current, err := service.sampleLeaf(ctx, input)
	if err != nil {
		return empty, err
	}
	if current != leaf {
		return empty, ErrStaleAuthority
	}
	result.SourceTurnID, result.SourceRunID = input.ExpectedTurnID, input.ExpectedRunID
	return result, nil
}

func applySampleSurface(request *provider.Request, surface cache.TurnSurfaceSnapshot) error {
	// The ordinary engine normalizes declaration order after freezing the surface.
	local, hosted, err := cache.NormalizeToolsetChecked(surface.Tools, surface.HostedTools, cache.ToolsetOptions{AllowControlTools: true})
	if err != nil {
		return err
	}
	request.Tools = local
	for _, tool := range hosted {
		request.HostedTools = append(request.HostedTools, provider.HostedToolDefinition(tool))
	}
	request.Reasoning = provider.ReasoningSelection{Level: provider.ReasoningLevel(surface.ReasoningLevel), BudgetTokens: surface.ReasoningBudgetTokens}
	request.Cache.Namespace = surface.CacheNamespace
	return nil
}

// Keep the ordinary message projection, execution gate and stream validator.
type sampleStream struct {
	publicprovider.ThreadSampleGateway
	instruction string
}

func (s sampleStream) Stream(ctx context.Context, req publicprovider.Request) (<-chan publicprovider.Event, error) {
	// Append after projection so the transient instruction cannot change the
	// reasoning boundary of the most recent canonical user message.
	req.Messages = append(req.Messages, publicprovider.Message{Role: publicprovider.RoleUser, Text: s.instruction})
	return s.StreamThreadSample(ctx, req)
}

func (service *threadRuntimeService) sampleLeaf(ctx context.Context, input ThreadSampleInput) (string, error) {
	repo := service.host.store.repo
	var summary ThreadSummary
	var leaf string
	var err error
	if reader, ok := repo.(interface {
		SupportsReadingPages() bool
		PublishedSummary(context.Context, string) (sessiontree.PublishedThreadSummary, error)
	}); ok && reader.SupportsReadingPages() {
		record, readErr := reader.PublishedSummary(ctx, input.ThreadID.String())
		if readErr != nil {
			return "", runtimeHostError(readErr)
		}
		leaf = record.Meta.LeafID
		summary, err = summaryFromPublishedRecord(record)
	} else {
		meta, readErr := repo.Thread(ctx, input.ThreadID.String())
		if readErr != nil {
			return "", runtimeHostError(readErr)
		}
		leaf = meta.LeafID
		summary, err = service.currentThreadSummary(ctx, meta)
	}
	if err != nil {
		return "", err
	}
	if summary.Activity != ThreadActivityIdle || summary.QueueCount != 0 || summary.Attention.InputCount != 0 || summary.Attention.ApprovalCount != 0 {
		return "", ErrThreadBusy
	}
	if leaf == "" || summary.TurnID != input.ExpectedTurnID || summary.RunID != input.ExpectedRunID || summary.LastOutcome == nil || *summary.LastOutcome != TurnOutcomeCompleted {
		return "", ErrStaleAuthority
	}
	return leaf, ctx.Err()
}

func (service *threadRuntimeService) sampleHistory(ctx context.Context, thread, leaf string) ([]session.Message, error) {
	repo := service.host.store.repo
	if reader, ok := repo.(interface {
		SupportsReadingPages() bool
		ReadExecutionPath(context.Context, string) (sessiontree.ExecutionPath, error)
	}); ok && reader.SupportsReadingPages() {
		path, err := reader.ReadExecutionPath(ctx, thread)
		if err != nil {
			return nil, err
		}
		if path.LeafID != leaf {
			return nil, ErrStaleAuthority
		}
		return path.Messages, nil
	}
	path, err := repo.Path(ctx, thread, leaf)
	if err != nil {
		return nil, err
	}
	return sessiontree.BuildContextChecked(path, sessiontree.ContextOptions{})
}

func collectThreadSample(ctx context.Context, gateway provider.Provider, request provider.Request, timeout ProviderRequestTimeoutPolicy) (result ThreadSampleResult, err error) {
	attempt := providerattempt.StartAttempt(ctx, providerattempt.RequestTimeoutPolicy(timeout), request)
	defer attempt.Close()
	defer func() { err = attempt.Error(err) }()
	ctx = attempt.Context()
	stream, err := gateway.Stream(ctx, request)
	if err != nil {
		return result, err
	}
	var text strings.Builder
	var validator provider.StreamValidator
	for {
		select {
		case <-ctx.Done():
			return result, ctx.Err()
		case event, ok := <-stream:
			if !ok {
				return result, provider.ErrStreamMissingTerminal
			}
			if err := validator.Observe(event); err != nil {
				return result, err
			}
			attempt.Observe(event)
			switch event.Type {
			case provider.Delta:
				if text.Len()+len(event.Text) > 64<<10 {
					return result, errors.New("thread sample exceeds text limit")
				}
				text.WriteString(event.Text)
			case provider.UsageEvent:
				result.Usage = runtimeProviderUsage(event.Usage)
			case provider.Reasoning, provider.TransportEvent:
				continue
			case provider.Done:
				reason, inferred := provider.NormalizeFinishReason(event.Reason, len(event.ToolCalls) > 0, false, text.Len() > 0)
				if len(event.ToolCalls) > 0 || (inferred && event.Reason != "") || !provider.IsTerminalNaturalFinish(reason) || strings.TrimSpace(text.String()) == "" || !utf8.ValidString(text.String()) {
					return result, errors.New("incomplete thread sample")
				}
				if event.Usage.Available || event.Usage.InputTokensReported || event.Usage.InputTokens > 0 || event.Usage.OutputTokens > 0 {
					result.Usage = runtimeProviderUsage(event.Usage)
				}
				result.Text = text.String()
				return result, ctx.Err()
			case provider.Error:
				if event.Err != nil {
					return result, event.Err
				}
				return result, errors.New("thread sample provider failed")
			default:
				return result, errors.New("thread sample requires a complete text response")
			}
		}
	}
}
