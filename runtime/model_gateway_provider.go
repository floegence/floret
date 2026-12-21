package runtime

import (
	"context"
	"errors"
	"fmt"
	"github.com/floegence/floret/v7/internal/providertransport"
	"strings"
	"sync"

	"github.com/floegence/floret/v7/config"
	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/configbridge"
	"github.com/floegence/floret/v7/internal/provider"
	"github.com/floegence/floret/v7/internal/providerretry"
	"github.com/floegence/floret/v7/internal/requestmeasure"
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/session/contextpolicy"
	publicprovider "github.com/floegence/floret/v7/provider"
	"github.com/floegence/floret/v7/tools"
)

func projectedModelProvider(_ runtimeConfig, gateway modelGateway, identity modelGatewayIdentity, capabilities modelGatewayCapabilities) (provider.Provider, error) {
	if gateway == nil {
		return nil, errors.New("provider gateway is required")
	}
	direct := modelGatewayProvider{gateway: gateway, identity: identity, reasoningHistory: capabilities.ReasoningHistory, outputControl: string(capabilities.OutputControl)}
	if capabilities.PreparedRequests || capabilities.AttachmentPayload == modelGatewayAttachmentPayloadExpanded {
		return preparedModelGatewayProvider{modelGatewayProvider: direct}, nil
	}
	return direct, nil
}

func resolveModelGatewayHostConfig(cfg runtimeConfig, identity modelGatewayIdentity) (runtimeConfig, error) {
	identity, err := normalizeModelGatewayIdentity(identity)
	if err != nil {
		return runtimeConfig{}, err
	}
	if cfg.ContextPolicy.ContextWindowTokens <= 0 {
		return runtimeConfig{}, errors.New("model gateway host config requires context policy context window tokens")
	}
	cfg.Provider, cfg.Model = identity.Provider, identity.Model
	if cfg.SkillPromptBudgetBytes <= 0 {
		cfg.SkillPromptBudgetBytes = 16 * 1024
	}
	cfg.Reasoning = config.NormalizeReasoningSelection(cfg.Reasoning)
	cfg.ContextPolicy = configbridge.NormalizeContextPolicy(cfg.ContextPolicy)
	return cfg, nil
}

func normalizeModelGatewayIdentity(value modelGatewayIdentity) (modelGatewayIdentity, error) {
	value.Provider = strings.TrimSpace(value.Provider)
	value.Model = strings.TrimSpace(value.Model)
	value.StateCompatibilityKey = strings.TrimSpace(value.StateCompatibilityKey)
	if value.Provider == "" || value.Model == "" || value.StateCompatibilityKey == "" {
		return modelGatewayIdentity{}, errors.New("model gateway identity requires provider, model, and state compatibility key")
	}
	return value, nil
}

func projectedReasoningSelection(requested, fallback config.ReasoningSelection) provider.ReasoningSelection {
	requested = config.NormalizeReasoningSelection(requested)
	if !requested.IsZero() {
		return configbridge.ReasoningSelection(requested)
	}
	return configbridge.ReasoningSelection(fallback)
}

type modelGatewayProvider struct {
	gateway          modelGateway
	identity         modelGatewayIdentity
	reasoningHistory publicprovider.ReasoningHistoryPolicy
	outputControl    string
}

type preparedModelGatewayProvider struct{ modelGatewayProvider }

func (adapter preparedModelGatewayProvider) SupportsCompactionPreparation() bool {
	gw, ok := adapter.gateway.(agentGatewayAdapter)
	if !ok {
		return false
	}
	_, ok = gw.gateway.(publicprovider.CompactionPreparer)
	return ok
}

func (adapter preparedModelGatewayProvider) PrepareRequest(ctx context.Context, request provider.Request) (provider.PreparedRequest, error) {
	return adapter.PrepareGatewayRequest(ctx, &request)
}

func (adapter preparedModelGatewayProvider) PrepareGatewayRequest(ctx context.Context, request *provider.Request) (provider.PreparedRequest, error) {
	projectedRequest, err := adapter.modelRequest(*request)
	if len(request.Messages) > 0 && request.Messages[0].Role == session.System {
		request.Messages = []session.Message{request.Messages[0]}
	} else {
		request.Messages = nil
	}
	if err != nil {
		return nil, err
	}
	preparer, ok := adapter.gateway.(modelGatewayRequestPreparer)
	if !ok {
		return nil, errors.New("expanded model gateway requires prepared request support")
	}
	prepared, err := preparer.PrepareModelRequest(ctx, projectedRequest)
	if err != nil {
		return nil, engineProviderError(err)
	}
	if prepared == nil {
		return nil, errors.New("model gateway returned a nil prepared request")
	}
	return adapter.wrapPrepared(prepared), nil
}

func (adapter preparedModelGatewayProvider) wrapPrepared(prepared preparedModelRequest) *modelGatewayPreparedRequest {
	wrapped := newModelGatewayPreparedRequest(prepared)
	wrapped.retry = func(ctx context.Context, next provider.Request) (provider.PreparedRequest, error) {
		projected, err := adapter.modelRequest(next)
		if err != nil {
			return nil, err
		}
		replayer, ok := prepared.(interface {
			PrepareRetryModel(context.Context, modelRequest) (preparedModelRequest, error)
		})
		if !ok {
			return nil, errors.New("provider request lacks frozen retry preparation")
		}
		replay, err := replayer.PrepareRetryModel(ctx, projected)
		if err != nil {
			return nil, err
		}
		return adapter.wrapPrepared(replay), nil
	}
	wrapped.refit = func(ctx context.Context, limit int64) (provider.PreparedRequest, error) {
		limiter, ok := prepared.(interface {
			WithMaxOutputTokensModel(context.Context, int64) (preparedModelRequest, error)
		})
		if !ok {
			return nil, errors.New("provider request lacks frozen output control")
		}
		next, err := limiter.WithMaxOutputTokensModel(ctx, limit)
		if err != nil {
			return nil, err
		}
		return adapter.wrapPrepared(next), nil
	}
	return wrapped
}

func (adapter modelGatewayProvider) OutputTokenControl() string { return adapter.outputControl }

func (adapter modelGatewayProvider) Stream(ctx context.Context, request provider.Request) (<-chan provider.StreamEvent, error) {
	modelRequest, err := adapter.modelRequest(request)
	if err != nil {
		return nil, err
	}
	return streamModelGateway(ctx, func(streamCtx context.Context) (<-chan modelEvent, error) {
		return adapter.gateway.StreamModel(streamCtx, modelRequest)
	})
}

func (adapter modelGatewayProvider) EstimateTokens(_ context.Context, request provider.Request) (provider.TokenEstimate, error) {
	messages, err := adapter.requestMessages(request)
	if err != nil {
		return provider.TokenEstimate{}, err
	}
	ephemeral := request.EphemeralUser != nil
	request.Messages, request.EphemeralUser = messages, nil
	estimate, err := provider.GenericRequestEstimate(request)
	if ephemeral {
		estimate.Breakdown = contextpolicy.ContextBreakdown{}
	}
	return estimate, err
}

// Filter only the detached transport projection. Canonical messages and earlier
// checkpoints retain reasoning, including reasoning-only interrupted output.
func (adapter modelGatewayProvider) requestMessages(request provider.Request) ([]session.Message, error) {
	// modelRequest immediately builds its own detached messages. Only the
	// filtering and insertion branches need a writable intermediate copy.
	if request.EphemeralUser == nil && adapter.reasoningHistory != publicprovider.ReasoningHistoryCurrentUser {
		return request.Messages, nil
	}
	messagesWithEphemeral, err := provider.MessagesWithEphemeralUser(request.Messages, request.EphemeralUser)
	if err != nil || adapter.reasoningHistory != publicprovider.ReasoningHistoryCurrentUser {
		return messagesWithEphemeral, err
	}
	boundary := -1
	for index, message := range request.Messages {
		if message.Role == session.User && message.Kind == session.MessageKindNormal {
			boundary = index
		}
	}
	if inserted, err := provider.EphemeralUserMessageIndex(request.Messages, request.EphemeralUser); err != nil {
		return nil, err
	} else if inserted >= 0 && inserted <= boundary {
		boundary++
	}
	output := messagesWithEphemeral[:0]
	for index, message := range messagesWithEphemeral {
		if index < boundary && message.Role == session.Assistant && message.Reasoning != "" {
			message.Reasoning = ""
			if message.Content == "" && message.ToolCallID == "" && len(message.Attachments) == 0 {
				continue
			}
		}
		output = append(output, message)
	}
	return output, nil
}

func (adapter modelGatewayProvider) modelRequest(request provider.Request) (modelRequest, error) {
	messagesWithEphemeral, err := adapter.requestMessages(request)
	if err != nil {
		return modelRequest{}, err
	}
	messages, err := runtimeModelMessages(messagesWithEphemeral)
	if err != nil {
		return modelRequest{}, err
	}
	consumed, err := runtimeModelMessages(request.CompactionConsumed)
	if err != nil {
		return modelRequest{}, err
	}
	fragmented, err := runtimeModelMessages(request.CompactionFragmented)
	if err != nil {
		return modelRequest{}, err
	}
	return modelRequest{
		Compaction: request.Compaction, CompactionConsumed: consumed, CompactionFragmented: fragmented,
		RunID: identity.RunID(request.RunID), ThreadID: identity.ThreadID(request.ThreadID),
		TurnID: identity.TurnID(request.TurnID), TraceID: identity.TraceID(request.TraceID),
		PromptScopeID: identity.PromptScopeID(request.PromptScopeID), LogicalRequestID: identity.LogicalRequestID(request.LogicalRequestID),
		AttemptID: request.AttemptID, AttemptEpoch: request.AttemptEpoch, Step: request.Step,
		Provider: adapter.identity.Provider, Model: adapter.identity.Model, Messages: messages,
		Tools: normalizeToolDefinitions(request.Tools), HostedTools: runtimeHostedToolDefinitions(request.HostedTools),
		MaxOutputTokens: request.MaxOutputTokens, Reasoning: configbridge.PublicReasoningSelection(request.Reasoning),
		ReusePolicy: &publicprovider.RequestReusePolicy{
			PromptCacheEnabled: request.Cache.Enabled, PromptCacheNamespace: request.Cache.Namespace,
			ProviderStateAllowed: request.EphemeralUser == nil && !request.DisableProviderState, PreferContinuation: request.Cache.PreferContinuation,
		},
		PreviousState: modelState(request.PreviousState), Labels: providerRequestLabels(request.Labels),
	}, nil
}

func streamModelGateway(ctx context.Context, start func(context.Context) (<-chan modelEvent, error)) (<-chan provider.StreamEvent, error) {
	stream, err := start(ctx)
	if err != nil {
		return nil, engineProviderError(err)
	}
	out := make(chan provider.StreamEvent)
	go func() {
		defer close(out)
		for {
			select {
			case <-ctx.Done():
				return
			case event, ok := <-stream:
				if !ok {
					return
				}
				select {
				case <-ctx.Done():
					return
				case out <- providerStreamEvent(event):
				}
			}
		}
	}()
	return out, nil
}

// Public gateways and the engine have distinct error contracts. Translate at
// this single boundary for synchronous failures and streamed errors alike;
// retain the original cause for host errors.Is/errors.As diagnostics.
func engineProviderError(err error) error {
	var adviser publicprovider.RetryAdviser
	if errors.As(err, &adviser) {
		a := adviser.ProviderRetryAdvice()
		err = providerretry.WithAdvice(err, providerretry.Advice{Category: providerretry.Category(a.Category), NotBefore: a.NotBefore, Forbidden: a.Forbidden})
	}
	if errors.Is(err, publicprovider.ErrContextOverflow) && !errors.Is(err, provider.ErrContextOverflow) {
		return errors.Join(err, provider.ErrContextOverflow)
	}
	return err
}

type modelGatewayPreparedRequest struct {
	mu        sync.Mutex
	closeOnce sync.Once
	streamed  bool
	closed    bool
	closeErr  error
	prepared  preparedModelRequest
	refit     func(context.Context, int64) (provider.PreparedRequest, error)
	retry     func(context.Context, provider.Request) (provider.PreparedRequest, error)
}

func newModelGatewayPreparedRequest(prepared preparedModelRequest) *modelGatewayPreparedRequest {
	return &modelGatewayPreparedRequest{prepared: prepared}
}

func (request *modelGatewayPreparedRequest) Stream(ctx context.Context) (<-chan provider.StreamEvent, error) {
	request.mu.Lock()
	if request.closed || request.streamed {
		request.mu.Unlock()
		return nil, errors.New("prepared model request is closed or already consumed")
	}
	request.streamed = true
	request.mu.Unlock()
	return streamModelGateway(ctx, request.prepared.StreamModel)
}

func (request *modelGatewayPreparedRequest) TokenEstimate() provider.TokenEstimate {
	estimate := request.prepared.TokenEstimate()
	return provider.TokenEstimate{
		Characters:       estimate.Characters.Clone(),
		Breakdown:        contextpolicy.ContextBreakdown(estimate.Breakdown),
		AttachmentTokens: estimate.AttachmentTokens, PrefixTokens: estimate.PrefixTokens, MessageTokens: estimate.MessageTokens,
		ToolDefinitionTokens: estimate.ToolDefinitionTokens, EstimatedInputTokens: estimate.EstimatedInputTokens,
		Source: estimate.Source, Method: provider.TokenEstimateMethod(estimate.Method),
		Confidence: provider.EstimateConfidence(estimate.Confidence), Coverage: provider.TokenEstimateCoverage(estimate.Coverage),
	}
}

func (request *modelGatewayPreparedRequest) PayloadFingerprint() string {
	return strings.TrimSpace(request.prepared.RenderedPayloadFingerprint())
}

func (*modelGatewayPreparedRequest) EnforceInputTokenLimit() bool { return true }

func (request *modelGatewayPreparedRequest) Close() error {
	request.mu.Lock()
	request.closed = true
	request.mu.Unlock()
	request.closeOnce.Do(func() { request.closeErr = request.prepared.Close() })
	return request.closeErr
}

func runtimeModelMessages(messages []session.Message) ([]modelMessage, error) {
	result := make([]modelMessage, 0, len(messages))
	seenReasoning := map[string]bool{}
	for index := 0; index < len(messages); {
		message := messages[index]
		switch message.Role {
		case session.System, session.User:
			projected := modelMessage{Role: modelMessageRole(message.Role), Text: message.Content, Attachments: runtimeMessageAttachments(message.Attachments)}
			if message.Kind == session.MessageKindModelContext || message.Kind == session.MessageKindCompactionSummary {
				category := "model_context"
				if message.Kind == session.MessageKindCompactionSummary {
					category = "compaction"
				}
				projected.Attribution = &publicprovider.MessageAttribution{Category: category}
				offset := 0
				for _, p := range message.ModelContextParts {
					projected.Attribution.Parts = append(projected.Attribution.Parts, publicprovider.ContentAttributionPart{Start: offset, End: offset + len(p.Text), Key: p.Key})
					offset += len(p.Text)
				}
			}
			if err := projected.validateStored(); err != nil {
				return nil, fmt.Errorf("model message %d: %w", index, err)
			}
			result = append(result, projected)
			index++
		case session.Assistant:
			projected := modelMessage{Role: modelMessageRoleAssistant}
			for index < len(messages) && messages[index].Role == session.Assistant {
				part := messages[index]
				if part.ToolCallID == "" {
					projected.Text += part.Content
				} else {
					projected.ToolCalls = append(projected.ToolCalls, tools.ToolCall{ID: part.ToolCallID, Name: part.ToolName, Args: part.ToolArgs, Reasoning: part.Reasoning})
				}
				if part.Reasoning != "" && (part.ReasoningSourceID == "" || !seenReasoning[part.ReasoningSourceID]) {
					projected.Reasoning += part.Reasoning
					if part.ReasoningSourceID != "" {
						seenReasoning[part.ReasoningSourceID] = true
					}
				}
				index++
			}
			result = append(result, projected)
		case session.Tool:
			var attachments []session.MessageAttachment
			if message.ToolResult != nil {
				attachments = session.CloneMessageAttachments(message.ToolResult.Attachments)
			}
			result = append(result, modelMessage{Role: modelMessageRoleTool, ToolResult: &modelToolResult{CallID: message.ToolCallID, ToolName: message.ToolName, Text: message.Content, Attachments: attachments}})
			index++
		default:
			return nil, fmt.Errorf("model message %d has unsupported role %q", index, message.Role)
		}
	}
	return result, nil
}

func runtimeHostedToolDefinitions(values []provider.HostedToolDefinition) []publicprovider.HostedToolDefinition {
	result := make([]publicprovider.HostedToolDefinition, 0, len(values))
	for _, value := range values {
		result = append(result, publicprovider.HostedToolDefinition{ReplaySafe: value.ReplaySafe, Name: value.Name, Type: value.Type, Description: value.Description, Parameters: cloneAnyMap(value.Parameters), Options: cloneAnyMap(value.Options)})
	}
	return result
}

func providerStreamEvent(event modelEvent) provider.StreamEvent {
	var hosted provider.ToolCall
	if event.HostedToolCall != nil {
		hosted = provider.ToolCall{ID: event.HostedToolCall.ID, Name: event.HostedToolCall.Name, Args: event.HostedToolCall.Args}
	}
	var part *provider.OutputPart
	if event.OutputPart != nil {
		part = &provider.OutputPart{ItemID: event.OutputPart.ItemID, OutputIndex: event.OutputPart.OutputIndex, ContentIndex: event.OutputPart.ContentIndex}
	}
	return provider.StreamEvent{Transport: providertransport.Clone(event.Transport), OutputPart: part, Type: provider.EventType(event.Type), Text: event.Text, ToolCallStream: providerToolCallStream(event.ToolCallStream), ToolCalls: providerToolCalls(event.ToolCalls), ToolCall: hosted, HostedResult: internalHostedToolResult(event.HostedResult), Sources: providerSourceRefs(event.Sources), Reason: event.Reason, Usage: providerUsage(event.Usage), ResponseID: event.ResponseID, ResponseState: providerState(event.ResponseState), Err: engineProviderError(event.Err)}
}

func providerToolCallStream(value *ToolCallStream) provider.ToolCallStream {
	if value == nil {
		return provider.ToolCallStream{}
	}
	return provider.ToolCallStream{ID: value.ID, Name: value.Name}
}

func providerToolCalls(values []tools.ToolCall) []provider.ToolCall {
	result := make([]provider.ToolCall, 0, len(values))
	for _, value := range values {
		result = append(result, provider.ToolCall{ID: value.ID, Name: value.Name, Args: value.Args, Reasoning: value.Reasoning})
	}
	return result
}

func providerSourceRefs(values []publicprovider.Source) []provider.SourceRef {
	if values == nil {
		return nil
	}
	result := make([]provider.SourceRef, len(values))
	for i, value := range values {
		result[i] = provider.SourceRef(value)
	}
	return result
}

func internalHostedToolResult(value *publicprovider.HostedToolResult) provider.HostedToolResultData {
	if value == nil {
		return provider.HostedToolResultData{}
	}
	items := make([]provider.HostedToolResultItem, len(value.Results))
	for index, item := range value.Results {
		items[index] = provider.HostedToolResultItem{Title: item.Title, URL: item.URL, Snippet: item.Snippet, Source: item.Source, Metadata: cloneAnyMap(item.Metadata)}
	}
	var resultError *provider.HostedToolResultError
	if value.Error != nil {
		resultError = &provider.HostedToolResultError{Code: value.Error.Code, Message: value.Error.Message}
	}
	return provider.HostedToolResultData{ResultsProvided: value.ResultsProvided, Text: value.Text, Results: items, Error: resultError, Metadata: cloneAnyMap(value.Metadata)}
}

func providerUsage(value publicprovider.Usage) provider.Usage {
	return provider.Usage{
		InputTokensReported: value.InputTokensReported, InputTokenScope: value.InputTokenScope,
		OutputTokensReported: value.OutputTokensReported, Measurement: internalRequestMeasurement(value.Measurement),
		OutputIncludesReasoning: value.OutputIncludesReasoning,
		TotalTokensReported:     value.TotalTokensReported,
		InputTokens:             value.InputTokens, OutputTokens: value.OutputTokens, ReasoningTokens: value.ReasoningTokens,
		CacheReadTokensReported: value.CacheReadTokensReported, CacheReadTokens: value.CacheReadTokens, CacheWriteTokens: value.CacheWriteTokens,
		TotalTokens: value.TotalTokens, CostUSD: value.CostUSD, Source: provider.UsageSource(value.Source),
		Available: value.Available, WindowInputTokens: value.WindowInputTokens,
	}
}

func modelState(value *provider.State) *modelStateEnvelope {
	if value == nil {
		return nil
	}
	return &modelStateEnvelope{ReusePolicy: publicprovider.StateReusePolicy(value.ReusePolicy), Kind: value.Kind, ID: value.ID, Attributes: cloneStringMap(value.Attributes)}
}

func providerState(value *modelStateEnvelope) *provider.State {
	if value == nil {
		return nil
	}
	return &provider.State{ReusePolicy: provider.StateReusePolicy(value.ReusePolicy), Kind: value.Kind, ID: value.ID, Attributes: cloneStringMap(value.Attributes)}
}

func providerRequestLabels(value provider.RequestLabels) RunLabels {
	return RunLabels{Correlation: cloneStringMap(value.Correlation), Host: cloneStringMap(value.Host)}
}

func (request *modelGatewayPreparedRequest) PrepareRetry(ctx context.Context, next provider.Request) (provider.PreparedRequest, error) {
	if request.retry == nil {
		return nil, errors.New("provider request lacks frozen retry preparation")
	}
	return request.retry(ctx, next)
}

func (request *modelGatewayPreparedRequest) WithMaxOutputTokens(ctx context.Context, limit int64) (provider.PreparedRequest, error) {
	request.mu.Lock()
	unavailable := request.closed || request.streamed
	request.mu.Unlock()
	if unavailable || request.refit == nil {
		return nil, errors.New("prepared request cannot set output limit")
	}
	return request.refit(ctx, limit)
}

func (request *modelGatewayPreparedRequest) InputMeasurementPrefix() requestmeasure.Prefix {
	if p, ok := request.prepared.(requestmeasure.Prepared); ok {
		return p.InputMeasurementPrefix()
	}
	return requestmeasure.Prefix{}
}
func (request *modelGatewayPreparedRequest) CountPreparedInput(ctx context.Context) (int64, bool) {
	if p, ok := request.prepared.(publicprovider.PreparedInputCounter); ok {
		return p.CountPreparedInput(ctx)
	}
	return 0, false
}
func (request *modelGatewayPreparedRequest) MeasurementSuffix(prefix requestmeasure.Prefix) ([]byte, bool) {
	if p, ok := request.prepared.(requestmeasure.Prepared); ok {
		return p.MeasurementSuffix(prefix)
	}
	return nil, false
}

func internalRequestMeasurement(v *publicprovider.RequestMeasurement) *requestmeasure.Evidence {
	if v == nil {
		return nil
	}
	return &requestmeasure.Evidence{AttemptID: v.AttemptID, CompleteInput: v.CompleteInput, OpaqueInput: v.OpaqueInput, Input: requestmeasure.Prefix(v.Input), ResponseID: v.ResponseID, ResponseEnd: requestmeasure.Prefix(v.ResponseEnd)}
}
func publicRequestMeasurement(v *requestmeasure.Evidence) *publicprovider.RequestMeasurement {
	if v == nil {
		return nil
	}
	return &publicprovider.RequestMeasurement{AttemptID: v.AttemptID, CompleteInput: v.CompleteInput, OpaqueInput: v.OpaqueInput, Input: publicprovider.MeasurementPrefix(v.Input), ResponseID: v.ResponseID, ResponseEnd: publicprovider.MeasurementPrefix(v.ResponseEnd)}
}
