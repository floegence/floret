package adapters

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/floegence/floret/v7/internal/provider"
	"github.com/floegence/floret/v7/internal/provider/cache"
	"github.com/floegence/floret/v7/internal/provider/catalog"
	"github.com/floegence/floret/v7/internal/providertransport"
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/toolrender"
	"github.com/floegence/floret/v7/tools"
)

type OpenAICompatibleProvider struct {
	Endpoint        string
	APIKey          string
	Model           string
	CostModel       catalog.Model
	Cache           catalog.CacheCapability
	HTTPClient      *http.Client
	StreamResponses bool
}

type chatRequest struct {
	Model                string         `json:"model"`
	Messages             []chatMessage  `json:"messages"`
	Stream               bool           `json:"stream"`
	MaxTokens            int64          `json:"max_tokens,omitempty"`
	ReasoningEffort      string         `json:"reasoning_effort,omitempty"`
	Tools                []chatTool     `json:"tools,omitempty"`
	ToolChoice           string         `json:"tool_choice,omitempty"`
	PromptCacheKey       string         `json:"prompt_cache_key,omitempty"`
	PromptCacheRetention string         `json:"prompt_cache_retention,omitempty"`
	ExtraFields          map[string]any `json:"-"`
}

func (r chatRequest) MarshalJSON() ([]byte, error) {
	type alias chatRequest
	fields := map[string]any{}
	raw, err := json.Marshal(alias(r))
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(raw, &fields); err != nil {
		return nil, err
	}
	delete(fields, "ExtraFields")
	for key, value := range r.ExtraFields {
		if strings.TrimSpace(key) != "" && value != nil {
			fields[key] = value
		}
	}
	return json.Marshal(fields)
}

type usagePayload struct {
	outputReported          bool
	totalReported           bool
	inputReported           bool
	PromptTokens            int64        `json:"prompt_tokens"`
	CompletionTokens        int64        `json:"completion_tokens"`
	ReasoningTokens         int64        `json:"reasoning_tokens"`
	TotalTokens             int64        `json:"total_tokens"`
	PromptTokensDetails     tokenDetails `json:"prompt_tokens_details"`
	CompletionTokensDetails tokenDetails `json:"completion_tokens_details"`
}

func (u *usagePayload) UnmarshalJSON(raw []byte) error {
	type plain usagePayload
	var decoded plain
	if err := json.Unmarshal(raw, &decoded); err != nil {
		return err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return err
	}
	*u = usagePayload(decoded)
	value, exists := fields["total_tokens"]
	u.totalReported = exists && string(value) != "null"
	value, exists = fields["completion_tokens"]
	u.outputReported = exists && string(value) != "null"
	value, exists = fields["prompt_tokens"]
	u.inputReported = exists && string(value) != "null"
	return nil
}

type tokenDetails struct {
	CachedTokens     *int64 `json:"cached_tokens"`
	CacheReadTokens  *int64 `json:"cache_read_tokens"`
	CacheWriteTokens int64  `json:"cache_write_tokens"`
	ReasoningTokens  int64  `json:"reasoning_tokens"`
}

type chatMessage struct {
	Role             string         `json:"role"`
	Content          string         `json:"content"`
	ReasoningContent string         `json:"reasoning_content,omitempty"`
	ToolCallID       string         `json:"tool_call_id,omitempty"`
	Name             string         `json:"name,omitempty"`
	ToolCalls        []chatToolCall `json:"tool_calls,omitempty"`
}

type chatTool struct {
	Type     string `json:"type"`
	Function struct {
		Name        string         `json:"name"`
		Description string         `json:"description,omitempty"`
		Parameters  map[string]any `json:"parameters"`
	} `json:"function"`
}

type chatToolCall struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

type chatResponse struct {
	Choices []struct {
		Message struct {
			Content          string `json:"content"`
			ReasoningContent string `json:"reasoning_content"`
			ToolCalls        []struct {
				ID       string `json:"id"`
				Type     string `json:"type"`
				Function struct {
					Name      string `json:"name"`
					Arguments string `json:"arguments"`
				} `json:"function"`
			} `json:"tool_calls"`
		} `json:"message"`
		FinishReason string `json:"finish_reason"`
	} `json:"choices"`
	Usage usagePayload `json:"usage"`
	Error *struct {
		Message string `json:"message"`
		Type    string `json:"type"`
	} `json:"error,omitempty"`
}

type chatStreamResponse struct {
	Choices []struct {
		Delta struct {
			Content          string `json:"content"`
			ReasoningContent string `json:"reasoning_content"`
			ToolCalls        []struct {
				Index    int    `json:"index"`
				ID       string `json:"id"`
				Type     string `json:"type"`
				Function struct {
					Name      string `json:"name"`
					Arguments string `json:"arguments"`
				} `json:"function"`
			} `json:"tool_calls"`
		} `json:"delta"`
		FinishReason string `json:"finish_reason"`
	} `json:"choices"`
	Usage usagePayload `json:"usage"`
	Error *struct {
		Message string `json:"message"`
		Type    string `json:"type"`
	} `json:"error,omitempty"`
}

func (p OpenAICompatibleProvider) Stream(ctx context.Context, req provider.Request) (<-chan provider.StreamEvent, error) {
	if p.Endpoint == "" {
		return nil, fmt.Errorf("openai-compatible endpoint is required")
	}
	if p.APIKey == "" {
		return nil, fmt.Errorf("openai-compatible api key is required")
	}
	if p.Model == "" {
		return nil, fmt.Errorf("openai-compatible model is required")
	}
	if err := validateOpenAICompatibleHostedTools(req.HostedTools); err != nil {
		return nil, err
	}
	normalizedCache, err := p.NormalizeCachePolicy(req.Cache)
	if err != nil {
		return nil, err
	}
	req.Cache = normalizedCache
	client := p.HTTPClient
	if client == nil {
		client = http.DefaultClient
	}
	body, err := p.chatRequestBody(req)
	if err != nil {
		return nil, err
	}
	return p.streamRendered(ctx, body)
}

func (p OpenAICompatibleProvider) streamRendered(ctx context.Context, body []byte) (<-chan provider.StreamEvent, error) {
	client := p.HTTPClient
	if client == nil {
		client = http.DefaultClient
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, p.Endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Authorization", "Bearer "+p.APIKey)
	httpReq.Header.Set("Content-Type", "application/json")
	providertransport.Report(ctx, providertransport.HTTPSSE, false, int64(len(body)))
	httpResp, err := client.Do(httpReq)
	receivedAt := time.Now()
	if err != nil {
		return nil, err
	}
	if p.StreamResponses {
		return p.streamResponse(httpResp)
	}
	defer httpResp.Body.Close()
	if httpResp.StatusCode < 200 || httpResp.StatusCode >= 300 {
		body, readErr := io.ReadAll(httpResp.Body)
		failure := protocolFailure("openai-compatible", httpResp.StatusCode, httpResp.Header, body, receivedAt, readErr)
		if httpResp.StatusCode == http.StatusRequestEntityTooLarge || httpResp.StatusCode == http.StatusBadRequest && looksLikeContextOverflow(body) {
			failure = errors.Join(provider.ErrContextOverflow, failure)
		}
		return nil, failure
	}
	respBody, err := io.ReadAll(io.LimitReader(httpResp.Body, 8<<20))
	if err != nil {
		return nil, err
	}
	var parsed chatResponse
	if err := json.Unmarshal(respBody, &parsed); err != nil {
		return nil, fmt.Errorf("decode openai-compatible response: %w", err)
	}
	if parsed.Error != nil {
		return nil, protocolFailure("openai-compatible", httpResp.StatusCode, httpResp.Header, respBody, receivedAt)
	}
	if len(parsed.Choices) == 0 {
		ch := make(chan provider.StreamEvent, 1)
		ch <- provider.StreamEvent{Type: provider.Empty}
		close(ch)
		return ch, nil
	}
	events := make([]provider.StreamEvent, 0, 5)
	choice := parsed.Choices[0]
	if choice.Message.ReasoningContent != "" {
		events = append(events, provider.StreamEvent{Type: provider.Reasoning, Text: choice.Message.ReasoningContent})
	}
	if choice.Message.Content != "" {
		events = append(events, provider.StreamEvent{Type: provider.Delta, Text: choice.Message.Content})
	}
	if usage := normalizeUsage(parsed.Usage, p.CostModel); usage.TotalTokens > 0 || usage.CostUSD > 0 {
		events = append(events, provider.StreamEvent{Type: provider.UsageEvent, Usage: usage})
	}
	if len(choice.Message.ToolCalls) > 0 {
		calls := make([]provider.ToolCall, 0, len(choice.Message.ToolCalls))
		for _, call := range choice.Message.ToolCalls {
			calls = append(calls, provider.ToolCall{
				ID:   call.ID,
				Name: call.Function.Name,
				Args: call.Function.Arguments,
			})
		}
		events = append(events, provider.StreamEvent{Type: provider.ToolCalls, ToolCalls: calls})
	}
	if choice.FinishReason == "length" {
		events = append(events, provider.StreamEvent{Type: provider.Truncated, Reason: "length"})
	} else {
		events = append(events, provider.StreamEvent{Type: provider.Done, Reason: choice.FinishReason})
	}
	ch := make(chan provider.StreamEvent, len(events))
	for _, ev := range events {
		ch <- ev
	}
	close(ch)
	return ch, nil
}

func (p OpenAICompatibleProvider) NormalizeCachePolicy(policy cache.CachePolicy) (cache.CachePolicy, error) {
	if !policy.Enabled || policy.Retention == cache.RetentionNone {
		policy.Enabled = false
		policy.Retention = cache.RetentionNone
		return policy, nil
	}
	if policy.Retention == "" {
		policy.Retention = cache.RetentionInMemory
	}
	switch policy.Retention {
	case cache.RetentionInMemory:
		return policy, nil
	case cache.RetentionDay:
		if !p.Cache.PromptCacheRetention {
			return cache.CachePolicy{}, fmt.Errorf("openai-compatible model does not support 24h prompt cache retention")
		}
		return policy, nil
	case cache.RetentionShort, cache.RetentionLong:
		return cache.CachePolicy{}, fmt.Errorf("openai-compatible prompt cache retention %q is unsupported; use %q or %q", policy.Retention, cache.RetentionInMemory, cache.RetentionDay)
	default:
		return cache.CachePolicy{}, fmt.Errorf("unsupported prompt cache retention %q", policy.Retention)
	}
}

func (p OpenAICompatibleProvider) DefaultCacheRetention() cache.Retention {
	return cache.RetentionInMemory
}

func (p OpenAICompatibleProvider) PayloadHash(req provider.Request) (string, error) {
	policy, err := p.NormalizeCachePolicy(req.Cache)
	if err != nil {
		return "", err
	}
	req.Cache = policy
	if err := validateOpenAICompatibleHostedTools(req.HostedTools); err != nil {
		return "", err
	}
	body, err := p.chatRequestBody(req)
	if err != nil {
		return "", err
	}
	return cache.StableHash(string(body)), nil
}

func (p OpenAICompatibleProvider) EstimateTokens(_ context.Context, req provider.Request) (provider.TokenEstimate, error) {
	policy, err := p.NormalizeCachePolicy(req.Cache)
	if err != nil {
		return provider.TokenEstimate{}, err
	}
	req.Cache = policy
	if err := validateOpenAICompatibleHostedTools(req.HostedTools); err != nil {
		return provider.TokenEstimate{}, err
	}
	body, err := p.chatRequestBody(req)
	if err != nil {
		return provider.TokenEstimate{}, err
	}
	return estimateRenderedRequest(req, "openai_chat", body)
}

func (p OpenAICompatibleProvider) chatRequestBody(req provider.Request) ([]byte, error) {
	chatReq, err := p.contextChatRequest(req)
	if err != nil {
		return nil, err
	}
	chatReq.Messages = normalizeChatToolResults(chatReq.Messages)
	if err := validateChatToolAdjacency(chatReq.Messages); err != nil {
		return nil, err
	}
	maxTokens := req.MaxOutputTokens
	if maxTokens <= 0 {
		maxTokens = req.ContextPolicy.MaxOutputTokens
	}
	chatReq.Model = p.Model
	chatReq.Stream = p.StreamResponses
	chatReq.MaxTokens = maxTokens
	if (p.CostModel.Provider == catalog.ProviderOpenAI && p.CostModel.Reasoning.Kind != "") || p.CostModel.Reasoning.WireShape == "kimi_reasoning_effort" {
		chatReq.MaxTokens = 0
		if maxTokens > 0 {
			chatReq.ExtraFields = map[string]any{"max_completion_tokens": maxTokens}
		}
	}
	if len(chatReq.Tools) > 0 {
		chatReq.ToolChoice = "auto"
	}
	if req.Cache.Enabled && p.Cache.PromptCacheKey {
		chatReq.PromptCacheKey = req.Cache.Namespace
	}
	if req.Cache.Enabled && p.Cache.PromptCacheRetention {
		chatReq.PromptCacheRetention = string(req.Cache.Retention)
	}
	if err := p.applyChatReasoning(&chatReq, req); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(chatReq)
	if err != nil {
		return nil, err
	}
	return toolrender.OrderSchemas("openai_chat", raw)
}

func (p OpenAICompatibleProvider) applyChatReasoning(chatReq *chatRequest, req provider.Request) error {
	if chatReq == nil {
		return nil
	}
	selection := provider.NormalizeReasoningSelection(req.Reasoning)
	if selection.IsZero() || selection.Level == provider.ReasoningLevelDefault && selection.BudgetTokens == 0 {
		return nil
	}
	capability := p.CostModel.Reasoning
	if err := capability.ValidateSelection(selection); err != nil {
		return err
	}
	switch capability.WireShape {
	case "":
		return fmt.Errorf("model %q has no reasoning wire shape", p.Model)
	case "openai_chat_reasoning_effort", "kimi_reasoning_effort":
		chatReq.ReasoningEffort = openAICompatibleReasoningEffort(selection.Level)
	case "kimi_thinking_type":
		chatReq.ExtraFields = mergeExtraFields(chatReq.ExtraFields, map[string]any{"thinking": map[string]any{"type": thinkingType(selection)}})
	case "deepseek_reasoning_effort", "deepseek_responses_reasoning_effort":
		if selection.Level == provider.ReasoningLevelOff {
			chatReq.ExtraFields = mergeExtraFields(chatReq.ExtraFields, map[string]any{"thinking": map[string]any{"type": "disabled"}})
			return nil
		}
		chatReq.ReasoningEffort = string(selection.Level)
	case "qwen_reasoning_effort":
		if selection.BudgetTokens > 0 && selection.Level != "" && selection.Level != provider.ReasoningLevelDefault {
			return errors.New("qwen reasoning_effort and thinking_budget are mutually exclusive")
		}
		extra := map[string]any{"enable_thinking": selection.Level != provider.ReasoningLevelOff}
		if selection.BudgetTokens > 0 {
			extra["thinking_budget"] = selection.BudgetTokens
		} else if selection.Level != provider.ReasoningLevelOff {
			chatReq.ReasoningEffort = string(selection.Level)
		}
		chatReq.ExtraFields = mergeExtraFields(chatReq.ExtraFields, extra)
	case "qwen_enable_thinking":
		extra := map[string]any{"enable_thinking": selection.Level != provider.ReasoningLevelOff}
		if selection.BudgetTokens > 0 {
			extra["thinking_budget"] = selection.BudgetTokens
		}
		chatReq.ExtraFields = mergeExtraFields(chatReq.ExtraFields, extra)
	case "gemini_openai_thinking_budget":
		if selection.Level == provider.ReasoningLevelOff {
			chatReq.ExtraFields = mergeExtraFields(chatReq.ExtraFields, map[string]any{"reasoning_effort": "none"})
			return nil
		}
		if selection.BudgetTokens > 0 {
			chatReq.ExtraFields = mergeExtraFields(chatReq.ExtraFields, map[string]any{"extra_body": map[string]any{"google": map[string]any{"thinking_config": map[string]any{"thinking_budget": selection.BudgetTokens}}}})
		}
	case "glm_thinking_type":
		chatReq.ExtraFields = mergeExtraFields(chatReq.ExtraFields, map[string]any{"thinking": map[string]any{"type": thinkingType(selection)}})
	case "glm_reasoning_effort":
		if selection.Level == provider.ReasoningLevelOff {
			chatReq.ExtraFields = mergeExtraFields(chatReq.ExtraFields, map[string]any{"thinking": map[string]any{"type": "disabled"}})
			return nil
		}
		chatReq.ReasoningEffort = openAICompatibleReasoningEffort(selection.Level)
	case "openrouter_reasoning_metadata":
		chatReq.ExtraFields = mergeExtraFields(chatReq.ExtraFields, map[string]any{"reasoning": map[string]any{"effort": openAICompatibleReasoningEffort(selection.Level)}})
	case "ollama_model_family_think":
		if selection.Level == provider.ReasoningLevelOff {
			chatReq.ReasoningEffort = "none"
			return nil
		}
		chatReq.ReasoningEffort = openAICompatibleReasoningEffort(selection.Level)
	default:
		return fmt.Errorf("unsupported reasoning wire shape %q", capability.WireShape)
	}
	return nil
}

func openAICompatibleReasoningEffort(level provider.ReasoningLevel) string {
	if level == provider.ReasoningLevelOff {
		return "none"
	}
	return string(level)
}

func thinkingType(selection provider.ReasoningSelection) string {
	if selection.Level == provider.ReasoningLevelOff {
		return "disabled"
	}
	return "enabled"
}

func mergeExtraFields(base map[string]any, next map[string]any) map[string]any {
	if len(next) == 0 {
		return base
	}
	out := map[string]any{}
	for key, value := range base {
		out[key] = value
	}
	for key, value := range next {
		out[key] = value
	}
	return out
}

func (p OpenAICompatibleProvider) contextChatRequest(req provider.Request) (chatRequest, error) {
	messages := req.Messages
	if len(req.RawPlan.Segments) > 0 {
		messages = nil
	}
	renderedMessages := renderMessages(messages)
	renderedTools := renderTools(req.Tools)
	if len(req.RawPlan.Segments) > 0 {
		var err error
		renderedMessages, err = renderMessagesFromRawPlan(req.RawPlan)
		if err != nil {
			return chatRequest{}, err
		}
		renderedTools, err = renderToolsFromRawPlan(req.RawPlan, len(req.Tools))
		if err != nil {
			return chatRequest{}, err
		}
	}
	if req.EphemeralUser != nil {
		insertAt, err := provider.EphemeralUserMessageIndex(req.Messages, req.EphemeralUser)
		if err != nil {
			return chatRequest{}, err
		}
		if len(renderedMessages) != len(req.Messages) {
			return chatRequest{}, errors.New("openai-compatible raw messages do not match canonical message count")
		}
		ephemeral := renderMessages([]session.Message{req.EphemeralUser.Message})
		if len(ephemeral) != 1 {
			return chatRequest{}, errors.New("openai-compatible ephemeral user message did not render exactly once")
		}
		renderedMessages = append(renderedMessages, chatMessage{})
		copy(renderedMessages[insertAt+1:], renderedMessages[insertAt:])
		renderedMessages[insertAt] = ephemeral[0]
	}
	renderedMessages = mergeAdjacentAssistantMessages(renderedMessages)
	renderedMessages = normalizeChatToolResults(renderedMessages)
	if err := validateChatToolAdjacency(renderedMessages); err != nil {
		return chatRequest{}, err
	}
	return chatRequest{Messages: renderedMessages, Tools: renderedTools}, nil
}

func splitChatSystemMessages(messages []chatMessage) ([]chatMessage, []chatMessage) {
	var prefix []chatMessage
	var history []chatMessage
	for _, msg := range messages {
		if msg.Role == "system" {
			prefix = append(prefix, msg)
			continue
		}
		history = append(history, msg)
	}
	return prefix, history
}

func validateOpenAICompatibleHostedTools(defs []provider.HostedToolDefinition) error {
	for _, def := range defs {
		shape, _ := def.Options["wire_shape"].(string)
		return fmt.Errorf("openai-compatible chat provider does not support provider-hosted tool %s/%s with wire shape %q", def.Type, def.Name, shape)
	}
	return nil
}

func (p OpenAICompatibleProvider) MessageRaw(kind cache.SegmentKind, msg session.Message) (string, string, error) {
	rendered := renderMessages([]session.Message{msg})
	if len(rendered) == 0 {
		return "", "", nil
	}
	raw, err := cache.CanonicalJSON(rendered[0])
	if err != nil {
		return "", "", err
	}
	_ = kind
	return raw, cache.FragmentOpenAIMessage, nil
}

func (p OpenAICompatibleProvider) ToolRaw(def cache.ToolDefinition) (string, string, error) {
	rendered := renderTools([]tools.ToolDefinition{{
		Name:         def.Name,
		Title:        def.Title,
		Description:  def.Description,
		InputSchema:  def.InputSchema,
		OutputSchema: def.OutputSchema,
		Strict:       def.Strict,
		Annotations:  def.Annotations,
	}})
	if len(rendered) == 0 {
		return "", "", nil
	}
	raw, err := cache.CanonicalJSON(rendered[0])
	if err != nil {
		return "", "", err
	}
	ordered, err := toolrender.OrderTool("openai_chat", []byte(raw))
	if err != nil {
		return "", "", err
	}
	return string(ordered), cache.FragmentOpenAITool, nil
}

func (p OpenAICompatibleProvider) streamResponse(httpResp *http.Response) (<-chan provider.StreamEvent, error) {
	receivedAt := time.Now()
	if httpResp.StatusCode < 200 || httpResp.StatusCode >= 300 {
		defer httpResp.Body.Close()
		respBody, readErr := io.ReadAll(httpResp.Body)
		if httpResp.StatusCode == http.StatusRequestEntityTooLarge || httpResp.StatusCode == http.StatusBadRequest && looksLikeContextOverflow(respBody) {
			return nil, errors.Join(provider.ErrContextOverflow, protocolFailure("openai-compatible", httpResp.StatusCode, httpResp.Header, respBody, receivedAt, readErr))
		}
		return nil, protocolFailure("openai-compatible", httpResp.StatusCode, httpResp.Header, respBody, receivedAt, readErr)
	}
	ch := make(chan provider.StreamEvent, 16)
	go func() {
		defer httpResp.Body.Close()
		defer close(ch)
		type partialTool struct {
			id      string
			name    string
			args    string
			sent    int
			started bool
			ended   bool
		}
		tools := map[int]partialTool{}
		var reasoning strings.Builder
		scanner := bufio.NewScanner(httpResp.Body)
		scanner.Buffer(make([]byte, 32*1024), 4*1024*1024)
		for scanner.Scan() {
			line := strings.TrimSpace(scanner.Text())
			if line == "" || strings.HasPrefix(line, ":") {
				continue
			}
			if !strings.HasPrefix(line, "data:") {
				continue
			}
			payload := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
			if payload == "[DONE]" {
				return
			}
			var parsed chatStreamResponse
			if err := json.Unmarshal([]byte(payload), &parsed); err != nil {
				ch <- provider.StreamEvent{Type: provider.Error, Reason: err.Error(), Err: fmt.Errorf("decode openai-compatible stream event: %w", err)}
				return
			}
			if parsed.Error != nil {
				err := protocolFailure("openai-compatible", httpResp.StatusCode, httpResp.Header, []byte(payload), time.Now())
				if looksLikeContextOverflow([]byte(parsed.Error.Message + " " + parsed.Error.Type)) {
					err = errors.Join(provider.ErrContextOverflow, err)
				}
				ch <- provider.StreamEvent{Type: provider.Error, Reason: parsed.Error.Message, Err: err}
				return
			}
			if usage := normalizeUsage(parsed.Usage, p.CostModel); usage.TotalTokens > 0 || usage.CostUSD > 0 {
				ch <- provider.StreamEvent{Type: provider.UsageEvent, Usage: usage}
			}
			for _, choice := range parsed.Choices {
				if choice.Delta.ReasoningContent != "" {
					reasoning.WriteString(choice.Delta.ReasoningContent)
					ch <- provider.StreamEvent{Type: provider.Reasoning, Text: choice.Delta.ReasoningContent}
				}
				if choice.Delta.Content != "" {
					ch <- provider.StreamEvent{Type: provider.Delta, Text: choice.Delta.Content}
				}
				for _, call := range choice.Delta.ToolCalls {
					item := tools[call.Index]
					if call.ID != "" {
						item.id = call.ID
					}
					if call.Function.Name != "" {
						item.name = call.Function.Name
					}
					item.args += call.Function.Arguments
					if item.id != "" && item.name != "" {
						stream := provider.ToolCallStream{ID: item.id, Name: item.name}
						if !item.started {
							ch <- provider.StreamEvent{Type: provider.ToolCallStart, ToolCallStream: stream}
							item.started = true
						}
						ch <- provider.StreamEvent{Type: provider.ToolCallDelta, Text: item.args[item.sent:], ToolCallStream: stream}
					}
					if item.started {
						item.sent = len(item.args)
					}
					tools[call.Index] = item
				}
				switch choice.FinishReason {
				case "tool_calls":
					calls := make([]provider.ToolCall, 0, len(tools))
					for i := 0; i < len(tools); i++ {
						item, ok := tools[i]
						if !ok {
							continue
						}
						if item.id != "" && item.name != "" && !item.ended {
							ch <- provider.StreamEvent{Type: provider.ToolCallEnd, ToolCallStream: provider.ToolCallStream{ID: item.id, Name: item.name}}
							item.ended = true
							tools[i] = item
						}
						calls = append(calls, provider.ToolCall{ID: item.id, Name: item.name, Args: item.args})
					}
					ch <- provider.StreamEvent{Type: provider.ToolCalls, ToolCalls: calls}
					ch <- provider.StreamEvent{Type: provider.Done, Reason: choice.FinishReason}
					return
				case "length":
					ch <- provider.StreamEvent{Type: provider.Truncated, Reason: "length"}
					return
				case "stop":
					ch <- provider.StreamEvent{Type: provider.Done, Reason: choice.FinishReason}
					return
				case "content_filter":
					ch <- provider.StreamEvent{Type: provider.Done, Reason: "content_filter"}
					return
				}
			}
		}
		if err := scanner.Err(); err != nil {
			ch <- provider.StreamEvent{Type: provider.Error, Reason: err.Error(), Err: err}
		}
	}()
	return ch, nil
}

func renderMessages(messages []session.Message) []chatMessage {
	out := make([]chatMessage, 0, len(messages))
	for i := 0; i < len(messages); i++ {
		msg := messages[i]
		role := string(msg.Role)
		if msg.Role == session.Tool {
			role = "tool"
		}
		rendered := chatMessage{
			Role:       role,
			Content:    msg.Content,
			ToolCallID: msg.ToolCallID,
			Name:       msg.ToolName,
		}
		if msg.Role == session.Assistant {
			rendered.ReasoningContent = msg.Reasoning
		}
		if isAssistantToolCall(msg) {
			rendered.Content = ""
			rendered.ToolCallID = ""
			rendered.Name = ""
			var calls []chatToolCall
			for i < len(messages) && isAssistantToolCall(messages[i]) {
				callMsg := messages[i]
				var call chatToolCall
				call.ID = callMsg.ToolCallID
				call.Type = "function"
				call.Function.Name = callMsg.ToolName
				call.Function.Arguments = callMsg.ToolArgs
				calls = append(calls, call)
				if rendered.ReasoningContent == "" && callMsg.Reasoning != "" {
					rendered.ReasoningContent = callMsg.Reasoning
				}
				i++
			}
			i--
			rendered.Content = ""
			rendered.ToolCalls = calls
		}
		out = append(out, rendered)
	}
	return out
}

func isAssistantToolCall(msg session.Message) bool {
	return msg.Role == session.Assistant && msg.ToolCallID != "" && msg.ToolName != ""
}

func validateChatToolAdjacency(messages []chatMessage) error {
	for i := 0; i < len(messages); i++ {
		msg := messages[i]
		if msg.Role == "tool" {
			return fmt.Errorf("openai-compatible request has orphan tool result %q without preceding assistant tool_calls", msg.ToolCallID)
		}
		if msg.Role != "assistant" || len(msg.ToolCalls) == 0 {
			continue
		}
		want := make([]string, 0, len(msg.ToolCalls))
		seen := map[string]struct{}{}
		for _, call := range msg.ToolCalls {
			if strings.TrimSpace(call.ID) == "" {
				return fmt.Errorf("openai-compatible request has assistant tool_calls with empty tool_call id")
			}
			if _, ok := seen[call.ID]; ok {
				return fmt.Errorf("openai-compatible request has duplicate assistant tool_call id %q", call.ID)
			}
			seen[call.ID] = struct{}{}
			want = append(want, call.ID)
		}
		for offset, id := range want {
			idx := i + 1 + offset
			if idx >= len(messages) {
				return fmt.Errorf("openai-compatible request assistant tool_calls must be followed by tool messages: missing tool result for %q", id)
			}
			toolMsg := messages[idx]
			if toolMsg.Role != "tool" {
				return fmt.Errorf("openai-compatible request assistant tool_calls must be followed by tool messages: got %q before result for %q", toolMsg.Role, id)
			}
			if strings.TrimSpace(toolMsg.ToolCallID) == "" {
				return fmt.Errorf("openai-compatible request tool result after assistant tool_calls has empty tool_call_id, want %q", id)
			}
			if _, ok := seen[toolMsg.ToolCallID]; !ok {
				return fmt.Errorf("openai-compatible request tool result %q does not match preceding assistant tool_calls", toolMsg.ToolCallID)
			}
			delete(seen, toolMsg.ToolCallID)
			if toolMsg.ToolCallID != id {
				return fmt.Errorf("openai-compatible request tool result order mismatch: got %q, want %q", toolMsg.ToolCallID, id)
			}
		}
		i += len(want)
	}
	return nil
}

// Chat Completions represents one response as one assistant message. Canonical
// fragments stay separate in the Engine; only this wire adapter concatenates
// adjacent assistant content before the paired tool result boundary.
func mergeAdjacentAssistantMessages(messages []chatMessage) []chatMessage {
	out := make([]chatMessage, 0, len(messages))
	for _, msg := range messages {
		if len(out) > 0 && msg.Role == "assistant" && out[len(out)-1].Role == "assistant" {
			previous := &out[len(out)-1]
			previous.Content += msg.Content
			previous.ReasoningContent += msg.ReasoningContent
			previous.ToolCalls = append(previous.ToolCalls, msg.ToolCalls...)
		} else {
			out = append(out, msg)
		}
	}
	return out
}

func normalizeChatToolResults(messages []chatMessage) []chatMessage {
	out := make([]chatMessage, 0, len(messages))
	for i := 0; i < len(messages); i++ {
		msg := messages[i]
		out = append(out, msg)
		if msg.Role != "assistant" || len(msg.ToolCalls) == 0 {
			continue
		}
		needed := make([]string, 0, len(msg.ToolCalls))
		for _, call := range msg.ToolCalls {
			needed = append(needed, call.ID)
		}
		start := i + 1
		end := start
		for end < len(messages) && messages[end].Role == "tool" {
			end++
		}
		toolBatch := messages[start:end]
		if len(toolBatch) == 0 {
			continue
		}
		if reordered, ok := reorderToolBatch(needed, toolBatch); ok {
			out = append(out, reordered...)
		} else {
			out = append(out, toolBatch...)
		}
		i = end - 1
	}
	return out
}

func reorderToolBatch(ids []string, toolBatch []chatMessage) ([]chatMessage, bool) {
	if len(ids) != len(toolBatch) {
		return nil, false
	}
	byID := make(map[string]chatMessage, len(toolBatch))
	for _, toolMsg := range toolBatch {
		if toolMsg.ToolCallID == "" {
			return nil, false
		}
		if _, exists := byID[toolMsg.ToolCallID]; exists {
			return nil, false
		}
		byID[toolMsg.ToolCallID] = toolMsg
	}
	reordered := make([]chatMessage, 0, len(ids))
	for _, id := range ids {
		toolMsg, ok := byID[id]
		if !ok {
			return nil, false
		}
		reordered = append(reordered, toolMsg)
	}
	return reordered, true
}

func renderMessagesFromRawPlan(plan cache.RawPlan) ([]chatMessage, error) {
	var out []chatMessage
	for _, segment := range plan.Segments {
		if segment.Kind == cache.SegmentToolset {
			continue
		}
		if segment.FragmentType != cache.FragmentOpenAIMessage {
			return nil, fmt.Errorf("openai-compatible raw plan segment %q uses unsupported fragment type %q", segment.ID, segment.FragmentType)
		}
		var msg chatMessage
		if err := json.Unmarshal([]byte(segment.Raw), &msg); err != nil {
			return nil, fmt.Errorf("decode openai-compatible raw message segment %q: %w", segment.ID, err)
		}
		out = append(out, msg)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("openai-compatible raw plan has no message segments")
	}
	return out, nil
}

func renderTools(defs []tools.ToolDefinition) []chatTool {
	tools := make([]chatTool, 0, len(defs))
	for _, def := range defs {
		if def.Name == "" {
			continue
		}
		var tool chatTool
		tool.Type = "function"
		tool.Function.Name = def.Name
		tool.Function.Description = def.Description
		tool.Function.Parameters = def.InputSchema
		if tool.Function.Parameters == nil {
			tool.Function.Parameters = map[string]any{
				"type":                 "object",
				"properties":           map[string]any{},
				"required":             []string{},
				"additionalProperties": false,
			}
		}
		tools = append(tools, tool)
	}
	return tools
}

func hostedToolNames(defs []provider.HostedToolDefinition) string {
	names := make([]string, 0, len(defs))
	for _, def := range defs {
		names = append(names, def.Type+"/"+def.Name)
	}
	return strings.Join(names, ", ")
}

func renderToolsFromRawPlan(plan cache.RawPlan, expectedLocalTools int) ([]chatTool, error) {
	var out []chatTool
	for _, segment := range plan.Segments {
		if segment.Kind != cache.SegmentToolset {
			continue
		}
		if segment.FragmentType != cache.FragmentOpenAITool {
			return nil, fmt.Errorf("openai-compatible raw toolset segment %q uses unsupported fragment type %q", segment.ID, segment.FragmentType)
		}
		var tool chatTool
		if err := json.Unmarshal([]byte(segment.Raw), &tool); err != nil {
			return nil, fmt.Errorf("decode openai-compatible raw tool segment %q: %w", segment.ID, err)
		}
		out = append(out, tool)
	}
	if expectedLocalTools > 0 && len(out) != expectedLocalTools {
		return nil, fmt.Errorf("openai-compatible raw plan has %d toolset segments for %d requested local tools", len(out), expectedLocalTools)
	}
	return out, nil
}

func looksLikeContextOverflow(body []byte) bool {
	text := strings.ToLower(string(body))
	return strings.Contains(text, "context") && (strings.Contains(text, "length") || strings.Contains(text, "window") || strings.Contains(text, "token")) ||
		strings.Contains(text, "input") && strings.Contains(text, "too large")
}

func normalizeUsage(payload usagePayload, model catalog.Model) provider.Usage {
	details := payload.PromptTokensDetails
	var cacheRead int64
	if details.CachedTokens != nil {
		cacheRead = *details.CachedTokens
	}
	if details.CacheReadTokens != nil {
		cacheRead += *details.CacheReadTokens
	}
	cacheWrite := payload.PromptTokensDetails.CacheWriteTokens
	reasoning := payload.ReasoningTokens + payload.CompletionTokensDetails.ReasoningTokens
	input := payload.PromptTokens
	if cacheRead >= 0 && cacheWrite >= 0 && cacheRead <= input && cacheWrite <= input-cacheRead {
		input -= cacheRead + cacheWrite
	}
	usage := provider.Usage{
		InputTokensReported: payload.inputReported, InputTokenScope: "request_input",
		InputTokens:             input,
		OutputTokens:            payload.CompletionTokens,
		OutputIncludesReasoning: true,
		TotalTokensReported:     payload.totalReported,
		ReasoningTokens:         reasoning,
		CacheReadTokensReported: details.CachedTokens != nil || details.CacheReadTokens != nil, OutputTokensReported: payload.outputReported,
		CacheReadTokens:   cacheRead,
		CacheWriteTokens:  cacheWrite,
		TotalTokens:       payload.TotalTokens,
		Source:            provider.UsageNative,
		WindowInputTokens: payload.PromptTokens,
	}.Normalized()
	if model.ID != "" {
		usage.CostUSD = catalog.CostForUsage(model, usage)
	}
	return usage
}
