package adapters

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/floegence/floret/v7/internal/provider"
	"github.com/floegence/floret/v7/internal/provider/cache"
	"github.com/floegence/floret/v7/internal/provider/catalog"
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/toolrender"
	"github.com/floegence/floret/v7/tools"
)

const (
	googleInteractionsStateKind  = "google-interactions-v1"
	googleInteractionsStateLimit = 8 << 20
)

type GoogleInteractionsProvider struct {
	StateIdentity     string
	MaxRequestBytes   int64
	ResolveAttachment func(context.Context, session.MessageAttachment) (GoogleInteractionAttachment, error)
	Endpoint          string
	APIKey            string
	Model             string
	CostModel         catalog.Model
	HTTPClient        *http.Client
}

type GoogleInteractionAttachment struct {
	Kind     string
	MIMEType string
	Data     []byte
	URI      string
	Text     string
}

type googleInteractionsRequest struct {
	Model             string                    `json:"model"`
	Input             []json.RawMessage         `json:"input"`
	SystemInstruction string                    `json:"system_instruction,omitempty"`
	GenerationConfig  *googleGenerationConfig   `json:"generation_config,omitempty"`
	CacheControl      googleRequestCacheControl `json:"cache_control"`
	Tools             []googleFunctionTool      `json:"tools,omitempty"`
	Store             bool                      `json:"store"`
	Stream            bool                      `json:"stream"`
}

type googleRequestCacheControl struct {
	Mode string `json:"mode"`
}

type googleGenerationConfig struct {
	ToolChoice                  string `json:"tool_choice,omitempty"`
	MaxOutputTokens             *int64 `json:"max_output_tokens,omitempty"`
	ThinkingLevel               string `json:"thinking_level,omitempty"`
	StreamFunctionCallArguments *bool  `json:"stream_function_call_arguments,omitempty"`
}

type googleFunctionTool struct {
	Type        string         `json:"type"`
	Name        string         `json:"name"`
	Description string         `json:"description,omitempty"`
	Parameters  map[string]any `json:"parameters"`
}

type googleHistoryMessage struct {
	Role                  string                      `json:"role"`
	Text                  string                      `json:"text,omitempty"`
	Reasoning             string                      `json:"reasoning,omitempty"`
	ToolCallID            string                      `json:"tool_call_id,omitempty"`
	ToolName              string                      `json:"tool_name,omitempty"`
	ToolArgs              string                      `json:"tool_args,omitempty"`
	Attachments           []session.MessageAttachment `json:"attachments,omitempty"`
	ToolResultAttachments []session.MessageAttachment `json:"tool_result_attachments,omitempty"`
}

type googleHistoryRecord struct {
	Prefix  string            `json:"prefix"`
	Visible string            `json:"visible"`
	Output  []json.RawMessage `json:"output"`
}

type googleNativeHistory struct {
	System   string
	Messages []session.Message
	Steps    []json.RawMessage
	Records  []googleHistoryRecord
}

type googleVisibleCall struct {
	ID        string         `json:"id"`
	Name      string         `json:"name"`
	Arguments map[string]any `json:"arguments"`
}

type googleVisibleOutput struct {
	Text  string              `json:"text,omitempty"`
	Calls []googleVisibleCall `json:"calls,omitempty"`
}

type googlePrepared struct {
	mu            sync.Mutex
	used          bool
	adapter       GoogleInteractionsProvider
	body          []byte
	req           provider.Request
	estimate      provider.TokenEstimate
	history       googleNativeHistory
	stateAllowed  bool
	stateIdentity string
	attempt       string
}

func (p GoogleInteractionsProvider) Stream(ctx context.Context, req provider.Request) (<-chan provider.StreamEvent, error) {
	prepared, err := p.PrepareRequest(ctx, req)
	if err != nil {
		return nil, err
	}
	return prepared.Stream(ctx)
}

func (p GoogleInteractionsProvider) PrepareRequest(ctx context.Context, req provider.Request) (provider.PreparedRequest, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(p.Endpoint) == "" || strings.TrimSpace(p.APIKey) == "" || strings.TrimSpace(p.Model) == "" {
		return nil, errors.New("Google Interactions endpoint, API key, and model are required")
	}
	if p.MaxRequestBytes < 0 {
		return nil, errors.New("negative Google Interactions request byte limit")
	}
	if req.MaxOutputTokens < 0 {
		return nil, errors.New("negative Google Interactions output token limit")
	}
	if err := validateGoogleHostedTools(req.HostedTools); err != nil {
		if req.Compaction {
			return nil, provider.ErrCompactionHostedToolsConflict
		}
		return nil, err
	}
	if err := provider.ValidateState(req.PreviousState); err != nil {
		return nil, err
	}
	history, tools, err := p.googleHistoryFromRequest(req)
	if err != nil {
		return nil, err
	}
	identity := googleInteractionsHash(struct {
		Endpoint, Model, StateIdentity, APIKey string
	}{p.Endpoint, p.Model, p.StateIdentity, p.APIKey})
	stateAllowed := !req.DisableProviderState && req.EphemeralUser == nil
	if !stateAllowed {
		req.PreviousState = nil
	}
	if req.PreviousState != nil {
		history.Records, err = decodeGoogleHistory(req.PreviousState, identity)
		if err != nil {
			return nil, err
		}
	}
	if req.EphemeralUser != nil {
		history.Records = nil
	}
	if req.Compaction && len(req.CompactionFragmented) > 0 {
		original := history
		n := len(req.CompactionConsumed)
		original.Messages = append(req.CompactionConsumed[:n:n], req.CompactionFragmented...)
		if _, _, err := p.renderGoogleInput(ctx, original, provider.Request{Compaction: true}); err != nil {
			return nil, err
		}
		// Fragment messages contain their own source labels and checkpoint.
		history.Records = nil
		req.CompactionConsumed = nil
	}
	steps, records, err := p.renderGoogleInput(ctx, history, req)
	if err != nil {
		return nil, err
	}
	history.Steps = steps
	history.Records = records
	body := googleInteractionsRequest{
		Model: p.Model, Input: steps, SystemInstruction: history.System,
		CacheControl: googleRequestCacheControl{Mode: "off"}, Tools: tools, Store: false, Stream: true,
	}
	body.GenerationConfig = &googleGenerationConfig{}
	if req.Compaction {
		stateAllowed = false
	}
	if req.MaxOutputTokens > 0 {
		body.GenerationConfig.MaxOutputTokens = &req.MaxOutputTokens
	}
	streamArguments := true
	body.GenerationConfig.StreamFunctionCallArguments = &streamArguments
	if err := p.applyGoogleReasoning(body.GenerationConfig, req); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	raw, err = toolrender.OrderSchemas("google_interactions", raw)
	if err != nil {
		return nil, err
	}
	if p.MaxRequestBytes > 0 && int64(len(raw)) > p.MaxRequestBytes {
		return nil, &googleInteractionsRequestByteLimitError{actual: int64(len(raw)), limit: p.MaxRequestBytes}
	}
	estimate, err := provider.GenericRequestEstimate(req)
	if err != nil {
		return nil, err
	}
	estimate.Confidence = provider.EstimateApproximate
	estimate.Coverage = provider.TokenEstimateCoverageComplete
	return &googlePrepared{
		adapter: p, body: raw, req: req, estimate: estimate, history: history,
		stateAllowed: stateAllowed, stateIdentity: identity, attempt: req.AttemptID,
	}, nil
}

func (p GoogleInteractionsProvider) googleHistoryFromRequest(req provider.Request) (googleNativeHistory, []googleFunctionTool, error) {
	messages := req.Messages
	definitions := req.Tools
	if len(req.RawPlan.Segments) > 0 {
		var err error
		messages, definitions, err = googleMessagesFromRawPlan(req.RawPlan)
		if err != nil {
			return googleNativeHistory{}, nil, err
		}
		if len(messages) != len(req.Messages) {
			return googleNativeHistory{}, nil, errors.New("Google Interactions raw messages do not match canonical history count")
		}
		if len(definitions) != len(req.Tools) {
			return googleNativeHistory{}, nil, errors.New("Google Interactions raw tools do not match current tool surface")
		}
	}
	toolList := make([]googleFunctionTool, len(definitions))
	seenTools := make(map[string]struct{}, len(definitions))
	for i, definition := range definitions {
		if strings.TrimSpace(definition.Name) == "" || definition.InputSchema == nil {
			return googleNativeHistory{}, nil, fmt.Errorf("Google Interactions tool %d requires a name and input schema", i)
		}
		if _, exists := seenTools[definition.Name]; exists {
			return googleNativeHistory{}, nil, fmt.Errorf("duplicate Google Interactions tool %q", definition.Name)
		}
		seenTools[definition.Name] = struct{}{}
		toolList[i] = googleFunctionTool{Type: "function", Name: definition.Name, Description: definition.Description, Parameters: definition.InputSchema}
	}
	systemEnd := 0
	for systemEnd < len(messages) && messages[systemEnd].Role == session.System {
		systemEnd++
	}
	for i := systemEnd; i < len(messages); i++ {
		if messages[i].Role == session.System {
			return googleNativeHistory{}, nil, errors.New("Google Interactions system messages must be a prefix")
		}
	}
	var systemParts []string
	for i := 0; i < systemEnd; i++ {
		if len(messages[i].Attachments) > 0 || strings.TrimSpace(messages[i].Content) == "" {
			return googleNativeHistory{}, nil, errors.New("Google Interactions system instruction must contain text only")
		}
		systemParts = append(systemParts, messages[i].Content)
	}
	return googleNativeHistory{System: strings.Join(systemParts, "\n\n"), Messages: messages}, toolList, nil
}

func (p GoogleInteractionsProvider) renderGoogleInput(ctx context.Context, history googleNativeHistory, req provider.Request) ([]json.RawMessage, []googleHistoryRecord, error) {
	messages := history.Messages
	messages, err := provider.MessagesWithEphemeralUser(messages, req.EphemeralUser)
	if err != nil {
		return nil, nil, err
	}
	// Match signed steps against the original prefix, then replace the
	// consumed steps with just the checkpoint for this batch.
	var checkpoint []json.RawMessage
	skip := len(req.CompactionConsumed)
	if skip > 0 {
		for len(messages) > 0 && messages[0].Role == session.System {
			messages = messages[1:]
		}
		if len(messages) < 3 {
			return nil, nil, errors.New("invalid Google summary boundary")
		}
		checkpoint, err = p.renderGoogleMessage(ctx, messages[0])
		if err != nil {
			return nil, nil, err
		}
		messages = append(req.CompactionConsumed[:skip:skip], messages[1:]...)
	}
	var input []json.RawMessage
	start := 0
	retained := make([]googleHistoryRecord, 0, len(history.Records))
	for index := 0; index < len(messages); {
		if index == skip {
			start = len(input)
		}
		message := messages[index]
		if message.Role == session.System {
			index++
			continue
		}
		end := index + 1
		if message.Role == session.Assistant {
			for end < len(messages) && messages[end].Role == session.Assistant {
				end++
			}
		}
		if index < skip && end > skip {
			return nil, nil, errors.New("Google summary cuts a native output")
		}
		group := messages[index:end]
		if message.Role == session.Assistant {
			visible, err := googleCanonicalVisible(group)
			if err != nil {
				return nil, nil, err
			}
			prefix := googleHistoryPrefix(history.System, input)
			visibleHash := googleInteractionsHash(visible)
			if recordIndex := matchingGoogleRecord(history.Records, prefix, visibleHash); recordIndex >= 0 {
				record := history.Records[recordIndex]
				input = append(input, cloneRawMessages(record.Output)...)
				retained = append(retained, record)
			} else {
				if req.Compaction {
					for _, record := range history.Records {
						if record.Prefix == prefix {
							return nil, nil, errors.New("Google summary differs from native output")
						}
					}
				}
				steps, err := renderGoogleCanonicalAssistant(group)
				if err != nil {
					return nil, nil, err
				}
				input = append(input, steps...)
			}
		} else {
			step, err := p.renderGoogleMessage(ctx, message)
			if err != nil {
				return nil, nil, err
			}
			input = append(input, step...)
		}
		index = end
	}
	if skip > 0 {
		input = append(checkpoint, input[start:]...)
	}
	return input, retained, nil
}

func (p GoogleInteractionsProvider) renderGoogleMessage(ctx context.Context, message session.Message) ([]json.RawMessage, error) {
	switch message.Role {
	case session.User:
		content, err := p.renderGoogleContents(ctx, message.Content, message.Attachments)
		if err != nil {
			return nil, err
		}
		if len(content) == 0 {
			return nil, errors.New("Google Interactions user input has no content")
		}
		return googleMarshalSteps(googleUserInputStep{Type: "user_input", Content: content})
	case session.Tool:
		if strings.TrimSpace(message.ToolCallID) == "" || strings.TrimSpace(message.ToolName) == "" {
			return nil, errors.New("Google Interactions function result requires call ID and name")
		}
		content, err := p.renderGoogleContents(ctx, message.Content, message.Attachments)
		if err != nil {
			return nil, err
		}
		var result any = message.Content
		if len(content) > 0 {
			result = content
		}
		return googleMarshalSteps(googleFunctionResultStep{Type: "function_result", CallID: message.ToolCallID, Name: message.ToolName, Result: result})
	default:
		return nil, fmt.Errorf("unsupported Google Interactions message role %q", message.Role)
	}
}

func (p GoogleInteractionsProvider) renderGoogleContents(ctx context.Context, text string, attachments []session.MessageAttachment) ([]googleInteractionContent, error) {
	var content []googleInteractionContent
	if text != "" {
		content = append(content, googleInteractionContent{Type: "text", Text: text})
	}
	for _, attachment := range attachments {
		if p.ResolveAttachment == nil {
			return nil, errors.New("Google Interactions attachment requires an authorized resolver")
		}
		resolved, err := p.ResolveAttachment(ctx, attachment)
		if err != nil {
			return nil, err
		}
		block, err := googleAttachmentContent(resolved)
		if err != nil {
			return nil, err
		}
		content = append(content, block)
	}
	return content, nil
}

func googleAttachmentContent(attachment GoogleInteractionAttachment) (googleInteractionContent, error) {
	count := 0
	for _, present := range []bool{len(attachment.Data) > 0, attachment.URI != "", attachment.Text != ""} {
		if present {
			count++
		}
	}
	if count != 1 {
		return googleInteractionContent{}, errors.New("Google Interactions attachment requires exactly one content source")
	}
	switch attachment.Kind {
	case "text":
		if attachment.Text == "" || !utf8.ValidString(attachment.Text) {
			return googleInteractionContent{}, errors.New("Google Interactions text attachment requires UTF-8 text")
		}
		return googleInteractionContent{Type: "text", Text: attachment.Text}, nil
	case "image", "document":
		if attachment.MIMEType == "" {
			return googleInteractionContent{}, errors.New("Google Interactions media attachment requires MIME type")
		}
		if attachment.Kind == "image" {
			switch attachment.MIMEType {
			case "image/jpeg", "image/png", "image/gif", "image/webp", "image/heic", "image/heif", "image/bmp", "image/tiff":
			default:
				return googleInteractionContent{}, errors.New("unsupported Google Interactions image MIME type")
			}
		} else if !supportedGoogleDocumentMIMEType(attachment.MIMEType) {
			if !googleTextAttachmentMIMEType(attachment.MIMEType) || attachment.URI != "" || !utf8.Valid(attachment.Data) {
				return googleInteractionContent{}, errors.New("unsupported Google Interactions document MIME type")
			}
			return googleInteractionContent{Type: "text", Text: string(attachment.Data)}, nil
		}
		block := googleInteractionContent{Type: attachment.Kind, MIMEType: attachment.MIMEType}
		if len(attachment.Data) > 0 {
			block.Data = base64.StdEncoding.EncodeToString(attachment.Data)
		} else {
			u, err := url.Parse(attachment.URI)
			if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
				return googleInteractionContent{}, errors.New("invalid authorized Google Interactions media URI")
			}
			block.URI = attachment.URI
		}
		return block, nil
	default:
		return googleInteractionContent{}, errors.New("unsupported Google Interactions attachment kind")
	}
}

func supportedGoogleDocumentMIMEType(mimeType string) bool {
	switch mimeType {
	case "application/pdf",
		"text/csv",
		"application/vnd.openxmlformats-officedocument.presentationml.presentation",
		"application/vnd.ms-powerpoint",
		"application/vnd.oasis.opendocument.presentation",
		"application/vnd.openxmlformats-officedocument.wordprocessingml.document",
		"application/msword",
		"application/vnd.openxmlformats-officedocument.wordprocessingml.template",
		"application/vnd.oasis.opendocument.text",
		"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
		"application/vnd.ms-excel",
		"application/vnd.oasis.opendocument.spreadsheet":
		return true
	default:
		return false
	}
}

func googleTextAttachmentMIMEType(mimeType string) bool {
	if strings.HasPrefix(mimeType, "text/") {
		return true
	}
	switch mimeType {
	case "application/json", "application/xml", "application/yaml", "application/x-yaml", "application/toml", "application/markdown":
		return true
	default:
		return false
	}
}

type googleInteractionContent struct {
	Type     string `json:"type"`
	Text     string `json:"text,omitempty"`
	Data     string `json:"data,omitempty"`
	MIMEType string `json:"mime_type,omitempty"`
	URI      string `json:"uri,omitempty"`
}

type googleUserInputStep struct {
	Type    string                     `json:"type"`
	Content []googleInteractionContent `json:"content"`
}

type googleFunctionCallStep struct {
	Type      string         `json:"type"`
	ID        string         `json:"id"`
	Name      string         `json:"name"`
	Arguments map[string]any `json:"arguments"`
}

type googleFunctionResultStep struct {
	Type   string `json:"type"`
	CallID string `json:"call_id"`
	Name   string `json:"name,omitempty"`
	Result any    `json:"result"`
}

type googleModelOutputStep struct {
	Type    string                     `json:"type"`
	Content []googleInteractionContent `json:"content"`
	Error   json.RawMessage            `json:"error,omitempty"`
}

func hasGoogleProviderError(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	return len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null"))
}

type googleThoughtStep struct {
	Type      string                     `json:"type"`
	Signature string                     `json:"signature,omitempty"`
	Summary   []googleInteractionContent `json:"summary,omitempty"`
}

type googleToolCallWire struct {
	ID        string
	Name      string
	Arguments json.RawMessage
}

func renderGoogleCanonicalAssistant(messages []session.Message) ([]json.RawMessage, error) {
	var steps []json.RawMessage
	for _, message := range messages {
		if message.Reasoning != "" {
			return nil, errors.New("Google Interactions native thought history is unavailable")
		}
		if message.Content != "" && message.ToolCallID == "" {
			step, err := json.Marshal(googleModelOutputStep{Type: "model_output", Content: []googleInteractionContent{{Type: "text", Text: message.Content}}})
			if err != nil {
				return nil, err
			}
			steps = append(steps, step)
		}
		if message.ToolCallID == "" && message.ToolName == "" && message.ToolArgs == "" {
			continue
		}
		if strings.TrimSpace(message.ToolCallID) == "" || strings.TrimSpace(message.ToolName) == "" {
			return nil, errors.New("Google Interactions assistant function call requires ID and name")
		}
		var arguments map[string]any
		decoder := json.NewDecoder(strings.NewReader(message.ToolArgs))
		decoder.UseNumber()
		if err := decoder.Decode(&arguments); err != nil || arguments == nil || decoder.Decode(new(any)) != io.EOF {
			return nil, errors.New("Google Interactions assistant function call arguments must be a JSON object")
		}
		step, err := json.Marshal(googleFunctionCallStep{Type: "function_call", ID: message.ToolCallID, Name: message.ToolName, Arguments: arguments})
		if err != nil {
			return nil, err
		}
		steps = append(steps, step)
	}
	if len(steps) == 0 {
		return nil, errors.New("Google Interactions assistant message has no replayable text or function call")
	}
	return steps, nil
}

func googleCanonicalVisible(messages []session.Message) (googleVisibleOutput, error) {
	var visible googleVisibleOutput
	for _, message := range messages {
		if message.ToolCallID == "" {
			visible.Text += message.Content
		}
		if message.ToolCallID == "" && message.ToolName == "" && message.ToolArgs == "" {
			continue
		}
		if strings.TrimSpace(message.ToolCallID) == "" || strings.TrimSpace(message.ToolName) == "" {
			return googleVisibleOutput{}, errors.New("Google Interactions assistant function call requires ID and name")
		}
		var arguments map[string]any
		decoder := json.NewDecoder(strings.NewReader(message.ToolArgs))
		decoder.UseNumber()
		if err := decoder.Decode(&arguments); err != nil || arguments == nil || decoder.Decode(new(any)) != io.EOF {
			return googleVisibleOutput{}, errors.New("Google Interactions assistant function call arguments must be a JSON object")
		}
		visible.Calls = append(visible.Calls, googleVisibleCall{ID: message.ToolCallID, Name: message.ToolName, Arguments: arguments})
	}
	return visible, nil
}

func googleMessagesFromRawPlan(plan cache.RawPlan) ([]session.Message, []tools.ToolDefinition, error) {
	var messages []session.Message
	var definitions []tools.ToolDefinition
	for _, segment := range plan.Segments {
		switch segment.Kind {
		case cache.SegmentSystem, cache.SegmentUserMessage, cache.SegmentAssistant, cache.SegmentToolCall, cache.SegmentToolResult, cache.SegmentCompaction:
			if segment.FragmentType != cache.FragmentGoogleMessage {
				return nil, nil, fmt.Errorf("Google Interactions raw message segment %q uses unsupported fragment type %q", segment.ID, segment.FragmentType)
			}
			var message googleHistoryMessage
			if err := json.Unmarshal([]byte(segment.Raw), &message); err != nil {
				return nil, nil, fmt.Errorf("decode Google Interactions raw message segment %q: %w", segment.ID, err)
			}
			messages = append(messages, message.toSession())
		case cache.SegmentToolset:
			if segment.FragmentType != cache.FragmentGoogleTool {
				return nil, nil, fmt.Errorf("Google Interactions raw tool segment %q uses unsupported fragment type %q", segment.ID, segment.FragmentType)
			}
			var tool googleFunctionTool
			if err := json.Unmarshal([]byte(segment.Raw), &tool); err != nil || tool.Type != "function" || tool.Name == "" || tool.Parameters == nil {
				return nil, nil, fmt.Errorf("invalid Google Interactions raw tool segment %q", segment.ID)
			}
			definitions = append(definitions, tools.ToolDefinition{Name: tool.Name, Description: tool.Description, InputSchema: tool.Parameters})
		default:
			return nil, nil, fmt.Errorf("unsupported Google Interactions raw plan segment kind %q", segment.Kind)
		}
	}
	return messages, definitions, nil
}

func (m googleHistoryMessage) toSession() session.Message {
	message := session.Message{Role: session.Role(m.Role), Content: m.Text, Reasoning: m.Reasoning, ToolCallID: m.ToolCallID, ToolName: m.ToolName, ToolArgs: m.ToolArgs, Attachments: session.CloneMessageAttachments(m.Attachments)}
	if len(m.ToolResultAttachments) > 0 {
		message.ToolResult = &session.ToolResultView{Attachments: session.CloneMessageAttachments(m.ToolResultAttachments)}
		message.Attachments = append(message.Attachments, session.CloneMessageAttachments(m.ToolResultAttachments)...)
	}
	return message
}

func validateGoogleHostedTools(definitions []provider.HostedToolDefinition) error {
	if len(definitions) == 0 {
		return nil
	}
	return errors.New("Google Interactions does not dispatch provider-hosted tools through the local tool runtime")
}

func (p GoogleInteractionsProvider) NormalizeCachePolicy(policy cache.CachePolicy) (cache.CachePolicy, error) {
	policy.Enabled = false
	policy.Retention = cache.RetentionNone
	policy.PreferContinuation = false
	return policy, nil
}

func (GoogleInteractionsProvider) DefaultCacheRetention() cache.Retention { return cache.RetentionNone }

func (p GoogleInteractionsProvider) PayloadHash(req provider.Request) (string, error) {
	prepared, err := p.PrepareRequest(context.Background(), req)
	if err != nil {
		return "", err
	}
	defer prepared.Close()
	return prepared.PayloadFingerprint(), nil
}

func (p GoogleInteractionsProvider) EstimateTokens(ctx context.Context, req provider.Request) (provider.TokenEstimate, error) {
	prepared, err := p.PrepareRequest(ctx, req)
	if err != nil {
		return provider.TokenEstimate{}, err
	}
	defer prepared.Close()
	return prepared.TokenEstimate(), nil
}

func (p GoogleInteractionsProvider) MessageRaw(_ cache.SegmentKind, message session.Message) (string, string, error) {
	value := googleHistoryMessage{
		Role: string(message.Role), Text: message.Content, Reasoning: message.Reasoning,
		ToolCallID: message.ToolCallID, ToolName: message.ToolName, ToolArgs: message.ToolArgs,
		Attachments: session.CloneMessageAttachments(message.Attachments),
	}
	if message.ToolResult != nil {
		value.ToolResultAttachments = session.CloneMessageAttachments(message.ToolResult.Attachments)
	}
	raw, err := cache.CanonicalJSON(value)
	return raw, cache.FragmentGoogleMessage, err
}

func (p GoogleInteractionsProvider) ToolRaw(def cache.ToolDefinition) (string, string, error) {
	tool := googleFunctionTool{Type: "function", Name: def.Name, Description: def.Description, Parameters: def.InputSchema}
	raw, err := cache.CanonicalJSON(tool)
	if err != nil {
		return "", "", err
	}
	ordered, err := toolrender.OrderTool("google_interactions", []byte(raw))
	return string(ordered), cache.FragmentGoogleTool, err
}

func (p *googlePrepared) Stream(ctx context.Context) (<-chan provider.StreamEvent, error) {
	p.mu.Lock()
	used := p.used
	p.used = true
	p.mu.Unlock()
	if used {
		return nil, errors.New("prepared Google Interactions request already used or closed")
	}
	return p.adapter.streamGoogleInteractions(ctx, p)
}

func (p *googlePrepared) TokenEstimate() provider.TokenEstimate { return p.estimate }
func (p *googlePrepared) PayloadFingerprint() string {
	return fmt.Sprintf("sha256:%x", sha256.Sum256(p.body))
}
func (p *googlePrepared) Close() error                 { p.mu.Lock(); p.used = true; p.mu.Unlock(); return nil }
func (p *googlePrepared) EnforceInputTokenLimit() bool { return false }

func (p *googlePrepared) PrepareRetry(ctx context.Context, next provider.Request) (provider.PreparedRequest, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return p.clone(p.body, next.AttemptID), nil
}

func (p *googlePrepared) WithMaxOutputTokens(ctx context.Context, limit int64) (provider.PreparedRequest, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if limit <= 0 {
		return nil, errors.New("Google Interactions output limit must be positive")
	}
	p.mu.Lock()
	used := p.used
	p.mu.Unlock()
	if used {
		return nil, errors.New("prepared Google Interactions request already used or closed")
	}
	var body map[string]json.RawMessage
	if err := json.Unmarshal(p.body, &body); err != nil {
		return nil, err
	}
	var generation googleGenerationConfig
	if raw := body["generation_config"]; len(raw) > 0 {
		if err := json.Unmarshal(raw, &generation); err != nil {
			return nil, err
		}
	}
	generation.MaxOutputTokens = &limit
	body["generation_config"], _ = json.Marshal(generation)
	raw, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	raw, err = toolrender.OrderSchemas("google_interactions", raw)
	if err != nil {
		return nil, err
	}
	if p.adapter.MaxRequestBytes > 0 && int64(len(raw)) > p.adapter.MaxRequestBytes {
		return nil, &googleInteractionsRequestByteLimitError{actual: int64(len(raw)), limit: p.adapter.MaxRequestBytes}
	}
	return p.clone(raw, p.attempt), nil
}

func (p *googlePrepared) clone(body []byte, attempt string) *googlePrepared {
	return &googlePrepared{
		adapter: p.adapter, body: bytes.Clone(body), req: p.req, estimate: p.estimate,
		history: p.history, stateAllowed: p.stateAllowed, stateIdentity: p.stateIdentity, attempt: attempt,
	}
}

type googleInteractionsRequestByteLimitError struct{ actual, limit int64 }

func (e *googleInteractionsRequestByteLimitError) Error() string {
	return fmt.Sprintf("Google Interactions request byte limit exceeded: actual_bytes=%d limit_bytes=%d", e.actual, e.limit)
}
func (e *googleInteractionsRequestByteLimitError) RequestByteLimit() (int64, int64) {
	return e.actual, e.limit
}
func (e *googleInteractionsRequestByteLimitError) Unwrap() error { return provider.ErrContextOverflow }

func (p GoogleInteractionsProvider) applyGoogleReasoning(out *googleGenerationConfig, req provider.Request) error {
	if out == nil {
		return nil
	}
	selection := provider.NormalizeReasoningSelection(req.Reasoning)
	if selection.IsZero() {
		return nil
	}
	capability := p.CostModel.Reasoning
	if capability.Kind == provider.ReasoningKindBudget || capability.Kind == provider.ReasoningKindToggleBudget {
		capability.Kind = provider.ReasoningKindAlwaysOn
		capability.Budget = provider.ReasoningBudget{}
		capability.DisableSupported = false
		capability.SupportedLevels = nil
	}
	if capability.Kind == provider.ReasoningKindAlwaysOn && selection.Level == provider.ReasoningLevelOn {
		return nil
	}
	if err := capability.ValidateSelection(selection); err != nil {
		return err
	}
	if selection.BudgetTokens > 0 || selection.Level == provider.ReasoningLevelOff || selection.Level == provider.ReasoningLevelOn || selection.Level == provider.ReasoningLevelDefault {
		return nil
	}
	if capability.WireShape != "" && capability.WireShape != "google_interactions_thinking_level" && capability.WireShape != "google_interactions_default" {
		return fmt.Errorf("unsupported Google Interactions reasoning wire shape %q", capability.WireShape)
	}
	switch selection.Level {
	case provider.ReasoningLevelMinimal, provider.ReasoningLevelLow, provider.ReasoningLevelMedium, provider.ReasoningLevelHigh, provider.ReasoningLevelXHigh:
		out.ThinkingLevel = string(selection.Level)
	case provider.ReasoningLevelMax, provider.ReasoningLevelUltra, provider.ReasoningLevelPersistent:
		return fmt.Errorf("Google Interactions does not support reasoning level %q", selection.Level)
	default:
		return fmt.Errorf("unsupported Google Interactions reasoning level %q", selection.Level)
	}
	return nil
}

func googleInteractionsHash(value any) string {
	raw, _ := json.Marshal(value)
	var normalized any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if decoder.Decode(&normalized) == nil {
		raw, _ = json.Marshal(normalized)
	}
	return fmt.Sprintf("%x", sha256.Sum256(raw))
}

func googleHistoryPrefix(system string, steps []json.RawMessage) string {
	return googleInteractionsHash(struct {
		System string            `json:"system"`
		Steps  []json.RawMessage `json:"steps"`
	}{system, steps})
}

func matchingGoogleRecord(records []googleHistoryRecord, prefix, visible string) int {
	for index, record := range records {
		if record.Prefix == prefix && record.Visible == visible {
			return index
		}
	}
	return -1
}

func decodeGoogleHistory(state *provider.State, identity string) ([]googleHistoryRecord, error) {
	if state == nil {
		return nil, nil
	}
	if state.Kind != googleInteractionsStateKind || state.ID != identity || len(state.Attributes) != 1 || state.ReusePolicy != provider.StateReuseCanonicalHistory {
		return nil, errors.New("incompatible Google Interactions native history")
	}
	if err := provider.ValidateState(state); err != nil {
		return nil, err
	}
	raw, ok := state.Attributes["native_steps"]
	if !ok || len(raw) == 0 || len(raw) > googleInteractionsStateLimit {
		return nil, errors.New("invalid Google Interactions native history size")
	}
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.DisallowUnknownFields()
	var records []googleHistoryRecord
	if decoder.Decode(&records) != nil || records == nil || decoder.Decode(new(any)) != io.EOF {
		return nil, errors.New("invalid Google Interactions native history records")
	}
	seen := map[string]struct{}{}
	for _, record := range records {
		if !validGoogleHash(record.Prefix) || !validGoogleHash(record.Visible) || len(record.Output) == 0 {
			return nil, errors.New("invalid Google Interactions native history boundary")
		}
		key := record.Prefix + ":" + record.Visible
		if _, ok := seen[key]; ok {
			return nil, errors.New("duplicate Google Interactions native history boundary")
		}
		seen[key] = struct{}{}
		visible, err := googleNativeVisible(record.Output)
		if err != nil || googleInteractionsHash(visible) != record.Visible {
			return nil, errors.New("Google Interactions native history differs from canonical output")
		}
	}
	return records, nil
}

func validGoogleHash(value string) bool {
	if len(value) != 64 {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}

func googleNativeVisible(output []json.RawMessage) (googleVisibleOutput, error) {
	var visible googleVisibleOutput
	for _, raw := range output {
		var head struct {
			Type string `json:"type"`
		}
		if err := json.Unmarshal(raw, &head); err != nil {
			return googleVisibleOutput{}, err
		}
		switch head.Type {
		case "model_output":
			var step googleModelOutputStep
			if err := json.Unmarshal(raw, &step); err != nil {
				return googleVisibleOutput{}, err
			}
			if hasGoogleProviderError(step.Error) {
				return googleVisibleOutput{}, errors.New("Google Interactions model output step reported an error")
			}
			for _, content := range step.Content {
				if content.Type != "text" {
					return googleVisibleOutput{}, fmt.Errorf("unsupported Google Interactions output content %q", content.Type)
				}
				visible.Text += content.Text
			}
		case "thought":
			continue
		case "function_call":
			var call googleFunctionCallStep
			if err := decodeGoogleJSON(raw, &call); err != nil {
				return googleVisibleOutput{}, err
			}
			if call.ID == "" || call.Name == "" || call.Arguments == nil {
				return googleVisibleOutput{}, errors.New("Google Interactions function call is incomplete")
			}
			visible.Calls = append(visible.Calls, googleVisibleCall{ID: call.ID, Name: call.Name, Arguments: call.Arguments})
		default:
			return googleVisibleOutput{}, fmt.Errorf("unsupported Google Interactions response step %q", head.Type)
		}
	}
	return visible, nil
}

func commitGoogleHistory(history googleNativeHistory, identity string, output []json.RawMessage) (*provider.State, error) {
	visible, err := googleNativeVisible(output)
	if err != nil {
		return nil, err
	}
	if len(output) == 0 {
		return nil, nil
	}
	record := googleHistoryRecord{Prefix: googleHistoryPrefix(history.System, history.Steps), Visible: googleInteractionsHash(visible), Output: cloneRawMessages(output)}
	records := append(append([]googleHistoryRecord(nil), history.Records...), record)
	raw, err := json.Marshal(records)
	if err != nil {
		return nil, err
	}
	if len(raw) > googleInteractionsStateLimit {
		return nil, fmt.Errorf("Google Interactions native history exceeds %d bytes", googleInteractionsStateLimit)
	}
	state := &provider.State{Kind: googleInteractionsStateKind, ID: identity, ReusePolicy: provider.StateReuseCanonicalHistory, Attributes: map[string]string{"native_steps": string(raw)}}
	return state, provider.ValidateState(state)
}

func googleMarshalSteps(values ...any) ([]json.RawMessage, error) {
	steps := make([]json.RawMessage, 0, len(values))
	for _, value := range values {
		raw, err := json.Marshal(value)
		if err != nil {
			return nil, err
		}
		steps = append(steps, raw)
	}
	return steps, nil
}

func cloneRawMessages(values []json.RawMessage) []json.RawMessage {
	cloned := make([]json.RawMessage, len(values))
	for index, value := range values {
		cloned[index] = bytes.Clone(value)
	}
	return cloned
}
