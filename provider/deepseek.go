package provider

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/floegence/floret/v7/tools"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/floegence/floret/v7/config"
	"github.com/floegence/floret/v7/internal/citation"
	"github.com/floegence/floret/v7/internal/configbridge"
	internalprovider "github.com/floegence/floret/v7/internal/provider"
	"github.com/floegence/floret/v7/internal/provider/catalog"
	"github.com/floegence/floret/v7/internal/toolrender"
	wirejson "github.com/segmentio/encoding/json"
)

// DeepSeekOptions configures DeepSeek's stateless Responses transport. BaseURL
// is the API root. Sampling and output format apply to every request made by
// this gateway; ResponseFormat accepts empty, text, or json_object.
// Opaque response state belongs to Floret and must be passed back unchanged.
type DeepSeekOptions struct {
	// ImageFiles opts into temporary file references; nil preserves inline transport.
	// The owner must match this gateway endpoint and credentials.
	ImageFiles *DeepSeekImageFiles
	// MaxRequestBytes bounds the final JSON body; zero disables the host limit.
	MaxRequestBytes       int64
	Model                 string
	BaseURL               string
	APIKey                string
	StateCompatibilityKey string
	HTTPClient            *http.Client
	Temperature           *float64
	TopP                  *float64
	ResponseFormat        string
	// ResolveAttachment resolves an authorized opaque attachment into image bytes.
	// It runs during Prepare (or Stream for direct callers), never during replay
	// of a prepared request. Nil preserves descriptor-only behavior. The gateway
	// accepts images only when the selected model advertises image input.
	ResolveAttachment func(context.Context, Attachment) ([]byte, error)
}

type deepSeekGateway struct {
	imageFiles                       *DeepSeekImageFiles
	maxRequestBytes                  int64
	identity                         Identity
	capabilities                     Capabilities
	endpoint, apiKey, responseFormat string
	client                           *http.Client
	temperature, topP                *float64
	resolveAttachment                func(context.Context, Attachment) ([]byte, error)
	supportsImages                   bool
}

// NewDeepSeek constructs the single DeepSeek Responses execution path, including
// streaming reasoning and validated stateless history replay. Hosted web_search
// is supported by Pro; Flash ignores hosted search and uses the independent Search API.
// Image input is an optional per-model capability resolved by the host.
func NewDeepSeek(options DeepSeekOptions) (Gateway, error) {
	if options.MaxRequestBytes < 0 {
		return nil, errors.New("request byte limit must not be negative")
	}
	model, ok := catalog.FindModel(catalog.ProviderDeepSeek, strings.TrimSpace(options.Model))
	if !ok {
		return nil, fmt.Errorf("unsupported DeepSeek model %q", options.Model)
	}
	capabilities := Capabilities{Reasoning: ReasoningSupported, ReasoningCapability: configbridge.PublicReasoningCapability(model.Reasoning), AttachmentPayload: AttachmentDescriptors}
	identity, capabilities, baseURL, apiKey, err := validateOfficialOptions("deepseek", options.Model, options.BaseURL, options.APIKey, options.StateCompatibilityKey, capabilities)
	if err != nil {
		return nil, fmt.Errorf("DeepSeek gateway: %w", err)
	}
	if options.Temperature != nil && !(*options.Temperature >= 0 && *options.Temperature <= 2) {
		return nil, errors.New("DeepSeek temperature must be between 0 and 2")
	}
	if options.TopP != nil && !(*options.TopP >= 0 && *options.TopP <= 1) {
		return nil, errors.New("DeepSeek top_p must be between 0 and 1")
	}
	switch options.ResponseFormat {
	case "", "text", "json_object":
	default:
		return nil, fmt.Errorf("unsupported DeepSeek response format %q", options.ResponseFormat)
	}
	client := options.HTTPClient
	if client == nil {
		client = http.DefaultClient
	}
	clone := func(p *float64) *float64 {
		if p == nil {
			return nil
		}
		v := *p
		return &v
	}
	if options.ResolveAttachment != nil {
		capabilities.AttachmentPayload = AttachmentExpanded
	}
	if options.ImageFiles != nil && (options.ImageFiles.endpoint != baseURL || options.ImageFiles.apiKey != apiKey) {
		return nil, errors.New("DeepSeek image file owner differs from gateway endpoint or credentials")
	}
	return &deepSeekGateway{imageFiles: options.ImageFiles, maxRequestBytes: options.MaxRequestBytes, resolveAttachment: options.ResolveAttachment, supportsImages: slices.Contains(model.Input, "image"), identity: identity, capabilities: capabilities, endpoint: baseURL + "/responses", apiKey: apiKey, client: client, temperature: clone(options.Temperature), topP: clone(options.TopP), responseFormat: options.ResponseFormat}, nil
}
func (g *deepSeekGateway) Identity() Identity { return g.identity }
func (g *deepSeekGateway) Capabilities() Capabilities {
	out := g.capabilities
	out.OutputControl = OutputControlClient
	out.ReasoningCapability.SupportedLevels = slices.Clone(out.ReasoningCapability.SupportedLevels)
	return out
}

const deepSeekStateKind = internalprovider.DeepSeekStateKind

// The opaque transcript retains provider-native items, including server search
// receipts. Canonical prefix hashes bind it to the exact projected conversation;
// current system instructions always come from the current request.
type deepSeekHistory struct {
	Compatibility string            `json:"compatibility"`
	Prefix        []string          `json:"prefix"`
	Input         []json.RawMessage `json:"input"`
}

type deepSeekInput struct {
	Type      string `json:"type"`
	Role      string `json:"role,omitempty"`
	Content   any    `json:"content,omitempty"`
	CallID    string `json:"call_id,omitempty"`
	Name      string `json:"name,omitempty"`
	Arguments string `json:"arguments,omitempty"`
	Output    any    `json:"output,omitempty"`
}
type deepSeekRendered struct {
	input  []json.RawMessage
	prefix []string
	ends   []int
}

func deepSeekHash(value any) string {
	raw, _ := json.Marshal(value)
	return fmt.Sprintf("%x", sha256.Sum256(raw))
}
func deepSeekSignature(item deepSeekInput) string {
	if item.Type == "function_call" {
		var args any
		if json.Unmarshal([]byte(item.Arguments), &args) == nil {
			b, _ := json.Marshal(args)
			item.Arguments = string(b)
		}
	}
	return deepSeekHash(item)
}
func (r *deepSeekRendered) add(item deepSeekInput, canonical bool) {
	raw, _ := json.Marshal(item)
	r.input = append(r.input, raw)
	if canonical {
		r.prefix = append(r.prefix, deepSeekSignature(item))
		r.ends = append(r.ends, len(r.input))
	}
}
func deepSeekAssistantSignatures(message Message) []string {
	var signatures []string
	if message.Text != "" {
		signatures = append(signatures, deepSeekSignature(deepSeekInput{Type: "message", Role: "assistant", Content: message.Text}))
	} else if message.Reasoning != "" && len(message.ToolCalls) == 0 {
		signatures = append(signatures, deepSeekSignature(deepSeekInput{Type: "reasoning", Content: []map[string]string{{"type": "reasoning_text", "text": message.Reasoning}}}))
	}
	for _, call := range message.ToolCalls {
		signatures = append(signatures, deepSeekSignature(deepSeekInput{Type: "function_call", CallID: call.ID, Name: call.Name, Arguments: call.Args}))
	}
	return signatures
}

// A saved item may end inside a Runtime-grouped string. Hash each possible
// UTF-8 boundary incrementally using the exact JSON representation; a match
// proves the boundary without guessing or changing the saved native items.
func deepSeekBoundStringPrefix(ctx context.Context, value, signature string, reasoning bool, limit int) (int, bool, error) {
	want, err := hex.DecodeString(signature)
	if err != nil || len(want) != sha256.Size {
		return 0, false, nil
	}
	start, end := `{"type":"message","role":"assistant","content":"`, `"}`
	if reasoning {
		start, end = `{"type":"reasoning","content":[{"text":"`, `","type":"reasoning_text"}]}`
	}
	h := sha256.New()
	_, _ = h.Write([]byte(start))
	copyHash := sha256.New()
	var state [256]byte
	var sum [sha256.Size]byte
	for index, r := range value {
		if limit > 0 && index >= limit {
			break
		}
		if index%4096 < utf8.UTFMax {
			if err := ctx.Err(); err != nil {
				return 0, false, err
			}
		}
		width := utf8.RuneLen(r)
		if r == utf8.RuneError {
			_, width = utf8.DecodeRuneInString(value[index:])
		}
		if limit > 0 && index+width > limit {
			break
		}
		if r >= ' ' && r != '"' && r != '\\' && r != '<' && r != '>' && r != '&' && r != '\u2028' && r != '\u2029' && r != utf8.RuneError {
			_, _ = h.Write([]byte(value[index : index+width]))
		} else {
			encoded, _ := json.Marshal(string(r))
			_, _ = h.Write(encoded[1 : len(encoded)-1])
		}
		binary, _ := h.(encoding.BinaryAppender).AppendBinary(state[:0])
		_ = copyHash.(encoding.BinaryUnmarshaler).UnmarshalBinary(binary)
		_, _ = copyHash.Write([]byte(end))
		if bytes.Equal(copyHash.Sum(sum[:0]), want) {
			return index + width, true, nil
		}
	}
	return 0, false, nil
}

func deepSeekBoundAssistantPieces(ctx context.Context, message Message, prefix []string, offset, reasoningLimit, textLimit int) ([]Message, error) {
	var pieces []Message
	for offset < len(prefix) {
		signatures := deepSeekAssistantSignatures(message)
		count := min(len(signatures), len(prefix)-offset)
		if count > 0 && slices.Equal(signatures[:count], prefix[offset:offset+count]) {
			break
		}
		if message.Reasoning != "" && reasoningLimit > 0 {
			end, ok, err := deepSeekBoundStringPrefix(ctx, message.Reasoning, prefix[offset], true, reasoningLimit)
			if err != nil {
				return nil, err
			}
			if ok {
				pieces = append(pieces, Message{Role: RoleAssistant, Reasoning: message.Reasoning[:end]})
				message.Reasoning = message.Reasoning[end:]
				offset++
				continue
			}
		}
		// Text and non-canonical reasoning cannot be split independently: the
		// saved signature does not say which text fragment owned that reasoning.
		if message.Text != "" && message.Reasoning == "" && textLimit > 0 {
			end, ok, err := deepSeekBoundStringPrefix(ctx, message.Text, prefix[offset], false, textLimit)
			if err != nil {
				return nil, err
			}
			if ok {
				pieces = append(pieces, Message{Role: RoleAssistant, Text: message.Text[:end]})
				message.Text = message.Text[end:]
				offset++
				continue
			}
		}
		break
	}
	if message.Text != "" || message.Reasoning != "" || len(message.ToolCalls) > 0 {
		pieces = append(pieces, message)
	}
	return pieces, nil
}

func deepSeekNativeStringLimits(input []json.RawMessage) (int, int) {
	var reasoning, text int
	for _, raw := range input {
		var item struct {
			Type    string          `json:"type"`
			Role    string          `json:"role"`
			Content json.RawMessage `json:"content"`
		}
		if json.Unmarshal(raw, &item) != nil {
			continue
		}
		if item.Type == "reasoning" {
			var parts []struct{ Text string }
			if json.Unmarshal(item.Content, &parts) == nil {
				n := 0
				for _, part := range parts {
					n += len(part.Text)
				}
				reasoning += n
			}
		} else if item.Type == "message" && item.Role == "assistant" {
			var value string
			if json.Unmarshal(item.Content, &value) == nil {
				text += len(value)
			} else {
				var parts []struct{ Text string }
				if json.Unmarshal(item.Content, &parts) == nil {
					for _, part := range parts {
						text += len(part.Text)
					}
				}
			}
		}
	}
	return reasoning, text
}

func (g *deepSeekGateway) renderMessages(ctx context.Context, messages []Message, images map[string]deepSeekResolvedImage, previous deepSeekHistory) (deepSeekRendered, []json.RawMessage, error) {
	// Canonical conversation may split one provider answer around hosted activity.
	// Adjacent assistant fragments and calls still represent one provider response.
	merged := make([]Message, 0, len(messages))
	for _, message := range messages {
		if len(merged) > 0 {
			previous := &merged[len(merged)-1]
			if message.Role == RoleAssistant && message.ToolResult == nil && len(message.Attachments) == 0 && previous.Role == RoleAssistant && previous.ToolResult == nil && len(previous.Attachments) == 0 {
				previous.Text += message.Text
				previous.Reasoning += message.Reasoning
				previous.ToolCalls = append(append([]ToolCall(nil), previous.ToolCalls...), message.ToolCalls...)
				continue
			}
		}
		merged = append(merged, message)
	}
	var out deepSeekRendered
	var system []json.RawMessage
	// Saved input contains the bound items; their total content bounds a search
	// even when an unbound suffix is much larger than the saved history.
	reasoningLimit, textLimit := deepSeekNativeStringLimits(previous.Input)
	pending := map[string]bool{}
	seen := map[string]bool{}
	for i := 0; i < len(merged); i++ {
		m := merged[i]
		if m.Role == RoleAssistant && len(m.Attachments) == 0 && m.ToolResult == nil {
			pieces, err := deepSeekBoundAssistantPieces(ctx, m, previous.Prefix, len(out.prefix), reasoningLimit, textLimit)
			if err != nil {
				return out, nil, err
			}
			if len(pieces) > 1 {
				merged = slices.Insert(merged, i+1, pieces[1:]...)
				m = pieces[0]
			}
		}
		var content any = m.Text
		if len(m.Attachments) > 0 {
			if m.Role != RoleUser || !g.supportsImages || g.resolveAttachment == nil {
				return out, nil, errors.New("DeepSeek model does not accept resolved image input")
			}
			parts := []deepSeekImageContent{}
			if m.Text != "" {
				parts = append(parts, deepSeekImageContent{Type: "input_text", Text: m.Text})
			}
			for _, attachment := range m.Attachments {
				switch attachment.MIMEType {
				case "image/png", "image/jpeg", "image/gif", "image/webp":
				default:
					return out, nil, fmt.Errorf("unsupported DeepSeek image MIME type %q", attachment.MIMEType)
				}
				if err := ctx.Err(); err != nil {
					return out, nil, err
				}
				data, err := g.resolveAttachment(ctx, attachment)
				if err != nil {
					return out, nil, fmt.Errorf("resolve DeepSeek attachment: %w", err)
				}
				if len(data) == 0 || (attachment.SizeBytes > 0 && int64(len(data)) != attachment.SizeBytes) {
					return out, nil, errors.New("resolved DeepSeek image size differs from attachment")
				}
				ref := deepSeekImageReference{Attachment: attachment, SHA256: fmt.Sprintf("%x", sha256.Sum256(data))}
				images[deepSeekHash(ref)] = deepSeekResolvedImage{mime: attachment.MIMEType, data: data}
				parts = append(parts, deepSeekImageContent{Type: "image_reference", Image: &ref})
			}
			content = parts
		}
		if len(pending) > 0 && m.Role != RoleTool && !(m.Role == RoleAssistant && m.Text == "" && len(m.ToolCalls) > 0) {
			return out, nil, errors.New("DeepSeek tool calls require results before the next message")
		}
		if m.Role == RoleSystem {
			raw, _ := json.Marshal(deepSeekInput{Type: "message", Role: "system", Content: m.Text})
			system = append(system, raw)
			continue
		}
		if m.Reasoning != "" {
			out.add(deepSeekInput{Type: "reasoning", Content: []map[string]string{{"type": "reasoning_text", "text": m.Reasoning}}}, m.Text == "" && len(m.ToolCalls) == 0)
		}
		if m.Text != "" || len(m.Attachments) > 0 {
			out.add(deepSeekInput{Type: "message", Role: string(m.Role), Content: content}, true)
		}
		for _, c := range m.ToolCalls {
			if c.ID == "" || c.Name == "" || strings.TrimSpace(c.Args) == "" || seen[c.ID] {
				return out, nil, errors.New("invalid or duplicate DeepSeek function call")
			}
			seen[c.ID] = true
			pending[c.ID] = true
			out.add(deepSeekInput{Type: "function_call", CallID: c.ID, Name: c.Name, Arguments: c.Args}, true)
		}
		if m.ToolResult != nil {
			c := m.ToolResult
			if !pending[c.CallID] {
				return out, nil, errors.New("orphan or duplicate DeepSeek function result")
			}
			delete(pending, c.CallID)
			if len(c.Attachments) == 0 {
				out.add(deepSeekInput{Type: "function_call_output", CallID: c.CallID, Output: c.Text}, true)
				continue
			}
			if !g.supportsImages || g.resolveAttachment == nil {
				return out, nil, errors.New("DeepSeek tool result contains images but the model has no image resolver")
			}
			parts := make([]deepSeekImageContent, 0, 1+len(c.Attachments))
			if c.Text != "" {
				parts = append(parts, deepSeekImageContent{Type: "input_text", Text: c.Text})
			}
			for _, attachment := range c.Attachments {
				switch attachment.MIMEType {
				case "image/png", "image/jpeg", "image/gif", "image/webp":
				default:
					return out, nil, fmt.Errorf("DeepSeek tool result has unsupported image MIME type %q", attachment.MIMEType)
				}
				data, err := g.resolveAttachment(ctx, attachment)
				if err != nil {
					return out, nil, fmt.Errorf("resolve DeepSeek tool result image %q: %w", attachment.ResourceRef, err)
				}
				if len(data) == 0 {
					return out, nil, errors.New("DeepSeek tool result image is empty")
				}
				ref := deepSeekImageReference{Attachment: attachment, SHA256: fmt.Sprintf("%x", sha256.Sum256(data))}
				images[deepSeekHash(ref)] = deepSeekResolvedImage{mime: attachment.MIMEType, data: data}
				parts = append(parts, deepSeekImageContent{Type: "image_reference", Image: &ref})
			}
			out.add(deepSeekInput{Type: "function_call_output", CallID: c.CallID, Output: parts}, true)
		}
	}
	if len(pending) > 0 {
		return out, nil, errors.New("DeepSeek function call is missing its result")
	}
	return out, system, nil
}

func (g *deepSeekGateway) render(ctx context.Context, req Request, cut *deepSeekCut) ([]byte, deepSeekHistory, error) {
	var history deepSeekHistory
	if req.Reasoning.BudgetTokens != 0 {
		return nil, history, errors.New("DeepSeek Responses does not support a reasoning token budget")
	}
	if err := req.Validate(); err != nil {
		return nil, history, err
	}
	if err := configbridge.ReasoningCapability(g.capabilities.ReasoningCapability).ValidateSelection(configbridge.ReasoningSelection(req.Reasoning)); err != nil {
		return nil, history, err
	}
	var previous deepSeekHistory
	if state := req.PreviousState; state != nil {
		if state.Kind != deepSeekStateKind || strings.TrimSpace(state.ID) == "" {
			return nil, history, errors.New("invalid DeepSeek response state kind or identity")
		}
		decoder := json.NewDecoder(strings.NewReader(state.Attributes["history"]))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&previous); err != nil {
			return nil, history, fmt.Errorf("invalid DeepSeek response history: %w", err)
		}
	}
	images := map[string]deepSeekResolvedImage{}
	if req.PreviousState != nil && (previous.Compatibility != deepSeekHash(g.identity) || len(previous.Input) == 0) {
		return nil, history, errors.New("DeepSeek response history does not match canonical context")
	}
	var rendered deepSeekRendered
	var system []json.RawMessage
	var err error
	if cut != nil && req.PreviousState != nil {
		rendered, system, err = g.renderCut(ctx, req.Messages, images, previous, *cut)
	} else {
		rendered, system, err = g.renderMessages(ctx, req.Messages, images, previous)
	}
	if err != nil {
		return nil, history, err
	}
	history = deepSeekHistory{Compatibility: deepSeekHash(g.identity), Prefix: rendered.prefix, Input: rendered.input}
	if cut == nil && req.PreviousState != nil {
		if !slices.Equal(previous.Prefix, rendered.prefix[:min(len(rendered.prefix), len(previous.Prefix))]) {
			return nil, history, errors.New("DeepSeek response history does not match canonical context")
		}
		for _, raw := range previous.Input {
			var item deepSeekInput
			if err := json.Unmarshal(raw, &item); err != nil {
				return nil, history, errors.New("invalid DeepSeek history item")
			}
			switch item.Type {
			case "message", "reasoning", "function_call", "function_call_output", "web_search_call":
			default:
				return nil, history, errors.New("unsupported DeepSeek history item")
			}
		}
		end := 0
		if len(previous.Prefix) > 0 {
			end = rendered.ends[len(previous.Prefix)-1]
		}
		history.Input = append(slices.Clone(previous.Input), rendered.input[end:]...)
	}
	input, err := g.expandImages(ctx, append(slices.Clone(system), history.Input...), images)
	if err != nil {
		return nil, history, err
	}
	body := map[string]any{"model": g.identity.Model, "input": input, "stream": true}
	if req.MaxOutputTokens > 0 {
		body["max_output_tokens"] = req.MaxOutputTokens
	}
	if g.temperature != nil {
		body["temperature"] = *g.temperature
	}
	if g.topP != nil {
		body["top_p"] = *g.topP
	}
	if g.responseFormat != "" {
		body["text"] = map[string]any{"format": map[string]string{"type": g.responseFormat}}
	}
	level := config.NormalizeReasoningSelection(req.Reasoning).Level
	if level != "" && level != config.ReasoningLevelDefault {
		effort := string(level)
		if level == config.ReasoningLevelOff {
			effort = "none"
		}
		body["reasoning"] = map[string]string{"effort": effort}
	}
	var definitions []json.RawMessage
	names := map[string]bool{}
	for _, tool := range req.Tools {
		if !validDeepSeekToolName(tool.Name) || names[tool.Name] {
			return nil, history, errors.New("invalid or duplicate DeepSeek tool name")
		}
		names[tool.Name] = true
		definition, err := json.Marshal(map[string]any{"type": "function", "name": tool.Name, "description": tool.Description, "parameters": tool.InputSchema, "strict": tool.Strict})
		if err != nil {
			return nil, history, err
		}
		ordered, err := toolrender.OrderTool(string(RequestFormatOpenAIResponses), definition)
		if err != nil {
			return nil, history, fmt.Errorf("tools[%d]: %w", len(definitions), err)
		}
		definitions = append(definitions, ordered)
	}
	hosted := false
	for _, tool := range req.HostedTools {
		if tool.Name != "web_search" || tool.Type != "web_search" || hosted || names[tool.Name] || len(tool.Parameters) > 0 {
			return nil, history, errors.New("DeepSeek supports only one native web_search tool")
		}
		for key, value := range tool.Options {
			if key != "wire_shape" || value != "deepseek_responses_web_search" {
				return nil, history, fmt.Errorf("unsupported DeepSeek hosted tool option %q", key)
			}
		}
		hosted = true
		definitions = append(definitions, json.RawMessage(`{"type":"web_search"}`))
	}
	if len(definitions) > 0 {
		body["tools"] = definitions
		body["tool_choice"] = "auto"
		if cut != nil && hosted {
			body["tool_choice"] = "none"
		}
	}
	raw, err := json.Marshal(body)
	if err != nil {
		return nil, history, err
	}
	return raw, history, CheckRequestBytes(raw, g.maxRequestBytes)
}

func (g *deepSeekGateway) Stream(ctx context.Context, req Request) (<-chan Event, error) {
	body, history, err := g.render(ctx, req, nil)
	if err != nil {
		return nil, err
	}
	return g.streamRendered(ctx, body, history, req.ReusePolicy == nil || req.ReusePolicy.ProviderStateAllowed, nil)
}

func (g *deepSeekGateway) streamRendered(ctx context.Context, body []byte, history deepSeekHistory, stateAllowed bool, measurement *RequestMeasurement) (<-chan Event, error) {
	if err := CheckRequestBytes(body, g.maxRequestBytes); err != nil {
		return nil, err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, g.endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	request.Header.Set("Authorization", "Bearer "+g.apiKey)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Accept", "text/event-stream")
	ReportDispatch(ctx, TransportHTTPSSE, false, int64(len(body)))
	response, err := g.client.Do(request)
	receivedAt := time.Now()
	if err != nil {
		return nil, WithFailureDetails(err, FailureDetails{Provider: "deepseek", Phase: "connect"})
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		defer response.Body.Close()
		raw, readErr := io.ReadAll(response.Body)
		lower := strings.ToLower(string(raw))
		overflow := response.StatusCode == 413 || response.StatusCode == 400 && (strings.Contains(lower, "context_length_exceeded") || strings.Contains(lower, "context window") || strings.Contains(lower, "maximum context length"))
		var envelope struct {
			Error struct {
				Code    string `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
		}
		_ = json.Unmarshal(raw, &envelope)
		failure := &ProviderHTTPError{
			Provider:   "DeepSeek",
			StatusCode: response.StatusCode,
			Code:       sanitizeProviderErrorText(envelope.Error.Code),
			Message:    sanitizeProviderErrorText(envelope.Error.Message),
		}
		details := FailureDetails{Provider: "deepseek", Phase: "response", HTTPStatus: response.StatusCode, RequestID: response.Header.Get("x-request-id"), Code: envelope.Error.Code, Message: envelope.Error.Message, Body: raw, BodyComplete: readErr == nil}
		wrap := func(cause error) error { return WithFailureDetails(errors.Join(cause, readErr), details) }
		if g.imageFiles != nil && (response.StatusCode == 400 || response.StatusCode == 404 || response.StatusCode == 410) && (envelope.Error.Code == "file_not_found" || envelope.Error.Code == "file_expired") {
			if err := g.imageFiles.invalidateBody(ctx, body); err != nil {
				return nil, wrap(errors.Join(err, failure))
			}
			return nil, wrap(&RequestPreparationError{Cause: failure})
		}
		if overflow {
			// Preserve the established recovery classification while exposing
			// whether the server rejected transport bytes (413) or model context.
			return nil, wrap(errors.Join(failure, ErrContextOverflow))
		}
		return nil, wrap(WithRetryAdvice(failure, HTTPRetryAdvice(response.StatusCode, envelope.Error.Code, response.Header, receivedAt)))
	}
	out := make(chan Event, 32)
	go func() {
		defer close(out)
		defer response.Body.Close()
		if response.Request == nil || response.Request.URL == nil || response.Request.URL.String() != g.endpoint {
			measurement = nil
		}
		g.readStream(ctx, response, history, out, stateAllowed, measurement)
	}()
	return out, nil
}

func sanitizeProviderErrorText(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return ""
	}
	value = strings.ReplaceAll(value, "\n", " ")
	value = strings.ReplaceAll(value, "\r", " ")
	if len(value) > 1000 {
		value = value[:1000]
	}
	return value
}

type deepSeekOutput struct {
	Type      string                 `json:"type"`
	ID        string                 `json:"id"`
	Status    string                 `json:"status"`
	Role      string                 `json:"role"`
	CallID    string                 `json:"call_id"`
	Name      string                 `json:"name"`
	Arguments string                 `json:"arguments"`
	Error     *HostedToolResultError `json:"error"`
	Content   []struct {
		Type        string `json:"type"`
		Text        string `json:"text"`
		Annotations []struct {
			Type       string `json:"type"`
			URL        string `json:"url"`
			Title      string `json:"title"`
			StartIndex *int   `json:"start_index"`
			EndIndex   *int   `json:"end_index"`
		} `json:"annotations"`
	} `json:"content"`
	Action struct {
		Type    string                 `json:"type"`
		URL     string                 `json:"url,omitempty"`
		Pattern string                 `json:"pattern,omitempty"`
		Query   string                 `json:"query"`
		Queries []string               `json:"queries"`
		Sources []HostedToolResultItem `json:"sources,omitempty"`
	} `json:"action"`
}
type deepSeekResponse struct {
	ID     string            `json:"id"`
	Status string            `json:"status"`
	Output []json.RawMessage `json:"output"`
	Error  *struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
	IncompleteDetails struct {
		Reason string `json:"reason"`
	} `json:"incomplete_details"`
	Usage *struct {
		Input        *int64 `json:"input_tokens"`
		Output       *int64 `json:"output_tokens"`
		Total        *int64 `json:"total_tokens"`
		InputDetails struct {
			Cached *int64 `json:"cached_tokens"`
		} `json:"input_tokens_details"`
		OutputDetails struct {
			Reasoning int64 `json:"reasoning_tokens"`
		} `json:"output_tokens_details"`
	} `json:"usage"`
}

func (g *deepSeekGateway) readStream(ctx context.Context, response *http.Response, history deepSeekHistory, out chan<- Event, stateAllowed bool, measurement *RequestMeasurement) {
	emit := func(event Event) bool {
		select {
		case <-ctx.Done():
			return false
		case out <- event:
			return true
		}
	}
	directEmit := emit
	details := FailureDetails{Provider: "deepseek", Phase: "receive", HTTPStatus: response.StatusCode, RequestID: response.Header.Get("x-request-id")}
	fail := func(err error) { directEmit(Event{Type: EventError, Err: WithFailureDetails(err, details)}) }
	var text, reasoning strings.Builder
	nativeChannels := map[EventType]bool{}
	anonymousChannels := map[EventType]bool{}
	streamedParts := map[string]string{}
	nativeParts := map[string]OutputPart{}
	nativePositions := map[int]string{}
	partKey := func(part OutputPart, kind EventType) string {
		return fmt.Sprintf("%s:%d:%d:%s", part.ItemID, part.OutputIndex, part.ContentIndex, kind)
	}
	emitText := func(kind EventType, value string, part *OutputPart) {
		if value == "" {
			return
		}
		if part != nil {
			streamedParts[partKey(*part, kind)] += value
			nativeChannels[kind] = true
		} else {
			anonymousChannels[kind] = true
		}
		emit(Event{Type: kind, Text: value, OutputPart: part})
	}

	partFor := func(id string) *OutputPart {
		if p, ok := nativeParts[id]; ok {
			copy := p
			copy.ContentIndex = 0
			return &copy
		}
		return nil
	}
	calls := map[string]*ToolCall{}
	ended := map[string]bool{}
	searches := map[string]deepSeekOutput{}
	searchDone := map[string]bool{}
	search := func(item deepSeekOutput) deepSeekOutput {
		previous, exists := searches[item.ID]
		if item.Action.Type == "" {
			item.Action.Type = previous.Action.Type
		}
		if item.Action.Query == "" {
			item.Action.Query = previous.Action.Query
		}
		if item.Action.Queries == nil {
			item.Action.Queries = previous.Action.Queries
		}
		if item.Action.URL == "" {
			item.Action.URL = previous.Action.URL
		}
		if item.Action.Pattern == "" {
			item.Action.Pattern = previous.Action.Pattern
		}
		if item.Action.Sources == nil {
			item.Action.Sources = previous.Action.Sources
		}
		searches[item.ID] = item
		if !exists {
			args, _ := json.Marshal(item.Action)
			emit(Event{Type: EventHostedToolCall, OutputPart: partFor(item.ID), HostedToolCall: &ToolCall{ID: item.ID, Name: "web_search", Args: string(args)}})
		}
		return item
	}
	finishSearch := func(item deepSeekOutput) {
		item = search(item)
		if searchDone[item.ID] {
			return
		}
		searchDone[item.ID] = true
		result := &HostedToolResult{ResultsProvided: item.Action.Sources != nil, Text: "Web search completed", Metadata: map[string]any{"status": item.Status}}
		if item.Status == "failed" || item.Status == "incomplete" || item.Error != nil {
			result.Text = "Web search failed"
			result.Error = item.Error
			if result.Error == nil {
				result.Error = &HostedToolResultError{Code: "search_failed", Message: result.Text}
			}
		}
		for _, source := range item.Action.Sources {
			title := source.Title
			if source.URL != "" {
				result.Results = append(result.Results, HostedToolResultItem{Title: title, URL: source.URL, Snippet: source.Snippet})
			}
		}
		args, _ := json.Marshal(item.Action)
		emit(Event{Type: EventHostedToolResult, OutputPart: partFor(item.ID), HostedToolCall: &ToolCall{ID: item.ID, Name: "web_search", Args: string(args)}, HostedResult: result})
	}
	finishCall := func(item deepSeekOutput) error {
		// Arguments are model output, including rejected JSON retained for feedback.
		// The Engine owns validation; the adapter owns complete call identity.
		if item.ID == "" || item.CallID == "" || item.Name == "" || strings.TrimSpace(item.Arguments) == "" {
			return errors.New("invalid DeepSeek function call output")
		}
		c := calls[item.ID]
		if c == nil {
			c = &ToolCall{ID: item.CallID, Name: item.Name}
			calls[item.ID] = c
			emit(Event{Type: EventToolCallStart, OutputPart: partFor(item.ID), ToolCallStream: &ToolCallStream{ID: c.ID, Name: c.Name}})
		}
		if c.ID != item.CallID || c.Name != item.Name {
			return errors.New("DeepSeek function call identity changed")
		}
		c.Args = item.Arguments
		if !ended[item.ID] {
			ended[item.ID] = true
			emit(Event{Type: EventToolCallEnd, OutputPart: partFor(item.ID), ToolCallStream: &ToolCallStream{ID: c.ID, Name: c.Name}})
		}
		return nil
	}
	reader := bufio.NewReader(response.Body)
	var data []string
	dispatch := func(payload string) bool {
		details.Body, details.BodyComplete = []byte(payload), true
		defer func() {
			details.Body, details.Event, details.Code, details.Message = nil, "", "", ""
			details.BodyComplete = false
		}()
		var event struct {
			Type    string `json:"type"`
			Code    string `json:"code"`
			Message string `json:"message"`
			Error   *struct {
				Code    string `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
			OutputIndex  *int             `json:"output_index"`
			ContentIndex int              `json:"content_index"`
			Delta        string           `json:"delta"`
			ItemID       string           `json:"item_id"`
			Item         deepSeekOutput   `json:"item"`
			Response     deepSeekResponse `json:"response"`
		}
		if err := json.Unmarshal([]byte(payload), &event); err != nil {
			fail(fmt.Errorf("decode DeepSeek SSE: %w", err))
			return true
		}
		details.Event = event.Type
		if event.Response.ID != "" {
			details.ResponseID = event.Response.ID
		}
		var part *OutputPart
		itemID := event.ItemID
		if itemID == "" {
			itemID = event.Item.ID
		}
		if itemID != "" {
			previous, known := nativeParts[itemID]
			if event.OutputIndex != nil {
				if *event.OutputIndex < 0 || event.ContentIndex < 0 || known && previous.OutputIndex != *event.OutputIndex {
					fail(errors.New("invalid or changed DeepSeek output item position"))
					return true
				}
				if other, exists := nativePositions[*event.OutputIndex]; exists && other != itemID {
					fail(errors.New("DeepSeek output position has conflicting items"))
					return true
				}
				nativePositions[*event.OutputIndex] = itemID
				previous = OutputPart{ItemID: itemID, OutputIndex: *event.OutputIndex}
				nativeParts[itemID] = previous
				known = true
			}
			if known {
				previous.ContentIndex = event.ContentIndex
				part = &previous
			}
		}

		switch event.Type {
		case "response.output_text.delta":
			text.WriteString(event.Delta)
			emitText(EventDelta, event.Delta, part)
		case "response.reasoning_text.delta":
			reasoning.WriteString(event.Delta)
			emitText(EventReasoning, event.Delta, part)
		case "response.output_item.added":
			item := event.Item
			switch item.Type {
			case "function_call":
				if item.ID == "" || item.CallID == "" || item.Name == "" || calls[item.ID] != nil {
					fail(errors.New("invalid DeepSeek function call start"))
					return true
				}
				calls[item.ID] = &ToolCall{ID: item.CallID, Name: item.Name, Args: item.Arguments}
				emit(Event{Type: EventToolCallStart, OutputPart: part, ToolCallStream: &ToolCallStream{ID: item.CallID, Name: item.Name}})
			case "web_search_call":
				search(item)
			}
		case "response.function_call_arguments.delta":
			c := calls[event.ItemID]
			if c == nil {
				fail(errors.New("DeepSeek arguments without function call"))
				return true
			}
			c.Args += event.Delta
			emit(Event{Type: EventToolCallDelta, OutputPart: part, Text: event.Delta, ToolCallStream: &ToolCallStream{ID: c.ID, Name: c.Name}})
		case "response.output_item.done":
			switch event.Item.Type {
			case "function_call":
				if err := finishCall(event.Item); err != nil {
					fail(err)
					return true
				}
			case "web_search_call":
				finishSearch(event.Item)
			}
		case "response.web_search_call.in_progress", "response.web_search_call.searching":
			search(deepSeekOutput{ID: event.ItemID})
		case "response.failed", "error":
			details.Code, details.Message = event.Code, event.Message
			if event.Error != nil {
				details.Code, details.Message = event.Error.Code, event.Error.Message
			}
			if event.Response.Error != nil {
				details.Code, details.Message = event.Response.Error.Code, event.Response.Error.Message
			}
			failure := &ProviderHTTPError{Provider: "DeepSeek", StatusCode: response.StatusCode, Code: details.Code, Message: details.Message}
			if details.Code == "context_length_exceeded" {
				fail(errors.Join(failure, ErrContextOverflow))
			} else {
				// Retaining evidence does not change the established retry decision.
				fail(WithRetryAdvice(failure, RetryAdvice{}))
			}
			return true
		case "response.completed", "response.incomplete":
			r := event.Response
			if r.ID == "" || r.Status != strings.TrimPrefix(event.Type, "response.") || r.Error != nil {
				fail(errors.New("invalid DeepSeek terminal response"))
				return true
			}
			directEmit := emit
			var terminalEvents []Event
			emit = func(e Event) bool { terminalEvents = append(terminalEvents, e); return true }
			defer func() { emit = directEmit }()
			finalParts := map[string]bool{}
			finalItems := map[string]bool{}
			var finalText, finalReasoning strings.Builder
			var finalCalls []ToolCall
			finalIDs := map[string]bool{}
			var sources []Source
			for outputIndex, raw := range r.Output {
				var item deepSeekOutput
				if err := json.Unmarshal(raw, &item); err != nil {
					fail(err)
					return true
				}
				if item.ID != "" {
					if finalItems[item.ID] {
						fail(errors.New("duplicate DeepSeek terminal output item"))
						return true
					}
					finalItems[item.ID] = true
					if previous, ok := nativeParts[item.ID]; ok && previous.OutputIndex != outputIndex {
						fail(errors.New("DeepSeek terminal item position changed"))
						return true
					}
					nativeParts[item.ID] = OutputPart{ItemID: item.ID, OutputIndex: outputIndex}
				}
				switch item.Type {
				case "message":
					for contentIndex, part := range item.Content {
						if part.Type != "output_text" {
							fail(fmt.Errorf("unsupported DeepSeek message part %q", part.Type))
							return true
						}
						offset := utf8.RuneCountInString(finalText.String())
						finalText.WriteString(part.Text)
						native := OutputPart{ItemID: item.ID, OutputIndex: outputIndex, ContentIndex: contentIndex}
						if item.ID != "" {
							key := partKey(native, EventDelta)
							finalParts[key] = true
							prior := streamedParts[key]
							if !strings.HasPrefix(part.Text, prior) {
								fail(errors.New("DeepSeek terminal text part disagrees with streamed deltas"))
								return true
							}
							if !anonymousChannels[EventDelta] {
								if suffix := part.Text[len(prior):]; suffix != "" {
									emit(Event{Type: EventDelta, Text: suffix, OutputPart: &native})
								}
							}
						} else if nativeChannels[EventDelta] {
							fail(errors.New("DeepSeek terminal text omitted output identity"))
							return true
						} else if !anonymousChannels[EventDelta] && part.Text != "" {
							emit(Event{Type: EventDelta, Text: part.Text})
						}
						for _, a := range part.Annotations {
							if a.Type == "url_citation" && a.URL != "" {
								source := citation.Source{Title: a.Title, URL: a.URL, StartIndex: a.StartIndex, EndIndex: a.EndIndex}
								refs := citation.Fragment([]citation.Source{source}, part.Text, 0, len(part.Text), true, nil)
								for _, ref := range refs {
									if ref.StartIndex != nil {
										*ref.StartIndex += offset
										*ref.EndIndex += offset
									}
									sources = append(sources, Source(ref))
								}
							}
						}
					}
				case "reasoning":
					for contentIndex, part := range item.Content {
						if part.Type != "reasoning_text" {
							fail(fmt.Errorf("unsupported DeepSeek reasoning part %q", part.Type))
							return true
						}
						finalReasoning.WriteString(part.Text)
						native := OutputPart{ItemID: item.ID, OutputIndex: outputIndex, ContentIndex: contentIndex}
						if item.ID != "" {
							key := partKey(native, EventReasoning)
							finalParts[key] = true
							prior := streamedParts[key]
							if !strings.HasPrefix(part.Text, prior) {
								fail(errors.New("DeepSeek terminal reasoning part disagrees with streamed deltas"))
								return true
							}
							if !anonymousChannels[EventReasoning] {
								if suffix := part.Text[len(prior):]; suffix != "" {
									emit(Event{Type: EventReasoning, Text: suffix, OutputPart: &native})
								}
							}
						} else if nativeChannels[EventReasoning] {
							fail(errors.New("DeepSeek terminal reasoning omitted output identity"))
							return true
						} else if !anonymousChannels[EventReasoning] && part.Text != "" {
							emit(Event{Type: EventReasoning, Text: part.Text})
						}
					}
				case "function_call":
					if r.Status == "incomplete" {
						continue
					}
					if err := finishCall(item); err != nil {
						fail(err)
						return true
					}
					if finalIDs[item.CallID] {
						fail(errors.New("duplicate DeepSeek terminal function call"))
						return true
					}
					finalIDs[item.CallID] = true
					finalCalls = append(finalCalls, *calls[item.ID])
				case "web_search_call":
					if item.ID == "" || item.Status == "" {
						fail(errors.New("invalid DeepSeek completed search"))
						return true
					}
					finishSearch(item)
				default:
					fail(fmt.Errorf("unsupported DeepSeek output item %q", item.Type))
					return true
				}
			}
			if r.Status == "completed" {
				for _, call := range calls {
					if !finalIDs[call.ID] {
						fail(errors.New("DeepSeek terminal response omitted a streamed function call"))
						return true
					}
				}
			}
			for key := range streamedParts {
				if !finalParts[key] {
					fail(errors.New("DeepSeek terminal omitted a streamed output part"))
					return true
				}
			}
			for _, channel := range []struct {
				kind            EventType
				streamed, final string
			}{
				{EventReasoning, reasoning.String(), finalReasoning.String()}, {EventDelta, text.String(), finalText.String()},
			} {
				if anonymousChannels[channel.kind] {
					if nativeChannels[channel.kind] {
						fail(errors.New("DeepSeek mixed identified and unidentified deltas in one channel"))
						return true
					}
					if !strings.HasPrefix(channel.final, channel.streamed) {
						fail(errors.New("DeepSeek terminal output disagrees with streamed deltas"))
						return true
					}
					if suffix := channel.final[len(channel.streamed):]; suffix != "" {
						emit(Event{Type: channel.kind, Text: suffix})
					}

				}
			}

			if len(sources) > 0 {
				refs := make([]citation.Source, len(sources))
				for i, s := range sources {
					refs[i] = citation.Source(s)
				}
				sources = nil
				for _, s := range citation.Normalize(refs) {
					sources = append(sources, Source(s))
				}
				emit(Event{Type: EventSources, Sources: sources})
			}
			if u := r.Usage; u != nil {
				var input, output int64
				if u.Input != nil {
					input = *u.Input
				}
				if u.Output != nil {
					output = *u.Output
				}
				var cached int64
				if u.InputDetails.Cached != nil {
					cached = *u.InputDetails.Cached
				}
				reason := u.OutputDetails.Reasoning
				if input < 0 || output < 0 || cached < 0 || cached > input || reason < 0 || reason > output {
					fail(errors.New("invalid DeepSeek usage"))
					return true
				}
				usage := Usage{CacheReadTokensReported: u.InputDetails.Cached != nil, InputTokensReported: u.Input != nil, OutputTokensReported: u.Output != nil, InputTokenScope: "request_input", InputTokens: input - cached, CacheReadTokens: cached, OutputTokens: output - reason, ReasoningTokens: reason, TotalTokens: input + output, WindowInputTokens: input, Source: "native", Available: true}
				// Only claim a native total if it agrees with the available components.
				if u.Total != nil && *u.Total >= input && *u.Total-input >= output && (u.Input == nil || u.Output == nil || *u.Total-input == output) {
					usage.TotalTokens, usage.TotalTokensReported = *u.Total, true
				}
				if measurement != nil && r.Status == "completed" && len(searches) == 0 && input > 0 && u.Output != nil && usage.TotalTokensReported {
					measurement.ResponseID = r.ID
					usage.Measurement = measurement
				}
				emit(Event{Type: EventUsage, Usage: usage})
			}
			terminal := Event{Type: EventDone, Reason: "stop", ResponseID: r.ID}
			if r.Status == "incomplete" {
				terminal.Type = EventTruncated
				terminal.Reason = r.IncompleteDetails.Reason
				if terminal.Reason != "max_output_tokens" {
					fail(fmt.Errorf("unsupported DeepSeek incomplete reason %q", terminal.Reason))
					return true
				}
			}
			if len(finalCalls) > 0 {
				emit(Event{Type: EventToolCalls, ToolCalls: finalCalls})
				terminal.Reason = "tool_calls"
			}
			{
				if finalText.Len() > 0 {
					history.Prefix = append(history.Prefix, deepSeekSignature(deepSeekInput{Type: "message", Role: "assistant", Content: finalText.String()}))
				}
				if finalText.Len() == 0 && len(finalCalls) == 0 && finalReasoning.Len() > 0 {
					history.Prefix = append(history.Prefix, deepSeekSignature(deepSeekInput{Type: "reasoning", Content: []map[string]string{{"type": "reasoning_text", "text": finalReasoning.String()}}}))
				}
				for _, c := range finalCalls {
					history.Prefix = append(history.Prefix, deepSeekSignature(deepSeekInput{Type: "function_call", CallID: c.ID, Name: c.Name, Arguments: c.Args}))
				}
				for _, raw := range r.Output {
					var item deepSeekOutput
					_ = json.Unmarshal(raw, &item)
					if r.Status == "incomplete" && item.Type == "function_call" {
						continue
					}
					history.Input = append(history.Input, raw)
				}
				raw, _ := json.Marshal(history)
				if stateAllowed {
					terminal.ResponseState = &State{ReusePolicy: StateReuseCanonicalHistory, Kind: deepSeekStateKind, ID: r.ID, Attributes: map[string]string{"history": string(raw)}}
				}
			}
			emit = directEmit
			for _, queued := range terminalEvents {
				if !emit(queued) {
					return true
				}
			}
			emit(terminal)
			return true
		}
		return ctx.Err() != nil
	}
	for {
		line, readErr := reader.ReadString('\n')
		line = strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
		if line == "" && len(data) > 0 {
			if dispatch(strings.Join(data, "\n")) {
				return
			}
			data = nil
		} else if strings.HasPrefix(line, "data:") {
			data = append(data, strings.TrimPrefix(strings.TrimPrefix(line, "data:"), " "))
		}
		if readErr == nil {
			continue
		}
		if readErr == io.EOF && len(data) > 0 && dispatch(strings.Join(data, "\n")) {
			return
		}
		if readErr != io.EOF {
			details.Body = []byte(strings.Join(data, "\n"))
			fail(fmt.Errorf("read DeepSeek SSE: %w", readErr))
		} else if ctx.Err() != nil {
			fail(ctx.Err())
		} else {
			fail(errors.New("DeepSeek stream closed without a terminal response"))
		}
		return
	}
}

// Prepare freezes the exact Responses body, including opaque replay items, so
// request estimates cover the complete text and image input actually sent.
func (g *deepSeekGateway) Prepare(ctx context.Context, req Request) (PreparedRequest, error) {
	return g.prepare(ctx, req, nil)
}

func (g *deepSeekGateway) PrepareCompaction(ctx context.Context, req Request, consumed, fragmented []Message) (PreparedRequest, error) {
	if req.ReusePolicy != nil && req.ReusePolicy.PreferContinuation || len(req.Messages) < 2 || req.Messages[len(req.Messages)-1].Role != RoleUser {
		return nil, errors.New("invalid DeepSeek summary request")
	}
	return g.prepare(ctx, req, &deepSeekCut{consumed: consumed, fragmented: fragmented})
}

func (g *deepSeekGateway) prepare(ctx context.Context, req Request, cut *deepSeekCut) (PreparedRequest, error) {
	body, history, err := g.render(ctx, req, cut)
	if err != nil {
		return nil, err
	}
	estimate, err := EstimateRenderedRequest(RenderedRequest{Provider: "deepseek", Model: g.identity.Model, Format: RequestFormatOpenAIResponses, Payload: body, Attribution: deepSeekAttribution(body, req)})
	if err != nil {
		return nil, err
	}
	prepared := &deepSeekPrepared{gateway: g, body: body, history: history, attemptID: req.AttemptID, stateAllowed: cut == nil && (req.ReusePolicy == nil || req.ReusePolicy.ProviderStateAllowed), fingerprint: fmt.Sprintf("sha256:%x", sha256.Sum256(body)), estimate: estimate}
	if len(req.HostedTools) == 0 && estimate.Breakdown.OpaqueBytes == 0 && (g.endpoint == "https://api.deepseek.com/responses" || g.endpoint == "https://api.deepseek.com/v1/responses") {
		prepared.measurementIdentity = "deepseek:" + deepSeekHash([]string{g.endpoint, g.apiKey, g.identity.Model, g.identity.StateCompatibilityKey})
	}
	return prepared, nil
}

// Bind attribution by the provider's ordered user projection, never by parsing
// prompt text. Native replay may insert reasoning and tool facts, not user input.
func deepSeekAttribution(body []byte, req Request) []RenderedContentAttribution {
	var envelope struct {
		Input []struct {
			Role    string
			Content json.RawMessage
		}
		Tools []json.RawMessage
	}
	rest, err := wirejson.Parse(body, &envelope, wirejson.ZeroCopy)
	if err != nil || len(rest) != 0 {
		return nil
	}

	out := []RenderedContentAttribution{}
	for _, role := range []MessageRole{RoleSystem, RoleUser} {
		var originals []Message
		for _, m := range req.Messages {
			if m.Role == role && (m.Text != "" || len(m.Attachments) > 0) {
				originals = append(originals, m)
			}
		}
		u := 0
		for i, item := range envelope.Input {
			if item.Role != string(role) {
				continue
			}
			if u >= len(originals) {
				break
			}
			m := originals[u]
			u++
			if m.Attribution == nil {
				continue
			}
			path := fmt.Sprintf("/input/%d/content", i)
			if len(item.Content) > 0 && item.Content[0] == '[' {
				path += "/0/text"
			}
			out = append(out, RenderedContentAttribution{Path: path, Category: m.Attribution.Category, Parts: append([]ContentAttributionPart(nil), m.Attribution.Parts...)})
		}
		if u != len(originals) {
			out = append(out, RenderedContentAttribution{Path: "/missing_canonical_attribution"})
		}
	}

	for i, t := range req.Tools {
		source, _ := t.Annotations["source"].(string)
		ns, _ := t.Annotations["namespace"].(string)
		out = append(out, RenderedContentAttribution{Path: fmt.Sprintf("/tools/%d", i), Category: "tool_definition", Key: toolAttributionKey(t), Source: source, Namespace: ns})
	}
	return out
}

func toolAttributionKey(t tools.ToolDefinition) string {
	if name, ok := t.Annotations["canonical_name"].(string); ok && name != "" {
		return name
	}
	return t.Name
}

type deepSeekPrepared struct {
	attemptID, measurementIdentity string
	stateAllowed                   bool
	mu                             sync.Mutex
	gateway                        *deepSeekGateway
	body                           []byte
	history                        deepSeekHistory
	fingerprint                    string
	estimate                       TokenEstimate
	used, closed                   bool
}

func (p *deepSeekPrepared) Stream(ctx context.Context) (<-chan Event, error) {
	p.mu.Lock()
	if p.used || p.closed {
		p.mu.Unlock()
		return nil, errors.New("DeepSeek prepared request is closed or already streamed")
	}
	p.used = true
	body, history := p.body, p.history
	p.mu.Unlock()
	var measurement *RequestMeasurement
	if prefix := p.InputMeasurementPrefix(); prefix.Fingerprint != "" && p.attemptID != "" {
		measurement = &RequestMeasurement{AttemptID: p.attemptID, CompleteInput: true, Input: prefix}
	}
	return p.gateway.streamRendered(ctx, body, history, p.stateAllowed, measurement)
}
func (p *deepSeekPrepared) renderedInput() RenderedRequest {
	return RenderedRequest{Provider: "deepseek", Model: p.gateway.identity.Model, Format: RequestFormatOpenAIResponses, Payload: p.body}
}
func (p *deepSeekPrepared) InputMeasurementPrefix() MeasurementPrefix {
	if p.measurementIdentity == "" {
		return MeasurementPrefix{}
	}
	prefix, _ := RenderedMeasurementPrefix(p.renderedInput(), p.measurementIdentity, "input")
	return prefix
}
func (p *deepSeekPrepared) MeasurementSuffix(prefix MeasurementPrefix) ([]byte, bool) {
	return RenderedMeasurementSuffix(p.renderedInput(), p.measurementIdentity, prefix)
}
func (p *deepSeekPrepared) TokenEstimate() TokenEstimate       { return cloneTokenEstimate(p.estimate) }
func (p *deepSeekPrepared) RenderedPayloadFingerprint() string { return p.fingerprint }
func (p *deepSeekPrepared) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	return nil
}

func validDeepSeekToolName(name string) bool {
	if len(name) == 0 || len(name) > 128 {
		return false
	}
	for _, r := range name {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '-') {
			return false
		}
	}
	return true
}

func (p *deepSeekPrepared) PrepareRetry(ctx context.Context, next Request) (PreparedRequest, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &deepSeekPrepared{gateway: p.gateway, body: p.body, history: p.history, attemptID: next.AttemptID, measurementIdentity: p.measurementIdentity, stateAllowed: p.stateAllowed, fingerprint: p.fingerprint, estimate: p.estimate}, nil
}

func (p *deepSeekPrepared) WithMaxOutputTokens(ctx context.Context, limit int64) (PreparedRequest, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if limit <= 0 {
		return nil, errors.New("output limit must be positive")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.used || p.closed {
		return nil, errors.New("DeepSeek prepared request is closed or already streamed")
	}
	var envelope map[string]json.RawMessage
	rest, err := wirejson.Parse(p.body, &envelope, wirejson.DontCopyRawMessage)
	if err != nil {
		return nil, err
	}
	if len(rest) != 0 || envelope == nil {
		return nil, errors.New("invalid frozen DeepSeek request")
	}
	envelope["max_output_tokens"], _ = json.Marshal(limit)
	body, err := wirejson.Append(nil, envelope, wirejson.SortMapKeys|wirejson.EscapeHTML|wirejson.TrustRawMessage)
	if err != nil {
		return nil, err
	}
	if err := CheckRequestBytes(body, p.gateway.maxRequestBytes); err != nil {
		return nil, err
	}
	return &deepSeekPrepared{gateway: p.gateway, body: body, history: p.history, attemptID: p.attemptID, measurementIdentity: p.measurementIdentity, stateAllowed: p.stateAllowed, fingerprint: fmt.Sprintf("sha256:%x", sha256.Sum256(body)), estimate: p.estimate}, nil
}
