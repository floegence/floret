// Package requestestimate counts frozen provider input without retaining text.
package requestestimate

import (
	"encoding/json"
	"errors"
	"strings"

	"github.com/floegence/floret/v7/internal/session/contextpolicy"
	wirejson "github.com/segmentio/encoding/json"
)

type Estimate struct {
	Characters              *contextpolicy.ContextCharacterBreakdown
	Prefix, Messages, Tools int64
	Media                   int64
	Source, Method          string
	Breakdown               contextpolicy.ContextBreakdown
}
type counter struct {
	provider, model, encoding string
	margin                    int64
	opaque                    bool
	media                     *int64
}

func Count(provider, model, format string, payload []byte) (Estimate, error) {
	return CountAttributed(provider, model, format, payload, nil)
}

func CountAttributed(provider, model, format string, payload []byte, attrs []Attribution) (Estimate, error) {
	if strings.TrimSpace(model) == "" || len(payload) == 0 {
		return Estimate{}, errors.New("request estimate requires a model and input")
	}
	body, err := renderedFields(payload, format)
	if err != nil {
		return Estimate{}, err
	}
	media := int64(0)
	c := newCounter(provider, model, &media)
	switch format {
	case "openai_chat", "anthropic_messages":
		if _, ok := body["messages"].([]json.RawMessage); !ok {
			return Estimate{}, errors.New("request messages must be an array")
		}
	case "openai_responses":
	case "input_json":
		c.encoding = ""
		c.margin = 25
		c.opaque = true
		if body["messages"] != nil {
			if _, ok := body["messages"].([]json.RawMessage); !ok {
				return Estimate{}, errors.New("request messages must be an array")
			}
		}
	default:
		return Estimate{}, errors.New("unsupported request estimate format")
	}
	stripCacheControl(body["system"])
	stripCacheControl(body["tools"])
	collected, err := collectContent(c, format, body, attrs)
	if err != nil {
		return Estimate{}, err
	}
	b := collected.ContextBreakdown
	if media > 0 {
		b.AttributionCoverage = "partial"
		if b.Limitation == "" {
			b.Limitation = "media_input"
		}
	}
	prefix := b.SystemTokens
	definitions := b.ToolDefinitionTokens
	messages := b.UserTokens + b.AssistantTokens + b.ToolCallTokens + b.ToolResultTokens + b.ModelContextTokens + b.CompactionTokens + b.ReasoningTokens
	margin := func(n int64) int64 { return n + (n*c.margin+99)/100 }
	source := c.encoding
	if source == "" {
		source = "proxy_bpe"
	}
	method := "provider_rendered_payload_estimate"
	if c.opaque {
		method = "generic_payload_estimate"
	}
	// Ciphertext length describes transport, not decrypted reasoning tokens. Keep
	// that uncertainty in attribution; only unknown content and typed media use
	// their explicit conservative bounds. Breakdown v4 still describes the same
	// visible weights, while estimate v5 invalidates earlier pressure anchors.
	estimate := Estimate{Characters: collected.characters, Prefix: margin(prefix), Tools: margin(definitions) + collected.toolFraming, Messages: margin(messages) + b.FramingTokens - collected.toolFraming + media + collected.unknownContentBudget, Media: media, Source: "rendered_" + source + "_content_v5", Method: method, Breakdown: b}
	if b.Diagnostic != "" {
		estimate.Breakdown = contextpolicy.ContextBreakdown{Diagnostic: b.Diagnostic}
		estimate.Characters = nil
	}
	return estimate, nil
}

type mediaBudget int64

// Keep array elements as slices of the validated, frozen wire payload.
// Only one decoded message and its media placeholders are live at a time.
func renderedFields(payload []byte, format string) (map[string]any, error) {
	invalid := errors.New("request estimate requires a JSON object")
	if !json.Valid(payload) {
		return nil, invalid
	}
	var fields map[string]json.RawMessage
	rest, err := wirejson.Parse(payload, &fields, wirejson.DontCopyRawMessage)
	if err != nil || fields == nil || len(rest) != 0 {
		return nil, invalid
	}
	key := "messages"
	if format == "openai_responses" {
		key = "input"
	}
	body := make(map[string]any, len(fields))
	for name, raw := range fields {
		if name == key && len(raw) > 0 && raw[0] == '[' {
			var items []json.RawMessage
			if rest, err := wirejson.Parse(raw, &items, wirejson.DontCopyRawMessage); err != nil || len(rest) > 0 {
				return nil, invalid
			}
			body[name] = items
		} else {
			var value any
			if rest, err := wirejson.Parse(raw, &value, wirejson.UseNumber); err != nil || len(rest) > 0 {
				return nil, invalid
			}
			body[name] = value
		}
	}
	return body, nil
}

func (c counter) message(format string, raw json.RawMessage, m map[string]any) (map[string]any, error) {
	rest, err := wirejson.Parse(raw, &m, wirejson.UseNumber|wirejson.ZeroCopy)
	if err != nil || m == nil || len(rest) > 0 {
		return nil, errors.New("request message must be an object")
	}
	field := "content"
	if format == "openai_responses" && m["type"] == "function_call_output" {
		field = "output"
	}
	if err := c.parts(m[field]); err != nil {
		return nil, err
	}
	*c.media += mediaCost(m[field])
	return m, nil
}

// Only protocol parts can contain typed media placeholders. Schemas and
// literal text containing image-like keys must not contribute.
func mediaCost(v any) int64 {
	switch v := v.(type) {
	case mediaBudget:
		return int64(v)
	case []any:
		var n int64
		for _, x := range v {
			n += mediaCost(x)
		}
		return n
	case map[string]any:
		var n int64
		for _, x := range v {
			n += mediaCost(x)
		}
		return n
	}
	return 0
}

// Inspect only protocol content parts. Tool arguments, schemas and literal text
// may contain image-like keys and must never be mistaken for attachments.
func (c counter) parts(value any) error {
	list, ok := value.([]any)
	if !ok {
		return nil
	}
	for _, item := range list {
		part, ok := item.(map[string]any)
		if !ok {
			continue
		}
		delete(part, "cache_control")
		kind, _ := part["type"].(string)
		switch kind {
		case "image_url", "input_image":
			if c.opaque {
				raw, _ := json.Marshal(part)
				for k := range part {
					delete(part, k)
				}
				part["type"] = kind
				part["opaque_file_budget"] = mediaBudget(max(4096, int64(len(raw))))
				continue
			}
			url, _ := part["image_url"].(string)
			detail, _ := part["detail"].(string)
			if image, ok := part["image_url"].(map[string]any); ok {
				url, _ = image["url"].(string)
				detail, _ = image["detail"].(string)
			}
			n, err := c.image(url, detail)
			if err != nil {
				return err
			}
			delete(part, "file_id")
			part["image_url"] = mediaBudget(n)
		case "image":
			if c.opaque {
				raw, _ := json.Marshal(part)
				for k := range part {
					delete(part, k)
				}
				part["type"] = kind
				part["opaque_file_budget"] = mediaBudget(max(4096, int64(len(raw))))
				continue
			}
			source, _ := part["source"].(map[string]any)
			url, _ := source["url"].(string)
			if data, ok := source["data"].(string); ok {
				mime, _ := source["media_type"].(string)
				url = "data:" + mime + ";base64," + data
			}
			n, err := c.image(url, "")
			if err != nil {
				return err
			}
			part["source"] = mediaBudget(n)
		case "tool_result":
			if err := c.parts(part["content"]); err != nil {
				return err
			}
		case "input_file", "file", "document", "audio", "input_audio", "video":
			// Opaque documents may expand into text and page images. Local text BPE
			// must not silently discount their encoded bytes as if they were prose.
			raw, err := json.Marshal(part)
			if err != nil {
				return errors.New("invalid file input")
			}
			for key := range part {
				switch key {
				case "filename", "title", "text", "caption", "description":
					continue
				}
				delete(part, key)
			}
			part["type"] = kind
			part["opaque_file_budget"] = mediaBudget(max(4096, int64(len(raw))))
		}
	}
	return nil
}

// Cache hints change billing/reuse, not model input. Do not recurse into tool
// schemas, where a property named cache_control is ordinary model-visible text.
func stripCacheControl(value any) {
	if list, ok := value.([]any); ok {
		for _, item := range list {
			if block, ok := item.(map[string]any); ok {
				delete(block, "cache_control")
			}
		}
	}
}
