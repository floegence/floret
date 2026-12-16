package provider

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
)

type deepSeekCut struct {
	consumed, fragmented []Message
}

var errDeepSeekCut = errors.New("DeepSeek summary does not match a complete native history range")

// The checkpoint and final instruction are new input. Only the original
// exchanges between them are eligible for native replay.
func (g *deepSeekGateway) renderCut(ctx context.Context, messages []Message, images map[string]deepSeekResolvedImage, previous deepSeekHistory, cut deepSeekCut) (deepSeekRendered, []json.RawMessage, error) {
	var out deepSeekRendered
	first := 0
	for first < len(messages) && messages[first].Role == RoleSystem {
		first++
	}
	if len(cut.consumed) > 0 {
		first++
	}
	if len(messages) < first+2 {
		return out, nil, errDeepSeekCut
	}
	last := len(messages) - 1
	source := messages[first:last]
	if len(cut.fragmented) > 0 {
		source = cut.fragmented
	}

	// Render each range against the corresponding signatures. Independent
	// rendering also rejects cuts between a function call and its result.
	offset := 0
	renderRange := func(part []Message) (deepSeekRendered, error) {
		saved := previous
		saved.Prefix = previous.Prefix[min(offset, len(previous.Prefix)):]
		r, system, err := g.renderMessages(ctx, part, images, saved)
		if err != nil {
			return r, err
		}
		bound := min(len(saved.Prefix), len(r.prefix))
		if len(system) != 0 || !slices.Equal(saved.Prefix[:bound], r.prefix[:bound]) {
			return r, errDeepSeekCut
		}
		offset += len(r.prefix)
		return r, nil
	}
	if len(cut.consumed) > 0 {
		if _, err := renderRange(cut.consumed); err != nil {
			return out, nil, err
		}
	}
	start := offset
	batch, err := renderRange(source)
	if err != nil {
		return out, nil, err
	}
	bound := min(offset, len(previous.Prefix))
	if start < bound {
		native, err := previous.nativeRange(ctx, start, bound, len(cut.fragmented) > 0)
		if err != nil {
			return out, nil, err
		}
		batch.input = append(native, batch.input[batch.ends[bound-start-1]:]...)
	}
	if len(cut.fragmented) > 0 {
		return g.renderMessages(ctx, messages, images, deepSeekHistory{})
	}
	out, system, err := g.renderMessages(ctx, messages[:first], images, deepSeekHistory{})
	if err != nil {
		return out, nil, err
	}
	directive, _, err := g.renderMessages(ctx, messages[last:], images, deepSeekHistory{})
	if err != nil {
		return out, nil, err
	}
	out.input = append(out.input, batch.input...)
	out.input = append(out.input, directive.input...)
	return out, system, nil
}

// A response can contain several text parts, reasoning and search receipts
// for a single visible answer. Advance only by complete responses or by an
// exact user/result item. Never infer native offsets from message counts.
func (h deepSeekHistory) nativeRange(ctx context.Context, start, end int, fragmented bool) ([]json.RawMessage, error) {
	cursor, from := 0, 0
	for i := 0; i < len(h.Input); {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if cursor == start {
			from = i
		}
		var text, reasoning strings.Builder
		var calls []ToolCall
		var signatures []string
		begin := i
		for i < len(h.Input) {
			raw := h.Input[i]
			var item struct {
				Type, Role      string
				Content         json.RawMessage
				CallID          string `json:"call_id"`
				Name, Arguments string
			}
			if json.Unmarshal(raw, &item) != nil {
				return nil, errDeepSeekCut
			}
			if item.Type == "function_call_output" || item.Type == "message" && item.Role == "user" {
				if i == begin {
					signatures = []string{deepSeekHash(raw)}
					i++
				}
				break
			}
			switch item.Type {
			case "message", "reasoning":
				dst := &text
				if item.Type == "reasoning" {
					dst = &reasoning
				} else if item.Role != "assistant" {
					return nil, errDeepSeekCut
				}
				var s string
				if json.Unmarshal(item.Content, &s) == nil {
					dst.WriteString(s)
				} else {
					var parts []struct{ Text string }
					if json.Unmarshal(item.Content, &parts) != nil {
						return nil, errDeepSeekCut
					}
					for _, p := range parts {
						dst.WriteString(p.Text)
					}
				}
			case "function_call":
				calls = append(calls, ToolCall{ID: item.CallID, Name: item.Name, Args: item.Arguments})
			case "web_search_call":
				if fragmented && cursor >= start {
					return nil, errDeepSeekCut
				}
			default:
				return nil, errDeepSeekCut
			}
			i++
		}
		if signatures == nil {
			assistant := Message{Role: RoleAssistant, Text: text.String(), Reasoning: reasoning.String(), ToolCalls: calls}
			pieces, err := deepSeekBoundAssistantPieces(ctx, assistant, h.Prefix, cursor, reasoning.Len(), text.Len())
			if err != nil {
				return nil, err
			}
			for _, piece := range pieces {
				signatures = append(signatures, deepSeekAssistantSignatures(piece)...)
			}
		}
		next := cursor + len(signatures)
		if next == cursor || next > end || cursor < start && next > start || !slices.Equal(h.Prefix[cursor:next], signatures) {
			return nil, errDeepSeekCut
		}
		cursor = next
		if cursor == end {
			return h.Input[from:i:i], nil
		}
	}
	return nil, errDeepSeekCut
}
