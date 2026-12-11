package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"unicode/utf8"

	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/threadsqlite/member"
	"github.com/floegence/floret/v7/threadquery"
)

// ThreadItemTextInput reads a bounded range of one item presentation source.
// Source locators must match ItemBody. OffsetBytes counts rendered UTF-8 bytes,
// including the existing control-output whitespace normalization. ThroughBytes
// freezes a live extent; zero requests the current extent. Callers authorize
// every read, and must discard chunks if the source identity changes.
type ThreadItemTextInput struct {
	// Before reads an indexed committed message ending at OffsetBytes (exclusive).
	// The returned OffsetBytes is the start of Text and the next reverse cursor.
	Before       bool                  `json:"before,omitempty"`
	Reading      *ThreadReadingVersion `json:"reading,omitempty"`
	ThreadID     identity.ThreadID     `json:"thread_id"`
	ItemID       string                `json:"item_id"`
	RunID        identity.RunID        `json:"run_id,omitempty"`
	SourceID     string                `json:"source_id,omitempty"`
	EntryID      string                `json:"entry_id,omitempty"`
	Field        ThreadBodyField       `json:"field"`
	ThroughBytes int                   `json:"through_bytes,omitempty"`
	OffsetBytes  int                   `json:"offset_bytes"`
	LimitBytes   int                   `json:"limit_bytes,omitempty"`
}

// ThreadItemTextChunk contains at most 16 KiB exact presentation text and 64 KiB
// encoded JSON. It never
// transfers activity JSON or changes model history. Bytes is the complete
// presentation extent, which can differ from raw control-output body bytes.
type ThreadItemTextChunk struct {
	ThreadID     identity.ThreadID `json:"thread_id"`
	ItemID       string            `json:"item_id"`
	RunID        identity.RunID    `json:"run_id,omitempty"`
	SourceID     string            `json:"source_id,omitempty"`
	EntryID      string            `json:"entry_id,omitempty"`
	Field        ThreadBodyField   `json:"field"`
	Bytes        int               `json:"bytes"`
	ThroughBytes int               `json:"through_bytes"`
	OffsetBytes  int               `json:"offset_bytes"`
	Text         string            `json:"text"`
}

// ThreadItemTextReader optionally exposes the same text projection used by
// windows, with bounded transport and no full View or complete body assembly.
type ThreadItemTextReader interface {
	ReadItemText(context.Context, threadquery.Scope, ThreadItemTextInput) (ThreadItemTextChunk, error)
}

var _ ThreadItemTextReader = (*threadRuntimeService)(nil)

func (service *threadRuntimeService) ReadItemText(ctx context.Context, scope threadquery.Scope, input ThreadItemTextInput) (ThreadItemTextChunk, error) {
	var empty ThreadItemTextChunk
	limit := input.LimitBytes
	if limit == 0 {
		limit = 16 << 10
	}
	if input.OffsetBytes < 0 || input.ThroughBytes < 0 || limit < utf8.UTFMax || limit > 16<<10 || input.Before && input.Reading == nil {
		return empty, threadquery.ErrInvalidQuery
	}
	item, err := service.itemTextSource(ctx, scope, input)
	if err != nil {
		return empty, err
	}
	body, err := itemBodyLocator(item)
	if err != nil {
		return empty, err
	}
	if body.RunID != input.RunID || body.SourceID != input.SourceID || body.EntryID != input.EntryID || body.Field != input.Field {
		return empty, threadquery.ErrRecordUnavailable
	}
	extent := len(item.Text)
	if item.textOmitted {
		extent = item.textBytes
	}
	through := input.ThroughBytes
	if through == 0 {
		through = extent
	}
	// ItemBody reports the raw control source extent. Presentation reads use
	// the canonical reducer's trimmed extent, exactly like ordinary windows.
	if item.controlTextBytes > 0 && through == item.controlTextBytes {
		through = extent
	}
	if through > extent || input.OffsetBytes > through {
		return empty, threadquery.ErrRecordUnavailable
	}
	start := input.OffsetBytes
	size := min(limit, through-start)
	if input.Before {
		if !item.indexedText {
			return empty, ErrUnsupportedStoreCapability
		}
		size = min(limit, start)
		start -= size
	}
	text := ""
	if size > 0 {
		if item.indexedText {
			reader, ok := service.host.store.repo.(interface {
				ReadIndexedTextRange(context.Context, string, string, member.NodeVersion, int, int, bool) (string, error)
			})
			if !ok || input.Reading == nil {
				return empty, ErrUnsupportedStoreCapability
			}
			text, err = reader.ReadIndexedTextRange(ctx, input.ThreadID.String(), item.ID, *input.Reading.memberVersion(), start, size, input.Before)
			if err != nil {
				return empty, activityReadError(err)
			}
		} else {
			text, err = service.readItemTextRange(ctx, input.ThreadID.String(), item, start, size)
			if item.liveBody != nil && errors.Is(err, os.ErrClosed) {
				return empty, threadquery.ErrRecordUnavailable
			}
		}
		if err != nil {
			return empty, err
		}
		if text == "" || !utf8.ValidString(text) {
			return empty, threadquery.ErrInvalidQuery
		}
	}
	result := ThreadItemTextChunk{ThreadID: input.ThreadID, ItemID: input.ItemID, RunID: body.RunID, SourceID: body.SourceID, EntryID: body.EntryID, Field: body.Field, Bytes: extent, ThroughBytes: through, OffsetBytes: input.OffsetBytes, Text: text}
	for {
		if input.Before {
			result.OffsetBytes = input.OffsetBytes - len(result.Text)
		}
		raw, err := json.Marshal(result)
		if err != nil {
			return empty, err
		}
		if len(raw) <= 64<<10 {
			return result, nil
		}
		if result.Text == "" {
			return empty, threadquery.ErrInvalidQuery
		}
		if input.Before {
			start := (len(result.Text) + 1) / 2
			for start < len(result.Text) && !utf8.RuneStart(result.Text[start]) {
				start++
			}
			result.Text = result.Text[start:]
		} else {
			result.Text, _ = boundedThreadText(result.Text, len(result.Text)/2)
		}
	}
}

func (service *threadRuntimeService) itemTextSource(ctx context.Context, scope threadquery.Scope, input ThreadItemTextInput) (ThreadItem, error) {
	version := input.Reading
	if version == nil {
		return service.detailSourceItem(ctx, scope, ThreadItemBodyInput{ThreadID: input.ThreadID, ItemID: input.ItemID})
	}
	if version.Generation < 1 || version.Revision < 1 || input.ItemID == "" {
		return ThreadItem{}, threadquery.ErrInvalidQuery
	}
	key := ThreadReadingKey{Kind: ThreadReadingItem, ID: input.ItemID}
	source, _, err := service.readingSource(ctx, scope, ThreadReadingPageInput{ThreadID: input.ThreadID, Parent: version.Parent, Generation: version.Generation, StartAt: &key, Direction: ThreadWindowAfter, Limit: 1}, false)
	if err != nil {
		return ThreadItem{}, err
	}
	if len(source.Nodes) != 1 || source.Nodes[0].Kind != string(key.Kind) || source.Nodes[0].ID != key.ID || source.Nodes[0].Role == "tool" || source.Nodes[0].Revision != version.Revision {
		return ThreadItem{}, threadquery.ErrRecordUnavailable
	}
	items, err := readingItems(ctx, source)
	if err != nil {
		return ThreadItem{}, err
	}
	return committedReadingItem(items, source.Nodes[0], source.LeafID)
}
