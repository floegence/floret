package sessiontree

import (
	"strings"

	"github.com/floegence/floret/v7/internal/session"
)

// ProviderContext is the selected journal and its model messages at one leaf.
// Execution preparation and compaction must use the same selection, including
// when Retry discards a checkpoint or retains a correction beyond its anchor.
// Entries may borrow the input path. Both are immutable for this projection.
type ProviderContext struct {
	Entries []Entry
	ContextReducer
}

func BuildProviderContext(path []Entry) (ProviderContext, error) {
	selected, err := retryProjectedContextPath(path)
	if err != nil {
		return ProviderContext{}, err
	}
	projection := ProviderContext{Entries: selected}
	if len(selected) >= 1024 {
		projection.messages = make([]session.Message, 0, min(len(selected), 256<<10))
	}
	if err := projection.Append(selected); err != nil {
		return ProviderContext{}, err
	}
	return projection, nil
}

// Context-only readers have already authenticated the entire event. A tool's
// rendered activity and duplicate serialized bytes are never provider input.
// Keep the full tool exchange, control signals, sources and retry boundaries.
func contextSource(entry Entry) Entry {
	if entry.Type == EntryToolCall || entry.Type == EntryToolResult {
		entry.Raw = ""
		entry.Message.Activity = nil
	}
	return entry
}

func (projection ProviderContext) PreviousCompaction() Entry {
	for i := len(projection.Entries) - 1; i >= 0; i-- {
		if projection.Entries[i].Type == EntryCompaction {
			return projection.Entries[i]
		}
	}
	return Entry{}
}

func (projection *ContextReducer) checkpoint(entry Entry, boundaries []resumeBoundary) ([]session.Message, error) {
	return projectCheckpointWithSource(projection.messages, entry, boundaries, func(id string) (session.Message, error) {
		return projection.users[id], nil
	})
}

// ContextReducer validates a forward-only canonical projection. It releases
// compacted message bodies after each checkpoint; only user sources needed by
// retained-user checkpoint references survive outside the current context.
// Retry selects a different path and must first use retryProjectedContextPath.
// This reducer is never a replacement for that selection boundary.
type ContextReducer struct {
	messages []session.Message
	users    map[string]session.Message
	steering steeringProjection
	controls ControlResultProjection
	// Projections through v14 rendered Resume retries as extra instructions.
	// Released checkpoints can name those exact IDs on either side of a cut.
	// Keep only their positions between messages while reading that history.
	resumeBoundaries []resumeBoundary
}

type resumeBoundary struct {
	id     string
	before int // number of model messages preceding this marker
}

func (projection *ContextReducer) Append(entries []Entry) error {
	for _, source := range entries {
		entry, err := projection.steering.observe(source)
		if err != nil {
			return err
		}
		redundant, err := projection.controls.Observe(entry)
		if err != nil {
			return err
		}
		if entry.Type == EntryCompaction {
			if err := projection.restoreCheckpoint(entry); err != nil {
				return err
			}
			continue
		}
		if isResumeStart(entry) && entry.Metadata[RetrySourceEntryIDMetadataKey] != "" {
			projection.resumeBoundaries = append(projection.resumeBoundaries, resumeBoundary{entry.ID, len(projection.messages)})
		}
		if redundant == "" {
			before := len(projection.messages)
			projection.messages, err = appendProviderVisible(projection.messages, entry)
			if err == nil {
				for _, message := range projection.messages[before:] {
					if message.Role == session.User {
						if projection.users == nil {
							projection.users = map[string]session.Message{}
						}
						if _, exists := projection.users[message.EntryID]; !exists {
							projection.users[message.EntryID] = message
						}
					}
				}
			}
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (projection *ContextReducer) restoreCheckpoint(entry Entry) error {
	next, err := projection.checkpoint(entry, projection.resumeBoundaries)
	if err != nil {
		return err
	}
	// The new summary replaces the head. Only anchors in the retained tail
	// can be referenced by a later checkpoint.
	first := len(projection.messages) - (len(next) - 1)
	for len(projection.resumeBoundaries) > 0 {
		marker := projection.resumeBoundaries[0]
		if marker.before > first || marker.id == entry.FirstKeptEntryID {
			break
		}
		projection.resumeBoundaries = projection.resumeBoundaries[1:]
	}
	for i := range projection.resumeBoundaries {
		projection.resumeBoundaries[i].before += 1 - first
	}
	projection.messages = next
	return nil
}

// Messages is owned by the reducer and remains valid until the next Append.
// Callers needing an independent snapshot must clone it.
func (projection *ContextReducer) Messages() []session.Message { return projection.messages }

// ModelContextReducer accepts canonical presentation sources with ordinary
// local tool arguments and result text omitted. Those fields do not participate
// in managed-context selection or checkpoint validation. Control-owned results,
// steering, summaries, retained users and Goal facts must remain complete.
// It uses the same context reducer, but exposes only managed facts: its partial
// messages can never escape as provider history.
type ModelContextReducer struct {
	context ContextReducer
}

func (projection *ModelContextReducer) Append(entries []Entry) error {
	return projection.context.Append(entries)
}

func (projection *ModelContextReducer) ModelContexts() []session.Message {
	var facts []session.Message
	for _, message := range projection.context.Messages() {
		if message.ModelContextSnapshot != nil {
			facts = append(facts, session.Message{EntryID: message.EntryID, ModelContextSnapshot: session.CloneModelContext(message.ModelContextSnapshot)})
		}
	}
	return facts
}

// ContextEntrySelection resolves only canonical identities and tool-pair
// metadata. It never treats body-free entries as provider messages. Complete
// selected entries must still pass ContextReducer before use.
func ContextEntrySelection(metadata []PathMetadata) ([]string, error) {
	// Without retry there is no alternate ordering to construct. Validate the
	// same identities and started-marker contract directly, avoiding two
	// complete Entry arrays for the common append-only path.
	ids := make([]string, len(metadata))
	seen := make(map[string]bool, len(metadata))
	hasRetry := false
	for i, item := range metadata {
		entry := item.Entry
		if strings.TrimSpace(entry.ID) == "" || seen[entry.ID] {
			return nil, ErrAuthorityCorrupt
		}
		seen[entry.ID] = true
		ids[i] = entry.ID
		if entry.Type == EntryTurnMarker && entry.TurnStatus == TurnStarted {
			source, err := CanonicalTurnRetrySourceForStartedEntry(entry)
			if err != nil {
				return nil, err
			}
			hasRetry = hasRetry || source != nil
		}
	}
	if !hasRetry {
		return ids, nil
	}
	path := make([]Entry, len(metadata))
	for i, item := range metadata {
		path[i] = item.Entry
	}
	selected, err := retryProjectedContextPath(path)
	if err != nil {
		return nil, err
	}
	ids = make([]string, len(selected))
	for i, entry := range selected {
		ids[i] = entry.ID
	}
	return ids, nil
}
