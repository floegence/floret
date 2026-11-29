package runtime

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/controlstate"
	"github.com/floegence/floret/v7/internal/sessiontree"
	"github.com/floegence/floret/v7/threadquery"
)

type ThreadReadingControlPageReader interface {
	ReadPublishedControlPage(context.Context, threadquery.Scope, ThreadReadingControlPageInput) (ThreadReadingControlPage, error)
}

type ThreadReadingControlSet string

const (
	ThreadReadingPending  ThreadReadingControlSet = "pending"
	ThreadReadingQueued   ThreadReadingControlSet = "queued"
	ThreadReadingRestored ThreadReadingControlSet = "restored"
)

type ThreadReadingControlVersion struct {
	ThreadID   identity.ThreadID       `json:"thread_id"`
	Set        ThreadReadingControlSet `json:"set"`
	Generation int64                   `json:"generation"`
	Revision   int64                   `json:"revision"`
}

type ThreadReadingControlCursor struct {
	ThreadReadingControlVersion
	Scope    string `json:"scope"`
	Position int64  `json:"position"`
}

type ThreadReadingControlPageInput struct {
	ThreadReadingControlVersion
	Cursor *ThreadReadingControlCursor `json:"cursor,omitempty"`
	Limit  int                         `json:"limit"`
}

type ThreadReadingControlPage struct {
	ThreadReadingControlVersion
	Interactions []ThreadInteraction         `json:"interactions,omitempty"`
	Queued       []QueuedInput               `json:"queued,omitempty"`
	Restored     []RestoredInput             `json:"restored,omitempty"`
	Next         *ThreadReadingControlCursor `json:"next,omitempty"`
}

func (service *threadRuntimeService) ReadPublishedControlPage(ctx context.Context, scope threadquery.Scope, input ThreadReadingControlPageInput) (ThreadReadingControlPage, error) {
	var empty ThreadReadingControlPage
	if err := service.authorizeBodyRead(ctx, scope, input.ThreadID); err != nil {
		return empty, err
	}
	reader, ok := service.host.store.repo.(interface {
		ReadPublishedControlPage(context.Context, string, string, int64, int64, int64, int) ([]sessiontree.ReadingControlSource, bool, error)
	})
	if !ok {
		return empty, ErrUnsupportedStoreCapability
	}
	after := int64(-1)
	digest := sessiontree.QueryScopeDigest(scope)
	if cursor := input.Cursor; cursor != nil {
		if cursor.ThreadReadingControlVersion != input.ThreadReadingControlVersion || cursor.Scope != digest || cursor.Position < 0 {
			return empty, threadquery.ErrCursorInvalid
		}
		after = cursor.Position
	}
	sources, more, err := reader.ReadPublishedControlPage(ctx, input.ThreadID.String(), string(input.Set), input.Generation, input.Revision, after, input.Limit)
	if err != nil {
		return empty, readingControlError(err)
	}
	return projectControlPage(ctx, input.ThreadReadingControlVersion, digest, sources, more)
}

func projectControlPage(ctx context.Context, version ThreadReadingControlVersion, digest string, sources []sessiontree.ReadingControlSource, more bool) (ThreadReadingControlPage, error) {
	var empty ThreadReadingControlPage
	result := ThreadReadingControlPage{ThreadReadingControlVersion: version}
	for _, source := range sources {
		if version.Set == ThreadReadingPending {
			interaction, err := publishedReadingInteraction(source.Entry)
			if err != nil || interaction.ID != source.ID || interaction.Resolved {
				return empty, errors.Join(ErrAuthorityCorrupt, err)
			}
			result.Interactions = append(result.Interactions, interaction)
		} else {
			var queued QueuedInput
			if err := json.Unmarshal(source.Entry.Payload, &queued); err != nil || queued.ID != source.ID {
				return empty, errors.Join(ErrAuthorityCorrupt, err)
			}
			if version.Set == ThreadReadingQueued {
				result.Queued = append(result.Queued, queued)
			} else {
				result.Restored = append(result.Restored, RestoredInput{ID: queued.ID, Input: queued.Input})
			}
		}
	}
	if more {
		result.Next = &ThreadReadingControlCursor{ThreadReadingControlVersion: version, Scope: digest, Position: sources[len(sources)-1].Position}
	}
	return result, ctx.Err()
}

func publishedReadingInteraction(entry sessiontree.Entry) (ThreadInteraction, error) {
	var result ThreadInteraction
	turn, run, err := threadRuntimeEntryIdentity(entry)
	if err != nil {
		return result, err
	}
	switch {
	case entry.Type == sessiontree.EntryInteractionAsked:
		if err := json.Unmarshal(entry.Payload, &result); err != nil || result.TurnID != turn || result.RunID != "" && result.RunID != run {
			return ThreadInteraction{}, errors.Join(ErrAuthorityCorrupt, err)
		}
		result.RunID = run
	case entry.Message.ControlSignal != nil:
		input, classification, err := waitingInputFromControlSignal(entry.Message.ControlSignal)
		if err != nil || classification != controlstate.WaitingInput {
			return ThreadInteraction{}, errors.Join(ErrAuthorityCorrupt, err)
		}
		result = ThreadInteraction{ID: entry.Message.ControlSignal.CallID, TurnID: turn, RunID: run, Kind: ThreadInteractionInput, Input: input}
	case entry.Type == sessiontree.EntryToolResult && entry.Message.ToolResult != nil && entry.Message.ToolResult.InputRequired != nil:
		interaction, err := toolInputInteraction(entry, map[string]bool{entry.ID: true})
		if err != nil {
			return result, err
		}
		result = *interaction
	default:
		return result, ErrAuthorityCorrupt
	}
	return result, nil
}
