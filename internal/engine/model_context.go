package engine

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/session/contextpolicy"
)

var ErrModelContextUnavailable = errors.New("model context unavailable")

const TurnHookContextKey = "floret.turn_hook"

// admitModelContext runs once at a logical request boundary, before budgets or
// provider preparation. Transport retries replay that prepared request unchanged.
func (e *Engine) admitModelContext(ctx context.Context, opts Options, history []session.Message) ([]session.Message, error) {
	snapshot := opts.toolSurface.modelContextSnapshot
	var note *session.ModelContextSection
	var enabled bool
	if opts.Steering != nil && opts.Steering.HookContext != nil {
		note, enabled = opts.Steering.HookContext()
	}
	if enabled {
		reserved := func(section session.ModelContextSection) bool { return section.Key == TurnHookContextKey }
		if snapshot == nil {
			previous := session.CurrentModelContext(history)
			if previous != nil && (note != nil || slices.ContainsFunc(previous.Sections, reserved)) {
				previous.Sections = slices.DeleteFunc(previous.Sections, reserved)
				snapshot = previous
			}
		} else if slices.ContainsFunc(snapshot.Sections, reserved) {
			return nil, fmt.Errorf("%w: reserved turn hook key", ErrModelContextUnavailable)
		} else if note != nil {
			snapshot = session.CloneModelContext(snapshot)
		}
		if note != nil {
			if snapshot == nil {
				snapshot = &session.ModelContextSnapshot{}
			}
			snapshot.Sections = append(snapshot.Sections, *note)
		}
	}
	next, err := session.NormalizeModelContext(snapshot)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrModelContextUnavailable, err)
	}
	if next == nil || session.EqualModelContext(session.CurrentModelContext(history), next) {
		return history, nil
	}
	message := session.Message{Role: session.User, Kind: session.MessageKindModelContext, ModelContextSnapshot: next}
	if opts.AdmitModelContext != nil {
		message, err = opts.AdmitModelContext(ctx, next)
		if err != nil {
			return nil, withFailureOrigin(err, FailureOriginStorage)
		}
	} else {
		message = e.stableMessage(opts.RunID, message)
	}
	if err := e.store.AppendTranscript(opts.RunID, message); err != nil {
		return nil, withFailureOrigin(err, FailureOriginStorage)
	}
	return append(history, message), nil
}

func modelContextEntryID(history []session.Message) string {
	for i := len(history) - 1; i >= 0; i-- {
		if history[i].ModelContextSnapshot != nil {
			return history[i].EntryID
		}
	}
	return ""
}

func modelContextFixedTokens(history []session.Message) int64 {
	snapshot := session.CurrentModelContext(history)
	if snapshot == nil {
		return 0
	}
	return contextpolicy.EstimateTextTokens(session.RenderModelContext(nil, snapshot)) + 8
}
