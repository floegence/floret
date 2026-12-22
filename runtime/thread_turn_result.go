package runtime

import (
	"context"
	"strings"
	"unicode/utf8"

	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/sessiontree"
	"github.com/floegence/floret/v7/threadquery"
)

// ThreadTurnResultReader reads the turn admitted by an exact opening execution
// on the active path. Hosts must authorize each read. No work is admitted.
type ThreadTurnResultReader interface {
	ReadTurnResult(context.Context, threadquery.Scope, ThreadExecutionTarget) (ThreadTurnResult, error)
}

// ThreadTurnResult identifies the latest execution of the selected turn. RunID
// may differ from its opening run after an interaction. Outcome is nil until
// settlement. Only confirmed final responses contribute to the 1024-rune preview.
type ThreadTurnResult struct {
	ThreadID              identity.ThreadID `json:"thread_id"`
	TurnID                identity.TurnID   `json:"turn_id"`
	RunID                 identity.RunID    `json:"run_id"`
	Outcome               *TurnOutcome      `json:"outcome,omitempty"`
	FinalBoundaryComplete bool              `json:"final_boundary_complete"`
	FinalItemIDs          []string          `json:"final_item_ids"`
	FinalPreview          string            `json:"final_preview,omitempty"`
}

var _ ThreadTurnResultReader = (*threadRuntimeService)(nil)

func (s *threadRuntimeService) ReadTurnResult(ctx context.Context, scope threadquery.Scope, target ThreadExecutionTarget) (ThreadTurnResult, error) {
	selected, err := s.readAdmittedTurn(ctx, scope, target)
	if err != nil {
		return ThreadTurnResult{}, err
	}
	entries := make([]sessiontree.Entry, 0, len(selected.Entries))
	for _, fact := range selected.Entries {
		if fact.Entry.TurnID == selected.TurnID {
			entries = append(entries, fact.Entry)
		}
	}
	// Use the canonical presentation reducers, including segmented message
	// membership and terminal run ownership, independently of display windows.
	items, _, err := threadRuntimeItemsFromEntries(entries)
	if err != nil {
		return ThreadTurnResult{}, err
	}
	turns, err := threadRuntimeTurnsFromEntries(entries, items)
	if err != nil {
		return ThreadTurnResult{}, err
	}
	if len(turns) != 1 || turns[0].TurnID != target.TurnID {
		return ThreadTurnResult{}, ErrAuthorityCorrupt
	}
	turn := turns[0]
	result := ThreadTurnResult{ThreadID: target.ThreadID, TurnID: turn.TurnID, RunID: turn.RunID, Outcome: turn.Outcome, FinalBoundaryComplete: turn.FinalBoundaryComplete, FinalItemIDs: turn.FinalItemIDs}
	var preview strings.Builder
	remaining := 1024
	index := 0
	for _, item := range items {
		if remaining == 0 || index == len(turn.FinalItemIDs) {
			break
		}
		if item.ID != turn.FinalItemIDs[index] {
			continue
		}
		part := truncateThreadSummaryPreview(item.Text, remaining)
		preview.WriteString(part)
		remaining -= utf8.RuneCountInString(part)
		index++
	}
	result.FinalPreview = preview.String()
	return result, nil
}
