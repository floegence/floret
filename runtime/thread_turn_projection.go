package runtime

import (
	"fmt"
	"strings"

	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/sessionlifecycle"
	"github.com/floegence/floret/v7/internal/sessiontree"
)

// threadTurnProjection retains presentation facts and open waits, never journal
// messages. One append visits only its turn and semantic boundary dependencies.
type threadTurnProjection struct {
	lifecycle threadLifecycleProjection
	order     []string
	turns     map[string]*threadTurnFacts
	indices   map[string]int
}
type threadTurnFacts struct {
	turn              ThreadTurn
	lifecycle         sessionlifecycle.Projection
	terminal          *sessiontree.Entry
	runs              map[string]*threadTurnRunFacts
	waits             sessiontree.TurnWaits
	finalErr          error
	finalItems        map[string]bool
	intermediate      []string
	intermediateItems map[string]bool
	intermediateErr   error
}
type threadTurnRunFacts struct {
	pending []string
}

func (projection *threadTurnProjection) observe(entry sessiontree.Entry, itemForEntry func(string) (ThreadItem, bool)) error {
	projection.lifecycle.observe(entry)
	if projection.turns == nil {
		projection.turns = map[string]*threadTurnFacts{}
		projection.indices = map[string]int{}
	}
	facts := projection.turns[entry.TurnID]
	if facts == nil && entry.Type == sessiontree.EntryTurnMarker && entry.TurnStatus == sessiontree.TurnStarted {
		at, err := sessiontree.EntryOccurrenceTime(entry)
		if err != nil {
			return runtimeHostError(err)
		}
		facts = &threadTurnFacts{turn: ThreadTurn{TurnID: identity.TurnID(entry.TurnID), Kind: TurnKind(entry.Metadata[sessiontree.TurnKindMetadataKey]), StartedAt: at, FinalItemIDs: []string{}, segmented: entry.Metadata[sessiontree.ResponseSegmentsMetadataKey] == "1"}, runs: map[string]*threadTurnRunFacts{}}
		projection.turns[entry.TurnID] = facts
		projection.indices[entry.TurnID] = len(projection.order)
		projection.order = append(projection.order, entry.TurnID)
	}
	if facts == nil {
		return nil
	}
	facts.lifecycle.Observe(entry)
	facts.turn.RunID = projection.lifecycle.turns[entry.TurnID].runID
	at, err := sessiontree.EntryOccurrenceTime(entry)
	if err != nil {
		return runtimeHostError(err)
	}
	facts.waits.Observe(entry, at)
	if facts.turn.segmented {
		run := facts.runs[entry.RunID]
		if run == nil {
			run = &threadTurnRunFacts{}
			facts.runs[entry.RunID] = run
		}
		if entry.Type == sessiontree.EntryAssistantMessage && entry.Message.Kind != "control_signal" && (strings.TrimSpace(entry.Message.Content) != "" || entry.ProjectedText["content"].NonSpace) {
			item, found := itemForEntry(entry.ID)
			if !found || item.TurnID != facts.turn.TurnID || item.RunID.String() != entry.RunID || item.Kind != ThreadItemAssistant {
				facts.intermediateErr = fmt.Errorf("%w: intermediate response is outside its canonical turn", ErrAuthorityCorrupt)
			} else {
				run.pending = append(run.pending, item.ID)
			}
		}
		boundary := entry.Type == sessiontree.EntryToolCall && entry.Message.Kind != "control_signal" && entry.Message.Kind != session.MessageKindToolValidationError || entry.Type == sessiontree.EntryCustom && entry.Metadata["kind"] == sessiontree.HostedToolEntryKind || entry.Type == sessiontree.EntryTurnMarker && entry.TurnStatus == sessiontree.TurnSavePoint && entry.Metadata["reason"] == "context_continue"
		if boundary {
			for _, id := range run.pending {
				if !facts.intermediateItems[id] {
					if facts.intermediateItems == nil {
						facts.intermediateItems = map[string]bool{}
					}
					facts.intermediate = append(facts.intermediate, id)
					facts.intermediateItems[id] = true
				}
			}
			run.pending = nil
		}
	}
	if entry.Type == sessiontree.EntryTurnMarker && (entry.TurnStatus == sessiontree.TurnCompleted || entry.TurnStatus == sessiontree.TurnFailed || entry.TurnStatus == sessiontree.TurnAborted) {
		// Keep only the exact terminal facts used by presentation; no body or raw.
		terminal := sessiontree.Entry{Type: entry.Type, TurnID: entry.TurnID, RunID: entry.RunID, TurnStatus: entry.TurnStatus, CreatedAt: entry.CreatedAt, Metadata: map[string]string{}}
		for _, key := range []string{sessiontree.FinalResponseEntriesMetadataKey, sessiontree.OccurrenceTimeMetadataKey} {
			if value, ok := entry.Metadata[key]; ok {
				terminal.Metadata[key] = value
			}
		}
		facts.terminal = &terminal
	}
	return facts.refresh(projection.lifecycle.turns[entry.TurnID], itemForEntry)
}

func (facts *threadTurnFacts) refresh(lifecycle *threadLifecycleFacts, itemForEntry func(string) (ThreadItem, bool)) error {
	turn := &facts.turn
	turn.EndedAt, turn.Outcome = nil, nil
	turn.ElapsedMS, turn.WaitingMS, turn.WorkDurationMS = 0, 0, 0
	turn.FinalItemIDs = []string{}
	facts.finalItems = nil
	turn.FinalBoundaryComplete = false
	facts.finalErr = nil
	switch facts.lifecycle.Snapshot(sessionlifecycle.PhaseTurn).Status() {
	case sessionlifecycle.StatusCompleted:
		value := TurnOutcomeCompleted
		turn.Outcome = &value
	case sessionlifecycle.StatusFailed:
		value := TurnOutcomeFailed
		turn.Outcome = &value
	case sessionlifecycle.StatusInterrupted:
		value := TurnOutcomeInterrupted
		turn.Outcome = &value
	case sessionlifecycle.StatusCancelled:
		value := TurnOutcomeCancelled
		turn.Outcome = &value
	}
	turn.HasFailure = lifecycle.hasFailure(turn.Outcome)
	if facts.terminal != nil && turn.Outcome != nil {
		end, err := sessiontree.EntryOccurrenceTime(*facts.terminal)
		if err != nil {
			return runtimeHostError(err)
		}
		turn.EndedAt = &end
		turn.ElapsedMS = max(0, end.Sub(turn.StartedAt).Milliseconds())
		turn.WaitingMS = facts.waits.Duration(turn.StartedAt, end)
		turn.WorkDurationMS = turn.ElapsedMS - turn.WaitingMS
		refs, known, err := sessiontree.FinalResponseEntryIDs(*facts.terminal)
		if err != nil {
			facts.finalErr = err
			return nil
		}
		if known && turn.segmented && *turn.Outcome == TurnOutcomeCompleted {
			seen := map[string]bool{}
			var lastOrdinal uint64
			for _, ref := range refs {
				item, found := itemForEntry(ref)
				if !found || item.TurnID != turn.TurnID || item.RunID.String() != facts.terminal.RunID || item.Kind != ThreadItemAssistant || !threadItemHasText(item) || item.Ordinal < lastOrdinal {
					facts.finalErr = fmt.Errorf("%w: %w", ErrAuthorityCorrupt, sessiontree.ErrFinalResponseOwnership)
					break
				}
				if !seen[item.ID] {
					turn.FinalItemIDs = append(turn.FinalItemIDs, item.ID)
					if facts.finalItems == nil {
						facts.finalItems = map[string]bool{}
					}
					facts.finalItems[item.ID] = true
					seen[item.ID] = true
				}
				lastOrdinal = item.Ordinal
			}
			turn.FinalBoundaryComplete = true
		}
	}
	// Supersession is established within each source run, but survives later
	// executions of the same turn. Unconfirmed tails remain run-local pending.
	turn.IntermediateItemIDs = facts.intermediate
	return nil
}

// turnValue borrows immutable, append-only membership from the reducer. Only
// the actor installer may retain it; public snapshots clone at their boundary.
func (projection *threadTurnProjection) turnValue(id string) (ThreadTurn, bool, error) {
	facts, found := projection.turns[id]
	if !found {
		return ThreadTurn{}, false, nil
	}
	if facts.finalErr != nil {
		return ThreadTurn{}, true, facts.finalErr
	}
	turn := facts.turn
	if turn.segmented {
		if facts.intermediateErr != nil {
			return ThreadTurn{}, true, facts.intermediateErr
		}
		for _, id := range turn.FinalItemIDs {
			if facts.intermediateItems[id] {
				return ThreadTurn{}, true, fmt.Errorf("%w: intermediate and final response overlap", ErrAuthorityCorrupt)
			}
		}
	}
	return turn, true, nil
}

func (projection *threadTurnProjection) turnSnapshot(id string) (ThreadTurn, bool, error) {
	turn, found, err := projection.turnValue(id)
	if err != nil || !found {
		return ThreadTurn{}, found, err
	}
	return cloneThreadTurns([]ThreadTurn{turn})[0], true, nil
}

func (projection *threadTurnProjection) snapshot() ([]ThreadTurn, error) {
	out := make([]ThreadTurn, 0, len(projection.order))
	for _, id := range projection.order {
		turn, _, err := projection.turnSnapshot(id)
		if err != nil {
			return nil, err
		}
		out = append(out, turn)
	}
	return out, nil
}
