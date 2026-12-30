package sessiontree

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/threadsqlite/member"
	"github.com/floegence/floret/v7/storage/spi"
	"slices"
)

func memberReadFacets(entry Entry) (string, int64, error) {
	var call string
	var flags int64
	groups, err := projectionSourceGroups(entry)
	if err != nil {
		if entry.Type != EntryInteractionAsked {
			return "", 0, err
		}
		flags |= member.WindowInteraction
	}
	for _, group := range groups {
		switch group.Kind {
		case "tool", "hosted":
			call = group.ID
		case "goal":
			flags |= member.WindowGoal
		case "window_turn":
			flags |= member.WindowTurn
		case "interaction", "parent_interaction", "input_batch":
			flags |= member.WindowInteraction
		}
	}
	if entry.Type == EntryMessageRevision {
		flags |= member.WindowGoal
	}
	kind := ThreadContextEntryKind(entry)
	if entry.Type == EntryMessageRevision || kind == ThreadContextPolicyEntryKind || kind == ThreadContextStatusEntryKind || kind == ThreadContextCompactionEntryKind || entry.Type == EntryTurnMarker && terminalTurnMarker(entry.TurnStatus) || runlessToolObservation(entry) {
		flags |= member.WindowContext
	}
	if entry.Message.ModelContextSnapshot != nil || entry.Type == EntryCompaction || entry.Type == EntrySteeringApplied || entry.Type == EntryTurnMarker && entry.TurnStatus == TurnStarted {
		flags |= member.WindowModel
	}
	if windowResponseBoundary(entry) {
		flags |= member.WindowResponse
	}
	if summarySourceCandidate(entry) {
		flags |= member.WindowSummary
	}
	return call, flags, nil
}

func visitMemberSelection(ctx context.Context, tx spi.ReadTx, meta ThreadMeta, leaf entryLocator, input member.SourceSelection, visit func(member.EntryEvent) (bool, error)) error {
	journal := member.From(tx)
	if journal == nil || journal.Thread() != meta.ID {
		return ErrInvalidThreadAuthority
	}
	if leaf.ID == "" {
		return nil
	}
	return journal.Sources(input, leaf.Ordinal, func(event member.EntryEvent) (bool, error) {
		if event.Depth < 1 || event.Number < event.Depth-1 {
			return false, ErrAuthorityCorrupt
		}
		if event.Kind == string(EntryHostWork) && (input.Call != "" || input.Output != "") && leaf.Depth != int64(leaf.Ordinal)+1 {
			// Activity and output may reference a retained terminal. No
			// other group receives facts from outside its active path.
			loc, err := readEntryLocator(tx, meta.ID, event.ID)
			if err != nil {
				return false, err
			}
			if event.Depth <= leaf.Depth {
				node, err := entryAncestor(ctx, tx, meta.ID, leaf, event.Depth)
				if err != nil {
					return false, err
				}
				if node.ID == event.ID {
					return visit(event)
				}
			}
			if _, err = revisionForSettlement(ctx, tx, meta.ID, leaf, loc); errors.Is(err, ErrEntryNotFound) && !errors.Is(err, ErrAuthorityCorrupt) {
				return false, nil
			} else if err != nil {
				return false, err
			}
			return visit(event)
		}
		if event.Depth > leaf.Depth {
			return false, nil
		}
		if leaf.Depth != int64(leaf.Ordinal)+1 {
			ancestor, err := entryAncestor(ctx, tx, meta.ID, leaf, event.Depth)
			if err != nil || ancestor.ID != event.ID {
				return false, err
			}
		}
		return visit(event)
	})
}

func visitMemberGroup(ctx context.Context, tx spi.ReadTx, meta ThreadMeta, leaf entryLocator, group projectionSourceGroup, visit func(Entry) error) error {
	selection := member.SourceSelection{Turn: group.Turn, Run: group.Run}
	switch group.Kind {
	case "tool", "hosted", "invocation":
		selection.Call = group.ID
	case "output":
		selection.Output = group.ID
	case "window_turn", "turn_boundary":
		selection.Flag = member.WindowTurn
	case "input_batch", "interaction", "parent_interaction", "input_ready", "steering":
		selection.ControlKind, selection.ControlKey = group.Kind, group.ID
	case "goal", "goal_version", "goal_review", "goal_mutation":
		selection.Flag = member.WindowGoal
	default:
		return ErrAuthorityCorrupt
	}
	return visitMemberSelection(ctx, tx, meta, leaf, selection, func(event member.EntryEvent) (bool, error) {
		entry, err := memberPathEntry(member.From(tx), event)
		if err != nil {
			return false, err
		}
		groups, err := projectionSourceGroups(entry)
		if err != nil {
			return false, err
		}
		if !slices.Contains(groups, group) {
			if selection.ControlKind != "" {
				return false, ErrAuthorityCorrupt
			}
			return false, nil
		}
		return false, visit(entry)
	})
}

func recordMemberControlSources(journal *member.Journal, event member.EntryEvent, entry Entry) error {
	if event.ViewFlags&member.WindowInteraction == 0 && entry.Type != EntrySteeringRequested && entry.Type != EntrySteeringApplied && entry.Type != EntrySteeringCancelled {
		return nil
	}
	groups, err := projectionSourceGroups(entry)
	if err != nil {
		if entry.Type == EntryInteractionAsked {
			return nil
		}
		return err
	}
	for _, group := range groups {
		switch group.Kind {
		case "input_batch", "interaction", "parent_interaction", "input_ready", "steering":
			if err := journal.AddControlSource(group.Kind, group.Turn, group.Run, group.ID, event.Number); err != nil {
				return err
			}
		}
	}
	return nil
}

func memberGoalRefs(journal *member.Journal, thread, id string) (goalSourceContext, error) {
	var refs goalSourceContext
	if journal.Thread() != thread {
		return refs, ErrInvalidThreadAuthority
	}
	if id == "" {
		return refs, nil
	}
	raw, exact, err := journal.GoalSources(id)
	if err != nil || raw == nil {
		return refs, err
	}
	if err := decodeCanonicalBodyJSON(raw, &refs); err != nil {
		return refs, errors.Join(ErrAuthorityCorrupt, err)
	}
	if !exact {
		refs.Invocation = nil
	}
	return refs, nil
}

func recordMemberGoal(ctx context.Context, tx spi.ReadTx, journal *member.Journal, entry Entry, ordinal int64) error {
	if !windowGoalSource(entry) && !(entry.Type == EntryToolCall && session.IsGoalTool(entry.Message)) {
		if entry.PathDepth == ordinal+1 {
			return nil
		}
		edge, err := journal.BranchEdge(entry.ID)
		if err != nil || !edge {
			return err
		}
	}
	refs, err := memberGoalRefs(journal, entry.ThreadID, entry.ParentID)
	if err != nil {
		return err
	}
	refs, err = deriveGoalSourceContext(ctx, tx, entry, refs)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(refs)
	if err != nil {
		return err
	}
	return journal.PutGoalSources(entry.ID, raw)
}

func memberSourceEntry(ctx context.Context, tx spi.ReadTx, meta ThreadMeta, id string) (Entry, error) {
	node, err := activeEntryLocator(ctx, tx, meta, id)
	if err != nil {
		return Entry{}, err
	}
	journal := member.From(tx)
	event, err := journal.Entry(id)
	if err != nil || event.Depth != node.Depth {
		return Entry{}, errors.Join(ErrAuthorityCorrupt, err)
	}
	return memberPathEntry(journal, event)
}
