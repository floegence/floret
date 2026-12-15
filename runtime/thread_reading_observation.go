package runtime

import (
	"context"
	"errors"
	"slices"

	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/sessiontree"
	"github.com/floegence/floret/v7/threadquery"
)

// ThreadReadingObserver opens a committed page and registers for subsequent
// changes to that thread. The context owns the subscription lifetime.
type ThreadReadingObserver interface {
	ObserveReading(context.Context, threadquery.Scope, identity.ThreadID, int) (ThreadReadingObservation, *ThreadUpdateSubscription, error)
}

// ThreadReadingObservation pairs a committed snapshot with a live watermark.
// Zero is the valid initial watermark of a thread with no resident execution.
type ThreadReadingObservation struct {
	Committed   ThreadReadingOpening `json:"committed"`
	ViewVersion uint64               `json:"view_version"`
	Drafts      []ThreadItem         `json:"drafts"`
	Execution   *ThreadRuntimeFacts  `json:"execution,omitempty"`
}

func (service *threadRuntimeService) ObserveReading(ctx context.Context, scope threadquery.Scope, id identity.ThreadID, limit int) (ThreadReadingObservation, *ThreadUpdateSubscription, error) {
	var result ThreadReadingObservation
	if err := service.authorizeBodyRead(ctx, scope, id); err != nil {
		return result, nil, err
	}
	stream, err := service.subscribeUpdates(ctx, map[string]bool{})
	if err != nil {
		return result, nil, err
	}
	accepted := false
	defer func() {
		if !accepted {
			stream.Close()
		}
	}()
	service.runtimesMu.Lock()
	actor := service.runtimes[id.String()]
	service.runtimesMu.Unlock()
	if actor == nil {
		result.Committed, err = service.openReading(ctx, scope, id, limit, nil, &readingJoin{})
		if err != nil {
			return ThreadReadingObservation{}, nil, err
		}
		service.runtimesMu.Lock()
		actor = service.runtimes[id.String()]
		if actor == nil {
			result.Drafts = []ThreadItem{}
			err = stream.acceptReading(ctx, id, result, nil)
		}
		service.runtimesMu.Unlock()
	}
	if actor != nil {
		actor.mu.Lock()
		result, err = service.observeResidentReading(ctx, scope, id, limit, actor, stream)
		actor.mu.Unlock()
	}
	if err != nil {
		return ThreadReadingObservation{}, nil, err
	}
	accepted = true
	return result, stream, nil
}

func (service *threadRuntimeService) observeResidentReading(ctx context.Context, scope threadquery.Scope, id identity.ThreadID, limit int, actor *threadRuntimeState, stream *ThreadUpdateSubscription) (ThreadReadingObservation, error) {
	var result ThreadReadingObservation
	switch {
	case actor.closed:
		return result, ErrHostClosed
	case actor.deleted || actor.deleting:
		return result, ErrThreadDeleted
	case actor.state.contextErr != nil:
		if err := actor.applyLocked(ctx, func() error { return service.recoverThreadProjection(ctx, actor) }); err != nil {
			return result, errors.Join(ErrThreadUpdateInvalidated, err)
		}
	}
	service.flushUpdateLocked(actor)
	facts := actor.runtimeFactsUpdate(actor.state.view.ViewVersion)
	if len(actor.readingDrafts) > threadDisplayPageItems {
		return result, threadquery.ErrSnapshotLimit
	}
	resident := sessiontree.ReadingResident{Leaf: facts.canonicalLeaf, Drafts: make([]string, 0, len(actor.readingDrafts))}
	for draftID := range actor.readingDrafts {
		resident.Drafts = append(resident.Drafts, draftID)
	}
	var join readingJoin
	opening, err := service.openReading(ctx, scope, id, limit, &resident, &join)
	if err != nil {
		return result, err
	}
	result = ThreadReadingObservation{Committed: opening, ViewVersion: actor.state.view.ViewVersion, Drafts: []ThreadItem{}}
	if result.ViewVersion > 0 {
		if facts.canonicalLeaf != opening.Page.LeafID && !join.ancestor || facts.TurnID != opening.TurnID || facts.RunID != opening.RunID {
			return ThreadReadingObservation{}, ErrThreadUpdateInvalidated
		}
		execution := facts.Facts
		if join.ancestor {
			execution.Activity, execution.TurnKind, execution.LastOutcome = opening.Activity, opening.TurnKind, opening.LastOutcome
			execution.Attention, execution.QueueCount = opening.Attention, opening.Queued
			execution.Cancellation, execution.Failure = opening.Cancellation, opening.Failure
			if opening.Activity != ThreadActivityActive || opening.Attention != (AttentionSummary{}) {
				execution.RunProgress = opening.RunProgress
			}
		}
		execution.RunProgress = cloneThreadRunProgress(execution.RunProgress)
		execution.Failure = cloneThreadTurnFailure(execution.Failure)
		execution.Cancellation = cloneThreadCancellation(execution.Cancellation)
		if outcome := execution.LastOutcome; outcome != nil {
			copy := *outcome
			execution.LastOutcome = &copy
		}
		result.Execution = &execution
		join.facts = execution
	}
	if opening.Activity == ThreadActivityActive && len(actor.readingDrafts) != 0 {
		input := readingObservationWindow(id)
		snapshot, err := actor.windowSnapshotContext(ctx, input)
		if err != nil {
			return ThreadReadingObservation{}, err
		}
		result.Drafts = slices.DeleteFunc(snapshot.Items, func(item ThreadItem) bool { return join.committed[item.ID] })
	}
	if join.ancestor {
		return result, stream.acceptReading(ctx, id, result, &join)
	}
	return result, stream.acceptReading(ctx, id, result, nil)
}

func (actor *threadRuntimeState) updateReadingDrafts() {
	if len(actor.observedItemIDs) == 0 {
		actor.readingDrafts = nil
		actor.readingDraftsMoved = false
		return
	}
	record := func(id string) {
		if actor.observedItemIDs[id] {
			if position := actor.itemIndexByID(id); position >= 0 {
				item := actor.state.view.Items[position]
				if item.Live || item.CanonicalOrdinal == 0 {
					if actor.readingDrafts == nil {
						actor.readingDrafts = make(map[string]int)
					}
					actor.readingDrafts[id] = position
					return
				}
			}
		}
		delete(actor.readingDrafts, id)
	}
	if actor.readingDraftsMoved || actor.mutations.order {
		for id := range actor.readingDrafts {
			record(id)
		}
		actor.readingDraftsMoved = false
	}
	for _, change := range actor.mutations.items {
		record(change.ItemID)
	}
}

func (actor *threadRuntimeState) readingDraftItems(limit int) ([]ThreadItem, error) {
	if len(actor.readingDrafts) > limit {
		return nil, threadquery.ErrSnapshotLimit
	}
	positions := make([]int, 0, len(actor.readingDrafts))
	for id, position := range actor.readingDrafts {
		if position < 0 || position >= len(actor.state.view.Items) || actor.state.view.Items[position].ID != id {
			return nil, ErrAuthorityCorrupt
		}
		positions = append(positions, position)
	}
	slices.Sort(positions)
	items := make([]ThreadItem, 0, len(positions))
	for _, position := range positions {
		items = append(items, actor.state.view.Items[position])
	}
	return items, nil
}

func readingObservationWindow(id identity.ThreadID) ThreadWindowInput {
	return normalizeWindowInput(ThreadWindowInput{ThreadID: id, ReadingTail: true, PreviewBytes: 512, ActivityFields: true})
}

func readingToolFacts(row sessiontree.ReadingPageNode) *ThreadReadingTool {
	return &ThreadReadingTool{Name: row.Tool, Builtin: string(row.Detail.Builtin), Status: row.Status, Facts: ThreadItemRangeFact(row.Detail.Facts), Renderer: row.Detail.Renderer, Action: row.Detail.Action, Operation: row.Detail.Operation, Label: row.Detail.Label, Description: row.Detail.Description, Goal: (*ThreadReadingGoalOperation)(row.Detail.Goal), TargetURL: row.Detail.TargetURL, Edit: (*ThreadReadingEdit)(row.Detail.Edit), WebSearch: (*ThreadReadingWebSearch)(row.Detail.WebSearch)}
}

func (service *threadRuntimeService) readingToolPreviews(thread identity.ThreadID, turn string) []sessiontree.ReadingToolHint {
	service.runtimesMu.Lock()
	actor := service.runtimes[thread.String()]
	service.runtimesMu.Unlock()
	if actor == nil {
		return nil
	}
	actor.mu.Lock()
	defer actor.mu.Unlock()
	if actor.state.turnID.String() != turn || actor.state.view.Activity != ThreadActivityActive || actor.closed || actor.deleted {
		return nil
	}
	var hints []sessiontree.ReadingToolHint
	for id, position := range actor.readingDrafts {
		if position < 0 || position >= len(actor.state.view.Items) {
			continue
		}
		item := actor.state.view.Items[position]
		if item.ID == id && item.RunID == actor.state.runID && item.TurnID == actor.state.turnID && item.Activity != nil && item.Activity.Status == "running" {
			hints = append(hints, sessiontree.ReadingToolHint{ID: id, Run: item.RunID.String(), At: item.Activity.StartedAtUnixMS})
		}
	}
	if position := actor.itemIndexByID(actor.recentReadingTool); position >= 0 {
		item := actor.state.view.Items[position]
		if item.RunID == actor.state.runID && item.TurnID == actor.state.turnID && item.Activity != nil && threadToolActivityTerminal(item.Activity.Status) {
			hints = append(hints, sessiontree.ReadingToolHint{ID: item.ID, Run: item.RunID.String(), At: item.Activity.StartedAtUnixMS, EndedMS: item.Activity.EndedAtUnixMS})
		}
	}
	return hints
}

func (subscription *ThreadUpdateSubscription) acceptReading(ctx context.Context, id identity.ThreadID, observation ThreadReadingObservation, join *readingJoin) error {
	subscription.mu.Lock()
	defer subscription.mu.Unlock()
	if subscription.closed {
		return subscription.closeErr
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	items := make(map[string]bool, len(observation.Drafts))
	for _, draft := range observation.Drafts {
		items[draft.ID] = true
	}
	subscription.readingOnly = true
	subscription.authorized[id.String()] = true
	input := readingObservationWindow(id)
	interest := threadWindowInterest{sourceInput: input, lifetime: newWindowInterestLifetime(), items: items, join: join, bodies: windowBodyLocators(observation.Drafts), tail: true, version: observation.ViewVersion, limit: input.Limit, activityFields: true}
	if join != nil {
		interest.committed = join.committed
	}
	subscription.windows = map[string]threadWindowInterest{id.String(): interest}
	return nil
}
