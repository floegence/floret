package runtime

import (
	"context"
	"errors"
	"slices"

	"github.com/floegence/floret/v7/identity"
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
		result.Committed, err = service.OpenThread(ctx, scope, id, limit)
		if err != nil {
			return ThreadReadingObservation{}, nil, err
		}
		service.runtimesMu.Lock()
		actor = service.runtimes[id.String()]
		if actor == nil {
			result.Drafts = []ThreadItem{}
			err = stream.acceptReading(ctx, id, result)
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
		return result, errors.Join(ErrThreadUpdateInvalidated, actor.state.contextErr)
	}
	service.flushUpdateLocked(actor)
	opening, err := service.OpenThread(ctx, scope, id, limit)
	if err != nil {
		return result, err
	}
	result = ThreadReadingObservation{Committed: opening, ViewVersion: actor.state.view.ViewVersion, Drafts: []ThreadItem{}}
	if result.ViewVersion > 0 {
		facts := actor.runtimeFactsUpdate(result.ViewVersion)
		if facts.canonicalLeaf != opening.Page.LeafID || facts.TurnID != opening.TurnID || facts.RunID != opening.RunID {
			return ThreadReadingObservation{}, ErrThreadUpdateInvalidated
		}
		execution := facts.Facts
		execution.RunProgress = cloneThreadRunProgress(execution.RunProgress)
		execution.Failure = cloneThreadTurnFailure(execution.Failure)
		execution.Cancellation = cloneThreadCancellation(execution.Cancellation)
		if outcome := execution.LastOutcome; outcome != nil {
			copy := *outcome
			execution.LastOutcome = &copy
		}
		result.Execution = &execution
	}
	if opening.Activity == ThreadActivityActive && len(actor.readingDrafts) != 0 {
		input := readingObservationWindow(id)
		snapshot, err := actor.windowSnapshotContext(ctx, input)
		if err != nil {
			return ThreadReadingObservation{}, err
		}
		result.Drafts = snapshot.Items
	}
	return result, stream.acceptReading(ctx, id, result)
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

func (subscription *ThreadUpdateSubscription) acceptReading(ctx context.Context, id identity.ThreadID, observation ThreadReadingObservation) error {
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
	subscription.windows = map[string]threadWindowInterest{id.String(): {sourceInput: input, lifetime: newWindowInterestLifetime(), items: items, bodies: windowBodyLocators(observation.Drafts), tail: true, version: observation.ViewVersion, limit: input.Limit, activityFields: true}}
	return nil
}
