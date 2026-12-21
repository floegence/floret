package runtime

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/sessiontree"
)

// The actor may own complete current facts with a bounded item interval. It
// never exposes that interval as View or execution state. Explicit full reads
// hydrate the existing actor at the same leaf/version; there is no second actor.
func (service *threadRuntimeService) hydrateThreadWindow(ctx context.Context, input ThreadWindowInput, actor *threadRuntimeState) error {
	id := input.ThreadID
	if _, ok := service.host.store.repo.(sessiontree.WindowProjectionReader); !ok {
		return service.hydrateThreadView(ctx, id, actor)
	}
	var accepted *threadSourceProjection
	if err := actor.apply(ctx, func() error {
		accepted = actor.sourceWindow
		return nil
	}); err != nil {
		return err
	}
	interests := service.sourceWindowInterests(id)
	canonical, page, err := service.loadSourceWindowWithInterests(ctx, input, "", false, interests)
	if err != nil {
		return err
	}

	// Catch the first append without restarting preparation indefinitely. Execution
	// publishes through this actor; additional append-only growth does not make a
	// validated frozen baseline corrupt. Every later explicit read checks its
	// canonical tip again, including read-only hosts with no live observations.
	meta, err := service.ensureThread(ctx, id)
	if err != nil {
		return err
	}
	if meta.LeafID != page.leaf {
		canonical, page, err = service.loadSourceWindowWithInterests(ctx, input, "", false, interests)
		if err != nil {
			return err
		}
	}
	err = actor.apply(ctx, func() error {
		if actor.state.view.ViewVersion > 0 && (actor.sourceWindow == nil || actor.sourceWindow != accepted) {
			return nil
		}
		meta, err := service.ensureThread(ctx, id)
		if err != nil {
			return err
		}
		if meta.LeafID != page.leaf {
			// Validate ancestry, not equality with an independently sampled tip.
			// A branch replacement still rejects every source in the old path.
			reader, ok := service.host.store.repo.(sessiontree.PathWindowReader)
			if !ok || page.leaf == "" {
				return errCanonicalRefreshDiscarded
			}
			if _, err := reader.PathMetadataWindow(ctx, sessiontree.PathWindowOptions{ThreadID: id.String(), LeafID: page.leaf, Direction: sessiontree.PathWindowBefore, Limit: 1}); err != nil {
				return runtimeHostError(err)
			}
		}
		service.flushUpdateLocked(actor)
		changed := accepted == nil || accepted.leaf != page.leaf
		canonical.ViewVersion = actor.state.view.ViewVersion
		if changed {
			canonical.ViewVersion++
		}
		actor.state.view = canonical.ThreadView
		actor.state.turnID, actor.state.runID = canonical.TurnID, canonical.RunID
		page.input = normalizeWindowInput(input)
		actor.sourceWindow = &page
		actor.interactionIndex = nil
		actor.interactionTurnFirst = nil
		actor.normalizeRunProgress()
		actor.invalidateItemIndex()
		if changed {
			actor.markComponents(threadContextChanged | threadGoalChanged | threadParentEventsChanged | threadQueueChanged | threadInteractionsChanged | threadRestoredInputsChanged)
		}
		// Every interest already has its own prepared bounded interval.
		// Publication installs it without storage reads or membership changes.
		actor.mutations.order = changed && accepted != nil
		return nil
	})
	if err == nil && canonical.Activity == ThreadActivityActive && service.memberRecoveryOwner() == nil && service.host.requireExecution() == nil {
		// Recovery needs complete executable history. Hydrating the same actor at
		// the frozen leaf preserves its accepted version and window interests.
		go service.prepareActiveThreadWindow(id, actor)
	}
	return err
}

// The accepted display interval remains intact if complete recovery fails.
// Its observers must learn that live continuity stopped instead of waiting
// forever on a successful-looking active baseline. Explicit reads may retry.
func (service *threadRuntimeService) prepareActiveThreadWindow(id identity.ThreadID, actor *threadRuntimeState) {
	err := service.prepareThreadView(context.Background(), id, actor)
	service.reportActivePreparationError(id, err)
}

func (service *threadRuntimeService) reportActivePreparationError(id identity.ThreadID, err error) {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, ErrHostClosed) || errors.Is(err, ErrThreadDeleted) {
		return
	}
	err = fmt.Errorf("prepare active thread %s: %w", id, err)
	service.host.store.reportBackgroundError(err)
	service.invalidateThreadPresentation(id, err)
}

func (service *threadRuntimeService) invalidateThreadPresentation(id identity.ThreadID, err error) {
	service.mu.Lock()
	defer service.mu.Unlock()
	for subscription := range service.updateSubscribers {
		subscription.mu.Lock()
		affected := !subscription.windowed || subscription.authorized[id.String()]
		if affected && !subscription.closed {
			subscription.finishLocked(errors.Join(ErrThreadUpdateInvalidated, err))
			delete(service.updateSubscribers, subscription)
		}
		subscription.mu.Unlock()
	}
}

// Collect only accepted finite interests. Canonical membership and source facts
// for these readers are frozen in the same transaction as the next actor view.
func (service *threadRuntimeService) sourceWindowInterests(id identity.ThreadID) []sourceWindowRequest {
	service.mu.Lock()
	defer service.mu.Unlock()
	var result []sourceWindowRequest
	for sub := range service.updateSubscribers {
		sub.mu.Lock()
		interest, ok := sub.windows[id.String()]
		if ok && !sub.closed && !sub.readingOnly && interest.lifetime != nil {
			input := interest.sourceInput
			input.RequestID = ""
			result = append(result, sourceWindowRequest{input: input, lifetime: interest.lifetime})
		}
		sub.mu.Unlock()
	}
	return result
}

// advanceAdmission reads the admitted tail and current facts while preserving
// the accepted display interval. Ordinary append never replaces a subscriber's
// window; complete execution preparation promotes this same actor later.
func (service *threadRuntimeService) advanceAdmission(ctx context.Context, actor *threadRuntimeState) error {
	return service.advanceCommittedTail(ctx, actor, nil)
}

// A response can commit several tool calls before the first dispatch event.
// Install the batch at the same leaf in membership order. Otherwise the last
// call gets appended first and later observations cannot recover its position.
func (service *threadRuntimeService) advanceCommittedTail(ctx context.Context, actor *threadRuntimeState, entries []sessiontree.Entry) error {
	if actor.sourceWindow == nil && !actor.state.messageEditActive {
		return service.advanceCanonical(ctx, actor)
	}
	ids, sourceIDs := committedToolItems(entries)
	var read terminalCanonicalRead
	if err := service.readSourceTail(ctx, actor.threadID, ids, sourceIDs, &read); err != nil {
		return err
	}
	canonical := *read.full
	if len(ids) > 0 {
		// The companion windows allow missing alternatives. Every committed
		// call must nevertheless have exactly one member for this execution.
		for _, item := range read.observations {
			if item.TurnID != actor.state.turnID || item.RunID != actor.state.runID {
				return ErrAuthorityCorrupt
			}
		}
		if len(read.observations) != len(sourceIDs) {
			return ErrAuthorityCorrupt
		}
		// The tail can also be one of the selected calls. Keep the mounted
		// interval separate from the extra members used by the actor.
		for _, item := range canonical.Items {
			read.observations[item.ID] = item
		}
		canonical.Items = make([]ThreadItem, 0, len(read.observations))
		for _, item := range read.observations {
			canonical.Items = append(canonical.Items, item)
		}
		slices.SortFunc(canonical.Items, func(a, b ThreadItem) int { return cmp.Compare(a.Ordinal, b.Ordinal) })
	}
	// The terminal marker may arrive through the event sink before finishSend.
	// Keep the execution active until its observations settle in that transition.
	current := &actor.state.view
	if current.Activity == ThreadActivityActive && canonical.Activity == ThreadActivityIdle && current.TurnID == canonical.TurnID && current.RunID == canonical.RunID {
		return nil
	}
	return service.installSourceTail(actor, canonical, *read.source)
}

// The journal assigns a subsequent use of a call ID its own occurrence.
// Resolve both forms at the same leaf. A single call is already the tail.
func committedToolItems(entries []sessiontree.Entry) (ids []string, sourceIDs map[string]bool) {
	for _, entry := range entries {
		if entry.Type != sessiontree.EntryToolCall || entry.Message.Kind != session.MessageKindNormal {
			continue
		}
		if sourceIDs == nil {
			sourceIDs = make(map[string]bool)
		}
		first := threadToolSegmentID(identity.TurnID(entry.TurnID), entry.Message.ToolCallID)
		occurrence := sessiontree.ToolOccurrenceID(entry.ID)
		ids = append(ids, first, occurrence)
		sourceIDs[entry.ID] = true
	}
	if len(sourceIDs) < 2 {
		return nil, nil
	}
	return ids, sourceIDs
}

// installSourceTail preserves mounted history while advancing current facts.
// Admission and cancellation before execution share this bounded transition.
func (service *threadRuntimeService) installSourceTail(actor *threadRuntimeState, canonical canonicalThreadView, page threadSourceProjection) error {
	previous := &actor.state.view
	if canonical.Activity == ThreadActivityActive && previous.Activity == ThreadActivityActive && canonical.TurnID == previous.TurnID && canonical.RunID == previous.RunID {
		canonical.RunProgress = previous.RunProgress
	}
	if actor.state.messageEditActive {
		return service.installMessageEditSourceTail(actor, canonical, page)
	}
	items := append([]ThreadItem(nil), actor.state.view.Items...)
	for _, item := range canonical.Items {
		found := false
		for i := range items {
			if items[i].ID == item.ID {
				items[i], found = item, true
				if actor.observedItemIDs[item.ID] {
					actor.markItem(item.ID, ThreadItemReplaced)
					delete(actor.observedItemIDs, item.ID)
				}
				break
			}
		}
		if !found {
			items = append(items, item)
		}
	}
	turns := append([]ThreadTurn(nil), actor.state.view.Turns...)
	for _, turn := range canonical.Turns {
		found := false
		for i := range turns {
			if turns[i].TurnID == turn.TurnID {
				turns[i], found = turn, true
				break
			}
		}
		if !found {
			turns = append(turns, turn)
		}
	}
	canonical.Items, canonical.Turns = items, turns
	canonical.ViewVersion = actor.state.view.ViewVersion + 1
	actor.state.view = canonical.ThreadView
	actor.sourceWindow = &page
	actor.state.messageEditActive = false
	actor.interactionIndex = nil
	actor.interactionTurnFirst = nil
	actor.normalizeRunProgress()
	actor.invalidateItemIndex()
	actor.markComponents(threadContextChanged | threadGoalChanged | threadParentEventsChanged | threadTurnsChanged | threadQueueChanged | threadInteractionsChanged | threadRestoredInputsChanged)
	return nil
}

func editedTailPosition(items []ThreadItem, incoming ThreadItem) (int, error) {
	position := len(items)
	for index := len(items) - 1; index >= 0; index-- {
		previous := items[index]
		if previous.ID == incoming.ID {
			if position != len(items) || previous.Kind != incoming.Kind || previous.TurnID != incoming.TurnID || previous.RunID != incoming.RunID || previous.CanonicalOrdinal != 0 && previous.CanonicalOrdinal != incoming.CanonicalOrdinal {
				return 0, ErrAuthorityCorrupt
			}
			position = index
			continue
		}
		if previous.CanonicalOrdinal == 0 {
			continue
		}
		if incoming.Ordinal <= previous.Ordinal || incoming.CanonicalOrdinal <= previous.CanonicalOrdinal {
			return 0, ErrAuthorityCorrupt
		}
		break
	}
	return position, nil
}

func (service *threadRuntimeService) installMessageEditSourceTail(actor *threadRuntimeState, canonical canonicalThreadView, page threadSourceProjection) error {
	tailInteractions := canonical.Interactions
	applyThreadInteractionsToItems(canonical.Items, tailInteractions)
	items := actor.state.view.Items
	for _, item := range canonical.Items {
		if item.ID == "" || item.Ordinal == 0 || item.CanonicalOrdinal == 0 {
			return ErrAuthorityCorrupt
		}
		position, err := editedTailPosition(items, item)
		if err != nil {
			return err
		}
		if position < len(items) {
			previous := items[position]
			items[position] = item
			if actor.itemIndex != nil && position < actor.indexedItems {
				delete(actor.itemIndex, previous.ID)
				actor.itemIndex[item.ID] = position
			}
			if actor.interactionItems != nil {
				if previous.Interaction != nil {
					actor.removeInteractionItem(previous.Interaction.ID, previous.ID)
				}
				if item.Interaction != nil {
					actor.interactionItems[item.Interaction.ID] = append(actor.interactionItems[item.Interaction.ID], item.ID)
				}
			}
			actor.markItemSnapshot(item, ThreadItemReplaced)
			continue
		}
		items = append(items, item)
		if actor.itemIndex != nil && actor.indexedItems == position {
			actor.itemIndex[item.ID] = position
			actor.indexedItems++
		}
		if item.Interaction != nil {
			if actor.interactionItems == nil {
				actor.interactionItems = make(map[string][]string)
			}
			actor.interactionItems[item.Interaction.ID] = append(actor.interactionItems[item.Interaction.ID], item.ID)
		}
		actor.markItemSnapshot(item, ThreadItemAdded)
	}
	turns := actor.state.view.Turns
	for _, turn := range canonical.Turns {
		if len(turns) > 0 && turns[len(turns)-1].TurnID == turn.TurnID {
			turns[len(turns)-1] = turn
			continue
		}
		turns = append(turns, turn)
	}
	canonical.Items, canonical.Turns = items, turns
	canonical.Interactions = actor.state.view.Interactions
	canonical.ViewVersion = actor.state.view.ViewVersion + 1
	actor.state.view = canonical.ThreadView
	for _, interaction := range tailInteractions {
		actor.installInteraction(interaction, len(actor.state.view.Interactions))
	}
	actor.sourceWindow = &page
	actor.state.messageEditActive = canonical.Activity == ThreadActivityActive
	actor.normalizeRunProgress()
	actor.markComponents(threadContextChanged | threadGoalChanged | threadParentEventsChanged | threadTurnsChanged | threadQueueChanged | threadInteractionsChanged | threadRestoredInputsChanged)
	return nil
}
