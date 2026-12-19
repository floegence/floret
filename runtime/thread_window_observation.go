package runtime

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/sessiontree"
	"github.com/floegence/floret/v7/threadquery"
)

// ThreadWindowDirection selects an interval relative to a stable item identity.
type ThreadWindowDirection string

const (
	ThreadWindowBefore ThreadWindowDirection = "before"
	ThreadWindowAfter  ThreadWindowDirection = "after"
	ThreadWindowAround ThreadWindowDirection = "around"
)

// ThreadWindowInput moves the one reading interest for a thread on this
// subscription. Append preserves existing history anchors. A missing anchor
// fails explicitly; callers can request the available tail with no AnchorID.
type ThreadWindowInput struct {
	// ReadingTail observes pending controls and uncommitted items. Committed
	// content belongs to ReadPage; ReadingLeaf identifies canonical changes.
	ReadingTail bool `json:"reading_tail,omitempty"`
	// SkipRange reads beyond the maximal eligible canonical range at AnchorID.
	// Both endpoints remain selected. This is one explicit navigation operation;
	// the accepted interest retains identities and never repeats the skip.
	SkipRange *ThreadWindowRange `json:"skip_range,omitempty"`
	// RetainItemIDs joins protected rows to an interval in the same baseline.
	// The combined selection, including range endpoints, is limited to 150.
	RetainItemIDs []string `json:"retain_item_ids,omitempty"`
	// PreviewBytes bounds each item text prefix before source hydration. Zero
	// retains the published 64 KiB maximum; values must be 128..65536. The
	// aggregate window budget still applies. Omitted text keeps its body locator.
	PreviewBytes int `json:"preview_bytes,omitempty"`
	// IncludeSummary adds a summary captured with this explicit baseline.
	// Automatic replacements and live deltas do not repeat it.
	IncludeSummary bool `json:"include_summary,omitempty"`
	// AnchorOffset shifts a stable anchor by visible membership positions for
	// an around read. Zero keeps the existing identity behavior. The first
	// accepted baseline resolves this seek to an ordinary stable anchor; live
	// growth never re-applies its offset. It is not a journal byte/depth offset.
	AnchorOffset int `json:"anchor_offset,omitempty"`
	// RequestID is an optional opaque, request-local correlation token (up to
	// 128 bytes). Only this SetWindow baseline echoes it; automatic replacements
	// do not. It is never persisted, an identity, authorization or a version.
	RequestID string `json:"request_id,omitempty"`
	// ActivityFields omits hidden presentation bodies in favor of typed summary
	// facts. Details are resolved with ActivityStructure and ReadActivityField.
	// False retains the published complete/preview window behavior.
	ActivityFields bool `json:"activity_fields,omitempty"`
	// ItemIDs selects at most 150 exact visible identities instead of an interval.
	// It is mutually exclusive with AnchorID, Direction and Limit; order is canonical.
	ItemIDs   []string              `json:"item_ids,omitempty"`
	ThreadID  identity.ThreadID     `json:"thread_id"`
	AnchorID  string                `json:"anchor_id,omitempty"`
	Direction ThreadWindowDirection `json:"direction"`
	Limit     int                   `json:"limit,omitempty"`
}

// ThreadItemBody identifies complete text omitted from a bounded preview.
// A source is resolved through BodyManifest; a single field through ReadBody.
// Live text uses ReadLiveBody with its RunID and frozen Bytes extent.
// Control output Bytes measures the raw source; its preview retains the full
// view's whitespace trimming and empty-label presentation.
// Locators are associations, never grants. Full views leave this field nil.
type ThreadItemBody struct {
	RunID        identity.RunID  `json:"run_id,omitempty"`
	EntryID      string          `json:"entry_id,omitempty"`
	SourceID     string          `json:"source_id,omitempty"`
	Field        ThreadBodyField `json:"field"`
	Bytes        int             `json:"bytes"`
	PreviewBytes int             `json:"preview_bytes"`
}

// ThreadWindowSnapshot is a replaceable bounded item interval at ViewVersion.
// It is sent on the same subscription before any later delta. It introduces no
// second version, journal, lifecycle or independently advancing projection.
// Window replacement also replaces Turns with selected membership. Interactions
// contains all pending controls plus resolved controls in the accepted interval.
type ThreadWindowSnapshot struct {
	// SkippedRange is navigation metadata at this baseline's canonical leaf.
	// It is not a live aggregate; later updates do not refresh its counts.
	SkippedRange   *ThreadItemRange `json:"skipped_range,omitempty"`
	resolvedAnchor string
	// Summary is present only when explicitly requested. Its activity state and
	// preview are frozen at this ViewVersion; it requires no second host read.
	Summary *ThreadSummary `json:"summary,omitempty"`
	// RequestID correlates the explicit SetWindow that produced this baseline.
	RequestID string `json:"request_id,omitempty"`
	// ItemSelection declares a finite set; gaps between its items are intentional.
	ItemSelection     bool              `json:"item_selection,omitempty"`
	ThreadID          identity.ThreadID `json:"thread_id"`
	ViewVersion       uint64            `json:"view_version"`
	LeafID            string            `json:"leaf_id,omitempty"`
	AnchorUnavailable bool              `json:"anchor_unavailable,omitempty"`
	FirstItemID       string            `json:"first_item_id,omitempty"`
	LastItemID        string            `json:"last_item_id,omitempty"`
	HasBefore         bool              `json:"has_before"`
	HasAfter          bool              `json:"has_after"`
	Items             []ThreadItem      `json:"items"`
}

// ThreadWindowSource observes authorized lightweight facts for every scoped
// thread. Item details require SetWindow reading interest. Pending controls
// remain available regardless of the selected historical interval.
// Hosts must refresh authorization and close the subscription on revocation.
// This optional capability does not widen ThreadService or ThreadUpdateSource.
type ThreadWindowSource interface {
	SubscribeWindowUpdates(context.Context, threadquery.Scope) (*ThreadUpdateSubscription, error)
}

var _ ThreadWindowSource = (*threadRuntimeService)(nil)

func (service *threadRuntimeService) SubscribeWindowUpdates(ctx context.Context, scope threadquery.Scope) (*ThreadUpdateSubscription, error) {
	authorized, err := sessiontree.ValidateQueryScope(scope)
	if err != nil {
		return nil, err
	}
	return service.subscribeUpdates(ctx, authorized)
}

// SetWindow hydrates requested sources outside the execution actor, then atomically
// flushes earlier growth, queues the current baseline and installs its interest.
// Failed reads retain the prior accepted interest. Consume the same Next channel.
func (subscription *ThreadUpdateSubscription) SetWindow(ctx context.Context, scope threadquery.Scope, input ThreadWindowInput) error {
	if subscription == nil || subscription.service == nil || !subscription.windowed || subscription.factsOnly {
		return errors.New("bounded window subscription required")
	}
	if err := validateWindowSelection(input); err != nil {
		return err
	}
	return subscription.withWindowRead(ctx, input.ThreadID.String(), func(ctx context.Context, token *windowReadRequest) error {
		service := subscription.service
		if owner, ok := service.host.store.repo.(sessiontree.ForegroundReadOwner); ok {
			release, err := owner.BeginForegroundRead(ctx)
			if err != nil {
				return runtimeHostError(err)
			}
			defer release()
		}
		if err := service.authorizeBodyRead(ctx, scope, input.ThreadID); err != nil {
			return err
		}
		subscription.mu.Lock()
		allowed := subscription.authorized[input.ThreadID.String()]
		closed := subscription.closed
		readingOnly := subscription.readingOnly
		subscription.mu.Unlock()
		if readingOnly {
			return threadquery.ErrInvalidQuery
		}
		if closed {
			return ErrThreadUpdateInvalidated
		}
		if !allowed {
			return threadquery.ErrRecordUnavailable
		}
		if input.ReadingTail {
			reader, ok := service.host.store.repo.(interface{ SupportsReadingPages() bool })
			if !ok || !reader.SupportsReadingPages() {
				return ErrUnsupportedStoreCapability
			}
		}
		if _, err := service.ensureThread(ctx, input.ThreadID); err != nil {
			return err
		}
		if err := service.prepareThreadRead(ctx, input.ThreadID, service.runtime(input.ThreadID), true, input); err != nil {
			return err
		}
		return subscription.prepareActorWindow(ctx, service.runtime(input.ThreadID), normalizeWindowInput(input), token)
	})
}

func (subscription *ThreadUpdateSubscription) setActorWindow(ctx context.Context, actor *threadRuntimeState, input ThreadWindowInput) error {
	if err := validateWindowSelection(input); err != nil {
		return err
	}
	return subscription.withWindowRead(ctx, input.ThreadID.String(), func(ctx context.Context, token *windowReadRequest) error {
		return subscription.prepareActorWindow(ctx, actor, normalizeWindowInput(input), token)
	})
}

// ClearWindow releases detail interest without reconnecting workspace facts or
// cancelling the Agent. Existing queued detail is discarded to release memory.
func (subscription *ThreadUpdateSubscription) ClearWindow(threadID identity.ThreadID) {
	if subscription == nil {
		return
	}
	subscription.mu.Lock()
	defer subscription.mu.Unlock()
	if interest := subscription.windows[threadID.String()]; interest.lifetime != nil {
		interest.lifetime.cancel()
	}
	delete(subscription.windows, threadID.String())
	if read := subscription.windowReads[threadID.String()]; read != nil {
		read.cancel(ErrThreadUpdateInvalidated)
	}
	delete(subscription.windowReads, threadID.String())
	if queued := subscription.inflight; queued != nil && queued.update.ThreadID == threadID {
		queued.detailReleased = true
	}
	// A queued event may contain detail for the cleared window. Continuity is
	// retained by replacing only its detail fields, never semantic facts.
	count := len(subscription.updates)
	for range count {
		queued := <-subscription.updates
		if queued.update.ThreadID == threadID {
			queued.update = withoutWindowDetail(queued.update)
			queued.hydration = nil
			raw, _ := json.Marshal(queued.update)
			subscription.queuedBytes -= queued.bytes - len(raw)
			queued.bytes = len(raw)
		}
		subscription.updates <- queued
	}
}

type threadWindowInterest struct {
	sourceInput    ThreadWindowInput
	selection      []string
	lifetime       *windowInterestLifetime
	activityFields bool
	items          map[string]bool
	committed      map[string]bool
	join           *readingJoin
	bodies         map[string]ThreadItemBody
	tail           bool
	version        uint64
	anchor         string
	limit          int
}

func setWindowBounds(snapshot *ThreadWindowSnapshot) {
	snapshot.FirstItemID, snapshot.LastItemID = "", ""
	if len(snapshot.Items) > 0 {
		snapshot.FirstItemID = snapshot.Items[0].ID
		snapshot.LastItemID = snapshot.Items[len(snapshot.Items)-1].ID
	}
}

func boundedWindowItem(item ThreadItem, limit int) ThreadItem {
	bytes := len(item.Text)
	if item.textOmitted {
		bytes = item.textBytes
	}
	if item.Body != nil {
		bytes = item.Body.Bytes
	}
	if item.controlTextBytes > 0 {
		bytes = item.controlTextBytes
	}
	text, partial := boundedThreadText(item.Text, limit)
	item.Text = text
	if partial || item.Body != nil || item.textOmitted || item.controlTextBytes > limit {
		field := ThreadBodyContent
		if item.Kind == ThreadItemThinking {
			field = ThreadBodyReasoning
		}
		body := ThreadItemBody{Field: field, Bytes: bytes, PreviewBytes: len(text)}
		if item.Body != nil {
			body = *item.Body
			body.PreviewBytes = len(text)
		}
		if item.CanonicalOrdinal != 0 {
			if item.Kind == ThreadItemAssistant || item.Kind == ThreadItemThinking {
				body.SourceID = item.ID
			} else {
				body.EntryID = item.ID
			}
		} else if item.liveBody != nil || body.RunID != "" {
			body.SourceID, body.RunID = item.ID, item.RunID
		}
		item.Body = &body
	}
	// Private entry-assembly locators never belong to a window clone.
	item.sourceEntryIDs = nil
	return item
}

// projectWindowUpdate is called with subscription.mu and actor.mu held. Its
// work is proportional to the mutation and accepted interest, never history.
func (subscription *ThreadUpdateSubscription) projectWindowUpdate(actor *threadRuntimeState, update ThreadUpdate) (ThreadUpdate, bool) {
	if !subscription.authorized[update.ThreadID.String()] {
		return ThreadUpdate{}, false
	}
	interest, reading := subscription.windows[update.ThreadID.String()]
	if subscription.readingOnly {
		if !reading || update.ViewVersion <= interest.version {
			return ThreadUpdate{}, false
		}
		if update.ItemOrder != nil {
			drafts, err := actor.readingDraftItems(interest.limit)
			if err != nil {
				subscription.finishLocked(errors.Join(ErrThreadUpdateInvalidated, err))
				return ThreadUpdate{}, false
			}
			changes := make([]ThreadItemChange, 0, len(drafts)+len(interest.items))
			for id := range interest.items {
				if _, exists := actor.readingDrafts[id]; exists {
					continue
				}
				change := ThreadItemChange{Kind: ThreadItemRemoved, ItemID: id}
				if index := actor.itemIndexByID(id); index >= 0 {
					item := &actor.state.view.Items[index]
					if item.CanonicalOrdinal != 0 && !item.Live {
						change = ThreadItemChange{Kind: ThreadItemReplaced, ItemID: id, Item: item}
					}
				}
				changes = append(changes, change)
			}
			for index := range drafts {
				item := &drafts[index]
				changes = append(changes, ThreadItemChange{Kind: ThreadItemReplaced, ItemID: item.ID, Item: item})
			}
			update.Items, update.ItemOrder = changes, nil
		}
		update.ReadingChanged = update.ParentEvents != nil || update.Queue != nil || update.Interactions != nil || update.RestoredInputs != nil
		if snapshot := update.Context; snapshot != nil && snapshot.Value != nil {
			scalars := *snapshot.Value
			scalars.ModelContext, scalars.Compactions = nil, nil
			update.Context = &ThreadComponent[*ThreadContextSnapshot]{Value: &scalars}
		}
		update.ParentEvents, update.Queue, update.Interactions, update.RestoredInputs, update.Turns, update.ToolCallPreviews = nil, nil, nil, nil, nil, nil
	}
	items := update.Items
	reordered := update.ItemOrder != nil
	update.Items = nil
	update.ItemOrder = nil
	if !reading {
		if update.Interactions != nil {
			update.Interactions = &ThreadComponent[[]ThreadInteraction]{Value: actor.windowInteractions(nil)}
		}
		update.Turns = nil
		return update, true
	}
	if update.ViewVersion <= interest.version {
		return ThreadUpdate{}, false
	}
	if interest.sourceInput.ReadingTail {
		update.ReadingLeaf = update.canonicalLeaf
		if fence := interest.join; fence != nil {
			switch {
			case update.canonicalLeaf == fence.leaf || update.canonicalDepth > fence.depth:
				interest.join = nil
			case update.canonicalDepth == fence.depth:
				subscription.finishLocked(ErrThreadUpdateInvalidated)
				return ThreadUpdate{}, false
			default:
				progress := update.Facts.RunProgress
				update.ReadingLeaf, update.Facts = fence.leaf, fence.facts
				if update.Facts.Activity == ThreadActivityActive && update.Facts.Attention == (AttentionSummary{}) {
					update.Facts.RunProgress = progress
				}
				update.Context, update.Goal, update.ReadingChanged = nil, nil, false
			}
		}
	}
	if reordered {
		return subscription.replaceWindow(actor, update, interest)
	}
	for _, change := range items {
		if interest.committed[change.ItemID] {
			if change.Kind == ThreadItemRemoved || change.Item != nil && change.Item.CanonicalOrdinal != 0 && !change.Item.Live {
				delete(interest.committed, change.ItemID)
			}
			continue
		}
		wanted := interest.items[change.ItemID]
		if interest.sourceInput.ReadingTail && change.Item != nil {
			if change.Item.CanonicalOrdinal != 0 && !change.Item.Live {
				if wanted {
					delete(interest.items, change.ItemID)
					delete(interest.bodies, change.ItemID)
					update.Items = append(update.Items, ThreadItemChange{Kind: ThreadItemRemoved, ItemID: change.ItemID, DraftDisposition: ThreadDraftPublished})
				}
				continue
			}
			if !wanted && change.Kind == ThreadItemReplaced {
				change.Kind = ThreadItemAdded
			}
		}
		if !wanted && !(interest.tail && change.Kind == ThreadItemAdded) {
			continue
		}
		if change.Item != nil {
			item := actor.freezeWindowItem(*change.Item, windowTextLimit(interest.sourceInput), interest.activityFields)
			var err error
			if !interest.activityFields {
				item, err = actor.windowItemMode(context.Background(), item, windowTextLimit(interest.sourceInput), false)
			}
			if err != nil {
				subscription.finishLocked(ErrThreadUpdateInvalidated)
				return ThreadUpdate{}, false
			}
			change.Item = &item
		}
		if change.Kind == ThreadItemAppended && change.Append != nil {
			if body, truncated := interest.bodies[change.ItemID]; truncated {
				// The accepted preview is immutable. Advance its frozen source extent
				// without reading, cloning or encoding the same prefix again.
				body.Bytes = change.Append.OffsetBytes + len(change.Append.Text)
				change.Kind, change.Body, change.Append = ThreadItemBodyUpdated, &body, nil
			} else if index := actor.itemIndexByID(change.ItemID); index >= 0 && change.Append.OffsetBytes+len(change.Append.Text) > windowTextLimit(interest.sourceInput) {
				current := actor.state.view.Items[index]
				// A preceding coalesced batch can flush while the actor already
				// contains the next append. Freeze this batch's accepted extent.
				through := change.Append.OffsetBytes + len(change.Append.Text)
				if current.textOmitted {
					current.textBytes = through
				} else {
					current.Text = current.Text[:through]
				}
				item := actor.freezeWindowItem(current, windowTextLimit(interest.sourceInput), interest.activityFields)
				var err error
				if !interest.activityFields {
					item, err = actor.windowItemMode(context.Background(), item, windowTextLimit(interest.sourceInput), false)
				}
				if err != nil {
					subscription.finishLocked(ErrThreadUpdateInvalidated)
					return ThreadUpdate{}, false
				}
				change.Kind, change.Item, change.Append = ThreadItemReplaced, &item, nil
			}
		}
		if interest.bodies == nil {
			interest.bodies = make(map[string]ThreadItemBody)
		}
		if change.Item != nil {
			delete(interest.bodies, change.ItemID)
			if change.Item.Body != nil {
				interest.bodies[change.ItemID] = *change.Item.Body
			}
		} else if change.Body != nil {
			interest.bodies[change.ItemID] = *change.Body
		} else if change.Kind == ThreadItemRemoved {
			delete(interest.bodies, change.ItemID)
			if interest.sourceInput.ReadingTail {
				change.DraftDisposition = ThreadDraftWithdrawn
			}
		}
		update.Items = append(update.Items, change)
		if change.Kind == ThreadItemRemoved {
			delete(interest.items, change.ItemID)
		} else {
			interest.items[change.ItemID] = true
		}
	}
	if len(interest.items) > threadDisplayPageItems*threadDisplayPages {
		if subscription.readingOnly {
			subscription.finishLocked(ErrThreadUpdateInvalidated)
			return ThreadUpdate{}, false
		}
		return subscription.replaceWindow(actor, update, interest)
	}
	if update.Turns != nil {
		update.Turns = &ThreadComponent[[]ThreadTurn]{Value: actor.windowTurns(interest.items)}
	}
	if update.Interactions != nil {
		update.Interactions = &ThreadComponent[[]ThreadInteraction]{Value: actor.windowInteractions(interest.items)}
	}
	interest.version = update.ViewVersion
	subscription.windows[update.ThreadID.String()] = interest
	return update, true
}

// windowBaseline explicitly snapshots control components. takeUpdate only
// contains this mutation's mask and cannot serve as an initial baseline.
func (actor *threadRuntimeState) windowBaseline() ThreadUpdate {
	update := actor.runtimeFactsUpdate(actor.state.view.ViewVersion)
	view := actor.state.view
	update.Items, update.ItemOrder = nil, nil
	update.Context = &ThreadComponent[*ThreadContextSnapshot]{Value: view.Context}
	update.Goal = &ThreadComponent[*ThreadGoal]{Value: view.Goal}
	update.ParentEvents = &ThreadComponent[*ParentEventPage]{Value: view.ParentEvents}
	update.Queue = &ThreadComponent[[]QueuedInput]{Value: view.Queue}
	update.Interactions = &ThreadComponent[[]ThreadInteraction]{Value: actor.windowInteractions(nil)}
	update.ToolCallPreviews = &ThreadComponent[[]ThreadToolCallPreview]{Value: view.ToolCallPreviews}
	update.RestoredInputs = &ThreadComponent[[]RestoredInput]{Value: view.RestoredInputs}
	return update
}

func (actor *threadRuntimeState) windowSnapshot(input ThreadWindowInput) (ThreadWindowSnapshot, error) {
	return actor.windowSnapshotContext(context.Background(), input)
}

func (actor *threadRuntimeState) windowSnapshotContext(ctx context.Context, input ThreadWindowInput) (ThreadWindowSnapshot, error) {
	input = normalizeWindowInput(input)
	selected, before, after, err := actor.selectWindowItems(input)
	if err != nil {
		return ThreadWindowSnapshot{}, err
	}
	previewLimit := min(threadDisplayTextBytes, threadDisplayPreviewBytes/max(1, len(selected))-3, windowTextLimit(input))
	items, err := actor.cloneWindowItemsMode(ctx, selected, previewLimit, input.ActivityFields)
	if err != nil {
		return ThreadWindowSnapshot{}, err
	}
	if !input.ActivityFields {
		for i, item := range items {
			items[i], err = actor.windowItemMode(ctx, item, previewLimit, false)
			if err != nil {
				return ThreadWindowSnapshot{}, err
			}
		}
	}
	snapshot := ThreadWindowSnapshot{ThreadID: actor.state.view.ThreadID, ViewVersion: actor.state.view.ViewVersion, HasBefore: before, HasAfter: after, Items: items, ItemSelection: input.ItemIDs != nil}
	if actor.canonical != nil {
		snapshot.LeafID = actor.canonical.leafID
	}
	snapshot.resolvedAnchor = actor.resolvedWindowAnchor(input)
	return boundWindowSnapshot(snapshot, input)
}

func boundWindowSnapshot(snapshot ThreadWindowSnapshot, input ThreadWindowInput) (ThreadWindowSnapshot, error) {
	direction := input.Direction
	if direction == "" {
		direction = ThreadWindowBefore
	}
	for {
		setWindowBounds(&snapshot)
		raw, err := json.Marshal(snapshot)
		if err != nil {
			return ThreadWindowSnapshot{}, err
		}
		if len(raw) <= threadDisplayPageBytes {
			return snapshot, nil
		}
		changed := false
		for i, item := range snapshot.Items {
			if len(item.Text) > 128 {
				snapshot.Items[i] = boundedWindowItem(item, max(128, len(item.Text)/2))
				changed = true
			}
		}
		if changed {
			continue
		}
		if input.ReadingTail || snapshot.ItemSelection || len(snapshot.Items) <= 1 {
			return ThreadWindowSnapshot{}, errors.New("thread window metadata exceeds display budget")
		}
		// Keep an around target even when its neighbors have large metadata.
		removeFirst := direction == ThreadWindowBefore
		if direction == ThreadWindowAround {
			anchor := -1
			target := snapshot.resolvedAnchor
			if target == "" && input.AnchorOffset == 0 {
				target = input.AnchorID
			}
			for i, item := range snapshot.Items {
				if item.ID == target {
					anchor = i
					break
				}
			}
			if anchor < 0 {
				return ThreadWindowSnapshot{}, errThreadWindowAnchorUnavailable
			}
			removeFirst = anchor >= len(snapshot.Items)/2
		}
		if removeFirst {
			snapshot.Items = snapshot.Items[1:]
			snapshot.HasBefore = true
		} else {
			snapshot.Items = snapshot.Items[:len(snapshot.Items)-1]
			snapshot.HasAfter = true
		}
	}
}

func (subscription *ThreadUpdateSubscription) replaceWindow(actor *threadRuntimeState, update ThreadUpdate, interest threadWindowInterest) (ThreadUpdate, bool) {
	input := interest.sourceInput
	input.RequestID = ""
	if interest.tail {
		input.AnchorID, input.Direction = "", ThreadWindowBefore
	}
	if interest.selection != nil {
		input = ThreadWindowInput{ThreadID: update.ThreadID, PreviewBytes: interest.sourceInput.PreviewBytes, ActivityFields: interest.activityFields, ItemIDs: []string{}}
		for _, id := range interest.selection {
			if actor.itemIndexByID(id) >= 0 {
				input.ItemIDs = append(input.ItemIDs, id)
			}
		}
	}
	var snapshot ThreadWindowSnapshot
	var turns []ThreadTurn
	var interactions []ThreadInteraction
	var err error
	if actor.sourceWindow != nil {
		frozen, ok := actor.sourceWindow.companions[interest.lifetime]
		if !ok {
			err = ErrThreadUpdateInvalidated
		} else {
			snapshot, err = frozen.snapshot, frozen.err
			if err == nil {
				// Preparation handles the expensive selection outside the actor.
				// Bind the actual version before the final budget check, without
				// rejecting exact selections for a hypothetical larger version.
				snapshot.Items = cloneThreadItems(snapshot.Items)
				snapshot.ViewVersion = actor.state.view.ViewVersion
				snapshot, err = boundWindowSnapshot(snapshot, frozen.input)
				if err == nil {
					turns = selectedWindowTurns(snapshot.Items, frozen.turns)
					interactions = selectedWindowInteractions(snapshot.Items, frozen.interactions)
				}
			}
		}
	} else if !interest.tail && interest.selection == nil && actor.itemIndexByID(interest.anchor) < 0 {
		err = errThreadWindowAnchorUnavailable
	} else if input.ItemIDs != nil && len(input.ItemIDs) == 0 {
		snapshot = ThreadWindowSnapshot{ThreadID: update.ThreadID, ViewVersion: actor.state.view.ViewVersion, ItemSelection: true, Items: []ThreadItem{}}
	} else {
		snapshot, err = actor.publicationWindowSnapshot(input)
	}
	if actor.sourceWindow == nil && errors.Is(err, errThreadWindowAnchorUnavailable) {
		snapshot, err = actor.publicationWindowSnapshot(ThreadWindowInput{ThreadID: update.ThreadID, PreviewBytes: interest.sourceInput.PreviewBytes, Limit: interest.limit, ActivityFields: interest.activityFields})
		snapshot.AnchorUnavailable = true
	}
	if err != nil {
		subscription.finishLocked(errors.Join(ErrThreadUpdateInvalidated, err))
		return ThreadUpdate{}, false
	}
	interest.items = make(map[string]bool, len(snapshot.Items))
	for _, item := range snapshot.Items {
		interest.items[item.ID] = true
	}
	// A flushed coalesced batch may precede the actor's current mutation. The
	// replacement freezes the current complete baseline, and later publication
	// at or below it is ignored. Never label current geometry with an old version.
	base := update.BaseVersion
	update = actor.windowBaseline()
	if input.ReadingTail {
		update.ReadingLeaf = snapshot.LeafID
	}
	update.BaseVersion = base
	interest.bodies = windowBodyLocators(snapshot.Items)
	interest.anchor, interest.version = snapshot.FirstItemID, snapshot.ViewVersion
	subscription.windows[update.ThreadID.String()] = interest
	update.Items, update.ItemOrder = nil, nil
	update.Window = &ThreadComponent[*ThreadWindowSnapshot]{Value: &snapshot}
	if actor.sourceWindow == nil {
		turns, interactions = actor.windowTurns(interest.items), actor.windowInteractions(interest.items)
	}
	update.Turns = &ThreadComponent[[]ThreadTurn]{Value: turns}
	update.Interactions = &ThreadComponent[[]ThreadInteraction]{Value: interactions}
	return update, true
}

// Window-local locators describe accepted truncated previews only. They never
// retain source text and have the same budget as the accepted window.
func windowBodyLocators(items []ThreadItem) map[string]ThreadItemBody {
	bodies := make(map[string]ThreadItemBody)
	for _, item := range items {
		if item.Body != nil {
			bodies[item.ID] = *item.Body
		}
	}
	return bodies
}
