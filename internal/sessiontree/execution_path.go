package sessiontree

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/threadsqlite/member"
	"github.com/floegence/floret/v7/storage/spi"
)

type ExecutionPath struct {
	LeafID      string
	Preparation []Entry
	Messages    []session.Message
	Sources     int
	Context     ThreadContextSnapshot
}

var ErrExecutionContextSnapshot = errors.New("execution context snapshot unavailable")

func (repo *BackendRepo) ReadExecutionPath(ctx context.Context, threadID string) (ExecutionPath, error) {
	var path ExecutionPath
	err := repo.canonicalThreadView(ctx, threadID, func(tx spi.ReadTx, meta ThreadMeta) error {
		path.LeafID = meta.LeafID
		journal := member.From(tx)
		if journal == nil {
			return ErrUnsupportedStoreCapability
		}
		if err := path.readMemberHistory(journal, meta.LeafID); err != nil {
			return err
		}
		projection, err := readStoredContextProjection(ctx, newProjectionSourceTx(tx), meta)
		if err == nil {
			path.Context, err = projection.Snapshot(time.Time{})
		}
		if err != nil {
			return errors.Join(ErrExecutionContextSnapshot, err)
		}
		return nil
	}, func(*MemoryRepo) error {
		return ErrUnsupportedStoreCapability
	})
	if err != nil {
		return ExecutionPath{}, err
	}
	return path, nil
}

func (path *ExecutionPath) observePreparation(entry Entry) {
	if isPreparationEntry(entry) {
		path.Preparation = append(path.Preparation, entry)
	}
}

func isPreparationEntry(entry Entry) bool {
	switch entry.Type {
	case EntryMessageRevision, EntryGoalContext, EntryTurnMarker:
		return true
	default:
		return false
	}
}

func (path *ExecutionPath) readMemberHistory(journal *member.Journal, leaf string) error {
	var modelPath []member.EntryEvent
	hasCheckpoint, err := journal.VisitModelPathFromLatestCompaction(leaf, func(event member.EntryEvent) error {
		modelPath = append(modelPath, event)
		return nil
	})
	if err != nil {
		return err
	}
	if hasCheckpoint {
		return path.readCheckpointMemberHistory(journal, leaf, modelPath)
	}
	return path.readCompleteMemberHistory(journal, modelPath)
}

func (path *ExecutionPath) readCompleteMemberHistory(journal *member.Journal, modelPath []member.EntryEvent) error {
	type deferredSource struct {
		event member.EntryEvent
		data  *memberEntryData
	}
	deferred := map[string]deferredSource{}
	controlCalls := map[controlCallIdentity]bool{}
	entries := make([]Entry, 0, len(modelPath))
	for _, event := range modelPath {
		data, err := readMemberEntryData(journal, event)
		if err != nil {
			return err
		}
		message := data.Facts.Message
		key := controlCallIdentity{journal.Thread(), event.Turn, event.Run, message.ToolCallID}
		if event.Kind == string(EntryToolCall) && message.ControlSignal != nil {
			controlCalls[key] = true
		}
		var entry Entry
		content := data.Bodies["content"]
		if event.Kind == string(EntryToolResult) && content.Object != 0 && message.Role == session.Tool && message.Kind == "" && message.ControlSignal == nil && !controlCalls[key] && !session.IsGoalTool(message) {
			entry, err = memberPathEntryData(journal, event, data)
			deferred[event.ID] = deferredSource{event, data}
		} else {
			entry, err = restoreMemberEntry(journal, event, data)
		}
		if err != nil {
			return err
		}
		entries = append(entries, entry)
		path.observePreparation(entry)
	}
	path.Sources = len(entries)
	var err error
	path.Messages, err = BuildContextChecked(entries, ContextOptions{})
	if err != nil {
		return err
	}
	for index, message := range path.Messages {
		source, ok := deferred[message.EntryID]
		if !ok {
			continue
		}
		entry, err := restoreMemberEntry(journal, source.event, source.data)
		if err != nil {
			return err
		}
		complete, err := appendProviderVisible(nil, entry)
		if err != nil {
			return err
		}
		if len(complete) != 1 || complete[0].EntryID != message.EntryID || complete[0].Role != session.Tool {
			return ErrAuthorityCorrupt
		}
		path.Messages[index] = complete[0]
	}
	return nil
}

func (path *ExecutionPath) readCheckpointMemberHistory(journal *member.Journal, leaf string, modelPath []member.EntryEvent) error {
	if len(modelPath) == 0 || modelPath[0].Kind != string(EntryCompaction) {
		return ErrAuthorityCorrupt
	}
	checkpointEvent := modelPath[0]
	checkpoint, err := materializeMemberEntry(journal, checkpointEvent)
	if err != nil || checkpoint.Type != EntryCompaction || checkpoint.CompactedThroughEntryID == "" || checkpoint.ParentID == "" {
		return errors.Join(ErrAuthorityCorrupt, err)
	}
	for _, event := range modelPath[1:] {
		if event.Kind == string(EntryCompaction) {
			return ErrAuthorityCorrupt
		}
	}
	cut, err := journal.Entry(checkpoint.CompactedThroughEntryID)
	if err != nil {
		return errors.Join(ErrAuthorityCorrupt, err)
	}
	if err := requireMemberAncestor(journal, checkpoint.ParentID, cut); err != nil {
		return err
	}

	sourceIDs := make(map[string]bool, len(modelPath))
	for _, event := range modelPath {
		sourceIDs[event.ID] = true
	}
	sourceIDs[cut.ID] = true
	var tailEvents []member.EntryEvent
	if checkpoint.FirstKeptEntryID != "" {
		first, err := journal.Entry(checkpoint.FirstKeptEntryID)
		if err != nil || first.Depth <= cut.Depth || !first.ModelInput {
			return errors.Join(ErrAuthorityCorrupt, err)
		}
		if err := requireMemberAncestor(journal, checkpoint.ParentID, first); err != nil {
			return err
		}
		if err := journal.VisitModelPathRange(checkpoint.ParentID, checkpoint.FirstKeptEntryID, func(event member.EntryEvent) error {
			tailEvents = append(tailEvents, event)
			return nil
		}); err != nil {
			return errors.Join(ErrAuthorityCorrupt, err)
		}
		if len(tailEvents) == 0 || tailEvents[0].ID != checkpoint.FirstKeptEntryID {
			return ErrAuthorityCorrupt
		}
	}

	tailEntries := make([]Entry, 0, len(tailEvents))
	for _, event := range tailEvents {
		sourceIDs[event.ID] = true
		entry, err := materializeMemberEntry(journal, event)
		if err != nil {
			return err
		}
		if entry.Type == EntryCompaction {
			return ErrAuthorityCorrupt
		}
		tailEntries = append(tailEntries, entry)
	}
	postEntries := make([]Entry, 0, len(modelPath)-1)
	for _, event := range modelPath[1:] {
		entry, err := materializeMemberEntry(journal, event)
		if err != nil {
			return err
		}
		postEntries = append(postEntries, entry)
	}

	dependencies, err := retainedSteeringDependencies(journal, checkpoint.ParentID, tailEntries)
	if err != nil {
		return err
	}
	postDependencies, err := retainedSteeringDependencies(journal, checkpoint.ParentID, postEntries)
	if err != nil {
		return err
	}
	for _, dependency := range dependencies {
		sourceIDs[dependency.ID] = true
	}
	selected := append(dependencies, tailEntries...)
	slices.SortFunc(selected, func(first, second Entry) int {
		if first.PathDepth < second.PathDepth {
			return -1
		}
		if first.PathDepth > second.PathDepth {
			return 1
		}
		return 0
	})
	currentRetry, err := currentPathNeedsRetrySourceValidation(journal, leaf)
	if err != nil {
		return err
	}
	if currentRetry {
		return path.readCompleteMemberPath(journal, leaf)
	}

	var projection ContextReducer
	if err := projection.Append(selected); err != nil {
		return err
	}
	tailMessages := session.CloneMessages(projection.Messages())
	if checkpoint.FirstKeptEntryID == "" && len(tailMessages) != 0 || checkpoint.FirstKeptEntryID != "" && (len(tailMessages) == 0 || tailMessages[0].EntryID != checkpoint.FirstKeptEntryID) {
		return ErrAuthorityCorrupt
	}
	if err := session.ValidateToolHistory(tailMessages); err != nil {
		return errors.Join(ErrAuthorityCorrupt, err)
	}
	tailIDs := make(map[string]session.Message, len(tailMessages))
	for _, message := range tailMessages {
		tailIDs[message.EntryID] = message
	}
	keptUsers := make([]session.Message, 0, len(checkpoint.KeptUserEntryIDs))
	seenKept := make(map[string]bool, len(checkpoint.KeptUserEntryIDs))
	for _, id := range checkpoint.KeptUserEntryIDs {
		if seenKept[id] {
			return ErrAuthorityCorrupt
		}
		seenKept[id] = true
		if message, found := tailIDs[id]; found {
			if message.Role != session.User {
				return ErrAuthorityCorrupt
			}
			continue
		}
		message, err := readRetainedUserMessage(journal, checkpoint.ParentID, id, cut.Depth, sourceIDs)
		if err != nil {
			return err
		}
		keptUsers = append(keptUsers, message)
		if projection.users == nil {
			projection.users = make(map[string]session.Message)
		}
		projection.users[id] = message
	}
	projection.messages, err = checkpointContextMessages(checkpoint, keptUsers, tailMessages)
	if err != nil {
		return err
	}
	postProjectionEntries := make([]Entry, 0, len(postDependencies)+len(postEntries))
	for _, dependency := range postDependencies {
		if !sourceIDs[dependency.ID] {
			postProjectionEntries = append(postProjectionEntries, dependency)
			sourceIDs[dependency.ID] = true
		}
	}
	postProjectionEntries = append(postProjectionEntries, postEntries...)
	slices.SortFunc(postProjectionEntries, func(first, second Entry) int {
		if first.PathDepth < second.PathDepth {
			return -1
		}
		if first.PathDepth > second.PathDepth {
			return 1
		}
		return 0
	})
	preparation := make(map[string]Entry)
	if revisionEvent, found, err := journal.LatestPathEntryOfKind(checkpoint.ParentID, string(EntryMessageRevision)); err != nil {
		return err
	} else if found {
		revision, err := materializeMemberEntry(journal, revisionEvent)
		if err != nil {
			return err
		}
		preparation[revision.ID] = revision
		sourceIDs[revision.ID] = true
	}
	if checkpoint.TurnID != "" {
		if goalEvent, found, err := journal.LatestPathEntryOfKindInTurn(checkpoint.ParentID, string(EntryGoalContext), checkpoint.TurnID); err != nil {
			return err
		} else if found {
			goal, err := materializeMemberEntry(journal, goalEvent)
			if err != nil {
				return err
			}
			preparation[goal.ID] = goal
			sourceIDs[goal.ID] = true
		}
	}
	for _, entry := range tailEntries {
		if isPreparationEntry(entry) {
			preparation[entry.ID] = entry
		}
	}
	for _, entry := range postProjectionEntries {
		if isPreparationEntry(entry) {
			preparation[entry.ID] = entry
		}
	}
	preparationEntries := make([]Entry, 0, len(preparation))
	for _, entry := range preparation {
		preparationEntries = append(preparationEntries, entry)
	}
	slices.SortFunc(preparationEntries, func(first, second Entry) int {
		if first.PathDepth < second.PathDepth {
			return -1
		}
		if first.PathDepth > second.PathDepth {
			return 1
		}
		return 0
	})
	for _, entry := range preparationEntries {
		path.observePreparation(entry)
	}
	for _, entry := range postProjectionEntries {
		if err := projection.Append([]Entry{entry}); err != nil {
			return err
		}
	}
	path.Messages = session.CloneMessages(projection.Messages())
	path.Sources = len(sourceIDs)
	return nil
}

func (path *ExecutionPath) readCompleteMemberPath(journal *member.Journal, leaf string) error {
	var modelPath []member.EntryEvent
	if err := journal.VisitModelPath(leaf, func(event member.EntryEvent) error {
		modelPath = append(modelPath, event)
		return nil
	}); err != nil {
		return err
	}
	path.Preparation = nil
	return path.readCompleteMemberHistory(journal, modelPath)
}

func requireMemberAncestor(journal *member.Journal, leaf string, source member.EntryEvent) error {
	ancestor, err := journal.Ancestor(leaf, source.Depth)
	if err != nil || ancestor.ID != source.ID {
		return errors.Join(ErrAuthorityCorrupt, err)
	}
	return nil
}

func retainedSteeringDependencies(journal *member.Journal, leaf string, entries []Entry) ([]Entry, error) {
	selected := make(map[string]bool, len(entries))
	for _, entry := range entries {
		selected[entry.ID] = true
	}
	dependencies := make(map[string]Entry)
	for _, entry := range entries {
		if entry.Type != EntrySteeringApplied && entry.Type != EntrySteeringCancelled {
			continue
		}
		resolution, err := DecodeSteeringResolution(entry)
		if err != nil {
			return nil, err
		}
		if selected[resolution.SteeringID] || dependencies[resolution.SteeringID].ID != "" {
			continue
		}
		event, err := journal.Entry(resolution.SteeringID)
		if err != nil {
			return nil, errors.Join(ErrAuthorityCorrupt, err)
		}
		if err := requireMemberAncestor(journal, leaf, event); err != nil {
			return nil, err
		}
		dependency, err := materializeMemberEntry(journal, event)
		if err != nil || dependency.Type != EntrySteeringRequested {
			return nil, errors.Join(ErrAuthorityCorrupt, err)
		}
		dependencies[dependency.ID] = dependency
	}
	result := make([]Entry, 0, len(dependencies))
	for _, dependency := range dependencies {
		result = append(result, dependency)
	}
	slices.SortFunc(result, func(first, second Entry) int {
		if first.PathDepth < second.PathDepth {
			return -1
		}
		if first.PathDepth > second.PathDepth {
			return 1
		}
		return 0
	})
	return result, nil
}

func readRetainedUserMessage(journal *member.Journal, leaf, id string, beforeDepth int64, sourceIDs map[string]bool) (session.Message, error) {
	event, err := journal.Entry(id)
	if err != nil {
		return session.Message{}, errors.Join(ErrAuthorityCorrupt, err)
	}
	if event.Depth > beforeDepth {
		return session.Message{}, ErrAuthorityCorrupt
	}
	if err := requireMemberAncestor(journal, leaf, event); err != nil {
		return session.Message{}, err
	}
	sourceIDs[event.ID] = true
	entry, err := materializeMemberEntry(journal, event)
	if err != nil {
		return session.Message{}, err
	}
	if entry.Type == EntrySteeringApplied {
		resolution, err := DecodeSteeringResolution(entry)
		if err != nil {
			return session.Message{}, err
		}
		requestEvent, err := journal.Entry(resolution.SteeringID)
		if err != nil {
			return session.Message{}, errors.Join(ErrAuthorityCorrupt, err)
		}
		if requestEvent.Depth > beforeDepth {
			return session.Message{}, ErrAuthorityCorrupt
		}
		if err := requireMemberAncestor(journal, leaf, requestEvent); err != nil {
			return session.Message{}, err
		}
		sourceIDs[requestEvent.ID] = true
		request, err := materializeMemberEntry(journal, requestEvent)
		if err != nil || request.Type != EntrySteeringRequested {
			return session.Message{}, errors.Join(ErrAuthorityCorrupt, err)
		}
		projection := steeringProjection{}
		if _, err := projection.observe(request); err != nil {
			return session.Message{}, err
		}
		entry, err = projection.observe(entry)
		if err != nil {
			return session.Message{}, err
		}
	}
	messages, err := appendProviderVisible(nil, entry)
	if err != nil {
		return session.Message{}, err
	}
	for _, message := range messages {
		if message.EntryID == id && message.Role == session.User {
			return session.CloneMessage(message), nil
		}
	}
	return session.Message{}, ErrAuthorityCorrupt
}

func hasRetrySource(entry Entry) bool {
	if entry.Type != EntryTurnMarker || entry.TurnStatus != TurnStarted {
		return false
	}
	source, err := CanonicalTurnRetrySourceForStartedEntry(entry)
	return err != nil || source != nil
}

func currentPathNeedsRetrySourceValidation(journal *member.Journal, leaf string) (bool, error) {
	marker, found, err := journal.LatestPathEntryOfKind(leaf, string(EntryTurnMarker))
	if err != nil || !found {
		return false, err
	}
	entry, err := materializeMemberEntry(journal, marker)
	if err != nil {
		return false, err
	}
	return hasRetrySource(entry), nil
}
