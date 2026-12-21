package sessiontree

import (
	"context"
	"database/sql"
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
	// Only a checkpoint window needs random access to retained sources. On a
	// first turn after a long uncompressed history, release each event as soon
	// as its verified provider message has been reduced.
	var window []member.EntryEvent
	var projection forwardContext
	var deferred executionSources
	checkpoint, err := journal.VisitModelPathFromLatestCompaction(leaf, func(event member.EntryEvent) error {
		if len(window) != 0 || event.Kind == string(EntryCompaction) {
			window = append(window, event)
			return nil
		}
		if projection.count == 0 {
			last, err := journal.Entry(leaf)
			if err != nil {
				return err
			}
			projection.reserve(last.Depth)
		}
		entry, err := deferred.read(journal, event)
		if err != nil {
			return err
		}
		if err := projection.add(entry); err != nil {
			return err
		}
		path.observePreparation(entry)
		return nil
	})
	if errors.Is(err, errSelectRetryPath) {
		projection = forwardContext{}
		return path.readCompleteMemberPath(journal, leaf)
	}
	if err != nil {
		return err
	}
	if checkpoint {
		return path.readCheckpointMemberHistory(journal, leaf, window)
	}
	path.Messages, path.Sources = projection.Messages(), projection.count
	return deferred.restore(journal, path.Messages)
}

func (path *ExecutionPath) readCompleteMemberHistory(journal *member.Journal, modelPath []member.EntryEvent) error {
	var deferred executionSources
	elements := make([]Entry, 0, len(modelPath))
	for _, event := range modelPath {
		entry, err := deferred.read(journal, event)
		if err != nil {
			return err
		}
		elements = append(elements, contextSource(entry))
	}
	path.Sources = len(elements)
	projection, err := BuildProviderContext(elements)
	if err != nil {
		return err
	}
	for _, entry := range projection.Entries {
		path.observePreparation(entry)
	}
	path.Messages = projection.Messages()
	return deferred.restore(journal, path.Messages)
}

// Do not fetch an external result before selection. A later retry may drop
// it, and unavailable output outside the selected context is irrelevant.
type deferredSource struct {
	event member.EntryEvent
	data  *memberEntryData
}
type executionSources struct {
	sources      map[string]deferredSource
	controlCalls map[controlCallIdentity]bool
}

func (d *executionSources) read(journal *member.Journal, event member.EntryEvent) (Entry, error) {
	data, err := readMemberEntryData(journal, event)
	if err != nil {
		return Entry{}, err
	}
	message := data.Facts.Message
	key := controlCallIdentity{journal.Thread(), event.Turn, event.Run, message.ToolCallID}
	if event.Kind == string(EntryToolCall) && message.ControlSignal != nil {
		if d.controlCalls == nil {
			d.controlCalls = map[controlCallIdentity]bool{}
		}
		d.controlCalls[key] = true
	}
	var entry Entry
	content := data.Bodies["content"]
	if event.Kind == string(EntryToolResult) && content.Object != 0 && message.Role == session.Tool && message.Kind == "" && message.ControlSignal == nil && !d.controlCalls[key] && !session.IsGoalTool(message) {
		entry, err = memberPathEntryData(journal, event, data)
		if d.sources == nil {
			d.sources = map[string]deferredSource{}
		}
		d.sources[event.ID] = deferredSource{event, data}
	} else {
		entry, err = restoreMemberEntry(journal, event, data)
	}
	if err != nil {
		return Entry{}, err
	}
	return entry, nil
}
func (d *executionSources) restore(journal *member.Journal, messages []session.Message) error {
	if len(d.sources) == 0 {
		return nil
	}
	for index, message := range messages {
		source, ok := d.sources[message.EntryID]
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
		messages[index] = complete[0]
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
	cut, err := journal.Entry(checkpoint.CompactedThroughEntryID)
	if errors.Is(err, sql.ErrNoRows) || err == nil && cut.Marker == string(TurnStarted) {
		// A derived result need not have a physical row. A released start
		// marker may also name an instruction removed by a later projection.
		return path.readCompleteMemberPath(journal, leaf)
	}
	if err != nil {
		return err
	}
	// A retained tail can cross an older checkpoint. Released checkpoints
	// can also omit derived interruption facts between their two IDs. In
	// both cases the latest physical tail alone cannot reconstruct history.
	var tailEvents []member.EntryEvent
	needsHistory := false
	err = journal.VisitModelPathRange(checkpoint.ParentID, cut.ID, func(event member.EntryEvent) error {
		if event.ID == cut.ID {
			return nil
		}
		if len(tailEvents) == 0 && event.ID != checkpoint.FirstKeptEntryID {
			needsHistory = needsHistory || event.Marker == string(TurnAborted)
			return nil
		}
		needsHistory = needsHistory || event.Kind == string(EntryCompaction)
		tailEvents = append(tailEvents, event)
		return nil
	})
	if err != nil {
		return errors.Join(ErrAuthorityCorrupt, err)
	}
	if needsHistory || checkpoint.FirstKeptEntryID != "" && len(tailEvents) == 0 {
		return path.readCompleteMemberPath(journal, leaf)
	}

	sourceIDs := make(map[string]bool, len(modelPath)+len(tailEvents))
	// A checkpoint bounds the physical read, not Retry semantics. Select the
	// retained tail and later entries together before reducing either side.
	window := make([]Entry, 0, len(tailEvents)+len(modelPath))
	for _, event := range append(tailEvents, modelPath...) {
		sourceIDs[event.ID] = true
		if event.ID == checkpoint.ID {
			window = append(window, checkpoint)
			continue
		}
		entry, err := materializeMemberEntry(journal, event)
		if err != nil {
			return err
		}
		window = append(window, entry)
	}
	currentRetry, err := currentPathNeedsRetrySourceValidation(journal, leaf)
	if err != nil {
		return err
	}
	if currentRetry {
		return path.readCompleteMemberPath(journal, leaf)
	}
	for _, entry := range window {
		if hasRetrySource(entry) && (!sourceIDs[entry.Metadata[RetrySourceEntryIDMetadataKey]] || entry.ID == checkpoint.FirstKeptEntryID) {
			return path.readCompleteMemberPath(journal, leaf)
		}
	}
	sourceIDs[cut.ID] = true
	dependencies, err := retainedSteeringDependencies(journal, checkpoint.ParentID, window)
	if err != nil {
		return err
	}
	for _, dependency := range dependencies {
		sourceIDs[dependency.ID] = true
	}
	selected, err := retryProjectedContextPath(append(dependencies, window...))
	if err != nil {
		return err
	}
	boundary := slices.IndexFunc(selected, func(entry Entry) bool { return entry.ID == checkpoint.ID })
	if boundary < 0 {
		// A later retry superseded the physical checkpoint itself.
		return path.readCompleteMemberPath(journal, leaf)
	}
	tailEntries, postEntries := selected[:boundary], selected[boundary+1:]
	var projection ContextReducer
	if err := projection.Append(tailEntries); err != nil {
		return err
	}
	tailMessages := projection.Messages()
	if checkpoint.FirstKeptEntryID == "" && len(tailMessages) != 0 || checkpoint.FirstKeptEntryID != "" && (len(tailMessages) == 0 || tailMessages[0].EntryID != checkpoint.FirstKeptEntryID) {
		return ErrAuthorityCorrupt
	}
	projection.messages, err = checkpointContextMessages(checkpoint, tailMessages, func(id string) (session.Message, error) {
		if message, ok := projection.users[id]; ok {
			return message, nil
		}
		return readRetainedUserMessage(journal, checkpoint.ParentID, id, cut.Depth, sourceIDs)
	})
	if err != nil {
		return err
	}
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
	for _, entry := range selected {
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
	if err := projection.Append(postEntries); err != nil {
		return err
	}
	path.Messages = projection.Messages()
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
