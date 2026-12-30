package sessiontree

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"reflect"
	"sort"
	"time"

	"github.com/floegence/floret/v7/internal/threadsqlite/member"
	"github.com/floegence/floret/v7/storage/spi"
)

// prepareMemberMessageRevision uses the member indexes and durable projection
// sources instead of hydrating the complete historical path. Canonical bodies
// are read only for the selected source input and active host-work bindings.
func prepareMemberMessageRevision(ctx context.Context, tx spi.ReadTx, repo *BackendRepo, meta ThreadMeta, req AcceptTurnRequest, now time.Time, rejectChildren bool) (Entry, error) {
	return prepareMemberMessageRevisionWithContext(ctx, tx, repo, meta, req, now, rejectChildren, nil)
}

func prepareMemberMessageRevisionWithContext(ctx context.Context, tx spi.ReadTx, repo *BackendRepo, meta ThreadMeta, req AcceptTurnRequest, now time.Time, rejectChildren bool, contextOverride *MessageRevision) (Entry, error) {
	journal := member.From(tx)
	if journal == nil || meta.LeafID == "" {
		return Entry{}, ErrAuthorityCorrupt
	}
	event, found, err := journal.LatestPathEntryOfKind(meta.LeafID, string(EntryUserMessage))
	if err != nil {
		return Entry{}, err
	}
	if !found {
		return Entry{}, ErrEntryNotFound
	}
	source, err := materializeMemberEntry(journal, event)
	if err != nil {
		return Entry{}, err
	}
	if _, err := LatestEditableInput([]Entry{source}); err != nil {
		return Entry{}, err
	}
	if source.ID != req.EditSourceEntryID || !sameCanonicalUserInput(source.Message, req.EditExpectedInput) {
		return Entry{}, ErrRequestConflict
	}
	parentEvent, err := journal.Entry(source.ParentID)
	if err != nil {
		return Entry{}, err
	}
	parent, err := memberPathEntry(journal, parentEvent)
	if err != nil || parent.Type != EntryTurnMarker || parent.TurnStatus != TurnStarted || parent.TurnID != source.TurnID || parent.RunID != source.RunID {
		return Entry{}, errors.Join(ErrAuthorityCorrupt, err)
	}
	if err := validateMemberRevisionBarriers(ctx, tx, meta, source); err != nil {
		return Entry{}, err
	}
	if contextOverride == nil {
		if err := checkMemberRevisionWork(ctx, tx, meta); err != nil {
			return Entry{}, err
		}
	}
	if rejectChildren {
		if repo == nil {
			return Entry{}, ErrInvalidThreadAuthority
		}
		if err := validateMemberRevisionChildren(ctx, tx, repo, meta, source); err != nil {
			return Entry{}, err
		}
	}
	leaf, err := readEntryLocator(tx, meta.ID, meta.LeafID)
	if err != nil {
		return Entry{}, err
	}
	refs, err := memberGoalRefs(journal, meta.ID, meta.LeafID)
	if err != nil {
		return Entry{}, err
	}
	goal, err := goalSourceState(ctx, tx, meta.ID, leaf, refs)
	if err != nil {
		return Entry{}, err
	}
	var projection ThreadContextProjection
	var contextSnapshot *MessageRevisionContext
	if contextOverride != nil {
		if contextOverride.Context == nil {
			return Entry{}, ErrAuthorityCorrupt
		}
		projection, err = restoreMessageRevisionContext(ctx, tx, meta, *contextOverride)
		if err != nil {
			return Entry{}, err
		}
		contextSnapshot = contextOverride.Context
	} else {
		var valid bool
		projection, valid, err = readMemberContextScalars(ctx, tx, meta)
		if err != nil {
			return Entry{}, err
		}
		if !valid {
			return Entry{}, ErrAuthorityCorrupt
		}
	}
	snapshot, err := projection.Snapshot(time.Time{})
	if err != nil {
		return Entry{}, err
	}
	if contextSnapshot == nil {
		contextSnapshot, err = messageRevisionContextFromProjection(ctx, tx, meta, projection, snapshot)
		if err != nil {
			return Entry{}, err
		}
	}
	payload, err := json.Marshal(MessageRevision{UsageTotals: snapshot.UsageTotals, Context: contextSnapshot, SourceThreadID: req.ThreadID, SourceEntryID: source.ID, PreviousLeafID: meta.LeafID, Goal: goal})
	if err != nil {
		return Entry{}, err
	}
	revision := Entry{ID: "message-edit:" + req.LogicalRequestID, ThreadID: req.ThreadID, ParentID: parent.ParentID, Type: EntryMessageRevision, RequestKey: req.LogicalRequestID, RequestFingerprint: req.InputRequestFingerprint, Payload: payload, CreatedAt: now}
	revision.Raw = rawForEntry(revision)
	revision.RawHash = stableHash(revision.Raw)
	return revision, nil
}

func messageRevisionContextFromProjection(ctx context.Context, tx spi.ReadTx, meta ThreadMeta, projection ThreadContextProjection, snapshot ThreadContextSnapshot) (*MessageRevisionContext, error) {
	sources := projection.sources
	sources.Compactions = nil
	context := &MessageRevisionContext{
		HasPolicy: projection.hasPolicy, Model: snapshot.Model, Policy: snapshot.Policy,
		Usage: snapshot.Usage, ContextUsage: snapshot.ContextUsage, UpdatedAt: snapshot.UpdatedAt, Sources: sources,
	}
	for id := range sources.ids() {
		entry, err := memberSourceEntry(ctx, tx, meta, id)
		if err != nil {
			return nil, err
		}
		context.Refs = append(context.Refs, contextSourceRef{ID: id, Hash: entry.RawHash, Depth: entry.PathDepth})
	}
	sort.Slice(context.Refs, func(first, second int) bool { return context.Refs[first].Depth < context.Refs[second].Depth })
	return context, nil
}

func restoreMessageRevisionContext(ctx context.Context, tx spi.ReadTx, meta ThreadMeta, revision MessageRevision) (ThreadContextProjection, error) {
	context := revision.Context
	if context == nil || len(context.Sources.Compactions) != 0 {
		return ThreadContextProjection{}, ErrAuthorityCorrupt
	}
	projection, err := restoreContextSources(ctx, tx, meta, storedContextProjection{Sources: context.Sources, Refs: context.Refs, Totals: revision.UsageTotals, UpdatedAt: context.UpdatedAt})
	if err != nil {
		return ThreadContextProjection{}, err
	}
	snapshot, err := projection.Snapshot(time.Time{})
	if err != nil {
		return ThreadContextProjection{}, err
	}
	expected := &MessageRevisionContext{
		HasPolicy: projection.hasPolicy, Model: snapshot.Model, Policy: snapshot.Policy,
		Usage: snapshot.Usage, ContextUsage: snapshot.ContextUsage, UpdatedAt: snapshot.UpdatedAt,
		Sources: context.Sources, Refs: context.Refs,
	}
	if !reflect.DeepEqual(expected, context) {
		return ThreadContextProjection{}, ErrAuthorityCorrupt
	}
	return projection, nil
}

// Barriers are indexed canonical control sources. They retain the exact
// rejection behavior of LatestEditableInput without loading intervening bodies.
func validateMemberRevisionBarriers(ctx context.Context, tx spi.ReadTx, meta ThreadMeta, source Entry) error {
	journal := member.From(tx)
	seenWork := map[string]bool{}
	return journal.VisitControlBoundariesAfter(meta.LeafID, source.ID, func(event member.EntryEvent) error {
		ancestor, err := journal.Ancestor(meta.LeafID, event.Depth)
		if err != nil {
			return err
		}
		if ancestor.ID != event.ID {
			return nil
		}
		entry, err := memberPathEntry(journal, event)
		if err != nil {
			return err
		}
		if entry.Type == EntryHostWork {
			work, err := decodeHostWork(entry)
			if err != nil {
				return err
			}
			if seenWork[work.ID] {
				return nil
			}
			seenWork[work.ID] = true
			current, err := memberMessageRevisionWorkState(ctx, tx, meta, work.ID)
			if err != nil {
				return err
			}
			switch current.State {
			case "bound":
				return ErrActiveTurn
			case "unknown":
				return ErrEffectOutcomeUnknown
			}
			return nil
		}
		if entry.Metadata[TurnFailureCodeMetadataKey] == TurnFailureEffectOutcomeUnknown {
			return ErrEffectOutcomeUnknown
		}
		if entry.Type == EntrySteeringApplied {
			return ErrRequestConflict
		}
		return nil
	})
}

func memberMessageRevisionWorkState(ctx context.Context, tx spi.ReadTx, meta ThreadMeta, id string) (HostWork, error) {
	journal := member.From(tx)
	binding, found, err := memberMessageRevisionPathEntry(ctx, tx, meta, journal, hostWorkEntryID(id, false))
	if err != nil || !found {
		return HostWork{}, errors.Join(ErrAuthorityCorrupt, err)
	}
	entries := []Entry{binding}
	final, found, err := memberMessageRevisionPathEntry(ctx, tx, meta, journal, hostWorkEntryID(id, true))
	if err != nil {
		return HostWork{}, err
	}
	if found {
		if final.PathDepth <= binding.PathDepth {
			return HostWork{}, ErrAuthorityCorrupt
		}
		entries = append(entries, final)
	}
	works, _, err := hostWorksFromPath(entries)
	if err != nil || len(works) != 1 || works[0].ID != id {
		return HostWork{}, errors.Join(ErrAuthorityCorrupt, err)
	}
	return works[0], nil
}

func memberMessageRevisionPathEntry(ctx context.Context, tx spi.ReadTx, meta ThreadMeta, journal *member.Journal, id string) (Entry, bool, error) {
	event, err := journal.Entry(id)
	if errors.Is(err, sql.ErrNoRows) {
		return Entry{}, false, nil
	}
	if err != nil {
		return Entry{}, false, err
	}
	leaf, err := readEntryLocator(tx, meta.ID, meta.LeafID)
	if err != nil {
		return Entry{}, false, err
	}
	if event.Depth > leaf.Depth {
		return Entry{}, false, nil
	}
	ancestor, err := entryAncestor(ctx, tx, meta.ID, leaf, event.Depth)
	if err != nil {
		return Entry{}, false, err
	}
	if ancestor.ID != event.ID {
		return Entry{}, false, nil
	}
	entry, err := memberPathEntry(journal, event)
	return entry, err == nil, err
}

func validateMemberRevisionChildren(ctx context.Context, tx spi.ReadTx, repo *BackendRepo, meta ThreadMeta, source Entry) error {
	blocked, err := messageRevisionHasActiveChild(ctx, tx, repo, meta, source)
	if err != nil {
		return err
	}
	if blocked {
		return ErrActiveTurn
	}
	return nil
}

func messageRevisionHasActiveChild(ctx context.Context, tx spi.ReadTx, repo *BackendRepo, meta ThreadMeta, source Entry) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	blocked := false
	visit := func(child ThreadMeta) error {
		if child.ParentThreadID != meta.ID || child.Lifecycle == ThreadLifecycleClosed {
			return nil
		}
		if child.ParentTurnID == "" || child.ParentTurnID == source.TurnID {
			blocked = true
			return nil
		}
		startedEvent, err := member.From(tx).Entry(runtimeTurnStartedEntryID(child.ParentTurnID))
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		started, err := memberPathEntry(member.From(tx), startedEvent)
		if err != nil {
			return err
		}
		if started.PathDepth <= source.PathDepth {
			return nil
		}
		leaf, err := readEntryLocator(tx, meta.ID, meta.LeafID)
		if err != nil {
			return err
		}
		ancestor, err := entryAncestor(ctx, tx, meta.ID, leaf, started.PathDepth)
		if err != nil {
			return err
		}
		if ancestor.ID == started.ID {
			blocked = true
		}
		return nil
	}
	owner := repo
	if delegate := repo.delegate.Load(); delegate != nil {
		owner = delegate
	}
	if owner.migrationSource != nil || owner.childMembershipPending {
		err := owner.visitThreadMetadata(ctx, tx, visit)
		return blocked, err
	}
	err := visitIndexedChildren(ctx, tx, meta.ID, visit)
	return blocked, err
}

func checkMemberRevisionWork(ctx context.Context, tx spi.ReadTx, meta ThreadMeta) error {
	journal := member.From(tx)
	valid, err := journal.QueryReady(meta.LeafID)
	if err != nil || !valid {
		return errors.Join(ErrWorkProjection, ErrAuthorityCorrupt, err)
	}
	valid, err = journal.WindowValid()
	if err != nil || !valid {
		return errors.Join(ErrAuthorityCorrupt, err)
	}
	return visitMemberWork(ctx, tx, meta, member.EditBarrierWork, func(work HostWork) (bool, error) {
		switch work.State {
		case "bound":
			return true, ErrActiveTurn
		case "unknown":
			return true, ErrEffectOutcomeUnknown
		default:
			return true, ErrAuthorityCorrupt
		}
	})
}

type MessageRevisionReadiness struct {
	Source        Entry
	SourceOrdinal uint64
	RevisionKey   string
	Active        bool
	ActiveChild   bool
}

func (repo *BackendRepo) ReadMessageRevisionReadiness(ctx context.Context, threadID string) (MessageRevisionReadiness, error) {
	var result MessageRevisionReadiness
	err := repo.canonicalThreadView(ctx, threadID, func(tx spi.ReadTx, meta ThreadMeta) error {
		journal := member.From(tx)
		if journal == nil {
			path, err := canonicalCompletePath(ctx, tx, threadID, meta.LeafID)
			if err != nil {
				return err
			}
			if err := validateRevisionWork(path); err != nil {
				return err
			}
			result.Source, err = LatestEditableInput(path)
			if err != nil {
				return err
			}
			for i, entry := range path {
				if entry.ID == result.Source.ParentID && i > 0 && path[i-1].Type == EntryMessageRevision {
					result.RevisionKey = path[i-1].RequestKey
				}
			}
			err = repo.visitThreadMetadata(ctx, tx, func(child ThreadMeta) error {
				if MessageRevisionRejectsChild(path, result.Source.ID, child) {
					result.ActiveChild = true
				}
				return nil
			})
			return err
		}
		if meta.LeafID == "" {
			return ErrEntryNotFound
		}
		ready, err := journal.QueryReady(meta.LeafID)
		if err != nil || !ready {
			return errors.Join(ErrAuthorityCorrupt, err)
		}
		event, found, err := journal.LatestPathEntryOfKind(meta.LeafID, string(EntryUserMessage))
		if err != nil {
			return err
		}
		if !found {
			return ErrEntryNotFound
		}
		result.Source, err = materializeMemberEntry(journal, event)
		if err != nil {
			return err
		}
		windowValid, err := journal.WindowValid()
		if err != nil {
			return err
		}
		if windowValid {
			position, err := journal.WindowPosition(result.Source.ID)
			if err != nil {
				return errors.Join(ErrAuthorityCorrupt, err)
			}
			result.SourceOrdinal = uint64(position + 1)
		}
		if _, err := LatestEditableInput([]Entry{result.Source}); err != nil {
			return err
		}
		if err := validateMemberRevisionBarriers(ctx, tx, meta, result.Source); err != nil {
			return err
		}
		if err := checkMemberRevisionWork(ctx, tx, meta); err != nil {
			return err
		}
		startedEvent, err := journal.Entry(result.Source.ParentID)
		if err != nil {
			return err
		}
		started, err := memberPathEntry(journal, startedEvent)
		if err != nil || started.Type != EntryTurnMarker || started.TurnStatus != TurnStarted || started.TurnID != result.Source.TurnID || started.RunID != result.Source.RunID {
			return errors.Join(ErrAuthorityCorrupt, err)
		}
		if started.ParentID != "" {
			parent, err := journal.Entry(started.ParentID)
			if err != nil {
				return err
			}
			if parent.Kind == string(EntryMessageRevision) {
				revision, err := memberPathEntry(journal, parent)
				if err != nil {
					return err
				}
				result.RevisionKey = revision.RequestKey
			}
		}
		lifecycle, err := readMemberLifecycle(ctx, tx, meta)
		if err != nil {
			return err
		}
		result.Active = lifecycle != nil && lifecycle.Status == "running"
		result.ActiveChild, err = messageRevisionHasActiveChild(ctx, tx, repo, meta, result.Source)
		return err
	}, func(memory *MemoryRepo) error {
		path, err := memory.Path(ctx, threadID, "")
		if err != nil {
			return err
		}
		if err := validateRevisionWork(path); err != nil {
			return err
		}
		result.Source, err = LatestEditableInput(path)
		if err != nil {
			return err
		}
		for i, entry := range path {
			if entry.ID == result.Source.ParentID && i > 0 && path[i-1].Type == EntryMessageRevision {
				result.RevisionKey = path[i-1].RequestKey
			}
		}
		children, err := memory.ListThreads(ctx, ListThreadsOptions{IncludeArchived: true})
		if err != nil {
			return err
		}
		for _, child := range children {
			if MessageRevisionRejectsChild(path, result.Source.ID, child) {
				result.ActiveChild = true
				break
			}
		}
		return nil
	})
	return result, err
}

func validateMemberMessageRevisionSource(ctx context.Context, tx spi.ReadTx, meta ThreadMeta, entry Entry) error {
	revision, err := DecodeMessageRevision(entry)
	if err != nil {
		return err
	}
	if revision.SourceThreadID != entry.ThreadID {
		return ErrAuthorityCorrupt
	}
	if revision.Context == nil {
		return validateLegacyMemberMessageRevisionSource(ctx, tx, meta, entry, revision)
	}
	previous := meta
	previous.LeafID = revision.PreviousLeafID
	sourceEvent, err := member.From(tx).Entry(revision.SourceEntryID)
	if err != nil {
		return err
	}
	source, err := materializeMemberEntry(member.From(tx), sourceEvent)
	if err != nil {
		return err
	}
	request := AcceptTurnRequest{ThreadID: entry.ThreadID, LogicalRequestID: entry.RequestKey, InputRequestFingerprint: entry.RequestFingerprint, EditSourceEntryID: source.ID, EditExpectedInput: source.Message}
	expected, err := prepareMemberMessageRevisionWithContext(ctx, tx, nil, previous, request, entry.CreatedAt, false, &revision)
	if err != nil {
		return err
	}
	if expected.ParentID != entry.ParentID || !reflect.DeepEqual(expected.Payload, entry.Payload) {
		return ErrAuthorityCorrupt
	}
	return nil
}

// Legacy revisions contain a frozen usage total but no source manifest. Verify
// their branch identity and Goal from indexed sources; the canonical entry hash
// protects the historical usage snapshot without rehydrating every old body.
func validateLegacyMemberMessageRevisionSource(ctx context.Context, tx spi.ReadTx, meta ThreadMeta, entry Entry, revision MessageRevision) error {
	journal := member.From(tx)
	leaf, err := journal.Entry(revision.PreviousLeafID)
	if err != nil {
		return errors.Join(ErrAuthorityCorrupt, err)
	}
	sourceEvent, found, err := journal.LatestPathEntryOfKind(leaf.ID, string(EntryUserMessage))
	if err != nil || !found || sourceEvent.ID != revision.SourceEntryID {
		return errors.Join(ErrAuthorityCorrupt, err)
	}
	source, err := materializeMemberEntry(journal, sourceEvent)
	if err != nil {
		return err
	}
	if _, err := LatestEditableInput([]Entry{source}); err != nil {
		return errors.Join(ErrAuthorityCorrupt, err)
	}
	startedEvent, err := journal.Entry(source.ParentID)
	if err != nil {
		return errors.Join(ErrAuthorityCorrupt, err)
	}
	started, err := memberPathEntry(journal, startedEvent)
	if err != nil || started.Type != EntryTurnMarker || started.TurnStatus != TurnStarted || started.TurnID != source.TurnID || started.RunID != source.RunID || started.ParentID != entry.ParentID {
		return errors.Join(ErrAuthorityCorrupt, err)
	}
	previousMeta := meta
	previousMeta.LeafID = leaf.ID
	if err := validateMemberRevisionBarriers(ctx, tx, previousMeta, source); err != nil {
		return errors.Join(ErrAuthorityCorrupt, err)
	}
	refs, err := memberGoalRefs(journal, meta.ID, leaf.ID)
	if err != nil {
		return err
	}
	leafLocator, err := readEntryLocator(tx, meta.ID, leaf.ID)
	if err != nil {
		return err
	}
	goal, err := goalSourceState(ctx, tx, meta.ID, leafLocator, refs)
	if err != nil || !reflect.DeepEqual(goal, revision.Goal) {
		return errors.Join(ErrAuthorityCorrupt, err)
	}
	return nil
}
