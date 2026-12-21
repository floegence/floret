package sessiontree

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/floegence/floret/v7/internal/threadsqlite/member"

	"github.com/floegence/floret/v7/storage/spi"
)

func projectCanonicalQuery(ctx context.Context, tx spi.ReadTx, meta ThreadMeta) (*queryThread, error) {
	state := newQueryThread()
	projector := &queryProjector{metadataOnly: true}
	if err := visitCanonicalPathMetadata(ctx, tx, meta.ID, meta.LeafID, func(entry Entry) error {
		entry, err := canonicalQueryProjectionEntry(ctx, tx, entry, false)
		if err != nil {
			return err
		}
		return projector.observe(state, meta.ID, entry)
	}); err != nil {
		return nil, err
	}
	projector.finish(state, meta.ID, meta)
	if member.From(tx) != nil {
		state.lifecycle = state.lifecycle.summary()
	}
	return state, nil
}

func canonicalQueryProjectionEntry(ctx context.Context, tx spi.ReadTx, entry Entry, complete bool) (Entry, error) {
	if entry.Type != EntrySteeringApplied {
		return entry, nil
	}
	resolution, err := DecodeSteeringResolution(entry)
	if err != nil {
		return Entry{}, err
	}
	source, err := readCanonicalEntryMetadata(tx, entry.ThreadID, resolution.SteeringID)
	if err != nil {
		return Entry{}, err
	}
	if complete {
		source, err = completeLocatedEntry(ctx, tx, source)
		if err != nil {
			return Entry{}, err
		}
	}
	entry.Type, entry.ID, entry.Message, entry.bodyFields = EntryUserMessage, source.ID, source.Message, source.bodyFields
	return entry, nil
}

func appendCanonicalQuery(ctx context.Context, tx spi.WriteTx, before, after ThreadMeta, entry Entry, previous *queryThread, checkpoint verifiedCheckpoint) (*queryThread, error) {
	if journal := member.From(tx); journal != nil {
		ready, err := journal.QueryReady(before.LeafID)
		if err != nil {
			return nil, err
		}
		if !ready {
			if entry.Type == EntryMessageRevision {
				return nil, ErrAuthorityCorrupt
			}
			return rebuildCanonicalQuery(ctx, tx, after)
		}
	} else {
		raw, err := tx.Get(queryManifestNamespace, []byte(before.ID))
		if errors.Is(err, spi.ErrNotFound) {
			// A concurrent preparation owns incomplete metadata. Canonical writes
			// may proceed, but only a complete rebuild can publish their manifest.
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		var manifest queryManifest
		if json.Unmarshal(raw, &manifest) != nil || manifest.Version != 3 || manifest.Leaf != before.LeafID {
			return nil, deleteCanonicalOptionalRecord(tx, queryManifestNamespace, []byte(before.ID))
		}
	}
	var messageRevision bool
	if journal := member.From(tx); journal != nil && entry.Type == EntryMessageRevision {
		revision, err := DecodeMessageRevision(entry)
		if err != nil || revision.SourceThreadID != entry.ThreadID {
			return nil, errors.Join(ErrAuthorityCorrupt, err)
		}
		order, err := journal.RewindReadPath(before.LeafID, revision.SourceEntryID)
		if err != nil {
			return nil, fmt.Errorf("rewind message projection: %w", err)
		}
		turn, status, _, err := journal.CurrentLifecycle()
		if err != nil {
			return nil, fmt.Errorf("read previous lifecycle: %w", err)
		}
		if status == "" {
			status = "idle"
		}
		previous = &queryThread{leaf: before.LeafID, order: order, lifecycle: CanonicalLifecycle{LatestTurnID: turn, Status: status}}
		messageRevision = true
	}
	index := queryMetadataWriter(tx)
	if entry.ParentID != before.LeafID && !messageRevision {
		return rebuildCanonicalQuery(ctx, tx, after)
	}
	if member.From(tx) != nil {
		if err := appendMemberWindow(ctx, tx, after, entry, checkpoint); err != nil {
			return nil, fmt.Errorf("project window member: %w", err)
		}
	}
	if previous == nil || previous.leaf != before.LeafID {
		var err error
		if messageRevision {
			return nil, ErrAuthorityCorrupt
		}
		previous, err = projectCanonicalQuery(ctx, tx, before)
		if err != nil {
			return nil, fmt.Errorf("project previous query: %w", err)
		}
		compactQueryThread(previous)
	}
	state := cloneQueryThread(previous)
	projector := &queryProjector{metadataOnly: true, changed: map[string]*queryRecord{}, lookup: func(key string) (*queryRecord, error) {
		return canonicalQueryRecordForAppend(ctx, tx, before.ID, key)
	}}
	if member.From(tx) != nil {
		state.lifecycle = state.lifecycle.summary()
		projector.unfinishedTurn = func(turn string) (bool, error) {
			if before.LeafID == "" {
				return false, nil
			}
			leaf, err := readEntryLocator(tx, before.ID, before.LeafID)
			if err != nil {
				return false, err
			}
			var started, closed bool
			err = visitMemberSelection(ctx, tx, before, leaf, member.SourceSelection{Turn: turn, Flag: member.WindowTurn, Kinds: []string{string(EntryTurnMarker)}, Reverse: true}, func(event member.EntryEvent) (bool, error) {
				status := TurnMarkerStatus(event.Marker)
				started = started || status == TurnStarted
				closed = status == TurnWaiting || terminalTurnMarker(status)
				return closed, nil
			})
			return started && !closed, err
		}
	}
	projectedEntry, err := canonicalQueryProjectionEntry(ctx, tx, entry, false)
	if err != nil {
		return nil, err
	}
	if err := projector.observe(state, before.ID, projectedEntry); err != nil {
		return nil, fmt.Errorf("observe appended query entry: %w", err)
	}
	projector.finish(state, after.ID, after)
	for _, record := range projector.changed {
		document, err := queryDocument(record)
		if err != nil {
			return nil, fmt.Errorf("encode changed query document: %w", err)
		}

		if err := index.putDocument(document); err != nil {
			return nil, fmt.Errorf("write changed query document: %w", err)
		}
	}
	if err := publishQueryLeaf(tx, after, state.lifecycle, &previous.lifecycle); err != nil {
		return nil, fmt.Errorf("publish query leaf: %w", err)
	}
	return state, nil
}

func canonicalQueryRecordForAppend(ctx context.Context, tx spi.ReadTx, threadID, key string) (*queryRecord, error) {
	document, found, err := readQueryDocumentByKey(queryMetadataReader(tx), threadID, key)
	if err != nil || !found {
		return nil, err
	}
	var metadata queryDocumentMetadata
	if err := json.Unmarshal(document.Metadata, &metadata); err != nil {
		return nil, err
	}
	return &queryRecord{key: key, row: metadata.Row, firstSource: metadata.FirstSource, previousSource: metadata.PreviousSource, lastSource: metadata.LastSource, lazy: true}, nil
}

func rebuildCanonicalQuery(ctx context.Context, tx spi.WriteTx, after ThreadMeta) (*queryThread, error) {
	if member.From(tx) != nil {
		if err := rebuildMemberWindow(ctx, tx, after); err != nil {
			return nil, err
		}
	}
	index := queryMetadataWriter(tx)
	state, err := projectCanonicalQuery(ctx, tx, after)
	if err != nil {
		return nil, err
	}
	if err := index.deleteThread(after.ID); err != nil {
		return nil, err
	}
	for _, record := range state.records {
		document, err := queryDocument(record)
		if err != nil {
			return nil, err
		}

		if err := index.putDocument(document); err != nil {
			return nil, err
		}
	}
	return state, publishQueryLeaf(tx, after, state.lifecycle, nil)
}

func publishQueryLeaf(tx spi.WriteTx, meta ThreadMeta, lifecycle CanonicalLifecycle, previous *CanonicalLifecycle) error {
	if journal := member.From(tx); journal != nil {
		_, leaf, err := journal.Head()
		if err != nil || journal.Thread() != meta.ID || leaf != meta.LeafID {
			return errors.Join(ErrAuthorityCorrupt, err)
		}
		if lifecycle.Status == "" {
			lifecycle.Status = "idle"
		}
		if err := publishMemberRecovery(tx, meta.ID, lifecycle, previous); err != nil {
			return err
		}
		if err := journal.PublishReadLeaf(lifecycle.LatestTurnID, lifecycle.Status); err != nil {
			return err
		}
		return publishMemberStopCandidate(tx, meta)
	}
	return putQueryManifest(tx, meta.ID, meta.LeafID)
}
