package sessiontree

import (
	"context"
	"errors"

	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/threadsqlite/member"
	"github.com/floegence/floret/v7/storage/spi"
)

// verifiedCheckpoint is computed from the full canonical path inside the
// current write transaction. Its first message receives the actual journal ID
// on append. Reuse it only for that append, never for a caller-supplied tail.
type verifiedCheckpoint []session.Message

func (messages verifiedCheckpoint) publishModelSources(journal *member.Journal, saved Entry) error {
	if saved.Type != EntryCompaction || len(messages) == 0 || messages[0].Kind != session.MessageKindCompactionSummary || messages[0].CompactionID != saved.CompactionID {
		return ErrAuthorityCorrupt
	}
	var ids [2]string
	start := len(ids)
	for i := len(messages) - 1; i >= 0 && start > 0; i-- {
		if messages[i].ModelContextSnapshot == nil {
			continue
		}
		start--
		ids[start] = messages[i].EntryID
		if i == 0 {
			ids[start] = saved.ID
		}
	}
	return journal.SetModelSources(ids[start:])
}

func refreshMemberModelSources(journal *member.Journal, leaf string, entry *Entry) error {
	if entry != nil && entry.Type == EntryMessageRevision {
		ids, err := journal.ModelSources()
		if err != nil {
			return err
		}
		retained := ids[:0]
		for _, id := range ids {
			event, err := journal.Entry(id)
			if err != nil {
				return err
			}
			if event.Depth > entry.PathDepth-1 {
				continue
			}
			ancestor, err := journal.Ancestor(entry.ParentID, event.Depth)
			if err != nil || ancestor.ID != id {
				return errors.Join(ErrAuthorityCorrupt, err)
			}
			retained = append(retained, id)
		}
		return journal.SetModelSources(retained)
	}
	if entry != nil && entry.Type != EntryCompaction && entry.Type != EntryMessageRevision {
		reselect := false
		if entry.Type == EntryTurnMarker && entry.TurnStatus == TurnStarted {
			source, err := CanonicalTurnRetrySourceForStartedEntry(*entry)
			if err != nil {
				return err
			}
			reselect = source != nil
		}
		if !reselect && entry.Type != EntrySteeringApplied && entry.Message.ModelContextSnapshot == nil {
			return nil
		}
		if !reselect && entry.Type != EntryToolResult && entry.Message.ControlSignal == nil {
			snapshot, err := modelContextSourceSnapshot(*entry, func(id string) (Entry, error) {
				event, err := journal.Entry(id)
				if err != nil {
					return Entry{}, err
				}
				ancestor, err := journal.Ancestor(leaf, event.Depth)
				if err != nil || ancestor.ID != id {
					return Entry{}, errors.Join(ErrAuthorityCorrupt, err)
				}
				return materializeMemberEntry(journal, event)
			})
			if err != nil || snapshot == nil {
				return err
			}
			return journal.AdvanceModelSource(entry.ID)
		}
	}
	var path []Entry
	if leaf != "" {
		last, err := journal.Entry(leaf)
		if err != nil {
			return err
		}
		path = make([]Entry, 0, min(max(last.Depth, 0), 256<<10))
		err = journal.VisitModelPath(leaf, func(event member.EntryEvent) error {
			value, err := materializeMemberEntry(journal, event)
			if err == nil {
				path = append(path, contextSource(value))
			}
			return err
		})
		if err != nil {
			return err
		}
	}
	refs, err := modelContextSourceRefs(path)
	if err != nil {
		return err
	}
	var ids []string
	for _, ref := range refs {
		ids = append(ids, ref.ID)
	}
	return journal.SetModelSources(ids)
}

func readMemberModelSources(ctx context.Context, tx spi.ReadTx, meta ThreadMeta) (ModelContextSources, error) {
	result := ModelContextSources{LeafID: meta.LeafID}
	ids, err := member.From(tx).ModelSources()
	if err != nil {
		return result, err
	}
	return readSelectedMemberModelSources(ctx, tx, meta, ids)
}

func readSelectedMemberModelSources(ctx context.Context, tx spi.ReadTx, meta ThreadMeta, ids []string) (ModelContextSources, error) {
	result := ModelContextSources{LeafID: meta.LeafID}
	read := func(id string) (Entry, error) { return activeLocatedEntry(ctx, tx, meta, id) }
	for _, id := range ids {
		entry, err := read(id)
		if err != nil {
			return result, err
		}
		snapshot, err := modelContextSourceSnapshot(entry, read)
		if err != nil || snapshot == nil {
			return result, errors.Join(ErrAuthorityCorrupt, err)
		}
		result.Entries = append(result.Entries, Entry{ID: id, TurnID: entry.TurnID, RunID: entry.RunID, ThreadID: meta.ID, CreatedAt: entry.CreatedAt, PathDepth: entry.PathDepth})
		result.Messages = append(result.Messages, session.Message{EntryID: id, ModelContextSnapshot: snapshot})
	}
	return result, nil
}
