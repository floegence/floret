package sessiontree

import (
	"context"
	"errors"
	"slices"

	"github.com/floegence/floret/v7/internal/threadsqlite/member"
	"github.com/floegence/floret/v7/storage/spi"
)

func revisionWorkSource(e Entry) bool {
	return e.Type == EntryCancelRequested || sparseSourceCategory(e) == "host_work"
}

// A revision replaces the last ordinary input. Consequently all older
// revision boundaries are in its prefix. Only work in this one cut can
// change. An inherited revision cannot traverse the source thread.
func loadRevisionWork(ctx context.Context, tx spi.ReadTx, entry *Entry) error {
	if entry.Type != EntryMessageRevision {
		return nil
	}
	rev, err := DecodeMessageRevision(*entry)
	if err != nil {
		return err
	}
	if rev.SourceThreadID != entry.ThreadID {
		return nil
	}
	source, err := readCanonicalEntryMetadata(tx, entry.ThreadID, rev.SourceEntryID)
	if err != nil {
		return err
	}
	start, err := readCanonicalEntryMetadata(tx, entry.ThreadID, source.ParentID)
	if err != nil {
		return err
	}
	if source.Type != EntryUserMessage || start.Type != EntryTurnMarker || start.TurnStatus != TurnStarted || start.ParentID != entry.ParentID || start.TurnID != source.TurnID || start.RunID != source.RunID {
		return ErrAuthorityCorrupt
	}
	old, err := readEntryLocator(tx, entry.ThreadID, rev.PreviousLeafID)
	if err != nil {
		return err
	}
	boundary, err := readEntryLocator(tx, entry.ThreadID, entry.ID)
	if err != nil || boundary.Ordinal <= old.Ordinal {
		return errors.Join(ErrAuthorityCorrupt, err)
	}
	add := func(e Entry) error {
		if e.Type == EntryUserMessage || e.Type == EntryMessageRevision {
			return ErrAuthorityCorrupt
		}
		if !revisionWorkSource(e) {
			return nil
		}
		if e.Type == EntryHostWork || e.Type == EntryHostWorkAdmitted {
			var err error
			e, err = completeLocatedEntry(ctx, tx, e)
			if err != nil {
				return err
			}
		}
		entry.revisionWork = append(entry.revisionWork, e)
		return nil
	}
	if journal := member.From(tx); journal != nil {
		return journal.VisitControlBoundariesAfter(rev.PreviousLeafID, rev.SourceEntryID, func(ev member.EntryEvent) error {
			e, err := memberPathEntry(journal, ev)
			if err != nil {
				return err
			}
			return add(e)
		})
	}
	ancestor, err := entryAncestor(ctx, tx, entry.ThreadID, old, source.PathDepth)
	if err != nil || ancestor.ID != source.ID {
		return errors.Join(ErrAuthorityCorrupt, err)
	}
	return visitCanonicalPathMetadataAfter(ctx, tx, entry.ThreadID, old.ID, source.PathDepth, add)
}

func loadPathWork(ctx context.Context, tx spi.ReadTx, path []Entry, err error) ([]Entry, error) {
	if err != nil {
		return nil, err
	}
	for i := range path {
		if err := loadRevisionWork(ctx, tx, &path[i]); err != nil {
			return nil, err
		}
	}
	return path, nil
}

func (r *MemoryRepo) loadRevisionWorkLocked(thread string, e *Entry, ordinal int, complete bool) error {
	if e.Type != EntryMessageRevision {
		return nil
	}
	rev, err := DecodeMessageRevision(*e)
	if err != nil {
		return err
	}
	if rev.SourceThreadID != thread {
		return nil
	}
	for id := rev.PreviousLeafID; ; {
		pos, found := r.entryOrdinals[thread][id]
		if !found || pos >= ordinal {
			return ErrAuthorityCorrupt
		}
		ordinal = pos
		source := r.entries[thread][pos]
		if source.ID != id || source.ThreadID != thread {
			return ErrAuthorityCorrupt
		}
		if id == rev.SourceEntryID {
			start, found := r.entryOrdinals[thread][source.ParentID]
			if !found || source.Type != EntryUserMessage || r.entries[thread][start].ParentID != e.ParentID {
				return ErrAuthorityCorrupt
			}
			break
		}
		if source.Type == EntryUserMessage || source.Type == EntryMessageRevision {
			return ErrAuthorityCorrupt
		}
		if revisionWorkSource(source) {
			if complete {
				source, err = r.completeEntryLocked(source)
				if err != nil {
					return err
				}
			}
			e.revisionWork = append(e.revisionWork, source)
		}
		id = source.ParentID
	}
	slices.Reverse(e.revisionWork)
	return nil
}

// The first differing edge must be a revision that actually removed the
// settlement. A MoveLeaf or a sibling with a matching work ID is insufficient.
func revisionForSettlement(ctx context.Context, tx spi.ReadTx, thread string, tip, final entryLocator) (Entry, error) {
	low, high := int64(0), min(tip.Depth, final.Depth)+1
	for high-low > 1 {
		mid := (low + high) / 2
		a, err := entryAncestor(ctx, tx, thread, tip, mid)
		if err != nil {
			return Entry{}, err
		}
		b, err := entryAncestor(ctx, tx, thread, final, mid)
		if err != nil {
			return Entry{}, err
		}
		if a.ID == b.ID {
			low = mid
		} else {
			high = mid
		}
	}
	if high > tip.Depth {
		return Entry{}, ErrEntryNotFound
	}
	edge, err := entryAncestor(ctx, tx, thread, tip, high)
	if err != nil {
		return Entry{}, err
	}
	e, err := readCanonicalEntryMetadata(tx, thread, edge.ID)
	if err != nil {
		return Entry{}, err
	}
	if err := loadRevisionWork(ctx, tx, &e); err != nil {
		return Entry{}, err
	}
	for _, source := range e.revisionWork {
		if source.ID == final.ID {
			w, err := decodeHostWork(source)
			if err != nil || w.State != "completed" {
				return Entry{}, errors.Join(ErrAuthorityCorrupt, err)
			}
			binding, err := hostWorkOnBranch(ctx, tx, thread, e.ParentID, w.ID, false)
			if err != nil {
				return Entry{}, err
			}
			if _, _, err := hostWorksFromPath([]Entry{binding, source}); err != nil {
				return Entry{}, err
			}
			return source, nil
		}
	}
	return Entry{}, ErrEntryNotFound
}

// Fork owns a physical copy. Insert each carried final exactly once in the
// copy, then let the normal fork mapping freeze outputs and strip authority.
func freezeRevisionWork(path []Entry) ([]Entry, error) {
	p := newWorkProjection()
	var out []Entry
	for i, e := range path {
		if len(e.revisionWork) > 0 {
			for _, source := range e.revisionWork {
				if source.Type != EntryHostWork {
					continue
				}
				w, err := decodeHostWork(source)
				if err != nil {
					return nil, err
				}
				if p.get(w.ID) == nil || w.State == "bound" {
					continue
				}
				if out == nil {
					out = slices.Clone(path[:i])
				}
				source.ParentID = e.ParentID
				e.ParentID = source.ID
				out = append(out, source)
			}
		}
		if err := p.apply(e); err != nil {
			return nil, err
		}
		if out != nil {
			e.revisionWork = nil
			out = append(out, e)
		}
	}
	if out != nil {
		return out, nil
	}
	return path, nil
}
