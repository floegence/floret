package sessiontree

import (
	"context"
	"errors"
	"slices"

	"github.com/floegence/floret/v7/internal/threadsqlite/member"
	"github.com/floegence/floret/v7/storage/spi"
)

func workRecord(w HostWork) member.WorkRecord {
	r := member.WorkRecord{Binding: hostWorkEntryID(w.ID, false), Observed: w.observedAt, Carried: w.carriedAt, Owned: !w.Inherited, Stoppable: stopWorkExecution(w).TurnID != "", Blocked: w.State == "bound" || w.State == "unknown"}
	if w.State != "bound" {
		r.Settlement = hostWorkEntryID(w.ID, true)
	}
	return r
}

func storeMemberWork(tx spi.WriteTx, meta ThreadMeta, w HostWork) error {
	r := workRecord(w)
	if r.Stoppable {
		turn, err := readTurnEntryLocator(tx, meta.ID, w.Invocation.TurnID)
		if err != nil {
			return err
		}
		r.Stoppable = turn.Cancellation == ""
	}
	return member.From(tx).ReplaceWork(r.Binding, r)
}

func rebuildMemberPendingWork(ctx context.Context, tx spi.WriteTx, meta ThreadMeta) error {
	path, err := canonicalHostWorkEntries(ctx, tx, meta)
	if err != nil {
		return err
	}
	works, _, err := hostWorksFromPath(path)
	if err != nil {
		return err
	}
	if err := member.From(tx).ClearWorkInbox(); err != nil {
		return err
	}
	for _, w := range works {
		if err := storeMemberWork(tx, meta, w); err != nil {
			return err
		}
	}
	return member.From(tx).StageWorkLeaf(meta.LeafID, "")
}

func readMemberWork(ctx context.Context, tx spi.ReadTx, meta ThreadMeta, r member.WorkRecord) (HostWork, error) {
	entry, err := activeLocatedEntry(ctx, tx, meta, r.Binding)
	if err != nil {
		return HostWork{}, errors.Join(ErrWorkProjection, err)
	}
	entry, err = completeLocatedEntry(ctx, tx, entry)
	if err != nil {
		return HostWork{}, err
	}
	w, err := decodeHostWork(entry)
	if err != nil || w.State != "bound" || r.Owned == w.Inherited {
		return HostWork{}, errors.Join(ErrWorkProjection, err)
	}
	if r.Settlement != "" {
		final, err := hostWorkOnBranch(ctx, tx, meta.ID, meta.LeafID, w.ID, true)
		if err != nil || final.ID != r.Settlement {
			return HostWork{}, errors.Join(ErrWorkProjection, err)
		}
		works, _, err := hostWorksFromPath([]Entry{entry, final})
		if err != nil {
			return HostWork{}, err
		}
		w = works[0]
	} else if _, err := readEntryLocator(tx, meta.ID, hostWorkEntryID(w.ID, true)); !errors.Is(err, ErrEntryNotFound) || errors.Is(err, ErrAuthorityCorrupt) {
		return HostWork{}, errors.Join(ErrWorkProjection, err)
	}
	for _, reference := range []string{r.Observed, r.Carried} {
		if reference == "" {
			continue
		}
		source, err := activeLocatedEntry(ctx, tx, meta, reference)
		if err != nil {
			return HostWork{}, errors.Join(ErrWorkProjection, err)
		}
		if reference == r.Observed {
			if source.Type != EntryHostWorkAdmitted && source.Type != EntryToolResult {
				return HostWork{}, ErrWorkProjection
			}
			source, err = completeLocatedEntry(ctx, tx, source)
			if err != nil {
				return HostWork{}, err
			}
			ids, err := workSubjects(source)
			if err != nil || !slices.Contains(ids, w.ID) {
				return HostWork{}, errors.Join(ErrWorkProjection, err)
			}
		} else {
			if err := loadRevisionWork(ctx, tx, &source); err != nil {
				return HostWork{}, err
			}
			matched := false
			for _, e := range source.revisionWork {
				ids, err := workSubjects(e)
				if err != nil {
					return HostWork{}, err
				}
				matched = matched || slices.Contains(ids, w.ID)
			}
			if !matched || w.State != "completed" {
				return HostWork{}, ErrWorkProjection
			}
		}
	}
	w.observedAt = r.Observed
	w.carriedAt = r.Carried
	if r.Blocked != workRecord(w).Blocked || r.Stoppable && stopWorkExecution(w).TurnID == "" {
		return HostWork{}, ErrWorkProjection
	}
	return w, nil
}

// Apply only the subjects identified by the canonical change, including
// subjects no longer ready for admission. An absent old row is corruption.
func appendMemberPendingWork(ctx context.Context, tx spi.WriteTx, meta ThreadMeta, entry Entry) error {
	if err := applyMemberWork(ctx, tx, meta, entry); err != nil {
		return err
	}
	cut := ""
	if entry.Type == EntryMessageRevision {
		revision, err := DecodeMessageRevision(entry)
		if err != nil {
			return err
		}
		cut = revision.SourceEntryID
	}
	return member.From(tx).StageWorkLeaf(entry.ID, cut)
}

func applyMemberWork(ctx context.Context, tx spi.WriteTx, meta ThreadMeta, entry Entry) error {
	journal := member.From(tx)
	if entry.Type == EntryCancelRequested {
		return journal.StopWorkForTurn(entry.TurnID)
	}
	if entry.Type == EntryMessageRevision {
		return rewindMemberWork(ctx, tx, meta, entry)
	}
	ids, err := workSubjects(entry)
	if err != nil || len(ids) == 0 {
		return err
	}
	p := newWorkProjection()
	previous := meta
	previous.LeafID = entry.ParentID
	var depth int64
	for _, id := range ids {
		row, err := journal.Work(hostWorkEntryID(id, false))
		if err != nil {
			return err
		}
		if row.Binding == "" {
			if entry.Type != EntryHostWork || entry.ID != hostWorkEntryID(id, false) {
				return ErrAuthorityCorrupt
			}
			continue
		}
		binding, err := hostWorkOnBranch(ctx, tx, meta.ID, entry.ParentID, id, false)
		if err != nil || binding.PathDepth <= depth {
			return errors.Join(ErrAuthorityCorrupt, err)
		}
		depth = binding.PathDepth
		var w HostWork
		if entry.Type == EntryHostWork {
			if row.Settlement != "" {
				return ErrAuthorityCorrupt
			}
			w, err = decodeHostWork(binding)
			w.observedAt = row.Observed
		} else {
			w, err = readMemberWork(ctx, tx, previous, row)
		}
		if err != nil {
			return err
		}
		p.seed(w)
	}
	if err := p.apply(entry); err != nil {
		return err
	}
	for _, w := range p.works {
		if err := storeMemberWork(tx, meta, w); err != nil {
			return err
		}
	}
	return nil
}

func rewindMemberWork(ctx context.Context, tx spi.WriteTx, meta ThreadMeta, entry Entry) error {
	if err := loadRevisionWork(ctx, tx, &entry); err != nil {
		return err
	}
	if len(entry.revisionWork) == 0 {
		return nil
	}
	revision, err := DecodeMessageRevision(entry)
	if err != nil {
		return err
	}
	journal := member.From(tx)
	old := meta
	old.LeafID = revision.PreviousLeafID
	removed := map[string]bool{}
	ids := map[string]bool{}
	for _, source := range entry.revisionWork {
		removed[source.ID] = true
		subjects, err := workSubjects(source)
		if err != nil {
			return err
		}
		for _, id := range subjects {
			ids[id] = true
		}
	}
	p := newWorkProjection()
	for id := range ids {
		binding := hostWorkEntryID(id, false)
		row, err := journal.Work(binding)
		if err != nil || row.Binding == "" {
			return errors.Join(ErrWorkProjection, err)
		}
		w, err := readMemberWork(ctx, tx, old, row)
		if err != nil {
			return err
		}
		if w.State != "completed" {
			return ErrAuthorityCorrupt
		}
		if removed[binding] {
			if err := journal.ReplaceWork(binding, member.WorkRecord{}); err != nil {
				return err
			}
			continue
		}
		retained, err := hostWorkOnBranch(ctx, tx, meta.ID, entry.ParentID, id, false)
		if err != nil {
			return err
		}
		if removed[row.Settlement] {
			w, err = decodeHostWork(retained)
			if err != nil {
				return err
			}
			w.observedAt = row.Observed
		}
		if removed[row.Observed] {
			w.observedAt = ""
		}
		p.seed(w)
	}
	if err := p.apply(entry); err != nil {
		return err
	}
	for _, w := range p.works {
		if err := storeMemberWork(tx, meta, w); err != nil {
			return err
		}
	}
	return nil
}

func visitMemberWork(ctx context.Context, tx spi.ReadTx, meta ThreadMeta, selection member.WorkSelection, visit func(HostWork) (bool, error)) error {
	return member.From(tx).VisitWorkInbox(selection, func(row member.WorkRecord) (bool, error) {
		w, err := readMemberWork(ctx, tx, meta, row)
		if err != nil {
			return false, err
		}
		return visit(w)
	})
}

func readMemberPendingWork(ctx context.Context, tx spi.ReadTx, meta ThreadMeta) ([]HostWork, error) {
	var works []HostWork
	err := visitMemberWork(ctx, tx, meta, member.PendingWork, func(work HostWork) (bool, error) { works = append(works, work); return false, nil })
	return works, err
}

func memberAdmissionNotice(mutation *canonicalJournalMutation, turn, run string) (Entry, error) {
	var batch workNoticeBatch
	err := visitMemberWork(mutation.ctx, mutation.tx, mutation.meta, member.ReadyWork, func(w HostWork) (bool, error) { return batch.add(w), nil })
	if err != nil {
		return Entry{}, err
	}
	mutation.validatedWork = true
	return batch.entry(mutation.meta.ID, turn, run), nil
}
