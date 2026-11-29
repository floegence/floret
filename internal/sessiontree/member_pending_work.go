package sessiontree

import (
	"context"
	"errors"

	"github.com/floegence/floret/v7/internal/threadsqlite/member"
	"github.com/floegence/floret/v7/storage/spi"
)

func rebuildMemberPendingWork(ctx context.Context, tx spi.WriteTx, meta ThreadMeta) error {
	journal := member.From(tx)
	path, err := canonicalHostWorkEntries(ctx, tx, meta)
	if err != nil {
		return err
	}
	works, _, err := hostWorksFromPath(path)
	if err != nil {
		return err
	}
	if err := journal.ClearPendingHostWork(); err != nil {
		return err
	}
	for _, work := range pendingHostWorks(works) {
		if err := journal.SetPendingHostWork(hostWorkEntryID(work.ID, false), true); err != nil {
			return err
		}
	}
	return nil
}

func appendMemberPendingWork(ctx context.Context, tx spi.WriteTx, meta ThreadMeta, entry Entry) error {
	if entry.Type != EntryHostWork {
		return nil
	}
	work, err := decodeHostWork(entry)
	if err != nil || work.Inherited {
		return err
	}
	if work.State != "bound" {
		binding, err := hostWorkOnBranch(ctx, tx, meta.ID, entry.ParentID, work.ID, false)
		if err != nil {
			return err
		}
		if _, _, err := hostWorksFromPath([]Entry{binding, entry}); err != nil {
			return err
		}
	}
	return member.From(tx).SetPendingHostWork(hostWorkEntryID(work.ID, false), work.State == "bound")
}

func readMemberPendingWork(ctx context.Context, tx spi.ReadTx, meta ThreadMeta) ([]HostWork, error) {
	ids, err := member.From(tx).PendingHostWorkBindings()
	if err != nil {
		return nil, err
	}
	var works []HostWork
	for _, id := range ids {
		entry, err := activeLocatedEntry(ctx, tx, meta, id)
		if err != nil {
			return nil, err
		}
		work, err := decodeHostWork(entry)
		if err != nil || work.State != "bound" || work.Inherited {
			return nil, errors.Join(ErrAuthorityCorrupt, err)
		}
		_, err = activeEntryLocator(ctx, tx, meta, hostWorkEntryID(work.ID, true))
		if !errors.Is(err, ErrEntryNotFound) {
			return nil, errors.Join(ErrAuthorityCorrupt, err)
		}
		works = append(works, work)
	}
	return works, nil
}
