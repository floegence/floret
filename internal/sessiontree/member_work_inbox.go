package sessiontree

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/floegence/floret/v7/internal/threadsqlite/member"
	"github.com/floegence/floret/v7/storage/spi"
)

func rebuildMemberPendingWork(ctx context.Context, tx spi.WriteTx, meta ThreadMeta) error {
	journal := member.From(tx)
	path, err := canonicalHostWorkEntries(ctx, tx, meta)
	if err != nil {
		return err
	}
	works, observed, err := hostWorksFromPath(path)
	if err != nil {
		return err
	}
	if err := journal.ClearWorkInbox(); err != nil {
		return err
	}
	for _, work := range works {
		binding := hostWorkEntryID(work.ID, false)
		if observed[work.ID] && work.State != "bound" {
			continue
		}
		if err := journal.BindInboxWork(binding, !work.Inherited); err != nil {
			return err
		}
		if observed[work.ID] {
			if err := journal.ObserveInboxWork(binding, false); err != nil {
				return err
			}
		} else if work.State != "bound" {
			if err := journal.SettleInboxWork(binding, hostWorkEntryID(work.ID, true), stopWorkExecution(work).TurnID != ""); err != nil {
				return err
			}
		}
	}
	return nil
}

func appendMemberPendingWork(ctx context.Context, tx spi.WriteTx, meta ThreadMeta, entry Entry) error {
	journal := member.From(tx)
	switch entry.Type {
	case EntryHostWork:
		work, err := decodeHostWork(entry)
		if err != nil {
			return err
		}
		bindingID := hostWorkEntryID(work.ID, false)
		if work.State == "bound" {
			return journal.BindInboxWork(bindingID, !work.Inherited)
		}
		binding, err := hostWorkOnBranch(ctx, tx, meta.ID, entry.ParentID, work.ID, false)
		if err != nil {
			return err
		}
		if _, _, err := hostWorksFromPath([]Entry{binding, entry}); err != nil {
			return err
		}
		return journal.SettleInboxWork(bindingID, entry.ID, stopWorkExecution(work).TurnID != "")
	case EntryToolResult:
		if result := entry.Message.ToolResult; result != nil && result.ObservedHostWork != "" {
			if _, err := hostWorkOnBranch(ctx, tx, meta.ID, entry.ParentID, result.ObservedHostWork, false); err != nil {
				return err
			}
			return journal.ObserveInboxWork(hostWorkEntryID(result.ObservedHostWork, false), false)
		}
	case EntryHostWorkAdmitted:
		var ids []string
		if err := validateHostWorkEntry(entry); err != nil {
			return err
		}
		if err := json.Unmarshal(entry.Payload, &ids); err != nil {
			return err
		}
		var expected strings.Builder
		for _, id := range ids {
			final, err := hostWorkOnBranch(ctx, tx, meta.ID, entry.ParentID, id, true)
			if err != nil {
				return err
			}
			work, err := decodeHostWork(final)
			if err != nil {
				return err
			}
			expected.WriteString(hostWorkNotice(work))
			if err := journal.ObserveInboxWork(hostWorkEntryID(id, false), true); err != nil {
				return err
			}
		}
		if expected.String() != entry.Message.Content {
			return ErrAuthorityCorrupt
		}
	}
	return nil
}

func visitMemberWork(ctx context.Context, tx spi.ReadTx, meta ThreadMeta, selection member.WorkSelection, visit func(HostWork) (bool, error)) error {
	return member.From(tx).VisitWorkInbox(selection, func(binding, settlement string) (bool, error) {
		entry, err := activeLocatedEntry(ctx, tx, meta, binding)
		if err != nil {
			return false, err
		}
		entry, err = completeLocatedEntry(ctx, tx, entry)
		if err != nil {
			return false, err
		}
		work, err := decodeHostWork(entry)
		if err != nil || work.State != "bound" || binding != hostWorkEntryID(work.ID, false) {
			return false, errors.Join(ErrAuthorityCorrupt, err)
		}
		if settlement == "" {
			_, err = activeEntryLocator(ctx, tx, meta, hostWorkEntryID(work.ID, true))
			if !errors.Is(err, ErrEntryNotFound) || errors.Is(err, ErrAuthorityCorrupt) {
				return false, errors.Join(ErrAuthorityCorrupt, err)
			}
		} else {
			if settlement != hostWorkEntryID(work.ID, true) {
				return false, ErrAuthorityCorrupt
			}
			final, err := hostWorkOnBranch(ctx, tx, meta.ID, meta.LeafID, work.ID, true)
			if err != nil {
				return false, err
			}
			works, _, err := hostWorksFromPath([]Entry{entry, final})
			if err != nil {
				return false, err
			}
			work = works[0]
		}
		if selection == member.PendingWork && (work.Inherited || work.State != "bound") || selection == member.StoppableWork && stopWorkExecution(work).TurnID == "" {
			return false, ErrAuthorityCorrupt
		}
		return visit(work)
	})
}

func readMemberPendingWork(ctx context.Context, tx spi.ReadTx, meta ThreadMeta) ([]HostWork, error) {
	var works []HostWork
	err := visitMemberWork(ctx, tx, meta, member.PendingWork, func(work HostWork) (bool, error) { works = append(works, work); return false, nil })
	return works, err
}

func memberAdmissionNotice(mutation *canonicalJournalMutation, turn, run string) (Entry, error) {
	var works []HostWork
	size := 0
	err := visitMemberWork(mutation.ctx, mutation.tx, mutation.meta, member.ReadyWork, func(work HostWork) (bool, error) {
		size += len(hostWorkNotice(work))
		if size > 8192 {
			return true, nil
		}
		works = append(works, work)
		return size == 8192, nil
	})
	if err != nil {
		return Entry{}, err
	}
	mutation.validatedWork = true
	return hostWorkAdmissionForWorks(works, nil, mutation.meta.ID, turn, run)
}
