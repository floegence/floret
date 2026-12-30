package sessiontree

import (
	"context"
	"errors"
	"time"

	"github.com/floegence/floret/v7/internal/threadsqlite/member"
)

func (repo *BackendRepo) MoveLeaf(ctx context.Context, threadID, entryID string) error {
	return repo.canonicalJournalUpdate(ctx, threadID, func(mutation *canonicalJournalMutation) error {
		if err := lifecycleRejectsWrite(mutation.meta); err != nil {
			return err
		}
		if entryID != "" {
			if _, err := readCanonicalEntryMetadata(mutation.tx, threadID, entryID); err != nil {
				return err
			}
		} else {
			count, err := readJournalCount(mutation.tx, threadID)
			if err != nil {
				return err
			}
			if count != 0 {
				return ErrAuthorityCorrupt
			}
		}
		original := mutation.meta
		mutation.meta.LeafID, mutation.meta.UpdatedAt = entryID, time.Now()
		path, err := canonicalHostWorkEntries(ctx, mutation.tx, mutation.meta)
		if err != nil {
			return err
		}
		works, _, err := hostWorksFromPath(path)
		if err != nil {
			return err
		}
		if len(works) != 0 && original.LeafID != entryID {
			previous, err := canonicalHostWorkPath(ctx, mutation.tx, original)
			if err != nil {
				return err
			}
			err = validateWritableWorkMove(previous, works, func(cancel Entry) (bool, error) {
				tip, err := readEntryLocator(mutation.tx, threadID, entryID)
				if err != nil || cancel.PathDepth > tip.Depth {
					return false, err
				}
				ancestor, err := entryAncestor(ctx, mutation.tx, threadID, tip, cancel.PathDepth)
				return ancestor.ID == cancel.ID, err
			})
			if err != nil {
				return err
			}
		}
		for _, w := range pendingHostWorks(works) {
			if _, err := readEntryLocator(mutation.tx, threadID, hostWorkEntryID(w.ID, true)); err == nil {
				return ErrRequestConflict
			} else if !errors.Is(err, ErrEntryNotFound) || errors.Is(err, ErrAuthorityCorrupt) {
				return err
			}
		}
		if err := persistThreadMetadata(ctx, mutation.tx, mutation.meta); err != nil {
			return err
		}
		mutation.query, err = rebuildCanonicalQuery(ctx, mutation.tx, mutation.meta)
		if err != nil || member.From(mutation.tx) != nil {
			return err
		}
		return rebuildItemMembership(ctx, mutation.tx, mutation.meta)
	}, func(memory *MemoryRepo) error { return memory.MoveLeaf(ctx, threadID, entryID) })
}
