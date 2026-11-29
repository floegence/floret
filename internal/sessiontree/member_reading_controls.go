package sessiontree

import (
	"context"
	"time"

	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/threadsqlite/member"
	"github.com/floegence/floret/v7/storage/spi"
)

func (repo *BackendRepo) publishedGeneration(ctx context.Context, thread string, generation int64, read func(spi.ReadTx, ThreadMeta) error) error {
	if generation <= 0 {
		return spi.ErrInvalidArgument
	}
	return repo.publishedReadingView(ctx, thread, func(tx spi.ReadTx, meta ThreadMeta, _ bool) error {
		current, err := member.From(tx).ReadingGeneration()
		if err != nil {
			return err
		}
		if current != generation {
			return spi.ErrConflict
		}
		return read(tx, meta)
	})
}

func (repo *BackendRepo) ReadPublishedGoal(ctx context.Context, thread string, generation int64, expected ReadingGoal) (session.GoalState, error) {
	var goal session.GoalState
	if expected.EntryID == "" {
		return goal, spi.ErrInvalidArgument
	}
	err := repo.publishedGeneration(ctx, thread, generation, func(tx spi.ReadTx, meta ThreadMeta) error {
		refs, err := memberGoalRefs(member.From(tx), thread, meta.LeafID)
		if err != nil {
			return err
		}
		if refs.Change.ID != expected.EntryID || refs.Version != expected.Version || refs.Status != expected.Status {
			return spi.ErrConflict
		}
		leaf, err := readEntryLocator(tx, thread, meta.LeafID)
		if err != nil {
			return err
		}
		value, err := goalSourceState(ctx, tx, thread, leaf, refs)
		if err != nil {
			return err
		}
		if value.Version != expected.Version || value.Status != expected.Status {
			return ErrAuthorityCorrupt
		}
		goal = value
		return nil
	})
	return goal, err
}

func (repo *BackendRepo) ReadPublishedModelSources(ctx context.Context, thread string, generation int64, expected string) (ModelContextSources, error) {
	var result ModelContextSources
	if expected == "" {
		return result, spi.ErrInvalidArgument
	}
	err := repo.publishedGeneration(ctx, thread, generation, func(tx spi.ReadTx, meta ThreadMeta) error {
		ids, err := member.From(tx).ModelSources()
		if err != nil {
			return err
		}
		if len(ids) == 0 || ids[len(ids)-1] != expected {
			return spi.ErrConflict
		}
		result, err = readSelectedMemberModelSources(ctx, tx, meta, ids)
		return err
	})
	return result, err
}

func (repo *BackendRepo) ReadPublishedUsage(ctx context.Context, thread string, generation, revision int64) (ThreadContextSnapshot, error) {
	var result ThreadContextSnapshot
	err := repo.publishedGeneration(ctx, thread, generation, func(tx spi.ReadTx, meta ThreadMeta) error {
		header, err := member.From(tx).ReadingHeader()
		if err != nil {
			return err
		}
		if header.Revision != revision {
			return spi.ErrConflict
		}
		scalars, valid, err := readMemberContextScalars(ctx, tx, meta)
		if err != nil {
			return err
		}
		if !valid {
			return ErrAuthorityCorrupt
		}
		result, err = scalars.Snapshot(time.Time{})
		return err
	})
	return result, err
}
