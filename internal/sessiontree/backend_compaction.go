package sessiontree

import (
	"context"
	"errors"
)

// CompactionPath is validated in full but only usable as input to
// BuildProviderContext. Journal-only tool presentation is not retained.
func CompactionPath(ctx context.Context, repo JournalRepo, thread, leaf string) ([]Entry, error) {
	if backend, ok := repo.(*BackendRepo); ok {
		return backend.readPath(ctx, thread, leaf, true)
	}
	return repo.Path(ctx, thread, leaf)
}

func (repo *BackendRepo) CommitContextCompaction(ctx context.Context, req ContextCompactionCommit) (ContextCompactionCommitResult, error) {
	if err := validateContextCompactionCommit(req); err != nil {
		return ContextCompactionCommitResult{}, err
	}
	threadID, turnID, runID := req.Summary.ThreadID, req.Summary.TurnID, req.Summary.RunID
	var result ContextCompactionCommitResult
	err := repo.canonicalJournalUpdate(ctx, threadID, func(mutation *canonicalJournalMutation) error {
		cancelled, err := canonicalTurnAuthority(mutation.tx, threadID, turnID, runID)
		if err != nil {
			return err
		}
		started, err := readCanonicalEntryMetadata(mutation.tx, threadID, runtimeTurnStartedEntryID(turnID))
		if err != nil || !compactionAdmissionMatches(started, req) {
			return errors.Join(ErrAuthorityCorrupt, err)
		}
		if cancelled {
			return context.Canceled
		}
		// Compaction explicitly consumes the complete eligible canonical history.
		// Ordinary turn writes do not use this full-context operation.
		path, err := readCanonicalPath(ctx, mutation.tx, threadID, mutation.meta.LeafID, true)
		if err != nil {
			return err
		}
		if _, err := projectContextCompactionCommit(path, req); err != nil {
			return err
		}
		for index, pending := range []Entry{req.Summary, req.Lifecycle, req.Estimate} {
			entry, err := mutation.append(pending, AppendOptions{})
			if err != nil {
				return err
			}
			if index == 0 {
				result.Summary = entry
			}
			result.Facts = append(result.Facts, entry)
		}
		if err := clearProviderState(mutation.tx, threadID); err != nil {
			return err
		}
		if req.Finish != nil {
			var finished FinishTurnResult
			if err := mutation.finishTurn(*req.Finish, &finished); err != nil {
				return err
			}
			result.Facts = append(result.Facts, finished.Terminal)
		}
		// Appends cannot change the validated prefix in this transaction.
		// Read back every appended fact and verify the link across the cut.
		if len(path) == 0 {
			return ErrAuthorityCorrupt
		}
		err = visitCanonicalPathMetadataAfter(ctx, mutation.tx, threadID, mutation.meta.LeafID, path[len(path)-1].PathDepth, func(entry Entry) error {
			last := path[len(path)-1]
			if entry.ParentID != last.ID || entry.PathDepth != last.PathDepth+1 {
				return ErrAuthorityCorrupt
			}
			complete, err := completeLocatedEntry(ctx, mutation.tx, entry)
			if err != nil {
				return err
			}
			path = append(path, complete)
			return nil
		})
		if err != nil {
			return err
		}
		if path[len(path)-1].ID != mutation.meta.LeafID {
			return ErrAuthorityCorrupt
		}
		result.Messages, err = BuildContextChecked(path, ContextOptions{})
		return err
	}, func(memory *MemoryRepo) error {
		var err error
		result, err = memory.CommitContextCompaction(ctx, req)
		return err
	})
	if err != nil {
		return ContextCompactionCommitResult{}, err
	}
	return result, nil
}
