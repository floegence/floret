package sessiontree

import (
	"context"
	"errors"
	"strings"

	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/threadsqlite/member"
	"github.com/floegence/floret/v7/storage/spi"
)

// A normal SQLite path is already ordered and unique. Reduce each verified
// entry before reading the next page. A Retry can discard a suffix, so only
// that case needs selection over the original entries in the same transaction.
type forwardContext struct {
	ContextReducer
	previous Entry
	count    int
}

var errSelectRetryPath = errors.New("retry requires context selection")

func (p *forwardContext) reserve(depth int64) {
	if depth >= 1024 {
		p.messages = make([]session.Message, 0, min(depth, 256<<10))
	}
}

func (p *forwardContext) add(entry Entry) error {
	if strings.TrimSpace(entry.ID) == "" {
		return ErrAuthorityCorrupt
	}
	if hasRetrySource(entry) {
		return errSelectRetryPath
	}
	if entry.Type == EntryCompaction {
		p.previous = entry
	}
	p.count++
	return p.Append([]Entry{contextSource(entry)})
}

func selectedContext(path []Entry) (forwardContext, error) {
	p, err := BuildProviderContext(path)
	if err != nil {
		return forwardContext{}, err
	}
	return forwardContext{ContextReducer: p.ContextReducer, previous: p.PreviousCompaction(), count: len(path)}, nil
}

func readCompactionContext(ctx context.Context, tx spi.ReadTx, thread, leaf string) (forwardContext, error) {
	var p forwardContext
	if journal := member.From(tx); journal != nil && leaf != "" {
		node, err := readEntryLocator(tx, thread, leaf)
		if err != nil {
			return p, err
		}
		if node.Depth <= 0 {
			return p, ErrAuthorityCorrupt
		}
		p.reserve(node.Depth)
		err = journal.VisitPathAfter(leaf, 0, func(event member.EntryEvent) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			entry, err := completeMemberPathEntry(journal, event)
			if err != nil {
				return err
			}
			return p.add(entry)
		})
		if !errors.Is(err, errSelectRetryPath) {
			return p, err
		}
		p = forwardContext{}
	}
	path, err := readCanonicalPath(ctx, tx, thread, leaf, true)
	if err != nil {
		return forwardContext{}, err
	}
	return selectedContext(path)
}

// CompactionContext authenticates the complete path, including non-model
// records, without retaining a second transcript of raw events and activities.
func CompactionContext(ctx context.Context, repo JournalRepo, thread, leaf string) ([]session.Message, Entry, error) {
	// The storage kernel embeds BackendRepo. Dispatch on the capability so
	// wrapped backends keep the same transaction and bounded read path.
	if reader, ok := repo.(interface {
		readCompactionProjection(context.Context, string, string) ([]session.Message, Entry, error)
	}); ok {
		return reader.readCompactionProjection(ctx, thread, leaf)
	}
	entries, err := repo.Path(ctx, thread, leaf)
	if err != nil {
		return nil, Entry{}, err
	}
	projection, err := selectedContext(entries)
	if err != nil {
		return nil, Entry{}, err
	}
	return projection.Messages(), projection.previous, nil
}

func (repo *BackendRepo) readCompactionProjection(ctx context.Context, thread, leaf string) (messages []session.Message, previous Entry, err error) {
	err = repo.canonicalThreadView(ctx, thread, func(tx spi.ReadTx, meta ThreadMeta) error {
		if leaf == "" {
			leaf = meta.LeafID
		}
		projection, readErr := readCompactionContext(ctx, tx, thread, leaf)
		if readErr == nil {
			messages, previous = projection.Messages(), projection.previous
		}
		return readErr
	}, func(memory *MemoryRepo) error {
		var readErr error
		messages, previous, readErr = CompactionContext(ctx, memory, thread, leaf)
		return readErr
	})
	return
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
		leaf := mutation.meta.LeafID
		active, err := readCompactionContext(ctx, mutation.tx, threadID, leaf)
		if err != nil {
			return err
		}
		projected, err := validateCompactionProjection(active, req)
		if err != nil {
			return err
		}
		for index, pending := range []Entry{req.Summary, req.Lifecycle, req.Estimate} {
			var checkpoint verifiedCheckpoint
			if index == 0 {
				checkpoint = projected
			}
			entry, err := mutation.appendProjectedFact(pending, AppendOptions{}, false, checkpoint)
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
		if active.count == 0 {
			return ErrAuthorityCorrupt
		}
		depth := int64(active.count)
		err = visitCanonicalPathMetadataAfter(ctx, mutation.tx, threadID, mutation.meta.LeafID, depth, func(entry Entry) error {
			if entry.ParentID != leaf || entry.PathDepth != depth+1 {
				return ErrAuthorityCorrupt
			}
			complete, err := completeLocatedEntry(ctx, mutation.tx, entry)
			if err != nil {
				return err
			}
			leaf, depth = entry.ID, entry.PathDepth
			return active.Append([]Entry{complete})
		})
		if err != nil {
			return err
		}
		if leaf != mutation.meta.LeafID {
			return ErrAuthorityCorrupt
		}
		result.Messages = active.Messages()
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
