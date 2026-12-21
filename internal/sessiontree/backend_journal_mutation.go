package sessiontree

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/storagebridge"
	"github.com/floegence/floret/v7/internal/threadsqlite/member"
	"github.com/floegence/floret/v7/storage/spi"
)

// A mutation owns only new facts and the current thread metadata. Canonical
// records remain the authority; derived cache changes publish after commit.
type canonicalJournalMutation struct {
	ctx           context.Context
	repo          *BackendRepo
	tx            spi.WriteTx
	meta          ThreadMeta
	query         *queryThread
	entries       []Entry
	parentID      string
	workWindow    *workAdmissionWindow
	validatedWork bool
	locatorTurn   string
	locator       turnEntryLocator
}

func (repo *BackendRepo) canonicalJournalUpdate(ctx context.Context, threadID string, mutate func(*canonicalJournalMutation) error, legacy func(*MemoryRepo) error) error {
	return repo.canonicalJournalUpdateWithRecords(ctx, threadID, mutate, legacy, nil)
}

func (repo *BackendRepo) canonicalMessageEditUpdate(ctx context.Context, threadID string, mutate func(*canonicalJournalMutation) error, legacy func(*MemoryRepo) error) error {
	return repo.canonicalJournalUpdateConfigured(ctx, threadID, mutate, legacy, nil, true)
}

func (repo *BackendRepo) canonicalJournalUpdateWithRecords(ctx context.Context, threadID string, mutate func(*canonicalJournalMutation) error, legacy func(*MemoryRepo) error, settle func(spi.WriteTx) error) error {
	return repo.canonicalJournalUpdateConfigured(ctx, threadID, mutate, legacy, settle, false)
}

func (repo *BackendRepo) canonicalJournalUpdateConfigured(ctx context.Context, threadID string, mutate func(*canonicalJournalMutation) error, legacy func(*MemoryRepo) error, settle func(spi.WriteTx) error, boundedMessageEdit bool) error {
	if repo == nil || ctx == nil || strings.TrimSpace(threadID) == "" {
		return spi.ErrInvalidArgument
	}
	if repo.waitForReady != nil {
		if err := repo.waitForReady(ctx); err != nil {
			return err
		}
	}
	if delegate := repo.delegate.Load(); delegate != nil {
		return delegate.canonicalJournalUpdateConfigured(ctx, threadID, mutate, legacy, settle, boundedMessageEdit)
	}
	if repo.domainFormat().version < backendDomainV32Version {
		if settle == nil {
			return repo.updateThread(ctx, threadID, legacy)
		}
		return repo.UpdateThreadDomain(ctx, threadID, func(memory *MemoryRepo, tx spi.WriteTx) error {
			if err := legacy(memory); err != nil {
				return err
			}
			return settle(tx)
		})
	}
	if boundedMessageEdit && !member.Enabled(repo.backend) {
		boundedMessageEdit = false
	}
	if err := repo.prepareThreadIfNeeded(ctx, threadID); err != nil {
		return err
	}
	for {
		var continuation *canonicalQueryContinuation
		var err error
		if boundedMessageEdit {
			continuation, err = repo.loadMessageEditContinuation(ctx, threadID)
		} else {
			continuation, err = repo.loadQueryContinuation(ctx, threadID)
		}
		if errors.Is(err, spi.ErrConflict) {
			continue
		}
		if err != nil {
			return err
		}
		retry, err := func() (bool, error) {
			repo.mu.Lock()
			defer repo.mu.Unlock()
			mutation := &canonicalJournalMutation{ctx: ctx, repo: repo, query: continuation.state}
			stale := false
			var parent identity.ThreadID
			if repo.parentEventsEnabled() {
				parent = identity.ThreadID(continuation.parentID)
			}
			err := storagebridge.UpdateRelatedThread(ctx, repo.backend, identity.ThreadID(threadID), parent, func(tx spi.WriteTx) error {
				if err := continuation.verify(tx); err != nil {
					stale = errors.Is(err, spi.ErrConflict)
					return err
				}
				meta, err := readPublishedThreadMeta(tx, backendDomainV32Format, threadID)
				if err != nil {
					return err
				}
				mutation.tx, mutation.meta = tx, meta
				if err := mutate(mutation); err != nil {
					return err
				}
				if err := mutation.publishParentEvents(); err != nil {
					return err
				}
				if settle != nil {
					if err := settle(tx); err != nil {
						return err
					}
				}
				return ctx.Err()
			})
			if err != nil {
				return stale, threadRouteError(err)
			}
			repo.installJournalMutation(mutation)
			return false, nil
		}()
		if !retry {
			return err
		}
	}
}

func (repo *BackendRepo) installJournalMutation(mutation *canonicalJournalMutation) {
	repo.advanceWorkAdmission(mutation)
	repo.threadMemoryID, repo.threadMemory = "", nil
	repo.rememberVerifiedThread(mutation.meta.ID, mutation.meta.LeafID)
	if mutation.query != nil {
		repo.installQueryThreads(map[string]*queryThread{mutation.meta.ID: mutation.query})
	} else {
		delete(repo.queryThreads, mutation.meta.ID)
	}
	var observed []string
	if mutation.parentID != "" {
		delete(repo.queryThreads, mutation.parentID)
		delete(repo.verifiedThreadLeaves, mutation.parentID)
		observed = append(observed, mutation.parentID)
	}
	for _, entry := range mutation.entries {
		if entry.Type == EntryParentEvent || entry.Type == EntryParentEventsAdmitted {
			observed = append(observed, mutation.meta.ID)
			break
		}
	}
	if len(observed) > 0 && repo.parentEventObserver != nil {
		go repo.parentEventObserver(observed)
	}
}

func (mutation *canonicalJournalMutation) append(entry Entry, options AppendOptions) (Entry, error) {
	return mutation.appendFact(entry, options, false)
}

func (mutation *canonicalJournalMutation) appendFact(entry Entry, options AppendOptions, settlement bool) (Entry, error) {
	return mutation.appendProjectedFact(entry, options, settlement, nil)
}

func (mutation *canonicalJournalMutation) appendProjectedFact(entry Entry, options AppendOptions, settlement bool, checkpoint verifiedCheckpoint) (Entry, error) {
	previous := mutation.meta
	if options.Now.IsZero() && entry.CreatedAt.IsZero() {
		options.Now = mutation.repo.now()
	}
	saved, meta, err := mutation.appendCanonicalEntry(entry, options, settlement)
	if err != nil {
		return Entry{}, fmt.Errorf("append %s: %w", entry.Type, err)
	}
	projected, err := appendCanonicalQuery(mutation.ctx, mutation.tx, previous, meta, saved, mutation.query, checkpoint)
	if err != nil {
		return Entry{}, fmt.Errorf("index %s: %w", entry.Type, err)
	}
	mutation.meta, mutation.query = meta, projected
	mutation.entries = append(mutation.entries, saved)
	return saved, nil
}

func (mutation *canonicalJournalMutation) publishParentEvents() error {
	if !mutation.repo.parentEventsEnabled() {
		return nil
	}
	publish := func(source Entry) error {
		event, found, err := canonicalAutomaticParentEvent(mutation.ctx, mutation.tx, mutation.meta, source)
		if err != nil || !found {
			return err
		}
		target, err := storagebridge.RelatedWriter(mutation.tx, identity.ThreadID(event.ParentThreadID))
		if err != nil {
			return err
		}
		appended, err := appendCanonicalParentEvent(mutation.ctx, target, event)
		if err == nil && appended {
			mutation.parentID = event.ParentThreadID
		}
		return err
	}
	for _, entry := range mutation.entries {
		if err := publish(entry); err != nil {
			return err
		}
		if entry.Type == EntryTurnMarker && entry.TurnStatus == TurnWaiting && mutation.meta.ParentThreadID != "" {
			if err := visitCanonicalTurnEntries(mutation.ctx, mutation.tx, mutation.meta.ID, entry.TurnID, func(source Entry) error {
				if source.Type == EntryToolResult && source.RunID == entry.RunID {
					return publish(source)
				}
				return nil
			}); err != nil {
				return err
			}
		}
		if entry.Type == EntryInteractionDone {
			mutation.parentID = mutation.meta.ParentThreadID
		}
	}
	if mutation.meta.ParentThreadID != "" && len(mutation.entries) > 0 {
		count, err := readJournalCount(mutation.tx, mutation.meta.ID)
		if err != nil {
			return err
		}
		return advanceParentRecoverySource(mutation.tx, mutation.meta.ID, count-len(mutation.entries), count)
	}
	return nil
}
