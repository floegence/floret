package sessiontree

import (
	"context"
	"errors"

	"github.com/floegence/floret/v7/internal/threadsqlite/member"
	"github.com/floegence/floret/v7/storage/spi"
)

// ValidateMessageRevision reads and validates one immutable revision without
// materializing the historical path. Member journals use their indexed source
// projections; legacy adapters retain the complete-path contract.
func (repo *BackendRepo) ValidateMessageRevision(ctx context.Context, threadID string, entry Entry) (Entry, error) {
	var source Entry
	err := repo.canonicalThreadView(ctx, threadID, func(tx spi.ReadTx, meta ThreadMeta) error {
		revision, err := DecodeMessageRevision(entry)
		if err != nil || entry.ThreadID != threadID || revision.SourceThreadID != threadID {
			return errors.Join(ErrAuthorityCorrupt, err)
		}
		if journal := member.From(tx); journal != nil {
			if err := validateMemberMessageRevisionSource(ctx, tx, meta, entry); err != nil {
				return err
			}
			event, err := journal.Entry(revision.SourceEntryID)
			if err != nil {
				return err
			}
			source, err = materializeMemberEntry(journal, event)
			return err
		}
		path, err := canonicalCompletePath(ctx, tx, threadID, revision.PreviousLeafID)
		if err != nil {
			return err
		}
		if err := ValidateMessageRevisionSource(entry, path); err != nil {
			return err
		}
		source, err = LatestEditableInput(path)
		return err
	}, func(memory *MemoryRepo) error {
		revision, err := DecodeMessageRevision(entry)
		if err != nil {
			return err
		}
		path, err := memory.Path(ctx, threadID, revision.PreviousLeafID)
		if err != nil {
			return err
		}
		if err := ValidateMessageRevisionSource(entry, path); err != nil {
			return err
		}
		source, err = LatestEditableInput(path)
		return err
	})
	return source, err
}
