package sessiontree

import (
	"context"

	"github.com/floegence/floret/v7/internal/threadsqlite/member"
	"github.com/floegence/floret/v7/storage/spi"
)

func FinalResponseCovered(ctx context.Context, repo JournalRepo, thread, turn, run string, projected map[string]bool) (bool, error) {
	if reader, ok := repo.(interface {
		finalResponseCovered(context.Context, string, string, string, map[string]bool) (bool, error)
	}); ok {
		return reader.finalResponseCovered(ctx, thread, turn, run, projected)
	}
	canonical, ok := repo.(CanonicalTurnReadRepo)
	if !ok {
		return false, ErrUnsupportedStoreCapability
	}
	result, err := canonical.ReadCanonicalTurn(ctx, thread, turn)
	return canonicalResponseCovered(result, run, projected), err
}

func canonicalResponseCovered(result CanonicalTurnRead, run string, projected map[string]bool) bool {
	segmented := false
	for _, item := range result.Turn.Entries {
		entry := item.Entry
		if entry.Type == EntryTurnMarker && entry.TurnStatus == TurnStarted {
			segmented = entry.Metadata[ResponseSegmentsMetadataKey] == "1"
		}
		if entry.RunID == run && entry.Type == EntryAssistantMessage && entry.Message.Content != "" && !projected[entry.ID] {
			return false
		}
	}
	return segmented
}

func (repo *BackendRepo) finalResponseCovered(ctx context.Context, thread, turn, run string, projected map[string]bool) (bool, error) {
	var covered bool
	err := repo.canonicalThreadView(ctx, thread, func(tx spi.ReadTx, meta ThreadMeta) error {
		journal := member.From(tx)
		if journal == nil {
			result, err := newCanonicalTurnReader(ctx, tx).read(thread, turn, meta.LeafID)
			covered = canonicalResponseCovered(result, run, projected)
			return err
		}
		var err error
		covered, err = memberResponseCovered(ctx, tx, meta, turn, run, projected)
		return err
	}, func(memory *MemoryRepo) error {
		result, err := memory.ReadCanonicalTurn(ctx, thread, turn)
		covered = canonicalResponseCovered(result, run, projected)
		return err
	})
	return covered && err == nil, err
}

func memberResponseCovered(ctx context.Context, tx spi.ReadTx, meta ThreadMeta, turn, run string, projected map[string]bool) (bool, error) {
	journal := member.From(tx)
	leaf, err := readEntryLocator(tx, meta.ID, meta.LeafID)
	if err != nil {
		return false, err
	}
	var covered bool
	started := 0
	err = visitMemberSelection(ctx, tx, meta, leaf, member.SourceSelection{Turn: turn, StartedOnly: true}, func(event member.EntryEvent) (bool, error) {
		entry, err := materializeMemberEntry(journal, event)
		started++
		covered = entry.Metadata[ResponseSegmentsMetadataKey] == "1"
		return started > 1, err
	})
	if err != nil {
		return false, err
	}
	if started == 0 {
		return false, ErrCanonicalTurnNotFound
	}
	if started > 1 {
		return false, ErrAuthorityCorrupt
	}
	if !covered {
		return false, nil
	}
	err = visitMemberSelection(ctx, tx, meta, leaf, member.SourceSelection{Turn: turn, Run: run, Kinds: []string{string(EntryAssistantMessage)}}, func(event member.EntryEvent) (bool, error) {
		if projected[event.ID] {
			return false, nil
		}
		entry, err := memberPathEntry(journal, event)
		covered = entry.bodyFields["content"].Bytes == 0
		return !covered, err
	})
	return covered && err == nil, err
}
