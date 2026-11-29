package sessiontree

import (
	"context"
	"errors"
	"time"

	"github.com/floegence/floret/v7/internal/threadsqlite/member"
	"github.com/floegence/floret/v7/storage/spi"
)

type PublishedThreadSummary struct {
	Meta      ThreadMeta
	Lifecycle *WindowLifecycle
	Preview   WindowSummary
	Queued    int
	Pending   []ReadingControlSource
}

func (repo *BackendRepo) PublishedMetadata(ctx context.Context, thread string) (ThreadMeta, error) {
	var result ThreadMeta
	err := repo.publishedReadingView(ctx, thread, func(_ spi.ReadTx, meta ThreadMeta, _ bool) error {
		result = meta
		return nil
	})
	return result, err
}

func (repo *BackendRepo) PublishedSummary(ctx context.Context, thread string) (PublishedThreadSummary, error) {
	var result PublishedThreadSummary
	err := repo.publishedReadingView(ctx, thread, func(tx spi.ReadTx, meta ThreadMeta, _ bool) error {
		journal := member.From(tx)
		head, err := journal.ReadingHeader()
		if err != nil {
			return err
		}
		lifecycle, err := readMemberLifecycle(ctx, tx, meta)
		if err != nil {
			return err
		}
		result.Meta, result.Lifecycle, result.Queued = meta, lifecycle, head.QueuedCount
		if head.Summary != "" {
			result.Preview = WindowSummary{Text: head.Summary, CreatedAt: time.Unix(0, head.SummaryAt).UTC()}
		}
		if head.PendingCount == 0 {
			return nil
		}
		generation, err := journal.ReadingGeneration()
		if err != nil {
			return err
		}
		after := int64(-1)
		for {
			page, more, err := readMemberControlPage(journal, "pending", generation, head.Revision, after, 40)
			if err != nil {
				return err
			}
			result.Pending = append(result.Pending, page...)
			if !more {
				break
			}
			after = page[len(page)-1].Position
		}
		if len(result.Pending) != head.PendingCount {
			return ErrAuthorityCorrupt
		}
		return nil
	})
	if err != nil {
		return PublishedThreadSummary{}, err
	}
	return result, nil
}

type ReadingControlSource struct {
	member.ControlSource
	Entry Entry
}

func (repo *BackendRepo) ReadPublishedControlPage(ctx context.Context, thread, kind string, generation, revision, after int64, limit int) ([]ReadingControlSource, bool, error) {
	var result []ReadingControlSource
	var more bool
	err := repo.publishedReadingView(ctx, thread, func(tx spi.ReadTx, _ ThreadMeta, _ bool) error {
		var err error
		result, more, err = readMemberControlPage(member.From(tx), kind, generation, revision, after, limit)
		return err
	})
	return result, more, err
}

func readMemberControlPage(journal *member.Journal, kind string, generation, revision, after int64, limit int) ([]ReadingControlSource, bool, error) {
	sources, more, err := journal.ControlPage(kind, generation, revision, after, limit)
	if err != nil {
		return nil, false, err
	}
	result := make([]ReadingControlSource, 0, len(sources))
	for _, source := range sources {
		entry, err := readMemberControlSource(journal, kind, source)
		if err != nil {
			return nil, false, err
		}
		result = append(result, ReadingControlSource{source, entry})
	}
	return result, more, nil
}

func readMemberControlSource(journal *member.Journal, kind string, source member.ControlSource) (Entry, error) {
	event, err := journal.Entry(source.Source)
	if err != nil {
		return Entry{}, err
	}
	entry, err := memberPathEntry(journal, event)
	if err != nil {
		return Entry{}, err
	}
	if kind == "pending" {
		if ref, found := entry.bodyFields["control_output"]; found && entry.Message.ControlSignal != nil && entry.Message.ControlSignal.OutputText == "" {
			entry.Message.ControlSignal.OutputText, err = readMemberProjectionField(journal, entry.ID, CanonicalField{Field: "control_output", Bytes: ref.Bytes, SHA256: ref.SHA256})
			if err != nil {
				return Entry{}, err
			}
		}
	} else {
		if id, err := queueSourceID(entry); err != nil || id != source.ID || entry.Type != EntryQueueAdded {
			return Entry{}, errors.Join(ErrAuthorityCorrupt, err)
		}
		if kind == "restored" {
			removed, err := journal.Entry(source.Removed)
			if err != nil {
				return Entry{}, err
			}
			removal, err := memberPathEntry(journal, removed)
			if err != nil {
				return Entry{}, err
			}
			if id, err := queueSourceID(removal); err != nil || id != source.ID || removal.Type != EntryQueueDeleted || removal.Metadata["restored_from_backup"] != "true" {
				return Entry{}, errors.Join(ErrAuthorityCorrupt, err)
			}
		}
	}
	return entry, nil
}
