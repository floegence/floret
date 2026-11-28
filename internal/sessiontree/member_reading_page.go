package sessiontree

import (
	"cmp"
	"context"
	"errors"
	"slices"

	"github.com/floegence/floret/v7/internal/storagecodec"
	"github.com/floegence/floret/v7/internal/threadsqlite/member"
	"github.com/floegence/floret/v7/storage/spi"
)

type ReadingPageOptions struct {
	ThreadID   string
	Parent     member.NodeKey
	Anchor     *member.NodeKey
	Generation int64
	Before     bool
	Inclusive  bool
	Limit      int
}

type ReadingPageNode struct {
	member.ReadingNode
	Compaction *ReadingCompaction
	Receipt    *ParentEventRecord
	Depth      int64
	Detail     memberWindowDetail
}

type ReadingPage struct {
	LeafID     string
	Generation int64
	HasMore    bool
	Nodes      []ReadingPageNode
	Entries    []PathProjectionEntry
	Turns      map[string]ReadingTurn
}

type ReadingPageReader interface {
	ReadNodePage(context.Context, ReadingPageOptions, func(PathMetadata, bool) []string) (ReadingPage, error)
	LocateReadingNode(context.Context, string, member.NodeKey) (int64, []member.NodeKey, error)
}

func (repo *BackendRepo) SupportsReadingPages() bool {
	if delegate := repo.delegate.Load(); delegate != nil {
		return delegate.SupportsReadingPages()
	}
	return member.Enabled(repo.backend)
}

func (repo *BackendRepo) LocateReadingNode(ctx context.Context, thread string, key member.NodeKey) (int64, []member.NodeKey, error) {
	var generation int64
	var ancestors []member.NodeKey
	err := repo.canonicalThreadView(ctx, thread, func(tx spi.ReadTx, _ ThreadMeta) error {
		if key.Kind == "receipt" && !repo.parentEventsEnabled() {
			return spi.ErrNotFound
		}
		journal := member.From(tx)
		if journal == nil {
			return ErrUnsupportedStoreCapability
		}
		var err error
		generation, err = journal.ReadingGeneration()
		if err != nil {
			return err
		}
		ancestors, err = journal.NodeAncestors(key)
		return err
	}, func(*MemoryRepo) error { return ErrUnsupportedStoreCapability })
	if err != nil {
		return 0, nil, err
	}
	return generation, ancestors, nil
}

func (repo *BackendRepo) ReadNodePage(ctx context.Context, input ReadingPageOptions, fields func(PathMetadata, bool) []string) (ReadingPage, error) {
	if fields == nil || input.Limit < 1 || input.Limit > 40 || input.Generation < 0 || input.Anchor != nil && input.Generation == 0 {
		return ReadingPage{}, spi.ErrInvalidArgument
	}
	var page ReadingPage
	err := repo.canonicalThreadView(ctx, input.ThreadID, func(tx spi.ReadTx, meta ThreadMeta) error {
		journal := member.From(tx)
		if journal == nil {
			return ErrUnsupportedStoreCapability
		}
		generation, err := journal.ReadingGeneration()
		if err != nil {
			return err
		}
		if input.Generation != 0 && input.Generation != generation {
			return spi.ErrConflict
		}
		nodes, more, err := journal.NodePage(input.Parent, input.Anchor, input.Inclusive, input.Before, input.Limit, repo.parentEventsEnabled())
		if err != nil {
			return err
		}
		page = ReadingPage{LeafID: meta.LeafID, Generation: generation, HasMore: more, Nodes: make([]ReadingPageNode, len(nodes))}
		var turnIDs []string
		for _, node := range nodes {
			if node.Turn != "" {
				turnIDs = append(turnIDs, node.Turn)
			}
		}
		slices.Sort(turnIDs)
		turns, err := journal.TurnSummaries(slices.Compact(turnIDs))
		if err != nil {
			return err
		}
		page.Turns = make(map[string]ReadingTurn, len(turns))
		for id, raw := range turns {
			var turn ReadingTurn
			if err := storagecodec.DecodeJSON(raw, &turn); err != nil {
				return errors.Join(ErrAuthorityCorrupt, err)
			}
			page.Turns[id] = turn
		}
		events, err := journal.PageSources(nodes)
		if err != nil {
			return err
		}
		entries := make(map[string]Entry, len(events))
		payloads := make(map[string]*memberEntryData, len(events))
		bySeq := make(map[int64]Entry, len(events))
		for seq, event := range events {
			data, err := readMemberEntryData(journal, event)
			if err != nil {
				return err
			}
			fact := data.Facts
			fact.Type = EntryType(event.Kind)
			if windowGoalSource(fact) {
				event, err = journal.Entry(event.ID)
				if err != nil {
					return err
				}
			}
			entry, err := memberPathEntryData(journal, event, data)
			if err != nil {
				return err
			}
			bySeq[seq], entries[event.ID], payloads[event.ID] = entry, entry, data
		}
		var leaf entryLocator
		receipts := map[string][]*ParentEventRecord{}
		for index, node := range nodes {
			out := &page.Nodes[index]
			out.ReadingNode = node
			if node.Kind == "receipt" {
				var value readingReceiptSummary
				if err := storagecodec.DecodeJSON(node.Summary, &value); err != nil {
					return errors.Join(ErrAuthorityCorrupt, err)
				}
				if value.ID != node.ID || value.Ordinal == 0 || value.Message != "" || node.Status != "received" && node.Status != "admitted" {
					return ErrAuthorityCorrupt
				}
				out.Receipt = &ParentEventRecord{ParentEvent: value.ParentEvent, ParentTurnID: node.Turn, CanonicalOrdinal: value.Ordinal, Admitted: node.Status == "admitted"}
				if value.InteractionID != "" {
					receipts[value.SourceThreadID] = append(receipts[value.SourceThreadID], out.Receipt)
				}
			}
			if node.Kind == "compaction" {
				var value ReadingCompaction
				if err := storagecodec.DecodeJSON(node.Summary, &value); err != nil {
					return errors.Join(ErrAuthorityCorrupt, err)
				}
				if value.Status != node.Status {
					if value.Status != "running" || node.Status != "failed" && node.Status != "cancelled" {
						return ErrAuthorityCorrupt
					}
					value.Phase, value.Status = node.Status, node.Status
				}
				out.Compaction = &value
			}
			if node.Kind != "item" {
				continue
			}
			if err := storagecodec.DecodeJSON(node.Summary, &out.Detail); err != nil {
				return errors.Join(ErrAuthorityCorrupt, err)
			}
			if node.Role == "tool" {
				continue
			}
			first, found := bySeq[node.FirstSeq]
			if !found || first.RawHash != out.Detail.Hash || first.TurnID != node.Turn || first.RunID != node.Run {
				return ErrAuthorityCorrupt
			}
			out.Depth = first.PathDepth
			groups, err := projectionSourceGroups(first)
			if err != nil {
				return err
			}
			for _, group := range groups {
				needed := group.Kind == "output" && node.Role == "assistant" && group.ID == node.ID && node.LastSeq != node.FirstSeq || group.Kind == "steering" && node.Role == "steering" || node.Role == "interaction" && (group.Kind == "interaction" || group.Kind == "input_batch" || group.Kind == "tool")
				if !needed {
					continue
				}
				if leaf.ID == "" {
					leaf, err = readEntryLocator(tx, meta.ID, meta.LeafID)
					if err != nil {
						return err
					}
				}
				if err := visitMemberGroup(ctx, tx, meta, leaf, group, func(other Entry) error { entries[other.ID] = other; return nil }); err != nil {
					return err
				}
			}
		}
		if err := resolveReadingReceipts(tx, receipts); err != nil {
			return err
		}
		page.Entries, err = materializeReadingEntries(journal, meta.LeafID, entries, payloads, fields)
		if err != nil {
			return err
		}
		return attachGoalProjectionBefore(ctx, tx, meta.ID, page.Entries)
	}, func(*MemoryRepo) error { return ErrUnsupportedStoreCapability })
	if err != nil {
		return ReadingPage{}, err
	}
	return page, nil
}

func materializeReadingEntries(journal *member.Journal, leaf string, entries map[string]Entry, payloads map[string]*memberEntryData, fields func(PathMetadata, bool) []string) ([]PathProjectionEntry, error) {
	sources := make([]PathMetadata, 0, len(entries))
	for _, entry := range entries {
		source, err := canonicalPathMetadata(entry)
		if err != nil {
			return nil, err
		}
		sources = append(sources, source)
	}
	slices.SortFunc(sources, func(left, right PathMetadata) int { return cmp.Compare(left.Entry.PathDepth, right.Entry.PathDepth) })
	selectFields := projectionBodyFields(sources, fields)
	deferred := make(map[string]map[string]CanonicalTextFacts)
	for _, source := range sources {
		for _, field := range source.Bodies {
			if field.Bytes <= memberInlineFieldBytes || !windowTextField(source.Entry, field.Field) {
				continue
			}
			data := payloads[source.Entry.ID]
			if data == nil {
				event, err := journal.Entry(source.Entry.ID)
				if err != nil {
					return nil, err
				}
				data, err = readMemberEntryData(journal, event)
				if err != nil {
					return nil, err
				}
				payloads[source.Entry.ID] = data
			}
			facts := data.Text[field.Field]
			if facts.Bytes != field.Bytes || facts.Runes <= 0 || facts.Runes > facts.Bytes {
				return nil, ErrAuthorityCorrupt
			}
			if deferred[source.Entry.ID] == nil {
				deferred[source.Entry.ID] = map[string]CanonicalTextFacts{}
			}
			deferred[source.Entry.ID][field.Field] = facts
		}
	}
	projection, err := materializeProjectionPage(PathMetadataWindow{LeafID: leaf, Entries: sources}, func(source PathMetadata) []string {
		return slices.DeleteFunc(selectFields(source), func(field string) bool { _, ok := deferred[source.Entry.ID][field]; return ok })
	}, nil, func(id string, field CanonicalField) (string, error) {
		if data := payloads[id]; data != nil && data.Bodies[field.Field].Object == 0 {
			return inlineMemberProjectionField(data, field)
		}
		return readMemberProjectionField(journal, id, field)
	})
	if err != nil {
		return nil, err
	}
	for index := range projection.Entries {
		projection.Entries[index].Entry.ProjectedText = deferred[projection.Entries[index].Entry.ID]
	}
	return projection.Entries, nil
}
