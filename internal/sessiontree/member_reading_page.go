package sessiontree

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/storagebridge"
	"github.com/floegence/floret/v7/internal/storagecodec"
	"github.com/floegence/floret/v7/internal/threadsqlite/member"
	"github.com/floegence/floret/v7/storage/spi"
)

type ReadingPageOptions struct {
	ToolPreviews []ReadingToolHint
	Resident     *ReadingResident
	Controls     bool
	ThreadID     string
	Parent       member.NodeKey
	Anchor       *member.NodeKey
	Generation   int64
	Before       bool
	Inclusive    bool
	Details      bool
	Open         bool
	Limit        int
}

type ReadingResident struct {
	Leaf   string
	Drafts []string
}

func joinReadingResident(ctx context.Context, tx spi.ReadTx, meta ThreadMeta, resident *ReadingResident, header *ReadingThreadHeader) error {
	if resident == nil || resident.Leaf == "" || resident.Leaf == meta.LeafID || meta.LeafID == "" {
		return nil
	}
	previous, err := readEntryLocator(tx, meta.ID, resident.Leaf)
	if err != nil {
		return err
	}
	leaf, err := readEntryLocator(tx, meta.ID, meta.LeafID)
	if err != nil || previous.Depth > leaf.Depth {
		return err
	}
	ancestor, err := entryAncestor(ctx, tx, meta.ID, leaf, previous.Depth)
	if err != nil || ancestor.ID != previous.ID {
		return err
	}
	header.Joined = true
	header.JoinedDepth = leaf.Depth
	journal := member.From(tx)
	for _, id := range resident.Drafts {
		_, err := journal.NodeAncestors(member.NodeKey{Kind: "item", ID: id})
		if errors.Is(err, spi.ErrNotFound) {
			continue
		}
		if err != nil {
			return err
		}
		if header.CommittedDrafts == nil {
			header.CommittedDrafts = make(map[string]bool)
		}
		header.CommittedDrafts[id] = true
	}
	return nil
}

type ReadingPageNode struct {
	member.ReadingNode
	SourceToolItemID string
	SequencePreviews []ReadingToolPreview
	Text             *ReadingText
	Compaction       *ReadingCompaction
	Receipt          *ParentEventRecord
	Depth            int64
	Detail           memberWindowDetail
}

type ReadingToolHint struct {
	EndedMS  int64
	ID, Run  string
	Running  bool
	At       int64
	Position int
}

type ReadingToolPreview struct {
	Member             member.ReadingNode
	Detail             memberWindowDetail
	StartedMS, EndedMS int64
}

type ReadingPage struct {
	Header     *ReadingThreadHeader
	LeafID     string
	Generation int64
	HasMore    bool
	Nodes      []ReadingPageNode
	Entries    []PathProjectionEntry
	Turns      map[string]ReadingTurn
}

type ReadingThreadHeader struct {
	TurnContent     *member.TurnContent
	Joined          bool
	JoinedDepth     int64
	CommittedDrafts map[string]bool
	ControlPages    map[string]ReadingControlPage
	CurrentGoal     *session.GoalState
	Usage           *ThreadContextSnapshot
	Lifecycle       *WindowLifecycle
	LatestInput     *ReadingControlSource
	Children        uint64
	StopCandidate   bool
	Meta            ThreadMeta
	Goal            *ReadingGoal
	Published       member.ReadingHeader
	Context         ReadingContext
}

type ReadingControlPage struct {
	Sources []ReadingControlSource
	More    bool
}

type ReadingGoal struct {
	Version int64  `json:"version"`
	Status  string `json:"status"`
	EntryID string `json:"entry_id"`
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

func (repo *BackendRepo) publishedReadingView(ctx context.Context, thread string, read func(spi.ReadTx, ThreadMeta, bool) error) error {
	if ctx == nil || strings.TrimSpace(thread) == "" {
		return spi.ErrInvalidArgument
	}
	if repo.waitForReady != nil {
		if err := repo.waitForReady(ctx); err != nil {
			return err
		}
	}
	if delegate := repo.delegate.Load(); delegate != nil {
		return delegate.publishedReadingView(ctx, thread, read)
	}
	if !member.Enabled(repo.backend) {
		return ErrUnsupportedStoreCapability
	}
	err := repo.viewThreadRecords(ctx, thread, func(tx spi.ReadTx) error {
		if member.From(tx) == nil {
			return ErrInvalidThreadAuthority
		}
		if err := readThreadMigrationFailure(storagebridge.CatalogReader(tx), thread); err != nil {
			return err
		}
		meta, err := readPublishedThreadMeta(tx, repo.domainFormat(), thread)
		if err != nil {
			return err
		}
		return read(tx, meta, repo.parentEventsEnabled())
	})
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}

func (repo *BackendRepo) LocateReadingNode(ctx context.Context, thread string, key member.NodeKey) (int64, []member.NodeKey, error) {
	var generation int64
	var ancestors []member.NodeKey
	err := repo.publishedReadingView(ctx, thread, func(tx spi.ReadTx, _ ThreadMeta, parentEvents bool) error {
		if key.Kind == "receipt" && !parentEvents {
			return spi.ErrNotFound
		}
		journal := member.From(tx)
		var err error
		generation, err = journal.ReadingGeneration()
		if err != nil {
			return err
		}
		ancestors, err = journal.NodeAncestors(key)
		return err
	})
	if err != nil {
		return 0, nil, err
	}
	return generation, ancestors, nil
}

func (repo *BackendRepo) ReadNodePage(ctx context.Context, input ReadingPageOptions, fields func(PathMetadata, bool) []string) (ReadingPage, error) {
	if fields == nil || input.Limit < 1 || input.Limit > 40 || input.Generation < 0 || input.Anchor != nil && input.Generation == 0 {
		return ReadingPage{}, spi.ErrInvalidArgument
	}
	if input.Open && (input.Parent != (member.NodeKey{}) || input.Anchor != nil || input.Generation != 0 || input.Details || !input.Before) {
		return ReadingPage{}, spi.ErrInvalidArgument
	}
	var page ReadingPage
	err := repo.publishedReadingView(ctx, input.ThreadID, func(tx spi.ReadTx, meta ThreadMeta, parentEvents bool) error {
		journal := member.From(tx)
		generation, err := journal.ReadingGeneration()
		if err != nil {
			return err
		}
		if input.Generation != 0 && input.Generation != generation {
			return spi.ErrConflict
		}
		nodes, more, err := journal.NodePage(input.Parent, input.Anchor, input.Inclusive, input.Before, input.Limit, parentEvents)
		if err != nil {
			return err
		}
		page = ReadingPage{LeafID: meta.LeafID, Generation: generation, HasMore: more, Nodes: make([]ReadingPageNode, len(nodes))}
		if input.Open {
			published, err := journal.ReadingHeader()
			if err != nil {
				return err
			}
			header := &ReadingThreadHeader{Meta: meta, Published: published}
			if err := joinReadingResident(ctx, tx, meta, input.Resident, header); err != nil {
				return err
			}
			if published.PendingCount > published.Approvals {
				header.LatestInput, err = readLatestMemberInput(journal)
				if err != nil {
					return err
				}
			}
			header.Children, err = readChildCount(tx, meta.ID)
			if err != nil {
				return err
			}
			prefix := backendDomainKey(meta.ID)
			candidates, err := storagebridge.CatalogReader(tx).Scan(spi.ScanRequest{Namespace: stopMembersNamespace, Start: prefix, End: backendKeyRangeEnd(prefix), Limit: 1})
			if err != nil {
				return err
			}
			header.StopCandidate = len(candidates.Records) != 0
			goal, err := memberGoalRefs(journal, meta.ID, meta.LeafID)
			if err != nil {
				return err
			}
			if goal.Change.ID != "" {
				if goal.Version < 0 || goal.Status != "absent" && goal.Status != "active" && goal.Status != "completed" {
					return ErrAuthorityCorrupt
				}
				header.Goal = &ReadingGoal{Version: goal.Version, Status: goal.Status, EntryID: goal.Change.ID}
			}
			if input.Controls && header.Goal != nil {
				leaf, err := readEntryLocator(tx, meta.ID, meta.LeafID)
				if err != nil {
					return err
				}
				state, err := goalSourceState(ctx, tx, meta.ID, leaf, goal)
				if err != nil {
					return err
				}
				if state.Version != goal.Version || state.Status != goal.Status {
					return ErrAuthorityCorrupt
				}
				header.CurrentGoal = &state
			}
			if err := storagecodec.DecodeJSON(published.Context, &header.Context); err != nil {
				return errors.Join(ErrAuthorityCorrupt, err)
			}
			if input.Controls && (header.Context.Confirmed != nil || header.Context.Estimate != nil) {
				scalars, valid, err := readMemberContextScalars(ctx, tx, meta)
				if err != nil || !valid {
					return errors.Join(ErrAuthorityCorrupt, err)
				}
				usage, err := scalars.Snapshot(time.Time{})
				if err != nil {
					return err
				}
				header.Usage = &usage
			}
			for _, set := range []struct {
				kind  string
				count int
			}{{"pending", published.PendingCount}, {"queued", published.QueuedCount}, {"restored", published.RestoredCount}} {
				if !input.Controls || set.count == 0 {
					continue
				}
				sources, more, err := readMemberControlPage(journal, set.kind, generation, published.Revision, -1, 4)
				if err != nil {
					return err
				}
				if header.ControlPages == nil {
					header.ControlPages = make(map[string]ReadingControlPage)
				}
				header.ControlPages[set.kind] = ReadingControlPage{sources, more}
			}
			header.Lifecycle, err = publishedLifecycle(ctx, tx, meta, published.Turn, published.Status, published.Controls)
			if err != nil {
				return err
			}
			if current := header.Lifecycle; current.TurnID != "" && current.RunID != "" {
				header.TurnContent, err = journal.CurrentTurnContent(current.TurnID, current.RunID)
				if err != nil {
					return err
				}
			}
			page.Header = header
		}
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
				record, err := readingReceipt(node)
				if err != nil {
					return err
				}
				out.Receipt = &record
				if record.InteractionID != "" {
					receipts[record.SourceThreadID] = append(receipts[record.SourceThreadID], out.Receipt)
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
				if err := attachReadingEdit(journal, &out.Detail); err != nil {
					return err
				}
				continue
			}
			if node.TextHead != nil {
				if err := readIndexedText(journal, out, input.Details); err != nil {
					return err
				}
				continue
			}
			first, found := bySeq[node.FirstSeq]
			if !found || first.RawHash != out.Detail.Hash || first.TurnID != node.Turn || first.RunID != node.Run {
				return ErrAuthorityCorrupt
			}
			if node.Role == "user" || node.Role == "assistant" && first.Type == EntryAssistantMessage && first.Message.Kind != "control_signal" {
				return ErrAuthorityCorrupt
			}
			out.Depth = first.PathDepth
			if node.Role == "goal" && first.Type == EntryGoal && node.Turn != "" && node.Run != "" {
				if call, ok := strings.CutPrefix(first.RequestKey, "model:"+node.Run+":"); ok && call != "" {
					out.SourceToolItemID, err = journal.AppliedGoalItem(node.Turn, node.Run, call)
					if err != nil {
						return err
					}
				}
			}
			groups, err := projectionSourceGroups(first)
			if err != nil {
				return err
			}
			for _, group := range groups {
				needed := group.Kind == "steering" && node.Role == "steering" || node.Role == "interaction" && (group.Kind == "interaction" || group.Kind == "input_batch" || group.Kind == "tool")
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
		if err := attachReadingToolPreviews(journal, input, &page, parentEvents); err != nil {
			return err
		}
		if err := resolveReadingReceipts(tx, receipts); err != nil {
			return err
		}
		page.Entries, err = materializeReadingEntries(journal, meta.LeafID, entries, payloads, fields)
		if err != nil {
			return err
		}
		return attachGoalProjectionBefore(ctx, tx, meta.ID, page.Entries)
	})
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
