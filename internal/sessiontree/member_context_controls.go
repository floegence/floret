package sessiontree

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"time"

	"github.com/floegence/floret/v7/internal/threadsqlite/member"
	"github.com/floegence/floret/v7/storage/spi"
)

func recordContextLifecycle(journal *member.Journal, entry Entry) error {
	var kind string
	switch {
	case ThreadContextEntryKind(entry) == ThreadContextCompactionEntryKind:
		kind = "compaction"
	case settledCompactionStatus(entry) != "":
		kind = "terminal"
	case runlessToolObservation(entry):
		kind = "observation"
	default:
		return nil
	}
	return journal.AddContextLifecycle(entry.ID, kind, entry.TurnID, entry.RunID)
}

func scalarContextEntry(entry Entry) bool {
	switch ThreadContextEntryKind(entry) {
	case ThreadContextPolicyEntryKind, ThreadContextStatusEntryKind, ThreadContextCompactionEntryKind:
		return true
	}
	return entry.Type == EntryMessageRevision
}

func observeContextScalars(projection *ThreadContextProjection, entry Entry) error {
	if err := projection.Observe(entry); err != nil {
		return err
	}
	if ThreadContextEntryKind(entry) == ThreadContextCompactionEntryKind {
		projection.state.Compactions = nil
		clear(projection.running)
		clear(projection.seenCompactions)
		clear(projection.sources.Compactions)
	}
	return nil
}

func writeMemberContextScalars(ctx context.Context, tx spi.WriteTx, meta ThreadMeta, projection ThreadContextProjection) error {
	journal := member.From(tx)
	snapshot, err := projection.Snapshot(time.Time{})
	if err != nil {
		return journal.StoreContextSources(nil, nil)
	}
	stored := storedContextProjection{Sources: projection.sources, Totals: snapshot.UsageTotals, UpdatedAt: snapshot.UpdatedAt}
	for id := range stored.Sources.ids() {
		source, err := memberSourceEntry(ctx, tx, meta, id)
		if err != nil {
			return err
		}
		stored.Refs = append(stored.Refs, contextSourceRef{ID: id, Depth: source.PathDepth, Hash: source.RawHash})
	}
	sort.Slice(stored.Refs, func(first, second int) bool { return stored.Refs[first].Depth < stored.Refs[second].Depth })
	raw, err := json.Marshal(stored)
	if err != nil {
		return err
	}
	display, err := json.Marshal(readingContext(snapshot))
	if err != nil {
		return err
	}
	return journal.StoreContextSources(raw, display)
}

func readMemberContextScalars(ctx context.Context, tx spi.ReadTx, meta ThreadMeta) (ThreadContextProjection, bool, error) {
	raw, err := member.From(tx).ContextSources()
	if err != nil || raw == nil {
		return ThreadContextProjection{}, false, err
	}
	var stored storedContextProjection
	if err := decodeCanonicalBodyJSON(raw, &stored); err != nil || stored.Leaf != (contextSourceRef{}) {
		return ThreadContextProjection{}, false, errors.Join(ErrAuthorityCorrupt, err)
	}
	compactionRefs := map[string]bool{}
	for _, source := range stored.Sources.Compactions {
		for _, id := range []string{source.First, source.Last, source.Terminal} {
			if id != "" {
				compactionRefs[id] = true
			}
		}
	}
	stored.Sources.Compactions = nil
	wanted := stored.Sources.ids()
	refs := make([]contextSourceRef, 0, len(wanted))
	seen := map[string]bool{}
	for _, ref := range stored.Refs {
		if compactionRefs[ref.ID] {
			continue
		}
		if ref.ID == "" || !wanted[ref.ID] || seen[ref.ID] {
			return ThreadContextProjection{}, false, ErrAuthorityCorrupt
		}
		seen[ref.ID] = true
		refs = append(refs, ref)
	}
	if len(refs) != len(wanted) {
		return ThreadContextProjection{}, false, ErrAuthorityCorrupt
	}
	stored.Refs = refs
	projection, err := restoreContextSources(ctx, tx, meta, stored)
	return projection, true, err
}

func rebuildMemberContextControls(ctx context.Context, tx spi.WriteTx, meta ThreadMeta) error {
	journal := member.From(tx)
	if err := journal.ClearContextLifecycle(); err != nil {
		return err
	}
	var projection ThreadContextProjection
	valid := true
	if meta.LeafID != "" {
		leaf, err := readEntryLocator(tx, meta.ID, meta.LeafID)
		if err != nil {
			return err
		}
		err = visitMemberSelection(ctx, tx, meta, leaf, member.SourceSelection{Flag: member.WindowContext}, func(event member.EntryEvent) (bool, error) {
			entry, err := materializeMemberEntry(journal, event)
			if err != nil {
				return false, err
			}
			if valid && scalarContextEntry(entry) {
				valid = observeContextScalars(&projection, entry) == nil
			}
			return false, recordContextLifecycle(journal, entry)
		})
		if err != nil {
			return err
		}
	}
	if !valid {
		return journal.StoreContextSources(nil, nil)
	}
	return writeMemberContextScalars(ctx, tx, meta, projection)
}

func appendMemberContextControls(ctx context.Context, tx spi.WriteTx, meta ThreadMeta, entry Entry) error {
	journal := member.From(tx)
	if entry.Type == EntryMessageRevision {
		revision, err := DecodeMessageRevision(entry)
		if err != nil {
			return err
		}
		if revision.Context == nil {
			return rebuildMemberContextControls(ctx, tx, meta)
		}
		var projection ThreadContextProjection
		if err := projection.Observe(entry); err != nil {
			return err
		}
		if err := writeMemberContextScalars(ctx, tx, meta, projection); err != nil {
			return err
		}
		return recordContextLifecycle(journal, entry)
	}
	if scalarContextEntry(entry) {
		previous := meta
		previous.LeafID = entry.ParentID
		projection, valid, err := readMemberContextScalars(ctx, tx, previous)
		if err != nil {
			return err
		}
		if !valid {
			return rebuildMemberContextControls(ctx, tx, meta)
		}
		if err := observeContextScalars(&projection, entry); err != nil {
			if err := journal.StoreContextSources(nil, nil); err != nil {
				return err
			}
		} else if err := writeMemberContextScalars(ctx, tx, meta, projection); err != nil {
			return err
		}
	}
	return recordContextLifecycle(journal, entry)
}

func readMemberContextControls(ctx context.Context, tx spi.ReadTx, meta ThreadMeta, leaf entryLocator, compact func(Entry, ThreadContextCompaction) error) (ThreadContextProjection, error) {
	projection, valid, err := readMemberContextScalars(ctx, tx, meta)
	if err != nil {
		return ThreadContextProjection{}, err
	}
	if !valid {
		return memberContextProjection(ctx, tx, meta, leaf, compact)
	}
	lifecycle, err := foldMemberContext(ctx, tx, meta, leaf, compact, func(visit func(member.EntryEvent) (bool, error)) error {
		return member.From(tx).VisitContextLifecycle(func(event member.EntryEvent) error {
			if _, err := activeEntryLocator(ctx, tx, meta, event.ID); err != nil {
				return err
			}
			_, err := visit(event)
			return err
		})
	})
	projection.state.Compactions = lifecycle.state.Compactions
	projection.activityIdentity = lifecycle.activityIdentity
	return projection, err
}
