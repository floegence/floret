package sessiontree

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"slices"

	"github.com/floegence/floret/v7/internal/session/artifact"
	"github.com/floegence/floret/v7/internal/threadsqlite/member"
	"github.com/floegence/floret/v7/storage/spi"
)

func (r *MemoryRepo) HostWorks(ctx context.Context, id string) ([]HostWork, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	meta, ok := r.threads[id]
	if !ok {
		return nil, ErrThreadNotFound
	}
	path, err := r.canonicalPathLocked(ctx, id, meta.LeafID)
	if err != nil {
		return nil, err
	}
	works, _, err := hostWorksFromPath(path)
	return works, err
}

func (r *MemoryRepo) HostWorkStopSources(ctx context.Context, id string) ([]HostWorkExecution, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	meta, ok := r.threads[id]
	if !ok {
		return nil, ErrThreadNotFound
	}
	path, err := r.canonicalPathLocked(ctx, id, meta.LeafID)
	if err != nil {
		return nil, err
	}
	return hostWorkSources(path, true)
}

func (r *BackendRepo) HostWorkStopSources(ctx context.Context, id string) ([]HostWorkExecution, error) {
	if err := r.prepareSparseSources(ctx, id); err != nil {
		return nil, err
	}
	if delegate := r.delegate.Load(); delegate != nil {
		return delegate.HostWorkStopSources(ctx, id)
	}
	var sources []HostWorkExecution
	err := r.canonicalThreadView(ctx, id, func(tx spi.ReadTx, meta ThreadMeta) error {
		if member.From(tx) != nil {
			var works []HostWork
			if err := visitMemberWork(ctx, tx, meta, member.StoppableWork, func(work HostWork) (bool, error) { works = append(works, work); return false, nil }); err != nil {
				return err
			}
			var err error
			sources, err = admissionWindowFromWorks(meta.LeafID, works, nil).stopSources(tx, id)
			return err
		}
		window := r.workAdmissions[id]
		if window == nil || window.leaf != meta.LeafID {
			path, err := canonicalHostWorkEntries(ctx, tx, meta)
			if err != nil {
				return err
			}
			works, admitted, err := hostWorksFromPath(path)
			if err != nil {
				return err
			}
			window = admissionWindowFromWorks(meta.LeafID, works, admitted)
			r.rememberWorkWindow(id, window)
		}
		var err error
		sources, err = window.stopSources(tx, id)
		return err
	}, func(memory *MemoryRepo) error {
		var err error
		sources, err = memory.HostWorkStopSources(ctx, id)
		return err
	})
	return sources, err
}

func (r *MemoryRepo) StopHostWork(ctx context.Context, id string, stop HostWorkStop) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	meta, ok := r.threads[id]
	if !ok {
		return ErrThreadNotFound
	}
	path, err := r.canonicalPathLocked(ctx, id, meta.LeafID)
	if err != nil {
		return err
	}
	entries, err := hostWorkStops(path, id, stop)
	if err != nil {
		return err
	}
	checkpoint := r.checkpointJournalAppendLocked(id)
	for _, entry := range entries {
		if _, err := r.appendFactLocked(ctx, entry, AppendOptions{}, true); err != nil {
			checkpoint.restore(r)
			return err
		}
	}
	return nil
}

func (r *BackendRepo) StopHostWork(ctx context.Context, id string, stop HostWorkStop) error {
	if err := r.prepareSparseSources(ctx, id); err != nil {
		return err
	}
	return r.canonicalJournalUpdate(ctx, id, func(m *canonicalJournalMutation) error {
		path, err := hostWorkPath(m)
		if err != nil {
			return err
		}
		entries, err := hostWorkStops(path, id, stop)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if _, err := m.appendFact(entry, AppendOptions{}, true); err != nil {
				return err
			}
		}
		return nil
	}, func(memory *MemoryRepo) error { return memory.StopHostWork(ctx, id, stop) })
}

func (r *MemoryRepo) BindHostWork(ctx context.Context, w HostWork) (HostWork, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	meta, ok := r.threads[w.Invocation.ThreadID]
	if !ok {
		return HostWork{}, ErrThreadNotFound
	}
	if err := lifecycleRejectsWrite(meta); err != nil {
		return HostWork{}, err
	}
	path, err := r.canonicalPathLocked(ctx, meta.ID, meta.LeafID)
	if err != nil {
		return HostWork{}, err
	}
	if r.turnCancellationRequestedLocked(meta.ID, w.Invocation.TurnID) {
		return HostWork{}, context.Canceled
	}
	entry, err := bindHostWorkEntry(w, path)
	if err != nil {
		return HostWork{}, err
	}
	_, err = r.appendLocked(ctx, entry, AppendOptions{ID: entry.ID})
	return w, err
}

func (r *MemoryRepo) SettleHostWork(ctx context.Context, req HostWorkSettlement) (HostWork, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	meta, ok := r.threads[req.ThreadID]
	if !ok {
		return HostWork{}, ErrThreadNotFound
	}
	if err := lifecycleRejectsWrite(meta); err != nil {
		return HostWork{}, err
	}
	path, err := r.canonicalPathLocked(ctx, meta.ID, meta.LeafID)
	if err != nil {
		return HostWork{}, err
	}
	entry, w, replayed, err := settleHostWorkEntry(req, path)
	if err != nil || replayed {
		return w, err
	}
	entry, err = r.appendFactLocked(ctx, entry, AppendOptions{ID: entry.ID}, true)
	if err != nil {
		return HostWork{}, err
	}
	if w.Output != nil {
		r.setArtifactLocked(artifactRecordKey(meta.ID, w.Output.ID), artifact.Record{ThreadID: meta.ID, Ref: *w.Output, Text: req.Output.Text, CanonicalEntryID: entry.ID, CreatedAt: entry.CreatedAt})
	}
	return w, nil
}

func (r *MemoryRepo) AdmitHostWork(ctx context.Context, thread, turn, run string) (Entry, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	meta, ok := r.threads[thread]
	if !ok {
		return Entry{}, ErrThreadNotFound
	}
	active, live := r.runtimeActiveTurnLocked(thread)
	id, err := r.activeRunIdentityLocked(thread, turn)
	if err != nil || !live || active != turn || id != run || r.turnCancellationRequestedLocked(thread, turn) {
		return Entry{}, ErrStaleAuthority
	}
	path, err := r.canonicalPathLocked(ctx, thread, meta.LeafID)
	if err != nil {
		return Entry{}, err
	}
	entry, err := hostWorkAdmission(path, thread, turn, run)
	if err != nil || entry.ID == "" {
		return entry, err
	}
	return r.appendLocked(ctx, entry, AppendOptions{ID: entry.ID})
}

func hostWorkPath(m *canonicalJournalMutation) ([]Entry, error) {
	return canonicalHostWorkPath(m.ctx, m.tx, m.meta)
}

func hostWorkOnBranch(ctx context.Context, tx spi.ReadTx, thread, leaf, work string, final bool) (Entry, error) {
	loc, err := readEntryLocator(tx, thread, hostWorkEntryID(work, final))
	if err != nil {
		return Entry{}, err
	}
	if leaf == "" {
		return Entry{}, ErrEntryNotFound
	}
	tip, err := readEntryLocator(tx, thread, leaf)
	if err != nil {
		return Entry{}, requiredRecordError(err)
	}
	if loc.Depth > tip.Depth {
		if final {
			return revisionForSettlement(ctx, tx, thread, tip, loc)
		}
		return Entry{}, ErrEntryNotFound
	}
	ancestor, err := entryAncestor(ctx, tx, thread, tip, loc.Depth)
	if err != nil {
		return Entry{}, err
	}
	if ancestor.ID != loc.ID {
		if final {
			return revisionForSettlement(ctx, tx, thread, tip, loc)
		}
		return Entry{}, ErrEntryNotFound
	}
	entry, err := readLocatedEntry(tx, backendDomainV32Format, thread, loc)
	if err != nil {
		return Entry{}, err
	}
	entry, err = completeLocatedEntry(ctx, tx, entry)
	if err != nil {
		return Entry{}, err
	}
	binding, err := decodeHostWork(entry)
	if err != nil || binding.ID != work || (binding.State != "bound") != final {
		return Entry{}, ErrAuthorityCorrupt
	}
	return entry, nil
}

func canonicalHostWorkEntries(ctx context.Context, tx spi.ReadTx, meta ThreadMeta) ([]Entry, error) {
	var path []Entry
	if meta.LeafID == "" {
		return path, nil
	}
	leaf, err := readEntryLocator(tx, meta.ID, meta.LeafID)
	if err != nil {
		return nil, err
	}
	appendEntry := func(e Entry) error {
		if e.Type == EntryHostWorkAdmitted || e.Type == EntryHostWork {
			e, err = materializeCanonicalEntry(canonicalStoredEntry{Entry: e, Fields: e.bodyFields}, func(ref canonicalBodyRef) (string, error) {
				if ref.Bytes > HostWorkOutputMaxBytes {
					return "", ErrAuthorityCorrupt
				}
				return materializeCanonicalBody(ctx, tx, ref)
			})
			if err != nil {
				return err
			}
		}
		path = append(path, e)
		return nil
	}
	count, err := readJournalCount(tx, meta.ID)
	if err != nil {
		return nil, err
	}
	if member.From(tx) != nil {
		err := visitSparseSources(ctx, tx, meta.ID, "host_work", func(entry Entry) error {
			if entry.PathDepth > leaf.Depth {
				return nil
			}
			if leaf.Depth != int64(count) || leaf.Ordinal+1 != count {
				ancestor, err := entryAncestor(ctx, tx, meta.ID, leaf, entry.PathDepth)
				if err != nil || ancestor.ID != entry.ID {
					return err
				}
			}
			return appendEntry(entry)
		})
		if err == nil && leaf.Depth != int64(count) {
			err = visitMemberSelection(ctx, tx, meta, leaf, member.SourceSelection{Flag: member.WindowGoal, Kinds: []string{string(EntryMessageRevision)}}, func(event member.EntryEvent) (bool, error) {
				e, err := memberPathEntry(member.From(tx), event)
				if err != nil {
					return false, err
				}
				if e.Type == EntryMessageRevision {
					path = append(path, e)
				}
				return false, nil
			})
			slices.SortFunc(path, func(a, b Entry) int { return cmp.Compare(a.PathDepth, b.PathDepth) })
		}
		return loadPathWork(ctx, tx, path, err)
	}
	if leaf.Depth == int64(count) && leaf.Ordinal+1 == count {
		err = visitHostWorkSourceRecords(ctx, tx, meta.ID, nil, true, appendEntry)
		return path, err
	}
	err = visitCanonicalPathMetadata(ctx, tx, meta.ID, meta.LeafID, func(entry Entry) error {
		if sparseSourceCategory(entry) == "host_work" || entry.Type == EntryMessageRevision {
			return appendEntry(entry)
		}
		return nil
	})
	return loadPathWork(ctx, tx, path, err)
}

func canonicalHostWorkPath(ctx context.Context, tx spi.ReadTx, meta ThreadMeta) ([]Entry, error) {
	path, err := canonicalHostWorkEntries(ctx, tx, meta)
	if err != nil {
		return nil, err
	}
	works, _, err := hostWorksFromPath(path)
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	for _, w := range works {
		if seen[w.Invocation.TurnID] {
			continue
		}
		seen[w.Invocation.TurnID] = true
		turn, err := readTurnEntryLocator(tx, meta.ID, w.Invocation.TurnID)
		if err != nil {
			return nil, err
		}
		if turn.Cancellation != "" {
			e, err := readCanonicalEntryMetadata(tx, meta.ID, turn.Cancellation)
			if err != nil {
				return nil, err
			}
			path = append(path, e)
		}
	}
	active, live, err := canonicalActiveTurn(tx, meta.ID)
	if err != nil {
		return nil, err
	}
	if live {
		path = append(path, Entry{Type: EntryTurnMarker, TurnID: active, TurnStatus: TurnStarted})
	}
	return path, nil
}

func (r *BackendRepo) HostWorks(ctx context.Context, id string) ([]HostWork, error) {
	if err := r.prepareSparseSources(ctx, id); err != nil {
		return nil, err
	}
	var works []HostWork
	err := r.canonicalThreadView(ctx, id, func(tx spi.ReadTx, meta ThreadMeta) error {
		path, err := canonicalHostWorkEntries(ctx, tx, meta)
		if err != nil {
			return err
		}
		works, _, err = hostWorksFromPath(path)
		return err
	}, func(memory *MemoryRepo) error { var err error; works, err = memory.HostWorks(ctx, id); return err })
	return works, err
}

func (r *BackendRepo) BindHostWork(ctx context.Context, w HostWork) (HostWork, error) {
	err := r.canonicalJournalUpdate(ctx, w.Invocation.ThreadID, func(m *canonicalJournalMutation) error {
		if err := lifecycleRejectsWrite(m.meta); err != nil {
			return err
		}
		cancelled, err := canonicalTurnAuthority(m.tx, m.meta.ID, w.Invocation.TurnID, w.Invocation.RunID)
		if err != nil {
			return err
		}
		if cancelled {
			return context.Canceled
		}
		if _, err := readEntryLocator(m.tx, m.meta.ID, hostWorkEntryID(w.ID, false)); err == nil {
			return ErrRequestConflict
		} else if !errors.Is(err, ErrEntryNotFound) {
			return err
		}
		attempt, err := readCanonicalEffectAttempt(m.tx, m.meta.ID, effectAttemptID(w.Invocation))
		if err != nil {
			return err
		}
		attemptEntry, err := effectAttemptEntry(attempt, "")
		if err != nil {
			return err
		}
		entry, err := bindHostWorkEntry(w, []Entry{attemptEntry})
		if err != nil {
			return err
		}
		if w.OutputStream != "" {
			if w.OutputStream != outputSourceID(w.Invocation.ThreadID, hostWorkEntryID(w.ID, false)) {
				return ErrInvalidThreadAuthority
			}
			if _, err := newOutputSource(m.tx, w.OutputStream); err != nil {
				return err
			}
		}
		_, err = m.append(entry, AppendOptions{ID: entry.ID})
		m.validatedWork = true
		return err
	}, func(memory *MemoryRepo) error { _, err := memory.BindHostWork(ctx, w); return err })
	return w, err
}

func (r *BackendRepo) SettleHostWork(ctx context.Context, req HostWorkSettlement) (HostWork, error) {
	var result HostWork
	err := r.canonicalJournalUpdate(ctx, req.ThreadID, func(m *canonicalJournalMutation) error {
		if err := lifecycleRejectsWrite(m.meta); err != nil {
			return err
		}
		binding, err := hostWorkOnBranch(ctx, m.tx, m.meta.ID, m.meta.LeafID, req.ID, false)
		if err != nil {
			return err
		}
		path := []Entry{binding}
		if final, err := hostWorkOnBranch(ctx, m.tx, m.meta.ID, m.meta.LeafID, req.ID, true); err == nil {
			if final.PathDepth <= binding.PathDepth {
				return ErrAuthorityCorrupt
			}
			path = append(path, final)
		} else if !errors.Is(err, ErrEntryNotFound) || errors.Is(err, ErrAuthorityCorrupt) {
			return err
		}
		entry, w, replayed, err := settleHostWorkEntry(req, path)
		if err != nil {
			return err
		}
		result = w
		if replayed {
			if w.OutputStream != "" {
				source, err := readOutputSource(m.tx, w.OutputStream)
				if err != nil {
					return err
				}
				reason := req.OutputReason
				if req.State == "unknown" {
					reason = "interrupted"
				}
				if !source.Sealed {
					return ErrAuthorityCorrupt
				}
				if source.Reason != reason && source.Reason != "output_limit" && source.Reason != "storage_limit" {
					return ErrRequestConflict
				}
			}
			return nil
		}
		if w.OutputStream != "" {
			source, err := readOutputSource(m.tx, w.OutputStream)
			if err != nil {
				return err
			}
			reason := req.OutputReason
			if req.State == "unknown" {
				reason = "interrupted"
			}
			if _, err := sealOutputSource(m.tx, source, reason); err != nil {
				return err
			}
		}
		entry, err = m.appendFact(entry, AppendOptions{ID: entry.ID}, true)
		m.validatedWork = true
		if err != nil {
			return err
		}
		if w.Output != nil {
			record := artifact.Record{ThreadID: m.meta.ID, Ref: *w.Output, Text: req.Output.Text, CanonicalEntryID: entry.ID, CreatedAt: entry.CreatedAt}
			if err := storeCanonicalArtifact(ctx, m.tx, record); err != nil {
				return errors.Join(ErrHostWorkOutputStorage, err)
			}
		}
		return nil
	}, func(memory *MemoryRepo) error {
		var err error
		result, err = memory.SettleHostWork(ctx, req)
		return err
	})
	return result, err
}

func (r *BackendRepo) AdmitHostWork(ctx context.Context, thread, turn, run string) (Entry, error) {
	if err := r.prepareSparseSources(ctx, thread); err != nil {
		return Entry{}, err
	}
	var result Entry
	err := r.canonicalJournalUpdate(ctx, thread, func(m *canonicalJournalMutation) error {
		cancelled, err := canonicalTurnAuthority(m.tx, thread, turn, run)
		if err != nil {
			return err
		}
		if cancelled {
			return ErrStaleAuthority
		}
		entry, err := m.nextHostWorkNotice(turn, run)
		if err != nil || entry.ID == "" {
			return err
		}
		result, err = m.append(entry, AppendOptions{ID: entry.ID})
		return err
	}, func(memory *MemoryRepo) error {
		var err error
		result, err = memory.AdmitHostWork(ctx, thread, turn, run)
		return err
	})
	return result, err
}

func validateHostWorkEntry(entry Entry) error {
	if entry.Type == EntryHostWork {
		_, err := decodeHostWork(entry)
		return err
	}
	if entry.Type == EntryHostWorkAdmitted {
		var ids []string
		if json.Unmarshal(entry.Payload, &ids) != nil || len(ids) == 0 || entry.Message.Kind != "host_work" || entry.Message.Role != "user" || entry.ThreadID == "" || entry.TurnID == "" || entry.RunID == "" || entry.Message.Content == "" || len(entry.Message.Content) > 8192 {
			return ErrAuthorityCorrupt
		}
		// The immutable journal checks the entry hash and uniqueness. Validate
		// the observation against its branch, never infer it from the record ID.
		if entry.ID == "" {
			return ErrAuthorityCorrupt
		}
		seen := make(map[string]bool, len(ids))
		for _, id := range ids {
			if id == "" || seen[id] {
				return ErrAuthorityCorrupt
			}
			seen[id] = true
		}
	}
	return nil
}

func (r *MemoryRepo) HostWorkContinuationKey(ctx context.Context, id string) (string, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	meta, ok := r.threads[id]
	if !ok {
		return "", false, ErrThreadNotFound
	}
	path, err := r.canonicalPathLocked(ctx, id, meta.LeafID)
	if err != nil {
		return "", false, err
	}
	return HostWorkContinuation(path)
}

func (r *BackendRepo) HostWorkContinuationKey(ctx context.Context, id string) (string, bool, error) {
	if err := r.prepareSparseSources(ctx, id); err != nil {
		return "", false, err
	}
	var key string
	var eligible bool
	err := r.canonicalThreadView(ctx, id, func(tx spi.ReadTx, meta ThreadMeta) error {
		if member.From(tx) != nil {
			_, active, err := canonicalActiveTurn(tx, id)
			if err != nil || active {
				return err
			}
			return visitMemberWork(ctx, tx, meta, member.StoppableWork, func(work HostWork) (bool, error) {
				if work.State != "completed" {
					return false, nil
				}
				turn, err := readTurnEntryLocator(tx, id, work.Invocation.TurnID)
				if err != nil || turn.Cancellation != "" {
					return false, err
				}
				key, eligible = "host-work-continuation:"+StableHash(work.ID)[:32], true
				return true, nil
			})
		}
		path, err := canonicalHostWorkPath(ctx, tx, meta)
		if err != nil {
			return err
		}
		key, eligible, err = HostWorkContinuation(path)
		return err
	}, func(memory *MemoryRepo) error {
		var err error
		key, eligible, err = memory.HostWorkContinuationKey(ctx, id)
		return err
	})
	return key, eligible, err
}
