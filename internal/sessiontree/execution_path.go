package sessiontree

import (
	"context"
	"errors"
	"time"

	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/threadsqlite/member"
	"github.com/floegence/floret/v7/storage/spi"
)

type ExecutionPath struct {
	Preparation      []Entry
	Messages         []session.Message
	Sources          int
	SkippedToolBytes int64
	Context          ThreadContextSnapshot
}

var ErrExecutionContextSnapshot = errors.New("execution context snapshot unavailable")

func (repo *BackendRepo) ReadExecutionPath(ctx context.Context, threadID string) (ExecutionPath, error) {
	var path ExecutionPath
	err := repo.canonicalThreadView(ctx, threadID, func(tx spi.ReadTx, meta ThreadMeta) error {
		journal := member.From(tx)
		if journal == nil {
			return ErrUnsupportedStoreCapability
		}
		if err := path.readMemberHistory(journal, meta.LeafID); err != nil {
			return err
		}
		projection, err := readStoredContextProjection(ctx, newProjectionSourceTx(tx), meta)
		if err == nil {
			path.Context, err = projection.Snapshot(time.Time{})
		}
		if err != nil {
			return errors.Join(ErrExecutionContextSnapshot, err)
		}
		return nil
	}, func(*MemoryRepo) error {
		return ErrUnsupportedStoreCapability
	})
	if err != nil {
		return ExecutionPath{}, err
	}
	return path, nil
}

func (path *ExecutionPath) observePreparation(entry Entry) {
	switch entry.Type {
	case EntryMessageRevision, EntryGoalContext, EntryTurnMarker:
		path.Preparation = append(path.Preparation, entry)
	}
}

func (path *ExecutionPath) readMemberHistory(journal *member.Journal, leaf string) error {
	type deferredSource struct {
		event member.EntryEvent
		data  *memberEntryData
	}
	deferred := map[string]deferredSource{}
	controlCalls := map[controlCallIdentity]bool{}
	var entries []Entry
	err := journal.VisitModelPath(leaf, func(event member.EntryEvent) error {
		data, err := readMemberEntryData(journal, event)
		if err != nil {
			return err
		}
		message := data.Facts.Message
		key := controlCallIdentity{journal.Thread(), event.Turn, event.Run, message.ToolCallID}
		if event.Kind == string(EntryToolCall) && message.ControlSignal != nil {
			controlCalls[key] = true
		}
		var entry Entry
		content := data.Bodies["content"]
		if event.Kind == string(EntryToolResult) && content.Object != 0 && message.Role == session.Tool && message.Kind == "" && message.ControlSignal == nil && !controlCalls[key] && !session.IsGoalTool(message) {
			entry, err = memberPathEntryData(journal, event, data)
			deferred[event.ID] = deferredSource{event, data}
			path.SkippedToolBytes += content.End
		} else {
			entry, err = restoreMemberEntry(journal, event, data)
		}
		if err != nil {
			return err
		}
		entries = append(entries, entry)
		path.observePreparation(entry)
		return nil
	})
	if err != nil {
		return err
	}
	path.Sources = len(entries)
	path.Messages, err = BuildContextChecked(entries, ContextOptions{})
	if err != nil {
		return err
	}
	for index, message := range path.Messages {
		source, ok := deferred[message.EntryID]
		if !ok {
			continue
		}
		entry, err := restoreMemberEntry(journal, source.event, source.data)
		if err != nil {
			return err
		}
		complete, err := appendProviderVisible(nil, entry)
		if err != nil {
			return err
		}
		if len(complete) != 1 || complete[0].EntryID != message.EntryID || complete[0].Role != session.Tool {
			return ErrAuthorityCorrupt
		}
		path.Messages[index] = complete[0]
		path.SkippedToolBytes -= source.data.Bodies["content"].End
	}
	return nil
}
