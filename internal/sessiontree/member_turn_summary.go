package sessiontree

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/floegence/floret/v7/internal/storagecodec"
	"github.com/floegence/floret/v7/internal/threadsqlite/member"
	"github.com/floegence/floret/v7/storage/spi"
)

type ReadingTurn struct {
	RetrySourceTurnID  string    `json:"retry_source_turn_id,omitempty"`
	First              string    `json:"first"`
	Run                string    `json:"run"`
	Kind               string    `json:"kind,omitempty"`
	Status             string    `json:"status"`
	Started            time.Time `json:"started"`
	Ended              time.Time `json:"ended,omitzero"`
	WaitingMS          int64     `json:"waiting_ms,omitempty"`
	Segmented          bool      `json:"segmented,omitempty"`
	BoundaryDepth      int64     `json:"boundary_depth,omitempty"`
	Diagnostic         bool      `json:"diagnostic,omitempty"`
	CancellationSource string    `json:"cancellation_source,omitempty"`
}

func (turn *ReadingTurn) observe(journal *member.Journal, entry Entry, waits func(time.Time, time.Time) (int64, error)) error {
	if turn.First == "" {
		if entry.Type != EntryTurnMarker || entry.TurnStatus != TurnStarted {
			return nil
		}
		start, err := EntryOccurrenceTime(entry)
		if err != nil {
			return err
		}
		turn.RetrySourceTurnID = entry.Metadata[RetrySourceTurnIDMetadataKey]
		turn.Started, turn.First, turn.Kind, turn.Segmented = start, entry.ID, entry.Metadata[TurnKindMetadataKey], entry.Metadata[ResponseSegmentsMetadataKey] == "1"
	}
	if run := entry.ExecutionRun(); run != "" && run != turn.Run {
		turn.Run = run
		turn.CancellationSource = ""
		turn.Diagnostic = false
	}
	if entry.Type == EntryCancelRequested && entry.RunID == turn.Run && turn.CancellationSource == "" {
		turn.CancellationSource = entry.Metadata["cancellation_source"]
	}
	if entry.Type == EntryRunFailure {
		message, err := memberFailureMessage(journal, entry)
		if err != nil {
			return err
		}
		turn.Diagnostic = message != ""
	}
	turn.Diagnostic = turn.Diagnostic || strings.TrimSpace(entry.Metadata["failure_reason"]) != ""
	if entry.Type == EntryTurnMarker {
		switch entry.TurnStatus {
		case TurnStarted, TurnWaiting, TurnAborted, TurnCompleted, TurnFailed:
			facts := CanonicalLifecycle{}
			facts.Observe(entry, true)
			turn.Status = facts.Status
			turn.Ended, turn.WaitingMS, turn.BoundaryDepth = time.Time{}, 0, 0
			if entry.TurnStatus != TurnStarted && entry.TurnStatus != TurnWaiting {
				end, err := EntryOccurrenceTime(entry)
				if err != nil {
					return err
				}
				turn.Ended = end
				_, known, err := FinalResponseEntryIDs(entry)
				if err != nil {
					return err
				}
				if known && turn.Segmented && entry.TurnStatus == TurnCompleted {
					turn.BoundaryDepth = entry.PathDepth
				}
			}
		}
	}
	if !turn.Ended.IsZero() && windowTurnSource(entry) {
		value, err := waits(turn.Started, turn.Ended)
		if err != nil {
			return err
		}
		turn.WaitingMS = value
	}
	return nil
}

func markFinalReadingResponses(ctx context.Context, tx spi.WriteTx, meta ThreadMeta, terminal Entry) error {
	refs, _, err := FinalResponseEntryIDs(terminal)
	if err != nil {
		return err
	}
	previous := -1
	meta.LeafID = terminal.ID
	for _, id := range refs {
		entry, err := memberSourceEntry(ctx, tx, meta, id)
		if err != nil {
			return errors.Join(ErrFinalResponseOwnership, err)
		}
		if entry.Type != EntryAssistantMessage || entry.TurnID != terminal.TurnID || entry.RunID != terminal.RunID || entry.Message.Kind == "control_signal" || entry.bodyFields["content"].Bytes == 0 {
			return errors.Join(ErrAuthorityCorrupt, ErrFinalResponseOwnership)
		}
		reasoning := ""
		if entry.bodyFields["reasoning"].Bytes > 0 {
			reasoning = entry.Message.ReasoningSourceID
		}
		previous, err = member.From(tx).MarkFinalResponse(entry.Message.ContentSourceID, reasoning, entry.TurnID, entry.RunID, terminal.PathDepth, previous)
		if err != nil {
			return errors.Join(ErrAuthorityCorrupt, ErrFinalResponseOwnership, err)
		}
	}
	return nil
}

func persistReadingTurn(journal *member.Journal, id, last string, turn ReadingTurn) error {
	raw, err := json.Marshal(turn)
	if err != nil {
		return err
	}
	return journal.PutTurnSummary(id, turn.First, last, raw)
}

func updateReadingTurn(ctx context.Context, tx spi.WriteTx, meta ThreadMeta, entry Entry) (ReadingTurn, error) {
	if entry.TurnID == "" || entry.ExecutionRun() == "" && !windowTurnSource(entry) {
		return ReadingTurn{}, nil
	}
	journal := member.From(tx)
	summaries, err := journal.TurnSummaries([]string{entry.TurnID})
	if err != nil {
		return ReadingTurn{}, err
	}
	var before ReadingTurn
	if raw := summaries[entry.TurnID]; raw != nil {
		if err := storagecodec.DecodeJSON(raw, &before); err != nil {
			return ReadingTurn{}, err
		}
	}
	after := before
	err = after.observe(journal, entry, func(start, end time.Time) (int64, error) {
		leaf, err := readEntryLocator(tx, meta.ID, meta.LeafID)
		if err != nil {
			return 0, err
		}
		var waits TurnWaits
		err = visitMemberSelection(ctx, tx, meta, leaf, member.SourceSelection{Turn: entry.TurnID, Flag: member.WindowTurn, Kinds: []string{string(EntryInteractionAsked), string(EntryInteractionDone), string(EntryToolCall), string(EntryToolResult)}}, func(event member.EntryEvent) (bool, error) {
			value, err := memberPathEntry(journal, event)
			if err != nil {
				return false, err
			}
			at, err := EntryOccurrenceTime(value)
			if err != nil {
				return false, err
			}
			waits.Observe(value, at)
			return false, nil
		})
		return waits.Duration(start, end), err
	})
	if err != nil || after == before {
		return after, err
	}
	return after, persistReadingTurn(journal, entry.TurnID, entry.ID, after)
}
