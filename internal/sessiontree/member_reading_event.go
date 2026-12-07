package sessiontree

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/floegence/floret/v7/config"
	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/storagecodec"
	"github.com/floegence/floret/v7/internal/threadsqlite/member"
	"github.com/floegence/floret/v7/observation"
	"github.com/floegence/floret/v7/storage/spi"
)

func storeReadingReceipt(journal *member.Journal, entry Entry, owner string) error {
	switch entry.Type {
	case EntryParentEvent:
		event, err := decodeParentEvent(entry)
		if err != nil {
			return err
		}
		event.Message = ""
		if entry.PathDepth < 1 {
			return ErrAuthorityCorrupt
		}
		summary, err := json.Marshal(readingReceiptSummary{ParentEvent: event, Ordinal: uint64(entry.PathDepth)})
		if err != nil {
			return err
		}
		return journal.PutReadingEvent(member.NodeKey{Kind: "receipt", ID: event.ID}, entry.ID, owner, "", "received", "", summary)
	case EntryParentEventsAdmitted:
		var interval ParentEventAdmission
		if err := json.Unmarshal(entry.Payload, &interval); err != nil {
			return errors.Join(ErrAuthorityCorrupt, err)
		}
		return journal.AdmitReadingReceipts(entry.ID, interval.FirstEventID, interval.LastEventID)
	}
	return nil
}

func appendReadingReceipt(ctx context.Context, tx spi.WriteTx, meta ThreadMeta, entry Entry) error {
	if entry.Type != EntryParentEvent && entry.Type != EntryParentEventsAdmitted {
		return nil
	}
	journal := member.From(tx)
	owner := ""
	if entry.Type == EntryParentEvent && entry.ParentID != "" {
		leaf, err := readEntryLocator(tx, meta.ID, entry.ParentID)
		if err != nil {
			return err
		}
		err = visitMemberSelection(ctx, tx, meta, leaf, member.SourceSelection{StartedOnly: true, Reverse: true}, func(event member.EntryEvent) (bool, error) {
			value, err := memberPathEntry(journal, event)
			if err != nil {
				return false, err
			}
			if !isParentReceiptTurnStart(value) {
				return false, nil
			}
			owner = value.TurnID
			return true, nil
		})
		if err != nil {
			return err
		}
	}
	return storeReadingReceipt(journal, entry, owner)
}

type readingReceiptSummary struct {
	ParentEvent
	Ordinal uint64 `json:"ordinal"`
}

func readingReceipt(node member.ReadingNode) (ParentEventRecord, error) {
	var value readingReceiptSummary
	if err := storagecodec.DecodeJSON(node.Summary, &value); err != nil {
		return ParentEventRecord{}, errors.Join(ErrAuthorityCorrupt, err)
	}
	if value.ID != node.ID || value.Ordinal == 0 || value.Message != "" || node.Status != "received" && node.Status != "admitted" {
		return ParentEventRecord{}, ErrAuthorityCorrupt
	}
	return ParentEventRecord{ParentEvent: value.ParentEvent, ParentTurnID: node.Turn, CanonicalOrdinal: value.Ordinal, Admitted: node.Status == "admitted"}, nil
}

func memberReceiptHead(tx spi.ReadTx, leaf string, limit int) (ParentEventPage, error) {
	nodes, last, err := member.From(tx).ReceiptHead(limit)
	if err != nil {
		return ParentEventPage{}, err
	}
	page := ParentEventPage{LeafID: leaf, Events: make([]ParentEventRecord, len(nodes)), LastEventID: last}
	receipts := map[string][]*ParentEventRecord{}
	for index, node := range nodes {
		record, err := readingReceipt(node)
		if err != nil {
			return ParentEventPage{}, err
		}
		page.Events[index] = record
		if record.InteractionID != "" {
			receipts[record.SourceThreadID] = append(receipts[record.SourceThreadID], &page.Events[index])
		}
	}
	if len(nodes) > 0 {
		page.FirstEventID = nodes[0].ID
		if tail := nodes[len(nodes)-1].ID; tail != last {
			page.NextAfterEventID = tail
		}
	}
	return page, resolveReadingReceipts(tx, receipts)
}

func resolveReadingReceipts(tx spi.ReadTx, bySource map[string][]*ParentEventRecord) error {
	for thread, events := range bySource {
		reader, ok := tx.(interface {
			ViewPeer(identity.ThreadID, func(spi.ReadTx) error) error
		})
		if !ok || thread == member.From(tx).Thread() {
			return ErrInvalidThreadAuthority
		}
		err := threadRouteError(reader.ViewPeer(identity.ThreadID(thread), func(source spi.ReadTx) error {
			journal := member.From(source)
			if journal == nil {
				return ErrInvalidThreadAuthority
			}
			if _, err := journal.ReadingGeneration(); err != nil {
				return err
			}
			for _, event := range events {
				pending, err := journal.ReceiptPendingInteraction(event.SourceTurnID, event.InteractionID)
				if err != nil {
					return err
				}
				event.Resolved = !pending
			}
			return nil
		}))
		if errors.Is(err, ErrThreadDeleted) {
			for _, event := range events {
				event.Resolved = true
			}
		} else if err != nil {
			return err
		}
	}
	return nil
}

type ReadingCompaction struct {
	ProviderInput            *observation.CompactionProviderInput `json:"provider_input,omitempty"`
	CalibrationInvalidReason string                               `json:"calibration_invalid_reason,omitempty"`
	Step                     int                                  `json:"step,omitempty"`
	Phase                    string                               `json:"phase"`
	Status                   string                               `json:"status"`
	TokensBefore             int64                                `json:"tokens_before,omitempty"`
	TokensAfterEstimate      int64                                `json:"tokens_after_estimate,omitempty"`
	Trigger                  string                               `json:"trigger,omitempty"`
	Reason                   string                               `json:"reason,omitempty"`
	Pressure                 *config.ContextPressure              `json:"pressure,omitempty"`
	AfterPressure            *config.ContextPressure              `json:"after_pressure,omitempty"`
	Capacity                 *observation.CompactionCapacity      `json:"capacity,omitempty"`
}

func readCompactionFacts(journal *member.Journal, node member.ReadingNode) (*ReadingCompaction, error) {
	event, err := journal.EntrySequence(node.LastSeq)
	if err != nil {
		return nil, err
	}
	entry, err := memberPathEntry(journal, event)
	if err != nil || entry.TurnID != node.Turn || entry.RunID != node.Run {
		return nil, errors.Join(ErrAuthorityCorrupt, err)
	}
	if status := settledCompactionStatus(entry); status != "" {
		var facts ReadingCompaction
		if err := storagecodec.DecodeJSON(node.Summary, &facts); err != nil || facts.Status != "running" || status != node.Status {
			return nil, errors.Join(ErrAuthorityCorrupt, err)
		}
		facts.Phase, facts.Status = status, status
		return &facts, nil
	}
	value, err := DecodeThreadContextCompactionEntry(entry)
	if err != nil || value.OperationID != node.ID || value.Status != node.Status {
		return nil, errors.Join(ErrAuthorityCorrupt, err)
	}
	facts := ReadingCompaction{Step: value.Step, Phase: value.Phase, Status: value.Status, Trigger: value.Trigger, Reason: value.Reason, TokensBefore: value.TokensBefore, TokensAfterEstimate: value.TokensAfterEstimate}
	if decision := value.Decision; decision != nil {
		facts.Pressure, facts.Capacity = &decision.Pressure, decision.Capacity
		if decision.Before != nil {
			facts.ProviderInput, facts.CalibrationInvalidReason = decision.Before.ProviderInput, decision.Before.CalibrationInvalidReason
		}
		if decision.After != nil {
			facts.AfterPressure = &decision.After.Pressure
		}
	}
	return &facts, nil
}

func observeReadingCompaction(journal *member.Journal, entry Entry, latestVisible func() (string, error)) error {
	if ThreadContextEntryKind(entry) == ThreadContextCompactionEntryKind {
		value, err := DecodeThreadContextCompactionEntry(entry)
		if err != nil {
			return err
		}
		public := ReadingCompaction{Step: value.Step, Phase: value.Phase, Status: value.Status, TokensBefore: value.TokensBefore, TokensAfterEstimate: value.TokensAfterEstimate}
		raw, err := json.Marshal(public)
		if err != nil {
			return err
		}
		anchor, err := latestVisible()
		if err != nil {
			return err
		}
		return journal.PutReadingEvent(member.NodeKey{Kind: "compaction", ID: value.OperationID}, entry.ID, entry.TurnID, entry.RunID, value.Status, anchor, raw)
	}
	if status := settledCompactionStatus(entry); status != "" {
		return journal.SettleCompactions(entry.ID, entry.TurnID, entry.RunID, status)
	}
	return nil
}
