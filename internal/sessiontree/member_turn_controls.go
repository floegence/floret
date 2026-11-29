package sessiontree

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/floegence/floret/v7/internal/provider"
	"github.com/floegence/floret/v7/internal/threadsqlite/member"
	"github.com/floegence/floret/v7/storage/spi"
)

type memberTurnControls struct {
	Run          string `json:"run,omitempty"`
	Kind         string `json:"kind,omitempty"`
	Started      bool   `json:"started,omitempty"`
	Cancellation string `json:"cancellation,omitempty"`
	Failure      string `json:"failure,omitempty"`
	FailureCode  string `json:"failure_code,omitempty"`
	Timeout      string `json:"timeout,omitempty"`
}

type WindowLifecycle struct {
	TurnID, RunID, Status, Kind string
	FailureMessage, FailureCode string
	Timeout                     *provider.RequestTimeoutDetails
	Cancellation                *Entry
}

func turnControlCandidate(entry Entry) bool {
	return entry.TurnID != "" && (entry.ExecutionRun() != "" || entry.Type == EntryCancelRequested || entry.Type == EntryRunFailure || entry.Metadata["failure_reason"] != "" || entry.Metadata[TurnFailureCodeMetadataKey] != "")
}

func memberFailureMessage(journal *member.Journal, entry Entry) (string, error) {
	if entry.Type == EntryRunFailure {
		message := entry.Error
		if field := entry.bodyFields["error"]; message == "" && field.Bytes != 0 {
			var err error
			message, err = readMemberProjectionField(journal, entry.ID, CanonicalField{Field: "error", Bytes: field.Bytes, SHA256: field.SHA256})
			if err != nil {
				return "", err
			}
		}
		if value := strings.TrimSpace(message); value != "" {
			return value, nil
		}
	}
	return strings.TrimSpace(entry.Metadata["failure_reason"]), nil
}

func (controls *memberTurnControls) observe(journal *member.Journal, entry Entry) error {
	if run := entry.ExecutionRun(); run != "" {
		controls.Run = run
	}
	if entry.Type == EntryTurnMarker {
		if entry.TurnStatus == TurnStarted && !controls.Started {
			controls.Started, controls.Kind = true, entry.Metadata[TurnKindMetadataKey]
		}
		if raw := entry.Metadata["provider_timeout"]; raw != "" {
			var details provider.RequestTimeoutDetails
			if json.Unmarshal([]byte(raw), &details) == nil && details.Validate() == nil {
				controls.Timeout = entry.ID
			}
		}
	}
	if entry.Type == EntryCancelRequested && controls.Cancellation == "" {
		controls.Cancellation = entry.ID
	}
	if entry.Type == EntryRunFailure || controls.Failure == "" && entry.Metadata["failure_reason"] != "" {
		message, err := memberFailureMessage(journal, entry)
		if err != nil {
			return err
		}
		controls.Failure = ""
		if message != "" {
			controls.Failure = entry.ID
		}
	}
	if code := strings.TrimSpace(entry.Metadata[TurnFailureCodeMetadataKey]); code != "" {
		controls.FailureCode = code
	}
	return nil
}

func (controls memberTurnControls) store(journal *member.Journal, turn string) error {
	raw, err := json.Marshal(controls)
	if err != nil {
		return err
	}
	return journal.PutTurnControls(turn, raw)
}

func appendMemberTurnControls(journal *member.Journal, entry Entry) error {
	if !turnControlCandidate(entry) {
		return nil
	}
	raw, err := journal.TurnControls(entry.TurnID)
	if err != nil {
		return err
	}
	var before memberTurnControls
	if raw != nil {
		if err := decodeCanonicalBodyJSON(raw, &before); err != nil {
			return errors.Join(ErrAuthorityCorrupt, err)
		}
	}
	after := before
	if err := after.observe(journal, entry); err != nil || raw != nil && before == after {
		return err
	}
	return after.store(journal, entry.TurnID)
}

func readMemberLifecycle(ctx context.Context, tx spi.ReadTx, meta ThreadMeta) (*WindowLifecycle, error) {
	journal := member.From(tx)
	turn, status, raw, err := journal.CurrentLifecycle()
	if err != nil {
		return nil, err
	}
	return publishedLifecycle(ctx, tx, meta, turn, status, raw)
}

func publishedLifecycle(ctx context.Context, tx spi.ReadTx, meta ThreadMeta, turn, status string, raw []byte) (*WindowLifecycle, error) {
	journal := member.From(tx)
	result := &WindowLifecycle{TurnID: turn, Status: status}
	if turn == "" {
		return result, nil
	}
	var controls memberTurnControls
	if err := decodeCanonicalBodyJSON(raw, &controls); err != nil || controls.Run == "" {
		return nil, errors.Join(ErrAuthorityCorrupt, err)
	}
	result.Kind, result.RunID = controls.Kind, controls.Run
	read := func(id string) (Entry, error) {
		entry, err := memberSourceEntry(ctx, tx, meta, id)
		if err != nil || entry.TurnID != turn {
			return Entry{}, errors.Join(ErrAuthorityCorrupt, err)
		}
		return entry, nil
	}
	if controls.Cancellation != "" {
		entry, err := read(controls.Cancellation)
		if err != nil || entry.Type != EntryCancelRequested {
			return nil, errors.Join(ErrAuthorityCorrupt, err)
		}
		result.Cancellation = &entry
	}
	if (status == "failed" || status == "interrupted") && controls.Failure != "" {
		entry, err := read(controls.Failure)
		if err != nil {
			return nil, err
		}
		result.FailureMessage, err = memberFailureMessage(journal, entry)
		if err != nil || result.FailureMessage == "" {
			return nil, errors.Join(ErrAuthorityCorrupt, err)
		}
		result.FailureCode = controls.FailureCode
		if controls.Timeout != "" {
			entry, err := read(controls.Timeout)
			if err != nil || entry.Type != EntryTurnMarker {
				return nil, errors.Join(ErrAuthorityCorrupt, err)
			}
			var details provider.RequestTimeoutDetails
			if err := json.Unmarshal([]byte(entry.Metadata["provider_timeout"]), &details); err != nil || details.Validate() != nil {
				return nil, errors.Join(ErrAuthorityCorrupt, err)
			}
			result.Timeout = &details
		}
	}
	return result, nil
}
