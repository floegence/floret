package sessiontree

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/floegence/floret/v7/internal/session"
)

const (
	EntrySteeringRequested EntryType = "steering_requested"
	EntrySteeringApplied   EntryType = "steering_applied"
	EntrySteeringCancelled EntryType = "steering_cancelled"
)

type SteeringResolution struct {
	SteeringID string `json:"steering_id"`
	Reason     string `json:"reason,omitempty"`
}

func DecodeSteeringResolution(entry Entry) (SteeringResolution, error) {
	var resolution SteeringResolution
	decoder := json.NewDecoder(bytes.NewReader(entry.Payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&resolution); err != nil {
		return resolution, fmt.Errorf("%w: invalid steering resolution", ErrAuthorityCorrupt)
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return resolution, fmt.Errorf("%w: trailing steering resolution data", ErrAuthorityCorrupt)
	}
	if strings.TrimSpace(resolution.SteeringID) == "" {
		return resolution, fmt.Errorf("%w: missing steering identity", ErrAuthorityCorrupt)
	}
	return resolution, nil
}

// projectSteering expands only the application fact, after complete tool pairs.
// The immutable request retains the visible message identity and original input.
func projectSteering(path []Entry) ([]Entry, error) {
	out := append([]Entry(nil), path...)
	projection := steeringProjection{}
	for i, entry := range path {
		projected, err := projection.observe(entry)
		if err != nil {
			return nil, err
		}
		out[i] = projected
	}
	return out, nil
}

// Validation retains only request identities; model projection also retains the
// request message needed at its application point.
type steeringProjection struct {
	metadataOnly bool
	requests     map[string]Entry
	resolved     map[string]bool
}

func (projection *steeringProjection) observe(entry Entry) (Entry, error) {
	return projection.observeValidated(entry, strings.TrimSpace(entry.Message.Content) != "")
}

func (projection *steeringProjection) observeValidated(entry Entry, hasContent bool) (Entry, error) {
	if projection.requests == nil {
		projection.requests, projection.resolved = map[string]Entry{}, map[string]bool{}
	}
	switch entry.Type {
	case EntrySteeringRequested:
		if entry.ID == "" || entry.TurnID == "" || entry.RunID == "" || entry.RequestKey == "" || entry.RequestFingerprint == "" || entry.Message.Role != session.User || entry.Message.Kind != "" || !hasContent && len(entry.Message.Attachments) == 0 && len(entry.Message.References) == 0 {
			return Entry{}, fmt.Errorf("%w: invalid steering request", ErrAuthorityCorrupt)
		}
		if _, exists := projection.requests[entry.ID]; exists {
			return Entry{}, ErrAuthorityCorrupt
		}
		request := Entry{ID: entry.ID, TurnID: entry.TurnID, Metadata: cloneStringMap(entry.Metadata)}
		if !projection.metadataOnly {
			request.Message = entry.Message
		}
		projection.requests[entry.ID] = request
	case EntrySteeringApplied, EntrySteeringCancelled:
		resolution, err := DecodeSteeringResolution(entry)
		if err != nil {
			return Entry{}, err
		}
		if entry.Type == EntrySteeringApplied && resolution.Reason != "" || entry.Type == EntrySteeringCancelled && resolution.Reason != "stopped" && resolution.Reason != "effect_outcome_unknown" && resolution.Reason != "task_ended" && resolution.Reason != "fork" {
			return Entry{}, fmt.Errorf("%w: invalid steering cancellation reason", ErrAuthorityCorrupt)
		}
		request, exists := projection.requests[resolution.SteeringID]
		if !exists || projection.resolved[request.ID] || request.TurnID != entry.TurnID || entry.RunID == "" {
			return Entry{}, fmt.Errorf("%w: invalid steering resolution authority", ErrAuthorityCorrupt)
		}
		projection.resolved[request.ID] = true
		if entry.Type == EntrySteeringApplied {
			entry.Type = EntryUserMessage
			entry.Message = session.CloneMessage(request.Message)
			entry.Metadata = cloneStringMap(request.Metadata)
			entry.Message.AppliedSteeringRunID = entry.RunID
		}
	}
	return entry, nil
}

func validateSteeringRecords(memory *MemoryRepo) error {
	for _, entries := range memory.entries {
		selected := make([]Entry, 0)
		for _, entry := range entries {
			if entry.Type != EntrySteeringRequested && entry.Type != EntrySteeringApplied && entry.Type != EntrySteeringCancelled {
				continue
			}
			complete, err := memory.completeEntryLocked(entry)
			if err != nil {
				return err
			}
			selected = append(selected, complete)
		}
		if _, err := projectSteering(selected); err != nil {
			return err
		}
	}
	return nil
}

// Terminal settlement shares the enclosing canonical mutation transaction.
func (r *MemoryRepo) cancelPendingSteeringLocked(meta *ThreadMeta, turnEntries runtimeEntrySelection, turnID, runID, reason string, now time.Time) {
	resolved := make(map[string]bool)
	turnEntries.each(func(entry Entry) bool {
		if entry.Type == EntrySteeringApplied || entry.Type == EntrySteeringCancelled {
			resolution, err := DecodeSteeringResolution(entry)
			if err == nil {
				resolved[resolution.SteeringID] = true
			}
		}
		return true
	})
	turnEntries.each(func(entry Entry) bool {
		if entry.Type != EntrySteeringRequested || entry.TurnID != turnID || resolved[entry.ID] {
			return true
		}
		payload, _ := json.Marshal(SteeringResolution{SteeringID: entry.ID, Reason: reason})
		fact := Entry{ID: "steer-resolved:" + entry.ID, ThreadID: meta.ID, ParentID: meta.LeafID, Type: EntrySteeringCancelled, TurnID: turnID, RunID: runID, Payload: payload, CreatedAt: now}
		fact = PrepareEntry(fact)
		r.appendIndexedEntriesLocked(meta.ID, fact)
		meta.LeafID, meta.UpdatedAt = fact.ID, now
		r.setThreadLocked(meta.ID, *meta)
		return true
	})
}

// RetainAppliedSteering carries accepted task corrections into canonical retry
// context, including accepted model facts, without replaying superseded execution. Pending and
// cancelled requests are deliberately excluded.
func RetainAppliedSteering(prefix, source []Entry, turnID string) []Entry {
	retained := retainedAppliedSteering(prefix, source, turnID)
	out := make([]Entry, 0, len(prefix)+len(retained))
	out = append(out, prefix...)
	return append(out, retained...)
}

// Collect before callers reuse their prefix buffer: source may share it.
func retainedAppliedSteering(prefix, source []Entry, turnID string) []Entry {
	var out []Entry
	present := make(map[string]bool, len(prefix))
	requests := make(map[string]Entry)
	for _, entry := range prefix {
		present[entry.ID] = true
	}
	for _, entry := range source {
		if entry.Type == EntryParentEvent && !present[entry.ID] {
			out = append(out, entry)
			present[entry.ID] = true
			continue
		}
		if (entry.Type == EntryModelContext || entry.Type == EntryParentEventsAdmitted) && entry.TurnID == turnID && !present[entry.ID] {
			out = append(out, entry)
			present[entry.ID] = true
			continue
		}
		if entry.Type == EntrySteeringRequested {
			requests[entry.ID] = entry
		}
		if entry.Type != EntrySteeringApplied || entry.TurnID != turnID || present[entry.ID] {
			continue
		}
		resolution, err := DecodeSteeringResolution(entry)
		if err != nil {
			continue
		}
		request, found := requests[resolution.SteeringID]
		if !found {
			continue
		}
		if !present[request.ID] {
			out = append(out, request)
			present[request.ID] = true
		}
		out = append(out, entry)
		present[entry.ID] = true
	}
	return out
}
