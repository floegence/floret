package runtime

import (
	"time"

	"github.com/floegence/floret/v7/observation"
)

// CompactionProgress describes the in-flight summary without exposing model text.
// Batch and Attempt are one-based when known. StartedAt covers the operation.
type CompactionProgress struct {
	OperationID string `json:"operation_id"`
	Phase       string `json:"phase"`
	Batch       int    `json:"batch,omitempty"`
	Attempt     int    `json:"attempt,omitempty"`
	// FirstTextMS measures the current physical request. Retries and the
	// latest reason span the operation, including output regeneration.
	FirstTextMS int64     `json:"first_text_ms,omitempty"`
	Retries     int       `json:"retries,omitempty"`
	RetryReason string    `json:"retry_reason,omitempty"`
	Generation  int       `json:"generation,omitempty"`
	StartedAt   time.Time `json:"started_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

// Phases can be skipped when a provider immediately returns text. A retry
// or a new batch advances the attempt number before phases start over.
var summaryPhaseOrder = map[string]int{
	"preparing":  1,
	"requesting": 2,
	"waiting":    3,
	"generating": 4,
	"retrying":   5,
}

func compactionRunProgress(previous *ThreadRunProgress, ev Event) (*ThreadRunProgress, bool) {
	var active *CompactionProgress
	if previous != nil {
		active = previous.Compaction
	}
	if c := ev.Compaction; c != nil {
		if active != nil && ev.Timestamp.Before(active.UpdatedAt) {
			return nil, false
		}
		if c.Phase == observation.CompactionPhaseStart {
			if active != nil && active.OperationID == c.OperationID {
				return nil, false
			}
			return &ThreadRunProgress{Phase: ThreadRunPhasePreparing, Compaction: &CompactionProgress{OperationID: c.OperationID, Phase: "preparing", StartedAt: ev.Timestamp, UpdatedAt: ev.Timestamp}}, true
		}
		if active == nil || active.OperationID != c.OperationID {
			return nil, false
		}
		return &ThreadRunProgress{Phase: ThreadRunPhasePreparing}, true
	}
	d := ev.CompactionDebug
	if d == nil || active == nil || active.OperationID != d.OperationID || ev.Timestamp.Before(active.UpdatedAt) {
		return nil, false
	}
	current := *active
	switch d.Stage {
	case observation.CompactionDebugStageSummaryProgress:
		if d.SummaryBatch < 1 || d.SummaryAttempt < 1 || d.CompactionConvergenceAttempt < active.Generation {
			return nil, false
		}
		order := summaryPhaseOrder[d.SummaryPhase]
		if order == 0 || active.Phase == "installing" {
			return nil, false
		}
		if d.CompactionConvergenceAttempt == active.Generation {
			if active.Phase == "validating" || d.SummaryAttempt < active.Attempt || d.SummaryBatch < active.Batch {
				return nil, false
			}
			if d.SummaryAttempt == active.Attempt && (d.SummaryBatch != active.Batch || order <= summaryPhaseOrder[active.Phase]) {
				return nil, false
			}
		}
		if d.CompactionConvergenceAttempt != active.Generation || d.SummaryAttempt != active.Attempt {
			current.FirstTextMS = 0
		}
		switch d.SummaryPhase {
		case "generating":
			current.FirstTextMS = int64FromMetadata(ev.Metadata, "summary_first_text_ms")
		case "retrying":
			current.Retries++
			current.RetryReason = stringFromMetadata(ev.Metadata, "summary_retry_reason")
		}
		current.Generation, current.Phase = d.CompactionConvergenceAttempt, d.SummaryPhase
		current.Batch, current.Attempt = d.SummaryBatch, d.SummaryAttempt
	case observation.CompactionDebugStageRequestRebuildStart:
		if active.Phase == "installing" || d.CompactionConvergenceAttempt < active.Generation {
			return nil, false
		}
		current.Generation = d.CompactionConvergenceAttempt
		current.Phase = "validating"
	case observation.CompactionDebugStageInstallStart:
		current.Phase = "installing"
	default:
		return nil, false
	}
	if current == *active {
		return nil, false
	}
	current.UpdatedAt = ev.Timestamp
	return &ThreadRunProgress{Phase: ThreadRunPhasePreparing, Compaction: &current}, true
}
