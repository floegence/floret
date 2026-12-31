package runtime

import (
	"context"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/sessiontree"
	"github.com/floegence/floret/v7/provider"
	"github.com/floegence/floret/v7/threadquery"
)

// ThreadCompactionAttemptReader is an optional, metadata-only capability.
// Hosts must supply fresh authorization for the exact thread on every page.
type ThreadCompactionAttemptReader interface {
	CompactionAttempts(context.Context, threadquery.Scope, CompactionAttemptQuery) (CompactionAttemptPage, error)
}

// CompactionAttemptQuery selects a lifecycle operation, a provider request, or their intersection.
// Through is zero initially. Supply NextThrough unchanged for older records.
type CompactionAttemptQuery struct {
	ThreadID    identity.ThreadID `json:"thread_id"`
	OperationID string            `json:"operation_id,omitempty"`
	RequestID   string            `json:"request_id,omitempty"`
	Through     uint64            `json:"through,omitempty"`
	Limit       int               `json:"limit,omitempty"`
}

// CompactionAttemptPage returns newest records first.
// NextThrough can be nonzero even on an empty page; no more than 128
// response records are examined per call, with at most 32 results.
type CompactionAttemptPage struct {
	Attempts    []CompactionAttempt `json:"attempts"`
	NextThrough uint64              `json:"next_through,omitempty"`
}

// ProviderDispatch describes one explicitly reported application send.
type ProviderDispatch struct {
	Transport    provider.TransportKind `json:"transport"`
	Mode         string                 `json:"mode"`
	PayloadBytes int64                  `json:"payload_bytes"`
}

// CompactionAttempt is a settled Stream invocation, not proof of delivery.
// Sends excludes invisible internal retries. Empty means unobserved. Role is
// summary or generation. Usage is provider accounting, never a size estimate.
type CompactionAttempt struct {
	ThreadID         identity.ThreadID         `json:"thread_id"`
	TurnID           identity.TurnID           `json:"turn_id"`
	RunID            identity.RunID            `json:"run_id"`
	OperationID      string                    `json:"operation_id"`
	CompactionID     string                    `json:"compaction_id"`
	Generation       int                       `json:"generation"`
	Role             string                    `json:"role"`
	Step             int                       `json:"step"`
	RequestID        string                    `json:"request_id"`
	LogicalRequestID identity.LogicalRequestID `json:"logical_request_id"`
	AttemptID        string                    `json:"attempt_id"`
	AttemptEpoch     int                       `json:"attempt_epoch"`
	Attempt          int                       `json:"attempt"`
	Outcome          string                    `json:"outcome"`
	ObservedAt       time.Time                 `json:"observed_at"`
	Sends            []ProviderDispatch        `json:"sends,omitempty"`
	OmittedSends     int                       `json:"omitted_sends,omitempty"`
	Usage            provider.Usage            `json:"usage"`
}

func (s *threadRuntimeService) CompactionAttempts(ctx context.Context, scope threadquery.Scope, q CompactionAttemptQuery) (CompactionAttemptPage, error) {
	var page CompactionAttemptPage
	if ctx == nil || len(scope.ThreadIDs) > 128 || !utf8.ValidString(q.OperationID) || !utf8.ValidString(q.RequestID) {
		return page, threadquery.ErrInvalidQuery
	}
	ids, err := sessiontree.ValidateQueryScope(scope)
	if err != nil {
		return page, err
	}
	if !ids[q.ThreadID.String()] {
		return page, threadquery.ErrRecordUnavailable
	}
	if (q.OperationID == "" && q.RequestID == "") || strings.TrimSpace(q.OperationID) != q.OperationID || strings.TrimSpace(q.RequestID) != q.RequestID || len(q.OperationID) > 1024 || len(q.RequestID) > 1024 || q.Limit < 0 || q.Limit > 32 {
		return page, threadquery.ErrInvalidQuery
	}
	if err := s.host.available(); err != nil {
		return page, err
	}
	if s.host.store.kernel == nil {
		return page, ErrUnsupportedStoreCapability
	}
	if q.Limit == 0 {
		q.Limit = 10
	}
	rows, next, err := s.host.store.kernel.CompactionResponses(ctx, q.ThreadID.String(), q.OperationID, q.RequestID, q.Through, q.Limit)
	if err != nil {
		return page, runtimeHostError(err)
	}
	page.NextThrough = next
	page.Attempts = make([]CompactionAttempt, 0, len(rows))
	for _, r := range rows {
		a := r.AttemptEvidence
		v := CompactionAttempt{ThreadID: q.ThreadID, TurnID: identity.TurnID(r.TurnID),
			RunID:       identity.RunID(r.RunID),
			OperationID: a.OperationID, CompactionID: a.CompactionID, Generation: a.Generation,
			Role:             a.Role,
			Step:             a.Step,
			RequestID:        r.RequestID,
			LogicalRequestID: identity.LogicalRequestID(a.LogicalRequestID),
			AttemptID:        r.AttemptID, AttemptEpoch: r.AttemptEpoch, Attempt: a.Attempt,
			Outcome:    a.Outcome,
			ObservedAt: r.CreatedAt, OmittedSends: a.Omitted,
			Usage: provider.Usage{Source: r.UsageSource,
				Available:               r.UsageAvailable,
				InputTokenScope:         r.InputTokenScope,
				OutputIncludesReasoning: r.OutputIncludesReasoning,
				InputTokens:             r.InputTokens, InputTokensReported: r.InputTokensReported,
				OutputTokens: r.OutputTokens, OutputTokensReported: r.OutputTokensReported,
				ReasoningTokens: r.ReasoningTokens,
				CacheReadTokens: r.CacheReadTokens, CacheReadTokensReported: a.CacheReadReported,
				CacheWriteTokens:  r.CacheWriteTokens,
				WindowInputTokens: r.WindowInputTokens, TotalTokensReported: a.TotalReported}}
		// Never return arbitrary gateway labels through a metadata-only query.
		switch v.Usage.Source {
		case "native", "estimated", "mixed", "unknown", "unavailable":
		default:
			v.Usage.Source, v.Usage.Available = "unknown", false
		}
		switch v.Usage.InputTokenScope {
		case "", "unknown", "provider_execution", "request_input":
		default:
			v.Usage.InputTokenScope = "unknown"
		}
		if a.TotalReported {
			v.Usage.TotalTokens = r.TotalTokens
		}
		for _, send := range a.Sends {
			v.Sends = append(v.Sends, ProviderDispatch(send))
		}
		page.Attempts = append(page.Attempts, v)
	}
	return page, nil
}
