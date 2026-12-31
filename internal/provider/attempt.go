package provider

import (
	"context"
	"errors"
	"time"

	"github.com/floegence/floret/v7/internal/provider/cache"
	"github.com/floegence/floret/v7/internal/providerretry"
	"github.com/floegence/floret/v7/internal/providertransport"
)

// TerminalResponse is shared by successful and failed streams. Only successful
// ordinary generation can subsequently acquire a pressure anchor.
func TerminalResponse(req Request, requestID, responseID string, usage Usage, capture *providertransport.Capture, err error) cache.ProviderResponseRecord {
	outcome := "success"
	switch {
	case errors.Is(err, context.Canceled):
		outcome = "cancelled"
	case errors.Is(err, ErrStreamMissingTerminal), err != nil && providerretry.AdviceFor(err).Category == providerretry.Interrupted:
		outcome = "interrupted"
	case err != nil:
		outcome = "failed"
	}
	u := usage.Normalized()
	sends, omitted := capture.Snapshot()
	return cache.ProviderResponseRecord{
		AttemptEvidence: &cache.AttemptEvidence{Outcome: outcome, Sends: sends, Omitted: omitted,
			LogicalRequestID: req.LogicalRequestID,
			Step:             req.Step, Attempt: req.Attempt,
			CacheReadReported: u.CacheReadTokensReported, TotalReported: u.TotalTokensReported},
		RequestID: requestID, ProviderResponseID: responseID,
		AttemptID: req.AttemptID, AttemptEpoch: req.AttemptEpoch,
		PromptScopeID: req.PromptScopeID,
		RunID:         req.RunID, ThreadID: req.ThreadID, TurnID: req.TurnID,
		InputTokensReported:     u.InputTokensReported,
		InputTokenScope:         u.InputTokenScope,
		OutputIncludesReasoning: u.OutputIncludesReasoning, OutputTokensReported: u.OutputTokensReported,
		InputTokens:       u.InputTokens,
		OutputTokens:      u.OutputTokens,
		WindowInputTokens: u.WindowInputTokens,
		ReasoningTokens:   u.ReasoningTokens,
		CacheReadTokens:   u.CacheReadTokens,
		CacheWriteTokens:  u.CacheWriteTokens,
		TotalTokens:       u.TotalTokens,
		UsageSource:       string(u.Source), UsageAvailable: u.Available, CreatedAt: time.Now(),
	}
}
