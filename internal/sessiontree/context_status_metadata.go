package sessiontree

import (
	"fmt"
	"github.com/floegence/floret/v7/config"
	"time"

	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/observation"
)

// contextStatusMetadata is source-backed numeric metadata, never a transcript
// or an actor snapshot. Old measurements contribute only usage totals and the
// confirmed/estimated selection predicate. The final selected measurements
// always come from their complete canonical records.
type contextStatusMetadata struct {
	ReasoningTokens         int64                    `json:"reasoning_tokens,omitempty"`
	OutputIncludesReasoning bool                     `json:"output_includes_reasoning,omitempty"`
	Scope                   string                   `json:"scope,omitempty"`
	Source                  string                   `json:"source,omitempty"`
	OutputReported          bool                     `json:"output_reported,omitempty"`
	CacheReported           bool                     `json:"cache_reported,omitempty"`
	Window                  int64                    `json:"window,omitempty"`
	WindowInput             int64                    `json:"window_input,omitempty"`
	InputReported           bool                     `json:"input_reported,omitempty"`
	Available               bool                     `json:"available,omitempty"`
	Provider                string                   `json:"provider"`
	Model                   string                   `json:"model"`
	Phase                   observation.ContextPhase `json:"phase"`
	ObservedAt              time.Time                `json:"observed_at"`
	Confirmed               bool                     `json:"confirmed"`
	InputTokens             int64                    `json:"input_tokens"`
	OutputTokens            int64                    `json:"output_tokens"`
	CacheReadTokens         int64                    `json:"cache_read_tokens"`
	CacheWriteTokens        int64                    `json:"cache_write_tokens"`
}

func contextStatusMetadataFor(entry Entry) (*contextStatusMetadata, error) {
	if ThreadContextEntryKind(entry) != ThreadContextStatusEntryKind {
		return nil, nil
	}
	status, err := DecodeThreadContextStatusEntry(entry)
	if err != nil {
		return nil, err
	}
	return &contextStatusMetadata{
		ReasoningTokens: status.Usage.ReasoningTokens, OutputIncludesReasoning: status.Usage.OutputIncludesReasoning,
		Scope:            status.Usage.InputTokenScope,
		Source:           status.Usage.Source,
		OutputReported:   status.Usage.OutputTokensReported,
		CacheReported:    status.Usage.CacheReadTokensReported,
		Window:           status.ContextPressure.ContextWindowTokens,
		WindowInput:      status.Usage.WindowInputTokens,
		InputReported:    status.Usage.InputTokensReported,
		Available:        status.Usage.Available,
		Provider:         status.Provider,
		Model:            status.Model,
		Phase:            status.Phase,
		ObservedAt:       status.ObservedAt,
		Confirmed:        status.Phase == observation.ContextPhaseProviderUsage && status.Usage.Available && status.Usage.HasInputUsage(),
		InputTokens:      status.Usage.InputTokens,
		OutputTokens:     status.Usage.OutputTokens,
		CacheReadTokens:  status.Usage.CacheReadTokens,
		CacheWriteTokens: status.Usage.CacheWriteTokens,
	}, nil
}

func (metadata *contextStatusMetadata) status(entry Entry) (observation.ContextStatus, error) {
	if !metadata.Phase.Valid() || metadata.Confirmed && metadata.Phase != observation.ContextPhaseProviderUsage || entry.ThreadID == "" || entry.TurnID == "" || entry.RunID == "" {
		return observation.ContextStatus{}, fmt.Errorf("%w: invalid context source metadata", ErrAuthorityCorrupt)
	}
	return observation.ContextStatus{
		ThreadID: identity.ThreadID(entry.ThreadID), TurnID: identity.TurnID(entry.TurnID), RunID: identity.RunID(entry.RunID),
		Provider: metadata.Provider, Model: metadata.Model, Phase: metadata.Phase, ObservedAt: metadata.ObservedAt,
		Usage: observation.ProviderUsage{
			ReasoningTokens: metadata.ReasoningTokens, OutputIncludesReasoning: metadata.OutputIncludesReasoning,
			Source: metadata.Source, Available: metadata.Available, InputTokensReported: metadata.InputReported, InputTokenScope: metadata.Scope,
			OutputTokensReported: metadata.OutputReported, CacheReadTokensReported: metadata.CacheReported, WindowInputTokens: metadata.WindowInput,
			InputTokens: metadata.InputTokens, OutputTokens: metadata.OutputTokens, CacheReadTokens: metadata.CacheReadTokens, CacheWriteTokens: metadata.CacheWriteTokens,
		}, ContextPressure: config.ContextPressure{ContextWindowTokens: metadata.Window},
	}, nil
}
