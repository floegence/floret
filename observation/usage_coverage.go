package observation

import "time"

// UsageCoverage describes the evidence behind cumulative final usage. Zero
// Samples means coverage is unavailable (including earlier stored snapshots).
type UsageCoverage struct {
	// SeparateReasoningTokens sums native reasoning reported outside output.
	// A zero value does not prove that reasoning was measured.
	SeparateReasoningTokens int64 `json:"separate_reasoning_tokens,omitempty"`
	Samples                 int64 `json:"samples"`
	MissingInput            bool  `json:"missing_input,omitempty"`
	MissingOutput           bool  `json:"missing_output,omitempty"`
	MissingWindow           bool  `json:"missing_window,omitempty"`
	MissingCache            bool  `json:"missing_cache,omitempty"`
	// RequestInput and ExecutionInput are disjoint. Only request input can
	// contribute to a measured window peak or the corresponding cache ratio.
	RequestInput      int64     `json:"request_input,omitempty"`
	ExecutionInput    int64     `json:"execution_input,omitempty"`
	CacheCoveredInput int64     `json:"cache_covered_input,omitempty"`
	CacheHits         int64     `json:"cache_hits,omitempty"`
	Provider          string    `json:"provider,omitempty"`
	Model             string    `json:"model,omitempty"`
	MixedModels       bool      `json:"mixed_models,omitempty"`
	Peak              UsagePeak `json:"peak,omitzero"`
}

// UsagePeak keeps the numerator and denominator of one native request together.
type UsagePeak struct {
	InputTokens  int64     `json:"input_tokens"`
	WindowTokens int64     `json:"window_tokens"`
	Provider     string    `json:"provider"`
	Model        string    `json:"model"`
	ObservedAt   time.Time `json:"observed_at"`
}
