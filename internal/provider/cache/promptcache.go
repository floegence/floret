package cache

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/floegence/floret/v7/internal/requestmeasure"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/session/contextpolicy"
	"github.com/floegence/floret/v7/internal/toolrender"
	"github.com/floegence/floret/v7/tools"
)

const (
	Version                   = "cache.v1"
	ContextProjectionRevision = "provider-context.v16"
	contextProjectionV15      = "provider-context.v15"
	contextProjectionV14      = "provider-context.v14"
	contextProjectionV13      = "provider-context.v13"
	contextProjectionV12      = "provider-context.v12"
	contextProjectionV11      = "provider-context.v11"
	contextProjectionV10      = "provider-context.v10"
	contextProjectionV9       = "provider-context.v9"
	contextProjectionV7       = "provider-context.v7"
	contextProjectionV8       = "provider-context.v8"
	contextProjectionV2       = "provider-context.v2"
	contextProjectionV3       = "provider-context.v3"
	contextProjectionV4       = "provider-context.v4"
	contextProjectionV5       = "provider-context.v5"
	contextProjectionV6       = "provider-context.v6"
)

var (
	ErrContextPrefixDrift            = errors.New("context prefix drift")
	ErrContextLineageMigrationNeeded = errors.New("context lineage migration is required")
	ErrContextRenderLineageChanged   = errors.New("context render lineage prefix changed")
	ErrTurnModelDrift                = fmt.Errorf("%w: provider or model changed within one turn", ErrContextPrefixDrift)
	ErrTurnSurfaceDrift              = fmt.Errorf("%w: execution surface changed within one turn", ErrContextPrefixDrift)
)

type SegmentKind string

const (
	SegmentSystem      SegmentKind = "system"
	SegmentToolset     SegmentKind = "toolset"
	SegmentUserMessage SegmentKind = "user_message"
	SegmentAssistant   SegmentKind = "assistant_message"
	SegmentToolCall    SegmentKind = "tool_call"
	SegmentToolResult  SegmentKind = "tool_result"
	SegmentCompaction  SegmentKind = "compaction"
)

const (
	FragmentOpenAIMessage    = "openai.message"
	FragmentOpenAITool       = "openai.tool"
	FragmentAnthropicSystem  = "anthropic.system"
	FragmentAnthropicMessage = "anthropic.message"
	FragmentAnthropicTool    = "anthropic.tool"
	FragmentGoogleMessage    = "google_interactions.message"
	FragmentGoogleTool       = "google_interactions.tool"
	FragmentGenericMessage   = "generic.message"
	FragmentGenericToolset   = "generic.toolset"
)

type Retention string

const (
	RetentionNone     Retention = "none"
	RetentionInMemory Retention = "in_memory"
	RetentionShort    Retention = "5m"
	RetentionLong     Retention = "1h"
	RetentionDay      Retention = "24h"
)

type CachePolicy struct {
	Enabled            bool      `json:"enabled"`
	Namespace          string    `json:"namespace,omitempty"`
	Retention          Retention `json:"retention,omitempty"`
	PreferContinuation bool      `json:"prefer_continuation,omitempty"`
}

type PromptScopeRef struct {
	PromptScopeID string
	RunID         string
	ThreadID      string
	TurnID        string
}

func (r PromptScopeRef) validate() error {
	if strings.TrimSpace(r.PromptScopeID) == "" {
		return errors.New("prompt scope id is required")
	}
	if strings.TrimSpace(r.RunID) == "" {
		return errors.New("run id is required")
	}
	return nil
}

type RawPlan struct {
	MessageRevisionID string                `json:"message_revision_id,omitempty"`
	MeasurementPrefix requestmeasure.Prefix `json:"measurement_prefix,omitzero"`
	// These transient fields come from validated canonical retry admission, never a host hint.
	RetrySourceEntryID         string                        `json:"-"`
	RetryRunID                 string                        `json:"-"`
	Version                    string                        `json:"version"`
	SegmentIDs                 []string                      `json:"segment_ids"`
	Segments                   []Segment                     `json:"segments"`
	ToolsetID                  string                        `json:"toolset_id,omitempty"`
	ToolsetEpoch               int                           `json:"toolset_epoch,omitempty"`
	HostedToolsetHash          string                        `json:"hosted_toolset_hash,omitempty"`
	PrefixHash                 string                        `json:"prefix_hash"`
	PayloadHash                string                        `json:"payload_hash"`
	CacheNamespace             string                        `json:"cache_namespace,omitempty"`
	PreviousResponseID         string                        `json:"previous_response_id,omitempty"`
	CompactionGeneration       int                           `json:"compaction_generation,omitempty"`
	CompactionWindowID         string                        `json:"compaction_window_id,omitempty"`
	CompactionEntryID          string                        `json:"compaction_entry_id,omitempty"`
	CanonicalEnvelopeHash      string                        `json:"canonical_envelope_hash,omitempty"`
	CanonicalMessageCount      int                           `json:"canonical_message_count,omitempty"`
	CanonicalPrefixHash        string                        `json:"canonical_prefix_hash,omitempty"`
	CanonicalHistoryPrefixHash string                        `json:"canonical_history_prefix_hash,omitempty"`
	RenderLineageKey           string                        `json:"render_lineage_key,omitempty"`
	ContextProjectionRevision  string                        `json:"context_projection_revision,omitempty"`
	CanonicalLineageReset      bool                          `json:"-"`
	RequestEstimate            contextpolicy.RequestEstimate `json:"request_estimate,omitempty"`
	ProjectedPressure          contextpolicy.ContextPressure `json:"projected_context_pressure,omitempty"`
	RequestShape               RequestShapeHashes            `json:"request_shape,omitempty"`
	ReusedSegments             int                           `json:"reused_segments"`
	NewSegments                int                           `json:"new_segments"`
	SegmentStates              []string                      `json:"segment_states,omitempty"`
}

type Segment struct {
	ID                   string          `json:"id"`
	PromptScopeID        string          `json:"prompt_scope_id"`
	CreatedByRunID       string          `json:"created_by_run_id,omitempty"`
	CreatedByTurnID      string          `json:"created_by_turn_id,omitempty"`
	ThreadID             string          `json:"thread_id,omitempty"`
	EntryID              string          `json:"entry_id,omitempty"`
	ParentEntryID        string          `json:"parent_entry_id,omitempty"`
	Provider             string          `json:"provider"`
	Model                string          `json:"model"`
	AdapterVersion       string          `json:"adapter_version"`
	SchemaVersion        string          `json:"schema_version"`
	Kind                 SegmentKind     `json:"kind"`
	Role                 string          `json:"role,omitempty"`
	Epoch                int             `json:"epoch,omitempty"`
	Sequence             int64           `json:"sequence"`
	StructuredRefID      string          `json:"structured_ref_id,omitempty"`
	CompactionGeneration int             `json:"compaction_generation,omitempty"`
	CompactionWindowID   string          `json:"compaction_window_id,omitempty"`
	CompactionEntryID    string          `json:"compaction_entry_id,omitempty"`
	Fingerprint          string          `json:"fingerprint"`
	FragmentType         string          `json:"fragment_type,omitempty"`
	Raw                  string          `json:"raw"`
	SHA256               string          `json:"sha256"`
	ByteLength           int             `json:"byte_length"`
	Message              MessageSnapshot `json:"message,omitempty"`
	CreatedAt            time.Time       `json:"created_at"`
}

type MessageSnapshot struct {
	Role        string                      `json:"role,omitempty"`
	Content     string                      `json:"content,omitempty"`
	Attachments []session.MessageAttachment `json:"attachments,omitempty"`
	Reasoning   string                      `json:"reasoning,omitempty"`
	ToolCallID  string                      `json:"tool_call_id,omitempty"`
	ToolName    string                      `json:"tool_name,omitempty"`
	ToolArgs    string                      `json:"tool_args,omitempty"`
	Kind        string                      `json:"kind,omitempty"`
}

type ToolDefinition = tools.ToolDefinition

type HostedToolDefinition struct {
	// ReplaySafe permits repeating the entire model request after uncertain dispatch.
	ReplaySafe  bool           `json:"replay_safe,omitempty"`
	Name        string         `json:"name"`
	Type        string         `json:"type"`
	Description string         `json:"description,omitempty"`
	Parameters  map[string]any `json:"parameters,omitempty"`
	Options     map[string]any `json:"options,omitempty"`
}

type ToolsetOptions struct {
	AllowControlTools bool
}

type ToolsetSnapshot struct {
	ID              string                 `json:"id"`
	PromptScopeID   string                 `json:"prompt_scope_id"`
	CreatedByRunID  string                 `json:"created_by_run_id,omitempty"`
	CreatedByTurnID string                 `json:"created_by_turn_id,omitempty"`
	ThreadID        string                 `json:"thread_id,omitempty"`
	Provider        string                 `json:"provider"`
	Model           string                 `json:"model"`
	Epoch           int                    `json:"epoch"`
	Tools           []ToolDefinition       `json:"tools"`
	HostedTools     []HostedToolDefinition `json:"hosted_tools,omitempty"`
	RawSegmentID    string                 `json:"raw_segment_id"`
	Fingerprint     string                 `json:"fingerprint"`
	CreatedAt       time.Time              `json:"created_at"`
}

type ProviderRequestRecord struct {
	MessageRevisionID          string                        `json:"message_revision_id,omitempty"`
	MeasurementPrefix          requestmeasure.Prefix         `json:"measurement_prefix,omitzero"`
	ModelContextEntryID        string                        `json:"model_context_entry_id,omitempty"`
	ID                         string                        `json:"id"`
	PromptScopeID              string                        `json:"prompt_scope_id"`
	RunID                      string                        `json:"run_id"`
	ThreadID                   string                        `json:"thread_id,omitempty"`
	TurnID                     string                        `json:"turn_id,omitempty"`
	Step                       int                           `json:"step"`
	LogicalRequestID           string                        `json:"logical_request_id,omitempty"`
	AttemptID                  string                        `json:"attempt_id,omitempty"`
	AttemptEpoch               int                           `json:"attempt_epoch,omitempty"`
	Attempt                    int                           `json:"attempt,omitempty"`
	OverflowRetried            bool                          `json:"overflow_retried,omitempty"`
	Provider                   string                        `json:"provider"`
	Model                      string                        `json:"model"`
	CacheNamespace             string                        `json:"cache_namespace,omitempty"`
	CacheRetention             Retention                     `json:"cache_retention,omitempty"`
	SegmentIDs                 []string                      `json:"segment_ids"`
	ProviderPayloadHash        string                        `json:"provider_payload_hash"`
	HasEphemeralOverlay        bool                          `json:"has_ephemeral_overlay,omitempty"`
	PrefixRawHash              string                        `json:"prefix_raw_hash"`
	PreviousResponseID         string                        `json:"previous_response_id,omitempty"`
	CompactionGeneration       int                           `json:"compaction_generation,omitempty"`
	CompactionWindowID         string                        `json:"compaction_window_id,omitempty"`
	CompactionEntryID          string                        `json:"compaction_entry_id,omitempty"`
	CanonicalEnvelopeHash      string                        `json:"canonical_envelope_hash,omitempty"`
	CanonicalMessageCount      int                           `json:"canonical_message_count,omitempty"`
	CanonicalPrefixHash        string                        `json:"canonical_prefix_hash,omitempty"`
	CanonicalHistoryPrefixHash string                        `json:"canonical_history_prefix_hash,omitempty"`
	RenderLineageKey           string                        `json:"render_lineage_key,omitempty"`
	ContextProjectionRevision  string                        `json:"context_projection_revision,omitempty"`
	TurnSurface                TurnSurfaceSnapshot           `json:"turn_surface,omitempty"`
	RequestEstimate            contextpolicy.RequestEstimate `json:"request_estimate,omitempty"`
	ProjectedPressure          contextpolicy.ContextPressure `json:"projected_context_pressure,omitempty"`
	RequestShape               RequestShapeHashes            `json:"request_shape,omitempty"`
	CreatedAt                  time.Time                     `json:"created_at"`
}

// TurnSurfaceSnapshot is the immutable execution surface of one provider
// checkpoint. The first checkpoint fixes Turn configuration. Hosts may opt into
// refreshing system text and tools on later checkpoints without rewriting history.
type TurnSurfaceSnapshot struct {
	Provider              string                 `json:"provider"`
	Model                 string                 `json:"model"`
	ReasoningLevel        string                 `json:"reasoning_level,omitempty"`
	ReasoningBudgetTokens int64                  `json:"reasoning_budget_tokens,omitempty"`
	SystemPrompt          string                 `json:"system_prompt,omitempty"`
	Tools                 []ToolDefinition       `json:"tools,omitempty"`
	HostedTools           []HostedToolDefinition `json:"hosted_tools,omitempty"`
	ContextPolicy         contextpolicy.Policy   `json:"context_policy,omitempty"`
	AdapterVersion        string                 `json:"adapter_version"`
	CacheNamespace        string                 `json:"cache_namespace,omitempty"`
	StateCompatibilityKey string                 `json:"state_compatibility_key"`
	Hash                  string                 `json:"hash"`
}

type ProviderResponseRecord struct {
	AttemptEvidence         *AttemptEvidence              `json:"attempt_evidence,omitempty"`
	MeasurementCommitted    bool                          `json:"measurement_committed,omitempty"`
	InputTokensReported     bool                          `json:"input_tokens_reported,omitempty"`
	InputTokenScope         string                        `json:"input_token_scope,omitempty"`
	OutputIncludesReasoning bool                          `json:"output_includes_reasoning,omitempty"`
	Measurement             *requestmeasure.Evidence      `json:"measurement,omitempty"`
	OutputTokensReported    bool                          `json:"output_tokens_reported,omitempty"`
	AttemptID               string                        `json:"attempt_id,omitempty"`
	AttemptEpoch            int                           `json:"attempt_epoch,omitempty"`
	RequestID               string                        `json:"request_id"`
	PromptScopeID           string                        `json:"prompt_scope_id"`
	RunID                   string                        `json:"run_id,omitempty"`
	ThreadID                string                        `json:"thread_id,omitempty"`
	TurnID                  string                        `json:"turn_id,omitempty"`
	ProviderResponseID      string                        `json:"provider_response_id,omitempty"`
	StopReason              string                        `json:"stop_reason,omitempty"`
	InputTokens             int64                         `json:"input_tokens,omitempty"`
	WindowInputTokens       int64                         `json:"window_input_tokens,omitempty"`
	OutputTokens            int64                         `json:"output_tokens,omitempty"`
	ReasoningTokens         int64                         `json:"reasoning_tokens,omitempty"`
	CacheReadTokens         int64                         `json:"cache_read_tokens,omitempty"`
	CacheWriteTokens        int64                         `json:"cache_write_tokens,omitempty"`
	TotalTokens             int64                         `json:"total_tokens,omitempty"`
	UsageSource             string                        `json:"usage_source,omitempty"`
	UsageAvailable          bool                          `json:"usage_available,omitempty"`
	NativePressure          contextpolicy.ContextPressure `json:"native_context_pressure,omitempty"`
	PressureAnchor          PressureAnchorState           `json:"pressure_anchor,omitempty"`
	CreatedAt               time.Time                     `json:"created_at"`
}

type RequestShapeHashes struct {
	SystemPrefixHash    string `json:"system_prefix_hash,omitempty"`
	MessagePayloadHash  string `json:"message_payload_hash,omitempty"`
	LocalToolsetHash    string `json:"local_toolset_hash,omitempty"`
	HostedToolsetHash   string `json:"hosted_toolset_hash,omitempty"`
	ProviderPayloadHash string `json:"provider_payload_hash,omitempty"`
	CacheShapeHash      string `json:"cache_shape_hash,omitempty"`
}

type PressureAnchorState struct {
	MeasurementPrefix          requestmeasure.Prefix            `json:"measurement_prefix,omitzero"`
	CanonicalMessageCount      int                              `json:"canonical_message_count,omitempty"`
	CanonicalHistoryPrefixHash string                           `json:"canonical_history_prefix_hash,omitempty"`
	InputMeasurementQualified  bool                             `json:"input_measurement_qualified,omitempty"`
	PromptScopeID              string                           `json:"prompt_scope_id,omitempty"`
	ThreadID                   string                           `json:"thread_id,omitempty"`
	Provider                   string                           `json:"provider,omitempty"`
	Model                      string                           `json:"model,omitempty"`
	AdapterVersion             string                           `json:"adapter_version,omitempty"`
	RequestID                  string                           `json:"request_id,omitempty"`
	RunID                      string                           `json:"run_id,omitempty"`
	LogicalRequestID           string                           `json:"logical_request_id,omitempty"`
	LastMessageEntryID         string                           `json:"last_message_entry_id,omitempty"`
	LastMessageIndex           int                              `json:"last_message_index,omitempty"`
	CompactionGeneration       int                              `json:"compaction_generation,omitempty"`
	CompactionWindowID         string                           `json:"compaction_window_id,omitempty"`
	Shape                      RequestShapeHashes               `json:"shape,omitempty"`
	WindowInputTokens          int64                            `json:"window_input_tokens,omitempty"`
	PrefixTokens               int64                            `json:"prefix_tokens,omitempty"`
	MessageTokens              int64                            `json:"message_tokens,omitempty"`
	ToolDefinitionTokens       int64                            `json:"tool_definition_tokens,omitempty"`
	ContextWindowTokens        int64                            `json:"context_window_tokens,omitempty"`
	EstimateSource             string                           `json:"estimate_source,omitempty"`
	EstimateMethod             contextpolicy.EstimateMethod     `json:"estimate_method,omitempty"`
	Confidence                 contextpolicy.EstimateConfidence `json:"confidence,omitempty"`
	PressureSource             contextpolicy.PressureSource     `json:"pressure_source,omitempty"`
	CreatedAt                  time.Time                        `json:"created_at,omitempty"`
}

type Store interface {
	AppendSegment(context.Context, Segment) error
	Segments(context.Context, string, string, string) ([]Segment, error)
	AppendToolset(context.Context, ToolsetSnapshot) error
	ActiveToolset(context.Context, string, string, string) (ToolsetSnapshot, bool, error)
	AppendProviderRequest(context.Context, ProviderRequestRecord) error
	ProviderRequests(context.Context, string) ([]ProviderRequestRecord, error)
	AppendProviderResponse(context.Context, ProviderResponseRecord) error
	ProviderResponses(context.Context, string) ([]ProviderResponseRecord, error)
	LatestPressureAnchor(context.Context, string, string, string) (PressureAnchorState, bool, error)
}

// ProviderRequestCheckpointer atomically publishes every prompt fact required
// by one provider dispatch. Production durable stores implement this boundary;
// request construction itself remains side-effect free.
type ProviderRequestCheckpointer interface {
	CheckpointProviderRequest(context.Context, []Segment, []ToolsetSnapshot, ProviderRequestRecord) error
}

// PreparedStore stages prompt segments and toolsets until the provider request
// record is ready. Reads combine durable and staged facts so request validation
// observes the exact candidate without publishing partial cache state.
type PreparedStore struct {
	base     Store
	pending  *pendingPlan
	segments []Segment
	toolsets []ToolsetSnapshot
}

func NewPreparedStore(base Store) *PreparedStore {
	if base == nil {
		base = NewMemoryStore()
	}
	return &PreparedStore{base: base}
}

func (s *PreparedStore) AppendSegment(_ context.Context, segment Segment) error {
	s.segments = append(s.segments, segment)
	return nil
}

func (s *PreparedStore) Segments(ctx context.Context, promptScopeID, providerName, model string) ([]Segment, error) {
	base, err := s.base.Segments(ctx, promptScopeID, providerName, model)
	if err != nil {
		return nil, err
	}
	return append(base, filterSegments(s.segments, promptScopeID, providerName, model)...), nil
}

func (s *PreparedStore) AppendToolset(_ context.Context, snapshot ToolsetSnapshot) error {
	s.toolsets = append(s.toolsets, cloneToolset(snapshot))
	return nil
}

func (s *PreparedStore) ActiveToolset(ctx context.Context, promptScopeID, providerName, model string) (ToolsetSnapshot, bool, error) {
	for index := len(s.toolsets) - 1; index >= 0; index-- {
		item := s.toolsets[index]
		if item.PromptScopeID == promptScopeID && item.Provider == providerName && item.Model == model {
			return cloneToolset(item), true, nil
		}
	}
	return s.base.ActiveToolset(ctx, promptScopeID, providerName, model)
}

func (s *PreparedStore) AppendProviderRequest(ctx context.Context, request ProviderRequestRecord) error {
	if s.pending != nil {
		return errors.New("unmaterialized provider request")
	}
	segments := append([]Segment(nil), s.segments...)
	toolsets := make([]ToolsetSnapshot, len(s.toolsets))
	for index := range s.toolsets {
		toolsets[index] = cloneToolset(s.toolsets[index])
	}
	if checkpointer, ok := s.base.(ProviderRequestCheckpointer); ok {
		return checkpointer.CheckpointProviderRequest(ctx, segments, toolsets, request)
	}
	for _, segment := range segments {
		if err := s.base.AppendSegment(ctx, segment); err != nil {
			return err
		}
	}
	for _, toolset := range toolsets {
		if err := s.base.AppendToolset(ctx, toolset); err != nil {
			return err
		}
	}
	return s.base.AppendProviderRequest(ctx, request)
}

func (s *PreparedStore) ProviderRequests(ctx context.Context, promptScopeID string) ([]ProviderRequestRecord, error) {
	return s.base.ProviderRequests(ctx, promptScopeID)
}

func (s *PreparedStore) AppendProviderResponse(ctx context.Context, response ProviderResponseRecord) error {
	return s.base.AppendProviderResponse(ctx, response)
}

func (s *PreparedStore) ProviderResponses(ctx context.Context, promptScopeID string) ([]ProviderResponseRecord, error) {
	return s.base.ProviderResponses(ctx, promptScopeID)
}

func (s *PreparedStore) LatestPressureAnchor(ctx context.Context, promptScopeID, providerName, model string) (PressureAnchorState, bool, error) {
	return s.base.LatestPressureAnchor(ctx, promptScopeID, providerName, model)
}

func (s *PreparedStore) DeletePromptScopes(ctx context.Context, promptScopeIDs ...string) error {
	requested := make(map[string]struct{}, len(promptScopeIDs))
	for _, promptScopeID := range promptScopeIDs {
		requested[strings.TrimSpace(promptScopeID)] = struct{}{}
	}
	s.segments = slices.DeleteFunc(s.segments, func(segment Segment) bool {
		_, found := requested[segment.PromptScopeID]
		return found
	})
	s.toolsets = slices.DeleteFunc(s.toolsets, func(toolset ToolsetSnapshot) bool {
		_, found := requested[toolset.PromptScopeID]
		return found
	})
	if deleter, ok := s.base.(Deleter); ok {
		return deleter.DeletePromptScopes(ctx, promptScopeIDs...)
	}
	return nil
}

type Deleter interface {
	DeletePromptScopes(context.Context, ...string) error
}

type MemoryStore struct {
	mu              sync.Mutex
	segments        []Segment
	toolsets        []ToolsetSnapshot
	requests        []ProviderRequestRecord
	latestRequests  map[string]int
	responses       []ProviderResponseRecord
	contextRequests map[contextRequestIdentity]int
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{}
}

func (s *MemoryStore) AppendSegment(_ context.Context, seg Segment) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.segments = append(s.segments, seg)
	return nil
}

func (s *MemoryStore) Segments(_ context.Context, promptScopeID, provider, model string) ([]Segment, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return filterSegments(s.segments, promptScopeID, provider, model), nil
}

func (s *MemoryStore) AppendToolset(_ context.Context, snap ToolsetSnapshot) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.toolsets = append(s.toolsets, snap)
	return nil
}

func (s *MemoryStore) ActiveToolset(_ context.Context, promptScopeID, provider, model string) (ToolsetSnapshot, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := len(s.toolsets) - 1; i >= 0; i-- {
		item := s.toolsets[i]
		if item.PromptScopeID == promptScopeID && item.Provider == provider && item.Model == model {
			return cloneToolset(item), true, nil
		}
	}
	return ToolsetSnapshot{}, false, nil
}

func (s *MemoryStore) AppendProviderRequest(_ context.Context, req ProviderRequestRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.appendRequest(req)
	return nil
}

func (s *MemoryStore) CheckpointProviderRequest(_ context.Context, segments []Segment, toolsets []ToolsetSnapshot, request ProviderRequestRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.segments = append(s.segments, segments...)
	for _, toolset := range toolsets {
		s.toolsets = append(s.toolsets, cloneToolset(toolset))
	}
	s.appendRequest(request)
	return nil
}

func (s *MemoryStore) ProviderRequests(_ context.Context, promptScopeID string) ([]ProviderRequestRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []ProviderRequestRecord
	for _, req := range s.requests {
		if req.PromptScopeID == promptScopeID {
			out = append(out, cloneProviderRequestRecord(req))
		}
	}
	return out, nil
}

func (s *MemoryStore) AppendProviderResponse(_ context.Context, resp ProviderResponseRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.responses = append(s.responses, cloneProviderResponseRecord(resp))
	return nil
}

func (s *MemoryStore) ProviderResponses(_ context.Context, promptScopeID string) ([]ProviderResponseRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []ProviderResponseRecord
	for _, resp := range s.responses {
		if resp.PromptScopeID == promptScopeID {
			out = append(out, cloneProviderResponseRecord(resp))
		}
	}
	return out, nil
}

func (s *MemoryStore) LatestPressureAnchor(_ context.Context, promptScopeID, providerName, model string) (PressureAnchorState, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := len(s.responses) - 1; i >= 0; i-- {
		anchor := s.responses[i].PressureAnchor
		if pressureAnchorMatches(anchor, promptScopeID, providerName, model) {
			return anchor, true, nil
		}
	}
	return PressureAnchorState{}, false, nil
}

func (s *MemoryStore) DeletePromptScopes(_ context.Context, promptScopeIDs ...string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	remove := map[string]struct{}{}
	for _, promptScopeID := range promptScopeIDs {
		if promptScopeID = strings.TrimSpace(promptScopeID); promptScopeID != "" {
			remove[promptScopeID] = struct{}{}
		}
	}
	if len(remove) == 0 {
		return nil
	}
	s.segments = slices.DeleteFunc(s.segments, func(seg Segment) bool {
		_, ok := remove[seg.PromptScopeID]
		return ok
	})
	s.toolsets = slices.DeleteFunc(s.toolsets, func(snap ToolsetSnapshot) bool {
		_, ok := remove[snap.PromptScopeID]
		return ok
	})
	s.requests = slices.DeleteFunc(s.requests, func(req ProviderRequestRecord) bool {
		_, ok := remove[req.PromptScopeID]
		return ok
	})
	clear(s.latestRequests)
	clear(s.contextRequests)
	for index, request := range s.requests {
		s.latestRequests[request.PromptScopeID] = index
		s.contextRequests[contextRequestIdentity{request.PromptScopeID, request.ThreadID, request.ModelContextEntryID}] = index
	}
	s.responses = slices.DeleteFunc(s.responses, func(resp ProviderResponseRecord) bool {
		_, ok := remove[resp.PromptScopeID]
		return ok
	})
	return nil
}

type FileStore struct {
	root string
	mu   sync.Mutex
}

func NewFileStore(root string) *FileStore {
	return &FileStore{root: root}
}

func (s *FileStore) AppendSegment(ctx context.Context, seg Segment) error {
	return s.append(ctx, seg.PromptScopeID, "raw_segments.jsonl", seg)
}

func (s *FileStore) Segments(ctx context.Context, promptScopeID, provider, model string) ([]Segment, error) {
	var all []Segment
	if err := s.read(ctx, promptScopeID, "raw_segments.jsonl", &all); err != nil {
		return nil, err
	}
	return filterSegments(all, promptScopeID, provider, model), nil
}

func (s *FileStore) AppendToolset(ctx context.Context, snap ToolsetSnapshot) error {
	return s.append(ctx, snap.PromptScopeID, "toolsets.jsonl", snap)
}

func (s *FileStore) ActiveToolset(ctx context.Context, promptScopeID, provider, model string) (ToolsetSnapshot, bool, error) {
	var all []ToolsetSnapshot
	if err := s.read(ctx, promptScopeID, "toolsets.jsonl", &all); err != nil {
		return ToolsetSnapshot{}, false, err
	}
	for i := len(all) - 1; i >= 0; i-- {
		item := all[i]
		if item.PromptScopeID == promptScopeID && item.Provider == provider && item.Model == model {
			return cloneToolset(item), true, nil
		}
	}
	return ToolsetSnapshot{}, false, nil
}

func (s *FileStore) AppendProviderRequest(ctx context.Context, req ProviderRequestRecord) error {
	return s.append(ctx, req.PromptScopeID, "requests.jsonl", req)
}

func (s *FileStore) ProviderRequests(ctx context.Context, promptScopeID string) ([]ProviderRequestRecord, error) {
	var all []ProviderRequestRecord
	if err := s.read(ctx, promptScopeID, "requests.jsonl", &all); err != nil {
		return nil, err
	}
	return all, nil
}

func (s *FileStore) AppendProviderResponse(ctx context.Context, resp ProviderResponseRecord) error {
	if strings.TrimSpace(resp.PromptScopeID) == "" {
		return errors.New("cache response must include prompt scope id")
	}
	return s.append(ctx, resp.PromptScopeID, "responses.jsonl", resp)
}

func (s *FileStore) ProviderResponses(ctx context.Context, promptScopeID string) ([]ProviderResponseRecord, error) {
	var all []ProviderResponseRecord
	if err := s.read(ctx, promptScopeID, "responses.jsonl", &all); err != nil {
		return nil, err
	}
	return all, nil
}

func (s *FileStore) LatestPressureAnchor(ctx context.Context, promptScopeID, providerName, model string) (PressureAnchorState, bool, error) {
	if err := ctx.Err(); err != nil {
		return PressureAnchorState{}, false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	entries, err := os.ReadDir(s.root)
	if errors.Is(err, os.ErrNotExist) {
		return PressureAnchorState{}, false, nil
	}
	if err != nil {
		return PressureAnchorState{}, false, err
	}
	var latest PressureAnchorState
	var found bool
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		data, err := os.ReadFile(filepath.Join(s.root, entry.Name(), "responses.jsonl"))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return PressureAnchorState{}, false, err
		}
		for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
			if strings.TrimSpace(line) == "" {
				continue
			}
			var resp ProviderResponseRecord
			if err := json.Unmarshal([]byte(line), &resp); err != nil {
				return PressureAnchorState{}, false, err
			}
			anchor := resp.PressureAnchor
			if !pressureAnchorMatches(anchor, promptScopeID, providerName, model) {
				continue
			}
			if !found || latest.CreatedAt.IsZero() || anchor.CreatedAt.After(latest.CreatedAt) {
				latest = anchor
				found = true
			}
		}
	}
	return latest, found, nil
}

func (s *FileStore) DeletePromptScopes(ctx context.Context, promptScopeIDs ...string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, promptScopeID := range promptScopeIDs {
		promptScopeID = strings.TrimSpace(promptScopeID)
		if promptScopeID == "" {
			continue
		}
		if err := os.RemoveAll(filepath.Join(s.root, safePath(promptScopeID))); err != nil {
			return err
		}
	}
	return nil
}

func (s *FileStore) append(ctx context.Context, promptScopeID, name string, value any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	dir := filepath.Join(s.root, safePath(promptScopeID))
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	f, err := os.OpenFile(filepath.Join(dir, name), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	if _, err := f.Write(append(data, '\n')); err != nil {
		return err
	}
	return f.Sync()
}

func (s *FileStore) read(ctx context.Context, promptScopeID, name string, target any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	path := filepath.Join(s.root, safePath(promptScopeID), name)
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	switch out := target.(type) {
	case *[]Segment:
		for _, line := range lines {
			if strings.TrimSpace(line) == "" {
				continue
			}
			var item Segment
			if err := json.Unmarshal([]byte(line), &item); err != nil {
				return err
			}
			*out = append(*out, item)
		}
	case *[]ToolsetSnapshot:
		for _, line := range lines {
			if strings.TrimSpace(line) == "" {
				continue
			}
			var item ToolsetSnapshot
			if err := json.Unmarshal([]byte(line), &item); err != nil {
				return err
			}
			*out = append(*out, item)
		}
	case *[]ProviderRequestRecord:
		for _, line := range lines {
			if strings.TrimSpace(line) == "" {
				continue
			}
			var item ProviderRequestRecord
			if err := json.Unmarshal([]byte(line), &item); err != nil {
				return err
			}
			*out = append(*out, item)
		}
	case *[]ProviderResponseRecord:
		for _, line := range lines {
			if strings.TrimSpace(line) == "" {
				continue
			}
			var item ProviderResponseRecord
			if err := json.Unmarshal([]byte(line), &item); err != nil {
				return err
			}
			*out = append(*out, item)
		}
	default:
		return fmt.Errorf("unsupported cache target %T", target)
	}
	return nil
}

type BuildInput struct {
	PromptScopeID  string
	RunID          string
	ThreadID       string
	TurnID         string
	Provider       string
	Model          string
	AdapterVersion string
	CacheNamespace string
	SystemPrompt   string
	History        []session.Message
	Toolset        ToolsetSnapshot
	HostedTools    []HostedToolDefinition
	Renderer       Renderer
	Now            time.Time
}

type Renderer interface {
	MessageRaw(SegmentKind, session.Message) (string, string, error)
	ToolRaw(ToolDefinition) (string, string, error)
}

// A gateway consumes only the detached message projection. Bind the entire
// ordered prefix before measuring it, but stage the large cache records only
// for sendable requests. Reproject the canonical source with the same clock
// and store snapshot and verify it against the measured plan. Renderers with
// adapter-specific state stay single pass.
type pendingPlan struct {
	input    BuildInput
	existing []Segment
	sources  [sha256.Size]byte
}

// Provenance is not present in rendered bytes. Bind it independently so a
// different branch cannot inherit a measured plan with identical content.
func gatewaySources(messages []session.Message) [sha256.Size]byte {
	h := sha256.New()
	encoder := json.NewEncoder(h)
	for _, m := range messages {
		_ = encoder.Encode([4]string{m.EntryID, m.ParentEntryID, m.CompactionID, m.CompactionWindowID})
		_ = encoder.Encode(m.CompactionGeneration)
	}
	var digest [sha256.Size]byte
	h.Sum(digest[:0])
	return digest
}

// PreviewGatewayPlan omits the large message slice when staging. After
// validating lineage, the owner can recycle that projection for TakeGatewayMessages.
func (s *PreparedStore) PreviewGatewayPlan(ctx context.Context, input BuildInput) (RawPlan, []session.Message, error) {
	if input.Renderer != nil || len(input.History) < 4096 {
		return BuildPlan(ctx, s, input)
	}
	if s.pending != nil {
		return RawPlan{}, nil, errors.New("provider request already staged")
	}
	return buildPlan(ctx, s, input, s)
}

func (s *PreparedStore) Materialize(ctx context.Context, plan *RawPlan, history []session.Message) ([]session.Message, error) {
	p := s.pending
	if p == nil {
		return nil, nil
	}
	input := p.input
	input.History, _, _ = session.ProjectProviderHistory(history, "")
	if gatewaySources(input.History) != p.sources {
		return nil, errors.New("gateway sources changed after measurement")
	}
	full, _, err := renderPlan(ctx, s, input, p.existing, false, false)
	if err != nil {
		return nil, err
	}
	if full.PrefixHash != plan.PrefixHash || !slices.Equal(full.SegmentIDs, plan.SegmentIDs) || !slices.Equal(full.SegmentStates, plan.SegmentStates) {
		return nil, errors.New("gateway plan changed after measurement")
	}
	plan.Segments = full.Segments
	messages := s.TakeGatewayMessages(input.History)
	s.pending = nil
	return messages, nil
}

func BuildPlan(ctx context.Context, store Store, input BuildInput) (RawPlan, []session.Message, error) {
	return buildPlan(ctx, store, input, nil)
}

func buildPlan(ctx context.Context, store Store, input BuildInput, preview *PreparedStore) (RawPlan, []session.Message, error) {
	if store == nil {
		store = NewMemoryStore()
	}
	if input.AdapterVersion == "" {
		input.AdapterVersion = Version
	}
	if err := (PromptScopeRef{
		PromptScopeID: input.PromptScopeID,
		RunID:         input.RunID,
		ThreadID:      input.ThreadID,
		TurnID:        input.TurnID,
	}).validate(); err != nil {
		return RawPlan{}, nil, err
	}
	if input.Now.IsZero() {
		input.Now = time.Now()
	}
	existing, err := store.Segments(ctx, input.PromptScopeID, input.Provider, input.Model)
	if err != nil {
		return RawPlan{}, nil, err
	}
	if preview != nil {
		preview.pending = &pendingPlan{input: input, existing: existing, sources: gatewaySources(input.History)}
		preview.pending.input.History = nil
	}
	return renderPlan(ctx, store, input, existing, preview != nil, preview == nil)
}

func renderPlan(ctx context.Context, store Store, input BuildInput, existing []Segment, preview, project bool) (RawPlan, []session.Message, error) {
	byFingerprint := map[string]Segment{}
	for _, seg := range existing {
		if _, ok := byFingerprint[seg.Fingerprint]; !ok {
			byFingerprint[seg.Fingerprint] = seg
		}
	}
	var plan RawPlan
	plan.Version = Version
	plan.ToolsetID = input.Toolset.ID
	plan.ToolsetEpoch = input.Toolset.Epoch
	plan.HostedToolsetHash = StableHash(mustCanonical(input.HostedTools))
	plan.CacheNamespace = input.CacheNamespace
	plan.ContextProjectionRevision = ContextProjectionRevision
	plan.RenderLineageKey = renderLineageKey(input.Provider, input.Model, input.AdapterVersion, input.CacheNamespace)
	plan.CompactionGeneration, plan.CompactionWindowID, plan.CompactionEntryID = activeCompactionWindow(input.History)
	var requestMessages []session.Message
	// Each message contributes one segment. Reserve their storage together so
	// growing slices do not retain successive copies during a single build.
	if n := len(input.History); n >= 1024 {
		total := n + len(input.Toolset.Tools) + 2
		if project {
			requestMessages = make([]session.Message, 0, n+1)
		}
		if !preview {
			plan.Segments = make([]Segment, 0, total)
		}
		plan.SegmentIDs = make([]string, 0, total)
		plan.SegmentStates = make([]string, 0, total)
		if prepared, ok := store.(*PreparedStore); ok && !preview && len(existing) < total {
			prepared.segments = slices.Grow(prepared.segments, total)
		}
	}
	sequence := nextSequence(existing)
	prefix := sha256.New()
	add := func(seg Segment, created bool) error {
		plan.SegmentIDs = append(plan.SegmentIDs, seg.ID)
		prefix.Write([]byte(seg.Raw))
		prefix.Write([]byte{0})
		if !preview {
			plan.Segments = append(plan.Segments, seg)
		}
		if created {
			plan.NewSegments++
			plan.SegmentStates = append(plan.SegmentStates, "new")
			if preview {
				return nil
			}
			return store.AppendSegment(ctx, seg)
		}
		plan.ReusedSegments++
		plan.SegmentStates = append(plan.SegmentStates, "reused")
		return nil
	}
	if input.Renderer != nil {
		for _, tool := range input.Toolset.Tools {
			raw, fragmentType, err := input.Renderer.ToolRaw(tool)
			if err != nil {
				return RawPlan{}, nil, err
			}
			if raw == "" {
				continue
			}
			seg := newRenderedToolSegment(input, input.Toolset, tool, raw, fragmentType, sequence)
			if existing, ok := byFingerprint[seg.Fingerprint]; ok {
				existing = segmentForCurrentRef(existing, seg)
				if err := add(existing, false); err != nil {
					return RawPlan{}, nil, err
				}
				continue
			}
			sequence++
			if err := add(seg, true); err != nil {
				return RawPlan{}, nil, err
			}
		}
	} else if input.Toolset.RawSegmentID != "" {
		if toolsetSeg, ok := findSegmentByID(existing, input.Toolset.RawSegmentID); ok {
			if err := add(toolsetSeg, false); err != nil {
				return RawPlan{}, nil, err
			}
		}
	}
	if input.SystemPrompt != "" {
		seg, err := newMessageSegment(input, SegmentSystem, session.Message{Role: session.System, Content: input.SystemPrompt}, sequence)
		if err != nil {
			return RawPlan{}, nil, err
		}
		if existing, ok := byFingerprint[seg.Fingerprint]; ok {
			existing = segmentForCurrentRef(existing, seg)
			if err := add(existing, false); err != nil {
				return RawPlan{}, nil, err
			}
			if project {
				requestMessages = append(requestMessages, existing.Message.toSession())
			}
		} else {
			sequence++
			if err := add(seg, true); err != nil {
				return RawPlan{}, nil, err
			}
			if project {
				requestMessages = append(requestMessages, seg.Message.toSession())
			}
		}
	}
	for _, msg := range input.History {
		seg, err := newMessageSegment(input, kindForMessage(msg), msg, sequence)
		if err != nil {
			return RawPlan{}, nil, err
		}
		// Canonical projection owns transient provenance. Cached wire snapshots
		// deliberately omit it and must not reconstruct the active model input.
		if project {
			requestMessages = append(requestMessages, projectMessage(seg.Message, msg))
		}
		if existing, ok := byFingerprint[seg.Fingerprint]; ok {
			existing = segmentForCurrentRef(existing, seg)
			if err := add(existing, false); err != nil {
				return RawPlan{}, nil, err
			}
			continue
		}
		sequence++
		if err := add(seg, true); err != nil {
			return RawPlan{}, nil, err
		}
	}
	plan.PrefixHash = hex.EncodeToString(prefix.Sum(nil))
	plan.PayloadHash = HashStrings(plan.PrefixHash, plan.HostedToolsetHash)
	return plan, requestMessages, nil
}

// ValidateCanonicalLineage binds a rendered request to the append-only,
// provider-neutral context prefix for one compaction generation.
func ValidateCanonicalLineage(ctx context.Context, store Store, promptScopeID string, plan *RawPlan, systemPrompt string, tools []ToolDefinition, hosted []HostedToolDefinition, fixedConfig any, history, source []session.Message) error {
	if plan == nil {
		return errors.New("raw plan is required")
	}
	envelopeHash := StableHash(mustCanonical(map[string]any{
		"system_prompt": systemPrompt,
		"tools":         tools,
		"hosted_tools":  hosted,
		"fixed_config":  fixedConfig,
	}))
	messageHashes := make([]string, 0, len(history))
	for _, message := range history {
		messageHashes = append(messageHashes, canonicalMessageHash(message))
	}
	plan.CanonicalEnvelopeHash = envelopeHash
	plan.RenderLineageKey = HashStrings(plan.RenderLineageKey, envelopeHash)
	plan.CanonicalMessageCount = len(messageHashes)
	plan.CanonicalPrefixHash = canonicalPrefixHash(envelopeHash, messageHashes)
	plan.CanonicalHistoryPrefixHash = HashStrings(messageHashes...)
	if strings.TrimSpace(plan.ContextProjectionRevision) == "" {
		plan.ContextProjectionRevision = ContextProjectionRevision
	}
	if strings.TrimSpace(plan.RenderLineageKey) == "" {
		return errors.New("render lineage key is required")
	}
	if store == nil {
		return nil
	}
	previous, found, err := LatestProviderRequest(ctx, store, promptScopeID)
	if err != nil {
		return err
	}
	if !found {
		return nil
	}
	if previous.MessageRevisionID != plan.MessageRevisionID {
		if plan.MessageRevisionID == "" {
			return fmt.Errorf("%w: missing canonical message revision", ErrContextPrefixDrift)
		}
		plan.CanonicalLineageReset = true
		return nil
	}
	if plan.RetrySourceEntryID != "" && plan.RetryRunID != "" && previous.RunID != plan.RetryRunID {
		// Managed facts and completed host work may be admitted after the retry
		// checkpoint. These canonical context messages extend its source; they
		// do not replace it or authorize replay of the original tool effect.
		boundary := len(history) - 1
		for boundary >= 0 && history[boundary].EntryID != plan.RetrySourceEntryID && retryContextExtension(history[boundary], plan.RetryRunID) {
			boundary--
		}
		if boundary < 0 || history[boundary].EntryID != plan.RetrySourceEntryID {
			return fmt.Errorf("%w: retry history does not end at its canonical source", ErrContextPrefixDrift)
		}
		plan.CanonicalLineageReset = true
		return nil
	}
	if previous.CompactionGeneration > plan.CompactionGeneration {
		return fmt.Errorf("%w: compaction generation moved backwards", ErrContextPrefixDrift)
	}
	if previous.CompactionGeneration < plan.CompactionGeneration {
		if plan.CompactionGeneration != previous.CompactionGeneration+1 || strings.TrimSpace(plan.CompactionWindowID) == "" || strings.TrimSpace(plan.CompactionEntryID) == "" {
			return fmt.Errorf("%w: context generation changed without one committed compaction", ErrContextPrefixDrift)
		}
		plan.CanonicalLineageReset = true
		return nil
	}
	if previous.ContextProjectionRevision != plan.ContextProjectionRevision {
		if (previous.ContextProjectionRevision == contextProjectionV14 || previous.ContextProjectionRevision == contextProjectionV13) && plan.ContextProjectionRevision == ContextProjectionRevision {
			plan.CanonicalLineageReset = !MatchesCanonicalHistoryPrefix(previous, history)
			return nil
		}
		if (previous.ContextProjectionRevision == contextProjectionV12 || previous.ContextProjectionRevision == contextProjectionV15) && plan.ContextProjectionRevision == ContextProjectionRevision {
			// Two released writers called their projection v12. Trust only a full
			// prefix match, never a version number or a tool name alone.
			n := previous.CanonicalMessageCount
			if previous.CanonicalHistoryPrefixHash == "" {
				return ErrContextLineageMigrationNeeded
			}
			if n < 0 || n > len(messageHashes) {
				return fmt.Errorf("%w: canonical history was shortened", ErrContextPrefixDrift)
			}
			if HashStrings(messageHashes[:n]...) == previous.CanonicalHistoryPrefixHash {
				return nil
			}
			priorProjection := session.ProjectPreRangeHistory
			if previous.ContextProjectionRevision == contextProjectionV15 {
				priorProjection = session.ProjectPreObjectHistory
			}
			if source != nil && MatchesCanonicalHistoryPrefix(previous, priorProjection(source)) {
				plan.CanonicalLineageReset = true
				return nil
			}
			return fmt.Errorf("%w: canonical history prefix changed", ErrContextPrefixDrift)
		}
		if (previous.ContextProjectionRevision == contextProjectionV2 || previous.ContextProjectionRevision == contextProjectionV3 || previous.ContextProjectionRevision == contextProjectionV4 || previous.ContextProjectionRevision == contextProjectionV5 || previous.ContextProjectionRevision == contextProjectionV6 || previous.ContextProjectionRevision == contextProjectionV7 || previous.ContextProjectionRevision == contextProjectionV8 || previous.ContextProjectionRevision == contextProjectionV9 || previous.ContextProjectionRevision == contextProjectionV10 || previous.ContextProjectionRevision == contextProjectionV11) && plan.ContextProjectionRevision == ContextProjectionRevision {
			// A projection version changes the render boundary, but native history
			// remains valid when its complete canonical request prefix is identical.
			// v11 -> v12 adds only terminal interruption messages. A changed prefix
			// still resets state; unchanged threads must retain opaque provider facts.
			plan.CanonicalLineageReset = previous.ContextProjectionRevision != contextProjectionV11 || !MatchesCanonicalHistoryPrefix(previous, history)
			return nil
		}
		if strings.TrimSpace(previous.ContextProjectionRevision) == "" {
			return ErrContextLineageMigrationNeeded
		}
		return fmt.Errorf("%w: unsupported context projection revision change %q -> %q", ErrContextPrefixDrift, previous.ContextProjectionRevision, plan.ContextProjectionRevision)
	}
	if previous.CanonicalHistoryPrefixHash == "" {
		return ErrContextLineageMigrationNeeded
	}
	if previous.CanonicalMessageCount < 0 || previous.CanonicalMessageCount > len(messageHashes) {
		return fmt.Errorf("%w: canonical history was shortened", ErrContextPrefixDrift)
	}
	if HashStrings(messageHashes[:previous.CanonicalMessageCount]...) != previous.CanonicalHistoryPrefixHash {
		return fmt.Errorf("%w: canonical history prefix changed", ErrContextPrefixDrift)
	}
	previousRender, found, err := latestRenderRequest(ctx, store, promptScopeID, previous, plan.CompactionGeneration, plan.RenderLineageKey)
	if err != nil {
		return err
	}
	if !found {
		return nil
	}
	if previousRender.CanonicalEnvelopeHash == "" {
		return ErrContextLineageMigrationNeeded
	}
	if previousRender.CanonicalEnvelopeHash != envelopeHash {
		return fmt.Errorf("%w: render lineage key reused with a different execution surface", ErrContextPrefixDrift)
	}
	if len(previousRender.SegmentIDs) > len(plan.SegmentIDs) || !slices.Equal(previousRender.SegmentIDs, plan.SegmentIDs[:len(previousRender.SegmentIDs)]) {
		return ErrContextRenderLineageChanged
	}
	return nil
}

// ResolveTurnSurface fixes configuration from the first checkpoint of a Turn.
// Explicit refresh updates only system text and tools for the next checkpoint.
// Callers persist the returned snapshot atomically before provider dispatch.
func ResolveTurnSurface(ctx context.Context, store Store, promptScopeID, turnID string, current TurnSurfaceSnapshot, refreshTools bool) (TurnSurfaceSnapshot, bool, error) {
	normalized, err := normalizeTurnSurface(current)
	if err != nil {
		return TurnSurfaceSnapshot{}, false, err
	}
	frozen, found, err := InitialTurnSurface(ctx, store, promptScopeID, turnID)
	if err != nil {
		return TurnSurfaceSnapshot{}, false, err
	}
	if !found {
		return normalized, false, nil
	}
	if refreshTools {
		frozen.SystemPrompt, frozen.Tools, frozen.HostedTools = normalized.SystemPrompt, normalized.Tools, normalized.HostedTools
		frozen.Hash = ""
		frozen, err = normalizeTurnSurface(frozen)
	}
	return frozen, true, err
}

// SampleSurface validates the last actual dispatch, including any tool refresh
// since the initial checkpoint. Only its detached configuration is reusable.
func SampleSurface(ctx context.Context, store Store, ref PromptScopeRef, provider, model, compatibilityKey string, history []session.Message) (TurnSurfaceSnapshot, bool, error) {
	previous, found, err := LatestProviderRequest(ctx, store, ref.PromptScopeID)
	if err != nil || !found {
		return TurnSurfaceSnapshot{}, false, err
	}
	s := previous.TurnSurface
	if previous.PromptScopeID != ref.PromptScopeID || previous.ThreadID != ref.ThreadID || previous.TurnID != ref.TurnID || previous.RunID != ref.RunID ||
		previous.Provider != provider || previous.Model != model || previous.HasEphemeralOverlay || previous.CacheRetention == RetentionNone ||
		previous.ContextProjectionRevision != ContextProjectionRevision || s.Hash == "" || s.AdapterVersion != Version || s.StateCompatibilityKey != compatibilityKey ||
		s.CacheNamespace == "" || previous.CacheNamespace != s.CacheNamespace || s.Provider != provider || s.Model != model || !MatchesCanonicalHistoryPrefix(previous, history) {
		return TurnSurfaceSnapshot{}, false, nil
	}
	snapshot, err := normalizeTurnSurface(s)
	return snapshot, err == nil, err
}

// InitialTurnSurface returns a detached first checkpoint without constructing
// substitute configuration when the Turn has not dispatched a provider request.
func InitialTurnSurface(ctx context.Context, store Store, promptScopeID, turnID string) (TurnSurfaceSnapshot, bool, error) {
	if store == nil || strings.TrimSpace(turnID) == "" {
		return TurnSurfaceSnapshot{}, false, nil
	}
	facts, err := readTurnRequestFacts(ctx, store, promptScopeID, turnID)
	if err != nil || !facts.SurfaceFound {
		return TurnSurfaceSnapshot{}, false, err
	}
	if strings.TrimSpace(facts.Surface.Hash) == "" {
		return TurnSurfaceSnapshot{}, false, errors.New("turn provider checkpoint is missing its execution surface")
	}
	frozen, err := normalizeTurnSurface(facts.Surface)
	return frozen, err == nil, err
}

func normalizeTurnSurface(surface TurnSurfaceSnapshot) (TurnSurfaceSnapshot, error) {
	surface.Provider = strings.TrimSpace(surface.Provider)
	surface.Model = strings.TrimSpace(surface.Model)
	surface.ReasoningLevel = strings.TrimSpace(surface.ReasoningLevel)
	surface.AdapterVersion = strings.TrimSpace(surface.AdapterVersion)
	surface.CacheNamespace = strings.TrimSpace(surface.CacheNamespace)
	surface.StateCompatibilityKey = strings.TrimSpace(surface.StateCompatibilityKey)
	if surface.AdapterVersion == "" || surface.StateCompatibilityKey == "" {
		return TurnSurfaceSnapshot{}, errors.New("turn execution surface requires adapter version and state compatibility key")
	}
	if surface.ReasoningBudgetTokens < 0 {
		return TurnSurfaceSnapshot{}, errors.New("turn execution surface reasoning budget cannot be negative")
	}
	cloned := cloneToolset(ToolsetSnapshot{Tools: surface.Tools, HostedTools: surface.HostedTools})
	surface.Tools = cloned.Tools
	surface.HostedTools = cloned.HostedTools
	hash := StableHash(mustCanonical(map[string]any{
		"provider": surface.Provider, "model": surface.Model,
		"reasoning_level": surface.ReasoningLevel, "reasoning_budget_tokens": surface.ReasoningBudgetTokens,
		"system_prompt": surface.SystemPrompt, "tools": surface.Tools, "hosted_tools": surface.HostedTools,
		"context_policy":  surface.ContextPolicy,
		"adapter_version": surface.AdapterVersion, "cache_namespace": surface.CacheNamespace,
		"state_compatibility_key": surface.StateCompatibilityKey,
	}))
	if surface.Hash != "" && surface.Hash != hash {
		return TurnSurfaceSnapshot{}, ErrTurnSurfaceDrift
	}
	surface.Hash = hash
	return surface, nil
}

func ValidateTurnModel(ctx context.Context, store Store, promptScopeID, turnID, providerName, model string) error {
	if store == nil || strings.TrimSpace(turnID) == "" {
		return nil
	}
	facts, err := readTurnRequestFacts(ctx, store, promptScopeID, turnID)
	if err != nil {
		return err
	}
	if facts.ModelFound && (facts.ModelDrift || facts.Provider != providerName || facts.Model != model) {
		return ErrTurnModelDrift
	}
	return nil
}

// ProviderSurfaceChanges separates native-history compatibility from exact
// rendered-envelope reuse. Both derive from the same last request boundary.
func ProviderSurfaceChanges(ctx context.Context, store Store, promptScopeID, renderLineageKey string, surface TurnSurfaceSnapshot) (changed, identityChanged bool, err error) {
	if store == nil {
		return false, false, nil
	}
	previous, found, err := LatestProviderRequest(ctx, store, promptScopeID)
	if err != nil {
		return false, false, err
	}
	if !found {
		return false, false, nil
	}
	return previous.RenderLineageKey != renderLineageKey,
		previous.Provider != surface.Provider || previous.Model != surface.Model || previous.TurnSurface.StateCompatibilityKey != surface.StateCompatibilityKey, nil
}

func cloneProviderRequestRecord(record ProviderRequestRecord) ProviderRequestRecord {
	record.RequestEstimate.Characters = record.RequestEstimate.Characters.Clone()
	if record.RequestEstimate.Breakdown.Details != nil {
		d := *record.RequestEstimate.Breakdown.Details
		d.Items = append([]contextpolicy.ContextTokenDetail(nil), d.Items...)
		record.RequestEstimate.Breakdown.Details = &d
	}
	record.SegmentIDs = append([]string(nil), record.SegmentIDs...)
	record.TurnSurface = cloneTurnSurface(record.TurnSurface)
	return record
}

func cloneTurnSurface(surface TurnSurfaceSnapshot) TurnSurfaceSnapshot {
	cloned := cloneToolset(ToolsetSnapshot{Tools: surface.Tools, HostedTools: surface.HostedTools})
	surface.Tools = cloned.Tools
	surface.HostedTools = cloned.HostedTools
	return surface
}

// MatchesCanonicalHistoryPrefix checks the provider-neutral content of an
// earlier request. Entry IDs deliberately do not participate in this identity.
func MatchesCanonicalHistoryPrefix(previous ProviderRequestRecord, history []session.Message) bool {
	if previous.CanonicalHistoryPrefixHash == "" || previous.CanonicalMessageCount < 0 || previous.CanonicalMessageCount > len(history) {
		return false
	}
	hashes := make([]string, previous.CanonicalMessageCount)
	for i := range hashes {
		hashes[i] = canonicalMessageHash(history[i])
	}
	return HashStrings(hashes...) == previous.CanonicalHistoryPrefixHash
}

func ExtendsCanonicalHistory(previous, next []session.Message) bool {
	if len(next) <= len(previous) || len(previous) == 0 {
		return false
	}
	for index := range previous {
		if canonicalMessageHash(previous[index]) != canonicalMessageHash(next[index]) {
			return false
		}
	}
	return true
}

func retryContextExtension(message session.Message, runID string) bool {
	switch message.Kind {
	case session.MessageKindModelContext, session.MessageKindGoalContext:
		return true
	case session.MessageKindHostWork:
		return message.EntryID != ""
	case session.MessageKindNormal:
		return message.Role == session.User && message.EntryID != "" && message.AppliedSteeringRunID == runID
	default:
		return false
	}
}

// Keep the published lexicographic map order in both canonical encodings.
// A typed layout avoids building and sorting a map per historical item.
func canonicalMessageHash(message session.Message) string {
	return StableHash(mustCanonical(struct {
		Attachments          []session.MessageAttachment `json:"attachments"`
		CompactionGeneration int                         `json:"compaction_generation"`
		CompactionID         string                      `json:"compaction_id"`
		CompactionWindowID   string                      `json:"compaction_window_id"`
		Content              string                      `json:"content"`
		Kind                 session.MessageKind         `json:"kind"`
		Reasoning            string                      `json:"reasoning"`
		References           []session.MessageReference  `json:"references"`
		Role                 session.Role                `json:"role"`
		ToolArgs             string                      `json:"tool_args"`
		ToolCallID           string                      `json:"tool_call_id"`
		ToolName             string                      `json:"tool_name"`
		ToolResult           *session.ToolResultView     `json:"tool_result"`
	}{
		Attachments:          message.Attachments,
		CompactionGeneration: message.CompactionGeneration,
		CompactionID:         message.CompactionID,
		CompactionWindowID:   message.CompactionWindowID,
		Content:              message.Content,
		Kind:                 message.Kind,
		Reasoning:            message.Reasoning,
		References:           message.References,
		Role:                 message.Role,
		ToolArgs:             message.ToolArgs,
		ToolCallID:           message.ToolCallID,
		ToolName:             message.ToolName,
		ToolResult:           message.ToolResult,
	}))
}

func canonicalPrefixHash(envelopeHash string, messageHashes []string) string {
	parts := make([]string, 0, len(messageHashes)+1)
	parts = append(parts, envelopeHash)
	parts = append(parts, messageHashes...)
	return HashStrings(parts...)
}

func renderLineageKey(providerName, model, adapterVersion, cacheNamespace string) string {
	return HashStrings(providerName, model, adapterVersion, cacheNamespace, ContextProjectionRevision, toolrender.Revision)
}

func segmentForCurrentRef(existing, current Segment) Segment {
	existing.EntryID = current.EntryID
	existing.ParentEntryID = current.ParentEntryID
	existing.CompactionGeneration = current.CompactionGeneration
	existing.CompactionWindowID = current.CompactionWindowID
	existing.CompactionEntryID = current.CompactionEntryID
	return existing
}

func EnsureToolset(ctx context.Context, store Store, promptScopeID, runID, threadID, turnID, provider, model string, defs []ToolDefinition, hosted []HostedToolDefinition, now time.Time) (ToolsetSnapshot, bool, error) {
	return EnsureToolsetWithOptions(ctx, store, promptScopeID, runID, threadID, turnID, provider, model, defs, hosted, now, ToolsetOptions{})
}

func EnsureToolsetWithOptions(ctx context.Context, store Store, promptScopeID, runID, threadID, turnID, provider, model string, defs []ToolDefinition, hosted []HostedToolDefinition, now time.Time, options ToolsetOptions) (ToolsetSnapshot, bool, error) {
	if store == nil {
		store = NewMemoryStore()
	}
	ref := PromptScopeRef{PromptScopeID: promptScopeID, RunID: runID, ThreadID: threadID, TurnID: turnID}
	if err := ref.validate(); err != nil {
		return ToolsetSnapshot{}, false, err
	}
	var err error
	defs, hosted, err = NormalizeToolsetChecked(defs, hosted, options)
	if err != nil {
		return ToolsetSnapshot{}, false, err
	}
	if snap, ok, err := store.ActiveToolset(ctx, ref.PromptScopeID, provider, model); ok || err != nil {
		return snap, false, err
	}
	if now.IsZero() {
		now = time.Now()
	}
	raw := mustCanonical(map[string]any{"hosted_tools": hosted, "kind": SegmentToolset, "tools": defs})
	fingerprint := StableHash(raw)
	seg := Segment{
		ID:              fmt.Sprintf("%s:%s:%s", ref.PromptScopeID, SegmentToolset, fingerprint[:12]),
		PromptScopeID:   ref.PromptScopeID,
		CreatedByRunID:  ref.RunID,
		CreatedByTurnID: ref.TurnID,
		ThreadID:        ref.ThreadID,
		Provider:        provider,
		Model:           model,
		AdapterVersion:  Version,
		SchemaVersion:   Version,
		Kind:            SegmentToolset,
		Epoch:           1,
		Sequence:        1,
		Fingerprint:     fingerprint,
		Raw:             raw,
		SHA256:          fingerprint,
		ByteLength:      len(raw),
		CreatedAt:       now,
	}
	if err := store.AppendSegment(ctx, seg); err != nil {
		return ToolsetSnapshot{}, false, err
	}
	snap := ToolsetSnapshot{
		ID:              fmt.Sprintf("%s:toolset:1", ref.PromptScopeID),
		PromptScopeID:   ref.PromptScopeID,
		CreatedByRunID:  ref.RunID,
		CreatedByTurnID: ref.TurnID,
		ThreadID:        ref.ThreadID,
		Provider:        provider,
		Model:           model,
		Epoch:           1,
		Tools:           defs,
		HostedTools:     hosted,
		RawSegmentID:    seg.ID,
		Fingerprint:     fingerprint,
		CreatedAt:       now,
	}
	return snap, true, store.AppendToolset(ctx, snap)
}

func EnsureCurrentToolset(ctx context.Context, store Store, promptScopeID, runID, threadID, turnID, provider, model string, defs []ToolDefinition, hosted []HostedToolDefinition, now time.Time) (ToolsetSnapshot, bool, error) {
	return EnsureCurrentToolsetWithOptions(ctx, store, promptScopeID, runID, threadID, turnID, provider, model, defs, hosted, now, ToolsetOptions{})
}

func EnsureCurrentToolsetWithOptions(ctx context.Context, store Store, promptScopeID, runID, threadID, turnID, provider, model string, defs []ToolDefinition, hosted []HostedToolDefinition, now time.Time, options ToolsetOptions) (ToolsetSnapshot, bool, error) {
	if store == nil {
		store = NewMemoryStore()
	}
	ref := PromptScopeRef{PromptScopeID: promptScopeID, RunID: runID, ThreadID: threadID, TurnID: turnID}
	if err := ref.validate(); err != nil {
		return ToolsetSnapshot{}, false, err
	}
	var err error
	defs, hosted, err = NormalizeToolsetChecked(defs, hosted, options)
	if err != nil {
		return ToolsetSnapshot{}, false, err
	}
	raw := mustCanonical(map[string]any{"hosted_tools": hosted, "kind": SegmentToolset, "tools": defs})
	fingerprint := StableHash(raw)
	if active, ok, err := store.ActiveToolset(ctx, ref.PromptScopeID, provider, model); err != nil {
		return ToolsetSnapshot{}, false, err
	} else if ok && active.Fingerprint == fingerprint {
		return active, false, nil
	} else if ok {
		snap, err := ActivateToolsetWithOptions(ctx, store, promptScopeID, runID, threadID, turnID, provider, model, defs, hosted, now, options)
		return snap, true, err
	}
	return EnsureToolsetWithOptions(ctx, store, promptScopeID, runID, threadID, turnID, provider, model, defs, hosted, now, options)
}

func ActivateToolset(ctx context.Context, store Store, promptScopeID, runID, threadID, turnID, provider, model string, defs []ToolDefinition, hosted []HostedToolDefinition, now time.Time) (ToolsetSnapshot, error) {
	return ActivateToolsetWithOptions(ctx, store, promptScopeID, runID, threadID, turnID, provider, model, defs, hosted, now, ToolsetOptions{})
}

func ActivateToolsetWithOptions(ctx context.Context, store Store, promptScopeID, runID, threadID, turnID, provider, model string, defs []ToolDefinition, hosted []HostedToolDefinition, now time.Time, options ToolsetOptions) (ToolsetSnapshot, error) {
	if store == nil {
		store = NewMemoryStore()
	}
	ref := PromptScopeRef{PromptScopeID: promptScopeID, RunID: runID, ThreadID: threadID, TurnID: turnID}
	if err := ref.validate(); err != nil {
		return ToolsetSnapshot{}, err
	}
	var err error
	defs, hosted, err = NormalizeToolsetChecked(defs, hosted, options)
	if err != nil {
		return ToolsetSnapshot{}, err
	}
	if now.IsZero() {
		now = time.Now()
	}
	epoch := 1
	if active, ok, err := store.ActiveToolset(ctx, ref.PromptScopeID, provider, model); err != nil {
		return ToolsetSnapshot{}, err
	} else if ok {
		epoch = active.Epoch + 1
	}
	raw := mustCanonical(map[string]any{"hosted_tools": hosted, "kind": SegmentToolset, "tools": defs})
	fingerprint := StableHash(raw)
	seg := Segment{
		ID:              fmt.Sprintf("%s:%s:%s", ref.PromptScopeID, SegmentToolset, fingerprint[:12]),
		PromptScopeID:   ref.PromptScopeID,
		CreatedByRunID:  ref.RunID,
		CreatedByTurnID: ref.TurnID,
		ThreadID:        ref.ThreadID,
		Provider:        provider,
		Model:           model,
		AdapterVersion:  Version,
		SchemaVersion:   Version,
		Kind:            SegmentToolset,
		Epoch:           epoch,
		Sequence:        int64(epoch),
		Fingerprint:     fingerprint,
		Raw:             raw,
		SHA256:          fingerprint,
		ByteLength:      len(raw),
		CreatedAt:       now,
	}
	if err := store.AppendSegment(ctx, seg); err != nil {
		return ToolsetSnapshot{}, err
	}
	snap := ToolsetSnapshot{
		ID:              fmt.Sprintf("%s:toolset:%s", ref.PromptScopeID, fingerprint[:12]),
		PromptScopeID:   ref.PromptScopeID,
		CreatedByRunID:  ref.RunID,
		CreatedByTurnID: ref.TurnID,
		ThreadID:        ref.ThreadID,
		Provider:        provider,
		Model:           model,
		Epoch:           epoch,
		Tools:           defs,
		HostedTools:     hosted,
		RawSegmentID:    seg.ID,
		Fingerprint:     fingerprint,
		CreatedAt:       now,
	}
	return snap, store.AppendToolset(ctx, snap)
}

func NormalizeToolsetChecked(defs []ToolDefinition, hosted []HostedToolDefinition, options ToolsetOptions) ([]ToolDefinition, []HostedToolDefinition, error) {
	tools, err := NormalizeToolsChecked(defs, options)
	if err != nil {
		return nil, nil, err
	}
	hostedTools, err := NormalizeHostedToolsChecked(hosted)
	if err != nil {
		return nil, nil, err
	}
	localNames := map[string]struct{}{}
	for _, def := range tools {
		localNames[def.Name] = struct{}{}
	}
	for _, def := range hostedTools {
		if _, ok := localNames[def.Name]; ok {
			return nil, nil, fmt.Errorf("tool %q cannot be both a local tool and a provider-hosted tool", def.Name)
		}
	}
	return tools, hostedTools, nil
}

func NormalizeToolsChecked(defs []ToolDefinition, options ToolsetOptions) ([]ToolDefinition, error) {
	out := make([]ToolDefinition, 0, len(defs))
	seen := map[string]struct{}{}
	for _, def := range defs {
		def.Name = strings.TrimSpace(def.Name)
		if def.Name == "" {
			return nil, errors.New("tool definition name is required")
		}
		if isReservedToolName(def.Name) && (!options.AllowControlTools || !isControlToolDefinition(def)) {
			return nil, fmt.Errorf("tool name %q is reserved for engine control", def.Name)
		}
		if _, ok := seen[def.Name]; ok {
			return nil, fmt.Errorf("duplicate tool name %q", def.Name)
		}
		seen[def.Name] = struct{}{}
		out = append(out, def)
	}
	slices.SortFunc(out, func(a, b ToolDefinition) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out, nil
}

func NormalizeHostedToolsChecked(defs []HostedToolDefinition) ([]HostedToolDefinition, error) {
	out := make([]HostedToolDefinition, 0, len(defs))
	seen := map[string]struct{}{}
	for _, def := range defs {
		def.Name = strings.TrimSpace(def.Name)
		def.Type = strings.TrimSpace(def.Type)
		if def.Name == "" {
			return nil, errors.New("hosted tool definition name is required")
		}
		if def.Type == "" {
			return nil, fmt.Errorf("hosted tool %q type is required", def.Name)
		}
		if isReservedToolName(def.Name) {
			return nil, fmt.Errorf("hosted tool name %q is reserved for engine control", def.Name)
		}
		if _, ok := seen[def.Name]; ok {
			return nil, fmt.Errorf("duplicate hosted tool name %q", def.Name)
		}
		seen[def.Name] = struct{}{}
		out = append(out, def)
	}
	slices.SortFunc(out, func(a, b HostedToolDefinition) int {
		if a.Name == b.Name {
			return strings.Compare(a.Type, b.Type)
		}
		return strings.Compare(a.Name, b.Name)
	})
	return out, nil
}

func NormalizeTools(defs []ToolDefinition) []ToolDefinition {
	out := make([]ToolDefinition, 0, len(defs))
	seen := map[string]struct{}{}
	for _, def := range defs {
		def.Name = strings.TrimSpace(def.Name)
		if def.Name == "" {
			continue
		}
		if _, ok := seen[def.Name]; ok {
			continue
		}
		seen[def.Name] = struct{}{}
		out = append(out, def)
	}
	slices.SortFunc(out, func(a, b ToolDefinition) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

func isReservedToolName(name string) bool {
	name = strings.TrimSpace(name)
	return name == "ask_user"
}

func isControlToolDefinition(def ToolDefinition) bool {
	if def.Annotations == nil {
		return false
	}
	kind, ok := def.Annotations["kind"].(string)
	return ok && strings.TrimSpace(kind) == "control"
}

func NormalizeHostedTools(defs []HostedToolDefinition) []HostedToolDefinition {
	out := make([]HostedToolDefinition, 0, len(defs))
	seen := map[string]struct{}{}
	for _, def := range defs {
		def.Name = strings.TrimSpace(def.Name)
		def.Type = strings.TrimSpace(def.Type)
		if def.Name == "" || def.Type == "" {
			continue
		}
		key := def.Type + "\x00" + def.Name
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, def)
	}
	slices.SortFunc(out, func(a, b HostedToolDefinition) int {
		left := a.Type + "\x00" + a.Name
		right := b.Type + "\x00" + b.Name
		return strings.Compare(left, right)
	})
	return out
}

func StableHash(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}

func HashStrings(values ...string) string {
	h := sha256.New()
	for _, value := range values {
		_, _ = h.Write([]byte(value))
		_, _ = h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))
}

func CanonicalJSON(value any) (string, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	return string(data), nil
}

func DefaultNamespace(promptScopeID, provider, model string) string {
	raw := strings.Join([]string{"floret", Version, promptScopeID, provider, model}, ":")
	return "floret:v1:" + StableHash(raw)[:24]
}

func RecordRequest(ctx context.Context, store Store, ref PromptScopeRef, step int, providerName, model string, policy CachePolicy, plan RawPlan) (ProviderRequestRecord, error) {
	if err := ref.validate(); err != nil {
		return ProviderRequestRecord{}, err
	}
	record := ProviderRequestRecord{
		ID:                         fmt.Sprintf("%s:req:%d", ref.RunID, step),
		PromptScopeID:              ref.PromptScopeID,
		RunID:                      ref.RunID,
		ThreadID:                   ref.ThreadID,
		TurnID:                     ref.TurnID,
		Step:                       step,
		Provider:                   providerName,
		Model:                      model,
		CacheNamespace:             policy.Namespace,
		CacheRetention:             policy.Retention,
		SegmentIDs:                 append([]string(nil), plan.SegmentIDs...),
		ProviderPayloadHash:        plan.PayloadHash,
		PrefixRawHash:              plan.PrefixHash,
		PreviousResponseID:         plan.PreviousResponseID,
		CompactionGeneration:       plan.CompactionGeneration,
		CompactionWindowID:         plan.CompactionWindowID,
		CompactionEntryID:          plan.CompactionEntryID,
		CanonicalEnvelopeHash:      plan.CanonicalEnvelopeHash,
		CanonicalMessageCount:      plan.CanonicalMessageCount,
		CanonicalPrefixHash:        plan.CanonicalPrefixHash,
		CanonicalHistoryPrefixHash: plan.CanonicalHistoryPrefixHash,
		RenderLineageKey:           plan.RenderLineageKey,
		ContextProjectionRevision:  plan.ContextProjectionRevision,
		MessageRevisionID:          plan.MessageRevisionID,
		RequestEstimate:            plan.RequestEstimate,
		ProjectedPressure:          plan.ProjectedPressure,
		RequestShape:               plan.RequestShape,
		CreatedAt:                  time.Now(),
	}
	if store == nil {
		return record, nil
	}
	return record, store.AppendProviderRequest(ctx, record)
}

type ProviderRequestSnapshot struct {
	ModelContextEntryID string
	PromptScopeID       string
	RunID               string
	ThreadID            string
	TurnID              string
	Step                int
	LogicalRequestID    string
	AttemptID           string
	AttemptEpoch        int
	Attempt             int
	OverflowRetried     bool
	Provider            string
	Model               string
	Cache               CachePolicy
	RawPlan             RawPlan
	TurnSurface         TurnSurfaceSnapshot
	HasEphemeralOverlay bool
}

func RecordProviderRequest(ctx context.Context, store Store, req ProviderRequestSnapshot) (ProviderRequestRecord, error) {
	if req.Attempt <= 0 {
		req.Attempt = 1
	}
	ref := PromptScopeRef{PromptScopeID: req.PromptScopeID, RunID: req.RunID, ThreadID: req.ThreadID, TurnID: req.TurnID}
	if err := ref.validate(); err != nil {
		return ProviderRequestRecord{}, err
	}
	record := ProviderRequestRecord{
		MeasurementPrefix:          req.RawPlan.MeasurementPrefix,
		ModelContextEntryID:        req.ModelContextEntryID,
		ID:                         fmt.Sprintf("%s:req:%d", ref.RunID, req.Step),
		PromptScopeID:              ref.PromptScopeID,
		RunID:                      ref.RunID,
		ThreadID:                   ref.ThreadID,
		TurnID:                     ref.TurnID,
		Step:                       req.Step,
		LogicalRequestID:           req.LogicalRequestID,
		AttemptID:                  req.AttemptID,
		AttemptEpoch:               req.AttemptEpoch,
		Attempt:                    req.Attempt,
		OverflowRetried:            req.OverflowRetried,
		Provider:                   req.Provider,
		Model:                      req.Model,
		CacheNamespace:             req.Cache.Namespace,
		CacheRetention:             req.Cache.Retention,
		SegmentIDs:                 append([]string(nil), req.RawPlan.SegmentIDs...),
		ProviderPayloadHash:        req.RawPlan.PayloadHash,
		HasEphemeralOverlay:        req.HasEphemeralOverlay,
		PrefixRawHash:              req.RawPlan.PrefixHash,
		PreviousResponseID:         req.RawPlan.PreviousResponseID,
		CompactionGeneration:       req.RawPlan.CompactionGeneration,
		CompactionWindowID:         req.RawPlan.CompactionWindowID,
		CompactionEntryID:          req.RawPlan.CompactionEntryID,
		CanonicalEnvelopeHash:      req.RawPlan.CanonicalEnvelopeHash,
		CanonicalMessageCount:      req.RawPlan.CanonicalMessageCount,
		CanonicalPrefixHash:        req.RawPlan.CanonicalPrefixHash,
		CanonicalHistoryPrefixHash: req.RawPlan.CanonicalHistoryPrefixHash,
		RenderLineageKey:           req.RawPlan.RenderLineageKey,
		ContextProjectionRevision:  req.RawPlan.ContextProjectionRevision,
		MessageRevisionID:          req.RawPlan.MessageRevisionID,
		TurnSurface:                req.TurnSurface,
		RequestEstimate:            req.RawPlan.RequestEstimate,
		ProjectedPressure:          req.RawPlan.ProjectedPressure,
		RequestShape:               req.RawPlan.RequestShape,
		CreatedAt:                  time.Now(),
	}
	if store == nil {
		return record, nil
	}
	return record, store.AppendProviderRequest(ctx, record)
}

func Messages(plan RawPlan) []session.Message {
	out := make([]session.Message, 0, len(plan.Segments))
	for _, seg := range plan.Segments {
		if seg.Kind == SegmentToolset {
			continue
		}
		msg := seg.Message.toSession()
		if msg.Role == "" {
			continue
		}
		msg.EntryID = seg.EntryID
		msg.ParentEntryID = seg.ParentEntryID
		out = append(out, msg)
	}
	return out
}

func snapshotMessage(msg session.Message) MessageSnapshot {
	snap := MessageSnapshot{
		Role:        string(msg.Role),
		Content:     msg.Content,
		Attachments: session.CloneMessageAttachments(msg.Attachments),
		Reasoning:   msg.Reasoning,
		ToolCallID:  msg.ToolCallID,
		ToolName:    msg.ToolName,
		ToolArgs:    msg.ToolArgs,
		Kind:        string(msg.Kind),
	}
	if msg.Role == session.Tool && msg.ToolResult != nil {
		snap.Attachments = session.CloneMessageAttachments(msg.ToolResult.Attachments)
	}
	return snap
}

// TakeGatewayMessages consumes the private lineage projection in place. Move
// backwards to make room for the system prefix without aliasing later items.
func (s *PreparedStore) TakeGatewayMessages(projected []session.Message) []session.Message {
	prompt := s.pending.input.SystemPrompt
	n := len(projected)
	if prompt != "" {
		projected = append(projected, session.Message{})
	}
	offset := len(projected) - n
	for i := n - 1; i >= 0; i-- {
		m := projected[i]
		projected[i+offset] = projectMessage(snapshotMessage(m), m)
	}
	if prompt != "" {
		projected[0] = session.Message{Role: session.System, Content: prompt}
	}
	return projected
}

func (s *PreparedStore) PendingGatewayPlan() bool { return s.pending != nil }

func projectMessage(snap MessageSnapshot, message session.Message) session.Message {
	projected := snap.toSession()
	projected.ModelContextParts = append([]session.ModelContextPart(nil), message.ModelContextParts...)
	return projected
}

func newMessageSegment(input BuildInput, kind SegmentKind, msg session.Message, sequence int64) (Segment, error) {
	snap := snapshotMessage(msg)
	entryID := msg.EntryID
	parentEntryID := msg.ParentEntryID
	generation := msg.CompactionGeneration
	windowID := msg.CompactionWindowID
	compactionEntryID := msg.CompactionID
	msg = providerOnlyMessageForRaw(msg)
	raw := ""
	fragmentType := FragmentGenericMessage
	var err error
	if input.Renderer != nil {
		raw, fragmentType, err = input.Renderer.MessageRaw(kind, msg)
		if err != nil {
			return Segment{}, err
		}
	}
	if raw == "" {
		raw = mustCanonical(struct {
			Attachments []session.MessageAttachment `json:"attachments"`
			Content     string                      `json:"content"`
			Kind        SegmentKind                 `json:"kind"`
			MessageKind string                      `json:"message_kind"`
			Reasoning   string                      `json:"reasoning"`
			Role        string                      `json:"role"`
			ToolArgs    string                      `json:"tool_args"`
			ToolCallID  string                      `json:"tool_call_id"`
			ToolName    string                      `json:"tool_name"`
		}{
			Attachments: snap.Attachments,
			Content:     snap.Content,
			Kind:        kind,
			MessageKind: snap.Kind,
			Reasoning:   snap.Reasoning,
			Role:        snap.Role,
			ToolArgs:    snap.ToolArgs,
			ToolCallID:  snap.ToolCallID,
			ToolName:    snap.ToolName,
		})
	}
	fingerprint := StableHash(raw)
	return Segment{
		ID:                   fmt.Sprintf("%s:%s:%s", input.PromptScopeID, kind, fingerprint[:12]),
		PromptScopeID:        input.PromptScopeID,
		CreatedByRunID:       input.RunID,
		CreatedByTurnID:      input.TurnID,
		ThreadID:             input.ThreadID,
		EntryID:              entryID,
		ParentEntryID:        parentEntryID,
		Provider:             input.Provider,
		Model:                input.Model,
		AdapterVersion:       input.AdapterVersion,
		SchemaVersion:        Version,
		Kind:                 kind,
		Role:                 snap.Role,
		Sequence:             sequence,
		StructuredRefID:      fmt.Sprintf("%s:%s", kind, fingerprint[:12]),
		CompactionGeneration: generation,
		CompactionWindowID:   windowID,
		CompactionEntryID:    compactionEntryID,
		Fingerprint:          fingerprint,
		FragmentType:         fragmentType,
		Raw:                  raw,
		SHA256:               fingerprint,
		ByteLength:           len(raw),
		Message:              snap,
		CreatedAt:            input.Now,
	}, nil
}

func providerOnlyMessageForRaw(msg session.Message) session.Message {
	msg.EntryID = ""
	msg.ParentEntryID = ""
	if msg.ToolResult != nil && len(msg.ToolResult.Attachments) > 0 {
		msg.ToolResult = &session.ToolResultView{Attachments: session.CloneMessageAttachments(msg.ToolResult.Attachments)}
	} else {
		msg.ToolResult = nil
	}
	return msg
}

func newRenderedToolSegment(input BuildInput, toolset ToolsetSnapshot, tool ToolDefinition, raw, fragmentType string, sequence int64) Segment {
	if fragmentType == "" {
		fragmentType = FragmentGenericToolset
	}
	fingerprint := StableHash(raw)
	return Segment{
		ID:              fmt.Sprintf("%s:%s:%s:%s", input.PromptScopeID, SegmentToolset, tool.Name, fingerprint[:12]),
		PromptScopeID:   input.PromptScopeID,
		CreatedByRunID:  input.RunID,
		CreatedByTurnID: input.TurnID,
		ThreadID:        input.ThreadID,
		Provider:        input.Provider,
		Model:           input.Model,
		AdapterVersion:  input.AdapterVersion,
		SchemaVersion:   Version,
		Kind:            SegmentToolset,
		Epoch:           toolset.Epoch,
		Sequence:        sequence,
		StructuredRefID: fmt.Sprintf("%s:%s:%s", SegmentToolset, tool.Name, fingerprint[:12]),
		Fingerprint:     fingerprint,
		FragmentType:    fragmentType,
		Raw:             raw,
		SHA256:          fingerprint,
		ByteLength:      len(raw),
		CreatedAt:       input.Now,
	}
}

func kindForMessage(msg session.Message) SegmentKind {
	if msg.Kind == session.MessageKindCompactionSummary {
		return SegmentCompaction
	}
	switch msg.Role {
	case session.User:
		return SegmentUserMessage
	case session.Assistant:
		if msg.ToolCallID != "" || msg.ToolName != "" {
			return SegmentToolCall
		}
		return SegmentAssistant
	case session.Tool:
		return SegmentToolResult
	case session.System:
		return SegmentSystem
	default:
		return SegmentUserMessage
	}
}

func (m MessageSnapshot) toSession() session.Message {
	message := session.Message{
		Role:        session.Role(m.Role),
		Content:     m.Content,
		Attachments: session.CloneMessageAttachments(m.Attachments),
		Reasoning:   m.Reasoning,
		ToolCallID:  m.ToolCallID,
		ToolName:    m.ToolName,
		ToolArgs:    m.ToolArgs,
		Kind:        session.MessageKind(m.Kind),
	}
	if message.Role == session.Tool && len(message.Attachments) > 0 {
		message.ToolResult = &session.ToolResultView{Attachments: message.Attachments}
		message.Attachments = nil
	}
	return message
}

func activeCompactionWindow(history []session.Message) (int, string, string) {
	for i := len(history) - 1; i >= 0; i-- {
		msg := history[i]
		if msg.Kind != session.MessageKindCompactionSummary {
			continue
		}
		if msg.CompactionGeneration > 0 || msg.CompactionWindowID != "" || msg.CompactionID != "" {
			return msg.CompactionGeneration, msg.CompactionWindowID, msg.CompactionID
		}
	}
	return 0, "", ""
}

func findSegmentByID(segments []Segment, id string) (Segment, bool) {
	for _, seg := range segments {
		if seg.ID == id {
			return seg, true
		}
	}
	return Segment{}, false
}

func filterSegments(segments []Segment, promptScopeID, providerName, model string) []Segment {
	out := make([]Segment, 0, len(segments))
	for _, seg := range segments {
		if seg.PromptScopeID != promptScopeID {
			continue
		}
		if providerName != "" && seg.Provider != providerName {
			continue
		}
		if model != "" && seg.Model != model {
			continue
		}
		{
			out = append(out, seg)
		}
	}
	return out
}

func nextSequence(segments []Segment) int64 {
	var max int64
	for _, seg := range segments {
		if seg.Sequence > max {
			max = seg.Sequence
		}
	}
	return max + 1
}

func segmentRaws(segments []Segment) []string {
	out := make([]string, len(segments))
	for i, seg := range segments {
		out[i] = seg.Raw
	}
	return out
}

func cloneToolset(snap ToolsetSnapshot) ToolsetSnapshot {
	snap.Tools = append([]ToolDefinition(nil), snap.Tools...)
	for index := range snap.Tools {
		snap.Tools[index].InputSchema = cloneAnyMap(snap.Tools[index].InputSchema)
		snap.Tools[index].OutputSchema = cloneAnyMap(snap.Tools[index].OutputSchema)
		snap.Tools[index].Annotations = cloneAnyMap(snap.Tools[index].Annotations)
	}
	snap.HostedTools = append([]HostedToolDefinition(nil), snap.HostedTools...)
	for index := range snap.HostedTools {
		snap.HostedTools[index].Parameters = cloneAnyMap(snap.HostedTools[index].Parameters)
		snap.HostedTools[index].Options = cloneAnyMap(snap.HostedTools[index].Options)
	}
	return snap
}

func cloneAnyMap(input map[string]any) map[string]any {
	if input == nil {
		return nil
	}
	output := make(map[string]any, len(input))
	for key, value := range input {
		output[key] = cloneAnyValue(value)
	}
	return output
}

func cloneAnyValue(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		return cloneAnyMap(typed)
	case []any:
		output := make([]any, len(typed))
		for index := range typed {
			output[index] = cloneAnyValue(typed[index])
		}
		return output
	default:
		return value
	}
}

func mustCanonical(value any) string {
	raw, err := CanonicalJSON(value)
	if err != nil {
		panic(err)
	}
	return raw
}

func pressureAnchorMatches(anchor PressureAnchorState, promptScopeID, providerName, model string) bool {
	if anchor.WindowInputTokens < 0 || anchor.WindowInputTokens == 0 && !anchor.InputMeasurementQualified {
		return false
	}
	if promptScopeID != "" && anchor.PromptScopeID != promptScopeID {
		return false
	}
	if providerName != "" && anchor.Provider != providerName {
		return false
	}
	if model != "" && anchor.Model != model {
		return false
	}
	return true
}

func safePath(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return "default"
	}
	return "id_" + base64.RawURLEncoding.EncodeToString([]byte(value))
}

func cloneProviderResponseRecord(record ProviderResponseRecord) ProviderResponseRecord {
	if record.AttemptEvidence != nil {
		evidence := *record.AttemptEvidence
		evidence.Sends = slices.Clone(evidence.Sends)
		record.AttemptEvidence = &evidence
	}
	if record.Measurement != nil {
		evidence := *record.Measurement
		record.Measurement = &evidence
	}
	return record
}
