// Package provider defines the complete model-provider boundary consumed by
// Floret's runtime. Gateways own transport; the runtime owns the Agent loop.
package provider

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/floegence/floret/v7/internal/usageaccounting"
	"strings"

	"github.com/floegence/floret/v7/config"
	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/tools"
)

var (
	// ErrContextOverflow reports that a provider rejected a request because its
	// rendered context exceeded the model limit.
	ErrContextOverflow = errors.New("provider context overflow")
)

// ProviderHTTPError reports a non-successful HTTP response from a provider.
// Message and Code are provider-supplied values after transport-safe
// sanitization; they never contain authorization headers or request bodies.
type ProviderHTTPError struct {
	Provider   string
	StatusCode int
	Code       string
	Message    string
}

func (e *ProviderHTTPError) Error() string {
	if e == nil {
		return "provider HTTP error"
	}
	provider := strings.TrimSpace(e.Provider)
	if provider == "" {
		provider = "provider"
	}
	base := fmt.Sprintf("%s provider status %d", provider, e.StatusCode)
	code := strings.TrimSpace(e.Code)
	message := strings.TrimSpace(e.Message)
	if code == "" && message == "" {
		return base
	}
	if code == "" {
		return fmt.Sprintf("%s: %s", base, message)
	}
	if message == "" {
		return fmt.Sprintf("%s: %s", base, code)
	}
	return fmt.Sprintf("%s: %s: %s", base, code, message)
}

// RequestBodyRejected reports a server-side request-body limit. The server
// generally does not supply an exact byte limit; callers must not invent one.
func (e *ProviderHTTPError) RequestBodyRejected() bool { return e != nil && e.StatusCode == 413 }

// Gateway is the single model-execution path used by every Agent.
type Gateway interface {
	Identity() Identity
	Capabilities() Capabilities
	Stream(context.Context, Request) (<-chan Event, error)
}

// ThreadSampleGateway opts a sampling Agent into reuse of a verified source
// request. StreamThreadSample receives the source system prompt, reasoning,
// ordered declarations and cache namespace, with the sample instruction last.
// Declarations are inert. Disable tool execution before dispatch and omit any
// tools that cannot be disabled. PreviousState, when present, permits only
// verified local replay of canonical history. Never continue a remote response
// or publish new provider state.
// Unmatched samples use the ordinary tool-free Stream contract.
type ThreadSampleGateway interface {
	Gateway
	StreamThreadSample(context.Context, Request) (<-chan Event, error)
}

// Identity describes one provider/model transport and its opaque-state
// compatibility boundary.
type Identity struct {
	Provider              string `json:"provider"`
	Model                 string `json:"model"`
	StateCompatibilityKey string `json:"state_compatibility_key"`
}

// Validate verifies a complete provider identity.
func (identity Identity) Validate() error {
	if strings.TrimSpace(identity.Provider) == "" || strings.TrimSpace(identity.Model) == "" || strings.TrimSpace(identity.StateCompatibilityKey) == "" {
		return errors.New("provider identity requires provider, model, and state compatibility key")
	}
	return nil
}

// ReasoningSupport declares whether a gateway accepts reasoning policy.
type ReasoningSupport string

const (
	// ReasoningUnsupported declares that the model has no reasoning controls.
	ReasoningUnsupported ReasoningSupport = "unsupported"
	// ReasoningSupported declares that ReasoningCapability is authoritative.
	ReasoningSupported ReasoningSupport = "supported"
)

// AttachmentPayloadMode declares whether Request attachments stay as opaque
// descriptors or are expanded by a prepared request.
type AttachmentPayloadMode string

const (
	// AttachmentDescriptors keeps attachment resource references opaque.
	AttachmentDescriptors AttachmentPayloadMode = "descriptors"
	// AttachmentExpanded requires Gateway to implement RequestPreparer.
	AttachmentExpanded AttachmentPayloadMode = "expanded"
)

// ReasoningHistoryPolicy selects transient reasoning replay without changing
// canonical conversation storage, visible answers, or tool call/result pairs.
type ReasoningHistoryPolicy string

const (
	// ReasoningHistoryAll preserves reasoning from all messages (the default).
	ReasoningHistoryAll ReasoningHistoryPolicy = "all"
	// ReasoningHistoryCurrentUser replays reasoning only after the latest
	// canonical user message. Ephemeral supplemental input is not a boundary.
	ReasoningHistoryCurrentUser ReasoningHistoryPolicy = "current_user"
)

// Capabilities describes provider behavior that affects request validation.
type Capabilities struct {
	// OutputControl declares whether a client output ceiling is enforced.
	OutputControl       OutputControl              `json:"output_control,omitempty"`
	Reasoning           ReasoningSupport           `json:"reasoning"`
	ReasoningCapability config.ReasoningCapability `json:"reasoning_capability,omitempty"`
	AttachmentPayload   AttachmentPayloadMode      `json:"attachment_payload"`
	ReasoningHistory    ReasoningHistoryPolicy     `json:"reasoning_history,omitempty"`
}

// Validate verifies an explicit capability declaration.
func (capabilities Capabilities) Validate() error {
	switch capabilities.OutputControl {
	case "", OutputControlClient, OutputControlServer:
	default:
		return fmt.Errorf("unsupported output control %q", capabilities.OutputControl)
	}
	switch capabilities.ReasoningHistory {
	case "", ReasoningHistoryAll, ReasoningHistoryCurrentUser:
	default:
		return fmt.Errorf("unsupported reasoning history policy %q", capabilities.ReasoningHistory)
	}
	if capabilities.AttachmentPayload == "" {
		capabilities.AttachmentPayload = AttachmentDescriptors
	}
	switch capabilities.AttachmentPayload {
	case AttachmentDescriptors, AttachmentExpanded:
	default:
		return fmt.Errorf("unsupported attachment payload mode %q", capabilities.AttachmentPayload)
	}
	switch capabilities.Reasoning {
	case ReasoningUnsupported:
		if !capabilities.ReasoningCapability.IsZero() {
			return errors.New("reasoning-unsupported gateway cannot declare a reasoning capability")
		}
	case ReasoningSupported:
		if capabilities.ReasoningCapability.IsZero() {
			return errors.New("reasoning-supported gateway requires a reasoning capability")
		}
		if err := capabilities.ReasoningCapability.Validate(); err != nil {
			return fmt.Errorf("reasoning capability: %w", err)
		}
	default:
		return errors.New("gateway reasoning support must be explicit")
	}
	return nil
}

// RequestReusePolicy is the Engine's effective application reuse decision.
// Gateways must not broaden it. Prompt caching and native provider state are
// independent: disabling cache hints alone does not discard native history.
type RequestReusePolicy struct {
	PromptCacheEnabled   bool   `json:"prompt_cache_enabled"`
	PromptCacheNamespace string `json:"prompt_cache_namespace,omitempty"`
	ProviderStateAllowed bool   `json:"provider_state_allowed"`
	PreferContinuation   bool   `json:"prefer_continuation"`
}

// Validate rejects inconsistent effective reuse decisions.
func (policy RequestReusePolicy) Validate() error {
	if policy.PromptCacheEnabled && strings.TrimSpace(policy.PromptCacheNamespace) == "" {
		return errors.New("enabled prompt caching requires a namespace")
	}
	if policy.PreferContinuation && !policy.ProviderStateAllowed {
		return errors.New("continuation requires provider state permission")
	}
	return nil
}

// Request is one complete provider-visible model request.
type Request struct {
	RunID            identity.RunID            `json:"run_id"`
	ThreadID         identity.ThreadID         `json:"thread_id,omitempty"`
	TurnID           identity.TurnID           `json:"turn_id,omitempty"`
	TraceID          identity.TraceID          `json:"trace_id,omitempty"`
	PromptScopeID    identity.PromptScopeID    `json:"prompt_scope_id"`
	LogicalRequestID identity.LogicalRequestID `json:"logical_request_id,omitempty"`
	AttemptID        string                    `json:"attempt_id,omitempty"`
	AttemptEpoch     int                       `json:"attempt_epoch,omitempty"`
	Step             int                       `json:"step"`
	Messages         []Message                 `json:"messages"`
	Tools            []tools.ToolDefinition    `json:"tools,omitempty"`
	HostedTools      []HostedToolDefinition    `json:"hosted_tools,omitempty"`
	MaxOutputTokens  int64                     `json:"max_output_tokens,omitempty"`
	Reasoning        config.ReasoningSelection `json:"reasoning,omitempty"`
	PreviousState    *State                    `json:"previous_state,omitempty"`
	// ReusePolicy is always set by the runtime. Nil preserves gateway defaults
	// for callers constructing requests outside the Engine.
	ReusePolicy *RequestReusePolicy `json:"reuse_policy,omitempty"`
	Labels      Labels              `json:"labels,omitempty"`
}

// MarshalJSON omits the optional logical request identity when a low-level
// provider request is constructed before runtime admission has assigned one.
// Non-empty identities still use identity.LogicalRequestID's validation.
func (request Request) MarshalJSON() ([]byte, error) {
	var logical any
	if request.LogicalRequestID != "" {
		logical = request.LogicalRequestID
	}
	return json.Marshal(struct {
		RunID            identity.RunID            `json:"run_id"`
		ThreadID         identity.ThreadID         `json:"thread_id,omitempty"`
		TurnID           identity.TurnID           `json:"turn_id,omitempty"`
		TraceID          identity.TraceID          `json:"trace_id,omitempty"`
		PromptScopeID    identity.PromptScopeID    `json:"prompt_scope_id"`
		LogicalRequestID any                       `json:"logical_request_id,omitempty"`
		AttemptID        string                    `json:"attempt_id,omitempty"`
		AttemptEpoch     int                       `json:"attempt_epoch,omitempty"`
		Step             int                       `json:"step"`
		Messages         []Message                 `json:"messages"`
		Tools            []tools.ToolDefinition    `json:"tools,omitempty"`
		HostedTools      []HostedToolDefinition    `json:"hosted_tools,omitempty"`
		MaxOutputTokens  int64                     `json:"max_output_tokens,omitempty"`
		Reasoning        config.ReasoningSelection `json:"reasoning,omitempty"`
		PreviousState    *State                    `json:"previous_state,omitempty"`
		ReusePolicy      *RequestReusePolicy       `json:"reuse_policy,omitempty"`
		Labels           Labels                    `json:"labels,omitempty"`
	}{
		RunID: request.RunID, ThreadID: request.ThreadID, TurnID: request.TurnID, TraceID: request.TraceID,
		PromptScopeID: request.PromptScopeID, LogicalRequestID: logical, AttemptID: request.AttemptID,
		AttemptEpoch: request.AttemptEpoch, Step: request.Step, Messages: request.Messages, Tools: request.Tools,
		HostedTools: request.HostedTools, MaxOutputTokens: request.MaxOutputTokens, Reasoning: request.Reasoning,
		PreviousState: request.PreviousState, ReusePolicy: request.ReusePolicy, Labels: request.Labels,
	})
}

// Validate verifies identities and provider-visible message structure.
func (request Request) Validate() error {
	if strings.TrimSpace(request.RunID.String()) == "" || strings.TrimSpace(request.PromptScopeID.String()) == "" {
		return errors.New("provider request requires run and prompt scope identities")
	}
	if request.Step < 0 || request.MaxOutputTokens < 0 {
		return errors.New("provider request limits cannot be negative")
	}
	if request.ReusePolicy != nil {
		if err := request.ReusePolicy.Validate(); err != nil {
			return err
		}
		if !request.ReusePolicy.ProviderStateAllowed && request.PreviousState != nil {
			return errors.New("provider state is forbidden by request reuse policy")
		}
	}
	if len(request.Messages) == 0 {
		return errors.New("provider request requires messages")
	}
	for index, message := range request.Messages {
		if err := message.Validate(); err != nil {
			return fmt.Errorf("provider message %d: %w", index, err)
		}
	}
	return nil
}

// Labels carries opaque correlation and host labels.
type Labels struct {
	Correlation map[string]string `json:"correlation,omitempty"`
	Host        map[string]string `json:"host,omitempty"`
}

// MessageRole is a provider-visible message role.
type MessageRole string

const (
	// RoleSystem identifies a system instruction.
	RoleSystem MessageRole = "system"
	// RoleUser identifies admitted user input.
	RoleUser MessageRole = "user"
	// RoleAssistant identifies assistant output or tool calls.
	RoleAssistant MessageRole = "assistant"
	// RoleTool identifies one local tool result.
	RoleTool MessageRole = "tool"
)

// Message is one typed provider-visible context item.
type Message struct {
	// Attribution is observation-only provenance, never model input.
	Attribution *MessageAttribution `json:"attribution,omitempty"`
	Role        MessageRole         `json:"role"`
	Text        string              `json:"text,omitempty"`
	Attachments []Attachment        `json:"attachments,omitempty"`
	Reasoning   string              `json:"reasoning,omitempty"`
	ToolCalls   []ToolCall          `json:"tool_calls,omitempty"`
	ToolResult  *ToolResult         `json:"tool_result,omitempty"`
}

// Validate verifies the role-specific message shape.
func (message Message) Validate() error {
	switch message.Role {
	case RoleSystem:
		if strings.TrimSpace(message.Text) == "" || len(message.Attachments) > 0 || message.Reasoning != "" || len(message.ToolCalls) > 0 || message.ToolResult != nil {
			return errors.New("invalid system message")
		}
	case RoleUser:
		if strings.TrimSpace(message.Text) == "" && len(message.Attachments) == 0 {
			return errors.New("user message requires text or attachments")
		}
		if message.Reasoning != "" || len(message.ToolCalls) > 0 || message.ToolResult != nil {
			return errors.New("invalid user message")
		}
	case RoleAssistant:
		if message.Text == "" && message.Reasoning == "" && len(message.ToolCalls) == 0 {
			return errors.New("assistant message is empty")
		}
		if len(message.Attachments) > 0 || message.ToolResult != nil {
			return errors.New("invalid assistant message")
		}
	case RoleTool:
		if message.ToolResult == nil || message.Text != "" || len(message.Attachments) > 0 || message.Reasoning != "" || len(message.ToolCalls) > 0 {
			return errors.New("invalid tool message")
		}
	default:
		return fmt.Errorf("unsupported message role %q", message.Role)
	}
	return nil
}

// Attachment is an opaque host resource descriptor visible to a gateway.
type Attachment struct {
	ResourceRef string               `json:"resource_ref"`
	Name        string               `json:"name"`
	MIMEType    string               `json:"mime_type"`
	SizeBytes   int64                `json:"size_bytes,omitempty"`
	TextStats   *AttachmentTextStats `json:"text_stats,omitempty"`
}

// AttachmentTextStats is a stable display snapshot for textual attachments.
type AttachmentTextStats struct {
	UnicodeCodePointCount int64 `json:"unicode_code_points"`
	LogicalLineCount      int64 `json:"logical_lines"`
}

// ToolCall is one provider-requested local invocation.
type ToolCall struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	Args string `json:"args"`
}

// ToolResult is one provider-visible local tool outcome.
type ToolResult struct {
	CallID      string       `json:"call_id"`
	ToolName    string       `json:"tool_name"`
	Text        string       `json:"text,omitempty"`
	Attachments []Attachment `json:"attachments,omitempty"`
}

// HostedToolDefinition is one provider-native capability that the local tool
// runtime must not dispatch.
type HostedToolDefinition struct {
	// ReplaySafe permits repeating the entire model request after uncertain dispatch.
	ReplaySafe  bool           `json:"replay_safe,omitempty"`
	Name        string         `json:"name"`
	Type        string         `json:"type"`
	Description string         `json:"description,omitempty"`
	Parameters  map[string]any `json:"parameters,omitempty"`
	Options     map[string]any `json:"options,omitempty"`
}

// StateReusePolicy describes which request changes preserve opaque state.
type StateReusePolicy string

const (
	// StateReuseExactSurface requires an unchanged provider surface.
	// The zero value preserves the default continuation behavior.
	StateReuseExactSurface StateReusePolicy = ""
	// StateReuseCanonicalHistory allows a provider to replay native history
	// across surface changes after validating its canonical message prefix.
	StateReuseCanonicalHistory StateReusePolicy = "canonical_history"
)

// State is opaque provider continuation state persisted by Floret. ReusePolicy
// never bypasses model/account identity, canonical lineage, or secret fences.
type State struct {
	ReusePolicy StateReusePolicy  `json:"reuse_policy,omitempty"`
	Kind        string            `json:"kind,omitempty"`
	ID          string            `json:"id,omitempty"`
	Attributes  map[string]string `json:"attributes,omitempty"`
}

// EventType is one streamed provider event kind.
type EventType string

const (
	// EventTransport reports non-semantic protocol progress.
	EventTransport EventType = "transport"
	// EventDelta appends assistant text.
	EventDelta EventType = "delta"
	// EventReasoning appends assistant reasoning.
	EventReasoning EventType = "reasoning"
	// EventToolCallStart begins one streamed tool call.
	EventToolCallStart EventType = "tool_call_start"
	// EventToolCallDelta appends streamed tool-call arguments.
	EventToolCallDelta EventType = "tool_call_delta"
	// EventToolCallEnd ends one streamed tool call.
	EventToolCallEnd EventType = "tool_call_end"
	// EventToolCalls delivers executable local tool calls.
	EventToolCalls EventType = "tool_calls"
	// EventUsage reports normalized provider usage.
	EventUsage EventType = "usage"
	// EventSources reports provider citations.
	EventSources EventType = "sources"
	// EventHostedToolCall reports a provider-native tool invocation.
	EventHostedToolCall EventType = "hosted_tool_call"
	// EventHostedToolResult reports the structured result of a provider-native
	// tool invocation.
	EventHostedToolResult EventType = "hosted_tool_result"
	// EventDone terminates a successful provider step.
	EventDone EventType = "done"
	// EventEmpty terminates an empty provider step.
	EventEmpty EventType = "empty"
	// EventTruncated terminates a length-limited provider step.
	EventTruncated EventType = "truncated"
	// EventError terminates a failed provider step.
	EventError EventType = "error"
)

// ToolCallStream identifies one tool call while its arguments stream.
type ToolCallStream struct {
	ID   string `json:"id,omitempty"`
	Name string `json:"name,omitempty"`
}

// OutputPart identifies a native provider output item and its zero-based position.
// Deltas and terminal suffixes for the same part must carry the same descriptor.
// Providers without native output items may omit it; the Engine owns normalization.
type OutputPart struct {
	ItemID       string `json:"item_id"`
	OutputIndex  int    `json:"output_index"`
	ContentIndex int    `json:"content_index"`
}

// Event carries one streamed provider output.
type Event struct {
	Transport      *TransportObservation `json:"transport,omitempty"`
	OutputPart     *OutputPart           `json:"output_part,omitempty"`
	Type           EventType             `json:"type"`
	Text           string                `json:"text,omitempty"`
	ToolCallStream *ToolCallStream       `json:"tool_call_stream,omitempty"`
	ToolCalls      []ToolCall            `json:"tool_calls,omitempty"`
	HostedToolCall *ToolCall             `json:"hosted_tool_call,omitempty"`
	HostedResult   *HostedToolResult     `json:"hosted_result,omitempty"`
	Sources        []Source              `json:"sources,omitempty"`
	Reason         string                `json:"reason,omitempty"`
	Usage          Usage                 `json:"usage,omitempty"`
	ResponseID     string                `json:"response_id,omitempty"`
	ResponseState  *State                `json:"response_state,omitempty"`
	Err            error                 `json:"-"`
}

// HostedToolResult is a provider-neutral projection of provider-native tool
// output.
type HostedToolResult struct {
	// ResultsProvided is true when the provider returned a structured result list, including an empty list.
	ResultsProvided bool                   `json:"results_provided,omitempty"`
	Text            string                 `json:"text,omitempty"`
	Results         []HostedToolResultItem `json:"results,omitempty"`
	Error           *HostedToolResultError `json:"error,omitempty"`
	Metadata        map[string]any         `json:"metadata,omitempty"`
}

// HostedToolResultItem is one structured provider-native result item.
type HostedToolResultItem struct {
	Title    string         `json:"title,omitempty"`
	URL      string         `json:"url,omitempty"`
	Snippet  string         `json:"snippet,omitempty"`
	Source   string         `json:"source,omitempty"`
	Metadata map[string]any `json:"metadata,omitempty"`
}

// HostedToolResultError describes a provider-native tool failure.
type HostedToolResultError struct {
	Code    string `json:"code,omitempty"`
	Message string `json:"message,omitempty"`
}

// Source is one provider citation. Positions, when both are present, are
// end-exclusive Unicode code-point indices in the complete response text.
// Hosts must use exact ranges rather than infer links from provider marker IDs.
type Source struct {
	Title      string `json:"title,omitempty"`
	URL        string `json:"url,omitempty"`
	StartIndex *int   `json:"start_index,omitempty"`
	EndIndex   *int   `json:"end_index,omitempty"`
}

// Usage is normalized provider token and cost usage.
type Usage struct {
	OutputTokensReported bool                `json:"output_tokens_reported,omitempty"`
	Measurement          *RequestMeasurement `json:"measurement,omitempty"`
	// InputTokensReported distinguishes an explicit input zero from missing input usage.
	InputTokensReported bool `json:"input_tokens_reported,omitempty"`
	// InputTokenScope is request_input, provider_execution, or unknown. It is not inferred from model names.
	InputTokenScope string `json:"input_token_scope,omitempty"`
	// OutputIncludesReasoning means ReasoningTokens is a subset of OutputTokens.
	OutputIncludesReasoning bool `json:"output_includes_reasoning,omitempty"`
	// TotalTokensReported distinguishes an explicit native zero from an absent total.
	TotalTokensReported bool  `json:"total_tokens_reported,omitempty"`
	InputTokens         int64 `json:"input_tokens,omitempty"`
	OutputTokens        int64 `json:"output_tokens,omitempty"`
	ReasoningTokens     int64 `json:"reasoning_tokens,omitempty"`
	// CacheReadTokensReported distinguishes an explicit zero from absent usage.
	CacheReadTokensReported bool    `json:"cache_read_tokens_reported,omitempty"`
	CacheReadTokens         int64   `json:"cache_read_tokens,omitempty"`
	CacheWriteTokens        int64   `json:"cache_write_tokens,omitempty"`
	TotalTokens             int64   `json:"total_tokens,omitempty"`
	CostUSD                 float64 `json:"cost_usd,omitempty"`
	Source                  string  `json:"source,omitempty"`
	Available               bool    `json:"available,omitempty"`
	WindowInputTokens       int64   `json:"window_input_tokens,omitempty"`
}

// ReportCacheReadTokens records a provider-supplied cache read count, including zero.
func (u *Usage) ReportCacheReadTokens(tokens int64) {
	u.CacheReadTokens = tokens
	u.CacheReadTokensReported = true
}

// Normalized derives missing totals using the declared protocol relationship.
func (u Usage) Normalized() Usage {
	u.WindowInputTokens = usageaccounting.WindowInput(u.WindowInputTokens, u.InputTokens, u.CacheReadTokens, u.CacheWriteTokens)
	u.TotalTokens = usageaccounting.Total(u.TotalTokens, u.TotalTokensReported, u.InputTokens, u.OutputTokens, u.ReasoningTokens, u.CacheReadTokens, u.CacheWriteTokens, u.OutputIncludesReasoning)
	return u
}

// CompactionPreparer is an optional RequestPreparer extension. The last user
// message is the summary instruction. Tools are historical declarations only:
// preserve the ordered definitions and reasoning. For hosted tools, send the
// protocol's execution-disable control alongside the original declarations.
// Return ErrCompactionHostedToolsConflict only if the protocol cannot express
// this. A provider rejection or tool event fails the summary.
// Replay only verified native input through the cut, never remote continuation. A
// gateway without this capability receives no tools or state for summaries.
// Consumed and fragmented are validation-only canonical history for native
// state. Never send them to the model. Consumed precedes this batch. Fragmented
// identifies the original exchange when the batch holds only fragments.
type CompactionPreparer interface {
	RequestPreparer
	PrepareCompaction(ctx context.Context, request Request, consumed, fragmented []Message) (PreparedRequest, error)
}

// RequestPreparer renders a complete provider request before context limits
// are applied. Engine-owned preparation contexts cover the logical request,
// including output refits and retries; their cancellation releases its frozen
// resources after settlement or when the request is discarded.
type RequestPreparer interface {
	Prepare(context.Context, Request) (PreparedRequest, error)
}

// PreparedRequest is one immutable, single-use rendered provider request.
type PreparedRequest interface {
	Stream(context.Context) (<-chan Event, error)
	TokenEstimate() TokenEstimate
	RenderedPayloadFingerprint() string
	Close() error
}

// TokenEstimate describes the size of a complete rendered request.
type TokenEstimate struct {
	Characters *config.ContextCharacterBreakdown `json:"characters,omitempty"`
	Breakdown  config.ContextBreakdown           `json:"breakdown,omitzero"`
	// AttachmentTokens is the estimated media/file subset already included in MessageTokens.
	AttachmentTokens     int64  `json:"attachment_tokens,omitempty"`
	PrefixTokens         int64  `json:"prefix_tokens,omitempty"`
	MessageTokens        int64  `json:"message_tokens,omitempty"`
	ToolDefinitionTokens int64  `json:"tool_definition_tokens,omitempty"`
	EstimatedInputTokens int64  `json:"estimated_input_tokens,omitempty"`
	Source               string `json:"source,omitempty"`
	Method               string `json:"method,omitempty"`
	Confidence           string `json:"confidence,omitempty"`
	Coverage             string `json:"coverage,omitempty"`
}

// OutputControl describes who enforces a provider request output ceiling.
type OutputControl string

const (
	OutputControlClient OutputControl = "client"
	OutputControlServer OutputControl = "server"
)

// PreparedRequestOutputLimiter creates a new single-use request from frozen input.
// It must change only the output ceiling, retain its input estimate, and never
// read attachments, collect context, authorize effects, or mutate the original.
type PreparedRequestOutputLimiter interface {
	WithMaxOutputTokens(context.Context, int64) (PreparedRequest, error)
}

// HasInputUsage reports whether this sample contains an input measurement.
func (u Usage) HasInputUsage() bool {
	return usageaccounting.HasInput(u.InputTokensReported, u.InputTokenScope, u.Available, u.InputTokens, u.CacheReadTokens, u.CacheWriteTokens, u.WindowInputTokens, u.OutputTokens, u.ReasoningTokens)
}

// MeasurementPrefix identifies a frozen protocol input or committed response boundary.
type MeasurementPrefix struct {
	ExecutionIdentity string `json:"execution_identity"`
	Format            string `json:"format"`
	Fingerprint       string `json:"fingerprint"`
	ItemCount         int    `json:"item_count"`
	Boundary          string `json:"boundary"`
}

// RequestMeasurement is native protocol evidence for exactly one successful attempt.
// CompleteInput covers all submitted input, including cache. OpaqueInput requires
// explicit protocol evidence for encrypted reasoning. ResponseEnd requires a complete
// terminal response matching ResponseID and its actual native replay projection;
// it represents a conservative output budget, never exact window occupancy.
type RequestMeasurement struct {
	AttemptID     string            `json:"attempt_id"`
	CompleteInput bool              `json:"complete_input"`
	OpaqueInput   bool              `json:"opaque_input,omitempty"`
	Input         MeasurementPrefix `json:"input"`
	ResponseID    string            `json:"response_id,omitempty"`
	ResponseEnd   MeasurementPrefix `json:"response_end,omitzero"`
}

// PreparedRequestMeasurement optionally maps measured prefixes to frozen suffix bytes.
// MeasurementSuffix returns complete protocol items after the matching prefix,
// excluding already measured fixed input; an empty suffix returns nil, true.
// Mismatches return false. Both methods
// read frozen bytes only, without I/O, context collection or authorization.
// Floret owns suffix estimation and all pressure arithmetic.
type PreparedRequestMeasurement interface {
	InputMeasurementPrefix() MeasurementPrefix
	MeasurementSuffix(MeasurementPrefix) ([]byte, bool)
}
