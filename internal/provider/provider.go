package provider

import (
	"context"
	"errors"
	"fmt"
	"github.com/floegence/floret/v7/internal/providertransport"
	"github.com/floegence/floret/v7/internal/requestmeasure"
	"github.com/floegence/floret/v7/internal/usageaccounting"
	"strings"
	"time"

	"github.com/floegence/floret/v7/internal/citation"
	"github.com/floegence/floret/v7/internal/provider/cache"
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/session/contextpolicy"
	"github.com/floegence/floret/v7/tools"
)

var ErrCompactionHostedToolsConflict = errors.New("compaction_hosted_tools_conflict")

var ErrContextOverflow = errors.New("provider context overflow")
var ErrStreamMissingTerminal = errors.New("provider stream closed without terminal event")
var ErrStreamNotClosedAfterTerminal = errors.New("provider stream did not close after terminal event")

func CountPreparedInput(ctx context.Context, prepared PreparedRequest) (int64, bool, error) {
	counter, ok := prepared.(interface {
		CountPreparedInput(context.Context) (int64, bool)
	})
	if !ok {
		return 0, false, ctx.Err()
	}
	check, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	count, available := counter.CountPreparedInput(check)
	return count, available && check.Err() == nil && count >= 0, ctx.Err()
}

type Request struct {
	CompactionOperationID string `json:"-"`

	Compaction                               bool
	CompactionConsumed, CompactionFragmented []session.Message
	// DisableProviderState fences auxiliary generations from native continuation.
	DisableProviderState bool
	ModelContextEntryID  string             `json:"-"`
	PressureAnchorReason string             `json:"-"`
	PreparationCancel    context.CancelFunc `json:"-"`

	RunID            string
	ThreadID         string
	TurnID           string
	PromptScopeID    string
	TraceID          string
	Step             int
	LogicalRequestID string
	AttemptID        string
	AttemptEpoch     int
	Attempt          int
	OverflowRetried  bool
	Provider         string
	Model            string
	Messages         []session.Message
	// A pending gateway preview retains only the system prefix and exact usage.
	PreviewUsage    *contextpolicy.Usage `json:"-"`
	EphemeralUser   *EphemeralUserMessage
	Tools           []tools.ToolDefinition
	HostedTools     []HostedToolDefinition
	RawPlan         cache.RawPlan
	Cache           cache.CachePolicy
	ContextPolicy   contextpolicy.Policy
	RequestEstimate contextpolicy.RequestEstimate
	ContextPressure contextpolicy.ContextPressure
	MaxOutputTokens int64
	Reasoning       ReasoningSelection
	TurnSurface     cache.TurnSurfaceSnapshot
	PreviousState   *State
	Labels          RequestLabels
	Prepared        PreparedRequest `json:"-"`
	PromptStore     cache.Store     `json:"-"`
}

// EphemeralUserMessage is inserted into one provider request in memory. Its
// index is relative to canonical non-system history and it has no durable ID.
type EphemeralUserMessage struct {
	Message         session.Message
	HistoryInsertAt int
}

func EphemeralUserMessageIndex(messages []session.Message, ephemeral *EphemeralUserMessage) (int, error) {
	if ephemeral == nil {
		return -1, nil
	}
	message := ephemeral.Message
	if message.Role != session.User || strings.TrimSpace(message.Content) == "" || len(message.Attachments) != 0 || len(message.References) != 0 ||
		strings.TrimSpace(message.EntryID) != "" || strings.TrimSpace(message.ParentEntryID) != "" || message.Kind != "" ||
		strings.TrimSpace(message.Reasoning) != "" || strings.TrimSpace(message.ToolCallID) != "" || strings.TrimSpace(message.ToolName) != "" || strings.TrimSpace(message.ToolArgs) != "" {
		return 0, errors.New("ephemeral provider message must be an identity-free user text message")
	}
	systemPrefix := 0
	for systemPrefix < len(messages) && messages[systemPrefix].Role == session.System {
		systemPrefix++
	}
	for index := systemPrefix; index < len(messages); index++ {
		if messages[index].Role == session.System {
			return 0, errors.New("provider messages contain a non-prefix system message")
		}
	}
	historyLength := len(messages) - systemPrefix
	if ephemeral.HistoryInsertAt < 0 || ephemeral.HistoryInsertAt > historyLength {
		return 0, fmt.Errorf("ephemeral provider message index %d is outside history length %d", ephemeral.HistoryInsertAt, historyLength)
	}
	return systemPrefix + ephemeral.HistoryInsertAt, nil
}

func MessagesWithEphemeralUser(messages []session.Message, ephemeral *EphemeralUserMessage) ([]session.Message, error) {
	index, err := EphemeralUserMessageIndex(messages, ephemeral)
	if err != nil {
		return nil, err
	}
	if ephemeral == nil {
		return session.CloneMessages(messages), nil
	}
	out := make([]session.Message, 0, len(messages)+1)
	out = append(out, session.CloneMessages(messages[:index])...)
	out = append(out, session.CloneMessage(ephemeral.Message))
	out = append(out, session.CloneMessages(messages[index:])...)
	return out, nil
}

type RequestLabels struct {
	Correlation map[string]string
	Host        map[string]string
}

// DeepSeekStateKind identifies stateless, locally verifiable Responses items.
const DeepSeekStateKind = "deepseek_responses_v1"

// Old DeepSeek records predate the canonical replay policy. The ordinary
// request has already enforced exact surface equality for those records.
func (s State) CanReplayCompaction() bool {
	return s.ReusePolicy == StateReuseCanonicalHistory || (s.ReusePolicy == StateReuseExactSurface && s.Kind == DeepSeekStateKind)
}

type StateReusePolicy string

const (
	StateReuseExactSurface     StateReusePolicy = ""
	StateReuseCanonicalHistory StateReusePolicy = "canonical_history"
)

func (policy StateReusePolicy) Valid() bool {
	return policy == StateReuseExactSurface || policy == StateReuseCanonicalHistory
}

type State struct {
	ReusePolicy StateReusePolicy  `json:"reuse_policy,omitempty"`
	Kind        string            `json:"kind,omitempty"`
	ID          string            `json:"id,omitempty"`
	Attributes  map[string]string `json:"attributes,omitempty"`
}

type HostedToolDefinition struct {
	// ReplaySafe permits repeating the entire model request after uncertain dispatch.
	ReplaySafe  bool `json:"replay_safe,omitempty"`
	Name        string
	Type        string
	Description string
	Parameters  map[string]any
	Options     map[string]any
}

type EventType string

const (
	TransportEvent   EventType = "transport"
	Delta            EventType = "delta"
	Reasoning        EventType = "reasoning"
	ToolCallStart    EventType = "tool_call_start"
	ToolCallDelta    EventType = "tool_call_delta"
	ToolCallEnd      EventType = "tool_call_end"
	ToolCalls        EventType = "tool_calls"
	Done             EventType = "done"
	Empty            EventType = "empty"
	Truncated        EventType = "truncated"
	Error            EventType = "error"
	UsageEvent       EventType = "usage"
	SourcesEvent     EventType = "sources"
	HostedToolCall   EventType = "hosted_tool_call"
	HostedToolResult EventType = "hosted_tool_result"
)

type FinishReason string

const (
	FinishUnknown       FinishReason = "unknown"
	FinishStop          FinishReason = "stop"
	FinishToolCalls     FinishReason = "tool_calls"
	FinishLength        FinishReason = "length"
	FinishContentFilter FinishReason = "content_filter"
	FinishError         FinishReason = "error"
	FinishCancelled     FinishReason = "cancelled"
)

func NormalizeFinishReason(raw string, hasToolCalls bool, truncated bool, hasText bool) (FinishReason, bool) {
	if hasToolCalls {
		return FinishToolCalls, raw == ""
	}
	if truncated {
		return FinishLength, raw == ""
	}
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "unknown":
		if hasText {
			return FinishStop, true
		}
		return FinishUnknown, true
	case "stop", "end_turn", "stop_sequence", "stop-sequence":
		return FinishStop, false
	case "tool_calls", "tool-calls", "tool_use", "tool-use", "function_call", "function-calls", "function_calls":
		return FinishToolCalls, false
	case "length", "max_tokens", "max-tokens", "max_output_tokens", "max-output-tokens":
		return FinishLength, false
	case "content_filter", "content-filter", "safety", "blocked":
		return FinishContentFilter, false
	case "error":
		return FinishError, false
	case "cancelled", "canceled", "abort", "aborted":
		return FinishCancelled, false
	default:
		if hasText {
			return FinishStop, true
		}
		return FinishUnknown, true
	}
}

func IsTerminalNaturalFinish(reason FinishReason) bool {
	return reason == FinishStop
}

type ToolCall struct {
	ID        string
	Name      string
	Args      string
	Reasoning string
}

type ToolCallStream struct {
	ID   string
	Name string
}

type HostedToolResultData struct {
	// ResultsProvided is true when the provider returned a structured result list, including an empty list.
	ResultsProvided bool                   `json:"results_provided,omitempty"`
	Text            string                 `json:"text,omitempty"`
	Results         []HostedToolResultItem `json:"results,omitempty"`
	Error           *HostedToolResultError `json:"error,omitempty"`
	Metadata        map[string]any         `json:"metadata,omitempty"`
}

type HostedToolResultItem struct {
	Title    string         `json:"title,omitempty"`
	URL      string         `json:"url,omitempty"`
	Snippet  string         `json:"snippet,omitempty"`
	Source   string         `json:"source,omitempty"`
	Metadata map[string]any `json:"metadata,omitempty"`
}

type HostedToolResultError struct {
	Code    string `json:"code,omitempty"`
	Message string `json:"message,omitempty"`
}

func (r HostedToolResultData) IsZero() bool {
	return !r.ResultsProvided && strings.TrimSpace(r.Text) == "" && len(r.Results) == 0 && r.Error == nil && len(r.Metadata) == 0
}

func (r HostedToolResultData) SummaryText() string {
	if strings.TrimSpace(r.Text) != "" {
		return r.Text
	}
	if r.Error != nil {
		if strings.TrimSpace(r.Error.Message) != "" {
			return r.Error.Message
		}
		if strings.TrimSpace(r.Error.Code) != "" {
			return "Hosted tool result error: " + r.Error.Code
		}
	}
	if len(r.Results) == 0 {
		return ""
	}
	var b strings.Builder
	for i, item := range r.Results {
		if i > 0 {
			b.WriteString("\n")
		}
		title := strings.TrimSpace(item.Title)
		if title == "" {
			title = strings.TrimSpace(item.URL)
		}
		if title == "" {
			title = "Result"
		}
		fmt.Fprintf(&b, "%d. %s", i+1, title)
		if url := strings.TrimSpace(item.URL); url != "" && url != title {
			b.WriteString("\n   URL: ")
			b.WriteString(url)
		}
		if snippet := strings.TrimSpace(item.Snippet); snippet != "" {
			b.WriteString("\n   Snippet: ")
			b.WriteString(snippet)
		}
	}
	return b.String()
}

type OutputPart struct {
	ItemID       string
	OutputIndex  int
	ContentIndex int
}

type StreamEvent struct {
	Transport      *providertransport.Observation
	OutputPart     *OutputPart
	Type           EventType
	Text           string
	ToolCallStream ToolCallStream
	ToolCalls      []ToolCall
	ToolCall       ToolCall
	HostedResult   HostedToolResultData
	Sources        []SourceRef
	Reason         string
	Usage          Usage
	ResponseID     string
	ResponseState  *State
	Err            error
}

type SourceRef = citation.Source

func ValidateState(state *State) error {
	if state != nil && !state.ReusePolicy.Valid() {
		return fmt.Errorf("unknown provider state reuse policy %q", state.ReusePolicy)
	}
	return nil
}

func CloneState(in *State) *State {
	if in == nil {
		return nil
	}
	out := *in
	if in.Attributes != nil {
		out.Attributes = make(map[string]string, len(in.Attributes))
		for key, value := range in.Attributes {
			out.Attributes[key] = value
		}
	}
	return &out
}

// StreamValidator checks provider stream invariants that the engine relies on.
// Providers may emit delta, reasoning, usage, tool call, and hosted tool events
// before exactly one terminal event. They must not emit unknown event types,
// duplicate tool call IDs, incomplete tool calls, hosted results without prior
// hosted calls, or any event after a terminal event.
type StreamValidator struct {
	terminalSeen    bool
	toolIDs         map[string]struct{}
	hostedCalls     map[string]string
	hostedDone      map[string]struct{}
	outputItems     map[string]int
	outputPositions map[int]string
	outputChannels  map[OutputPart]EventType
}

func (v *StreamValidator) Observe(ev StreamEvent) error {
	if v.terminalSeen {
		return fmt.Errorf("provider emitted %q after terminal event", ev.Type)
	}
	if part := ev.OutputPart; part != nil {
		if strings.TrimSpace(part.ItemID) == "" || part.ItemID != strings.TrimSpace(part.ItemID) || part.OutputIndex < 0 || part.ContentIndex < 0 {
			return errors.New("invalid provider output part")
		}
		if v.outputItems == nil {
			v.outputItems = map[string]int{}
			v.outputPositions = map[int]string{}
			v.outputChannels = map[OutputPart]EventType{}
		}
		if index, ok := v.outputItems[part.ItemID]; ok && index != part.OutputIndex {
			return errors.New("provider output item position changed")
		}
		if id, ok := v.outputPositions[part.OutputIndex]; ok && id != part.ItemID {
			return errors.New("provider output position has conflicting items")
		}
		v.outputItems[part.ItemID], v.outputPositions[part.OutputIndex] = part.OutputIndex, part.ItemID
		if ev.Type == Delta || ev.Type == Reasoning {
			if channel, ok := v.outputChannels[*part]; ok && channel != ev.Type {
				return errors.New("provider output part changed channel")
			}
			v.outputChannels[*part] = ev.Type
		}
	}
	switch ev.Type {
	case TransportEvent:
		if ev.Transport == nil {
			return errors.New("missing provider transport observation")
		}
		return ev.Transport.Validate()
	case Delta, Reasoning, UsageEvent, SourcesEvent:
		return nil
	case ToolCallStart, ToolCallDelta, ToolCallEnd:
		if err := ValidateToolCallStream(ev.ToolCallStream); err != nil {
			return err
		}
		return nil
	case ToolCalls:
		if v.toolIDs == nil {
			v.toolIDs = map[string]struct{}{}
		}
		for _, call := range ev.ToolCalls {
			if err := ValidateToolCall(call); err != nil {
				return err
			}
			if _, ok := v.toolIDs[call.ID]; ok {
				return fmt.Errorf("provider returned duplicate tool call id %q", call.ID)
			}
			v.toolIDs[call.ID] = struct{}{}
		}
		return nil
	case HostedToolCall, HostedToolResult:
		if err := validateToolCallIdentity(ev.ToolCall); err != nil {
			return err
		}
		if ev.Type == HostedToolCall {
			if v.hostedCalls == nil {
				v.hostedCalls = map[string]string{}
			}
			if _, ok := v.hostedCalls[ev.ToolCall.ID]; ok {
				return fmt.Errorf("provider returned duplicate hosted tool call id %q", ev.ToolCall.ID)
			}
			v.hostedCalls[ev.ToolCall.ID] = ev.ToolCall.Name
			return nil
		}
		name, ok := v.hostedCalls[ev.ToolCall.ID]
		if !ok {
			return fmt.Errorf("provider returned hosted tool result %q without a prior call", ev.ToolCall.ID)
		}
		if name != ev.ToolCall.Name {
			return fmt.Errorf("provider returned hosted tool result %q for %q after call to %q", ev.ToolCall.ID, ev.ToolCall.Name, name)
		}
		if v.hostedDone == nil {
			v.hostedDone = map[string]struct{}{}
		}
		if _, ok := v.hostedDone[ev.ToolCall.ID]; ok {
			return fmt.Errorf("provider returned duplicate hosted tool result id %q", ev.ToolCall.ID)
		}
		v.hostedDone[ev.ToolCall.ID] = struct{}{}
		return nil
	case Empty, Truncated, Done, Error:
		v.terminalSeen = true
		return nil
	default:
		return fmt.Errorf("unknown provider event type %q", ev.Type)
	}
}

func (v *StreamValidator) TerminalSeen() bool {
	return v != nil && v.terminalSeen
}

func (v *StreamValidator) Finish() error {
	if !v.TerminalSeen() {
		return ErrStreamMissingTerminal
	}
	return nil
}

func ValidateToolCall(call ToolCall) error {
	if err := validateToolCallIdentity(call); err != nil {
		return err
	}
	args := strings.TrimSpace(call.Args)
	if args == "" {
		return errors.New("provider tool call args are required")
	}
	// Syntax and schema errors belong to the Engine's bounded argument feedback.
	// Stream validation establishes identity and completeness, never execution.
	return nil
}

func validateToolCallIdentity(call ToolCall) error {
	if strings.TrimSpace(call.ID) == "" {
		return errors.New("provider tool call id is required")
	}
	if strings.TrimSpace(call.Name) == "" {
		return errors.New("provider tool call name is required")
	}
	return nil
}

func ValidateToolCallStream(call ToolCallStream) error {
	if strings.TrimSpace(call.ID) == "" {
		return errors.New("provider tool call stream id is required")
	}
	if strings.TrimSpace(call.Name) == "" {
		return errors.New("provider tool call stream name is required")
	}
	return nil
}

type Provider interface {
	Stream(context.Context, Request) (<-chan StreamEvent, error)
}

// PreparedRequest is an in-memory, single-use rendering of one exact provider
// request. Close discards an unconsumed request or releases a consumed request
// and must be idempotent.
type PreparedRequest interface {
	Stream(context.Context) (<-chan StreamEvent, error)
	TokenEstimate() TokenEstimate
	PayloadFingerprint() string
	Close() error
}

// PreparedInputTokenLimit marks prepared requests whose estimate is complete
// enough to reject the request before provider transmission.
type PreparedInputTokenLimit interface {
	EnforceInputTokenLimit() bool
}

// RequestPreparer lets a provider render and estimate the exact request that
// will be streamed. Native providers need not implement this interface.
type RequestPreparer interface {
	PrepareRequest(context.Context, Request) (PreparedRequest, error)
}

type CachePolicyNormalizer interface {
	NormalizeCachePolicy(cache.CachePolicy) (cache.CachePolicy, error)
}

type CacheRetentionDefault interface {
	DefaultCacheRetention() cache.Retention
}

type PayloadHasher interface {
	PayloadHash(Request) (string, error)
}

type EstimateConfidence string

const (
	EstimateExact        EstimateConfidence = "exact"
	EstimateApproximate  EstimateConfidence = "approximate"
	EstimateConservative EstimateConfidence = "conservative"
)

type TokenEstimateMethod = contextpolicy.EstimateMethod

const (
	TokenEstimateGenericPayload          = contextpolicy.EstimateMethodGenericPayload
	TokenEstimateProviderRenderedPayload = contextpolicy.EstimateMethodProviderRenderedPayload
	TokenEstimateOfficialPreflightCount  = contextpolicy.EstimateMethodOfficialPreflightCount
)

// TokenEstimate is a preflight request estimate. It is not provider usage and
// does not imply an official provider token-count API unless Method says so.
type TokenEstimate struct {
	Characters           *contextpolicy.ContextCharacterBreakdown `json:"characters,omitempty"`
	AttachmentTokens     int64
	Breakdown            contextpolicy.ContextBreakdown
	PrefixTokens         int64
	MessageTokens        int64
	ToolDefinitionTokens int64
	EstimatedInputTokens int64
	Source               string
	Method               TokenEstimateMethod
	Confidence           EstimateConfidence
	Coverage             TokenEstimateCoverage
}

type TokenEstimateCoverage string

const TokenEstimateCoverageComplete TokenEstimateCoverage = "complete_request"

// TokenEstimator lets an adapter estimate the fully rendered request before it
// is sent. Implementations should report the calculation Method explicitly.
type TokenEstimator interface {
	EstimateTokens(context.Context, Request) (TokenEstimate, error)
}

func GenericRequestEstimate(req Request) (TokenEstimate, error) {
	return estimateGenericInput(req)
}

func splitSystemMessages(messages []session.Message) ([]session.Message, []session.Message) {
	var prefix []session.Message
	var history []session.Message
	for _, msg := range messages {
		if msg.Role == session.System {
			prefix = append(prefix, msg)
			continue
		}
		history = append(history, msg)
	}
	return prefix, history
}

type UsageSource string

const (
	UsageNative      UsageSource = "native"
	UsageEstimated   UsageSource = "estimated"
	UsageMixed       UsageSource = "mixed"
	UsageUnknown     UsageSource = "unknown"
	UsageUnavailable UsageSource = "unavailable"
)

type Usage struct {
	Aggregated           bool                     `json:"-"`
	OutputTokensReported bool                     `json:"output_tokens_reported,omitempty"`
	Measurement          *requestmeasure.Evidence `json:"measurement,omitempty"`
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
	CacheReadTokensReported bool        `json:"cache_read_tokens_reported,omitempty"`
	CacheReadTokens         int64       `json:"cache_read_tokens,omitempty"`
	CacheWriteTokens        int64       `json:"cache_write_tokens,omitempty"`
	TotalTokens             int64       `json:"total_tokens,omitempty"`
	CostUSD                 float64     `json:"cost_usd,omitempty"`
	Source                  UsageSource `json:"source,omitempty"`
	Available               bool        `json:"available,omitempty"`
	WindowInputTokens       int64       `json:"window_input_tokens,omitempty"`
}

func (u Usage) Normalized() Usage {
	u.TotalTokens = usageaccounting.Total(u.TotalTokens, u.TotalTokensReported, u.InputTokens, u.OutputTokens, u.ReasoningTokens, u.CacheReadTokens, u.CacheWriteTokens, u.OutputIncludesReasoning)
	if u.Source == "" {
		if !u.Available && !u.InputTokensReported && !u.TotalTokensReported && u.TotalTokens == 0 && u.CostUSD == 0 {
			u.Source = UsageUnavailable
		} else {
			u.Source = UsageNative
		}
	}
	if u.Source == UsageUnavailable || u.Source == UsageUnknown {
		u.Available = false
		return u
	}
	if u.InputTokensReported || u.TotalTokensReported || u.TotalTokens > 0 || u.CostUSD > 0 || u.InputTokens > 0 || u.OutputTokens > 0 || u.WindowInputTokens > 0 || u.CacheReadTokens > 0 || u.CacheWriteTokens > 0 {
		u.Available = true
	}
	if u.WindowInputTokens <= 0 && u.Available {
		u.WindowInputTokens = u.InputTokens + u.CacheReadTokens + u.CacheWriteTokens
	}
	return u
}

func (u Usage) Add(other Usage) Usage {
	u = u.Normalized()
	other = other.Normalized()
	if !usageHasValues(u) {
		return other
	}
	if !usageHasValues(other) {
		return u
	}
	source := u.Source
	if source == "" || source == UsageUnknown {
		source = other.Source
	}
	if source == UsageUnavailable {
		source = other.Source
	}
	if other.Source != "" && other.Source != UsageUnavailable && source != other.Source {
		source = UsageMixed
	}
	return Usage{
		Aggregated:           true,
		TotalTokensReported:  true,
		OutputTokensReported: u.OutputTokensReported || other.OutputTokensReported,
		InputTokensReported:  u.InputTokensReported || other.InputTokensReported,
		InputTokenScope:      usageaccounting.CombinedInputScope(u.InputTokenScope, other.InputTokenScope),
		InputTokens:          u.InputTokens + other.InputTokens,
		OutputTokens:         u.OutputTokens + other.OutputTokens,
		ReasoningTokens:      u.ReasoningTokens + other.ReasoningTokens,
		CacheReadTokens:      u.CacheReadTokens + other.CacheReadTokens,
		CacheWriteTokens:     u.CacheWriteTokens + other.CacheWriteTokens,
		TotalTokens:          u.TotalTokens + other.TotalTokens,
		CostUSD:              u.CostUSD + other.CostUSD,
		Source:               source,
		Available:            u.Available || other.Available,
		WindowInputTokens:    u.WindowInputTokens + other.WindowInputTokens,
	}
}

func usageHasValues(u Usage) bool {
	return u.Available ||
		u.InputTokens != 0 ||
		u.OutputTokens != 0 ||
		u.ReasoningTokens != 0 ||
		u.CacheReadTokens != 0 ||
		u.CacheWriteTokens != 0 ||
		u.TotalTokens != 0 ||
		u.CostUSD != 0 ||
		u.WindowInputTokens != 0
}

// PreparedRequestReplay preserves the frozen rendering across attempts.
type PreparedRequestReplay interface {
	PrepareRetry(context.Context, Request) (PreparedRequest, error)
}

// OutputController declares transport enforcement without expanding Provider.
type OutputController interface{ OutputTokenControl() string }

// PreparedRequestOutputLimiter refits a frozen wire request without rereading input.
type PreparedRequestOutputLimiter interface {
	WithMaxOutputTokens(context.Context, int64) (PreparedRequest, error)
}
