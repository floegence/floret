package engine

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/activityview"
	"github.com/floegence/floret/v7/internal/citation"
	"github.com/floegence/floret/v7/internal/configbridge"
	"github.com/floegence/floret/v7/internal/controlstate"
	summarywriter "github.com/floegence/floret/v7/internal/engine/compaction"
	"github.com/floegence/floret/v7/internal/event"
	"github.com/floegence/floret/v7/internal/memory"
	"github.com/floegence/floret/v7/internal/provider"
	"github.com/floegence/floret/v7/internal/provider/cache"
	"github.com/floegence/floret/v7/internal/providerattempt"
	"github.com/floegence/floret/v7/internal/providerretry"
	"github.com/floegence/floret/v7/internal/providertransport"
	"github.com/floegence/floret/v7/internal/requestmeasure"
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/session/artifact"
	"github.com/floegence/floret/v7/internal/session/compaction"
	"github.com/floegence/floret/v7/internal/session/contextpolicy"
	"github.com/floegence/floret/v7/internal/toolcontext"
	"github.com/floegence/floret/v7/internal/toolinput"
	"github.com/floegence/floret/v7/observation"
	"github.com/floegence/floret/v7/tools"
)

var (
	ErrNoProgress                 = errors.New("agent loop made no progress")
	ErrDuplicateTools             = errors.New("agent loop repeated identical tool calls")
	ErrDuplicateToolCallID        = errors.New("provider returned duplicate tool call id")
	ErrProviderTruncated          = errors.New("provider output was truncated")
	ErrContentFiltered            = errors.New("provider output was content filtered")
	ErrProviderFinishError        = errors.New("provider returned error finish reason")
	ErrStopHookLoop               = errors.New("stop hook requested too many continuations")
	ErrInvalidTokenEstimate       = errors.New("provider token estimate missing source or method")
	ErrInputTokenBudgetExceeded   = errors.New("provider request exceeds input token budget")
	ErrCompactedRequestOverBudget = errors.New("compacted provider request still exceeds context budget")
	ErrInvalidContextBudget       = errors.New("invalid context budget: output reservation must be smaller than the context window")
	ErrFixedContextOverBudget     = errors.New("provider request fixed context overhead exceeds context budget")
	ErrCompactionNoop             = errors.New("context compaction is not needed")
)

type Status string

const (
	Completed Status = "completed"
	Waiting   Status = "waiting"
	Failed    Status = "failed"
	Cancelled Status = "cancelled"
)

const (
	terminalCloseGrace                = 250 * time.Millisecond
	maxCompactionConvergenceAttempts  = 4
	compactionConvergenceSafetyTokens = 256
)

type CompletionReason string

const (
	CompletionReasonNaturalStop CompletionReason = "natural_stop"
	CompletionReasonHookStop    CompletionReason = "hook_stop"
)

type ContinuationReason string

const (
	ContinueToolResults       ContinuationReason = "tool_results"
	ContinueCompaction        ContinuationReason = "compaction"
	ContinueProviderTruncated ContinuationReason = "provider_truncated"
	ContinueRetryEmpty        ContinuationReason = "retry_empty"
	ContinueNoProgress        ContinuationReason = "no_progress"
	ContinueHook              ContinuationReason = "hook"
)

type StopHook func(context.Context, StopHookContext) (StopHookResult, error)

type StopHookContext struct {
	RunID         string
	ThreadID      string
	TurnID        string
	TraceID       string
	PromptScopeID string
	Step          int

	LastAssistant   session.Message
	Messages        []session.Message
	FinishReason    provider.FinishReason
	RawFinishReason string
	FinishInferred  bool
	Metrics         RunMetrics
}

type StopHookResult struct {
	Kind     session.MessageKind
	Continue bool
	Prompt   string
	Reason   string
}

// ProviderToolSurface is detached model-visible configuration from a checkpoint.
type ProviderToolSurface struct {
	SystemPrompt          string
	ToolDefinitions       []tools.ToolDefinition
	HostedToolDefinitions []provider.HostedToolDefinition
}

type ToolSurfaceRequest struct {
	// InitialProviderSurface is the first checkpoint of this Turn, or nil before
	// the first provider checkpoint. Hosts can retain capabilities unrelated to a live policy change.
	// Mutating it cannot alter stored requests.
	InitialProviderSurface *ProviderToolSurface
	RunID                  string
	ThreadID               string
	TurnID                 string
	TraceID                string
	PromptScopeID          string
	Step                   int
	Phase                  string
	Labels                 RunLabels
	HostContext            map[string]string
}

type ToolSurface struct {
	ModelContextSnapshot *session.ModelContextSnapshot

	// RefreshProviderSurface opts into resolving system text and tool definitions
	// at each provider request. Model, reasoning, context policy and historical
	// checkpoints stay fixed. The zero value preserves the first Turn surface.
	RefreshProviderSurface bool
	Tools                  *tools.Registry
	ToolDefinitions        []tools.ToolDefinition
	HostedToolDefinitions  []provider.HostedToolDefinition
	SystemPrompt           string
	HostContext            map[string]string
	Epoch                  string
	Reason                 string
}

type ToolSurfaceProvider func(context.Context, ToolSurfaceRequest) (ToolSurface, error)

type ExecutionIdentity struct {
	RunID         string
	ThreadID      string
	TurnID        string
	TraceID       string
	PromptScopeID string
}

type EffectResultFinalizationRequest struct {
	RunID      string
	ThreadID   string
	TurnID     string
	ToolCallID string
	Message    session.Message
	FullOutput *artifact.FullOutput
}

type EffectResultFinalizationResult struct {
	Handled          bool
	Message          session.Message
	Replayed         bool
	CanonicalEntryID string
}

type EffectResultFinalizer func(context.Context, EffectResultFinalizationRequest) (EffectResultFinalizationResult, error)

type Options struct {
	CompactionPrompt     compaction.PromptOptions
	BackgroundCompaction bool
	// MessageRevisionID is read from the admitted canonical path, never a host hint.
	MessageRevisionID string
	GoalToolName      string
	Steering          *SteeringControl
	// RetrySourceEntryID is supplied only by the canonical harness retry admission.
	RetrySourceEntryID    string
	RunID                 string
	LogicalRequestID      string
	ThreadID              string
	TurnID                string
	TraceID               string
	PromptScopeID         string
	ProviderName          string
	Model                 string
	StateCompatibilityKey string
	Labels                RunLabels
	CacheNamespace        string
	CacheRetention        cache.Retention
	ContextPolicy         contextpolicy.Policy
	Reasoning             provider.ReasoningSelection

	ProviderRequestTimeoutPolicy providerattempt.RequestTimeoutPolicy

	ProviderRetryPolicy      providerretry.Policy
	MaxEmptyProviderRetries  int
	NoProgressLimit          int
	DuplicateToolLimit       int
	WallTime                 time.Duration
	MaxInputTokens           int64
	MaxTotalTokens           int64
	MaxCostUSD               float64
	MaxToolCalls             int
	HostedToolDefinitions    []provider.HostedToolDefinition
	ControlSpec              ControlSpec
	PreviousProviderState    *provider.State
	AdmitParentEvents        func(context.Context) (session.Message, error)
	AdmitHostWork            func(context.Context) (session.Message, error)
	AdmitGoalContext         func(context.Context, []session.Message) (session.Message, error)
	AdmitModelContext        func(context.Context, *session.ModelContextSnapshot) (session.Message, error)
	CommitMessages           func(context.Context, []session.Message) ([]session.Message, error)
	CommitProviderContext    func(context.Context, *provider.State, ResponseOutput, []session.Message, bool) (ProviderContextCommitResult, error)
	providerState            *runProviderState
	measuredSummarySurface   *provider.Request
	MaxLengthContinuations   int
	MaxStopHookContinuations int
	ManualCompactions        ManualCompactionSource
	ToolSurfaceProvider      ToolSurfaceProvider
	EffectBatchPreflight     tools.EffectBatchPreflight
	EffectDispatcher         tools.EffectDispatcher
	EffectResultFinalizer    EffectResultFinalizer
	ProviderRequestGate      func(context.Context) (func(), error)
	SupplementalContext      []TurnSupplementalContextItem

	toolDefinitions           []tools.ToolDefinition
	toolSurface               resolvedToolSurface
	supplementalAnchorEntryID string
}

type resolvedToolSurface struct {
	modelContextSnapshot   *session.ModelContextSnapshot
	refreshProviderSurface bool
	tools                  *tools.Registry
	toolDefinitions        []tools.ToolDefinition
	hostedToolDefinitions  []provider.HostedToolDefinition
	systemPrompt           string
	hostContext            map[string]string
	epoch                  string
	reason                 string
}

type RunLabels struct {
	Correlation map[string]string
	Host        map[string]string
}

type compactedRequestValidation struct {
	RequestEstimate      contextpolicy.RequestEstimate
	ContextPressure      contextpolicy.ContextPressure
	MessageContextUsage  contextpolicy.Usage
	FixedInputTokens     int64
	ReducibleInputTokens int64
	RequestSafeLimit     int64
}

type compactionBudgetPlan struct {
	SummaryTokens     int64
	RecentTailTokens  int64
	RecentUserTokens  int64
	RequestSafeLimit  int64
	FixedInputTokens  int64
	TargetInputTokens int64
}

type Result struct {
	UncommittedOutput  ResponseOutput
	Status             Status
	FailureOrigin      FailureOrigin
	Output             string
	Err                error
	Metrics            RunMetrics
	Messages           []session.Message
	CompletionReason   CompletionReason
	ContinuationReason ContinuationReason
	FinishReason       provider.FinishReason
	RawFinishReason    string
	FinishInferred     bool
	ControlSignal      *ControlSignal
	ProviderState      *provider.State
	ProviderStateFresh bool
}

type FailureOrigin string

const (
	FailureOriginNone         FailureOrigin = ""
	FailureOriginCancelled    FailureOrigin = "cancelled"
	FailureOriginProvider     FailureOrigin = "provider"
	FailureOriginToolDispatch FailureOrigin = "tool_dispatch"
	FailureOriginControl      FailureOrigin = "control"
	FailureOriginStorage      FailureOrigin = "storage"
	FailureOriginContract     FailureOrigin = "contract"
)

func (o FailureOrigin) Valid() bool {
	switch o {
	case FailureOriginNone, FailureOriginCancelled, FailureOriginProvider, FailureOriginToolDispatch, FailureOriginControl, FailureOriginStorage, FailureOriginContract:
		return true
	default:
		return false
	}
}

type failureOriginError struct {
	origin FailureOrigin
	err    error
}

func (e *failureOriginError) Error() string { return e.err.Error() }
func (e *failureOriginError) Unwrap() error { return e.err }

// WithFailureOrigin preserves a source classification across Engine callbacks.
func WithFailureOrigin(err error, origin FailureOrigin) error {
	return withFailureOrigin(err, origin)
}

func withFailureOrigin(err error, origin FailureOrigin) error {
	if err == nil {
		return nil
	}
	var classified *failureOriginError
	if errors.As(err, &classified) && classified.origin.Valid() && classified.origin != FailureOriginNone {
		return err
	}
	return &failureOriginError{origin: origin, err: err}
}

func failureOrigin(status Status, err error) FailureOrigin {
	if err == nil {
		return FailureOriginNone
	}
	if status == Cancelled {
		return FailureOriginCancelled
	}
	var classified *failureOriginError
	if errors.As(err, &classified) && classified.origin.Valid() && classified.origin != FailureOriginNone {
		return classified.origin
	}
	switch {
	case errors.Is(err, ErrProviderTruncated), errors.Is(err, ErrContentFiltered), errors.Is(err, ErrProviderFinishError):
		return FailureOriginProvider
	case errors.Is(err, ErrNoProgress),
		errors.Is(err, ErrDuplicateTools),
		errors.Is(err, ErrDuplicateToolCallID),
		errors.Is(err, ErrStopHookLoop),
		errors.Is(err, ErrInvalidTokenEstimate),
		errors.Is(err, ErrInputTokenBudgetExceeded),
		errors.Is(err, ErrCompactedRequestOverBudget),
		errors.Is(err, ErrFixedContextOverBudget):
		return FailureOriginContract
	default:
		if status == Failed {
			return FailureOriginContract
		}
		return FailureOriginNone
	}
}

type ContextCompactionResult struct {
	FailureOrigin FailureOrigin
	Status        Status
	Err           error
	Metrics       RunMetrics
	Messages      []session.Message
	Compaction    compaction.Result
	ProviderState *provider.State
}

type RunDecision struct {
	CompletionReason   CompletionReason
	ContinuationReason ContinuationReason
	FinishReason       provider.FinishReason
	RawFinishReason    string
	FinishInferred     bool
	Detail             string
	ControlSignal      *ControlSignal
	Metadata           map[string]any
}

type StepOutput struct {
	response        *cache.ProviderResponseRecord
	toolOrder       []toolInvocationOrder
	Sources         []citation.Source
	Text            string
	Reasoning       string
	Calls           []provider.ToolCall
	Usage           provider.Usage
	ResponseID      string
	Retry           bool
	Truncated       bool
	FinishReason    provider.FinishReason
	RawFinishReason string
	FinishInferred  bool
	ResponseState   *provider.State
	Output          ResponseOutput
}

func (output StepOutput) assistantMessages() []session.Message {
	return output.Output.assistantMessages()
}

type RunInput struct {
	PreviousAttemptEpoch  int
	RunID                 string
	ThreadID              string
	TurnID                string
	TraceID               string
	PromptScopeID         string
	Labels                RunLabels
	PreviousProviderState *provider.State
	History               []session.Message
	SupplementalContext   []TurnSupplementalContextItem
}

type TurnSupplementalContextItem struct {
	Kind      string
	Title     string
	Text      string
	Metadata  map[string]string
	Sensitive bool
	Truncated bool
}

const (
	MaxTurnSupplementalContextItems       = 128
	MaxTurnSupplementalContextKindRunes   = 128
	MaxTurnSupplementalContextTitleRunes  = 256
	MaxTurnSupplementalContextTextRunes   = 16_384
	MaxTurnSupplementalMetadataPairs      = 32
	MaxTurnSupplementalMetadataKeyBytes   = 128
	MaxTurnSupplementalMetadataValueRunes = 4_096
	MaxTurnSupplementalPayloadBytes       = 256 * 1024
)

type CompactionManager interface {
	Compact(context.Context, CompactionRequest) (compaction.Result, []session.Message, error)
}

type CompactionCommitter interface {
	CommitCompaction(context.Context, CompactionCommitRequest) (compaction.Result, []session.Message, error)
}

type CompactionCommitRequest struct {
	CompactionRequest
	Result          compaction.Result
	ActiveMessages  []session.Message
	Completion      event.Event
	RequestEstimate contextpolicy.RequestEstimate
	ContextPressure contextpolicy.ContextPressure
}

type committedCompaction struct {
	Result         compaction.Result
	ActiveMessages []session.Message
}

type CompactionRequest struct {
	SummaryInputLimit, SummaryWindow int64
	SummaryMeasurements              []summarywriter.Measurement
	SummaryCandidate                 *summarywriter.Candidate
	SummaryBase                      func() (provider.Request, error)
	SummaryProgress                  func(phase string, batch, attempt int, facts map[string]any)

	RunID                     string
	ThreadID                  string
	TurnID                    string
	TraceID                   string
	PromptScopeID             string
	Step                      int
	OperationID               string
	RequestID                 string
	Source                    string
	SupplementalAnchorEntryID string
	History                   []session.Message
	Policy                    contextpolicy.Policy
	Trigger                   compaction.Trigger
	Reason                    compaction.Reason
	Phase                     compaction.Phase
	Provider                  provider.Provider
	ProviderName              string
	Model                     string
	PreviousCompactionID      string
	PreviousGeneration        int
	PreviousWindowID          string
	PreviousSummary           string
	ContextUsage              contextpolicy.Usage
	Details                   map[string]string
}

type ManualCompactionSource interface {
	PollManualCompaction(context.Context, ManualCompactionPollRequest) (ManualCompactionRequest, bool, error)
}

type ManualCompactionPollRequest struct {
	RunID         string
	ThreadID      string
	TurnID        string
	TraceID       string
	PromptScopeID string
	Step          int
}

type ManualCompactionRequest struct {
	decision  *observation.CompactionDecision
	RequestID string
	Source    string
}

// ErrGoalContinuationUnneeded ends preparation when its Goal is no longer active.
var ErrGoalContinuationUnneeded = errors.New("goal continuation is no longer needed")

type Engine struct {
	provider         provider.Provider
	tools            *tools.Registry
	store            session.TranscriptStore
	prompt           cache.Store
	memory           *memory.Manager
	sink             event.Sink
	stopHook         StopHook
	compactor        CompactionManager
	options          Options
	attemptEpoch     int
	candidate        *summarywriter.Candidate
	candidateHistory cache.ProviderRequestRecord
}

type turnState struct {
	activeMessages       []session.Message // Borrowed within run. Only end publishes a separate result slice.
	validationCorrection validationCorrectionEpisode
}

type Config struct {
	Provider     provider.Provider
	Tools        *tools.Registry
	Store        session.TranscriptStore
	Prompt       cache.Store
	SystemPrompt string
	Sink         event.Sink
	StopHook     StopHook
	Compactor    CompactionManager
	Options      Options
}

func New(cfg Config) (*Engine, error) {
	if cfg.Provider == nil {
		return nil, errors.New("provider is required")
	}
	if cfg.Store == nil {
		cfg.Store = session.NewMemoryStore()
	}
	if cfg.Prompt == nil {
		cfg.Prompt = cache.NewMemoryStore()
	}
	mem := &memory.Manager{SystemPrompt: cfg.SystemPrompt}
	if cfg.Tools == nil {
		cfg.Tools = tools.NewRegistry()
	}
	cfg.Options = normalizeOptions(cfg.Options)
	cfg.Options.toolDefinitions = cloneProviderToolDefinitions(cfg.Tools.Definitions())
	if err := validateConfiguredTools(cfg.Options.toolDefinitions, cfg.Options.HostedToolDefinitions, false); err != nil {
		return nil, err
	}
	return &Engine{
		provider:  cfg.Provider,
		tools:     cfg.Tools,
		store:     cfg.Store,
		prompt:    cfg.Prompt,
		memory:    mem,
		sink:      cfg.Sink,
		stopHook:  cfg.StopHook,
		compactor: cfg.Compactor,
		options:   cloneOptions(cfg.Options),
	}, nil
}

func (e *Engine) Options() Options {
	if e == nil {
		return Options{}
	}
	return cloneOptions(e.options)
}

func (e *Engine) WithOptions(options Options) (*Engine, error) {
	if e == nil {
		return nil, errors.New("engine is required")
	}
	options = normalizeOptions(options)
	options.toolDefinitions = registryDefinitions(e.tools)
	if err := validateConfiguredTools(options.toolDefinitions, options.HostedToolDefinitions, false); err != nil {
		return nil, err
	}
	next := *e
	next.options = cloneOptions(options)
	return &next, nil
}

// SetSink replaces the event sink for subsequent runs. It is a host wiring
// hook and must not be called concurrently with an active Run or RunTurn.
func (e *Engine) SetSink(sink event.Sink) {
	if e == nil {
		return
	}
	e.sink = sink
}

// SetStopHook replaces the stop hook for subsequent runs. It is a host wiring
// hook and must not be called concurrently with an active Run or RunTurn.
func (e *Engine) SetStopHook(hook StopHook) {
	if e == nil {
		return
	}
	e.stopHook = hook
}

type LocalCompactionManager struct {
	Generator compaction.SummaryGenerator
	Now       func() time.Time
}

func (m LocalCompactionManager) Compact(ctx context.Context, req CompactionRequest) (compaction.Result, []session.Message, error) {
	if m.Generator == nil {
		return compaction.Result{}, nil, errors.New("local compaction manager requires summary generator")
	}
	now := time.Now()
	if m.Now != nil {
		now = m.Now()
	}
	prep, err := compaction.Prepare(ctx, compaction.Request{
		CompactionID:              "",
		SupplementalAnchorEntryID: req.SupplementalAnchorEntryID,
		OperationID:               req.OperationID,
		RequestID:                 req.RequestID,
		Source:                    req.Source,
		PreviousCompactionID:      req.PreviousCompactionID,
		PreviousGeneration:        req.PreviousGeneration,
		PreviousWindowID:          req.PreviousWindowID,
		PreviousSummary:           req.PreviousSummary,
		History:                   req.History,
		Policy:                    req.Policy,
		Trigger:                   req.Trigger,
		Reason:                    req.Reason,
		Phase:                     req.Phase,
		Step:                      req.Step,
		Details:                   req.Details,
		Now:                       now,
	}, m.Generator)
	if err != nil {
		return compaction.Result{}, nil, err
	}
	return prep.Result, prep.ActiveMessages, nil
}

func (e *Engine) Run(ctx context.Context, userText string) Result {
	runner, err := e.runner(e.store, e.options)
	if err != nil {
		return Result{Status: Failed, FailureOrigin: FailureOriginContract, Err: err}
	}
	return runner.run(ctx, userText, nil)
}

func (e *Engine) RunTurn(ctx context.Context, input RunInput) Result {
	opts := optionsForRunInput(e.options, input)
	if input.RunID != "" {
		opts.RunID = input.RunID
	}
	if input.ThreadID != "" {
		opts.ThreadID = input.ThreadID
	}
	if input.TurnID != "" {
		opts.TurnID = input.TurnID
	}
	if input.TraceID != "" {
		opts.TraceID = input.TraceID
	}
	if !input.Labels.isZero() {
		opts.Labels = cloneRunLabels(input.Labels)
	}
	if input.PreviousProviderState != nil {
		opts.PreviousProviderState = provider.CloneState(input.PreviousProviderState)
	}
	if len(input.SupplementalContext) > 0 {
		opts.SupplementalContext = cloneTurnSupplementalContext(input.SupplementalContext)
	}
	normalizedSupplemental, err := NormalizeAndValidateTurnSupplementalContext(opts.SupplementalContext)
	if err != nil {
		return Result{Status: Failed, FailureOrigin: FailureOriginContract, Err: err}
	}
	opts.SupplementalContext = normalizedSupplemental
	opts = normalizeOptions(opts)
	store, active := session.NewTurnTranscript(opts.RunID, stableHistory(opts.RunID, input.History))
	runner, err := e.runner(store, opts)
	if err != nil {
		return Result{Status: Failed, FailureOrigin: FailureOriginContract, Err: err}
	}
	runner.attemptEpoch = input.PreviousAttemptEpoch
	return runner.run(ctx, "", active)
}

func (e *Engine) CompactContext(ctx context.Context, input RunInput, manual ManualCompactionRequest) (result ContextCompactionResult) {
	defer func() {
		if isExecutionCancellation(ctx, result.Err) {
			result.Status = Cancelled
		}
		if result.Err != nil && result.FailureOrigin == FailureOriginNone {
			result.FailureOrigin = failureOrigin(result.Status, result.Err)
			if result.FailureOrigin == FailureOriginNone {
				result.FailureOrigin = FailureOriginProvider
			}
		}
	}()
	store := session.NewMemoryStore()
	opts := optionsForRunInput(e.options, input)
	if input.RunID != "" {
		opts.RunID = input.RunID
	}
	if input.ThreadID != "" {
		opts.ThreadID = input.ThreadID
	}
	if input.TurnID != "" {
		opts.TurnID = input.TurnID
	}
	if input.TraceID != "" {
		opts.TraceID = input.TraceID
	}
	if !input.Labels.isZero() {
		opts.Labels = cloneRunLabels(input.Labels)
	}
	if input.PreviousProviderState != nil {
		opts.PreviousProviderState = provider.CloneState(input.PreviousProviderState)
	}
	opts = normalizeOptions(opts)
	if input.TurnID == "" {
		opts.TurnID = ""
	}
	if len(input.History) > 0 {
		history := stableHistory(opts.RunID, input.History)
		if err := store.AppendTranscript(opts.RunID, history...); err != nil {
			return ContextCompactionResult{Status: Failed, Err: err}
		}
	}
	runner, err := e.runner(store, opts)
	if err != nil {
		return ContextCompactionResult{Status: Failed, Err: err}
	}
	runner.attemptEpoch = input.PreviousAttemptEpoch
	return runner.compactContext(ctx, manual)
}

func optionsForRunInput(base Options, input RunInput) Options {
	opts := base
	previousPromptScopeID := opts.PromptScopeID
	switch {
	case strings.TrimSpace(input.PromptScopeID) != "":
		opts.PromptScopeID = input.PromptScopeID
	case strings.TrimSpace(input.ThreadID) != "":
		opts.PromptScopeID = input.ThreadID
	case strings.TrimSpace(input.RunID) != "" && strings.TrimSpace(opts.ThreadID) == "":
		opts.PromptScopeID = input.RunID
	}
	if opts.PromptScopeID != previousPromptScopeID && opts.CacheNamespace == cache.DefaultNamespace(previousPromptScopeID, opts.ProviderName, opts.Model) {
		opts.CacheNamespace = ""
	}
	return opts
}

func (e *Engine) runner(store session.TranscriptStore, opts Options) (*Engine, error) {
	if e.provider == nil {
		return nil, errors.New("provider is required")
	}
	if store == nil {
		store = session.NewMemoryStore()
	}
	prompt := e.prompt
	if prompt == nil {
		prompt = cache.NewMemoryStore()
	}
	mem := e.memory
	if mem == nil {
		mem = &memory.Manager{}
	}
	registry := e.tools
	if registry == nil {
		registry = tools.NewRegistry()
	}
	opts = normalizeOptions(opts)
	opts.toolDefinitions = cloneProviderToolDefinitions(registry.Definitions())
	if err := validateConfiguredTools(opts.toolDefinitions, opts.HostedToolDefinitions, false); err != nil {
		return nil, err
	}
	turnSurfaceID := opts.TurnID
	if turnSurfaceID == "" {
		turnSurfaceID = opts.RunID
	}
	prompt = cache.NewExecutionStore(prompt, opts.PromptScopeID, turnSurfaceID)
	return &Engine{
		provider:  e.provider,
		tools:     registry,
		store:     store,
		prompt:    prompt,
		memory:    mem,
		sink:      e.sink,
		stopHook:  e.stopHook,
		compactor: e.compactor,
		options:   cloneOptions(opts),
	}, nil
}

func (e *Engine) run(ctx context.Context, userText string, activeHistory []session.Message) (result Result) {
	state := &turnState{}
	opts := normalizeOptions(e.options)
	owner := &runProviderState{state: provider.CloneState(opts.PreviousProviderState), commit: opts.CommitProviderContext}
	opts.providerState = owner
	var pendingOutput ResponseOutput
	var pendingResponse *cache.ProviderResponseRecord
	persistResponse := func() error {
		if pendingResponse == nil {
			return nil
		}
		record := *pendingResponse
		pendingResponse = nil
		return e.prompt.AppendProviderResponse(context.WithoutCancel(ctx), record)
	}
	defer func() {
		if err := persistResponse(); err != nil {
			result.Status, result.FailureOrigin = Failed, FailureOriginStorage
			result.Err = errors.Join(result.Err, err)
		}
	}()
	defer func() {
		result.UncommittedOutput = pendingOutput
		result.ProviderState, result.ProviderStateFresh = provider.CloneState(owner.state), owner.fresh
	}()
	if err := provider.ValidateState(owner.state); err != nil {
		owner.state = nil
		return Result{Status: Failed, FailureOrigin: FailureOriginContract, Err: err}
	}
	if len(opts.SupplementalContext) > 0 {
		owner.state = nil
	}
	if owner.state == nil {
		if err := owner.clear(ctx); err != nil {
			if isContextCancellation(err) {
				return Result{Status: Cancelled, FailureOrigin: FailureOriginCancelled, Err: err}
			}
			return Result{Status: Failed, FailureOrigin: FailureOriginStorage, Err: err}
		}
	}
	if opts.WallTime > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, opts.WallTime)
		defer cancel()
	}
	var err error
	opts, err = e.resolveToolSurface(ctx, opts, 0, "init")
	if err != nil {
		if isContextCancellation(err) {
			return Result{Status: Cancelled, FailureOrigin: FailureOriginCancelled, Err: err}
		}
		return Result{Status: Failed, FailureOrigin: FailureOriginContract, Err: err}
	}
	if err := validateConfiguredTools(opts.toolDefinitions, opts.HostedToolDefinitions, false); err != nil {
		return Result{Status: Failed, FailureOrigin: FailureOriginContract, Err: err}
	}
	supplementalTurn := len(opts.SupplementalContext) > 0
	if activeHistory == nil {
		activeHistory, err = e.store.Transcript(opts.RunID)
	}
	if err != nil {
		return Result{Status: Failed, FailureOrigin: FailureOriginStorage, Err: err}
	}
	if userText != "" {
		msg := e.stableMessage(opts.RunID, session.Message{Role: session.User, Content: userText})
		if waitingCall, ok := trailingWaitingControlCall(activeHistory); ok {
			msg = e.stableMessage(opts.RunID, session.Message{
				Role: session.Tool, Content: userText, ToolCallID: waitingCall.ToolCallID, ToolName: waitingCall.ToolName,
				ToolResult: &session.ToolResultView{Status: "success"},
			})
		}
		if err := e.store.AppendTranscript(opts.RunID, msg); err != nil {
			return Result{Status: Failed, FailureOrigin: FailureOriginStorage, Err: err}
		}
		activeHistory = append(activeHistory, msg)
	}
	var output string
	emptyRetries := 0
	noProgress := 0
	lengthContinuations := 0
	stopHookContinuations := 0
	compactionFailures := 0
	var repeats toolRepeatGuard
	// The effect identity is scoped to the run, including across compaction.
	// Committing a second invocation first would leave an unpaired tool call
	// when the effect store rejects its conflicting fingerprint.
	effectCalls := make(map[string]bool)
	started := time.Now()
	metrics := RunMetrics{}
	state.activeMessages = activeHistory
	applyMessages := func(messages []session.Message) error {
		for _, message := range messages {
			message = stableMessageAt(opts.RunID, len(activeHistory), message)
			if err := e.store.AppendTranscript(opts.RunID, message); err != nil {
				return err
			}
			activeHistory = append(activeHistory, message)
			state.activeMessages = activeHistory
			if opts.CommitProviderContext == nil {
				result, ok, err := controlstate.ResultMessage(message)
				if err != nil {
					return err
				}
				if ok {
					if err := e.store.AppendTranscript(opts.RunID, result); err != nil {
						return err
					}
					activeHistory = append(activeHistory, result)
					state.activeMessages = activeHistory
				}
			}
		}
		return nil
	}
	commitMessages := func(messages ...session.Message) error {
		if opts.CommitMessages != nil {
			var err error
			messages, err = opts.CommitMessages(ctx, messages)
			if err != nil {
				return err
			}
		}
		return applyMessages(messages)
	}
	commitOutput := func(responseState *provider.State, output ResponseOutput, calls []session.Message) error {
		committed, err := owner.complete(ctx, responseState, output, calls, supplementalTurn)
		if err != nil {
			return err
		}
		pendingOutput = ResponseOutput{}
		if err := applyMessages(committed.Messages); err != nil {
			return err
		}
		return committed.NotificationErr
	}
	if supplementalTurn {
		opts.supplementalAnchorEntryID = currentTurnUserEntryID(activeHistory)
		if opts.supplementalAnchorEntryID == "" {
			return Result{Status: Failed, FailureOrigin: FailureOriginContract, Err: errors.New("supplemental context requires a current user message with durable identity")}
		}
	}
	pressureTracker := NewContextPressureTracker(opts.PromptScopeID)
	if opts.BackgroundCompaction {
		defer e.finishSummaryCandidate(opts)
	}
	if !supplementalTurn {
		if err := e.restorePressureAnchor(ctx, pressureTracker, opts); err != nil {
			if isExecutionCancellation(ctx, err) {
				return Result{Status: Cancelled, FailureOrigin: FailureOriginCancelled, Err: err}
			}
			return Result{Status: Failed, FailureOrigin: FailureOriginStorage, Err: err}
		}
	}

	rootCtx := ctx
steps:
	for step := 1; ; step++ {
		ctx = rootCtx
		if opts.Steering != nil {
			var history []session.Message
			ctx, history, err = opts.Steering.Begin(rootCtx, nil)
			if err != nil {
				return e.end(state, opts, step, Failed, output, withFailureOrigin(err, FailureOriginStorage), metrics, started, RunDecision{})
			}
			if history != nil {
				if owner.state == nil || owner.state.ReusePolicy != provider.StateReuseCanonicalHistory || !cache.ExtendsCanonicalHistory(activeHistory, history) {
					if err := owner.clear(rootCtx); err != nil {
						return e.end(state, opts, step, Failed, output, withFailureOrigin(err, FailureOriginStorage), metrics, started, RunDecision{})
					}
				}
				activeHistory = history
				state.activeMessages = history
				noProgress, emptyRetries = 0, 0
				repeats = toolRepeatGuard{}
			}
		}
		opts.PreviousProviderState = provider.CloneState(owner.state)
		if supplementalTurn {
			opts.PreviousProviderState = nil
		}
		if ctx.Err() != nil {
			return e.end(state, opts, step, Cancelled, output, ctx.Err(), metrics, started, RunDecision{})
		}
		metrics.Steps = step
		e.emit(opts, event.Event{Type: event.StepStart, TraceID: opts.TraceID, RunID: opts.RunID, ThreadID: opts.ThreadID, Step: step, Provider: opts.ProviderName, Model: opts.Model})
		opts, err = e.resolveToolSurface(ctx, opts, step, "provider_request")
		if err != nil {
			if isContextCancellation(err) {
				if opts.Steering != nil && rootCtx.Err() == nil && ctx.Err() != nil && opts.Steering.CanContinue(err) {
					continue
				}
				return e.end(state, opts, step, Cancelled, output, err, metrics, started, RunDecision{})
			}
			return e.end(state, opts, step, Failed, output, withFailureOrigin(err, FailureOriginContract), metrics, started, RunDecision{})
		}
		if err := validateConfiguredTools(opts.toolDefinitions, opts.HostedToolDefinitions, false); err != nil {
			return e.end(state, opts, step, Failed, output, err, metrics, started, RunDecision{})
		}
		if opts.AdmitGoalContext != nil {
			message, goalErr := opts.AdmitGoalContext(ctx, activeHistory)
			if errors.Is(goalErr, ErrGoalContinuationUnneeded) {
				if opts.Steering != nil {
					if again, reviewErr := opts.Steering.review(rootCtx, ""); reviewErr != nil {
						return e.end(state, opts, step, Failed, output, reviewErr, metrics, started, RunDecision{})
					} else if again {
						continue steps
					}
					sealed, sealErr := opts.Steering.Finish(rootCtx, false)
					if sealErr != nil {
						return e.end(state, opts, step, Failed, output, withFailureOrigin(sealErr, FailureOriginStorage), metrics, started, RunDecision{})
					}
					if !sealed {
						continue steps
					}
				}
				return e.end(state, opts, step, Completed, output, nil, metrics, started, RunDecision{})
			}
			if goalErr != nil {
				return e.end(state, opts, step, Failed, output, withFailureOrigin(goalErr, FailureOriginStorage), metrics, started, RunDecision{})
			}
			if message.EntryID != "" {
				if goalErr = e.store.AppendTranscript(opts.RunID, message); goalErr != nil {
					return e.end(state, opts, step, Failed, output, goalErr, metrics, started, RunDecision{})
				}
				activeHistory = append(activeHistory, message)
			}
		}
		beforeParentEvents := len(activeHistory)
		activeHistory, err = e.admitParentEvents(ctx, opts, activeHistory)
		if err != nil {
			return e.end(state, opts, step, Failed, output, err, metrics, started, RunDecision{})
		}
		if len(activeHistory) > beforeParentEvents {
			repeats = toolRepeatGuard{}
		}
		if opts.AdmitHostWork != nil {
			message, admitErr := opts.AdmitHostWork(ctx)
			if admitErr != nil {
				return e.end(state, opts, step, Failed, output, withFailureOrigin(admitErr, FailureOriginStorage), metrics, started, RunDecision{})
			}
			if message.EntryID != "" {
				if err := e.store.AppendTranscript(opts.RunID, message); err != nil {
					return e.end(state, opts, step, Failed, output, err, metrics, started, RunDecision{})
				}
				activeHistory = append(activeHistory, message)
				repeats = toolRepeatGuard{}
			}
		}
		activeHistory, err = e.admitModelContext(ctx, opts, activeHistory)
		if err != nil {
			return e.end(state, opts, step, Failed, output, err, metrics, started, RunDecision{})
		}
		req, preparedHistory, compacted, err := e.prepareOrdinaryRequest(ctx, opts, step, activeHistory, pressureTracker, &metrics, &compactionFailures)
		if err != nil {
			if isExecutionCancellation(ctx, err) {
				if opts.Steering != nil && rootCtx.Err() == nil && ctx.Err() != nil && opts.Steering.CanContinue(err) {
					continue
				}
				return e.end(state, opts, step, Cancelled, output, err, metrics, started, RunDecision{})
			}
			return e.end(state, opts, step, Failed, output, err, metrics, started, RunDecision{})
		}
		activeHistory = preparedHistory
		state.activeMessages = activeHistory
		if compacted {
			noProgress = 0
			repeats = toolRepeatGuard{}
		}
		if opts.BackgroundCompaction && e.candidate == nil && !supplementalTurn && !compacted {
			e.startSummaryCandidate(ctx, opts, activeHistory, req)
		}
		var stepOutput StepOutput
		var providerLatency int64
		var overflowCompacted bool
		req, activeHistory, stepOutput, providerLatency, overflowCompacted, err = e.sendOrdinaryProviderRequest(ctx, opts, step, req, activeHistory, pressureTracker, &metrics, &compactionFailures)
		pendingOutput = stepOutput.Output
		state.activeMessages = activeHistory
		if overflowCompacted {
			noProgress = 0
			repeats = toolRepeatGuard{}
		}
		attemptMetadata := providerAttemptMetadata(req)
		if err != nil {
			if ctx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
				if opts.Steering != nil && rootCtx.Err() == nil && ctx.Err() != nil && opts.Steering.CanContinue(err) {
					continue
				}
				return e.end(state, opts, step, Cancelled, output, err, metrics, started, RunDecision{})
			}
			return e.end(state, opts, step, Failed, output, withFailureOrigin(err, FailureOriginProvider), metrics, started, RunDecision{})
		}
		if opts.Steering != nil && rootCtx.Err() == nil && ctx.Err() != nil {
			// A superseded result is still a completed provider attempt, but must not anchor pressure.
			if !supplementalTurn {
				if err := e.prompt.AppendProviderResponse(rootCtx, *stepOutput.response); err != nil {
					return e.end(state, opts, step, Failed, output, withFailureOrigin(err, FailureOriginStorage), metrics, started, RunDecision{})
				}
			}
			continue
		}
		stepText := stepOutput.Text
		calls := stepOutput.Calls
		if len(calls) == 0 {
			for _, invocation := range stepOutput.toolOrder {
				if invocation.hosted {
					repeats = toolRepeatGuard{}
					break
				}
			}
		}
		usage := stepOutput.Usage
		metrics.AddUsage(usage)
		normalizedUsage := usage.Normalized()
		providerHistory, _, _ := session.ProjectProviderHistory(activeHistory, "")
		nativePressure, pressureAnchor := pressureTracker.ObserveSuccess(req, providerHistory, usage, stepOutput.ResponseID)
		if err := persistResponse(); err != nil {
			return e.end(state, opts, step, Failed, output, withFailureOrigin(err, FailureOriginStorage), metrics, started, RunDecision{})
		}
		responseRecord := *stepOutput.response
		responseRecord.Measurement = normalizedUsage.Measurement
		responseRecord.NativePressure = nativePressure
		if !supplementalTurn {
			pendingResponse = &responseRecord
		}
		e.emit(opts, event.Event{Type: event.ProviderUsage, TraceID: opts.TraceID, RunID: opts.RunID, ThreadID: opts.ThreadID, Step: step, Provider: opts.ProviderName, Model: opts.Model, Metrics: normalizedUsage, Metadata: attemptEventMetadata(req, providerUsageContextStatus(req, normalizedUsage, nativePressure))})
		decision := RunDecision{FinishReason: stepOutput.FinishReason, RawFinishReason: stepOutput.RawFinishReason, FinishInferred: stepOutput.FinishInferred}
		if stepOutput.FinishReason != "" {
			e.emit(opts, event.Event{Type: event.ProviderFinish, TraceID: opts.TraceID, RunID: opts.RunID, ThreadID: opts.ThreadID, Step: step, Provider: opts.ProviderName, Model: opts.Model, FinishReason: string(stepOutput.FinishReason), RawFinishReason: stepOutput.RawFinishReason, FinishInferred: stepOutput.FinishInferred, Metadata: attemptMetadata})
		}
		if budgetErr := e.checkBudget(opts, metrics, step); budgetErr != nil {
			return e.end(state, opts, step, Failed, output, budgetErr, metrics, started, decision)
		}
		if stepOutput.FinishReason == provider.FinishContentFilter {
			return e.end(state, opts, step, Failed, output, ErrContentFiltered, metrics, started, decision)
		}
		if stepOutput.FinishReason == provider.FinishError {
			return e.end(state, opts, step, Failed, output, ErrProviderFinishError, metrics, started, decision)
		}
		if stepOutput.FinishReason == provider.FinishCancelled {
			return e.end(state, opts, step, Cancelled, output, context.Canceled, metrics, started, decision)
		}
		recordCommittedMeasurement := func() error {
			if supplementalTurn {
				return nil
			}
			responseRecord.MeasurementCommitted = true
			responseRecord.PressureAnchor = pressureAnchor
			if !stepOutput.FinishInferred && !stepOutput.Truncated && !stepOutput.Retry && stepOutput.FinishReason != provider.FinishLength {
				committedHistory, _, _ := session.ProjectProviderHistory(activeHistory, "")
				if anchor := pressureTracker.ObserveCommittedResponse(req, committedHistory, usage, stepOutput.ResponseID); anchor.InputMeasurementQualified {
					responseRecord.PressureAnchor = anchor
				}
			}
			return persistResponse()
		}
		stepReasoning := stepOutput.Reasoning
		if stepText != "" {
			output += stepText
			noProgress = 0
		}
		if len(calls) == 0 {
			if err := commitOutput(stepOutput.ResponseState, stepOutput.Output, nil); err != nil {
				if opts.Steering != nil && rootCtx.Err() == nil && ctx.Err() != nil && isContextCancellation(err) {
					continue
				}
				return e.end(state, opts, step, Failed, output, withFailureOrigin(err, FailureOriginStorage), metrics, started, decision)
			}
			if err := recordCommittedMeasurement(); err != nil {
				return e.end(state, opts, step, Failed, output, withFailureOrigin(err, FailureOriginStorage), metrics, started, decision)
			}
		}
		if stepOutput.Truncated || stepOutput.FinishReason == provider.FinishLength {
			lengthContinuations++
			if lengthContinuations > opts.MaxLengthContinuations {
				return e.end(state, opts, step, Failed, output, ErrProviderTruncated, metrics, started, decision)
			}
			state.activeMessages = activeHistory
			decision.ContinuationReason = ContinueProviderTruncated
			e.emitStepEnd(opts, step, providerLatency, 0, usage, len(calls), decision)
			continue
		}
		if stepOutput.Retry {
			emptyRetries++
			if emptyRetries > opts.MaxEmptyProviderRetries {
				return e.end(state, opts, step, Failed, output, withFailureOrigin(errors.New("provider returned empty output"), FailureOriginProvider), metrics, started, decision)
			}
			metrics.Retries++
			e.emit(opts, event.Event{Type: event.ProviderRetry, TraceID: opts.TraceID, RunID: opts.RunID, ThreadID: opts.ThreadID, Step: step, Provider: opts.ProviderName, Model: opts.Model, Message: "empty provider output", Metadata: attemptMetadata})
			decision.ContinuationReason = ContinueRetryEmpty
			e.emitStepEnd(opts, step, providerLatency, 0, usage, len(calls), decision)
			continue
		}
		emptyRetries = 0
		lengthContinuations = 0
		if stepText == "" && len(calls) == 0 {
			noProgress++
			if noProgress >= opts.NoProgressLimit {
				return e.end(state, opts, step, Failed, output, ErrNoProgress, metrics, started, decision)
			}
		}
		if len(calls) == 0 {
			if (stepText != "" || stepReasoning != "") && provider.IsTerminalNaturalFinish(stepOutput.FinishReason) {
				hook, err := e.applyStopHook(ctx, opts, step, session.Message{Role: session.Assistant, Content: stepText, Reasoning: stepReasoning}, metrics, stepOutput)
				if err != nil {
					if isContextCancellation(err) {
						if opts.Steering != nil && rootCtx.Err() == nil && ctx.Err() != nil && opts.Steering.CanContinue(err) {
							continue
						}
						return e.end(state, opts, step, Cancelled, output, err, metrics, started, decision)
					}
					return e.end(state, opts, step, Failed, output, withFailureOrigin(err, FailureOriginContract), metrics, started, decision)
				}
				if hook.Continue {
					stopHookContinuations++
					if stopHookContinuations > opts.MaxStopHookContinuations {
						return e.end(state, opts, step, Failed, output, ErrStopHookLoop, metrics, started, decision)
					}
					prompt := strings.TrimSpace(hook.Prompt)
					if prompt == "" {
						prompt = "Continue the task and address the remaining pending work."
					}
					msg := stableMessageAt(opts.RunID, len(activeHistory), session.Message{Role: session.User, Kind: hook.Kind, Content: prompt})
					if err := commitMessages(msg); err != nil {
						return e.end(state, opts, step, Failed, output, withFailureOrigin(err, FailureOriginStorage), metrics, started, decision)
					}
					decision.ContinuationReason = ContinueHook
					decision.Detail = strings.TrimSpace(hook.Reason)
					e.emit(opts, event.Event{Type: event.ContextContinue, TraceID: opts.TraceID, RunID: opts.RunID, ThreadID: opts.ThreadID, Step: step, Provider: opts.ProviderName, Model: opts.Model, Message: prompt, Metadata: map[string]any{"message_kind": string(hook.Kind)}, ContinuationReason: string(ContinueHook), Result: decision.Detail})
					e.emitStepEnd(opts, step, providerLatency, 0, usage, 0, decision)
					continue
				}
				if opts.Steering != nil {
					again, reviewErr := opts.Steering.review(ctx, stepText)
					if rootCtx.Err() != nil {
						return e.end(state, opts, step, Cancelled, output, rootCtx.Err(), metrics, started, decision)
					}
					if ctx.Err() != nil && opts.Steering.CanContinue != nil && opts.Steering.CanContinue(reviewErr) {
						continue steps
					}
					if reviewErr != nil {
						return e.end(state, opts, step, Failed, output, withFailureOrigin(reviewErr, FailureOriginContract), metrics, started, decision)
					}
					if again {
						decision.ContinuationReason = ContinueHook
						e.emitStepEnd(opts, step, providerLatency, 0, usage, 0, decision)
						continue steps
					}
				}
				decision.CompletionReason = CompletionReasonNaturalStop
				e.emitStepEnd(opts, step, providerLatency, 0, usage, 0, decision)
				if opts.Steering != nil {
					sealed, sealErr := opts.Steering.Finish(rootCtx, false)
					if sealErr != nil {
						return e.end(state, opts, step, Failed, output, withFailureOrigin(sealErr, FailureOriginStorage), metrics, started, decision)
					}
					if !sealed {
						continue steps
					}
				}
				return e.end(state, opts, step, Completed, output, nil, metrics, started, decision)
			}
			decision.ContinuationReason = ContinueNoProgress
			e.emitStepEnd(opts, step, providerLatency, 0, usage, 0, decision)
			continue
		}
		if err := validateToolCalls(calls); err != nil {
			return e.end(state, opts, step, Failed, output, err, metrics, started, decision)
		}
		classifiedCalls := classifyToolCalls(opts.ControlSpec, calls)
		controlCalls := classifiedCalls.Control
		var activeToolRegistry *tools.Registry
		var toolRunOptions tools.DispatchOptions
		callActivities := map[string]*tools.ActivityPresentation{}
		projectedCallBatchMetadata := map[string]map[string]any{}
		var projectedSignal *ControlSignal
		var projectedSignalErr error
		validationErrors := map[string]error{}
		if len(controlCalls) > 0 {
			for _, call := range controlCalls {
				validationErr := validateModelToolArguments(opts.ControlSpec.Definitions, call, opts.ControlSpec.inputName)
				if len(classifiedCalls.Ordinary) > 0 {
					validationErr = errors.New("submit the control call separately after receiving the ordinary tool results")
				}
				if validationErr == nil && len(controlCalls) > 1 {
					validationErr = errors.New("submit exactly one control call per response")
				}
				if validationErr != nil {
					validationErrors[call.ID] = validationErr
				}
			}
			if len(validationErrors) == 0 {
				signal, ok, signalErr := controlSignal(opts.ControlSpec, controlCalls, controlProjectionContext{StepText: stepText})
				if signalErr != nil {
					failed := failedControlSignal(controlCalls[0])
					projectedSignal = &failed
					projectedSignalErr = signalErr
				} else if ok {
					if len(signal.Labels) == 0 {
						signal.Labels = observabilityLabels(opts.Labels)
					}
					projectedSignal = signal
				}
			}
		}
		if len(classifiedCalls.Ordinary) > 0 {
			opts, err = e.resolveToolSurface(ctx, opts, step, "tool_dispatch")
			if err != nil {
				if isContextCancellation(err) {
					if opts.Steering != nil && rootCtx.Err() == nil && ctx.Err() != nil && opts.Steering.CanContinue(err) {
						continue
					}
					return e.end(state, opts, step, Cancelled, output, err, metrics, started, decision)
				}
				return e.end(state, opts, step, Failed, output, withFailureOrigin(err, FailureOriginContract), metrics, started, decision)
			}
			if err := validateConfiguredTools(opts.toolDefinitions, opts.HostedToolDefinitions, false); err != nil {
				return e.end(state, opts, step, Failed, output, err, metrics, started, decision)
			}
			activeToolRegistry = opts.toolSurface.tools
			if activeToolRegistry == nil {
				activeToolRegistry = e.tools
			}
			if activeToolRegistry == nil {
				activeToolRegistry = tools.NewRegistry()
			}
			toolRunOptions = tools.DispatchOptions{
				RunID:         identity.RunID(opts.RunID),
				ThreadID:      identity.ThreadID(opts.ThreadID),
				TurnID:        identity.TurnID(opts.TurnID),
				PromptScopeID: identity.PromptScopeID(opts.PromptScopeID),
				Step:          step,
				Labels:        observabilityLabels(opts.Labels),
				HostContext:   opts.toolSurface.hostContext,
				DispatchStarted: func(start tools.DispatchStart) {
					e.emit(opts, event.Event{
						Type:     event.ToolDispatchStarted,
						TraceID:  opts.TraceID,
						RunID:    opts.RunID,
						ThreadID: opts.ThreadID,
						Step:     step,
						Provider: opts.ProviderName,
						Model:    opts.Model,
						ToolID:   start.CallID,
						ToolName: start.Name,
						ToolKind: "local",
						Args:     start.RawArgs,
						Activity: callActivities[start.CallID],
						Metadata: mergeAnyMetadata(attemptMetadata, projectedCallBatchMetadata[start.CallID]),
					})
				},
				ActivityUpdated: func(update tools.ToolActivityUpdate) {
					e.emit(opts, event.Event{
						Type:     event.ToolActivityUpdated,
						TraceID:  opts.TraceID,
						RunID:    opts.RunID,
						ThreadID: opts.ThreadID,
						Step:     step,
						Provider: opts.ProviderName,
						Model:    opts.Model,
						ToolID:   update.CallID,
						ToolName: update.Name,
						ToolKind: "local",
						Args:     update.RawArgs,
						Activity: update.Activity,
						Metadata: mergeAnyMetadata(attemptMetadata, mergeAnyMetadata(projectedCallBatchMetadata[update.CallID], update.Metadata)),
					})
				},
				EffectBatchPreflight: opts.EffectBatchPreflight,
				EffectDispatcher:     opts.EffectDispatcher,
			}
			if dispatch := toolRunOptions.EffectDispatcher; dispatch != nil {
				toolRunOptions.EffectDispatcher = func(fragment context.Context, request tools.EffectDispatchRequest, invoke func(context.Context) tools.Result) tools.Result {
					return dispatch(toolcontext.WithTurn(fragment, rootCtx), request, invoke)
				}
			}
			for _, call := range classifiedCalls.Ordinary {
				if validationErr := validateModelToolArguments(opts.toolDefinitions, call); validationErr != nil {
					validationErrors[call.ID] = validationErr
					continue
				}
				activity, activityErr := activeToolRegistry.ActivityForCall(toolCall(call), toolRunOptions)
				if activityErr != nil {
					var inputErr *toolinput.DecodeError
					if errors.As(activityErr, &inputErr) {
						validationErrors[call.ID] = inputErr.Cause
						continue
					}
					return e.end(state, opts, step, Failed, output, withFailureOrigin(activityErr, FailureOriginContract), metrics, started, decision)
				}
				callActivities[call.ID] = event.NormalizeActivityPresentation(activity)
			}
			for index, call := range calls {
				projectedCallBatchMetadata[call.ID] = map[string]any{"batch_index": index, "batch_size": len(calls)}
				if validationErrors[call.ID] != nil {
					projectedCallBatchMetadata[call.ID]["tool_validation_error"] = true
				}
			}
		}
		var repeatRejections map[string]*tools.RepetitionDetails
		var repeatFailure *tools.RepetitionDetails
		if len(validationErrors) > 0 {
			repeats = toolRepeatGuard{}
		} else {
			repeatRejections, repeatFailure = repeats.prepare(activeToolRegistry, calls, stepOutput.toolOrder, opts.DuplicateToolLimit)
		}
		for id, detail := range repeatRejections {
			projectedCallBatchMetadata[id] = mergeAnyMetadata(projectedCallBatchMetadata[id], map[string]any{"tool_repetition": detail, "not_executed": true})
		}
		callMessages := make([]session.Message, len(calls))
		for index, call := range calls {
			kind := session.MessageKindNormal
			if validationErrors[call.ID] != nil {
				kind = session.MessageKindToolValidationError
			} else if opts.ControlSpec.isControlTool(call.Name) && repeatRejections[call.ID] == nil {
				kind = session.MessageKindControlSignal
			}
			if opts.EffectDispatcher != nil && kind == session.MessageKindNormal && repeatRejections[call.ID] == nil {
				id := strings.TrimSpace(call.ID)
				if effectCalls[id] {
					return e.end(state, opts, step, Failed, output, ErrDuplicateToolCallID, metrics, started, decision)
				}
				effectCalls[id] = true
			}
			msg := stableMessageAt(opts.RunID, len(activeHistory), session.Message{Role: session.Assistant, Kind: kind, Content: "tool_call", Reasoning: call.Reasoning, ReasoningSourceID: callReasoningSource(opts.RunID, req.AttemptID, call), ToolCallID: call.ID, ToolName: call.Name, ToolArgs: call.Args, Activity: sessionActivityPresentation(callActivities[call.ID])})
			if projectedSignal != nil && repeatRejections[call.ID] == nil && strings.TrimSpace(projectedSignal.CallID) == strings.TrimSpace(call.ID) {
				msg.ControlSignal = sessionControlSignalView(projectedSignal)
			}
			if opts.GoalToolName != "" && call.Name == opts.GoalToolName {
				msg.BuiltinTool = session.BuiltinGoal
			}
			callMessages[index] = msg
		}
		responseStart := len(activeHistory)
		if err := commitOutput(stepOutput.ResponseState, stepOutput.Output, callMessages); err != nil {
			return e.end(state, opts, step, Failed, output, withFailureOrigin(err, FailureOriginStorage), metrics, started, decision)
		}
		if err := recordCommittedMeasurement(); err != nil {
			return e.end(state, opts, step, Failed, output, withFailureOrigin(err, FailureOriginStorage), metrics, started, decision)
		}
		callMessages = nil
		for _, message := range activeHistory[responseStart:] {
			if message.Role == session.Assistant && message.ToolCallID != "" {
				callMessages = append(callMessages, message)
			}
		}
		decision.Metadata = mergeAnyMetadata(decision.Metadata, state.validationCorrection.observeInvalidBatch(len(validationErrors)))

		if len(classifiedCalls.Ordinary) == 0 && len(validationErrors) > 0 {
			for index, call := range calls {
				msg := session.CloneMessage(callMessages[index])
				e.emit(opts, event.Event{Type: event.ToolCall, Step: step, ToolID: call.ID, ToolName: call.Name, ToolKind: "control", ToolCallMessage: &msg, Args: call.Args,
					Metadata: mergeAnyMetadata(attemptMetadata, map[string]any{"batch_index": index, "batch_size": len(calls), "tool_validation_error": true})})
			}
			for index, call := range calls {
				msg := stableMessageAt(opts.RunID, len(activeHistory), validationFeedbackMessage(call, validationErrors[call.ID]))
				if err := commitMessages(msg); err != nil {
					return e.end(state, opts, step, Failed, output, withFailureOrigin(err, FailureOriginStorage), metrics, started, decision)
				}
				e.emit(opts, event.Event{Type: event.ToolResult, Step: step, ToolID: call.ID, ToolName: call.Name, ToolKind: "control", Result: msg.Content, Err: validationErrors[call.ID].Error(),
					Metadata: mergeAnyMetadata(attemptMetadata, map[string]any{"batch_index": index, "batch_size": len(calls), "tool_validation_error": true, "tool_result_status": "error"})})
			}
			decision.ContinuationReason = ContinueToolResults
			e.emitStepEnd(opts, step, providerLatency, 0, usage, 0, decision)
			if err := state.validationCorrection.settleBatch(validationErrors, calls[0], true); err != nil {
				return e.end(state, opts, step, Failed, output, err, metrics, started, decision)
			}
			continue
		}
		if len(classifiedCalls.Ordinary) == 0 && len(repeatRejections) > 0 {
			for index, call := range calls {
				msg := session.CloneMessage(callMessages[index])
				e.emit(opts, event.Event{Type: event.ToolCall, Step: step, ToolID: call.ID, ToolName: call.Name, ToolKind: "control", ToolCallMessage: &msg, Args: call.Args, Metadata: mergeAnyMetadata(attemptMetadata, projectedCallBatchMetadata[call.ID])})
			}
			var feedbackResults []tools.Result
			for index, call := range calls {
				detail := repeatRejections[call.ID]
				if detail == nil {
					return e.end(state, opts, step, Failed, output, errors.New("invalid control repetition batch"), metrics, started, decision)
				}
				text := repetitionFeedback(detail)
				msg := stableMessageAt(opts.RunID, len(activeHistory), session.Message{Role: session.Tool, Content: text, ToolCallID: call.ID, ToolName: call.Name, ToolResult: &session.ToolResultView{Status: "error"}})
				if err := commitMessages(msg); err != nil {
					return e.end(state, opts, step, Failed, output, withFailureOrigin(err, FailureOriginStorage), metrics, started, decision)
				}
				e.emit(opts, event.Event{Type: event.ToolResult, Step: step, ToolID: call.ID, ToolName: call.Name, ToolKind: "control", Result: text, Err: text, Metadata: mergeAnyMetadata(attemptMetadata, map[string]any{"batch_index": index, "batch_size": len(calls), "tool_repetition": detail, "not_executed": true, "tool_result_status": "error"})})
				feedbackResults = append(feedbackResults, tools.ErrorResult(call.ID, call.Name, text))
			}
			repeats.settle(feedbackResults, repeatRejections)
			decision.ContinuationReason = ContinueToolResults
			e.emitStepEnd(opts, step, providerLatency, 0, usage, 0, decision)
			if repeatFailure != nil {
				return e.end(state, opts, step, Failed, output, &toolRepetitionError{detail: *repeatFailure}, metrics, started, decision)
			}
			continue
		}
		if len(classifiedCalls.Ordinary) == 0 {
			if projectedSignalErr != nil {
				e.emitControlSignalError(opts, step, projectedSignal, projectedSignalErr)
				return e.end(state, opts, step, Failed, output, withFailureOrigin(projectedSignalErr, FailureOriginControl), metrics, started, decision)
			}
			if err := state.validationCorrection.settleBatch(validationErrors, calls[0], true); err != nil {
				return e.end(state, opts, step, Failed, output, err, metrics, started, decision)
			}
			if signal := projectedSignal; signal != nil {
				decision.ControlSignal = signal
				e.emitControlSignal(opts, step, signal)
				switch signal.Disposition {
				case ControlWaiting:
					e.emitStepEnd(opts, step, providerLatency, 0, usage, len(controlCalls), decision)
					if opts.Steering != nil {
						sealed, sealErr := opts.Steering.Finish(rootCtx, true)
						if sealErr != nil {
							return e.end(state, opts, step, Failed, output, withFailureOrigin(sealErr, FailureOriginStorage), metrics, started, decision)
						}
						if !sealed {
							continue steps
						}
					}
					return e.end(state, opts, step, Waiting, signal.OutputText, nil, metrics, started, decision)
				case ControlContinue:
					decision.ContinuationReason = ContinueToolResults
					e.emitStepEnd(opts, step, providerLatency, 0, usage, len(controlCalls), decision)
					continue
				}
			}
		}
		metrics.ToolCalls += len(calls)
		if budgetErr := e.checkBudget(opts, metrics, step); budgetErr != nil {
			return e.end(state, opts, step, Failed, output, budgetErr, metrics, started, decision)
		}
		for index, call := range calls {
			activity := callActivities[call.ID]
			metadata := projectedCallBatchMetadata[call.ID]
			if metadata == nil {
				return e.end(state, opts, step, Failed, output, withFailureOrigin(fmt.Errorf("projected tool call %q is missing batch metadata", call.ID), FailureOriginContract), metrics, started, decision)
			}
			callMessage := session.CloneMessage(callMessages[index])
			e.emit(opts, event.Event{Type: event.ToolCall, TraceID: opts.TraceID, RunID: opts.RunID, ThreadID: opts.ThreadID, Step: step, Provider: opts.ProviderName, Model: opts.Model, ToolID: call.ID, ToolName: call.Name, ToolKind: "local", ToolCallMessage: &callMessage, Args: call.Args, Activity: activity, Metadata: mergeAnyMetadata(attemptMetadata, metadata)})
		}
		toolStarted := time.Now()
		toolMessages := make([]session.Message, len(calls))
		toolMessageSet := make([]bool, len(calls))
		toolResults := make([]tools.Result, len(calls))
		toolMessageIndex := len(activeHistory)
		var dispatchedMu sync.Mutex
		dispatchedCalls := map[string]bool{}
		if toolRunOptions.DispatchStarted != nil {
			emitDispatchStarted := toolRunOptions.DispatchStarted
			toolRunOptions.DispatchStarted = func(start tools.DispatchStart) {
				dispatchedMu.Lock()
				dispatchedCalls[start.CallID] = true
				dispatchedMu.Unlock()
				emitDispatchStarted(start)
			}
		}
		processToolResult := func(i int, result tools.Result) error {
			if result.DispatchErr != nil {
				return result.DispatchErr
			}
			if validationErr := validationErrors[result.CallID]; validationErr != nil {
				// Engine feedback has no tool output projection or effect result.
				// Commit once before publishing observation and applying the transcript.
				msg := stableMessageAt(opts.RunID, toolMessageIndex, validationFeedbackMessage(calls[i], validationErr))
				msg.BuiltinTool = callMessages[i].BuiltinTool
				if opts.CommitMessages != nil {
					messages, err := opts.CommitMessages(rootCtx, []session.Message{msg})
					if err != nil {
						return err
					}
					if len(messages) != 1 {
						return errors.New("validation feedback commit returned invalid message count")
					}
					msg = messages[0]
				}
				toolResults[i], toolMessages[i] = result, msg
				e.emit(opts, event.Event{Type: event.ToolResult, TraceID: opts.TraceID, RunID: opts.RunID, ThreadID: opts.ThreadID, Step: step, Provider: opts.ProviderName, Model: opts.Model, ToolID: result.CallID, ToolName: result.Name, ToolKind: "local", Result: msg.Content, Err: validationErr.Error(),
					Metadata: mergeAnyMetadata(attemptMetadata, mergeAnyMetadata(projectedCallBatchMetadata[result.CallID], map[string]any{"tool_result_status": "error"}))})
				toolMessageSet[i] = true
				return applyMessages([]session.Message{msg})
			}
			if detail := repeatRejections[result.CallID]; detail != nil {
				result = tools.ErrorResult(result.CallID, result.Name, repetitionFeedback(detail))
			}
			result = preparePendingToolResult(result)
			result.Text = strings.ToValidUTF8(result.Text, "\uFFFD")
			result.Activity = event.NormalizeActivityPresentation(result.Activity)
			resultStatus := toolResultStatus(result)
			finalizeEffect := func(message session.Message, fullOutput *artifact.FullOutput) (EffectResultFinalizationResult, error) {
				if !result.RequiresEffectFinalization() || opts.EffectResultFinalizer == nil {
					return EffectResultFinalizationResult{}, nil
				}
				return opts.EffectResultFinalizer(rootCtx, EffectResultFinalizationRequest{
					RunID: opts.RunID, ThreadID: opts.ThreadID, TurnID: opts.TurnID,
					ToolCallID: result.CallID, Message: session.CloneMessage(message), FullOutput: cloneFullOutput(fullOutput),
				})
			}
			projection := exactToolOutputProjection(result.Text)
			resultLatency := time.Since(toolStarted).Milliseconds()
			if result.Pending == nil {
				policy := tools.MergeOutputPolicy(activeToolRegistry.OutputPolicyFor(result.Name), result.OutputPolicy)
				result, projection = projectToolResultOutput(result, policy)
			}
			toolResults[i] = result
			text := projection.VisibleText
			errText := ""
			if result.IsError {
				errText = text
				text = "ERROR: " + text
			}
			dispatchedMu.Lock()
			wasDispatched := dispatchedCalls[result.CallID]
			dispatchedMu.Unlock()
			result.Activity = tools.MergeActivityPresentations(callActivities[result.CallID], result.Activity)
			result.Activity = errorToolResultActivityPresentation(result.Activity, callActivities[result.CallID], resultStatus, errText, !wasDispatched)
			resultView := (*session.ToolResultView)(nil)
			if result.Pending == nil {
				resultView = toolResultView(projection)
			}
			if resultView == nil {
				resultView = &session.ToolResultView{}
			}
			resultView.Attachments = toolResultAttachments(result.Attachments)
			resultView.InputRequired = tools.CloneInputRequest(result.InputRequired)
			resultView.Status = resultStatus
			resultView.EffectOutcome = result.EffectOutcome
			resultView.ObservedHostWork = result.ObservedHostWork
			toolMessages[i] = stableMessageAt(opts.RunID, toolMessageIndex, session.Message{Role: session.Tool, Content: text, ToolCallID: result.CallID, ToolName: result.Name, ToolResult: resultView, Activity: sessionActivityPresentation(result.Activity)})
			if opts.GoalToolName != "" && result.Name == opts.GoalToolName {
				toolMessages[i].BuiltinTool = session.BuiltinGoal
			}
			finalized, err := finalizeEffect(toolMessages[i], artifactFullOutputPlan(projection.FullOutputPlan))
			if err != nil {
				failureActivity := effectFinalizationErrorActivityPresentation(
					result.Activity,
					callActivities[result.CallID],
					err.Error(),
				)
				metadataBase := result.Metadata
				if result.Pending == nil {
					metadataBase = toolProjectionMetadata(result.Metadata, projection)
				}
				metadata := mergeAnyMetadata(metadataBase, projectedCallBatchMetadata[result.CallID])
				e.emit(opts, event.Event{Type: event.ToolResult, TraceID: opts.TraceID, RunID: opts.RunID, ThreadID: opts.ThreadID, Step: step, Provider: opts.ProviderName, Model: opts.Model, ToolID: result.CallID, ToolName: result.Name, ToolKind: "local", Err: err.Error(), Duration: resultLatency, Activity: failureActivity, Metadata: mergeAnyMetadata(attemptMetadata, metadata)})
				return err
			}
			if finalized.Handled {
				toolMessages[i], err = applyCommittedEffectMessage(toolMessages[i], finalized, &projection)
				if err != nil {
					return err
				}
				text = toolMessages[i].Content
				if result.IsError {
					errText = strings.TrimPrefix(text, "ERROR: ")
				}
			} else if projection.FullOutputPlan != nil {
				err := errors.New("effect result finalizer is required to preserve truncated tool output")
				metadata := mergeAnyMetadata(toolProjectionMetadata(result.Metadata, projection), projectedCallBatchMetadata[result.CallID])
				e.emit(opts, event.Event{Type: event.ToolResult, TraceID: opts.TraceID, RunID: opts.RunID, ThreadID: opts.ThreadID, Step: step, Provider: opts.ProviderName, Model: opts.Model, ToolID: result.CallID, ToolName: result.Name, ToolKind: "local", Err: err.Error(), Duration: resultLatency, Activity: result.Activity, Metadata: mergeAnyMetadata(attemptMetadata, metadata)})
				return err
			}
			if !finalized.Handled && opts.CommitMessages != nil {
				messages, err := opts.CommitMessages(rootCtx, []session.Message{toolMessages[i]})
				if err != nil {
					return err
				}
				if len(messages) != 1 {
					return errors.New("tool result commit returned invalid message count")
				}
				toolMessages[i] = messages[0]
			}
			metadataBase := result.Metadata
			if result.Pending == nil {
				metadataBase = toolProjectionMetadata(result.Metadata, projection)
			}
			metadata := mergeAnyMetadata(metadataBase, projectedCallBatchMetadata[result.CallID])
			metadata["tool_result_status"] = resultStatus
			if result.EffectOutcome != "" {
				metadata["effect_outcome"] = string(result.EffectOutcome)
			}
			{
				e.emit(opts, event.Event{Type: event.ToolResult, TraceID: opts.TraceID, RunID: opts.RunID, ThreadID: opts.ThreadID, Step: step, Provider: opts.ProviderName, Model: opts.Model, ToolID: result.CallID, ToolName: result.Name, ToolKind: "local", Result: text, Err: errText, Duration: resultLatency, Activity: result.Activity, Metadata: mergeAnyMetadata(attemptMetadata, metadata), Artifacts: append(eventArtifacts(projection, result.Artifacts), eventArtifactsFromToolAttachments(result.Attachments)...), CanonicalEntryID: finalized.CanonicalEntryID})
			}
			toolMessageSet[i] = true
			return applyMessages([]session.Message{toolMessages[i]})
		}
		preDispatchErrors := make(map[string]error, len(validationErrors)+len(repeatRejections))
		for id, err := range validationErrors {
			preDispatchErrors[id] = err
		}
		for id, detail := range repeatRejections {
			if preDispatchErrors[id] == nil {
				preDispatchErrors[id] = errors.New(repetitionFeedback(detail))
			}
		}
		if _, err := runToolBatchWithObserver(ctx, activeToolRegistry, toolCalls(calls), toolRunOptions, preDispatchErrors, processToolResult); err != nil {
			if isContextCancellation(err) {
				if opts.Steering != nil && rootCtx.Err() == nil && ctx.Err() != nil && opts.Steering.CanContinue(err) {
					continue
				}
				return e.end(state, opts, step, Cancelled, output, err, metrics, started, decision)
			}
			return e.end(state, opts, step, Failed, output, withFailureOrigin(err, FailureOriginToolDispatch), metrics, started, decision)
		}
		for i := range toolMessages {
			if !toolMessageSet[i] {
				return e.end(state, opts, step, Failed, output, fmt.Errorf("tool result %d was not recorded", i), metrics, started, decision)
			}
		}
		toolLatency := time.Since(toolStarted).Milliseconds()
		state.activeMessages = activeHistory
		if err := state.validationCorrection.settleBatch(validationErrors, calls[0], false); err != nil {
			e.emitStepEnd(opts, step, providerLatency, toolLatency, usage, len(calls), decision)
			return e.end(state, opts, step, Failed, output, err, metrics, started, decision)
		}
		for _, result := range toolResults {
			if result.InputRequired != nil {
				e.emitStepEnd(opts, step, providerLatency, toolLatency, usage, len(calls), decision)
				if opts.Steering != nil {
					sealed, sealErr := opts.Steering.Finish(rootCtx, true)
					if sealErr != nil {
						return e.end(state, opts, step, Failed, output, withFailureOrigin(sealErr, FailureOriginStorage), metrics, started, decision)
					}
					if !sealed {
						continue steps
					}
				}
				return e.end(state, opts, step, Waiting, result.InputRequired.Summary, nil, metrics, started, decision)
			}
		}
		repeats.settle(toolResults, repeatRejections)
		if repeatFailure != nil {
			e.emitStepEnd(opts, step, providerLatency, toolLatency, usage, len(calls), decision)
			return e.end(state, opts, step, Failed, output, &toolRepetitionError{detail: *repeatFailure}, metrics, started, decision)
		}
		decision.ContinuationReason = ContinueToolResults
		e.emitStepEnd(opts, step, providerLatency, toolLatency, usage, len(calls), decision)
	}
}

func (e *Engine) compactContext(ctx context.Context, manual ManualCompactionRequest) ContextCompactionResult {
	opts := normalizeOptions(e.options)
	if opts.WallTime > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, opts.WallTime)
		defer cancel()
	}
	step := 1
	var err error
	opts, err = e.resolveToolSurface(ctx, opts, step, "compact")
	if err != nil {
		return ContextCompactionResult{Status: Failed, Err: err}
	}
	if err := validateConfiguredTools(opts.toolDefinitions, opts.HostedToolDefinitions, false); err != nil {
		return ContextCompactionResult{Status: Failed, Err: err}
	}
	manual.RequestID = strings.TrimSpace(manual.RequestID)
	manual.Source = strings.TrimSpace(manual.Source)
	if manual.RequestID == "" {
		return ContextCompactionResult{Status: Failed, Err: errors.New("manual compaction request id is required")}
	}
	metrics := RunMetrics{Steps: step}
	activeHistory, err := e.store.Transcript(opts.RunID)
	if err != nil {
		return ContextCompactionResult{Status: Failed, Err: err}
	}
	activeHistory, err = e.admitModelContext(ctx, opts, activeHistory)
	if err != nil {
		return ContextCompactionResult{Status: Failed, FailureOrigin: failureOrigin(Failed, err), Err: err, Messages: activeHistory}
	}
	tracker := NewContextPressureTracker(opts.PromptScopeID)
	if err := e.restorePressureAnchor(ctx, tracker, opts); err != nil {
		if isExecutionCancellation(ctx, err) {
			return ContextCompactionResult{Status: Cancelled, FailureOrigin: FailureOriginCancelled, Err: err, Messages: activeHistory}
		}
		return ContextCompactionResult{Status: Failed, Err: err}
	}

	if modelContextFixedTokens(activeHistory) >= contextpolicy.RequestSafeLimitTokens(opts.ContextPolicy) {
		return ContextCompactionResult{Status: Failed, FailureOrigin: FailureOriginContract, Err: ErrFixedContextOverBudget, Messages: activeHistory}
	}
	usage := contextpolicy.EstimateMessageContext(systemPromptForOptions(e, opts), activeHistory, opts.ContextPolicy)
	pressure := contextpolicy.PressureFromManual(usage, opts.ContextPolicy)
	active, req, compacted, err := e.runCompaction(ctx, opts, step, activeHistory, tracker, 1, false, compaction.TriggerManual, compaction.ReasonManual, usage, nil, pressure, manual, nil, ContextCompactDebugNextActionReturnCompactedContext)
	if err != nil {
		if errors.Is(err, ErrCompactionNoop) {
			return ContextCompactionResult{Status: Completed, Metrics: metrics, Messages: append([]session.Message(nil), activeHistory...), ProviderState: provider.CloneState(opts.PreviousProviderState)}
		}
		return ContextCompactionResult{Status: Failed, Err: err, Metrics: metrics, Messages: append([]session.Message(nil), activeHistory...), ProviderState: provider.CloneState(opts.PreviousProviderState)}
	}
	metrics.Compactions = 1
	// The committed installation is authoritative even if prepared cleanup fails.
	if err := closePreparedRequest(req); err != nil {
		e.emit(opts, event.Event{Type: event.ContextCompactDebug, Step: step, Err: err.Error(), Metadata: map[string]any{"stage": "prepared_cleanup", "status": ContextCompactDebugStatusFailed, "operation_id": compacted.OperationID, "next_action": ContextCompactDebugNextActionReturnCompactedContext}})
	}
	return ContextCompactionResult{Status: Completed, Metrics: metrics, Messages: active, Compaction: compacted}
}

func projectToolResultOutput(result tools.Result, policy tools.OutputPolicy) (tools.Result, tools.OutputProjection) {
	projection := tools.BuildOutputProjection(result, policy)
	if result.EffectOutcome != tools.EffectOutcomeUncertain || strings.HasPrefix(result.Text, "External effect unconfirmed.") {
		return result, projection
	}
	const warning = "External effect unconfirmed. Inspect current state before deciding whether another action is necessary; do not blindly repeat this operation.\n"
	result.Text = warning + result.Text
	if result.FullOutput != nil {
		plan := *result.FullOutput
		plan.Text = warning + plan.Text
		result.FullOutput = &plan
	}
	// The engine-owned warning must neither consume the tool's payload budget
	// nor disappear under a tail policy. Metadata and artifacts describe the
	// complete warned result; only the payload is subject to output limits.
	fullPolicy := tools.NormalizeOutputPolicy(policy)
	fullPolicy.VisibleMaxBytes = len(result.Text) + 1
	fullPolicy.VisibleMaxLines = 0
	full := tools.BuildOutputProjection(result, fullPolicy)
	full.VisibleText = warning + projection.VisibleText
	full.VisibleBytes = len(full.VisibleText)
	full.VisibleLines = strings.Count(full.VisibleText, "\n") + 1
	full.Truncated = projection.Truncated
	if projection.FullOutputPlan != nil && full.FullOutputPlan == nil {
		plan := *projection.FullOutputPlan
		plan.Text = result.Text
		full.FullOutputPlan = &plan
	}
	return result, full
}

func exactToolOutputProjection(text string) tools.OutputProjection {
	return tools.OutputProjection{
		VisibleText: text,
	}
}

func runToolBatchWithObserver(ctx context.Context, registry *tools.Registry, calls []tools.ToolCall, opts tools.DispatchOptions, validationErrors map[string]error, observe func(int, tools.Result) error) ([]tools.Result, error) {
	// Preserve provider call order during normal execution. Once cancellation
	// starts, settle every available result without waiting for an unresponsive
	// sibling. There is still one observer and one result finalization path.
	var mu sync.Mutex
	captured := make([]tools.Result, len(calls))
	ready := make([]bool, len(calls))
	observed := make([]bool, len(calls))
	var observeErr error
	var dispatchCalls []tools.ToolCall
	var dispatchIndices []int
	for index, call := range calls {
		if err := validationErrors[call.ID]; err != nil {
			captured[index] = tools.ErrorResult(call.ID, call.Name, tools.InvalidArgumentsText(call.Name, err))
			ready[index] = true
		} else {
			dispatchCalls = append(dispatchCalls, call)
			dispatchIndices = append(dispatchIndices, index)
		}
	}
	// Authorization uses the original provider batch identity, including calls
	// rejected before dispatch. Corrections never acquire effect authority.
	remap := func(request tools.EffectDispatchRequest) tools.EffectDispatchRequest {
		request.BatchIndex = dispatchIndices[request.BatchIndex]
		request.BatchSize = len(calls)
		return request
	}
	if preflight := opts.EffectBatchPreflight; preflight != nil {
		opts.EffectBatchPreflight = func(ctx context.Context, requests []tools.EffectDispatchRequest) error {
			for index := range requests {
				requests[index] = remap(requests[index])
			}
			return preflight(ctx, requests)
		}
	}
	if dispatch := opts.EffectDispatcher; dispatch != nil {
		opts.EffectDispatcher = func(ctx context.Context, request tools.EffectDispatchRequest, execute func(context.Context) tools.Result) tools.Result {
			return dispatch(ctx, remap(request), execute)
		}
	}
	flush := func() {
		for index, result := range captured {
			if !ready[index] || observed[index] {
				continue
			}
			observed[index] = true
			if observe != nil {
				observeErr = errors.Join(observeErr, observe(index, result))
			}
		}
	}
	stopCancellation := context.AfterFunc(ctx, func() {
		mu.Lock()
		defer mu.Unlock()
		flush()
	})
	defer stopCancellation()
	_, dispatchErr := registry.DispatchBatchObserved(ctx, dispatchCalls, opts, func(index int, result tools.Result) error {
		mu.Lock()
		defer mu.Unlock()
		index = dispatchIndices[index]
		captured[index], ready[index] = result, true
		if ctx.Err() != nil {
			flush()
		}
		return nil
	})
	mu.Lock()
	defer mu.Unlock()
	flush()
	return captured, errors.Join(dispatchErr, observeErr)
}

func preparePendingToolResult(result tools.Result) tools.Result {
	if result.Pending == nil || result.IsError {
		return result
	}
	pending := *result.Pending
	result.Text = tools.PendingToolResultText(pending)
	result.Metadata = mergeAnyMetadata(result.Metadata, tools.PendingToolResultMetadata(pending))
	result.Activity = tools.PendingToolActivity(pending, result.Activity)
	return result
}

func errorToolResultActivityPresentation(activity, callActivity *tools.ActivityPresentation, status string, reason string, includeReason bool) *tools.ActivityPresentation {
	if status != string(observation.ActivityStatusError) {
		return activity
	}
	if !includeReason {
		return activity
	}
	reason = strings.TrimSpace(reason)
	if reason == "" {
		reason = "tool execution failed"
	}
	out := tools.CloneActivityPresentation(activity)
	if out == nil {
		out = tools.CloneActivityPresentation(callActivity)
	}
	out = activityview.WithTerminalStatus(out, string(observation.ActivityStatusError), reason)
	return event.NormalizeActivityPresentation(out)
}

func effectFinalizationErrorActivityPresentation(activity, callActivity *tools.ActivityPresentation, reason string) *tools.ActivityPresentation {
	reason = strings.TrimSpace(reason)
	if reason == "" {
		reason = "effect result finalization failed"
	}
	source := callActivity
	if source == nil {
		source = activity
	}
	out := activityview.WithTerminalStatus(nil, string(observation.ActivityStatusError), reason)
	out.Description = reason
	if source != nil {
		out.Label = source.Label
	}
	return event.NormalizeActivityPresentation(out)
}

func sessionActivityPresentation(in *tools.ActivityPresentation) *session.ActivityPresentation {
	return session.CloneActivityPresentation(in)
}

func stringFromAny(value any) string {
	switch v := value.(type) {
	case string:
		return v
	case fmt.Stringer:
		return v.String()
	default:
		if v == nil {
			return ""
		}
		return fmt.Sprint(v)
	}
}

func toolResultStatus(result tools.Result) string {
	if result.Structured != nil && result.Structured["outcome"] == tools.ResultOutcomeDeclined {
		return string(observation.ActivityStatusDeclined)
	}
	if result.Pending != nil && !result.IsError {
		return string(observation.ActivityStatusRunning)
	}
	if result.IsError {
		return string(observation.ActivityStatusError)
	}
	if result.Structured != nil && result.Structured["outcome"] == tools.ResultOutcomeCanceled {
		return string(observation.ActivityStatusCanceled)
	}
	return string(observation.ActivityStatusSuccess)
}

func cloneOptions(o Options) Options {
	o.toolDefinitions = cloneProviderToolDefinitions(o.toolDefinitions)
	o.HostedToolDefinitions = cloneHostedToolDefinitions(o.HostedToolDefinitions)
	o.ContextPolicy = contextpolicy.Normalize(o.ContextPolicy)
	o.Reasoning = provider.NormalizeReasoningSelection(o.Reasoning)
	o.ControlSpec = cloneControlSpec(o.ControlSpec)
	o.Labels = cloneRunLabels(o.Labels)
	o.PreviousProviderState = provider.CloneState(o.PreviousProviderState)
	o.SupplementalContext = cloneTurnSupplementalContext(o.SupplementalContext)
	o.toolSurface = cloneResolvedToolSurface(o.toolSurface)
	return o
}

func CloneTurnSupplementalContext(in []TurnSupplementalContextItem) []TurnSupplementalContextItem {
	return cloneTurnSupplementalContext(in)
}

func cloneTurnSupplementalContext(in []TurnSupplementalContextItem) []TurnSupplementalContextItem {
	if len(in) == 0 {
		return nil
	}
	out := make([]TurnSupplementalContextItem, 0, len(in))
	for _, item := range in {
		out = append(out, TurnSupplementalContextItem{
			Kind:      item.Kind,
			Title:     item.Title,
			Text:      item.Text,
			Metadata:  cloneStringMap(item.Metadata),
			Sensitive: item.Sensitive,
			Truncated: item.Truncated,
		})
	}
	return out
}

func cloneResolvedToolSurface(surface resolvedToolSurface) resolvedToolSurface {
	return resolvedToolSurface{
		refreshProviderSurface: surface.refreshProviderSurface,
		modelContextSnapshot:   session.CloneModelContext(surface.modelContextSnapshot),
		tools:                  surface.tools,
		toolDefinitions:        cloneProviderToolDefinitions(surface.toolDefinitions),
		hostedToolDefinitions:  cloneHostedToolDefinitions(surface.hostedToolDefinitions),
		systemPrompt:           surface.systemPrompt,
		hostContext:            cloneStringMap(surface.hostContext),
		epoch:                  strings.TrimSpace(surface.epoch),
		reason:                 strings.TrimSpace(surface.reason),
	}
}

func (e *Engine) resolveToolSurface(ctx context.Context, opts Options, step int, phase string) (Options, error) {
	opts = cloneOptions(opts)
	baseTools := e.tools
	if opts.toolSurface.tools != nil {
		baseTools = opts.toolSurface.tools
	}
	if baseTools == nil {
		baseTools = tools.NewRegistry()
	}
	if len(opts.toolDefinitions) == 0 {
		opts.toolDefinitions = cloneProviderToolDefinitions(baseTools.Definitions())
	}
	if len(opts.toolSurface.hostedToolDefinitions) > 0 {
		opts.HostedToolDefinitions = cloneHostedToolDefinitions(opts.toolSurface.hostedToolDefinitions)
	}
	if opts.ToolSurfaceProvider == nil {
		opts.toolSurface = resolvedToolSurface{
			tools:                 baseTools,
			toolDefinitions:       cloneProviderToolDefinitions(opts.toolDefinitions),
			hostedToolDefinitions: cloneHostedToolDefinitions(opts.HostedToolDefinitions),
			systemPrompt:          e.memory.SystemPrompt,
			hostContext:           cloneStringMap(opts.Labels.Host),
			epoch:                 opts.toolSurface.epoch,
			reason:                opts.toolSurface.reason,
		}
		return opts, nil
	}
	turnSurfaceID := strings.TrimSpace(opts.TurnID)
	if turnSurfaceID == "" {
		turnSurfaceID = strings.TrimSpace(opts.RunID)
	}
	initial, found, err := cache.InitialTurnSurface(ctx, e.prompt, opts.PromptScopeID, turnSurfaceID)
	if err != nil {
		return opts, err
	}
	var initialSurface *ProviderToolSurface
	if found {
		initialSurface = &ProviderToolSurface{SystemPrompt: initial.SystemPrompt, ToolDefinitions: cloneProviderToolDefinitions(initial.Tools), HostedToolDefinitions: hostedToolDefinitions(initial.HostedTools)}
	}
	surface, err := opts.ToolSurfaceProvider(ctx, ToolSurfaceRequest{
		InitialProviderSurface: initialSurface,
		RunID:                  opts.RunID,
		ThreadID:               opts.ThreadID,
		TurnID:                 opts.TurnID,
		TraceID:                opts.TraceID,
		PromptScopeID:          opts.PromptScopeID,
		Step:                   step,
		Phase:                  strings.TrimSpace(phase),
		Labels:                 cloneRunLabels(opts.Labels),
		HostContext:            cloneStringMap(opts.Labels.Host),
	})
	if err != nil {
		return opts, err
	}
	surfaceTools := surface.Tools
	if surfaceTools == nil {
		surfaceTools = baseTools
	}
	toolDefs := cloneProviderToolDefinitions(surface.ToolDefinitions)
	if toolDefs == nil {
		toolDefs = cloneProviderToolDefinitions(surfaceTools.Definitions())
	}
	hostedDefs := cloneHostedToolDefinitions(surface.HostedToolDefinitions)
	if hostedDefs == nil {
		hostedDefs = cloneHostedToolDefinitions(opts.HostedToolDefinitions)
	}
	systemPrompt := surface.SystemPrompt
	if systemPrompt == "" {
		if opts.toolSurface.systemPrompt != "" {
			systemPrompt = opts.toolSurface.systemPrompt
		} else {
			systemPrompt = e.memory.SystemPrompt
		}
	}
	hostContext := cloneStringMap(opts.Labels.Host)
	if surface.HostContext != nil {
		hostContext = cloneStringMap(surface.HostContext)
	}
	opts.toolDefinitions = toolDefs
	opts.HostedToolDefinitions = hostedDefs
	opts.toolSurface = resolvedToolSurface{
		refreshProviderSurface: surface.RefreshProviderSurface,
		modelContextSnapshot:   session.CloneModelContext(surface.ModelContextSnapshot),
		tools:                  surfaceTools,
		toolDefinitions:        cloneProviderToolDefinitions(toolDefs),
		hostedToolDefinitions:  cloneHostedToolDefinitions(hostedDefs),
		systemPrompt:           systemPrompt,
		hostContext:            hostContext,
		epoch:                  strings.TrimSpace(surface.Epoch),
		reason:                 strings.TrimSpace(surface.Reason),
	}
	return opts, nil
}

func toolSurfaceMetadata(opts Options) map[string]any {
	meta := map[string]any{}
	if epoch := strings.TrimSpace(opts.toolSurface.epoch); epoch != "" {
		meta["tool_surface_epoch"] = epoch
	}
	if reason := strings.TrimSpace(opts.toolSurface.reason); reason != "" {
		meta["tool_surface_reason"] = reason
	}
	if promptHash := stableTextHash(opts.toolSurface.systemPrompt); promptHash != "" {
		meta["tool_surface_prompt_hash"] = promptHash
	}
	if toolHash := stableProviderToolDefinitionsHash(opts.toolDefinitions); toolHash != "" {
		meta["tool_surface_tool_hash"] = toolHash
	}
	if hostedHash := stableHostedToolDefinitionsHash(opts.HostedToolDefinitions); hostedHash != "" {
		meta["tool_surface_hosted_hash"] = hostedHash
	}
	if len(meta) == 0 {
		return nil
	}
	return meta
}

func stableTextHash(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return ""
	}
	return cache.StableHash(value)
}

func stableProviderToolDefinitionsHash(defs []tools.ToolDefinition) string {
	if len(defs) == 0 {
		return ""
	}
	raw, err := cache.CanonicalJSON(defs)
	if err != nil {
		return ""
	}
	return cache.StableHash(raw)
}

func stableHostedToolDefinitionsHash(defs []provider.HostedToolDefinition) string {
	if len(defs) == 0 {
		return ""
	}
	raw, err := cache.CanonicalJSON(convertHostedToolDefinitions(defs))
	if err != nil {
		return ""
	}
	return cache.StableHash(raw)
}

func (l RunLabels) isZero() bool {
	return len(l.Correlation) == 0 && len(l.Host) == 0
}

func cloneRunLabels(labels RunLabels) RunLabels {
	return RunLabels{
		Correlation: cloneStringMap(labels.Correlation),
		Host:        cloneStringMap(labels.Host),
	}
}

func providerRequestLabels(labels RunLabels) provider.RequestLabels {
	return provider.RequestLabels{
		Correlation: cloneStringMap(labels.Correlation),
		Host:        cloneStringMap(labels.Host),
	}
}

func observabilityLabels(labels RunLabels) map[string]string {
	out := make(map[string]string, len(labels.Correlation)+len(labels.Host))
	for key, value := range labels.Correlation {
		if key = strings.TrimSpace(key); key != "" {
			out["correlation."+key] = value
		}
	}
	for key, value := range labels.Host {
		if key = strings.TrimSpace(key); key != "" {
			out["host."+key] = value
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func cloneStringMap(in map[string]string) map[string]string {
	if in == nil {
		return nil
	}
	out := make(map[string]string, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

func registryDefinitions(registry *tools.Registry) []tools.ToolDefinition {
	if registry == nil {
		return nil
	}
	return cloneProviderToolDefinitions(registry.Definitions())
}

func cloneProviderToolDefinitions(defs []tools.ToolDefinition) []tools.ToolDefinition {
	if defs == nil {
		return nil
	}
	out := make([]tools.ToolDefinition, len(defs))
	for i, def := range defs {
		out[i] = def
		out[i].InputSchema = cloneAnyMap(def.InputSchema)
		out[i].OutputSchema = cloneAnyMap(def.OutputSchema)
		out[i].Annotations = cloneAnyMap(def.Annotations)
	}
	return out
}

func cloneHostedToolDefinitions(defs []provider.HostedToolDefinition) []provider.HostedToolDefinition {
	if defs == nil {
		return nil
	}
	out := make([]provider.HostedToolDefinition, len(defs))
	for i, def := range defs {
		out[i] = def
		out[i].Parameters = cloneAnyMap(def.Parameters)
		out[i].Options = cloneAnyMap(def.Options)
	}
	return out
}

func cloneAnyMap(in map[string]any) map[string]any {
	if in == nil {
		return nil
	}
	out := make(map[string]any, len(in))
	for key, value := range in {
		out[key] = cloneAny(value)
	}
	return out
}

func cloneAny(value any) any {
	switch v := value.(type) {
	case map[string]any:
		return cloneAnyMap(v)
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = cloneAny(item)
		}
		return out
	case []string:
		out := []string{}
		if len(v) > 0 {
			out = append(out, v...)
		}
		return out
	default:
		return value
	}
}

func cloneActivityPresentation(in *tools.ActivityPresentation) *tools.ActivityPresentation {
	return tools.CloneActivityPresentation(in)
}

func normalizeOptions(o Options) Options {
	if o.RunID == "" {
		o.RunID = "default"
	}
	if o.PromptScopeID == "" {
		if o.ThreadID != "" {
			o.PromptScopeID = o.ThreadID
		} else {
			o.PromptScopeID = o.RunID
		}
	}
	if o.TraceID == "" {
		o.TraceID = o.RunID
	}
	if o.CacheNamespace == "" {
		o.CacheNamespace = cache.DefaultNamespace(o.PromptScopeID, o.ProviderName, o.Model)
	}
	if o.StateCompatibilityKey == "" {
		o.StateCompatibilityKey = strings.Join([]string{o.ProviderName, o.Model, cache.Version}, ":")
	}
	o.ContextPolicy = contextpolicy.Normalize(o.ContextPolicy)
	if o.MaxEmptyProviderRetries <= 0 {
		o.MaxEmptyProviderRetries = 1
	}
	if o.NoProgressLimit <= 0 {
		o.NoProgressLimit = 2
	}
	if o.DuplicateToolLimit <= 0 {
		o.DuplicateToolLimit = 3
	}
	if o.MaxLengthContinuations <= 0 {
		o.MaxLengthContinuations = 2
	}
	if o.MaxStopHookContinuations <= 0 {
		o.MaxStopHookContinuations = 2
	}
	o.Labels = cloneRunLabels(o.Labels)
	o.ControlSpec = normalizeControlSpec(o.ControlSpec)
	o.PreviousProviderState = provider.CloneState(o.PreviousProviderState)
	o.SupplementalContext = cloneTurnSupplementalContext(o.SupplementalContext)
	return o
}

func (e *Engine) applyStopHook(ctx context.Context, opts Options, step int, lastAssistant session.Message, metrics RunMetrics, stepOutput StepOutput) (StopHookResult, error) {
	if e.stopHook == nil {
		return StopHookResult{}, nil
	}
	messages, err := e.store.Transcript(opts.RunID)
	if err != nil {
		return StopHookResult{}, withFailureOrigin(err, FailureOriginStorage)
	}
	return e.stopHook(ctx, StopHookContext{
		RunID:           opts.RunID,
		ThreadID:        opts.ThreadID,
		TurnID:          opts.TurnID,
		TraceID:         opts.TraceID,
		PromptScopeID:   opts.PromptScopeID,
		Step:            step,
		LastAssistant:   lastAssistant,
		Messages:        messages,
		FinishReason:    stepOutput.FinishReason,
		RawFinishReason: stepOutput.RawFinishReason,
		FinishInferred:  stepOutput.FinishInferred,
		Metrics:         metrics,
	})
}

func (e *Engine) stableMessage(runID string, msg session.Message) session.Message {
	if strings.TrimSpace(msg.EntryID) != "" {
		return msg
	}
	index := 0
	if e != nil && e.store != nil {
		if messages, err := e.store.Transcript(runID); err == nil {
			index = len(messages)
		}
	}
	return stableMessageAt(runID, index, msg)
}

// The turn store takes its own copy. Avoid copying a fully identified
// canonical transcript just to pass it through unchanged.
func stableHistory(runID string, history []session.Message) []session.Message {
	for i, m := range history {
		if strings.TrimSpace(m.EntryID) != "" {
			continue
		}
		out := slices.Clone(history)
		for j := i; j < len(out); j++ {
			out[j] = stableMessageAt(runID, j, out[j])
		}
		return out
	}
	return history
}

func stableMessageAt(runID string, index int, msg session.Message) session.Message {
	if strings.TrimSpace(msg.EntryID) != "" {
		return msg
	}
	msg.EntryID = stableMessageEntryID(runID, index, msg)
	return msg
}

func stableMessageEntryID(runID string, index int, msg session.Message) string {
	raw, err := cache.CanonicalJSON(map[string]any{
		"index":        index,
		"run_id":       runID,
		"role":         msg.Role,
		"content":      msg.Content,
		"reasoning":    msg.Reasoning,
		"tool_call_id": msg.ToolCallID,
		"tool_name":    msg.ToolName,
		"tool_args":    msg.ToolArgs,
		"kind":         msg.Kind,
		"compaction":   msg.CompactionID,
	})
	if err != nil {
		raw = fmt.Sprintf("%s:%s:%s:%s:%s", runID, msg.Role, msg.Content, msg.ToolCallID, msg.ToolName)
	}
	return fmt.Sprintf("%s:entry:%s", runID, cache.StableHash(raw)[:16])
}

func currentTurnUserEntryID(history []session.Message) string {
	for index := len(history) - 1; index >= 0; index-- {
		message := history[index]
		if message.Role == session.User && message.Kind == session.MessageKindNormal && strings.TrimSpace(message.EntryID) != "" {
			return message.EntryID
		}
	}
	return ""
}

func providerRequestProjection(opts Options, history []session.Message) ([]session.Message, *provider.EphemeralUserMessage, error) {
	projected, insertAt, err := session.ProjectProviderHistory(history, opts.supplementalAnchorEntryID)
	if err != nil {
		return nil, nil, err
	}
	content := renderTurnSupplementalContext(opts.SupplementalContext)
	if strings.TrimSpace(content) == "" {
		return projected, nil, nil
	}
	if strings.TrimSpace(opts.supplementalAnchorEntryID) == "" || insertAt < 0 {
		return nil, nil, errors.New("supplemental context has no canonical user anchor")
	}
	if supplementalContextFollowsHistory(opts.SupplementalContext) {
		insertAt = len(projected)
	}
	return projected, &provider.EphemeralUserMessage{
		Message:         session.Message{Role: session.User, Content: content},
		HistoryInsertAt: insertAt,
	}, nil
}

func supplementalContextFollowsHistory(items []TurnSupplementalContextItem) bool {
	if len(items) == 0 {
		return false
	}
	for _, item := range items {
		if item.Kind != "user_answer" {
			return false
		}
	}
	return true
}

func renderTurnSupplementalContext(items []TurnSupplementalContextItem) string {
	if len(items) == 0 {
		return ""
	}
	var b strings.Builder
	for index, item := range items {
		if index == 0 {
			b.WriteString("Host-provided supplemental context for the current user turn.\n")
			b.WriteString("Use this material only while answering this turn; it is not durable conversation history.\n")
		}
		fmt.Fprintf(&b, "\nItem %d:\n", index+1)
		if item.Kind != "" {
			fmt.Fprintf(&b, "kind: %s\n", item.Kind)
		}
		if item.Title != "" {
			fmt.Fprintf(&b, "title: %s\n", item.Title)
		}
		if item.Sensitive {
			b.WriteString("sensitive: true\n")
		}
		if item.Truncated {
			b.WriteString("truncated: true\n")
		}
		if len(item.Metadata) > 0 {
			b.WriteString("metadata:\n")
			keys := make([]string, 0, len(item.Metadata))
			for key := range item.Metadata {
				keys = append(keys, key)
			}
			sort.Strings(keys)
			for _, key := range keys {
				fmt.Fprintf(&b, "- %s: %s\n", key, item.Metadata[key])
			}
		}
		if item.Text != "" {
			b.WriteString("text:\n")
			b.WriteString(item.Text)
			if !strings.HasSuffix(item.Text, "\n") {
				b.WriteString("\n")
			}
		}
	}
	return strings.TrimSpace(b.String())
}

// NormalizeAndValidateTurnSupplementalContext is the single normalization
// contract shared by runtime admission and Engine rendering.
func NormalizeAndValidateTurnSupplementalContext(in []TurnSupplementalContextItem) ([]TurnSupplementalContextItem, error) {
	if len(in) == 0 {
		return nil, nil
	}
	if len(in) > MaxTurnSupplementalContextItems {
		return nil, fmt.Errorf("supplemental context contains %d items, maximum is %d", len(in), MaxTurnSupplementalContextItems)
	}
	out := make([]TurnSupplementalContextItem, 0, len(in))
	for index, item := range in {
		normalized, err := normalizeAndValidateTurnSupplementalContextItem(item)
		if err != nil {
			return nil, fmt.Errorf("supplemental context item %d: %w", index, err)
		}
		out = append(out, normalized)
	}
	rendered := renderTurnSupplementalContext(out)
	if !utf8.ValidString(rendered) {
		return nil, errors.New("supplemental context rendered payload must be valid UTF-8")
	}
	if len([]byte(rendered)) > MaxTurnSupplementalPayloadBytes {
		return nil, fmt.Errorf("supplemental context rendered payload is %d bytes, maximum is %d", len([]byte(rendered)), MaxTurnSupplementalPayloadBytes)
	}
	return out, nil
}

func normalizeAndValidateTurnSupplementalContextItem(item TurnSupplementalContextItem) (TurnSupplementalContextItem, error) {
	for field, value := range map[string]string{"kind": item.Kind, "title": item.Title, "text": item.Text} {
		if !utf8.ValidString(value) {
			return TurnSupplementalContextItem{}, fmt.Errorf("%s must be valid UTF-8", field)
		}
	}
	item.Kind = strings.TrimSpace(item.Kind)
	item.Title = strings.TrimSpace(item.Title)
	item.Text = strings.TrimSpace(item.Text)
	if utf8.RuneCountInString(item.Kind) > MaxTurnSupplementalContextKindRunes {
		return TurnSupplementalContextItem{}, fmt.Errorf("kind exceeds %d Unicode characters", MaxTurnSupplementalContextKindRunes)
	}
	if utf8.RuneCountInString(item.Title) > MaxTurnSupplementalContextTitleRunes {
		return TurnSupplementalContextItem{}, fmt.Errorf("title exceeds %d Unicode characters", MaxTurnSupplementalContextTitleRunes)
	}
	if utf8.RuneCountInString(item.Text) > MaxTurnSupplementalContextTextRunes {
		return TurnSupplementalContextItem{}, fmt.Errorf("text exceeds %d Unicode characters", MaxTurnSupplementalContextTextRunes)
	}
	if len(item.Metadata) > MaxTurnSupplementalMetadataPairs {
		return TurnSupplementalContextItem{}, fmt.Errorf("metadata contains %d pairs, maximum is %d", len(item.Metadata), MaxTurnSupplementalMetadataPairs)
	}
	metadata := make(map[string]string, len(item.Metadata))
	for rawKey, rawValue := range item.Metadata {
		if !utf8.ValidString(rawKey) || !utf8.ValidString(rawValue) {
			return TurnSupplementalContextItem{}, errors.New("metadata must be valid UTF-8")
		}
		key := strings.TrimSpace(rawKey)
		value := strings.TrimSpace(rawValue)
		if key == "" {
			return TurnSupplementalContextItem{}, errors.New("metadata key must be non-empty after normalization")
		}
		if len(key) > MaxTurnSupplementalMetadataKeyBytes {
			return TurnSupplementalContextItem{}, fmt.Errorf("metadata key exceeds %d bytes", MaxTurnSupplementalMetadataKeyBytes)
		}
		if utf8.RuneCountInString(value) > MaxTurnSupplementalMetadataValueRunes {
			return TurnSupplementalContextItem{}, fmt.Errorf("metadata value exceeds %d Unicode characters", MaxTurnSupplementalMetadataValueRunes)
		}
		if _, exists := metadata[key]; exists {
			return TurnSupplementalContextItem{}, fmt.Errorf("metadata contains duplicate normalized key %q", key)
		}
		metadata[key] = value
	}
	if len(metadata) == 0 {
		item.Metadata = nil
	} else {
		item.Metadata = metadata
	}
	if item.Kind == "" && item.Title == "" && item.Text == "" && len(item.Metadata) == 0 {
		return TurnSupplementalContextItem{}, errors.New("item must render non-empty content")
	}
	return item, nil
}

func (e *Engine) providerRequest(ctx context.Context, promptStore cache.Store, opts Options, step int, history []session.Message) (provider.Request, error) {
	toolDefinitions := appendControlToolDefinitions(opts.toolDefinitions, opts.ControlSpec)
	if err := validateConfiguredTools(toolDefinitions, opts.HostedToolDefinitions, true); err != nil {
		return provider.Request{}, err
	}
	systemPrompt := opts.toolSurface.systemPrompt
	if systemPrompt == "" {
		systemPrompt = e.memory.SystemPrompt
	}
	turnSurfaceID := strings.TrimSpace(opts.TurnID)
	if turnSurfaceID == "" {
		turnSurfaceID = strings.TrimSpace(opts.RunID)
	}
	turnSurface, frozen, err := cache.ResolveTurnSurface(ctx, promptStore, opts.PromptScopeID, turnSurfaceID, cache.TurnSurfaceSnapshot{
		Provider:              opts.ProviderName,
		Model:                 opts.Model,
		ReasoningLevel:        string(opts.Reasoning.Level),
		ReasoningBudgetTokens: opts.Reasoning.BudgetTokens,
		SystemPrompt:          systemPrompt,
		Tools:                 toolDefinitions,
		HostedTools:           convertHostedToolDefinitions(opts.HostedToolDefinitions),
		ContextPolicy:         opts.ContextPolicy,
		AdapterVersion:        cache.Version,
		CacheNamespace:        opts.CacheNamespace,
		StateCompatibilityKey: opts.StateCompatibilityKey,
	}, opts.toolSurface.refreshProviderSurface)
	if err != nil {
		return provider.Request{}, withFailureOrigin(err, FailureOriginContract)
	}
	if frozen {
		opts.ProviderName = turnSurface.Provider
		opts.Model = turnSurface.Model
		opts.Reasoning = provider.ReasoningSelection{Level: provider.ReasoningLevel(turnSurface.ReasoningLevel), BudgetTokens: turnSurface.ReasoningBudgetTokens}
		opts.ContextPolicy = turnSurface.ContextPolicy
		opts.CacheNamespace = turnSurface.CacheNamespace
		opts.StateCompatibilityKey = turnSurface.StateCompatibilityKey
		systemPrompt = turnSurface.SystemPrompt
		toolDefinitions = cloneProviderToolDefinitions(turnSurface.Tools)
		opts.HostedToolDefinitions = hostedToolDefinitions(turnSurface.HostedTools)
	}
	if err := cache.ValidateTurnModel(ctx, promptStore, opts.PromptScopeID, opts.TurnID, opts.ProviderName, opts.Model); err != nil {
		return provider.Request{}, withFailureOrigin(err, FailureOriginContract)
	}
	toolset, _, err := cache.EnsureCurrentToolsetWithOptions(ctx, promptStore, opts.PromptScopeID, opts.RunID, opts.ThreadID, opts.TurnID, opts.ProviderName, opts.Model, toolDefinitions, convertHostedToolDefinitions(opts.HostedToolDefinitions), time.Now(), cache.ToolsetOptions{AllowControlTools: true})
	if err != nil {
		return provider.Request{}, withFailureOrigin(err, FailureOriginStorage)
	}
	requestHistory, ephemeralUser, err := providerRequestProjection(opts, history)
	if err != nil {
		return provider.Request{}, err
	}
	canonicalHistory := requestHistory
	if err := session.ValidateToolHistory(canonicalHistory); err != nil {
		return provider.Request{}, withFailureOrigin(err, FailureOriginContract)
	}
	input := cache.BuildInput{
		PromptScopeID:  opts.PromptScopeID,
		RunID:          opts.RunID,
		ThreadID:       opts.ThreadID,
		TurnID:         opts.TurnID,
		Provider:       opts.ProviderName,
		Model:          opts.Model,
		AdapterVersion: cache.Version,
		CacheNamespace: opts.CacheNamespace,
		SystemPrompt:   systemPrompt,
		History:        canonicalHistory,
		Toolset:        toolset,
		HostedTools:    convertHostedToolDefinitions(opts.HostedToolDefinitions),
		Renderer:       rendererForProvider(e.provider),
		Now:            time.Now(),
	}
	var plan cache.RawPlan
	var messages []session.Message
	staged, stageOK := promptStore.(*cache.PreparedStore)
	if _, ok := e.provider.(projectedGateway); ok && stageOK {
		plan, messages, err = staged.PreviewGatewayPlan(ctx, input)
	} else {
		plan, messages, err = cache.BuildPlan(ctx, promptStore, input)
	}
	if err != nil {
		return provider.Request{}, withFailureOrigin(err, FailureOriginStorage)
	}
	plan.MessageRevisionID = opts.MessageRevisionID
	if opts.MessageRevisionID != "" {
		plan.RenderLineageKey = cache.HashStrings(plan.RenderLineageKey, opts.MessageRevisionID)
	}
	plan.RetrySourceEntryID = opts.RetrySourceEntryID
	plan.RetryRunID = opts.RunID
	if err := cache.ValidateCanonicalLineage(ctx, promptStore, opts.PromptScopeID, &plan, systemPrompt, toolDefinitions, convertHostedToolDefinitions(opts.HostedToolDefinitions), map[string]any{
		"provider": opts.ProviderName, "model": opts.Model,
		"reasoning": opts.Reasoning, "adapter_version": cache.Version,
		"state_compatibility_key": opts.StateCompatibilityKey,
	}, canonicalHistory, history); err != nil {
		if contextLineageCompactionRequired(err) {
			return provider.Request{}, err
		}
		return provider.Request{}, withFailureOrigin(err, FailureOriginContract)
	}
	if stageOK && staged.PendingGatewayPlan() {
		// Lineage has consumed this detached projection. Reuse its backing array
		// instead of retaining both canonical and request-sized message slices.
		messages = staged.TakeGatewayMessages(canonicalHistory)
	}
	if plan.CanonicalLineageReset {
		plan.PreviousResponseID = ""
	}
	surfaceChanged, identityChanged, err := cache.ProviderSurfaceChanges(ctx, promptStore, opts.PromptScopeID, plan.RenderLineageKey, turnSurface)
	if err != nil {
		return provider.Request{}, withFailureOrigin(err, FailureOriginStorage)
	}
	if surfaceChanged {
		plan.PreviousResponseID = ""
	}
	activeTools := cloneProviderToolDefinitions(toolset.Tools)
	activeHostedTools := hostedToolDefinitions(toolset.HostedTools)
	if err := validateNoLocalHostedToolNameConflict(activeTools, activeHostedTools); err != nil {
		return provider.Request{}, err
	}
	cachePolicy := cache.CachePolicy{
		Enabled:            true,
		Namespace:          opts.CacheNamespace,
		Retention:          opts.CacheRetention,
		PreferContinuation: true,
	}
	if cachePolicy.Retention == "" {
		if defaults, ok := e.provider.(provider.CacheRetentionDefault); ok {
			cachePolicy.Retention = defaults.DefaultCacheRetention()
		} else {
			cachePolicy.Retention = cache.RetentionInMemory
		}
	}
	cachePolicy.Enabled = cachePolicy.Retention != cache.RetentionNone
	if ephemeralUser != nil {
		cachePolicy.Enabled = false
		cachePolicy.Retention = cache.RetentionNone
		cachePolicy.PreferContinuation = false
		plan.PreviousResponseID = ""
	}
	if normalizer, ok := e.provider.(provider.CachePolicyNormalizer); ok {
		cachePolicy, err = normalizer.NormalizeCachePolicy(cachePolicy)
		if err != nil {
			return provider.Request{}, withFailureOrigin(err, FailureOriginProvider)
		}
	}
	if ephemeralUser != nil && (cachePolicy.Enabled || cachePolicy.Retention != cache.RetentionNone || cachePolicy.PreferContinuation) {
		return provider.Request{}, errors.New("supplemental context cache fence was weakened by provider normalization")
	}
	req := provider.Request{
		ModelContextEntryID: modelContextEntryID(history),
		RunID:               opts.RunID,
		ThreadID:            opts.ThreadID,
		TurnID:              opts.TurnID,
		PromptScopeID:       opts.PromptScopeID,
		TraceID:             opts.TraceID,
		Step:                step,
		Provider:            opts.ProviderName,
		Model:               opts.Model,
		Messages:            messages,
		EphemeralUser:       ephemeralUser,
		Tools:               activeTools,
		HostedTools:         activeHostedTools,
		RawPlan:             plan,
		Cache:               cachePolicy,
		ContextPolicy:       opts.ContextPolicy,
		MaxOutputTokens:     e.initialRequestOutput(opts.ContextPolicy),
		Reasoning:           opts.Reasoning,
		TurnSurface:         turnSurface,
		PreviousState:       provider.CloneState(opts.PreviousProviderState),
		Labels:              providerRequestLabels(opts.Labels),
	}
	if ephemeralUser != nil {
		req.PreviousState = nil
	}
	if plan.CanonicalLineageReset || identityChanged {
		req.PreviousState = nil
	}
	if surfaceChanged && req.PreviousState != nil && req.PreviousState.ReusePolicy == provider.StateReuseExactSurface {
		req.PreviousState = nil
	}
	if opts.providerState != nil && req.PreviousState == nil && opts.providerState.state != nil {
		if err := opts.providerState.clear(ctx); err != nil {
			return provider.Request{}, err
		}
	}
	return req, nil
}

func contextLineageCompactionRequired(err error) bool {
	return errors.Is(err, cache.ErrContextLineageMigrationNeeded)
}

func assembleMessages(systemPrompt string, history []session.Message) []session.Message {
	if strings.TrimSpace(systemPrompt) == "" {
		return append([]session.Message(nil), history...)
	}
	messages := make([]session.Message, 0, len(history)+1)
	messages = append(messages, session.Message{Role: session.System, Content: systemPrompt})
	messages = append(messages, history...)
	return messages
}

func systemPromptForOptions(e *Engine, opts Options) string {
	if strings.TrimSpace(opts.toolSurface.systemPrompt) != "" {
		return opts.toolSurface.systemPrompt
	}
	if e == nil || e.memory == nil {
		return ""
	}
	return e.memory.SystemPrompt
}

func (e *Engine) estimateRequestTokens(ctx context.Context, req provider.Request) (contextpolicy.RequestEstimate, error) {
	if estimator, ok := e.provider.(provider.TokenEstimator); ok {
		estimate, err := estimator.EstimateTokens(ctx, req)
		if err != nil {
			return contextpolicy.RequestEstimate{}, withFailureOrigin(err, FailureOriginProvider)
		}
		if err := validateProviderTokenEstimate(estimate); err != nil {
			return contextpolicy.RequestEstimate{}, err
		}
		return providerEstimateToContextEstimate(estimate, req.ContextPolicy), nil
	}
	estimate, err := provider.GenericRequestEstimate(req)
	if err != nil {
		return contextpolicy.RequestEstimate{}, err
	}
	if err := validateProviderTokenEstimate(estimate); err != nil {
		return contextpolicy.RequestEstimate{}, err
	}
	return providerEstimateToContextEstimate(estimate, req.ContextPolicy), nil
}

// Only the built-in, projection-only gateway can release its transient input
// before wire preparation. Other preparers can require the complete raw plan.
type projectedGateway interface {
	PrepareGatewayRequest(context.Context, *provider.Request) (provider.PreparedRequest, error)
}

func (e *Engine) prepareProviderRequest(ctx context.Context, req provider.Request, store *cache.PreparedStore) (provider.Request, error) {
	if preparer, ok := e.provider.(provider.RequestPreparer); ok {
		preparationCtx, cancel := context.WithCancel(ctx)
		var prepared provider.PreparedRequest
		var err error
		if gateway, ok := preparer.(projectedGateway); ok && store.PendingGatewayPlan() {
			usage := contextpolicy.EstimateMessageContext("", providerRequestHistoryMessages(req.Messages), req.ContextPolicy)
			prepared, err = gateway.PrepareGatewayRequest(preparationCtx, &req)
			req.PreviewUsage = &usage
		} else {
			prepared, err = preparer.PrepareRequest(preparationCtx, req)
		}
		if err != nil {
			cancel()
			return provider.Request{}, withFailureOrigin(err, FailureOriginProvider)
		}
		if prepared == nil {
			cancel()
			return provider.Request{}, withFailureOrigin(errors.New("provider returned a nil prepared request"), FailureOriginProvider)
		}
		req.Prepared = prepared
		req.PreparationCancel = cancel
		estimate := prepared.TokenEstimate()
		if err := validatePreparedTokenEstimate(estimate); err != nil {
			return provider.Request{}, errors.Join(err, closePreparedRequest(req))
		}
		fingerprint := strings.TrimSpace(prepared.PayloadFingerprint())
		if fingerprint == "" || len(fingerprint) > 512 || strings.ContainsAny(fingerprint, "\r\n\x00") {
			err := errors.New("prepared provider request requires a bounded single-line payload fingerprint")
			return provider.Request{}, errors.Join(err, closePreparedRequest(req))
		}
		req.RequestEstimate = providerEstimateToContextEstimate(estimate, req.ContextPolicy)
		req.RawPlan.PayloadHash = fingerprint
	} else {
		estimate, err := e.estimateRequestTokens(ctx, req)
		if err != nil {
			return provider.Request{}, err
		}
		req.RequestEstimate = estimate
		if hasher, ok := e.provider.(provider.PayloadHasher); ok && req.EphemeralUser == nil {
			payloadHash, err := hasher.PayloadHash(req)
			if err != nil {
				return provider.Request{}, withFailureOrigin(err, FailureOriginProvider)
			}
			req.RawPlan.PayloadHash = payloadHash
		}
	}
	if req.EphemeralUser == nil {
		req.RawPlan.RequestEstimate = req.RequestEstimate
		req.RawPlan.RequestShape = requestShapeHashes(req)
	} else {
		req.RequestEstimate.Breakdown = contextpolicy.ContextBreakdown{}
		req.RawPlan.PayloadHash = ""
		req.RawPlan.RequestEstimate = contextpolicy.RequestEstimate{}
		req.RawPlan.RequestShape = cache.RequestShapeHashes{}
	}
	return req, nil
}

func validatePreparedTokenEstimate(estimate provider.TokenEstimate) error {
	if err := validateProviderTokenEstimate(estimate); err != nil {
		return err
	}
	if estimate.Coverage != provider.TokenEstimateCoverageComplete {
		return fmt.Errorf("%w: prepared request estimate coverage=%q", ErrInvalidTokenEstimate, estimate.Coverage)
	}
	if estimate.Confidence != provider.EstimateExact && estimate.Confidence != provider.EstimateConservative && estimate.Confidence != provider.EstimateApproximate {
		return fmt.Errorf("%w: prepared request estimate confidence=%q", ErrInvalidTokenEstimate, estimate.Confidence)
	}
	if estimate.AttachmentTokens < 0 || estimate.AttachmentTokens > estimate.MessageTokens || estimate.PrefixTokens < 0 || estimate.MessageTokens < 0 || estimate.ToolDefinitionTokens < 0 || estimate.EstimatedInputTokens < 0 {
		return fmt.Errorf("%w: prepared request estimate contains negative tokens", ErrInvalidTokenEstimate)
	}
	components, ok := addNonnegativeTokenCounts(estimate.PrefixTokens, estimate.MessageTokens, estimate.ToolDefinitionTokens)
	if !ok {
		return fmt.Errorf("%w: prepared request token components overflow int64", ErrInvalidTokenEstimate)
	}
	if estimate.EstimatedInputTokens < components {
		return fmt.Errorf("%w: prepared request total %d is below component total %d", ErrInvalidTokenEstimate, estimate.EstimatedInputTokens, components)
	}
	return nil
}

func addNonnegativeTokenCounts(values ...int64) (int64, bool) {
	var total int64
	for _, value := range values {
		if value < 0 || value > math.MaxInt64-total {
			return 0, false
		}
		total += value
	}
	return total, true
}

func closePreparedRequest(req provider.Request) error {
	if req.PreparationCancel != nil {
		req.PreparationCancel()
	}
	return closePreparedAttempt(req)
}

// Closing an attempt preserves frozen replay until its logical preparation ends.
func closePreparedAttempt(req provider.Request) error {
	if req.Prepared == nil {
		return nil
	}
	if err := req.Prepared.Close(); err != nil {
		return withFailureOrigin(fmt.Errorf("close prepared provider request: %w", err), FailureOriginProvider)
	}
	return nil
}

func validateProviderTokenEstimate(estimate provider.TokenEstimate) error {
	if strings.TrimSpace(estimate.Source) == "" || estimate.Method == "" || contextpolicy.EstimateMethod(estimate.Method) == contextpolicy.EstimateMethodUnknown {
		return fmt.Errorf("%w: source=%q method=%q", ErrInvalidTokenEstimate, estimate.Source, estimate.Method)
	}
	return nil
}

func providerEstimateToContextEstimate(estimate provider.TokenEstimate, policy contextpolicy.Policy) contextpolicy.RequestEstimate {
	breakdown := estimate.Breakdown
	if breakdown.Source != "prepared_content_v4" && breakdown.Source != "" {
		breakdown.AttachmentTokens = estimate.AttachmentTokens
	}
	return contextpolicy.RequestEstimate{
		Characters:           estimate.Characters.Clone(),
		Breakdown:            breakdown,
		PrefixTokens:         estimate.PrefixTokens,
		MessageTokens:        estimate.MessageTokens,
		ToolDefinitionTokens: estimate.ToolDefinitionTokens,
		EstimatedInputTokens: estimate.EstimatedInputTokens,
		Source:               estimate.Source,
		Method:               contextpolicy.EstimateMethod(estimate.Method),
		Confidence:           contextpolicy.EstimateConfidence(estimate.Confidence),
	}.Normalized(policy)
}

func providerRequestMetadata(req provider.Request) map[string]any {
	if req.EphemeralUser != nil {
		return map[string]any{
			"request_id":              requestID(req.RunID, req.Step),
			"logical_request_id":      req.LogicalRequestID,
			"attempt_id":              req.AttemptID,
			"attempt_epoch":           req.AttemptEpoch,
			"attempt":                 req.Attempt,
			"has_ephemeral_overlay":   true,
			"compaction_generation":   req.RawPlan.CompactionGeneration,
			"compaction_window_id":    req.RawPlan.CompactionWindowID,
			"canonical_message_count": len(req.Messages),
			"raw_segment_count":       len(req.RawPlan.Segments),
			"local_tool_count":        len(req.Tools),
			"hosted_tool_count":       len(req.HostedTools),
			"prefix_hash":             shortHash(req.RawPlan.PrefixHash),
		}
	}
	estimate := req.RequestEstimate.Normalized(req.ContextPolicy)
	pressure := req.ContextPressure
	return map[string]any{
		"request_id":                  requestID(req.RunID, req.Step),
		"logical_request_id":          req.LogicalRequestID,
		"attempt_id":                  req.AttemptID,
		"attempt_epoch":               req.AttemptEpoch,
		"attempt":                     req.Attempt,
		"payload_hash":                req.RawPlan.PayloadHash,
		"request_estimate":            estimate,
		"context_pressure":            pressure,
		"compaction_generation":       req.RawPlan.CompactionGeneration,
		"context_projection_revision": req.RawPlan.ContextProjectionRevision,
		"canonical_lineage_reset":     req.RawPlan.CanonicalLineageReset,
		"compaction_window_id":        req.RawPlan.CompactionWindowID,
		"message_count":               len(req.Messages),
		"raw_segment_count":           len(req.RawPlan.Segments),
		"local_tool_count":            len(req.Tools),
		"hosted_tool_count":           len(req.HostedTools),
		"prefix_hash":                 shortHash(req.RawPlan.PrefixHash),
		"prefix_tokens":               estimate.PrefixTokens,
		"message_tokens":              estimate.MessageTokens,
		"tool_definition_tokens":      estimate.ToolDefinitionTokens,
		"estimated_input_tokens":      estimate.EstimatedInputTokens,
		"estimate_source":             estimate.Source,
		"estimate_method":             estimate.Method,
		"projected_input_tokens":      pressure.ProjectedInputTokens,
		"context_window":              pressure.ContextWindowTokens,
		"threshold_tokens":            pressure.ThresholdTokens,
		"request_safe_limit":          pressure.RequestSafeLimit,
		"output_headroom":             pressure.OutputHeadroomTokens,
		"pressure_signal":             pressure.Signal,
		"pressure_source":             pressure.Source,
		"pressure_anchor_reason":      req.PressureAnchorReason,
		"confidence":                  pressure.Confidence,
		"hard_limit_exceeded":         pressure.HardLimitExceeded,
	}
}

func providerAttemptMetadata(req provider.Request) map[string]any {
	return map[string]any{
		"logical_request_id": req.LogicalRequestID,
		"attempt_id":         req.AttemptID,
		"attempt_epoch":      req.AttemptEpoch,
		"attempt":            req.Attempt,
	}
}

func attemptEventMetadata(req provider.Request, base any) map[string]any {
	out := providerAttemptMetadata(req)
	if values, ok := base.(map[string]any); ok {
		return mergeAnyMetadata(out, values)
	}
	if base != nil {
		out["details"] = base
	}
	return out
}

func (e *Engine) prepareOrdinaryRequest(ctx context.Context, opts Options, step int, history []session.Message, tracker *ContextPressureTracker, metrics *RunMetrics, failures *int) (provider.Request, []session.Message, bool, error) {
	if err := validateContextBudget(opts.ContextPolicy); err != nil {
		return provider.Request{}, history, false, err
	}
	if modelContextFixedTokens(history) >= contextpolicy.RequestSafeLimitTokens(opts.ContextPolicy) {
		return provider.Request{}, history, false, ErrFixedContextOverBudget
	}
	compacted := false
	if manual, ok, err := pollManualCompaction(ctx, opts, step); err != nil {
		usage := contextpolicy.EstimateMessageContext(systemPromptForOptions(e, opts), history, opts.ContextPolicy)
		pressure := contextpolicy.PressureFromManual(usage, opts.ContextPolicy)
		e.emitManualCompactionPollDebug(ctx, opts, step, usage, pressure, err)
		if isExecutionCancellation(ctx, err) {
			return provider.Request{}, history, false, err
		}
	} else if ok {
		usage := contextpolicy.EstimateMessageContext(systemPromptForOptions(e, opts), history, opts.ContextPolicy)
		pressure := contextpolicy.PressureFromManual(usage, opts.ContextPolicy)
		next, req, _, err := e.runCompaction(ctx, opts, step, history, tracker, 1, false, compaction.TriggerManual, compaction.ReasonManual, usage, nil, pressure, manual, nil, ContextCompactDebugNextActionProviderRequest)
		if err == nil {
			if metrics != nil {
				metrics.Compactions++
			}
			return req, next, true, nil
		}
		if errors.Is(err, ErrCompactionNoop) {
			history = next
		} else if isExecutionCancellation(ctx, err) {
			return provider.Request{}, history, false, err
		}
	}

	req, err := e.buildProjectedProviderRequest(ctx, opts, step, history, tracker, 1, false, true)
	if err != nil {
		if provider.IsCapacityOverflow(err) {
			pressure, reason, capacity := compactionOverflowCause(err, tracker, opts.ContextPolicy, "prepare")
			next, replacement, compactErr := e.compactForPressure(ctx, opts, step, history, tracker, 1, false, compaction.TriggerOverflow, reason, pressure, nil, metrics, failures, capacity)
			if compactErr != nil {
				return provider.Request{}, history, false, overflowRecoveryError(err, compactErr)
			}
			return replacement, next, true, nil
		}
		if contextLineageCompactionRequired(err) {
			usage := contextpolicy.EstimateMessageContext(systemPromptForOptions(e, opts), history, opts.ContextPolicy)
			pressure := contextpolicy.PressureFromManual(usage, opts.ContextPolicy)
			next, migrated, _, compactErr := e.runCompaction(ctx, opts, step, history, tracker, 1, false, compaction.TriggerPreRequest, compaction.ReasonContextLineage, usage, failures, pressure, ManualCompactionRequest{}, nil, ContextCompactDebugNextActionProviderRequest)
			if compactErr != nil {
				return provider.Request{}, history, false, compactErr
			}
			if metrics != nil {
				metrics.Compactions++
			}
			return migrated, next, true, nil
		}
		return provider.Request{}, history, compacted, err
	}
	if tracker.hostedConflict != "" && !req.ContextPressure.HardLimitExceeded {
		if tracker.hostedConflict == hostedConflictIdentity(req) {
			return req, history, compacted, nil
		}
		tracker.hostedConflict = ""
	}
	early, err := e.summaryHeadroomReached(ctx, opts, history, req)
	if err != nil {
		return provider.Request{}, history, false, errors.Join(err, closePreparedRequest(req))
	}
	soft := (early || req.ContextPressure.CompactionNeeded) && !req.ContextPressure.HardLimitExceeded
	if !req.ContextPressure.HardLimitExceeded && (!soft || tracker.softNoopFingerprint != "" && tracker.softNoopFingerprint == softNoopIdentity(req)) {
		return req, history, compacted, nil
	}
	if soft {
		reason := compaction.ReasonThreshold
		if early {
			reason = compaction.ReasonSummaryHeadroom
		}
		next, replacement, compactErr := e.compactForPressure(ctx, opts, step, history, tracker, 1, false, compaction.TriggerPreRequest, reason, req.ContextPressure, compactionRequestSnapshot(req, tracker), metrics, failures)
		if errors.Is(compactErr, provider.ErrCompactionHostedToolsConflict) && !isExecutionCancellation(ctx, compactErr) {
			// Failure was reported by runCompaction. This already prepared
			// ordinary request remains legal under optional pressure.
			tracker.hostedConflict = hostedConflictIdentity(req)
			return req, history, false, nil
		}
		if errors.Is(compactErr, ErrCompactionNoop) {
			tracker.softNoopFingerprint = softNoopIdentity(req)
			return req, history, false, nil
		}
		if closeErr := closePreparedRequest(req); closeErr != nil {
			return provider.Request{}, history, false, errors.Join(compactErr, closeErr)
		}
		if compactErr != nil {
			return provider.Request{}, history, false, compactErr
		}
		return replacement, next, true, nil
	}
	validation := compactedRequestValidationForRequest(req)
	// Before compaction, use only provider-estimated fixed components. A total
	// without a breakdown cannot prove that history is non-compressible.
	validation.FixedInputTokens = fixedInputTokens(validation.RequestEstimate) + modelContextFixedTokens(history)
	if validation.FixedInputTokens >= validation.RequestSafeLimit {
		err := fixedContextBudgetError(req, validation)
		return provider.Request{}, history, compacted, errors.Join(err, closePreparedRequest(req))
	}
	if err := closePreparedRequest(req); err != nil {
		return provider.Request{}, history, compacted, err
	}

	// This hard-limit candidate can never be sent. Keep only decision evidence
	// while the complete history is being verified and summarized.
	before, snapshot := req.ContextPressure, compactionRequestSnapshot(req, tracker)
	// Bind this compression to the just-measured business surface. The options
	// are local to this decision and are never reused for the next step.
	if store, ok := req.PromptStore.(*cache.PreparedStore); ok && store.PendingGatewayPlan() {
		surface := summarySurface(req)
		opts.measuredSummarySurface = &surface
	}
	req = provider.Request{}
	next, req, err := e.compactForPressure(ctx, opts, step, history, tracker, 1, false, compaction.TriggerPreRequest, compaction.ReasonThreshold, before, snapshot, metrics, failures)
	if err != nil {
		return provider.Request{}, history, compacted, err
	}
	return req, next, true, nil
}

func (e *Engine) emitManualCompactionPollDebug(ctx context.Context, opts Options, step int, usage contextpolicy.Usage, pressure contextpolicy.ContextPressure, err error) {
	if err == nil {
		return
	}
	status := ContextCompactDebugStatusFailed
	nextAction := ContextCompactDebugNextActionProviderRequest
	if isExecutionCancellation(ctx, err) {
		status = ContextCompactDebugStatusCancelled
		nextAction = ContextCompactDebugNextActionFailTurn
	}
	e.emitCompactionDebug(opts, step, "", ContextCompactDebugStagePoll, status, compaction.TriggerManual, compaction.ReasonManual, pressure, usage, ManualCompactionRequest{}, map[string]any{
		"next_action": nextAction,
	}, err, time.Time{})
}

func (e *Engine) buildProjectedProviderRequest(ctx context.Context, opts Options, step int, history []session.Message, tracker *ContextPressureTracker, attempt int, overflowRetried, verifyThreshold bool) (provider.Request, error) {
	promptStore := cache.NewPreparedStore(e.prompt)
	req, err := e.providerRequest(ctx, promptStore, opts, step, history)
	if err != nil {
		return provider.Request{}, err
	}
	req.PromptStore = promptStore
	req.Attempt = attempt
	req.OverflowRetried = overflowRetried
	req.LogicalRequestID = strings.TrimSpace(opts.LogicalRequestID)
	if req.LogicalRequestID == "" {
		req.LogicalRequestID = fmt.Sprintf("%s:logical", opts.RunID)
	}
	if err := e.prepareProviderAttempt(&req); err != nil {
		return provider.Request{}, err
	}
	req, err = e.prepareProviderRequest(ctx, req, promptStore)
	if err != nil {
		return provider.Request{}, err
	}
	enforceInputLimit, _ := req.Prepared.(provider.PreparedInputTokenLimit)
	if enforceInputLimit != nil && enforceInputLimit.EnforceInputTokenLimit() && opts.MaxInputTokens > 0 && req.RequestEstimate.EstimatedInputTokens > opts.MaxInputTokens {
		e.emit(opts, event.Event{
			Type: event.BudgetExceeded, TraceID: opts.TraceID, RunID: opts.RunID, ThreadID: opts.ThreadID,
			Step: step, Provider: opts.ProviderName, Model: opts.Model,
			Message: fmt.Sprintf("estimated input tokens %d exceeded limit %d", req.RequestEstimate.EstimatedInputTokens, opts.MaxInputTokens),
			Metrics: BudgetMetrics{Type: "input_tokens", Used: float64(req.RequestEstimate.EstimatedInputTokens), Limit: float64(opts.MaxInputTokens)},
		})
		err := fmt.Errorf("%w: estimated_input_tokens=%d limit=%d", ErrInputTokenBudgetExceeded, req.RequestEstimate.EstimatedInputTokens, opts.MaxInputTokens)
		return provider.Request{}, errors.Join(withFailureOrigin(err, FailureOriginContract), closePreparedRequest(req))
	}
	var providerHistory []session.Message
	if tracker != nil && tracker.anchor.InputMeasurementQualified {
		providerHistory, _, _ = session.ProjectProviderHistory(history, "")
	}
	req.ContextPressure = tracker.Project(req, providerHistory)
	req.PressureAnchorReason = tracker.anchorReason
	if verifyThreshold {
		if err := verifyCompactionPressure(ctx, &req); err != nil {
			return provider.Request{}, errors.Join(err, closePreparedRequest(req))
		}
	}
	req, err = e.finalizeRequestOutput(ctx, req)
	if err != nil {
		return provider.Request{}, errors.Join(err, closePreparedRequest(req))
	}
	if req.EphemeralUser == nil {
		if p, ok := req.Prepared.(requestmeasure.Prepared); ok && !req.ContextPressure.HardLimitExceeded {
			req.RawPlan.MeasurementPrefix = p.InputMeasurementPrefix()
		}
		req.RawPlan.ProjectedPressure = req.ContextPressure
		req.RawPlan.RequestShape = requestShapeHashes(req)
	} else {
		req.RawPlan.ProjectedPressure = contextpolicy.ContextPressure{}
		req.RawPlan.RequestShape = cache.RequestShapeHashes{}
	}
	if !req.ContextPressure.HardLimitExceeded {
		if messages, err := promptStore.Materialize(ctx, &req.RawPlan, history); err != nil {
			return provider.Request{}, errors.Join(withFailureOrigin(err, FailureOriginStorage), closePreparedRequest(req))
		} else if messages != nil {
			req.Messages, req.PreviewUsage = messages, nil
		}
	}
	// Materialized transport messages need not include the canonical checkpoint.
	if req.RawPlan.CompactionGeneration > 0 {
		for _, m := range history {
			if m.Kind == session.MessageKindCompactionSummary && m.CompactionID == req.RawPlan.CompactionEntryID && m.CompactionGeneration == req.RawPlan.CompactionGeneration {
				req.CompactionOperationID = m.CompactionOperationID
				break
			}
		}
	}
	return req, nil
}

// Preserve the recovery failure's classification while retaining the rejected
// provider request as evidence. An unsafe cut or capacity limit remains a
// provider failure; storage and contract failures must not be hidden by it.
func overflowRecoveryError(providerErr, compactionErr error) error {
	if !errors.Is(compactionErr, compaction.ErrNoCutPoint) && !provider.IsCapacityOverflow(compactionErr) {
		compactionErr = withFailureOrigin(compactionErr, FailureOriginContract)
	}
	return errors.Join(compactionErr, providerErr)
}

func (e *Engine) sendOrdinaryProviderRequest(ctx context.Context, opts Options, step int, req provider.Request, history []session.Message, tracker *ContextPressureTracker, metrics *RunMetrics, failures *int) (provider.Request, []session.Message, StepOutput, int64, bool, error) {
	req, stepOutput, latency, overflow, err := e.sendProviderRequestWithRetry(ctx, opts, step, req, metrics)
	var preparation interface{ RequestReprepareRequired() bool }
	if err != nil && errors.As(err, &preparation) && preparation.RequestReprepareRequired() {
		// This is a new logical preparation, never a mutation of frozen replay.
		// The provider rejected references before admitting a response or tools.
		e.emit(opts, event.Event{Type: event.ProviderRetry, TraceID: opts.TraceID, RunID: opts.RunID, ThreadID: opts.ThreadID, Step: step, Provider: opts.ProviderName, Model: opts.Model, Message: "image_reference_refresh", Metadata: providerAttemptMetadata(req)})
		next, prepareErr := e.buildProjectedProviderRequest(ctx, opts, step, history, tracker, req.Attempt+1, false, false)
		if prepareErr != nil {
			return req, history, StepOutput{}, latency, false, errors.Join(err, prepareErr)
		}
		var extra int64
		req, stepOutput, extra, overflow, err = e.sendProviderRequestWithRetry(ctx, opts, step, next, metrics)
		latency += extra
	}
	if err == nil || !overflow {
		return req, history, stepOutput, latency, false, err
	}
	pressure, reason, capacity := compactionOverflowCause(err, tracker, opts.ContextPolicy, "response")
	next, retryReq, compactErr := e.compactForPressure(ctx, opts, step, history, tracker, 2, true, compaction.TriggerOverflow, reason, pressure, compactionRequestSnapshot(req, tracker), metrics, failures, capacity)
	if compactErr != nil {
		return req, history, StepOutput{}, latency, false, overflowRecoveryError(err, compactErr)
	}
	history = next
	retryReq, stepOutput, retryLatency, overflow, err := e.sendProviderRequestWithRetry(ctx, opts, step, retryReq, metrics)
	latency += retryLatency
	if overflow {
		return retryReq, history, stepOutput, latency, true, withFailureOrigin(fmt.Errorf("provider capacity recovery exhausted: %w", err), FailureOriginProvider)
	}
	return retryReq, history, stepOutput, latency, true, err
}

func (e *Engine) sendPhysicalProviderAttempt(ctx context.Context, opts Options, step int, req provider.Request, metrics *RunMetrics) (out StepOutput, latency int64, overflow bool, retErr error) {
	if req.Prepared != nil {
		defer func() {
			if closeErr := closePreparedAttempt(req); closeErr != nil {
				retErr = &failureOriginError{origin: FailureOriginContract, err: errors.Join(retErr, closeErr)}
				overflow = false
			}
		}()
	}
	if req.AttemptEpoch <= 0 || req.AttemptEpoch-1 != e.attemptEpoch {
		return StepOutput{}, 0, false, withFailureOrigin(errors.New("unexpected provider attempt epoch"), FailureOriginContract)
	}
	var releaseProviderStart func()
	if opts.ProviderRequestGate != nil {
		var err error
		releaseProviderStart, err = opts.ProviderRequestGate(ctx)
		if err != nil {
			return StepOutput{}, 0, false, withFailureOrigin(err, FailureOriginContract)
		}
	}
	releaseProviderGate := func() {
		if releaseProviderStart != nil {
			releaseProviderStart()
			releaseProviderStart = nil
		}
	}
	promptStore := e.prompt
	if req.PromptStore != nil {
		promptStore = req.PromptStore
	}
	if _, err := cache.RecordProviderRequest(ctx, promptStore, providerRequestSnapshot(req)); err != nil {
		releaseProviderGate()
		return StepOutput{}, 0, false, withFailureOrigin(err, FailureOriginStorage)
	}
	e.attemptEpoch = req.AttemptEpoch
	if metrics != nil {
		metrics.LLMRequests++
	}
	messageCount := len(req.Messages)
	if req.EphemeralUser != nil {
		messageCount++
	}
	e.emit(opts, event.Event{Type: event.ProviderRequest, TraceID: opts.TraceID, RunID: opts.RunID, ThreadID: opts.ThreadID, Step: step, Provider: opts.ProviderName, Model: opts.Model, Message: fmt.Sprintf("%d messages, %d raw segments, %d local tools, %d hosted tools, prefix %s", messageCount, len(req.RawPlan.Segments), len(req.Tools), len(req.HostedTools), shortHash(req.RawPlan.PrefixHash)), Metadata: mergeAnyMetadata(providerRequestMetadata(req), toolSurfaceMetadata(opts))})
	attempt := providerattempt.StartAttempt(ctx, opts.ProviderRequestTimeoutPolicy, req)
	defer attempt.Close()
	ctx, capture := providertransport.WithCapture(attempt.Context())
	defer func() {
		record := provider.TerminalResponse(req, requestID(opts.RunID, step), out.ResponseID, out.Usage, capture, retErr)
		evidence := record.AttemptEvidence
		evidence.Role = "generation"
		evidence.OperationID = req.CompactionOperationID
		evidence.CompactionID = req.RawPlan.CompactionEntryID
		evidence.Generation = req.RawPlan.CompactionGeneration
		out.response = &record
	}()
	started := time.Now()
	var stream <-chan provider.StreamEvent
	var err error
	if req.Prepared != nil {
		stream, err = req.Prepared.Stream(ctx)
	} else {
		stream, err = e.provider.Stream(ctx, req)
	}
	releaseProviderGate()
	err = attempt.Error(err)
	latency = time.Since(started).Milliseconds()
	if provider.IsCapacityOverflow(err) {
		return StepOutput{}, latency, true, withFailureOrigin(err, FailureOriginProvider)
	}
	if err != nil {
		return StepOutput{}, latency, false, withFailureOrigin(err, FailureOriginProvider)
	}
	out, err = e.consume(ctx, opts, step, stream, req, attempt)
	err = attempt.Error(err)
	latency = time.Since(started).Milliseconds()
	if provider.IsCapacityOverflow(err) {
		return out, latency, true, withFailureOrigin(err, FailureOriginProvider)
	}
	return out, latency, false, withFailureOrigin(err, FailureOriginProvider)
}

// Execution cancellation is established by its owning context, never by a
// physical request's deadline. Independent failures retain their origin.
func isExecutionCancellation(ctx context.Context, err error) bool {
	return ctx.Err() != nil && (isContextCancellation(err) || failureOrigin(Failed, err) == FailureOriginProvider)
}

func isContextCancellation(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

func compactionErrorNextAction(ctx context.Context, trigger compaction.Trigger, reason compaction.Reason, configured string, err error) string {
	if isExecutionCancellation(ctx, err) {
		return ContextCompactDebugNextActionFailTurn
	}
	if trigger == compaction.TriggerManual && reason == compaction.ReasonManual && strings.TrimSpace(configured) == ContextCompactDebugNextActionProviderRequest {
		return ContextCompactDebugNextActionProviderRequest
	}
	return ContextCompactDebugNextActionFailTurn
}

func (e *Engine) compactForPressure(ctx context.Context, opts Options, step int, history []session.Message, tracker *ContextPressureTracker, attempt int, overflowRetried bool, trigger compaction.Trigger, reason compaction.Reason, pressure contextpolicy.ContextPressure, candidate *observation.CompactionRequestSnapshot, metrics *RunMetrics, failures *int, capacity ...*observation.CompactionCapacity) ([]session.Message, provider.Request, error) {
	usage := contextpolicy.EstimateMessageContext(systemPromptForOptions(e, opts), history, opts.ContextPolicy)
	next, req, _, err := e.runCompaction(ctx, opts, step, history, tracker, attempt, overflowRetried, trigger, reason, usage, failures, pressure, ManualCompactionRequest{}, candidate, ContextCompactDebugNextActionProviderRequest, capacity...)
	if err != nil {
		return history, provider.Request{}, err
	}
	if metrics != nil {
		metrics.Compactions++
	}
	return next, req, nil
}

func pollManualCompaction(ctx context.Context, opts Options, step int) (ManualCompactionRequest, bool, error) {
	source := opts.ManualCompactions
	if source == nil {
		return ManualCompactionRequest{}, false, nil
	}
	request, ok, err := source.PollManualCompaction(ctx, ManualCompactionPollRequest{
		RunID:         opts.RunID,
		ThreadID:      opts.ThreadID,
		TurnID:        opts.TurnID,
		TraceID:       opts.TraceID,
		PromptScopeID: opts.PromptScopeID,
		Step:          step,
	})
	if err != nil || !ok {
		return ManualCompactionRequest{}, ok, err
	}
	request.RequestID = strings.TrimSpace(request.RequestID)
	request.Source = strings.TrimSpace(request.Source)
	if request.RequestID == "" {
		return ManualCompactionRequest{}, false, errors.New("manual compaction request id is required")
	}
	if request.Source == "" {
		return ManualCompactionRequest{}, false, errors.New("manual compaction source is required")
	}
	return request, true, nil
}

func providerRequestSnapshot(req provider.Request) cache.ProviderRequestSnapshot {
	plan := req.RawPlan
	hasEphemeralOverlay := req.EphemeralUser != nil
	if hasEphemeralOverlay {
		plan.PayloadHash = ""
		plan.PreviousResponseID = ""
		plan.RequestEstimate = contextpolicy.RequestEstimate{}
		plan.ProjectedPressure = contextpolicy.ContextPressure{}
		plan.RequestShape = cache.RequestShapeHashes{}
	}
	return cache.ProviderRequestSnapshot{
		ModelContextEntryID: req.ModelContextEntryID,
		PromptScopeID:       req.PromptScopeID,
		RunID:               req.RunID,
		ThreadID:            req.ThreadID,
		TurnID:              req.TurnID,
		Step:                req.Step,
		LogicalRequestID:    req.LogicalRequestID,
		AttemptID:           req.AttemptID,
		AttemptEpoch:        req.AttemptEpoch,
		Attempt:             req.Attempt,
		OverflowRetried:     req.OverflowRetried,
		Provider:            req.Provider,
		Model:               req.Model,
		Cache:               req.Cache,
		RawPlan:             plan,
		TurnSurface:         req.TurnSurface,
		HasEphemeralOverlay: hasEphemeralOverlay,
	}
}

func validateNoLocalHostedToolNameConflict(local []tools.ToolDefinition, hosted []provider.HostedToolDefinition) error {
	if len(local) == 0 || len(hosted) == 0 {
		return nil
	}
	localNames := map[string]struct{}{}
	for _, def := range local {
		if def.Name != "" {
			localNames[def.Name] = struct{}{}
		}
	}
	for _, def := range hosted {
		if def.Name == "" {
			continue
		}
		if _, ok := localNames[def.Name]; ok {
			return fmt.Errorf("tool %q cannot be exposed as both a local tool and a provider-hosted tool", def.Name)
		}
	}
	return nil
}

func validateConfiguredTools(local []tools.ToolDefinition, hosted []provider.HostedToolDefinition, allowControl bool) error {
	_, _, err := cache.NormalizeToolsetChecked(local, convertHostedToolDefinitions(hosted), cache.ToolsetOptions{AllowControlTools: allowControl})
	return withFailureOrigin(err, FailureOriginContract)
}

func (e *Engine) runCompaction(ctx context.Context, opts Options, step int, history []session.Message, tracker *ContextPressureTracker, attempt int, overflowRetried bool, trigger compaction.Trigger, reason compaction.Reason, usage contextpolicy.Usage, failures *int, beforePressure contextpolicy.ContextPressure, manual ManualCompactionRequest, candidate *observation.CompactionRequestSnapshot, nextAction string, capacity ...*observation.CompactionCapacity) ([]session.Message, provider.Request, compaction.Result, error) {
	if err := validateContextBudget(opts.ContextPolicy); err != nil {
		return nil, provider.Request{}, compaction.Result{}, err
	}
	operationID := compactionOperationID(opts.RunID, step, trigger, reason, manual)
	lifecycle := compactionLifecycleRequest(operationID, trigger, manual)
	lifecycle.decision = (&observation.CompactionDecision{Before: candidate, Pressure: configbridge.PublicContextPressure(beforePressure)}).Clone()
	if len(capacity) > 0 && capacity[0] != nil {
		v := *capacity[0]
		lifecycle.decision.Capacity = &v
	}
	e.emit(opts, event.Event{
		Type:     event.ContextCompact,
		TraceID:  opts.TraceID,
		RunID:    opts.RunID,
		ThreadID: opts.ThreadID,
		Step:     step,
		Provider: opts.ProviderName,
		Model:    opts.Model,
		Message:  fmt.Sprintf("%s/%s", trigger, reason),
		Metrics:  usage,
		Metadata: compactionStartMetadata(operationID, trigger, reason, beforePressure, usage, lifecycle),
	})
	previous, err := activeCompactionReference(history)
	if err != nil {
		e.emitCompactionFailed(opts, step, operationID, trigger, reason, beforePressure, usage, lifecycle, err)
		return nil, provider.Request{}, compaction.Result{}, err
	}
	beginDebug := map[string]any{
		"history_message_count": len(history),
		"consecutive_failures":  derefInt(failures),
	}
	if opts.PreviousProviderState != nil {
		beginDebug["provider_state_kind"] = strings.TrimSpace(opts.PreviousProviderState.Kind)
	}
	e.emitCompactionDebug(opts, step, operationID, ContextCompactDebugStageBegin, ContextCompactDebugStatusRunning, trigger, reason, beforePressure, usage, lifecycle, beginDebug, nil, time.Time{})
	policy := compactionPolicyForUsage(opts.ContextPolicy, usage)
	if noop, noopReason := manualCompactionNoopReason(policy, usage, history, trigger, reason); noop {
		meta := withCompactionNextAction(cloneAnyMap(beginDebug), strings.TrimSpace(nextAction))
		meta["noop_reason"] = noopReason
		e.emitCompactionDebug(opts, step, operationID, ContextCompactDebugStagePreflight, ContextCompactDebugStatusOK, trigger, reason, beforePressure, usage, lifecycle, meta, nil, time.Time{})
		e.emitCompactionNoop(opts, step, operationID, trigger, noopReason, beforePressure, usage, lifecycle)
		return append([]session.Message(nil), history...), provider.Request{}, compaction.Result{}, ErrCompactionNoop
	}
	if failures != nil && *failures >= opts.ContextPolicy.MaxCompactionFailures {
		err := fmt.Errorf("compaction failure circuit breaker reached after %d failures", *failures)
		e.emitCompactionDebug(opts, step, operationID, ContextCompactDebugStagePreflight, ContextCompactDebugStatusFailed, trigger, reason, beforePressure, usage, lifecycle, withCompactionNextAction(beginDebug, compactionErrorNextAction(ctx, trigger, reason, nextAction, err)), err, time.Time{})
		e.emitCompactionFailed(opts, step, operationID, trigger, reason, beforePressure, usage, lifecycle, err)
		return nil, provider.Request{}, compaction.Result{}, err
	}
	manager := e.compactor
	if manager == nil {
		err := errors.New("compaction manager is required when context exceeds policy")
		e.emitCompactionDebug(opts, step, operationID, ContextCompactDebugStagePreflight, ContextCompactDebugStatusFailed, trigger, reason, beforePressure, usage, lifecycle, withCompactionNextAction(beginDebug, compactionErrorNextAction(ctx, trigger, reason, nextAction, err)), err, time.Time{})
		e.emitCompactionFailed(opts, step, operationID, trigger, reason, beforePressure, usage, lifecycle, err)
		return nil, provider.Request{}, compaction.Result{}, err
	}
	e.emitCompactionDebug(opts, step, operationID, ContextCompactDebugStagePreflight, ContextCompactDebugStatusOK, trigger, reason, beforePressure, usage, lifecycle, beginDebug, nil, time.Time{})
	baseDetails := map[string]string{
		"run_id":                 opts.RunID,
		"thread_id":              opts.ThreadID,
		"turn_id":                opts.TurnID,
		"trace_id":               opts.TraceID,
		"prompt_scope_id":        opts.PromptScopeID,
		"context_window":         fmt.Sprintf("%d", usage.ContextWindow),
		"threshold_tokens":       fmt.Sprintf("%d", usage.ThresholdTokens),
		"max_output_tokens":      fmt.Sprintf("%d", usage.MaxOutputTokens),
		"output_headroom_tokens": fmt.Sprintf("%d", usage.OutputHeadroom),
		"auto_compact_ratio_pct": fmt.Sprintf("%d", usage.AutoCompactRatio),
		"tokens_before":          fmt.Sprintf("%d", usage.InputTokens),
		"consecutive_failures":   fmt.Sprintf("%d", derefInt(failures)),
	}
	var result compaction.Result
	var active []session.Message
	var req provider.Request
	var validation compactedRequestValidation
	softPressure := trigger == compaction.TriggerPreRequest && (reason == compaction.ReasonThreshold || reason == compaction.ReasonSummaryHeadroom) && !beforePressure.HardLimitExceeded
	for compactAttempt := 1; compactAttempt <= maxCompactionConvergenceAttempts; compactAttempt++ {
		attemptStarted := time.Now()
		details := cloneStringMap(baseDetails)
		details["compaction_convergence_attempt"] = fmt.Sprintf("%d", compactAttempt)
		attemptDebug := map[string]any{
			"compaction_convergence_attempt":  compactAttempt,
			"history_message_count":           len(history),
			"compacted_context_target_tokens": policy.CompactedContextTargetTokens,
			"recent_tail_tokens":              policy.RecentTailTokens,
			"recent_user_tokens":              policy.RecentUserTokens,
		}
		e.emitCompactionDebug(opts, step, operationID, ContextCompactDebugStageGenerateAttemptStart, ContextCompactDebugStatusRunning, trigger, reason, beforePressure, usage, lifecycle, attemptDebug, nil, time.Time{})
		result, active, err = manager.Compact(ctx, CompactionRequest{
			SummaryInputLimit:   opts.MaxInputTokens,
			SummaryMeasurements: tracker.summaryMeasurements(),
			SummaryCandidate:    e.candidateForHistory(history, trigger, reason, compactAttempt),
			SummaryWindow:       opts.ContextPolicy.ContextWindowTokens,
			SummaryBase: func() (provider.Request, error) {
				if opts.measuredSummarySurface != nil {
					return *opts.measuredSummarySurface, nil
				}
				return e.summaryBase(ctx, opts, step, history, reason)
			},
			SummaryProgress: func(phase string, batch, attempt int, progress map[string]any) {
				if progress == nil {
					progress = make(map[string]any, 4)
				}
				progress["summary_phase"] = phase
				progress["summary_batch"] = batch
				progress["summary_attempt"] = attempt
				progress["compaction_convergence_attempt"] = compactAttempt
				e.emitCompactionDebug(opts, step, operationID, "summary_progress", ContextCompactDebugStatusRunning, trigger, reason, beforePressure, usage, lifecycle, progress, nil, time.Time{})
			},
			RunID:                     opts.RunID,
			ThreadID:                  opts.ThreadID,
			TurnID:                    opts.TurnID,
			TraceID:                   opts.TraceID,
			PromptScopeID:             opts.PromptScopeID,
			Step:                      step,
			OperationID:               operationID,
			RequestID:                 lifecycle.RequestID,
			Source:                    lifecycle.Source,
			SupplementalAnchorEntryID: opts.supplementalAnchorEntryID,
			History:                   history,
			Policy:                    policy,
			Trigger:                   trigger,
			Reason:                    reason,
			Phase:                     compaction.PhaseGenerate,
			Provider:                  e.provider,
			ProviderName:              opts.ProviderName,
			Model:                     opts.Model,
			PreviousCompactionID:      previous.ID,
			PreviousGeneration:        previous.Generation,
			PreviousWindowID:          previous.WindowID,
			PreviousSummary:           previous.Summary,
			ContextUsage:              usage,
			Details:                   details,
		})
		if err != nil {
			status := ContextCompactDebugStatusFailed
			if isExecutionCancellation(ctx, err) {
				status = ContextCompactDebugStatusCancelled
			}
			action := compactionErrorNextAction(ctx, trigger, reason, nextAction, err)
			if softPressure && status != ContextCompactDebugStatusCancelled && errors.Is(err, provider.ErrCompactionHostedToolsConflict) {
				action = ContextCompactDebugNextActionProviderRequest
			}
			e.emitCompactionDebug(opts, step, operationID, ContextCompactDebugStageGenerateAttemptComplete, status, trigger, reason, beforePressure, usage, lifecycle, withCompactionNextAction(attemptDebug, action), err, attemptStarted)
			if manualCompactionNoopError(err, trigger, reason) || (softPressure && errors.Is(err, compaction.ErrNoCutPoint)) {
				e.emitCompactionNoop(opts, step, operationID, trigger, "no_compactable_context", beforePressure, usage, lifecycle)
				return append([]session.Message(nil), history...), provider.Request{}, compaction.Result{}, ErrCompactionNoop
			}
			break
		}
		if err = validateCompactionResultIdentity(result, CompactionRequest{
			OperationID:          operationID,
			RequestID:            lifecycle.RequestID,
			Source:               lifecycle.Source,
			PreviousCompactionID: previous.ID,
			PreviousGeneration:   previous.Generation,
			PreviousWindowID:     previous.WindowID,
		}); err != nil {
			break
		}
		attemptDoneDebug := cloneAnyMap(attemptDebug)
		attemptDoneDebug["active_message_count"] = len(active)
		attemptDoneDebug["compaction_id"] = result.CompactionID
		attemptDoneDebug["compaction_generation"] = result.CompactionGeneration
		attemptDoneDebug["compaction_window_id"] = result.CompactionWindowID
		attemptDoneDebug["tokens_after_estimate"] = result.TokensAfterEstimate
		attemptDoneDebug["context_after"] = result.UsageAfter
		e.emitCompactionDebug(opts, step, operationID, ContextCompactDebugStageGenerateAttemptComplete, ContextCompactDebugStatusOK, trigger, reason, beforePressure, usage, lifecycle, attemptDoneDebug, nil, attemptStarted)
		if manualCompactionResultHasInsufficientSavings(result, trigger, reason) || (softPressure && result.TokensBefore > 0 && result.TokensAfterEstimate >= result.TokensBefore) {
			noopMeta := withCompactionNextAction(cloneAnyMap(attemptDoneDebug), strings.TrimSpace(nextAction))
			noopMeta["noop_reason"] = "insufficient_savings"
			e.emitCompactionDebug(opts, step, operationID, ContextCompactDebugStageRequestValidation, ContextCompactDebugStatusOK, trigger, reason, beforePressure, usage, lifecycle, noopMeta, nil, time.Time{})
			e.emitCompactionNoop(opts, step, operationID, trigger, "insufficient_savings", beforePressure, usage, lifecycle)
			return append([]session.Message(nil), history...), provider.Request{}, compaction.Result{}, ErrCompactionNoop
		}

		if trigger == compaction.TriggerOverflow && (reason == "image_count" || reason == "image_bytes") && imageOccurrences(history) > 0 && imageOccurrences(active) >= imageOccurrences(history) {
			err = errors.New("compaction cannot reduce required image capacity")
			break
		}
		rebuildStarted := time.Now()
		e.emitCompactionDebug(opts, step, operationID, ContextCompactDebugStageRequestRebuildStart, ContextCompactDebugStatusRunning, trigger, reason, beforePressure, usage, lifecycle, map[string]any{
			"compaction_convergence_attempt": compactAttempt,
			"active_message_count":           len(active),
			"compaction_id":                  result.CompactionID,
			"compaction_generation":          result.CompactionGeneration,
			"compaction_window_id":           result.CompactionWindowID,
		}, nil, time.Time{})
		candidateOptions := opts
		candidateOptions.PreviousProviderState, candidateOptions.providerState = nil, nil
		req, err = e.buildProjectedProviderRequest(ctx, candidateOptions, step, active, tracker, attempt, overflowRetried, false)
		if err != nil {
			status := ContextCompactDebugStatusFailed
			if isExecutionCancellation(ctx, err) {
				status = ContextCompactDebugStatusCancelled
			}
			e.emitCompactionDebug(opts, step, operationID, ContextCompactDebugStageRequestRebuildComplete, status, trigger, reason, beforePressure, usage, lifecycle, withCompactionNextAction(map[string]any{
				"compaction_convergence_attempt": compactAttempt,
				"active_message_count":           len(active),
				"compaction_id":                  result.CompactionID,
				"compaction_generation":          result.CompactionGeneration,
				"compaction_window_id":           result.CompactionWindowID,
			}, compactionErrorNextAction(ctx, trigger, reason, nextAction, err)), err, rebuildStarted)
			break
		}
		messageCount := len(req.Messages)
		if req.PreviewUsage != nil {
			messageCount = len(req.RawPlan.SegmentIDs)
		}
		e.emitCompactionDebug(opts, step, operationID, ContextCompactDebugStageRequestRebuildComplete, ContextCompactDebugStatusOK, trigger, reason, beforePressure, usage, lifecycle, map[string]any{
			"compaction_convergence_attempt": compactAttempt,
			"active_message_count":           len(active),
			"compaction_id":                  result.CompactionID,
			"compaction_generation":          result.CompactionGeneration,
			"compaction_window_id":           result.CompactionWindowID,
			"request_estimate":               req.RequestEstimate.Normalized(req.ContextPolicy),
			"validated_context_pressure":     req.ContextPressure,
			"message_count":                  messageCount,
			"raw_segment_count":              len(req.RawPlan.Segments),
		}, nil, rebuildStarted)
		if trigger == compaction.TriggerOverflow && candidate != nil && candidate.PayloadFingerprint == req.RawPlan.PayloadHash {
			err = errors.New("compaction produced an unchanged rejected request")
			break
		}
		validation = compactedRequestValidationForRequest(req)
		if !validation.ContextPressure.HardLimitExceeded {
			e.emitCompactionDebug(opts, step, operationID, ContextCompactDebugStageRequestValidation, ContextCompactDebugStatusOK, trigger, reason, beforePressure, usage, lifecycle, compactionValidationDebugMetadata(compactAttempt, result, validation, policy.CompactedContextTargetTokens, 0), nil, time.Time{})
			err = nil
			break
		}
		nextPolicy, ok := nextCompactionPolicyForValidation(policy, validation)
		if !ok {
			if validation.FixedInputTokens >= validation.RequestSafeLimit {
				err = fixedContextBudgetError(req, validation)
			} else {
				err = fmt.Errorf("%w: projected_input_tokens=%d request_safe_limit=%d", ErrCompactedRequestOverBudget, validation.ContextPressure.ProjectedInputTokens, validation.RequestSafeLimit)
			}
			e.emitCompactionDebug(opts, step, operationID, ContextCompactDebugStageRequestValidation, ContextCompactDebugStatusFailed, trigger, reason, beforePressure, usage, lifecycle, withCompactionNextAction(compactionValidationDebugMetadata(compactAttempt, result, validation, policy.CompactedContextTargetTokens, 0), compactionErrorNextAction(ctx, trigger, reason, nextAction, err)), err, time.Time{})
			break
		}
		if sameCompactionBudget(policy, nextPolicy) {
			err = fmt.Errorf("%w: projected_input_tokens=%d request_safe_limit=%d compacted_context_target_tokens=%d", ErrCompactedRequestOverBudget, validation.ContextPressure.ProjectedInputTokens, validation.RequestSafeLimit, policy.CompactedContextTargetTokens)
			e.emitCompactionDebug(opts, step, operationID, ContextCompactDebugStageRequestValidation, ContextCompactDebugStatusFailed, trigger, reason, beforePressure, usage, lifecycle, withCompactionNextAction(compactionValidationDebugMetadata(compactAttempt, result, validation, policy.CompactedContextTargetTokens, nextPolicy.CompactedContextTargetTokens), compactionErrorNextAction(ctx, trigger, reason, nextAction, err)), err, time.Time{})
			break
		}
		e.emitCompactionDebug(opts, step, operationID, ContextCompactDebugStageRequestValidation, ContextCompactDebugStatusRetrying, trigger, reason, beforePressure, usage, lifecycle, compactionValidationDebugMetadata(compactAttempt, result, validation, policy.CompactedContextTargetTokens, nextPolicy.CompactedContextTargetTokens), nil, time.Time{})
		if closeErr := closePreparedRequest(req); closeErr != nil {
			err = closeErr
			break
		}
		policy = nextPolicy
		err = fmt.Errorf("%w: projected_input_tokens=%d request_safe_limit=%d", ErrCompactedRequestOverBudget, validation.ContextPressure.ProjectedInputTokens, validation.RequestSafeLimit)
	}
	if err != nil {
		err = errors.Join(err, closePreparedRequest(req))
		if failures != nil && !isExecutionCancellation(ctx, err) {
			*failures++
		}
		if isExecutionCancellation(ctx, err) {
			e.emitCompactionCancelled(opts, step, operationID, trigger, reason, beforePressure, usage, lifecycle, err)
		} else {
			e.emitCompactionFailed(opts, step, operationID, trigger, reason, beforePressure, usage, lifecycle, err)
		}
		return nil, provider.Request{}, compaction.Result{}, err
	}
	lifecycle.decision.After = compactionRequestSnapshot(req, tracker)
	installDebug := compactionValidationDebugMetadata(0, result, validation, 0, 0)
	installDebug["active_message_count"] = len(active)
	e.emitCompactionDebug(opts, step, operationID, ContextCompactDebugStageInstallStart, ContextCompactDebugStatusRunning, trigger, reason, beforePressure, usage, lifecycle, installDebug, nil, time.Time{})
	installStarted := time.Now()
	committed, err := e.commitValidatedCompaction(ctx, manager, CompactionCommitRequest{
		CompactionRequest: CompactionRequest{
			RunID:                     opts.RunID,
			ThreadID:                  opts.ThreadID,
			TurnID:                    opts.TurnID,
			TraceID:                   opts.TraceID,
			PromptScopeID:             opts.PromptScopeID,
			Step:                      step,
			OperationID:               operationID,
			RequestID:                 lifecycle.RequestID,
			Source:                    lifecycle.Source,
			SupplementalAnchorEntryID: opts.supplementalAnchorEntryID,
			History:                   history,
			Policy:                    policy,
			Trigger:                   trigger,
			Reason:                    reason,
			Phase:                     compaction.PhaseInstall,
			Provider:                  e.provider,
			ProviderName:              opts.ProviderName,
			Model:                     opts.Model,
			PreviousCompactionID:      previous.ID,
			PreviousGeneration:        previous.Generation,
			PreviousWindowID:          previous.WindowID,
			PreviousSummary:           previous.Summary,
			ContextUsage:              usage,
			Details:                   cloneStringMap(baseDetails),
		},
		Result:          result,
		ActiveMessages:  active,
		Completion:      event.Event{Type: event.ContextCompact, RunID: opts.RunID, ThreadID: opts.ThreadID, TurnID: opts.TurnID, TraceID: opts.TraceID, Step: step, Provider: opts.ProviderName, Model: opts.Model, Metrics: result, Metadata: compactionCompleteMetadata(operationID, result, validation, lifecycle)},
		RequestEstimate: validation.RequestEstimate,
		ContextPressure: validation.ContextPressure,
	})
	if err != nil {
		err = errors.Join(err, closePreparedRequest(req))
		if failures != nil && !isExecutionCancellation(ctx, err) {
			*failures++
		}
		status := ContextCompactDebugStatusFailed
		if isExecutionCancellation(ctx, err) {
			status = ContextCompactDebugStatusCancelled
		}
		e.emitCompactionDebug(opts, step, operationID, ContextCompactDebugStageInstallComplete, status, trigger, reason, beforePressure, usage, lifecycle, withCompactionNextAction(installDebug, compactionErrorNextAction(ctx, trigger, reason, nextAction, err)), err, installStarted)
		if isExecutionCancellation(ctx, err) {
			e.emitCompactionCancelled(opts, step, operationID, trigger, reason, beforePressure, usage, lifecycle, err)
		} else {
			e.emitCompactionFailed(opts, step, operationID, trigger, reason, beforePressure, usage, lifecycle, err)
		}
		return nil, provider.Request{}, compaction.Result{}, err
	}
	if opts.providerState != nil {
		opts.providerState.state, opts.providerState.fresh = nil, false
	}
	if tracker != nil {
		*tracker = *NewContextPressureTracker(opts.PromptScopeID)
	}
	result = committed.Result
	if err := validateCompactionResultIdentity(result, CompactionRequest{
		OperationID:          operationID,
		RequestID:            lifecycle.RequestID,
		Source:               lifecycle.Source,
		PreviousCompactionID: previous.ID,
		PreviousGeneration:   previous.Generation,
		PreviousWindowID:     previous.WindowID,
	}); err != nil {
		err = errors.Join(err, closePreparedRequest(req))
		e.emitCompactionFailed(opts, step, operationID, trigger, reason, beforePressure, usage, lifecycle, err)
		return nil, provider.Request{}, compaction.Result{}, err
	}
	active = committed.ActiveMessages
	req = providerRequestWithCommittedCompaction(req, committed)
	installDoneDebug := compactionValidationDebugMetadata(0, result, validation, 0, 0)
	installDoneDebug["active_message_count"] = len(active)
	installDoneDebug["context_after"] = result.UsageAfter
	installDoneDebug["next_action"] = strings.TrimSpace(nextAction)
	e.emitCompactionDebug(opts, step, operationID, ContextCompactDebugStageInstallComplete, ContextCompactDebugStatusOK, trigger, reason, beforePressure, usage, lifecycle, installDoneDebug, nil, installStarted)
	if failures != nil {
		*failures = 0
	}
	e.emit(opts, event.Event{
		Type:     event.ContextCompact,
		TraceID:  opts.TraceID,
		RunID:    opts.RunID,
		ThreadID: opts.ThreadID,
		Step:     step,
		Provider: opts.ProviderName,
		Model:    opts.Model,
		Message:  result.CompactionID,
		Result:   result.Summary,
		Metrics:  result,
		Metadata: compactionCompleteMetadata(operationID, result, validation, lifecycle),
	})
	return active, req, result, nil
}

func (e *Engine) emitCompactionFailed(opts Options, step int, operationID string, trigger compaction.Trigger, reason compaction.Reason, beforePressure contextpolicy.ContextPressure, usage contextpolicy.Usage, manual ManualCompactionRequest, err error) {
	errText := ""
	if err != nil {
		errText = err.Error()
	}
	e.emit(opts, event.Event{
		Type:     event.ContextCompact,
		TraceID:  opts.TraceID,
		RunID:    opts.RunID,
		ThreadID: opts.ThreadID,
		Step:     step,
		Provider: opts.ProviderName,
		Model:    opts.Model,
		Message:  fmt.Sprintf("%s/%s", trigger, reason),
		Err:      errText,
		Metrics:  usage,
		Metadata: compactionFailedMetadata(operationID, trigger, reason, beforePressure, usage, manual),
	})
}

func (e *Engine) emitCompactionNoop(opts Options, step int, operationID string, trigger compaction.Trigger, noopReason string, beforePressure contextpolicy.ContextPressure, usage contextpolicy.Usage, manual ManualCompactionRequest) {
	e.emit(opts, event.Event{
		Type:     event.ContextCompact,
		TraceID:  opts.TraceID,
		RunID:    opts.RunID,
		ThreadID: opts.ThreadID,
		Step:     step,
		Provider: opts.ProviderName,
		Model:    opts.Model,
		Message:  fmt.Sprintf("%s/%s", trigger, noopReason),
		Metrics:  usage,
		Metadata: compactionNoopMetadata(operationID, trigger, noopReason, beforePressure, usage, manual),
	})
}

func (e *Engine) emitCompactionCancelled(opts Options, step int, operationID string, trigger compaction.Trigger, reason compaction.Reason, beforePressure contextpolicy.ContextPressure, usage contextpolicy.Usage, manual ManualCompactionRequest, err error) {
	errText := ""
	if err != nil {
		errText = err.Error()
	}
	e.emit(opts, event.Event{
		Type:     event.ContextCompact,
		TraceID:  opts.TraceID,
		RunID:    opts.RunID,
		ThreadID: opts.ThreadID,
		Step:     step,
		Provider: opts.ProviderName,
		Model:    opts.Model,
		Message:  fmt.Sprintf("%s/%s", trigger, reason),
		Err:      errText,
		Metrics:  usage,
		Metadata: compactionCancelledMetadata(operationID, trigger, reason, beforePressure, usage, manual),
	})
}

func withCompactionNextAction(meta map[string]any, nextAction string) map[string]any {
	out := cloneAnyMap(meta)
	if action := strings.TrimSpace(nextAction); action != "" {
		out["next_action"] = action
	}
	return out
}

func (e *Engine) emitCompactionDebug(opts Options, step int, operationID string, stage string, status string, trigger compaction.Trigger, reason compaction.Reason, beforePressure contextpolicy.ContextPressure, usage contextpolicy.Usage, manual ManualCompactionRequest, extra map[string]any, err error, started time.Time) {
	meta := compactionDebugMetadata(operationID, stage, status, trigger, reason, beforePressure, usage, manual)
	for key, value := range extra {
		meta[key] = value
	}
	var durationMS int64
	if !started.IsZero() {
		durationMS = time.Since(started).Milliseconds()
		meta["duration_ms"] = durationMS
	}
	errText := ""
	if err != nil {
		errText = err.Error()
	}
	e.emit(opts, event.Event{
		Type:     event.ContextCompactDebug,
		TraceID:  opts.TraceID,
		RunID:    opts.RunID,
		ThreadID: opts.ThreadID,
		TurnID:   opts.TurnID,
		Step:     step,
		Provider: opts.ProviderName,
		Model:    opts.Model,
		Message:  fmt.Sprintf("%s/%s/%s", trigger, reason, stage),
		Err:      errText,
		Duration: durationMS,
		Metrics:  usage,
		Metadata: meta,
	})
}

func compactionValidationDebugMetadata(compactAttempt int, result compaction.Result, validation compactedRequestValidation, compactedTargetTokens int64, nextTargetTokens int64) map[string]any {
	out := map[string]any{
		"compaction_convergence_attempt": compactAttempt,
		"compaction_id":                  result.CompactionID,
		"compaction_generation":          result.CompactionGeneration,
		"compaction_window_id":           result.CompactionWindowID,
		"tokens_after_estimate":          result.TokensAfterEstimate,
		"context_after":                  result.UsageAfter,
		"request_estimate":               validation.RequestEstimate,
		"validated_context_pressure":     validation.ContextPressure,
		"hard_limit_exceeded":            validation.ContextPressure.HardLimitExceeded,
		"fixed_input_tokens":             validation.FixedInputTokens,
		"reducible_input_tokens":         validation.ReducibleInputTokens,
		"request_safe_limit":             validation.RequestSafeLimit,
	}
	if compactedTargetTokens > 0 {
		out["compacted_context_target_tokens"] = compactedTargetTokens
	}
	if nextTargetTokens > 0 {
		out["next_compacted_context_target_tokens"] = nextTargetTokens
	}
	return out
}

func (e *Engine) commitValidatedCompaction(ctx context.Context, manager CompactionManager, req CompactionCommitRequest) (committedCompaction, error) {
	committer, ok := manager.(CompactionCommitter)
	if !ok {
		result := req.Result
		result.Phase = req.Phase
		return committedCompaction{Result: result, ActiveMessages: req.ActiveMessages}, nil
	}
	result, active, err := committer.CommitCompaction(ctx, req)
	if err != nil {
		return committedCompaction{}, withFailureOrigin(err, FailureOriginStorage)
	}
	return committedCompaction{Result: result, ActiveMessages: active}, nil
}

type compactionReference struct {
	ID         string
	Generation int
	WindowID   string
	Summary    string
}

func activeCompactionReference(messages []session.Message) (compactionReference, error) {
	var out compactionReference
	found := false
	for _, msg := range messages {
		if msg.Kind != session.MessageKindCompactionSummary {
			continue
		}
		if found {
			return compactionReference{}, errors.New("multiple active compaction summaries are not supported")
		}
		found = true
		out = compactionReference{
			ID:         strings.TrimSpace(msg.CompactionID),
			Generation: msg.CompactionGeneration,
			WindowID:   strings.TrimSpace(msg.CompactionWindowID),
			Summary:    compaction.ExtractCheckpointSummary(msg.Content),
		}
	}
	if !found {
		return compactionReference{}, nil
	}
	if out.ID == "" || out.Generation <= 0 || out.WindowID == "" || strings.TrimSpace(out.Summary) == "" {
		return compactionReference{}, errors.New("active compaction summary has incomplete identity")
	}
	return out, nil
}

func validateCompactionResultIdentity(result compaction.Result, req CompactionRequest) error {
	if strings.TrimSpace(req.PreviousCompactionID) != "" && (req.PreviousGeneration <= 0 || strings.TrimSpace(req.PreviousWindowID) == "") {
		return errors.New("previous compaction identity is incomplete")
	}
	if strings.TrimSpace(result.OperationID) != strings.TrimSpace(req.OperationID) ||
		strings.TrimSpace(result.RequestID) != strings.TrimSpace(req.RequestID) ||
		strings.TrimSpace(result.Source) != strings.TrimSpace(req.Source) {
		return errors.New("compaction result operation identity mismatch")
	}
	if strings.TrimSpace(result.PreviousCompactionID) != strings.TrimSpace(req.PreviousCompactionID) {
		return errors.New("compaction result previous identity mismatch")
	}
	wantGeneration := 1
	if req.PreviousGeneration > 0 {
		wantGeneration = req.PreviousGeneration + 1
	}
	if result.CompactionGeneration != wantGeneration || strings.TrimSpace(result.CompactionID) == "" || strings.TrimSpace(result.CompactionWindowID) == "" || result.CompactionWindowID != result.CompactionID {
		return errors.New("compaction result window identity mismatch")
	}
	return nil
}

func providerRequestWithCommittedCompaction(req provider.Request, committed committedCompaction) provider.Request {
	result := committed.Result
	req.ModelContextEntryID = modelContextEntryID(committed.ActiveMessages)
	checkpoint := committedCompactionSummary(committed.ActiveMessages)
	for i := range req.Messages {
		if req.Messages[i].Kind != session.MessageKindCompactionSummary {
			continue
		}
		if checkpoint.EntryID != "" {
			req.Messages[i].EntryID = checkpoint.EntryID
		}
		if checkpoint.ParentEntryID != "" {
			req.Messages[i].ParentEntryID = checkpoint.ParentEntryID
		}
		req.Messages[i].CompactionID = result.CompactionID
		req.Messages[i].CompactionGeneration = result.CompactionGeneration
		req.Messages[i].CompactionWindowID = result.CompactionWindowID
	}
	for i := range req.RawPlan.Segments {
		if req.RawPlan.Segments[i].Kind != cache.SegmentCompaction {
			continue
		}
		if checkpoint.EntryID != "" {
			req.RawPlan.Segments[i].EntryID = checkpoint.EntryID
		}
		if checkpoint.ParentEntryID != "" {
			req.RawPlan.Segments[i].ParentEntryID = checkpoint.ParentEntryID
		}
		req.RawPlan.Segments[i].CompactionGeneration = result.CompactionGeneration
		req.RawPlan.Segments[i].CompactionWindowID = result.CompactionWindowID
		req.RawPlan.Segments[i].CompactionEntryID = result.CompactionID
	}
	req.CompactionOperationID = result.OperationID
	req.RawPlan.CompactionGeneration = result.CompactionGeneration
	req.RawPlan.CompactionWindowID = result.CompactionWindowID
	req.RawPlan.CompactionEntryID = result.CompactionID
	if req.EphemeralUser == nil {
		req.RawPlan.RequestEstimate = req.RequestEstimate
		req.RawPlan.ProjectedPressure = req.ContextPressure
		req.RawPlan.RequestShape = requestShapeHashes(req)
	} else {
		req.RawPlan.PayloadHash = ""
		req.RawPlan.RequestEstimate = contextpolicy.RequestEstimate{}
		req.RawPlan.ProjectedPressure = contextpolicy.ContextPressure{}
		req.RawPlan.RequestShape = cache.RequestShapeHashes{}
	}
	return req
}

func committedCompactionSummary(messages []session.Message) session.Message {
	for _, msg := range messages {
		if msg.Kind == session.MessageKindCompactionSummary {
			return msg
		}
	}
	return session.Message{}
}

func compactionPolicyForUsage(policy contextpolicy.Policy, usage contextpolicy.Usage) contextpolicy.Policy {
	policy = contextpolicy.Normalize(policy)
	fixedInputTokens := usage.PrefixTokens
	if fixedInputTokens <= 0 {
		return policy
	}
	if policy.ContextWindowTokens > fixedInputTokens+1 {
		policy.ContextWindowTokens -= fixedInputTokens
	} else {
		policy.ContextWindowTokens = 1
	}
	return contextpolicy.Normalize(policy)
}

func manualCompactionNoopReason(policy contextpolicy.Policy, usage contextpolicy.Usage, history []session.Message, trigger compaction.Trigger, reason compaction.Reason) (bool, string) {
	if trigger != compaction.TriggerManual || reason != compaction.ReasonManual {
		return false, ""
	}
	policy = contextpolicy.Normalize(policy)
	target := policy.CompactedContextTargetTokens
	if target > 0 && usage.InputTokens < target {
		return true, "context_too_small"
	}
	if len(history) < 2 {
		return true, "no_compactable_context"
	}
	return false, ""
}

func manualCompactionNoopError(err error, trigger compaction.Trigger, reason compaction.Reason) bool {
	return trigger == compaction.TriggerManual &&
		reason == compaction.ReasonManual &&
		errors.Is(err, compaction.ErrNoCutPoint)
}

func manualCompactionResultHasInsufficientSavings(result compaction.Result, trigger compaction.Trigger, reason compaction.Reason) bool {
	return trigger == compaction.TriggerManual &&
		reason == compaction.ReasonManual &&
		result.TokensBefore > 0 &&
		result.TokensAfterEstimate >= result.TokensBefore
}

func compactedRequestValidationForRequest(req provider.Request) compactedRequestValidation {
	estimate := req.RequestEstimate.Normalized(req.ContextPolicy)
	var messageUsage contextpolicy.Usage
	if req.PreviewUsage != nil {
		messageUsage = *req.PreviewUsage
	} else {
		messageUsage = contextpolicy.EstimateMessageContext("", providerRequestHistoryMessages(req.Messages), req.ContextPolicy)
	}
	fixed := fixedInputTokens(estimate)
	if estimate.Breakdown.AttributionCoverage != "partial" && estimate.MessageTokens <= 0 && estimate.EstimatedInputTokens > 0 && messageUsage.InputTokens > 0 {
		renderedFixed := estimate.EstimatedInputTokens - messageUsage.InputTokens
		if renderedFixed > fixed {
			fixed = renderedFixed
		}
	}
	if fixed < 0 {
		fixed = 0
	}
	if estimate.EstimatedInputTokens > 0 && fixed > estimate.EstimatedInputTokens {
		fixed = estimate.EstimatedInputTokens
	}
	reducible := estimate.EstimatedInputTokens - fixed
	if reducible < 0 {
		reducible = 0
	}
	requestSafeLimit := req.ContextPressure.RequestSafeLimit
	if requestSafeLimit <= 0 {
		requestSafeLimit = contextpolicy.RequestSafeLimitTokens(req.ContextPolicy)
	}
	return compactedRequestValidation{
		RequestEstimate:      estimate,
		ContextPressure:      req.ContextPressure,
		MessageContextUsage:  messageUsage,
		FixedInputTokens:     fixed,
		ReducibleInputTokens: reducible,
		RequestSafeLimit:     requestSafeLimit,
	}
}

func providerRequestHistoryMessages(messages []session.Message) []session.Message {
	if len(messages) == 0 {
		return nil
	}
	for len(messages) > 0 && messages[0].Role == session.System {
		messages = messages[1:]
	}
	if !slices.ContainsFunc(messages, func(msg session.Message) bool { return msg.Role == session.System }) {
		return messages
	}
	out := make([]session.Message, 0, len(messages))
	for _, msg := range messages {
		if msg.Role == session.System {
			continue
		}
		out = append(out, msg)
	}
	return out
}

func fixedInputTokens(estimate contextpolicy.RequestEstimate) int64 {
	fixed := estimate.PrefixTokens + estimate.ToolDefinitionTokens
	if estimate.MessageTokens > 0 {
		renderedFixed := estimate.EstimatedInputTokens - estimate.MessageTokens
		if renderedFixed > fixed {
			fixed = renderedFixed
		}
	}
	if fixed < 0 {
		return 0
	}
	return fixed
}

func nextCompactionPolicyForValidation(policy contextpolicy.Policy, validation compactedRequestValidation) (contextpolicy.Policy, bool) {
	policy = contextpolicy.Normalize(policy)
	plan, ok := compactionBudgetPlanForValidation(policy, validation)
	if !ok {
		return contextpolicy.Policy{}, false
	}
	next := policy
	next.CompactedContextTargetTokens = plan.TargetInputTokens
	next.ReservedSummaryTokens = plan.SummaryTokens
	next.RecentTailTokens = plan.RecentTailTokens
	next.RecentUserTokens = plan.RecentUserTokens
	return contextpolicy.Normalize(next), true
}

func compactionBudgetPlanForValidation(policy contextpolicy.Policy, validation compactedRequestValidation) (compactionBudgetPlan, bool) {
	requestSafeLimit := validation.RequestSafeLimit
	if requestSafeLimit <= 0 {
		return compactionBudgetPlan{}, false
	}
	target := requestSafeLimit - validation.FixedInputTokens - compactionConvergenceSafetyTokens
	if target <= 0 {
		return compactionBudgetPlan{}, false
	}
	if validation.ReducibleInputTokens > 1 && target >= validation.ReducibleInputTokens {
		target = validation.ReducibleInputTokens - 1
	}
	if validation.MessageContextUsage.InputTokens > 1 && target >= validation.MessageContextUsage.InputTokens {
		target = validation.MessageContextUsage.InputTokens - 1
	}
	currentTarget := contextpolicy.Normalize(policy).CompactedContextTargetTokens
	if currentTarget > 1 && target >= currentTarget {
		target = currentTarget * 3 / 4
	}
	if target < 6 {
		return compactionBudgetPlan{}, false
	}
	messageBudget := target
	if messageBudget > contextpolicy.DefaultCheckpointOverheadTokens+6 {
		messageBudget -= contextpolicy.DefaultCheckpointOverheadTokens
	}
	if messageBudget < 6 {
		return compactionBudgetPlan{}, false
	}
	summary, tail, users := splitCompactionMessageBudget(messageBudget)
	return compactionBudgetPlan{
		SummaryTokens:     summary,
		RecentTailTokens:  tail,
		RecentUserTokens:  users,
		RequestSafeLimit:  requestSafeLimit,
		FixedInputTokens:  validation.FixedInputTokens,
		TargetInputTokens: target,
	}, true
}

func splitCompactionMessageBudget(total int64) (summary, tail, users int64) {
	summary = total * 45 / 100
	tail = total * 35 / 100
	users = total - summary - tail
	if summary < 1 {
		summary = 1
	}
	if tail < 1 {
		tail = 1
	}
	if users < 1 {
		users = 1
	}
	for summary+tail+users > total {
		switch {
		case tail > 1:
			tail--
		case users > 1:
			users--
		case summary > 1:
			summary--
		default:
			return summary, tail, users
		}
	}
	return summary, tail, users
}

func sameCompactionBudget(left, right contextpolicy.Policy) bool {
	left = contextpolicy.Normalize(left)
	right = contextpolicy.Normalize(right)
	return left.CompactedContextTargetTokens == right.CompactedContextTargetTokens &&
		left.ReservedSummaryTokens == right.ReservedSummaryTokens &&
		left.RecentTailTokens == right.RecentTailTokens &&
		left.RecentUserTokens == right.RecentUserTokens
}

func derefInt(value *int) int {
	if value == nil {
		return 0
	}
	return *value
}

func systemOffset(m *memory.Manager) int {
	if m != nil && m.SystemPrompt != "" {
		return 1
	}
	return 0
}

func rendererForProvider(p provider.Provider) cache.Renderer {
	renderer, _ := p.(cache.Renderer)
	return renderer
}

func (e *Engine) consume(ctx context.Context, opts Options, step int, stream <-chan provider.StreamEvent, req provider.Request, attempt *providerattempt.Attempt) (out StepOutput, retErr error) {
	builder := newResponseOutputBuilder(opts.RunID, req.AttemptID)
	defer func() {
		if err := builder.bodies.Close(); err != nil {
			retErr = errors.Join(retErr, err)
		}
	}()
	hasText := false
	defer func() {
		out.Output = builder.finish(out.Sources)
		if builder.err != nil {
			retErr = errors.Join(retErr, builder.err)
		}
		out.Text, out.Reasoning = out.Output.text(false), out.Output.text(true)
	}()
	var lastProgressAt *time.Time
	var estimate outputEstimate
	registry := opts.toolSurface.tools
	if registry == nil {
		registry = e.tools
	}
	previews := map[string]*argumentPreviewCall{}
	previewFor := func(id, name string) *argumentPreviewCall {
		if previews[id] == nil {
			previews[id] = newArgumentPreviewCall(registry, name)
		}
		return previews[id]
	}
	hostedTools := map[string]struct{}{}
	for _, def := range req.HostedTools {
		name := strings.TrimSpace(def.Name)
		if name != "" {
			hostedTools[name] = struct{}{}
		}
	}
	validator := provider.StreamValidator{}
	streamedToolCallEnds := map[string]struct{}{}
	orderedCalls := map[string]bool{}
	observeCall := func(id string, hosted bool) {
		if !orderedCalls[id] {
			out.toolOrder = append(out.toolOrder, toolInvocationOrder{id: id, hosted: hosted})
			orderedCalls[id] = true
		}
	}
	attemptMetadata := map[string]any{"logical_request_id": req.LogicalRequestID, "attempt_id": req.AttemptID, "attempt_epoch": req.AttemptEpoch, "attempt": req.Attempt}
	emitAttemptEvent := func(ev event.Event, parts ...*provider.OutputPart) {
		ev.ProviderLastProgressAt = lastProgressAt
		ev.EstimatedOutputTokens = estimate.tokens()
		base, _ := ev.Metadata.(map[string]any)
		ev.Metadata = mergeAnyMetadata(attemptMetadata, base)
		if ev.Type == event.HostedToolCall || ev.Type == event.HostedToolResult {
			var part *provider.OutputPart
			if len(parts) > 0 {
				part = parts[0]
			}
			ev.OutputOrder = builder.appendHosted(ev, part)
		}
		e.emit(opts, ev)
	}
	for {
		select {
		case <-ctx.Done():
			return out, ctx.Err()
		case ev, ok := <-stream:
			if ctx.Err() != nil {
				return out, ctx.Err()
			}
			if !ok {
				if err := providerStreamCloseError(ctx, &validator); err != nil {
					return out, err
				}
				if !hasText && len(out.Calls) == 0 {
					out.Retry = true
					return out, nil
				}
				out.FinishReason, out.FinishInferred = provider.NormalizeFinishReason(out.RawFinishReason, len(out.Calls) > 0, out.Truncated, hasText)
				return out, nil
			}
			if ev.ResponseID != "" {
				out.ResponseID = ev.ResponseID
			}
			if ev.ResponseState != nil {
				out.ResponseState = provider.CloneState(ev.ResponseState)
			}
			if ev.Reason != "" {
				out.RawFinishReason = ev.Reason
			}
			if err := validator.Observe(ev); err != nil {
				if strings.Contains(err.Error(), "duplicate tool call id") {
					return out, ErrDuplicateToolCallID
				}
				return out, err
			}
			if attempt != nil {
				lastProgressAt = attempt.Observe(ev)
			}
			switch ev.Type {
			case provider.TransportEvent:
				e.emit(opts, event.Event{Type: event.ProviderTransport, RunID: opts.RunID, ThreadID: opts.ThreadID, TraceID: opts.TraceID, Step: step, Provider: opts.ProviderName, Model: opts.Model, Metadata: attemptMetadata, Transport: &observation.ProviderTransportProgress{LogicalRequestID: identity.LogicalRequestID(req.LogicalRequestID), AttemptID: req.AttemptID, AttemptEpoch: req.AttemptEpoch, Observation: *ev.Transport}})
			case provider.Delta:
				if ev.Text == "" {
					break
				}
				source, order := builder.appendText(provider.Delta, ev.Text, ev.OutputPart)
				if builder.err != nil {
					return out, builder.err
				}
				hasText = true
				estimate.append("text", ev.Text)
				if builder.delta != "" {
					emitAttemptEvent(event.Event{Type: event.ProviderDelta, OutputSourceID: source, OutputOrder: order, OutputBody: builder.output.Items[builder.open].text, OutputStartedAt: builder.output.Items[builder.open].StartedAt, OutputLastAt: builder.output.Items[builder.open].EndedAt, TraceID: opts.TraceID, RunID: opts.RunID, ThreadID: opts.ThreadID, Step: step, Provider: opts.ProviderName, Model: opts.Model, Message: builder.delta})
				}
			case provider.Reasoning:
				if ev.Text == "" {
					break
				}
				source, order := builder.appendText(provider.Reasoning, ev.Text, ev.OutputPart)
				if builder.err != nil {
					return out, builder.err
				}
				estimate.append("reasoning", ev.Text)
				if builder.delta != "" {
					emitAttemptEvent(event.Event{Type: event.ProviderReasoning, OutputSourceID: source, OutputOrder: order, OutputBody: builder.output.Items[builder.open].text, OutputStartedAt: builder.output.Items[builder.open].StartedAt, OutputLastAt: builder.output.Items[builder.open].EndedAt, TraceID: opts.TraceID, RunID: opts.RunID, ThreadID: opts.ThreadID, Step: step, Provider: opts.ProviderName, Model: opts.Model, Message: builder.delta})
				}
			case provider.ToolCallStart:
				observeCall(ev.ToolCallStream.ID, false)
				previewFor(ev.ToolCallStream.ID, ev.ToolCallStream.Name)
				emitAttemptEvent(event.Event{Type: event.ProviderToolCallStart, TraceID: opts.TraceID, RunID: opts.RunID, ThreadID: opts.ThreadID, Step: step, Provider: opts.ProviderName, Model: opts.Model, ToolID: ev.ToolCallStream.ID, ToolName: ev.ToolCallStream.Name})
			case provider.ToolCallDelta:
				estimate.append("tool:"+ev.ToolCallStream.ID, ev.Text)
				preview, updated, failed := previewFor(ev.ToolCallStream.ID, ev.ToolCallStream.Name).append(ev.Text, false)
				emitAttemptEvent(event.Event{Type: event.ProviderToolCallDelta, TraceID: opts.TraceID, RunID: opts.RunID, ThreadID: opts.ThreadID, Step: step, Provider: opts.ProviderName, Model: opts.Model, ToolID: ev.ToolCallStream.ID, ToolName: ev.ToolCallStream.Name, ArgumentPreview: preview, ArgumentPreviewUpdated: updated, Metadata: map[string]any{"argument_preview_unavailable": failed}})
			case provider.ToolCallEnd:
				var preview *tools.ArgumentPreview
				var updated, failed bool
				if call := previewFor(ev.ToolCallStream.ID, ev.ToolCallStream.Name); call.bytes > 0 {
					preview, updated, failed = call.append("", true)
				}
				emitAttemptEvent(event.Event{Type: event.ProviderToolCallEnd, TraceID: opts.TraceID, RunID: opts.RunID, ThreadID: opts.ThreadID, Step: step, Provider: opts.ProviderName, Model: opts.Model, ToolID: ev.ToolCallStream.ID, ToolName: ev.ToolCallStream.Name, ArgumentPreview: preview, ArgumentPreviewUpdated: updated, Metadata: map[string]any{"argument_preview_unavailable": failed}})
				streamedToolCallEnds[ev.ToolCallStream.ID] = struct{}{}
			case provider.ToolCalls:
				out.Calls = append(out.Calls, ev.ToolCalls...)
				for _, call := range ev.ToolCalls {
					observeCall(call.ID, false)
					pc := previewFor(call.ID, call.Name)
					if pc.bytes == 0 && call.Args != "" {
						estimate.append("tool:"+call.ID, call.Args)
						preview, updated, failed := pc.append(call.Args, true)
						kind := event.ProviderToolCallEnd
						if _, ended := streamedToolCallEnds[call.ID]; ended {
							kind = event.ProviderToolCallDelta
						}
						streamedToolCallEnds[call.ID] = struct{}{}
						emitAttemptEvent(event.Event{Type: kind, TraceID: opts.TraceID, RunID: opts.RunID, ThreadID: opts.ThreadID, Step: step, Provider: opts.ProviderName, Model: opts.Model, ToolID: call.ID, ToolName: call.Name, ArgumentPreview: preview, ArgumentPreviewUpdated: updated, Metadata: map[string]any{"argument_preview_unavailable": failed}})
					}
					if _, ok := streamedToolCallEnds[call.ID]; ok {
						continue
					}
					emitAttemptEvent(event.Event{Type: event.ProviderToolCallEnd, TraceID: opts.TraceID, RunID: opts.RunID, ThreadID: opts.ThreadID, Step: step, Provider: opts.ProviderName, Model: opts.Model, ToolID: call.ID, ToolName: call.Name})
					streamedToolCallEnds[call.ID] = struct{}{}
				}
			case provider.HostedToolCall:
				observeCall(ev.ToolCall.ID, true)
				if err := validateHostedToolEvent(ev.ToolCall, hostedTools); err != nil {
					return out, err
				}
				emitAttemptEvent(event.Event{Type: event.HostedToolCall, TraceID: opts.TraceID, RunID: opts.RunID, ThreadID: opts.ThreadID, Step: step, Provider: opts.ProviderName, Model: opts.Model, ToolID: ev.ToolCall.ID, ToolName: ev.ToolCall.Name, ToolKind: "hosted", Args: ev.ToolCall.Args, Activity: hostedToolActivity(ev)}, ev.OutputPart)
			case provider.HostedToolResult:
				if err := validateHostedToolEvent(ev.ToolCall, hostedTools); err != nil {
					return out, err
				}
				var errorText string
				if ev.HostedResult.Error != nil {
					errorText = "Provider-hosted tool failed"
				}
				emitAttemptEvent(event.Event{Type: event.HostedToolResult, TraceID: opts.TraceID, RunID: opts.RunID, ThreadID: opts.ThreadID, Step: step, Provider: opts.ProviderName, Model: opts.Model, ToolID: ev.ToolCall.ID, ToolName: ev.ToolCall.Name, ToolKind: "hosted", Result: hostedToolResultText(ev), Err: errorText, Activity: hostedToolActivity(ev), Metadata: hostedToolResultMetadata(ev.HostedResult)}, ev.OutputPart)
			case provider.UsageEvent:
				out.Usage = out.Usage.Add(ev.Usage)
				emitAttemptEvent(event.Event{Type: event.ProviderUsage, TraceID: opts.TraceID, RunID: opts.RunID, ThreadID: opts.ThreadID, Step: step, Provider: opts.ProviderName, Model: opts.Model, Metrics: ev.Usage.Normalized(), Metadata: streamUsageMetadata()})
			case provider.SourcesEvent:
				out.Sources = citation.Normalize(append(out.Sources, ev.Sources...))
				emitAttemptEvent(event.Event{Type: event.ProviderSources, TraceID: opts.TraceID, RunID: opts.RunID, ThreadID: opts.ThreadID, Step: step, Provider: opts.ProviderName, Model: opts.Model, Sources: eventSourceRefs(ev.Sources)})
			case provider.Empty:
				out.Retry = true
				out.FinishReason, out.FinishInferred = provider.NormalizeFinishReason(out.RawFinishReason, false, false, false)
				if err := validateNoEventAfterTerminal(ctx, stream, &validator); err != nil {
					return out, err
				}
				return out, nil
			case provider.Error:
				if ev.Err != nil {
					return out, ev.Err
				}
				if looksLikeProviderOverflowReason(ev.Reason) || looksLikeProviderOverflowReason(ev.Text) {
					return out, provider.ErrContextOverflow
				}
				if ev.Reason != "" {
					return out, errors.New(ev.Reason)
				}
				return out, errors.New("provider stream error")
			case provider.Truncated:
				out.Truncated = true
				out.FinishReason, out.FinishInferred = provider.NormalizeFinishReason(out.RawFinishReason, len(out.Calls) > 0, true, hasText)
				if err := validateNoEventAfterTerminal(ctx, stream, &validator); err != nil {
					return out, err
				}
				return out, nil
			case provider.Done:
				out.FinishReason, out.FinishInferred = provider.NormalizeFinishReason(out.RawFinishReason, len(out.Calls) > 0, false, hasText)
				if !hasText && len(out.Calls) == 0 && out.FinishReason == provider.FinishUnknown {
					out.Retry = true
				}
				if err := validateNoEventAfterTerminal(ctx, stream, &validator); err != nil {
					return out, err
				}
				return out, nil
			}
		}
	}
}

func providerStreamCloseError(ctx context.Context, validator *provider.StreamValidator) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return validator.Finish()
}

func eventSourceRefs(in []provider.SourceRef) []event.SourceRef {
	return citation.Normalize(in)
}

func looksLikeProviderOverflowReason(value string) bool {
	text := strings.ToLower(value)
	return strings.Contains(text, "context") && (strings.Contains(text, "length") || strings.Contains(text, "window") || strings.Contains(text, "token")) ||
		strings.Contains(text, "input") && strings.Contains(text, "too large")
}

func hostedToolResultText(ev provider.StreamEvent) string {
	if text := ev.HostedResult.SummaryText(); text != "" {
		return text
	}
	return ev.Text
}

func hostedToolResultMetadata(result provider.HostedToolResultData) map[string]any {
	out := map[string]any{}
	if len(result.Results) > 0 {
		out["result_count"] = len(result.Results)
		items := make([]map[string]any, 0, len(result.Results))
		for _, item := range result.Results {
			entry := map[string]any{}
			if item.Title != "" {
				entry["title"] = item.Title
			}
			if item.URL != "" {
				entry["url"] = item.URL
			}
			if item.Snippet != "" {
				entry["snippet"] = item.Snippet
			}
			if item.Source != "" {
				entry["source"] = item.Source
			}
			if len(item.Metadata) > 0 {
				entry["metadata"] = item.Metadata
			}
			items = append(items, entry)
		}
		out["results"] = items
	}
	if result.Error != nil {
		if result.Error.Code != "" {
			out["error_code"] = result.Error.Code
		}
		if result.Error.Message != "" {
			out["error_message"] = result.Error.Message
		}
	}
	for key, value := range result.Metadata {
		if _, exists := out[key]; !exists {
			out[key] = value
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func validateNoEventAfterTerminal(ctx context.Context, stream <-chan provider.StreamEvent, validator *provider.StreamValidator) error {
	timer := time.NewTimer(terminalCloseGrace)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case ev, ok := <-stream:
			if !ok {
				return nil
			}
			return validator.Observe(ev)
		case <-timer.C:
			return provider.ErrStreamNotClosedAfterTerminal
		}
	}
}

func validateHostedToolEvent(call provider.ToolCall, allowed map[string]struct{}) error {
	name := strings.TrimSpace(call.Name)
	if name == "" {
		return errors.New("provider hosted tool event missing tool name")
	}
	if len(allowed) == 0 {
		return fmt.Errorf("provider returned hosted tool %q but no hosted tools were requested", name)
	}
	if _, ok := allowed[name]; !ok {
		return fmt.Errorf("provider returned unrequested hosted tool %q", name)
	}
	return nil
}

func persistedControlSignal(msg session.Message) (ControlSignal, bool) {
	if view := msg.ControlSignal; view != nil {
		return ControlSignal{
			Builtin:     view.Builtin,
			Disposition: ControlDisposition(view.Disposition),
			ErrorCode:   view.ErrorCode,
			Name:        view.Name,
			CallID:      view.CallID,
			Payload:     cloneControlPayload(view.Payload),
			OutputText:  view.OutputText,
			ArgsHash:    view.ArgsHash,
		}, true
	}
	return ControlSignal{}, false
}

func trailingWaitingControlCall(history []session.Message) (session.Message, bool) {
	if len(history) == 0 {
		return session.Message{}, false
	}
	message := history[len(history)-1]
	if message.Role != session.Assistant || message.Kind != session.MessageKindControlSignal || strings.TrimSpace(message.ToolCallID) == "" || strings.TrimSpace(message.ToolName) == "" {
		return session.Message{}, false
	}
	signal, ok := persistedControlSignal(message)
	if !ok || signal.Disposition != ControlWaiting {
		return session.Message{}, false
	}
	switch controlstate.Classify(message.ControlSignal) {
	case controlstate.Failed, controlstate.Invalid:
		return session.Message{}, false
	}
	return message, true
}

func sessionControlSignalView(signal *ControlSignal) *session.ControlSignalView {
	if signal == nil {
		return nil
	}
	return &session.ControlSignalView{
		Builtin:     signal.Builtin,
		Name:        strings.TrimSpace(signal.Name),
		CallID:      strings.TrimSpace(signal.CallID),
		Disposition: string(signal.Disposition),
		ErrorCode:   strings.TrimSpace(signal.ErrorCode),
		OutputText:  strings.TrimSpace(signal.OutputText),
		ArgsHash:    strings.TrimSpace(signal.ArgsHash),
		Payload:     cloneControlPayload(signal.Payload),
	}
}

func convertHostedToolDefinitions(defs []provider.HostedToolDefinition) []cache.HostedToolDefinition {
	out := make([]cache.HostedToolDefinition, 0, len(defs))
	for _, def := range defs {
		out = append(out, cache.HostedToolDefinition{
			ReplaySafe:  def.ReplaySafe,
			Name:        def.Name,
			Type:        def.Type,
			Description: def.Description,
			Parameters:  def.Parameters,
			Options:     def.Options,
		})
	}
	return out
}

func toolCalls(calls []provider.ToolCall) []tools.ToolCall {
	out := make([]tools.ToolCall, 0, len(calls))
	for _, call := range calls {
		out = append(out, toolCall(call))
	}
	return out
}

func toolCall(call provider.ToolCall) tools.ToolCall {
	return tools.ToolCall{
		ID:        call.ID,
		Name:      call.Name,
		Args:      call.Args,
		Reasoning: call.Reasoning,
	}
}

func hostedToolDefinitions(defs []cache.HostedToolDefinition) []provider.HostedToolDefinition {
	out := make([]provider.HostedToolDefinition, 0, len(defs))
	for _, def := range defs {
		out = append(out, provider.HostedToolDefinition{
			ReplaySafe:  def.ReplaySafe,
			Name:        def.Name,
			Type:        def.Type,
			Description: def.Description,
			Parameters:  def.Parameters,
			Options:     def.Options,
		})
	}
	return out
}

func appendControlToolDefinitions(defs []tools.ToolDefinition, spec ControlSpec) []tools.ToolDefinition {
	out := append([]tools.ToolDefinition(nil), defs...)
	for _, def := range spec.Definitions {
		out = append(out, def)
	}
	return out
}

func eventArtifacts(projection tools.OutputProjection, items []tools.ArtifactRef) []event.Artifact {
	out := make([]event.Artifact, 0, len(items)+1)
	if projection.FullOutput != nil {
		out = append(out, eventArtifact(*projection.FullOutput))
	}
	for _, item := range items {
		out = append(out, eventArtifact(item))
	}
	return out
}

func eventArtifact(ref tools.ArtifactRef) event.Artifact {
	return event.Artifact{
		ID:        ref.ID,
		SafeLabel: ref.SafeLabel,
		Kind:      ref.Kind,
		MIME:      ref.MIME,
		SizeBytes: ref.SizeBytes,
		SHA256:    ref.SHA256,
	}
}

func toolArtifactRef(ref artifact.Ref) tools.ArtifactRef {
	return tools.ArtifactRef{
		ID:        ref.ID,
		SafeLabel: ref.SafeLabel,
		Kind:      ref.Kind,
		MIME:      ref.MIME,
		SizeBytes: ref.SizeBytes,
		SHA256:    ref.SHA256,
	}
}

func artifactRef(ref tools.ArtifactRef) artifact.Ref {
	return artifact.Ref{
		ID:        ref.ID,
		SafeLabel: ref.SafeLabel,
		Kind:      ref.Kind,
		MIME:      ref.MIME,
		SizeBytes: ref.SizeBytes,
		SHA256:    ref.SHA256,
	}
}

func artifactFullOutputPlan(plan *tools.FullOutputPlan) *artifact.FullOutput {
	if plan == nil {
		return nil
	}
	full := artifact.NormalizeFullOutput(artifact.FullOutput{Text: plan.Text, Kind: plan.Kind, MIME: plan.MIME})
	return &full
}

func cloneFullOutput(in *artifact.FullOutput) *artifact.FullOutput {
	if in == nil {
		return nil
	}
	out := *in
	return &out
}

func applyCommittedEffectMessage(local session.Message, finalized EffectResultFinalizationResult, projection *tools.OutputProjection) (session.Message, error) {
	committed := finalized.Message
	if projection == nil || local.Role != session.Tool || committed.Role != session.Tool ||
		local.ToolCallID != committed.ToolCallID || local.ToolName != committed.ToolName ||
		local.ToolResult == nil || committed.ToolResult == nil {
		return session.Message{}, errors.New("committed effect result does not match projected tool result")
	}
	if finalized.Replayed {
		projection.OutputUnavailable = committed.ToolResult.OutputUnavailable
		projection.VisibleText = committed.Content
		projection.Truncated = committed.ToolResult.Truncated
		projection.OriginalBytes = committed.ToolResult.OriginalBytes
		projection.VisibleBytes = committed.ToolResult.VisibleBytes
		projection.OriginalLines = committed.ToolResult.OriginalLines
		projection.VisibleLines = committed.ToolResult.VisibleLines
		projection.Strategy = tools.OutputStrategy(committed.ToolResult.Strategy)
		projection.ContentSHA256 = committed.ToolResult.ContentSHA256
		projection.FullOutputPlan = nil
		if committed.ToolResult.FullOutput != nil {
			if err := artifact.ValidateRef(*committed.ToolResult.FullOutput); err != nil {
				return session.Message{}, err
			}
			projection.FullOutput = pointerTo(toolArtifactRef(*committed.ToolResult.FullOutput))
		} else {
			projection.FullOutput = nil
		}
		return session.CloneMessage(committed), nil
	}
	if local.Content != committed.Content {
		return session.Message{}, errors.New("committed effect result content does not match projected tool result")
	}
	if local.ToolResult.Status != committed.ToolResult.Status || local.ToolResult.Truncated != committed.ToolResult.Truncated ||
		local.ToolResult.OriginalBytes != committed.ToolResult.OriginalBytes || local.ToolResult.VisibleBytes != committed.ToolResult.VisibleBytes ||
		local.ToolResult.OriginalLines != committed.ToolResult.OriginalLines || local.ToolResult.VisibleLines != committed.ToolResult.VisibleLines ||
		local.ToolResult.Strategy != committed.ToolResult.Strategy || local.ToolResult.ContentSHA256 != committed.ToolResult.ContentSHA256 {
		return session.Message{}, errors.New("committed effect result metadata does not match projected tool result")
	}
	plan := artifactFullOutputPlan(projection.FullOutputPlan)
	ref := committed.ToolResult.FullOutput
	if plan == nil {
		if ref != nil {
			return session.Message{}, errors.New("committed effect result contains unexpected full output")
		}
		return session.CloneMessage(committed), nil
	}
	if ref == nil {
		if committed.ToolResult.OutputUnavailable != "" {
			projection.OutputUnavailable = committed.ToolResult.OutputUnavailable
			projection.FullOutputPlan = nil
			return session.CloneMessage(committed), nil
		}
		return session.Message{}, errors.New("committed effect result is missing full output")
	}
	if err := artifact.ValidateRef(*ref); err != nil {
		return session.Message{}, err
	}
	if ref.Kind != plan.Kind || ref.MIME != plan.MIME || ref.SizeBytes != int64(len(plan.Text)) || ref.SHA256 != artifact.TextSHA256(plan.Text) {
		return session.Message{}, errors.New("committed full output does not match planned payload")
	}
	projection.FullOutput = pointerTo(toolArtifactRef(*ref))
	projection.FullOutputPlan = nil
	return session.CloneMessage(committed), nil
}

func pointerTo[T any](value T) *T { return &value }

func toolProjectionMetadata(base map[string]any, projection tools.OutputProjection) map[string]any {
	metadata := make(map[string]any, len(base)+12)
	for key, value := range base {
		metadata[key] = value
	}
	metadata["truncated"] = projection.Truncated
	metadata["original_bytes"] = projection.OriginalBytes
	metadata["visible_bytes"] = projection.VisibleBytes
	metadata["original_lines"] = projection.OriginalLines
	metadata["visible_lines"] = projection.VisibleLines
	metadata["strategy"] = string(projection.Strategy)
	metadata["content_sha256"] = projection.ContentSHA256
	if projection.OutputUnavailable != "" {
		metadata["output_unavailable"] = projection.OutputUnavailable
	}
	if projection.FullOutput != nil {
		metadata["artifact_id"] = projection.FullOutput.ID
		metadata["artifact_label"] = projection.FullOutput.SafeLabel
		metadata["artifact_size_bytes"] = projection.FullOutput.SizeBytes
		metadata["artifact_sha256"] = projection.FullOutput.SHA256
	}
	return metadata
}

func mergeAnyMetadata(left, right map[string]any) map[string]any {
	if len(left) == 0 {
		if len(right) == 0 {
			return nil
		}
		out := make(map[string]any, len(right))
		for key, value := range right {
			out[key] = value
		}
		return out
	}
	out := make(map[string]any, len(left)+len(right))
	for key, value := range left {
		out[key] = value
	}
	for key, value := range right {
		out[key] = value
	}
	return out
}

func toolResultView(projection tools.OutputProjection) *session.ToolResultView {
	view := &session.ToolResultView{
		Omitted:       projection.Omitted,
		Truncated:     projection.Truncated,
		OriginalBytes: projection.OriginalBytes,
		VisibleBytes:  projection.VisibleBytes,
		OriginalLines: projection.OriginalLines,
		VisibleLines:  projection.VisibleLines,
		Strategy:      string(projection.Strategy),
		ContentSHA256: projection.ContentSHA256,
	}
	if projection.FullOutput != nil {
		ref := artifactRef(*projection.FullOutput)
		view.FullOutput = &ref
	}
	return view
}

func toolResultAttachments(values []tools.ArtifactRef) []session.MessageAttachment {
	if len(values) == 0 {
		return nil
	}
	out := make([]session.MessageAttachment, 0, len(values))
	for _, value := range values {
		if strings.TrimSpace(value.ID) == "" || strings.TrimSpace(value.MIME) == "" {
			continue
		}
		name := strings.TrimSpace(value.SafeLabel)
		if name == "" {
			name = value.ID
		}
		out = append(out, session.MessageAttachment{ResourceRef: value.ID, Name: name, MIMEType: value.MIME, SizeBytes: value.SizeBytes})
	}
	return out
}

func eventArtifactsFromToolAttachments(values []tools.ArtifactRef) []event.Artifact {
	if len(values) == 0 {
		return nil
	}
	out := make([]event.Artifact, 0, len(values))
	for _, value := range values {
		if strings.TrimSpace(value.ID) == "" {
			continue
		}
		out = append(out, event.Artifact{ID: value.ID, SafeLabel: value.SafeLabel, Kind: value.Kind, MIME: value.MIME, SizeBytes: value.SizeBytes, SHA256: value.SHA256})
	}
	return out
}

func shortHash(hash string) string {
	if len(hash) <= 12 {
		return hash
	}
	return hash[:12]
}

func (e *Engine) emitStepEnd(opts Options, step int, providerLatency, toolLatency int64, usage provider.Usage, toolCalls int, decision RunDecision) {
	duration := providerLatency + toolLatency
	e.emit(opts, event.Event{
		Type:               event.StepEnd,
		TraceID:            opts.TraceID,
		RunID:              opts.RunID,
		ThreadID:           opts.ThreadID,
		Step:               step,
		Provider:           opts.ProviderName,
		Model:              opts.Model,
		Duration:           duration,
		FinishReason:       string(decision.FinishReason),
		RawFinishReason:    decision.RawFinishReason,
		FinishInferred:     decision.FinishInferred,
		CompletionReason:   string(decision.CompletionReason),
		ContinuationReason: string(decision.ContinuationReason),
		Message:            decision.Detail,
		Metadata:           decision.Metadata,
		Metrics: StepMetrics{
			Step:               step,
			Provider:           opts.ProviderName,
			Model:              opts.Model,
			Usage:              usage,
			ProviderLatencyMS:  providerLatency,
			ToolLatencyMS:      toolLatency,
			ToolCalls:          toolCalls,
			FinishReason:       string(decision.FinishReason),
			RawFinishReason:    decision.RawFinishReason,
			FinishInferred:     decision.FinishInferred,
			CompletionReason:   string(decision.CompletionReason),
			ContinuationReason: string(decision.ContinuationReason),
		},
	})
}

func (e *Engine) end(state *turnState, opts Options, step int, status Status, output string, err error, metrics RunMetrics, started time.Time, decision RunDecision) Result {
	errText := ""
	if err != nil {
		errText = err.Error()
	}
	metrics.WallTimeMS = time.Since(started).Milliseconds()
	e.emit(opts, event.Event{Type: event.RunEnd, TraceID: opts.TraceID, RunID: opts.RunID, ThreadID: opts.ThreadID, Step: step, Provider: opts.ProviderName, Model: opts.Model, Message: string(status), Result: output, Err: errText, FinishReason: string(decision.FinishReason), RawFinishReason: decision.RawFinishReason, FinishInferred: decision.FinishInferred, CompletionReason: string(decision.CompletionReason), ContinuationReason: string(decision.ContinuationReason), Metrics: metrics})
	var messages []session.Message
	if len(state.activeMessages) > 0 {
		messages = append([]session.Message(nil), state.activeMessages...)
	} else if e.store != nil {
		messages, _ = e.store.Transcript(opts.RunID)
	}

	return Result{Status: status, FailureOrigin: failureOrigin(status, err), Output: output, Err: err, Metrics: metrics, Messages: messages, CompletionReason: decision.CompletionReason, ContinuationReason: decision.ContinuationReason, FinishReason: decision.FinishReason, RawFinishReason: decision.RawFinishReason, FinishInferred: decision.FinishInferred, ControlSignal: cloneControlSignal(decision.ControlSignal)}
}

func (e *Engine) emit(opts Options, ev event.Event) {
	if e.sink == nil {
		return
	}
	if ev.TraceID == "" {
		ev.TraceID = opts.TraceID
	}
	if ev.RunID == "" {
		ev.RunID = opts.RunID
	}
	if ev.ThreadID == "" {
		ev.ThreadID = opts.ThreadID
	}
	if ev.TurnID == "" {
		ev.TurnID = opts.TurnID
	}
	if ev.PromptScopeID == "" {
		ev.PromptScopeID = opts.PromptScopeID
	}
	ev.Metadata = eventMetadata(opts, ev.Metadata)
	ev.Timestamp = time.Now()
	e.sink.Emit(ev)
}

func (e *Engine) checkBudget(opts Options, metrics RunMetrics, step int) error {
	var err error
	message := ""
	usage := metrics.Usage.Normalized()
	switch {
	case opts.MaxInputTokens > 0 && usage.InputTokens > opts.MaxInputTokens:
		err = fmt.Errorf("input token budget exceeded")
		message = fmt.Sprintf("input tokens %d exceeded limit %d", usage.InputTokens, opts.MaxInputTokens)
		e.emit(opts, event.Event{Type: event.BudgetExceeded, TraceID: opts.TraceID, RunID: opts.RunID, ThreadID: opts.ThreadID, Step: step, Provider: opts.ProviderName, Model: opts.Model, Message: message, Metrics: BudgetMetrics{Type: "input_tokens", Used: float64(usage.InputTokens), Limit: float64(opts.MaxInputTokens), Run: metrics}})
	case opts.MaxTotalTokens > 0 && usage.TotalTokens > opts.MaxTotalTokens:
		err = fmt.Errorf("token budget exceeded")
		message = fmt.Sprintf("total tokens %d exceeded limit %d", usage.TotalTokens, opts.MaxTotalTokens)
		e.emit(opts, event.Event{Type: event.BudgetExceeded, TraceID: opts.TraceID, RunID: opts.RunID, ThreadID: opts.ThreadID, Step: step, Provider: opts.ProviderName, Model: opts.Model, Message: message, Metrics: BudgetMetrics{Type: "tokens", Used: float64(usage.TotalTokens), Limit: float64(opts.MaxTotalTokens), Run: metrics}})
	case opts.MaxCostUSD > 0 && metrics.Usage.CostUSD > opts.MaxCostUSD:
		err = fmt.Errorf("cost budget exceeded")
		message = fmt.Sprintf("cost %.6f exceeded limit %.6f", metrics.Usage.CostUSD, opts.MaxCostUSD)
		e.emit(opts, event.Event{Type: event.BudgetExceeded, TraceID: opts.TraceID, RunID: opts.RunID, ThreadID: opts.ThreadID, Step: step, Provider: opts.ProviderName, Model: opts.Model, Message: message, Metrics: BudgetMetrics{Type: "cost", Used: metrics.Usage.CostUSD, Limit: opts.MaxCostUSD, Run: metrics}})
	case opts.MaxToolCalls > 0 && metrics.ToolCalls > opts.MaxToolCalls:
		err = fmt.Errorf("tool call budget exceeded")
		message = fmt.Sprintf("tool calls %d exceeded limit %d", metrics.ToolCalls, opts.MaxToolCalls)
		e.emit(opts, event.Event{Type: event.BudgetExceeded, TraceID: opts.TraceID, RunID: opts.RunID, ThreadID: opts.ThreadID, Step: step, Provider: opts.ProviderName, Model: opts.Model, Message: message, Metrics: BudgetMetrics{Type: "tool_calls", Used: float64(metrics.ToolCalls), Limit: float64(opts.MaxToolCalls), Run: metrics}})
	}
	return withFailureOrigin(err, FailureOriginContract)
}

func eventMetadata(opts Options, base any) map[string]any {
	out := map[string]any{}
	if baseMap, ok := base.(map[string]any); ok {
		for key, value := range baseMap {
			if key == "schema_version" {
				continue
			}
			out[key] = value
		}
	} else if base != nil {
		out["details"] = base
	}
	if labels := observabilityLabels(opts.Labels); len(labels) > 0 {
		out["labels"] = labels
	}
	out["run_id"] = opts.RunID
	out["thread_id"] = opts.ThreadID
	out["turn_id"] = opts.TurnID
	out["trace_id"] = opts.TraceID
	out["prompt_scope_id"] = opts.PromptScopeID
	out["schema_version"] = "event.v1"
	return out
}

func (e *Engine) emitControlSignal(opts Options, step int, signal *ControlSignal) {
	e.emitControlSignalEvent(opts, step, signal, nil)
}

func (e *Engine) emitControlSignalError(opts Options, step int, signal *ControlSignal, err error) {
	e.emitControlSignalEvent(opts, step, signal, err)
}

func (e *Engine) emitControlSignalEvent(opts Options, step int, signal *ControlSignal, signalErr error) {
	if signal == nil {
		return
	}
	metadata := map[string]any{"control_disposition": string(signal.Disposition)}
	if code := strings.TrimSpace(signal.ErrorCode); code != "" {
		metadata["control_error_code"] = code
	}
	ev := event.Event{
		Type:     event.ControlSignal,
		TraceID:  opts.TraceID,
		RunID:    opts.RunID,
		ThreadID: opts.ThreadID,
		TurnID:   opts.TurnID,
		Step:     step,
		Provider: opts.ProviderName,
		Model:    opts.Model,
		ToolID:   strings.TrimSpace(signal.CallID),
		ToolName: strings.TrimSpace(signal.Name),
		ToolKind: "control",
		ArgsHash: strings.TrimSpace(signal.ArgsHash),
		Activity: signal.Activity,
		Metadata: metadata,
	}
	if signalErr != nil {
		ev.Err = signalErr.Error()
	}
	e.emit(opts, ev)
}

func controlSignal(spec ControlSpec, calls []provider.ToolCall, ctx controlProjectionContext) (*ControlSignal, bool, error) {
	for _, call := range calls {
		signal, ok, err := spec.project(call, ctx)
		if err != nil {
			return nil, false, err
		}
		if ok {
			return cloneControlSignal(&signal), true, nil
		}
	}
	return nil, false, nil
}

func cloneControlSignal(in *ControlSignal) *ControlSignal {
	if in == nil {
		return nil
	}
	out := *in
	out.Payload = cloneAnyMap(in.Payload)
	out.Activity = cloneActivityPresentation(in.Activity)
	out.Labels = cloneStringMap(in.Labels)
	return &out
}

type toolCallBatch struct {
	Ordinary []provider.ToolCall
	Control  []provider.ToolCall
}

func classifyToolCalls(spec ControlSpec, calls []provider.ToolCall) toolCallBatch {
	var batch toolCallBatch
	for _, call := range calls {
		if spec.isControlTool(call.Name) {
			batch.Control = append(batch.Control, call)
			continue
		}
		batch.Ordinary = append(batch.Ordinary, call)
	}
	return batch
}

func validateToolCalls(calls []provider.ToolCall) error {
	seen := map[string]struct{}{}
	for _, call := range calls {
		callID := strings.TrimSpace(call.ID)
		if callID == "" {
			return errors.New("provider returned tool call without an id")
		}
		if strings.TrimSpace(call.Name) == "" {
			return fmt.Errorf("provider returned tool call %q without a name", callID)
		}
		args := strings.TrimSpace(call.Args)
		if args == "" {
			return fmt.Errorf("provider returned tool call %q without args", callID)
		}
		if _, ok := seen[callID]; ok {
			return ErrDuplicateToolCallID
		}
		seen[callID] = struct{}{}
	}
	return nil
}

func imageOccurrences(history []session.Message) int {
	projected, _, err := session.ProjectProviderHistory(history, "")
	if err != nil {
		return 0
	}
	count := 0
	for _, m := range projected {
		for _, a := range m.Attachments {
			if strings.HasPrefix(strings.ToLower(a.MIMEType), "image/") {
				count++
			}
		}
		if m.ToolResult != nil {
			for _, a := range m.ToolResult.Attachments {
				if strings.HasPrefix(strings.ToLower(a.MIMEType), "image/") {
					count++
				}
			}
		}
	}
	return count
}
