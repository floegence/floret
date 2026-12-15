package agentharness

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/activityview"
	"github.com/floegence/floret/v7/internal/configbridge"
	"github.com/floegence/floret/v7/internal/controlstate"
	"github.com/floegence/floret/v7/internal/engine"
	enginecompaction "github.com/floegence/floret/v7/internal/engine/compaction"
	"github.com/floegence/floret/v7/internal/event"
	"github.com/floegence/floret/v7/internal/provider"
	"github.com/floegence/floret/v7/internal/provider/cache"
	"github.com/floegence/floret/v7/internal/providerattempt"
	"github.com/floegence/floret/v7/internal/providerretry"
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/session/artifact"
	"github.com/floegence/floret/v7/internal/session/compaction"
	"github.com/floegence/floret/v7/internal/session/contextpolicy"
	"github.com/floegence/floret/v7/internal/sessionlifecycle"
	"github.com/floegence/floret/v7/internal/sessiontree"
	"github.com/floegence/floret/v7/observation"
	"github.com/floegence/floret/v7/tools"
)

var ErrJournalInvariant = errors.New("thread journal invariant violated")

type HarnessEventType string

const (
	EventThreadStarted     HarnessEventType = "thread_started"
	EventThreadForked      HarnessEventType = "thread_forked"
	EventTurnStarted       HarnessEventType = "turn_started"
	EventTurnCompleted     HarnessEventType = "turn_completed"
	EventTurnFailed        HarnessEventType = "turn_failed"
	EventTurnAborted       HarnessEventType = "turn_aborted"
	EventEntryAppended     HarnessEventType = "entry_appended"
	EventRetryStarted      HarnessEventType = "retry_started"
	EventTitlePending      HarnessEventType = "thread_title_pending"
	EventTitleUpdated      HarnessEventType = "thread_title_updated"
	EventTitleFailed       HarnessEventType = "thread_title_failed"
	EventSubAgentSpawned   HarnessEventType = "subagent_spawned"
	EventSubAgentInput     HarnessEventType = "subagent_input"
	EventSubAgentClosed    HarnessEventType = "subagent_closed"
	EventSubAgentCompleted HarnessEventType = "subagent_completed"
)

type HarnessEvent struct {
	Type      HarnessEventType  `json:"type"`
	RunID     string            `json:"run_id,omitempty"`
	ThreadID  string            `json:"thread_id,omitempty"`
	TurnID    string            `json:"turn_id,omitempty"`
	EntryID   string            `json:"entry_id,omitempty"`
	ParentID  string            `json:"parent_id,omitempty"`
	Message   string            `json:"message,omitempty"`
	Status    string            `json:"status,omitempty"`
	Metadata  map[string]string `json:"metadata,omitempty"`
	Timestamp time.Time         `json:"timestamp"`
}

type HarnessSink interface {
	EmitHarness(HarnessEvent)
}

type Options struct {
	Provider                 provider.Provider
	ProviderName             string
	Model                    string
	SystemPrompt             string
	Tools                    *tools.Registry
	PromptStore              cache.Store
	Repo                     sessiontree.JournalRepo
	StateCompatibilityKey    string
	Sink                     event.Sink
	SinkPolicy               event.SinkPolicy
	HarnessSink              HarnessSink
	EffectAuthorizationGate  EffectAuthorizationGate
	ToolSurfaceProvider      engine.ToolSurfaceProvider
	StopHook                 engine.StopHook
	GoalsEnabled             bool
	UserInputDisabled        bool
	BuiltinToolNames         engine.BuiltinToolNames
	CompactionGenerator      compaction.SummaryGenerator
	CompactionPrompt         compaction.PromptOptions
	CompactionPromptIdentity string
	TitleGenerator           TitleGenerator
	Reasoning                provider.ReasoningCapability
	TurnPolicy               TurnPolicy

	ProviderRequestTimeoutPolicy providerattempt.RequestTimeoutPolicy

	ProviderRetryPolicy      providerretry.Policy
	LoopLimits               LoopLimits
	SubAgentRunTimeout       time.Duration
	AutomaticTitleTimeout    time.Duration
	BeginBackgroundExecution func() (context.Context, func(), error)
	ReportBackgroundError    func(error)
	NewID                    func(string) string
	Now                      func() time.Time
}

type TurnPolicy struct {
	ContextPolicy         contextpolicy.Policy
	Reasoning             provider.ReasoningSelection
	CacheRetention        cache.Retention
	HostedToolDefinitions []provider.HostedToolDefinition
}

type LoopLimits struct {
	MaxEmptyProviderRetries  int
	NoProgressLimit          int
	DuplicateToolLimit       int
	WallTime                 time.Duration
	MaxInputTokens           int64
	MaxTotalTokens           int64
	MaxCostUSD               float64
	MaxToolCalls             int
	MaxLengthContinuations   int
	MaxStopHookContinuations int
}

type AgentHarness struct {
	mu                          sync.Mutex
	options                     Options
	effectFinalizationTimeout   time.Duration
	effectOutcomeFingerprinter  func(tools.Result, session.Message, *artifact.FullOutput) (string, error)
	effectFinalizerRegistration func(error)
	threads                     map[string]*Thread
}

type ResumeOptions struct{}

type RunOptions struct {
	PreviousAttemptEpoch        int
	Steering                    *engine.SteeringControl
	TurnKind                    string
	LogicalRequestID            string
	RunID                       string
	TurnID                      string
	AdmittedInputID             string
	AdmissionCommitted          bool
	AdmissionBaseLeafID         string
	PromotedQueueID             string
	PromotionRequestKey         string
	PromotionRequestFingerprint string
	InputRequestFingerprint     string
	Labels                      engine.RunLabels
	TerminalMetadata            map[string]string
	DeadlineMetadata            map[string]string
	ControlSpec                 engine.ControlSpec
	Reasoning                   provider.ReasoningSelection
	MaxInputTokens              int64
	MaxTotalTokens              int64
	MaxCostUSD                  float64
	MaxToolCalls                int
	MaxLengthContinuations      int
	MaxStopHookContinuations    int
	ManualCompactions           engine.ManualCompactionSource
	ToolSurfaceProvider         engine.ToolSurfaceProvider
	SupplementalContext         []engine.TurnSupplementalContextItem
	Sink                        event.Sink
	SkipContextPolicyEvent      bool
}

type AcceptedTurn struct {
	ThreadID    string
	TurnID      string
	RunID       string
	UserEntryID string
	BaseLeafID  string
	Replayed    bool
}

type ThreadJournalSnapshot struct {
	Meta    sessiontree.ThreadMeta `json:"meta"`
	Path    []sessiontree.Entry    `json:"path"`
	Entries []sessiontree.Entry    `json:"entries"`
	Context []session.Message      `json:"context"`
}

type TurnResult struct {
	ID                 string
	RunID              string
	Status             engine.Status
	Output             string
	Err                error
	FailureCode        string
	Diagnostics        map[string]string
	Metrics            engine.RunMetrics
	CompletionReason   engine.CompletionReason
	ContinuationReason engine.ContinuationReason
	FinishReason       provider.FinishReason
	RawFinishReason    string
	FinishInferred     bool
	ControlSignal      *engine.ControlSignal
	Replayed           bool
	AdmissionRunning   bool
}

func (h *AgentHarness) providerState(ctx context.Context, threadID, leafEntryID, compatibilityKey string) (*provider.State, error) {
	compatibilityKey = strings.TrimSpace(compatibilityKey)
	if compatibilityKey == "" {
		return nil, nil
	}
	providerStates, ok := h.options.Repo.(sessiontree.ProviderStateReader)
	if !ok {
		return nil, errors.New("session tree repo does not support provider state authority")
	}
	record, err := providerStates.ProviderState(ctx, threadID)
	if errors.Is(err, sessiontree.ErrProviderStateNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(record.LeafEntryID) != strings.TrimSpace(leafEntryID) || strings.TrimSpace(record.CompatibilityKey) != compatibilityKey {
		return nil, nil
	}
	if strings.TrimSpace(record.State.Kind) == "" || strings.TrimSpace(record.State.ID) == "" {
		return nil, errors.New("stored provider state is incomplete")
	}
	if err := provider.ValidateState(&record.State); err != nil {
		return nil, err
	}
	return provider.CloneState(&record.State), nil
}

func (h *AgentHarness) turnStateCompatibilityKey(ctx context.Context, threadID, turnID string) (string, error) {
	request, found, err := cache.FirstTurnRequest(ctx, h.options.PromptStore, threadID, turnID)
	if err != nil {
		return "", err
	}
	if !found {
		return strings.TrimSpace(h.options.StateCompatibilityKey), nil
	}
	if strings.TrimSpace(request.TurnSurface.Hash) == "" {
		return "", errors.New("turn provider checkpoint is missing its execution surface")
	}
	return strings.TrimSpace(request.TurnSurface.StateCompatibilityKey), nil
}

type Thread struct {
	harness          *AgentHarness
	id               string
	effectFinalizeMu sync.Mutex
	effectFinalizers map[string]func(context.Context, engine.EffectResultFinalizationRequest) (engine.EffectResultFinalizationResult, error)
}

type PendingToolSettlementStatus string

const (
	PendingToolSettledCompleted PendingToolSettlementStatus = "completed"
	PendingToolSettledFailed    PendingToolSettlementStatus = "failed"
	PendingToolSettledCanceled  PendingToolSettlementStatus = "canceled"
)

type PendingToolSettlement struct {
	TurnID          string
	RunID           string
	ToolCallID      string
	ToolName        string
	Handle          string
	EffectAttemptID string
	Status          PendingToolSettlementStatus
	Summary         string
	Output          string
	Activity        *tools.ActivityPresentation
}

func New(options Options) *AgentHarness {
	if options.Repo == nil {
		options.Repo = sessiontree.NewMemoryRepo()
	}
	if options.PromptStore == nil {
		options.PromptStore = cache.NewMemoryStore()
	}
	if options.Tools == nil {
		options.Tools = tools.NewRegistry()
	}
	if options.Now == nil {
		options.Now = time.Now
	}
	return &AgentHarness{
		options:                    options,
		effectOutcomeFingerprinter: effectOutcomeFingerprint,
		threads:                    map[string]*Thread{},
	}
}

func (h *AgentHarness) ResumeThread(ctx context.Context, id string, _ ResumeOptions) (*Thread, error) {
	meta, err := h.options.Repo.Thread(ctx, id)
	if err != nil {
		return nil, err
	}
	return h.threadForResume(meta.ID), nil
}

// ResumeWaitingThread binds a waiting turn for continuation. Its authority is
// validated by ResumeWaitingTurn, so the general whole-thread inspector is
// intentionally skipped while the successor lease is being established.
func (h *AgentHarness) ResumeWaitingThread(ctx context.Context, id string) (*Thread, error) {
	meta, err := h.options.Repo.Thread(ctx, id)
	if err != nil {
		return nil, err
	}
	return h.threadForResume(meta.ID), nil
}

// BindCreatedRoot attaches the harness cache to a root already committed by
// the storage authority kernel. It never creates or repairs canonical state.
func (h *AgentHarness) BindCreatedRoot(meta sessiontree.ThreadMeta, replayed bool) (*Thread, error) {
	if h == nil || h.options.Repo == nil {
		return nil, errors.New("agent harness is not configured")
	}
	if strings.TrimSpace(meta.ID) == "" || strings.TrimSpace(meta.ParentThreadID) != "" {
		return nil, sessiontree.ErrInvalidThreadAuthority
	}
	thread := h.cacheThread(meta.ID)
	if !replayed {
		h.emit(HarnessEvent{Type: EventThreadStarted, ThreadID: meta.ID})
	}
	return thread, nil
}

func unfinishedTurns(path []sessiontree.Entry) []string {
	started := make(map[string]bool)
	terminal := make(map[string]bool)
	order := make([]string, 0)
	for _, entry := range path {
		if entry.Type != sessiontree.EntryTurnMarker || strings.TrimSpace(entry.TurnID) == "" {
			continue
		}
		turnID := strings.TrimSpace(entry.TurnID)
		if entry.TurnStatus == sessiontree.TurnStarted && !started[turnID] {
			started[turnID] = true
			order = append(order, turnID)
		}
		if isTerminalTurnMarker(entry.TurnStatus) {
			terminal[turnID] = true
		}
	}
	out := make([]string, 0, len(order))
	for _, turnID := range order {
		if !terminal[turnID] {
			out = append(out, turnID)
		}
	}
	return out
}

func isTerminalTurnMarker(status sessiontree.TurnMarkerStatus) bool {
	switch status {
	case sessiontree.TurnCompleted, sessiontree.TurnWaiting, sessiontree.TurnFailed, sessiontree.TurnAborted:
		return true
	default:
		return false
	}
}

func (h *AgentHarness) closeInterruptedTurnToolCalls(ctx context.Context, threadID, turnID string) error {
	path, err := sessiontree.ReadTurnClosureEntries(ctx, h.options.Repo, threadID, turnID)
	if err != nil {
		return err
	}
	calls := unresolvedToolCallsForTurn(path, turnID)
	if len(calls) == 0 {
		return nil
	}
	for _, call := range calls {
		if _, err := sessiontree.AppendRunMessage(ctx, h.options.Repo, threadID, turnID, call.RunID, interruptedTurnClosureToolResult(call.Message)); err != nil {
			return err
		}
	}
	runID, err := sessiontree.CurrentRunID(path, turnID)
	if err != nil {
		return err
	}
	_, err = sessiontree.AppendTurnMarker(ctx, h.options.Repo, threadID, turnID, runID, sessiontree.TurnSavePoint, map[string]string{"reason": "interrupted_tool_result_batch"})
	return err
}

func unresolvedToolCallsForTurn(path []sessiontree.Entry, turnID string) []sessiontree.Entry {
	results := map[string]struct{}{}
	for _, entry := range path {
		if entry.TurnID != turnID || entry.Type != sessiontree.EntryToolResult || entry.Message.Role != session.Tool {
			continue
		}
		if callID := strings.TrimSpace(entry.Message.ToolCallID); callID != "" {
			results[callID] = struct{}{}
		}
	}
	var calls []sessiontree.Entry
	seen := map[string]struct{}{}
	for _, entry := range path {
		if entry.TurnID != turnID || entry.Type != sessiontree.EntryToolCall || entry.Message.Role != session.Assistant {
			continue
		}
		if controlstate.OwnsResult(entry.Message) {
			continue
		}
		callID := strings.TrimSpace(entry.Message.ToolCallID)
		if callID == "" {
			continue
		}
		if _, ok := results[callID]; ok {
			continue
		}
		if _, ok := seen[callID]; ok {
			continue
		}
		seen[callID] = struct{}{}
		calls = append(calls, entry)
	}
	return calls
}

func interruptedTurnClosureToolResult(call session.Message) session.Message {
	result := terminalTurnClosureToolResult(call, engine.Cancelled, nil)
	result.Content = "Tool call did not complete because the turn was interrupted."
	return result
}

func (h *AgentHarness) cacheThread(id string) *Thread {
	h.mu.Lock()
	defer h.mu.Unlock()
	if thread, ok := h.threads[id]; ok {
		return thread
	}
	thread := &Thread{harness: h, id: id}
	h.threads[id] = thread
	return thread
}

func (h *AgentHarness) threadForResume(id string) *Thread {
	h.mu.Lock()
	defer h.mu.Unlock()
	if thread, ok := h.threads[id]; ok {
		return thread
	}
	return &Thread{harness: h, id: id}
}

func (h *AgentHarness) nextID(prefix string) string {
	if h.options.NewID != nil {
		return h.options.NewID(prefix)
	}
	var entropy [16]byte
	if _, err := rand.Read(entropy[:]); err != nil {
		panic(fmt.Sprintf("generate agent harness identity: %v", err))
	}
	return strings.TrimSpace(prefix) + "-" + hex.EncodeToString(entropy[:])
}

func (h *AgentHarness) now() time.Time {
	if h.options.Now == nil {
		return time.Now()
	}
	return h.options.Now()
}

func (h *AgentHarness) emit(ev HarnessEvent) {
	ev.Timestamp = h.now()
	if h.options.HarnessSink != nil {
		h.options.HarnessSink.EmitHarness(ev)
	}
	if h.options.Sink != nil {
		var eventType event.Type
		switch ev.Type {
		case EventTitlePending:
			eventType = event.ThreadTitlePending
		case EventTitleUpdated:
			eventType = event.ThreadTitleUpdated
		case EventTitleFailed:
			eventType = event.ThreadTitleFailed
		}
		if eventType != "" {
			h.options.Sink.Emit(event.Event{
				Type:      eventType,
				RunID:     ev.RunID,
				ThreadID:  ev.ThreadID,
				TurnID:    ev.TurnID,
				Message:   ev.Message,
				Metadata:  cloneStringMap(ev.Metadata),
				Timestamp: ev.Timestamp,
			})
		}
	}
}

func (h *AgentHarness) emitEntryCommitted(entry sessiontree.Entry, runID string) {
	if h == nil || h.options.Sink == nil || strings.TrimSpace(entry.ID) == "" {
		return
	}
	runID = strings.TrimSpace(runID)
	if runID == "" {
		runID = strings.TrimSpace(entry.RunID)
	}
	ordinal := h.threadEntryOrdinal(entry)
	detail, ok := h.threadDetailEvent(entry, ordinal, false, threadDetailActivityContext{})
	contextCommitted := entry.Type == sessiontree.EntryModelContext
	switch sessiontree.ThreadContextEntryKind(entry) {
	case sessiontree.ThreadContextPolicyEntryKind, sessiontree.ThreadContextStatusEntryKind, sessiontree.ThreadContextCompactionEntryKind:
		contextCommitted = true
	}
	if !ok && !contextCommitted {
		return
	}
	if detail.Kind == ThreadDetailEventAssistantMessage && detail.Message != nil {
		detail.Message.Content = entry.Message.Content
		detail.Message.Reasoning = entry.Message.Reasoning
		if detail.Metadata != nil {
			delete(detail.Metadata, threadDetailRawOmitted)
		}
	}
	metadata := map[string]any{
		"context_committed": contextCommitted,
		"entry_id":          entry.ID,
		"parent_id":         entry.ParentID,
		"entry_type":        string(entry.Type),
		"created_at":        entry.CreatedAt.Format(time.RFC3339Nano),
	}
	if ordinal > 0 {
		metadata["ordinal"] = ordinal
	}
	if entry.TurnStatus != "" {
		metadata["turn_status"] = string(entry.TurnStatus)
	}
	h.options.Sink.Emit(event.SanitizeWithPolicy(event.Event{
		Type:      event.ThreadEntryCommitted,
		RunID:     runID,
		ThreadID:  entry.ThreadID,
		TurnID:    entry.TurnID,
		Message:   entry.Message.Content,
		ToolID:    entry.Message.ToolCallID,
		ToolName:  entry.Message.ToolName,
		Args:      entry.Message.ToolArgs,
		Result:    entry.Message.Content,
		Err:       entry.Error,
		Metadata:  metadata,
		Payload:   detail,
		Timestamp: entry.CreatedAt,
	}, h.options.SinkPolicy))
}

func (h *AgentHarness) threadEntryOrdinal(entry sessiontree.Entry) int64 {
	if h == nil || h.options.Repo == nil || strings.TrimSpace(entry.ThreadID) == "" || strings.TrimSpace(entry.ID) == "" {
		return 0
	}
	stored, err := h.options.Repo.Entry(context.Background(), entry.ThreadID, entry.ID)
	if err != nil {
		return 0
	}
	if stored.ID != entry.ID || stored.ThreadID != entry.ThreadID || stored.PathDepth <= 0 {
		return 0
	}
	return stored.PathDepth
}

func (t *Thread) ID() string {
	return t.id
}

func (t *Thread) Journal(ctx context.Context) (ThreadJournalSnapshot, error) {
	meta, err := t.harness.options.Repo.Thread(ctx, t.id)
	if err != nil {
		return ThreadJournalSnapshot{}, err
	}
	path, err := t.harness.options.Repo.Path(ctx, t.id, meta.LeafID)
	if err != nil {
		return ThreadJournalSnapshot{}, err
	}
	entries, err := t.harness.options.Repo.Entries(ctx, t.id)
	if err != nil {
		return ThreadJournalSnapshot{}, err
	}
	contextMessages, err := sessiontree.BuildContextChecked(path, sessiontree.ContextOptions{})
	if err != nil {
		return ThreadJournalSnapshot{}, err
	}
	return ThreadJournalSnapshot{
		Meta:    meta,
		Path:    path,
		Entries: entries,
		Context: contextMessages,
	}, nil
}

// ResumeInput continues a canonically resolved input interaction. ThreadRuntime
// owns the active attempt; AgentHarness only performs provider I/O against the
// accepted turn and never acquires a durable execution lease.
func (t *Thread) ResumeInput(ctx context.Context, turnID, waitingRunID, answer string, opts RunOptions) (TurnResult, error) {
	if strings.TrimSpace(answer) == "" {
		return TurnResult{}, errors.New("waiting turn resume requires an answer")
	}
	return t.resumeWaitingTurn(ctx, turnID, waitingRunID, opts)
}

func (t *Thread) ResumeSteering(ctx context.Context, turnID, waitingRunID string, opts RunOptions) (TurnResult, error) {
	return t.resumeWaitingTurn(ctx, turnID, waitingRunID, opts)
}

func (t *Thread) resumeWaitingTurn(ctx context.Context, turnID, waitingRunID string, opts RunOptions) (TurnResult, error) {
	if t == nil || t.harness == nil || t.harness.options.Repo == nil {
		return TurnResult{}, errors.New("thread is not initialized")
	}
	turnID = strings.TrimSpace(turnID)
	waitingRunID = strings.TrimSpace(waitingRunID)
	runID := strings.TrimSpace(opts.RunID)
	if turnID == "" || waitingRunID == "" || runID == "" {
		return TurnResult{}, errors.New("waiting turn resume requires turn, run, and answer")
	}
	opts.TurnID = turnID
	opts.RunID = runID
	opts.AdmissionCommitted = true
	// The answer continues the exact waiting run. Its committed terminal owns
	// the provider state, even though resolving input advances the journal leaf.
	opts.AdmissionBaseLeafID = terminalTurnEntryID(t.id, turnID, waitingRunID)
	opts.SkipContextPolicyEvent = true
	journal, err := t.Journal(ctx)
	if err != nil {
		return TurnResult{}, err
	}
	for _, entry := range journal.Path {
		if entry.TurnID == turnID && entry.Type == sessiontree.EntryTurnMarker && entry.TurnStatus == sessiontree.TurnStarted {
			opts.TurnKind = entry.Metadata[sessiontree.TurnKindMetadataKey]
			break
		}
	}
	// ThreadRuntime admits the continuation marker before publishing its Run.
	// Preparation and Stop therefore share the same canonical identity.
	return t.runAccepted(ctx, "", opts, nil)
}

func (t *Thread) ExecuteAccepted(ctx context.Context, accepted AcceptedTurn, input string, opts RunOptions) (TurnResult, error) {
	if accepted.ThreadID != t.id || strings.TrimSpace(accepted.TurnID) == "" || strings.TrimSpace(accepted.RunID) == "" {
		return TurnResult{}, sessiontree.ErrAuthorityCorrupt
	}
	journal, ok := t.harness.options.Repo.(sessiontree.RuntimeTurnRepo)
	if !ok {
		return TurnResult{}, errors.New("session tree repo does not support canonical turn execution")
	}
	canonical, found, err := journal.ReadAcceptedTurn(ctx, t.id, accepted.TurnID, accepted.RunID)
	if err != nil {
		return TurnResult{}, err
	}
	if !found {
		return TurnResult{}, sessiontree.ErrAuthorityCorrupt
	}
	if canonical.Terminal != nil {
		return t.acceptedTurnReplayResult(ctx, canonical, accepted.TurnID, accepted.RunID)
	}
	opts.TurnID = accepted.TurnID
	opts.RunID = accepted.RunID
	opts.AdmissionCommitted = true
	opts.AdmissionBaseLeafID = canonical.BaseLeafID
	if opts.TurnKind != canonical.TurnStarted.Metadata[sessiontree.TurnKindMetadataKey] {
		return TurnResult{}, sessiontree.ErrAuthorityCorrupt
	}
	if opts.TurnKind != "" && canonical.TurnStarted.Metadata[sessiontree.RetrySourceEntryIDMetadataKey] == "" {
		opts.LogicalRequestID = canonical.TurnStarted.RequestKey
		return t.runAccepted(ctx, "", opts, nil)
	}
	if sourceEntryID := strings.TrimSpace(canonical.TurnStarted.Metadata[sessiontree.RetrySourceEntryIDMetadataKey]); sourceEntryID != "" {
		source, sourceErr := t.harness.options.Repo.Entry(ctx, t.id, sourceEntryID)
		if sourceErr != nil {
			return TurnResult{}, sourceErr
		}
		return t.runAccepted(ctx, "", opts, &source)
	}
	message := canonical.UserMessage.Message
	automaticTitleExecution, titleErr := t.startAutomaticTitle(ctx, accepted.TurnID, accepted.RunID, canonical.UserMessage.ID, message)
	if titleErr != nil {
		persistCtx, cancelPersist := turnFinalizationContext(ctx)
		result, runErr := t.finalizeFailedTurn(persistCtx, accepted.TurnID, accepted.RunID, statusForExecutionError(ctx, titleErr), titleErr, "automatic_title_begin_error", engine.FailureOriginStorage)
		cancelPersist()
		return result, runErr
	}
	result, runErr := t.runAccepted(ctx, input, opts, nil)
	automaticTitleExecution.FinishMain(automaticTitleWorkerMustJoin(result, runErr))
	return result, runErr
}

func (t *Thread) acceptedTurnReplayResult(ctx context.Context, admission sessiontree.AcceptTurnResult, turnID, runID string) (TurnResult, error) {
	result := TurnResult{ID: turnID, RunID: runID, Replayed: true, AdmissionRunning: admission.Terminal == nil}
	if admission.Terminal == nil {
		return result, nil
	}
	if err := validateTurnTerminalOutcome(t.id, turnID, runID, admission.Terminal); err != nil {
		return TurnResult{}, fmt.Errorf("%w: %v", sessiontree.ErrAuthorityCorrupt, err)
	}
	canonical, ok := t.harness.options.Repo.(sessiontree.CanonicalTurnRepo)
	if !ok {
		return TurnResult{}, errors.New("session tree repo does not support canonical turn reads")
	}
	entries, found, err := canonical.CanonicalTurnEntries(ctx, t.id, turnID, runID)
	if err != nil {
		return TurnResult{}, err
	}
	if !found {
		return TurnResult{}, sessiontree.ErrAuthorityCorrupt
	}
	var output strings.Builder
	for _, entry := range entries {
		if entry.Type == sessiontree.EntryAssistantMessage && strings.TrimSpace(entry.Message.Content) != "" {
			output.WriteString(entry.Message.Content)
		}
	}
	result.Output = output.String()
	switch admission.Terminal.Terminal.TurnStatus {
	case sessiontree.TurnCompleted:
		result.Status = engine.Completed
	case sessiontree.TurnWaiting:
		result.Status = engine.Waiting
	case sessiontree.TurnFailed:
		result.Status = engine.Failed
	case sessiontree.TurnAborted:
		result.Status = engine.Cancelled
	default:
		return TurnResult{}, sessiontree.ErrAuthorityCorrupt
	}
	if admission.Terminal.Failure != nil {
		if strings.TrimSpace(admission.Terminal.Failure.Error) == "" {
			return TurnResult{}, sessiontree.ErrAuthorityCorrupt
		}
		result.Err = errors.New(admission.Terminal.Failure.Error)
	}
	result.FailureCode = strings.TrimSpace(admission.Terminal.Terminal.Metadata[sessiontree.TurnFailureCodeMetadataKey])
	if result.FailureCode == sessiontree.TurnFailureEffectOutcomeUnknown {
		result.Err = errors.Join(sessiontree.ErrEffectOutcomeUnknown, result.Err)
	}
	return result, result.Err
}

func automaticTitleWorkerMustJoin(result TurnResult, runErr error) bool {
	return runErr != nil || result.Status == engine.Cancelled || result.Status == engine.Failed
}

func (t *Thread) runAccepted(ctx context.Context, input string, opts RunOptions, retrySource *sessiontree.Entry) (TurnResult, error) {
	turnID := opts.TurnID
	runID := strings.TrimSpace(opts.RunID)
	if runID == "" {
		runID = t.harness.nextID("run")
	}
	if !opts.AdmissionCommitted {
		return TurnResult{}, errors.New("provider execution requires committed turn admission")
	}
	_, err := t.harness.options.Repo.Thread(ctx, t.id)
	if err != nil {
		persistCtx, cancelPersist := turnFinalizationContext(ctx)
		defer cancelPersist()
		return t.finalizeFailedTurn(persistCtx, turnID, runID, statusForExecutionError(ctx, err), err, "thread_read_error", engine.FailureOriginStorage)
	}
	providerStateLeafID := strings.TrimSpace(opts.AdmissionBaseLeafID)
	lookupStarted := time.Now()
	stateCompatibilityKey, err := t.harness.turnStateCompatibilityKey(ctx, t.id, turnID)
	if err != nil {
		persistCtx, cancelPersist := turnFinalizationContext(ctx)
		defer cancelPersist()
		return t.finalizeFailedTurn(persistCtx, turnID, runID, statusForExecutionError(ctx, err), err, "turn_surface_load_error", engine.FailureOriginStorage)
	}
	stateStarted := time.Now()
	previousProviderState, err := t.harness.providerState(ctx, t.id, providerStateLeafID, stateCompatibilityKey)
	if err != nil {
		persistCtx, cancelPersist := turnFinalizationContext(ctx)
		defer cancelPersist()
		return t.finalizeFailedTurn(persistCtx, turnID, runID, statusForExecutionError(ctx, err), err, "provider_state_load_error", engine.FailureOriginStorage)
	}
	var activePath []sessiontree.Entry
	var history []session.Message
	var canonicalContext ThreadContextSnapshot
	reader, indexed := t.harness.options.Repo.(interface {
		SupportsReadingPages() bool
		ReadExecutionPath(context.Context, string) (sessiontree.ExecutionPath, error)
	})
	preparedAt := time.Now()
	var sources int
	failureCode := "snapshot_error"
	if indexed && reader.SupportsReadingPages() && retrySource == nil && opts.TurnKind == "" {
		var path sessiontree.ExecutionPath
		path, err = reader.ReadExecutionPath(ctx, t.id)
		if errors.Is(err, sessiontree.ErrExecutionContextSnapshot) {
			failureCode = "context_snapshot_error"
		}
		activePath, canonicalContext, history = path.Preparation, path.Context, path.Messages
		sources = path.Sources
	} else {
		activePath, err = t.harness.options.Repo.Path(ctx, t.id, "")
		sources = len(activePath)
		if err == nil {
			history, err = sessiontree.BuildContextChecked(activePath, sessiontree.ContextOptions{})
		}
		if err == nil {
			canonicalContext, err = t.harness.threadDetailContext(activePath, threadDetailRetainedFrom(activePath), threadDetailActivityContext{}, time.Time{})
			failureCode = "context_snapshot_error"
		}
	}
	if err != nil {
		persistCtx, cancelPersist := turnFinalizationContext(ctx)
		defer cancelPersist()
		return t.finalizeFailedTurn(persistCtx, turnID, runID, statusForExecutionError(ctx, err), err, failureCode, engine.FailureOriginStorage)
	}
	slog.DebugContext(ctx, "floret execution history prepared", "thread_id", t.id, "turn_id", turnID, "run_id", runID, "compatibility_ms", stateStarted.Sub(lookupStarted).Milliseconds(), "provider_state_ms", preparedAt.Sub(stateStarted).Milliseconds(), "history_ms", time.Since(preparedAt).Milliseconds(), "entry_count", sources, "message_count", len(history))
	historyPath := activePath
	if retrySource != nil {
		historyPath, err = t.harness.options.Repo.Path(ctx, t.id, retrySource.ID)
		if err != nil {
			persistCtx, cancelPersist := turnFinalizationContext(ctx)
			defer cancelPersist()
			return t.finalizeFailedTurn(persistCtx, turnID, runID, statusForExecutionError(ctx, err), err, "retry_source_path_error", engine.FailureOriginStorage)
		}
		historyPath = sessiontree.RetainAppliedSteering(historyPath, activePath, retrySource.TurnID)
		history, err = sessiontree.BuildContextChecked(historyPath, sessiontree.ContextOptions{})
		if err != nil {
			persistCtx, cancelPersist := turnFinalizationContext(ctx)
			defer cancelPersist()
			return t.finalizeFailedTurn(persistCtx, turnID, runID, statusForExecutionError(ctx, err), err, "context_projection_error", engine.FailureOriginStorage)
		}
	}
	engineOptions := t.harness.engineOptions()
	engineOptions.RunID = runID
	for _, entry := range historyPath {
		if entry.Type == sessiontree.EntryMessageRevision {
			engineOptions.MessageRevisionID = entry.ID
		}
	}
	if retrySource != nil && len(history) > 0 {
		// A durable save point may follow non-message context observations.
		// The provider prefix boundary is the final projected message at that
		// checked journal checkpoint, not the observation entry itself.
		projected, _, projectionErr := session.ProjectProviderHistory(history, "")
		if projectionErr != nil {
			return TurnResult{}, projectionErr
		}
		for i := len(projected) - 1; i >= 0; i-- {
			if projected[i].EntryID != "" {
				engineOptions.RetrySourceEntryID = projected[i].EntryID
				break
			}
		}
	}
	engineOptions.LogicalRequestID = strings.TrimSpace(opts.LogicalRequestID)
	engineOptions.ThreadID = t.id
	engineOptions.TurnID = turnID
	engineOptions.TraceID = runID
	engineOptions.PromptScopeID = t.id
	engineOptions.ProviderName = t.harness.options.ProviderName
	engineOptions.Model = t.harness.options.Model
	engineOptions.StateCompatibilityKey = stateCompatibilityKey
	engineOptions.Labels = opts.Labels
	engineOptions.ContextPolicy = contextpolicy.Normalize(engineOptions.ContextPolicy)
	applyRunOptions(&engineOptions, opts)
	if t.harness.options.UserInputDisabled {
		engineOptions.ControlSpec = engine.ControlSpec{Definitions: []tools.ToolDefinition{}, Project: func(provider.ToolCall) (engine.ControlSignal, bool, error) { return engine.ControlSignal{}, false, nil }}
	} else if name := t.harness.options.BuiltinToolNames.AskUser; name != "" {
		engineOptions.ControlSpec = engine.NamedControlSpec(name)
	}
	// ThreadRuntime owns approval interactions. Effect dispatch retains
	// only the narrow prepared/dispatching/result safety boundary.
	engineOptions.EffectBatchPreflight = nil
	engineOptions.EffectDispatcher = t.dispatchAuthorizedEffect
	engineOptions.EffectResultFinalizer = t.finalizeEffectResult
	engineOptions.ProviderRequestGate = nil
	engineOptions.PreviousProviderState = provider.CloneState(previousProviderState)
	if opts.TurnKind == sessiontree.TurnKindGoalContinuation {
		engineOptions.PreviousProviderState = nil
	}
	if !opts.SkipContextPolicyEvent || canonicalContext.Model.Provider == "" && canonicalContext.Model.Model == "" {
		if err := t.appendContextPolicyEvent(ctx, turnID, runID, engineOptions.ProviderName, engineOptions.Model, engineOptions.ContextPolicy); err != nil {
			persistCtx, cancelPersist := turnFinalizationContext(ctx)
			defer cancelPersist()
			return t.finalizeFailedTurn(persistCtx, turnID, runID, statusForExecutionError(ctx, err), err, "append_context_policy_error", engine.FailureOriginStorage)
		}
	}
	downstream := t.harness.options.Sink
	if opts.Sink != nil {
		downstream = opts.Sink
	}
	projection := &turnProjection{
		thread: t, ctx: ctx, turnID: turnID, runID: runID, downstream: downstream, stateCompatibilityKey: stateCompatibilityKey,
		threadUsageTotals: cloneThreadTokenUsageTotals(canonicalContext.UsageTotals),
		contextUsage:      contextUsageProjection{Model: canonicalContext.Model, Policy: canonicalContext.Policy, Usage: event.CloneThreadContextUsage(canonicalContext.ContextUsage)},
	}
	if !opts.SkipContextPolicyEvent || canonicalContext.Model.Provider == "" && canonicalContext.Model.Model == "" {
		projection.contextUsage.ApplyPolicy(ThreadContextModel{Provider: engineOptions.ProviderName, Model: engineOptions.Model}, ThreadContextPolicy{ModelMaxOutputTokens: engineOptions.ContextPolicy.ModelMaxOutputTokens, ContextWindowTokens: engineOptions.ContextPolicy.ContextWindowTokens, MaxOutputTokens: engineOptions.ContextPolicy.MaxOutputTokens, ReservedOutputTokens: engineOptions.ContextPolicy.ReservedOutputTokens})
	}
	engineOptions.CommitProviderContext = projection.commitProviderContext
	engineOptions.CommitMessages = projection.commitMessages
	engineOptions.AdmitModelContext = projection.admitModelContext
	engineOptions.AdmitParentEvents = projection.admitParentEvents
	engineOptions.AdmitHostWork = projection.admitHostWork
	if opts.Steering != nil {
		control := *opts.Steering
		control.Begin = func(ctx context.Context, _ func() error) (context.Context, []session.Message, error) {
			return opts.Steering.Begin(ctx, projection.prepareSteeringBoundary)
		}
		engineOptions.Steering = &control
	}
	stopHook := t.harness.options.StopHook
	goalsInstalled := (t.harness.options.GoalsEnabled || opts.TurnKind == sessiontree.TurnKindGoalContinuation) && opts.TurnKind != sessiontree.TurnKindContextCompaction
	if goalsInstalled {
		projection.requireActiveGoal = opts.TurnKind == sessiontree.TurnKindGoalContinuation
		projection.goalWorkStarted = goalWorkStarted(historyPath, preparationTurnIDForRun(turnID, retrySource))
		stopHook = projection.installGoals(&engineOptions, stopHook)
	} else if opts.TurnKind == sessiontree.TurnKindContextCompaction && t.harness.options.GoalsEnabled {
		engineOptions.ToolSurfaceProvider = projection.goalSurface(engineOptions.ToolSurfaceProvider, t.harness.options.Tools, goalTool(projection))
	}
	eng, err := engine.New(engine.Config{
		Provider:     t.harness.options.Provider,
		Tools:        t.harness.options.Tools,
		Prompt:       t.harness.options.PromptStore,
		SystemPrompt: t.harness.options.SystemPrompt,
		StopHook:     stopHook,
		Compactor:    &durableCompactionManager{turnProjection: projection, finishTurn: opts.TurnKind == sessiontree.TurnKindContextCompaction},
		Options:      engineOptions,
	})
	if err != nil {
		persistCtx, cancelPersist := turnFinalizationContext(ctx)
		defer cancelPersist()
		return t.finalizeFailedTurn(persistCtx, turnID, runID, engine.Failed, err, "engine_config_error", engine.FailureOriginContract)
	}
	eng.SetSink(projection)
	runInput := engine.RunInput{
		PreviousAttemptEpoch: opts.PreviousAttemptEpoch,
		RunID:                runID,
		ThreadID:             t.id,
		TurnID:               turnID,
		TraceID:              runID,
		PromptScopeID:        t.id,
		Labels:               opts.Labels,
		History:              history,
		SupplementalContext:  engine.CloneTurnSupplementalContext(opts.SupplementalContext),
	}
	var result engine.Result
	preparationTurnID := preparationTurnIDForRun(turnID, retrySource)
	if opts.TurnKind == sessiontree.TurnKindContextCompaction || opts.TurnKind == sessiontree.TurnKindGoalContinuation && !goalCompactionPrepared(historyPath, preparationTurnID) {
		compact := eng.CompactContext(ctx, runInput, engine.ManualCompactionRequest{RequestID: opts.LogicalRequestID, Source: "thread_runtime"})
		result = engine.Result{Status: compact.Status, Err: compact.Err, Metrics: compact.Metrics, Messages: compact.Messages, ProviderState: compact.ProviderState, ProviderStateFresh: compact.ProviderState != nil}
		result.FailureOrigin = compact.FailureOrigin
		// Only pure compaction installs its terminal atomically with the summary.
		// Goal continuation remains owned by the ordinary execution terminal.
		if opts.TurnKind == sessiontree.TurnKindContextCompaction && compact.Status == engine.Completed && compact.Compaction.CompactionID != "" {
			t.harness.emit(HarnessEvent{Type: EventTurnCompleted, RunID: runID, ThreadID: t.id, TurnID: turnID, Status: string(engine.Completed)})
			return t.turnResultFromEngine(turnID, runID, result, nil), nil
		}
		if opts.TurnKind == sessiontree.TurnKindGoalContinuation && compact.Status == engine.Completed {
			runInput.History = compact.Messages
		}
	}
	if opts.TurnKind == "" || opts.TurnKind == sessiontree.TurnKindResume || opts.TurnKind == sessiontree.TurnKindHostWorkContinuation || opts.TurnKind == sessiontree.TurnKindGoalContinuation && result.Err == nil {
		result = eng.RunTurn(ctx, runInput)
	}
	result = normalizeCancelledEngineResult(ctx, result)
	persistCtx, cancelPersist := turnFinalizationContext(ctx)
	defer cancelPersist()
	resultFailureCode := ""
	if result.Err != nil {
		var classificationErr error
		resultFailureCode, classificationErr = turnFailureCode(result.Status, result.Err, result.FailureOrigin)
		if classificationErr != nil {
			contractErr := fmt.Errorf("engine returned invalid failure classification: %w", classificationErr)
			return t.finalizeFailedTurn(persistCtx, turnID, runID, engine.Failed, contractErr, "engine_failure_classification_error", engine.FailureOriginContract, &result)
		}
	}
	if resultFailureCode == sessiontree.TurnFailureEffectOutcomeUnknown {
		// Effect convergence already owns the complete terminal journal.
		// Flushing a second result would replace its error with a write conflict.
		return t.finalizeFailedTurn(persistCtx, turnID, runID, result.Status, result.Err, "effect_outcome_unknown", result.FailureOrigin, &result)
	}
	projection.ctx = persistCtx
	projectionErr, projectionDiagnostic := projection.err, "projection_error"
	if projectionErr == nil {
		projectionErr = projection.commitPartialOutput(result.UncommittedOutput)
		if projectionErr == nil {
			projectionErr = projection.FlushForTurnStatus(result.Status, result.Err)
		}
		projectionDiagnostic = "projection_flush_error"
	}
	if projectionErr != nil {
		if _, graceful := gracefulCancellation(ctx); graceful && result.Status == engine.Cancelled && isContextCancellationError(projectionErr) {
			// A canceled projection write must not compete with the stop owner's
			// atomic settlement of pending approvals, effects, and the terminal.
			turn := t.turnResultFromEngine(turnID, runID, result, nil)
			turn.FailureCode = resultFailureCode
			return turn, result.Err
		}
		return t.finalizeFailedTurn(persistCtx, turnID, runID, engine.Failed, projectionErr, projectionDiagnostic, turnProjectionFailureOrigin(projectionErr), &result)
	}
	if _, graceful := gracefulCancellation(ctx); graceful && result.Status == engine.Cancelled {
		turn := t.turnResultFromEngine(turnID, runID, result, nil)
		turn.FailureCode = resultFailureCode
		return turn, result.Err
	}
	status := markerForStatus(result.Status)
	savePointMetadata := markerMetadata(runID, result)
	savePointMetadata["reason"] = "run_result"
	if status != sessiontree.TurnCompleted {
		if entry, err := sessiontree.AppendTurnMarker(persistCtx, t.harness.options.Repo, t.id, turnID, runID, sessiontree.TurnSavePoint, savePointMetadata); err != nil {
			return t.finalizeFailedTurn(persistCtx, turnID, runID, engine.Failed, err, "save_point_error", engine.FailureOriginStorage, &result)
		} else {
			t.harness.emitEntryCommitted(entry, runID)
		}
	}
	terminalMetadata := markerMetadata(runID, result)
	if goalsInstalled && result.Status == engine.Completed {
		terminalMetadata["goal_guard"] = "1"
		if projection.goalReviewID != "" {
			terminalMetadata[sessiontree.GoalReviewMetadataKey] = projection.goalReviewID
		}
	}
	if result.Status == engine.Completed && projection.acceptedFinal {
		started := time.Now()
		covered, readErr := sessiontree.FinalResponseCovered(persistCtx, t.harness.options.Repo, t.id, turnID, runID, projection.projectedAssistantIDs)
		slog.DebugContext(persistCtx, "floret final response boundary read", "thread_id", t.id, "turn_id", turnID, "run_id", runID, "elapsed_ms", time.Since(started).Milliseconds(), "success", readErr == nil)
		if readErr != nil {
			return t.finalizeFailedTurn(persistCtx, turnID, runID, engine.Failed, readErr, "final_boundary_read_error", engine.FailureOriginStorage, &result)
		}
		if covered {
			ids := append([]string{}, projection.finalCandidate...)
			encoded, _ := json.Marshal(ids)
			terminalMetadata[sessiontree.FinalResponseEntriesMetadataKey] = string(encoded)
		}
	}
	mergeTerminalMetadata(terminalMetadata, opts.TerminalMetadata)
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		mergeTerminalMetadata(terminalMetadata, opts.DeadlineMetadata)
	}
	if result.Err != nil {
		terminalMetadata["failure_reason"] = result.Err.Error()
		terminalMetadata[sessiontree.TurnFailureCodeMetadataKey] = resultFailureCode
		if resultFailureCode == sessiontree.TurnFailureProvider {
			if details := providerattempt.TimeoutDetails(result.Err); details != nil {
				raw, _ := json.Marshal(details)
				terminalMetadata["provider_timeout"] = string(raw)
			}
		}
	}
	if result.Status == engine.Waiting {
		terminalMetadata["interrupt_reason"] = "ask_user"
		if result.ControlSignal == nil {
			terminalMetadata["interrupt_reason"] = "tool_input"
		}
	}
	terminalEntryID := terminalTurnEntryID(t.id, turnID, runID)
	failureMessage := ""
	if result.Err != nil {
		failureMessage = result.Err.Error()
	}
	if _, err := t.persistTurnFinish(persistCtx, turnID, runID, terminalEntryID, status, terminalMetadata, failureMessage, stateCompatibilityKey, savePointMetadata); err != nil {
		if errors.Is(err, sessiontree.ErrFinishConfirmationPending) {
			return TurnResult{}, err
		}
		return t.finalizeFailedTurn(persistCtx, turnID, runID, engine.Failed, err, "turn_finalization_error", engine.FailureOriginStorage, &result)
	}
	eventType := EventTurnCompleted
	if result.Status == engine.Failed {
		eventType = EventTurnFailed
	}
	if result.Status == engine.Cancelled {
		eventType = EventTurnAborted
	}
	t.harness.emit(HarnessEvent{Type: eventType, RunID: runID, ThreadID: t.id, TurnID: turnID, Status: string(result.Status), Message: result.Output})
	turn := t.turnResultFromEngine(turnID, runID, result, nil)
	turn.FailureCode = strings.TrimSpace(terminalMetadata[sessiontree.TurnFailureCodeMetadataKey])
	return turn, result.Err
}

// Only the original execution context can establish cancellation. In-flight
// writes may observe that cancellation too; finalization uses a separate context
// and never passes through this execution boundary.
func normalizeCancelledEngineResult(ctx context.Context, result engine.Result) engine.Result {
	if cancellation := contextCancellationError(ctx); cancellation != nil && (result.Err == nil || isContextCancellationError(result.Err) || result.FailureOrigin == engine.FailureOriginProvider) && !errors.Is(result.Err, sessiontree.ErrEffectOutcomeUnknown) {
		result.Status = engine.Cancelled
		result.Err = cancellation
		result.FailureOrigin = engine.FailureOriginCancelled
	}
	return result
}

func (t *Thread) finishTurn(ctx context.Context, turnID, runID, terminalEntryID string, status sessiontree.TurnMarkerStatus, metadata map[string]string, failureMessage string, stateCompatibilityKey string) (sessiontree.FinishTurnResult, error) {
	return t.persistTurnFinish(ctx, turnID, runID, terminalEntryID, status, metadata, failureMessage, stateCompatibilityKey, nil)
}

func (t *Thread) persistTurnFinish(ctx context.Context, turnID, runID, terminalEntryID string, status sessiontree.TurnMarkerStatus, metadata map[string]string, failureMessage string, stateCompatibilityKey string, savePoint map[string]string) (sessiontree.FinishTurnResult, error) {
	repo, ok := t.harness.options.Repo.(sessiontree.RuntimeTurnRepo)
	if !ok {
		return sessiontree.FinishTurnResult{}, errors.New("session tree repo does not support canonical turn finish")
	}
	request := sessiontree.FinishTurnRequest{
		ThreadID: t.id, TurnID: strings.TrimSpace(turnID), RunID: strings.TrimSpace(runID), TerminalEntryID: strings.TrimSpace(terminalEntryID), Status: status,
		Metadata: cloneStringMap(metadata), FailureMessage: strings.TrimSpace(failureMessage),
		Now: t.harness.now(), PreserveProviderState: true, StateCompatibilityKey: strings.TrimSpace(stateCompatibilityKey),
	}
	fingerprint, err := sessiontree.TurnFinishFingerprint(request)
	if err != nil {
		return sessiontree.FinishTurnResult{}, err
	}
	request.OutcomeFingerprint = fingerprint
	started := time.Now()
	if status == sessiontree.TurnCompleted && savePoint != nil {
		entry, err := sessiontree.AppendCompletedTurnIntent(ctx, t.harness.options.Repo, request, savePoint)
		if err != nil {
			confirmCtx, cancel := turnFinalizationContext(ctx)
			persisted, found, readErr := sessiontree.ReadCompletedTurnIntent(confirmCtx, t.harness.options.Repo, t.id, turnID, runID)
			cancel()
			if sessiontree.IsStorageDeadline(err) && sessiontree.IsStorageDeadline(readErr) {
				return sessiontree.FinishTurnResult{}, errors.Join(sessiontree.ErrFinishConfirmationPending, err, readErr)
			}
			if readErr != nil {
				return sessiontree.FinishTurnResult{}, errors.Join(sessiontree.ErrTerminalPersistence, err, readErr)
			}
			if !found {
				return sessiontree.FinishTurnResult{}, err
			}
			if persisted.OutcomeFingerprint != request.OutcomeFingerprint {
				return sessiontree.FinishTurnResult{}, errors.Join(sessiontree.ErrRequestConflict, err)
			}
			slog.WarnContext(ctx, "floret confirmed committed completion intent after storage error", "thread_id", t.id, "turn_id", turnID, "run_id", runID, "error", err)
		} else {
			t.harness.emitEntryCommitted(entry, runID)
		}
	}
	result, err := repo.FinishTurn(ctx, request)
	if status == sessiontree.TurnCompleted && sessiontree.IsStorageDeadline(err) {
		slog.WarnContext(ctx, "floret reconciling timed out turn finish", "thread_id", t.id, "turn_id", turnID, "run_id", runID, "elapsed_ms", time.Since(started).Milliseconds())
		confirmCtx, cancel := turnFinalizationContext(ctx)
		result, err = repo.FinishTurn(confirmCtx, request)
		cancel()
		if sessiontree.IsStorageDeadline(err) && savePoint != nil {
			return sessiontree.FinishTurnResult{}, errors.Join(sessiontree.ErrFinishConfirmationPending, err)
		}
	}
	slog.DebugContext(ctx, "floret turn finish", "thread_id", t.id, "turn_id", turnID, "run_id", runID, "elapsed_ms", time.Since(started).Milliseconds(), "success", err == nil, "replayed", result.Replayed)
	if err != nil {
		if status == sessiontree.TurnCompleted && savePoint != nil {
			readCtx, cancel := turnFinalizationContext(ctx)
			terminal, committed, readErr := sessiontree.ReadCompletedTurnReceipt(readCtx, t.harness.options.Repo, request)
			cancel()
			if committed {
				slog.WarnContext(ctx, "floret confirmed committed turn after storage error", "thread_id", t.id, "turn_id", turnID, "run_id", runID, "error", err)
				return sessiontree.FinishTurnResult{Terminal: terminal, Replayed: true}, nil
			}
			if readErr != nil {
				return sessiontree.FinishTurnResult{}, errors.Join(err, readErr)
			}
		}
		return sessiontree.FinishTurnResult{}, err
	}
	if !result.Replayed {
		if result.Failure != nil {
			t.harness.emitEntryCommitted(*result.Failure, runID)
		}
		t.harness.emitEntryCommitted(result.Terminal, runID)
	}
	return result, nil
}

func terminalTurnEntryID(threadID, turnID, runID string) string {
	hash := sessiontree.StableHash(strings.Join([]string{threadID, turnID, runID, "terminal"}, "\x00"))
	return "terminal-" + hash[:24]
}

func mergeTerminalMetadata(dst, src map[string]string) {
	for key, value := range src {
		key = strings.TrimSpace(key)
		value = strings.TrimSpace(value)
		if key != "" && value != "" && key != sessiontree.FinalResponseEntriesMetadataKey {
			dst[key] = value
		}
	}
}

func (t *Thread) finalizeFailedTurn(ctx context.Context, turnID, runID string, status engine.Status, err error, diagnostic string, origin engine.FailureOrigin, execution ...*engine.Result) (TurnResult, error) {
	// An effect owner may already have committed the exact execution's terminal
	// while sibling tools were draining. Observe that result, never compete with
	// it by appending a save point or replacing its failure classification.
	terminal, terminalErr := t.harness.options.Repo.Entry(ctx, t.id, terminalTurnEntryID(t.id, turnID, runID))
	if terminalErr == nil && terminal.TurnStatus != sessiontree.TurnWaiting {
		outcome := &sessiontree.TurnTerminalOutcome{Terminal: terminal}
		if terminal.TurnStatus == sessiontree.TurnFailed || terminal.TurnStatus == sessiontree.TurnAborted {
			failure, readErr := t.harness.options.Repo.Entry(ctx, t.id, terminal.ParentID)
			if readErr != nil {
				return TurnResult{}, readErr
			}
			if failure.Type == sessiontree.EntryRunFailure {
				outcome.Failure = &failure
			}
		}
		return t.acceptedTurnReplayResult(ctx, sessiontree.AcceptTurnResult{Terminal: outcome}, turnID, runID)
	}
	if terminalErr != nil && !errors.Is(terminalErr, sessiontree.ErrEntryNotFound) {
		return TurnResult{}, errors.Join(sessiontree.ErrTerminalPersistence, err, terminalErr)
	}
	if status == "" {
		status = engine.Failed
	}
	failureCode, classificationErr := turnFailureCode(status, err, origin)
	if classificationErr != nil {
		err = fmt.Errorf("invalid turn failure classification: %w", classificationErr)
		status = engine.Failed
		origin = engine.FailureOriginContract
		failureCode = sessiontree.TurnFailureEngineContract
	}
	if failureCode == sessiontree.TurnFailureEffectOutcomeUnknown {
		status, origin = engine.Failed, engine.FailureOriginToolDispatch
	}
	result := engine.Result{Status: status, FailureOrigin: origin, Err: err}
	diagnostics := map[string]string{"diagnostic": diagnostic}
	if len(execution) > 0 && execution[0] != nil {
		original := execution[0]
		diagnostics["execution_status"] = string(original.Status)
		diagnostics["execution_failure_origin"] = string(original.FailureOrigin)
		if original.Err != nil {
			diagnostics["execution_error"] = original.Err.Error()
		}
	}
	if failureCode == sessiontree.TurnFailureEffectOutcomeUnknown {
		repo, ok := t.harness.options.Repo.(sessiontree.RuntimeTurnRepo)
		if !ok {
			return TurnResult{}, sessiontree.ErrUnsupportedStoreCapability
		}
		finalizeCtx, cancel := turnFinalizationContext(ctx)
		_, finishErr := repo.FailUnknownEffectTurn(finalizeCtx, sessiontree.FailUnknownEffectTurnRequest{
			ThreadID: t.id, TurnID: strings.TrimSpace(turnID), RunID: strings.TrimSpace(runID), Now: t.harness.now(),
		})
		cancel()
		if finishErr != nil && !errors.Is(finishErr, sessiontree.ErrStaleAuthority) {
			return TurnResult{}, finishErr
		}
		t.harness.emit(HarnessEvent{Type: EventTurnFailed, RunID: runID, ThreadID: t.id, TurnID: turnID, Status: string(engine.Failed)})
		turn := t.turnResultFromEngine(turnID, runID, result, diagnostics)
		turn.FailureCode = failureCode
		return turn, err
	}
	if closeErr := t.harness.closeInterruptedTurnToolCalls(ctx, t.id, turnID); closeErr != nil {
		return TurnResult{}, errors.Join(sessiontree.ErrTerminalPersistence, err, closeErr)
	}
	metadata := markerMetadata(runID, result)
	mergeTerminalMetadata(metadata, diagnostics)
	if err != nil {
		metadata["failure_reason"] = err.Error()
	}
	if diagnostic != "" {
		metadata["diagnostic"] = diagnostic
	}
	metadata[sessiontree.TurnFailureCodeMetadataKey] = failureCode
	failureMessage := ""
	if err != nil {
		failureMessage = err.Error()
	}
	if _, finishErr := t.finishTurn(ctx, turnID, runID, terminalTurnEntryID(t.id, turnID, runID), markerForStatus(status), metadata, failureMessage, t.harness.options.StateCompatibilityKey); finishErr != nil {
		return TurnResult{}, errors.Join(sessiontree.ErrTerminalPersistence, err, finishErr)
	}
	eventType := EventTurnFailed
	if status == engine.Cancelled {
		eventType = EventTurnAborted
	}
	t.harness.emit(HarnessEvent{Type: eventType, RunID: runID, ThreadID: t.id, TurnID: turnID, Status: string(status), Metadata: cloneStringMap(diagnostics)})
	turn := t.turnResultFromEngine(turnID, runID, result, diagnostics)
	turn.FailureCode = strings.TrimSpace(metadata[sessiontree.TurnFailureCodeMetadataKey])
	return turn, err
}

func statusForExecutionError(ctx context.Context, err error) engine.Status {
	if contextCancellationError(ctx) != nil && isContextCancellationError(err) {
		return engine.Cancelled
	}
	return engine.Failed
}

func (h *AgentHarness) engineOptions() engine.Options {
	engineOptions := engine.Options{ProviderRequestTimeoutPolicy: h.options.ProviderRequestTimeoutPolicy, ProviderRetryPolicy: h.options.ProviderRetryPolicy, StateCompatibilityKey: strings.TrimSpace(h.options.StateCompatibilityKey)}
	engineOptions.CompactionPrompt = h.options.CompactionPrompt
	policy := h.options.TurnPolicy
	limits := h.options.LoopLimits
	if policy.ContextPolicy.ContextWindowTokens > 0 ||
		policy.ContextPolicy.MaxOutputTokens > 0 ||
		policy.ContextPolicy.ReservedOutputTokens > 0 ||
		policy.ContextPolicy.ReservedSummaryTokens > 0 ||
		policy.ContextPolicy.RecentTailTokens > 0 ||
		policy.ContextPolicy.RecentUserTokens > 0 ||
		policy.ContextPolicy.MaxCompactionFailures > 0 ||
		policy.ContextPolicy.EstimatorSource != "" {
		engineOptions.ContextPolicy = policy.ContextPolicy
	}
	if policy.CacheRetention != "" {
		engineOptions.CacheRetention = policy.CacheRetention
	}
	if !policy.Reasoning.IsZero() {
		engineOptions.Reasoning = policy.Reasoning
	}
	if len(policy.HostedToolDefinitions) > 0 {
		engineOptions.HostedToolDefinitions = append([]provider.HostedToolDefinition(nil), policy.HostedToolDefinitions...)
	}
	if limits.MaxEmptyProviderRetries > 0 {
		engineOptions.MaxEmptyProviderRetries = limits.MaxEmptyProviderRetries
	}
	if limits.NoProgressLimit > 0 {
		engineOptions.NoProgressLimit = limits.NoProgressLimit
	}
	if limits.DuplicateToolLimit > 0 {
		engineOptions.DuplicateToolLimit = limits.DuplicateToolLimit
	}
	if limits.WallTime > 0 {
		engineOptions.WallTime = limits.WallTime
	}
	if limits.MaxInputTokens > 0 {
		engineOptions.MaxInputTokens = limits.MaxInputTokens
	}
	if limits.MaxTotalTokens > 0 {
		engineOptions.MaxTotalTokens = limits.MaxTotalTokens
	}
	if limits.MaxCostUSD > 0 {
		engineOptions.MaxCostUSD = limits.MaxCostUSD
	}
	if limits.MaxToolCalls > 0 {
		engineOptions.MaxToolCalls = limits.MaxToolCalls
	}
	if limits.MaxLengthContinuations > 0 {
		engineOptions.MaxLengthContinuations = limits.MaxLengthContinuations
	}
	if limits.MaxStopHookContinuations > 0 {
		engineOptions.MaxStopHookContinuations = limits.MaxStopHookContinuations
	}
	if h.options.ToolSurfaceProvider != nil {
		engineOptions.ToolSurfaceProvider = h.options.ToolSurfaceProvider
	}
	return engineOptions
}

func applyRunOptions(dst *engine.Options, opts RunOptions) {
	if dst == nil {
		return
	}
	if len(opts.ControlSpec.Definitions) > 0 || opts.ControlSpec.Project != nil {
		dst.ControlSpec = opts.ControlSpec
	}
	if !opts.Reasoning.IsZero() {
		dst.Reasoning = opts.Reasoning
	}
	if opts.MaxInputTokens > 0 {
		dst.MaxInputTokens = opts.MaxInputTokens
	}
	if opts.MaxTotalTokens > 0 {
		dst.MaxTotalTokens = opts.MaxTotalTokens
	}
	if opts.MaxCostUSD > 0 {
		dst.MaxCostUSD = opts.MaxCostUSD
	}
	if opts.MaxToolCalls > 0 {
		dst.MaxToolCalls = opts.MaxToolCalls
	}
	if opts.MaxLengthContinuations > 0 {
		dst.MaxLengthContinuations = opts.MaxLengthContinuations
	}
	if opts.MaxStopHookContinuations > 0 {
		dst.MaxStopHookContinuations = opts.MaxStopHookContinuations
	}
	if opts.ManualCompactions != nil {
		dst.ManualCompactions = opts.ManualCompactions
	}
	if opts.ToolSurfaceProvider != nil {
		dst.ToolSurfaceProvider = opts.ToolSurfaceProvider
	}
}

func turnResultFromEngine(turnID string, runID string, result engine.Result, diagnostics map[string]string) TurnResult {
	return TurnResult{
		ID:                 turnID,
		RunID:              runID,
		Status:             result.Status,
		Output:             result.Output,
		Err:                result.Err,
		Diagnostics:        diagnostics,
		Metrics:            result.Metrics,
		CompletionReason:   result.CompletionReason,
		ContinuationReason: result.ContinuationReason,
		FinishReason:       result.FinishReason,
		RawFinishReason:    result.RawFinishReason,
		FinishInferred:     result.FinishInferred,
		ControlSignal:      cloneEngineControlSignal(result.ControlSignal),
	}
}

func (t *Thread) turnResultFromEngine(turnID string, runID string, result engine.Result, diagnostics map[string]string) TurnResult {
	return turnResultFromEngine(turnID, runID, result, diagnostics)
}

func cloneEngineControlSignal(in *engine.ControlSignal) *engine.ControlSignal {
	if in == nil {
		return nil
	}
	out := *in
	out.Payload = cloneAnyMap(in.Payload)
	out.Labels = cloneStringMap(in.Labels)
	if in.Activity != nil {
		activity := *in.Activity
		out.Activity = &activity
	}
	return &out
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
		return append([]string(nil), v...)
	case map[string]string:
		return cloneStringMap(v)
	default:
		return value
	}
}

func turnFinalizationContext(ctx context.Context) (context.Context, context.CancelFunc) {
	// IMPORTANT: Turn finalization must outlive caller cancellation long enough to
	// persist the terminal marker; host/UI deadlines must not strand a durable
	// session in a permanently running state.
	return context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
}

func (h *AgentHarness) effectFinalizationContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, graceful := gracefulCancellation(ctx); graceful {
		return effectSettlementContext(ctx)
	}
	timeout := 5 * time.Second
	if h != nil && h.effectFinalizationTimeout > 0 {
		timeout = h.effectFinalizationTimeout
	}
	return context.WithTimeout(context.WithoutCancel(ctx), timeout)
}

func (t *Thread) appendApprovalEvent(ctx context.Context, turnID string, runID string, ev event.Event) error {
	entry, err := t.harness.options.Repo.Append(ctx, approvalEventEntry(t.id, turnID, runID, ev), sessiontree.AppendOptions{})
	if err != nil {
		return err
	}
	t.emitCommittedApprovalEvent(entry, runID, ev)
	return nil
}

func approvalEventEntry(threadID, turnID, runID string, ev event.Event) sessiontree.Entry {
	metadata := map[string]string{
		threadDetailKindKey:       subAgentApprovalEntryKind,
		threadDetailTypeKey:       string(ev.Type),
		subAgentApprovalStateKey:  approvalStateForEvent(ev.Type),
		subAgentApprovalToolIDKey: strings.TrimSpace(ev.ToolID),
		subAgentApprovalNameKey:   strings.TrimSpace(ev.ToolName),
		subAgentApprovalKindKey:   strings.TrimSpace(ev.ToolKind),
		subAgentApprovalArgsKey:   strings.TrimSpace(ev.ArgsHash),
	}
	if strings.TrimSpace(ev.Err) != "" {
		metadata[subAgentApprovalReasonKey] = strings.TrimSpace(ev.Err)
	}
	if values, ok := event.Sanitize(ev).Metadata.(map[string]any); ok {
		for key, value := range values {
			switch key {
			case "approval_id_hash", "effects", "read_only", "destructive", "open_world", "error_present":
				if text := safeApprovalMetadataValue(value); text != "" {
					metadata[key] = text
				}
			}
		}
	}
	return sessiontree.Entry{
		ThreadID: threadID,
		TurnID:   turnID,
		RunID:    runID,
		Type:     sessiontree.EntryCustom,
		Message:  session.Message{Activity: sessionActivityPresentation(event.NormalizeActivityPresentation(ev.Activity))},
		Metadata: metadata,
	}
}

func (t *Thread) emitCommittedApprovalEvent(entry sessiontree.Entry, runID string, ev event.Event) {
	t.harness.emitEntryCommitted(entry, runID)
	t.harness.emit(HarnessEvent{Type: EventEntryAppended, RunID: runID, ThreadID: t.id, TurnID: entry.TurnID, EntryID: entry.ID, ParentID: entry.ParentID, Message: string(ev.Type)})
}

func (t *Thread) appendToolDispatchEvent(ctx context.Context, turnID string, runID string, ev event.Event) error {
	metadata := map[string]string{
		threadDetailKindKey:   toolDispatchEntryKind,
		threadDetailTypeKey:   string(event.ToolDispatchStarted),
		toolDispatchToolIDKey: strings.TrimSpace(ev.ToolID),
		toolDispatchNameKey:   strings.TrimSpace(ev.ToolName),
		toolDispatchKindKey:   strings.TrimSpace(ev.ToolKind),
		toolDispatchArgsKey:   strings.TrimSpace(ev.ArgsHash),
	}
	if values, ok := event.Sanitize(ev).Metadata.(map[string]any); ok {
		for key, value := range values {
			switch key {
			case "batch_index", "batch_size", "error_present":
				if text := safeApprovalMetadataValue(value); text != "" {
					metadata[key] = text
				}
			}
		}
	}
	entry, err := t.harness.options.Repo.Append(ctx, sessiontree.Entry{
		ThreadID: t.id,
		TurnID:   turnID,
		RunID:    runID,
		Type:     sessiontree.EntryCustom,
		Message: session.Message{
			ToolCallID: strings.TrimSpace(ev.ToolID),
			ToolName:   strings.TrimSpace(ev.ToolName),
			Activity:   sessionActivityPresentation(event.NormalizeActivityPresentation(ev.Activity)),
		},
		Metadata: metadata,
	}, sessiontree.AppendOptions{})
	if err != nil {
		return err
	}
	t.harness.emitEntryCommitted(entry, runID)
	t.harness.emit(HarnessEvent{Type: EventEntryAppended, RunID: runID, ThreadID: t.id, TurnID: turnID, EntryID: entry.ID, ParentID: entry.ParentID, Message: string(event.ToolDispatchStarted)})
	return nil
}

func (t *Thread) appendToolActivityEvent(ctx context.Context, turnID string, runID string, ev event.Event) error {
	metadata := map[string]string{
		threadDetailKindKey:   toolActivityEntryKind,
		threadDetailTypeKey:   string(event.ToolActivityUpdated),
		toolActivityToolIDKey: strings.TrimSpace(ev.ToolID),
		toolActivityNameKey:   strings.TrimSpace(ev.ToolName),
		toolActivityKindKey:   strings.TrimSpace(ev.ToolKind),
		toolActivityArgsKey:   strings.TrimSpace(ev.ArgsHash),
	}
	if values, ok := event.Sanitize(ev).Metadata.(map[string]any); ok {
		for key, value := range values {
			if text := safeApprovalMetadataValue(value); text != "" {
				metadata[key] = text
			}
		}
	}
	entry, err := t.harness.options.Repo.Append(ctx, sessiontree.Entry{
		ThreadID: t.id,
		TurnID:   turnID,
		RunID:    runID,
		Type:     sessiontree.EntryCustom,
		Message: session.Message{
			ToolCallID: strings.TrimSpace(ev.ToolID),
			ToolName:   strings.TrimSpace(ev.ToolName),
			Activity:   sessionActivityPresentation(event.NormalizeActivityPresentation(ev.Activity)),
		},
		Metadata: metadata,
	}, sessiontree.AppendOptions{})
	if err != nil {
		return err
	}
	t.harness.emitEntryCommitted(entry, runID)
	t.harness.emit(HarnessEvent{Type: EventEntryAppended, RunID: runID, ThreadID: t.id, TurnID: turnID, EntryID: entry.ID, ParentID: entry.ParentID, Message: string(event.ToolActivityUpdated)})
	return nil
}

func (t *Thread) appendContextPolicyEvent(ctx context.Context, turnID string, runID string, providerName string, modelName string, policy contextpolicy.Policy) error {
	pending, err := sessiontree.NewThreadContextPolicyEntry(t.id, turnID, runID, providerName, modelName, policy)
	if err != nil {
		return err
	}
	entry, err := t.harness.options.Repo.Append(ctx, pending, sessiontree.AppendOptions{})
	if err != nil {
		return err
	}
	t.harness.emitEntryCommitted(entry, runID)
	t.harness.emit(HarnessEvent{Type: EventEntryAppended, RunID: runID, ThreadID: t.id, TurnID: turnID, EntryID: entry.ID, ParentID: entry.ParentID, Message: sessiontree.ThreadContextPolicyEntryKind})
	return nil
}

func (t *Thread) appendContextStatusEvent(ctx context.Context, turnID string, runID string, ev event.Event) (observation.ContextStatus, bool, error) {
	status, ok := subAgentContextStatusFromEvent(ev)
	if !ok {
		return observation.ContextStatus{}, false, nil
	}
	if status.ThreadID.String() != strings.TrimSpace(t.id) || status.TurnID.String() != strings.TrimSpace(turnID) || status.RunID.String() != strings.TrimSpace(runID) {
		return observation.ContextStatus{}, false, errors.New("context status event identity does not match its canonical run")
	}
	pending, err := sessiontree.NewThreadContextStatusEntry(status)
	if err != nil {
		return observation.ContextStatus{}, false, err
	}
	entry, err := t.harness.options.Repo.Append(ctx, pending, sessiontree.AppendOptions{Now: status.ObservedAt})
	if err != nil {
		return observation.ContextStatus{}, false, err
	}
	t.harness.emitEntryCommitted(entry, runID)
	t.harness.emit(HarnessEvent{Type: EventEntryAppended, RunID: runID, ThreadID: t.id, TurnID: turnID, EntryID: entry.ID, ParentID: entry.ParentID, Message: sessiontree.ThreadContextStatusEntryKind})
	return status, true, nil
}

func (t *Thread) appendContextCompactionEvent(ctx context.Context, turnID string, runID string, ev event.Event) error {
	compact, ok, err := subAgentContextCompactionFromEvent(ev)
	if err != nil {
		return err
	}
	if !ok {
		return nil
	}
	if compact.ThreadID != strings.TrimSpace(t.id) || compact.TurnID != strings.TrimSpace(turnID) || compact.RunID != strings.TrimSpace(runID) {
		return errors.New("context compaction event identity does not match its canonical run")
	}
	pending, err := sessiontree.NewThreadContextCompactionEntry(compact)
	if err != nil {
		return err
	}
	if compact.Phase == string(observation.CompactionPhaseComplete) {
		return nil
	}
	entry, err := t.harness.options.Repo.Append(ctx, pending, sessiontree.AppendOptions{Now: compact.ObservedAt})
	if err != nil {
		return err
	}
	t.harness.emitEntryCommitted(entry, runID)
	t.harness.emit(HarnessEvent{Type: EventEntryAppended, RunID: runID, ThreadID: t.id, TurnID: turnID, EntryID: entry.ID, ParentID: entry.ParentID, Message: sessiontree.ThreadContextCompactionEntryKind})
	return nil
}

func subAgentContextStatusFromEvent(ev event.Event) (observation.ContextStatus, bool) {
	switch ev.Type {
	case event.ProviderRequest:
		meta, ok := ev.Metadata.(map[string]any)
		if !ok {
			return observation.ContextStatus{}, false
		}
		estimate, ok := meta["request_estimate"].(contextpolicy.RequestEstimate)
		if !ok {
			return observation.ContextStatus{}, false
		}
		pressure, ok := meta["context_pressure"].(contextpolicy.ContextPressure)
		if !ok {
			return observation.ContextStatus{}, false
		}
		return observation.ContextStatusFromRequest(observation.RequestObservation{
			PayloadFingerprint: stringFromEventMetadata(meta["payload_hash"]), AttemptID: stringFromEventMetadata(meta["attempt_id"]), AttemptEpoch: intFromEventMetadata(meta["attempt_epoch"]),
			RunID:             identity.RunID(ev.RunID),
			ThreadID:          identity.ThreadID(ev.ThreadID),
			TurnID:            identity.TurnID(ev.TurnID),
			Step:              ev.Step,
			RequestID:         stringFromEventMetadata(meta["request_id"]),
			LogicalRequestID:  identity.LogicalRequestID(stringFromEventMetadata(meta["logical_request_id"])),
			Attempt:           intFromEventMetadata(meta["attempt"]),
			Provider:          ev.Provider,
			Model:             ev.Model,
			ObservedAt:        nonZeroTime(ev.Timestamp, time.Now()),
			RequestEstimate:   configbridge.RequestEstimate(estimate),
			ProjectedPressure: configbridge.PublicContextPressure(pressure),
		}), true
	case event.ProviderUsage:
		status, ok := engine.ProviderUsageContextStatusFromMetadata(ev.Metadata)
		if !ok {
			return observation.ContextStatus{}, false
		}
		out, ok := observation.ContextStatusFromProviderUsage(observation.ProviderUsageObservation{
			RunID:              identity.RunID(ev.RunID),
			ThreadID:           identity.ThreadID(ev.ThreadID),
			TurnID:             identity.TurnID(ev.TurnID),
			Step:               ev.Step,
			PayloadFingerprint: status.PayloadFingerprint, AttemptID: status.AttemptID, AttemptEpoch: status.AttemptEpoch,
			RequestID:        status.RequestID,
			LogicalRequestID: identity.LogicalRequestID(status.LogicalRequestID),
			Attempt:          status.Attempt,
			Provider:         ev.Provider,
			Model:            ev.Model,
			ObservedAt:       nonZeroTime(ev.Timestamp, time.Now()),
			Usage:            subAgentObservationProviderUsage(status.Usage),
			RequestEstimate:  configbridge.RequestEstimate(status.RequestEstimate),
			ContextPressure:  configbridge.PublicContextPressure(status.ContextPressure),
		})
		return out, ok
	default:
		return observation.ContextStatus{}, false
	}
}

func subAgentContextCompactionFromEvent(ev event.Event) (ThreadContextCompaction, bool, error) {
	if ev.Type != event.ContextCompact {
		return ThreadContextCompaction{}, false, nil
	}
	meta, ok := ev.Metadata.(map[string]any)
	if !ok {
		return ThreadContextCompaction{}, false, errors.New("context compaction event metadata is invalid")
	}
	phase := stringFromEventMetadata(meta["phase"])
	statusByPhase := map[string]string{
		string(observation.CompactionPhaseStart):     string(observation.CompactionStatusRunning),
		string(observation.CompactionPhaseComplete):  string(observation.CompactionStatusCompacted),
		string(observation.CompactionPhaseFailed):    string(observation.CompactionStatusFailed),
		string(observation.CompactionPhaseCancelled): string(observation.CompactionStatusCancelled),
		string(observation.CompactionPhaseNoop):      string(observation.CompactionStatusNoop),
	}
	status, ok := statusByPhase[phase]
	if !ok {
		return ThreadContextCompaction{}, false, fmt.Errorf("unsupported context compaction phase %q", phase)
	}
	operationID := stringFromEventMetadata(meta["operation_id"])
	if strings.TrimSpace(operationID) == "" {
		return ThreadContextCompaction{}, false, errors.New("context compaction operation id is required")
	}
	if raw := meta["decision"]; raw != nil {
		decision, ok := raw.(*observation.CompactionDecision)
		if !ok {
			return ThreadContextCompaction{}, false, errors.New("invalid typed compaction decision")
		}
		if err := decision.Validate(); err != nil {
			return ThreadContextCompaction{}, false, err
		}
	}
	return ThreadContextCompaction{
		RunID:               ev.RunID,
		ThreadID:            ev.ThreadID,
		TurnID:              ev.TurnID,
		Step:                ev.Step,
		OperationID:         operationID,
		RequestID:           stringFromEventMetadata(meta["request_id"]),
		Phase:               phase,
		Status:              status,
		Trigger:             stringFromEventMetadata(meta["trigger"]),
		Reason:              stringFromEventMetadata(meta["reason"]),
		Source:              stringFromEventMetadata(meta["source"]),
		TokensBefore:        int64FromEventMetadata(meta["tokens_before"]),
		TokensAfterEstimate: int64FromEventMetadata(meta["tokens_after_estimate"]),
		Decision:            compactionDecisionFromMetadata(meta),
		Error:               strings.TrimSpace(ev.Err),
		ObservedAt:          nonZeroTime(ev.Timestamp, time.Now()),
	}, true, nil
}

func compactionDecisionFromMetadata(meta map[string]any) *observation.CompactionDecision {
	d, _ := meta["decision"].(*observation.CompactionDecision)
	return d.Clone()
}

func subAgentObservationProviderUsage(in provider.Usage) observation.ProviderUsage {
	in = in.Normalized()
	return observation.ProviderUsage{
		InputTokens:         in.InputTokens,
		OutputTokens:        in.OutputTokens,
		InputTokensReported: in.InputTokensReported, InputTokenScope: in.InputTokenScope,
		OutputIncludesReasoning: in.OutputIncludesReasoning,
		TotalTokensReported:     in.TotalTokensReported,
		ReasoningTokens:         in.ReasoningTokens,
		CacheReadTokens:         in.CacheReadTokens,
		CacheWriteTokens:        in.CacheWriteTokens,
		TotalTokens:             in.TotalTokens,
		WindowInputTokens:       in.WindowInputTokens,
		CostUSD:                 in.CostUSD,
		Source:                  string(in.Source),
		Available:               in.Available,
	}
}

func stringFromEventMetadata(value any) string {
	if value == nil {
		return ""
	}
	return strings.TrimSpace(fmt.Sprint(value))
}

func intFromEventMetadata(value any) int {
	return int(int64FromEventMetadata(value))
}

func int64FromEventMetadata(value any) int64 {
	switch v := value.(type) {
	case int:
		return int64(v)
	case int64:
		return v
	case int32:
		return int64(v)
	case float64:
		return int64(v)
	case float32:
		return int64(v)
	default:
		return 0
	}
}

func approvalStateForEvent(typ event.Type) string {
	switch typ {
	case event.ToolApprovalRequested:
		return "requested"
	case event.ToolApprovalApproved:
		return "approved"
	case event.ToolApprovalRejected:
		return "rejected"
	case event.ToolApprovalTimedOut:
		return "timed_out"
	case event.ToolApprovalCanceled:
		return "canceled"
	default:
		return string(typ)
	}
}

func safeApprovalMetadataValue(value any) string {
	switch v := value.(type) {
	case string:
		return strings.TrimSpace(v)
	case bool:
		return strconv.FormatBool(v)
	case int:
		return strconv.Itoa(v)
	case int64:
		return strconv.FormatInt(v, 10)
	case float64:
		if v == float64(int64(v)) {
			return strconv.FormatInt(int64(v), 10)
		}
		return fmt.Sprintf("%g", v)
	case []any:
		parts := make([]string, 0, len(v))
		for _, item := range v {
			if text := safeApprovalMetadataValue(item); text != "" {
				parts = append(parts, text)
			}
		}
		return strings.Join(parts, ",")
	case []string:
		return strings.Join(v, ",")
	default:
		return strings.TrimSpace(fmt.Sprintf("%v", v))
	}
}

func markerForStatus(status engine.Status) sessiontree.TurnMarkerStatus {
	return sessionlifecycle.MarkerForEngineStatus(status)
}

func markerMetadata(runID string, result engine.Result) map[string]string {
	metadata := map[string]string{"run_id": runID}
	if result.CompletionReason != "" {
		metadata["completion_reason"] = string(result.CompletionReason)
	}
	if result.ContinuationReason != "" {
		metadata["continuation_reason"] = string(result.ContinuationReason)
	}
	if result.FinishReason != "" {
		metadata["finish_reason"] = string(result.FinishReason)
		metadata["finish_inferred"] = strconv.FormatBool(result.FinishInferred)
	}
	if result.RawFinishReason != "" {
		metadata["raw_finish_reason"] = result.RawFinishReason
	}
	return metadata
}

type durableCompactionManager struct {
	*turnProjection
	finishTurn bool
}

func (m *durableCompactionManager) Compact(ctx context.Context, req engine.CompactionRequest) (compaction.Result, []session.Message, error) {
	if m == nil || m.turnProjection == nil || m.thread == nil {
		return compaction.Result{}, nil, errors.New("durable compaction manager requires thread")
	}
	meta, err := m.thread.harness.options.Repo.Thread(ctx, m.thread.id)
	if err != nil {
		return compaction.Result{}, nil, engine.WithFailureOrigin(err, engine.FailureOriginStorage)
	}
	path, err := m.thread.harness.options.Repo.Path(ctx, m.thread.id, meta.LeafID)
	if err != nil {
		return compaction.Result{}, nil, engine.WithFailureOrigin(err, engine.FailureOriginStorage)
	}
	canonical, err := sessiontree.BuildCompactionContext(path)
	if err != nil {
		return compaction.Result{}, nil, err
	}
	if !reflect.DeepEqual(canonical.History, req.History) {
		return compaction.Result{}, nil, errors.New("active context differs from canonical provider projection")
	}
	previous := canonical.Previous
	if strings.TrimSpace(previous.CompactionID) != strings.TrimSpace(req.PreviousCompactionID) ||
		previous.CompactionGeneration != req.PreviousGeneration ||
		strings.TrimSpace(previous.CompactionWindowID) != strings.TrimSpace(req.PreviousWindowID) ||
		strings.TrimSpace(previous.Summary) != strings.TrimSpace(req.PreviousSummary) {
		return compaction.Result{}, nil, errors.New("journal compaction identity does not match active context")
	}
	generator := m.thread.harness.options.CompactionGenerator
	if generator == nil {
		var base provider.Request
		if req.SummaryBase != nil {
			base, err = req.SummaryBase()
			if err != nil {
				return compaction.Result{}, nil, err
			}
		}
		generator = enginecompaction.ProviderSummaryGenerator{
			InputLimit:  req.SummaryInputLimit,
			RouteWindow: req.SummaryWindow,
			Base:        base, Progress: req.SummaryProgress,
			TimeoutPolicy: m.thread.harness.options.ProviderRequestTimeoutPolicy,
			RetryPolicy:   m.thread.harness.options.ProviderRetryPolicy,
			Provider:      req.Provider,
			ProviderName:  req.ProviderName,
			Model:         req.Model,
			Reasoning:     m.thread.harness.options.Reasoning,
			Policy:        req.Policy,
			PromptOptions: m.thread.harness.options.CompactionPrompt,
		}
	}
	compactionID := m.thread.harness.nextID("compaction")
	prep, err := compaction.Prepare(ctx, compaction.Request{

		CompactionID:              compactionID,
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
		Now:                       m.thread.harness.now(),
	}, generator)
	if err != nil {
		origin := engine.FailureOriginProvider
		if errors.Is(err, compaction.ErrNoCutPoint) || errors.Is(err, compaction.ErrInvalidReference) {
			origin = engine.FailureOriginContract
		}
		return compaction.Result{}, nil, engine.WithFailureOrigin(err, origin)
	}
	return prep.Result, prep.ActiveMessages, nil
}

func (m *durableCompactionManager) CommitCompaction(ctx context.Context, req engine.CompactionCommitRequest) (compaction.Result, []session.Message, error) {
	if m == nil || m.turnProjection == nil || m.thread == nil {
		return compaction.Result{}, nil, errors.New("durable compaction manager requires thread")
	}
	result := req.Result
	result.Phase = req.Phase
	pending, err := sessiontree.CompactionEntry(m.thread.id, m.turnID, result)
	if err != nil {
		return compaction.Result{}, nil, err
	}
	pending.RunID = req.RunID
	complete, _, err := subAgentContextCompactionFromEvent(req.Completion)
	if err != nil {
		return compaction.Result{}, nil, err
	}
	complete.ObservedAt = m.thread.harness.now()
	lifecycle, err := sessiontree.NewThreadContextCompactionEntry(complete)
	if err != nil {
		return compaction.Result{}, nil, err
	}
	status := observation.ContextStatusFromRequest(observation.RequestObservation{
		ThreadID: identity.ThreadID(m.thread.id), TurnID: identity.TurnID(m.turnID), RunID: identity.RunID(req.RunID), Step: req.Step,
		RequestID: req.OperationID, Provider: req.ProviderName, Model: req.Model, ObservedAt: complete.ObservedAt,
		RequestEstimate: configbridge.RequestEstimate(req.RequestEstimate), ProjectedPressure: configbridge.PublicContextPressure(req.ContextPressure),
	})
	estimate, err := sessiontree.NewThreadContextStatusEntry(status)
	if err != nil {
		return compaction.Result{}, nil, err
	}
	install := sessiontree.ContextCompactionCommit{Summary: pending, Lifecycle: lifecycle, Estimate: estimate, History: req.History, ActiveMessages: req.ActiveMessages}
	if m.finishTurn {
		install.Finish = &sessiontree.FinishTurnRequest{
			ThreadID: m.thread.id, TurnID: m.turnID, RunID: req.RunID, TerminalEntryID: terminalTurnEntryID(m.thread.id, m.turnID, req.RunID),
			Status: sessiontree.TurnCompleted, Metadata: map[string]string{"run_id": req.RunID},
			OutcomeFingerprint: sessiontree.StableHash(req.OperationID + "\x00" + result.CompactionID), ClearProviderState: true, Now: complete.ObservedAt,
		}
	}
	repo, ok := m.thread.harness.options.Repo.(sessiontree.ContextCompactionRepo)
	if !ok {
		return compaction.Result{}, nil, errors.New("repo does not support atomic context compaction")
	}
	committed, err := repo.CommitContextCompaction(ctx, install)
	if err != nil {
		return compaction.Result{}, nil, err
	}
	entry := committed.Summary
	m.mu.Lock()
	m.contextUsage.ApplyCompaction(complete)
	m.contextUsage.ApplyStatus(status)
	m.mu.Unlock()
	for _, fact := range committed.Facts {
		m.thread.harness.emitEntryCommitted(fact, req.RunID)
	}
	result.CompactionID = entry.CompactionID
	result.CompactionGeneration = entry.CompactionGeneration
	result.CompactionWindowID = entry.CompactionWindowID
	active := committed.Messages
	m.thread.harness.emit(HarnessEvent{Type: EventEntryAppended, RunID: req.RunID, ThreadID: m.thread.id, TurnID: m.turnID, EntryID: entry.ID, ParentID: entry.ParentID, Message: "compaction"})
	return result, active, nil
}

type HarnessRecorder struct {
	mu     sync.Mutex
	Events []HarnessEvent
}

func (r *HarnessRecorder) EmitHarness(ev HarnessEvent) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.Events = append(r.Events, ev)
}

func (r *HarnessRecorder) Snapshot() []HarnessEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.Events)
}

// ProviderOutputCommitted is a memory-only handoff of one atomic response commit.
// Entry observation events remain independent diagnostics.
type ProviderOutputCommitted struct {
	ThreadID, TurnID, RunID string
	Entries                 []sessiontree.Entry
}

type ProviderOutputSink interface {
	CommitProviderOutput(context.Context, ProviderOutputCommitted) error
}

type turnProjection struct {
	requireActiveGoal     bool
	goalWorkStarted       bool
	goalReviewID          string
	thread                *Thread
	stateCompatibilityKey string
	ctx                   context.Context
	turnID                string
	runID                 string
	downstream            event.Sink
	emitMu                sync.Mutex
	mu                    sync.Mutex
	lastCompaction        event.Event
	activeAttempt         providerAttemptIdentity
	retiredAttempt        bool
	threadUsageTotals     ThreadTokenUsageTotals
	contextUsage          contextUsageProjection
	finalCandidate        []string
	acceptedFinal         bool
	projectedAssistantIDs map[string]bool
	err                   error
}

type providerAttemptIdentity struct {
	logicalRequestID string
	attemptID        string
	attemptEpoch     int
}

type turnProjectionContractError struct {
	err error
}

func (failure *turnProjectionContractError) Error() string {
	return failure.err.Error()
}

func (failure *turnProjectionContractError) Unwrap() error {
	return failure.err
}

func newTurnProjectionContractError(message string) error {
	return &turnProjectionContractError{err: errors.New(message)}
}

func newTurnProjectionContractErrorf(format string, args ...any) error {
	return &turnProjectionContractError{err: fmt.Errorf(format, args...)}
}

func turnProjectionFailureOrigin(err error) engine.FailureOrigin {
	var contractFailure *turnProjectionContractError
	if errors.As(err, &contractFailure) || errors.Is(err, sessiontree.ErrFinalResponseOwnership) {
		return engine.FailureOriginContract
	}
	return engine.FailureOriginStorage
}

func (identity providerAttemptIdentity) empty() bool {
	return identity.logicalRequestID == "" && identity.attemptID == "" && identity.attemptEpoch == 0
}

func (identity providerAttemptIdentity) valid() bool {
	return identity.logicalRequestID != "" && identity.attemptID != "" && identity.attemptEpoch > 0
}

func (p *turnProjection) Emit(ev event.Event) {
	if p == nil {
		return
	}
	p.emitMu.Lock()
	defer p.emitMu.Unlock()
	p.mu.Lock()
	if p.err != nil {
		p.mu.Unlock()
		return
	}
	accepted, err := p.acceptProviderAttemptLocked(ev)
	if err != nil {
		p.err = err
		p.mu.Unlock()
		return
	}
	if !accepted {
		p.mu.Unlock()
		return
	}
	p.mu.Unlock()
	if ev.Type == event.ProviderUsage || ev.Type == event.ProviderRequest {
		status, committed, appendErr := p.thread.appendContextStatusEvent(p.ctx, p.turnID, p.runID, ev)
		if appendErr != nil {
			p.mu.Lock()
			p.err = appendErr
			p.mu.Unlock()
			return
		}
		if committed {
			p.mu.Lock()
			p.contextUsage.ApplyStatus(status)
			ev.ContextUsage = event.CloneThreadContextUsage(p.contextUsage.Usage)
			if status.Phase == observation.ContextPhaseProviderUsage {
				p.threadUsageTotals.Add(status.Usage)
				totals := p.threadUsageTotals
				ev.ThreadUsageTotals = &event.ThreadUsageTotals{InputTokens: totals.InputTokens, OutputTokens: totals.OutputTokens, CacheReadTokens: totals.CacheReadTokens, CacheWriteTokens: totals.CacheWriteTokens}
			}
			p.mu.Unlock()
		}
	}
	if ev.Type == event.ContextCompact {
		if err := p.thread.appendContextCompactionEvent(p.ctx, p.turnID, p.runID, ev); err != nil {
			p.mu.Lock()
			p.err = err
			p.mu.Unlock()
			return
		}
		_, ok, err := subAgentContextCompactionFromEvent(ev)
		if err != nil {
			p.mu.Lock()
			p.err = err
			p.mu.Unlock()
			return
		}
		if ok {
			p.mu.Lock()
			ev.ContextUsage = event.CloneThreadContextUsage(p.contextUsage.Usage)
			p.lastCompaction = ev
			p.mu.Unlock()
		}
	}
	if ev.Type == event.StepStart {
		p.mu.Lock()
		ev.ContextUsage = event.CloneThreadContextUsage(p.contextUsage.Usage)
		p.mu.Unlock()
	}

	if p.downstream != nil {
		sanitized := event.SanitizeWithPolicy(ev, p.thread.harness.options.SinkPolicy)
		if sink, ok := p.downstream.(event.OutputBodySink); ok && ev.OutputBody != nil {
			reader, err := ev.OutputBody.Present(ev.Message, sanitized.Message)
			sink.EmitWithOutputBody(sanitized, reader, err)
		} else {
			p.downstream.Emit(sanitized)
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.err != nil {
		return
	}
	switch ev.Type {
	case event.ToolCall:
		if _, err := canonicalToolCallMessage(ev); err != nil {
			p.err = err
			return
		}
		p.finalCandidate = nil
	case event.ToolResult:
		p.finalCandidate = nil
	case event.ToolDispatchStarted:
		p.err = p.thread.appendToolDispatchEvent(p.ctx, p.turnID, p.runID, ev)
	case event.ToolActivityUpdated:
		p.err = p.thread.appendToolActivityEvent(p.ctx, p.turnID, p.runID, ev)
	case event.ToolApprovalRequested, event.ToolApprovalApproved, event.ToolApprovalRejected, event.ToolApprovalTimedOut, event.ToolApprovalCanceled:
		p.err = p.thread.appendApprovalEvent(p.ctx, p.turnID, p.runID, ev)
	case event.ContextContinue:
		p.finalCandidate = nil
		metadata := map[string]string{"reason": "context_continue", "continuation_reason": ev.ContinuationReason, "run_id": p.runID}
		if ev.Result != "" {
			metadata["hook_reason"] = ev.Result
		}
		entry, err := sessiontree.AppendTurnMarker(p.ctx, p.thread.harness.options.Repo, p.thread.id, p.turnID, p.runID, sessiontree.TurnSavePoint, metadata)
		p.err = err
		if err == nil {
			p.thread.harness.emitEntryCommitted(entry, p.runID)
		}
	case event.StepEnd:
		if ev.CompletionReason == string(engine.CompletionReasonNaturalStop) {
			p.acceptedFinal = true
		} else if ev.ContinuationReason != string(engine.ContinueProviderTruncated) && ev.ContinuationReason != string(engine.ContinueRetryEmpty) {
			p.finalCandidate = nil
		}
	}
}

func (p *turnProjection) acceptProviderAttemptLocked(ev event.Event) (bool, error) {
	tracked := ev.Type == event.ProviderTransport || ev.Type == event.ProviderRetry || ev.Type == event.HostedToolCall || ev.Type == event.HostedToolResult || ev.Type == event.ProviderRequest || ev.Type == event.ProviderUsage || ev.Type == event.ProviderDelta ||
		ev.Type == event.ProviderReasoning || ev.Type == event.ProviderSources || ev.Type == event.ProviderToolCallStart ||
		ev.Type == event.ProviderToolCallDelta || ev.Type == event.ProviderToolCallEnd
	if !tracked {
		return true, nil
	}
	identity, present := providerAttemptFromMetadata(ev.Metadata)
	if ev.Type == event.ProviderRequest {
		if !present || !identity.valid() {
			return false, newTurnProjectionContractError("provider request requires complete attempt identity")
		}
		if p.activeAttempt.empty() {
			p.activeAttempt = identity
			p.retiredAttempt = false
			return true, nil
		}
		if identity.logicalRequestID != p.activeAttempt.logicalRequestID {
			return false, newTurnProjectionContractError("provider attempt identity conflict: logical request changed")
		}
		switch {
		case identity.attemptEpoch < p.activeAttempt.attemptEpoch:
			return false, nil
		case identity.attemptEpoch == p.activeAttempt.attemptEpoch && identity.attemptID != p.activeAttempt.attemptID:
			return false, newTurnProjectionContractError("provider attempt identity conflict: epoch reused by another attempt")
		case identity.attemptEpoch > p.activeAttempt.attemptEpoch:
			p.activeAttempt = identity
			p.retiredAttempt = false
		}
		return true, nil
	}
	if !present {
		return true, nil
	}
	if !identity.valid() {
		return false, newTurnProjectionContractError("provider event requires complete attempt identity")
	}
	if p.activeAttempt.empty() {
		return false, newTurnProjectionContractError("provider event arrived before attempt activation")
	}
	if identity.logicalRequestID != p.activeAttempt.logicalRequestID {
		return false, newTurnProjectionContractError("provider attempt identity conflict: logical request changed")
	}
	if identity.attemptEpoch < p.activeAttempt.attemptEpoch {
		return false, nil
	}
	if identity.attemptEpoch == p.activeAttempt.attemptEpoch && identity.attemptID != p.activeAttempt.attemptID {
		return false, newTurnProjectionContractError("provider attempt identity conflict: epoch reused by another attempt")
	}
	if identity.attemptEpoch > p.activeAttempt.attemptEpoch {
		return false, newTurnProjectionContractError("provider event arrived for inactive future attempt")
	}

	if p.retiredAttempt {
		return false, nil
	}
	if ev.Type == event.ProviderRetry && ev.Retry != nil {
		p.retiredAttempt = true
	}
	return true, nil
}

func providerAttemptFromMetadata(metadata any) (providerAttemptIdentity, bool) {
	values, ok := metadata.(map[string]any)
	if !ok {
		return providerAttemptIdentity{}, false
	}
	logical, logicalOK := values["logical_request_id"]
	attemptID, attemptOK := values["attempt_id"]
	epoch, epochOK := values["attempt_epoch"]
	if !logicalOK && !attemptOK && !epochOK {
		return providerAttemptIdentity{}, false
	}
	logicalString, _ := logical.(string)
	attemptString, _ := attemptID.(string)
	return providerAttemptIdentity{
		logicalRequestID: strings.TrimSpace(logicalString),
		attemptID:        strings.TrimSpace(attemptString),
		attemptEpoch:     intFromEventMetadata(epoch),
	}, true
}

func (p *turnProjection) failCompactionFinalization(cause error) error {
	p.mu.Lock()
	last := p.lastCompaction
	p.mu.Unlock()
	if last.Type != event.ContextCompact {
		return errors.New("compaction finalization failed without a compaction lifecycle event")
	}
	metadata, ok := last.Metadata.(map[string]any)
	if !ok {
		return errors.New("compaction finalization event metadata is invalid")
	}
	metadata = cloneAnyMap(metadata)
	metadata["phase"] = string(observation.CompactionPhaseFailed)
	last.Metadata = metadata
	last.Err = cause.Error()
	last.Result = ""
	last.Timestamp = p.thread.harness.now()
	p.Emit(last)
	return p.Flush()
}

func canonicalToolCallMessage(ev event.Event) (session.Message, error) {
	msg := ev.ToolCallMessage
	if msg == nil || msg.Role != session.Assistant || msg.Content != "tool_call" || (msg.Kind != session.MessageKindNormal && msg.Kind != session.MessageKindToolValidationError) ||
		msg.ToolCallID == "" || msg.ToolCallID != ev.ToolID || msg.ToolName == "" || msg.ToolName != ev.ToolName || msg.ToolArgs != ev.Args {
		return session.Message{}, newTurnProjectionContractError("tool call event requires a matching canonical call message")
	}
	return session.CloneMessage(*msg), nil
}

func (p *turnProjection) Flush() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.err
}

func (p *turnProjection) FlushForTurnStatus(status engine.Status, cause error) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.err != nil {
		return p.err
	}
	if status != engine.Cancelled && status != engine.Failed {
		return nil
	}
	return p.thread.harness.closeInterruptedTurnToolCalls(p.ctx, p.thread.id, p.turnID)
}

func (p *turnProjection) responseEntries(output engine.ResponseOutput) ([]sessiontree.Entry, error) {
	entries := make([]sessiontree.Entry, 0, len(output.Items))
	for _, item := range output.Items {
		if item.Hosted == nil {
			entry := sessiontree.RunMessageEntry(p.thread.id, p.turnID, p.runID, item.Message, time.Time{})
			if !item.StartedAt.IsZero() || !item.EndedAt.IsZero() {
				entry.Metadata = map[string]string{
					sessiontree.OutputStartedAtMetadataKey: item.StartedAt.Format(time.RFC3339Nano),
					sessiontree.OutputEndedAtMetadataKey:   item.EndedAt.Format(time.RFC3339Nano),
				}
				if _, _, err := sessiontree.OutputTiming(entry); err != nil {
					return nil, err
				}
			}
			entries = append(entries, entry)
			continue
		}
		ev := event.Sanitize(*item.Hosted)
		metadata, _ := ev.Metadata.(map[string]any)
		entry, err := sessiontree.NewHostedToolEntry(observation.Event{Type: ev.Type, ThreadID: identity.ThreadID(p.thread.id), TurnID: identity.TurnID(p.turnID), RunID: identity.RunID(p.runID), ToolID: ev.ToolID, ToolName: ev.ToolName, ObservedAt: ev.Timestamp, Activity: ev.Activity, Metadata: metadata})
		if err != nil {
			return nil, err
		}
		entries = append(entries, entry)
	}
	return entries, nil
}

func (p *turnProjection) commitPartialOutput(output engine.ResponseOutput) error {
	if len(output.Items) == 0 {
		return nil
	}
	entries, err := p.responseEntries(output)
	if err != nil {
		return err
	}
	repo, ok := p.thread.harness.options.Repo.(sessiontree.ProviderContextRepo)
	if !ok {
		return errors.New("session tree repo does not support provider context commit")
	}
	saved, err := repo.CommitProviderContext(p.ctx, sessiontree.ProviderContextCommit{ThreadID: p.thread.id, TurnID: p.turnID, RunID: p.runID, Entries: entries, Partial: true, Now: p.thread.harness.now()})
	if err != nil {
		return err
	}
	return p.notifyCommittedOutput(p.ctx, saved)
}

func (p *turnProjection) publishOutputCommit(ctx context.Context, entries []sessiontree.Entry) error {
	if len(entries) == 0 {
		return nil
	}
	if sink, ok := p.downstream.(ProviderOutputSink); ok {
		return sink.CommitProviderOutput(ctx, ProviderOutputCommitted{ThreadID: p.thread.id, TurnID: p.turnID, RunID: p.runID, Entries: entries})
	}
	return nil
}

// Observation failure cannot make a committed output eligible for persistence again.
func (p *turnProjection) notifyCommittedOutput(ctx context.Context, entries []sessiontree.Entry) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("committed output notification panicked: %v", recovered)
		}
	}()
	p.recordAssistantEntries(entries)
	return p.publishOutputCommit(ctx, entries)
}

func (p *turnProjection) recordAssistantEntries(entries []sessiontree.Entry) {
	for _, entry := range entries {
		p.thread.harness.emitEntryCommitted(entry, p.runID)
		if entry.Type != sessiontree.EntryAssistantMessage {
			p.finalCandidate = nil
			continue
		}
		p.thread.harness.emit(HarnessEvent{Type: EventEntryAppended, RunID: p.runID, ThreadID: p.thread.id, TurnID: p.turnID, EntryID: entry.ID, ParentID: entry.ParentID})
		if p.projectedAssistantIDs == nil {
			p.projectedAssistantIDs = map[string]bool{}
		}
		p.projectedAssistantIDs[entry.ID] = true
		if strings.TrimSpace(entry.Message.Content) != "" {
			p.finalCandidate = append(p.finalCandidate, entry.ID)
		}
	}
}

func (p *turnProjection) commitProviderContext(ctx context.Context, state *provider.State, output engine.ResponseOutput, calls []session.Message, clear bool) (engine.ProviderContextCommitResult, error) {
	p.emitMu.Lock()
	defer p.emitMu.Unlock()
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.err != nil {
		return engine.ProviderContextCommitResult{}, p.err
	}
	repo, ok := p.thread.harness.options.Repo.(sessiontree.ProviderContextRepo)
	if !ok {
		return engine.ProviderContextCommitResult{}, errors.New("session tree repo does not support provider context commit")
	}
	request := sessiontree.ProviderContextCommit{ThreadID: p.thread.id, TurnID: p.turnID, RunID: p.runID, State: state, Clear: clear, CompatibilityKey: p.stateCompatibilityKey, Now: p.thread.harness.now()}
	if !clear {
		var err error
		request.Entries, err = p.responseEntries(output)
		if err != nil {
			return engine.ProviderContextCommitResult{}, err
		}
		for _, call := range calls {
			request.Entries = append(request.Entries, sessiontree.RunMessageEntry(p.thread.id, p.turnID, p.runID, call, time.Time{}))
		}
	}
	entries, err := repo.CommitProviderContext(ctx, request)
	if err != nil {
		p.err = err
		return engine.ProviderContextCommitResult{}, err
	}
	messages, err := sessiontree.ProjectProviderEntries(entries)
	if err != nil {
		p.err = err
		return engine.ProviderContextCommitResult{NotificationErr: err}, nil
	}
	if err := p.notifyCommittedOutput(ctx, entries); err != nil {
		p.err = err
		return engine.ProviderContextCommitResult{Messages: messages, NotificationErr: err}, nil
	}
	return engine.ProviderContextCommitResult{Messages: messages}, nil
}

func (p *turnProjection) commitMessages(ctx context.Context, messages []session.Message) ([]session.Message, error) {
	p.emitMu.Lock()
	defer p.emitMu.Unlock()
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.err != nil {
		return nil, p.err
	}
	repo, ok := p.thread.harness.options.Repo.(sessiontree.ProviderContextRepo)
	if !ok {
		return nil, errors.New("session tree repo does not support canonical message commit")
	}
	request := sessiontree.ProviderContextCommit{ThreadID: p.thread.id, TurnID: p.turnID, RunID: p.runID, CompatibilityKey: p.stateCompatibilityKey, Now: p.thread.harness.now()}
	for _, message := range messages {
		request.Entries = append(request.Entries, sessiontree.RunMessageEntry(p.thread.id, p.turnID, p.runID, message, time.Time{}))
	}
	entries, err := repo.CommitProviderContext(ctx, request)
	if err != nil {
		p.err = err
		return nil, err
	}
	for _, entry := range entries {
		p.thread.harness.emitEntryCommitted(entry, p.runID)
	}
	return sessiontree.ProjectProviderEntries(entries)
}

func terminalTurnClosureToolResult(call session.Message, status engine.Status, cause error) session.Message {
	resultStatus := string(observation.ActivityStatusCanceled)
	text := "Tool call was canceled before completion."
	if status == engine.Failed {
		resultStatus = string(observation.ActivityStatusError)
		text = "Tool call did not complete before the turn failed."
	}
	if cause != nil && status == engine.Failed {
		if message := strings.TrimSpace(cause.Error()); message != "" {
			text = message
		}
	}
	activity := session.CloneActivityPresentation(call.Activity)
	activity = activityview.WithTerminalStatus(activity, resultStatus, text)
	return session.Message{
		Role:        session.Tool,
		Kind:        call.Kind,
		Content:     text,
		ToolCallID:  strings.TrimSpace(call.ToolCallID),
		ToolName:    strings.TrimSpace(call.ToolName),
		BuiltinTool: call.BuiltinTool,
		ToolResult:  &session.ToolResultView{Status: resultStatus},
		Activity:    activity,
	}
}

func sessionActivityPresentation(in *tools.ActivityPresentation) *session.ActivityPresentation {
	return session.CloneActivityPresentation(in)
}

func metadataString(values map[string]any, key string) string {
	if values == nil {
		return ""
	}
	value, _ := values[key].(string)
	return value
}

func eventString(raw any, key string) string {
	metadata, _ := raw.(map[string]any)
	value, _ := metadata[key].(string)
	return value
}

// Successful preparation and business admission are canonical facts. Following
// the existing retry ancestry preserves them across repeated retries and restart.
func goalContinuationPath(path []sessiontree.Entry, turnID string) map[string]bool {
	turns := map[string]bool{}
	for turnID != "" && !turns[turnID] {
		turns[turnID] = true
		parent := ""
		for _, entry := range path {
			if entry.TurnID == turnID && entry.Type == sessiontree.EntryTurnMarker && entry.TurnStatus == sessiontree.TurnStarted {
				parent = entry.Metadata[sessiontree.RetrySourceTurnIDMetadataKey]
				break
			}
		}
		turnID = parent
	}
	return turns
}

func goalCompactionPrepared(path []sessiontree.Entry, turnID string) bool {
	turns := goalContinuationPath(path, turnID)
	for _, entry := range path {
		if !turns[entry.TurnID] || sessiontree.ThreadContextEntryKind(entry) != sessiontree.ThreadContextCompactionEntryKind {
			continue
		}
		compact, err := sessiontree.DecodeThreadContextCompactionEntry(entry)
		if err == nil && compact.Source == "thread_runtime" && (compact.Status == "compacted" || compact.Status == "noop") {
			return true
		}
	}
	return false
}

func preparationTurnIDForRun(turnID string, source *sessiontree.Entry) string {
	if source != nil {
		return source.TurnID
	}
	return turnID
}

func goalWorkStarted(path []sessiontree.Entry, turnID string) bool {
	turns := goalContinuationPath(path, turnID)
	for _, entry := range path {
		if turns[entry.TurnID] && entry.Type == sessiontree.EntryGoalContext {
			return true
		}
	}
	return false
}
