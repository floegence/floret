package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/floegence/floret/v7/config"
	"github.com/floegence/floret/v7/florettest"
	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/sessiontree"
	internalstorage "github.com/floegence/floret/v7/internal/storage"
	"github.com/floegence/floret/v7/observation"
	"github.com/floegence/floret/v7/provider"
	"github.com/floegence/floret/v7/storage"
	"github.com/floegence/floret/v7/threadquery"
	"github.com/floegence/floret/v7/tools"
)

type oneShotThreadContextCompaction struct {
	consumed atomic.Bool
}

func (source *oneShotThreadContextCompaction) PollManualCompaction(context.Context, ManualCompactionPollRequest) (ManualCompactionRequest, bool, error) {
	if !source.consumed.CompareAndSwap(false, true) {
		return ManualCompactionRequest{}, false, nil
	}
	return ManualCompactionRequest{RequestID: "manual-context-read", Source: "runtime_test"}, true, nil
}

type blockingThreadGateway struct {
	started       chan struct{}
	secondStarted chan struct{}
	release       chan struct{}
	once          sync.Once
	requests      atomic.Int32
}

type continuationLiveGateway struct {
	requests             atomic.Int32
	secondStarted        chan struct{}
	allowFirstReasoning  chan struct{}
	allowSecondReasoning chan struct{}
	allowFirstAssistant  chan struct{}
	allowSecondAssistant chan struct{}
}

type automaticTitleGateway struct {
	failTitle     bool
	requests      atomic.Int32
	titles        atomic.Int32
	titleRequests chan provider.Request
}

type rejectingRuntimeTurnRepo struct {
	*internalstorage.BackendKernel
	turns  sessiontree.RuntimeTurnRepo
	err    error
	reject *atomic.Bool
}

type blockingCanonicalPathRepo struct {
	sessiontree.Repo
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

type blockingInteractionAppendRepo struct {
	sessiontree.Repo
	writer    sessiontree.RuntimeJournalRepo
	turns     sessiontree.RuntimeTurnRepo
	committed chan struct{}
	release   chan struct{}
	once      sync.Once
}

func (repo *blockingInteractionAppendRepo) PathEntriesWindow(ctx context.Context, options sessiontree.PathWindowOptions) (sessiontree.PathEntriesWindow, error) {
	return repo.Repo.(sessiontree.PathEntriesWindowReader).PathEntriesWindow(ctx, options)
}

func (repo *blockingInteractionAppendRepo) AcceptTurn(ctx context.Context, request sessiontree.AcceptTurnRequest) (sessiontree.AcceptTurnResult, error) {
	return repo.turns.AcceptTurn(ctx, request)
}

func (repo *blockingInteractionAppendRepo) ReadAcceptedTurn(ctx context.Context, threadID, turnID, runID string) (sessiontree.AcceptTurnResult, bool, error) {
	return repo.turns.ReadAcceptedTurn(ctx, threadID, turnID, runID)
}

func (repo *blockingInteractionAppendRepo) CancelTurn(ctx context.Context, request sessiontree.CancelTurnRequest) (sessiontree.CancelTurnResult, error) {
	return repo.turns.CancelTurn(ctx, request)
}

func (repo *blockingInteractionAppendRepo) FailUnknownEffectTurn(ctx context.Context, request sessiontree.FailUnknownEffectTurnRequest) (sessiontree.FailUnknownEffectTurnResult, error) {
	return repo.turns.FailUnknownEffectTurn(ctx, request)
}

func (repo *blockingInteractionAppendRepo) FinishTurn(ctx context.Context, request sessiontree.FinishTurnRequest) (sessiontree.FinishTurnResult, error) {
	return repo.turns.FinishTurn(ctx, request)
}

func (repo *blockingCanonicalPathRepo) Path(ctx context.Context, threadID, leafID string) ([]sessiontree.Entry, error) {
	repo.once.Do(func() { close(repo.started) })
	select {
	case <-repo.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return repo.Repo.Path(ctx, threadID, leafID)
}

func (repo *blockingCanonicalPathRepo) PathEntriesWindow(ctx context.Context, options sessiontree.PathWindowOptions) (sessiontree.PathEntriesWindow, error) {
	repo.once.Do(func() { close(repo.started) })
	select {
	case <-repo.release:
	case <-ctx.Done():
		return sessiontree.PathEntriesWindow{}, ctx.Err()
	}
	return repo.Repo.(sessiontree.PathEntriesWindowReader).PathEntriesWindow(ctx, options)
}

func (repo *blockingCanonicalPathRepo) ReadCanonicalBody(ctx context.Context, threadID, entryID, field string, offset, limit int) (sessiontree.CanonicalBodyChunk, error) {
	return repo.Repo.(sessiontree.CanonicalBodyReader).ReadCanonicalBody(ctx, threadID, entryID, field, offset, limit)
}

func (repo *blockingCanonicalPathRepo) SourceBodyPage(ctx context.Context, options sessiontree.SourceBodyPageOptions) (sessiontree.SourceBodyPage, error) {
	return repo.Repo.(sessiontree.SourceBodyPageReader).SourceBodyPage(ctx, options)
}

func (repo *blockingInteractionAppendRepo) AppendRuntimeFacts(ctx context.Context, threadID string, entries []sessiontree.Entry) ([]sessiontree.Entry, error) {
	appended, err := repo.writer.AppendRuntimeFacts(ctx, threadID, entries)
	if err != nil {
		return nil, err
	}
	if slices.ContainsFunc(entries, func(entry sessiontree.Entry) bool { return entry.Type == sessiontree.EntryInteractionAsked }) {
		repo.once.Do(func() { close(repo.committed) })
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-repo.release:
		}
	}
	return appended, nil
}

func (repo rejectingRuntimeTurnRepo) AcceptTurn(ctx context.Context, request sessiontree.AcceptTurnRequest) (sessiontree.AcceptTurnResult, error) {
	if repo.reject != nil && !repo.reject.Load() {
		return repo.turns.AcceptTurn(ctx, request)
	}
	return sessiontree.AcceptTurnResult{}, repo.err
}

func (repo rejectingRuntimeTurnRepo) ReadAcceptedTurn(ctx context.Context, threadID, turnID, runID string) (sessiontree.AcceptTurnResult, bool, error) {
	return repo.turns.ReadAcceptedTurn(ctx, threadID, turnID, runID)
}

func (repo rejectingRuntimeTurnRepo) CancelTurn(ctx context.Context, request sessiontree.CancelTurnRequest) (sessiontree.CancelTurnResult, error) {
	return repo.turns.CancelTurn(ctx, request)
}

func (repo rejectingRuntimeTurnRepo) FailUnknownEffectTurn(ctx context.Context, request sessiontree.FailUnknownEffectTurnRequest) (sessiontree.FailUnknownEffectTurnResult, error) {
	return repo.turns.FailUnknownEffectTurn(ctx, request)
}

func (repo rejectingRuntimeTurnRepo) FinishTurn(ctx context.Context, request sessiontree.FinishTurnRequest) (sessiontree.FinishTurnResult, error) {
	return repo.turns.FinishTurn(ctx, request)
}

type orderedPresentationEventGate struct {
	mu                     sync.Mutex
	reasoningEvents        int
	toolStartEvents        int
	modelDoneEvents        int
	firstToolStart         chan struct{}
	releaseFirstToolStart  chan struct{}
	secondReasoning        chan struct{}
	releaseSecondReasoning chan struct{}
	secondToolStart        chan struct{}
	releaseSecondToolStart chan struct{}
	finalDelta             chan struct{}
	releaseFinalDelta      chan struct{}
	finalDone              chan struct{}
	releaseFinalDone       chan struct{}
}

type runtimeEventRecorder struct {
	mu     sync.Mutex
	events []Event
}

func (recorder *runtimeEventRecorder) EmitEvent(event Event) {
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	recorder.events = append(recorder.events, event)
}

func (recorder *runtimeEventRecorder) snapshot() []Event {
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	return append([]Event(nil), recorder.events...)
}

func newOrderedPresentationEventGate() *orderedPresentationEventGate {
	return &orderedPresentationEventGate{
		firstToolStart: make(chan struct{}, 1), releaseFirstToolStart: make(chan struct{}, 1),
		secondReasoning: make(chan struct{}, 1), releaseSecondReasoning: make(chan struct{}, 1),
		secondToolStart: make(chan struct{}, 1), releaseSecondToolStart: make(chan struct{}, 1),
		finalDelta: make(chan struct{}, 1), releaseFinalDelta: make(chan struct{}, 1),
		finalDone: make(chan struct{}, 1), releaseFinalDone: make(chan struct{}, 1),
	}
}

func (gate *orderedPresentationEventGate) EmitEvent(event Event) {
	if gate == nil || event.Stream == nil {
		return
	}
	var arrived, release chan struct{}
	gate.mu.Lock()
	switch event.Stream.Type {
	case StreamObservationReasoningDelta:
		gate.reasoningEvents++
		if gate.reasoningEvents == 2 {
			arrived, release = gate.secondReasoning, gate.releaseSecondReasoning
		}
	case StreamObservationToolCallEnd:
		gate.toolStartEvents++
		if gate.toolStartEvents == 1 {
			arrived, release = gate.firstToolStart, gate.releaseFirstToolStart
		} else if gate.toolStartEvents == 2 {
			arrived, release = gate.secondToolStart, gate.releaseSecondToolStart
		}
	case StreamObservationAssistantDelta:
		arrived, release = gate.finalDelta, gate.releaseFinalDelta
	case StreamObservationModelStreamDone:
		gate.modelDoneEvents++
		if gate.modelDoneEvents == 3 {
			arrived, release = gate.finalDone, gate.releaseFinalDone
		}
	}
	gate.mu.Unlock()
	if arrived != nil {
		arrived <- struct{}{}
		<-release
	}
}

func (gate *orderedPresentationEventGate) wait(t *testing.T, checkpoint <-chan struct{}) {
	t.Helper()
	select {
	case <-checkpoint:
	case <-time.After(3 * time.Second):
		t.Fatal("ordered presentation event checkpoint timed out")
	}
}

func (gate *orderedPresentationEventGate) release(checkpoint chan<- struct{}) {
	select {
	case checkpoint <- struct{}{}:
	default:
	}
}

func (gate *orderedPresentationEventGate) releaseAll() {
	gate.release(gate.releaseFirstToolStart)
	gate.release(gate.releaseSecondReasoning)
	gate.release(gate.releaseSecondToolStart)
	gate.release(gate.releaseFinalDelta)
	gate.release(gate.releaseFinalDone)
}

func (*automaticTitleGateway) Identity() provider.Identity {
	return provider.Identity{Provider: "test", Model: "automatic-title", StateCompatibilityKey: "test:automatic-title:v1"}
}

func (*automaticTitleGateway) Capabilities() provider.Capabilities {
	return provider.Capabilities{Reasoning: provider.ReasoningUnsupported}
}

func (gateway *automaticTitleGateway) Stream(_ context.Context, request provider.Request) (<-chan provider.Event, error) {
	gateway.requests.Add(1)
	events := make(chan provider.Event, 2)
	if request.LogicalRequestID == "thread_title" {
		gateway.titles.Add(1)
		if gateway.titleRequests != nil {
			gateway.titleRequests <- request
		}
		if gateway.failTitle {
			events <- provider.Event{Type: provider.EventError, Err: errors.New("title unavailable")}
		} else {
			events <- provider.Event{Type: provider.EventDelta, Text: "Provider generated title"}
			events <- provider.Event{Type: provider.EventDone, Reason: "stop"}
		}
	} else {
		events <- provider.Event{Type: provider.EventDelta, Text: "assistant response"}
		events <- provider.Event{Type: provider.EventDone, Reason: "stop"}
	}
	close(events)
	return events, nil
}

func newBlockingThreadGateway() *blockingThreadGateway {
	return &blockingThreadGateway{started: make(chan struct{}), secondStarted: make(chan struct{}), release: make(chan struct{})}
}

func newContinuationLiveGateway() *continuationLiveGateway {
	return &continuationLiveGateway{
		secondStarted:        make(chan struct{}),
		allowFirstReasoning:  make(chan struct{}),
		allowSecondReasoning: make(chan struct{}),
		allowFirstAssistant:  make(chan struct{}),
		allowSecondAssistant: make(chan struct{}),
	}
}

func (*continuationLiveGateway) Identity() provider.Identity {
	return provider.Identity{Provider: "test", Model: "continuation-live", StateCompatibilityKey: "test:continuation-live:v1"}
}

func (*continuationLiveGateway) Capabilities() provider.Capabilities {
	return provider.Capabilities{Reasoning: provider.ReasoningSupported, ReasoningCapability: config.ReasoningCapability{Kind: config.ReasoningKindNone}}
}

func (gateway *continuationLiveGateway) Stream(ctx context.Context, _ provider.Request) (<-chan provider.Event, error) {
	request := gateway.requests.Add(1)
	events := make(chan provider.Event)
	if request == 1 {
		go func() {
			defer close(events)
			events <- provider.Event{Type: provider.EventToolCalls, ToolCalls: []provider.ToolCall{{ID: "ask-live", Name: "ask_user", Args: `{"reason_code":"missing_external_input","required_from_user":["q"],"evidence_refs":[],"questions":[{"id":"q","header":"Question","question":"Continue?","response_mode":"write","is_secret":false}]}`}}}
			events <- provider.Event{Type: provider.EventDone, Reason: "tool_calls"}
		}()
		return events, nil
	}
	if request != 2 {
		close(events)
		return events, nil
	}
	close(gateway.secondStarted)
	go func() {
		defer close(events)
		emit := func(release <-chan struct{}, event provider.Event) bool {
			select {
			case <-ctx.Done():
				return false
			case <-release:
			}
			select {
			case <-ctx.Done():
				return false
			case events <- event:
				return true
			}
		}
		if !emit(gateway.allowFirstReasoning, provider.Event{Type: provider.EventReasoning, Text: "reasoning-1"}) ||
			!emit(gateway.allowSecondReasoning, provider.Event{Type: provider.EventReasoning, Text: "reasoning-2"}) ||
			!emit(gateway.allowFirstAssistant, provider.Event{Type: provider.EventDelta, Text: "answer-1"}) ||
			!emit(gateway.allowSecondAssistant, provider.Event{Type: provider.EventDelta, Text: "answer-2"}) {
			return
		}
		events <- provider.Event{Type: provider.EventDone, Reason: "stop"}
	}()
	return events, nil
}

func (*blockingThreadGateway) Identity() provider.Identity {
	return provider.Identity{Provider: "test", Model: "blocking", StateCompatibilityKey: "test:blocking:v1"}
}

func (*blockingThreadGateway) Capabilities() provider.Capabilities {
	return provider.Capabilities{Reasoning: provider.ReasoningUnsupported}
}

func (gateway *blockingThreadGateway) Stream(ctx context.Context, _ provider.Request) (<-chan provider.Event, error) {
	if gateway.requests.Add(1) == 2 {
		close(gateway.secondStarted)
	}
	gateway.once.Do(func() { close(gateway.started) })
	events := make(chan provider.Event, 2)
	go func() {
		defer close(events)
		select {
		case <-ctx.Done():
			return
		case <-gateway.release:
			events <- provider.Event{Type: provider.EventDelta, Text: "done"}
			events <- provider.Event{Type: provider.EventDone, Reason: "stop"}
		}
	}()
	return events, nil
}

func testThreadService(t *testing.T, gateway provider.Gateway) (*Host, ThreadService) {
	t.Helper()
	agent, err := NewAgent(config.AgentConfig{
		Profile: config.AgentProfile{ID: "test", Name: "Test"}, SystemPrompt: "Test.",
		Context: config.ContextPolicy{ContextWindowTokens: config.DefaultContextWindowTokens},
	}, gateway)
	if err != nil {
		t.Fatal(err)
	}
	return testThreadServiceWithAgent(t, agent)
}

func testThreadServiceWithAgent(t *testing.T, agent *Agent) (*Host, ThreadService) {
	t.Helper()
	host, err := Open(t.Context(), Options{Storage: storage.Memory()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = host.Shutdown(context.Background()) })
	service, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
	if err != nil {
		t.Fatal(err)
	}
	return host, service
}

func TestLookupForkOnlyReturnsExactLiveOrigin(t *testing.T) {
	_, service := testThreadService(t, newBlockingThreadGateway())
	reader, ok := service.(ThreadForkReader)
	if !ok {
		t.Fatal("missing canonical fork lookup")
	}
	source, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "source"})
	if err != nil {
		t.Fatal(err)
	}
	input := ForkThreadInput{SourceThreadID: source.ThreadID, RequestKey: "branch"}
	if id, found, err := reader.LookupFork(t.Context(), input); id != "" || found || err != nil {
		t.Fatalf("fresh lookup: %q %v %v", id, found, err)
	}
	if roots, err := service.List(t.Context(), ThreadScope{}); err != nil || len(roots) != 1 {
		t.Fatalf("lookup mutated inventory: %v %v", roots, err)
	}
	fork, err := service.Fork(t.Context(), input)
	if err != nil {
		t.Fatal(err)
	}
	if id, found, err := reader.LookupFork(t.Context(), input); id != fork.ThreadID || !found || err != nil {
		t.Fatalf("live lookup: %q %v %v", id, found, err)
	}
	conflict := input
	conflict.SourceItemID = "different-anchor"
	if _, _, err := reader.LookupFork(t.Context(), conflict); !errors.Is(err, ErrRequestConflict) {
		t.Fatalf("conflicting lookup: %v", err)
	}
	if err := service.Delete(t.Context(), DeleteThreadInput{ThreadID: fork.ThreadID, RequestKey: "delete"}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := reader.LookupFork(t.Context(), input); !errors.Is(err, ErrThreadDeleted) {
		t.Fatalf("deleted lookup: %v", err)
	}
}

func TestThreadServiceListProjectsActiveSummaryWithoutFullViewHydration(t *testing.T) {
	gateway := newBlockingThreadGateway()
	_, service := testThreadService(t, gateway)
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create-summary"})
	if err != nil {
		t.Fatal(err)
	}
	started, err := service.Send(t.Context(), SendInput{
		ThreadID: created.ThreadID, Input: UserInput{Text: "summarize this active turn"}, RequestKey: "send-summary",
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-gateway.started:
	case <-time.After(3 * time.Second):
		t.Fatal("provider did not start")
	}
	if _, err := service.Send(t.Context(), SendInput{
		ThreadID: created.ThreadID, Input: UserInput{Text: "queued follow-up"}, RequestKey: "queue-summary",
	}); err != nil {
		t.Fatal(err)
	}
	summaries, err := service.List(t.Context(), ThreadScope{})
	if err != nil {
		t.Fatal(err)
	}
	if len(summaries) != 1 {
		t.Fatalf("summaries=%#v", summaries)
	}
	summary := summaries[0]
	if summary.Activity != ThreadActivityActive || summary.TurnID != started.TurnID || summary.QueueCount != 1 {
		t.Fatalf("active summary=%#v", summary)
	}
	if summary.LastItemPreview != "summarize this active turn" || summary.LastItemAt.IsZero() {
		t.Fatalf("summary preview=%q at=%v", summary.LastItemPreview, summary.LastItemAt)
	}
	close(gateway.release)
}

func TestThreadServiceSendIsImmediateDeduplicatedAndCancelable(t *testing.T) {
	gateway := newBlockingThreadGateway()
	_, service := testThreadService(t, gateway)
	runtimeService := service.(*threadRuntimeService)
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create-fast-send"})
	if err != nil {
		t.Fatal(err)
	}
	startedAt := time.Now()
	first, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "slow"}, RequestKey: "same-send"})
	if err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(startedAt); elapsed >= 500*time.Millisecond {
		t.Fatalf("Send latency=%s, want <500ms", elapsed)
	}
	if first.Activity != ThreadActivityActive {
		t.Fatalf("first view=%#v", first)
	}
	second, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "slow"}, RequestKey: "same-send"})
	if err != nil || second.TurnID != first.TurnID {
		t.Fatalf("duplicate send=%#v err=%v", second, err)
	}
	userItems := 0
	for _, item := range second.Items {
		if item.Kind == ThreadItemUser {
			userItems++
		}
	}
	if userItems != 1 {
		t.Fatalf("canonical user items=%d, want 1", userItems)
	}
	select {
	case <-gateway.started:
	case <-time.After(time.Second):
		t.Fatal("provider did not start")
	}
	cancelStarted := time.Now()
	_, err = service.Cancel(t.Context(), CancelInput{ThreadID: created.ThreadID, RequestKey: "cancel-fast-send"})
	if err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(cancelStarted); elapsed >= 500*time.Millisecond {
		t.Fatalf("Cancel latency=%s, want <500ms", elapsed)
	}
	cancelled := waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return view.Activity == ThreadActivityIdle && view.LastOutcome != nil && *view.LastOutcome == TurnOutcomeCancelled
	})
	replayed, err := service.Cancel(t.Context(), CancelInput{ThreadID: created.ThreadID, RequestKey: "cancel-again"})
	if err != nil || replayed.Activity != ThreadActivityIdle {
		t.Fatalf("idempotent cancel=%#v prior=%#v err=%v", replayed, cancelled, err)
	}
	diagnostics := runtimeService.cancellationDiagnostics()
	if len(diagnostics) < 1 || diagnostics[0].Source != "user_stop" || !diagnostics[0].EntryCancelRequested {
		t.Fatalf("cancel diagnostics=%#v, want user stop with canonical cancel entry", diagnostics)
	}
	for _, diagnostic := range diagnostics[1:] {
		if diagnostic.Source != "execution_context" || !diagnostic.EntryCancelRequested {
			t.Fatalf("follow-up cancellation diagnostic=%#v, want execution context observation", diagnostic)
		}
	}
}

func TestThreadServiceAcceptedSendOutlivesRequestContext(t *testing.T) {
	gateway := newBlockingThreadGateway()
	_, typed := testThreadService(t, gateway)
	service := typed.(*threadRuntimeService)
	created, err := typed.Create(t.Context(), CreateThreadInput{RequestKey: "create-detached-send"})
	if err != nil {
		t.Fatal(err)
	}
	requestCtx, cancelRequest := context.WithCancel(t.Context())
	if _, err := typed.Send(requestCtx, SendInput{
		ThreadID:   created.ThreadID,
		Input:      UserInput{Text: "continue after disconnect"},
		RequestKey: "send-detached-context",
	}); err != nil {
		t.Fatal(err)
	}
	// A transport disconnect is not an execution control signal after
	// admission has returned. The provider must still receive and complete.
	cancelRequest()
	waitClosed(t, gateway.started, "provider did not start after request context cancellation")
	close(gateway.release)
	completed := waitThreadView(t, typed, created.ThreadID, func(view ThreadView) bool {
		return view.Activity == ThreadActivityIdle && view.LastOutcome != nil && *view.LastOutcome == TurnOutcomeCompleted
	})
	if len(completed.Items) != 2 || completed.Items[1].Kind != ThreadItemAssistant || completed.Items[1].Text != "done" {
		t.Fatalf("completed view=%#v, want one assistant reply", completed)
	}
	if diagnostics := service.cancellationDiagnostics(); len(diagnostics) != 0 {
		t.Fatalf("request context cancellation recorded execution cancellation: %#v", diagnostics)
	}
}

func TestThreadServiceStopFailsUnknownEffectAndAcceptsNextSend(t *testing.T) {
	gateway := newBlockingThreadGateway()
	host, typed := testThreadService(t, gateway)
	service := typed.(*threadRuntimeService)
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create-stop-effect"})
	if err != nil {
		t.Fatal(err)
	}
	started, err := service.Send(t.Context(), SendInput{
		ThreadID: created.ThreadID, Input: UserInput{Text: "run a slow command"}, RequestKey: "send-stop-effect",
	})
	if err != nil {
		t.Fatal(err)
	}
	waitClosed(t, gateway.started, "provider did not start")
	actor := service.runtime(created.ThreadID)
	var runID identity.RunID
	if err := actor.apply(t.Context(), func() error {
		runID = actor.state.runID
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	args := `{"command":"sleep 20"}`
	toolEntry := sessiontree.Entry{
		ID: "tool-call:slow", ThreadID: created.ThreadID.String(), TurnID: started.TurnID.String(), RunID: runID.String(), Type: sessiontree.EntryToolCall,
		Message: session.Message{Role: session.Assistant, ToolCallID: "slow-call", ToolName: "shell", ToolArgs: args},
	}
	writer := host.store.repo.(sessiontree.RuntimeJournalRepo)
	if _, err := writer.AppendRuntimeFacts(t.Context(), created.ThreadID.String(), []sessiontree.Entry{toolEntry}); err != nil {
		t.Fatal(err)
	}
	authority := host.store.repo.(sessiontree.EffectAttemptRepo)
	prepared, err := authority.PrepareEffectAttempt(t.Context(), sessiontree.PrepareEffectAttemptRequest{
		Invocation: sessiontree.EffectInvocationIdentity{
			ThreadID: created.ThreadID.String(), TurnID: started.TurnID.String(), RunID: runID.String(),
			ToolCallID: "slow-call", ToolName: "shell", ArgumentHash: sessiontree.StableHash(args),
		},
		RequestFingerprint: "slow-effect", Now: time.Now().UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := authority.BeginEffectDispatch(t.Context(), sessiontree.BeginEffectDispatchRequest{
		EffectAttemptID: prepared.Attempt.EffectAttemptID, RequestFingerprint: "slow-effect", AuthorizationProofHash: "proof", Now: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}

	failed, err := service.Cancel(t.Context(), CancelInput{ThreadID: created.ThreadID, RequestKey: "stop-effect"})
	if err != nil {
		t.Fatal(err)
	}
	if failed.Activity != ThreadActivityIdle || failed.LastOutcome == nil || *failed.LastOutcome != TurnOutcomeFailed ||
		failed.Failure == nil || failed.Failure.Code != ThreadTurnFailureEffectOutcomeUnknown {
		t.Fatalf("failed view=%#v", failed)
	}
	var failedTool bool
	for _, item := range failed.Items {
		if item.Kind == ThreadItemTool && item.Activity != nil && item.Activity.ToolID == "slow-call" {
			failedTool = item.Activity.Status == observation.ActivityStatusError
		}
	}
	if !failedTool {
		t.Fatalf("failed items=%#v, want error tool status", failed.Items)
	}
	for _, interaction := range failed.Interactions {
		if !interaction.Resolved {
			t.Fatalf("failed view retained pending interaction: %#v", interaction)
		}
	}
	next, err := service.Send(t.Context(), SendInput{
		ThreadID: created.ThreadID, Input: UserInput{Text: "continue"}, RequestKey: "send-after-stop",
	})
	if err != nil {
		t.Fatalf("next Send after Stop: %v", err)
	}
	if next.Activity != ThreadActivityActive || next.TurnID == started.TurnID {
		t.Fatalf("next view=%#v", next)
	}
	if _, err := service.Cancel(t.Context(), CancelInput{ThreadID: created.ThreadID, RequestKey: "stop-next"}); err != nil {
		t.Fatal(err)
	}
}

func TestThreadServiceReopenSettlesPreviouslyRecordedStop(t *testing.T) {
	path := t.TempDir() + "/stop-recovery.db"
	firstHost, err := Open(t.Context(), Options{Storage: storage.SQLite(path)})
	if err != nil {
		t.Fatal(err)
	}
	firstGateway := newBlockingThreadGateway()
	firstAgent, err := testAgent(firstGateway)
	if err != nil {
		t.Fatal(err)
	}
	firstService, err := firstHost.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return firstAgent, nil }))
	if err != nil {
		t.Fatal(err)
	}
	created, err := firstService.Create(t.Context(), CreateThreadInput{RequestKey: "create-stop-recovery"})
	if err != nil {
		t.Fatal(err)
	}
	turnID, runID, err := firstHost.nextTurnRunIDs()
	if err != nil {
		t.Fatal(err)
	}
	turns := firstHost.store.repo.(sessiontree.RuntimeTurnRepo)
	if _, err := turns.AcceptTurn(t.Context(), sessiontree.AcceptTurnRequest{
		ThreadID: created.ThreadID.String(), TurnID: turnID.String(), RunID: runID.String(), LogicalRequestID: "send-before-restart",
		RequestFingerprint: "send-before-restart", InputRequestFingerprint: "input-before-restart",
		Input: session.Message{Role: session.User, Content: "run"}, Now: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	stopFingerprint, _ := stableFingerprint(struct {
		ThreadID identity.ThreadID `json:"thread_id"`
		TurnID   identity.TurnID   `json:"turn_id"`
	}{created.ThreadID, turnID})
	writer := firstHost.store.repo.(sessiontree.RuntimeJournalRepo)
	if _, err := writer.AppendRuntimeFacts(t.Context(), created.ThreadID.String(), []sessiontree.Entry{{
		ID: "cancel:recorded-before-restart", ThreadID: created.ThreadID.String(), TurnID: turnID.String(), RunID: runID.String(),
		Type: sessiontree.EntryCancelRequested, RequestKey: "recorded-before-restart", RequestFingerprint: stopFingerprint,
	}}); err != nil {
		t.Fatal(err)
	}
	if err := firstHost.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}

	secondHost, err := Open(t.Context(), Options{Storage: storage.SQLite(path)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = secondHost.Shutdown(context.Background()) })
	secondGateway := newBlockingThreadGateway()
	secondAgent, err := testAgent(secondGateway)
	if err != nil {
		t.Fatal(err)
	}
	secondService, err := secondHost.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return secondAgent, nil }))
	if err != nil {
		t.Fatal(err)
	}
	cancelled := waitThreadView(t, secondService, created.ThreadID, func(view ThreadView) bool {
		return view.Activity == ThreadActivityIdle && view.LastOutcome != nil && *view.LastOutcome == TurnOutcomeCancelled
	})
	if cancelled.Failure != nil {
		t.Fatalf("recovered cancelled view=%#v", cancelled)
	}
	entries, err := secondHost.store.repo.Entries(t.Context(), created.ThreadID.String())
	if err != nil {
		t.Fatal(err)
	}
	cancelFacts, terminals := 0, 0
	for _, entry := range entries {
		if entry.Type == sessiontree.EntryCancelRequested {
			cancelFacts++
		}
		if entry.Type == sessiontree.EntryTurnMarker && entry.TurnStatus == sessiontree.TurnAborted {
			terminals++
		}
	}
	if cancelFacts != 1 || terminals != 1 {
		t.Fatalf("cancel facts=%d terminals=%d entries=%#v", cancelFacts, terminals, entries)
	}
	next, err := secondService.Send(t.Context(), SendInput{
		ThreadID: created.ThreadID, Input: UserInput{Text: "continue"}, RequestKey: "send-after-recovered-stop",
	})
	if err != nil || next.Activity != ThreadActivityActive {
		t.Fatalf("next Send=%#v err=%v", next, err)
	}
	if _, err := secondService.Cancel(t.Context(), CancelInput{ThreadID: created.ThreadID, RequestKey: "stop-after-recovery"}); err != nil {
		t.Fatal(err)
	}
}

func TestThreadServiceSendFailsBeforePublishingWhenCanonicalAcceptanceFails(t *testing.T) {
	gateway := newBlockingThreadGateway()
	host, service := testThreadService(t, gateway)
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create-rejected-send"})
	if err != nil {
		t.Fatal(err)
	}
	original := host.store.repo
	turns := original.(sessiontree.RuntimeTurnRepo)
	host.store.repo = rejectingRuntimeTurnRepo{BackendKernel: original.(*internalstorage.BackendKernel), turns: turns, err: errors.New("injected canonical acceptance failure")}
	t.Cleanup(func() { host.store.repo = original })

	if _, err := service.Send(t.Context(), SendInput{
		ThreadID: created.ThreadID, Input: UserInput{Text: "must stay canonical"}, RequestKey: "rejected-send",
	}); err == nil || !strings.Contains(err.Error(), "injected canonical acceptance failure") {
		t.Fatalf("Send error=%v, want synchronous canonical acceptance failure", err)
	}
	view, err := service.View(t.Context(), created.ThreadID)
	if err != nil {
		t.Fatal(err)
	}
	if view.Activity != ThreadActivityIdle || len(view.Items) != 0 {
		t.Fatalf("failed send view=%#v, want unchanged idle thread", view)
	}
}

func TestThreadServicePromoteFailsBeforePublishingWhenCanonicalAcceptanceFails(t *testing.T) {
	gateway := newBlockingThreadGateway()
	host, service := testThreadService(t, gateway)
	original := host.store.repo
	var reject atomic.Bool
	host.store.repo = rejectingRuntimeTurnRepo{BackendKernel: original.(*internalstorage.BackendKernel), turns: original.(sessiontree.RuntimeTurnRepo), err: errors.New("injected promote acceptance failure"), reject: &reject}
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create-rejected-promote"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "active"}, RequestKey: "send-rejected-promote-active"}); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "queued"}, RequestKey: "send-rejected-promote-queued"}); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Cancel(t.Context(), CancelInput{ThreadID: created.ThreadID, RequestKey: "cancel-rejected-promote-active"}); err != nil {
		t.Fatal(err)
	}
	waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return view.Activity == ThreadActivityIdle && len(view.Queue) == 1
	})
	waitThreadExecutionDone(t, service.(*threadRuntimeService), created.ThreadID)
	reject.Store(true)
	if _, err := service.PromoteQueued(t.Context(), PromoteQueuedInput{
		ThreadID: created.ThreadID, QueueItemID: "queue:send-rejected-promote-queued", RequestKey: "promote-rejected",
	}); err == nil || !strings.Contains(err.Error(), "injected promote acceptance failure") {
		t.Fatalf("PromoteQueued error=%v, want synchronous canonical acceptance failure", err)
	}
	view, err := service.View(t.Context(), created.ThreadID)
	if err != nil {
		t.Fatal(err)
	}
	if view.Activity != ThreadActivityIdle || len(view.Queue) != 1 || len(view.Items) != 1 {
		t.Fatalf("failed promote view=%#v, want unchanged idle queue", view)
	}
}

func TestThreadContextReaderRestoresOneTerminalCompactionPerOperation(t *testing.T) {
	path := t.TempDir() + "/thread-context.db"
	gateway := florettest.NewScriptedGateway(
		provider.Identity{Provider: "test", Model: "scripted", StateCompatibilityKey: "test:scripted:v1"},
		provider.Capabilities{Reasoning: provider.ReasoningUnsupported},
		florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "after compact"}, {Type: provider.EventDone, Reason: "stop"}}},
	)
	agent, err := testAgent(gateway, WithAgentManualCompactions(&oneShotThreadContextCompaction{}))
	if err != nil {
		t.Fatal(err)
	}
	firstHost, err := Open(t.Context(), Options{Storage: storage.SQLite(path)})
	if err != nil {
		t.Fatal(err)
	}
	firstService, err := firstHost.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
	if err != nil {
		t.Fatal(err)
	}
	created, err := firstService.Create(t.Context(), CreateThreadInput{RequestKey: "create-context-read"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := firstService.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "compact context"}, RequestKey: "send-context-read"}); err != nil {
		t.Fatal(err)
	}
	waitThreadView(t, firstService, created.ThreadID, func(view ThreadView) bool {
		return view.Activity == ThreadActivityIdle && view.LastOutcome != nil
	})
	firstReader, ok := firstService.(ThreadContextReader)
	if !ok {
		t.Fatal("Host.ThreadService result does not expose ThreadContextReader")
	}
	assertContext := func(label string, reader ThreadContextReader) {
		t.Helper()
		snapshot, readErr := reader.Context(t.Context(), created.ThreadID)
		if readErr != nil {
			t.Fatalf("%s context: %v", label, readErr)
		}
		if len(snapshot.Compactions) != 1 {
			t.Fatalf("%s compactions=%#v, want one merged operation", label, snapshot.Compactions)
		}
		compaction := snapshot.Compactions[0]
		if compaction.RequestID != "manual-context-read" || compaction.Source != "runtime_test" || compaction.Status != string(observation.CompactionStatusNoop) || compaction.Phase != string(observation.CompactionPhaseNoop) {
			t.Fatalf("%s compaction=%#v", label, compaction)
		}
	}
	assertContext("live", firstReader)
	if err := firstHost.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}

	secondHost, err := Open(t.Context(), Options{Storage: storage.SQLite(path)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = secondHost.Shutdown(context.Background()) })
	secondService, err := secondHost.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
	if err != nil {
		t.Fatal(err)
	}
	secondReader, ok := secondService.(ThreadContextReader)
	if !ok {
		t.Fatal("reopened Host.ThreadService result does not expose ThreadContextReader")
	}
	assertContext("reopened", secondReader)
}

func TestThreadContextReaderPreservesCanonicalIdentityAcrossNestedForksAndRestart(t *testing.T) {
	path := t.TempDir() + "/thread-context-fork.db"
	gateway := florettest.NewScriptedGateway(
		provider.Identity{Provider: "test", Model: "scripted", StateCompatibilityKey: "test:scripted:v1"},
		provider.Capabilities{Reasoning: provider.ReasoningUnsupported},
		florettest.Step{Events: []provider.Event{
			{Type: provider.EventUsage, Usage: provider.Usage{InputTokens: 80, OutputTokens: 20, Available: true, Source: "native"}},
			{Type: provider.EventDelta, Text: "after compact"},
			{Type: provider.EventDone, Reason: "stop"},
		}},
	)
	agent, err := testAgent(gateway, WithAgentManualCompactions(&oneShotThreadContextCompaction{}))
	if err != nil {
		t.Fatal(err)
	}
	openService := func(t *testing.T) (*Host, ThreadService) {
		t.Helper()
		host, openErr := Open(t.Context(), Options{Storage: storage.SQLite(path)})
		if openErr != nil {
			t.Fatal(openErr)
		}
		service, serviceErr := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
		if serviceErr != nil {
			_ = host.Shutdown(context.Background())
			t.Fatal(serviceErr)
		}
		return host, service
	}

	firstHost, firstService := openService(t)
	created, err := firstService.Create(t.Context(), CreateThreadInput{RequestKey: "create-context-fork"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := firstService.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "compact context"}, RequestKey: "send-context-fork"}); err != nil {
		t.Fatal(err)
	}
	waitThreadView(t, firstService, created.ThreadID, func(view ThreadView) bool {
		return view.Activity == ThreadActivityIdle && view.LastOutcome != nil
	})
	direct, err := firstService.Fork(t.Context(), ForkThreadInput{SourceThreadID: created.ThreadID, RequestKey: "fork-context-direct"})
	if err != nil {
		t.Fatal(err)
	}
	nested, err := firstService.Fork(t.Context(), ForkThreadInput{SourceThreadID: direct.ThreadID, RequestKey: "fork-context-nested"})
	if err != nil {
		t.Fatal(err)
	}
	replayed, err := firstService.Fork(t.Context(), ForkThreadInput{SourceThreadID: created.ThreadID, RequestKey: "fork-context-direct"})
	if err != nil || replayed.ThreadID != direct.ThreadID {
		t.Fatalf("replayed fork identity=%q, err=%v", replayed.ThreadID, err)
	}
	assertForkTitles := func(service ThreadService) {
		t.Helper()
		summaries, err := service.List(t.Context(), ThreadScope{})
		if err != nil {
			t.Fatal(err)
		}
		if len(summaries) != 3 {
			t.Fatalf("fork replay created extra roots: %d", len(summaries))
		}
		for _, summary := range summaries {
			if summary.ID == direct.ThreadID || summary.ID == nested.ThreadID {
				if summary.Title != "compact context" || summary.TitleStatus != ThreadTitleStatusReady || summary.TitleGeneration != 1 {
					t.Fatalf("fork summary title=%#v", summary)
				}
			}
		}
	}
	assertForkTitles(firstService)

	assertContexts := func(label string, reader ThreadContextReader) {
		t.Helper()
		source, readErr := reader.Context(t.Context(), created.ThreadID)
		if readErr != nil {
			t.Fatalf("%s source context: %v", label, readErr)
		}
		if source.Usage == nil || source.UsageTotals == nil || source.UsageTotals.InputTokens != 80 || len(source.Compactions) != 1 {
			t.Fatalf("%s source context=%#v", label, source)
		}
		for _, threadID := range []identity.ThreadID{direct.ThreadID, nested.ThreadID} {
			forked, forkErr := reader.Context(t.Context(), threadID)
			if forkErr != nil {
				t.Fatalf("%s fork %q context: %v", label, threadID, forkErr)
			}
			if forked.Usage == nil || forked.Usage.ThreadID != threadID || forked.Usage.TurnID != source.Usage.TurnID || forked.Usage.RunID != source.Usage.RunID {
				t.Fatalf("%s fork %q usage=%#v, source=%#v", label, threadID, forked.Usage, source.Usage)
			}
			if forked.UsageTotals == nil || *forked.UsageTotals != *source.UsageTotals {
				t.Fatalf("%s fork %q totals=%#v, source=%#v", label, threadID, forked.UsageTotals, source.UsageTotals)
			}
			if len(forked.Compactions) != 1 || forked.Compactions[0].ThreadID != threadID || forked.Compactions[0].TurnID != source.Compactions[0].TurnID || forked.Compactions[0].RunID != source.Compactions[0].RunID {
				t.Fatalf("%s fork %q compactions=%#v, source=%#v", label, threadID, forked.Compactions, source.Compactions)
			}
		}
	}

	assertContexts("live", firstService.(ThreadContextReader))
	if err := firstHost.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	secondHost, secondService := openService(t)
	t.Cleanup(func() { _ = secondHost.Shutdown(context.Background()) })
	assertContexts("reopened", secondService.(ThreadContextReader))
	assertForkTitles(secondService)
}

func TestThreadServiceAutomaticTitleReplacesFallbackOnlyAfterSuccess(t *testing.T) {
	for _, test := range []struct {
		name      string
		failTitle bool
		wantTitle string
		wantState ThreadTitleStatus
	}{
		{name: "success", wantTitle: "Provider generated title", wantState: ThreadTitleStatusReady},
		{name: "failure", failTitle: true, wantTitle: "fallback title", wantState: ThreadTitleStatusFailed},
	} {
		t.Run(test.name, func(t *testing.T) {
			gateway := &automaticTitleGateway{failTitle: test.failTitle}
			agent, err := testAgent(gateway, WithAgentThreadTitleMode(ThreadTitleModeProvider))
			if err != nil {
				t.Fatal(err)
			}
			host, err := Open(t.Context(), Options{Storage: storage.Memory()})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = host.Shutdown(context.Background()) })
			service, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
			if err != nil {
				t.Fatal(err)
			}
			created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: RequestKey("create-title-" + test.name)})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "fallback title"}, RequestKey: RequestKey("send-title-" + test.name)}); err != nil {
				t.Fatal(err)
			}
			deadline := time.Now().Add(3 * time.Second)
			for time.Now().Before(deadline) {
				summaries, listErr := service.List(t.Context(), ThreadScope{})
				if listErr != nil {
					t.Fatal(listErr)
				}
				if len(summaries) == 1 && summaries[0].Title == test.wantTitle && summaries[0].TitleStatus == test.wantState {
					if summaries[0].TitleGeneration != 2 {
						t.Fatalf("automatic title generation=%d, want 2", summaries[0].TitleGeneration)
					}
					if gateway.titles.Load() != 1 {
						t.Fatalf("automatic title requests = %d, want 1", gateway.titles.Load())
					}
					return
				}
				time.Sleep(5 * time.Millisecond)
			}
			summaries, _ := service.List(t.Context(), ThreadScope{})
			t.Fatalf("automatic title did not settle: summaries=%#v requests=%d titles=%d", summaries, gateway.requests.Load(), gateway.titles.Load())
		})
	}
}

func TestThreadServiceParentChildInventoryIsIsolated(t *testing.T) {
	gateway := newBlockingThreadGateway()
	_, service := testThreadService(t, gateway)
	parent, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create-parent"})
	if err != nil {
		t.Fatal(err)
	}
	child, err := service.Create(t.Context(), CreateThreadInput{ParentThreadID: parent.ThreadID, TaskName: "child", HostProfileRef: "default", RequestKey: "create-child"})
	if err != nil {
		t.Fatal(err)
	}
	children, err := service.List(t.Context(), ThreadScope{ParentID: &parent.ThreadID})
	if err != nil || len(children) != 1 || children[0].ID != child.ThreadID {
		t.Fatalf("children=%#v err=%v", children, err)
	}
	roots, err := service.List(t.Context(), ThreadScope{})
	if err != nil || len(roots) != 1 || roots[0].ID != parent.ThreadID {
		t.Fatalf("roots=%#v err=%v", roots, err)
	}
}

func TestThreadServiceApprovalRejectAndAcceptStayOnInteraction(t *testing.T) {
	gateway := newBlockingThreadGateway()
	_, typed := testThreadService(t, gateway)
	service := typed.(*threadRuntimeService)
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create-approval"})
	if err != nil {
		t.Fatal(err)
	}
	started, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "approve"}, RequestKey: "send-approval"})
	if err != nil {
		t.Fatal(err)
	}
	actor := service.runtime(created.ThreadID)
	var runID identity.RunID
	_ = actor.apply(t.Context(), func() error { runID = actor.state.runID; return nil })
	downstreamCalls := atomic.Int32{}
	gate := threadRuntimeEffectGate{service: service, downstream: EffectAuthorizationGateFunc(func(ctx context.Context, request EffectAuthorizationRequest, effect AuthorizedEffect) (EffectDispatchResult, error) {
		downstreamCalls.Add(1)
		return effect(ctx, EffectAuthorizationProof{EffectAttemptID: request.EffectAttemptID, ThreadID: request.ThreadID, TurnID: request.TurnID, RunID: request.RunID, ToolCallID: request.ToolCallID})
	})}
	dispatch := func(effectID string) <-chan error {
		done := make(chan error, 1)
		go func() {
			_, dispatchErr := gate.Dispatch(context.Background(), EffectAuthorizationRequest{
				EffectAttemptID: effectID, ThreadID: created.ThreadID, TurnID: started.TurnID, RunID: runID,
				ToolCallID: "call-" + effectID, ToolName: "write", Permission: tools.PermissionSpec{Mode: tools.PermissionAsk},
			}, func(context.Context, EffectAuthorizationProof) (EffectDispatchResult, error) {
				return EffectDispatchResult{}, nil
			})
			done <- dispatchErr
		}()
		return done
	}
	firstDone := dispatch("effect-reject")
	first := waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return len(view.Interactions) == 1 && !view.Interactions[0].Resolved
	})
	rejected := false
	_, err = service.Respond(t.Context(), RespondInput{
		ThreadID: created.ThreadID, InteractionID: first.Interactions[0].ID,
		Answers: []InteractionAnswer{{Approved: &rejected}}, RequestKey: "reject-effect",
	})
	if err != nil {
		t.Fatal(err)
	}
	if dispatchErr := <-firstDone; !errors.Is(dispatchErr, ErrEffectUnauthorized) {
		t.Fatalf("reject dispatch error=%v", dispatchErr)
	}
	if downstreamCalls.Load() != 0 {
		t.Fatal("rejected effect reached downstream")
	}
	secondDone := dispatch("effect-accept")
	second := waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return len(view.Interactions) == 2 && !view.Interactions[1].Resolved
	})
	approved := true
	_, err = service.Respond(t.Context(), RespondInput{
		ThreadID: created.ThreadID, InteractionID: second.Interactions[1].ID,
		Answers: []InteractionAnswer{{Approved: &approved}}, RequestKey: "accept-effect",
	})
	if err != nil {
		t.Fatal(err)
	}
	if dispatchErr := <-secondDone; dispatchErr != nil {
		t.Fatalf("accept dispatch error=%v", dispatchErr)
	}
	if downstreamCalls.Load() != 1 {
		t.Fatalf("downstream calls=%d, want 1", downstreamCalls.Load())
	}
	_, _ = service.Cancel(t.Context(), CancelInput{ThreadID: created.ThreadID, RequestKey: "cancel-approval"})
}

func TestThreadServiceApprovalSubscriptionPublishesOnlyCompleteActiveViews(t *testing.T) {
	gateway := newBlockingThreadGateway()
	_, typed := testThreadService(t, gateway)
	service := typed.(*threadRuntimeService)
	subscription, err := service.Subscribe(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(subscription.Close)
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create-approval-subscription"})
	if err != nil {
		t.Fatal(err)
	}
	started, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "approve"}, RequestKey: "send-approval-subscription"})
	if err != nil {
		t.Fatal(err)
	}
	actor := service.runtime(created.ThreadID)
	var runID identity.RunID
	_ = actor.apply(t.Context(), func() error { runID = actor.state.runID; return nil })
	gate := threadRuntimeEffectGate{service: service}
	done := make(chan error, 1)
	go func() {
		_, dispatchErr := gate.Dispatch(context.Background(), EffectAuthorizationRequest{
			EffectAttemptID: "effect-subscription", ThreadID: created.ThreadID, TurnID: started.TurnID, RunID: runID,
			ToolCallID: "call-subscription", ToolName: "write", Permission: tools.PermissionSpec{Mode: tools.PermissionAsk},
		}, func(context.Context, EffectAuthorizationProof) (EffectDispatchResult, error) {
			return EffectDispatchResult{}, nil
		})
		done <- dispatchErr
	}()

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	var waiting ThreadView
	for len(waiting.Interactions) == 0 {
		view, nextErr := subscription.Next(ctx)
		if nextErr != nil {
			t.Fatal(nextErr)
		}
		assertCompleteActiveThreadView(t, view)
		if view.ThreadID == created.ThreadID && threadRuntimeViewNeedsAttention(view) {
			waiting = view
		}
	}
	rejected := false
	responded, err := service.Respond(t.Context(), RespondInput{
		ThreadID: created.ThreadID, InteractionID: waiting.Interactions[0].ID,
		Answers: []InteractionAnswer{{Approved: &rejected}}, RequestKey: "reject-approval-subscription",
	})
	if err != nil {
		t.Fatal(err)
	}
	assertCompleteActiveThreadView(t, responded)
	if dispatchErr := <-done; !errors.Is(dispatchErr, ErrEffectUnauthorized) {
		t.Fatalf("dispatch error=%v", dispatchErr)
	}
	if _, err := service.Cancel(t.Context(), CancelInput{ThreadID: created.ThreadID, RequestKey: "cancel-approval-subscription"}); err != nil {
		t.Fatal(err)
	}
	for {
		view, nextErr := subscription.Next(ctx)
		if nextErr != nil {
			t.Fatal(nextErr)
		}
		assertCompleteActiveThreadView(t, view)
		if view.ThreadID == created.ThreadID && view.Activity == ThreadActivityIdle && view.LastOutcome != nil {
			return
		}
	}
}

func assertCompleteActiveThreadView(t *testing.T, view ThreadView) {
	t.Helper()
	needsAttention := threadRuntimeViewNeedsAttention(view)
	if view.Activity == ThreadActivityActive && (view.RunProgress == nil) != needsAttention {
		t.Fatalf("published active view has inconsistent progress and interaction state: %#v", view)
	}
	if view.Activity == ThreadActivityIdle && view.RunProgress != nil {
		t.Fatalf("published idle view has run progress: %#v", view)
	}
}

func TestThreadServiceInputSubscriptionPublishesOnlyCompleteActiveViews(t *testing.T) {
	gateway := florettest.NewScriptedGateway(
		provider.Identity{Provider: "test", Model: "input-subscription", StateCompatibilityKey: "test:input-subscription:v1"},
		provider.Capabilities{Reasoning: provider.ReasoningUnsupported},
		florettest.Step{Events: []provider.Event{
			{Type: provider.EventToolCalls, ToolCalls: []provider.ToolCall{{ID: "ask-subscription", Name: "ask_user", Args: `{"reason_code":"missing_external_input","required_from_user":["q"],"evidence_refs":[],"questions":[{"id":"q","header":"Question","question":"Continue?","response_mode":"write","is_secret":false}]}`}}},
			{Type: provider.EventDone, Reason: "tool_calls"},
		}},
		florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "continued"}, {Type: provider.EventDone, Reason: "stop"}}},
	)
	_, typed := testThreadService(t, gateway)
	service := typed.(*threadRuntimeService)
	subscription, err := service.Subscribe(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(subscription.Close)
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create-input-subscription"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "ask"}, RequestKey: "send-input-subscription"}); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	var waiting ThreadView
	for !threadRuntimeViewNeedsAttention(waiting) {
		view, nextErr := subscription.Next(ctx)
		if nextErr != nil {
			t.Fatal(nextErr)
		}
		assertCompleteActiveThreadView(t, view)
		if view.ThreadID == created.ThreadID && threadRuntimeViewNeedsAttention(view) {
			waiting = view
		}
	}
	responded, err := service.Respond(t.Context(), RespondInput{
		ThreadID: created.ThreadID, InteractionID: waiting.Interactions[0].ID,
		Answers: []InteractionAnswer{{Input: map[string]string{"q": "yes"}}}, RequestKey: "respond-input-subscription",
	})
	if err != nil {
		t.Fatal(err)
	}
	assertCompleteActiveThreadView(t, responded)
	for {
		view, nextErr := subscription.Next(ctx)
		if nextErr != nil {
			t.Fatal(nextErr)
		}
		assertCompleteActiveThreadView(t, view)
		if view.ThreadID == created.ThreadID && view.Activity == ThreadActivityIdle && view.LastOutcome != nil {
			return
		}
	}
}

func TestThreadServiceApprovalPresentsTerminalCommand(t *testing.T) {
	gateway := newBlockingThreadGateway()
	_, typed := testThreadService(t, gateway)
	service := typed.(*threadRuntimeService)
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create-terminal-approval"})
	if err != nil {
		t.Fatal(err)
	}
	started, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "run curl"}, RequestKey: "send-terminal-approval"})
	if err != nil {
		t.Fatal(err)
	}
	actor := service.runtime(created.ThreadID)
	var runID identity.RunID
	_ = actor.apply(t.Context(), func() error { runID = actor.state.runID; return nil })

	gate := threadRuntimeEffectGate{service: service}
	done := make(chan error, 1)
	go func() {
		_, dispatchErr := gate.Dispatch(context.Background(), EffectAuthorizationRequest{
			EffectAttemptID: "effect-terminal-command", ThreadID: created.ThreadID, TurnID: started.TurnID, RunID: runID,
			ToolCallID: "call-terminal-command", ToolName: "terminal.exec",
			Arguments: `{"command":"curl -s https://example.test","yield_ms":10000}`,
			Activity: &tools.ActivityPresentation{
				Label: "  Fetch example  ", Description: "  Download the example response.  ",
				Renderer: tools.ActivityRendererTerminal,
				Payload:  tools.TerminalActivityPayload{Command: "curl -s https://example.test"},
			},
			Effects: []tools.Effect{tools.EffectShell}, Permission: tools.PermissionSpec{Mode: tools.PermissionAsk},
		}, func(context.Context, EffectAuthorizationProof) (EffectDispatchResult, error) {
			return EffectDispatchResult{}, nil
		})
		done <- dispatchErr
	}()

	waiting := waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return len(view.Interactions) == 1 && view.Interactions[0].Kind == ThreadInteractionApproval && !view.Interactions[0].Resolved
	})
	approval := waiting.Interactions[0].Approval
	if approval == nil {
		t.Fatal("pending interaction has no approval presentation")
	}
	if approval.Label != "Fetch example" || approval.Description != "Download the example response." {
		t.Fatalf("approval activity copy=(%q, %q)", approval.Label, approval.Description)
	}
	if approval.Command != "curl -s https://example.test" || strings.Contains(approval.Command, `{"command"`) {
		t.Fatalf("approval command=%q", approval.Command)
	}
	rejected := false
	if _, err := service.Respond(t.Context(), RespondInput{
		ThreadID: created.ThreadID, InteractionID: waiting.Interactions[0].ID,
		Answers: []InteractionAnswer{{Approved: &rejected}}, RequestKey: "reject-terminal-approval",
	}); err != nil {
		t.Fatal(err)
	}
	if dispatchErr := <-done; !errors.Is(dispatchErr, ErrEffectUnauthorized) {
		t.Fatalf("dispatch error=%v", dispatchErr)
	}
}

func TestThreadServiceRespondResumesWaitingInput(t *testing.T) {
	gateway := florettest.NewScriptedGateway(
		provider.Identity{Provider: "test", Model: "scripted", StateCompatibilityKey: "test:scripted:v1"},
		provider.Capabilities{Reasoning: provider.ReasoningUnsupported},
		florettest.Step{Events: []provider.Event{
			{Type: provider.EventToolCalls, ToolCalls: []provider.ToolCall{{ID: "ask-1", Name: "ask_user", Args: `{"reason_code":"missing_external_input","required_from_user":["q"],"evidence_refs":[],"questions":[{"id":"q","header":"Question","question":"Continue?","response_mode":"write","is_secret":false}]}`}}},
			{Type: provider.EventDone, Reason: "tool_calls"},
		}},
		florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "continued"}, {Type: provider.EventDone, Reason: "stop"}}},
		florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "next answer"}, {Type: provider.EventDone, Reason: "stop"}}},
	)
	agent, err := NewAgent(config.AgentConfig{
		Profile: config.AgentProfile{ID: "test", Name: "Test"}, SystemPrompt: "Test.",
		Context: config.ContextPolicy{ContextWindowTokens: config.DefaultContextWindowTokens},
	}, gateway)
	if err != nil {
		t.Fatal(err)
	}
	host, err := Open(t.Context(), Options{Storage: storage.Memory()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = host.Shutdown(context.Background()) })
	service, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
	if err != nil {
		t.Fatal(err)
	}
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create-input-resume"})
	if err != nil {
		t.Fatal(err)
	}
	result, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "begin"}, RequestKey: "send-input-resume"})
	if err != nil || result.Activity != ThreadActivityActive {
		t.Fatalf("send=%#v err=%v", result, err)
	}
	waiting := waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return len(view.Interactions) == 1 && view.Interactions[0].Kind == ThreadInteractionInput && !view.Interactions[0].Resolved
	})
	waitResult, waitErr := service.(ThreadWaiter).WaitThreads(t.Context(), WaitThreadsInput{ThreadIDs: []identity.ThreadID{created.ThreadID}, Timeout: time.Minute})
	if waitErr != nil || waitResult.Reason != ThreadWaitAttentionRequired {
		t.Fatalf("wait=%#v err=%v", waitResult, waitErr)
	}
	assertOrderedThreadItems(t, waiting.Items, []orderedThreadItemExpectation{
		{kind: ThreadItemUser, text: "begin"},
		{kind: ThreadItemInteraction},
	})
	waitingPrefix := orderedThreadItemIdentity(waiting.Items)
	if input := waiting.Interactions[0].Input; input == nil || len(input.Questions) != 1 || input.Questions[0].Prompt != "Continue?" || input.Questions[0].Kind != "write" {
		t.Fatalf("waiting input presentation = %#v", input)
	}
	responded, err := service.Respond(t.Context(), RespondInput{
		ThreadID: created.ThreadID, InteractionID: waiting.Interactions[0].ID,
		Answers: []InteractionAnswer{{Input: map[string]string{"q": "yes"}}}, RequestKey: "respond-input-resume",
	})
	if err != nil || len(responded.Interactions) != 1 || !responded.Interactions[0].Resolved {
		t.Fatalf("respond=%#v err=%v", responded, err)
	}
	completed := waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return view.Activity == ThreadActivityIdle && view.LastOutcome != nil && *view.LastOutcome == TurnOutcomeCompleted
	})
	assertExactThreadItemIdentities(t, completed.Items)
	if completed.Failure != nil || completed.LastOutcome == nil || *completed.LastOutcome != TurnOutcomeCompleted {
		t.Fatalf("completed=%#v provider_requests=%d", completed, len(gateway.Requests()))
	}
	assertStableThreadItemPrefix(t, waitingPrefix, completed.Items)
	assertOrderedThreadItems(t, completed.Items, []orderedThreadItemExpectation{
		{kind: ThreadItemUser, text: "begin"},
		{kind: ThreadItemInteraction},
		{kind: ThreadItemAssistant, text: "continued"},
	})
	if completed.Items[1].Interaction == nil || !completed.Items[1].Interaction.Resolved {
		t.Fatalf("completed input interaction=%#v, want resolved in place", completed.Items[1].Interaction)
	}
	if requests := gateway.Requests(); len(requests) != 2 {
		t.Fatalf("provider requests=%d, want 2", len(requests))
	} else {
		messages := requests[1].Messages
		if len(messages) < 2 || messages[len(messages)-1].Role != provider.RoleTool || messages[len(messages)-1].ToolResult == nil || messages[len(messages)-1].ToolResult.ToolName != "ask_user" || !strings.Contains(messages[len(messages)-1].ToolResult.Text, `{"q":"yes"}`) {
			t.Fatalf("continuation answer is not the final provider message: %#v", messages)
		}
	}
	reader, ok := service.(ThreadContextReader)
	if !ok {
		t.Fatal("Host.ThreadService result does not expose ThreadContextReader")
	}
	contextSnapshot, err := reader.Context(t.Context(), created.ThreadID)
	if err != nil {
		t.Fatalf("read context after input resume: %v", err)
	}
	if contextSnapshot.Usage == nil || contextSnapshot.Usage.TurnID != completed.TurnID {
		t.Fatalf("context after input resume=%#v, want latest canonical usage for turn %q", contextSnapshot, completed.TurnID)
	}
	if _, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "next"}, RequestKey: "send-after-input-resume"}); err != nil {
		t.Fatal(err)
	}
	waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return view.Activity == ThreadActivityIdle && view.LastOutcome != nil && *view.LastOutcome == TurnOutcomeCompleted && view.TurnID != completed.TurnID
	})
	requests := gateway.Requests()
	if len(requests) != 3 {
		t.Fatalf("provider requests=%d, want 3", len(requests))
	}
	answerCount := 0
	for _, message := range requests[2].Messages {
		if message.ToolResult != nil && message.ToolResult.ToolName == "ask_user" && strings.Contains(message.ToolResult.Text, `"answers":{"q":"yes"}`) {
			answerCount++
		}
	}
	if answerCount != 1 {
		t.Fatalf("next turn saw canonical answer %d times: %#v", answerCount, requests[2].Messages)
	}
}

func TestThreadServiceFailedAskUserRecoversAfterRestartWithPairedHistory(t *testing.T) {
	path := t.TempDir() + "/failed-control-recovery.db"
	gateway := florettest.NewScriptedGateway(
		provider.Identity{Provider: "test", Model: "scripted", StateCompatibilityKey: "test:scripted:v1"},
		provider.Capabilities{Reasoning: provider.ReasoningUnsupported},
		florettest.Step{Events: []provider.Event{
			{Type: provider.EventToolCalls, ToolCalls: []provider.ToolCall{{ID: "invalid-ask", Name: "ask_user", Args: `{"required_from_user":"city"}`}}},
			{Type: provider.EventDone, Reason: "tool_calls"},
		}},
		florettest.Step{Events: []provider.Event{{Type: provider.EventToolCalls, ToolCalls: []provider.ToolCall{{ID: "invalid-ask-2", Name: "ask_user", Args: `{"required_from_user":"city"}`}}}, {Type: provider.EventDone, Reason: "tool_calls"}}},
		florettest.Step{Events: []provider.Event{{Type: provider.EventToolCalls, ToolCalls: []provider.ToolCall{{ID: "invalid-ask-3", Name: "ask_user", Args: `{"required_from_user":"city"}`}}}, {Type: provider.EventDone, Reason: "tool_calls"}}},
		florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "recovered"}, {Type: provider.EventDone, Reason: "stop"}}},
	)
	agent, err := NewAgent(config.AgentConfig{
		Profile: config.AgentProfile{ID: "test", Name: "Test"}, SystemPrompt: "Test.",
		Context: config.ContextPolicy{ContextWindowTokens: config.DefaultContextWindowTokens},
	}, gateway)
	if err != nil {
		t.Fatal(err)
	}
	firstHost, err := Open(t.Context(), Options{Storage: storage.SQLite(path)})
	if err != nil {
		t.Fatal(err)
	}
	firstService, err := firstHost.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
	if err != nil {
		t.Fatal(err)
	}
	created, err := firstService.Create(t.Context(), CreateThreadInput{RequestKey: "create-failed-control-recovery"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := firstService.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "begin"}, RequestKey: "send-invalid-control"}); err != nil {
		t.Fatal(err)
	}
	failed := waitThreadView(t, firstService, created.ThreadID, func(view ThreadView) bool {
		return view.Activity == ThreadActivityIdle && view.LastOutcome != nil
	})
	if *failed.LastOutcome != TurnOutcomeFailed || failed.Failure == nil || failed.Failure.Code != ThreadTurnFailureControlError || len(failed.Interactions) != 0 {
		t.Fatalf("failed view=%#v", failed)
	}
	encodedFailed, err := json.Marshal(failed)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(encodedFailed, []byte(`"questions":null`)) {
		t.Fatalf("failed view exposed null questions: %s", encodedFailed)
	}
	if err := firstHost.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}

	reopenedHost, err := Open(t.Context(), Options{Storage: storage.SQLite(path)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopenedHost.Shutdown(context.Background()) })
	reopenedService, err := reopenedHost.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := reopenedService.View(t.Context(), created.ThreadID)
	if err != nil || reopened.LastOutcome == nil || *reopened.LastOutcome != TurnOutcomeFailed || len(reopened.Interactions) != 0 {
		t.Fatalf("reopened failed view=%#v err=%v", reopened, err)
	}
	if _, err := reopenedService.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "continue"}, RequestKey: "send-after-failed-control"}); err != nil {
		t.Fatal(err)
	}
	completed := waitThreadView(t, reopenedService, created.ThreadID, func(view ThreadView) bool {
		return view.Activity == ThreadActivityIdle && view.LastOutcome != nil && view.TurnID != failed.TurnID
	})
	if *completed.LastOutcome != TurnOutcomeCompleted || completed.Failure != nil {
		t.Fatalf("recovered view=%#v", completed)
	}
	requests := gateway.Requests()
	if len(requests) != 4 {
		t.Fatalf("provider requests=%d, want 4", len(requests))
	}
	calls, results := 0, 0
	for _, message := range requests[3].Messages {
		for _, call := range message.ToolCalls {
			if call.ID == "invalid-ask" && call.Name == "ask_user" {
				calls++
			}
		}
		if message.ToolResult != nil && message.ToolResult.CallID == "invalid-ask" && message.ToolResult.ToolName == "ask_user" && strings.Contains(message.ToolResult.Text, "invalid arguments") {
			results++
		}
	}
	if calls != 1 || results != 1 {
		t.Fatalf("failed control provider pair=(calls:%d results:%d) messages=%#v", calls, results, requests[3].Messages)
	}
}

func TestThreadServiceSecretInputIsEphemeralAndCanonicallyRedacted(t *testing.T) {
	const secret = "secret-sentinel-never-persist"
	gateway := florettest.NewScriptedGateway(
		provider.Identity{Provider: "test", Model: "scripted", StateCompatibilityKey: "test:scripted:v1"},
		provider.Capabilities{Reasoning: provider.ReasoningUnsupported},
		florettest.Step{Events: []provider.Event{
			{Type: provider.EventToolCalls, ToolCalls: []provider.ToolCall{{ID: "ask-secret", Name: "ask_user", Args: `{"evidence_refs":[],"questions":[{"id":"token","header":"Token","question":"Enter token","response_mode":"write","is_secret":true}]}`}}},
			{Type: provider.EventDone, Reason: "tool_calls"},
		}},
		florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "used secret"}, {Type: provider.EventDone, Reason: "stop"}}},
	)
	recorder := &runtimeEventRecorder{}
	agent, err := NewAgent(config.AgentConfig{
		Profile: config.AgentProfile{ID: "test", Name: "Test"}, SystemPrompt: "Test.",
		Context: config.ContextPolicy{ContextWindowTokens: config.DefaultContextWindowTokens},
	}, gateway, WithAgentEventSink(recorder))
	if err != nil {
		t.Fatal(err)
	}
	host, err := Open(t.Context(), Options{Storage: storage.Memory()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = host.Shutdown(context.Background()) })
	service, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
	if err != nil {
		t.Fatal(err)
	}
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create-secret-input"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "begin"}, RequestKey: "send-secret-input"}); err != nil {
		t.Fatal(err)
	}
	waiting := waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return len(view.Interactions) == 1 && !view.Interactions[0].Resolved
	})
	if _, err := service.Respond(t.Context(), RespondInput{
		ThreadID: created.ThreadID, InteractionID: waiting.Interactions[0].ID,
		Answers: []InteractionAnswer{{Input: map[string]string{"token": secret}}}, RequestKey: "respond-secret-input",
	}); err != nil {
		t.Fatal(err)
	}
	waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return view.Activity == ThreadActivityIdle && view.LastOutcome != nil && *view.LastOutcome == TurnOutcomeCompleted
	})
	requests := gateway.Requests()
	if len(requests) != 2 {
		t.Fatalf("provider requests=%d, want 2", len(requests))
	}
	secretCount := 0
	redactedCount := 0
	for _, message := range requests[1].Messages {
		if strings.Contains(message.Text, secret) {
			secretCount++
		}
		if message.ToolResult != nil && strings.Contains(message.ToolResult.Text, `"secret_answers_redacted":true`) {
			redactedCount++
		}
	}
	if secretCount != 1 || redactedCount != 1 {
		t.Fatalf("continuation secret_count=%d redacted_count=%d messages=%#v", secretCount, redactedCount, requests[1].Messages)
	}
	entries, err := host.store.repo.Entries(t.Context(), created.ThreadID.String())
	if err != nil {
		t.Fatal(err)
	}
	segments, err := host.store.prompt.Segments(t.Context(), created.ThreadID.String(), "test", "scripted")
	if err != nil {
		t.Fatal(err)
	}
	requestCheckpoints, err := host.store.prompt.ProviderRequests(t.Context(), created.ThreadID.String())
	if err != nil {
		t.Fatal(err)
	}
	if len(requestCheckpoints) != 2 || !requestCheckpoints[1].HasEphemeralOverlay {
		t.Fatalf("secret continuation checkpoints=%#v", requestCheckpoints)
	}
	for name, value := range map[string]any{"journal": entries, "prompt_state": segments, "request_checkpoints": requestCheckpoints, "events": recorder.snapshot()} {
		encoded, marshalErr := json.Marshal(value)
		if marshalErr != nil {
			t.Fatal(marshalErr)
		}
		if bytes.Contains(encoded, []byte(secret)) {
			t.Fatalf("secret leaked into %s", name)
		}
	}
}

func TestThreadServiceMultipleAskUserResolutionsRemainTypedAndPaired(t *testing.T) {
	gateway := florettest.NewScriptedGateway(
		provider.Identity{Provider: "test", Model: "scripted", StateCompatibilityKey: "test:scripted:v1"},
		provider.Capabilities{Reasoning: provider.ReasoningUnsupported},
		florettest.Step{Events: []provider.Event{
			{Type: provider.EventToolCalls, ToolCalls: []provider.ToolCall{{ID: "ask-first", Name: "ask_user", Args: `{"reason_code":"missing_external_input","required_from_user":["first"],"evidence_refs":[],"questions":[{"id":"first","header":"First","question":"First answer?","response_mode":"write","is_secret":false}]}`}}},
			{Type: provider.EventDone, Reason: "tool_calls"},
		}},
		florettest.Step{Events: []provider.Event{
			{Type: provider.EventToolCalls, ToolCalls: []provider.ToolCall{{ID: "ask-second", Name: "ask_user", Args: `{"reason_code":"missing_external_input","required_from_user":["second"],"evidence_refs":[],"questions":[{"id":"second","header":"Second","question":"Second answer?","response_mode":"write","is_secret":false}]}`}}},
			{Type: provider.EventDone, Reason: "tool_calls"},
		}},
		florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "complete"}, {Type: provider.EventDone, Reason: "stop"}}},
		florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "next"}, {Type: provider.EventDone, Reason: "stop"}}},
	)
	_, service := testThreadService(t, gateway)
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create-multiple-input"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "begin"}, RequestKey: "send-multiple-input"}); err != nil {
		t.Fatal(err)
	}
	first := waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return len(view.Interactions) == 1 && !view.Interactions[0].Resolved
	})
	if _, err := service.Respond(t.Context(), RespondInput{ThreadID: created.ThreadID, InteractionID: first.Interactions[0].ID, Answers: []InteractionAnswer{{Input: map[string]string{"first": "one"}}}, RequestKey: "respond-first"}); err != nil {
		t.Fatal(err)
	}
	second := waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return len(view.Interactions) == 2 && view.Interactions[0].Resolved && !view.Interactions[1].Resolved
	})
	if _, err := service.Respond(t.Context(), RespondInput{ThreadID: created.ThreadID, InteractionID: second.Interactions[1].ID, Answers: []InteractionAnswer{{Input: map[string]string{"second": "two"}}}, RequestKey: "respond-second"}); err != nil {
		t.Fatal(err)
	}
	completed := waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return view.Activity == ThreadActivityIdle && view.LastOutcome != nil && *view.LastOutcome == TurnOutcomeCompleted
	})
	if _, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "next"}, RequestKey: "send-after-multiple-input"}); err != nil {
		t.Fatal(err)
	}
	waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return view.Activity == ThreadActivityIdle && view.TurnID != completed.TurnID
	})
	requests := gateway.Requests()
	if len(requests) != 4 {
		t.Fatalf("provider requests=%d, want 4", len(requests))
	}
	for requestIndex, wantPairs := range []int{0, 1, 2, 2} {
		calls := 0
		results := 0
		for _, message := range requests[requestIndex].Messages {
			for _, call := range message.ToolCalls {
				if call.Name == "ask_user" {
					calls++
				}
			}
			if message.ToolResult != nil && message.ToolResult.ToolName == "ask_user" {
				results++
			}
			if message.Role == provider.RoleUser && strings.Contains(message.Text, "interaction_response") {
				t.Fatalf("request %d textified interaction response: %#v", requestIndex, message)
			}
		}
		if calls != wantPairs || results != wantPairs {
			t.Fatalf("request %d ask_user calls=%d results=%d, want %d pairs: %#v", requestIndex, calls, results, wantPairs, requests[requestIndex].Messages)
		}
	}
}

func TestThreadServiceUnavailableToolHistoryRemainsAppendOnlyAcrossTurns(t *testing.T) {
	gateway := florettest.NewScriptedGateway(
		provider.Identity{Provider: "test", Model: "scripted", StateCompatibilityKey: "test:scripted:v1"},
		provider.Capabilities{Reasoning: provider.ReasoningUnsupported},
		florettest.Step{Events: []provider.Event{
			{Type: provider.EventToolCalls, ToolCalls: []provider.ToolCall{{ID: "retired-call", Name: "retired_tool", Args: `{"secret":"must-not-render"}`}}},
			{Type: provider.EventDone, Reason: "tool_calls"},
		}},
		florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "recovered"}, {Type: provider.EventDone, Reason: "stop"}}},
		florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "continued"}, {Type: provider.EventDone, Reason: "stop"}}},
	)
	_, service := testThreadService(t, gateway)
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create-unavailable-history"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "use the retired tool"}, RequestKey: "send-unavailable-history"}); err != nil {
		t.Fatal(err)
	}
	first := waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return view.Activity == ThreadActivityIdle && view.LastOutcome != nil
	})
	if first.LastOutcome == nil || *first.LastOutcome != TurnOutcomeCompleted {
		t.Fatalf("first turn=%#v", first)
	}
	if _, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "continue"}, RequestKey: "send-after-unavailable-history"}); err != nil {
		t.Fatal(err)
	}
	second := waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return view.Activity == ThreadActivityIdle && view.LastOutcome != nil && view.TurnID != first.TurnID
	})
	if second.LastOutcome == nil || *second.LastOutcome != TurnOutcomeCompleted || second.Failure != nil {
		t.Fatalf("second turn=%#v", second)
	}
	requests := gateway.Requests()
	if len(requests) != 3 {
		t.Fatalf("provider requests=%d, want 3", len(requests))
	}
	retiredCalls := 0
	retiredResults := 0
	for _, message := range requests[2].Messages {
		for _, call := range message.ToolCalls {
			if call.Name == "retired_tool" && call.ID == "retired-call" {
				retiredCalls++
			}
		}
		if message.ToolResult != nil && message.ToolResult.ToolName == "retired_tool" && message.ToolResult.CallID == "retired-call" && strings.Contains(message.ToolResult.Text, "unavailable in the current version") {
			retiredResults++
		}
	}
	if retiredCalls != 1 || retiredResults != 1 {
		t.Fatalf("historical unavailable tool pair=(calls:%d results:%d) messages=%#v", retiredCalls, retiredResults, requests[2].Messages)
	}
	if slices.ContainsFunc(requests[2].Tools, func(definition tools.ToolDefinition) bool { return definition.Name == "retired_tool" }) {
		t.Fatalf("removed tool definition was restored: %#v", requests[2].Tools)
	}
}

func TestThreadServiceRespondPublishesNewRunProgressAndLiveContinuation(t *testing.T) {
	gateway := newContinuationLiveGateway()
	agent, err := NewAgent(config.AgentConfig{
		Profile: config.AgentProfile{ID: "test", Name: "Test"}, SystemPrompt: "Test.",
		Context: config.ContextPolicy{ContextWindowTokens: config.DefaultContextWindowTokens},
	}, gateway)
	if err != nil {
		t.Fatal(err)
	}
	var factoryMu sync.Mutex
	var factoryRequests []AgentRequest
	host, err := Open(t.Context(), Options{Storage: storage.Memory()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = host.Shutdown(context.Background()) })
	service, err := host.ThreadService(AgentFactoryFunc(func(_ context.Context, request AgentRequest) (*Agent, error) {
		factoryMu.Lock()
		factoryRequests = append(factoryRequests, request)
		factoryMu.Unlock()
		return agent, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create-live-input-resume"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "begin"}, RequestKey: "send-live-input-resume"}); err != nil {
		t.Fatal(err)
	}
	waiting := waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return len(view.Interactions) == 1 && view.Interactions[0].Kind == ThreadInteractionInput && !view.Interactions[0].Resolved
	})
	waitingRunID := waiting.RunID
	subscription, err := service.Subscribe(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(subscription.Close)
	if _, err := service.Respond(t.Context(), RespondInput{
		ThreadID: created.ThreadID, InteractionID: waiting.Interactions[0].ID,
		Answers: []InteractionAnswer{{Input: map[string]string{"q": "yes"}}}, RequestKey: "respond-live-input-resume",
	}); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	resolvedSeen := false
	preparingSeen := false
	waitingResponseSeen := false
	var continuationRunID identity.RunID
	for !waitingResponseSeen {
		view, nextErr := subscription.Next(ctx)
		if nextErr != nil {
			current, _ := service.View(t.Context(), created.ThreadID)
			t.Fatalf("waiting for continuation progress: %v current=%#v resolved=%t preparing=%t", nextErr, current, resolvedSeen, preparingSeen)
		}
		if view.ThreadID != created.ThreadID {
			continue
		}
		if len(view.Interactions) == 1 && view.Interactions[0].Resolved {
			resolvedSeen = true
		}
		if view.RunID != "" && view.RunID != waitingRunID && view.RunProgress != nil {
			continuationRunID = view.RunID
			switch view.RunProgress.Phase {
			case ThreadRunPhasePreparing:
				if !resolvedSeen {
					t.Fatal("new Run preparing was published before the interaction resolution")
				}
				preparingSeen = true
			case ThreadRunPhaseWaitingResponse:
				if !preparingSeen {
					t.Fatal("waiting_response was published before preparing")
				}
				waitingResponseSeen = true
			}
		}
	}
	if continuationRunID == "" {
		t.Fatal("continuation RunID was not published")
	}
	select {
	case <-gateway.secondStarted:
	case <-ctx.Done():
		t.Fatal("continuation provider request did not start")
	}

	close(gateway.allowFirstReasoning)
	firstReasoning := waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return view.RunID == continuationRunID && view.RunProgress != nil && view.RunProgress.Phase == ThreadRunPhaseStreaming &&
			len(view.Items) > 0 && view.Items[len(view.Items)-1].Kind == ThreadItemThinking && view.Items[len(view.Items)-1].Text == "reasoning-1"
	})
	if !firstReasoning.Items[len(firstReasoning.Items)-1].Live {
		t.Fatalf("first reasoning item is not live: %#v", firstReasoning.Items)
	}
	close(gateway.allowSecondReasoning)
	waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return len(view.Items) > 0 && view.Items[len(view.Items)-1].Kind == ThreadItemThinking && view.Items[len(view.Items)-1].Text == "reasoning-1reasoning-2"
	})
	close(gateway.allowFirstAssistant)
	waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return len(view.Items) > 0 && view.Items[len(view.Items)-1].Kind == ThreadItemAssistant && view.Items[len(view.Items)-1].Text == "answer-1" && view.Items[len(view.Items)-1].Live
	})
	close(gateway.allowSecondAssistant)
	completed := waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return view.Activity == ThreadActivityIdle && view.LastOutcome != nil && *view.LastOutcome == TurnOutcomeCompleted
	})
	if completed.RunProgress != nil || !slices.ContainsFunc(completed.Items, func(item ThreadItem) bool {
		return item.Kind == ThreadItemThinking && item.Text == "reasoning-1reasoning-2" && !item.Live
	}) || !slices.ContainsFunc(completed.Items, func(item ThreadItem) bool {
		return item.Kind == ThreadItemAssistant && item.Text == "answer-1answer-2" && !item.Live
	}) {
		t.Fatalf("terminal canonical content does not match live content: %#v", completed)
	}
	factoryMu.Lock()
	requests := append([]AgentRequest(nil), factoryRequests...)
	factoryMu.Unlock()
	if len(requests) != 2 || requests[1].CanonicalTurnInput.Text != "begin" || requests[1].Input.Text == "begin" {
		t.Fatalf("continuation agent requests = %#v", requests)
	}
}

type effectCommitFaultRepo struct {
	*internalstorage.BackendKernel
	fault  string
	writes atomic.Int32
}

func (repo *effectCommitFaultRepo) FinishEffectDispatch(ctx context.Context, request sessiontree.FinishEffectDispatchRequest) (sessiontree.FinishEffectDispatchResult, error) {
	attempt := repo.writes.Add(1)
	if repo.fault == "persistent" || repo.fault == "before_commit" && attempt == 1 {
		return sessiontree.FinishEffectDispatchResult{}, errors.New("injected storage failure")
	}
	result, err := repo.BackendKernel.FinishEffectDispatch(ctx, request)
	if err == nil && repo.fault == "lost_receipt" && attempt == 1 {
		return sessiontree.FinishEffectDispatchResult{}, errors.New("injected lost receipt")
	}
	return result, err
}

func TestThreadServiceApprovedEffectCommitsCanonicalResult(t *testing.T) {
	for _, fault := range []string{"none", "before_commit", "lost_receipt", "persistent"} {
		t.Run(fault, func(t *testing.T) { testApprovedEffectCommit(t, fault) })
	}
}

func testApprovedEffectCommit(t *testing.T, fault string) {
	gateway := florettest.NewScriptedGateway(
		provider.Identity{Provider: "test", Model: "scripted", StateCompatibilityKey: "test:scripted:v1"},
		provider.Capabilities{Reasoning: provider.ReasoningUnsupported},
		florettest.Step{Events: []provider.Event{
			{Type: provider.EventToolCalls, ToolCalls: []provider.ToolCall{{ID: "shell-1", Name: "shell", Args: `{"command":"printf accepted"}`}}},
			{Type: provider.EventDone, Reason: "tool_calls"},
		}},
		florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "continued"}, {Type: provider.EventDone, Reason: "stop"}}},
	)
	exitCode := 0
	var executions atomic.Int32
	effectTool := tools.Define[map[string]string](
		tools.Definition{
			Name: "shell", InputSchema: tools.StrictObject(map[string]any{"command": tools.String("command")}, []string{"command"}),
			Effects: []tools.Effect{tools.EffectShell}, Permission: tools.PermissionSpec{Mode: tools.PermissionAsk},
			OutputPolicy: tools.OutputPolicy{VisibleMaxBytes: 8, Strategy: tools.OutputTail, PreserveFull: true, PreserveFullSet: true},
			Activity: func(inv tools.Invocation[any]) (*tools.ActivityPresentation, error) {
				args, _ := inv.Args.(map[string]string)
				return &tools.ActivityPresentation{Label: "Shell command", Renderer: tools.ActivityRendererTerminal, Payload: tools.TerminalActivityPayload{Command: args["command"]}}, nil
			},
		},
		nil, nil,
		func(context.Context, tools.Invocation[map[string]string]) (tools.Result, error) {
			executions.Add(1)
			return tools.Result{
				Text: "FLOWER_APPROVAL_ACCEPTED",
				Activity: &tools.ActivityPresentation{Label: "Shell command", Renderer: tools.ActivityRendererTerminal, Payload: tools.TerminalActivityPayload{
					Status: string(observation.ActivityStatusSuccess), Stdout: "FLOWER_APPROVAL_ACCEPTED", ExitCode: &exitCode,
				}},
			}, nil
		},
	)
	agent, err := testAgent(gateway,
		WithAgentTools(effectTool),
		WithAgentEffectAuthorization(EffectAuthorizationGateFunc(func(ctx context.Context, request EffectAuthorizationRequest, effect AuthorizedEffect) (EffectDispatchResult, error) {
			return effect(ctx, EffectAuthorizationProof{
				EffectAttemptID: request.EffectAttemptID, RequestFingerprint: request.RequestFingerprint,
				ThreadID: request.ThreadID, TurnID: request.TurnID, RunID: request.RunID, ToolCallID: request.ToolCallID,
				PolicyRevision: "test-policy", AuditReference: "test-audit", AuditHash: "test-audit-hash", AuthorizedAt: time.Now().UTC(),
			})
		})),
	)
	if err != nil {
		t.Fatal(err)
	}
	host, err := Open(t.Context(), Options{Storage: storage.Memory()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = host.Shutdown(context.Background()) })
	faults := &effectCommitFaultRepo{BackendKernel: host.store.repo.(*internalstorage.BackendKernel), fault: fault}
	host.store.repo = faults
	service, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
	if err != nil {
		t.Fatal(err)
	}
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create-effect-finalization"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "run shell"}, RequestKey: "send-effect-finalization"}); err != nil {
		t.Fatal(err)
	}
	waiting := waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return len(view.Interactions) == 1 && view.Interactions[0].Kind == ThreadInteractionApproval && !view.Interactions[0].Resolved
	})
	approved := true
	if _, err := service.Respond(t.Context(), RespondInput{
		ThreadID: created.ThreadID, InteractionID: waiting.Interactions[0].ID,
		Answers: []InteractionAnswer{{Approved: &approved}}, RequestKey: "approve-effect-finalization",
	}); err != nil {
		t.Fatal(err)
	}
	completed := waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return view.Activity == ThreadActivityIdle && view.LastOutcome != nil
	})
	if executions.Load() != 1 {
		t.Fatalf("executions = %d", executions.Load())
	}
	if fault == "persistent" {
		if faults.writes.Load() != 2 || completed.Failure == nil || completed.Failure.Code != ThreadTurnFailureEffectOutcomeUnknown || len(gateway.Requests()) != 1 {
			t.Fatalf("persistent failure: writes=%d failure=%+v requests=%d", faults.writes.Load(), completed.Failure, len(gateway.Requests()))
		}
		return
	}
	wantWrites := int32(2)
	if fault == "none" {
		wantWrites = 1
	}
	if len(gateway.Requests()) != 2 || faults.writes.Load() != wantWrites {
		t.Fatalf("requests=%d writes=%d failure=%+v", len(gateway.Requests()), faults.writes.Load(), completed.Failure)
	}
	modelResults := 0
	for _, message := range gateway.Requests()[1].Messages {
		if result := message.ToolResult; result != nil && result.CallID == "shell-1" && result.ToolName == "shell" && result.Text != "" {
			modelResults++
		}
	}
	if modelResults != 1 {
		t.Fatalf("model results = %d", modelResults)
	}
	entries, err := faults.Entries(t.Context(), created.ThreadID.String())
	if err != nil {
		t.Fatal(err)
	}
	var results int
	for _, entry := range entries {
		if entry.Type == sessiontree.EntryToolResult && entry.Message.ToolCallID == "shell-1" {
			results++
		}
	}
	if results != 1 {
		t.Fatalf("canonical results = %d", results)
	}
	if completed.Failure != nil || *completed.LastOutcome != TurnOutcomeCompleted {
		t.Fatalf("completed=%#v", completed)
	}
	for _, item := range completed.Items {
		if item.Kind == ThreadItemTool && item.Activity != nil && item.Activity.ToolID == "shell-1" {
			if item.Activity.Status != observation.ActivityStatusSuccess || item.Activity.Presentation == nil {
				t.Fatalf("tool activity=%#v", item.Activity)
			}
			return
		}
	}
	t.Fatalf("canonical tool result missing: %#v", completed.Items)
}

func TestThreadServiceRemovesSchemaCorrectionFromTerminalPresentation(t *testing.T) {
	path := t.TempDir() + "/schema-correction-presentation.db"
	gateway := florettest.NewScriptedGateway(
		provider.Identity{Provider: "test", Model: "scripted", StateCompatibilityKey: "test:scripted:v1"},
		provider.Capabilities{Reasoning: provider.ReasoningUnsupported},
		florettest.Step{Events: []provider.Event{
			{Type: provider.EventToolCalls, ToolCalls: []provider.ToolCall{{ID: "invalid-read-1", Name: "terminal.read", Args: `{"process_id":"proc-1","after_seq":0}`}}},
			{Type: provider.EventDone, Reason: "tool_calls"},
		}},
		florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "recovered"}, {Type: provider.EventDone, Reason: "stop"}}},
	)
	var called atomic.Bool
	invalidTool := tools.Define[map[string]any](
		tools.Definition{
			Name: "terminal.read",
			InputSchema: tools.StrictObject(map[string]any{
				"process_id":  tools.String("process id"),
				"description": tools.String("description"),
				"after_seq":   map[string]any{"type": "integer", "minimum": 0},
			}, []string{"process_id", "description", "after_seq"}),
			ReadOnly:   true,
			Permission: tools.PermissionSpec{Mode: tools.PermissionAllow},
			InvalidActivity: func(tools.Invocation[map[string]any]) (*tools.ActivityPresentation, error) {
				return &tools.ActivityPresentation{Label: "Read terminal output", Renderer: tools.ActivityRendererStructured}, nil
			},
		},
		nil,
		nil,
		func(context.Context, tools.Invocation[map[string]any]) (tools.Result, error) {
			called.Store(true)
			return tools.Result{Text: "unexpected"}, nil
		},
	)
	agent, err := testAgent(gateway, WithAgentTools(invalidTool))
	if err != nil {
		t.Fatal(err)
	}
	host, err := Open(t.Context(), Options{Storage: storage.SQLite(path)})
	if err != nil {
		t.Fatal(err)
	}
	service, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
	if err != nil {
		t.Fatal(err)
	}
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create-schema-correction"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "read terminal"}, RequestKey: "send-schema-correction"}); err != nil {
		t.Fatal(err)
	}
	completed := waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return view.Activity == ThreadActivityIdle && view.LastOutcome != nil
	})
	if called.Load() {
		t.Fatal("schema-invalid tool handler ran")
	}
	assertOrderedThreadItems(t, completed.Items, []orderedThreadItemExpectation{
		{kind: ThreadItemUser, text: "read terminal"},
		{kind: ThreadItemAssistant, text: "recovered"},
	})
	for _, item := range completed.Items {
		if item.Live || item.Kind == ThreadItemTool {
			t.Fatalf("terminal presentation retained schema correction: %#v", completed.Items)
		}
	}
	if err := host.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}

	reopenedHost, err := Open(t.Context(), Options{Storage: storage.SQLite(path)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopenedHost.Shutdown(context.Background()) })
	reopenedService, err := reopenedHost.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := reopenedService.View(t.Context(), created.ThreadID)
	if err != nil {
		t.Fatal(err)
	}
	assertOrderedThreadItems(t, reopened.Items, []orderedThreadItemExpectation{
		{kind: ThreadItemUser, text: "read terminal"},
		{kind: ThreadItemAssistant, text: "recovered"},
	})
}

func TestThreadServiceProjectsMixedSchemaCorrectionBatchWithVisibleCardinality(t *testing.T) {
	path := t.TempDir() + "/mixed-schema-correction.db"
	gateway := florettest.NewScriptedGateway(
		provider.Identity{Provider: "test", Model: "scripted", StateCompatibilityKey: "test:scripted:v1"},
		provider.Capabilities{Reasoning: provider.ReasoningUnsupported},
		florettest.Step{Events: []provider.Event{
			{Type: provider.EventToolCalls, ToolCalls: []provider.ToolCall{
				{ID: "invalid-read-1", Name: "terminal.read", Args: `{"process_id":"proc-1","after_seq":0}`},
				{ID: "visible-read-1", Name: "terminal.read", Args: `{"process_id":"proc-1","description":"first","after_seq":0}`},
				{ID: "invalid-read-2", Name: "terminal.read", Args: `{"process_id":"proc-2","after_seq":0}`},
				{ID: "visible-read-2", Name: "terminal.read", Args: `{"process_id":"proc-2","description":"second","after_seq":0}`},
			}},
			{Type: provider.EventDone, Reason: "tool_calls"},
		}},
		florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "recovered"}, {Type: provider.EventDone, Reason: "stop"}}},
	)
	var calls atomic.Int32
	terminalRead := tools.Define[map[string]any](
		tools.Definition{
			Name: "terminal.read",
			InputSchema: tools.StrictObject(map[string]any{
				"process_id":  tools.String("process id"),
				"description": tools.String("description"),
				"after_seq":   map[string]any{"type": "integer", "minimum": 0},
			}, []string{"process_id", "description", "after_seq"}),
			ReadOnly:   true,
			Permission: tools.PermissionSpec{Mode: tools.PermissionAllow},
			InvalidActivity: func(tools.Invocation[map[string]any]) (*tools.ActivityPresentation, error) {
				return &tools.ActivityPresentation{Label: "Read terminal output", Renderer: tools.ActivityRendererStructured}, nil
			},
		},
		nil,
		nil,
		func(context.Context, tools.Invocation[map[string]any]) (tools.Result, error) {
			calls.Add(1)
			return tools.Result{Text: "output"}, nil
		},
	)
	recorder := &runtimeEventRecorder{}
	agent, err := testAgent(
		gateway,
		WithAgentTools(terminalRead),
		WithAgentEventSink(recorder),
		WithAgentEffectAuthorization(EffectAuthorizationGateFunc(func(ctx context.Context, request EffectAuthorizationRequest, effect AuthorizedEffect) (EffectDispatchResult, error) {
			return effect(ctx, EffectAuthorizationProof{
				EffectAttemptID:    request.EffectAttemptID,
				RequestFingerprint: request.RequestFingerprint,
				ThreadID:           request.ThreadID,
				TurnID:             request.TurnID,
				RunID:              request.RunID,
				ToolCallID:         request.ToolCallID,
				PolicyRevision:     "test-policy",
				AuditReference:     "test-audit",
				AuditHash:          "test-audit-hash",
				AuthorizedAt:       time.Now().UTC(),
			})
		})),
	)
	if err != nil {
		t.Fatal(err)
	}
	host, err := Open(t.Context(), Options{Storage: storage.SQLite(path)})
	if err != nil {
		t.Fatal(err)
	}
	service, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
	if err != nil {
		t.Fatal(err)
	}
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create-mixed-schema-correction"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "read terminals"}, RequestKey: "send-mixed-schema-correction"}); err != nil {
		t.Fatal(err)
	}
	completed := waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return view.Activity == ThreadActivityIdle && view.LastOutcome != nil
	})
	if completed.Failure != nil || *completed.LastOutcome != TurnOutcomeCompleted {
		t.Fatalf("completed=%#v", completed)
	}
	if calls.Load() != 2 {
		t.Fatalf("visible tool executions=%d, want 2", calls.Load())
	}
	assertOrderedThreadItems(t, completed.Items, []orderedThreadItemExpectation{
		{kind: ThreadItemUser, text: "read terminals"},
		{kind: ThreadItemTool, toolID: "visible-read-1"},
		{kind: ThreadItemTool, toolID: "visible-read-2"},
		{kind: ThreadItemAssistant, text: "recovered"},
	})
	for _, event := range recorder.snapshot() {
		if event.Type != observation.EventTypeToolCall && event.Type != observation.EventTypeToolResult {
			continue
		}
		if event.ToolID == "invalid-read-1" || event.ToolID == "invalid-read-2" {
			if event.Metadata["tool_validation_error"] != true || event.Activity != nil {
				t.Fatalf("validation event lacks its presentation marker: %#v", event)
			}
			continue
		}
		if event.ToolID != "visible-read-1" && event.ToolID != "visible-read-2" {
			continue
		}
		wantIndex := 1
		if event.ToolID == "visible-read-2" {
			wantIndex = 3
		}
		if event.Metadata["batch_index"] != wantIndex || event.Metadata["batch_size"] != 4 {
			t.Fatalf("event batch metadata=%#v for %s", event.Metadata, event.ToolID)
		}
	}
	if err := host.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}

	reopenedHost, err := Open(t.Context(), Options{Storage: storage.SQLite(path)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopenedHost.Shutdown(context.Background()) })
	reopenedService, err := reopenedHost.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := reopenedService.View(t.Context(), created.ThreadID)
	if err != nil || reopened.LastOutcome == nil || *reopened.LastOutcome != TurnOutcomeCompleted {
		t.Fatalf("reopened=%#v err=%v", reopened, err)
	}
	assertOrderedThreadItems(t, reopened.Items, []orderedThreadItemExpectation{
		{kind: ThreadItemUser, text: "read terminals"},
		{kind: ThreadItemTool, toolID: "visible-read-1"},
		{kind: ThreadItemTool, toolID: "visible-read-2"},
		{kind: ThreadItemAssistant, text: "recovered"},
	})
}

func TestThreadServiceSettlesTerminalOutputFromCanonicalSegments(t *testing.T) {
	t.Run("single step", func(t *testing.T) {
		gateway := florettest.NewScriptedGateway(
			provider.Identity{Provider: "test", Model: "scripted", StateCompatibilityKey: "test:scripted:v1"},
			provider.Capabilities{Reasoning: provider.ReasoningUnsupported},
			florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "one reply"}, {Type: provider.EventDone, Reason: "stop"}}},
		)
		agent, err := testAgent(gateway)
		if err != nil {
			t.Fatal(err)
		}
		_, service := testThreadServiceWithAgent(t, agent)
		created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create-terminal-single"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "reply"}, RequestKey: "send-terminal-single"}); err != nil {
			t.Fatal(err)
		}
		completed := waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
			return view.Activity == ThreadActivityIdle && view.LastOutcome != nil
		})
		assertOrderedThreadItems(t, completed.Items, []orderedThreadItemExpectation{
			{kind: ThreadItemUser, text: "reply"},
			{kind: ThreadItemAssistant, text: "one reply"},
		})
		assertNoLiveThreadItems(t, completed.Items)
	})

	t.Run("multiple steps preserve assistant segments", func(t *testing.T) {
		gateway := florettest.NewScriptedGateway(
			provider.Identity{Provider: "test", Model: "scripted", StateCompatibilityKey: "test:scripted:v1"},
			provider.Capabilities{Reasoning: provider.ReasoningUnsupported},
			florettest.Step{Events: []provider.Event{
				{Type: provider.EventDelta, Text: "progress"},
				{Type: provider.EventTruncated, Reason: "length"},
			}},
			florettest.Step{Events: []provider.Event{{Type: provider.EventReasoning, Text: "thinking-2"}, {Type: provider.EventDelta, Text: "final"}, {Type: provider.EventDone, Reason: "stop"}}},
		)
		agent, err := testAgent(gateway)
		if err != nil {
			t.Fatal(err)
		}
		_, service := testThreadServiceWithAgent(t, agent)
		created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create-terminal-multiple"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "run"}, RequestKey: "send-terminal-multiple"}); err != nil {
			t.Fatal(err)
		}
		completed := waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
			return view.Activity == ThreadActivityIdle && view.LastOutcome != nil && len(view.Items) == 4
		})
		assertOrderedThreadItems(t, completed.Items, []orderedThreadItemExpectation{
			{kind: ThreadItemUser, text: "run"},
			{kind: ThreadItemAssistant, text: "progress"},
			{kind: ThreadItemThinking, text: "thinking-2"},
			{kind: ThreadItemAssistant, text: "final"},
		})
		assertNoLiveThreadItems(t, completed.Items)
		for _, item := range completed.Items {
			if item.Kind == ThreadItemAssistant && strings.Contains(item.Text, "progressfinal") {
				t.Fatalf("run aggregate was appended as a display item: %#v", completed.Items)
			}
		}
	})
}

func TestReconcileCanonicalThreadItemsUsesTerminalJournalAuthority(t *testing.T) {
	current := []ThreadItem{
		{ID: "assistant:turn-a:1", TurnID: "turn-a", Ordinal: 1, Kind: ThreadItemAssistant, Text: "stream draft", Live: true},
		{ID: "assistant:turn-a:2", TurnID: "turn-a", Ordinal: 2, Kind: ThreadItemAssistant, Text: "stream draft", Live: true},
		{ID: "assistant:turn-a:3", TurnID: "turn-a", Ordinal: 3, Kind: ThreadItemAssistant, Text: "aggregate copy", Live: false},
	}
	canonical := []ThreadItem{
		{ID: "assistant:turn-a:1", TurnID: "turn-a", Ordinal: 1, Kind: ThreadItemAssistant, Text: "canonical first"},
		{ID: "assistant:turn-a:2", TurnID: "turn-a", Ordinal: 2, Kind: ThreadItemAssistant, Text: "canonical first"},
	}

	terminal, ok := reconcileCanonicalThreadItems(current, canonical, true, nil, false)
	if !ok {
		t.Fatal("terminal reconciliation rejected canonical items")
	}
	assertOrderedThreadItems(t, terminal, []orderedThreadItemExpectation{
		{kind: ThreadItemAssistant, text: "canonical first"},
		{kind: ThreadItemAssistant, text: "canonical first"},
	})
	if terminal[0].ID == terminal[1].ID {
		t.Fatalf("distinct canonical IDs were merged: %#v", terminal)
	}

	active, ok := reconcileCanonicalThreadItems(current[:1], canonical[:1], false, nil, false)
	if !ok || len(active) != 1 || active[0].Text != "canonical first" || active[0].Live {
		t.Fatalf("active reconciliation overrode canonical text: %#v, ok=%v", active, ok)
	}
}

func TestHasTerminalPresentationRejectsUserOnlyTurn(t *testing.T) {
	turnID := identity.TurnID("turn-empty-terminal")
	items := []ThreadItem{{
		ID: "user:request", TurnID: turnID, Kind: ThreadItemUser, Text: "hello",
	}}
	if hasTerminalPresentation(items, turnID) {
		t.Fatal("user-only turn must not be treated as a visible terminal response")
	}
	items = append(items, ThreadItem{
		ID: "assistant:response", TurnID: turnID, Kind: ThreadItemAssistant, Text: "answer",
	})
	if !hasTerminalPresentation(items, turnID) {
		t.Fatal("assistant output must satisfy terminal presentation")
	}
}

func TestThreadRuntimeItemsMergeCanonicalToolPresentation(t *testing.T) {
	turnID := identity.TurnID("turn-activity-merge")
	runID := identity.RunID("run-activity-merge")
	callPresentation := &tools.ActivityPresentation{
		Label:       "Run command",
		Description: "Fetch the hardware specification",
		Renderer:    tools.ActivityRendererTerminal,
		Payload:     tools.TerminalActivityPayload{Command: "curl https://example.test/spec"},
	}
	resultPresentation := &tools.ActivityPresentation{
		Renderer: tools.ActivityRendererTerminal,
		Payload: tools.TerminalActivityPayload{
			Status: string(observation.ActivityStatusSuccess),
			Stdout: "specification",
		},
	}
	items, interactions, err := threadRuntimeItemsFromEntries([]sessiontree.Entry{
		{
			ID: "tool-call", ThreadID: "thread-activity-merge", TurnID: turnID.String(), RunID: runID.String(), Type: sessiontree.EntryToolCall,
			Message: session.Message{Role: session.Assistant, ToolCallID: "call-activity-merge", ToolName: "terminal.exec", Activity: session.CloneActivityPresentation(callPresentation)},
		},
		{
			ID: "tool-result", ThreadID: "thread-activity-merge", TurnID: turnID.String(), RunID: runID.String(), Type: sessiontree.EntryToolResult,
			Message: session.Message{Role: session.Tool, ToolCallID: "call-activity-merge", ToolName: "terminal.exec", ToolResult: &session.ToolResultView{Status: string(observation.ActivityStatusSuccess)}, Activity: session.CloneActivityPresentation(resultPresentation)},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(interactions) != 0 || len(items) != 1 || items[0].Activity == nil {
		t.Fatalf("projection=(items=%#v interactions=%#v), want one tool item", items, interactions)
	}
	activity := items[0].Activity
	if activity.Status != observation.ActivityStatusSuccess || activity.Presentation == nil {
		t.Fatalf("activity=%#v", activity)
	}
	if activity.Presentation.Label != "Run command" || activity.Presentation.Description != "Fetch the hardware specification" {
		t.Fatalf("presentation copy=(%q, %q)", activity.Presentation.Label, activity.Presentation.Description)
	}
	payload, ok := activity.Presentation.Payload.(tools.TerminalActivityPayload)
	if !ok || payload.Command != "curl https://example.test/spec" || payload.Stdout != "specification" {
		t.Fatalf("terminal payload=%#v", activity.Presentation.Payload)
	}
}

func TestThreadRuntimeItemsRenderRemovedToolWithoutDefinitionOrRawData(t *testing.T) {
	turnID := identity.TurnID("turn-removed-tool")
	runID := identity.RunID("run-removed-tool")
	items, interactions, err := threadRuntimeItemsFromEntries([]sessiontree.Entry{
		{
			ID: "removed-tool-call", ThreadID: "thread-removed-tool", TurnID: turnID.String(), RunID: runID.String(), Type: sessiontree.EntryToolCall,
			Message: session.Message{Role: session.Assistant, ToolCallID: "call-removed-tool", ToolName: "retired_write", ToolArgs: `{"secret":"must-not-render"}`},
		},
		{
			ID: "removed-tool-result", ThreadID: "thread-removed-tool", TurnID: turnID.String(), RunID: runID.String(), Type: sessiontree.EntryToolResult,
			Message: session.Message{Role: session.Tool, ToolCallID: "call-removed-tool", ToolName: "retired_write", Content: "sensitive raw result", ToolResult: &session.ToolResultView{Status: "error"}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(interactions) != 0 || len(items) != 1 || items[0].Activity == nil || items[0].Activity.Presentation == nil {
		t.Fatalf("projection=(items=%#v interactions=%#v), want one neutral tool item", items, interactions)
	}
	activity := items[0].Activity
	if activity.ToolName != "retired_write" || activity.Status != observation.ActivityStatusError || activity.Presentation.Label != "retired_write" || activity.Presentation.Renderer != tools.ActivityRendererStructured {
		t.Fatalf("neutral activity=%#v", activity)
	}
	encoded, err := json.Marshal(activity.Presentation)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(encoded), "must-not-render") || strings.Contains(string(encoded), "sensitive raw result") {
		t.Fatalf("neutral activity leaked historical raw data: %s", encoded)
	}
}

func TestThreadRuntimeItemsPreserveExactRunIdentityAcrossTurnsAndContinuations(t *testing.T) {
	entries := []sessiontree.Entry{
		{ID: "user-1", ThreadID: "thread-runs", TurnID: "turn-1", RunID: "run-1", Type: sessiontree.EntryUserMessage, Message: session.Message{Role: session.User, Content: "first"}},
		{ID: "assistant-1", ThreadID: "thread-runs", TurnID: "turn-1", RunID: "run-1", Type: sessiontree.EntryAssistantMessage, Message: session.Message{Role: session.Assistant, Content: "before input"}},
		{ID: "waiting-1", ThreadID: "thread-runs", TurnID: "turn-1", RunID: "run-1", Type: sessiontree.EntryTurnMarker, TurnStatus: sessiontree.TurnWaiting},
		{ID: "assistant-2", ThreadID: "thread-runs", TurnID: "turn-1", RunID: "run-2", Type: sessiontree.EntryAssistantMessage, Message: session.Message{Role: session.Assistant, Content: "after input"}},
		{ID: "tool-call", ThreadID: "thread-runs", TurnID: "turn-2", RunID: "run-3", Type: sessiontree.EntryToolCall, Message: session.Message{Role: session.Assistant, ToolCallID: "call-1", ToolName: "search"}},
		{ID: "tool-result", ThreadID: "thread-runs", TurnID: "turn-2", RunID: "run-3", Type: sessiontree.EntryToolResult, Message: session.Message{Role: session.Tool, ToolCallID: "call-1", ToolName: "search", ToolResult: &session.ToolResultView{Status: "success"}}},
	}

	items, _, err := threadRuntimeItemsFromEntries(entries)
	if err != nil {
		t.Fatal(err)
	}
	want := []struct {
		kind   ThreadItemKind
		turnID identity.TurnID
		runID  identity.RunID
	}{
		{ThreadItemUser, "turn-1", "run-1"},
		{ThreadItemAssistant, "turn-1", "run-1"},
		{ThreadItemAssistant, "turn-1", "run-2"},
		{ThreadItemTool, "turn-2", "run-3"},
	}
	if len(items) != len(want) {
		t.Fatalf("items=%#v", items)
	}
	for index, expected := range want {
		if items[index].Kind != expected.kind || items[index].TurnID != expected.turnID || items[index].RunID != expected.runID {
			t.Fatalf("item[%d]=%#v, want kind=%s turn=%s run=%s", index, items[index], expected.kind, expected.turnID, expected.runID)
		}
	}
}

func TestThreadRuntimeItemsRejectMissingOrConflictingRunIdentity(t *testing.T) {
	if _, _, err := threadRuntimeItemsFromEntries([]sessiontree.Entry{{
		ID: "user", ThreadID: "thread-invalid", TurnID: "turn-invalid", Type: sessiontree.EntryUserMessage,
		Message: session.Message{Role: session.User, Content: "missing run"},
	}}); !errors.Is(err, ErrAuthorityCorrupt) {
		t.Fatalf("missing run error=%v, want ErrAuthorityCorrupt", err)
	}

	payload, err := json.Marshal(ThreadInteraction{ID: "ask", TurnID: "turn-invalid", RunID: "run-other", Kind: ThreadInteractionInput})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := threadRuntimeItemsFromEntries([]sessiontree.Entry{{
		ID: "interaction-requested:ask", ThreadID: "thread-invalid", TurnID: "turn-invalid", RunID: "run-entry",
		Type: sessiontree.EntryInteractionAsked, Payload: payload,
	}}); !errors.Is(err, ErrAuthorityCorrupt) {
		t.Fatalf("conflicting run error=%v, want ErrAuthorityCorrupt", err)
	}
}

func TestThreadRuntimeIgnoresHistoricalInteractionForFailedControl(t *testing.T) {
	failed := sessiontree.Entry{
		ID: "failed-control", ThreadID: "thread", TurnID: "turn", RunID: "run", Type: sessiontree.EntryToolCall,
		Message: session.Message{Role: session.Assistant, Kind: session.MessageKindControlSignal, ToolCallID: "invalid-ask", ToolName: "ask_user", ControlSignal: &session.ControlSignalView{
			Name: "ask_user", CallID: "invalid-ask", Disposition: string(SignalWaiting), ErrorCode: session.ControlSignalErrorCodeControlError,
		}},
	}
	late := sessiontree.Entry{ID: "interaction-requested:invalid-ask", ThreadID: "thread", TurnID: "turn", RunID: "run", Type: sessiontree.EntryInteractionAsked, Payload: json.RawMessage(`null`)}
	items, interactions, err := threadRuntimeItemsFromEntries([]sessiontree.Entry{failed, late})
	if err != nil || len(items) != 0 || len(interactions) != 0 {
		t.Fatalf("historical failed projection=(items=%#v interactions=%#v err=%v)", items, interactions, err)
	}
	summary, err := threadSummaryFromCanonicalPath(sessiontree.ThreadMeta{ID: "thread"}, []sessiontree.Entry{failed, late})
	if err != nil || summary.Attention.InputCount != 0 || summary.PendingInput != nil {
		t.Fatalf("historical failed summary=%#v err=%v", summary, err)
	}
}

func TestThreadRuntimeRejectsMalformedWaitingControlWithoutError(t *testing.T) {
	_, _, err := threadRuntimeItemsFromEntries([]sessiontree.Entry{{
		ID: "invalid-wait", ThreadID: "thread", TurnID: "turn", RunID: "run", Type: sessiontree.EntryToolCall,
		Message: session.Message{Role: session.Assistant, Kind: session.MessageKindControlSignal, ToolCallID: "invalid-ask", ToolName: "ask_user", ControlSignal: &session.ControlSignalView{
			Name: "ask_user", CallID: "invalid-ask", Disposition: string(SignalWaiting), Payload: map[string]any{"questions": nil},
		}},
	}})
	if !errors.Is(err, ErrAuthorityCorrupt) {
		t.Fatalf("malformed waiting error=%v, want ErrAuthorityCorrupt", err)
	}
}

func TestThreadRuntimeItemsRejectMissingActiveRunIdentity(t *testing.T) {
	_, _, err := threadRuntimeItemsFromEntries([]sessiontree.Entry{
		{ID: "started", ThreadID: "thread-v5", TurnID: "turn-v5", RunID: "run-1", Type: sessiontree.EntryTurnMarker, TurnStatus: sessiontree.TurnStarted},
		{ID: "waiting", ThreadID: "thread-v5", TurnID: "turn-v5", RunID: "run-1", Type: sessiontree.EntryTurnMarker, TurnStatus: sessiontree.TurnWaiting},
		{ID: "assistant-after", ThreadID: "thread-v5", TurnID: "turn-v5", Type: sessiontree.EntryAssistantMessage, Message: session.Message{Role: session.Assistant, Content: "unknown active continuation"}},
	})
	if !errors.Is(err, ErrAuthorityCorrupt) {
		t.Fatalf("ambiguous active continuation error=%v, want ErrAuthorityCorrupt", err)
	}
}

func TestThreadInteractionJSONRoundTripPreservesRunIdentity(t *testing.T) {
	interaction := ThreadInteraction{ID: "ask", TurnID: "turn-json", RunID: "run-json", Kind: ThreadInteractionInput}
	encoded, err := json.Marshal(interaction)
	if err != nil {
		t.Fatal(err)
	}
	var decoded ThreadInteraction
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.TurnID != interaction.TurnID || decoded.RunID != interaction.RunID {
		t.Fatalf("interaction round trip=%#v", decoded)
	}
}

func TestThreadServicePreservesWebFetchActivityThroughJournalAndReopen(t *testing.T) {
	path := t.TempDir() + "/web-fetch-activity.db"
	gateway := florettest.NewScriptedGateway(
		provider.Identity{Provider: "test", Model: "scripted", StateCompatibilityKey: "test:scripted:v1"},
		provider.Capabilities{Reasoning: provider.ReasoningUnsupported},
		florettest.Step{Events: []provider.Event{
			{Type: provider.EventToolCalls, ToolCalls: []provider.ToolCall{{ID: "web-fetch-1", Name: "web_fetch_fixture", Args: `{"url":"https://example.com/page"}`}}},
			{Type: provider.EventDone, Reason: "tool_calls"},
		}},
		florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "done"}, {Type: provider.EventDone, Reason: "stop"}}},
	)
	iconData := []byte{'\x89', 'P', 'N', 'G', '\r', '\n', '\x1a', '\n'}
	webFetchTool := tools.Define[map[string]string](
		tools.Definition{
			Name: "web_fetch_fixture", InputSchema: tools.StrictObject(map[string]any{"url": tools.String("url")}, []string{"url"}),
			ReadOnly: true, Permission: tools.PermissionSpec{Mode: tools.PermissionAllow},
			Activity: func(inv tools.Invocation[any]) (*tools.ActivityPresentation, error) {
				args, _ := inv.Args.(map[string]string)
				return &tools.ActivityPresentation{Label: "Web fetch · " + args["url"], Renderer: tools.ActivityRendererWebFetch, Payload: tools.WebFetchActivityPayload{URL: args["url"], Format: "markdown"}}, nil
			},
		},
		nil, nil,
		func(context.Context, tools.Invocation[map[string]string]) (tools.Result, error) {
			return tools.Result{Text: "complete body", Activity: &tools.ActivityPresentation{
				Label: "Web fetch · https://example.com/page", Renderer: tools.ActivityRendererWebFetch,
				Payload: tools.WebFetchActivityPayload{
					URL: "https://example.com/page", FinalURL: "https://example.com/final", Status: "success", StatusCode: 200,
					ContentType: "text/html; charset=utf-8", Format: "markdown", ContentPreview: "# Preview",
					PreviewTruncated: true, SiteIcon: &tools.WebFetchActivityIcon{ContentType: "image/png", Data: iconData},
					BytesRead: 1234, Truncated: true,
				},
			}}, nil
		},
	)
	agent, err := testAgent(gateway,
		WithAgentTools(webFetchTool),
		WithAgentEffectAuthorization(EffectAuthorizationGateFunc(func(ctx context.Context, request EffectAuthorizationRequest, effect AuthorizedEffect) (EffectDispatchResult, error) {
			return effect(ctx, EffectAuthorizationProof{
				EffectAttemptID: request.EffectAttemptID, RequestFingerprint: request.RequestFingerprint,
				ThreadID: request.ThreadID, TurnID: request.TurnID, RunID: request.RunID, ToolCallID: request.ToolCallID,
				PolicyRevision: "test-policy", AuditReference: "test-audit", AuditHash: "test-audit-hash", AuthorizedAt: time.Now().UTC(),
			})
		})),
	)
	if err != nil {
		t.Fatal(err)
	}
	host, err := Open(t.Context(), Options{Storage: storage.SQLite(path)})
	if err != nil {
		t.Fatal(err)
	}
	service, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
	if err != nil {
		t.Fatal(err)
	}
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create-web-fetch-activity"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "fetch page"}, RequestKey: "send-web-fetch-activity"}); err != nil {
		t.Fatal(err)
	}
	completed := waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return view.Activity == ThreadActivityIdle && view.LastOutcome != nil && *view.LastOutcome == TurnOutcomeCompleted
	})
	assertWebFetchActivity := func(source string, view ThreadView) {
		t.Helper()
		for _, item := range view.Items {
			if item.Kind != ThreadItemTool || item.Activity == nil || item.Activity.ToolID != "web-fetch-1" || item.Activity.Presentation == nil {
				continue
			}
			payload, ok := item.Activity.Presentation.Payload.(tools.WebFetchActivityPayload)
			if !ok || payload.URL != "https://example.com/page" || payload.FinalURL != "https://example.com/final" || payload.StatusCode != 200 || payload.ContentPreview != "# Preview" || !payload.PreviewTruncated || payload.SiteIcon == nil || !bytes.Equal(payload.SiteIcon.Data, iconData) || payload.BytesRead != 1234 || !payload.Truncated {
				t.Fatalf("%s payload=%#v", source, item.Activity.Presentation.Payload)
			}
			return
		}
		t.Fatalf("%s web fetch activity missing: %#v", source, view.Items)
	}
	assertWebFetchActivity("live view", completed)
	entries, err := host.store.repo.Entries(t.Context(), created.ThreadID.String())
	if err != nil {
		t.Fatal(err)
	}
	journalItems, _, err := threadRuntimeItemsFromEntries(entries)
	if err != nil {
		t.Fatal(err)
	}
	assertWebFetchActivity("canonical journal", ThreadView{Items: journalItems})
	if err := host.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}

	reopenedHost, err := Open(t.Context(), Options{Storage: storage.SQLite(path)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopenedHost.Shutdown(context.Background()) })
	reopenedService, err := reopenedHost.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := reopenedService.View(t.Context(), created.ThreadID)
	if err != nil {
		t.Fatal(err)
	}
	assertWebFetchActivity("reopened view", reopened)
}

func TestThreadRuntimeCanonicalRefreshRejectsStaleSnapshot(t *testing.T) {
	host, service := testThreadService(t, newBlockingThreadGateway())
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create-canonical-race"})
	if err != nil {
		t.Fatal(err)
	}
	typed := service.(*threadRuntimeService)
	actor := typed.runtime(created.ThreadID)
	started := make(chan struct{})
	release := make(chan struct{})
	host.store.repo = &blockingCanonicalPathRepo{Repo: host.store.repo, started: started, release: release}

	_ = actor.apply(t.Context(), func() error {
		actor.state.view.Items = []ThreadItem{{ID: "assistant:turn-race:1", TurnID: "turn-race", Ordinal: 1, Kind: ThreadItemAssistant, Text: "live", Live: true}}
		actor.state.view.ViewVersion++
		return nil
	})
	refreshDone := make(chan struct{})
	go func() {
		typed.refreshCanonical(created.ThreadID, "turn-race")
		close(refreshDone)
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("canonical refresh did not start reading")
	}
	_ = actor.apply(t.Context(), func() error {
		outcome := TurnOutcomeCompleted
		actor.state.view.Activity = ThreadActivityIdle
		actor.state.view.LastOutcome = &outcome
		actor.state.view.Items = append(actor.state.view.Items, ThreadItem{ID: "assistant:turn-race:2", TurnID: "turn-race", Ordinal: 2, Kind: ThreadItemAssistant, Text: "terminal"})
		actor.state.view.ViewVersion++
		return nil
	})
	close(release)
	select {
	case <-refreshDone:
	case <-time.After(time.Second):
		t.Fatal("canonical refresh did not finish")
	}
	view := typed.currentView(actor)
	if len(view.Items) != 2 || view.Items[1].ID != "assistant:turn-race:2" || view.Items[1].Text != "terminal" {
		t.Fatalf("stale canonical snapshot replaced terminal view: %#v", view.Items)
	}
}

func TestThreadServicePreservesOrderedReasoningAndToolsAcrossApprovalAndReopen(t *testing.T) {
	path := t.TempDir() + "/ordered-presentation.db"
	eventGate := newOrderedPresentationEventGate()
	t.Cleanup(eventGate.releaseAll)
	gateway := florettest.NewScriptedGateway(
		provider.Identity{Provider: "test", Model: "scripted", StateCompatibilityKey: "test:scripted:v1"},
		provider.Capabilities{Reasoning: provider.ReasoningSupported, ReasoningCapability: config.ReasoningCapability{Kind: config.ReasoningKindNone}},
		florettest.Step{Events: []provider.Event{
			{Type: provider.EventReasoning, Text: "reasoning-1"},
			{Type: provider.EventToolCalls, ToolCalls: []provider.ToolCall{{ID: "ordered-tool-1", Name: "ordered_shell", Args: `{"command":"first"}`}}},
			{Type: provider.EventDone, Reason: "tool_calls"},
		}},
		florettest.Step{Events: []provider.Event{
			{Type: provider.EventReasoning, Text: "reasoning-2"},
			{Type: provider.EventToolCalls, ToolCalls: []provider.ToolCall{{ID: "ordered-tool-2", Name: "ordered_shell", Args: `{"command":"second"}`}}},
			{Type: provider.EventDone, Reason: "tool_calls"},
		}},
		florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "final-text"}, {Type: provider.EventDone, Reason: "stop"}}},
	)
	exitCode := 0
	toolStarted := make(chan string, 2)
	toolRelease := make(chan struct{}, 2)
	t.Cleanup(func() {
		select {
		case toolRelease <- struct{}{}:
		default:
		}
		select {
		case toolRelease <- struct{}{}:
		default:
		}
	})
	effectTool := tools.Define[map[string]string](
		tools.Definition{
			Name: "ordered_shell", InputSchema: tools.StrictObject(map[string]any{"command": tools.String("command")}, []string{"command"}),
			Effects: []tools.Effect{tools.EffectShell}, Permission: tools.PermissionSpec{Mode: tools.PermissionAsk},
			Activity: func(inv tools.Invocation[any]) (*tools.ActivityPresentation, error) {
				args, _ := inv.Args.(map[string]string)
				return &tools.ActivityPresentation{Label: "Ordered shell", Renderer: tools.ActivityRendererTerminal, Payload: tools.TerminalActivityPayload{Command: args["command"]}}, nil
			},
		},
		nil, nil,
		func(_ context.Context, inv tools.Invocation[map[string]string]) (tools.Result, error) {
			toolStarted <- inv.Args["command"]
			<-toolRelease
			return tools.Result{Text: "result-" + inv.Args["command"], Activity: &tools.ActivityPresentation{
				Label: "Ordered shell", Renderer: tools.ActivityRendererTerminal,
				Payload: tools.TerminalActivityPayload{Command: inv.Args["command"], Status: string(observation.ActivityStatusSuccess), Stdout: "result-" + inv.Args["command"], ExitCode: &exitCode},
			}}, nil
		},
	)
	agent, err := testAgent(gateway,
		WithAgentTools(effectTool),
		WithAgentEventSink(eventGate),
		WithAgentEffectAuthorization(EffectAuthorizationGateFunc(func(ctx context.Context, request EffectAuthorizationRequest, effect AuthorizedEffect) (EffectDispatchResult, error) {
			return effect(ctx, EffectAuthorizationProof{
				EffectAttemptID: request.EffectAttemptID, RequestFingerprint: request.RequestFingerprint,
				ThreadID: request.ThreadID, TurnID: request.TurnID, RunID: request.RunID, ToolCallID: request.ToolCallID,
				PolicyRevision: "test-policy", AuditReference: "test-audit", AuditHash: "test-audit-hash", AuthorizedAt: time.Now().UTC(),
			})
		})),
	)
	if err != nil {
		t.Fatal(err)
	}
	host, err := Open(t.Context(), Options{Storage: storage.SQLite(path)})
	if err != nil {
		t.Fatal(err)
	}
	service, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
	if err != nil {
		t.Fatal(err)
	}
	subscription, err := service.Subscribe(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create-ordered-presentation"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "run two tools"}, RequestKey: "send-ordered-presentation"}); err != nil {
		t.Fatal(err)
	}

	eventGate.wait(t, eventGate.firstToolStart)
	firstThinking := waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return threadItemKinds(view.Items, ThreadItemUser, ThreadItemThinking)
	})
	assertOrderedThreadItems(t, firstThinking.Items, []orderedThreadItemExpectation{
		{kind: ThreadItemUser, text: "run two tools"},
		{kind: ThreadItemThinking, text: "reasoning-1"},
	})
	assertSubscriptionThreadItems(t, subscription, created.ThreadID, firstThinking.Items)
	eventGate.release(eventGate.releaseFirstToolStart)

	firstWaiting := waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return unresolvedApprovalCount(view) == 1 && threadItemKinds(view.Items, ThreadItemUser, ThreadItemThinking, ThreadItemTool)
	})
	assertOrderedThreadItems(t, firstWaiting.Items, []orderedThreadItemExpectation{
		{kind: ThreadItemUser, text: "run two tools"},
		{kind: ThreadItemThinking, text: "reasoning-1"},
		{kind: ThreadItemTool, toolID: "ordered-tool-1"},
	})
	assertToolInteractionState(t, firstWaiting.Items, "ordered-tool-1", false)
	assertSubscriptionThreadItems(t, subscription, created.ThreadID, firstWaiting.Items)
	firstPrefix := orderedThreadItemIdentity(firstWaiting.Items)
	approved := true
	if _, err := service.Respond(t.Context(), RespondInput{ThreadID: created.ThreadID, InteractionID: unresolvedApprovalID(firstWaiting), Answers: []InteractionAnswer{{Approved: &approved}}, RequestKey: "approve-ordered-tool-1"}); err != nil {
		t.Fatal(err)
	}
	if command := waitString(t, toolStarted); command != "first" {
		t.Fatalf("first running command=%q", command)
	}
	firstRunning := waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return unresolvedApprovalCount(view) == 0 && threadItemKinds(view.Items, ThreadItemUser, ThreadItemThinking, ThreadItemTool)
	})
	assertStableThreadItemPrefix(t, firstPrefix, firstRunning.Items)
	if status := threadToolStatus(firstRunning.Items, "ordered-tool-1"); status != observation.ActivityStatusRunning {
		t.Fatalf("first running tool status=%q", status)
	}
	assertToolInteractionState(t, firstRunning.Items, "ordered-tool-1", true)
	assertSubscriptionThreadItems(t, subscription, created.ThreadID, firstRunning.Items)
	toolRelease <- struct{}{}
	eventGate.wait(t, eventGate.secondReasoning)
	firstCompleted := waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return threadToolStatus(view.Items, "ordered-tool-1") == observation.ActivityStatusSuccess
	})
	assertStableThreadItemPrefix(t, firstPrefix, firstCompleted.Items)
	assertThreadToolTerminal(t, firstCompleted.Items, "ordered-tool-1")
	assertSubscriptionThreadItems(t, subscription, created.ThreadID, firstCompleted.Items)
	eventGate.release(eventGate.releaseSecondReasoning)
	eventGate.wait(t, eventGate.secondToolStart)
	secondThinking := waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return threadItemKinds(view.Items, ThreadItemUser, ThreadItemThinking, ThreadItemTool, ThreadItemThinking)
	})
	assertStableThreadItemPrefix(t, firstPrefix, secondThinking.Items)
	assertSubscriptionThreadItems(t, subscription, created.ThreadID, secondThinking.Items)
	eventGate.release(eventGate.releaseSecondToolStart)

	secondWaiting := waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return unresolvedApprovalCount(view) == 1 && threadItemKinds(view.Items, ThreadItemUser, ThreadItemThinking, ThreadItemTool, ThreadItemThinking, ThreadItemTool)
	})
	assertStableThreadItemPrefix(t, firstPrefix, secondWaiting.Items)
	assertOrderedThreadItems(t, secondWaiting.Items, []orderedThreadItemExpectation{
		{kind: ThreadItemUser, text: "run two tools"},
		{kind: ThreadItemThinking, text: "reasoning-1"},
		{kind: ThreadItemTool, toolID: "ordered-tool-1"},
		{kind: ThreadItemThinking, text: "reasoning-2"},
		{kind: ThreadItemTool, toolID: "ordered-tool-2"},
	})
	assertToolInteractionState(t, secondWaiting.Items, "ordered-tool-2", false)
	assertSubscriptionThreadItems(t, subscription, created.ThreadID, secondWaiting.Items)
	secondPrefix := orderedThreadItemIdentity(secondWaiting.Items)
	if _, err := service.Respond(t.Context(), RespondInput{ThreadID: created.ThreadID, InteractionID: unresolvedApprovalID(secondWaiting), Answers: []InteractionAnswer{{Approved: &approved}}, RequestKey: "approve-ordered-tool-2"}); err != nil {
		t.Fatal(err)
	}
	if command := waitString(t, toolStarted); command != "second" {
		t.Fatalf("second running command=%q", command)
	}
	secondRunning := waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return unresolvedApprovalCount(view) == 0 && threadItemKinds(view.Items, ThreadItemUser, ThreadItemThinking, ThreadItemTool, ThreadItemThinking, ThreadItemTool)
	})
	assertStableThreadItemPrefix(t, secondPrefix, secondRunning.Items)
	if status := threadToolStatus(secondRunning.Items, "ordered-tool-2"); status != observation.ActivityStatusRunning {
		t.Fatalf("second running tool status=%q", status)
	}
	assertToolInteractionState(t, secondRunning.Items, "ordered-tool-2", true)
	assertSubscriptionThreadItems(t, subscription, created.ThreadID, secondRunning.Items)
	toolRelease <- struct{}{}
	eventGate.wait(t, eventGate.finalDelta)
	secondCompleted := waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return threadToolStatus(view.Items, "ordered-tool-2") == observation.ActivityStatusSuccess
	})
	assertStableThreadItemPrefix(t, secondPrefix, secondCompleted.Items)
	assertThreadToolTerminal(t, secondCompleted.Items, "ordered-tool-2")
	assertSubscriptionThreadItems(t, subscription, created.ThreadID, secondCompleted.Items)
	eventGate.release(eventGate.releaseFinalDelta)
	eventGate.wait(t, eventGate.finalDone)
	finalLive := waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return threadItemKinds(view.Items, ThreadItemUser, ThreadItemThinking, ThreadItemTool, ThreadItemThinking, ThreadItemTool, ThreadItemAssistant)
	})
	assertStableThreadItemPrefix(t, secondPrefix, finalLive.Items)
	assertSubscriptionThreadItems(t, subscription, created.ThreadID, finalLive.Items)
	eventGate.release(eventGate.releaseFinalDone)

	completed := waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return view.Activity == ThreadActivityIdle && view.LastOutcome != nil && *view.LastOutcome == TurnOutcomeCompleted && threadItemKinds(view.Items, ThreadItemUser, ThreadItemThinking, ThreadItemTool, ThreadItemThinking, ThreadItemTool, ThreadItemAssistant)
	})
	assertStableThreadItemPrefix(t, secondPrefix, completed.Items)
	assertOrderedThreadItems(t, completed.Items, []orderedThreadItemExpectation{
		{kind: ThreadItemUser, text: "run two tools"},
		{kind: ThreadItemThinking, text: "reasoning-1"},
		{kind: ThreadItemTool, toolID: "ordered-tool-1"},
		{kind: ThreadItemThinking, text: "reasoning-2"},
		{kind: ThreadItemTool, toolID: "ordered-tool-2"},
		{kind: ThreadItemAssistant, text: "final-text"},
	})
	assertNoLiveThreadItems(t, completed.Items)

	assertSubscriptionThreadItems(t, subscription, created.ThreadID, completed.Items)
	subscription.Close()
	history, err := service.History(t.Context(), created.ThreadID, "", 100)
	if err != nil {
		t.Fatal(err)
	}
	assertStableThreadItemPrefix(t, orderedThreadItemIdentity(completed.Items), history.Items)
	latestPage, err := service.History(t.Context(), created.ThreadID, "", 2)
	if err != nil || len(latestPage.Items) != 2 || latestPage.Items[0].Ordinal != 5 || latestPage.Items[1].Ordinal != 6 || !latestPage.HasMore {
		t.Fatalf("latest ordered history page=%#v err=%v", latestPage, err)
	}
	middlePage, err := service.History(t.Context(), created.ThreadID, latestPage.Before, 2)
	if err != nil || len(middlePage.Items) != 2 || middlePage.Items[0].Ordinal != 3 || middlePage.Items[1].Ordinal != 4 || !middlePage.HasMore {
		t.Fatalf("middle ordered history page=%#v err=%v", middlePage, err)
	}
	oldestPage, err := service.History(t.Context(), created.ThreadID, middlePage.Before, 2)
	if err != nil || len(oldestPage.Items) != 2 || oldestPage.Items[0].Ordinal != 1 || oldestPage.Items[1].Ordinal != 2 || oldestPage.HasMore {
		t.Fatalf("oldest ordered history page=%#v err=%v", oldestPage, err)
	}
	if err := host.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}

	reopenedHost, err := Open(t.Context(), Options{Storage: storage.SQLite(path)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopenedHost.Shutdown(context.Background()) })
	reopenedService, err := reopenedHost.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := reopenedService.View(t.Context(), created.ThreadID)
	if err != nil {
		t.Fatal(err)
	}
	assertStableThreadItemPrefix(t, orderedThreadItemIdentity(completed.Items), reopened.Items)
	assertExactThreadItemIdentities(t, reopened.Items)
	assertNoLiveThreadItems(t, reopened.Items)
}

func TestThreadServiceRetryReusesCanonicalUserInput(t *testing.T) {
	gateway := florettest.NewScriptedGateway(
		provider.Identity{Provider: "test", Model: "scripted", StateCompatibilityKey: "test:scripted:v1"},
		provider.Capabilities{Reasoning: provider.ReasoningUnsupported},
		florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "first"}, {Type: provider.EventDone, Reason: "stop"}}},
		florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "retry"}, {Type: provider.EventDone, Reason: "stop"}}},
	)
	_, service := testThreadService(t, gateway)
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create-retry"})
	if err != nil {
		t.Fatal(err)
	}
	started, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "hello"}, RequestKey: "send-retry"})
	if err != nil {
		t.Fatal(err)
	}
	waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return view.Activity == ThreadActivityIdle && view.LastOutcome != nil && *view.LastOutcome == TurnOutcomeCompleted
	})
	retried, err := service.Retry(t.Context(), RetryInput{ThreadID: created.ThreadID, SourceTurnID: started.TurnID, RequestKey: "retry-once"})
	if err != nil || retried.Activity != ThreadActivityActive {
		t.Fatalf("retry=%#v err=%v", retried, err)
	}
	completed := waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return view.Activity == ThreadActivityIdle && view.TurnID != started.TurnID && view.LastOutcome != nil && *view.LastOutcome == TurnOutcomeCompleted
	})
	userItems := 0
	for _, item := range completed.Items {
		if item.Kind == ThreadItemUser {
			userItems++
		}
	}
	if userItems != 1 {
		t.Fatalf("retry produced %d canonical user items, want 1: %#v", userItems, completed.Items)
	}
	replayed, err := service.Retry(t.Context(), RetryInput{ThreadID: created.ThreadID, SourceTurnID: started.TurnID, RequestKey: "retry-once"})
	if err != nil || replayed.TurnID != completed.TurnID || len(gateway.Requests()) != 2 ||
		countThreadItems(replayed.Items, ThreadItemUser) != 1 || countThreadItems(replayed.Items, ThreadItemAssistant) != 2 {
		t.Fatalf("retry replay=%#v requests=%d err=%v", replayed, len(gateway.Requests()), err)
	}
}

func TestThreadServiceQueueOperationsRemainCanonical(t *testing.T) {
	gateway := newBlockingThreadGateway()
	_, service := testThreadService(t, gateway)
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create-queue"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "active"}, RequestKey: "send-active"}); err != nil {
		t.Fatal(err)
	}
	for _, item := range []struct{ key, text string }{{"queue-a", "A"}, {"queue-b", "B"}, {"queue-c", "C"}} {
		if _, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: item.text}, RequestKey: RequestKey(item.key)}); err != nil {
			t.Fatal(err)
		}
	}
	waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool { return len(view.Queue) == 3 })
	reordered, err := service.ReorderQueue(t.Context(), ReorderQueueInput{
		ThreadID: created.ThreadID, OrderedItemIDs: []string{"queue:queue-c", "queue:queue-a", "queue:queue-b"}, RequestKey: "reorder-queue",
	})
	if err != nil || reordered.Queue[0].Input.Text != "C" {
		t.Fatalf("reorder=%#v err=%v", reordered.Queue, err)
	}
	deleted, err := service.DeleteQueued(t.Context(), DeleteQueuedInput{ThreadID: created.ThreadID, QueueItemID: "queue:queue-a", RequestKey: "delete-queue-a"})
	if err != nil || len(deleted.Queue) != 2 || deleted.Queue[0].Input.Text != "C" || deleted.Queue[1].Input.Text != "B" {
		t.Fatalf("delete=%#v err=%v", deleted.Queue, err)
	}
	if _, err := service.Cancel(t.Context(), CancelInput{ThreadID: created.ThreadID, RequestKey: "cancel-active-for-queue"}); err != nil {
		t.Fatal(err)
	}
	waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool { return view.Activity == ThreadActivityIdle })
	promoted, err := service.PromoteQueued(t.Context(), PromoteQueuedInput{ThreadID: created.ThreadID, QueueItemID: "queue:queue-c", RequestKey: "promote-queue-c"})
	if err != nil || promoted.Activity != ThreadActivityActive || len(promoted.Queue) != 1 || promoted.Queue[0].Input.Text != "B" {
		t.Fatalf("promote=%#v err=%v", promoted, err)
	}
}

func TestThreadServiceSubscriptionPublishesReplaceableCurrentViews(t *testing.T) {
	gateway := newBlockingThreadGateway()
	_, service := testThreadService(t, gateway)
	subscription, err := service.Subscribe(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(subscription.Close)
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create-subscription"})
	if err != nil {
		t.Fatal(err)
	}
	started, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "watch"}, RequestKey: "send-subscription"})
	if err != nil {
		t.Fatal(err)
	}
	if started.TurnID == "" || started.RunID == "" || started.TurnID.String() == started.RunID.String() {
		t.Fatalf("turn/run identity = (%q,%q), want distinct non-empty identities", started.TurnID, started.RunID)
	}
	if started.RunProgress == nil || started.RunProgress.Phase != ThreadRunPhasePreparing {
		t.Fatalf("initial run progress = %#v, want preparing", started.RunProgress)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	for {
		current, nextErr := subscription.Next(ctx)
		if nextErr != nil {
			t.Fatal(nextErr)
		}
		if current.ThreadID == created.ThreadID && current.Activity == ThreadActivityActive {
			if len(current.Items) != 1 || current.Items[0].Text != "watch" {
				t.Fatalf("current view=%#v", current)
			}
			break
		}
	}
}

func TestThreadRuntimePublishesRunProgressFromTheActiveRun(t *testing.T) {
	threadID := identity.ThreadID("thread-progress")
	turnID := identity.TurnID("turn-progress")
	runID := identity.RunID("run-progress")
	actor := &threadRuntimeState{threadID: threadID.String(), state: threadRuntimeData{
		turnID:           turnID,
		runID:            runID,
		logicalRequestID: "logical",
		attemptID:        "attempt-2",
		attemptEpoch:     2,
		view: ThreadView{
			ThreadID: threadID, TurnID: turnID, RunID: runID, ViewVersion: 1,
			Activity: ThreadActivityActive, RunProgress: &ThreadRunProgress{Phase: ThreadRunPhasePreparing},
		},
	}}
	service := &threadRuntimeService{
		subscribers: make(map[*WorkspaceSubscription]struct{}),
		published:   make(map[string]uint64),
		runtimes:    map[string]*threadRuntimeState{threadID.String(): actor},
	}
	sink := threadRuntimeEventSink{service: service}
	event := func(eventType observation.EventType) Event {
		return Event{Type: eventType, ThreadID: threadID, TurnID: turnID, RunID: runID}
	}
	assertPhase := func(want ThreadRunPhase, wantVersion uint64) {
		t.Helper()
		view := service.currentView(actor)
		if view.RunID != runID || view.RunProgress == nil || view.RunProgress.Phase != want || view.ViewVersion != wantVersion {
			t.Fatalf("view = %#v, want run %q phase %q version %d", view, runID, want, wantVersion)
		}
	}

	sink.EmitEvent(event(observation.EventTypeStepStart))
	assertPhase(ThreadRunPhasePreparing, 1)
	for index, transition := range []struct {
		eventType observation.EventType
		want      ThreadRunPhase
	}{
		{observation.EventTypeProviderRequest, ThreadRunPhaseWaitingResponse},
		{observation.EventTypeProviderDelta, ThreadRunPhaseStreaming},
		{observation.EventTypeProviderRetry, ThreadRunPhaseRetrying},
		{observation.EventTypeProviderFinish, ThreadRunPhaseFinalizing},
		{observation.EventTypeToolDispatchStarted, ThreadRunPhaseToolExecution},
	} {
		sink.EmitEvent(event(transition.eventType))
		assertPhase(transition.want, uint64(index+2))
	}

	sink.EmitEvent(event(observation.EventTypeToolApprovalRequested))
	assertPhase(ThreadRunPhaseToolExecution, 6)
	sink.EmitEvent(event(observation.EventTypeControlSignal))
	assertPhase(ThreadRunPhaseToolExecution, 6)
	sink.EmitEvent(event(observation.EventTypeRunEnd))
	assertPhase(ThreadRunPhaseToolExecution, 6)
	sink.EmitEvent(event(observation.EventTypeToolDispatchStarted))
	assertPhase(ThreadRunPhaseToolExecution, 6)
}

func TestThreadServiceApprovalTransitionKeepsViewsCompleteAndReservesWaiter(t *testing.T) {
	gateway := newBlockingThreadGateway()
	host, typed := testThreadService(t, gateway)
	service := typed.(*threadRuntimeService)
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create-approval-view"})
	if err != nil {
		t.Fatal(err)
	}
	started, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "approve"}, RequestKey: "send-approval-view"})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-gateway.started:
	case <-time.After(3 * time.Second):
		t.Fatal("provider did not start")
	}
	actor := service.runtime(created.ThreadID)
	sink := threadRuntimeEventSink{service: service}
	beforeEvent := service.currentView(actor)
	sink.EmitEvent(Event{Type: observation.EventTypeToolApprovalRequested, ThreadID: created.ThreadID, TurnID: started.TurnID, RunID: started.RunID})

	between, err := service.View(t.Context(), created.ThreadID)
	if err != nil {
		t.Fatal(err)
	}
	if between.ViewVersion != beforeEvent.ViewVersion {
		t.Fatal("approval observation changed the canonical view before its interaction was committed")
	}
	if between.Activity != ThreadActivityActive || between.RunProgress == nil || threadRuntimeViewNeedsAttention(between) {
		t.Fatalf("view between approval event and interaction = %#v", between)
	}
	summaries, err := service.List(t.Context(), ThreadScope{})
	if err != nil {
		t.Fatal(err)
	}
	if len(summaries) != 1 || summaries[0].Activity != ThreadActivityActive || summaries[0].RunProgress == nil || summaries[0].Attention.ApprovalCount != 0 {
		t.Fatalf("summary between approval event and interaction = %#v", summaries)
	}
	interaction := ThreadInteraction{
		ID: "approval:view", TurnID: started.TurnID, RunID: started.RunID,
		Kind: ThreadInteractionApproval, ToolCallID: "call-view",
	}
	originalRepo := host.store.repo
	releaseAppend := make(chan struct{})
	var releaseOnce sync.Once
	host.store.repo = &blockingInteractionAppendRepo{
		Repo: originalRepo, writer: originalRepo.(sessiontree.RuntimeJournalRepo), turns: originalRepo.(sessiontree.RuntimeTurnRepo),
		committed: make(chan struct{}), release: releaseAppend,
	}
	blockingRepo := host.store.repo.(*blockingInteractionAppendRepo)
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(releaseAppend) })
	})
	type interactionRequestResult struct {
		waiter *pendingThreadInteraction
		err    error
	}
	requestDone := make(chan interactionRequestResult, 1)
	go func() {
		waiter, requestErr := service.requestInteraction(t.Context(), actor, created.ThreadID, interaction)
		requestDone <- interactionRequestResult{waiter: waiter, err: requestErr}
	}()
	select {
	case <-blockingRepo.committed:
	case <-time.After(3 * time.Second):
		t.Fatal("interaction was not committed")
	}
	if err := service.refreshCanonical(created.ThreadID, started.TurnID); err != nil {
		t.Fatal(err)
	}
	waiting, err := service.View(t.Context(), created.ThreadID)
	if err != nil {
		t.Fatal(err)
	}
	if waiting.Activity != ThreadActivityActive || waiting.RunProgress != nil || !threadRuntimeViewNeedsAttention(waiting) {
		t.Fatalf("view after approval interaction = %#v", waiting)
	}
	rejected := false
	responded, err := service.Respond(t.Context(), RespondInput{
		ThreadID: created.ThreadID, InteractionID: interaction.ID,
		Answers: []InteractionAnswer{{Approved: &rejected}}, RequestKey: "reject-approval-view",
	})
	if err != nil {
		t.Fatal(err)
	}
	assertCompleteActiveThreadView(t, responded)
	releaseOnce.Do(func() { close(releaseAppend) })
	requested := <-requestDone
	if requested.err != nil {
		t.Fatal(requested.err)
	}
	select {
	case resolution := <-requested.waiter.resolution:
		if resolution.Approved == nil || *resolution.Approved {
			t.Fatalf("approval resolution = %#v, want rejection", resolution)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("approval waiter was not resumed")
	}
	select {
	case <-gateway.secondStarted:
		t.Fatal("responding to a locally waiting approval redispatched the provider")
	case <-time.After(250 * time.Millisecond):
	}
	pendingInteractions := 0
	if err := actor.apply(t.Context(), func() error {
		pendingInteractions = len(actor.state.pendingInteractions)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if pendingInteractions != 0 {
		t.Fatalf("pending interactions after response = %d", pendingInteractions)
	}
	_, _ = service.Cancel(t.Context(), CancelInput{ThreadID: created.ThreadID, RequestKey: "cancel-approval-view"})
}

func TestThreadServiceApprovalResponseDoesNotRedispatchClaimedWaiter(t *testing.T) {
	gateway := newBlockingThreadGateway()
	agent, err := testAgent(gateway)
	if err != nil {
		t.Fatal(err)
	}
	var factoryCalls atomic.Int32
	secondFactory := make(chan struct{})
	var secondFactoryOnce sync.Once
	host, err := Open(t.Context(), Options{Storage: storage.Memory()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = host.Shutdown(context.Background()) })
	serviceValue, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) {
		if factoryCalls.Add(1) == 2 {
			secondFactoryOnce.Do(func() { close(secondFactory) })
		}
		return agent, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	service := serviceValue.(*threadRuntimeService)
	subscription, err := service.Subscribe(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer subscription.Close()
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create-approval-claim"})
	if err != nil {
		t.Fatal(err)
	}
	started, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "approve"}, RequestKey: "send-approval-claim"})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-gateway.started:
	case <-time.After(3 * time.Second):
		t.Fatal("provider did not start")
	}
	waitForAtomic(t, &factoryCalls, 1)
	actor := service.runtime(created.ThreadID)
	var runID identity.RunID
	if err := actor.apply(t.Context(), func() error { runID = actor.state.runID; return nil }); err != nil {
		t.Fatal(err)
	}
	interaction := ThreadInteraction{ID: "approval:claim", TurnID: started.TurnID, RunID: runID, Kind: ThreadInteractionApproval, ToolCallID: "call-claim"}
	originalRepo := host.store.repo
	releaseAppend := make(chan struct{})
	var releaseOnce sync.Once
	var releaseGatewayOnce sync.Once
	releaseGateway := func() { releaseGatewayOnce.Do(func() { close(gateway.release) }) }
	host.store.repo = &blockingInteractionAppendRepo{
		Repo: originalRepo, writer: originalRepo.(sessiontree.RuntimeJournalRepo), turns: originalRepo.(sessiontree.RuntimeTurnRepo),
		committed: make(chan struct{}), release: releaseAppend,
	}
	blockingRepo := host.store.repo.(*blockingInteractionAppendRepo)
	defer func() {
		releaseOnce.Do(func() { close(releaseAppend) })
		releaseGateway()
	}()
	requestDone := make(chan error, 1)
	go func() {
		_, requestErr := service.requestInteraction(t.Context(), actor, created.ThreadID, interaction)
		requestDone <- requestErr
	}()
	select {
	case <-blockingRepo.committed:
	case <-time.After(3 * time.Second):
		t.Fatal("interaction was not committed")
	}
	if err := service.refreshCanonical(created.ThreadID, started.TurnID); err != nil {
		t.Fatal(err)
	}
	// Hold publication so the response continuation cannot be scheduled until
	// the interaction request's final actor transition has had a chance to run.
	subscription.mu.Lock()
	publicationLocked := true
	defer func() {
		if publicationLocked {
			subscription.mu.Unlock()
		}
	}()
	respondDone := make(chan error, 1)
	approved := true
	go func() {
		_, respondErr := service.Respond(t.Context(), RespondInput{
			ThreadID: created.ThreadID, InteractionID: interaction.ID,
			Answers: []InteractionAnswer{{Approved: &approved}}, RequestKey: "approve-claim",
		})
		respondDone <- respondErr
	}()
	waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return len(view.Interactions) == 1 && view.Interactions[0].Resolved
	})
	releaseOnce.Do(func() { close(releaseAppend) })
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		pending := 0
		if err := actor.apply(t.Context(), func() error { pending = len(actor.state.pendingInteractions); return nil }); err != nil {
			t.Fatal(err)
		}
		if pending == 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	subscription.mu.Unlock()
	publicationLocked = false
	select {
	case respondErr := <-respondDone:
		if respondErr != nil {
			t.Fatal(respondErr)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("response did not finish")
	}
	select {
	case requestErr := <-requestDone:
		if requestErr != nil {
			t.Fatal(requestErr)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("interaction request did not finish")
	}
	// Let the original provider execution drain. The pre-fix recovery path
	// redispatches only after that execution releases, so this makes the
	// duplicate factory call observable within the test window.
	releaseGateway()
	select {
	case <-secondFactory:
		t.Fatalf("agent factory calls=%d, want one dispatch", factoryCalls.Load())
	case <-time.After(1 * time.Second):
	}
	deadline = time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if got := gateway.requests.Load(); got != 1 {
			t.Fatalf("provider requests=%d, want one dispatch", got)
		}
		select {
		case <-secondFactory:
			t.Fatalf("agent factory calls=%d, want one dispatch", factoryCalls.Load())
		default:
		}
		time.Sleep(5 * time.Millisecond)
	}
	if got := factoryCalls.Load(); got != 1 {
		t.Fatalf("agent factory calls=%d, want one dispatch", got)
	}
}

func TestThreadRuntimeRunProgressRejectsStaleAttemptAndRun(t *testing.T) {
	threadID := identity.ThreadID("thread-progress-fence")
	turnID := identity.TurnID("turn-progress-fence")
	runID := identity.RunID("run-progress-current")
	actor := &threadRuntimeState{threadID: threadID.String(), state: threadRuntimeData{
		turnID:           turnID,
		runID:            runID,
		logicalRequestID: "logical",
		attemptID:        "attempt-2",
		attemptEpoch:     2,
		view: ThreadView{
			ThreadID: threadID, TurnID: turnID, RunID: runID, ViewVersion: 1,
			Activity: ThreadActivityActive, RunProgress: &ThreadRunProgress{Phase: ThreadRunPhasePreparing},
		},
	}}
	service := &threadRuntimeService{
		subscribers: make(map[*WorkspaceSubscription]struct{}),
		published:   make(map[string]uint64),
		runtimes:    map[string]*threadRuntimeState{threadID.String(): actor},
	}
	sink := threadRuntimeEventSink{service: service}
	sink.EmitEvent(Event{
		Type: observation.EventTypeProviderRequest, ThreadID: threadID, TurnID: turnID, RunID: runID,
		Metadata: map[string]any{"logical_request_id": "logical", "attempt_id": "attempt-2", "attempt_epoch": 2},
	})
	sink.EmitEvent(Event{
		Type: observation.EventTypeProviderDelta, ThreadID: threadID, TurnID: turnID, RunID: runID,
		Stream: &StreamObservation{Type: StreamObservationAssistantDelta, Text: "stale", LogicalRequestID: "logical", AttemptID: "attempt-1", AttemptEpoch: 1},
	})
	sink.EmitEvent(Event{Type: observation.EventTypeProviderFinish, ThreadID: threadID, TurnID: turnID, RunID: "run-progress-stale"})
	view := service.currentView(actor)
	if view.RunID != runID || view.RunProgress == nil || view.RunProgress.Phase != ThreadRunPhaseWaitingResponse || view.ViewVersion != 2 || len(view.Items) != 0 {
		t.Fatalf("stale event changed active progress: %#v", view)
	}
}

func TestThreadRuntimeFencesLateAndDuplicateProviderAttempts(t *testing.T) {
	actor := &threadRuntimeState{state: threadRuntimeData{turnID: "turn-current", runID: "run-current", logicalRequestID: "request", view: ThreadView{ThreadID: "thread-current", TurnID: "turn-current"}}}
	current := Event{outputSourceID: "output:first", ThreadID: "thread-current", TurnID: "turn-current", RunID: "run-current", Stream: &StreamObservation{
		Type: StreamObservationAssistantDelta, Text: "first", LogicalRequestID: "request", AttemptID: "attempt-1", AttemptEpoch: 1,
	}}
	if !actor.acceptLiveEvent(current) || len(actor.state.view.Items) != 1 || actor.state.view.Items[0].Text != "first" {
		t.Fatalf("current attempt was not accepted: %#v", actor.state)
	}
	newer := current
	newer.outputSourceID = "output:new"
	newer.Stream = &StreamObservation{Type: StreamObservationAssistantDelta, Text: "new", LogicalRequestID: "request", AttemptID: "attempt-2", AttemptEpoch: 2}
	if !actor.acceptLiveEvent(newer) || len(actor.state.view.Items) != 1 || actor.state.view.Items[0].Text != "new" {
		t.Fatalf("new attempt was not accepted: %#v", actor.state)
	}
	late := current
	late.Stream = &StreamObservation{Type: StreamObservationAssistantDelta, Text: "stale", LogicalRequestID: "request", AttemptID: "attempt-1", AttemptEpoch: 1}
	if actor.acceptLiveEvent(late) || len(actor.state.view.Items) != 1 || actor.state.view.Items[0].Text != "new" {
		t.Fatalf("late attempt changed draft: %#v", actor.state)
	}
	duplicateIdentity := newer
	duplicateIdentity.Stream = &StreamObservation{Type: StreamObservationAssistantDelta, Text: "other", LogicalRequestID: "request", AttemptID: "attempt-other", AttemptEpoch: 2}
	if actor.acceptLiveEvent(duplicateIdentity) || len(actor.state.view.Items) != 1 || actor.state.view.Items[0].Text != "new" {
		t.Fatalf("conflicting attempt changed draft: %#v", actor.state)
	}
}

func TestThreadRuntimeBeginRunResetsAttemptAndLiveOwnership(t *testing.T) {
	previousDone := make(chan struct{})
	nextDone := make(chan struct{})
	_, cancel := context.WithCancelCause(context.Background())
	actor := &threadRuntimeState{state: threadRuntimeData{
		turnID: "turn-old", runID: "run-old", logicalRequestID: "request-old",
		attemptID: "attempt-old-3", attemptEpoch: 3,
		openTextSegmentID: "assistant:turn-old:1", openTextKind: ThreadItemAssistant,
		executionDone: previousDone,
		view: ThreadView{
			ThreadID: "thread", TurnID: "turn-old", RunID: "run-old", Activity: ThreadActivityActive, ViewVersion: 4,
			Items: []ThreadItem{{ID: "assistant:turn-old:1", TurnID: "turn-old", RunID: "run-old", Kind: ThreadItemAssistant, Text: "partial", Live: true}},
		},
	}}
	previous, err := actor.beginRun(beginThreadRunInput{
		turnID: "turn-new", runID: "run-new", logicalRequestID: "request-new", cancel: cancel, executionDone: nextDone,
	})
	if err != nil {
		t.Fatal(err)
	}
	if previous != previousDone || actor.state.attemptID != "" || actor.state.attemptEpoch != 0 || actor.state.openTextSegmentID != "" || actor.state.openTextKind != "" {
		t.Fatalf("new Run retained old attempt/live ownership: %#v", actor.state)
	}
	if actor.state.view.RunID != "run-new" || actor.state.view.TurnID != "turn-new" || actor.state.view.RunProgress == nil || actor.state.view.RunProgress.Phase != ThreadRunPhasePreparing || actor.state.view.ViewVersion != 5 {
		t.Fatalf("new Run view = %#v", actor.state.view)
	}
	if actor.state.view.Items[0].Live {
		t.Fatalf("old live segment remained open: %#v", actor.state.view.Items)
	}
	if !actor.acceptLiveEvent(Event{ThreadID: "thread", TurnID: "turn-new", RunID: "run-new", Stream: &StreamObservation{
		Type: StreamObservationReasoningDelta, Text: "new", LogicalRequestID: "request-new", AttemptID: "attempt-new-1", AttemptEpoch: 1,
	}}) {
		t.Fatal("first attempt of the new Run was rejected")
	}
}

func TestThreadRuntimeDuplicateStreamEventKeepsOneAssistantIdentity(t *testing.T) {
	actor := &threadRuntimeState{state: threadRuntimeData{turnID: "turn-duplicate", runID: "run-duplicate", logicalRequestID: "request-duplicate", view: ThreadView{ThreadID: "thread-duplicate", TurnID: "turn-duplicate"}}}
	event := Event{outputSourceID: "output:duplicate", ThreadID: "thread-duplicate", TurnID: "turn-duplicate", RunID: "run-duplicate", Stream: &StreamObservation{
		Type: StreamObservationAssistantDelta, Text: "same", LogicalRequestID: "request-duplicate", AttemptID: "attempt-duplicate", AttemptEpoch: 1,
	}}
	if !actor.acceptLiveEvent(event) || !actor.acceptLiveEvent(event) {
		t.Fatal("duplicate stream event was unexpectedly rejected")
	}
	if len(actor.state.view.Items) != 1 || actor.state.view.Items[0].ID != "output:duplicate" {
		t.Fatalf("duplicate stream event created another assistant identity: %#v", actor.state.view.Items)
	}
}

func TestThreadServiceCancelIsIdempotentAcrossIdlePreparingWaitingAndTerminal(t *testing.T) {
	for _, mode := range []CancelMode{CancelModeImmediate, CancelModeGraceful} {
		t.Run(string(mode), func(t *testing.T) {
			t.Run("idle", func(t *testing.T) {
				_, service := testThreadService(t, newBlockingThreadGateway())
				created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create-idle-cancel"})
				if err != nil {
					t.Fatal(err)
				}
				view, err := service.Cancel(t.Context(), CancelInput{Mode: mode, ThreadID: created.ThreadID, RequestKey: "cancel-idle"})
				if err != nil || view.Activity != ThreadActivityIdle {
					t.Fatalf("idle cancel=%#v err=%v", view, err)
				}
			})

			t.Run("preparing", func(t *testing.T) {
				releaseFactory := make(chan struct{})
				gateway := newBlockingThreadGateway()
				agent, err := testAgent(gateway)
				if err != nil {
					t.Fatal(err)
				}
				host, err := Open(t.Context(), Options{Storage: storage.Memory()})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = host.Shutdown(context.Background()) })
				service, err := host.ThreadService(AgentFactoryFunc(func(ctx context.Context, _ AgentRequest) (*Agent, error) {
					select {
					case <-ctx.Done():
						return nil, ctx.Err()
					case <-releaseFactory:
						return agent, nil
					}
				}))
				if err != nil {
					t.Fatal(err)
				}
				created, _ := service.Create(t.Context(), CreateThreadInput{RequestKey: "create-preparing-cancel"})
				if _, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "prepare"}, RequestKey: "send-preparing"}); err != nil {
					t.Fatal(err)
				}
				if _, err := service.Cancel(t.Context(), CancelInput{Mode: mode, ThreadID: created.ThreadID, RequestKey: "cancel-preparing"}); err != nil {
					t.Fatal(err)
				}
				close(releaseFactory)
				cancelled := waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
					return view.Activity == ThreadActivityIdle && view.LastOutcome != nil && *view.LastOutcome == TurnOutcomeCancelled
				})
				if _, err := service.Cancel(t.Context(), CancelInput{Mode: mode, ThreadID: created.ThreadID, RequestKey: "cancel-preparing-again"}); err != nil || cancelled.Failure != nil {
					t.Fatalf("preparing cancel=%#v err=%v", cancelled, err)
				}
			})

			t.Run("waiting input", func(t *testing.T) {
				gateway := florettest.NewScriptedGateway(
					provider.Identity{Provider: "test", Model: "scripted", StateCompatibilityKey: "test:scripted:v1"},
					provider.Capabilities{Reasoning: provider.ReasoningUnsupported},
					florettest.Step{Events: []provider.Event{
						{Type: provider.EventToolCalls, ToolCalls: []provider.ToolCall{{ID: "ask-cancel", Name: "ask_user", Args: `{"reason_code":"missing_external_input","required_from_user":["q"],"evidence_refs":[],"questions":[{"id":"q","header":"Question","question":"Continue?","response_mode":"write","is_secret":false}]}`}}},
						{Type: provider.EventDone, Reason: "tool_calls"},
					}},
					florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "after cancel"}, {Type: provider.EventDone, Reason: "stop"}}},
				)
				_, service := testThreadService(t, gateway)
				created, _ := service.Create(t.Context(), CreateThreadInput{RequestKey: "create-waiting-cancel"})
				_, _ = service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "wait"}, RequestKey: "send-waiting"})
				waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool { return view.Attention.InputCount == 1 })
				if _, err := service.Cancel(t.Context(), CancelInput{Mode: mode, ThreadID: created.ThreadID, RequestKey: "cancel-waiting"}); err != nil {
					t.Fatal(err)
				}
				view := waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
					return view.Activity == ThreadActivityIdle && view.Attention.InputCount == 0
				})
				if len(view.Interactions) != 1 || !view.Interactions[0].Resolved || view.Interactions[0].Resolution == nil || view.Interactions[0].Resolution.Outcome != "cancelled" {
					t.Fatalf("waiting cancel=%#v", view)
				}
				if _, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "continue after cancel"}, RequestKey: "send-after-waiting-cancel"}); err != nil {
					t.Fatal(err)
				}
				waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
					return view.Activity == ThreadActivityIdle && view.LastOutcome != nil && *view.LastOutcome == TurnOutcomeCompleted
				})
				requests := gateway.Requests()
				if len(requests) != 2 {
					t.Fatalf("provider requests=%d, want 2", len(requests))
				}
				calls := 0
				results := 0
				for _, message := range requests[1].Messages {
					for _, call := range message.ToolCalls {
						if call.Name == "ask_user" && call.ID == "ask-cancel" {
							calls++
						}
					}
					if message.ToolResult != nil && message.ToolResult.ToolName == "ask_user" && message.ToolResult.CallID == "ask-cancel" {
						results++
						if !strings.Contains(message.ToolResult.Text, `"outcome":"cancelled"`) {
							t.Errorf("unexpected ask_user cancellation result: %q", message.ToolResult.Text)
						}
					}
				}
				if calls != 1 || results != 1 {
					t.Fatalf("cancelled ask_user calls=%d results=%d messages=%#v", calls, results, requests[1].Messages)
				}
			})

			t.Run("terminal", func(t *testing.T) {
				gateway := florettest.NewScriptedGateway(
					provider.Identity{Provider: "test", Model: "scripted", StateCompatibilityKey: "test:scripted:v1"},
					provider.Capabilities{Reasoning: provider.ReasoningUnsupported},
					florettest.Step{Events: []provider.Event{{Type: provider.EventDone, Reason: "stop"}}},
				)
				_, service := testThreadService(t, gateway)
				created, _ := service.Create(t.Context(), CreateThreadInput{RequestKey: "create-terminal-cancel"})
				_, _ = service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "finish"}, RequestKey: "send-terminal"})
				before := waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
					return view.Activity == ThreadActivityIdle && view.LastOutcome != nil
				})
				if *before.LastOutcome != TurnOutcomeFailed || before.Failure == nil || strings.TrimSpace(before.Failure.Message) == "" {
					t.Fatalf("empty terminal response=%#v, want failed outcome with an error", before)
				}
				after, err := service.Cancel(t.Context(), CancelInput{Mode: mode, ThreadID: created.ThreadID, RequestKey: "cancel-terminal"})
				if err != nil || after.LastOutcome == nil || *after.LastOutcome != *before.LastOutcome {
					t.Fatalf("terminal cancel before=%#v after=%#v err=%v", before, after, err)
				}
			})

		})
	}
}

func TestThreadServiceSendCarriesSupplementalContextToProvider(t *testing.T) {
	gateway := florettest.NewScriptedGateway(
		provider.Identity{Provider: "test", Model: "scripted", StateCompatibilityKey: "test:scripted:v1"},
		provider.Capabilities{Reasoning: provider.ReasoningUnsupported},
		florettest.Step{Events: []provider.Event{{Type: provider.EventDone, Reason: "stop"}}},
	)
	_, service := testThreadService(t, gateway)
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create-supplemental"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = service.Send(t.Context(), SendInput{
		ThreadID: created.ThreadID,
		Input:    UserInput{Text: "edit the linked file"},
		SupplementalContext: []TurnSupplementalContextItem{{
			Kind: "file_path", Title: "User-selected file", Text: "The user explicitly selected this file for this turn.",
			Metadata: map[string]string{"label": "notes.md"}, Sensitive: true,
		}},
		RequestKey: "send-supplemental",
	})
	if err != nil {
		t.Fatal(err)
	}
	waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return view.Activity == ThreadActivityIdle && view.LastOutcome != nil
	})
	requests := gateway.Requests()
	if len(requests) == 0 {
		t.Fatal("provider received no request")
	}
	var found bool
	for _, message := range requests[0].Messages {
		if strings.Contains(message.Text, "notes.md") && strings.Contains(message.Text, "explicitly selected") {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("provider request omitted supplemental file context: %#v", requests[0].Messages)
	}
}

func TestThreadServiceRestartHydratesAcceptedTurnAndDurableQueue(t *testing.T) {
	path := t.TempDir() + "/thread-runtime.db"
	firstAgent, err := testAgent(newBlockingThreadGateway())
	if err != nil {
		t.Fatal(err)
	}
	firstHost, err := Open(t.Context(), Options{Storage: storage.SQLite(path)})
	if err != nil {
		t.Fatal(err)
	}
	typedFirstService, err := firstHost.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return firstAgent, nil }))
	if err != nil {
		t.Fatal(err)
	}
	firstService := typedFirstService.(*threadRuntimeService)
	created, err := firstService.Create(t.Context(), CreateThreadInput{RequestKey: "create-restart"})
	if err != nil {
		t.Fatal(err)
	}
	turnID, runID, err := firstHost.nextTurnRunIDs()
	if err != nil {
		t.Fatal(err)
	}
	input := UserInput{Text: "resume me"}
	inputFingerprint, _ := stableFingerprint(input)
	acceptRequest := sessiontree.AcceptTurnRequest{
		ThreadID: created.ThreadID.String(), TurnID: turnID.String(), RunID: runID.String(), LogicalRequestID: "send-restart",
		Input: session.Message{Role: session.User, Content: input.Text}, InputRequestFingerprint: inputFingerprint, Now: time.Now().UTC(),
	}
	acceptRequest.RequestFingerprint, err = sessiontree.TurnAcceptanceRequestFingerprint(acceptRequest)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := firstHost.store.repo.(sessiontree.RuntimeTurnRepo).AcceptTurn(t.Context(), acceptRequest); err != nil {
		t.Fatal(err)
	}
	firstSummaries, err := firstService.List(t.Context(), ThreadScope{})
	if err != nil {
		t.Fatal(err)
	}
	if len(firstSummaries) != 1 || firstSummaries[0].Title != "resume me" || firstSummaries[0].TitleStatus != ThreadTitleStatusReady {
		t.Fatalf("accepted thread summary = %#v", firstSummaries)
	}
	queued := QueuedInput{ID: "queue:queue-restart", RequestKey: "queue-restart", Input: UserInput{Text: "queued"}, CreatedAt: time.Now().UTC()}
	queueFingerprint, _ := stableFingerprint(queued.Input)
	if err := firstService.appendQueueFact(t.Context(), created.ThreadID, sessiontree.EntryQueueAdded, queued.ID, queued.RequestKey, queueFingerprint, queued, nil); err != nil {
		t.Fatal(err)
	}
	if err := firstHost.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}

	secondGateway := florettest.NewScriptedGateway(
		provider.Identity{Provider: "test", Model: "scripted", StateCompatibilityKey: "test:scripted:v1"},
		provider.Capabilities{Reasoning: provider.ReasoningUnsupported},
		florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "resumed"}, {Type: provider.EventDone, Reason: "stop"}}},
		florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "queued done"}, {Type: provider.EventDone, Reason: "stop"}}},
	)
	secondAgent, err := testAgent(secondGateway)
	if err != nil {
		t.Fatal(err)
	}
	secondHost, err := Open(t.Context(), Options{Storage: storage.SQLite(path)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = secondHost.Shutdown(context.Background()) })
	secondService, err := secondHost.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return secondAgent, nil }))
	if err != nil {
		t.Fatal(err)
	}
	preHydrationSummaries, err := secondService.List(t.Context(), ThreadScope{})
	if err != nil {
		t.Fatal(err)
	}
	if len(preHydrationSummaries) != 1 || preHydrationSummaries[0].Activity != ThreadActivityActive ||
		preHydrationSummaries[0].TurnID != turnID || preHydrationSummaries[0].QueueCount != 1 ||
		preHydrationSummaries[0].LastItemPreview != "resume me" || preHydrationSummaries[0].LastItemAt.IsZero() {
		t.Fatalf("pre-hydration summary=%#v", preHydrationSummaries)
	}
	windowScope := threadquery.Scope{Authority: "recovery-test", ThreadIDs: []identity.ThreadID{created.ThreadID}}
	sub, err := secondService.(*threadRuntimeService).SubscribeWindowUpdates(t.Context(), windowScope)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	if err := sub.SetWindow(t.Context(), windowScope, ThreadWindowInput{ThreadID: created.ThreadID}); err != nil {
		t.Fatal(err)
	}
	for update := nextUpdate(t, sub); update.Window == nil; update = nextUpdate(t, sub) {
	}
	hydrated, err := secondService.View(t.Context(), created.ThreadID)
	if err != nil || hydrated.Activity != ThreadActivityActive || len(hydrated.Queue) != 1 {
		t.Fatalf("hydrated=%#v err=%v", hydrated, err)
	}
	restartedSummaries, err := secondService.List(t.Context(), ThreadScope{})
	if err != nil {
		t.Fatal(err)
	}
	if len(restartedSummaries) != 1 || restartedSummaries[0].Title != "resume me" || restartedSummaries[0].TitleStatus != ThreadTitleStatusReady {
		t.Fatalf("restarted thread summary = %#v", restartedSummaries)
	}
	completed := waitThreadView(t, secondService, created.ThreadID, func(view ThreadView) bool {
		return view.Activity == ThreadActivityIdle && len(view.Queue) == 0 && view.LastOutcome != nil && *view.LastOutcome == TurnOutcomeCompleted
	})
	if len(secondGateway.Requests()) != 2 || countThreadItems(completed.Items, ThreadItemUser) != 2 {
		t.Fatalf("restart requests=%d view=%#v", len(secondGateway.Requests()), completed)
	}
}

func TestThreadServiceCanonicalEffectResultNormalizesInvalidUTF8Once(t *testing.T) {
	path := t.TempDir() + "/effect-result-utf8.db"
	gateway := florettest.NewScriptedGateway(
		provider.Identity{Provider: "test", Model: "scripted", StateCompatibilityKey: "test:scripted:v1"},
		provider.Capabilities{Reasoning: provider.ReasoningUnsupported},
		florettest.Step{Events: []provider.Event{
			{Type: provider.EventToolCalls, ToolCalls: []provider.ToolCall{{ID: "utf8-tool", Name: "utf8_shell", Args: `{}`}}},
			{Type: provider.EventDone, Reason: "tool_calls"},
		}},
		florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "done"}, {Type: provider.EventDone, Reason: "stop"}}},
	)
	var toolRuns atomic.Int32
	invalidOutput := "valid prefix " + string([]byte{0xe8, 0xa2})
	exitCode := 0
	effectTool := tools.Define[map[string]any](
		tools.Definition{
			Name: "utf8_shell", InputSchema: tools.StrictObject(map[string]any{}, nil),
			Effects: []tools.Effect{tools.EffectShell}, Permission: tools.PermissionSpec{Mode: tools.PermissionAllow},
		},
		nil, nil,
		func(context.Context, tools.Invocation[map[string]any]) (tools.Result, error) {
			toolRuns.Add(1)
			return tools.Result{
				Text: invalidOutput,
				Activity: &tools.ActivityPresentation{
					Label: "UTF-8 shell", Renderer: tools.ActivityRendererTerminal,
					Payload: tools.TerminalActivityPayload{Status: string(observation.ActivityStatusSuccess), Output: invalidOutput, ExitCode: &exitCode},
				},
			}, nil
		},
	)
	agent, err := testAgent(gateway,
		WithAgentTools(effectTool),
		WithAgentEffectAuthorization(EffectAuthorizationGateFunc(func(ctx context.Context, request EffectAuthorizationRequest, effect AuthorizedEffect) (EffectDispatchResult, error) {
			return effect(ctx, EffectAuthorizationProof{
				EffectAttemptID: request.EffectAttemptID, RequestFingerprint: request.RequestFingerprint,
				ThreadID: request.ThreadID, TurnID: request.TurnID, RunID: request.RunID, ToolCallID: request.ToolCallID,
				PolicyRevision: "test-policy", AuditReference: "test-audit", AuditHash: "test-audit-hash", AuthorizedAt: time.Now().UTC(),
			})
		})),
	)
	if err != nil {
		t.Fatal(err)
	}
	host, err := Open(t.Context(), Options{Storage: storage.SQLite(path)})
	if err != nil {
		t.Fatal(err)
	}
	service, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
	if err != nil {
		t.Fatal(err)
	}
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create-effect-result-utf8"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "run"}, RequestKey: "send-effect-result-utf8"}); err != nil {
		t.Fatal(err)
	}
	completed := waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return view.Activity == ThreadActivityIdle && view.LastOutcome != nil
	})
	if *completed.LastOutcome != TurnOutcomeCompleted || completed.Failure != nil {
		t.Fatalf("completed view=%#v", completed)
	}
	if toolRuns.Load() != 1 {
		t.Fatalf("tool runs=%d, want 1", toolRuns.Load())
	}
	entries, err := host.store.repo.Entries(t.Context(), created.ThreadID.String())
	if err != nil {
		t.Fatal(err)
	}
	canonicalResults := 0
	for _, entry := range entries {
		if entry.Type != sessiontree.EntryToolResult {
			continue
		}
		canonicalResults++
		if !utf8.ValidString(entry.Message.Content) || !strings.Contains(entry.Message.Content, "\uFFFD") {
			t.Fatalf("canonical result content=%q, want valid UTF-8 replacement", entry.Message.Content)
		}
	}
	if canonicalResults != 1 {
		t.Fatalf("canonical tool results=%d, want 1", canonicalResults)
	}
	var output string
	for _, item := range completed.Items {
		if item.Kind != ThreadItemTool || item.Activity == nil || item.Activity.Presentation == nil {
			continue
		}
		terminal, ok := item.Activity.Presentation.Payload.(tools.TerminalActivityPayload)
		if ok {
			output = terminal.Output
		}
	}
	if output == "" || !utf8.ValidString(output) || !strings.Contains(output, "\uFFFD") {
		t.Fatalf("canonical terminal output=%q, want valid UTF-8 replacement", output)
	}
	if err := host.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(t.Context(), Options{Storage: storage.SQLite(path)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Shutdown(context.Background()) })
	reopenedService, err := reopened.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
	if err != nil {
		t.Fatal(err)
	}
	view, err := reopenedService.View(t.Context(), created.ThreadID)
	if err != nil || view.LastOutcome == nil || *view.LastOutcome != TurnOutcomeCompleted {
		t.Fatalf("reopened view=%#v err=%v", view, err)
	}
}

func testAgent(gateway provider.Gateway, options ...AgentOption) (*Agent, error) {
	return NewAgent(config.AgentConfig{
		Profile: config.AgentProfile{ID: "test", Name: "Test"}, SystemPrompt: "Test.",
		Context: config.ContextPolicy{ContextWindowTokens: config.DefaultContextWindowTokens},
	}, gateway, options...)
}

func waitForCanonicalEntry(t *testing.T, host *Host, threadID identity.ThreadID, entryID string) error {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := host.store.repo.Entry(t.Context(), threadID.String(), entryID); err == nil {
			return nil
		}
		time.Sleep(5 * time.Millisecond)
	}
	return errors.New("canonical entry did not appear: " + entryID)
}

func waitForAtomic(t *testing.T, value *atomic.Int32, want int32) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if value.Load() == want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("atomic value=%d, want %d", value.Load(), want)
}

func countThreadItems(items []ThreadItem, kind ThreadItemKind) int {
	count := 0
	for _, item := range items {
		if item.Kind == kind {
			count++
		}
	}
	return count
}

func assertExactThreadItemIdentities(t *testing.T, items []ThreadItem) {
	t.Helper()
	for index, item := range items {
		if item.TurnID == "" || item.RunID == "" {
			t.Fatalf("item[%d] has incomplete execution identity: %#v", index, item)
		}
		if item.Interaction != nil && (item.Interaction.TurnID != item.TurnID || item.Interaction.RunID != item.RunID) {
			t.Fatalf("item[%d] interaction identity conflicts with item: %#v", index, item)
		}
	}
}

type orderedThreadItemExpectation struct {
	kind   ThreadItemKind
	text   string
	toolID string
}

type orderedThreadItemIdentitySnapshot struct {
	ID      string
	TurnID  identity.TurnID
	RunID   identity.RunID
	Ordinal uint64
}

func threadItemKinds(items []ThreadItem, kinds ...ThreadItemKind) bool {
	if len(items) != len(kinds) {
		return false
	}
	for index := range kinds {
		if items[index].Kind != kinds[index] {
			return false
		}
	}
	return true
}

func assertOrderedThreadItems(t *testing.T, items []ThreadItem, expected []orderedThreadItemExpectation) {
	t.Helper()
	if len(items) != len(expected) {
		t.Fatalf("ordered items=%#v, want %d items", items, len(expected))
	}
	seenIDs := make(map[string]struct{}, len(items))
	for index, want := range expected {
		item := items[index]
		if item.ID == "" || item.Ordinal != uint64(index+1) || item.Kind != want.kind {
			t.Fatalf("ordered item[%d]=%#v, want kind=%q ordinal=%d", index, item, want.kind, index+1)
		}
		if _, duplicate := seenIDs[item.ID]; duplicate {
			t.Fatalf("ordered item ID %q is duplicated: %#v", item.ID, items)
		}
		seenIDs[item.ID] = struct{}{}
		if want.text != "" && item.Text != want.text {
			t.Fatalf("ordered item[%d] text=%q, want %q", index, item.Text, want.text)
		}
		if want.toolID != "" && (item.Activity == nil || item.Activity.ToolID != want.toolID) {
			t.Fatalf("ordered item[%d] activity=%#v, want tool %q", index, item.Activity, want.toolID)
		}
	}
}

func orderedThreadItemIdentity(items []ThreadItem) []orderedThreadItemIdentitySnapshot {
	out := make([]orderedThreadItemIdentitySnapshot, len(items))
	for index, item := range items {
		out[index] = orderedThreadItemIdentitySnapshot{ID: item.ID, TurnID: item.TurnID, RunID: item.RunID, Ordinal: item.Ordinal}
	}
	return out
}

func assertStableThreadItemPrefix(t *testing.T, prefix []orderedThreadItemIdentitySnapshot, items []ThreadItem) {
	t.Helper()
	if len(items) < len(prefix) {
		t.Fatalf("ordered sequence shrank from %d to %d: %#v", len(prefix), len(items), items)
	}
	for index, want := range prefix {
		if items[index].ID != want.ID || items[index].TurnID != want.TurnID || items[index].RunID != want.RunID || items[index].Ordinal != want.Ordinal {
			t.Fatalf("ordered prefix changed at %d: got=(%q,%s,%s,%d) want=(%q,%s,%s,%d)", index, items[index].ID, items[index].TurnID, items[index].RunID, items[index].Ordinal, want.ID, want.TurnID, want.RunID, want.Ordinal)
		}
	}
}

func unresolvedApprovalCount(view ThreadView) int {
	count := 0
	for _, interaction := range view.Interactions {
		if interaction.Kind == ThreadInteractionApproval && !interaction.Resolved {
			count++
		}
	}
	return count
}

func unresolvedApprovalID(view ThreadView) string {
	for _, interaction := range view.Interactions {
		if interaction.Kind == ThreadInteractionApproval && !interaction.Resolved {
			return interaction.ID
		}
	}
	return ""
}

func threadToolStatus(items []ThreadItem, toolID string) observation.ActivityStatus {
	for _, item := range items {
		if item.Kind == ThreadItemTool && item.Activity != nil && item.Activity.ToolID == toolID {
			return item.Activity.Status
		}
	}
	return ""
}

func assertToolInteractionState(t *testing.T, items []ThreadItem, toolID string, resolved bool) {
	t.Helper()
	for _, item := range items {
		if item.Kind == ThreadItemTool && item.Activity != nil && item.Activity.ToolID == toolID {
			if item.Interaction == nil || item.Interaction.Kind != ThreadInteractionApproval || item.Interaction.Resolved != resolved {
				t.Fatalf("tool %q interaction=%#v, want resolved=%v", toolID, item.Interaction, resolved)
			}
			return
		}
	}
	t.Fatalf("tool %q is missing from %#v", toolID, items)
}

func assertThreadToolTerminal(t *testing.T, items []ThreadItem, toolID string) {
	t.Helper()
	for _, item := range items {
		if item.Kind == ThreadItemTool && item.Activity != nil && item.Activity.ToolID == toolID {
			if item.Live || item.Activity.Status != observation.ActivityStatusSuccess {
				t.Fatalf("tool %q terminal item=%#v", toolID, item)
			}
			return
		}
	}
	t.Fatalf("tool %q is missing from %#v", toolID, items)
}

func assertNoLiveThreadItems(t *testing.T, items []ThreadItem) {
	t.Helper()
	for _, item := range items {
		if item.Live {
			t.Fatalf("terminal sequence retains live item %#v", item)
		}
	}
}

func waitString(t *testing.T, values <-chan string) string {
	t.Helper()
	select {
	case value := <-values:
		return value
	case <-time.After(3 * time.Second):
		t.Fatal("ordered presentation tool checkpoint timed out")
		return ""
	}
}

func assertSubscriptionThreadItems(t *testing.T, subscription *WorkspaceSubscription, threadID identity.ThreadID, expected []ThreadItem) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	for {
		view, err := subscription.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if view.ThreadID == threadID && sameThreadItemCheckpoint(view.Items, expected) {
			return
		}
	}
}

func sameThreadItemCheckpoint(items, expected []ThreadItem) bool {
	if len(items) != len(expected) {
		return false
	}
	for index := range expected {
		left, right := items[index], expected[index]
		if left.ID != right.ID || left.Ordinal != right.Ordinal || left.Kind != right.Kind || left.Text != right.Text || left.Live != right.Live {
			return false
		}
		if (left.Activity == nil) != (right.Activity == nil) || (left.Interaction == nil) != (right.Interaction == nil) {
			return false
		}
		if left.Activity != nil && (left.Activity.ToolID != right.Activity.ToolID || left.Activity.Status != right.Activity.Status) {
			return false
		}
		if left.Interaction != nil && (left.Interaction.ID != right.Interaction.ID || left.Interaction.Resolved != right.Interaction.Resolved) {
			return false
		}
	}
	return true
}

func TestThreadViewJSONRemainsDetachedFromSubscriptionMutation(t *testing.T) {
	// Keep the replaceable-current contract honest for host transports.
	view := ThreadView{
		ThreadID: "thread-json", Items: []ThreadItem{{ID: "item", TurnID: "turn-json", RunID: "run-json", Kind: ThreadItemAssistant, Text: "ok"}},
		Failure: &ThreadTurnFailure{Code: ThreadTurnFailureEngineContract, Message: "failed"},
	}
	cloned := cloneThreadRuntimeView(view)
	cloned.Failure.Message = "changed"
	if view.Failure.Message != "failed" {
		t.Fatalf("failure clone mutated source: %#v", view.Failure)
	}
	encoded, err := json.Marshal(cloned)
	if err != nil || len(encoded) == 0 || !json.Valid(encoded) {
		t.Fatalf("view json=%q err=%v", encoded, err)
	}
}

func TestThreadServiceProjectsTypedCanonicalFailureInViewAndSummary(t *testing.T) {
	path := t.TempDir() + "/typed-failure.db"
	gateway := florettest.NewScriptedGateway(
		provider.Identity{Provider: "test", Model: "scripted", StateCompatibilityKey: "test:scripted:v1"},
		provider.Capabilities{Reasoning: provider.ReasoningUnsupported},
		florettest.Step{ReturnError: errors.New("provider unavailable")},
	)
	agent, err := testAgent(gateway)
	if err != nil {
		t.Fatal(err)
	}
	host, err := Open(t.Context(), Options{Storage: storage.SQLite(path)})
	if err != nil {
		t.Fatal(err)
	}
	service, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
	if err != nil {
		t.Fatal(err)
	}
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create-typed-failure"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "fail"}, RequestKey: "send-typed-failure"}); err != nil {
		t.Fatal(err)
	}
	failed := waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
		return view.Activity == ThreadActivityIdle && view.LastOutcome != nil
	})
	if *failed.LastOutcome != TurnOutcomeFailed || failed.Failure == nil ||
		failed.Failure.Code != ThreadTurnFailureProvider || failed.Failure.Message != "provider unavailable" {
		t.Fatalf("failed view=%#v", failed)
	}
	summaries, err := service.List(t.Context(), ThreadScope{})
	if err != nil || len(summaries) != 1 || summaries[0].Failure == nil ||
		summaries[0].Failure.Code != ThreadTurnFailureProvider {
		t.Fatalf("summaries=%#v err=%v", summaries, err)
	}
	if err := host.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}

	reopenedHost, err := Open(t.Context(), Options{Storage: storage.SQLite(path)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopenedHost.Shutdown(context.Background()) })
	reopenedService, err := reopenedHost.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := reopenedService.View(t.Context(), created.ThreadID)
	if err != nil || reopened.Failure == nil || reopened.Failure.Code != ThreadTurnFailureProvider {
		t.Fatalf("reopened=%#v err=%v", reopened, err)
	}
}

func waitThreadView(t *testing.T, service ThreadService, threadID identity.ThreadID, ready func(ThreadView) bool) ThreadView {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		view, err := service.View(t.Context(), threadID)
		if err != nil {
			t.Fatal(err)
		}
		if ready(view) {
			return view
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("thread %s did not converge: turn=%s activity=%s outcome=%v failure=%+v", threadID, view.TurnID, view.Activity, view.LastOutcome, view.Failure)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func waitThreadExecutionDone(t *testing.T, service *threadRuntimeService, threadID identity.ThreadID) {
	t.Helper()
	actor := service.runtime(threadID)
	actor.mu.Lock()
	done := actor.state.executionDone
	actor.mu.Unlock()
	if done == nil {
		return
	}
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("thread execution did not finish")
	}
}

func TestThreadRuntimeKeepsAnswerWhenHistoricalRequestFollowsResolution(t *testing.T) {
	var payload map[string]any
	if err := json.Unmarshal([]byte(cancelHistoryAskArgs), &payload); err != nil {
		t.Fatal(err)
	}
	call := sessiontree.Entry{ID: "ask", ThreadID: "thread", TurnID: "turn", RunID: "run", Type: sessiontree.EntryToolCall,
		Message: session.Message{Role: session.Assistant, Kind: session.MessageKindControlSignal, ToolCallID: "ask", ToolName: "ask_user",
			ControlSignal: &session.ControlSignalView{Name: "ask_user", CallID: "ask", Disposition: "waiting", Payload: payload}},
	}
	input, _, err := waitingInputFromControlSignal(call.Message.ControlSignal)
	if err != nil {
		t.Fatal(err)
	}
	askedPayload, err := json.Marshal(ThreadInteraction{ID: "ask", TurnID: "turn", RunID: "run", Kind: ThreadInteractionInput, Input: input})
	if err != nil {
		t.Fatal(err)
	}
	asked := sessiontree.Entry{ID: "interaction-requested:ask", ThreadID: "thread", TurnID: "turn", RunID: "run", Type: sessiontree.EntryInteractionAsked, Payload: askedPayload}
	done := sessiontree.Entry{ID: "interaction-resolved:ask", ThreadID: "thread", TurnID: "turn", RunID: "run", Type: sessiontree.EntryInteractionDone, Payload: json.RawMessage(`{"accepted":true,"input":{"q":"yes"}}`)}
	for _, entries := range [][]sessiontree.Entry{{call, done}, {call, asked, done}, {call, done, asked}} {
		items, interactions, err := threadRuntimeItemsFromEntries(entries)
		if err != nil {
			t.Fatal(err)
		}
		if len(interactions) != 1 || !interactions[0].Resolved || interactions[0].Resolution.Input["q"] != "yes" || len(items) != 1 || !items[0].Interaction.Resolved {
			t.Fatalf("answer lost: interactions=%#v items=%#v", interactions, items)
		}
		summary, err := threadSummaryFromCanonicalPath(sessiontree.ThreadMeta{ID: "thread"}, entries)
		if err != nil || summary.Attention.InputCount != 0 || summary.PendingInput != nil {
			t.Fatalf("answered question needs attention: %#v err=%v", summary, err)
		}
	}
}
