package runtime

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/floegence/floret/v7/florettest"
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/sessiontree"
	"github.com/floegence/floret/v7/provider"
	"github.com/floegence/floret/v7/storage"
	"github.com/floegence/floret/v7/tools"
)

type steeringGateway struct {
	mu          sync.Mutex
	requests    []provider.Request
	started     chan struct{}
	interrupted chan struct{}
}

func (g *steeringGateway) Identity() provider.Identity {
	return provider.Identity{Provider: "test", Model: "steering", StateCompatibilityKey: "test:steering"}
}
func (g *steeringGateway) Capabilities() provider.Capabilities {
	return provider.Capabilities{Reasoning: provider.ReasoningUnsupported}
}
func (g *steeringGateway) Stream(ctx context.Context, request provider.Request) (<-chan provider.Event, error) {
	g.mu.Lock()
	g.requests = append(g.requests, request)
	n := len(g.requests)
	g.mu.Unlock()
	events := make(chan provider.Event, 2)
	if n == 1 {
		close(g.started)
		go func() { defer close(events); <-ctx.Done(); close(g.interrupted) }()
	} else {
		events <- provider.Event{Type: provider.EventDelta, Text: "guided"}
		events <- provider.Event{Type: provider.EventDone, Reason: "stop"}
		close(events)
	}
	return events, nil
}
func TestSteerDuringRetryPreparationReachesProviderOncePerRetry(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	gateway := florettest.NewScriptedGateway(provider.Identity{Provider: "test", Model: "steering", StateCompatibilityKey: "steering"}, provider.Capabilities{Reasoning: provider.ReasoningUnsupported},
		florettest.Step{ReturnError: errors.New("first failure")},
		florettest.Step{ReturnError: errors.New("second failure")},
		florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "continued"}, {Type: provider.EventDone, Reason: "stop"}}})
	agent, err := testAgent(gateway, WithAgentProviderRetryPolicy(ProviderRetryPolicy{Disabled: true}))
	if err != nil {
		t.Fatal(err)
	}
	host, err := Open(ctx, Options{Storage: storage.Memory()})
	if err != nil {
		t.Fatal(err)
	}
	defer host.Shutdown(context.Background())
	preparing, release := make(chan struct{}), make(chan struct{})
	service, err := host.ThreadService(AgentFactoryFunc(func(factoryCtx context.Context, req AgentRequest) (*Agent, error) {
		if req.RequestKey == "retry-first" {
			close(preparing)
			select {
			case <-release:
			case <-factoryCtx.Done():
				return nil, factoryCtx.Err()
			}
		}
		return agent, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	created, err := service.Create(ctx, CreateThreadInput{RequestKey: "create"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.Send(ctx, SendInput{ThreadID: created.ThreadID, RequestKey: "send", Input: UserInput{Text: "original"}}); err != nil {
		t.Fatal(err)
	}
	waitIdle := func() ThreadView {
		return waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool { return view.Activity == ThreadActivityIdle && view.LastOutcome != nil })
	}
	first := waitIdle()
	if _, err := service.Retry(ctx, RetryInput{ThreadID: created.ThreadID, SourceTurnID: first.TurnID, RequestKey: "retry-first"}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-preparing:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	accepted, err := service.(ThreadSteeringCommandService).SteerAck(ctx, SteerInput{ThreadID: created.ThreadID, RequestKey: "guide", Input: UserInput{Text: "continue"}})
	close(release)
	if err != nil {
		t.Fatal(err)
	}
	second := waitIdle()
	if second.TurnID != accepted.TurnID || second.Failure == nil || second.Failure.Code != ThreadTurnFailureProvider {
		t.Fatalf("steered retry: %+v", second.Failure)
	}
	if _, err := service.Retry(ctx, RetryInput{ThreadID: created.ThreadID, SourceTurnID: second.TurnID, RequestKey: "retry-second"}); err != nil {
		t.Fatal(err)
	}
	final := waitIdle()
	if final.LastOutcome == nil || *final.LastOutcome != TurnOutcomeCompleted || final.TurnID == second.TurnID {
		t.Fatalf("final retry: %+v", final.Failure)
	}
	requests := gateway.Requests()
	if len(requests) != 3 {
		t.Fatalf("requests=%d", len(requests))
	}
	for _, request := range requests[1:] {
		count := 0
		for _, message := range request.Messages {
			if message.Text == "continue" {
				count++
			}
		}
		if count != 1 {
			t.Fatalf("steering count=%d", count)
		}
	}
}

func TestSteerInterruptsProviderAndContinuesSameExecution(t *testing.T) {
	gateway := &steeringGateway{started: make(chan struct{}), interrupted: make(chan struct{})}
	_, service := testThreadService(t, gateway)
	child, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create"})
	if err != nil {
		t.Fatal(err)
	}
	first, err := service.Send(t.Context(), SendInput{ThreadID: child.ThreadID, Input: UserInput{Text: "original"}, RequestKey: "first"})
	if err != nil {
		t.Fatal(err)
	}
	waitClosed(t, gateway.started, "provider did not start")
	controller, ok := service.(ThreadSteeringController)
	if !ok {
		t.Fatal("thread steering capability is missing")
	}
	command := SteerInput{ThreadID: child.ThreadID, Input: UserInput{Text: "new direction", References: []MessageReference{{ReferenceID: "source", Kind: MessageReferenceText, Label: "Source", Text: "complete source"}}, Context: []MessageContextItem{{Kind: "facts", Title: "Facts", Text: "frozen context"}}}, RequestKey: "guide"}
	accepted, err := controller.Steer(t.Context(), command)
	if err != nil {
		t.Fatal(err)
	}
	if len(accepted.Queue) != 0 || accepted.TurnID != first.TurnID || accepted.RunID != first.RunID {
		t.Fatalf("steer changed execution or queued input: %#v", accepted)
	}
	waitClosed(t, gateway.interrupted, "old provider was not interrupted")
	final := waitThreadView(t, service, child.ThreadID, func(v ThreadView) bool { return v.Activity == ThreadActivityIdle })
	if final.LastOutcome == nil || *final.LastOutcome != TurnOutcomeCompleted || final.TurnID != first.TurnID || final.RunID != first.RunID {
		t.Fatalf("final=%#v", final)
	}
	gateway.mu.Lock()
	requests := append([]provider.Request(nil), gateway.requests...)
	gateway.mu.Unlock()
	if len(requests) != 2 {
		t.Fatalf("provider requests=%d", len(requests))
	}
	found := false
	for _, message := range requests[1].Messages {
		if strings.Contains(message.Text, "new direction") && strings.Contains(message.Text, "complete source") && strings.Contains(message.Text, "frozen context") {
			found = true
		}
	}
	if !found {
		t.Fatalf("steering was not in provider context: %#v", requests[1].Messages)
	}
	if _, err := controller.Steer(t.Context(), command); err != nil {
		t.Fatal(err)
	}
	command.Input.Text = "conflicting"
	if _, err := controller.Steer(t.Context(), command); !errors.Is(err, ErrRequestConflict) {
		t.Fatalf("conflict=%v", err)
	}
}

func TestSteerAckInterruptsProviderAndContinuesSameExecution(t *testing.T) {
	gateway := &steeringGateway{started: make(chan struct{}), interrupted: make(chan struct{})}
	_, service := testThreadService(t, gateway)
	child, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create"})
	if err != nil {
		t.Fatal(err)
	}
	first, err := service.Send(t.Context(), SendInput{ThreadID: child.ThreadID, Input: UserInput{Text: "original"}, RequestKey: "first"})
	if err != nil {
		t.Fatal(err)
	}
	waitClosed(t, gateway.started, "provider did not start")
	controller, ok := service.(ThreadSteeringCommandService)
	if !ok {
		t.Fatal("thread steering capability is missing")
	}
	command := SteerInput{ThreadID: child.ThreadID, Input: UserInput{Text: "new direction", References: []MessageReference{{ReferenceID: "source", Kind: MessageReferenceText, Label: "Source", Text: "complete source"}}, Context: []MessageContextItem{{Kind: "facts", Title: "Facts", Text: "frozen context"}}}, RequestKey: "guide"}
	accepted, err := controller.SteerAck(t.Context(), command)
	if err != nil {
		t.Fatal(err)
	}
	if accepted.TurnID != first.TurnID || accepted.RunID != first.RunID {
		t.Fatalf("steer changed execution or queued input: %#v", accepted)
	}
	waitClosed(t, gateway.interrupted, "old provider was not interrupted")
	final := waitThreadView(t, service, child.ThreadID, func(v ThreadView) bool { return v.Activity == ThreadActivityIdle })
	if final.LastOutcome == nil || *final.LastOutcome != TurnOutcomeCompleted || final.TurnID != first.TurnID || final.RunID != first.RunID {
		t.Fatalf("final=%#v", final)
	}
	gateway.mu.Lock()
	requests := append([]provider.Request(nil), gateway.requests...)
	gateway.mu.Unlock()
	if len(requests) != 2 {
		t.Fatalf("provider requests=%d", len(requests))
	}
	found := false
	for _, message := range requests[1].Messages {
		if strings.Contains(message.Text, "new direction") && strings.Contains(message.Text, "complete source") && strings.Contains(message.Text, "frozen context") {
			found = true
		}
	}
	if !found {
		t.Fatalf("steering was not in provider context: %#v", requests[1].Messages)
	}
	if _, err := controller.SteerAck(t.Context(), command); err != nil {
		t.Fatal(err)
	}
	command.Input.Text = "conflicting"
	if _, err := controller.SteerAck(t.Context(), command); !errors.Is(err, ErrRequestConflict) {
		t.Fatalf("conflict=%v", err)
	}
}

func TestSteerSettlesToolsBeforeApplyingInput(t *testing.T) {
	for _, scenario := range []string{"completed", "unconfirmed"} {
		t.Run(scenario, func(t *testing.T) {
			started, release := make(chan context.Context, 1), make(chan struct{})
			var releaseOnce sync.Once
			releaseTool := func() { releaseOnce.Do(func() { close(release) }) }
			defer releaseTool()
			work := tools.Define[map[string]any](tools.Definition{Name: "work", Effects: []tools.Effect{tools.EffectWrite}, InputSchema: tools.StrictObject(nil, nil), Permission: tools.PermissionSpec{Mode: tools.PermissionAllow}}, nil, nil, func(ctx context.Context, inv tools.Invocation[map[string]any]) (tools.Result, error) {
				started <- ctx
				<-release
				switch scenario {
				case "unconfirmed":
					return tools.Result{}, context.Canceled
				case "completed":
					return tools.Result{Text: "confirmed"}, nil
				default:
					return tools.CanceledResult(inv.CallID, inv.Name, "confirmed cancelled"), nil
				}
			})
			gateway := florettest.NewScriptedGateway(provider.Identity{Provider: "test", Model: "steering", StateCompatibilityKey: "test:steering"}, provider.Capabilities{Reasoning: provider.ReasoningUnsupported},
				florettest.Step{Events: []provider.Event{{Type: provider.EventToolCalls, ToolCalls: []provider.ToolCall{{ID: "work-call", Name: "work", Args: `{}`}}}, {Type: provider.EventDone, Reason: "tool_calls"}}},
				florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "guided"}, {Type: provider.EventDone, Reason: "stop"}}})
			agent, err := testAgent(gateway, WithAgentTools(work), WithAgentEffectAuthorization(EffectAuthorizationGateFunc(func(ctx context.Context, req EffectAuthorizationRequest, effect AuthorizedEffect) (EffectDispatchResult, error) {
				return effect(ctx, EffectAuthorizationProof{EffectAttemptID: req.EffectAttemptID, RequestFingerprint: req.RequestFingerprint, ThreadID: req.ThreadID, TurnID: req.TurnID, RunID: req.RunID, ToolCallID: req.ToolCallID, PolicyRevision: "test", AuditReference: "test", AuditHash: "test", AuthorizedAt: time.Now()})
			})))
			if err != nil {
				t.Fatal(err)
			}
			host, service := testThreadServiceWithAgent(t, agent)
			created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create"})
			if err != nil {
				t.Fatal(err)
			}
			first, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "work"}, RequestKey: "work"})
			if err != nil {
				t.Fatal(err)
			}
			var toolCtx context.Context
			select {
			case toolCtx = <-started:
			case <-time.After(5 * time.Second):
				t.Fatal("tool did not start")
			}
			accepted, err := service.(ThreadSteeringController).Steer(t.Context(), SteerInput{ThreadID: created.ThreadID, Input: UserInput{Text: "new instruction"}, RequestKey: "guide"})
			if err != nil {
				t.Fatal(err)
			}
			if accepted.RunID != first.RunID || len(accepted.Queue) != 0 {
				t.Fatal("steering changed execution")
			}
			select {
			case <-toolCtx.Done():
				t.Fatal("steering cancelled an executing tool")
			case <-time.After(25 * time.Millisecond):
			}
			if len(gateway.Requests()) != 1 {
				t.Fatal("provider continued before tool settlement")
			}
			releaseTool()
			waitDeadline := time.Now().Add(8 * time.Second)
			var final ThreadView
			for time.Now().Before(waitDeadline) {
				final, err = service.View(t.Context(), created.ThreadID)
				if err != nil {
					t.Fatal(err)
				}
				if final.Activity == ThreadActivityIdle {
					break
				}
				time.Sleep(time.Millisecond)
			}
			if final.Activity != ThreadActivityIdle {
				t.Fatal("steering did not settle")
			}
			unknown := scenario == "unconfirmed" || scenario == "timeout"
			if unknown {
				if final.Failure == nil || final.Failure.Code != ThreadTurnFailureEffectOutcomeUnknown {
					t.Fatalf("unknown effect resumed: %#v", final)
				}
				if len(gateway.Requests()) != 1 {
					t.Fatalf("unknown effect was replayed: %#v", gateway.Requests())
				}
			} else {
				if final.LastOutcome == nil || *final.LastOutcome != TurnOutcomeCompleted {
					t.Fatalf("steering failed: %#v", final)
				}
				requests := gateway.Requests()
				if len(requests) != 2 {
					t.Fatalf("requests=%d", len(requests))
				}
				msgs := requests[1].Messages
				if msgs[len(msgs)-1].Text != "new instruction" || msgs[len(msgs)-2].ToolResult == nil {
					t.Fatalf("unpaired steering history: %#v", msgs)
				}
			}
			entries, err := host.store.repo.Entries(t.Context(), created.ThreadID.String())
			if err != nil {
				t.Fatal(err)
			}
			users, results := 0, 0
			for _, entry := range entries {
				if entry.Type == sessiontree.EntryUserMessage {
					users++
				}
				if entry.Type == sessiontree.EntryToolResult && entry.Message.ToolCallID == "work-call" {
					results++
				}
			}
			if users != 1 || results != 1 {
				t.Fatalf("duplicate facts: users=%d results=%d", users, results)
			}
		})
	}
}

func TestSteerWithdrawsWaitingInput(t *testing.T) {
	gateway := florettest.NewScriptedGateway(provider.Identity{Provider: "test", Model: "steering", StateCompatibilityKey: "test:steering"}, provider.Capabilities{Reasoning: provider.ReasoningUnsupported},
		florettest.Step{Events: []provider.Event{{Type: provider.EventToolCalls, ToolCalls: []provider.ToolCall{{ID: "ask", Name: "ask_user", Args: `{"reason_code":"missing_external_input","required_from_user":["q"],"evidence_refs":[],"questions":[{"id":"q","header":"Question","question":"Continue?","response_mode":"write","is_secret":false}]}`}}}, {Type: provider.EventDone, Reason: "tool_calls"}}},
		florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "guided"}, {Type: provider.EventDone, Reason: "stop"}}})
	_, service := testThreadService(t, gateway)
	child, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create"})
	if err != nil {
		t.Fatal(err)
	}
	first, err := service.Send(t.Context(), SendInput{ThreadID: child.ThreadID, Input: UserInput{Text: "work"}, RequestKey: "work"})
	if err != nil {
		t.Fatal(err)
	}
	waiting := waitThreadView(t, service, child.ThreadID, func(v ThreadView) bool { return len(v.Interactions) > 0 })
	// Wait for the waiting Engine to release its Run ownership.
	actor := service.(*threadRuntimeService).runtime(child.ThreadID)
	var done <-chan struct{}
	_ = actor.apply(t.Context(), func() error { done = actor.state.executionDone; return nil })
	waitClosed(t, done, "waiting execution did not stop")
	if _, err := service.(ThreadInboxService).PostInbox(t.Context(), ThreadExecutionTarget{child.ThreadID, waiting.TurnID, waiting.RunID}, "ordinary", UserInput{Text: "other task"}); !errors.Is(err, ErrThreadBusy) {
		t.Fatal(err)
	}
	_, err = service.(ThreadSteeringController).Steer(t.Context(), SteerInput{ThreadID: child.ThreadID, Input: UserInput{Text: "proceed without an answer"}, RequestKey: "guide"})
	if err != nil {
		t.Fatal(err)
	}
	final := waitThreadView(t, service, child.ThreadID, func(v ThreadView) bool { return v.Activity == ThreadActivityIdle })
	if final.TurnID != first.TurnID || final.RunID == first.RunID || final.LastOutcome == nil || *final.LastOutcome != TurnOutcomeCompleted {
		t.Fatalf("continuation=%#v", final)
	}
	if _, err := service.Respond(t.Context(), RespondInput{ThreadID: child.ThreadID, RequestKey: "late", Answers: []InteractionAnswer{{InteractionID: waiting.Interactions[0].ID, Input: map[string]string{"q": "yes"}}}}); !errors.Is(err, ErrRequestConflict) {
		t.Fatalf("late answer=%v", err)
	}
}

func TestSteerQueuedConsumesExactInputAndRejectsStaleContent(t *testing.T) {
	gateway := &steeringGateway{started: make(chan struct{}), interrupted: make(chan struct{})}
	_, service := testThreadService(t, gateway)
	child, _ := service.Create(t.Context(), CreateThreadInput{RequestKey: "create"})
	first, _ := service.Send(t.Context(), SendInput{ThreadID: child.ThreadID, Input: UserInput{Text: "work"}, RequestKey: "work"})
	waitClosed(t, gateway.started, "provider did not start")
	queued, err := service.Send(t.Context(), SendInput{ThreadID: child.ThreadID, Input: UserInput{Text: "queued instruction"}, RequestKey: "queued"})
	if err != nil {
		t.Fatal(err)
	}
	controller := service.(ThreadSteeringController)
	command := SteerQueuedInput{ThreadID: child.ThreadID, QueueItemID: queued.Queue[0].ID, ExpectedInput: UserInput{Text: "stale"}, RequestKey: "guide"}
	if _, err := controller.SteerQueued(t.Context(), command); !errors.Is(err, ErrRequestConflict) {
		t.Fatalf("stale=%v", err)
	}
	command.ExpectedInput = queued.Queue[0].Input
	accepted, err := controller.SteerQueued(t.Context(), command)
	if err != nil {
		t.Fatal(err)
	}
	if len(accepted.Queue) != 0 || accepted.RunID != first.RunID {
		t.Fatal("queue was not atomically consumed")
	}
	d, found, err := service.(ThreadSendStateReader).LookupSendState(t.Context(), LookupSendInput{ThreadID: child.ThreadID, RequestKey: "queued"})
	if err != nil || !found || d != (SendDisposition{State: SendRedirected}) {
		t.Fatalf("steering assigned a shared execution to the original send: %+v, %v, %v", d, found, err)
	}
	waitClosed(t, gateway.interrupted, "provider did not stop")
	waitThreadView(t, service, child.ThreadID, func(v ThreadView) bool { return v.Activity == ThreadActivityIdle })
	if _, err := controller.SteerQueued(t.Context(), command); err != nil {
		t.Fatal(err)
	}
	command.RequestKey = "other"
	if _, err := controller.SteerQueued(t.Context(), command); !errors.Is(err, ErrRequestConflict) {
		t.Fatalf("consumed=%v", err)
	}
}

func TestSteerStopCancelsPendingWithoutRestart(t *testing.T) {
	started, cancelled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	defer close(release)
	work := tools.Define[map[string]any](tools.Definition{Name: "work", InputSchema: tools.StrictObject(nil, nil), Permission: tools.PermissionSpec{Mode: tools.PermissionAllow}}, nil, nil, func(ctx context.Context, inv tools.Invocation[map[string]any]) (tools.Result, error) {
		close(started)
		<-ctx.Done()
		close(cancelled)
		<-release
		return tools.CanceledResult(inv.CallID, inv.Name, "stopped"), nil
	})
	gateway := florettest.NewScriptedGateway(provider.Identity{Provider: "test", Model: "steering", StateCompatibilityKey: "test:steering"}, provider.Capabilities{Reasoning: provider.ReasoningUnsupported}, florettest.Step{Events: []provider.Event{{Type: provider.EventToolCalls, ToolCalls: []provider.ToolCall{{ID: "work-call", Name: "work", Args: `{}`}}}, {Type: provider.EventDone, Reason: "tool_calls"}}})
	agent, err := testAgent(gateway, WithAgentTools(work), WithAgentEffectAuthorization(EffectAuthorizationGateFunc(func(ctx context.Context, req EffectAuthorizationRequest, effect AuthorizedEffect) (EffectDispatchResult, error) {
		return effect(ctx, EffectAuthorizationProof{EffectAttemptID: req.EffectAttemptID, RequestFingerprint: req.RequestFingerprint, ThreadID: req.ThreadID, TurnID: req.TurnID, RunID: req.RunID, ToolCallID: req.ToolCallID, PolicyRevision: "test", AuditReference: "test", AuditHash: "test", AuthorizedAt: time.Now()})
	})))
	if err != nil {
		t.Fatal(err)
	}
	_, service := testThreadServiceWithAgent(t, agent)
	child, _ := service.Create(t.Context(), CreateThreadInput{RequestKey: "create"})
	service.Send(t.Context(), SendInput{ThreadID: child.ThreadID, Input: UserInput{Text: "work"}, RequestKey: "work"})
	waitClosed(t, started, "tool did not start")
	controller := service.(ThreadSteeringController)
	command := SteerInput{ThreadID: child.ThreadID, Input: UserInput{Text: "pending instruction"}, RequestKey: "guide"}
	if _, err := controller.Steer(t.Context(), command); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Cancel(t.Context(), CancelInput{ThreadID: child.ThreadID, RequestKey: "stop"}); err != nil {
		t.Fatal(err)
	}
	waitClosed(t, cancelled, "explicit stop did not cancel tool")
	final := waitThreadView(t, service, child.ThreadID, func(v ThreadView) bool { return v.Activity == ThreadActivityIdle })
	if len(gateway.Requests()) != 1 {
		t.Fatal("stop revived execution")
	}
	for _, item := range final.Items {
		if item.ID == "steer:guide" && (item.Steering == nil || item.Steering.Status != ThreadSteeringCancelled) {
			t.Fatalf("pending instruction stuck: %#v", item)
		}
	}
	if _, err := controller.Steer(t.Context(), command); err != nil {
		t.Fatal(err)
	}
	if len(gateway.Requests()) != 1 {
		t.Fatal("idempotent replay restarted stopped task")
	}
}

// The durable admission boundary may survive a process exit before an Engine
// sees it. Seed exactly that boundary without running the old provider.
func TestSteerRecoversPendingAdmissionFromSQLite(t *testing.T) {
	gateway := florettest.NewScriptedGateway(provider.Identity{Provider: "test", Model: "steering", StateCompatibilityKey: "test:steering"}, provider.Capabilities{Reasoning: provider.ReasoningUnsupported},
		florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "recovered"}, {Type: provider.EventDone, Reason: "stop"}}})
	path := t.TempDir() + "/steering.db"
	open := func() (*Host, ThreadService) {
		t.Helper()
		h, err := Open(t.Context(), Options{Storage: storage.SQLite(path)})
		if err != nil {
			t.Fatal(err)
		}
		s, err := h.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return testAgent(gateway) }))
		if err != nil {
			t.Fatal(err)
		}
		return h, s
	}
	host, service := open()
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create"})
	if err != nil {
		t.Fatal(err)
	}
	turnID, runID, err := host.nextTurnRunIDs()
	if err != nil {
		t.Fatal(err)
	}
	input := UserInput{Text: "original"}
	fingerprint, _ := stableFingerprint(input)
	_, err = service.(*threadRuntimeService).acceptCanonicalTurn(t.Context(), created.ThreadID, turnExecutionRequest{TurnID: turnID, RunID: runID, LogicalRequestID: "start", Input: input, InputFingerprint: fingerprint})
	if err != nil {
		t.Fatal(err)
	}
	guide := UserInput{Text: "recover this instruction", References: []MessageReference{{ReferenceID: "source", Kind: MessageReferenceText, Label: "Source", Text: "complete source"}}, Context: []MessageContextItem{{Kind: "facts", Title: "Facts", Text: "frozen context"}}}
	guideFingerprint, _ := stableFingerprint(guide)
	_, err = host.store.repo.(sessiontree.RuntimeJournalRepo).AppendRuntimeFacts(t.Context(), created.ThreadID.String(), []sessiontree.Entry{{ID: "steer:guide", Type: sessiontree.EntrySteeringRequested, ThreadID: created.ThreadID.String(), TurnID: turnID.String(), RunID: runID.String(), RequestKey: "guide", RequestFingerprint: guideFingerprint, Message: session.Message{Role: session.User, Content: guide.Text, References: sessionMessageReferences(guide.References), Context: sessionMessageContext(guide.Context)}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := host.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	host, service = open()
	defer host.Shutdown(context.Background())
	if _, err := service.View(t.Context(), created.ThreadID); err != nil {
		t.Fatal(err)
	}
	final := waitThreadView(t, service, created.ThreadID, func(v ThreadView) bool { return v.Activity == ThreadActivityIdle && v.LastOutcome != nil })
	if final.Failure != nil || *final.LastOutcome != TurnOutcomeCompleted || final.TurnID != turnID {
		t.Fatalf("recovery failed: %#v", final)
	}
	requests := gateway.Requests()
	if len(requests) != 1 || !strings.Contains(requests[0].Messages[len(requests[0].Messages)-1].Text, "complete source") || !strings.Contains(requests[0].Messages[len(requests[0].Messages)-1].Text, "frozen context") {
		t.Fatalf("recovered history=%#v", requests)
	}
	if _, err := service.(ThreadSteeringController).Steer(t.Context(), SteerInput{ThreadID: created.ThreadID, Input: guide, RequestKey: "guide"}); err != nil {
		t.Fatal(err)
	}
	if len(gateway.Requests()) != 1 {
		t.Fatal("replayed admission ran again")
	}
}

func TestSteerAcceptsOrderedInstructionsDuringToolSettlement(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	work := tools.Define[map[string]any](tools.Definition{Name: "work", InputSchema: tools.StrictObject(nil, nil), Permission: tools.PermissionSpec{Mode: tools.PermissionAllow}}, nil, nil, func(ctx context.Context, inv tools.Invocation[map[string]any]) (tools.Result, error) {
		close(started)
		<-release
		return tools.Result{Text: "completed"}, nil
	})
	gateway := florettest.NewScriptedGateway(provider.Identity{Provider: "test", Model: "steering", StateCompatibilityKey: "test:steering"}, provider.Capabilities{Reasoning: provider.ReasoningUnsupported},
		florettest.Step{Events: []provider.Event{{Type: provider.EventToolCalls, ToolCalls: []provider.ToolCall{{ID: "work", Name: "work", Args: `{}`}}}, {Type: provider.EventDone, Reason: "tool_calls"}}},
		florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "done"}, {Type: provider.EventDone, Reason: "stop"}}})
	agent, err := testAgent(gateway, WithAgentTools(work), WithAgentEffectAuthorization(EffectAuthorizationGateFunc(func(ctx context.Context, req EffectAuthorizationRequest, effect AuthorizedEffect) (EffectDispatchResult, error) {
		return effect(ctx, EffectAuthorizationProof{EffectAttemptID: req.EffectAttemptID, RequestFingerprint: req.RequestFingerprint, ThreadID: req.ThreadID, TurnID: req.TurnID, RunID: req.RunID, ToolCallID: req.ToolCallID, PolicyRevision: "test", AuditReference: "test", AuditHash: "test", AuthorizedAt: time.Now()})
	})))
	if err != nil {
		t.Fatal(err)
	}
	_, service := testThreadServiceWithAgent(t, agent)
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "original"}, RequestKey: "start"}); err != nil {
		t.Fatal(err)
	}
	waitClosed(t, started, "tool did not start")
	controller := service.(ThreadSteeringController)
	first := SteerInput{ThreadID: created.ThreadID, Input: UserInput{Text: "first correction"}, RequestKey: "first"}
	if _, err := controller.Steer(t.Context(), first); err != nil {
		t.Fatal(err)
	}
	if _, err := controller.Steer(t.Context(), first); err != nil {
		t.Fatal(err)
	}
	if _, err := controller.Steer(t.Context(), SteerInput{ThreadID: created.ThreadID, Input: UserInput{Text: "second correction"}, RequestKey: "second"}); err != nil {
		t.Fatal(err)
	}
	close(release)
	final := waitThreadView(t, service, created.ThreadID, func(v ThreadView) bool { return v.Activity == ThreadActivityIdle })
	if final.Failure != nil {
		t.Fatalf("failure=%#v", final.Failure)
	}
	requests := gateway.Requests()
	if len(requests) != 2 {
		t.Fatalf("requests=%d", len(requests))
	}
	messages := requests[1].Messages
	if messages[len(messages)-2].Text != "first correction" || messages[len(messages)-1].Text != "second correction" {
		t.Fatalf("instructions reordered: %#v", messages)
	}
}

func TestSteerWithdrawsApprovalWithoutDispatch(t *testing.T) {
	work := tools.Define[map[string]any](tools.Definition{Name: "write", Effects: []tools.Effect{tools.EffectWrite}, InputSchema: tools.StrictObject(nil, nil), Permission: tools.PermissionSpec{Mode: tools.PermissionAsk}}, nil, nil, func(context.Context, tools.Invocation[map[string]any]) (tools.Result, error) {
		t.Error("withdrawn approval dispatched a tool")
		return tools.Result{}, nil
	})
	gateway := florettest.NewScriptedGateway(provider.Identity{Provider: "test", Model: "steering", StateCompatibilityKey: "test:steering"}, provider.Capabilities{Reasoning: provider.ReasoningUnsupported},
		florettest.Step{Events: []provider.Event{{Type: provider.EventToolCalls, ToolCalls: []provider.ToolCall{{ID: "write", Name: "write", Args: `{}`}}}, {Type: provider.EventDone, Reason: "tool_calls"}}},
		florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "done"}, {Type: provider.EventDone, Reason: "stop"}}})
	agent, err := testAgent(gateway, WithAgentTools(work))
	if err != nil {
		t.Fatal(err)
	}
	_, service := testThreadServiceWithAgent(t, agent)
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create"})
	if err != nil {
		t.Fatal(err)
	}
	first, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "work"}, RequestKey: "start"})
	if err != nil {
		t.Fatal(err)
	}
	waiting := waitThreadView(t, service, created.ThreadID, func(v ThreadView) bool { return v.Attention.ApprovalCount == 1 })
	if _, err := service.(ThreadSteeringController).Steer(t.Context(), SteerInput{ThreadID: created.ThreadID, Input: UserInput{Text: "do not write"}, RequestKey: "guide"}); err != nil {
		t.Fatal(err)
	}
	final := waitThreadView(t, service, created.ThreadID, func(v ThreadView) bool { return v.Activity == ThreadActivityIdle })
	if final.Failure != nil || final.TurnID != first.TurnID || final.RunID != first.RunID || final.Attention.ApprovalCount != 0 {
		t.Fatalf("approval steering=%#v", final)
	}
	approved := true
	if _, err := service.Respond(t.Context(), RespondInput{ThreadID: created.ThreadID, InteractionID: waiting.Interactions[0].ID, RequestKey: "late", Answers: []InteractionAnswer{{Approved: &approved}}}); !errors.Is(err, ErrRequestConflict) {
		t.Fatalf("late approval=%v", err)
	}
	if len(gateway.Requests()) != 2 {
		t.Fatalf("requests=%d", len(gateway.Requests()))
	}
}

func TestPauseTurn(t *testing.T) {
	for _, mode := range []string{"resume", "immediate", "stop", "steer"} {
		t.Run(mode, func(t *testing.T) {
			gateway := &steeringGateway{started: make(chan struct{}), interrupted: make(chan struct{})}
			_, service := testThreadService(t, gateway)
			created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create"})
			if err != nil {
				t.Fatal(err)
			}
			v, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, RequestKey: "work", Input: UserInput{Text: "work"}})
			if err != nil {
				t.Fatal(err)
			}
			waitClosed(t, gateway.started, "not started")
			target := ThreadExecutionTarget{created.ThreadID, v.TurnID, v.RunID}
			controller := service.(ThreadPauseController)
			first, err := controller.Pause(t.Context(), target)
			if err != nil {
				t.Fatal(err)
			}
			if mode != "immediate" {
				waitClosed(t, gateway.interrupted, "provider still active")
				second, err := controller.Pause(t.Context(), target)
				if err != nil {
					t.Fatal(err)
				}
				waitThreadView(t, service, created.ThreadID, func(v ThreadView) bool { return v.PauseCount == 2 && !v.Pausing && v.RunProgress == nil })
				if !second.Resume() || second.Resume() {
					t.Fatal("duplicate release")
				}
				if mode == "steer" {
					if _, err := service.(ThreadSteeringController).Steer(t.Context(), SteerInput{ThreadID: created.ThreadID, Input: UserInput{Text: "extra"}, RequestKey: "extra"}); err != nil {
						t.Fatal(err)
					}
				}
				summary, err := service.(ThreadSummaryReader).Summary(t.Context(), created.ThreadID)
				if err != nil || summary.PauseCount != 1 || summary.Activity != ThreadActivityActive {
					t.Fatalf("summary=%#v err=%v", summary, err)
				}
				gateway.mu.Lock()
				n := len(gateway.requests)
				gateway.mu.Unlock()
				if n != 1 {
					t.Fatal(n)
				}
			}
			if mode == "stop" {
				if _, err := service.Cancel(t.Context(), CancelInput{ThreadID: created.ThreadID, RequestKey: "stop", Mode: CancelModeGraceful}); err != nil {
					t.Fatal(err)
				}
			} else if !first.Resume() {
				t.Fatal("could not resume")
			}
			final := waitThreadView(t, service, created.ThreadID, func(x ThreadView) bool { return x.Activity == ThreadActivityIdle })
			want := TurnOutcomeCompleted
			count := 2
			if mode == "stop" {
				want = TurnOutcomeCancelled
				count = 1
			}
			if final.PauseCount != 0 || final.TurnID != v.TurnID || final.RunID != v.RunID || final.LastOutcome == nil || *final.LastOutcome != want || first.Resume() {
				t.Fatalf("final=%#v", final)
			}
			gateway.mu.Lock()
			defer gateway.mu.Unlock()
			if len(gateway.requests) != count {
				t.Fatal(len(gateway.requests))
			}
		})
	}
}

func TestPauseWithdrawsApprovalWithoutDispatch(t *testing.T) {
	work := tools.Define[map[string]any](tools.Definition{Name: "write", Effects: []tools.Effect{tools.EffectWrite}, InputSchema: tools.StrictObject(nil, nil), Permission: tools.PermissionSpec{Mode: tools.PermissionAsk}}, nil, nil, func(context.Context, tools.Invocation[map[string]any]) (tools.Result, error) {
		t.Error("withdrawn approval dispatched a tool")
		return tools.Result{}, nil
	})
	gateway := florettest.NewScriptedGateway(provider.Identity{Provider: "test", Model: "steering", StateCompatibilityKey: "test:steering"}, provider.Capabilities{Reasoning: provider.ReasoningUnsupported},
		florettest.Step{Events: []provider.Event{{Type: provider.EventToolCalls, ToolCalls: []provider.ToolCall{{ID: "write", Name: "write", Args: `{}`}}}, {Type: provider.EventDone, Reason: "tool_calls"}}},
		florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "done"}, {Type: provider.EventDone, Reason: "stop"}}})
	agent, err := testAgent(gateway, WithAgentTools(work))
	if err != nil {
		t.Fatal(err)
	}
	_, service := testThreadServiceWithAgent(t, agent)
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create"})
	if err != nil {
		t.Fatal(err)
	}
	first, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, Input: UserInput{Text: "work"}, RequestKey: "start"})
	if err != nil {
		t.Fatal(err)
	}
	waiting := waitThreadView(t, service, created.ThreadID, func(v ThreadView) bool { return v.Attention.ApprovalCount == 1 })
	h, err := service.(ThreadPauseController).Pause(t.Context(), ThreadExecutionTarget{created.ThreadID, first.TurnID, first.RunID})
	if err != nil {
		t.Fatal(err)
	}
	waitThreadView(t, service, created.ThreadID, func(x ThreadView) bool { return x.PauseCount == 1 && !x.Pausing && x.Attention.ApprovalCount == 0 })
	if len(gateway.Requests()) != 1 || !h.Resume() {
		t.Fatal("unexpected continuation")
	}
	final := waitThreadView(t, service, created.ThreadID, func(v ThreadView) bool { return v.Activity == ThreadActivityIdle })
	if final.Failure != nil || final.TurnID != first.TurnID || final.RunID != first.RunID || final.Attention.ApprovalCount != 0 {
		t.Fatalf("approval steering=%#v", final)
	}
	approved := true
	if _, err := service.Respond(t.Context(), RespondInput{ThreadID: created.ThreadID, InteractionID: waiting.Interactions[0].ID, RequestKey: "late", Answers: []InteractionAnswer{{Approved: &approved}}}); !errors.Is(err, ErrRequestConflict) {
		t.Fatalf("late approval=%v", err)
	}
	if len(gateway.Requests()) != 2 {
		t.Fatalf("requests=%d", len(gateway.Requests()))
	}
}

func TestPauseAcrossWaitingInput(t *testing.T) {
	gateway := florettest.NewScriptedGateway(provider.Identity{Provider: "test", Model: "steering", StateCompatibilityKey: "test:steering"}, provider.Capabilities{Reasoning: provider.ReasoningUnsupported},
		florettest.Step{Events: []provider.Event{{Type: provider.EventToolCalls, ToolCalls: []provider.ToolCall{{ID: "ask", Name: "ask_user", Args: `{"reason_code":"missing_external_input","required_from_user":["q"],"evidence_refs":[],"questions":[{"id":"q","header":"Question","question":"Continue?","response_mode":"write","is_secret":false}]}`}}}, {Type: provider.EventDone, Reason: "tool_calls"}}},
		florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "guided"}, {Type: provider.EventDone, Reason: "stop"}}})
	_, service := testThreadService(t, gateway)
	child, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create"})
	if err != nil {
		t.Fatal(err)
	}
	first, err := service.Send(t.Context(), SendInput{ThreadID: child.ThreadID, Input: UserInput{Text: "work"}, RequestKey: "work"})
	if err != nil {
		t.Fatal(err)
	}
	waiting := waitThreadView(t, service, child.ThreadID, func(v ThreadView) bool { return len(v.Interactions) > 0 })
	// Wait for the waiting Engine to release its Run ownership.
	actor := service.(*threadRuntimeService).runtime(child.ThreadID)
	var done <-chan struct{}
	_ = actor.apply(t.Context(), func() error { done = actor.state.executionDone; return nil })
	waitClosed(t, done, "waiting execution did not stop")
	hold, err := service.(ThreadPauseController).Pause(t.Context(), ThreadExecutionTarget{child.ThreadID, first.TurnID, first.RunID})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = service.Respond(t.Context(), RespondInput{ThreadID: child.ThreadID, RequestKey: "answer", Answers: []InteractionAnswer{{InteractionID: waiting.Interactions[0].ID, Input: map[string]string{"q": "yes"}}}}); err != nil {
		t.Fatal(err)
	}
	waitThreadView(t, service, child.ThreadID, func(v ThreadView) bool {
		return v.RunID != first.RunID && v.PauseCount == 1 && v.Attention.InputCount == 0
	})
	if len(gateway.Requests()) != 1 || !hold.Resume() {
		t.Fatal("prematurely resumed")
	}
	final := waitThreadView(t, service, child.ThreadID, func(v ThreadView) bool { return v.Activity == ThreadActivityIdle })
	if final.TurnID != first.TurnID || len(gateway.Requests()) != 2 || final.Failure != nil {
		t.Fatal(final)
	}
}
