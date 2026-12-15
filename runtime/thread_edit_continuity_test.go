package runtime

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/floegence/floret/v7/florettest"
	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/provider"
	"github.com/floegence/floret/v7/storage"
	"github.com/floegence/floret/v7/threadquery"
	"github.com/floegence/floret/v7/tools"
)

func TestEditedThreadKeepsObservationAcrossDraftAndTool(t *testing.T) {
	for _, ask := range []bool{false, true} {
		t.Run(map[bool]string{false: "direct", true: "resume"}[ask], func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			require := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			resume, finish := make(chan struct{}), make(chan struct{})
			steps := []florettest.Step{{BlockUntil: make(chan struct{})}}
			if ask {
				steps = append(steps, florettest.Step{Events: []provider.Event{
					{Type: provider.EventToolCalls, ToolCalls: []provider.ToolCall{{ID: "ask-id", Name: "ask_user", Args: cancelHistoryAskArgs}}},
					{Type: provider.EventDone, Reason: "tool_calls"},
				}})
			}
			steps = append(steps, florettest.Step{BlockUntil: resume, Events: []provider.Event{
				{Type: provider.EventDelta, Text: "Proceeding as agreed."},
				{Type: provider.EventToolCalls, ToolCalls: []provider.ToolCall{{ID: "first-tool", Name: "inspect", Args: "{}"}}},
				{Type: provider.EventDone, Reason: "tool_calls"},
			}}, florettest.Step{BlockUntil: finish, Events: []provider.Event{{Type: provider.EventDelta, Text: "finished"}, {Type: provider.EventDone, Reason: "stop"}}})
			gateway := florettest.NewScriptedGateway(provider.Identity{Provider: "test", Model: "edit", StateCompatibilityKey: "test:edit"}, provider.Capabilities{Reasoning: provider.ReasoningUnsupported}, steps...)
			var calls atomic.Int32
			inspect := tools.Define[map[string]any](tools.Definition{Name: "inspect", InputSchema: tools.StrictObject(map[string]any{}, []string{}), ReadOnly: true, Permission: tools.PermissionSpec{Mode: tools.PermissionAllow}}, nil, nil, func(context.Context, tools.Invocation[map[string]any]) (tools.Result, error) {
				calls.Add(1)
				return tools.Result{Text: "ok"}, nil
			})
			agent, err := testAgent(gateway, WithAgentTools(inspect), WithAgentEffectAuthorization(EffectAuthorizationGateFunc(func(ctx context.Context, req EffectAuthorizationRequest, effect AuthorizedEffect) (EffectDispatchResult, error) {
				return effect(ctx, EffectAuthorizationProof{EffectAttemptID: req.EffectAttemptID, RequestFingerprint: req.RequestFingerprint, ThreadID: req.ThreadID, TurnID: req.TurnID, RunID: req.RunID, ToolCallID: req.ToolCallID, PolicyRevision: "test", AuditReference: "test", AuditHash: "test", AuthorizedAt: time.Now().UTC()})
			})))
			require(err)
			host, err := Open(ctx, Options{Storage: storage.ThreadSQLite(t.TempDir() + "/edit.sqlite")})
			require(err)
			defer host.Shutdown(context.Background())
			defer func() {
				if resume != nil {
					close(resume)
				}
				if finish != nil {
					close(finish)
				}
			}()
			public, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
			require(err)
			service := public.(*threadRuntimeService)
			created, err := service.Create(ctx, CreateThreadInput{RequestKey: "create"})
			require(err)
			id := created.ThreadID
			scope := threadquery.Scope{Authority: "reader", ThreadIDs: []identity.ThreadID{id}}
			_, err = service.SendAck(ctx, SendInput{ThreadID: id, Input: UserInput{Text: "question"}, RequestKey: "send"})
			require(err)
			require(gateway.WaitForRequests(ctx, 1))
			_, err = service.CancelAck(ctx, CancelInput{ThreadID: id, RequestKey: "cancel"})
			require(err)
			waitThreadExecutionDone(t, service, id)
			target, err := service.LatestEditableMessage(ctx, id)
			require(err)
			_, err = service.EditLastUserMessage(ctx, EditLastUserMessageInput{ThreadID: id, ItemID: target.ItemID, ExpectedInput: target.Input, Input: UserInput{Text: "edited"}, RequestKey: "edit"})
			require(err)
			if ask {
				waitThreadExecutionDone(t, service, id)
				waiting, err := service.View(ctx, id)
				require(err)
				if len(waiting.Interactions) != 1 {
					t.Fatal("missing question")
				}
				_, err = service.Respond(ctx, RespondInput{ThreadID: id, InteractionID: waiting.Interactions[0].ID, RequestKey: "answer", Answers: []InteractionAnswer{{Input: map[string]string{"q": "yes"}}}})
				require(err)
				window, err := service.SubscribeWindowUpdates(ctx, scope)
				require(err)
				defer window.Close()
				require(window.SetWindow(ctx, scope, ThreadWindowInput{ThreadID: id, Limit: 80, IncludeSummary: true, ActivityFields: true, PreviewBytes: 1024}))
			}
			require(gateway.WaitForRequests(ctx, len(steps)-1))
			_, stream, err := service.ObserveReading(ctx, scope, id, 40)
			require(err)
			defer stream.Close()
			close(resume)
			resume = nil
			require(gateway.WaitForRequests(ctx, len(steps)))
			_, err = service.Summary(ctx, id)
			require(err)
			close(finish)
			finish = nil
			waitThreadExecutionDone(t, service, id)
			for {
				update, err := stream.Next(ctx)
				require(err)
				if update.Facts.Activity == ThreadActivityIdle {
					if update.Facts.LastOutcome == nil || *update.Facts.LastOutcome != TurnOutcomeCompleted || update.Facts.RunProgress != nil {
						t.Fatalf("terminal facts: %+v", update.Facts)
					}
					break
				}
			}
			if calls.Load() != 1 || len(gateway.Requests()) != len(steps) {
				t.Fatalf("calls=%d requests=%d", calls.Load(), len(gateway.Requests()))
			}
		})
	}
}

func TestEditedTailValidatesCommittedOrderIndependentOfDrafts(t *testing.T) {
	previous := ThreadItem{ID: "question", Kind: ThreadItemInteraction, TurnID: "turn", RunID: "run", Ordinal: 161, CanonicalOrdinal: 485}
	items := []ThreadItem{{ID: "prior", Ordinal: 160, CanonicalOrdinal: 480}, previous, {ID: "draft", Ordinal: 3}, {ID: "next", Ordinal: 4}}
	if position, err := editedTailPosition(items, previous); err != nil || position != 1 {
		t.Fatalf("existing committed item: %d, %v", position, err)
	}
	for _, change := range []func(*ThreadItem){
		func(item *ThreadItem) { item.RunID = "other" },
		func(item *ThreadItem) { item.TurnID = "other" },
		func(item *ThreadItem) { item.Kind = ThreadItemTool },
		func(item *ThreadItem) { item.CanonicalOrdinal++ },
		func(item *ThreadItem) { item.ID = "other"; item.Ordinal++ },
		func(item *ThreadItem) { item.ID = "other"; item.CanonicalOrdinal++ },
	} {
		incoming := previous
		change(&incoming)
		if _, err := editedTailPosition(items, incoming); !errors.Is(err, ErrAuthorityCorrupt) {
			t.Fatalf("accepted conflicting tail: %+v", incoming)
		}
	}
}

func TestReadingFailureIsLocalAndReopeningRebuildsProjection(t *testing.T) {
	ctx := t.Context()
	host, err := Open(ctx, Options{Storage: storage.ThreadSQLite(t.TempDir() + "/reading.sqlite")})
	if err != nil {
		t.Fatal(err)
	}
	defer host.Shutdown(context.Background())
	public, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return testAgent(newBlockingThreadGateway()) }))
	if err != nil {
		t.Fatal(err)
	}
	service := public.(*threadRuntimeService)
	create := func(key RequestKey) identity.ThreadID {
		created, err := service.Create(ctx, CreateThreadInput{RequestKey: key})
		if err != nil {
			t.Fatal(err)
		}
		return created.ThreadID
	}
	broken, healthy := create("first"), create("second")
	watch := func(id identity.ThreadID) *ThreadUpdateSubscription {
		t.Helper()
		_, sub, err := service.ObserveReading(ctx, threadquery.Scope{Authority: "read", ThreadIDs: []identity.ThreadID{id}}, id, 40)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(sub.Close)
		return sub
	}
	first, other := watch(broken), watch(healthy)
	facts, err := service.SubscribeFacts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer facts.Close()
	actor := service.runtime(broken)
	cause := errors.New("projection unavailable")
	if err := actor.apply(ctx, func() error { actor.state.contextErr = cause; return nil }); err != nil {
		t.Fatal(err)
	}
	if _, err := first.Next(ctx); !errors.Is(err, ErrThreadUpdateInvalidated) {
		t.Fatalf("invalidated observer: %v", err)
	}
	rebound, err := service.SubscribeUpdates(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rebound.Close()
	for range 3 {
		if _, err := service.Summary(ctx, broken); !errors.Is(err, cause) {
			t.Fatalf("summary: %v", err)
		}
	}
	advance := func(id identity.ThreadID) {
		owner := service.runtime(id)
		if err := owner.apply(ctx, func() error { owner.state.view.ViewVersion++; return nil }); err != nil {
			t.Fatal(err)
		}
	}
	advance(healthy)
	for _, stream := range []*ThreadUpdateSubscription{other, facts, rebound} {
		if nextUpdate(t, stream).ThreadID != healthy {
			t.Fatal("wrong observer")
		}
	}
	restored := watch(broken)
	advance(broken)
	if nextUpdate(t, restored).ThreadID != broken {
		t.Fatal("missing recovered observation")
	}
	if _, err := service.Summary(ctx, broken); err != nil {
		t.Fatal(err)
	}
}
