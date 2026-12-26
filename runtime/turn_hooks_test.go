package runtime

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/floegence/floret/v7/florettest"
	"github.com/floegence/floret/v7/provider"
)

func startHookTurn(t *testing.T, hooks TurnHooks, steps ...florettest.Step) (ThreadService, ThreadView, *florettest.ScriptedGateway) {
	t.Helper()
	gateway := florettest.NewScriptedGateway(provider.Identity{Provider: "test", Model: "hooks", StateCompatibilityKey: "test:hooks"}, provider.Capabilities{Reasoning: provider.ReasoningUnsupported}, steps...)
	_, service := parentEventHostWithGateway(t, gateway, WithAgentTurnHooks(hooks))
	thread, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create"})
	if err != nil {
		t.Fatal(err)
	}
	started, err := service.Send(t.Context(), SendInput{ThreadID: thread.ThreadID, RequestKey: "send", Input: UserInput{Text: "work"}})
	if err != nil {
		t.Fatal(err)
	}
	return service, started, gateway
}

func TestTurnHooksFeedback(t *testing.T) {
	var starts, checks, ends atomic.Int32
	finished := make(chan ThreadExecutionTarget, 1)
	service, started, gateway := startHookTurn(t, TurnHooks{
		BeforeTurn: func(context.Context, ThreadExecutionTarget) (string, error) {
			starts.Add(1)
			return "prepared workspace", nil
		},
		BeforeTurnComplete: func(_ context.Context, check TurnCompletionCheck) (string, error) {
			if check.LastAssistantMessage != "done" || int(checks.Add(1)) != check.Continuations+1 {
				return "", errors.New("incorrect check context")
			}
			if check.Continuations == 0 {
				return "fix failing check", nil
			}
			return "", nil
		},
		AfterTurn: func(_ context.Context, target ThreadExecutionTarget, outcome TurnOutcome) error {
			ends.Add(1)
			if outcome == TurnOutcomeCompleted {
				finished <- target
			}
			return nil
		},
	}, parentEventDone(), parentEventDone())
	waitThreadExecutionDone(t, service.(*threadRuntimeService), started.ThreadID)
	select {
	case target := <-finished:
		if target.ThreadID != started.ThreadID || target.RunID != started.RunID || target.TurnID != started.TurnID {
			t.Fatal(target)
		}
	case <-time.After(time.Second):
		t.Fatal("missing completion")
	}
	if _, err := service.Send(t.Context(), SendInput{ThreadID: started.ThreadID, RequestKey: "send", Input: UserInput{Text: "work"}}); err != nil {
		t.Fatal(err)
	}
	requests := gateway.Requests()
	if len(requests) != 2 || starts.Load() != 1 || checks.Load() != 2 || ends.Load() != 1 {
		t.Fatalf("requests %d, lifecycle %d/%d/%d", len(requests), starts.Load(), checks.Load(), ends.Load())
	}
	for index, request := range requests {
		var text strings.Builder
		for _, message := range request.Messages {
			text.WriteString(message.Text)
		}
		if !strings.Contains(text.String(), "prepared workspace") || strings.Contains(text.String(), "fix failing check") != (index == 1) {
			t.Fatalf("request %d: %s", index, text.String())
		}
	}
	view, err := service.View(t.Context(), started.ThreadID)
	if err != nil {
		t.Fatal(err)
	}
	users := 0
	for _, item := range view.Items {
		if item.Kind == ThreadItemUser {
			users++
			if item.Text != "work" {
				t.Fatal(item.Text)
			}
		}
	}
	if users != 1 {
		t.Fatalf("users %d", users)
	}
}

func TestTurnHooksFailure(t *testing.T) {
	for _, kind := range []string{"rejected", "panic", "error", "limit"} {
		t.Run(kind, func(t *testing.T) {
			var failed atomic.Int32
			service, started, gateway := startHookTurn(t, TurnHooks{
				BeforeTurn: func(context.Context, ThreadExecutionTarget) (string, error) {
					if kind == "rejected" {
						return "", errors.New("rejected")
					}
					return "", nil
				},
				BeforeTurnComplete: func(context.Context, TurnCompletionCheck) (string, error) {
					if kind == "panic" {
						panic("private text")
					}
					if kind == "error" {
						return "", errors.New("unavailable")
					}
					return "again", nil
				},
				AfterTurn: func(_ context.Context, _ ThreadExecutionTarget, outcome TurnOutcome) error {
					if outcome == TurnOutcomeFailed {
						failed.Add(1)
					}
					return nil
				},
			}, parentEventDone(), parentEventDone(), parentEventDone())
			waitThreadExecutionDone(t, service.(*threadRuntimeService), started.ThreadID)
			view, err := service.View(t.Context(), started.ThreadID)
			if err != nil || view.Failure == nil || failed.Load() != 1 || len(gateway.Requests()) != map[string]int{"rejected": 0, "panic": 1, "error": 1, "limit": 3}[kind] {
				t.Fatalf("view=%+v err=%v requests=%d", view, err, len(gateway.Requests()))
			}
			if strings.Contains(view.Failure.Message, "private text") || kind == "limit" && view.Failure.Message != "stop hook requested too many continuations" {
				t.Fatal(view.Failure)
			}
		})
	}
}

func TestTurnHooksHumanWait(t *testing.T) {
	args := `{"reason_code":"missing_external_input","required_from_user":["scope"],"evidence_refs":[],"questions":[{"id":"scope","header":"Scope","question":"Which checks?","is_secret":false,"response_mode":"write"}]}`
	ask := florettest.Step{Events: []provider.Event{{Type: provider.EventToolCalls, ToolCalls: []provider.ToolCall{{ID: "ask", Name: "ask_user", Args: args}}}, {Type: provider.EventDone, Reason: "tool_calls"}}}
	var starts, checks, ends atomic.Int32
	service, started, _ := startHookTurn(t, TurnHooks{
		BeforeTurn:         func(context.Context, ThreadExecutionTarget) (string, error) { starts.Add(1); return "", nil },
		BeforeTurnComplete: func(context.Context, TurnCompletionCheck) (string, error) { checks.Add(1); return "", nil },
		AfterTurn:          func(context.Context, ThreadExecutionTarget, TurnOutcome) error { ends.Add(1); return nil },
	}, ask, parentEventDone())
	waitThreadView(t, service, started.ThreadID, func(view ThreadView) bool { return len(view.Interactions) == 1 })
	waitThreadExecutionDone(t, service.(*threadRuntimeService), started.ThreadID)
	if starts.Load() != 1 || checks.Load() != 0 || ends.Load() != 0 {
		t.Fatal("premature settlement")
	}
	if _, err := service.Respond(t.Context(), RespondInput{ThreadID: started.ThreadID, InteractionID: "ask", Answers: []InteractionAnswer{{Input: map[string]string{"scope": "all"}}}, RequestKey: "respond"}); err != nil {
		t.Fatal(err)
	}
	view := waitThreadView(t, service, started.ThreadID, func(view ThreadView) bool { return view.Activity == ThreadActivityIdle && view.LastOutcome != nil })
	waitThreadExecutionDone(t, service.(*threadRuntimeService), started.ThreadID)
	if view.TurnID != started.TurnID || view.RunID == started.RunID || starts.Load() != 1 || checks.Load() != 1 || ends.Load() != 1 {
		t.Fatalf("wait changed ownership %v, %d/%d/%d", view.LastOutcome, starts.Load(), checks.Load(), ends.Load())
	}
}

func TestTurnHooksCancel(t *testing.T) {
	entered := make(chan struct{})
	ended := make(chan TurnOutcome, 2)
	service, started, gateway := startHookTurn(t, TurnHooks{
		BeforeTurnComplete: func(ctx context.Context, _ TurnCompletionCheck) (string, error) {
			close(entered)
			<-ctx.Done()
			return "ignore stale feedback", nil
		},
		AfterTurn: func(ctx context.Context, _ ThreadExecutionTarget, outcome TurnOutcome) error {
			if ctx.Err() == nil {
				ended <- outcome
			}
			return nil
		},
	}, parentEventDone())
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("no check")
	}
	if _, err := service.Cancel(t.Context(), CancelInput{ThreadID: started.ThreadID, RequestKey: "cancel"}); err != nil {
		t.Fatal(err)
	}
	waitThreadExecutionDone(t, service.(*threadRuntimeService), started.ThreadID)
	if len(ended) != 1 || <-ended != TurnOutcomeCancelled || len(gateway.Requests()) != 1 {
		t.Fatal("cancellation did not settle once")
	}
}

func TestTurnHooksSubtreeStopDoesNotWaitForCleanup(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	service, started, _ := startHookTurn(t, TurnHooks{
		BeforeTurn: func(ctx context.Context, _ ThreadExecutionTarget) (string, error) {
			close(entered)
			<-ctx.Done()
			return "", ctx.Err()
		},
		AfterTurn: func(ctx context.Context, _ ThreadExecutionTarget, _ TurnOutcome) error {
			select {
			case <-release:
			case <-ctx.Done():
			}
			return nil
		},
	}, parentEventDone())
	waitClosed(t, entered, "preparation")
	result := make(chan error, 1)
	go func() {
		_, err := service.Cancel(t.Context(), CancelInput{ThreadID: started.ThreadID, RequestKey: "stop", Mode: CancelModeImmediate, IncludeDescendants: true})
		result <- err
	}()
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("stop waited for cleanup")
	}
}

func TestTurnHooksCancelledSuccessorKeepsCleanupOrder(t *testing.T) {
	cleaning, release := make(chan struct{}), make(chan struct{})
	var starts atomic.Int32
	overtook := make(chan struct{}, 2)
	service, first, gateway := startHookTurn(t, TurnHooks{
		BeforeTurn: func(context.Context, ThreadExecutionTarget) (string, error) {
			if starts.Add(1) > 1 {
				select {
				case <-release:
				default:
					overtook <- struct{}{}
				}
			}
			return "", nil
		},
		AfterTurn: func(ctx context.Context, _ ThreadExecutionTarget, outcome TurnOutcome) error {
			if outcome == TurnOutcomeCompleted && starts.Load() == 1 {
				close(cleaning)
				select {
				case <-release:
				case <-ctx.Done():
				}
			}
			return nil
		},
	}, parentEventDone(), parentEventDone())
	waitClosed(t, cleaning, "first cleanup")
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	if _, err := service.Send(t.Context(), SendInput{ThreadID: first.ThreadID, RequestKey: "middle", Input: UserInput{Text: "middle"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Cancel(t.Context(), CancelInput{ThreadID: first.ThreadID, RequestKey: "cancel-middle"}); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Send(t.Context(), SendInput{ThreadID: first.ThreadID, RequestKey: "last", Input: UserInput{Text: "last"}}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-overtook:
		t.Fatal("last task overtook the first cleanup")
	case <-time.After(150 * time.Millisecond):
	}
	close(release)
	waitThreadExecutionDone(t, service.(*threadRuntimeService), first.ThreadID)
	if starts.Load() != 2 || len(gateway.Requests()) != 2 {
		t.Fatalf("starts %d requests %d", starts.Load(), len(gateway.Requests()))
	}
}

func TestTurnHooksReviewOrderAndNextTurn(t *testing.T) {
	gateway := florettest.NewScriptedGateway(provider.Identity{Provider: "test", Model: "hooks", StateCompatibilityKey: "test:hooks"}, provider.Capabilities{Reasoning: provider.ReasoningUnsupported}, parentEventDone(), parentEventDone(), parentEventDone(), parentEventDone(), parentEventDone())
	var order []string
	_, service := parentEventHostWithGateway(t, gateway,
		WithAgentInboxReview(func(context.Context, ThreadExecutionTarget) (bool, error) {
			order = append(order, "inbox")
			return len(order) == 1, nil
		}),
		WithAgentParentEventReview(func(context.Context, ThreadExecutionTarget) (bool, error) {
			order = append(order, "parent")
			return false, nil
		}),
		WithAgentTurnHooks(TurnHooks{BeforeTurnComplete: func(_ context.Context, check TurnCompletionCheck) (string, error) {
			order = append(order, "check")
			if len(order) < 7 && check.Continuations < 2 {
				return "retry", nil
			}
			return "", nil
		}}))
	thread, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create"})
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"first", "second"} {
		if _, err := service.Send(t.Context(), SendInput{ThreadID: thread.ThreadID, RequestKey: RequestKey(key), Input: UserInput{Text: key}}); err != nil {
			t.Fatal(err)
		}
		waitThreadExecutionDone(t, service.(*threadRuntimeService), thread.ThreadID)
	}
	requests := gateway.Requests()
	if strings.Join(order, ",") != "inbox,parent,check,parent,check,parent,check,inbox,parent,check" || len(requests) != 5 {
		t.Fatalf("order %v requests %d", order, len(requests))
	}
	for _, message := range requests[4].Messages {
		if strings.Contains(message.Text, `"removed":["floret.turn_hook"]`) {
			return
		}
	}
	t.Fatal("prior feedback still current on next turn")
}
