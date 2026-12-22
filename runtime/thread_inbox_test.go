package runtime

import (
	"context"
	"fmt"
	"github.com/floegence/floret/v7/provider"
	"strings"
	"testing"
)

type inboxGateway struct {
	steeringGateway
	release chan struct{}
	ask     bool
}

func (g *inboxGateway) Stream(ctx context.Context, req provider.Request) (<-chan provider.Event, error) {
	g.mu.Lock()
	g.requests = append(g.requests, req)
	n := len(g.requests)
	g.mu.Unlock()
	events := make(chan provider.Event, 2)
	go func() {
		defer close(events)
		if n == 1 {
			close(g.started)
			select {
			case <-ctx.Done():
				close(g.interrupted)
				return
			case <-g.release:
			}
		}
		if n == 1 && g.ask {
			events <- provider.Event{Type: provider.EventToolCalls, ToolCalls: []provider.ToolCall{{ID: "ask", Name: "ask_user", Args: `{"reason_code":"missing_external_input","required_from_user":["q"],"evidence_refs":[],"questions":[{"id":"q","header":"Question","question":"Continue?","response_mode":"write","is_secret":false}]}`}}}
			events <- provider.Event{Type: provider.EventDone, Reason: "tool_calls"}
			return
		}
		events <- provider.Event{Type: provider.EventDelta, Text: "answer"}
		events <- provider.Event{Type: provider.EventDone, Reason: "stop"}
	}()
	return events, nil
}
func TestInboxDoesNotResolveRacingInteraction(t *testing.T) {
	g := &inboxGateway{steeringGateway: steeringGateway{started: make(chan struct{}), interrupted: make(chan struct{})}, release: make(chan struct{}), ask: true}
	_, s := testThreadService(t, g)
	ctx := t.Context()
	v, err := s.Create(ctx, CreateThreadInput{RequestKey: "create"})
	if err != nil {
		t.Fatal(err)
	}
	first, err := s.Send(ctx, SendInput{ThreadID: v.ThreadID, Input: UserInput{Text: "start"}, RequestKey: "open"})
	if err != nil {
		t.Fatal(err)
	}
	waitClosed(t, g.started, "start")
	inbox := s.(ThreadInboxService)
	target := ThreadExecutionTarget{v.ThreadID, first.TurnID, first.RunID}
	if _, err = inbox.PostInbox(ctx, target, "later", UserInput{Text: "other task"}); err != nil {
		t.Fatal(err)
	}
	close(g.release)
	waiting := waitThreadView(t, s, v.ThreadID, func(v ThreadView) bool { return v.Attention.InputCount == 1 })
	actor := s.(*threadRuntimeService).runtime(v.ThreadID)
	var done <-chan struct{}
	_ = actor.apply(ctx, func() error { done = actor.state.executionDone; return nil })
	waitClosed(t, done, "waiting")
	if _, err = s.Respond(ctx, RespondInput{ThreadID: v.ThreadID, RequestKey: "reply", Answers: []InteractionAnswer{{InteractionID: waiting.Interactions[0].ID, Input: map[string]string{"q": "yes"}}}}); err != nil {
		t.Fatal(err)
	}
	final := waitThreadView(t, s, v.ThreadID, func(v ThreadView) bool { return v.Activity == ThreadActivityIdle })
	if final.LastOutcome == nil || *final.LastOutcome != TurnOutcomeCompleted {
		t.Fatal(final.Failure)
	}
	if rc, ok, err := inbox.LookupInbox(ctx, LookupSteerInput{ThreadID: v.ThreadID, RequestKey: "later"}); err != nil || !ok || rc.Status != ThreadSteeringApplied {
		t.Fatal(rc, ok, err)
	}
}

func TestInboxBatchAtNextStep(t *testing.T) {
	g := &inboxGateway{steeringGateway: steeringGateway{started: make(chan struct{}), interrupted: make(chan struct{})}, release: make(chan struct{})}
	_, s := testThreadService(t, g)
	ctx := t.Context()
	v, err := s.Create(ctx, CreateThreadInput{RequestKey: "create"})
	if err != nil {
		t.Fatal(err)
	}
	first, err := s.Send(ctx, SendInput{ThreadID: v.ThreadID, Input: UserInput{Text: "start"}, RequestKey: "open"})
	if err != nil {
		t.Fatal(err)
	}
	waitClosed(t, g.started, "start")
	inbox := s.(ThreadInboxService)
	target := ThreadExecutionTarget{v.ThreadID, first.TurnID, first.RunID}
	for i := range 41 {
		key := RequestKey(fmt.Sprintf("event-%02d", i))
		input := UserInput{Text: string(key)}
		if _, err = inbox.PostInbox(ctx, target, key, input); err != nil {
			t.Fatal(i, err)
		}
		if _, err = inbox.PostInbox(ctx, target, key, input); err != nil {
			t.Fatal(err)
		}
	}
	if err = inbox.WithdrawInbox(ctx, target, "event-40"); err != nil {
		t.Fatal(err)
	}
	for key, status := range map[RequestKey]ThreadSteeringStatus{"event-40": ThreadSteeringCancelled, "event-01": ThreadSteeringPending} {
		rc, ok, err := inbox.LookupInbox(ctx, LookupSteerInput{ThreadID: v.ThreadID, RequestKey: key})
		if err != nil || !ok || rc.Status != status || rc.Target != target {
			t.Fatal(rc, ok, err)
		}
	}
	close(g.release)
	final := waitThreadView(t, s, v.ThreadID, func(v ThreadView) bool { return v.Activity == ThreadActivityIdle })
	if final.LastOutcome == nil || *final.LastOutcome != TurnOutcomeCompleted {
		t.Fatal(final.Failure)
	}
	select {
	case <-g.interrupted:
		t.Fatal("interrupted provider")
	default:
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.requests) != 3 {
		t.Fatal(len(g.requests))
	}
	for index, want := range []int{0, 32, 40} {
		count := 0
		for _, msg := range g.requests[index].Messages {
			count += strings.Count(msg.Text, "event-")
		}
		if count != want {
			t.Fatalf("request %d got %d events, want %d", index, count, want)
		}
	}
	if _, err = inbox.PostInbox(ctx, target, "stale", UserInput{Text: "stale"}); err != ErrThreadBusy {
		t.Fatal(err)
	}
	if rc, ok, err := inbox.LookupInbox(ctx, LookupSteerInput{ThreadID: v.ThreadID, RequestKey: "event-00"}); err != nil || !ok || rc.Status != ThreadSteeringApplied {
		t.Fatal(rc, ok, err)
	}
	if err = inbox.WithdrawInbox(ctx, target, "event-00"); err == nil {
		t.Fatal("withdrew consumed input")
	}
}
