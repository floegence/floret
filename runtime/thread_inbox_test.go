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
	for i, key := range []RequestKey{"event-00", "event-31", "event-32", "event-40"} {
		receipt, found, err := s.(ThreadInputPlacementReader).LookupInputPlacement(ctx, LookupSendInput{v.ThreadID, key})
		if err != nil || found != (i < 3) || found && (receipt.Target != target || (receipt.BatchID == "steer:event-00") != (i < 2)) {
			t.Fatalf("%s: %+v, found %v, %v", key, receipt, found, err)
		}
	}
	if err = inbox.WithdrawInbox(ctx, target, "event-00"); err == nil {
		t.Fatal("withdrew consumed input")
	}
}

// Only explicitly compatible queue heads may share their first model step.
type batchFactory struct{ AgentFactory }

func (batchFactory) AllowInboxJoin(_ context.Context, opening AgentRequest, input QueuedInput) bool {
	return opening.RequestKey == "deferred-0" && input.RequestKey != "deferred-3"
}
func TestInboxQueuePrefix(t *testing.T) {
	g := &inboxGateway{steeringGateway: steeringGateway{started: make(chan struct{}), interrupted: make(chan struct{})}, release: make(chan struct{})}
	_, s := testThreadService(t, g)
	ctx := t.Context()
	svc := s.(*threadRuntimeService)
	svc.factory = batchFactory{svc.factory}
	reader := s.(ThreadInputPlacementReader)
	v, err := s.Create(ctx, CreateThreadInput{RequestKey: "create"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.Send(ctx, SendInput{ThreadID: v.ThreadID, Input: UserInput{Text: "start"}, RequestKey: "open"}); err != nil {
		t.Fatal(err)
	}
	waitClosed(t, g.started, "start")
	for i := range 4 {
		key := fmt.Sprintf("deferred-%d", i)
		if _, err = s.Send(ctx, SendInput{ThreadID: v.ThreadID, Input: UserInput{Text: key}, RequestKey: RequestKey(key)}); err != nil {
			t.Fatal(err)
		}
	}
	close(g.release)
	waitThreadView(t, s, v.ThreadID, func(v ThreadView) bool { return v.Activity == ThreadActivityIdle && len(v.Queue) == 0 })
	g.mu.Lock()
	defer g.mu.Unlock()
	var previous InputPlacement
	for i := range 4 {
		key := RequestKey(fmt.Sprintf("deferred-%d", i))
		placement, found, err := reader.LookupInputPlacement(ctx, LookupSendInput{v.ThreadID, key})
		if err != nil || !found || placement.Input.Text != string(key) || placement.Position <= previous.Position || placement.BatchID == "" || (i > 0 && (i < 3) != (previous.BatchID == placement.BatchID && placement.Target == previous.Target)) {
			t.Fatalf("placement %d: %+v, found %v: %v", i, placement, found, err)
		}
		previous = placement
	}
	if len(g.requests) != 3 {
		t.Fatalf("got %d provider calls, want opening, compatible batch and isolated suffix", len(g.requests))
	}
	for i, n := range []int{0, 3, 4} {
		got := 0
		for _, m := range g.requests[i].Messages {
			got += strings.Count(m.Text, "deferred-")
		}
		if got != n {
			t.Fatalf("step %d: %d, want %d", i, got, n)
		}
	}
}

func TestInboxReviewBound(t *testing.T) {
	g := &inboxGateway{steeringGateway: steeringGateway{started: make(chan struct{}), interrupted: make(chan struct{})}, release: make(chan struct{})}
	_, s := testThreadService(t, g)
	ctx := t.Context()
	svc := s.(*threadRuntimeService)
	original := svc.factory
	reviewed := make(chan ThreadExecutionTarget, 2)
	svc.factory = AgentFactoryFunc(func(ctx context.Context, req AgentRequest) (*Agent, error) {
		agent, err := original.Agent(ctx, req)
		if err != nil {
			return nil, err
		}
		copy := *agent
		option := WithAgentInboxReview(func(_ context.Context, target ThreadExecutionTarget) (bool, error) {
			reviewed <- target
			return true, nil
		})
		return &copy, option.apply(&agentBuilder{agent: &copy})
	})
	v, err := s.Create(ctx, CreateThreadInput{RequestKey: "create"})
	if err != nil {
		t.Fatal(err)
	}
	start, err := s.Send(ctx, SendInput{ThreadID: v.ThreadID, Input: UserInput{Text: "one"}, RequestKey: "open"})
	if err != nil {
		t.Fatal(err)
	}
	waitClosed(t, g.started, "start")
	close(g.release)
	view := waitThreadView(t, s, v.ThreadID, func(v ThreadView) bool { return v.Activity == ThreadActivityIdle })
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(reviewed) != 1 || len(g.requests) != 2 || (<-reviewed).TurnID != start.TurnID || view.LastOutcome == nil || *view.LastOutcome != TurnOutcomeCompleted {
		t.Fatalf("reviews %d calls %d outcome %v", len(reviewed), len(g.requests), view.LastOutcome)
	}
}
