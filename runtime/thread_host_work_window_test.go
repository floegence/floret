package runtime

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/floegence/floret/v7/config"
	"github.com/floegence/floret/v7/florettest"
	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/observation"
	"github.com/floegence/floret/v7/provider"
	"github.com/floegence/floret/v7/storage"
	"github.com/floegence/floret/v7/threadquery"
	"github.com/floegence/floret/v7/tools"
)

// Use bounded admission and reading through the first wait. A full View
// during execution would promote the actor and hide a lost source interval.
func TestHostWorkAnswerFromBoundedWindow(t *testing.T) {
	// Each number denotes a batch of read-only tools. Zero denotes a bound command.
	mixed := []int{1, 5, 0, 1, 0, 1, 1, 1, 1, 1, 0, 1, 0, 1, 0, 1, 4, 1, 0, 1, 1, 0, 0, 1, 0, 0, 0}
	for _, tc := range []struct {
		name     string
		batches  []int
		reopened bool
	}{
		{"two_commands", []int{0, 0}, false},
		{"read_then_command", []int{1, 0}, false},
		{"late", []int{0, 1}, false},
		{"mixed_batches", mixed, false},
		{"reopened", mixed, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			check := func(e error) {
				t.Helper()
				if e != nil {
					t.Fatal(e)
				}
			}
			var steps []florettest.Step
			if tc.reopened {
				steps = append(steps, compactionTestStep("prior"))
			}
			var commands int32
			for no, n := range append(tc.batches, -1) {
				var events []provider.Event
				var calls []provider.ToolCall
				if n <= 0 || n == 5 {
					events = append(events, provider.Event{Type: provider.EventReasoning, Text: "Reason"})
				}
				switch n {
				case -1:
					calls = []provider.ToolCall{{ID: "ask", Name: "ask_user", Args: cancelHistoryAskArgs}}
				case 0:
					commands++
					calls = []provider.ToolCall{{ID: fmt.Sprintf("shell-%d", no), Name: "shell", Args: fmt.Sprintf(`{"index":%d}`, no)}}
				default:
					for j := 0; j < n; j++ {
						calls = append(calls, provider.ToolCall{ID: fmt.Sprintf("t-%d-%d", no, j), Name: "inspect", Args: fmt.Sprintf(`{"index":%d}`, 10*no+j)})
					}
				}
				events = append(events, provider.Event{Type: provider.EventToolCalls, ToolCalls: calls}, provider.Event{Type: provider.EventDone, Reason: "tool_calls"})
				steps = append(steps, florettest.Step{Events: events})
			}
			steps = append(steps, compactionTestStep("done"))
			gw := florettest.NewScriptedGateway(provider.Identity{Provider: "test", Model: "probe", StateCompatibilityKey: "test:probe"}, provider.Capabilities{Reasoning: provider.ReasoningSupported, ReasoningCapability: config.ReasoningCapability{Kind: config.ReasoningKindNone}}, steps...)
			inspect := tools.Define[map[string]any](tools.Definition{Name: "inspect", InputSchema: tools.StrictObject(map[string]any{"index": tools.Integer("index")}, nil), ReadOnly: true, Permission: tools.PermissionSpec{Mode: tools.PermissionAllow}}, nil, nil, func(context.Context, tools.Invocation[map[string]any]) (tools.Result, error) {
				return tools.Result{Text: "ok"}, nil
			})
			var hostWork ThreadHostWorkService
			var binding BindHostWorkInput
			var executions atomic.Int32
			var late CompleteHostWorkInput
			shell := tools.Define[map[string]any](tools.Definition{Name: "shell", InputSchema: tools.StrictObject(map[string]any{"index": tools.Integer("index")}, nil), Effects: []tools.Effect{tools.EffectWrite}, Permission: tools.PermissionSpec{Mode: tools.PermissionAllow}}, nil, nil, func(ctx context.Context, inv tools.Invocation[map[string]any]) (tools.Result, error) {
				executions.Add(1)
				if err := hostWork.BindHostWork(ctx, binding); err != nil {
					return tools.Result{}, err
				}
				completion := CompleteHostWorkInput{ThreadID: binding.ThreadID, WorkID: binding.WorkID, Notice: "finished", Activity: &tools.ActivityPresentation{Renderer: tools.ActivityRendererStructured, Payload: tools.StructuredActivityPayload{Status: "success", Summary: "command finished"}}}
				if tc.name == "late" {
					late = completion
					return tools.Result{Text: "running", Activity: &tools.ActivityPresentation{Renderer: tools.ActivityRendererStructured, Payload: tools.StructuredActivityPayload{Status: "running", Summary: "running"}}}, nil
				}
				if err := hostWork.CompleteHostWork(ctx, completion); err != nil {
					return tools.Result{}, err
				}
				return tools.Result{Text: "completed"}, nil
			})
			agent, err := testAgent(gw, WithAgentTools(inspect, shell), WithAgentEffectAuthorization(EffectAuthorizationGateFunc(func(ctx context.Context, req EffectAuthorizationRequest, effect AuthorizedEffect) (EffectDispatchResult, error) {
				if req.ToolName == "shell" {
					binding = BindHostWorkInput{StreamOutput: true, EffectAttemptID: req.EffectAttemptID, ThreadID: req.ThreadID, TurnID: req.TurnID, RunID: req.RunID, ToolCallID: req.ToolCallID, WorkID: "test-" + req.ToolCallID}
				}
				return effect(ctx, EffectAuthorizationProof{EffectAttemptID: req.EffectAttemptID, RequestFingerprint: req.RequestFingerprint, ThreadID: req.ThreadID, TurnID: req.TurnID, RunID: req.RunID, ToolCallID: req.ToolCallID, PolicyRevision: "test", AuditReference: "test", AuditHash: "test", AuthorizedAt: time.Now().UTC()})
			})))
			check(err)
			opts := Options{Storage: storage.ThreadSQLite(t.TempDir() + "/member.sqlite"), EnableParentEvents: true}
			host, err := Open(ctx, opts)
			check(err)
			defer func() { _ = host.Shutdown(context.Background()) }()
			svc, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
			check(err)
			s := svc.(*threadRuntimeService)
			hostWork = s
			created, err := s.CreateAck(ctx, CreateThreadInput{RequestKey: "create"})
			check(err)
			id := created.ThreadID
			if tc.reopened {
				_, err = s.SendAck(ctx, SendInput{ThreadID: id, RequestKey: "prior", Input: UserInput{Text: "prior"}})
				check(err)
				waitThreadExecutionDone(t, s, id)
				check(host.Shutdown(ctx))
				reopened, err := Open(ctx, opts)
				check(err)
				host = reopened
				svc, err = host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
				check(err)
				s = svc.(*threadRuntimeService)
				hostWork = s
			}

			_, err = s.SendAck(ctx, SendInput{ThreadID: id, RequestKey: "send", Input: UserInput{Text: "user request"}})
			check(err)
			actor := s.runtime(id)
			actor.mu.Lock()
			done := actor.state.executionDone
			actor.mu.Unlock()
			if done != nil {
				select {
				case <-done:
				case <-time.After(time.Minute):
					t.Fatal("thread did not reach input")
				}
			}
			check(actor.apply(ctx, func() error { return actor.state.contextErr }))
			_, err = s.Summary(ctx, id)
			check(err)
			scope := threadquery.Scope{Authority: "isolated", ThreadIDs: []identity.ThreadID{id}}
			win, err := s.SubscribeWindowUpdates(ctx, scope)
			check(err)
			defer win.Close()
			check(win.SetWindow(ctx, scope, ThreadWindowInput{ThreadID: id, ActivityFields: true, IncludeSummary: true, Limit: 80, PreviewBytes: 1024}))
			_, err = win.Next(ctx)
			check(err)
			o, sub, err := s.ObserveReading(ctx, scope, id, 40)
			check(err)
			defer sub.Close()
			if o.Committed.LatestInput == nil || o.Committed.LatestInput.Resolved || o.Committed.Pending != 1 {
				t.Fatal("expected one pending input")
			}
			q := o.Committed.LatestInput.ID
			if tc.name == "late" {
				sub, err := s.SubscribeWindowUpdates(ctx, scope)
				check(err)
				defer sub.Close()
				target := threadToolSegmentID(binding.TurnID, binding.ToolCallID)
				check(sub.SetWindow(ctx, scope, ThreadWindowInput{ThreadID: id, ItemIDs: []string{target}, ActivityFields: true}))
				timeout, cancel := context.WithTimeout(ctx, 5*time.Second)
				defer cancel()
				baseline, err := sub.Next(timeout)
				check(err)
				if baseline.Window == nil || len(baseline.Window.Value.Items) != 1 || baseline.Window.Value.Items[0].ID != target {
					t.Fatal("missing original tool")
				}
				check(hostWork.CompleteHostWork(ctx, late))
				update, err := sub.Next(timeout)
				check(err)
				if len(update.Items) != 1 || update.Items[0].ItemID != target || update.Items[0].Kind != ThreadItemReplaced || update.Items[0].Item.Activity.Status != observation.ActivityStatusSuccess {
					t.Fatalf("unexpected settlement: %+v", update.Items)
				}
				check(hostWork.CompleteHostWork(ctx, late))
			}
			check(actor.apply(ctx, func() error {
				if actor.sourceWindow == nil || len(actor.state.view.Interactions) != 1 || actor.state.view.Interactions[0].ID != q || actor.state.view.Interactions[0].Resolved {
					return fmt.Errorf("lost bounded question")
				}
				var last uint64
				for _, item := range actor.state.view.Items {
					if item.CanonicalOrdinal == 0 || item.Ordinal <= last {
						return fmt.Errorf("noncanonical %s ordinal %d after %d", item.ID, item.Ordinal, last)
					}
					last = item.Ordinal
				}
				return nil
			}))
			before := len(gw.Requests())
			beforeTools := executions.Load()
			if beforeTools != commands || before != len(steps)-1 {
				t.Fatalf("commands=%d requests=%d", beforeTools, before)
			}
			_, err = s.View(ctx, id)
			check(err)
			in := RespondInput{ThreadID: id, InteractionID: q, RequestKey: "response", Answers: []InteractionAnswer{{InteractionID: q, Input: map[string]string{"q": "blue"}}}}
			_, err = s.Respond(ctx, in)
			check(err)
			waitThreadExecutionDone(t, s, id)
			final, err := s.View(ctx, id)
			check(err)
			reqs := gw.Requests()
			asks, answers := 0, 0
			if len(reqs) != before+1 {
				t.Fatalf("continuations %d", len(reqs)-before)
			}
			for _, m := range reqs[before].Messages {
				for _, tc := range m.ToolCalls {
					if tc.ID == "ask" {
						asks++
					}
				}
				if m.ToolResult != nil && m.ToolResult.CallID == "ask" && strings.Contains(m.ToolResult.Text, "blue") {
					answers++
				}
			}
			t.Logf("model-visible asks=%d answers=%d additional model requests=%d additional simulated shell calls=%d status=%v", asks, answers, len(reqs)-before, executions.Load()-beforeTools, final.Activity)
			if asks != 1 || answers != 1 || executions.Load() != beforeTools || len(final.Interactions) != 1 || !final.Interactions[0].Resolved || final.Failure != nil {
				t.Fatal("unexpected continuation")
			}
			_, err = s.Respond(ctx, in)
			check(err)
			waitThreadExecutionDone(t, s, id)
			t.Logf("duplicate response=%v, additional model requests=%d", err, len(gw.Requests())-len(reqs))
			if len(gw.Requests()) != len(reqs) || executions.Load() != beforeTools {
				t.Fatal("duplicate")
			}
		})
	}
}

func TestRunEndDoesNotAppendUnmountedTools(t *testing.T) {
	actor := &threadRuntimeState{sourceWindow: &threadSourceProjection{}}
	actor.state.turnID, actor.state.runID = "turn", "run"
	mounted := ThreadItem{ID: threadToolSegmentID("turn", "mounted"), TurnID: "turn", RunID: "run", Kind: ThreadItemTool, Ordinal: 82, CanonicalOrdinal: 202, Live: true}
	question := ThreadItem{ID: "interaction:ask", TurnID: "turn", RunID: "run", Kind: ThreadItemInteraction, Ordinal: 84, CanonicalOrdinal: 206}
	actor.state.view = ThreadView{ThreadID: "thread", Items: []ThreadItem{mounted, question}}
	event := Event{Type: observation.EventTypeRunEnd, ThreadID: "thread", TurnID: "turn", RunID: "run"}
	items := []observation.ActivityItem{{Kind: observation.ActivityKindTool, ToolID: "earlier", Status: observation.ActivityStatusSuccess}, {Kind: observation.ActivityKindTool, ToolID: "mounted", Status: observation.ActivityStatusSuccess}}
	if !actor.applyActivityItems(event, items) || actor.applyActivityItems(event, items) {
		t.Fatal("expected one terminal update")
	}
	if len(actor.state.view.Items) != 2 || actor.state.view.Items[0].Live || actor.state.view.Items[1].ID != question.ID || len(actor.observedItemIDs) != 1 {
		t.Fatal("terminal update changed membership")
	}
}

func TestSparseAttemptOrdinals(t *testing.T) {
	for _, edit := range []bool{false, true} {
		actor := &threadRuntimeState{sourceWindow: &threadSourceProjection{}}
		actor.state.messageEditActive = edit
		actor.messageEditItemBase = 1
		actor.state.view.Items = []ThreadItem{{ID: "a", Ordinal: 82, CanonicalOrdinal: 206}, {ID: "b", Ordinal: 85, CanonicalOrdinal: 213}}
		actor.state.attemptDraftIDs = map[string]bool{"b": true, "x": true, "y": true}
		for _, id := range []string{"x", "y", "z"} {
			actor.state.view.Items = appendThreadItem(actor.state.view.Items, ThreadItem{ID: id})
		}
		actor.orderAttemptOutput([]string{"y", "x"})
		items := actor.state.view.Items
		if items[2].ID != "y" || items[2].Ordinal != 86 || items[3].Ordinal != 87 {
			t.Fatalf("edit=%t: draft slots changed", edit)
		}
		actor.discardAttemptDraft()
		items = settleTerminalToolSegments(actor.state.view.Items, "turn", observation.ActivityTimeline{})
		if len(items) != 3 || items[0].Ordinal != 82 || items[1].Ordinal != 85 || items[2].ID != "z" || items[2].Ordinal != 86 {
			t.Fatalf("edit=%t: incorrect sparse positions: %+v", edit, items)
		}
	}
}
