package runtime

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/floegence/floret/v7/florettest"
	"github.com/floegence/floret/v7/provider"
	"github.com/floegence/floret/v7/storage"
	"github.com/floegence/floret/v7/tools"
)

func TestRetryAdmitsCompletedHostWorkWithoutReplayingEffect(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprintf("restart=%t", restart), func(t *testing.T) {
			failedRequest := make(chan struct{})
			gateway := florettest.NewScriptedGateway(provider.Identity{Provider: "test", Model: "host-retry", StateCompatibilityKey: "host-retry"}, provider.Capabilities{Reasoning: provider.ReasoningUnsupported},
				florettest.Step{Events: []provider.Event{{Type: provider.EventToolCalls, ToolCalls: []provider.ToolCall{{ID: "shell-once", Name: "shell", Args: "{}"}}}, {Type: provider.EventDone, Reason: "tool_calls"}}},
				florettest.Step{BlockUntil: failedRequest, ReturnError: context.DeadlineExceeded},
				florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "observed completion"}, {Type: provider.EventDone, Reason: "stop"}}},
				florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "retained completion"}, {Type: provider.EventDone, Reason: "stop"}}})
			var service ThreadService
			open, executions := workTestHost(t, gateway, &service, storage.SQLite)
			host := open()
			t.Cleanup(func() { _ = host.Shutdown(context.Background()) })
			created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create"})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, RequestKey: "start", Input: UserInput{Text: "run once then report"}}); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			if err := gateway.WaitForRequests(ctx, 2); err != nil {
				t.Fatal(err)
			}
			output := "COMPLETION_7319"
			if err := service.(ThreadHostWorkService).CompleteHostWork(ctx, CompleteHostWorkInput{ThreadID: created.ThreadID, WorkID: "process-once", Notice: output, Output: &output}); err != nil {
				t.Fatal(err)
			}
			close(failedRequest)
			failed := waitThreadView(t, service, created.ThreadID, func(v ThreadView) bool { return v.Activity == ThreadActivityIdle && v.LastOutcome != nil })
			if failed.Failure == nil || failed.Failure.Code != ThreadTurnFailureProvider {
				t.Fatalf("failure=%+v", failed.Failure)
			}
			if restart {
				if err := host.Shutdown(context.Background()); err != nil {
					t.Fatal(err)
				}
				host = open()
			}
			if _, err := service.Retry(ctx, RetryInput{ThreadID: created.ThreadID, SourceTurnID: failed.TurnID, RequestKey: "retry"}); err != nil {
				t.Fatal(err)
			}
			settled := waitThreadView(t, service, created.ThreadID, func(v ThreadView) bool { return v.Activity == ThreadActivityIdle && v.LastOutcome != nil })
			if settled.Failure != nil {
				t.Fatalf("retry failed: %+v", settled.Failure)
			}
			if err := host.Shutdown(context.Background()); err != nil {
				t.Fatal(err)
			}
			host = open()
			if _, err := service.Send(ctx, SendInput{ThreadID: created.ThreadID, RequestKey: "next", Input: UserInput{Text: "remember the result"}}); err != nil {
				t.Fatal(err)
			}
			settled = waitThreadView(t, service, created.ThreadID, func(v ThreadView) bool { return v.Activity == ThreadActivityIdle && v.LastOutcome != nil })
			if settled.Failure != nil || executions.Load() != 1 {
				t.Fatalf("failure=%+v executions=%d", settled.Failure, executions.Load())
			}
			requests := gateway.Requests()
			if len(requests) != 4 {
				t.Fatalf("requests=%d", len(requests))
			}
			for _, request := range requests[2:] {
				notices, results := 0, 0
				for _, message := range request.Messages {
					if strings.Contains(message.Text, output) {
						notices++
					}
					if message.ToolResult != nil && strings.Contains(message.ToolResult.Text, "PROCESS_STARTED") {
						results++
					}
				}
				if notices != 1 || results != 1 {
					t.Fatalf("notices=%d confirmed results=%d", notices, results)
				}
			}
		})
	}
}

func TestEditDoesNotAdmitReplacedHostWork(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprintf("restart=%t", restart), func(t *testing.T) {
			finishOriginal := make(chan struct{})
			gateway := florettest.NewScriptedGateway(provider.Identity{Provider: "test", Model: "host-retry", StateCompatibilityKey: "host-retry"}, provider.Capabilities{Reasoning: provider.ReasoningUnsupported},
				florettest.Step{Events: []provider.Event{{Type: provider.EventToolCalls, ToolCalls: []provider.ToolCall{{ID: "shell-once", Name: "shell", Args: "{}"}}}, {Type: provider.EventDone, Reason: "tool_calls"}}},
				florettest.Step{BlockUntil: finishOriginal, Events: []provider.Event{{Type: provider.EventDelta, Text: "original answer"}, {Type: provider.EventDone, Reason: "stop"}}},
				florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "observed completion"}, {Type: provider.EventDone, Reason: "stop"}}},
				florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "retained completion"}, {Type: provider.EventDone, Reason: "stop"}}})
			var service ThreadService
			open, executions := workTestHost(t, gateway, &service, storage.ThreadSQLite)
			host := open()
			t.Cleanup(func() { _ = host.Shutdown(context.Background()) })
			created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create"})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, RequestKey: "start", Input: UserInput{Text: "run once then report"}}); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			if err := gateway.WaitForRequests(ctx, 2); err != nil {
				t.Fatal(err)
			}
			close(finishOriginal)
			original := waitThreadView(t, service, created.ThreadID, func(v ThreadView) bool { return v.Activity == ThreadActivityIdle && v.LastOutcome != nil })
			if original.Failure != nil {
				t.Fatal(original.Failure)
			}
			if restart {
				if err := host.SuspendExecution(ctx); err != nil {
					t.Fatal(err)
				}
			}
			output := "COMPLETION_7319"
			if err := service.(ThreadHostWorkService).CompleteHostWork(ctx, CompleteHostWorkInput{ThreadID: created.ThreadID, WorkID: "process-once", Notice: output, Notify: restart, Output: &output}); err != nil {
				t.Fatal(err)
			}
			if restart {
				if err := host.Shutdown(context.Background()); err != nil {
					t.Fatal(err)
				}
				host = open()
			}
			editor := service.(ThreadMessageEditor)
			target, err := editor.LatestEditableMessage(ctx, created.ThreadID)
			if err != nil {
				t.Fatal(err)
			}
			input := target.Input
			if !restart {
				input.Text = "edited user input"
			}
			request := EditLastUserMessageInput{ThreadID: created.ThreadID, ItemID: target.ItemID, ExpectedInput: target.Input, Input: input, RequestKey: "edit"}
			ack, err := editor.EditLastUserMessage(ctx, request)
			if err != nil {
				t.Fatal(err)
			}
			settled := waitThreadView(t, service, created.ThreadID, func(v ThreadView) bool {
				return v.TurnID == ack.TurnID && v.Activity == ThreadActivityIdle && v.LastOutcome != nil
			})
			if settled.Failure != nil {
				t.Fatal(settled.Failure)
			}
			same, err := editor.EditLastUserMessage(ctx, request)
			if err != nil || same.TurnID != ack.TurnID {
				t.Fatalf("lost receipt: %v %v", same, err)
			}
			requests := gateway.Requests()
			if len(requests) != 3 || executions.Load() != 1 {
				t.Fatalf("requests=%d effects=%d", len(requests), executions.Load())
			}
			matched := 0
			for _, m := range requests[2].Messages {
				if strings.Contains(m.Text, output) || strings.Contains(m.Text, "PROCESS_STARTED") || strings.Contains(m.Text, "original answer") {
					t.Fatal("old path leaked")
				}
				if strings.Contains(m.Text, input.Text) {
					matched++
				}
			}
			if matched != 1 {
				t.Fatalf("input count %d", matched)
			}
		})
	}
}

func workTestHost(t *testing.T, gateway *florettest.ScriptedGateway, service *ThreadService, backend func(string) storage.Source) (func() *Host, *atomic.Int32) {
	t.Helper()
	var binding BindHostWorkInput
	executions := new(atomic.Int32)
	tool := tools.Define[map[string]any](tools.Definition{Name: "shell", InputSchema: tools.StrictObject(nil, nil), Effects: []tools.Effect{tools.EffectWrite}, Permission: tools.PermissionSpec{Mode: tools.PermissionAllow}}, nil, nil, func(ctx context.Context, _ tools.Invocation[map[string]any]) (tools.Result, error) {
		executions.Add(1)
		binding.WorkID = "process-once"
		if err := (*service).(ThreadHostWorkService).BindHostWork(ctx, binding); err != nil {
			return tools.Result{}, err
		}
		return tools.Result{Text: "PROCESS_STARTED"}, nil
	})
	agent, err := testAgent(gateway, WithAgentTools(tool), WithAgentProviderRetryPolicy(ProviderRetryPolicy{Disabled: true}), WithAgentEffectAuthorization(EffectAuthorizationGateFunc(func(ctx context.Context, req EffectAuthorizationRequest, effect AuthorizedEffect) (EffectDispatchResult, error) {
		binding = BindHostWorkInput{EffectAttemptID: req.EffectAttemptID, ThreadID: req.ThreadID, TurnID: req.TurnID, RunID: req.RunID, ToolCallID: req.ToolCallID}
		return effect(ctx, EffectAuthorizationProof{EffectAttemptID: req.EffectAttemptID, RequestFingerprint: req.RequestFingerprint, ThreadID: req.ThreadID, TurnID: req.TurnID, RunID: req.RunID, ToolCallID: req.ToolCallID, PolicyRevision: "test", AuditReference: "test", AuditHash: "test", AuthorizedAt: time.Now().UTC()})
	})))
	if err != nil {
		t.Fatal(err)
	}
	path := t.TempDir() + "/host-retry.db"
	open := func() *Host {
		host, err := Open(t.Context(), Options{Storage: backend(path)})
		if err != nil {
			t.Fatal(err)
		}
		*service, err = host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
		if err != nil {
			t.Fatal(err)
		}
		return host
	}
	return open, executions
}
