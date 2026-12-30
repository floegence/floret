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
			open, executions := workTestHost(t, gateway, &service, storage.SQLite, nil)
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
			var originalBinding BindHostWorkInput
			open, executions := workTestHost(t, gateway, &service, storage.ThreadSQLite, &originalBinding)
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
			if !restart {
				for i, text := range []string{"part1", "part2"} {
					if _, err := service.(ThreadOutputService).AppendHostWorkOutput(ctx, AppendHostWorkOutputInput{ThreadID: created.ThreadID, WorkID: originalBinding.WorkID, Text: text, Offset: int64(i * 5)}); err != nil {
						t.Fatal(err)
					}
				}
			}
			if restart {
				if err := host.SuspendExecution(ctx); err != nil {
					t.Fatal(err)
				}
			}
			output := "COMPLETION_7319"
			if err := service.(ThreadHostWorkService).CompleteHostWork(ctx, CompleteHostWorkInput{ThreadID: created.ThreadID, WorkID: "process-once", Notice: output, Notify: restart, OutputReason: "interrupted"}); err != nil {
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
			query := HostWorkOutputChunksInput{ThreadID: created.ThreadID, WorkID: originalBinding.WorkID, MaxBytes: 5}
			if _, err := service.(ThreadOutputService).ReadHostWorkOutputChunks(ctx, query); err == nil {
				t.Fatal("discarded binding became current")
			}
			read := service.(ThreadSettledHostWorkReader)
			proof := SettledHostWorkOutputInput{HostWorkOutputChunksInput: query, TurnID: originalBinding.TurnID, RunID: originalBinding.RunID, ToolCallID: originalBinding.ToolCallID, EffectAttemptID: originalBinding.EffectAttemptID}
			work, page, err := read.ReadSettledHostWorkOutput(ctx, proof)
			if err != nil || work.State != "completed" || !page.Sealed || page.Complete || page.Reason != "interrupted" {
				t.Fatalf("settled: %+v %+v %v", work, page, err)
			}
			if restart {
				if page.LatestSeq != 0 || page.HasMore || len(page.Chunks) != 0 {
					t.Fatal(page)
				}
			} else {
				if !page.HasMore || len(page.Chunks) != 1 || page.Chunks[0].Text != "part1" {
					t.Fatal(page)
				}
				proof.AfterSeq = page.LastSeq
				_, page, err = read.ReadSettledHostWorkOutput(ctx, proof)
				if err != nil || page.HasMore || len(page.Chunks) != 1 || page.Chunks[0].Text != "part2" {
					t.Fatal(page, err)
				}
			}
			for i := range 6 {
				wrong := proof
				switch i {
				case 0:
					wrong.ToolCallID += "wrong"
				case 1:
					wrong.EffectAttemptID += "wrong"
				case 2:
					wrong.RunID += "wrong"
				case 3:
					wrong.TurnID += "wrong"
				case 4:
					wrong.ThreadID += "wrong"
				case 5:
					wrong.WorkID += "wrong"
				}
				if _, p, e := read.ReadSettledHostWorkOutput(ctx, wrong); e == nil || p.Sealed {
					t.Fatalf("bad origin %d: %+v %v", i, p, e)
				}
			}
			same, err := editor.EditLastUserMessage(ctx, request)
			if err != nil || same.TurnID != ack.TurnID {
				t.Fatalf("lost receipt: %v %v", same, err)
			}
			latest, err := editor.LatestEditableMessage(ctx, created.ThreadID)
			if err != nil {
				t.Fatal(err)
			}
			again, err := editor.EditLastUserMessage(ctx, EditLastUserMessageInput{ThreadID: created.ThreadID, ItemID: latest.ItemID, ExpectedInput: latest.Input, Input: latest.Input, RequestKey: "second-edit"})
			if err != nil || again.TurnID == ack.TurnID {
				t.Fatal(again, err)
			}
			waitThreadView(t, service, created.ThreadID, func(v ThreadView) bool {
				return v.TurnID == again.TurnID && v.Activity == ThreadActivityIdle && v.LastOutcome != nil
			})
			if _, p, e := read.ReadSettledHostWorkOutput(ctx, proof); e != nil || p.SHA256 != page.SHA256 || p.LastSeq != page.LastSeq {
				t.Fatal(p, e)
			}
			if works, e := service.(ThreadHostWorkService).ListHostWork(ctx, created.ThreadID); e != nil || len(works) != 0 {
				t.Fatal(works, e)
			}
			requests := gateway.Requests()
			if len(requests) != 4 || executions.Load() != 1 {
				t.Fatalf("requests=%d effects=%d", len(requests), executions.Load())
			}
			for _, req := range requests[2:] {
				matched := 0
				for _, m := range req.Messages {
					if strings.Contains(m.Text, output) || strings.Contains(m.Text, "part1") || strings.Contains(m.Text, "PROCESS_STARTED") || strings.Contains(m.Text, "original answer") {
						t.Fatal("old path leaked")
					}
					if strings.Contains(m.Text, input.Text) {
						matched++
					}
				}
				if matched != 1 {
					t.Fatalf("input count %d", matched)
				}
			}
		})
	}
}

func workTestHost(t *testing.T, gateway *florettest.ScriptedGateway, service *ThreadService, backend func(string) storage.Source, stream *BindHostWorkInput) (func() *Host, *atomic.Int32) {
	t.Helper()
	var binding BindHostWorkInput
	executions := new(atomic.Int32)
	tool := tools.Define[map[string]any](tools.Definition{Name: "shell", InputSchema: tools.StrictObject(nil, nil), Effects: []tools.Effect{tools.EffectWrite}, Permission: tools.PermissionSpec{Mode: tools.PermissionAllow}}, nil, nil, func(ctx context.Context, _ tools.Invocation[map[string]any]) (tools.Result, error) {
		executions.Add(1)
		binding.WorkID = "process-once"
		if stream != nil {
			binding.StreamOutput = true
			*stream = binding
		}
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
