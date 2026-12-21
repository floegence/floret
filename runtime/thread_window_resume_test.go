package runtime

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/floegence/floret/v7/florettest"
	"github.com/floegence/floret/v7/provider"
	"github.com/floegence/floret/v7/storage"
	"github.com/floegence/floret/v7/tools"
)

// A full View before Resume would replace the window and mask the regression.
func TestWindowedResumePreservesToolBatchOrder(t *testing.T) {
	for _, size := range []int{1, 2, 5} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			require := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			calls := make([]provider.ToolCall, size)
			for i := range calls {
				calls[i] = provider.ToolCall{ID: fmt.Sprintf("read-%d", i), Name: "read_value", Args: "{}"}
			}
			tool := tools.Define[struct{}](tools.Definition{Name: "read_value", InputSchema: tools.StrictObject(nil, nil), ReadOnly: true, Permission: tools.PermissionSpec{Mode: tools.PermissionAllow}}, nil, nil, func(context.Context, tools.Invocation[struct{}]) (tools.Result, error) {
				return tools.Result{Text: "value"}, nil
			})
			gateway := florettest.NewScriptedGateway(provider.Identity{Provider: "test", Model: "compact", StateCompatibilityKey: "test:compact"}, provider.Capabilities{Reasoning: provider.ReasoningUnsupported},
				florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "Looking up values"}, {Type: provider.EventToolCalls, ToolCalls: calls}, {Type: provider.EventDone, Reason: "tool_calls"}}}, compactionTestStep("previous answer"), compactionTestStep("intervening answer"), florettest.Step{WaitForCancellation: true}, compactionTestStep("done"))
			agent := compactionTestAgent(t, gateway, WithAgentTools(tool), WithAgentEffectAuthorization(EffectAuthorizationGateFunc(func(ctx context.Context, req EffectAuthorizationRequest, effect AuthorizedEffect) (EffectDispatchResult, error) {
				return effect(ctx, EffectAuthorizationProof{EffectAttemptID: req.EffectAttemptID, RequestFingerprint: req.RequestFingerprint, ThreadID: req.ThreadID, TurnID: req.TurnID, RunID: req.RunID, ToolCallID: req.ToolCallID, PolicyRevision: "test", AuditReference: "test", AuditHash: "test", AuthorizedAt: time.Now()})
			})))
			host, err := Open(ctx, Options{Storage: storage.ThreadSQLite(t.TempDir() + "/thread.sqlite")})
			require(err)
			defer host.Shutdown(context.Background())
			typed, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
			require(err)
			s := typed.(*threadRuntimeService)
			created, err := s.CreateAck(ctx, CreateThreadInput{RequestKey: "create"})
			require(err)
			id := created.ThreadID
			send := func(key string) ThreadCommandAck {
				t.Helper()
				a, e := s.SendAck(ctx, SendInput{ThreadID: id, RequestKey: RequestKey(key), Input: UserInput{Text: key}})
				require(e)
				return a
			}
			for _, key := range []string{"previous", "second"} {
				send(key)
				waitThreadExecutionDone(t, s, id)
			}
			a := send("question")
			require(gateway.WaitForRequests(ctx, 4))
			_, err = s.CancelAck(ctx, CancelInput{ThreadID: id, ExpectedTurnID: a.TurnID, ExpectedRunID: a.RunID, RequestKey: "stop", Mode: CancelModeGraceful, IncludeDescendants: true})
			require(err)
			// Stop acceptance and publication of the settled cancellation are
			// separate. Wait for the same facts the UI requires before Resume.
			for {
				summary, err := s.Summary(ctx, id)
				require(err)
				if summary.Activity == ThreadActivityIdle {
					if summary.TurnID != a.TurnID || summary.RunID != a.RunID || summary.Cancellation == nil || summary.LastOutcome == nil || *summary.LastOutcome != TurnOutcomeCancelled {
						t.Fatal("expected the stopped execution")
					}
					break
				}
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(time.Millisecond):
				}
			}
			actor := s.runtime(id)
			require(actor.apply(ctx, func() error {
				if actor.sourceWindow == nil {
					return fmt.Errorf("test requires a bounded window")
				}
				index := 0
				for _, item := range actor.state.view.Items {
					if item.Kind != ThreadItemTool {
						continue
					}
					if index >= size || item.Activity == nil || item.Activity.ToolID != calls[index].ID || item.CanonicalOrdinal == 0 {
						t.Errorf("tool at position %d: %s ordinal %d", index, item.ID, item.CanonicalOrdinal)
					}
					index++
				}
				if index != size {
					t.Errorf("got %d tools, want %d", index, size)
				}
				return nil
			}))
			target := ResumeThreadInput{ThreadID: id, ExpectedTurnID: a.TurnID, ExpectedRunID: a.RunID}
			ack, err := s.Resume(ctx, target)
			require(err)
			waitThreadExecutionDone(t, s, id)
			final, err := s.Summary(ctx, id)
			require(err)
			if final.TurnID != ack.TurnID || final.LastOutcome == nil || *final.LastOutcome != TurnOutcomeCompleted || len(gateway.Requests()) != 5 {
				t.Fatalf("resume outcome=%v failure=%+v requests=%d", final.LastOutcome, final.Failure, len(gateway.Requests()))
			}
			replay, err := s.Resume(ctx, target)
			require(err)
			if replay.TurnID != ack.TurnID || replay.RunID != ack.RunID || replay.RequestKey != ack.RequestKey {
				t.Fatalf("replay lost admission: %+v", replay)
			}
		})
	}
}
