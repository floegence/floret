package runtime

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/floegence/floret/v7/florettest"
	"github.com/floegence/floret/v7/provider"
	"github.com/floegence/floret/v7/storage"
	"github.com/floegence/floret/v7/tools"
)

// A full View before Resume would replace the window and mask the regression.
func TestWindowedResumePreservesToolBatchOrder(t *testing.T) {
	for _, test := range []struct {
		size, batches int
		reuse         bool
	}{{1, 1, false}, {2, 1, false}, {5, 1, false}, {5, 2, false}, {2, 2, true}} {
		size, batches := test.size, test.batches
		t.Run(fmt.Sprintf("%dx%d", size, batches), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			require := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			var invoked atomic.Int32
			type readArgs struct {
				Index int `json:"index"`
			}
			tool := tools.Define[readArgs](tools.Definition{Name: "read_value", InputSchema: tools.StrictObject(map[string]any{"index": tools.Integer("Value index")}, nil), ReadOnly: true, Permission: tools.PermissionSpec{Mode: tools.PermissionAllow}}, nil, nil, func(context.Context, tools.Invocation[readArgs]) (tools.Result, error) {
				invoked.Add(1)
				return tools.Result{Text: "value"}, nil
			})
			var expected []string
			var steps []florettest.Step
			for i := 0; i < batches; i++ {
				calls := make([]provider.ToolCall, size)
				for j := range calls {
					n := i*size + j
					if test.reuse {
						n = j
					}
					calls[j] = provider.ToolCall{ID: fmt.Sprintf("read-%d", n), Name: "read_value", Args: fmt.Sprintf(`{"index":%d}`, i*size+j)}
					if !test.reuse || i == 0 {
						expected = append(expected, calls[j].ID)
					}
				}
				steps = append(steps, florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "Looking up values"}, {Type: provider.EventToolCalls, ToolCalls: calls}, {Type: provider.EventDone, Reason: "tool_calls"}}})
			}
			steps = append(steps, compactionTestStep("previous answer"))
			steps = append(steps, compactionTestStep("intervening answer"), florettest.Step{WaitForCancellation: true}, compactionTestStep("done"))
			gateway := florettest.NewScriptedGateway(provider.Identity{Provider: "test", Model: "compact", StateCompatibilityKey: "test:compact"}, provider.Capabilities{Reasoning: provider.ReasoningUnsupported}, steps...)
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
			actor := s.runtime(id)
			checkBatch := func() {
				t.Helper()
				require(actor.apply(ctx, func() error {
					if actor.sourceWindow == nil {
						return fmt.Errorf("test requires a bounded window")
					}
					index := 0
					for _, item := range actor.state.view.Items {
						if item.Kind != ThreadItemTool {
							continue
						}
						if index >= len(expected) || item.Activity == nil || item.Activity.ToolID != expected[index] || item.CanonicalOrdinal == 0 {
							t.Errorf("tool at position %d: %s ordinal %d", index, item.ID, item.CanonicalOrdinal)
						}
						index++
					}
					if index != len(expected) {
						t.Errorf("got %d tools, want %d", index, len(expected))
					}
					return nil
				}))
			}
			for _, key := range []string{"previous", "second"} {
				send(key)
				waitThreadExecutionDone(t, s, id)
				settled, err := s.Summary(ctx, id)
				require(err)
				if test.reuse && key == "previous" {
					// Reject a conflicting invocation before it leaves an
					// unpaired call in the history or runs another effect.
					if settled.Failure == nil || settled.Failure.Reason != ThreadTurnFailureDuplicateToolCallID || invoked.Load() != int32(size) {
						t.Fatalf("reuse failure=%+v invoked=%d", settled.Failure, invoked.Load())
					}
					// Retry promotes the actor to a complete view. Check the window first.
					checkBatch()
					_, err = s.RetryAck(ctx, RetryInput{ThreadID: id, SourceTurnID: settled.TurnID, RequestKey: "retry"})
					require(err)
					waitThreadExecutionDone(t, s, id)
					settled, err = s.Summary(ctx, id)
					require(err)
					if invoked.Load() != int32(size) {
						t.Fatal("retry replayed a tool")
					}
				}
				if settled.LastOutcome == nil || *settled.LastOutcome != TurnOutcomeCompleted {
					t.Fatalf("%s failed: %+v requests=%d", key, settled.Failure, len(gateway.Requests()))
				}
			}
			a := send("question")
			require(gateway.WaitForRequests(ctx, len(steps)-1))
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
			if !test.reuse {
				checkBatch()
			}
			target := ResumeThreadInput{ThreadID: id, ExpectedTurnID: a.TurnID, ExpectedRunID: a.RunID}
			ack, err := s.Resume(ctx, target)
			require(err)
			waitThreadExecutionDone(t, s, id)
			final, err := s.Summary(ctx, id)
			require(err)
			if final.TurnID != ack.TurnID || final.LastOutcome == nil || *final.LastOutcome != TurnOutcomeCompleted || len(gateway.Requests()) != len(steps) {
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
