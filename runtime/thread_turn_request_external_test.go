package runtime_test

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/floegence/floret/v7/florettest"
	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/provider"
	"github.com/floegence/floret/v7/runtime"
	"github.com/floegence/floret/v7/storage"
	"github.com/floegence/floret/v7/threadquery"
)

func TestTurnRequestRequiresExactAuthorizedExecution(t *testing.T) {
	gateway := florettest.NewScriptedGateway(
		provider.Identity{Provider: "test", Model: "failure", StateCompatibilityKey: "failure:v1"},
		provider.Capabilities{Reasoning: provider.ReasoningUnsupported},
		florettest.Step{ReturnError: errors.New("failure")},
	)
	_, service := inputPolicyService(t, storage.ThreadSQLite(t.TempDir()+"/requests.sqlite"), gateway)
	created, err := service.Create(t.Context(), runtime.CreateThreadInput{RequestKey: "create"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.Send(t.Context(), runtime.SendInput{ThreadID: created.ThreadID, RequestKey: "fail", Input: runtime.UserInput{Text: "Fail"}}); err != nil {
		t.Fatal(err)
	}
	failed := inputPolicyWait(t, service, created.ThreadID, func(v runtime.ThreadView) bool {
		return v.Activity == runtime.ThreadActivityIdle && v.LastOutcome != nil
	})
	scope := threadquery.Scope{Authority: "reader", ThreadIDs: []identity.ThreadID{created.ThreadID}}
	requests := service.(runtime.ThreadTurnRequestReader)
	target := runtime.ThreadExecutionTarget{ThreadID: failed.ThreadID, TurnID: failed.TurnID, RunID: failed.RunID}
	result, err := service.(runtime.ThreadTurnResultReader).ReadTurnResult(t.Context(), scope, target)
	if err != nil || result.Outcome == nil || *result.Outcome != runtime.TurnOutcomeFailed || result.FinalBoundaryComplete || result.FinalPreview != "" {
		t.Fatalf("failed turn: %+v %v", result, err)
	}
	if key, err := requests.ReadTurnRequest(t.Context(), scope, target); err != nil || key != "fail" {
		t.Fatalf("original command: %q, %v", key, err)
	}
	if _, err := requests.ReadTurnRequest(t.Context(), threadquery.Scope{Authority: "reader", ThreadIDs: []identity.ThreadID{"other"}}, target); !errors.Is(err, threadquery.ErrRecordUnavailable) {
		t.Fatalf("unauthorized command: %v", err)
	}
	target.RunID = "wrong-run"
	if _, err := requests.ReadTurnRequest(t.Context(), scope, target); !errors.Is(err, threadquery.ErrRecordUnavailable) {
		t.Fatalf("stale run: %v", err)
	}
}

func TestReadTurnResultAfterFollowupAndRestart(t *testing.T) {
	path := t.TempDir() + "/results.sqlite"
	reply := func(text string) florettest.Step {
		return florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: text}, {Type: provider.EventDone, Reason: "stop"}}}
	}
	gateway := florettest.NewScriptedGateway(provider.Identity{Provider: "test", Model: "result", StateCompatibilityKey: "result:v1"}, provider.Capabilities{Reasoning: provider.ReasoningUnsupported}, reply(strings.Repeat("界", 1025)), reply("unrelated"))
	host, service := inputPolicyService(t, storage.ThreadSQLite(path), gateway)
	id := inputPolicySend(t, service)
	settled := func(v runtime.ThreadView) bool {
		return v.Activity == runtime.ThreadActivityIdle && v.LastOutcome != nil
	}
	original := inputPolicyWait(t, service, id, settled)
	target := runtime.ThreadExecutionTarget{ThreadID: id, TurnID: original.TurnID, RunID: original.RunID}
	scope := threadquery.Scope{Authority: "reader", ThreadIDs: []identity.ThreadID{id}}
	if _, err := service.Send(t.Context(), runtime.SendInput{ThreadID: id, RequestKey: "another", Input: runtime.UserInput{Text: "Continue"}}); err != nil {
		t.Fatal(err)
	}
	inputPolicyWait(t, service, id, func(v runtime.ThreadView) bool { return settled(v) && v.TurnID != original.TurnID })
	if err := host.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	_, service = inputPolicyService(t, storage.ThreadSQLite(path), gateway)
	reader := service.(runtime.ThreadTurnResultReader)
	result, err := reader.ReadTurnResult(t.Context(), scope, target)
	if err != nil || result.ThreadID != id || result.TurnID != target.TurnID || result.RunID != target.RunID || result.Outcome == nil || *result.Outcome != runtime.TurnOutcomeCompleted || !result.FinalBoundaryComplete || !slices.Equal(result.FinalItemIDs, original.Turns[0].FinalItemIDs) || result.FinalPreview != strings.Repeat("界", 1024) {
		t.Fatalf("original response: %+v %v", result, err)
	}
	if _, err := reader.ReadTurnResult(t.Context(), threadquery.Scope{Authority: "reader", ThreadIDs: []identity.ThreadID{"other"}}, target); !errors.Is(err, threadquery.ErrRecordUnavailable) {
		t.Fatalf("unauthorized: %v", err)
	}
	target.RunID = "unrelated"
	if _, err := reader.ReadTurnResult(t.Context(), scope, target); !errors.Is(err, threadquery.ErrRecordUnavailable) {
		t.Fatalf("stale opening: %v", err)
	}
}
