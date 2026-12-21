package runtime_test

import (
	"errors"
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
