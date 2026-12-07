package runtime

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/floegence/floret/v7/florettest"
	"github.com/floegence/floret/v7/internal/sessiontree"
	internalstorage "github.com/floegence/floret/v7/internal/storage"
	"github.com/floegence/floret/v7/provider"
	"github.com/floegence/floret/v7/storage"
	"github.com/floegence/floret/v7/storage/spi"
)

type unavailableFinishKernel struct {
	*internalstorage.BackendKernel
	reject         atomic.Bool
	lostAck        error
	commits        atomic.Int32
	intentFault    string
	failIntentRead atomic.Bool
}

func (kernel *unavailableFinishKernel) Append(ctx context.Context, entry sessiontree.Entry, options sessiontree.AppendOptions) (sessiontree.Entry, error) {
	if kernel.intentFault == "" || !strings.HasPrefix(entry.ID, "finish-intent:") {
		return kernel.BackendKernel.Append(ctx, entry, options)
	}
	if kernel.intentFault != "intent_absent" {
		if _, err := kernel.BackendKernel.Append(ctx, entry, options); err != nil {
			return sessiontree.Entry{}, err
		}
	}
	kernel.failIntentRead.Store(true)
	return sessiontree.Entry{}, errors.Join(context.DeadlineExceeded, nil)
}

func (kernel *unavailableFinishKernel) Entry(ctx context.Context, threadID, entryID string) (sessiontree.Entry, error) {
	if strings.HasPrefix(entryID, "finish-intent:") && kernel.failIntentRead.Swap(false) {
		return sessiontree.Entry{}, context.DeadlineExceeded
	}
	return kernel.BackendKernel.Entry(ctx, threadID, entryID)
}

func (kernel *unavailableFinishKernel) FinishTurn(ctx context.Context, request sessiontree.FinishTurnRequest) (sessiontree.FinishTurnResult, error) {
	if request.Status == sessiontree.TurnCompleted && kernel.reject.Load() {
		return kernel.BackendRepo.FinishTurnWithRecords(ctx, request, func(spi.WriteTx) error { return context.DeadlineExceeded })
	}
	result, err := kernel.BackendKernel.FinishTurn(ctx, request)
	if request.Status == sessiontree.TurnCompleted && err == nil && !result.Replayed {
		kernel.commits.Add(1)
		if kernel.lostAck != nil {
			return sessiontree.FinishTurnResult{}, kernel.lostAck
		}
	}
	return result, err
}

func TestFinishConfirmationAfterRestartDoesNotRedispatch(t *testing.T) {
	for name, source := range map[string]func(string) storage.Source{"SQLite": storage.SQLite, "ThreadSQLite": storage.ThreadSQLite} {
		for _, scenario := range []string{"restart", "confirm", "cancel", "lost_ack", "lost_ack_mixed", "confirm_lost_ack", "intent_absent", "intent_committed", "fallback"} {
			t.Run(name+"/"+scenario, func(t *testing.T) { exerciseFinishConfirmation(t, source, scenario) })
		}
	}
}

func exerciseFinishConfirmation(t *testing.T, source func(string) storage.Source, scenario string) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "turn.db")
	gateway := florettest.NewScriptedGateway(provider.Identity{Provider: "test", Model: "scripted", StateCompatibilityKey: "test:finish"}, provider.Capabilities{Reasoning: provider.ReasoningUnsupported}, florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "confirmed response"}, {Type: provider.EventDone, Reason: "stop"}}})
	open := func() (*Host, ThreadService) {
		t.Helper()
		host, err := Open(ctx, Options{Storage: source(path)})
		if err != nil {
			t.Fatal(err)
		}
		service, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return testAgent(gateway) }))
		if err != nil {
			t.Fatal(err)
		}
		return host, service
	}
	host, service := open()
	t.Cleanup(func() { _ = host.Shutdown(context.Background()) })
	created, err := service.Create(ctx, CreateThreadInput{RequestKey: "create"})
	if err != nil {
		t.Fatal(err)
	}
	kernel := &unavailableFinishKernel{BackendKernel: host.store.repo.(*internalstorage.BackendKernel)}
	expectPending := !strings.HasPrefix(scenario, "lost_ack")
	kernel.reject.Store(expectPending && !strings.HasPrefix(scenario, "intent_"))
	switch scenario {
	case "lost_ack":
		kernel.lostAck = errors.Join(context.DeadlineExceeded, nil)
	case "lost_ack_mixed", "confirm_lost_ack":
		kernel.lostAck = errors.Join(context.DeadlineExceeded, errors.New("detach fixture"))
	case "intent_absent", "intent_committed":
		kernel.intentFault = scenario
	}
	host.store.repo = kernel
	if _, err := service.Send(ctx, SendInput{ThreadID: created.ThreadID, RequestKey: "send", Input: UserInput{Text: "work"}}); err != nil {
		t.Fatal(err)
	}
	var pending ThreadView
	if expectPending {
		pending = waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool {
			return view.RunProgress != nil && view.RunProgress.Phase == ThreadRunPhaseAwaitingConfirmation
		})
		if pending.Failure != nil || pending.LastOutcome != nil || len(gateway.Requests()) != 1 {
			t.Fatalf("premature settlement: %+v", pending)
		}
	}
	switch scenario {
	case "fallback":
		kernel.reject.Store(false)
		runtimeService := service.(*threadRuntimeService)
		incidentErr := errors.Join(sessiontree.ErrTerminalPersistence, errors.Join(context.DeadlineExceeded))
		runtimeService.finishUnloadedTerminal(ctx, runtimeService.runtime(pending.ThreadID), pending.ThreadID, pending.TurnID, pending.RunID, TurnResult{}, incidentErr)
	case "restart":
		if err := host.Shutdown(ctx); err != nil {
			t.Fatal(err)
		}
		host, service = open()
	case "confirm", "confirm_lost_ack", "intent_committed", "intent_absent":
		kernel.reject.Store(false)
		if err := service.(ThreadFinishConfirmer).ConfirmTurnFinish(ctx, pending.ThreadID, pending.TurnID, pending.RunID); err != nil {
			t.Fatal(err)
		}
	case "cancel":
		if _, err := service.Cancel(ctx, CancelInput{ThreadID: pending.ThreadID, RequestKey: "cancel"}); err != nil {
			t.Fatal(err)
		}
		kernel.reject.Store(false)
		if err := service.(ThreadFinishConfirmer).ConfirmTurnFinish(ctx, pending.ThreadID, pending.TurnID, pending.RunID); err == nil {
			t.Fatal("confirmation replaced a cancellation")
		}
		cancelled, err := service.View(ctx, pending.ThreadID)
		if err != nil || cancelled.LastOutcome == nil || *cancelled.LastOutcome != TurnOutcomeCancelled || len(gateway.Requests()) != 1 {
			t.Fatalf("cancellation changed: %+v err=%v", cancelled, err)
		}
		return
	}
	final := waitThreadView(t, service, created.ThreadID, func(view ThreadView) bool { return view.Activity == ThreadActivityIdle && view.LastOutcome != nil })
	if scenario == "intent_absent" {
		if final.Failure == nil || final.Failure.Code != ThreadTurnFailureStorage || *final.LastOutcome != TurnOutcomeFailed || kernel.commits.Load() != 0 || len(gateway.Requests()) != 1 {
			t.Fatalf("absent intent settlement: %+v", final)
		}
		return
	}
	if pending.RunID != "" && (final.TurnID != pending.TurnID || final.RunID != pending.RunID) || *final.LastOutcome != TurnOutcomeCompleted || final.Failure != nil || len(gateway.Requests()) != 1 {
		t.Fatalf("wrong recovered completion: %+v; provider calls=%d", final, len(gateway.Requests()))
	}
	if scenario != "restart" && kernel.commits.Load() != 1 {
		t.Fatalf("committed completion %d times", kernel.commits.Load())
	}
	entries, err := host.store.repo.Entries(ctx, final.ThreadID.String())
	if err != nil {
		t.Fatal(err)
	}
	var terminals, answers int
	for _, entry := range entries {
		if entry.RunID != final.RunID.String() {
			continue
		}
		if entry.TurnStatus == sessiontree.TurnFailed || entry.TurnStatus == sessiontree.TurnAborted {
			t.Fatalf("competing terminal: %s", entry.ID)
		}
		if entry.TurnStatus == sessiontree.TurnCompleted {
			terminals++
		}
		if entry.Type == sessiontree.EntryAssistantMessage && entry.Message.Content == "confirmed response" {
			answers++
		}
	}
	if terminals != 1 || answers != 1 || len(final.Turns) != 1 || !final.Turns[0].FinalBoundaryComplete || len(final.Turns[0].FinalItemIDs) != 1 {
		t.Fatalf("terminals=%d answers=%d visible turns=%+v", terminals, answers, final.Turns)
	}
	confirmer := service.(ThreadFinishConfirmer)
	if err := confirmer.ConfirmTurnFinish(ctx, final.ThreadID, final.TurnID, final.RunID); err != nil {
		t.Fatalf("repeated confirmation: %v", err)
	}
	if err := confirmer.ConfirmTurnFinish(ctx, final.ThreadID, final.TurnID, "unrelated"); !errors.Is(err, ErrStaleAuthority) {
		t.Fatalf("unrelated execution: %v", err)
	}
}
