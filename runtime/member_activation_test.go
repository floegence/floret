package runtime

import (
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/sessiontree"
	"github.com/floegence/floret/v7/storage"
	"github.com/floegence/floret/v7/threadquery"
)

func reopenDeferredMemberWithAcceptedTurn(t *testing.T) *Host {
	t.Helper()
	ctx := t.Context()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	options := Options{Storage: storage.ThreadSQLite(filepath.Join(root, "store.sqlite")), DeferExecution: true}
	host, err := Open(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := host.store.repo.CreateThread(ctx, sessiontree.ThreadMeta{ID: "thread"}); err != nil {
		t.Fatal(err)
	}
	_, err = host.store.repo.(sessiontree.RuntimeTurnRepo).AcceptTurn(ctx, sessiontree.AcceptTurnRequest{ThreadID: "thread", TurnID: "turn", RunID: "run", LogicalRequestID: "admitted", RequestFingerprint: "admitted", InputRequestFingerprint: "input", Input: session.Message{Role: session.User, Content: "continue work"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := host.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	host, err = Open(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := host.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return host
}

func TestMemberActivationRecoversWithoutAReader(t *testing.T) {
	ctx := t.Context()
	host := reopenDeferredMemberWithAcceptedTurn(t)
	called := make(chan struct{}, 2)
	gateway := newBlockingThreadGateway()
	_, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { called <- struct{}{}; return testAgent(gateway) }))
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-called:
		t.Fatal("execution on deferred host")
	case <-time.After(50 * time.Millisecond):
	}
	if err := host.Activate(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-called:
	case <-time.After(3 * time.Second):
		t.Fatal("active thread still requires a reader after activation")
	}
}

func TestMemberSuspendDuringRecoveryPreservesAdmissionForActivation(t *testing.T) {
	host := reopenDeferredMemberWithAcceptedTurn(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	called := make(chan int32, 4)
	var count atomic.Int32
	gateway := newBlockingThreadGateway()
	service, err := host.ThreadService(AgentFactoryFunc(func(ctx context.Context, _ AgentRequest) (*Agent, error) {
		attempt := count.Add(1)
		called <- attempt
		if attempt == 1 {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return testAgent(gateway)
	}))
	if err != nil {
		t.Fatal(err)
	}
	scope := threadquery.Scope{Authority: "member", ThreadIDs: []identity.ThreadID{"thread"}}
	for range 2 {
		sub, err := service.(ThreadWindowSource).SubscribeWindowUpdates(ctx, scope)
		if err != nil {
			t.Fatal(err)
		}
		defer sub.Close()
		if err := sub.SetWindow(ctx, scope, ThreadWindowInput{ThreadID: "thread", ReadingTail: true, ActivityFields: true}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := service.View(ctx, "thread"); err != nil {
		t.Fatal(err)
	}
	for attempt := int32(1); attempt <= 2; attempt++ {
		if err := host.Activate(ctx); err != nil {
			t.Fatal(err)
		}
		select {
		case got := <-called:
			if got != attempt {
				t.Fatal("unexpected recovery", got)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		if attempt == 1 {
			if err := host.SuspendExecution(ctx); err != nil {
				t.Fatal(err)
			}
			admitted, found, err := host.store.repo.(sessiontree.RuntimeTurnRepo).ReadAcceptedTurn(ctx, "thread", "turn", "run")
			if err != nil || !found || admitted.Terminal != nil {
				t.Fatalf("suspension settled the accepted turn: found=%v terminal=%v err=%v", found, admitted.Terminal != nil, err)
			}
		}
	}
	if err := host.Activate(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-gateway.started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if count.Load() != 2 || gateway.requests.Load() != 1 {
		t.Fatalf("factory=%d provider=%d", count.Load(), gateway.requests.Load())
	}
}

func TestMemberWindowWithInvalidActorReturnsPreparationError(t *testing.T) {
	host := reopenDeferredMemberWithAcceptedTurn(t)
	public, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return nil, errors.New("unexpected execution") }))
	if err != nil {
		t.Fatal(err)
	}
	service := public.(*threadRuntimeService)
	actor := service.runtime("thread")
	invalid := errors.New("invalid published controls")
	if err := actor.apply(t.Context(), func() error { actor.state.contextErr = invalid; return nil }); err != nil {
		t.Fatal(err)
	}
	if err := service.prepareThreadRead(t.Context(), "thread", actor, true); !errors.Is(err, invalid) {
		t.Fatal("reader replaced invalid controls with a historical replay", err)
	}
}
