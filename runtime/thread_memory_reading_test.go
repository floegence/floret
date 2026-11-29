package runtime

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/storage"
	"github.com/floegence/floret/v7/threadquery"
)

func TestThreadMemoryReadsIndependentPublishedPages(t *testing.T) {
	ctx := t.Context()
	open := func() ThreadService {
		host, err := Open(ctx, Options{Storage: storage.ThreadMemory(), DeferExecution: true})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := host.Shutdown(context.Background()); err != nil {
				t.Error(err)
			}
		})
		service, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return nil, errors.ErrUnsupported }))
		if err != nil {
			t.Fatal(err)
		}
		return service
	}
	service := open()
	thread, err := service.Create(ctx, CreateThreadInput{RequestKey: "root"})
	if err != nil {
		t.Fatal(err)
	}
	for index := range 18 {
		if _, err := service.Create(ctx, CreateThreadInput{RequestKey: RequestKey(fmt.Sprint(index))}); err != nil {
			t.Fatal(err)
		}
	}
	fork, err := service.Fork(ctx, ForkThreadInput{SourceThreadID: thread.ThreadID, RequestKey: "branch"})
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []identity.ThreadID{thread.ThreadID, fork.ThreadID} {
		scope := threadquery.Scope{Authority: "window", ThreadIDs: []identity.ThreadID{id}}
		opening, subscription, err := service.(ThreadReadingObserver).ObserveReading(ctx, scope, id, 4)
		if err != nil {
			t.Fatal(err)
		}
		subscription.Close()
		if opening.Committed.Page.ThreadID != id {
			t.Fatal("wrong thread", opening.Committed.Page.ThreadID)
		}
	}
	scope := threadquery.Scope{Authority: "window", ThreadIDs: []identity.ThreadID{thread.ThreadID}}
	if _, err := open().(ThreadReadingOpener).OpenThread(ctx, scope, thread.ThreadID, 4); err == nil {
		t.Fatal("other host read temporary history")
	}
}
