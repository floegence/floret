package runtime

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/sessiontree"
	internalstorage "github.com/floegence/floret/v7/internal/storage"
	"github.com/floegence/floret/v7/storage"
)

type waitReadCounter struct {
	*internalstorage.BackendKernel
	lists atomic.Int64
	pages atomic.Int64
}

func TestScopedSummaryDistinguishesMembershipWithoutListing(t *testing.T) {
	host, threads, _ := parentEventHost(t, true, storage.ThreadMemory())
	parent, err := threads.Create(t.Context(), CreateThreadInput{RequestKey: "parent"})
	if err != nil {
		t.Fatal(err)
	}
	child, err := threads.Create(t.Context(), CreateThreadInput{ParentThreadID: parent.ThreadID, TaskName: "child", HostProfileRef: "default", RequestKey: "child"})
	if err != nil {
		t.Fatal(err)
	}
	counter := &waitReadCounter{BackendKernel: host.store.repo.(*internalstorage.BackendKernel)}
	host.store.repo = counter
	reader := threads.(ThreadScopedSummaryReader)
	for _, query := range []struct {
		parent  *identity.ThreadID
		target  identity.ThreadID
		visible bool
	}{
		{nil, parent.ThreadID, true}, {nil, child.ThreadID, false},
		{&parent.ThreadID, child.ThreadID, true}, {&child.ThreadID, parent.ThreadID, false},
		{&parent.ThreadID, "missing", false},
	} {
		summary, err := reader.ScopedSummary(t.Context(), ThreadScope{ParentID: query.parent}, query.target)
		if query.visible {
			if err != nil || summary.ID != query.target {
				t.Fatalf("visible %s: %+v, %v", query.target, summary, err)
			}
		} else if !errors.Is(err, ErrThreadNotFound) || summary.ID != "" {
			t.Fatalf("invisible %s: %+v, %v", query.target, summary, err)
		}
	}
	if count := counter.lists.Load(); count != 0 {
		t.Fatalf("scoped reads performed %d enumerations", count)
	}
}

func (counter *waitReadCounter) ListThreads(ctx context.Context, options sessiontree.ListThreadsOptions) ([]sessiontree.ThreadMeta, error) {
	counter.lists.Add(1)
	return counter.BackendKernel.ListThreads(ctx, options)
}

func (counter *waitReadCounter) ParentEvents(ctx context.Context, query sessiontree.ParentEventQuery) (sessiontree.ParentEventPage, error) {
	counter.pages.Add(1)
	return counter.BackendKernel.ParentEvents(ctx, query)
}

func TestExplicitChildWaitNeverListsSiblings(t *testing.T) {
	host, threads, _ := parentEventHost(t, true, storage.ThreadMemory())
	parent, err := threads.Create(t.Context(), CreateThreadInput{RequestKey: "parent"})
	if err != nil {
		t.Fatal(err)
	}
	child, err := threads.Create(t.Context(), CreateThreadInput{ParentThreadID: parent.ThreadID, TaskName: "only", HostProfileRef: "default", RequestKey: "child"})
	if err != nil {
		t.Fatal(err)
	}
	counter := &waitReadCounter{BackendKernel: host.store.repo.(*internalstorage.BackendKernel)}
	host.store.repo = counter
	result, err := threads.(ThreadWaiter).WaitThreads(t.Context(), WaitThreadsInput{Scope: ThreadScope{ParentID: &parent.ThreadID}, ThreadIDs: []identity.ThreadID{child.ThreadID, parent.ThreadID}, Timeout: time.Second})
	if err != nil || len(result.Threads) != 1 || result.Threads[0].ID != child.ThreadID || len(result.MissingThreadIDs) != 1 || result.MissingThreadIDs[0] != parent.ThreadID {
		t.Fatalf("scoped wait = %+v, %v", result, err)
	}
	if count := counter.lists.Load(); count != 0 {
		t.Fatalf("waiting for explicit targets enumerated the sibling inventory %d times", count)
	}
}

func BenchmarkScopedSummaryThousandDiskChildren(b *testing.B) {
	source := storage.ThreadSQLite(filepath.Join(b.TempDir(), "threads.sqlite"))
	open := func() (*Host, ThreadService) {
		b.Helper()
		host, err := Open(b.Context(), Options{Storage: source})
		if err != nil {
			b.Fatal(err)
		}
		threads, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) {
			return nil, errors.New("unexpected agent execution")
		}))
		if err != nil {
			b.Fatal(err)
		}
		return host, threads
	}
	host, threads := open()
	parent, err := threads.Create(b.Context(), CreateThreadInput{RequestKey: "parent"})
	if err != nil {
		b.Fatal(err)
	}
	var ids []identity.ThreadID
	for index := range 1000 {
		key := fmt.Sprintf("child-%04d", index)
		child, err := threads.Create(b.Context(), CreateThreadInput{ParentThreadID: parent.ThreadID, TaskName: key, HostProfileRef: "default", RequestKey: RequestKey(key)})
		if err != nil {
			b.Fatal(err)
		}
		ids = append(ids, child.ThreadID)
	}
	if err := host.Shutdown(b.Context()); err != nil {
		b.Fatal(err)
	}
	host, threads = open()
	b.Cleanup(func() {
		if err := host.Shutdown(context.Background()); err != nil {
			b.Error(err)
		}
	})
	reader := threads.(ThreadScopedSummaryReader)
	scope := ThreadScope{ParentID: &parent.ThreadID}
	index := 0
	for b.Loop() {
		target := ids[index%len(ids)]
		summary, err := reader.ScopedSummary(b.Context(), scope, target)
		if err != nil || summary.ID != target || summary.ParentThreadID != parent.ThreadID {
			b.Fatalf("summary = %s, %v", summary.ID, err)
		}
		index++
	}
}

func TestConcurrentChildWaitsIgnoreTextAndUnrelatedLifecycles(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		host, threads, _ := parentEventHost(t, true, storage.Memory())
		service := threads.(*threadRuntimeService)
		var parents []identity.ThreadID
		var groups [][]*threadRuntimeState
		for group, size := range []int{5, 3} {
			parent, err := service.Create(t.Context(), CreateThreadInput{RequestKey: RequestKey(fmt.Sprintf("parent-%d", group))})
			if err != nil {
				t.Fatal(err)
			}
			parents = append(parents, parent.ThreadID)
			var children []*threadRuntimeState
			for index := range size {
				name := fmt.Sprintf("child-%d-%d", group, index)
				child, err := service.Create(t.Context(), CreateThreadInput{ParentThreadID: parent.ThreadID, RequestKey: RequestKey(name), TaskName: name, HostProfileRef: "default"})
				if err != nil {
					t.Fatal(err)
				}
				actor := service.runtime(child.ThreadID)
				actor.state.view.Activity = ThreadActivityActive
				children = append(children, actor)
			}
			groups = append(groups, children)
		}
		synctest.Wait()
		counter := &waitReadCounter{BackendKernel: host.store.repo.(*internalstorage.BackendKernel)}
		host.store.repo = counter
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		results := make(chan error, len(parents))
		for _, parent := range parents {
			go func() {
				_, err := service.WaitThreads(ctx, WaitThreadsInput{Scope: ThreadScope{ParentID: &parent}, PendingParentEvents: true, Timeout: time.Hour})
				results <- err
			}()
		}
		synctest.Wait()
		checkReads := func(wantLists, wantPages int64) {
			t.Helper()
			if lists, pages := counter.lists.Load(), counter.pages.Load(); lists != wantLists || pages != wantPages {
				t.Fatalf("inventory/receipt reads = %d/%d, want %d/%d", lists, pages, wantLists, wantPages)
			}
		}
		checkReads(2, 2)
		for batch := range 40 {
			for _, children := range groups {
				for _, actor := range children {
					if err := actor.apply(ctx, func() error {
						actor.markAppend("text", batch, "x")
						actor.state.view.ViewVersion++
						return nil
					}); err != nil {
						t.Fatal(err)
					}
				}
			}
			time.Sleep(2 * threadGrowthInterval)
			synctest.Wait()
		}
		checkReads(2, 2)
		child := groups[0][0]
		if err := child.apply(ctx, func() error {
			child.state.view.Activity = ThreadActivityIdle
			child.state.view.ViewVersion++
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		checkReads(2, 3)
		cancel()
		for range parents {
			if err := <-results; !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
		}
	})
}
