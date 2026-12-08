package runtime

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/floegence/floret/v7/config"
	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/sessiontree"
	internalstorage "github.com/floegence/floret/v7/internal/storage"
	"github.com/floegence/floret/v7/storage"
)

type blockedAdmissionHistory struct {
	*internalstorage.BackendKernel
	entered, release chan struct{}
	once             sync.Once
}

func (repo *blockedAdmissionHistory) ScanPathProjection(ctx context.Context, thread, leaf string, selectSources func([]sessiontree.PathMetadata) error, fields func(sessiontree.PathMetadata) []string, consume func(sessiontree.PathProjectionPage) error) error {
	repo.once.Do(func() { close(repo.entered) })
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-repo.release:
	}
	return repo.BackendKernel.ScanPathProjection(ctx, thread, leaf, selectSources, fields, consume)
}
func TestColdSendAckPrecedesCompleteHistoryAndKeepsWindowReadable(t *testing.T) {
	for _, browsing := range []bool{false, true} {
		t.Run(fmt.Sprint("browsing=", browsing), func(t *testing.T) {
			gateway := newBlockingThreadGateway()
			host, public := testThreadService(t, gateway)
			service := public.(*threadRuntimeService)
			id := identity.ThreadID("cold-admission")
			if _, err := host.store.repo.CreateThread(t.Context(), sessiontree.ThreadMeta{ID: id.String()}); err != nil {
				t.Fatal(err)
			}
			for i := range 300 {
				if _, err := host.store.repo.Append(t.Context(), sessiontree.Entry{ThreadID: id.String(), TurnID: "old-turn", RunID: "old-run", Type: sessiontree.EntryUserMessage, Message: session.Message{Role: session.User, Content: fmt.Sprint("retained-", i)}}, sessiontree.AppendOptions{ID: fmt.Sprint("history-", i)}); err != nil {
					t.Fatal(err)
				}
			}
			repo := &blockedAdmissionHistory{BackendKernel: host.store.repo.(*internalstorage.BackendKernel), entered: make(chan struct{}), release: make(chan struct{})}
			host.store.repo = repo
			var release sync.Once
			defer release.Do(func() { close(repo.release) })
			var sub *ThreadUpdateSubscription
			if browsing {
				sub, _ = coldWindowBaseline(t, public, id)
			}
			input := SendInput{ThreadID: id, RequestKey: "immediate", Input: UserInput{Text: "visible before execution history"}}
			deadline, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			ack, err := public.(ThreadCommandService).SendAck(deadline, input)
			if err != nil || ack.TurnID == "" || ack.RunID == "" {
				t.Fatalf("admission waited for historical preparation: %+v %v", ack, err)
			}
			select {
			case <-repo.entered:
			case <-deadline.Done():
				t.Fatal("execution preparation did not start")
			}
			select {
			case <-gateway.started:
				t.Fatal("provider ran before complete preparation")
			default:
			}
			if sub != nil {
				for {
					update, err := sub.Next(deadline)
					if err != nil {
						t.Fatal(err)
					}
					if update.Window != nil {
						t.Fatal("admission replaced accepted history")
					}
					if update.Facts.Activity == ThreadActivityActive {
						found := false
						for _, change := range update.Items {
							if change.ItemID == "user:immediate" && change.Item != nil && change.Item.Text == input.Input.Text {
								found = true
							}
						}
						if !found {
							t.Fatal("admitted user missing from live update")
						}
						break
					}
				}
			}
			replay, err := public.(ThreadCommandService).SendAck(deadline, input)
			if err != nil || replay.TurnID != ack.TurnID || replay.RunID != ack.RunID {
				t.Fatalf("replay=%+v %v", replay, err)
			}
			queued, err := public.(ThreadCommandService).SendAck(deadline, SendInput{ThreadID: id, RequestKey: "queued", Input: UserInput{Text: "later"}})
			if err != nil || queued.TurnID != "" {
				t.Fatalf("queued=%+v %v", queued, err)
			}
			release.Do(func() { close(repo.release) })
			view, err := service.View(t.Context(), id)
			if err != nil || countThreadItems(view.Items, ThreadItemUser) != 301 || len(view.Queue) != 1 {
				t.Fatalf("promotion lost history or queue: items=%d queue=%d %v", len(view.Items), len(view.Queue), err)
			}

		})
	}
}

type blockedCompleteHistory struct{ *blockedAdmissionHistory }

func (repo blockedCompleteHistory) Path(ctx context.Context, thread, leaf string) ([]sessiontree.Entry, error) {
	repo.once.Do(func() { close(repo.entered) })
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-repo.release:
	}
	return repo.BackendKernel.Path(ctx, thread, leaf)
}

func TestMemberFirstDispatchDoesNotJoinCompleteView(t *testing.T) {
	for _, steering := range []bool{false, true} {
		t.Run(fmt.Sprintf("steering=%t", steering), func(t *testing.T) {
			testMemberFirstDispatch(t, steering)
		})
	}
}

func testMemberFirstDispatch(t *testing.T, steering bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	gate := newBlockingThreadGateway()
	agent, err := NewAgent(config.AgentConfig{Profile: config.AgentProfile{ID: "test", Name: "Test"}, SystemPrompt: "Test.", Context: config.ContextPolicy{ContextWindowTokens: config.DefaultContextWindowTokens}}, gate)
	if err != nil {
		t.Fatal(err)
	}
	host, err := Open(ctx, Options{Storage: storage.ThreadSQLite(filepath.Join(t.TempDir(), "member.sqlite"))})
	if err != nil {
		t.Fatal(err)
	}
	defer host.Shutdown(context.Background())
	public, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
	if err != nil {
		t.Fatal(err)
	}
	const id = "member-first-dispatch"
	if _, err := host.store.repo.CreateThread(ctx, sessiontree.ThreadMeta{ID: id}); err != nil {
		t.Fatal(err)
	}
	if _, err := host.store.repo.Append(ctx, sessiontree.Entry{ThreadID: id, TurnID: "prior", RunID: "prior-run", Type: sessiontree.EntryUserMessage, Message: session.Message{Role: session.User, Content: "retained history"}}, sessiontree.AppendOptions{ID: "prior-message"}); err != nil {
		t.Fatal(err)
	}
	repo := &blockedAdmissionHistory{BackendKernel: host.store.repo.(*internalstorage.BackendKernel), entered: make(chan struct{}), release: make(chan struct{})}
	host.store.repo = blockedCompleteHistory{repo}
	defer close(repo.release)
	submit := func() (ThreadCommandAck, error) {
		input := UserInput{Text: "first dispatch"}
		if steering {
			return public.(ThreadSteeringCommandService).SteerAck(ctx, SteerInput{ThreadID: id, RequestKey: "first", Input: input})
		}
		return public.(ThreadCommandService).SendAck(ctx, SendInput{ThreadID: id, RequestKey: "first", Input: input})
	}
	ack, err := submit()
	if err != nil || ack.RunID == "" || ack.TurnID == "" {
		t.Fatalf("admission: %+v %v", ack, err)
	}
	select {
	case <-gate.started:
	case <-repo.entered:
		t.Fatal("first dispatch waited on a complete presentation read")
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if replay, err := submit(); err != nil || replay.TurnID != ack.TurnID || replay.RunID != ack.RunID {
		t.Fatalf("replay: %+v %v", replay, err)
	}
}

func TestMemberColdSendSettlesAfterStreamWithHistoricalItems(t *testing.T) {
	ctx := t.Context()
	gateway := newBlockingThreadGateway()
	agent, err := NewAgent(config.AgentConfig{Profile: config.AgentProfile{ID: "test", Name: "Test"}, SystemPrompt: "Test.", Context: config.ContextPolicy{ContextWindowTokens: config.DefaultContextWindowTokens}}, gateway)
	if err != nil {
		t.Fatal(err)
	}
	host, err := Open(ctx, Options{Storage: storage.ThreadSQLite(filepath.Join(t.TempDir(), "member.sqlite"))})
	if err != nil {
		t.Fatal(err)
	}
	defer host.Shutdown(context.Background())
	public, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
	if err != nil {
		t.Fatal(err)
	}
	const id = "cold-send-settlement"
	if _, err := host.store.repo.CreateThread(ctx, sessiontree.ThreadMeta{ID: id}); err != nil {
		t.Fatal(err)
	}
	for index := range 8 {
		if _, err := host.store.repo.Append(ctx, sessiontree.Entry{ThreadID: id, TurnID: "prior", RunID: "prior-run", Type: sessiontree.EntryUserMessage, Message: session.Message{Role: session.User, Content: fmt.Sprint(index)}}, sessiontree.AppendOptions{ID: fmt.Sprint("prior-", index)}); err != nil {
			t.Fatal(err)
		}
	}
	ack, err := public.(ThreadCommandService).SendAck(ctx, SendInput{ThreadID: id, RequestKey: "new", Input: UserInput{Text: "continue"}})
	if err != nil {
		t.Fatal(err)
	}
	close(gateway.release)
	waitThreadExecutionDone(t, public.(*threadRuntimeService), id)
	view, err := public.View(ctx, id)
	if err != nil || view.LastOutcome == nil || *view.LastOutcome != TurnOutcomeCompleted || view.RunID != ack.RunID || len(view.Items) != 10 || view.Items[9].Text != "done" {
		t.Fatalf("cold send settlement: items=%d outcome=%v failure=%+v err=%v", len(view.Items), view.LastOutcome, view.Failure, err)
	}
	repo := &blockedAdmissionHistory{BackendKernel: host.store.repo.(*internalstorage.BackendKernel), entered: make(chan struct{}), release: make(chan struct{})}
	host.store.repo = blockedCompleteHistory{repo}
	defer close(repo.release)
	deadline, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	input := SendInput{ThreadID: id, RequestKey: "warm", Input: UserInput{Text: "next", ModelContextSnapshot: &ModelContextSnapshot{Sections: []ModelContextSection{{Key: "scope", Title: "Scope", Text: "current"}}}}}
	if _, err := public.(ThreadCommandService).SendAck(deadline, input); err != nil {
		t.Fatal(err)
	}
	select {
	case <-repo.entered:
		t.Fatal("resident admission reread complete history")
	case <-gateway.secondStarted:
	case <-deadline.Done():
		t.Fatal(deadline.Err())
	}
	waitThreadExecutionDone(t, public.(*threadRuntimeService), id)
	view, err = public.View(deadline, id)
	if err != nil || view.Context == nil || view.Context.ModelContext == nil || len(view.Context.ModelContext.ChangedKeys) != 1 || view.Context.ModelContext.ChangedKeys[0] != "scope" {
		t.Fatalf("resident context missing: %+v %v", view.Context, err)
	}
}

func TestColdSendAckCancellationDoesNotWaitForHistory(t *testing.T) {
	gateway := newBlockingThreadGateway()
	host, public := testThreadService(t, gateway)
	id := identity.ThreadID("cancel-preparation")
	if _, err := host.store.repo.CreateThread(t.Context(), sessiontree.ThreadMeta{ID: id.String()}); err != nil {
		t.Fatal(err)
	}
	repo := &blockedAdmissionHistory{BackendKernel: host.store.repo.(*internalstorage.BackendKernel), entered: make(chan struct{}), release: make(chan struct{})}
	host.store.repo = repo
	defer close(repo.release)
	ack, err := public.(ThreadCommandService).SendAck(t.Context(), SendInput{ThreadID: id, RequestKey: "send", Input: UserInput{Text: "cancel before provider"}})
	if err != nil {
		t.Fatal(err)
	}
	<-repo.entered
	done := make(chan error, 1)
	go func() {
		_, err := public.(ThreadCommandService).CancelAck(t.Context(), CancelInput{ThreadID: id, RequestKey: "stop"})
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("Stop waited for complete history")
	}
	current := public.(*threadRuntimeService).currentResult(public.(*threadRuntimeService).runtime(id), threadFullResult)
	if current.Activity != ThreadActivityIdle || current.TurnID != ack.TurnID || current.LastOutcome == nil || *current.LastOutcome != TurnOutcomeCancelled {
		t.Fatalf("cancelled state: %+v", current)
	}
	select {
	case <-gateway.started:
		t.Fatal("cancelled preparation started provider")
	default:
	}
}

func TestColdSendAckLegacySubscriptionKeepsCompleteHistory(t *testing.T) {
	gateway := newBlockingThreadGateway()
	host, public := testThreadService(t, gateway)
	id := identity.ThreadID("legacy-admission")
	if _, err := host.store.repo.CreateThread(t.Context(), sessiontree.ThreadMeta{ID: id.String()}); err != nil {
		t.Fatal(err)
	}
	for i := range 12 {
		if _, err := host.store.repo.Append(t.Context(), sessiontree.Entry{ThreadID: id.String(), TurnID: "old-turn", RunID: "old-run", Type: sessiontree.EntryUserMessage, Message: session.Message{Role: session.User, Content: fmt.Sprint("history-", i)}}, sessiontree.AppendOptions{ID: fmt.Sprint(i)}); err != nil {
			t.Fatal(err)
		}
	}
	sub, err := public.Subscribe(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	if _, err := public.(ThreadCommandService).SendAck(t.Context(), SendInput{ThreadID: id, RequestKey: "send", Input: UserInput{Text: "new input"}}); err != nil {
		t.Fatal(err)
	}
	deadline, cancel := context.WithTimeout(t.Context(), time.Second*3)
	defer cancel()
	for {
		view, err := sub.Next(deadline)
		if err != nil {
			t.Fatal(err)
		}
		if countThreadItems(view.Items, ThreadItemUser) < 12 {
			t.Fatalf("legacy subscriber received partial history: %d", len(view.Items))
		}
		if view.Activity == ThreadActivityActive {
			break
		}
	}
}

func TestShutdownDuringAdmittedHistoryPreparation(t *testing.T) {
	host, public := testThreadService(t, newBlockingThreadGateway())
	id := identity.ThreadID("shutdown-admission")
	if _, err := host.store.repo.CreateThread(t.Context(), sessiontree.ThreadMeta{ID: id.String()}); err != nil {
		t.Fatal(err)
	}
	repo := &blockedAdmissionHistory{BackendKernel: host.store.repo.(*internalstorage.BackendKernel), entered: make(chan struct{}), release: make(chan struct{})}
	host.store.repo = repo
	if _, err := public.(ThreadCommandService).SendAck(t.Context(), SendInput{ThreadID: id, RequestKey: "send", Input: UserInput{Text: "shutdown preparation"}}); err != nil {
		t.Fatal(err)
	}
	<-repo.entered
	if _, err := public.(ThreadCommandService).SendAck(t.Context(), SendInput{ThreadID: id, RequestKey: "queued", Input: UserInput{Text: "retained queue"}}); err != nil {
		t.Fatal(err)
	}
	deadline, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if err := host.Shutdown(deadline); err != nil {
		t.Fatal(err)
	}
}
