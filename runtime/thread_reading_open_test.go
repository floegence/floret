package runtime

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/sessiontree"
	"github.com/floegence/floret/v7/provider"
	"github.com/floegence/floret/v7/storage"
	"github.com/floegence/floret/v7/threadquery"
	"github.com/floegence/floret/v7/tools"
)

func TestOpenThreadPreservesStoppedRunTextLocationOutsideRootPage(t *testing.T) {
	ctx := t.Context()
	host := reopenDeferredMemberWithAcceptedTurn(t)
	service, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return nil, errors.ErrUnsupported }))
	if err != nil {
		t.Fatal(err)
	}
	appendEntry := func(entry sessiontree.Entry) {
		t.Helper()
		entry.ThreadID = "thread"
		if _, err := host.store.repo.Append(ctx, entry, sessiontree.AppendOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	appendEntry(sessiontree.Entry{Type: sessiontree.EntryAssistantMessage, TurnID: "turn", RunID: "run", Message: session.Message{Role: session.Assistant, ContentSourceID: "progress", Content: "Verified the first two results."}})
	appendEntry(sessiontree.Entry{Type: sessiontree.EntryAssistantMessage, TurnID: "turn", RunID: "run", Message: session.Message{Role: session.Assistant, ContentSourceID: "space", Content: "  \n"}})
	appendEntry(sessiontree.Entry{Type: sessiontree.EntryTurnMarker, TurnStatus: sessiontree.TurnAborted, TurnID: "turn", RunID: "run"})
	appendEntry(sessiontree.Entry{Type: sessiontree.EntryUserMessage, Message: session.Message{Role: session.User, Content: "unowned note"}})
	scope := threadquery.Scope{Authority: "reading", ThreadIDs: []identity.ThreadID{"thread"}}
	opening, err := service.(ThreadReadingOpener).OpenThread(ctx, scope, "thread", 1)
	if err != nil || opening.TurnID != "turn" || len(opening.Page.Nodes) != 1 || opening.Page.Nodes[0].TurnID != "" {
		t.Fatal("missing unowned tail", opening, err)
	}
	if content := opening.TurnContent; content == nil || content.LatestAssistantItemID != "progress" || content.HasFinalText {
		t.Fatalf("missing stopped run progress: %+v", content)
	}
}

func TestOpeningTextBelongsToTheCurrentExecution(t *testing.T) {
	ctx := t.Context()
	host := reopenDeferredMemberWithAcceptedTurn(t)
	service, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return nil, errors.ErrUnsupported }))
	if err != nil {
		t.Fatal(err)
	}
	scope := threadquery.Scope{Authority: "reader", ThreadIDs: []identity.ThreadID{"thread"}}
	check := func(run, item string, final bool) {
		t.Helper()
		head, err := service.(ThreadReadingOpener).OpenThread(ctx, scope, "thread", 1)
		if err != nil || head.RunID.String() != run || head.TurnContent == nil || head.TurnContent.LatestAssistantItemID != item || head.TurnContent.HasFinalText != final {
			t.Fatalf("run %s: %+v, %v", run, head.TurnContent, err)
		}
	}
	appendEntry := func(id, run string, entry sessiontree.Entry) {
		t.Helper()
		entry.ThreadID, entry.TurnID, entry.RunID = "thread", "turn", run
		if _, err := host.store.repo.Append(ctx, entry, sessiontree.AppendOptions{ID: id}); err != nil {
			t.Fatal(err)
		}
	}
	check("run", "", false)
	appendEntry("answer", "run", sessiontree.Entry{Type: sessiontree.EntryAssistantMessage, Message: session.Message{Role: session.Assistant, ContentSourceID: "answer-item", Content: "Done."}})
	check("run", "answer-item", false)
	appendEntry("complete", "run", sessiontree.Entry{Type: sessiontree.EntryTurnMarker, TurnStatus: sessiontree.TurnCompleted, Metadata: map[string]string{sessiontree.FinalResponseEntriesMetadataKey: `["answer"]`}})
	check("run", "answer-item", true)
	page, err := service.(ThreadReadingPageReader).ReadPage(ctx, scope, ThreadReadingPageInput{ThreadID: "thread", Direction: ThreadWindowAfter, Limit: 40})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Nodes) != 2 || page.Nodes[0].Item == nil || page.Nodes[0].Item.Kind != ThreadItemUser || page.Nodes[0].Item.Text != "continue work" || page.Nodes[1].Key.ID != "answer-item" || page.Nodes[1].Item == nil || !page.Nodes[1].Item.Final {
		t.Fatalf("collapsed conversation must begin with the request and end with the published final answer: %+v", page.Nodes)
	}
	_, err = host.store.repo.Append(ctx, sessiontree.Entry{ThreadID: "thread", Type: sessiontree.EntryTurnMarker, TurnID: "turn", RunID: "run", TurnStatus: sessiontree.TurnAborted}, sessiontree.AppendOptions{ID: "late-stop"})
	if !errors.Is(err, sessiontree.ErrStaleAuthority) {
		t.Fatalf("late stop after final delivery: %v", err)
	}
	check("run", "answer-item", true)
	_, err = host.store.repo.(sessiontree.RuntimeTurnRepo).AcceptTurn(ctx, sessiontree.AcceptTurnRequest{ThreadID: "thread", TurnID: "next", RunID: "next-run", LogicalRequestID: "second", RequestFingerprint: "second", InputRequestFingerprint: "second-input", Input: session.Message{Role: session.User, Content: "next question"}})
	if err != nil {
		t.Fatal(err)
	}
	check("next-run", "", false)
}

func TestOpenThreadPairsPublishedHeadWithRootPage(t *testing.T) {
	ctx := t.Context()
	host := reopenDeferredMemberWithAcceptedTurn(t)
	service, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) {
		t.Error("reading dispatched execution")
		return nil, errors.ErrUnsupported
	}))
	if err != nil {
		t.Fatal(err)
	}
	reader := service.(ThreadReadingOpener)
	scope := threadquery.Scope{Authority: "reading", ThreadIDs: []identity.ThreadID{"thread"}}
	if _, err := reader.OpenThread(ctx, scope, "private", 1); !errors.Is(err, threadquery.ErrRecordUnavailable) {
		t.Fatal("unscoped opening", err)
	}
	opening, err := reader.OpenThread(ctx, scope, "thread", 1)
	if err != nil || opening.Revision < 1 || opening.TurnID != "turn" || opening.Activity != ThreadActivityActive || opening.Page.LeafID == "" || opening.Preview != "continue work" {
		t.Fatalf("invalid accepted opening: %+v, %v", opening, err)
	}
	started := make(chan struct{})
	written := make(chan error, 1)
	go func() {
		<-started
		for index := range 40 {
			id := fmt.Sprintf("input-%02d", index)
			_, err := host.store.repo.Append(ctx, sessiontree.Entry{ThreadID: "thread", Type: sessiontree.EntryUserMessage, TurnID: "turn", RunID: "run", Message: session.Message{Role: session.User, Content: id}}, sessiontree.AppendOptions{ID: id})
			if err != nil {
				written <- err
				return
			}
		}
		written <- nil
	}()
	close(started)
	for index := range 60 {
		opening, err = reader.OpenThread(ctx, scope, "thread", 1)
		if err != nil || len(opening.Page.Nodes) != 1 || opening.Page.Nodes[0].Key != (ThreadReadingKey{ThreadReadingProcess, "turn"}) || opening.Page.Nodes[0].Item != nil || opening.Page.Nodes[0].Revision > opening.Revision || (opening.Page.LeafID != opening.Preview && opening.Preview != "continue work") {
			t.Errorf("mixed opening at %d: %+v, %v", index, opening, err)
			break
		}
	}
	if err := <-written; err != nil {
		t.Fatal(err)
	}
	opening, err = reader.OpenThread(ctx, scope, "thread", 1)
	if err != nil || opening.Preview != "input-39" || opening.Page.LeafID != "input-39" || opening.Page.Next == nil {
		t.Fatal("latest publication", opening.Preview, err)
	}
}

func TestObserveReadingRegistersWithoutPreparingAnActor(t *testing.T) {
	ctx := t.Context()
	host := reopenDeferredMemberWithAcceptedTurn(t)
	public, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) {
		t.Error("observation dispatched execution")
		return nil, errors.ErrUnsupported
	}))
	if err != nil {
		t.Fatal(err)
	}
	service := public.(*threadRuntimeService)
	scope := threadquery.Scope{Authority: "reader", ThreadIDs: []identity.ThreadID{"thread"}}
	for range 2 {
		opening, stream, err := service.ObserveReading(ctx, scope, "thread", 4)
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Close()
		if opening.ViewVersion != 0 || opening.Execution != nil || len(opening.Drafts) != 0 || opening.Committed.Preview != "continue work" || opening.Committed.Page.ThreadID != "thread" {
			t.Fatalf("invalid cold observation %+v", opening)
		}
	}
	service.runtimesMu.Lock()
	resident := service.runtimes["thread"]
	service.runtimesMu.Unlock()
	if resident != nil {
		t.Fatal("cold observation created an execution actor")
	}
	if _, stream, err := service.ObserveReading(ctx, scope, "foreign", 1); !errors.Is(err, threadquery.ErrRecordUnavailable) || stream != nil {
		t.Fatal("unscoped observation", err)
	}
}

func TestJoinedReadingPublishesEditedDraftBeyondOpening(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	host := reopenDeferredMemberWithAcceptedTurn(t)
	public, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return nil, errors.ErrUnsupported }))
	if err != nil {
		t.Fatal(err)
	}
	service := public.(*threadRuntimeService)
	actor := service.runtime("thread")
	view, page, err := service.loadSourceWindow(ctx, ThreadWindowInput{ThreadID: "thread", Limit: 1, ActivityFields: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := actor.apply(ctx, func() error {
		if err := service.installSourceTail(actor, view, page); err != nil {
			return err
		}
		actor.state.messageEditActive = true
		draft := ThreadItem{ID: "answer", Kind: ThreadItemAssistant, TurnID: "turn", RunID: "run", Live: true, Ordinal: 2, Text: "Final paragraph."}
		actor.state.view.Items = append(actor.state.view.Items, draft)
		actor.observedItemIDs = map[string]bool{draft.ID: true}
		actor.markItemSnapshot(draft, ThreadItemAdded)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	appendAnswer := func(id, body string) {
		t.Helper()
		entry := sessiontree.Entry{ThreadID: "thread", TurnID: "turn", RunID: "run", Type: sessiontree.EntryAssistantMessage, Message: session.Message{Role: session.Assistant, ContentSourceID: id, Content: body}}
		if _, err := host.store.repo.Append(ctx, entry, sessiontree.AppendOptions{ID: id + "-entry"}); err != nil {
			t.Fatal(err)
		}
	}
	appendAnswer("progress", "Earlier paragraph.")
	scope := threadquery.Scope{Authority: "reader", ThreadIDs: []identity.ThreadID{"thread"}}
	opening, stream, err := service.ObserveReading(ctx, scope, "thread", 4)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if opening.Committed.Page.LeafID != "progress-entry" || len(opening.Drafts) != 1 || opening.Drafts[0].ID != "answer" {
		t.Fatalf("expected one active draft beyond the resident leaf: %+v", opening)
	}
	appendAnswer("answer", "Final paragraph.")
	if err := actor.apply(ctx, func() error { return service.advanceAdmission(ctx, actor) }); err != nil {
		t.Fatal(err)
	}
	update, err := stream.Next(ctx)
	if err != nil || len(update.Items) != 1 || update.Items[0].ItemID != "answer" || update.Items[0].DraftDisposition != ThreadDraftPublished || update.ReadingLeaf != "answer-entry" || !update.ReadingChanged {
		t.Fatalf("draft handoff at leaf %q, changed=%t, items=%+v, err=%v", update.ReadingLeaf, update.ReadingChanged, update.Items, err)
	}
}

func TestObserveReadingDeliversDraftAcrossColdAndWarmOpenings(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	host := reopenDeferredMemberWithAcceptedTurn(t)
	gateway := &liveBodyGateway{unit: "first draft 🌸", count: 1, release: make(chan struct{})}
	public, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return testAgent(gateway) }))
	if err != nil {
		t.Fatal(err)
	}
	observer := public.(ThreadReadingObserver)
	scope := threadquery.Scope{Authority: "reader", ThreadIDs: []identity.ThreadID{"thread"}}
	opening, stream, err := observer.ObserveReading(ctx, scope, "thread", 4)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if err := host.Activate(ctx); err != nil {
		t.Fatal(err)
	}
	version := opening.ViewVersion
	var draftID string
	for draftID == "" {
		update, err := stream.Next(ctx)
		if err != nil || update.BaseVersion != version || update.ViewVersion <= version || update.Context != nil && update.Context.Value != nil && (update.Context.Value.ModelContext != nil || len(update.Context.Value.Compactions) != 0) || update.Interactions != nil || update.ItemOrder != nil || update.Turns != nil {
			t.Fatalf("draft continuity from %d: %+v, %v", version, update, err)
		}
		version = update.ViewVersion
		for _, change := range update.Items {
			if item := change.Item; item != nil && item.Text == gateway.unit {
				draftID = item.ID
			}
		}
	}
	actor := public.(*threadRuntimeService).runtime("thread")
	actor.mu.Lock()
	published := actor.canonical.leafID
	entry, err := host.store.repo.Entry(ctx, "thread", published)
	if err != nil || entry.ParentID == "" {
		actor.mu.Unlock()
		t.Fatal(err)
	}
	actor.canonical.leafID = entry.ParentID
	actor.mu.Unlock()
	warm, second, err := observer.ObserveReading(ctx, scope, "thread", 4)
	actor.mu.Lock()
	actor.canonical.leafID = published
	actor.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	if warm.Committed.Page.LeafID != published || warm.ViewVersion < version || warm.Execution == nil || warm.Execution.Activity != ThreadActivityActive || warm.Execution.RunProgress == nil || len(warm.Drafts) != 1 || warm.Drafts[0].ID != draftID || warm.Drafts[0].Text != gateway.unit {
		t.Fatalf("warm opening lost visible draft: %+v", warm)
	}
	close(gateway.release)
	for _, client := range []struct {
		stream *ThreadUpdateSubscription
		base   uint64
	}{{stream, version}, {second, warm.ViewVersion}} {
		removed := false
		for !removed {
			update, err := client.stream.Next(ctx)
			if err != nil || update.BaseVersion != client.base || update.ViewVersion <= client.base {
				t.Fatalf("settlement after %d: %+v, %v", client.base, update, err)
			}
			client.base = update.ViewVersion
			for _, change := range update.Items {
				if change.ItemID == draftID && change.Kind == ThreadItemRemoved {
					if change.DraftDisposition != ThreadDraftPublished {
						t.Fatalf("committed draft was not published: %+v", change)
					}
					removed = true
				}
			}
		}
	}
	final, err := public.(ThreadReadingOpener).OpenThread(ctx, scope, "thread", 4)
	if err != nil || final.Preview != gateway.unit {
		t.Fatal("committed answer", final.Preview, err)
	}
}

func TestObserveReadingRetiresMemberDraftsBeforeNextSend(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	gateway := &goalStreamingGateway{events: make(chan provider.Event, 5)}
	probe := tools.Define[map[string]any](tools.Definition{
		Name: "probe", ReadOnly: true, InputSchema: tools.StrictObject(nil, nil),
		Permission: tools.PermissionSpec{Mode: tools.PermissionAllow},
	}, nil, nil, func(context.Context, tools.Invocation[map[string]any]) (tools.Result, error) {
		return tools.Result{Text: "result"}, nil
	})
	gate := EffectAuthorizationGateFunc(func(ctx context.Context, req EffectAuthorizationRequest, effect AuthorizedEffect) (EffectDispatchResult, error) {
		return effect(ctx, EffectAuthorizationProof{
			EffectAttemptID: req.EffectAttemptID, RequestFingerprint: req.RequestFingerprint,
			ThreadID: req.ThreadID, TurnID: req.TurnID, RunID: req.RunID, ToolCallID: req.ToolCallID,
			PolicyRevision: "test", AuditReference: "test", AuditHash: "test", AuthorizedAt: time.Now().UTC(),
		})
	})
	agent, err := testAgent(gateway, WithAgentTools(probe), WithAgentEffectAuthorization(gate))
	if err != nil {
		t.Fatal(err)
	}
	host, err := Open(ctx, Options{Storage: storage.ThreadSQLite(filepath.Join(t.TempDir(), "thread.sqlite"))})
	if err != nil {
		t.Fatal(err)
	}
	defer host.Shutdown(context.Background())
	public, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
	if err != nil {
		t.Fatal(err)
	}
	service := public.(*threadRuntimeService)
	const id = "reading-drafts"
	if _, err := host.store.repo.CreateThread(ctx, sessiontree.ThreadMeta{ID: id}); err != nil {
		t.Fatal(err)
	}
	scope := threadquery.Scope{Authority: "reader", ThreadIDs: []identity.ThreadID{id}}
	initial, stream, err := service.ObserveReading(ctx, scope, id, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	first, err := service.SendAck(ctx, SendInput{ThreadID: id, RequestKey: "first", Input: UserInput{Text: "inspect"}})
	if err != nil {
		t.Fatal(err)
	}
	gateway.events <- provider.Event{Type: provider.EventDelta, Text: "prior progress"}
	gateway.events <- provider.Event{Type: provider.EventToolCalls, ToolCalls: []provider.ToolCall{
		{ID: "call-1", Name: "probe", Args: "{}"},
		{ID: "call-2", Name: "probe", Args: "{}"},
		{ID: "call-3", Name: "probe", Args: "{}"},
	}}
	gateway.events <- provider.Event{Type: provider.EventDone, Reason: "tool_calls"}
	gateway.events <- provider.Event{Type: provider.EventDelta, Text: "prior answer"}
	gateway.events <- provider.Event{Type: provider.EventDone, Reason: "stop"}
	view := ThreadView{ThreadID: id, ViewVersion: initial.ViewVersion, Items: initial.Drafts}
	for view.LastOutcome == nil {
		update, err := stream.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		applyObservedUpdate(t, &view, update)
	}
	if *view.LastOutcome != TurnOutcomeCompleted || len(view.Items) != 0 {
		t.Errorf("first turn ended with outcome %s and %d drafts", *view.LastOutcome, len(view.Items))
	}
	waitThreadExecutionDone(t, service, id)
	page, err := service.ItemPage(ctx, scope, ThreadItemPageInput{ThreadID: id})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 6 || page.Items[1].Text != "prior progress" || page.Items[5].Text != "prior answer" {
		t.Fatal("first turn history lost its progress, calls or answer")
	}
	for _, item := range page.Items[2:5] {
		if item.RunID != first.RunID || item.Kind != ThreadItemTool || item.CanonicalOrdinal == 0 {
			t.Fatalf("missing committed tool: %q", item.ID)
		}
	}

	next, err := service.SendAck(ctx, SendInput{ThreadID: id, RequestKey: "second", Input: UserInput{Text: "continue"}})
	if err != nil {
		t.Fatal(err)
	}
	opening, second, err := service.ObserveReading(ctx, scope, id, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	if opening.Committed.RunID != next.RunID || opening.Committed.Activity != ThreadActivityActive {
		t.Fatal("new run is not active")
	}
	for _, item := range opening.Drafts {
		t.Errorf("draft before next response: %s %q %q", item.Kind, item.ID, item.Text)
	}
	gateway.events <- provider.Event{Type: provider.EventDelta, Text: "next answer"}
	current := ThreadView{ThreadID: id, ViewVersion: opening.ViewVersion, Items: opening.Drafts}
	for len(current.Items) == 0 {
		update, err := second.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		applyObservedUpdate(t, &current, update)
	}
	if len(current.Items) != 1 || current.Items[0].Text != "next answer" || current.Items[0].RunID != next.RunID {
		t.Error("expected only the current live answer")
	}
	gateway.events <- provider.Event{Type: provider.EventDone, Reason: "stop"}
	waitThreadExecutionDone(t, service, id)
}

func TestObserveReadingKeepsQueuedWritesAtTheResidentWatermark(t *testing.T) {
	ctx := t.Context()
	host := reopenDeferredMemberWithAcceptedTurn(t)
	gateway := &liveBodyGateway{unit: "draft", count: 1, release: make(chan struct{})}
	public, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return testAgent(gateway) }))
	if err != nil {
		t.Fatal(err)
	}
	scope := threadquery.Scope{Authority: "reader", ThreadIDs: []identity.ThreadID{"thread"}}
	_, witness, err := public.(ThreadReadingObserver).ObserveReading(ctx, scope, "thread", 4)
	if err != nil {
		t.Fatal(err)
	}
	defer witness.Close()
	if err := host.Activate(ctx); err != nil {
		t.Fatal(err)
	}
	defer close(gateway.release)
	waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	streaming := false
	for !streaming {
		update, err := witness.Next(waitCtx)
		if err != nil {
			t.Fatal(err)
		}
		for _, change := range update.Items {
			streaming = streaming || change.Item != nil && change.Item.Text == gateway.unit
		}
	}
	for count := 1; count <= 6; count++ {
		key := fmt.Sprintf("queued-%d", count)
		if _, err := public.Send(ctx, SendInput{ThreadID: "thread", Input: UserInput{Text: key}, RequestKey: RequestKey(key)}); err != nil {
			t.Fatal(err)
		}
		opening, sub, err := public.(ThreadReadingObserver).ObserveReading(ctx, scope, "thread", 4)
		if err != nil {
			t.Fatal(err)
		}
		sub.Close()
		if opening.Committed.Queued != count || opening.Execution == nil || opening.Execution.QueueCount != count {
			t.Fatalf("queue watermark %d: %+v", count, opening)
		}
		page := opening.Committed.ControlPages[ThreadReadingQueued]
		if len(page.Queued) != min(count, 4) || page.Revision != opening.Committed.Revision || (page.Next != nil) != (count > 4) {
			t.Fatalf("opening queue %d: %+v", count, page)
		}
		if page.Next != nil {
			next, err := public.(ThreadReadingControlPageReader).ReadPublishedControlPage(ctx, scope, ThreadReadingControlPageInput{ThreadReadingControlVersion: page.ThreadReadingControlVersion, Cursor: page.Next, Limit: 4})
			if err != nil || len(next.Queued) != count-4 || next.Next != nil {
				t.Fatalf("continue opening queue: %+v, %v", next, err)
			}
		}
	}
}
