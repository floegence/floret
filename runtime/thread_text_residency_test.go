package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/citation"
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/sessiontree"
	"github.com/floegence/floret/v7/observation"
	"github.com/floegence/floret/v7/storage"
	"github.com/floegence/floret/v7/threadquery"
	"github.com/floegence/floret/v7/tools"
)

type activityPageCountingRepo struct {
	*textRangeCountingRepo
	pages   []int
	singles int
	corrupt bool
}

func (repo *activityPageCountingRepo) ReadCanonicalBodyPage(ctx context.Context, thread string, ids []string, field string) ([]sessiontree.CanonicalBodyChunk, error) {
	repo.pages = append(repo.pages, len(ids))
	page, err := repo.Repo.(sessiontree.CanonicalBodyPageReader).ReadCanonicalBodyPage(ctx, thread, ids, field)
	if repo.corrupt && err == nil {
		page[0].EntryID = "wrong"
	}
	return page, err
}

func (repo *activityPageCountingRepo) ReadCanonicalBody(ctx context.Context, thread, entry, field string, offset, limit int) (sessiontree.CanonicalBodyChunk, error) {
	repo.singles++
	return repo.textRangeCountingRepo.ReadCanonicalBody(ctx, thread, entry, field, offset, limit)
}

func TestCompleteViewBatchesActivityWithoutChangingResults(t *testing.T) {
	ctx := t.Context()
	host, err := Open(ctx, Options{Storage: storage.ThreadSQLite(t.TempDir() + "/catalog.sqlite"), DeferExecution: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = host.Shutdown(context.Background()) })
	repo := host.store.repo
	if _, err := repo.CreateThread(ctx, sessiontree.ThreadMeta{ID: "thread"}); err != nil {
		t.Fatal(err)
	}
	large := &tools.ActivityPresentation{Label: "Inspect", Renderer: tools.ActivityRendererStructured, Payload: tools.StructuredActivityPayload{
		Operation: "read", Status: "success", RowsProvided: true, Rows: []tools.StructuredActivityRow{{Title: "Source", Content: strings.Repeat("🌸界", 7000), Format: tools.StructuredActivityRowFormatCode}},
	}}
	for index, activity := range []*tools.ActivityPresentation{nil, longThreadFixtureActivity(0), large} {
		call := fmt.Sprint(index)
		_, err := repo.(sessiontree.RuntimeJournalRepo).AppendRuntimeFacts(ctx, "thread", []sessiontree.Entry{
			{ID: "call" + call, TurnID: "turn", RunID: "run", Type: sessiontree.EntryToolCall, Message: session.Message{Role: session.Assistant, ToolCallID: call, ToolName: "inspect", ToolArgs: "{}"}},
			{ID: call, TurnID: "turn", RunID: "run", Type: sessiontree.EntryToolResult, Message: session.Message{Role: session.Tool, ToolCallID: call, ToolName: "inspect", Content: "done", Activity: activity}},
		})
		if err != nil {
			t.Fatalf("source %d: %v", index, err)
		}
	}
	view := ThreadView{ThreadID: "thread"}
	for index := range sessiontree.CanonicalBodyPageLimit + 2 {
		ids := []string{"1"}
		if index == 0 {
			ids = []string{"0", "2"}
		}
		view.Items = append(view.Items, ThreadItem{ID: fmt.Sprint(index), Activity: &observation.ActivityItem{ToolName: "inspect", Status: observation.ActivityStatusSuccess}, activityOmitted: true, activityEntryIDs: ids})
	}
	plain := &textRangeCountingRepo{Repo: repo}
	service := &threadRuntimeService{host: &Host{store: &runtimeStore{repo: plain}}}
	want, err := service.completeViewResult(ctx, cloneThreadRuntimeView(view), nil)
	if err != nil {
		t.Fatal(err)
	}
	counted := &activityPageCountingRepo{textRangeCountingRepo: plain}
	service.host.store.repo = counted
	got, err := service.completeViewResult(ctx, cloneThreadRuntimeView(view), nil)
	if err != nil || !reflect.DeepEqual(want, got) || !reflect.DeepEqual(counted.pages, []int{sessiontree.CanonicalBodyPageLimit, 3}) || counted.singles < 1 || counted.singles > 4 {
		t.Fatalf("complete view changed or reread sources: pages=%v single reads=%d err=%v", counted.pages, counted.singles, err)
	}
	counted.corrupt = true
	if partial, err := service.completeViewResult(ctx, view, nil); !errors.Is(err, ErrAuthorityCorrupt) || partial.Items != nil {
		t.Fatalf("mismatched source accepted: %v", err)
	}
}

type textRangeCountingRepo struct {
	sessiontree.Repo
	pages int
}

func (r *textRangeCountingRepo) SourceBodyPage(ctx context.Context, options sessiontree.SourceBodyPageOptions) (sessiontree.SourceBodyPage, error) {
	r.pages++
	return r.Repo.(sessiontree.SourceBodyPageReader).SourceBodyPage(ctx, options)
}
func (r *textRangeCountingRepo) ReadCanonicalBody(ctx context.Context, thread, entry, field string, offset, limit int) (sessiontree.CanonicalBodyChunk, error) {
	return r.Repo.(sessiontree.CanonicalBodyReader).ReadCanonicalBody(ctx, thread, entry, field, offset, limit)
}

func TestThreadCanonicalTextResidencyPreservesCompleteAndWindowResults(t *testing.T) {
	path := t.TempDir() + "/resident.sqlite"
	open := func() (*Host, *threadRuntimeService) {
		host, err := Open(t.Context(), Options{Storage: storage.SQLite(path)})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = host.Shutdown(context.Background()) })
		agent, err := testAgent(newBlockingThreadGateway())
		if err != nil {
			t.Fatal(err)
		}
		service, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
		if err != nil {
			t.Fatal(err)
		}
		return host, service.(*threadRuntimeService)
	}
	host, service := open()
	id := identity.ThreadID("thread-residency")
	if _, err := host.store.repo.CreateThread(t.Context(), sessiontree.ThreadMeta{ID: id.String()}); err != nil {
		t.Fatal(err)
	}
	user := strings.Repeat("request 中文🌸\r\n", 10000)
	reasoning := strings.Repeat("reason 🌸", 10000)
	if _, err := host.store.repo.Append(t.Context(), sessiontree.Entry{ThreadID: id.String(), TurnID: "turn", RunID: "run", Type: sessiontree.EntryUserMessage, Message: session.Message{Role: session.User, Content: user}}, sessiontree.AppendOptions{ID: "user"}); err != nil {
		t.Fatal(err)
	}
	var expected strings.Builder
	for i := range 160 {
		text := fmt.Sprintf("%d:", i) + strings.Repeat("中é🌸\r\n", 100)
		expected.WriteString(text)
		lo, hi := 0, utf8.RuneCountInString(text)
		entry := sessiontree.Entry{ThreadID: id.String(), TurnID: "turn", RunID: "run", Type: sessiontree.EntryAssistantMessage, Message: session.Message{Role: session.Assistant, Content: text, ContentSourceID: "answer", Reasoning: reasoning, ReasoningSourceID: "reason", Sources: []citation.Source{{Title: fmt.Sprint(i), URL: "https://example.com", StartIndex: &lo, EndIndex: &hi}}}}
		if _, err := host.store.repo.Append(t.Context(), entry, sessiontree.AppendOptions{ID: fmt.Sprint(i)}); err != nil {
			t.Fatal(err)
		}
	}
	scope := threadquery.Scope{Authority: "reader", ThreadIDs: []identity.ThreadID{id}}
	for restart := range 2 {
		view, err := service.View(t.Context(), id)
		if err != nil {
			t.Fatal(err)
		}
		if len(view.Items) != 3 || view.Items[0].Text != user || view.Items[1].Text != reasoning || sha256.Sum256([]byte(view.Items[2].Text)) != sha256.Sum256([]byte(expected.String())) {
			t.Fatal("complete adapter lost canonical bytes")
		}
		for _, original := range view.Items {
			body, err := service.ItemBody(t.Context(), scope, ThreadItemBodyInput{ThreadID: id, ItemID: original.ID})
			if err != nil {
				t.Fatal(err)
			}
			for _, start := range []int{0, len(original.Text) / 2, len(original.Text) - 11} {
				for start > 0 && !utf8.RuneStart(original.Text[start]) {
					start--
				}
				chunk, err := service.ReadItemText(t.Context(), scope, ThreadItemTextInput{ThreadID: id, ItemID: original.ID, EntryID: body.EntryID, SourceID: body.SourceID, Field: body.Field, ThroughBytes: body.Bytes, OffsetBytes: start, LimitBytes: 1024})
				if err != nil || chunk.Text == "" || !strings.HasPrefix(original.Text[start:], chunk.Text) || len(chunk.Text) > 1024 {
					t.Fatalf("segmented range %s offset=%d: %v", original.ID, start, err)
				}
			}
		}
		actor := service.runtime(id)
		// A sequential download crosses 160 source segments without rescanning
		// the first manifest page for each 1 KiB response.
		originalRepo := host.store.repo
		counted := &textRangeCountingRepo{Repo: originalRepo}
		host.store.repo = counted
		source := actor.state.view.Items[2]
		var complete strings.Builder
		for complete.Len() < source.textBytes {
			value, err := service.readItemTextRange(t.Context(), id.String(), source, complete.Len(), 1024)
			if err != nil || value == "" {
				t.Fatalf("sequential source: %v", err)
			}
			complete.WriteString(value)
		}
		host.store.repo = originalRepo
		if complete.String() != expected.String() || counted.pages > 3 {
			t.Fatalf("sequential manifest reads=%d", counted.pages)
		}

		for _, item := range actor.state.view.Items {
			if item.Text != "" || !item.textOmitted || item.textBytes == 0 || len(item.sourceEntryIDs) != 0 {
				t.Fatal("actor retained canonical text")
			}
		}
		for _, item := range actor.canonical.items.items {
			if item.Text != "" || len(item.sourceEntryIDs) != 0 {
				t.Fatal("reducer retained canonical text or duplicate source membership")
			}
		}
		for _, buffer := range actor.canonical.items.contentBuffers {
			if buffer.text.Len() != 0 || len(buffer.incomplete) >= utf8.UTFMax {
				t.Fatal("reducer retained accumulated text")
			}
		}
		sub, err := service.SubscribeWindowUpdates(t.Context(), scope)
		if err != nil {
			t.Fatal(err)
		}
		if err := sub.SetWindow(t.Context(), scope, ThreadWindowInput{ThreadID: id}); err != nil {
			t.Fatal(err)
		}
		baseline := nextUpdate(t, sub)
		if baseline.Window == nil || len(baseline.Window.Value.Items) != 3 {
			t.Fatal("window missing source previews")
		}
		for i, item := range baseline.Window.Value.Items {
			if !utf8.ValidString(item.Text) || len(item.Text) > threadDisplayTextBytes || item.Body == nil || item.Body.Bytes != len(view.Items[i].Text) || !strings.HasPrefix(view.Items[i].Text, item.Text) {
				t.Fatal("window preview changed source bytes or extent")
			}
		}
		sub.Close()
		legacy, err := service.Subscribe(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		updates, err := service.SubscribeUpdates(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		before, _ := json.Marshal(view.Items[2].Sources)
		if restart == 0 {
			text := "appended 🌸"
			expected.WriteString(text)
			if _, err := host.store.repo.Append(t.Context(), sessiontree.Entry{ThreadID: id.String(), TurnID: "turn", RunID: "run", Type: sessiontree.EntryAssistantMessage, Message: session.Message{Role: session.Assistant, Content: text, ContentSourceID: "answer"}}, sessiontree.AppendOptions{ID: "tail"}); err != nil {
				t.Fatal(err)
			}
			if err := actor.apply(t.Context(), func() error { return service.advanceCanonical(t.Context(), actor) }); err != nil {
				t.Fatal(err)
			}
			updated, err := service.View(t.Context(), id)
			if err != nil || updated.Items[2].Text != expected.String() {
				t.Fatalf("append lost source: %v", err)
			}
			after, _ := json.Marshal(updated.Items[2].Sources)
			if string(before) != string(after) {
				t.Fatal("append changed citation offsets")
			}
			observed, err := legacy.Next(t.Context())
			if err != nil || observed.Items[2].Text != expected.String() {
				t.Fatalf("legacy view lost exact text: %v", err)
			}
			update := nextUpdate(t, updates)
			found := false
			for _, change := range update.Items {
				if change.ItemID == "answer" && change.Item != nil {
					found = true
					if change.Item.Text != expected.String() {
						t.Fatal("legacy native update lost source text")
					}
				}
			}
			if !found {
				t.Fatal("canonical append did not publish replacement")
			}
			if err := host.Shutdown(t.Context()); err != nil {
				t.Fatal(err)
			}
			host, service = open()
		}
		legacy.Close()
		updates.Close()
	}
}

func TestThreadControlBodyKeepsRawExtentAndLegacyPresentation(t *testing.T) {
	for _, raw := range []string{
		"  " + strings.Repeat("control 中文🌸\r\n", 10000) + "  ",
		strings.Repeat(" ", 100000) + "answer" + strings.Repeat("\t", 100000),
		strings.Repeat(" ", 100000),
	} {
		t.Run(fmt.Sprint(len(raw)), func(t *testing.T) {
			host, err := Open(t.Context(), Options{Storage: storage.SQLite(t.TempDir() + "/control.sqlite")})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = host.Shutdown(context.Background()) })
			agent, err := testAgent(newBlockingThreadGateway())
			if err != nil {
				t.Fatal(err)
			}
			public, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
			if err != nil {
				t.Fatal(err)
			}
			service := public.(*threadRuntimeService)
			const id identity.ThreadID = "control-body"
			if _, err := host.store.repo.CreateThread(t.Context(), sessiontree.ThreadMeta{ID: id.String()}); err != nil {
				t.Fatal(err)
			}
			entry := sessiontree.Entry{ThreadID: id.String(), TurnID: "turn", RunID: "run", Type: sessiontree.EntryToolCall, Message: session.Message{Role: session.Assistant, Kind: session.MessageKindControlSignal, Content: "tool_call", ToolCallID: "call", ToolName: "continue", ControlSignal: &session.ControlSignalView{Name: "continue", CallID: "call", Disposition: "continue", OutputText: raw}}}
			saved, err := host.store.repo.Append(t.Context(), entry, sessiontree.AppendOptions{ID: "control"})
			if err != nil {
				t.Fatal(err)
			}
			want := strings.TrimSpace(raw)
			if want == "" {
				want = "The agent emitted a historical control signal."
			}
			view, err := service.View(t.Context(), id)
			if err != nil || len(view.Items) != 1 || view.Items[0].Text != want {
				t.Fatalf("legacy presentation changed: %v", err)
			}
			scope := threadquery.Scope{Authority: "reader", ThreadIDs: []identity.ThreadID{id}}
			sub, err := service.SubscribeWindowUpdates(t.Context(), scope)
			if err != nil {
				t.Fatal(err)
			}
			defer sub.Close()
			if err := sub.SetWindow(t.Context(), scope, ThreadWindowInput{ThreadID: id}); err != nil {
				t.Fatal(err)
			}
			baseline := nextUpdate(t, sub)
			item := baseline.Window.Value.Items[0]
			if item.Body == nil || item.Body.Bytes != len(raw) || item.Body.SourceID != saved.Message.ContentSourceID || !strings.HasPrefix(want, item.Text) {
				t.Fatalf("raw body differs from display: %+v", item.Body)
			}
			if len(item.Text) > threadDisplayTextBytes {
				t.Fatal("preview exceeded budget")
			}
			var ranged strings.Builder
			for ranged.Len() < len(want) {
				chunk, err := service.ReadItemText(t.Context(), scope, ThreadItemTextInput{ThreadID: id, ItemID: item.ID, SourceID: item.Body.SourceID, Field: item.Body.Field, ThroughBytes: item.Body.Bytes, OffsetBytes: ranged.Len()})
				if err != nil || chunk.Text == "" || chunk.Bytes != len(want) {
					t.Fatalf("control range=%+v %v", chunk, err)
				}
				ranged.WriteString(chunk.Text)
			}
			if ranged.String() != want {
				t.Fatal("control range changed presentation")
			}
			manifest, err := service.BodyManifest(t.Context(), scope, ThreadBodyManifestInput{ThreadID: id, SourceID: item.Body.SourceID, Field: item.Body.Field})
			if err != nil || len(manifest.Parts) != 1 || manifest.Parts[0].Field != ThreadBodyControlOutput || manifest.Parts[0].Bytes != item.Body.Bytes {
				t.Fatalf("manifest mismatch: %+v %v", manifest, err)
			}
			actor := service.runtime(id)
			for _, retained := range actor.state.view.Items {
				if len(retained.Text) > threadDisplayTextBytes {
					t.Fatal("actor retained huge transformed control")
				}
			}
			full, err := service.View(t.Context(), id)
			if err != nil || full.Items[0].Text != want || full.Items[0].Body != nil {
				t.Fatalf("full adapter changed: %v", err)
			}
		})
	}
}

func TestCanonicalTextSummaryMatchesCompleteAtEveryAppend(t *testing.T) {
	cases := [][]string{
		{" ", "\t", "hello ", "world", " "},
		{strings.Repeat("中", 158) + "  ", " ", "🌸", "tail"},
		{strings.Repeat("a", 159), strings.Repeat(" ", 1000), "x"},
		{"\u3000\t", strings.Repeat("🌸", 170), strings.Repeat("x", 10000)},
	}
	for _, parts := range cases {
		var prefix, complete string
		hasTail := false
		for _, part := range parts {
			complete += part
			prefix, hasTail = canonicalTextSummary(prefix, part, hasTail)
			view := ThreadView{Items: []ThreadItem{{Text: complete}}}
			want := threadSummaryFromView(sessiontree.ThreadMeta{}, view)
			view.Items[0] = ThreadItem{textOmitted: true, textSummary: prefix, textSummaryTail: hasTail}
			got := threadSummaryFromView(sessiontree.ThreadMeta{}, view)
			if got.LastItemPreview != want.LastItemPreview || utf8.RuneCountInString(prefix) > 160 {
				t.Fatalf("summary differs: got=%q want=%q", got.LastItemPreview, want.LastItemPreview)
			}
		}
	}
}

func TestLegacyPublicationFreezesTextBeforeLaterAppendAndDeletion(t *testing.T) {
	host, err := Open(t.Context(), Options{Storage: storage.SQLite(t.TempDir() + "/snapshot.sqlite")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = host.Shutdown(context.Background()) })
	agent, err := testAgent(newBlockingThreadGateway())
	if err != nil {
		t.Fatal(err)
	}
	public, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
	if err != nil {
		t.Fatal(err)
	}
	service := public.(*threadRuntimeService)
	id := identity.ThreadID("thread-frozen")
	if _, err := host.store.repo.CreateThread(t.Context(), sessiontree.ThreadMeta{ID: id.String()}); err != nil {
		t.Fatal(err)
	}
	appendText := func(entryID, text string) {
		t.Helper()
		if _, err := host.store.repo.Append(t.Context(), sessiontree.Entry{ThreadID: id.String(), TurnID: "turn", RunID: "run", Type: sessiontree.EntryAssistantMessage, Message: session.Message{Role: session.Assistant, ContentSourceID: "answer", Content: text}}, sessiontree.AppendOptions{ID: entryID}); err != nil {
			t.Fatal(err)
		}
	}
	appendText("first", "first 🌸")
	if _, err := service.View(t.Context(), id); err != nil {
		t.Fatal(err)
	}
	first, err := service.Subscribe(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	second, err := service.Subscribe(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	actor := service.runtime(id)
	if err := actor.apply(t.Context(), func() error { actor.state.view.ViewVersion++; return nil }); err != nil {
		t.Fatal(err)
	}
	frozen := cloneThreadRuntimeView(actor.state.view)
	appendText("tail", " later")
	if err := actor.apply(t.Context(), func() error { return service.advanceCanonical(t.Context(), actor) }); err != nil {
		t.Fatal(err)
	}
	complete, err := service.completeViewResult(t.Context(), frozen, nil)
	if err != nil || complete.Items[0].Text != "first 🌸" {
		t.Fatalf("frozen extent changed after append: %v", err)
	}
	if err := service.Delete(t.Context(), DeleteThreadInput{ThreadID: id, RequestKey: "delete-frozen"}); err != nil {
		t.Fatal(err)
	}
	left, err := first.Next(t.Context())
	if err != nil || left.Items[0].Text != "first 🌸" {
		t.Fatalf("publication changed after deletion: %v", err)
	}
	left.Items[0].Text = "consumer mutation"
	right, err := second.Next(t.Context())
	if err != nil || right.Items[0].Text != "first 🌸" {
		t.Fatalf("consumers share mutable snapshots: %v", err)
	}
	left, err = first.Next(t.Context())
	if err != nil || left.Items[0].Text != "first 🌸 later" {
		t.Fatalf("second publication lost appended bytes: %v", err)
	}
}

func TestTerminalCanonicalRefreshReleasesAcceptedText(t *testing.T) {
	host, public := testThreadService(t, newBlockingThreadGateway())
	service := public.(*threadRuntimeService)
	id := identity.ThreadID("thread-terminal-residency")
	if _, err := host.store.repo.CreateThread(t.Context(), sessiontree.ThreadMeta{ID: id.String()}); err != nil {
		t.Fatal(err)
	}
	text := strings.Repeat("complete 🌸", 10000)
	for _, entry := range []sessiontree.Entry{
		{ID: "start", Type: sessiontree.EntryTurnMarker, TurnStatus: sessiontree.TurnStarted},
		{ID: "answer-entry", Type: sessiontree.EntryAssistantMessage, Message: session.Message{Role: session.Assistant, ContentSourceID: "answer", Content: text}},
		{ID: "terminal", Type: sessiontree.EntryTurnMarker, TurnStatus: sessiontree.TurnCompleted},
	} {
		entry.ThreadID, entry.TurnID, entry.RunID = id.String(), "turn", "run"
		if _, err := host.store.repo.Append(t.Context(), entry, sessiontree.AppendOptions{ID: entry.ID}); err != nil {
			t.Fatal(err)
		}
	}
	actor := service.runtime(id)
	if err := actor.apply(t.Context(), func() error {
		actor.state.turnID, actor.state.runID = "turn", "run"
		actor.state.view.ThreadID, actor.state.view.TurnID, actor.state.view.RunID = id, "turn", "run"
		actor.state.view.Activity = ThreadActivityActive
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	service.finishSend(actor, "turn", "run", TurnResult{Status: TurnStatusCompleted}, nil)
	if len(actor.state.view.Items) != 1 || actor.state.view.Items[0].Text != "" || !actor.state.view.Items[0].textOmitted || actor.canonical.items.items[0].Text != "" {
		t.Fatal("terminal refresh retained complete text")
	}
	view, err := service.View(t.Context(), id)
	if err != nil || view.Items[0].Text != text || view.Failure != nil || view.Activity != ThreadActivityIdle {
		t.Fatalf("terminal adapter lost canonical text or completion: %v", err)
	}
}
