package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/citation"
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/sessiontree"
	"github.com/floegence/floret/v7/storage"
	"github.com/floegence/floret/v7/threadquery"
)

func singleTurnPage(t *testing.T, reader ThreadReadingPageReader, scope threadquery.Scope, thread identity.ThreadID, direction ThreadWindowDirection, limit int) ThreadReadingPageInput {
	t.Helper()
	request := ThreadReadingPageInput{ThreadID: thread, Direction: direction, Limit: limit}
	page, err := reader.ReadPage(t.Context(), scope, request)
	if err != nil || page.Next != nil || len(page.Nodes) != 1 || page.Nodes[0].Key != (ThreadReadingKey{ThreadReadingProcess, "turn"}) || page.Nodes[0].Item != nil {
		t.Fatalf("expected one collapsed turn: %+v, %v", page, err)
	}
	request.Parent, request.Generation = page.Nodes[0].Key, page.Generation
	return request
}

func TestReadingSteeringSettlementUpdatesOriginalRow(t *testing.T) {
	for _, status := range []ThreadSteeringStatus{ThreadSteeringApplied, ThreadSteeringCancelled} {
		t.Run(string(status), func(t *testing.T) {
			ctx := t.Context()
			root, err := filepath.EvalSymlinks(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			options := Options{Storage: storage.ThreadSQLite(filepath.Join(root, "thread.sqlite")), DeferExecution: true}
			open := func() (*Host, ThreadReadingPageReader) {
				t.Helper()
				host, err := Open(ctx, options)
				if err != nil {
					t.Fatal(err)
				}
				service, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return nil, errors.ErrUnsupported }))
				if err != nil {
					t.Fatal(err)
				}
				return host, service.(ThreadReadingPageReader)
			}
			host, reader := open()
			defer func() { host.Shutdown(context.Background()) }()
			const thread identity.ThreadID = "thread"
			scope := threadquery.Scope{Authority: "reader", ThreadIDs: []identity.ThreadID{thread}}
			if _, err := host.store.repo.CreateThread(ctx, sessiontree.ThreadMeta{ID: thread.String()}); err != nil {
				t.Fatal(err)
			}
			appendEntry := func(entry sessiontree.Entry) {
				t.Helper()
				entry.ThreadID, entry.TurnID, entry.RunID = thread.String(), "turn", "run"
				if _, err := host.store.repo.Append(ctx, entry, sessiontree.AppendOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			appendEntry(sessiontree.Entry{Type: sessiontree.EntryTurnMarker, TurnStatus: sessiontree.TurnStarted})
			appendEntry(sessiontree.Entry{ID: "guide", Type: sessiontree.EntrySteeringRequested, RequestKey: "guide", RequestFingerprint: "input", Message: session.Message{Role: session.User, Content: "continue"}})
			read := func() ThreadReadingNode {
				t.Helper()
				page, err := reader.ReadPage(ctx, scope, singleTurnPage(t, reader, scope, thread, ThreadWindowAfter, 8))
				if err != nil || len(page.Nodes) != 1 || page.Nodes[0].Key.ID != "guide" || page.Nodes[0].Item == nil {
					t.Fatalf("reading row: %+v, %v", page.Nodes, err)
				}
				return page.Nodes[0]
			}
			pending := read()
			kind := sessiontree.EntrySteeringApplied
			resolution := sessiontree.SteeringResolution{SteeringID: "guide"}
			if status == ThreadSteeringCancelled {
				kind, resolution.Reason = sessiontree.EntrySteeringCancelled, "stopped"
			}
			payload, _ := json.Marshal(resolution)
			appendEntry(sessiontree.Entry{ID: "resolved", Type: kind, Payload: payload})
			settled := read()
			if settled.Revision <= pending.Revision || settled.Item.CanonicalOrdinal != pending.Item.CanonicalOrdinal {
				t.Fatalf("revision %d -> %d, ordinal %d -> %d", pending.Revision, settled.Revision, pending.Item.CanonicalOrdinal, settled.Item.CanonicalOrdinal)
			}
			if pending.Item.Steering == nil || pending.Item.Steering.Status != ThreadSteeringPending {
				t.Fatalf("pending: %+v", pending.Item.Steering)
			}
			if err := host.Shutdown(context.Background()); err != nil {
				t.Fatal(err)
			}
			host, reader = open()
			for _, node := range []ThreadReadingNode{settled, read()} {
				if node.Item.Text != "continue" || node.Item.Steering == nil || node.Item.Steering.Status != status || node.Item.Steering.Reason != resolution.Reason || node.Revision != settled.Revision {
					t.Fatalf("settlement: %+v", node)
				}
			}
		})
	}
}

func TestReadingPageEncodedBudgetAndContinuation(t *testing.T) {
	ctx := t.Context()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	host, err := Open(ctx, Options{Storage: storage.ThreadSQLite(filepath.Join(root, "store.sqlite")), DeferExecution: true})
	if err != nil {
		t.Fatal(err)
	}
	defer host.Shutdown(context.Background())
	service, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) {
		t.Error("reading started execution")
		return nil, errors.ErrUnsupported
	}))
	if err != nil {
		t.Fatal(err)
	}
	const thread identity.ThreadID = "budget"
	if _, err := host.store.repo.CreateThread(ctx, sessiontree.ThreadMeta{ID: thread.String()}); err != nil {
		t.Fatal(err)
	}
	body := strings.Repeat("<&>\n", 1001)
	const total = 42
	for index := range total {
		_, err := host.store.repo.Append(ctx, sessiontree.Entry{ThreadID: thread.String(), TurnID: "turn", RunID: "run", ID: fmt.Sprintf("message-%02d", index), Type: sessiontree.EntryUserMessage, Message: session.Message{Role: session.User, Content: body}}, sessiontree.AppendOptions{})
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, direction := range []ThreadWindowDirection{ThreadWindowBefore, ThreadWindowAfter} {
		scope := threadquery.Scope{Authority: "reader", ThreadIDs: []identity.ThreadID{thread}}
		input := singleTurnPage(t, service.(ThreadReadingPageReader), scope, thread, direction, 40)
		consumed := 0
		for {
			page, err := service.(ThreadReadingPageReader).ReadPage(ctx, scope, input)
			if err != nil {
				t.Fatal(err)
			}
			raw, err := json.Marshal(page)
			if err != nil || len(raw) > 64<<10 || len(page.Nodes) == 0 || len(page.Nodes) >= 40 {
				t.Fatalf("budget: nodes=%d bytes=%d err=%v", len(page.Nodes), len(raw), err)
			}
			if len(page.Nodes) > 1 {
				page, err = page.Retain(len(page.Nodes) - 1)
				if err != nil || page.Next == nil {
					t.Fatal("missing retained page continuation", err)
				}
			}
			start := consumed
			if direction == ThreadWindowBefore {
				start = total - consumed - len(page.Nodes)
			}
			for offset, node := range page.Nodes {
				if node.Key.ID != fmt.Sprintf("message-%02d", start+offset) || node.Item == nil || node.Item.Text != body || node.Item.Body != nil {
					t.Fatalf("lost message at %d (%s)", start+offset, direction)
				}
			}
			consumed += len(page.Nodes)
			input.Cursor = page.Next
			if page.Next == nil {
				break
			}
			if consumed >= total {
				t.Fatal("cursor did not terminate")
			}
		}
		if consumed != total {
			t.Fatal(direction, consumed)
		}
	}
}

func TestReadingPageMixedSegmentExtents(t *testing.T) {
	ctx := t.Context()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	host, err := Open(ctx, Options{Storage: storage.ThreadSQLite(filepath.Join(root, "test.sqlite")), DeferExecution: true})
	if err != nil {
		t.Fatal(err)
	}
	defer host.Shutdown(context.Background())
	service, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return nil, errors.ErrUnsupported }))
	if err != nil {
		t.Fatal(err)
	}
	long := strings.Repeat("🌸", 1536)
	for index, parts := range [][]string{{long, "tail"}, {"head", long, "tail"}, {strings.Repeat("b", 3000), strings.Repeat("a", 3000)}, {"head", "tail"}, {strings.Repeat("🌸<&>\x00\r\n", 4096), "tail"}} {
		thread := identity.ThreadID(fmt.Sprintf("fragment-%d", index))
		if _, err := host.store.repo.CreateThread(ctx, sessiontree.ThreadMeta{ID: thread.String()}); err != nil {
			t.Fatal(err)
		}
		for ordinal, part := range parts {
			_, err := host.store.repo.Append(ctx, sessiontree.Entry{ID: fmt.Sprintf("part-%d", ordinal), ThreadID: thread.String(), TurnID: "turn", RunID: "run", Type: sessiontree.EntryAssistantMessage, Message: session.Message{Role: session.Assistant, Content: part, ContentSourceID: "answer"}}, sessiontree.AppendOptions{})
			if err != nil {
				t.Fatal(err)
			}
		}
		scope := threadquery.Scope{Authority: "reader", ThreadIDs: []identity.ThreadID{thread}}
		reader := service.(ThreadReadingPageReader)
		page, err := reader.ReadPage(ctx, scope, singleTurnPage(t, reader, scope, thread, ThreadWindowBefore, 1))
		if err != nil || len(page.Nodes) != 1 || page.Nodes[0].Item == nil {
			t.Fatal("page", index, err)
		}
		value := page.Nodes[0].Item
		whole := strings.Join(parts, "")
		if len(whole) <= 4096 {
			if value.Text != whole || value.Body != nil {
				t.Fatalf("short fragments: %+v", value.Body)
			}
		} else if value.Text != "" || value.Body == nil || value.Body.Bytes != len(whole) || value.Body.PreviewBytes != 0 || value.Body.SourceID != "answer" {
			t.Fatalf("fragment case %d: text bytes=%d, locator=%+v, want %d", index, len(value.Text), value.Body, len(whole))
		} else {
			var result strings.Builder
			pin := ThreadReadingVersion{Parent: page.Parent, Generation: page.Generation, Revision: page.Nodes[0].Revision}
			for result.Len() < value.Body.Bytes {
				chunk, err := service.(ThreadItemTextReader).ReadItemText(ctx, scope, ThreadItemTextInput{ThreadID: thread, ItemID: page.Nodes[0].Key.ID, Field: value.Body.Field, SourceID: value.Body.SourceID, ThroughBytes: value.Body.Bytes, OffsetBytes: result.Len(), LimitBytes: 1025, Reading: &pin})
				if err != nil || chunk.Text == "" || chunk.Bytes != value.Body.Bytes {
					t.Fatalf("fragment %d offset %d: extent %d, error %v", index, result.Len(), chunk.Bytes, err)
				}
				result.WriteString(chunk.Text)
			}
			if result.String() != whole {
				t.Fatalf("fragment %d: locator restored a different body", index)
			}
			for end := len(whole); end > 0; {
				input := ThreadItemTextInput{ThreadID: thread, ItemID: page.Nodes[0].Key.ID, Field: value.Body.Field, SourceID: value.Body.SourceID, ThroughBytes: value.Body.Bytes, OffsetBytes: end, LimitBytes: 16<<10 - 1, Reading: &pin, Before: true}
				chunk, err := service.(ThreadItemTextReader).ReadItemText(ctx, scope, input)
				raw, encodeErr := json.Marshal(chunk)
				if err != nil || encodeErr != nil || len(raw) > 64<<10 || chunk.OffsetBytes < 0 || chunk.OffsetBytes >= end || chunk.Text != whole[chunk.OffsetBytes:end] || len(chunk.Text) > input.LimitBytes {
					t.Fatalf("fragment %d: reverse read at %d returned start %d, bytes %d, error %v", index, end, chunk.OffsetBytes, len(chunk.Text), err)
				}
				end = chunk.OffsetBytes
			}
			runtime := service.(*threadRuntimeService).runtime(thread)
			if err := runtime.apply(ctx, func() error {
				if runtime.state.view.ViewVersion != 0 || runtime.sourceWindow != nil {
					return errors.New("reading a committed node hydrated an actor window")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			input := ThreadItemTextInput{ThreadID: thread, ItemID: page.Nodes[0].Key.ID, Field: value.Body.Field, SourceID: value.Body.SourceID, ThroughBytes: value.Body.Bytes, LimitBytes: 512, Reading: &pin}
			for _, mutate := range []func(*ThreadReadingVersion){func(other *ThreadReadingVersion) { other.Revision++ }, func(other *ThreadReadingVersion) { other.Generation++ }, func(other *ThreadReadingVersion) { other.Parent = ThreadReadingKey{ThreadReadingSequence, "other"} }} {
				other := pin
				mutate(&other)
				input.Reading = &other
				chunk, err := service.(ThreadItemTextReader).ReadItemText(ctx, scope, input)
				if err == nil || chunk.Text != "" {
					t.Fatal("exposed text for mismatched reading version", input, err)
				}
			}
		}
	}
}

func TestReadingPageWithLargeAdmittedContext(t *testing.T) {
	ctx := t.Context()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	host, err := Open(ctx, Options{Storage: storage.ThreadSQLite(filepath.Join(root, "store.sqlite")), DeferExecution: true})
	if err != nil {
		t.Fatal(err)
	}
	defer host.Shutdown(context.Background())
	service, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) {
		t.Error("reading invoked agent")
		return nil, errors.ErrUnsupported
	}))
	if err != nil {
		t.Fatal(err)
	}
	const thread identity.ThreadID = "wide"
	if _, err = host.store.repo.CreateThread(ctx, sessiontree.ThreadMeta{ID: thread.String()}); err != nil {
		t.Fatal(err)
	}
	text := strings.Repeat("資料", 16000)
	if _, err = host.store.repo.Append(ctx, sessiontree.Entry{ID: "prompt", TurnID: "turn", RunID: "run", ThreadID: thread.String(), Type: sessiontree.EntryUserMessage, Message: session.Message{Role: session.User, Content: "A short question", Context: []session.MessageContextItem{{Kind: "document", Title: "Reference", Text: text}}}}, sessiontree.AppendOptions{}); err != nil {
		t.Fatal(err)
	}
	scope := threadquery.Scope{Authority: "reader", ThreadIDs: []identity.ThreadID{thread}}
	reader := service.(ThreadReadingPageReader)
	page, err := reader.ReadPage(ctx, scope, singleTurnPage(t, reader, scope, thread, ThreadWindowBefore, 1))
	if err != nil || len(page.Nodes) != 1 {
		t.Fatalf("wide context prevented a page of one visible message: %v", err)
	}
	raw, err := json.Marshal(page)
	if err != nil || len(raw) > 64<<10 || strings.Contains(string(raw), text) || page.Nodes[0].Item.Text != "A short question" {
		t.Fatalf("reading page size %d; error %v", len(raw), err)
	}
	node := page.Nodes[0]
	if node.Item.Deferred == nil || node.Item.Deferred.Context != 1 || node.Item.Context != nil {
		t.Fatal("missing deferred context")
	}
	input := ThreadReadingDetailsInput{ThreadID: thread, Parent: page.Parent, Generation: page.Generation, ItemID: node.Key.ID, Revision: node.Revision, SHA256: node.Item.Deferred.SHA256}
	details, err := reader.ReadMessageDetails(ctx, scope, input)
	if err != nil || details.TurnID != node.TurnID || details.TurnID != "turn" || len(details.Context) != 1 || details.Context[0].Text != text {
		t.Fatal("exact details", err)
	}
	if _, err = reader.ReadMessageDetails(ctx, threadquery.Scope{Authority: "revoked"}, input); !errors.Is(err, threadquery.ErrRecordUnavailable) {
		t.Fatal("revoked details", err)
	}
	for _, change := range []func(*ThreadReadingDetailsInput){func(v *ThreadReadingDetailsInput) { v.Revision++ }, func(v *ThreadReadingDetailsInput) { v.SHA256 = strings.Repeat("0", 64) }} {
		stale := input
		change(&stale)
		if _, err = reader.ReadMessageDetails(ctx, scope, stale); !errors.Is(err, threadquery.ErrRecordUnavailable) {
			t.Fatal("stale details", err)
		}
	}
	input.Generation++
	if _, err = reader.ReadMessageDetails(ctx, scope, input); !errors.Is(err, threadquery.ErrCursorInvalid) {
		t.Fatal("replaced generation", err)
	}
}

func TestReadingPageFragmentCitationOffsetsAndDigest(t *testing.T) {
	ctx := t.Context()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	host, err := Open(ctx, Options{Storage: storage.ThreadSQLite(filepath.Join(root, "store.sqlite")), DeferExecution: true})
	if err != nil {
		t.Fatal(err)
	}
	defer host.Shutdown(context.Background())
	service, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return nil, errors.ErrUnsupported }))
	if err != nil {
		t.Fatal(err)
	}
	const thread identity.ThreadID = "citations"
	if _, err := host.store.repo.CreateThread(ctx, sessiontree.ThreadMeta{ID: thread.String()}); err != nil {
		t.Fatal(err)
	}
	reader := service.(ThreadReadingPageReader)
	scope := threadquery.Scope{Authority: "reader", ThreadIDs: []identity.ThreadID{thread}}
	for index, title := range []string{"first", strings.Repeat("資料", 1024)} {
		start, end := 0, 1
		source := citation.Source{Title: title, URL: "https://example.com", StartIndex: &start, EndIndex: &end}
		entry := sessiontree.Entry{ID: fmt.Sprint(index), ThreadID: thread.String(), TurnID: "turn", RunID: "run", Type: sessiontree.EntryAssistantMessage, Message: session.Message{Role: session.Assistant, Content: "🌸中", ContentSourceID: "answer", Sources: []citation.Source{source}}}
		if _, err := host.store.repo.Append(ctx, entry, sessiontree.AppendOptions{}); err != nil {
			t.Fatal(err)
		}
		page, err := reader.ReadPage(ctx, scope, singleTurnPage(t, reader, scope, thread, ThreadWindowBefore, 1))
		if err != nil || len(page.Nodes) != 1 || page.Nodes[0].Item == nil {
			t.Fatal("citation page", err)
		}
		node := page.Nodes[0]
		if index == 0 {
			if node.Item.Deferred != nil || len(node.Item.Sources) != 1 || *node.Item.Sources[0].EndIndex != 1 {
				t.Fatal("small citation", node.Item)
			}
			continue
		}
		if node.Item.Deferred == nil || node.Item.Deferred.Sources != 2 || len(node.Item.Sources) != 0 || node.Item.Text != "🌸中🌸中" {
			t.Fatal("large citations", node.Item)
		}
		details, err := reader.ReadMessageDetails(ctx, scope, ThreadReadingDetailsInput{ThreadID: thread, Parent: page.Parent, ItemID: node.Key.ID, Generation: page.Generation, Revision: node.Revision, SHA256: node.Item.Deferred.SHA256})
		if err != nil || len(details.Sources) != 2 || *details.Sources[1].StartIndex != 2 || *details.Sources[1].EndIndex != 3 || details.Sources[1].Title != title {
			t.Fatal("exact citations", err)
		}
	}
}
