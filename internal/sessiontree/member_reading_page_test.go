package sessiontree

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/floegence/floret/v7/config"
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/threadsqlite/member"
	"github.com/floegence/floret/v7/observation"
	"github.com/floegence/floret/v7/storage/spi"
	"github.com/floegence/floret/v7/tools"
)

func TestHostedSearchReadingSequence(t *testing.T) {
	repo, path := newTestMemberRepo(t)
	ctx := t.Context()
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "weather"}); err != nil {
		t.Fatal(err)
	}
	appendEntry := func(entry Entry) {
		t.Helper()
		entry.ThreadID, entry.TurnID, entry.RunID = "weather", "turn", "run"
		if _, err := repo.Append(ctx, entry, AppendOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	appendEntry(Entry{Type: EntryTurnMarker, TurnStatus: TurnStarted})
	appendEntry(Entry{Type: EntryToolCall, Message: session.Message{Role: session.Assistant, ToolCallID: "fetch", ToolName: "web_fetch"}})
	appendEntry(Entry{Type: EntryToolResult, Message: session.Message{Role: session.Tool, ToolCallID: "fetch", ToolName: "web_fetch", ToolResult: &session.ToolResultView{Status: "error"}}})
	read := func(parent member.NodeKey) ReadingPage {
		t.Helper()
		page, err := repo.ReadNodePage(ctx, ReadingPageOptions{ThreadID: "weather", Parent: parent, Limit: 20}, func(PathMetadata, bool) []string { return nil })
		if err != nil {
			t.Fatal(err)
		}
		return page
	}
	for _, phase := range []observation.EventType{observation.EventTypeHostedToolCall, observation.EventTypeHostedToolResult} {
		payload := tools.WebSearchActivityPayload{Operation: "search", Query: "weather\nforecast"}
		if phase == observation.EventTypeHostedToolResult {
			payload.Query = ""
			payload.ResultsProvided = true
			payload.Results = []tools.WebSearchActivityResult{{URL: "https://example.org/forecast"}}
		}
		entry, err := NewHostedToolEntry(observation.Event{Type: phase, ThreadID: "weather", TurnID: "turn", RunID: "run", ToolID: "search", ToolName: "web_search", ObservedAt: time.Now(), Activity: &tools.ActivityPresentation{Label: "Search weather", Renderer: tools.ActivityRendererWebSearch, Payload: payload}})
		if err != nil {
			t.Fatal(err)
		}
		appendEntry(entry)
		page := read(member.NodeKey{Kind: "process", ID: "turn"})
		if len(page.Nodes) != 1 || page.Nodes[0].Kind != "sequence" || page.Nodes[0].ToolCount != 2 || page.Nodes[0].FailureCount != 1 {
			t.Fatalf("%s: %+v", phase, page.Nodes)
		}
		children := read(page.Nodes[0].NodeKey)
		status := "running"
		if phase == observation.EventTypeHostedToolResult {
			status = "success"
		}
		if len(children.Nodes) != 2 || children.Nodes[1].Tool != "web_search" || children.Nodes[1].Status != status || children.Nodes[1].Detail.Label != "Search weather" {
			t.Fatalf("%s: %+v", phase, children.Nodes)
		}
		search := children.Nodes[1]
		checkHeading := func(detail memberWindowDetail) {
			t.Helper()
			heading, err := json.Marshal(detail)
			if err != nil || !strings.Contains(string(heading), `"query":"weather"`) || !strings.Contains(string(heading), `"query_count":2`) || strings.Contains(string(heading), "example.org") || strings.Contains(string(heading), `"source_count":1`) != (phase == observation.EventTypeHostedToolResult) {
				t.Fatalf("%s search heading: %s (%v)", phase, heading, err)
			}
		}
		checkHeading(search.Detail)
		if previews := page.Nodes[0].SequencePreviews; len(previews) != 1 {
			t.Fatalf("%s previews: %+v", phase, previews)
		} else {
			checkHeading(previews[0].Detail)
		}
		if strings.Contains(string(search.Summary), "example.org") {
			t.Fatal("result leaked into the heading")
		}
		if phase == observation.EventTypeHostedToolResult {
			detail, err := repo.ReadItemActivityValue(ctx, ItemActivityValueInput{ThreadID: "weather", ItemID: search.ID, Reading: &member.NodeVersion{Parent: page.Nodes[0].NodeKey, Generation: children.Generation, Revision: search.Revision}, Path: "/payload", Fields: []string{"results"}, MaximumBytes: 4096, MaximumNodes: 32})
			if err != nil || !strings.Contains(string(detail.Value), "https://example.org/forecast") {
				t.Fatalf("search details: %s %v", detail.Value, err)
			}
		}
	}
	call, err := NewHostedToolEntry(observation.Event{Type: observation.EventTypeHostedToolCall, ThreadID: "weather", TurnID: "turn", RunID: "run", ToolID: "unfinished", ToolName: "web_search", ObservedAt: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	appendEntry(call)
	appendEntry(Entry{Type: EntryTurnMarker, TurnStatus: TurnCompleted})
	if err := repo.backend.Close(); err != nil {
		t.Fatal(err)
	}
	repo, _ = openDiskMemberRepo(t, path, false)
	for _, rebuild := range []bool{false, true} {
		if rebuild {
			if err := repo.prepareMemberQuery(ctx, "weather", true); err != nil {
				t.Fatal(err)
			}
		}
		page := read(member.NodeKey{Kind: "process", ID: "turn"})
		if len(page.Nodes) != 2 || page.Nodes[0].ToolCount != 2 || page.Nodes[1].Status != "canceled" {
			t.Fatalf("terminal hosted call after rebuild=%t: %+v", rebuild, page.Nodes)
		}
		children := read(page.Nodes[0].NodeKey)
		heading := children.Nodes[1].Detail.WebSearch
		if heading == nil || heading.Query != "weather" || heading.QueryCount != 2 || heading.SourceCount == nil || *heading.SourceCount != 1 {
			t.Fatalf("reopened search heading after rebuild=%t: %+v", rebuild, heading)
		}
	}
}

func TestReadingSearchOperationHeadings(t *testing.T) {
	for _, test := range []struct {
		payload                tools.WebSearchActivityPayload
		query, pattern, target string
		emptySources           bool
	}{
		{payload: tools.WebSearchActivityPayload{Operation: "search", Query: strings.Repeat("雨", 170), ResultsProvided: true}, query: strings.Repeat("雨", 160) + "…", emptySources: true},
		{payload: tools.WebSearchActivityPayload{Operation: "find_in_page", Pattern: "rain", URL: "https://example.org/forecast?q=private"}, pattern: "rain", target: "https://example.org/forecast"},
		{payload: tools.WebSearchActivityPayload{Operation: "open_page", URL: "https://example.org/research#weather"}, target: "https://example.org/research"},
		{payload: tools.WebSearchActivityPayload{Operation: "open_page", URL: "https://user:secret@example.org/private"}},
	} {
		t.Run(test.payload.Operation, func(t *testing.T) {
			repo, _ := newTestMemberRepo(t)
			ctx := t.Context()
			if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "thread"}); err != nil {
				t.Fatal(err)
			}
			activity := &tools.ActivityPresentation{Renderer: tools.ActivityRendererWebSearch, Payload: test.payload}
			_, err := repo.Append(ctx, Entry{ThreadID: "thread", TurnID: "turn", RunID: "run", Type: EntryToolCall, Message: session.Message{Role: session.Assistant, ToolCallID: "call", ToolName: "web_search", Activity: activity}}, AppendOptions{})
			if err != nil {
				t.Fatal(err)
			}
			page, err := repo.ReadNodePage(ctx, ReadingPageOptions{ThreadID: "thread", Parent: member.NodeKey{Kind: "process", ID: "turn"}, Limit: 1}, func(PathMetadata, bool) []string { return nil })
			if err != nil || len(page.Nodes) != 1 {
				t.Fatalf("page: %+v %v", page.Nodes, err)
			}
			detail := page.Nodes[0].Detail
			heading := ReadingWebSearch{}
			if detail.WebSearch != nil {
				heading = *detail.WebSearch
			}
			if detail.TargetURL != test.target || heading.Pattern != test.pattern || heading.Query != test.query || (heading.SourceCount != nil) != test.emptySources || heading.SourceCount != nil && *heading.SourceCount != 0 {
				t.Fatalf("heading=%+v target=%q", heading, detail.TargetURL)
			}
		})
	}
}

func TestReadingWebFetchTitleKeepsRequestedTarget(t *testing.T) {
	repo, _ := newTestMemberRepo(t)
	ctx := t.Context()
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "weather"}); err != nil {
		t.Fatal(err)
	}
	const target = "https://api.open-meteo.com/v1/forecast"
	activity := &tools.ActivityPresentation{Label: "Web fetch · " + target, Renderer: tools.ActivityRendererWebFetch, Payload: tools.WebFetchActivityPayload{URL: target + "?latitude=28.20", FinalURL: "https://other.test/redirect"}}
	if _, err := repo.Append(ctx, Entry{ThreadID: "weather", TurnID: "turn", RunID: "run", Type: EntryToolCall, Message: session.Message{Role: session.Assistant, ToolCallID: "forecast", ToolName: "web_fetch", Activity: activity}}, AppendOptions{}); err != nil {
		t.Fatal(err)
	}
	page, err := repo.ReadNodePage(ctx, ReadingPageOptions{ThreadID: "weather", Parent: member.NodeKey{Kind: "process", ID: "turn"}, Limit: 1}, func(PathMetadata, bool) []string { return nil })
	if err != nil || len(page.Nodes) != 1 || len(page.Entries) != 0 {
		t.Fatalf("weather tool title page: %+v, %v", page, err)
	}
	var heading struct {
		TargetURL string `json:"target_url"`
	}
	if err := json.Unmarshal(page.Nodes[0].Summary, &heading); err != nil || heading.TargetURL != target {
		t.Fatalf("requested heading target = %q, want %q (%v)", heading.TargetURL, target, err)
	}
}

func TestPatchHeadingUsesConfirmedTotalsAndFirstHunk(t *testing.T) {
	repo, _ := newTestMemberRepo(t)
	ctx := t.Context()
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "edit"}); err != nil {
		t.Fatal(err)
	}
	mutations := tools.FileMutationActivityPayloads{{DisplayName: "App.tsx", ChangeType: "update", Additions: 95, Deletions: 104, UnifiedDiff: "--- a/App.tsx\n+++ b/App.tsx\n@@ -13322,104 +13322,95 @@\n" + strings.Repeat("-detail\n", 950)}}
	activity := &tools.ActivityPresentation{Label: "Apply patch", Renderer: tools.ActivityRendererPatch, Payload: tools.PatchActivityPayload{FilesChanged: 1, Additions: 13, Deletions: 22, Mutations: &mutations}}
	if _, err := repo.Append(ctx, Entry{ThreadID: "edit", TurnID: "turn", RunID: "run", Type: EntryToolCall, Message: session.Message{Role: session.Assistant, ToolCallID: "edit", ToolName: "patch", ToolArgs: "{}", Activity: &tools.ActivityPresentation{Label: "Apply patch", Renderer: tools.ActivityRendererPatch, Payload: tools.PatchActivityPayload{}}}}, AppendOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Append(ctx, Entry{ThreadID: "edit", TurnID: "turn", RunID: "run", Type: EntryToolResult, Message: session.Message{Role: session.Tool, ToolCallID: "edit", ToolName: "patch", Activity: activity, ToolResult: &session.ToolResultView{Status: "success"}}}, AppendOptions{}); err != nil {
		t.Fatal(err)
	}
	page, err := repo.ReadNodePage(ctx, ReadingPageOptions{ThreadID: "edit", Parent: member.NodeKey{Kind: "process", ID: "turn"}, Limit: 1}, func(PathMetadata, bool) []string { return nil })
	if err != nil || len(page.Nodes) != 1 {
		t.Fatalf("patch page: %+v %v", page.Nodes, err)
	}
	heading, _ := json.Marshal(page.Nodes[0].Detail)
	for _, fact := range []string{`"display_name":"App.tsx"`, `"additions":13`, `"deletions":22`, `"line":13322`} {
		if !strings.Contains(string(heading), fact) {
			t.Fatalf("missing %s: %s", fact, heading)
		}
	}
}

func TestPublishedSequenceUsesCommittedCallStatus(t *testing.T) {
	repo, _ := newTestMemberRepo(t)
	ctx := t.Context()
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "thread"}); err != nil {
		t.Fatal(err)
	}
	appendEntry := func(entry Entry) {
		entry.ThreadID, entry.TurnID, entry.RunID = "thread", "turn", "run"
		if _, err := repo.Append(ctx, entry, AppendOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	appendEntry(Entry{Type: EntryTurnMarker, TurnStatus: TurnStarted})
	for _, id := range []string{"first", "second"} {
		appendEntry(Entry{Type: EntryToolCall, Message: session.Message{Role: session.Assistant, ToolCallID: id, ToolName: "terminal_read", Activity: &tools.ActivityPresentation{Label: id, Renderer: tools.ActivityRendererTerminal, Payload: tools.TerminalActivityPayload{Operation: "read"}}}})
	}
	var hints []ReadingToolHint
	check := func(want ...string) {
		t.Helper()
		page, err := repo.ReadNodePage(ctx, ReadingPageOptions{ThreadID: "thread", Parent: member.NodeKey{Kind: "process", ID: "turn"}, Limit: 1, Before: true, ToolPreviews: hints}, func(PathMetadata, bool) []string { return nil })
		if err != nil || len(page.Nodes) != 1 || len(page.Nodes[0].SequencePreviews) != len(want) {
			t.Fatalf("want %v, got %+v (%v)", want, page.Nodes, err)
		}
		for index, expected := range want {
			preview := page.Nodes[0].SequencePreviews[index]
			if got := preview.Member.ID + "/" + preview.Member.Status; got != expected {
				t.Fatalf("got %q want %q", got, expected)
			}
		}
	}
	check("tool:turn:second/running", "tool:turn:first/running")
	for _, id := range []string{"second", "first"} {
		appendEntry(Entry{Type: EntryToolResult, Message: session.Message{Role: session.Tool, ToolCallID: id, ToolName: "terminal_read", ToolResult: &session.ToolResultView{Status: "success"}}})
		if id == "second" {
			check("tool:turn:first/running")
		}
	}
	check("tool:turn:first/success")
	hints = []ReadingToolHint{{ID: "tool:turn:first", Run: "run", At: 1}}
	check("tool:turn:first/success")
}

func TestReadingSequencePreviewSurvivesNoopCompaction(t *testing.T) {
	repo, _ := newTestMemberRepo(t)
	ctx := t.Context()
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "thread"}); err != nil {
		t.Fatal(err)
	}
	appendEntry := func(entry Entry) {
		t.Helper()
		entry.ThreadID, entry.TurnID, entry.RunID = "thread", "turn", "run"
		if _, err := repo.Append(ctx, entry, AppendOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	appendEntry(Entry{Type: EntryTurnMarker, TurnStatus: TurnStarted})
	for _, id := range []string{"first", "second"} {
		appendEntry(Entry{Type: EntryToolCall, Message: session.Message{Role: session.Assistant, ToolCallID: id, ToolName: "terminal_read"}})
		appendEntry(Entry{Type: EntryToolResult, Message: session.Message{Role: session.Tool, ToolCallID: id, ToolName: "terminal_read", ToolResult: &session.ToolResultView{Status: "success"}}})
	}
	read := func(limit int, wantPreview bool) []ReadingPageNode {
		t.Helper()
		page, err := repo.ReadNodePage(ctx, ReadingPageOptions{ThreadID: "thread", Parent: member.NodeKey{Kind: "process", ID: "turn"}, Limit: limit}, func(PathMetadata, bool) []string { return nil })
		if err != nil || len(page.Nodes) == 0 || page.Nodes[0].Kind != "sequence" || page.Nodes[0].ToolCount != 2 {
			t.Fatalf("sequence: %+v (%v)", page.Nodes, err)
		}
		previews := page.Nodes[0].SequencePreviews
		if wantPreview {
			if len(previews) != 1 || previews[0].Member.ID != "tool:turn:second" || previews[0].Member.Status != "success" {
				t.Fatalf("expected latest completed tool, got %+v", previews)
			}
		} else if len(previews) != 0 {
			t.Fatalf("stale preview: %+v", previews)
		}
		return page.Nodes
	}
	compact := func(operation, phase, status string) {
		t.Helper()
		entry, err := NewThreadContextCompactionEntry(ThreadContextCompaction{ThreadID: "thread", TurnID: "turn", RunID: "run", Phase: phase, Status: status, RequestID: operation, OperationID: operation, Trigger: "pre_request"})
		if err != nil {
			t.Fatal(err)
		}
		appendEntry(entry)
	}
	read(1, true)
	compact("auto", "noop", "noop")
	compact("next", "noop", "noop")
	nodes := read(10, true)
	if len(nodes) != 3 || nodes[1].Compaction == nil || nodes[1].Compaction.Status != "noop" || nodes[2].ID != "next" {
		t.Fatalf("missing compaction facts: %+v", nodes)
	}
	read(1, true)
	compact("active", "start", "running")
	read(1, false)
	compact("active", "noop", "noop")
	read(1, true)
	appendEntry(Entry{Type: EntryAssistantMessage, Message: session.Message{Role: session.Assistant, Content: "Progress", ContentSourceID: "progress"}})
	read(1, false)
}

func TestReadingGoalResolvesItsInvocationOutsideThePage(t *testing.T) {
	repo, _ := newTestMemberRepo(t)
	ctx := t.Context()
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "goals"}); err != nil {
		t.Fatal(err)
	}
	activity := &tools.ActivityPresentation{Label: "Set goal", Renderer: tools.ActivityRendererStructured, Payload: tools.StructuredActivityPayload{Operation: "set", Goal: &tools.GoalActivity{Operation: "set", Version: 0, Applied: true, Text: "Finish"}}}
	if _, err := repo.Append(ctx, Entry{ThreadID: "goals", TurnID: "turn", RunID: "run", Type: EntryToolCall, Message: session.Message{Role: session.Assistant, ToolCallID: "call", ToolName: "goal", Activity: activity}}, AppendOptions{}); err != nil {
		t.Fatal(err)
	}
	change, err := json.Marshal(GoalChange{State: session.GoalState{Version: 1, Status: "active", Actor: "model", Text: "Finish"}, Operation: "set"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Append(ctx, Entry{ThreadID: "goals", TurnID: "turn", RunID: "run", Type: EntryGoal, RequestKey: "model:run:call", Payload: change}, AppendOptions{ID: "mutation"}); err != nil {
		t.Fatal(err)
	}
	read := func() ReadingPage {
		t.Helper()
		page, err := repo.ReadNodePage(ctx, ReadingPageOptions{ThreadID: "goals", Parent: member.NodeKey{Kind: "process", ID: "turn"}, Limit: 1, Before: true}, func(PathMetadata, bool) []string { return nil })
		if err != nil || len(page.Nodes) != 1 || page.Nodes[0].ID != "mutation" {
			t.Fatalf("goal page: %+v, %v", page.Nodes, err)
		}
		return page
	}
	if pending := read(); pending.Nodes[0].SourceToolItemID != "" {
		t.Fatal("pending goal has a confirmed result")
	}
	if _, err := repo.Append(ctx, Entry{ThreadID: "goals", TurnID: "turn", RunID: "run", Type: EntryToolResult, Message: session.Message{Role: session.Tool, ToolName: "goal", ToolCallID: "call", ToolResult: &session.ToolResultView{Status: "success"}, Activity: activity}}, AppendOptions{}); err != nil {
		t.Fatal(err)
	}
	page := read()
	if err != nil || len(page.Nodes) != 1 || page.Nodes[0].ID != "mutation" || page.Nodes[0].SourceToolItemID != "tool:turn:call" {
		t.Fatalf("goal source: %+v, %v", page.Nodes, err)
	}
}

func TestLongToolHeadingDoesNotPreventPublication(t *testing.T) {
	for _, description := range []string{strings.Repeat("🌸", 500), strings.Repeat(" ", 64000) + strings.Repeat("<&>", 166) + strings.Repeat(" ", 64000)} {
		repo, _ := newTestMemberRepo(t)
		ctx := t.Context()
		if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "thread"}); err != nil {
			t.Fatal(err)
		}
		activity := &tools.ActivityPresentation{Label: "Inspect", Description: description, Renderer: tools.ActivityRendererStructured, Payload: tools.StructuredActivityPayload{Operation: "inspect"}}
		if _, err := repo.Append(ctx, Entry{ThreadID: "thread", TurnID: "turn", RunID: "run", Type: EntryToolCall, Message: session.Message{Role: session.Assistant, ToolCallID: "call", ToolName: "inspect", Activity: activity}}, AppendOptions{}); err != nil {
			t.Fatal(err)
		}
		page, err := repo.ReadNodePage(ctx, ReadingPageOptions{ThreadID: "thread", Parent: member.NodeKey{Kind: "process", ID: "turn"}, Limit: 40}, func(PathMetadata, bool) []string { return nil })
		if err != nil || len(page.Nodes) != 1 {
			t.Fatal("missing tool", err)
		}
		heading := page.Nodes[0].Detail.Description
		if heading != strings.TrimSpace(description) || page.Nodes[0].Detail.Label != "Inspect" {
			t.Fatalf("invalid heading of %d bytes", len(heading))
		}
	}
}

func TestMemberPageDoesNotWaitForAnotherReadingSnapshot(t *testing.T) {
	repo, _ := newTestMemberRepo(t)
	ctx := t.Context()
	for _, thread := range []string{"export", "reader"} {
		if _, err := repo.CreateThread(ctx, ThreadMeta{ID: thread}); err != nil {
			t.Fatal(err)
		}
		if _, err := repo.Append(ctx, Entry{ThreadID: thread, Type: EntryUserMessage, Message: session.Message{Role: session.User, Content: "question"}}, AppendOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	entered, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- repo.canonicalThreadView(ctx, "export", func(spi.ReadTx, ThreadMeta) error { close(entered); <-release; return nil }, nil)
	}()
	<-entered
	defer func() {
		close(release)
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	readCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	read := make(chan error, 1)
	go func() {
		_, err := repo.ReadNodePage(readCtx, ReadingPageOptions{ThreadID: "reader", Limit: 1}, func(PathMetadata, bool) []string { return []string{"content"} })
		read <- err
	}()
	select {
	case err := <-read:
		if err != nil {
			t.Fatal(err)
		}
	case <-readCtx.Done():
		t.Fatal("independent reading snapshot blocked by export")
	}
}

func TestMemberReadingPageAtPublishedGeneration(t *testing.T) {
	repo, _ := newTestMemberRepo(t)
	ctx := t.Context()
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "thread"}); err != nil {
		t.Fatal(err)
	}
	appendMessage := func(content string) Entry {
		t.Helper()
		entry, err := repo.Append(ctx, Entry{ThreadID: "thread", Type: EntryUserMessage, Message: session.Message{Role: session.User, Content: content}}, AppendOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return entry
	}
	first := appendMessage("first page, complete")
	second := appendMessage(strings.Repeat("large ", 2048))
	input := ReadingPageOptions{ThreadID: "thread", Limit: 1}
	fields := func(source PathMetadata, _ bool) []string { return []string{"content"} }
	page, err := repo.ReadNodePage(ctx, input, fields)
	if err != nil || len(page.Nodes) != 1 || !page.HasMore || page.Nodes[0].ID != first.ID || page.Generation < 1 || len(page.Entries) != 0 || page.Nodes[0].Text == nil || page.Nodes[0].Text.Text != first.Message.Content {
		t.Fatalf("first page: %+v, %v", page, err)
	}
	appendMessage("new append")
	input.Anchor, input.Generation = &member.NodeKey{Kind: "item", ID: first.ID}, page.Generation
	page, err = repo.ReadNodePage(ctx, input, fields)
	if err != nil || len(page.Nodes) != 1 || !page.HasMore || page.Nodes[0].ID != second.ID || len(page.Entries) != 0 || page.Nodes[0].Text == nil || page.Nodes[0].Text.Text != "" || page.Nodes[0].Text.Bytes != len(second.Message.Content) {
		t.Fatalf("continuation: %+v, %v", page, err)
	}
	if err := repo.prepareMemberQuery(ctx, "thread", true); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.ReadNodePage(ctx, input, fields); !errors.Is(err, spi.ErrConflict) {
		t.Fatalf("stale generation: %v", err)
	}
}

func TestMemberReadingTurnOutcomeMatchesAfterRebuild(t *testing.T) {
	repo, _ := newTestMemberRepo(t)
	ctx := t.Context()
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "history"}); err != nil {
		t.Fatal(err)
	}
	start := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	appendEntry := func(entry Entry, second int) {
		t.Helper()
		entry.ThreadID = "history"
		entry.TurnID = "turn"
		entry.RunID = "execution"
		if entry.Metadata == nil {
			entry.Metadata = map[string]string{}
		}
		entry.Metadata[OccurrenceTimeMetadataKey] = start.Add(time.Duration(second) * time.Second).Format(time.RFC3339Nano)
		if _, err := repo.Append(ctx, entry, AppendOptions{ID: entry.ID}); err != nil {
			t.Fatal(err)
		}
	}
	appendEntry(Entry{ID: "start", Type: EntryTurnMarker, TurnStatus: TurnStarted}, 0)
	appendEntry(Entry{ID: "prompt", Type: EntryUserMessage, Message: session.Message{Role: session.User, Content: "history"}}, 1)
	read := func() ReadingTurn {
		t.Helper()
		page, err := repo.ReadNodePage(ctx, ReadingPageOptions{ThreadID: "history", Limit: 40}, func(PathMetadata, bool) []string { return nil })
		if err != nil {
			t.Fatal(err)
		}
		return page.Turns["turn"]
	}
	if turn := read(); turn.Status != "running" || !turn.Ended.IsZero() {
		t.Fatal("unsealed turn", turn)
	}
	appendEntry(Entry{ID: "abort", Type: EntryTurnMarker, TurnStatus: TurnAborted, Metadata: map[string]string{"recoverable": "true", "failure_reason": "connection lost"}}, 70)
	for _, rebuild := range []bool{false, true} {
		if rebuild {
			if err := repo.prepareMemberQuery(ctx, "history", true); err != nil {
				t.Fatal(err)
			}
		}
		turn := read()
		if turn.Status != "interrupted" || !turn.Diagnostic || turn.Run != "execution" || !turn.Started.Equal(start) || turn.Ended.Sub(turn.Started) != 70*time.Second || turn.WaitingMS != 0 {
			t.Fatalf("rebuilt=%t facts=%+v", rebuild, turn)
		}
	}
}

func TestReadingTurnRetainsExactStopSource(t *testing.T) {
	for _, source := range []string{"user_stop", "runtime_shutdown", "snapshot_restore", "thread_delete", "execution_context", ""} {
		t.Run(source, func(t *testing.T) {
			turn := ReadingTurn{}
			observe := func(kind EntryType, marker TurnMarkerStatus, run string, metadata map[string]string) {
				t.Helper()
				entry := Entry{ID: string(kind), ThreadID: "thread", TurnID: "turn", RunID: run, Type: kind, TurnStatus: marker, CreatedAt: time.Now().UTC(), Metadata: metadata}
				if err := turn.observe(nil, entry, func(time.Time, time.Time) (int64, error) { return 0, nil }); err != nil {
					t.Fatal(err)
				}
			}
			check := func(want string) {
				raw, err := json.Marshal(turn)
				var view struct {
					Source string `json:"cancellation_source"`
				}
				if err != nil || json.Unmarshal(raw, &view) != nil || view.Source != want {
					t.Fatalf("expected %q: %s", want, raw)
				}
			}
			observe(EntryTurnMarker, TurnStarted, "a", nil)
			observe(EntryCancelRequested, "", "a", map[string]string{"cancellation_source": source, "cancellation_mode": "immediate"})
			observe(EntryTurnMarker, TurnAborted, "a", map[string]string{"outcome": "cancelled"})
			check(source)
			observe(EntryTurnMarker, TurnStarted, "b", nil)
			check("")
		})
	}
}

func TestReadingCompactionProjectsFrozenPressure(t *testing.T) {
	repo, path := newTestMemberRepo(t)
	ctx := t.Context()
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "thread"}); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.AcceptTurn(ctx, AcceptTurnRequest{ThreadID: "thread", TurnID: "turn", RunID: "run", LogicalRequestID: "request", RequestFingerprint: "accepted", InputRequestFingerprint: "text", Input: session.Message{Role: session.User, Content: "hello"}}); err != nil {
		t.Fatal(err)
	}
	pressure := config.ContextPressure{ProjectedInputTokens: 290948, ContextWindowTokens: 322700, ThresholdTokens: 290430, RequestSafeLimit: 319472, CompactionNeeded: true, Source: config.PressureSourceUsageAnchoredDelta}
	before := observation.CompactionRequestSnapshot{Pressure: pressure, CalibrationRequestID: "measured", PayloadFingerprint: "before", Provider: "model-provider", Model: "model", Estimate: config.RequestEstimate{Source: "fixture", Method: "estimate"}}
	before.ProviderInput = &observation.CompactionProviderInput{Tokens: 287800, Scope: "provider_execution"}
	decision := &observation.CompactionDecision{Pressure: pressure, Before: &before}
	lifecycle := ThreadContextCompaction{ThreadID: "thread", TurnID: "turn", RunID: "run", OperationID: "operation", RequestID: "compact", Phase: "start", Status: "running", Trigger: "pre_request", Reason: "threshold", TokensBefore: 149959, Decision: decision}
	appendLifecycle := func() {
		t.Helper()
		entry, err := NewThreadContextCompactionEntry(lifecycle)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := repo.Append(ctx, entry, AppendOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	read := func() *ReadingCompaction {
		t.Helper()
		page, err := repo.ReadNodePage(ctx, ReadingPageOptions{ThreadID: "thread", Parent: member.NodeKey{Kind: "process", ID: "turn"}, Limit: 10}, func(PathMetadata, bool) []string { return nil })
		if err != nil || len(page.Nodes) == 0 || page.Nodes[0].Compaction == nil {
			t.Fatalf("read compaction: %+v, %v", page.Nodes, err)
		}
		return page.Nodes[0].Compaction
	}
	appendLifecycle()
	opening, err := repo.ReadNodePage(ctx, ReadingPageOptions{ThreadID: "thread", Before: true, Open: true, Limit: 10}, func(PathMetadata, bool) []string { return nil })
	if err != nil || opening.Header == nil || opening.Header.Compaction == nil || opening.Header.Compaction.Pressure == nil || *opening.Header.Compaction.Pressure != pressure {
		t.Fatalf("opening compaction: %+v, %v", opening.Header, err)
	}
	if got := read(); got.Pressure == nil || *got.Pressure != pressure || got.AfterPressure != nil || got.Trigger != "pre_request" || got.Reason != "threshold" {
		t.Fatalf("running compaction: %+v", got)
	}
	after := before
	after.CalibrationRequestID, after.PayloadFingerprint = "", "after"
	after.Pressure.ProjectedInputTokens, after.Pressure.CompactionNeeded, after.Pressure.Source = 48408, false, config.PressureSourceFullRequestEstimate
	decision.After = &after
	lifecycle.Phase, lifecycle.Status, lifecycle.TokensAfterEstimate = "complete", "compacted", 33754
	appendLifecycle()
	if err := repo.backend.Close(); err != nil {
		t.Fatal(err)
	}
	repo, _ = openDiskMemberRepo(t, path, false)
	if got := read(); got.Pressure == nil || *got.Pressure != pressure || got.AfterPressure == nil || *got.AfterPressure != after.Pressure || got.ProviderInput == nil || *got.ProviderInput != *before.ProviderInput || got.TokensBefore != 149959 || got.TokensAfterEstimate != 33754 {
		t.Fatalf("completed compaction: %+v", got)
	}
}

func TestReadingCompactionKeepsItsOriginalPosition(t *testing.T) {
	repo, _ := newTestMemberRepo(t)
	ctx := t.Context()
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "thread"}); err != nil {
		t.Fatal(err)
	}
	appendEntry := func(entry Entry, id string) {
		t.Helper()
		entry.ThreadID, entry.TurnID, entry.RunID = "thread", "turn", "run"
		if _, err := repo.Append(ctx, entry, AppendOptions{ID: id}); err != nil {
			t.Fatal(err)
		}
	}
	compaction, err := NewThreadContextCompactionEntry(ThreadContextCompaction{ThreadID: "thread", TurnID: "turn", RunID: "run", OperationID: "operation", RequestID: "request", Phase: "start", Status: "running"})
	if err != nil {
		t.Fatal(err)
	}
	appendEntry(Entry{Type: EntryTurnMarker, TurnStatus: TurnStarted}, "start")
	appendEntry(Entry{Type: EntryUserMessage, Message: session.Message{Role: session.User, Content: "prompt"}}, "prompt")
	appendEntry(compaction, "compaction-start")
	appendEntry(Entry{Type: EntryAssistantMessage, Message: session.Message{Role: session.Assistant, Content: "answer", ContentSourceID: "answer"}}, "last-message")
	read := func(status string) {
		t.Helper()
		page, err := repo.ReadNodePage(ctx, ReadingPageOptions{ThreadID: "thread", Limit: 40}, func(PathMetadata, bool) []string { return nil })
		if err != nil || len(page.Nodes) != 2 || page.Nodes[0].ID != "prompt" || page.Nodes[1].Kind != "process" || page.Nodes[1].ID != "turn" || len(page.Entries) != 0 {
			t.Fatalf("%s: %+v, %v", status, page.Nodes, err)
		}
		page, err = repo.ReadNodePage(ctx, ReadingPageOptions{ThreadID: "thread", Parent: member.NodeKey{Kind: "process", ID: "turn"}, Limit: 40}, func(PathMetadata, bool) []string { return nil })
		if err != nil || len(page.Nodes) != 2 || page.Nodes[0].ID != "operation" || page.Nodes[0].Compaction == nil || page.Nodes[0].Compaction.Status != status || page.Nodes[1].ID != "answer" {
			t.Fatalf("turn compaction %s: %+v, %v", status, page.Nodes, err)
		}
	}
	read("running")
	appendEntry(Entry{Type: EntryTurnMarker, TurnStatus: TurnCompleted}, "end")
	read("failed")
	if err := repo.prepareMemberQuery(ctx, "thread", true); err != nil {
		t.Fatal(err)
	}
	read("failed")
}

func TestMemberReadingIntermediateOwnership(t *testing.T) {
	repo, _ := newTestMemberRepo(t)
	ctx := t.Context()
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "thread"}); err != nil {
		t.Fatal(err)
	}
	appendEntry := func(entry Entry, run string) {
		t.Helper()
		entry.ThreadID, entry.TurnID, entry.RunID = "thread", "turn", run
		if _, err := repo.Append(ctx, entry, AppendOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	appendEntry(Entry{ID: "start", Type: EntryTurnMarker, TurnStatus: TurnStarted, Metadata: map[string]string{ResponseSegmentsMetadataKey: "1"}}, "run")
	appendEntry(Entry{ID: "question", Type: EntryUserMessage, Message: session.Message{Role: session.User, Content: "request"}}, "run")
	assistant := func(id string, run string) {
		appendEntry(Entry{ID: id, Type: EntryAssistantMessage, Message: session.Message{Role: session.Assistant, Content: id}}, run)
	}
	assistant("intermediate", "run")
	appendEntry(Entry{ID: "follow-up", Type: EntryUserMessage, Message: session.Message{Role: session.User, Content: "one more thing"}}, "run")
	assistant("other-run", "another")
	appendEntry(Entry{ID: "call", Type: EntryToolCall, Message: session.Message{Role: session.Assistant, ToolName: "inspect", ToolCallID: "call"}}, "run")
	assistant("answer", "run")
	assistant("answer-tail", "run")
	for _, refs := range []string{`["other-run"]`, `["intermediate"]`, `["follow-up"]`, `["answer-tail","answer"]`} {
		_, err := repo.Append(ctx, Entry{ThreadID: "thread", TurnID: "turn", RunID: "run", Type: EntryTurnMarker, TurnStatus: TurnCompleted, Metadata: map[string]string{FinalResponseEntriesMetadataKey: refs}}, AppendOptions{})
		if !errors.Is(err, ErrFinalResponseOwnership) {
			t.Fatalf("accepted invalid final response %s: %v", refs, err)
		}
	}
	appendEntry(Entry{ID: "end", Type: EntryTurnMarker, TurnStatus: TurnCompleted, Metadata: map[string]string{FinalResponseEntriesMetadataKey: `["answer","answer-tail"]`}}, "run")
	for _, rebuild := range []bool{false, true} {
		if rebuild {
			if err := repo.prepareMemberQuery(ctx, "thread", true); err != nil {
				t.Fatal(err)
			}
		}
		input := ReadingPageOptions{ThreadID: "thread", Limit: 40}
		fields := func(source PathMetadata, _ bool) []string {
			if len(source.Bodies) > 0 {
				return []string{"content"}
			}
			return nil
		}
		page, err := repo.ReadNodePage(ctx, input, fields)
		if err != nil {
			t.Fatal(err)
		}
		if len(page.Nodes) != 4 || page.Nodes[0].ID != "question" || page.Nodes[1].NodeKey != (member.NodeKey{Kind: "process", ID: "turn"}) || page.Nodes[2].ID != "assistant:entry:answer" || page.Nodes[3].ID != "assistant:entry:answer-tail" || len(page.Entries) != 0 {
			t.Fatalf("rebuilt=%t: roots %+v", rebuild, page.Nodes)
		}
		input.Parent = page.Nodes[1].NodeKey
		child, err := repo.ReadNodePage(ctx, input, fields)
		if err != nil || len(child.Nodes) != 4 || child.Nodes[0].Text == nil || child.Nodes[0].Text.Text != "intermediate" || child.Nodes[1].ID != "follow-up" || child.Nodes[2].Run != "another" || child.Nodes[3].Role != "tool" || len(child.Entries) != 0 {
			t.Fatal("confirmed intermediate", child, err)
		}
		if boundary := page.Turns["turn"].BoundaryDepth; boundary == 0 || page.Nodes[2].FinalDepth != boundary || page.Nodes[3].FinalDepth != boundary || child.Nodes[2].FinalDepth != 0 {
			t.Fatalf("final boundary %d: %+v", boundary, child.Nodes)
		}
	}
}
