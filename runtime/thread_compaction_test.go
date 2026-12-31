package runtime

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/floegence/floret/v7/config"
	"github.com/floegence/floret/v7/florettest"
	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/sessiontree"
	"github.com/floegence/floret/v7/provider"
	"github.com/floegence/floret/v7/storage"
	"github.com/floegence/floret/v7/threadquery"
	"github.com/floegence/floret/v7/tools"
)

func TestIndependentThreadCompactionEmptyHistoryNeverCallsProvider(t *testing.T) {
	gateway := florettest.NewScriptedGateway(provider.Identity{Provider: "test", Model: "compact", StateCompatibilityKey: "test:compact"}, provider.Capabilities{Reasoning: provider.ReasoningUnsupported})
	agent, err := testAgent(gateway)
	if err != nil {
		t.Fatal(err)
	}
	_, service := testThreadServiceWithAgent(t, agent)
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create"})
	if err != nil {
		t.Fatal(err)
	}
	compactor := service.(ThreadContextCompactor)
	accepted, err := compactor.CompactContext(t.Context(), CompactContextInput{ThreadID: created.ThreadID, RequestKey: "compact"})
	if err != nil {
		t.Fatal(err)
	}
	if accepted.TurnKind != TurnKindContextCompaction || accepted.Activity != ThreadActivityActive || len(accepted.Items) != 0 {
		t.Fatalf("admission=%+v", accepted)
	}
	terminal := waitThreadView(t, service, created.ThreadID, func(v ThreadView) bool { return v.Activity == ThreadActivityIdle && v.LastOutcome != nil })
	if *terminal.LastOutcome != TurnOutcomeCompleted || terminal.Failure != nil || len(terminal.Items) != 0 {
		t.Fatalf("compaction=%+v", terminal)
	}
	if got := len(gateway.Requests()); got != 0 {
		t.Fatalf("provider requests=%d, want 0", got)
	}
	snapshot, err := service.(ThreadContextReader).Context(t.Context(), created.ThreadID)
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.Compactions) != 1 || snapshot.Compactions[0].Status != "noop" || snapshot.Compactions[0].AfterItemID != "" {
		t.Fatalf("snapshot=%+v", snapshot)
	}
	replay, err := compactor.CompactContext(context.Background(), CompactContextInput{ThreadID: created.ThreadID, RequestKey: "compact"})
	if err != nil || replay.TurnID != terminal.TurnID {
		t.Fatalf("replay=%+v err=%v", replay, err)
	}
	if _, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, RequestKey: "compact", Input: UserInput{Text: "hello"}}); !errors.Is(err, ErrRequestConflict) {
		t.Fatalf("cross-kind replay=%v", err)
	}
	if _, err := service.Retry(t.Context(), RetryInput{ThreadID: created.ThreadID, SourceTurnID: terminal.TurnID, RequestKey: "retry"}); !errors.Is(err, ErrNoRetryTarget) {
		t.Fatalf("retry=%v", err)
	}
}

type resumeCompactionGateway struct{ *florettest.ScriptedGateway }

func (g resumeCompactionGateway) Prepare(ctx context.Context, req provider.Request) (provider.PreparedRequest, error) {
	// Only the uncompressed request containing the interaction answer is over budget.
	var history, answer bool
	for _, m := range req.Messages {
		history = history || strings.Contains(m.Text, "Earlier work. Earlier work.")
		answer = answer || m.ToolResult != nil && m.ToolResult.ToolName == "ask_user"
	}
	tokens := int64(1000)
	if history && answer && len(req.Tools) != 0 {
		tokens = 300000
	}
	return (&outputBudgetGateway{ScriptedGateway: g.ScriptedGateway, tokens: tokens}).Prepare(ctx, req)
}

func TestAutomaticCompactionAfterInputResume(t *testing.T) {
	gateway := florettest.NewScriptedGateway(provider.Identity{Provider: "test", Model: "compact", StateCompatibilityKey: "test:compact"}, provider.Capabilities{Reasoning: provider.ReasoningUnsupported},
		compactionTestStep("History acknowledged."), florettest.Step{Events: []provider.Event{
			{Type: provider.EventToolCalls, ToolCalls: []provider.ToolCall{{ID: "ask-1", Name: "ask_user", Args: `{"reason_code":"missing_external_input","required_from_user":["q"],"evidence_refs":[],"questions":[{"id":"q","header":"Question","question":"Which target?","response_mode":"write","is_secret":false}]}`}}},
			{Type: provider.EventDone, Reason: "tool_calls"},
		}}, compactionTestStep("Earlier work is complete."), compactionTestStep("Continued with target blue."))
	host, err := Open(t.Context(), Options{Storage: storage.SQLite(filepath.Join(t.TempDir(), "threads.sqlite"))})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = host.Shutdown(context.Background()) })
	agent := compactionTestAgent(t, resumeCompactionGateway{gateway})
	service, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
	if err != nil {
		t.Fatal(err)
	}
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create"})
	if err != nil {
		t.Fatal(err)
	}
	id := created.ThreadID
	if _, err = service.Send(t.Context(), SendInput{ThreadID: id, RequestKey: "seed", Input: UserInput{Text: strings.Repeat("Earlier work. ", 2800)}}); err != nil {
		t.Fatal(err)
	}
	waitThreadView(t, service, id, func(v ThreadView) bool { return v.Activity == ThreadActivityIdle && v.LastOutcome != nil })
	turn, err := service.Send(t.Context(), SendInput{ThreadID: id, RequestKey: "ask", Input: UserInput{Text: "Ask me which target to use."}})
	if err != nil {
		t.Fatal(err)
	}
	waiting := waitThreadView(t, service, id, func(v ThreadView) bool { return len(v.Interactions) == 1 && !v.Interactions[0].Resolved })
	if _, err = service.Respond(t.Context(), RespondInput{ThreadID: id, InteractionID: waiting.Interactions[0].ID, Answers: []InteractionAnswer{{Input: map[string]string{"q": "blue"}}}, RequestKey: "answer"}); err != nil {
		t.Fatal(err)
	}
	done := waitThreadView(t, service, id, func(v ThreadView) bool {
		return v.TurnID == turn.TurnID && v.Activity == ThreadActivityIdle && v.LastOutcome != nil
	})
	if done.Failure != nil || *done.LastOutcome != TurnOutcomeCompleted {
		t.Fatalf("resumed turn: outcome=%v failure=%+v", *done.LastOutcome, done.Failure)
	}
	snapshot, err := service.(ThreadContextReader).Context(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.Compactions) != 1 || snapshot.Compactions[0].Status != "compacted" || snapshot.Compactions[0].RunID == turn.RunID || snapshot.Compactions[0].TurnID != turn.TurnID {
		t.Fatalf("resumed compaction: %+v", snapshot.Compactions)
	}
	requests := gateway.Requests()
	if len(requests) != 4 || len(requests[2].Tools) != 0 {
		t.Fatalf("expected one summary and a continuation, got %d requests", len(requests))
	}
	var summary, answer bool
	for _, message := range requests[3].Messages {
		summary = summary || strings.Contains(message.Text, "Earlier work is complete.")
		answer = answer || message.ToolResult != nil && strings.Contains(message.ToolResult.Text, `"q":"blue"`)
	}
	if !summary || !answer {
		t.Fatalf("continuation lost summary (%v) or answer (%v)", summary, answer)
	}
}

func compactionTestStep(text string) florettest.Step {
	return florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: text}, {Type: provider.EventDone, ResponseState: &provider.State{Kind: "test", ID: "continuation"}, Usage: provider.Usage{InputTokens: 9000, OutputTokens: 10, Available: true}}}}
}

func compactionTestAgent(t *testing.T, gateway provider.Gateway, options ...AgentOption) *Agent {
	t.Helper()
	agent, err := NewAgent(config.AgentConfig{Profile: config.AgentProfile{ID: "compact", Name: "Compact"}, SystemPrompt: "Follow the task.", Context: config.ContextPolicy{
		ContextWindowTokens: 256000, CompactedContextTargetTokens: 2000, RecentTailTokens: 100, RecentUserTokens: 100, ReservedSummaryTokens: 1000,
	}}, gateway, options...)
	if err != nil {
		t.Fatal(err)
	}
	return agent
}

func seedCompactionHistory(t *testing.T, service ThreadService, threadID identity.ThreadID) ThreadView {
	t.Helper()
	var view ThreadView
	for i := 0; i < 3; i++ {
		text := strings.Repeat("historical context filler ", 500)
		if i == 0 {
			text = "Earliest fact: launch code is CERULEAN-739. " + text
		}
		admission, err := service.Send(t.Context(), SendInput{ThreadID: threadID, RequestKey: RequestKey(fmt.Sprintf("seed-%d", i)), Input: UserInput{Text: text, Context: []MessageContextItem{{Kind: "runtime", Title: "Working directory", Text: "/work/first"}}}})
		if err != nil {
			t.Fatal(err)
		}
		view = waitThreadView(t, service, threadID, func(v ThreadView) bool {
			return v.TurnID == admission.TurnID && v.Activity == ThreadActivityIdle && v.LastOutcome != nil
		})
		if view.Failure != nil {
			t.Fatal(view.Failure)
		}
	}
	return view
}

func TestIndependentThreadCompactionInstallsOnceAndInvalidatesContinuation(t *testing.T) {
	t.Run("sqlite", func(t *testing.T) { testCompactionHistory(t, storage.SQLite) })
	t.Run("thread_sqlite", func(t *testing.T) { testCompactionHistory(t, storage.ThreadSQLite) })
}
func testCompactionHistory(t *testing.T, source func(string) storage.Source) {
	followStep := compactionTestStep("CERULEAN-739")
	followStep.Events = append(followStep.Events, provider.Event{Type: provider.EventDone})
	followStep.Events[1] = provider.Event{Type: provider.EventUsage, Usage: provider.Usage{InputTokens: 500, InputTokensReported: true, CacheReadTokensReported: true, CacheWriteTokens: 3, OutputTokens: 5, OutputTokensReported: true, TotalTokens: 508, TotalTokensReported: true, Available: true}}
	gateway := florettest.NewScriptedGateway(provider.Identity{Provider: "test", Model: "compact", StateCompatibilityKey: "test:compact"}, provider.Capabilities{Reasoning: provider.ReasoningUnsupported},
		compactionTestStep("Seed acknowledged."), compactionTestStep("Seed acknowledged."), compactionTestStep("Seed acknowledged."), compactionTestStep("The launch code is CERULEAN-739. Work in /work/first. All previous filler was acknowledged."), followStep, compactionTestStep("Another response."))
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "threads.sqlite")
	open := func() (*Host, ThreadService) {
		host, err := Open(t.Context(), Options{Storage: source(path)})
		if err != nil {
			t.Fatal(err)
		}
		service, err := host.ThreadService(AgentFactoryFunc(func(_ context.Context, req AgentRequest) (*Agent, error) {
			if req.TurnKind == TurnKindContextCompaction && (req.Input.Text != "" || len(req.Input.Context) != 0) {
				t.Error("compaction factory received fabricated input")
			}
			return compactionTestAgent(t, gateway), nil
		}))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = host.Shutdown(context.Background()) })
		return host, service
	}
	host, service := open()
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create"})
	if err != nil {
		t.Fatal(err)
	}
	before := seedCompactionHistory(t, service, created.ThreadID)
	oldState, err := host.store.repo.(sessiontree.ProviderStateReader).ProviderState(t.Context(), created.ThreadID.String())
	if err != nil || oldState.State.ID == "" {
		t.Fatalf("missing initial continuation: %v", err)
	}
	admitted, err := service.(ThreadContextCompactor).CompactContext(t.Context(), CompactContextInput{ThreadID: created.ThreadID, RequestKey: "compact"})
	if err != nil {
		t.Fatal(err)
	}
	after := waitThreadView(t, service, created.ThreadID, func(v ThreadView) bool {
		return v.TurnID == admitted.TurnID && v.Activity == ThreadActivityIdle && v.LastOutcome != nil
	})
	if after.Failure != nil || *after.LastOutcome != TurnOutcomeCompleted || len(after.Items) != len(before.Items) {
		t.Fatalf("manual result=%+v", after)
	}
	if len(gateway.Requests()) != 4 {
		t.Fatalf("manual requested ordinary continuation: %d requests", len(gateway.Requests()))
	}
	if len(gateway.Requests()[3].Tools) != 0 {
		t.Fatal("summary request exposed executable tools")
	}
	if _, err := host.store.repo.(sessiontree.ProviderStateReader).ProviderState(t.Context(), created.ThreadID.String()); err == nil {
		t.Fatal("installed summary retained old continuation")
	}
	ctxSnapshot, err := service.(ThreadContextReader).Context(t.Context(), created.ThreadID)
	if err != nil {
		t.Fatal(err)
	}
	if len(ctxSnapshot.Compactions) != 1 || ctxSnapshot.Compactions[0].Status != "compacted" || ctxSnapshot.Compactions[0].AfterItemID != before.Items[len(before.Items)-1].ID {
		t.Fatalf("compactions=%+v", ctxSnapshot.Compactions)
	}
	decision := ctxSnapshot.Compactions[0].Decision
	if decision == nil || decision.Before != nil || decision.After == nil || decision.After.PayloadFingerprint == "" {
		t.Fatalf("manual decision=%+v", decision)
	}
	if ctxSnapshot.ContextUsage == nil || ctxSnapshot.ContextUsage.Confirmed != nil || ctxSnapshot.ContextUsage.Estimate == nil {
		t.Fatalf("usage=%+v", ctxSnapshot.ContextUsage)
	}
	entries, err := host.store.repo.Path(t.Context(), created.ThreadID.String(), "")
	if err != nil {
		t.Fatal(err)
	}
	messages, err := sessiontree.BuildContextChecked(entries, sessiontree.ContextOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if messages[0].Kind != session.MessageKindCompactionSummary || !strings.Contains(messages[0].Content, "CERULEAN-739") {
		t.Fatal("earliest fact missing from active summary")
	}
	for _, message := range messages[1:] {
		if strings.Contains(message.Content, "CERULEAN-739") {
			t.Fatal("earliest source remains in retained tail")
		}
	}
	if err := host.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	host, service = open()
	restored, err := service.(ThreadContextReader).Context(t.Context(), created.ThreadID)
	if err != nil || len(restored.Compactions) != 1 || !reflect.DeepEqual(restored.Compactions[0].Decision, decision) {
		t.Fatalf("decision lost on restart: %+v %v", restored, err)
	}

	scope := threadquery.Scope{Authority: "owner", ThreadIDs: []identity.ThreadID{created.ThreadID}}
	query := CompactionAttemptQuery{ThreadID: created.ThreadID, OperationID: restored.Compactions[0].OperationID, Limit: 1}
	reader := service.(ThreadCompactionAttemptReader)
	summaries, err := reader.CompactionAttempts(t.Context(), scope, query)
	if err != nil || len(summaries.Attempts) != 1 || summaries.Attempts[0].Role != "summary" || summaries.Attempts[0].Outcome != "success" || summaries.Attempts[0].AttemptID == "" || summaries.Attempts[0].RequestID == restored.Compactions[0].RequestID {
		t.Fatalf("summary after restart: %+v %v", summaries, err)
	}
	replay, err := service.(ThreadContextCompactor).CompactContext(t.Context(), CompactContextInput{ThreadID: created.ThreadID, RequestKey: "compact"})
	if err != nil || replay.TurnID != admitted.TurnID || len(gateway.Requests()) != 4 {
		t.Fatalf("restart replay=%+v err=%v", replay, err)
	}
	follow, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, RequestKey: "follow", Input: UserInput{Text: "What was the launch code?"}})
	if err != nil {
		t.Fatal(err)
	}
	latest := waitThreadView(t, service, created.ThreadID, func(v ThreadView) bool {
		return v.TurnID == follow.TurnID && v.Activity == ThreadActivityIdle && v.LastOutcome != nil
	})
	if latest.Failure != nil {
		t.Fatal(latest.Failure)
	}
	request := gateway.Requests()[4]
	if request.PreviousState != nil {
		t.Fatal("next provider request reused pre-compaction state")
	}
	replay, err = service.(ThreadContextCompactor).CompactContext(t.Context(), CompactContextInput{ThreadID: created.ThreadID, RequestKey: "compact"})
	if err != nil || replay.TurnID != latest.TurnID || len(gateway.Requests()) != 5 {
		t.Fatal("old request replay rolled view back or executed")
	}
	later, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, RequestKey: "later", Input: UserInput{Text: "Continue."}})
	if err != nil {
		t.Fatal(err)
	}
	waitThreadView(t, service, created.ThreadID, func(v ThreadView) bool {
		return v.TurnID == later.TurnID && v.Activity == ThreadActivityIdle && v.LastOutcome != nil
	})
	if err := host.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	_, service = open()
	reader = service.(ThreadCompactionAttemptReader)
	newest, err := reader.CompactionAttempts(t.Context(), scope, query)
	if err != nil || len(newest.Attempts) != 1 || newest.Attempts[0].TurnID != later.TurnID || newest.NextThrough == 0 {
		t.Fatalf("latest %+v %v", newest, err)
	}
	query.Through = newest.NextThrough
	page, err := reader.CompactionAttempts(t.Context(), scope, query)
	if err != nil || len(page.Attempts) != 1 || page.NextThrough == 0 || page.Attempts[0].Role != "generation" || page.Attempts[0].CompactionID != summaries.Attempts[0].CompactionID || page.Attempts[0].Generation != 1 || page.Attempts[0].TurnID != follow.TurnID {
		t.Fatalf("generation after restart: %+v %v", page, err)
	}
	byRequest := CompactionAttemptQuery{ThreadID: created.ThreadID, RequestID: page.Attempts[0].RequestID}
	selected, err := reader.CompactionAttempts(t.Context(), scope, byRequest)
	if err != nil || byRequest.RequestID == "" || !reflect.DeepEqual(selected.Attempts, page.Attempts) {
		t.Fatalf("request lookup: %+v %v", selected, err)
	}
	byRequest.OperationID = "unrelated"
	selected, err = reader.CompactionAttempts(t.Context(), scope, byRequest)
	if err != nil || len(selected.Attempts) != 0 {
		t.Fatalf("operation mismatch: %+v %v", selected, err)
	}
	usage := page.Attempts[0].Usage
	if !usage.Available || !usage.CacheReadTokensReported || usage.CacheReadTokens != 0 || usage.CacheWriteTokens != 3 || !usage.TotalTokensReported || usage.TotalTokens != 508 || usage.InputTokens != 500 || !usage.InputTokensReported {
		t.Fatalf("historical usage %+v", usage)
	}
	query.Through = page.NextThrough
	if _, err := reader.CompactionAttempts(t.Context(), threadquery.Scope{Authority: "owner", ThreadIDs: []identity.ThreadID{"other"}}, query); !errors.Is(err, threadquery.ErrRecordUnavailable) {
		t.Fatalf("scope: %v", err)
	}
	older, err := reader.CompactionAttempts(t.Context(), scope, query)
	if err != nil || !reflect.DeepEqual(older, summaries) {
		t.Fatalf("historical summary: %+v %v", older, err)
	}
	query.Limit = 33
	if _, err := reader.CompactionAttempts(t.Context(), scope, query); !errors.Is(err, threadquery.ErrInvalidQuery) {
		t.Fatalf("limit: %v", err)
	}

}

func TestIndependentThreadCompactionCancellationPreservesContext(t *testing.T) {
	gateway := florettest.NewScriptedGateway(provider.Identity{Provider: "test", Model: "compact", StateCompatibilityKey: "test:compact"}, provider.Capabilities{Reasoning: provider.ReasoningUnsupported}, compactionTestStep("ack"), compactionTestStep("ack"), compactionTestStep("ack"), florettest.Step{WaitForCancellation: true})
	host, service := testThreadServiceWithAgent(t, compactionTestAgent(t, gateway))
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create"})
	if err != nil {
		t.Fatal(err)
	}
	before := seedCompactionHistory(t, service, created.ThreadID)
	admission, err := service.(ThreadContextCompactor).CompactContext(t.Context(), CompactContextInput{ThreadID: created.ThreadID, RequestKey: "compact"})
	if err != nil {
		t.Fatal(err)
	}
	// Full frozen-request preparation is CPU-bound under race instrumentation.
	// This is a readiness guard, not the cancellation latency being tested.
	deadline, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := gateway.WaitForRequests(deadline, 4); err != nil {
		t.Fatal(err)
	}
	if _, err := service.(ThreadContextCompactor).CompactContext(t.Context(), CompactContextInput{ThreadID: created.ThreadID, RequestKey: "busy"}); !errors.Is(err, ErrThreadBusy) {
		t.Fatalf("busy=%v", err)
	}
	if _, err := service.Cancel(t.Context(), CancelInput{ThreadID: created.ThreadID, RequestKey: "stop"}); err != nil {
		t.Fatal(err)
	}
	after := waitThreadView(t, service, created.ThreadID, func(v ThreadView) bool { return v.Activity == ThreadActivityIdle && v.LastOutcome != nil })
	if after.TurnID != admission.TurnID || *after.LastOutcome != TurnOutcomeCancelled || len(after.Items) != len(before.Items) {
		t.Fatalf("cancel=%+v", after)
	}
	snapshot, err := service.(ThreadContextReader).Context(t.Context(), created.ThreadID)
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.Compactions) != 1 || snapshot.Compactions[0].Status != "cancelled" {
		t.Fatalf("cancel lifecycle=%+v", snapshot.Compactions)
	}
	scope := threadquery.Scope{Authority: "owner", ThreadIDs: []identity.ThreadID{created.ThreadID}}
	page, err := service.(ThreadCompactionAttemptReader).CompactionAttempts(t.Context(), scope, CompactionAttemptQuery{ThreadID: created.ThreadID, OperationID: snapshot.Compactions[0].OperationID})
	if err != nil || len(page.Attempts) != 1 || page.Attempts[0].Outcome != "cancelled" || page.Attempts[0].Usage.Available || len(page.Attempts[0].Sends) != 0 {
		t.Fatalf("cancelled attempt %+v %v", page, err)
	}
	state, err := host.store.repo.(sessiontree.ProviderStateReader).ProviderState(t.Context(), created.ThreadID.String())
	if err != nil || state.State.ID != "continuation" {
		t.Fatalf("cancel changed continuation: %v", err)
	}
	entries, err := host.store.repo.Entries(t.Context(), created.ThreadID.String())
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.Type == sessiontree.EntryCompaction {
			t.Fatal("cancel installed summary")
		}
	}
}

func TestIndependentThreadCompactionFailuresKeepOriginalContextAndBoundRetries(t *testing.T) {
	for _, scenario := range []struct {
		name         string
		steps        []florettest.Step
		wantRequests int
	}{
		{name: "provider_error", steps: []florettest.Step{{ReturnError: errors.New("summary unavailable")}}, wantRequests: 4},
		{name: "stream_error", steps: []florettest.Step{{Events: []provider.Event{{Type: provider.EventError, Err: errors.New("summary stream failed")}}}}, wantRequests: 4},
		{name: "empty_summary", steps: []florettest.Step{{Events: []provider.Event{{Type: provider.EventEmpty}}}}, wantRequests: 4},
		{name: "repeated_truncation", steps: []florettest.Step{{Events: []provider.Event{{Type: provider.EventDelta, Text: "partial"}, {Type: provider.EventTruncated}}}, {Events: []provider.Event{{Type: provider.EventDelta, Text: "partial again"}, {Type: provider.EventTruncated}}}}, wantRequests: 5},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			steps := []florettest.Step{compactionTestStep("ack"), compactionTestStep("ack"), compactionTestStep("ack")}
			steps = append(steps, scenario.steps...)
			steps = append(steps, compactionTestStep("Launch code is CERULEAN-739."))
			gateway := florettest.NewScriptedGateway(provider.Identity{Provider: "test", Model: "compact", StateCompatibilityKey: "test:compact"}, provider.Capabilities{Reasoning: provider.ReasoningUnsupported}, steps...)
			host, service := testThreadServiceWithAgent(t, compactionTestAgent(t, gateway))
			created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create"})
			if err != nil {
				t.Fatal(err)
			}
			before := seedCompactionHistory(t, service, created.ThreadID)
			admitted, err := service.(ThreadContextCompactor).CompactContext(t.Context(), CompactContextInput{ThreadID: created.ThreadID, RequestKey: "compact"})
			if err != nil {
				t.Fatal(err)
			}
			after := waitThreadView(t, service, created.ThreadID, func(v ThreadView) bool {
				return v.TurnID == admitted.TurnID && v.Activity == ThreadActivityIdle && v.LastOutcome != nil
			})
			if *after.LastOutcome != TurnOutcomeFailed || after.Failure == nil || len(after.Items) != len(before.Items) {
				t.Fatalf("failure=%+v", after)
			}
			if len(gateway.Requests()) != scenario.wantRequests {
				t.Fatalf("requests=%d", len(gateway.Requests()))
			}
			if _, err := service.Retry(t.Context(), RetryInput{ThreadID: created.ThreadID, SourceTurnID: admitted.TurnID, RequestKey: "wrong-retry"}); !errors.Is(err, ErrNoRetryTarget) {
				t.Fatalf("generic retry=%v", err)
			}
			state, err := host.store.repo.(sessiontree.ProviderStateReader).ProviderState(t.Context(), created.ThreadID.String())
			if err != nil || state.State.ID != "continuation" {
				t.Fatalf("lost continuation=%v", err)
			}
			path, err := host.store.repo.Path(t.Context(), created.ThreadID.String(), "")
			if err != nil {
				t.Fatal(err)
			}
			messages, err := sessiontree.BuildContextChecked(path, sessiontree.ContextOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if len(messages) != 6 || !strings.Contains(messages[0].Content, "CERULEAN-739") {
				t.Fatal("failed compaction changed effective history")
			}
			retry, err := service.(ThreadContextCompactor).CompactContext(t.Context(), CompactContextInput{ThreadID: created.ThreadID, RequestKey: "retry-compact"})
			if err != nil {
				t.Fatal(err)
			}
			completed := waitThreadView(t, service, created.ThreadID, func(v ThreadView) bool {
				return v.TurnID == retry.TurnID && v.Activity == ThreadActivityIdle && v.LastOutcome != nil
			})
			if completed.Failure != nil || *completed.LastOutcome != TurnOutcomeCompleted {
				t.Fatalf("retry=%+v", completed)
			}
		})
	}
}

func TestIndependentThreadCompactionAdmissionDoesNotWaitForFactory(t *testing.T) {
	host, err := Open(t.Context(), Options{Storage: storage.Memory()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = host.Shutdown(context.Background()) })
	started, release := make(chan struct{}), make(chan struct{})
	gateway := florettest.NewScriptedGateway(provider.Identity{Provider: "test", Model: "compact", StateCompatibilityKey: "test:compact"}, provider.Capabilities{Reasoning: provider.ReasoningUnsupported})
	agent := compactionTestAgent(t, gateway)
	service, err := host.ThreadService(AgentFactoryFunc(func(ctx context.Context, req AgentRequest) (*Agent, error) {
		close(started)
		select {
		case <-release:
			return agent, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}))
	if err != nil {
		t.Fatal(err)
	}
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create"})
	if err != nil {
		t.Fatal(err)
	}
	requestCtx, cancel := context.WithTimeout(t.Context(), time.Second)
	admitted, err := service.(ThreadContextCompactor).CompactContext(requestCtx, CompactContextInput{ThreadID: created.ThreadID, RequestKey: "compact"})
	cancel() // A disconnected caller does not cancel durable admission.
	if err != nil || admitted.Activity != ThreadActivityActive {
		t.Fatalf("admission=%+v err=%v", admitted, err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("factory never started")
	}
	if _, err := service.(ThreadContextCompactor).CompactContext(t.Context(), CompactContextInput{ThreadID: created.ThreadID, RequestKey: "compact"}); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Cancel(t.Context(), CancelInput{ThreadID: created.ThreadID, RequestKey: "cancel"}); err != nil {
		t.Fatal(err)
	}
	close(release)
	view := waitThreadView(t, service, created.ThreadID, func(v ThreadView) bool { return v.Activity == ThreadActivityIdle && v.LastOutcome != nil })
	if *view.LastOutcome != TurnOutcomeCancelled || len(gateway.Requests()) != 0 {
		t.Fatalf("preparation cancel=%+v", view)
	}
}

func TestIndependentThreadCompactionSmallHistoryPreservesUsageAndContinuation(t *testing.T) {
	gateway := florettest.NewScriptedGateway(provider.Identity{Provider: "test", Model: "compact", StateCompatibilityKey: "test:compact"}, provider.Capabilities{Reasoning: provider.ReasoningUnsupported}, compactionTestStep("ack"))
	agent, err := testAgent(gateway)
	if err != nil {
		t.Fatal(err)
	}
	host, service := testThreadServiceWithAgent(t, agent)
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create"})
	if err != nil {
		t.Fatal(err)
	}
	sent, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, RequestKey: "send", Input: UserInput{Text: "Remember a small fact."}})
	if err != nil {
		t.Fatal(err)
	}
	before := waitThreadView(t, service, created.ThreadID, func(v ThreadView) bool {
		return v.TurnID == sent.TurnID && v.Activity == ThreadActivityIdle && v.LastOutcome != nil
	})
	beforeContext, err := service.(ThreadContextReader).Context(t.Context(), created.ThreadID)
	if err != nil {
		t.Fatal(err)
	}
	beforeState, err := host.store.repo.(sessiontree.ProviderStateReader).ProviderState(t.Context(), created.ThreadID.String())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.(ThreadContextCompactor).CompactContext(t.Context(), CompactContextInput{ThreadID: created.ThreadID, RequestKey: "send"}); !errors.Is(err, ErrRequestConflict) {
		t.Fatalf("ordinary key conflict=%v", err)
	}
	admitted, err := service.(ThreadContextCompactor).CompactContext(t.Context(), CompactContextInput{ThreadID: created.ThreadID, RequestKey: "compact"})
	if err != nil {
		t.Fatal(err)
	}
	after := waitThreadView(t, service, created.ThreadID, func(v ThreadView) bool {
		return v.TurnID == admitted.TurnID && v.Activity == ThreadActivityIdle && v.LastOutcome != nil
	})
	afterContext, err := service.(ThreadContextReader).Context(t.Context(), created.ThreadID)
	if err != nil {
		t.Fatal(err)
	}
	afterState, err := host.store.repo.(sessiontree.ProviderStateReader).ProviderState(t.Context(), created.ThreadID.String())
	if err != nil {
		t.Fatal(err)
	}
	if len(gateway.Requests()) != 1 || len(after.Items) != len(before.Items) || after.Failure != nil {
		t.Fatalf("small history=%+v", after)
	}
	if len(afterContext.Compactions) != 1 || afterContext.Compactions[0].Reason != "context_too_small" {
		t.Fatalf("noop=%+v", afterContext.Compactions)
	}
	if !reflect.DeepEqual(beforeState.State, afterState.State) || !reflect.DeepEqual(beforeContext.ContextUsage, afterContext.ContextUsage) {
		t.Fatal("noop changed continuation or measured usage")
	}
}

type editedCompactionGateway struct {
	*florettest.ScriptedGateway
	finish    <-chan struct{}
	toolFirst bool
}

func (g editedCompactionGateway) Prepare(ctx context.Context, req provider.Request) (provider.PreparedRequest, error) {
	var history, edited, result bool
	for _, m := range req.Messages {
		history = history || strings.Contains(m.Text, "Earlier work. Earlier work.")
		edited = edited || strings.Contains(m.Text, "Inspect after edit.")
		result = result || m.ToolResult != nil && m.ToolResult.ToolName == "inspect"
	}
	tokens := int64(1000)
	if history && edited && len(req.Tools) > 0 {
		tokens = 300000
	}
	prepared, err := (&outputBudgetGateway{ScriptedGateway: g.ScriptedGateway, tokens: tokens}).Prepare(ctx, req)
	if err == nil && edited && (!g.toolFirst || result) && len(req.Tools) > 0 {
		return heldCompletion{prepared, g.finish}, nil
	}
	return prepared, err
}

type heldCompletion struct {
	provider.PreparedRequest
	finish <-chan struct{}
}

func (p heldCompletion) Stream(ctx context.Context) (<-chan provider.Event, error) {
	stream, err := p.PreparedRequest.Stream(ctx)
	if err != nil {
		return nil, err
	}
	out := make(chan provider.Event)
	go func() {
		defer close(out)
		for ev := range stream {
			if ev.Type == provider.EventDone {
				select {
				case <-ctx.Done():
					return
				case <-p.finish:
				}
			}
			select {
			case out <- ev:
			case <-ctx.Done():
				return
			}
		}
	}()
	return out, nil
}

func TestEditedThreadStreamsAfterAutomaticCompaction(t *testing.T) {
	t.Run("tool-first", func(t *testing.T) { checkEditedCompaction(t, true) })
	t.Run("text-first", func(t *testing.T) { checkEditedCompaction(t, false) })
}

func checkEditedCompaction(t *testing.T, toolFirst bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	require := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	finish := make(chan struct{})
	const reply = "Live after compaction."
	steps := []florettest.Step{
		compactionTestStep("History acknowledged."), compactionTestStep("Original answer."),
		compactionTestStep("Earlier work is complete."),
	}
	if toolFirst {
		steps = append(steps, florettest.Step{Events: []provider.Event{
			{Type: provider.EventToolCalls, ToolCalls: []provider.ToolCall{{ID: "first-tool", Name: "inspect", Args: "{}"}}},
			{Type: provider.EventDone, Reason: "tool_calls"},
		}})
	}
	steps = append(steps, compactionTestStep(reply))
	g := editedCompactionGateway{
		ScriptedGateway: florettest.NewScriptedGateway(
			provider.Identity{Provider: "test", Model: "compact", StateCompatibilityKey: "test:compact"},
			provider.Capabilities{Reasoning: provider.ReasoningUnsupported}, steps...),
		finish: finish, toolFirst: toolFirst,
	}
	inspect := tools.Define[map[string]any](tools.Definition{
		Name: "inspect", InputSchema: tools.StrictObject(map[string]any{}, []string{}), ReadOnly: true,
		Permission: tools.PermissionSpec{Mode: tools.PermissionAllow},
	}, nil, nil, func(context.Context, tools.Invocation[map[string]any]) (tools.Result, error) {
		return tools.Result{Text: "ok"}, nil
	})
	agent := compactionTestAgent(t, g, WithAgentTools(inspect), WithAgentEffectAuthorization(EffectAuthorizationGateFunc(func(ctx context.Context, req EffectAuthorizationRequest, effect AuthorizedEffect) (EffectDispatchResult, error) {
		return effect(ctx, EffectAuthorizationProof{
			EffectAttemptID: req.EffectAttemptID, RequestFingerprint: req.RequestFingerprint,
			ThreadID: req.ThreadID, TurnID: req.TurnID, RunID: req.RunID, ToolCallID: req.ToolCallID,
			PolicyRevision: "test", AuditReference: "test", AuditHash: "test", AuthorizedAt: time.Now().UTC(),
		})
	})))
	host, err := Open(ctx, Options{Storage: storage.ThreadSQLite(filepath.Join(t.TempDir(), "threads.sqlite"))})
	require(err)
	defer host.Shutdown(context.Background())
	public, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
	require(err)
	service := public.(*threadRuntimeService)
	defer func() {
		if finish != nil {
			close(finish)
		}
	}()
	created, err := service.Create(ctx, CreateThreadInput{RequestKey: "create"})
	require(err)
	id := created.ThreadID
	for i, text := range []string{strings.Repeat("Earlier work. ", 2800), "Original question."} {
		turn, err := service.Send(ctx, SendInput{ThreadID: id, Input: UserInput{Text: text}, RequestKey: RequestKey(fmt.Sprintf("seed-%d", i))})
		require(err)
		waitThreadView(t, service, id, func(v ThreadView) bool {
			return v.TurnID == turn.TurnID && v.Activity == ThreadActivityIdle && v.LastOutcome != nil
		})
	}
	target, err := service.LatestEditableMessage(ctx, id)
	require(err)
	_, err = service.EditLastUserMessage(ctx, EditLastUserMessageInput{ThreadID: id, ItemID: target.ItemID, ExpectedInput: target.Input, Input: UserInput{Text: "Inspect after edit."}, RequestKey: "edit"})
	require(err)
	require(g.WaitForRequests(ctx, len(steps)))

	requests := g.Requests()
	if len(requests[2].Tools) != 0 || requests[3].AttemptEpoch != 1 || toolFirst && requests[4].AttemptEpoch != 2 {
		t.Fatalf("summary tools=%d, first and last physical attempt epochs=%d,%d", len(requests[2].Tools), requests[3].AttemptEpoch, requests[len(requests)-1].AttemptEpoch)
	}
	scope := threadquery.Scope{Authority: "reader", ThreadIDs: []identity.ThreadID{id}}
	opening, stream, err := service.ObserveReading(ctx, scope, id, 12)
	require(err)
	defer stream.Close()
	var draft string
	for _, item := range opening.Drafts {
		if item.Text == reply {
			draft = item.ID
		}
	}
	for draft == "" {
		update, err := stream.Next(ctx)
		require(err)
		for _, change := range update.Items {
			if item := change.Item; item != nil && item.Text == reply {
				draft = item.ID
			}
		}
	}
	// Promoting a sparse observation to a full view must not reset live progress.
	active, err := service.View(ctx, id)
	require(err)
	last := active.Items[len(active.Items)-1]
	if !last.Live || last.ID != draft || last.Text != reply || active.RunProgress == nil || active.RunProgress.Phase != ThreadRunPhaseStreaming {
		t.Fatalf("draft lost at promotion: last=%s live=%t progress=%+v", last.Kind, last.Live, active.RunProgress)
	}
	close(finish)
	finish = nil
	settled := waitThreadView(t, service, id, func(v ThreadView) bool {
		return v.Activity == ThreadActivityIdle && v.LastOutcome != nil && *v.LastOutcome == TurnOutcomeCompleted
	})
	answer := settled.Items[len(settled.Items)-1]
	if answer.Live || answer.Text != reply || answer.ID != draft {
		t.Fatalf("unexpected settled answer id=%s live=%t text=%q draft=%s", answer.ID, answer.Live, answer.Text, draft)
	}
}
