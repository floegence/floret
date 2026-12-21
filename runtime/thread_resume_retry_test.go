package runtime

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/floegence/floret/v7/florettest"
	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/provider"
	"github.com/floegence/floret/v7/storage"
	"github.com/floegence/floret/v7/threadquery"
)

// Only the uncompressed business request after an explicit Resume is over budget.
type stoppedTaskGateway struct {
	*florettest.ScriptedGateway
	compact bool
}

func (g stoppedTaskGateway) Prepare(ctx context.Context, req provider.Request) (provider.PreparedRequest, error) {
	var resumed, original bool
	for _, message := range req.Messages {
		resumed = resumed || strings.Contains(message.Text, `"type":"turn_resume"`)
		original = original || strings.Contains(message.Text, "historical context filler")
	}
	tokens := int64(1000)
	if g.compact && resumed && original && len(req.Tools) != 0 {
		tokens = 300000
	}
	return (&outputBudgetGateway{ScriptedGateway: g.ScriptedGateway, tokens: tokens}).Prepare(ctx, req)
}

func TestExplicitResumeRetryContext(t *testing.T) {
	for _, tc := range []struct {
		name                                         string
		compact, restart, member, completed, refresh bool
	}{
		{name: "ordinary"},
		{name: "member", member: true},
		{name: "restart", restart: true},
		{name: "member restart", restart: true, member: true},
		{name: "automatic compaction", compact: true},
		{name: "member automatic compaction", compact: true, member: true},
		{name: "automatic compaction after restart", compact: true, restart: true},
		{name: "member automatic compaction after restart", compact: true, restart: true, member: true},
		{name: "updated environment during retry", compact: true, restart: true, member: true, refresh: true},
		{name: "regenerate completed resume", completed: true, restart: true, member: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			steps := []florettest.Step{
				compactionTestStep("ack"), compactionTestStep("ack"), compactionTestStep("ack"),
				{WaitForCancellation: true},
			}
			if tc.completed {
				steps = append(steps, compactionTestStep("superseded first answer"), compactionTestStep("superseded second answer"))
			} else {
				steps = append(steps, florettest.Step{ReturnError: errors.New("first failure")}, florettest.Step{ReturnError: errors.New("second failure")})
			}
			if tc.compact {
				steps = append(steps, compactionTestStep("Earlier work summarized."))
			}
			steps = append(steps, compactionTestStep("finished"), compactionTestStep("follow-up"), compactionTestStep("fork answer"))
			fake := florettest.NewScriptedGateway(provider.Identity{Provider: "test", Model: "compact", StateCompatibilityKey: "test:compact"}, provider.Capabilities{Reasoning: provider.ReasoningUnsupported}, steps...)
			options := []AgentOption{WithAgentProviderRetryPolicy(ProviderRetryPolicy{Disabled: true})}
			if tc.refresh {
				options = append(options, WithAgentDynamicToolSurface(func(_ context.Context, req ToolSurfaceRequest) (ToolSurface, error) {
					return ToolSurface{ModelContextSnapshot: &ModelContextSnapshot{Sections: []ModelContextSection{{
						Key: "environment", Title: "Environment", Text: req.TurnID.String() + strings.Repeat(" runtime facts", 100),
					}}}}, nil
				}))
			}
			agent := compactionTestAgent(t, stoppedTaskGateway{fake, tc.compact}, options...)
			path := filepath.Join(t.TempDir(), "resume.sqlite")
			open := func() (*Host, ThreadService) {
				t.Helper()
				source := storage.SQLite(path)
				if tc.member {
					source = storage.ThreadSQLite(path)
				}
				host, err := Open(ctx, Options{Storage: source})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = host.Shutdown(context.Background()) })
				service, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
				if err != nil {
					t.Fatal(err)
				}
				return host, service
			}
			host, service := open()
			created, err := service.Create(ctx, CreateThreadInput{RequestKey: "create"})
			if err != nil {
				t.Fatal(err)
			}
			id := created.ThreadID
			wait := func(thread identity.ThreadID, turn identity.TurnID) ThreadView {
				t.Helper()
				return waitThreadView(t, service, thread, func(v ThreadView) bool {
					return v.TurnID == turn && v.Activity == ThreadActivityIdle && v.LastOutcome != nil
				})
			}
			seedCompactionHistory(t, service, id)
			live, err := service.Send(ctx, SendInput{ThreadID: id, RequestKey: "send", Input: UserInput{Text: "finish the task"}})
			if err != nil {
				t.Fatal(err)
			}
			if err := fake.WaitForRequests(ctx, 4); err != nil {
				t.Fatal(err)
			}
			if _, err := service.Cancel(ctx, CancelInput{ThreadID: id, ExpectedTurnID: live.TurnID, ExpectedRunID: live.RunID, RequestKey: "stop", Mode: CancelModeGraceful}); err != nil {
				t.Fatal(err)
			}
			wait(id, live.TurnID)
			resumed, err := service.(ThreadResumer).Resume(ctx, ResumeThreadInput{ThreadID: id, ExpectedTurnID: live.TurnID, ExpectedRunID: live.RunID})
			if err != nil {
				t.Fatal(err)
			}
			current := wait(id, resumed.TurnID)
			for _, key := range []RequestKey{"retry-1", "retry-2"} {
				if current.TurnKind != TurnKindResume || (*current.LastOutcome == TurnOutcomeCompleted) != tc.completed {
					t.Fatalf("before %s: kind=%s outcome=%s failure=%+v", key, current.TurnKind, *current.LastOutcome, current.Failure)
				}
				if !tc.completed && (current.Failure == nil || current.Failure.Code != ThreadTurnFailureProvider) {
					t.Fatalf("expected provider failure before %s: %+v", key, current.Failure)
				}
				if tc.restart {
					if err := host.Shutdown(ctx); err != nil {
						t.Fatal(err)
					}
					host, service = open()
				}
				retried, err := service.Retry(ctx, RetryInput{ThreadID: id, SourceTurnID: current.TurnID, RequestKey: key})
				if err != nil {
					t.Fatal(err)
				}
				current = wait(id, retried.TurnID)
			}
			if current.Failure != nil || *current.LastOutcome != TurnOutcomeCompleted || current.TurnKind != TurnKindResume || countThreadItems(current.Items, ThreadItemUser) != 4 {
				t.Fatalf("unexpected retry result: %s %s %+v", current.TurnKind, *current.LastOutcome, current.Failure)
			}
			if err := host.Shutdown(ctx); err != nil {
				t.Fatal(err)
			}
			_, service = open()
			target := ResumeThreadInput{ThreadID: id, ExpectedTurnID: live.TurnID, ExpectedRunID: live.RunID}
			replay, err := service.(ThreadResumer).Resume(ctx, target)
			if err != nil || replay.TurnID != resumed.TurnID || replay.RunID != resumed.RunID || replay.RequestKey != target.RequestKey() {
				t.Fatalf("replayed resume: %+v %v", replay, err)
			}
			original := ThreadExecutionTarget{ThreadID: id, TurnID: resumed.TurnID, RunID: resumed.RunID}
			key, err := service.(ThreadTurnRequestReader).ReadTurnRequest(ctx, threadquery.Scope{Authority: "reader", ThreadIDs: []identity.ThreadID{id}}, original)
			if err != nil || key != target.RequestKey() {
				t.Fatalf("original resume key %q: %v", key, err)
			}
			branch, err := service.Fork(ctx, ForkThreadInput{SourceThreadID: id, RequestKey: "branch"})
			if err != nil {
				t.Fatal(err)
			}
			for _, thread := range []identity.ThreadID{id, branch.ThreadID} {
				follow, err := service.Send(ctx, SendInput{ThreadID: thread, RequestKey: "follow", Input: UserInput{Text: "next step"}})
				if err != nil {
					t.Fatal(err)
				}
				if settled := wait(thread, follow.TurnID); settled.Failure != nil {
					t.Fatal(settled.Failure)
				}
			}
			requests := fake.Requests()
			if len(requests) != len(steps) {
				t.Fatalf("provider calls=%d want %d", len(requests), len(steps))
			}
			for index, request := range requests[4:] {
				var content strings.Builder
				for _, message := range request.Messages {
					content.WriteString(message.Text)
				}
				if strings.Contains(content.String(), "superseded") {
					t.Fatalf("request %d retained a regenerated answer", index)
				}
				if tc.compact && index < 3 {
					if len(request.Tools) != 0 || !strings.Contains(content.String(), "historical context filler") || strings.Count(content.String(), `"type":"turn_interruption"`) != 1 {
						t.Fatalf("request %d did not attempt the summary", index)
					}
					continue
				}
				if tc.compact && !strings.Contains(content.String(), "Earlier work summarized.") {
					t.Fatalf("request %d lost the checkpoint", index)
				}
				if tc.refresh && !strings.Contains(content.String(), request.TurnID.String()+" runtime facts") {
					t.Fatalf("request %d lost its latest environment", index)
				}
				kinds := []string{"turn_resume"}
				if !tc.compact {
					kinds = append(kinds, "turn_interruption")
				}
				for _, kind := range kinds {
					if got := strings.Count(content.String(), `"type":"`+kind+`"`); got != 1 {
						t.Fatalf("request %d: %s occurs %d times", index, kind, got)
					}
				}
			}
		})
	}
}
