package sessiontree

import (
	"database/sql"
	"errors"
	"strings"
	"testing"

	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/threadsqlite"
)

func TestMemberCompletionAfterInputResume(t *testing.T) {
	for _, scenario := range []string{"blocked_review", "superseded_review", "later_work"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := t.Context()
			repo, _ := newTestMemberRepo(t)
			if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "thread"}); err != nil {
				t.Fatal(err)
			}
			if _, err := repo.AcceptTurn(ctx, AcceptTurnRequest{ThreadID: "thread", TurnID: "turn", RunID: "first", RequestFingerprint: "turn", InputRequestFingerprint: "input", Input: session.Message{Role: session.User, Content: "work"}}); err != nil {
				t.Fatal(err)
			}
			appendMessage := func(run string, message session.Message) string {
				t.Helper()
				entry, err := AppendRunMessage(ctx, repo, "thread", "turn", run, message)
				if err != nil {
					t.Fatal(err)
				}
				return entry.ID
			}
			appendMessage("first", session.Message{Role: session.Assistant, Content: "previous run output"})
			if _, err := AppendTurnMarker(ctx, repo, "thread", "turn", "first", TurnWaiting, nil); err != nil {
				t.Fatal(err)
			}
			if _, err := AppendTurnMarker(ctx, repo, "thread", "turn", "resumed", TurnSavePoint, nil); err != nil {
				t.Fatal(err)
			}
			unrelated, err := repo.Append(ctx, Entry{ThreadID: "thread", TurnID: "turn", RunID: "resumed", Type: EntryCustom, Metadata: map[string]string{"kind": "observation"}}, AppendOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := repo.MutateGoal(ctx, GoalMutation{ThreadID: "thread", RequestKey: "set", Actor: "user", Operation: "set", Text: "Deliver work"}); err != nil {
				t.Fatal(err)
			}
			review, err := repo.RecordGoalReview(ctx, "thread", "turn", "resumed", "review", 1, "blocked", "waiting for input")
			if err != nil {
				t.Fatal(err)
			}
			projected := map[string]bool{}
			answer := appendMessage("resumed", session.Message{Role: session.Assistant, Content: strings.Repeat("saved answer ", 1000)})
			switch scenario {
			case "superseded_review":
				if _, err := repo.RecordGoalReview(ctx, "thread", "turn", "resumed", "next-review", 1, "continue", "more work"); err != nil {
					t.Fatal(err)
				}
			case "later_work":
				appendMessage("resumed", session.Message{Role: session.Assistant, ToolName: "read", ToolCallID: "later", ToolArgs: "{}"})
			}
			backend := repo.backend.(*threadsqlite.Backend)
			file, err := backend.Catalog.Resolve(ctx, "thread")
			if err != nil {
				t.Fatal(err)
			}
			if err := backend.Files.Update(ctx, file, func(tx *sql.Tx) error {
				_, err := tx.ExecContext(ctx, `UPDATE history_events SET payload=x'00' WHERE event_id=?`, unrelated.ID)
				return err
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := repo.ReadCanonicalTurn(ctx, "thread", "turn"); err == nil {
				t.Fatal("full turn read skipped the damaged observation fixture")
			}
			for _, want := range []bool{false, true} {
				projected[answer] = want
				covered, err := FinalResponseCovered(ctx, repo, "thread", "turn", "resumed", projected)
				if err != nil || covered != want {
					t.Fatalf("covered=%t want=%t err=%v", covered, want, err)
				}
			}
			_, err = repo.FinishTurn(ctx, FinishTurnRequest{ThreadID: "thread", TurnID: "turn", RunID: "resumed", TerminalEntryID: "done", OutcomeFingerprint: "finish", Status: TurnCompleted, Metadata: map[string]string{"goal_guard": "1", GoalReviewMetadataKey: review.ID}})
			if (err == nil) != (scenario == "blocked_review") {
				t.Fatalf("finish err=%v", err)
			}
		})
	}
}

func TestMemberCompletionGuardsEffectState(t *testing.T) {
	for _, state := range []EffectAttemptState{EffectAttemptPrepared, EffectAttemptDispatching, EffectAttemptUnknown} {
		t.Run(string(state), func(t *testing.T) {
			ctx := t.Context()
			repo, _ := newTestMemberRepo(t)
			if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "thread"}); err != nil {
				t.Fatal(err)
			}
			if _, err := repo.AcceptTurn(ctx, AcceptTurnRequest{ThreadID: "thread", TurnID: "turn", RunID: "run", RequestFingerprint: "send", InputRequestFingerprint: "input", Input: session.Message{Role: session.User, Content: "work"}}); err != nil {
				t.Fatal(err)
			}
			invocation := EffectInvocationIdentity{ThreadID: "thread", TurnID: "turn", RunID: "run", ToolCallID: "call", ToolName: "test", ArgumentHash: StableHash("{}")}
			if _, err := AppendRunMessage(ctx, repo, "thread", "turn", "run", session.Message{Role: session.Assistant, ToolName: "test", ToolCallID: "call", ToolArgs: "{}"}); err != nil {
				t.Fatal(err)
			}
			prepared, err := repo.PrepareEffectAttempt(ctx, PrepareEffectAttemptRequest{Invocation: invocation, RequestFingerprint: "effect"})
			if err != nil {
				t.Fatal(err)
			}
			id := prepared.Attempt.EffectAttemptID
			if state != EffectAttemptPrepared {
				dispatched, err := repo.BeginEffectDispatch(ctx, BeginEffectDispatchRequest{EffectAttemptID: id, RequestFingerprint: "effect", AuthorizationProofHash: "proof"})
				if err != nil {
					t.Fatal(err)
				}
				if state == EffectAttemptUnknown {
					dispatched.State = state
					entry, err := CanonicalEffectAttemptEntry(dispatched, "")
					if err != nil {
						t.Fatal(err)
					}
					if _, err := repo.Append(ctx, entry, AppendOptions{}); err != nil {
						t.Fatal(err)
					}
				}
			}
			_, err = repo.FinishTurn(ctx, FinishTurnRequest{ThreadID: "thread", TurnID: "turn", RunID: "run", TerminalEntryID: "done", Status: TurnCompleted, OutcomeFingerprint: "finish"})
			if state != EffectAttemptPrepared {
				if !errors.Is(err, ErrEffectOutcomeUnknown) {
					t.Fatalf("completion with %s effect: %v", state, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			attempt, err := repo.EffectAttempt(ctx, "thread", id)
			if err != nil || attempt.State != EffectAttemptCancelled {
				t.Fatalf("prepared effect after completion: %s, %v", attempt.State, err)
			}
		})
	}
}
