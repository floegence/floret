package sessiontree

import (
	"strings"
	"testing"
	"time"

	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/session/compaction"
	"github.com/floegence/floret/v7/internal/session/contextpolicy"
)

func TestParentAgentMessageProjectionSurvivesSteeringRetryAndFork(t *testing.T) {
	for _, tc := range []struct {
		name string
		open func(*testing.T) Repo
	}{
		{name: "memory", open: func(t *testing.T) Repo { return newMemoryRepo(time.Now) }},
		{name: "backend", open: func(t *testing.T) Repo {
			repo, err := NewBackendRepo(t.Context(), newMigrationTestBackend(), time.Now)
			if err != nil {
				t.Fatal(err)
			}
			return repo
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := tc.open(t)
			turns := repo.(RuntimeTurnRepo)
			if _, err := repo.CreateThread(t.Context(), ThreadMeta{ID: "thread"}); err != nil {
				t.Fatal(err)
			}
			mission := "inspect the delegated task"
			accepted, err := turns.AcceptTurn(t.Context(), AcceptTurnRequest{
				ThreadID: "thread", TurnID: "turn", RunID: "run", LogicalRequestID: "start",
				RequestFingerprint: "start", InputRequestFingerprint: "input",
				UserMessageOrigin: SubAgentUserMessageOriginDelegatedMission,
				Input:             session.Message{Role: session.User, Content: mission},
			})
			if err != nil {
				t.Fatal(err)
			}
			assertCanonicalUserOrigin(t, accepted.UserMessage, mission, SubAgentUserMessageOriginDelegatedMission)
			request := Entry{
				ID: "steer", Type: EntrySteeringRequested, ThreadID: "thread", TurnID: "turn", RunID: "run",
				RequestKey: "steer", RequestFingerprint: "steer-fingerprint",
				Metadata: map[string]string{SubAgentUserMessageOriginMetadataKey: SubAgentUserMessageOriginInput},
				Message:  session.Message{Role: session.User, Content: "check this new evidence"},
			}
			if _, err := repo.(RuntimeJournalRepo).AppendRuntimeFacts(t.Context(), "thread", []Entry{request}); err != nil {
				t.Fatal(err)
			}
			if _, err := repo.(RuntimeJournalRepo).AppendRuntimeFacts(t.Context(), "thread", []Entry{{ID: "assistant", Type: EntryAssistantMessage, ThreadID: "thread", TurnID: "turn", RunID: "run", Message: session.Message{Role: session.Assistant, Content: "working"}}}); err != nil {
				t.Fatal(err)
			}
			if _, err := repo.(RuntimeJournalRepo).AppendRuntimeFacts(t.Context(), "thread", []Entry{{ID: "applied", Type: EntrySteeringApplied, ThreadID: "thread", TurnID: "turn", RunID: "run", Payload: []byte(`{"steering_id":"steer"}`)}}); err != nil {
				t.Fatal(err)
			}
			if _, err := turns.FinishTurn(t.Context(), FinishTurnRequest{ThreadID: "thread", TurnID: "turn", RunID: "run", TerminalEntryID: "done", OutcomeFingerprint: "done", Status: TurnCompleted}); err != nil {
				t.Fatal(err)
			}

			meta, err := repo.Thread(t.Context(), "thread")
			if err != nil {
				t.Fatal(err)
			}
			path, err := repo.Path(t.Context(), "thread", meta.LeafID)
			if err != nil {
				t.Fatal(err)
			}
			assertParentAgentMessages(t, path)

			missionEnd := -1
			for index, entry := range path {
				if entry.ID == accepted.UserMessage.ID {
					missionEnd = index + 1
				}
			}
			if missionEnd < 0 {
				t.Fatal("delegated mission is absent from the active path")
			}
			retryPath := RetainAppliedSteering(path[:missionEnd], path[missionEnd:], "turn")
			assertParentAgentMessages(t, retryPath)

			fork, err := repo.Fork(t.Context(), ForkOptions{SourceThreadID: "thread", NewThreadID: "fork"})
			if err != nil {
				t.Fatal(err)
			}
			forkPath, err := repo.Path(t.Context(), fork.ID, fork.LeafID)
			if err != nil {
				t.Fatal(err)
			}
			assertParentAgentMessages(t, forkPath)
		})
	}
}

func assertParentAgentMessages(t *testing.T, path []Entry) {
	t.Helper()
	messages, err := BuildContextChecked(path, ContextOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var mission, followup bool
	for _, message := range messages {
		if message.Role != session.User {
			continue
		}
		switch {
		case strings.Contains(message.Content, "inspect the delegated task"):
			mission = strings.Count(message.Content, "This task was delegated by your parent agent.") == 1 && strings.HasSuffix(message.Content, "\n\ninspect the delegated task")
		case strings.Contains(message.Content, "check this new evidence"):
			followup = strings.Count(message.Content, "The following follow-up was sent by your parent agent.") == 1 && strings.HasSuffix(message.Content, "\n\ncheck this new evidence")
		}
	}
	if !mission || !followup {
		t.Fatalf("parent-agent attribution was lost: %#v", messages)
	}
	prompt := compaction.SummaryPrompt(compaction.Preparation{CompactedHead: messages}, contextpolicy.Normalize(contextpolicy.Policy{
		ContextWindowTokens: 4000, ReservedOutputTokens: 200, ReservedSummaryTokens: 200,
	}), 200)
	if !strings.Contains(compaction.SummaryWriterSystemPrompt(), "Preserve whether instructions came from a parent agent or the direct user") {
		t.Fatal("compaction system prompt does not preserve message authorship")
	}
	for _, expected := range []string{
		"This task was delegated by your parent agent.",
		"The following follow-up was sent by your parent agent.",
		"inspect the delegated task",
		"check this new evidence",
	} {
		if !strings.Contains(prompt, expected) {
			t.Fatalf("compaction prompt lost parent-agent context %q: %q", expected, prompt)
		}
	}
}

func assertCanonicalUserOrigin(t *testing.T, entry Entry, content, origin string) {
	t.Helper()
	if entry.Type != EntryUserMessage || entry.Message.Role != session.User || entry.Message.Content != content || entry.Metadata[SubAgentUserMessageOriginMetadataKey] != origin {
		t.Fatalf("canonical message changed: %+v", entry)
	}
}

func TestAcceptTurnRejectsUnsupportedUserMessageOrigin(t *testing.T) {
	repo := newMemoryRepo(time.Now)
	if _, err := repo.CreateThread(t.Context(), ThreadMeta{ID: "thread"}); err != nil {
		t.Fatal(err)
	}
	_, err := repo.AcceptTurn(t.Context(), AcceptTurnRequest{
		ThreadID: "thread", TurnID: "turn", RunID: "run", LogicalRequestID: "request",
		RequestFingerprint: "request", UserMessageOrigin: "forged-origin",
		Input: session.Message{Role: session.User, Content: "ordinary message"},
	})
	if err == nil {
		t.Fatal("accepted an unsupported canonical message origin")
	}
}
