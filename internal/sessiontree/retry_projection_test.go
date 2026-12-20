package sessiontree

import (
	"errors"
	"reflect"
	"testing"

	"github.com/floegence/floret/v7/internal/session"
)

func resumeRetryPath() []Entry {
	return []Entry{
		{ID: "input", Type: EntryUserMessage, TurnID: "original", RunID: "run", Message: session.Message{Role: session.User, Content: "finish the task"}},
		{ID: "stop", Type: EntryTurnMarker, TurnID: "original", RunID: "run", TurnStatus: TurnAborted},
		{ID: "resume", Type: EntryTurnMarker, TurnID: "continue", RunID: "run-2", TurnStatus: TurnStarted, RequestKey: "resume", RequestFingerprint: "resume", Metadata: map[string]string{TurnKindMetadataKey: TurnKindResume}},
		{ID: "save", Type: EntryTurnMarker, TurnID: "continue", RunID: "run-2", TurnStatus: TurnSavePoint},
		{ID: "failure", Type: EntryTurnMarker, TurnID: "continue", RunID: "run-2", TurnStatus: TurnFailed},
		{ID: "retry", Type: EntryTurnMarker, TurnID: "retry", RunID: "run-3", TurnStatus: TurnStarted, RequestKey: "retry", RequestFingerprint: "retry", Metadata: map[string]string{TurnKindMetadataKey: TurnKindResume, RetrySourceTurnIDMetadataKey: "continue", RetrySourceEntryIDMetadataKey: "save"}},
		{ID: "answer", Type: EntryAssistantMessage, TurnID: "retry", RunID: "run-3", Message: session.Message{Role: session.Assistant, Content: "done"}},
	}
}

func TestRetryProjectionBorrowsOnlyAnUnchangedPath(t *testing.T) {
	path := resumeRetryPath()
	prefix, err := retryProjectedContextPath(path[:5])
	if err != nil || len(prefix) != 5 || &prefix[0] != &path[0] {
		t.Fatalf("forward projection length=%d, err=%v", len(prefix), err)
	}
	projected, err := retryProjectedContextPath(path)
	if err != nil || len(projected) == 0 || &projected[0] == &path[0] || !reflect.DeepEqual(path, resumeRetryPath()) {
		t.Fatalf("retry must isolate selection from input, err=%v", err)
	}
	path[1].ID = path[0].ID
	if _, err := retryProjectedContextPath(path[:5]); !errors.Is(err, ErrAuthorityCorrupt) {
		t.Fatalf("duplicate id escaped validation: %v", err)
	}
}

func TestResumeRetryKeepsOnlyExplicitInstructions(t *testing.T) {
	for _, source := range []string{"resume", "save"} {
		path := resumeRetryPath()
		path[5].Metadata[RetrySourceEntryIDMetadataKey] = source
		path = append(path, Entry{ID: "stop-again", Type: EntryTurnMarker, TurnStatus: TurnAborted, TurnID: "retry", RunID: "run-3"}, Entry{ID: "resume-again", Type: EntryTurnMarker, TurnStatus: TurnStarted, TurnID: "continue-again", RunID: "run-4", Metadata: map[string]string{TurnKindMetadataKey: TurnKindResume}})
		projection, err := BuildProviderContext(path)
		if err != nil {
			t.Fatal(err)
		}
		var ids []string
		for _, message := range projection.Messages() {
			ids = append(ids, message.EntryID)
		}
		if !reflect.DeepEqual(ids, []string{"input", "stop", "resume", "answer", "stop-again", "resume-again"}) {
			t.Fatalf("source=%s messages=%v", source, ids)
		}
		if _, err := ValidateRetrySourcePath(path, "continue", source); err != nil {
			t.Fatal(err)
		}
	}
}

func TestResumeRetryPreservesReleasedCheckpointCuts(t *testing.T) {
	for _, tc := range []struct {
		cut, first string
		valid      bool
	}{
		{"resume", "retry", true}, {"retry", "answer", true}, {"resume", "answer", true},
		{"stop", "retry", false}, {"retry", "", false}, {"retry", "retry", false}, {"failure", "answer", false},
	} {
		path := resumeRetryPath()
		checkpoint := Entry{ID: "checkpoint", Type: EntryCompaction, Summary: "saved summary", CompactedThroughEntryID: tc.cut, FirstKeptEntryID: tc.first}
		projection, err := BuildProviderContext(append(path, checkpoint))
		if !tc.valid {
			if !errors.Is(err, ErrAuthorityCorrupt) {
				t.Fatalf("accepted %s/%s: %v", tc.cut, tc.first, err)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		got := projection.Messages()
		if len(got) != 2 || got[0].EntryID != "checkpoint" || got[1].EntryID != "answer" {
			t.Fatalf("incorrect retained tail for %s/%s", tc.cut, tc.first)
		}
	}
}

func TestRetrySelectionKeepsAppliedSteeringAcrossSavePoint(t *testing.T) {
	path := resumeRetryPath()
	request := Entry{ID: "steer", Type: EntrySteeringRequested, TurnID: "continue", RunID: "run-2", RequestKey: "steer", RequestFingerprint: "steer", Message: session.Message{Role: session.User, Content: "correction"}}
	applied := Entry{ID: "applied", Type: EntrySteeringApplied, TurnID: "continue", RunID: "run-2", Payload: []byte(`{"steering_id":"steer"}`)}
	path = append(path[:3:3], request, path[3], applied, path[4], path[5], path[6])
	messages, err := BuildContextChecked(path, ContextOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(messages) != 5 || messages[3].EntryID != "applied" || messages[3].Content != "correction" {
		t.Fatalf("lost correction across savepoint: %v", messages)
	}
	path[5].Payload = []byte(`{"steering_id":"absent"}`)
	if _, err := BuildContextChecked(path, ContextOptions{}); !errors.Is(err, ErrAuthorityCorrupt) {
		t.Fatalf("accepted unknown correction: %v", err)
	}
}

func TestMemberRetryAfterCheckpointMatchesFullProjection(t *testing.T) {
	for _, source := range []string{"tail", "before", "after"} {
		t.Run(source, func(t *testing.T) {
			repo, _ := newTestMemberRepo(t)
			ctx := t.Context()
			const thread = "history"
			if _, err := repo.CreateThread(ctx, ThreadMeta{ID: thread}); err != nil {
				t.Fatal(err)
			}
			add := func(e Entry) {
				t.Helper()
				e.ThreadID = thread
				if _, err := repo.Append(ctx, e, AppendOptions{ID: e.ID}); err != nil {
					t.Fatal(err)
				}
			}
			add(Entry{ID: "before", Type: EntryUserMessage, TurnID: "before", RunID: "run", Message: session.Message{Role: session.User, Content: "earlier"}})
			add(Entry{ID: "tail", Type: EntryUserMessage, TurnID: "tail", RunID: "run", Message: session.Message{Role: session.User, Content: "retained"}})
			add(Entry{ID: "checkpoint", Type: EntryCompaction, Summary: "old", CompactedThroughEntryID: "before", FirstKeptEntryID: "tail"})
			if source == "after" {
				add(Entry{ID: "after", Type: EntryUserMessage, TurnID: "after", RunID: "run", Message: session.Message{Role: session.User, Content: "retry this"}})
			}
			add(Entry{ID: "superseded", Type: EntryAssistantMessage, TurnID: "tail", RunID: "run", Message: session.Message{Role: session.Assistant, Content: "superseded"}})
			add(Entry{ID: "retry", Type: EntryTurnMarker, TurnID: "retry", RunID: "new-run", TurnStatus: TurnStarted, Metadata: map[string]string{RetrySourceTurnIDMetadataKey: source, RetrySourceEntryIDMetadataKey: source}})
			add(Entry{ID: "replacement", Type: EntryAssistantMessage, TurnID: "retry", RunID: "new-run", Message: session.Message{Role: session.Assistant, Content: "replacement"}})
			add(Entry{ID: "complete", Type: EntryTurnMarker, TurnStatus: TurnCompleted, TurnID: "retry", RunID: "new-run"})
			path, err := repo.Path(ctx, thread, "")
			if err != nil {
				t.Fatal(err)
			}
			want, err := BuildContextChecked(path, ContextOptions{})
			if err != nil {
				t.Fatal(err)
			}
			got, err := repo.ReadExecutionPath(ctx, thread)
			if err != nil {
				t.Fatal(err)
			}
			var ids []string
			for _, m := range got.Messages {
				ids = append(ids, m.EntryID)
			}
			expected := []string{"before", "replacement"}
			if source == "tail" {
				expected = []string{"before", "tail", "replacement"}
			}
			if source == "after" {
				expected = []string{"checkpoint", "tail", "after", "replacement"}
			}
			if !reflect.DeepEqual(ids, expected) || !reflect.DeepEqual(got.Messages, want) {
				t.Fatalf("selected history differs: %v vs %v", got.Messages, want)
			}
		})
	}
}

func TestResumeRetryReleasedBoundariesRemainOrderedAcrossCheckpoints(t *testing.T) {
	path := resumeRetryPath()
	answer := path[len(path)-1]
	answer.TurnID, answer.RunID = "again", "run-4"
	path = append(path[:len(path)-1],
		Entry{ID: "save-retry", Type: EntryTurnMarker, TurnID: "retry", RunID: "run-3", TurnStatus: TurnSavePoint},
		Entry{ID: "retry-again", Type: EntryTurnMarker, TurnID: "again", RunID: "run-4", TurnStatus: TurnStarted, RequestKey: "next", RequestFingerprint: "next", Metadata: map[string]string{TurnKindMetadataKey: TurnKindResume, RetrySourceTurnIDMetadataKey: "retry", RetrySourceEntryIDMetadataKey: "save-retry"}},
		answer)
	checkpoint := func(id, cut, first string) Entry {
		return Entry{ID: id, Type: EntryCompaction, Summary: "saved", CompactedThroughEntryID: cut, FirstKeptEntryID: first}
	}
	for _, tc := range []struct{ cut, first string }{
		{"retry-again", "retry"}, {"resume", "retry-again"}, {"retry", "answer"},
	} {
		if _, err := BuildProviderContext(append(path, checkpoint("invalid", tc.cut, tc.first))); !errors.Is(err, ErrAuthorityCorrupt) {
			t.Fatalf("accepted invalid released cut %s/%s: %v", tc.cut, tc.first, err)
		}
	}
	full, err := BuildProviderContext(path)
	if err != nil {
		t.Fatal(err)
	}
	first := checkpoint("first", "resume", "retry")
	if _, err := full.checkpoint(first, nil); !errors.Is(err, ErrAuthorityCorrupt) {
		t.Fatalf("new checkpoint accepted a retired boundary: %v", err)
	}
	path = append(path, first, checkpoint("second", "retry", "retry-again"), checkpoint("third", "retry-again", "answer"))
	projection, err := BuildProviderContext(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := projection.Messages(); len(got) != 2 || got[0].EntryID != "third" || got[1].EntryID != "answer" {
		t.Fatalf("wrong final tail: %v", got)
	}
}

func TestMemberCheckpointSelectionMatchesJournal(t *testing.T) {
	user := func(id string) Entry {
		return Entry{ID: id, Type: EntryUserMessage, Message: session.Message{Role: session.User, Content: id}}
	}
	checkpoint := func(id, cut, first string) Entry {
		return Entry{ID: id, Type: EntryCompaction, Summary: "saved", CompactedThroughEntryID: cut, FirstKeptEntryID: first}
	}
	stop := Entry{ID: "stop", Type: EntryTurnMarker, TurnID: "turn", RunID: "run", TurnStatus: TurnAborted}
	call := Entry{ID: "continue", TurnID: "turn", RunID: "run", Type: EntryToolCall, Message: session.Message{Role: session.Assistant, Kind: session.MessageKindControlSignal, ToolCallID: "continue", ToolName: "continue", ControlSignal: &session.ControlSignalView{Name: "continue", CallID: "continue", Disposition: "continue", OutputText: "confirmed"}}}
	for _, tc := range []struct {
		name string
		path []Entry
	}{
		{"derived control result ends head", []Entry{user("a"), call, user("b"), checkpoint("one", "continue:result", "b")}},
		{"retained tail spans prior checkpoint", []Entry{user("a"), user("b"), user("c"), checkpoint("one", "a", "b"), checkpoint("two", "b", "c")}},
		{"released interruption before retained tail", []Entry{user("a"), stop, user("b"), checkpoint("one", "a", "b")}},
		{"released interruption without tail", []Entry{user("a"), stop, checkpoint("one", "a", "")}},
		{"released retry starts tail", append(resumeRetryPath(), checkpoint("one", "resume", "retry"))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo, _ := newTestMemberRepo(t)
			ctx := t.Context()
			const thread = "history"
			if _, err := repo.CreateThread(ctx, ThreadMeta{ID: thread}); err != nil {
				t.Fatal(err)
			}
			for _, e := range tc.path {
				e.ThreadID = thread
				if _, err := repo.Append(ctx, e, AppendOptions{ID: e.ID}); err != nil {
					t.Fatal(err)
				}
			}
			path, err := repo.Path(ctx, thread, "")
			if err != nil {
				t.Fatal(err)
			}
			want, err := BuildContextChecked(path, ContextOptions{})
			if err != nil {
				t.Fatal(err)
			}
			got, err := repo.ReadExecutionPath(ctx, thread)
			if err != nil || !reflect.DeepEqual(got.Messages, want) {
				t.Fatalf("member messages=%d, journal messages=%d, error=%v", len(got.Messages), len(want), err)
			}
		})
	}
}

func TestRetrySelectionRetainsReleasedSavePointParent(t *testing.T) {
	path := resumeRetryPath()
	path[5].Metadata[RetrySourceEntryIDMetadataKey] = "resume"
	path = append(path[:3:3],
		Entry{ID: "discarded", TurnID: "continue", Type: EntryAssistantMessage, Message: session.Message{Role: session.Assistant, Content: "superseded"}},
		Entry{ID: "context", TurnID: "continue", Type: EntryModelContext, Message: session.Message{Role: session.User, Kind: session.MessageKindModelContext, ModelContextSnapshot: &session.ModelContextSnapshot{}}},
		path[3], path[4], path[5], path[6])
	path[5].ParentID = "context"
	path = append(path, Entry{ID: "legacy-retry", Type: EntryTurnMarker, TurnID: "later", RunID: "run-4", TurnStatus: TurnStarted, Metadata: map[string]string{TurnKindMetadataKey: TurnKindResume, RetrySourceTurnIDMetadataKey: "continue", RetrySourceEntryIDMetadataKey: "context"}})
	projection, err := BuildProviderContext(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := projection.Messages(); len(got) != 4 || got[2].EntryID != "resume" || got[3].EntryID != "context" {
		t.Fatalf("lost retained savepoint parent: %v", got)
	}
}
