package sessiontree

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/provider"
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/session/artifact"
	"github.com/floegence/floret/v7/internal/session/contextpolicy"
	"github.com/floegence/floret/v7/internal/threadsqlite"
	"github.com/floegence/floret/v7/internal/threadsqlite/member"
	"github.com/floegence/floret/v7/observation"
	"github.com/floegence/floret/v7/storage/spi"
	"github.com/floegence/floret/v7/threadquery"
	"github.com/floegence/floret/v7/tools"
)

func openDiskMemberRepo(t *testing.T, path string, fresh bool) (*BackendRepo, *threadsqlite.Backend) {
	t.Helper()
	return openMemberWithParentPolicy(t, path, fresh, true)
}

func newTestMemberRepo(t *testing.T) (*BackendRepo, string) {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "catalog.sqlite")
	repo, _ := openDiskMemberRepo(t, path, true)
	return repo, path
}

func TestMemberBatchTurnLocatorObservesMarkersAndRollback(t *testing.T) {
	repo, _ := newTestMemberRepo(t)
	ctx := t.Context()
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "thread"}); err != nil {
		t.Fatal(err)
	}
	entries := []Entry{
		{ID: "start", TurnID: "turn", RunID: "run", Type: EntryTurnMarker, TurnStatus: TurnStarted},
		{ID: "cancel", TurnID: "turn", RunID: "run", Type: EntryCancelRequested, Payload: []byte("{}")},
		{ID: "done", TurnID: "turn", RunID: "run", Type: EntryTurnMarker, TurnStatus: TurnAborted},
		{ID: "late", TurnID: "turn", RunID: "run", Type: EntryAssistantMessage, Message: session.Message{Role: session.Assistant, Content: "late"}},
	}
	if saved, err := repo.AppendRuntimeFacts(ctx, "thread", entries); saved != nil || !errors.Is(err, ErrStaleAuthority) {
		t.Fatalf("post-terminal append: saved=%d err=%v", len(saved), err)
	}
	if meta, err := repo.Thread(ctx, "thread"); err != nil || meta.LeafID != "" {
		t.Fatalf("failed batch changed leaf: %q, %v", meta.LeafID, err)
	}
	entries[3] = Entry{ID: "next", TurnID: "other", RunID: "other-run", Type: EntryTurnMarker, TurnStatus: TurnStarted}
	if _, err := repo.AppendRuntimeFacts(ctx, "thread", entries); err != nil {
		t.Fatal(err)
	}
	if err := repo.canonicalJournalUpdate(ctx, "thread", func(mutation *canonicalJournalMutation) error {
		for _, id := range []string{"turn", "other", "turn"} {
			got, err := mutation.appendTurnLocator(id)
			if err != nil || id == "turn" && (got.Cancellation != "cancel" || got.Terminal != "done") || id == "other" && (got.Started != "next" || got.Cancellation != "" || got.Terminal != "") {
				return fmt.Errorf("turn %s: %+v, %v", id, got, err)
			}
		}
		return nil
	}, nil); err != nil {
		t.Fatal(err)
	}
}

func TestMemberExecutionInventoryFollowsPublishedOwnership(t *testing.T) {
	ctx := t.Context()
	repo, path := newTestMemberRepo(t)
	page := func(after string, limit int, expected []identity.ThreadID, hasMore bool) {
		t.Helper()
		ids, more, err := repo.MemberRecoveryThreads(ctx, after, limit)
		if err != nil || more != hasMore || !reflect.DeepEqual(ids, expected) {
			t.Fatalf("inventory after %q: %v, more=%v, err=%v", after, ids, more, err)
		}
	}
	page("", 1, nil, false)
	for _, thread := range []string{"idle", "charlie", "bravo", "alpha"} {
		if _, err := repo.CreateThread(ctx, ThreadMeta{ID: thread}); err != nil {
			t.Fatal(err)
		}
		if thread != "idle" {
			_, err := repo.AcceptTurn(ctx, AcceptTurnRequest{ThreadID: thread, TurnID: "turn", RunID: "run", LogicalRequestID: "start", RequestFingerprint: "accepted", InputRequestFingerprint: "text", Input: session.Message{Role: session.User, Content: "hello"}})
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := repo.Fork(ctx, ForkOptions{SourceThreadID: "alpha", NewThreadID: "fork"}); err != nil {
		t.Fatal(err)
	}
	if err := repo.backend.Close(); err != nil {
		t.Fatal(err)
	}
	repo, _ = openDiskMemberRepo(t, path, false)
	page("", 2, []identity.ThreadID{"alpha", "bravo"}, true)
	page("bravo", 2, []identity.ThreadID{"charlie"}, false)
	for _, thread := range []string{"alpha", "bravo"} {
		status := TurnCompleted
		if thread == "bravo" {
			status = TurnWaiting
		}
		if _, err := repo.Append(ctx, Entry{ThreadID: thread, TurnID: "turn", RunID: "run", Type: EntryTurnMarker, TurnStatus: status}, AppendOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := repo.DeleteRootTree(ctx, "charlie"); err != nil {
		t.Fatal(err)
	}
	page("", 1, []identity.ThreadID{"bravo"}, false)
}

type embeddedCompactionRepo struct{ *BackendRepo }

func (embeddedCompactionRepo) Path(context.Context, string, string) ([]Entry, error) {
	return nil, errors.New("unexpected full path read through storage wrapper")
}

func TestMemberCompactionKeepsToolExchangeWithoutRetainingPresentation(t *testing.T) {
	repo, _ := newTestMemberRepo(t)
	ctx := t.Context()
	const thread = "compaction-path"
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: thread}); err != nil {
		t.Fatal(err)
	}
	output := strings.Repeat("retained result ", 512)
	for _, entry := range []Entry{
		{Type: EntryUserMessage, Message: session.Message{Role: session.User, Content: "inspect"}},
		{Type: EntryToolCall, Message: session.Message{Role: session.Assistant, ToolName: "inspect", ToolCallID: "lookup", ToolArgs: "{}"}},
		{Type: EntryToolResult, Message: session.Message{Role: session.Tool, ToolName: "inspect", ToolCallID: "lookup", Content: output,
			Activity: &tools.ActivityPresentation{Renderer: tools.ActivityRendererStructured, Payload: tools.StructuredActivityPayload{
				Rows: []tools.StructuredActivityRow{{Content: strings.Repeat("render only", 2000), Format: tools.StructuredActivityRowFormatCode}},
			}},
		}},
	} {
		entry.ThreadID, entry.TurnID, entry.RunID = thread, "turn", "run"
		if _, err := repo.Append(ctx, entry, AppendOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	got, previous, err := CompactionContext(ctx, embeddedCompactionRepo{repo}, thread, "")
	if err != nil || previous.ID != "" || len(got) != 3 || got[2].Activity != nil {
		t.Fatalf("compaction retained presentation or failed: %v", err)
	}
	complete, err := repo.Path(ctx, thread, got[2].EntryID)
	if err != nil || len(complete) != 3 || complete[2].Message.Activity == nil || ValidateEntryIntegrity(complete[2]) != nil {
		t.Fatalf("journal lost the original presentation: %v", err)
	}
	want, err := BuildContextChecked(complete, ContextOptions{})
	if err != nil || len(want) != 3 || want[2].Content != output {
		t.Fatalf("invalid complete context: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("compaction changed tool history: %v", err)
	}
	execution, err := repo.ReadExecutionPath(ctx, thread)
	if err != nil || !reflect.DeepEqual(execution.Messages, want) {
		t.Fatalf("execution changed tool history: %v", err)
	}
}

func TestMemberExecutionPathMatchesCanonicalHistory(t *testing.T) {
	repo, _ := newTestMemberRepo(t)
	ctx := t.Context()
	const thread = "execution-path"
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: thread}); err != nil {
		t.Fatal(err)
	}
	for index := range 350 {
		entry := Entry{ThreadID: thread, TurnID: "turn", RunID: "run", Type: EntryCustom, Metadata: map[string]string{"kind": "observation"}}
		if index%37 == 0 {
			entry.Type = EntryUserMessage
			entry.Metadata = nil
			entry.Message = session.Message{Role: session.User, Content: fmt.Sprint("message ", index)}
		}
		if _, err := repo.Append(ctx, entry, AppendOptions{ID: fmt.Sprint("source-", index)}); err != nil {
			t.Fatal(err)
		}
	}
	start := time.Now()
	complete, err := repo.Path(ctx, thread, "")
	if err != nil {
		t.Fatal(err)
	}
	var projection ThreadContextProjection
	for _, entry := range complete {
		if err := projection.Observe(entry); err != nil {
			t.Fatal(err)
		}
	}
	want, err := projection.Snapshot(time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	wantMessages, err := BuildContextChecked(complete, ContextOptions{})
	if err != nil {
		t.Fatal(err)
	}
	fullTime := time.Since(start)
	start = time.Now()
	selected, err := repo.ReadExecutionPath(ctx, thread)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(wantMessages, selected.Messages) || !reflect.DeepEqual(want, selected.Context) || selected.Sources != 10 {
		t.Fatalf("execution path differs: entries=%d context_equal=%t messages_equal=%t", selected.Sources, reflect.DeepEqual(want, selected.Context), reflect.DeepEqual(wantMessages, selected.Messages))
	}
	t.Logf("full_path=%d full_elapsed=%s execution_path=%d execution_elapsed=%s", len(complete), fullTime, selected.Sources, time.Since(start))
}

func TestMemberMessageRevisionDoesNotReadUnrelatedHistoricalBodies(t *testing.T) {
	ctx := t.Context()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	repo, backend := openDiskMemberRepo(t, filepath.Join(root, "catalog.sqlite"), true)
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "thread"}); err != nil {
		t.Fatal(err)
	}
	first, err := repo.AcceptTurn(ctx, AcceptTurnRequest{ThreadID: "thread", TurnID: "one", RunID: "run-one", LogicalRequestID: "one", RequestFingerprint: "one", InputRequestFingerprint: "one-input", Input: session.Message{Role: session.User, Content: "first"}})
	if err != nil {
		t.Fatal(err)
	}
	oldBody := strings.Repeat("historical assistant body ", 4096)
	if _, err := repo.Append(ctx, Entry{ID: "old-assistant", ThreadID: "thread", ParentID: first.UserMessage.ID, TurnID: "one", RunID: "run-one", Type: EntryAssistantMessage, Message: session.Message{Role: session.Assistant, Content: oldBody}}, AppendOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Append(ctx, Entry{ID: "one-done", ThreadID: "thread", TurnID: "one", RunID: "run-one", Type: EntryTurnMarker, TurnStatus: TurnCompleted}, AppendOptions{}); err != nil {
		t.Fatal(err)
	}
	second, err := repo.AcceptTurn(ctx, AcceptTurnRequest{ThreadID: "thread", TurnID: "two", RunID: "run-two", LogicalRequestID: "two", RequestFingerprint: "two", InputRequestFingerprint: "two-input", Input: session.Message{Role: session.User, Content: "second"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Append(ctx, Entry{ID: "two-done", ThreadID: "thread", TurnID: "two", RunID: "run-two", Type: EntryTurnMarker, TurnStatus: TurnCompleted}, AppendOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := repo.PrepareQueryThread(ctx, "thread"); err != nil {
		t.Fatal(err)
	}
	readiness, err := repo.ReadMessageRevisionReadiness(ctx, "thread")
	if err != nil || readiness.Source.ID != second.UserMessage.ID || readiness.SourceOrdinal != 3 {
		t.Fatalf("editable source position=%+v err=%v", readiness, err)
	}
	file, err := backend.Catalog.Resolve(ctx, "thread")
	if err != nil {
		t.Fatal(err)
	}
	if err := backend.Files.Update(ctx, file, func(tx *sql.Tx) error {
		result, err := tx.ExecContext(ctx, `UPDATE content_blocks SET sha256=zeroblob(32) WHERE object_seq IN (SELECT seq FROM history_events WHERE scope_key='body:entry:assistant_message:content')`)
		if err != nil {
			return err
		}
		count, err := result.RowsAffected()
		if err != nil || count == 0 {
			return fmt.Errorf("historical body blocks affected=%d err=%v", count, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	_, err = repo.AcceptTurn(ctx, AcceptTurnRequest{ThreadID: "thread", TurnID: "edit-turn", RunID: "edit-run", LogicalRequestID: "edit", RequestFingerprint: "edit", InputRequestFingerprint: "edit-input", Input: session.Message{Role: session.User, Content: "replacement"}, EditSourceEntryID: second.UserMessage.ID, EditExpectedInput: second.UserMessage.Message})
	if err != nil {
		t.Fatalf("edit admission read unrelated historical body: %v", err)
	}
	revision, err := repo.Entry(ctx, "thread", "message-edit:edit")
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeMessageRevision(revision)
	if err != nil || decoded.SourceEntryID != second.UserMessage.ID {
		t.Fatalf("unexpected revision: %+v %v", decoded, err)
	}
}

func TestMemberMessageRevisionRejectsUnreadyQueryWithoutRebuildingHistory(t *testing.T) {
	ctx := t.Context()
	repo, _ := newTestMemberRepo(t)
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "thread"}); err != nil {
		t.Fatal(err)
	}
	first, err := repo.AcceptTurn(ctx, AcceptTurnRequest{ThreadID: "thread", TurnID: "one", RunID: "run-one", LogicalRequestID: "one", RequestFingerprint: "one", InputRequestFingerprint: "one-input", Input: session.Message{Role: session.User, Content: "first"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Append(ctx, Entry{ThreadID: "thread", TurnID: "one", RunID: "run-one", Type: EntryAssistantMessage, Message: session.Message{Role: session.Assistant, Content: strings.Repeat("discarded historical answer ", 4096)}}, AppendOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.FinishTurn(ctx, FinishTurnRequest{ThreadID: "thread", TurnID: "one", RunID: "run-one", TerminalEntryID: "one-done", OutcomeFingerprint: "one-done", Status: TurnCompleted}); err != nil {
		t.Fatal(err)
	}
	second, err := repo.AcceptTurn(ctx, AcceptTurnRequest{ThreadID: "thread", TurnID: "two", RunID: "run-two", LogicalRequestID: "two", RequestFingerprint: "two", InputRequestFingerprint: "two-input", Input: session.Message{Role: session.User, Content: "second"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.FinishTurn(ctx, FinishTurnRequest{ThreadID: "thread", TurnID: "two", RunID: "run-two", TerminalEntryID: "two-done", OutcomeFingerprint: "two-done", Status: TurnCompleted}); err != nil {
		t.Fatal(err)
	}
	if err := repo.PrepareQueryThread(ctx, "thread"); err != nil {
		t.Fatal(err)
	}
	backend, ok := repo.backend.(*threadsqlite.Backend)
	if !ok {
		t.Fatalf("unexpected backend type %T", repo.backend)
	}
	file, err := backend.Catalog.Resolve(ctx, "thread")
	if err != nil {
		t.Fatal(err)
	}
	if err := backend.Files.Update(ctx, file, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `UPDATE floret_thread_header SET read_leaf_seq=NULL WHERE singleton=1`); err != nil {
			return err
		}
		result, err := tx.ExecContext(ctx, `UPDATE content_blocks SET sha256=zeroblob(32) WHERE object_seq IN (SELECT seq FROM history_events WHERE scope_key='body:entry:assistant_message:content')`)
		if err != nil {
			return err
		}
		count, err := result.RowsAffected()
		if err != nil || count == 0 {
			return fmt.Errorf("historical body blocks affected=%d err=%v", count, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	_, err = repo.AcceptTurn(ctx, AcceptTurnRequest{ThreadID: "thread", TurnID: "edit-turn", RunID: "edit-run", LogicalRequestID: "edit", RequestFingerprint: "edit", InputRequestFingerprint: "edit-input", Input: session.Message{Role: session.User, Content: "replacement"}, EditSourceEntryID: second.UserMessage.ID, EditExpectedInput: second.UserMessage.Message})
	if !errors.Is(err, ErrAuthorityCorrupt) {
		t.Fatalf("edit with an unready query projection should fail without rebuilding history: %v", err)
	}
	if _, err := repo.Entry(ctx, "thread", "message-edit:edit"); !errors.Is(err, ErrEntryNotFound) {
		t.Fatalf("failed edit published a revision: %v (first source %s)", err, first.UserMessage.ID)
	}
}

func TestLegacyMemberMessageRevisionValidationDoesNotReadHistoricalBodies(t *testing.T) {
	ctx := t.Context()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "catalog.sqlite")
	repo, backend := openDiskMemberRepo(t, path, true)
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "thread"}); err != nil {
		t.Fatal(err)
	}
	_, err = repo.AcceptTurn(ctx, AcceptTurnRequest{ThreadID: "thread", TurnID: "one", RunID: "run-one", LogicalRequestID: "one", RequestFingerprint: "one", InputRequestFingerprint: "one-input", Input: session.Message{Role: session.User, Content: "first"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Append(ctx, Entry{ThreadID: "thread", TurnID: "one", RunID: "run-one", Type: EntryAssistantMessage, Message: session.Message{Role: session.Assistant, Content: strings.Repeat("unrelated historical answer ", 2048)}}, AppendOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.FinishTurn(ctx, FinishTurnRequest{ThreadID: "thread", TurnID: "one", RunID: "run-one", TerminalEntryID: "one-done", OutcomeFingerprint: "one-done", Status: TurnCompleted}); err != nil {
		t.Fatal(err)
	}
	second, err := repo.AcceptTurn(ctx, AcceptTurnRequest{ThreadID: "thread", TurnID: "two", RunID: "run-two", LogicalRequestID: "two", RequestFingerprint: "two", InputRequestFingerprint: "two-input", Input: session.Message{Role: session.User, Content: strings.Repeat("editable input ", 4096)}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.FinishTurn(ctx, FinishTurnRequest{ThreadID: "thread", TurnID: "two", RunID: "run-two", TerminalEntryID: "two-done", OutcomeFingerprint: "two-done", Status: TurnCompleted}); err != nil {
		t.Fatal(err)
	}
	pathEntries, err := repo.Path(ctx, "thread", "")
	if err != nil {
		t.Fatal(err)
	}
	request := AcceptTurnRequest{ThreadID: "thread", LogicalRequestID: "legacy-edit", InputRequestFingerprint: "legacy-input", EditSourceEntryID: second.UserMessage.ID, EditExpectedInput: second.UserMessage.Message}
	revision, err := prepareMessageRevision(pathEntries, request, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Append(ctx, revision, AppendOptions{Root: revision.ParentID == ""}); err != nil {
		t.Fatal(err)
	}
	stored, err := repo.Entry(ctx, "thread", revision.ID)
	if err != nil {
		t.Fatal(err)
	}
	file, err := backend.Catalog.Resolve(ctx, "thread")
	if err != nil {
		t.Fatal(err)
	}
	if err := backend.Files.Update(ctx, file, func(tx *sql.Tx) error {
		result, err := tx.ExecContext(ctx, `UPDATE content_blocks SET sha256=zeroblob(32) WHERE object_seq IN (SELECT seq FROM history_events WHERE scope_key='body:entry:assistant_message:content')`)
		if err != nil {
			return err
		}
		count, err := result.RowsAffected()
		if err != nil || count == 0 {
			return fmt.Errorf("historical body blocks affected=%d err=%v", count, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.ValidateMessageRevision(ctx, "thread", stored); err != nil {
		t.Fatalf("legacy revision validation read unrelated historical body: %v", err)
	}
	if err := backend.Files.Update(ctx, file, func(tx *sql.Tx) error {
		result, err := tx.ExecContext(ctx, `UPDATE content_blocks SET sha256=zeroblob(32) WHERE object_seq IN (SELECT seq FROM history_events WHERE scope_key='body:entry:user_message:content')`)
		if err != nil {
			return err
		}
		count, err := result.RowsAffected()
		if err != nil || count == 0 {
			return fmt.Errorf("selected source body blocks affected=%d err=%v", count, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.ValidateMessageRevision(ctx, "thread", stored); !errors.Is(err, member.ErrContentIntegrity) {
		t.Fatalf("corrupt selected source accepted: %v", err)
	}
}

func TestMemberMessageRevisionCarriesValidatedContextAcrossRestart(t *testing.T) {
	ctx := t.Context()
	repo, path := newTestMemberRepo(t)
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "thread"}); err != nil {
		t.Fatal(err)
	}
	first, err := repo.AcceptTurn(ctx, AcceptTurnRequest{ThreadID: "thread", TurnID: "one", RunID: "run-one", LogicalRequestID: "one", RequestFingerprint: "one", InputRequestFingerprint: "one-input", Input: session.Message{Role: session.User, Content: "original"}})
	if err != nil {
		t.Fatal(err)
	}
	policy, err := NewThreadContextPolicyEntry("thread", "one", "run-one", "test", "model", contextpolicy.Policy{ContextWindowTokens: 64000})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Append(ctx, policy, AppendOptions{}); err != nil {
		t.Fatal(err)
	}
	status, err := NewThreadContextStatusEntry(observation.ContextStatus{
		ThreadID: "thread", TurnID: "one", RunID: "run-one", Provider: "test", Model: "model",
		Phase: observation.ContextPhaseProviderUsage, Status: observation.ContextStatusStable,
		Usage: observation.ProviderUsage{Available: true, InputTokensReported: true, InputTokenScope: "request_input", InputTokens: 80, OutputTokens: 20},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Append(ctx, status, AppendOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Append(ctx, Entry{ThreadID: "thread", TurnID: "one", RunID: "run-one", Type: EntryTurnMarker, TurnStatus: TurnCompleted}, AppendOptions{}); err != nil {
		t.Fatal(err)
	}
	edit := AcceptTurnRequest{ThreadID: "thread", TurnID: "two", RunID: "run-two", LogicalRequestID: "edit", RequestFingerprint: "edit", InputRequestFingerprint: "edit-input", Input: session.Message{Role: session.User, Content: "replacement"}, EditSourceEntryID: first.UserMessage.ID, EditExpectedInput: first.UserMessage.Message}
	if _, err := repo.AcceptTurn(ctx, edit); err != nil {
		t.Fatal(err)
	}
	validate := func() {
		t.Helper()
		entry, err := repo.Entry(ctx, "thread", "message-edit:edit")
		if err != nil {
			t.Fatal(err)
		}
		revision, err := DecodeMessageRevision(entry)
		if err != nil || revision.Context == nil || revision.Context.Model.Model != "model" || revision.UsageTotals == nil || revision.UsageTotals.InputTokens != 80 {
			t.Fatalf("revision context=%+v totals=%+v err=%v", revision.Context, revision.UsageTotals, err)
		}
		if _, err := repo.ValidateMessageRevision(ctx, "thread", entry); err != nil {
			t.Fatalf("validate revision: %v", err)
		}
		assertContextProjection(t, repo, "thread")
	}
	validate()
	if err := repo.backend.Close(); err != nil {
		t.Fatal(err)
	}
	repo, _ = openDiskMemberRepo(t, path, false)
	validate()
}

func TestMemberMessageRevisionSuffixBarriersRejectUnknownEffectsAndSteering(t *testing.T) {
	ctx := t.Context()
	t.Run("unknown effect", func(t *testing.T) {
		repo, _ := newTestMemberRepo(t)
		if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "unknown"}); err != nil {
			t.Fatal(err)
		}
		accepted, err := repo.AcceptTurn(ctx, AcceptTurnRequest{ThreadID: "unknown", TurnID: "turn", RunID: "run", LogicalRequestID: "input", RequestFingerprint: "input", InputRequestFingerprint: "input", Input: session.Message{Role: session.User, Content: "original"}})
		if err != nil {
			t.Fatal(err)
		}
		call := Entry{ID: "tool-call", ThreadID: "unknown", TurnID: "turn", RunID: "run", Type: EntryToolCall, Message: session.Message{Role: session.Assistant, ToolCallID: "call", ToolName: "subagents", ToolArgs: `{}`}}
		if _, err := repo.AppendRuntimeFacts(ctx, "unknown", []Entry{call}); err != nil {
			t.Fatal(err)
		}
		prepared, err := repo.PrepareEffectAttempt(ctx, PrepareEffectAttemptRequest{Invocation: EffectInvocationIdentity{ThreadID: "unknown", TurnID: "turn", RunID: "run", ToolCallID: "call", ToolName: "subagents", ArgumentHash: StableHash(`{}`)}, RequestFingerprint: "effect", Now: time.Now()})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := repo.BeginEffectDispatch(ctx, BeginEffectDispatchRequest{EffectAttemptID: prepared.Attempt.EffectAttemptID, RequestFingerprint: "effect", AuthorizationProofHash: "proof", Now: time.Now()}); err != nil {
			t.Fatal(err)
		}
		if _, err := repo.FailUnknownEffectTurn(ctx, FailUnknownEffectTurnRequest{ThreadID: "unknown", TurnID: "turn", RunID: "run", Now: time.Now()}); err != nil {
			t.Fatal(err)
		}
		meta, err := repo.Thread(ctx, "unknown")
		if err != nil {
			t.Fatal(err)
		}
		err = repo.viewThreadRecords(ctx, "unknown", func(tx spi.ReadTx) error {
			journal := member.From(tx)
			event, err := journal.Entry(accepted.UserMessage.ID)
			if err != nil {
				return err
			}
			source, err := memberPathEntry(journal, event)
			if err != nil {
				return err
			}
			return validateMemberRevisionBarriers(ctx, tx, meta, source)
		})
		if !errors.Is(err, ErrEffectOutcomeUnknown) {
			t.Fatalf("unknown effect barrier=%v", err)
		}
	})
	t.Run("applied steering", func(t *testing.T) {
		repo, _ := newTestMemberRepo(t)
		if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "steering"}); err != nil {
			t.Fatal(err)
		}
		accepted, err := repo.AcceptTurn(ctx, AcceptTurnRequest{ThreadID: "steering", TurnID: "turn", RunID: "run", LogicalRequestID: "input", RequestFingerprint: "input", InputRequestFingerprint: "input", Input: session.Message{Role: session.User, Content: "original"}})
		if err != nil {
			t.Fatal(err)
		}
		request := Entry{ID: "steering-request", ThreadID: "steering", TurnID: "turn", RunID: "run", Type: EntrySteeringRequested, RequestKey: "steering-request", RequestFingerprint: "steering-request", Message: session.Message{Role: session.User, Content: "new direction"}}
		if _, err := repo.AppendRuntimeFacts(ctx, "steering", []Entry{request}); err != nil {
			t.Fatal(err)
		}
		payload, err := json.Marshal(SteeringResolution{SteeringID: request.ID})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := repo.AppendRuntimeFacts(ctx, "steering", []Entry{{ID: "steering-applied", ThreadID: "steering", TurnID: "turn", RunID: "run", Type: EntrySteeringApplied, Payload: payload}}); err != nil {
			t.Fatal(err)
		}
		if _, err := repo.FinishTurn(ctx, FinishTurnRequest{ThreadID: "steering", TurnID: "turn", RunID: "run", TerminalEntryID: "done", OutcomeFingerprint: "done", Status: TurnCompleted}); err != nil {
			t.Fatal(err)
		}
		meta, err := repo.Thread(ctx, "steering")
		if err != nil {
			t.Fatal(err)
		}
		err = repo.viewThreadRecords(ctx, "steering", func(tx spi.ReadTx) error {
			journal := member.From(tx)
			event, err := journal.Entry(accepted.UserMessage.ID)
			if err != nil {
				return err
			}
			source, err := memberPathEntry(journal, event)
			if err != nil {
				return err
			}
			return validateMemberRevisionBarriers(ctx, tx, meta, source)
		})
		if !errors.Is(err, ErrRequestConflict) {
			t.Fatalf("steering barrier=%v", err)
		}
	})
}

func TestMemberMessageRevisionReadinessRejectsHostWorkBoundaries(t *testing.T) {
	for _, test := range []struct {
		name  string
		state string
		want  error
	}{
		{name: "pending", state: "bound", want: ErrActiveTurn},
		{name: "unknown", state: "unknown", want: ErrEffectOutcomeUnknown},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := t.Context()
			repo, _ := newTestMemberRepo(t)
			const thread = "message-revision-work"
			if _, err := repo.CreateThread(ctx, ThreadMeta{ID: thread}); err != nil {
				t.Fatal(err)
			}
			if _, err := repo.AcceptTurn(ctx, AcceptTurnRequest{
				ThreadID: thread, TurnID: "turn", RunID: "run", LogicalRequestID: "input",
				RequestFingerprint: "input", InputRequestFingerprint: "input",
				Input: session.Message{Role: session.User, Content: "editable input"},
			}); err != nil {
				t.Fatal(err)
			}
			call := Entry{ID: "call", ThreadID: thread, TurnID: "turn", RunID: "run", Type: EntryToolCall, Message: session.Message{Role: session.Assistant, ToolCallID: "call", ToolName: "shell", ToolArgs: `{}`}}
			if _, err := repo.AppendRuntimeFacts(ctx, thread, []Entry{call}); err != nil {
				t.Fatal(err)
			}
			invocation := EffectInvocationIdentity{ThreadID: thread, TurnID: "turn", RunID: "run", ToolCallID: "call", ToolName: "shell", ArgumentHash: StableHash(`{}`)}
			prepared, err := repo.PrepareEffectAttempt(ctx, PrepareEffectAttemptRequest{Invocation: invocation, RequestFingerprint: "effect"})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := repo.BeginEffectDispatch(ctx, BeginEffectDispatchRequest{EffectAttemptID: prepared.Attempt.EffectAttemptID, RequestFingerprint: "effect", AuthorizationProofHash: "proof"}); err != nil {
				t.Fatal(err)
			}
			work := HostWork{ID: "work", ExecutorID: "executor", Invocation: invocation, State: "bound"}
			if _, err := repo.BindHostWork(ctx, work); err != nil {
				t.Fatal(err)
			}
			if test.state == "unknown" {
				if _, err := repo.SettleHostWork(ctx, HostWorkSettlement{ThreadID: thread, ID: work.ID, ExecutorID: work.ExecutorID, State: "unknown", Notice: "outcome unknown", OutputUnavailable: true}); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := repo.ReadMessageRevisionReadiness(ctx, thread); !errors.Is(err, test.want) {
				t.Fatalf("message revision accepted %s host work: %v", test.state, err)
			}
		})
	}
}

func TestMemberControlBoundaryReadStartsAtSelectedInput(t *testing.T) {
	ctx := t.Context()
	repo, _ := newTestMemberRepo(t)
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "thread"}); err != nil {
		t.Fatal(err)
	}
	var source Entry
	const turns = 40
	for index := range turns {
		turn := fmt.Sprintf("turn-%d", index)
		run := fmt.Sprintf("run-%d", index)
		accepted, err := repo.AcceptTurn(ctx, AcceptTurnRequest{ThreadID: "thread", TurnID: turn, RunID: run, LogicalRequestID: turn, RequestFingerprint: turn, InputRequestFingerprint: turn + "-input", Input: session.Message{Role: session.User, Content: turn}})
		if err != nil {
			t.Fatal(err)
		}
		if index == turns/2-1 {
			source = accepted.UserMessage
		}
		if _, err := repo.Append(ctx, Entry{ThreadID: "thread", TurnID: turn, RunID: run, Type: EntryTurnMarker, TurnStatus: TurnCompleted}, AppendOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	meta, err := repo.Thread(ctx, "thread")
	if err != nil {
		t.Fatal(err)
	}
	var visited []member.EntryEvent
	if err := repo.viewThreadRecords(ctx, "thread", func(tx spi.ReadTx) error {
		journal := member.From(tx)
		return journal.VisitControlBoundariesAfter(meta.LeafID, source.ID, func(event member.EntryEvent) error {
			visited = append(visited, event)
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	want := 2*(turns-turns/2) + 1
	if len(visited) != want {
		t.Fatalf("control boundary count=%d want=%d", len(visited), want)
	}
	for _, event := range visited {
		if event.Number <= source.PathDepth-1 {
			t.Fatalf("read prefix boundary %s at %d for source depth %d", event.ID, event.Number, source.PathDepth)
		}
	}
}

func TestMemberRetryRetainsCustomSavePointParent(t *testing.T) {
	ctx := t.Context()
	repo, _ := newTestMemberRepo(t)
	const thread = "retry-save-point-parent"
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: thread}); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.AcceptTurn(ctx, AcceptTurnRequest{ThreadID: thread, TurnID: "source-turn", RunID: "source-run", LogicalRequestID: "source-request", RequestFingerprint: "source-fingerprint", InputRequestFingerprint: "source-input", Input: session.Message{Role: session.User, Content: "continue the task"}}); err != nil {
		t.Fatal(err)
	}
	anchor, err := repo.Append(ctx, Entry{ThreadID: thread, TurnID: "source-turn", RunID: "source-run", Type: EntryCustom, Metadata: map[string]string{"kind": "observation"}}, AppendOptions{ID: "retry-anchor"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := AppendTurnMarker(ctx, repo, thread, "source-turn", "source-run", TurnSavePoint, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := AppendTurnMarker(ctx, repo, thread, "source-turn", "source-run", TurnFailed, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.AcceptTurn(ctx, AcceptTurnRequest{ThreadID: thread, TurnID: "retry-turn", RunID: "retry-run", LogicalRequestID: "retry-request", RequestFingerprint: "retry-fingerprint", RetrySourceTurnID: "source-turn", RetrySourceEntryID: anchor.ID}); err != nil {
		t.Fatalf("retry from custom save-point parent: %v", err)
	}
	path, err := repo.ReadExecutionPath(ctx, thread)
	if err != nil {
		t.Fatalf("read retried execution path: %v", err)
	}
	if len(path.Messages) != 1 || path.Messages[0].Role != session.User || path.Messages[0].Content != "continue the task" {
		t.Fatalf("retry provider messages=%+v", path.Messages)
	}
}

func TestMemberExecutionSkipsOnlyCompactedToolOutput(t *testing.T) {
	repo, _ := newTestMemberRepo(t)
	ctx := t.Context()
	const thread = "compacted-tools"
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: thread}); err != nil {
		t.Fatal(err)
	}
	appendEntry := func(id string, entry Entry) {
		t.Helper()
		entry.ThreadID, entry.TurnID, entry.RunID = thread, "turn", "run"
		if _, err := repo.Append(ctx, entry, AppendOptions{ID: id}); err != nil {
			t.Fatal(err)
		}
	}
	output := strings.Repeat("tool result 世", 1000)
	appendEntry("user", Entry{Type: EntryUserMessage, Message: session.Message{Role: session.User, Content: "keep this request"}})
	for _, call := range []string{"old", "kept"} {
		appendEntry(call, Entry{Type: EntryToolCall, Message: session.Message{Role: session.Assistant, ToolCallID: call, ToolName: "terminal", ToolArgs: "{}"}})
		appendEntry(call+"-result", Entry{Type: EntryToolResult, Message: session.Message{Role: session.Tool, ToolCallID: call, ToolName: "terminal", Content: output + call}})
	}
	appendEntry("checkpoint", Entry{Type: EntryCompaction, Summary: "summary", CompactedThroughEntryID: "old-result", FirstKeptEntryID: "kept", KeptUserEntryIDs: []string{"user"}})
	complete, err := repo.Path(ctx, thread, "")
	if err != nil {
		t.Fatal(err)
	}
	want, err := BuildContextChecked(complete, ContextOptions{})
	if err != nil {
		t.Fatal(err)
	}
	got, err := repo.ReadExecutionPath(ctx, thread)
	if err != nil || got.Sources != 5 || !reflect.DeepEqual(want, got.Messages) {
		t.Fatalf("sources=%d equal=%t err=%v", got.Sources, reflect.DeepEqual(want, got.Messages), err)
	}
}

func TestMemberExecutionStartsAtLatestCheckpointAndReadsOnlyRetainedUsers(t *testing.T) {
	ctx := t.Context()
	repo, backend := openDiskMemberRepo(t, filepath.Join(t.TempDir(), "catalog.sqlite"), true)
	const thread = "bounded-checkpoint"
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: thread}); err != nil {
		t.Fatal(err)
	}
	for index := range 128 {
		entry := Entry{ID: fmt.Sprintf("old-%03d", index), ThreadID: thread, Type: EntryUserMessage, Message: session.Message{Role: session.User, Content: strings.Repeat(fmt.Sprintf("old-%03d ", index), 700)}}
		if _, err := repo.Append(ctx, entry, AppendOptions{ID: entry.ID}); err != nil {
			t.Fatal(err)
		}
	}
	lastOld := "old-127"
	if _, err := repo.Append(ctx, Entry{ID: "tail", ThreadID: thread, Type: EntryUserMessage, Message: session.Message{Role: session.User, Content: "recent request"}}, AppendOptions{ID: "tail"}); err != nil {
		t.Fatal(err)
	}
	firstCheckpoint := Entry{ID: "checkpoint-1", ThreadID: thread, Type: EntryCompaction, Summary: "first validated history summary", CompactedThroughEntryID: lastOld, FirstKeptEntryID: "tail", KeptUserEntryIDs: []string{"old-000"}}
	if _, err := repo.Append(ctx, firstCheckpoint, AppendOptions{ID: firstCheckpoint.ID}); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Append(ctx, Entry{ID: "tail-2", ThreadID: thread, Type: EntryUserMessage, Message: session.Message{Role: session.User, Content: "newest request"}}, AppendOptions{ID: "tail-2"}); err != nil {
		t.Fatal(err)
	}
	checkpoint := Entry{ID: "checkpoint-2", ThreadID: thread, Type: EntryCompaction, Summary: "latest validated history summary", CompactedThroughEntryID: "tail", FirstKeptEntryID: "tail-2", KeptUserEntryIDs: []string{"old-000"}}
	if _, err := repo.Append(ctx, checkpoint, AppendOptions{ID: checkpoint.ID}); err != nil {
		t.Fatal(err)
	}
	complete, err := repo.Path(ctx, thread, "")
	if err != nil {
		t.Fatal(err)
	}
	want, err := BuildContextChecked(complete, ContextOptions{})
	if err != nil {
		t.Fatal(err)
	}
	file, err := backend.Catalog.Resolve(ctx, identity.ThreadID(thread))
	if err != nil {
		t.Fatal(err)
	}
	if err := backend.Files.Update(ctx, file, func(sqlTx *sql.Tx) error {
		journal, err := member.OpenJournal(ctx, sqlTx, identity.ThreadID(thread), false)
		if err != nil {
			return err
		}
		event, err := journal.Entry("old-001")
		if err != nil {
			return err
		}
		data, err := readMemberEntryData(journal, event)
		if err != nil {
			return err
		}
		ref, found := data.Bodies["content"]
		if !found || ref.Object == 0 {
			return errors.New("expected a separate old message body")
		}
		result, err := sqlTx.ExecContext(ctx, `UPDATE content_blocks SET sha256=zeroblob(32) WHERE object_seq=? AND part=0`, ref.Object)
		if err != nil {
			return err
		}
		if count, err := result.RowsAffected(); err != nil || count == 0 {
			return errors.Join(errors.New("corrupt old message body"), err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	selected, err := repo.ReadExecutionPath(ctx, thread)
	if err != nil {
		t.Fatalf("checkpointed read touched compacted body: %v", err)
	}
	if selected.Sources != 4 || !reflect.DeepEqual(want, selected.Messages) {
		t.Fatalf("sources=%d messages_equal=%t", selected.Sources, reflect.DeepEqual(want, selected.Messages))
	}
}

func checkpointRetryFixture(t *testing.T, currentRetry bool) (*BackendRepo, *threadsqlite.Backend, string) {
	t.Helper()
	ctx := t.Context()
	repo, backend := openDiskMemberRepo(t, filepath.Join(t.TempDir(), "catalog.sqlite"), true)
	const thread = "checkpoint-after-completed-retry"
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: thread}); err != nil {
		t.Fatal(err)
	}
	for index := range 128 {
		id := fmt.Sprintf("old-user-%03d", index)
		entry := Entry{ID: id, ThreadID: thread, Type: EntryUserMessage, Message: session.Message{Role: session.User, Content: strings.Repeat(fmt.Sprintf("old history %03d ", index), 1000)}}
		if _, err := repo.Append(ctx, entry, AppendOptions{ID: id}); err != nil {
			t.Fatal(err)
		}
	}
	source, err := repo.AcceptTurn(ctx, AcceptTurnRequest{ThreadID: thread, TurnID: "source-turn", RunID: "source-run", LogicalRequestID: "source-request", RequestFingerprint: "source-fingerprint", InputRequestFingerprint: "source-input", Input: session.Message{Role: session.User, Content: "source request"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Append(ctx, Entry{ThreadID: thread, TurnID: "source-turn", RunID: "source-run", Type: EntryAssistantMessage, Message: session.Message{Role: session.Assistant, Content: "source response"}}, AppendOptions{}); err != nil {
		t.Fatal(err)
	}
	checkpoint := Entry{ID: "checkpoint", ThreadID: thread, Type: EntryCompaction, Summary: "retained checkpoint summary", CompactedThroughEntryID: "old-user-127", FirstKeptEntryID: source.UserMessage.ID, KeptUserEntryIDs: []string{"old-user-000"}}
	if _, err := repo.Append(ctx, checkpoint, AppendOptions{ID: checkpoint.ID}); err != nil {
		t.Fatal(err)
	}
	anchor, err := repo.Append(ctx, Entry{ThreadID: thread, TurnID: "source-turn", RunID: "source-run", Type: EntryCustom, Metadata: map[string]string{"kind": "observation"}}, AppendOptions{ID: "retry-anchor"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := AppendTurnMarker(ctx, repo, thread, "source-turn", "source-run", TurnSavePoint, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := AppendTurnMarker(ctx, repo, thread, "source-turn", "source-run", TurnFailed, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.AcceptTurn(ctx, AcceptTurnRequest{ThreadID: thread, TurnID: "retry-turn", RunID: "retry-run", LogicalRequestID: "retry-request", RequestFingerprint: "retry-fingerprint", RetrySourceTurnID: "source-turn", RetrySourceEntryID: anchor.ID}); err != nil {
		t.Fatal(err)
	}
	if !currentRetry {
		if _, err := repo.Append(ctx, Entry{ThreadID: thread, TurnID: "retry-turn", RunID: "retry-run", Type: EntryAssistantMessage, Message: session.Message{Role: session.Assistant, Content: "retry response"}}, AppendOptions{}); err != nil {
			t.Fatal(err)
		}
		if _, err := AppendTurnMarker(ctx, repo, thread, "retry-turn", "retry-run", TurnCompleted, nil); err != nil {
			t.Fatal(err)
		}
		if _, err := repo.AcceptTurn(ctx, AcceptTurnRequest{ThreadID: thread, TurnID: "next-turn", RunID: "next-run", LogicalRequestID: "next-request", RequestFingerprint: "next-fingerprint", InputRequestFingerprint: "next-input", Input: session.Message{Role: session.User, Content: "next request"}}); err != nil {
			t.Fatal(err)
		}
	}
	return repo, backend, thread
}

func corruptCheckpointedBody(t *testing.T, backend *threadsqlite.Backend, thread string) {
	t.Helper()
	ctx := t.Context()
	file, err := backend.Catalog.Resolve(ctx, identity.ThreadID(thread))
	if err != nil {
		t.Fatal(err)
	}
	if err := backend.Files.Update(ctx, file, func(sqlTx *sql.Tx) error {
		journal, err := member.OpenJournal(ctx, sqlTx, identity.ThreadID(thread), false)
		if err != nil {
			return err
		}
		event, err := journal.Entry("old-user-001")
		if err != nil {
			return err
		}
		data, err := readMemberEntryData(journal, event)
		if err != nil {
			return err
		}
		ref, found := data.Bodies["content"]
		if !found || ref.Object == 0 {
			return errors.New("expected a separate compacted message body")
		}
		result, err := sqlTx.ExecContext(ctx, `UPDATE content_blocks SET sha256=zeroblob(32) WHERE object_seq=? AND part=0`, ref.Object)
		if err != nil {
			return err
		}
		if count, err := result.RowsAffected(); err != nil || count == 0 {
			return errors.Join(errors.New("corrupt compacted message body"), err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestMemberExecutionAfterCompletedRetryStaysAtLatestCheckpoint(t *testing.T) {
	repo, backend, thread := checkpointRetryFixture(t, false)
	corruptCheckpointedBody(t, backend, thread)
	selected, err := repo.ReadExecutionPath(t.Context(), thread)
	if err != nil {
		t.Fatalf("execution after completed retry read compacted history: %v", err)
	}
	if len(selected.Messages) < 4 || selected.Messages[0].Role != session.User || !strings.Contains(selected.Messages[0].Content, "retained checkpoint summary") {
		t.Fatalf("execution messages lost checkpoint context: %+v", selected.Messages)
	}
	if selected.Sources >= 64 {
		t.Fatalf("execution materialized %d historical sources after compaction", selected.Sources)
	}
	if selected.Messages[len(selected.Messages)-1].Content != "next request" {
		t.Fatalf("latest request = %+v", selected.Messages[len(selected.Messages)-1])
	}
}

func TestMemberExecutionForCurrentRetryStillChecksCompleteHistory(t *testing.T) {
	repo, backend, thread := checkpointRetryFixture(t, true)
	corruptCheckpointedBody(t, backend, thread)
	if _, err := repo.ReadExecutionPath(t.Context(), thread); !errors.Is(err, member.ErrContentIntegrity) {
		t.Fatalf("current Retry did not validate its complete source history: %v", err)
	}
}

func TestMemberExecutionLoadsRetainedSteeringDependency(t *testing.T) {
	ctx := t.Context()
	repo, _ := newTestMemberRepo(t)
	const thread = "retained-steering"
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: thread}); err != nil {
		t.Fatal(err)
	}
	appendEntry := func(entry Entry) {
		t.Helper()
		entry.ThreadID, entry.TurnID, entry.RunID = thread, "turn", "run"
		if _, err := repo.Append(ctx, entry, AppendOptions{ID: entry.ID}); err != nil {
			t.Fatal(err)
		}
	}
	appendEntry(Entry{ID: "cut-user", Type: EntryUserMessage, Message: session.Message{Role: session.User, Content: "old request"}})
	appendEntry(Entry{ID: "steering-request", Type: EntrySteeringRequested, RequestKey: "steering-request", RequestFingerprint: "fingerprint", Message: session.Message{Role: session.User, Content: "retain this correction"}})
	appendEntry(Entry{ID: "steering-applied", Type: EntrySteeringApplied, Payload: json.RawMessage(`{"steering_id":"steering-request"}`)})
	appendEntry(Entry{ID: "checkpoint", Type: EntryCompaction, Summary: "earlier request summarized", CompactedThroughEntryID: "cut-user", FirstKeptEntryID: "steering-applied"})
	complete, err := repo.Path(ctx, thread, "")
	if err != nil {
		t.Fatal(err)
	}
	want, err := BuildContextChecked(complete, ContextOptions{})
	if err != nil {
		t.Fatal(err)
	}
	selected, err := repo.ReadExecutionPath(ctx, thread)
	if err != nil {
		t.Fatal(err)
	}
	if selected.Sources != 4 || !reflect.DeepEqual(want, selected.Messages) {
		t.Fatalf("sources=%d messages_equal=%t", selected.Sources, reflect.DeepEqual(want, selected.Messages))
	}
}

func TestMemberExecutionLoadsCancelledSteeringDependencyAfterCheckpoint(t *testing.T) {
	ctx := t.Context()
	repo, _ := newTestMemberRepo(t)
	const thread = "cancelled-steering"
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: thread}); err != nil {
		t.Fatal(err)
	}
	appendEntry := func(entry Entry) {
		t.Helper()
		entry.ThreadID, entry.TurnID, entry.RunID = thread, "turn", "run"
		if _, err := repo.Append(ctx, entry, AppendOptions{ID: entry.ID}); err != nil {
			t.Fatal(err)
		}
	}
	appendEntry(Entry{ID: "cut-user", Type: EntryUserMessage, Message: session.Message{Role: session.User, Content: "old request"}})
	appendEntry(Entry{ID: "steering-request", Type: EntrySteeringRequested, RequestKey: "steering-request", RequestFingerprint: "fingerprint", Message: session.Message{Role: session.User, Content: "pending direction"}})
	appendEntry(Entry{ID: "tail-user", Type: EntryUserMessage, Message: session.Message{Role: session.User, Content: "continue"}})
	appendEntry(Entry{ID: "checkpoint", Type: EntryCompaction, Summary: "prior context", CompactedThroughEntryID: "cut-user", FirstKeptEntryID: "tail-user"})
	appendEntry(Entry{ID: "steering-cancelled", Type: EntrySteeringCancelled, Payload: json.RawMessage(`{"steering_id":"steering-request","reason":"stopped"}`)})
	complete, err := repo.Path(ctx, thread, "")
	if err != nil {
		t.Fatal(err)
	}
	want, err := BuildContextChecked(complete, ContextOptions{})
	if err != nil {
		t.Fatal(err)
	}
	selected, err := repo.ReadExecutionPath(ctx, thread)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(want, selected.Messages) {
		t.Fatalf("messages_equal=%t", reflect.DeepEqual(want, selected.Messages))
	}
}

func TestMemberExecutionRetainsCheckpointTurnGoalPreparation(t *testing.T) {
	ctx := t.Context()
	repo, _ := newTestMemberRepo(t)
	const thread = "goal-preparation-checkpoint"
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: thread}); err != nil {
		t.Fatal(err)
	}
	appendEntry := func(entry Entry) {
		t.Helper()
		entry.ThreadID = thread
		if _, err := repo.Append(ctx, entry, AppendOptions{ID: entry.ID}); err != nil {
			t.Fatal(err)
		}
	}
	appendEntry(Entry{ID: "goal-start", TurnID: "goal-turn", RunID: "goal-run", Type: EntryTurnMarker, TurnStatus: TurnStarted})
	appendEntry(Entry{ID: "goal-fact", TurnID: "goal-turn", RunID: "goal-run", Type: EntryGoalContext, Message: session.Message{Role: session.User, Kind: session.MessageKindGoalContext, Content: "finish the current goal"}})
	appendEntry(Entry{ID: "goal-cut", TurnID: "goal-turn", RunID: "goal-run", Type: EntryAssistantMessage, Message: session.Message{Role: session.Assistant, Content: "progress"}})
	appendEntry(Entry{ID: "goal-tail", Type: EntryUserMessage, Message: session.Message{Role: session.User, Content: "continue"}})
	appendEntry(Entry{ID: "goal-checkpoint", TurnID: "goal-turn", RunID: "goal-run", Type: EntryCompaction, Summary: "goal progress", CompactedThroughEntryID: "goal-cut", FirstKeptEntryID: "goal-tail", GoalContextBaseline: "finish the current goal"})
	complete, err := repo.Path(ctx, thread, "")
	if err != nil {
		t.Fatal(err)
	}
	want, err := BuildContextChecked(complete, ContextOptions{})
	if err != nil {
		t.Fatal(err)
	}
	selected, err := repo.ReadExecutionPath(ctx, thread)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(want, selected.Messages) || len(selected.Preparation) != 1 || selected.Preparation[0].ID != "goal-fact" {
		t.Fatalf("messages_equal=%t preparation=%+v", reflect.DeepEqual(want, selected.Messages), selected.Preparation)
	}
}

func TestMemberCompactionClearsContinuation(t *testing.T) {
	repo, _ := newTestMemberRepo(t)
	req := compactionCommitFixture(t, repo)
	result, err := repo.CommitContextCompaction(t.Context(), req)
	if err != nil || len(result.Facts) != 4 || len(result.Messages) == 0 {
		t.Fatalf("compaction: %d facts, %d messages, %v", len(result.Facts), len(result.Messages), err)
	}
	if _, err := repo.ProviderState(t.Context(), "thread"); !errors.Is(err, ErrProviderStateNotFound) {
		t.Fatalf("retired provider continuation: %v", err)
	}
}

func TestMemberRequestReplay(t *testing.T) {
	for _, operation := range []string{"promote", "goal"} {
		t.Run(operation, func(t *testing.T) {
			repo, path := newTestMemberRepo(t)
			ctx := t.Context()
			if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "thread"}); err != nil {
				t.Fatal(err)
			}
			req := goalSubmissionInput()
			if operation == "promote" {
				if _, err := repo.AppendRuntimeFacts(ctx, "thread", []Entry{{ID: "add", Type: EntryQueueAdded, Payload: []byte(`{"id":"queued"}`)}}); err != nil {
					t.Fatal(err)
				}
				req.Turn.PromotedQueueID, req.Turn.PromotionRequestKey, req.Turn.PromotionRequestFingerprint = "queued", "promote", "promote-fp"
			}
			for _, replay := range []bool{false, true} {
				if replay {
					if err := repo.backend.Close(); err != nil {
						t.Fatal(err)
					}
					repo, _ = openDiskMemberRepo(t, path, false)
				}
				if operation == "promote" {
					result, err := repo.AcceptTurn(ctx, req.Turn)
					if err != nil || result.Replayed != replay {
						t.Fatal("promote", replay, err)
					}
					entry, found, err := repo.LatestQueueFact(ctx, "thread", "queued")
					if err != nil || !found || entry.Type != EntryQueuePromoted {
						t.Fatal("queue receipt", found, err)
					}
				} else {
					result, err := repo.SubmitGoal(ctx, req)
					if err != nil || result.Accepted == nil || result.Accepted.Replayed != replay {
						t.Fatal("goal", replay, err)
					}
				}
			}
		})
	}
}

func openMemberWithParentPolicy(t *testing.T, path string, fresh, parentEvents bool) (*BackendRepo, *threadsqlite.Backend) {
	t.Helper()
	ctx := t.Context()
	open := threadsqlite.OpenMemberCatalog
	if fresh {
		open = threadsqlite.CreateMemberCatalog
	}
	catalog, err := open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	files, err := threadsqlite.NewMemberFiles(path+".d", catalog.Store, 4, 1, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	backend := &threadsqlite.Backend{ThreadViews: threadsqlite.ThreadViews{Catalog: catalog, Files: files}}
	t.Cleanup(func() {
		if err := backend.Close(); err != nil {
			t.Error(err)
		}
	})
	var repo *BackendRepo
	err = backend.Update(ctx, func(tx spi.WriteTx) (err error) {
		if fresh {
			repo, err = NewFreshCurrentBackendRepoInTransaction(ctx, backend, tx, time.Now, parentEvents)
		} else {
			var current bool
			repo, current, err = NewCurrentBackendRepoInTransaction(ctx, backend, tx, time.Now, parentEvents)
			if err == nil && !current {
				t.Fatal("catalog not current on reopen")
			}
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return repo, backend
}

func TestMemberRepoSelectedHistory(t *testing.T) {
	ctx := t.Context()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "store.sqlite")
	repo, backend := openDiskMemberRepo(t, path, true)
	message := func(text string) Entry {
		return Entry{ThreadID: "source", Type: EntryUserMessage, Message: session.Message{Role: session.User, Content: text}}
	}
	firstText := strings.Repeat("selected message\n", 5000)
	meta, first, err := repo.CreateThreadWithInitialEntry(ctx, ThreadMeta{ID: "source"}, message(firstText))
	if err != nil || first.ID == "" || meta.LeafID != first.ID {
		t.Fatalf("create: %s, %v", first.ID, err)
	}
	second, err := repo.Append(ctx, message("not selected"), AppendOptions{})
	if err != nil || second.ParentID != first.ID {
		t.Fatalf("append: %s, %v", second.ParentID, err)
	}
	if _, err := repo.Append(ctx, message("invalid parent"), AppendOptions{ParentID: "absent"}); !errors.Is(err, ErrInvalidParent) {
		t.Fatalf("invalid parent: %v", err)
	}
	if err := backend.Close(); err != nil {
		t.Fatal(err)
	}
	repo, _ = openDiskMemberRepo(t, path, false)
	got, err := repo.Entry(ctx, "source", first.ID)
	if err != nil || got.Message.Content != firstText || got.RawHash != first.RawHash {
		t.Fatalf("entry: %d bytes, %v", len(got.Message.Content), err)
	}
	all, err := repo.Entries(ctx, "source")
	if err != nil || len(all) != 2 || all[1].ID != second.ID {
		t.Fatalf("journal: %d, %v", len(all), err)
	}
	branch, err := repo.Fork(ctx, ForkOptions{SourceThreadID: "source", EntryID: first.ID, NewThreadID: "fork"})
	if err != nil {
		t.Fatalf("fork: %v", err)
	}
	entries, err := repo.Path(ctx, branch.ID, "")
	if err != nil || len(entries) != 1 || entries[0].Message.Content != firstText || entries[0].ID == first.ID || entries[0].ThreadID != branch.ID {
		t.Fatalf("selected path: %d, %v", len(entries), err)
	}
	scope := threadquery.Scope{Authority: "reader", ThreadIDs: []identity.ThreadID{"fork"}}
	search := func(needle string, want int) {
		t.Helper()
		page, err := repo.Query(ctx, scope, threadquery.QueryInput{Object: threadquery.Messages, Filter: threadquery.Filter{Text: threadquery.TextMatch{Contains: needle}}, IncludeContent: true})
		if err != nil || int(page.Total) != want || len(page.Records) != want {
			t.Fatalf("search %q: total %d, %v", needle, page.Total, err)
		}
		if want == 1 {
			if page.Records[0].Content == nil || len(*page.Records[0].Content) == 0 {
				t.Fatal("missing content locator")
			}
			content := (*page.Records[0].Content)[0].Read
			read, err := repo.ReadQueryContent(ctx, scope, content)
			if err != nil || read.Text == "" || !strings.HasPrefix(firstText, read.Text) {
				t.Fatalf("read found source: %v", err)
			}
			scope.ThreadIDs = nil
			if _, err := repo.ReadQueryContent(ctx, scope, content); err == nil {
				t.Fatal("revoked reader read the fork")
			}
			scope.ThreadIDs = []identity.ThreadID{"fork"}
		}
	}
	search("selected message", 1)
	search("not selected", 0)
	if err := repo.PrepareQueryThread(ctx, "fork"); err != nil {
		t.Fatal("verify prepared fork", err)
	}
	ready, err := repo.ThreadPrepared(ctx, "fork")
	if err != nil || !ready {
		t.Fatal("fork readiness", err)
	}
}

func TestMemberReusedCallIDRetainsEachOccurrence(t *testing.T) {
	ctx := t.Context()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "store.sqlite")
	repo, backend := openDiskMemberRepo(t, path, true)
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "thread"}); err != nil {
		t.Fatal(err)
	}
	ordinary, err := NewBackendRepo(ctx, newMigrationTestBackend(), time.Now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ordinary.CreateThread(ctx, ThreadMeta{ID: "thread"}); err != nil {
		t.Fatal(err)
	}
	if err := ordinary.PrepareThread(ctx, "thread"); err != nil {
		t.Fatal(err)
	}
	var sources, ids []string
	for index, run := range []string{"first", "first", "next"} {
		id := fmt.Sprintf("call-%d", index)
		entry := Entry{ThreadID: "thread", ID: id, Type: EntryToolCall, TurnID: "turn", RunID: run, Message: session.Message{Role: session.Assistant, ToolName: "inspect", ToolCallID: "reused", ToolArgs: "{}"}}
		started := time.Unix(1800000000+int64(index)*60, 0).UTC()
		for _, backend := range []*BackendRepo{repo, ordinary} {
			if _, err := backend.Append(ctx, entry, AppendOptions{Now: started}); err != nil {
				t.Fatal(index, "call", err)
			}
		}
		sources = append(sources, id)
		if index == 0 {
			ids = append(ids, "tool:turn:reused")
		} else {
			ids = append(ids, "tool-occurrence:"+id)
		}
		entry.ID = fmt.Sprintf("result-%d", index)
		entry.Type = EntryToolResult
		entry.Message = session.Message{Role: session.Tool, ToolName: "inspect", ToolCallID: "reused", Content: fmt.Sprintf("result body %d", index), ToolResult: &session.ToolResultView{Status: "success"}}
		for _, backend := range []*BackendRepo{repo, ordinary} {
			if _, err := backend.Append(ctx, entry, AppendOptions{Now: started.Add(-time.Second)}); err != nil {
				t.Fatal(index, "result", err)
			}
		}
	}
	check := func(repo *BackendRepo) {
		t.Helper()
		for position, id := range ids {
			page, err := repo.ItemMembershipWindow(ctx, ItemMembershipWindowOptions{ThreadID: "thread", ItemIDs: []string{id}, Limit: 1})
			if err != nil || len(page.Members) != 1 || page.Members[0].SourceID != sources[position] || page.Members[0].ActivitySource.ID != fmt.Sprintf("result-%d", position) || page.Ordinals[0] != uint64(position+1) {
				t.Fatal(position, page, err)
			}
			scope := threadquery.Scope{Authority: "reader", ThreadIDs: []identity.ThreadID{"thread"}}
			found, err := repo.Query(ctx, scope, threadquery.QueryInput{Object: threadquery.ToolCalls, Filter: threadquery.Filter{Text: threadquery.TextMatch{Contains: fmt.Sprintf("result body %d", position)}}})
			if err != nil || found.Total != 1 || len(found.Records) != 1 || found.Records[0].Elapsed != -time.Second {
				t.Fatal("search crossed a call boundary", position, found.Total, err)
			}
		}
	}
	check(repo)
	check(ordinary)
	if err := backend.Close(); err != nil {
		t.Fatal(err)
	}
	repo, backend = openDiskMemberRepo(t, path, false)
	check(repo)
	ref, err := backend.Catalog.Resolve(ctx, "thread")
	if err != nil {
		t.Fatal(err)
	}
	if err := backend.Files.Update(ctx, ref, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `DELETE FROM read_items WHERE view_kind='node' AND node_kind='item' AND position=1`)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.ItemMembershipWindow(ctx, ItemMembershipWindowOptions{ThreadID: "thread", ItemIDs: []string{ids[1]}, Limit: 1}); !errors.Is(err, ErrEntryNotFound) {
		t.Fatal("damage did not affect selected window row", err)
	}
	if err := repo.PrepareQueryThread(ctx, "thread"); err != nil {
		t.Fatal(err)
	}
	check(repo)
}

func TestMemberReopenedRangeNavigation(t *testing.T) {
	ctx := t.Context()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "store.sqlite")
	repo, backend := openDiskMemberRepo(t, path, true)
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "thread"}); err != nil {
		t.Fatal(err)
	}
	appendEntry := func(entry Entry) {
		t.Helper()
		entry.ThreadID = "thread"
		if _, err := repo.Append(ctx, entry, AppendOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	appendEntry(Entry{ID: "request", Type: EntryUserMessage, TurnID: "turn", RunID: "first", Message: session.Message{Role: session.User, Content: "inspect"}})
	for index, status := range []string{"success", "error", "running", "success", "success", "success"} {
		call := fmt.Sprint(index)
		run := "first"
		if index == 5 {
			run = "second"
		}
		base := Entry{ID: "call-" + call, Type: EntryToolCall, TurnID: "turn", RunID: run, Message: session.Message{Role: session.Assistant, ToolName: "inspect", ToolCallID: call, ToolArgs: "{}"}}
		appendEntry(base)
		if status != "running" {
			base.Type, base.ID = EntryToolResult, "result-"+call
			base.Message = session.Message{Role: session.Tool, ToolName: "inspect", ToolCallID: call, ToolResult: &session.ToolResultView{Status: status}}
			appendEntry(base)
		}
	}
	if err := backend.Close(); err != nil {
		t.Fatal(err)
	}
	repo, _ = openDiskMemberRepo(t, path, false)
	query := ItemMembershipRangeOptions{ThreadID: "thread", LeafID: "result-5", AnchorID: "tool:turn:4", Kinds: []string{"tool"}, SettledActivities: true}
	span, err := repo.ItemMembershipRange(ctx, query)
	if err != nil || span.First.ID != "tool:turn:3" || span.Last.ID != "tool:turn:4" || span.Counts.Tool != 2 || span.Activity.Success != 2 {
		t.Fatal("crossed unsettled or run boundary", span, err)
	}
	options := ItemMembershipWindowOptions{ThreadID: "thread", LeafID: query.LeafID, AnchorID: query.AnchorID, Direction: PathWindowBefore, Limit: 1, SkipRange: &query, RetainItemIDs: []string{"request"}}
	window, err := repo.ItemMembershipWindow(ctx, options)
	if err != nil || window.SkippedRange == nil || len(window.Members) != 4 || window.Members[0].ID != "request" || window.Members[1].ID != "tool:turn:2" {
		t.Fatal("did not keep anchor or running exception", window, err)
	}
	query.AnchorID = "tool:turn:2"
	for _, direction := range []PathWindowDirection{PathWindowBefore, PathWindowAfter} {
		spans, err := repo.ItemRangePage(ctx, ItemRangePageOptions{ItemMembershipRangeOptions: query, Direction: direction, Limit: 1})
		if err != nil || len(spans) != 1 || !spans[0].Matched || spans[0].Counts.Tool != 2 {
			t.Fatal(direction, spans, err)
		}
		if direction == PathWindowBefore && (spans[0].FirstOrdinal != 2 || spans[0].Activity.Error != 1) || direction == PathWindowAfter && (spans[0].FirstOrdinal != 5 || spans[0].Activity.Success != 2) {
			t.Fatal("incorrect range page", direction, spans)
		}
	}
	query.LeafID = "stale"
	if _, err := repo.ItemRangePage(ctx, ItemRangePageOptions{ItemMembershipRangeOptions: query, Direction: PathWindowBefore, Limit: 1}); !errors.Is(err, spi.ErrConflict) {
		t.Fatal("accepted stale leaf", err)
	}
}

func TestMemberBodyReadsOnlyIntersectingBlocks(t *testing.T) {
	ctx := t.Context()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	repo, backend := openDiskMemberRepo(t, filepath.Join(root, "catalog.sqlite"), true)
	text := strings.Repeat("x", member.BlockBytes-1) + "世" + strings.Repeat("z", member.BlockBytes*2)
	_, entry, err := repo.CreateThreadWithInitialEntry(ctx, ThreadMeta{ID: "thread"}, Entry{ThreadID: "thread", Type: EntryUserMessage, Message: session.Message{Role: session.User, Content: text}})
	if err != nil {
		t.Fatal(err)
	}
	file, err := backend.Catalog.Resolve(ctx, "thread")
	if err != nil {
		t.Fatal(err)
	}
	if err := backend.Files.Update(ctx, file, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `UPDATE content_blocks SET sha256=zeroblob(32) WHERE part=0 AND block_no=2`)
		if err == nil {
			count, e := res.RowsAffected()
			if e != nil || count != 1 {
				t.Fatalf("fixture blocks: %d, %v", count, e)
			}
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	meta, err := repo.CanonicalBodyMetadata(ctx, "thread", entry.ID, "content")
	if err != nil || meta.Bytes != len(text) || meta.SHA256 != StableHash(text) {
		t.Fatal("body metadata", err)
	}
	for _, test := range []struct {
		offset, limit int
		want          string
	}{{member.BlockBytes - 4, 4, "xxx"}, {member.BlockBytes - 1, 4, "世z"}, {len(text), 4, ""}} {
		got, err := repo.ReadCanonicalBody(ctx, "thread", entry.ID, "content", test.offset, test.limit)
		if err != nil || got.Text != test.want || got.SHA256 != meta.SHA256 {
			t.Fatalf("offset %d: %q, %v", test.offset, got.Text, err)
		}
	}
	if _, err := repo.ReadCanonicalBody(ctx, "thread", entry.ID, "content", member.BlockBytes, 8); !errors.Is(err, spi.ErrInvalidArgument) {
		t.Fatal("mid-rune", err)
	}
	if _, err := repo.ReadCanonicalBody(ctx, "thread", entry.ID, "content", 2*member.BlockBytes, 8); !errors.Is(err, member.ErrContentIntegrity) {
		t.Fatal("damaged block", err)
	}
}

func TestColdReadingTailSkipsSettledToolAndFinalAnswer(t *testing.T) {
	ctx := t.Context()
	repo, path := newTestMemberRepo(t)
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "thread"}); err != nil {
		t.Fatal(err)
	}
	for _, entry := range []Entry{
		{ID: "start", Type: EntryTurnMarker, TurnStatus: TurnStarted},
		{ID: "call", Type: EntryToolCall, Message: session.Message{Role: session.Assistant, ToolCallID: "tool", ToolName: "read", ToolArgs: `{}`}},
		{ID: "result", Type: EntryToolResult, Message: session.Message{Role: session.Tool, ToolCallID: "tool", ToolName: "read", Content: "done"}},
		{ID: "answer", Type: EntryAssistantMessage, Message: session.Message{Role: session.Assistant, Content: "answer", ContentSourceID: "response"}},
		{ID: "end", Type: EntryTurnMarker, TurnStatus: TurnCompleted},
	} {
		entry.ThreadID, entry.TurnID, entry.RunID = "thread", "turn", "run"
		if _, err := repo.Append(ctx, entry, AppendOptions{ID: entry.ID}); err != nil {
			t.Fatal(err)
		}
	}
	if err := repo.backend.Close(); err != nil {
		t.Fatal(err)
	}
	repo, backend := openDiskMemberRepo(t, path, false)
	file, err := backend.Catalog.Resolve(ctx, "thread")
	if err != nil {
		t.Fatal(err)
	}
	if err := backend.Files.Update(ctx, file, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `UPDATE history_events SET payload=x'00' WHERE event_id IN ('call','result')`)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	page, err := repo.ReadWindowProjection(ctx, ItemMembershipWindowOptions{ThreadID: "thread", ReadingTail: true, Summary: true, Limit: 40}, func(PathMetadata, bool) []string { return nil })
	if err != nil || page.Summary == nil || page.Summary.Text != "answer" || len(page.Entries) != 0 || page.Lifecycle == nil || page.Lifecycle.Status != "completed" || page.Lifecycle.TurnID != "turn" || page.Lifecycle.RunID != "run" {
		t.Fatalf("tail sources=%d, summary=%v, error=%v", len(page.Entries), page.Summary, err)
	}
}

func TestMemberManagedFactsAppendSkipsUnrelatedHistory(t *testing.T) {
	ctx := t.Context()
	repo, _ := newTestMemberRepo(t)
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "model"}); err != nil {
		t.Fatal(err)
	}
	appendInput := func(id string, facts *session.ModelContextSnapshot) {
		t.Helper()
		_, err := repo.Append(ctx, Entry{ThreadID: "model", Type: EntryUserMessage, Message: session.Message{Role: session.User, Content: id, ModelContextSnapshot: facts}}, AppendOptions{ID: id})
		if err != nil {
			t.Fatal(err)
		}
	}
	appendInput("unrelated", nil)
	appendInput("initial", modelSourceSnapshot("initial"))
	backend := repo.backend.(*threadsqlite.Backend)
	ref, err := backend.Catalog.Resolve(ctx, "model")
	if err != nil {
		t.Fatal(err)
	}
	if err := backend.Files.Update(ctx, ref, func(tx *sql.Tx) error {
		_, err := tx.Exec(`UPDATE history_events SET payload=x'00' WHERE event_id='unrelated'`)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	appendInput("updated", modelSourceSnapshot("updated"))
	appendInput("cleared", modelSourceSnapshot(""))
	got, err := repo.ReadModelContextSources(ctx, "model", "")
	if err != nil || len(got.Messages) != 2 || got.Messages[0].EntryID != "updated" || got.Messages[1].EntryID != "cleared" || len(got.Messages[1].ModelContextSnapshot.Sections) != 0 {
		t.Fatalf("updated model sources: %+v, %v", got, err)
	}
}

func TestMemberRootPageBudgetsEscapedTextBeforeReadingBodies(t *testing.T) {
	repo, path := newTestMemberRepo(t)
	ctx := t.Context()
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "thread"}); err != nil {
		t.Fatal(err)
	}
	text := strings.Repeat("<&>", 1200)
	for index := range 40 {
		id := fmt.Sprintf("reply-%02d", index)
		if _, err := repo.Append(ctx, Entry{ThreadID: "thread", TurnID: "turn", RunID: "run", Type: EntryAssistantMessage, Message: session.Message{Role: session.Assistant, ContentSourceID: id, Content: text}}, AppendOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	if err := repo.backend.Close(); err != nil {
		t.Fatal(err)
	}
	repo, backend := openDiskMemberRepo(t, path, false)
	ref, err := backend.Catalog.Resolve(ctx, "thread")
	if err != nil {
		t.Fatal(err)
	}
	if err := backend.Files.Update(ctx, ref, func(tx *sql.Tx) error {
		result, err := tx.Exec(`UPDATE read_text_ranges SET checksum=zeroblob(32) WHERE item_id='reply-05' AND field='content'`)
		if err == nil {
			if count, err := result.RowsAffected(); err != nil || count != 1 {
				t.Fatalf("invalid fault injection: %d, %v", count, err)
			}
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	for _, before := range []bool{false, true} {
		page, err := repo.ReadNodePage(ctx, ReadingPageOptions{ThreadID: "thread", Parent: member.NodeKey{Kind: "process", ID: "turn"}, Limit: 40, Before: before}, func(PathMetadata, bool) []string { return []string{"content"} })
		if err != nil || !page.HasMore || len(page.Nodes) < 1 || len(page.Nodes) > 3 {
			t.Fatalf("before=%t nodes=%d more=%t err=%v", before, len(page.Nodes), page.HasMore, err)
		}
		for _, node := range page.Nodes {
			if node.Text == nil || node.Text.Text != text {
				t.Fatalf("lost selected text for %s", node.ID)
			}
		}
	}
}

func TestColdReadingTailPublishesFailureAndCancellation(t *testing.T) {
	ctx := t.Context()
	repo, path := newTestMemberRepo(t)
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "thread"}); err != nil {
		t.Fatal(err)
	}
	for _, entry := range []Entry{
		{ID: "start", Type: EntryTurnMarker, TurnStatus: TurnStarted, RequestKey: "compact", RequestFingerprint: "fingerprint", Metadata: map[string]string{TurnKindMetadataKey: TurnKindContextCompaction}},
		{ID: "stop", Type: EntryCancelRequested, Metadata: map[string]string{"cancellation_source": "user_stop", "cancellation_mode": "graceful"}},
		{ID: "failure", Type: EntryRunFailure, Error: strings.Repeat("old message", 2048)},
		{ID: "reset", Type: EntryRunFailure, Error: " "},
		{ID: "failed", Type: EntryTurnMarker, TurnStatus: TurnFailed, Metadata: map[string]string{"failure_reason": "final failure", TurnFailureCodeMetadataKey: "provider", "provider_timeout": `{"stage":"output_idle","started_at":"2026-01-01T00:00:00Z","timed_out_at":"2026-01-01T00:00:02Z"}`}},
	} {
		entry.ThreadID, entry.TurnID, entry.RunID = "thread", "turn", "run"
		if _, err := repo.Append(ctx, entry, AppendOptions{ID: entry.ID}); err != nil {
			t.Fatal(err)
		}
	}
	if err := repo.backend.Close(); err != nil {
		t.Fatal(err)
	}
	repo, _ = openDiskMemberRepo(t, path, false)
	window, err := repo.ReadWindowProjection(ctx, ItemMembershipWindowOptions{ThreadID: "thread", ReadingTail: true, Limit: 1}, func(PathMetadata, bool) []string { return nil })
	current := window.Lifecycle
	if err != nil || current == nil || current.RunID != "run" || current.Kind != TurnKindContextCompaction || current.Status != "failed" || current.FailureMessage != "final failure" || current.FailureCode != "provider" || current.Timeout == nil || current.Timeout.Stage != "output_idle" || current.Cancellation == nil || current.Cancellation.ID != "stop" || len(window.Entries) != 0 {
		t.Fatalf("cold failure controls: %+v, sources=%d, err=%v", current, len(window.Entries), err)
	}
}

func TestColdReadingTailDoesNotRepairPublication(t *testing.T) {
	ctx := t.Context()
	repo, path := newTestMemberRepo(t)
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "thread"}); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Append(ctx, Entry{ThreadID: "thread", Type: EntryUserMessage, Message: session.Message{Role: session.User, Content: "visible"}}, AppendOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := repo.backend.Close(); err != nil {
		t.Fatal(err)
	}
	repo, backend := openDiskMemberRepo(t, path, false)
	file, err := backend.Catalog.Resolve(ctx, "thread")
	if err != nil {
		t.Fatal(err)
	}
	if err := backend.Files.Update(ctx, file, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `UPDATE floret_thread_header SET read_rev=0`)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	_, err = repo.ReadWindowProjection(ctx, ItemMembershipWindowOptions{ThreadID: "thread", ReadingTail: true, Limit: 40}, func(PathMetadata, bool) []string { return nil })
	if !errors.Is(err, threadquery.ErrThreadQueryIndexNotReady) {
		t.Errorf("unpublished tail: %v", err)
	}
	if err := backend.Files.View(ctx, file, func(tx *sql.Tx) error {
		var revision int64
		if err := tx.QueryRowContext(ctx, `SELECT read_rev FROM floret_thread_header`).Scan(&revision); err != nil {
			return err
		}
		if revision != 0 {
			t.Errorf("reader published revision %d", revision)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestMemberReadingPageSelectsOnlyRequestedInteraction(t *testing.T) {
	ctx := t.Context()
	repo, path := newTestMemberRepo(t)
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "thread"}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"other", "visible"} {
		value, err := json.Marshal(map[string]string{"id": id, "kind": "input", "turn_id": "turn", "run_id": "run"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err = repo.Append(ctx, Entry{ThreadID: "thread", TurnID: "turn", RunID: "run", Type: EntryInteractionAsked, Payload: value}, AppendOptions{ID: "interaction-requested:" + id}); err != nil {
			t.Fatal(err)
		}
	}
	if err := repo.backend.Close(); err != nil {
		t.Fatal(err)
	}
	repo, backend := openDiskMemberRepo(t, path, false)
	file, err := backend.Catalog.Resolve(ctx, "thread")
	if err != nil {
		t.Fatal(err)
	}
	if err := backend.Files.Update(ctx, file, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `UPDATE history_events SET payload=x'00' WHERE event_id='interaction-requested:other'`)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	page, err := repo.ReadNodePage(ctx, ReadingPageOptions{ThreadID: "thread", Parent: member.NodeKey{Kind: "process", ID: "turn"}, Before: true, Limit: 1}, func(PathMetadata, bool) []string { return nil })
	if err != nil || len(page.Nodes) != 1 || page.Nodes[0].ID != "interaction:visible" || len(page.Entries) != 1 {
		t.Fatalf("selected interaction: %v, %v", page.Nodes, err)
	}
}

func TestMemberGoalSourcesIgnoreSupersededChanges(t *testing.T) {
	ctx := t.Context()
	repo, path := newTestMemberRepo(t)
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "thread"}); err != nil {
		t.Fatal(err)
	}
	set := func(id string, version int64) {
		t.Helper()
		raw, err := json.Marshal(GoalChange{State: session.GoalState{Version: version, Text: id, Status: "active", Actor: "user"}, Operation: "set"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := repo.Append(ctx, Entry{ThreadID: "thread", Type: EntryGoal, Payload: raw}, AppendOptions{ID: id}); err != nil {
			t.Fatal(err)
		}
	}
	set("old", 1)
	set("base", 2)
	set("other", 3)
	if err := repo.MoveLeaf(ctx, "thread", "base"); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Append(ctx, Entry{ThreadID: "thread", Type: EntryUserMessage, Message: session.Message{Role: session.User, Content: "branch"}}, AppendOptions{ID: "branch"}); err != nil {
		t.Fatal(err)
	}
	if err := repo.backend.Close(); err != nil {
		t.Fatal(err)
	}
	repo, backend := openDiskMemberRepo(t, path, false)
	file, err := backend.Catalog.Resolve(ctx, "thread")
	if err != nil {
		t.Fatal(err)
	}
	if err := backend.Files.Update(ctx, file, func(tx *sql.Tx) error {
		result, err := tx.ExecContext(ctx, `UPDATE history_events SET payload=x'00' WHERE event_id='old'`)
		if err == nil {
			if count, err := result.RowsAffected(); count != 1 || err != nil {
				t.Fatalf("changed %d old goals: %v", count, err)
			}
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	page, err := repo.ReadWindowProjection(ctx, ItemMembershipWindowOptions{ThreadID: "thread", ReadingTail: true, Limit: 40}, func(PathMetadata, bool) []string { return nil })
	if err != nil || page.Facts.Goal == nil || page.Facts.Goal.Text != "base" || page.Facts.Goal.Version != 2 {
		t.Fatalf("cold branch goal = %+v, %v", page.Facts.Goal, err)
	}
	opening, err := repo.ReadNodePage(ctx, ReadingPageOptions{ThreadID: "thread", Before: true, Open: true, Limit: 1}, func(PathMetadata, bool) []string { return nil })
	if err != nil {
		t.Fatal(err)
	}
	goal, err := repo.ReadPublishedGoal(ctx, "thread", opening.Generation, *opening.Header.Goal)
	if err != nil || goal.Text != "base" || goal.Version != 2 {
		t.Fatalf("selected goal = %+v, %v", goal, err)
	}
	for _, wrong := range []ReadingGoal{{Version: 2, Status: "active", EntryID: "other"}, {Version: 3, Status: "active", EntryID: "base"}, {Version: 2, Status: "completed", EntryID: "base"}} {
		if _, err := repo.ReadPublishedGoal(ctx, "thread", opening.Generation, wrong); !errors.Is(err, spi.ErrConflict) {
			t.Fatalf("accepted superseded goal %+v: %v", wrong, err)
		}
	}
	if err := backend.Files.Update(ctx, file, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `UPDATE history_events SET payload=x'00' WHERE event_id='base'`)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	opening, err = repo.ReadNodePage(ctx, ReadingPageOptions{ThreadID: "thread", Before: true, Open: true, Limit: 1}, func(PathMetadata, bool) []string { return nil })
	if err != nil || opening.Header == nil || opening.Header.Goal == nil || *opening.Header.Goal != (ReadingGoal{Version: 2, Status: "active", EntryID: "base"}) {
		t.Fatalf("opening read historical goal content: %+v, %v", opening.Header, err)
	}
}

func TestMemberQueueReadsOnlyCurrentSources(t *testing.T) {
	ctx := t.Context()
	repo, path := newTestMemberRepo(t)
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "thread"}); err != nil {
		t.Fatal(err)
	}
	appendFacts := func(entries ...Entry) {
		t.Helper()
		if _, err := repo.AppendRuntimeFacts(ctx, "thread", entries); err != nil {
			t.Fatal(err)
		}
	}
	appendFacts(Entry{ID: "past", Type: EntryQueueAdded, Payload: json.RawMessage(`{"id":"old"}`)}, Entry{ID: "promoted", Type: EntryQueuePromoted, Payload: json.RawMessage(`"old"`)})
	appendFacts(Entry{ID: "first", Type: EntryQueueAdded, Payload: json.RawMessage(`{"id":"a"}`)}, Entry{ID: "second", Type: EntryQueueAdded, Payload: json.RawMessage(`{"id":"b"}`)}, Entry{ID: "order", Type: EntryQueueReordered, Payload: json.RawMessage(`["b","a"]`)})
	appendFacts(Entry{ID: "again", Type: EntryQueueAdded, Payload: json.RawMessage(`{"id":"a"}`)}, Entry{ID: "restored", Type: EntryQueueDeleted, Payload: json.RawMessage(`"a"`), Metadata: map[string]string{"restored_from_backup": "true"}})
	if err := repo.MoveLeaf(ctx, "thread", "past"); err != nil {
		t.Fatal(err)
	}
	if err := repo.backend.Close(); err != nil {
		t.Fatal(err)
	}
	repo, backend := openDiskMemberRepo(t, path, false)
	opening, err := repo.ReadNodePage(ctx, ReadingPageOptions{ThreadID: "thread", Limit: 1, Before: true, Open: true}, func(PathMetadata, bool) []string { return nil })
	if err != nil || opening.Header == nil || opening.Header.Published.QueuedCount != 1 || opening.Header.Published.RestoredCount != 1 {
		t.Fatalf("cold queue counts after leaf change: %+v, %v", opening.Header, err)
	}
	file, err := backend.Catalog.Resolve(ctx, "thread")
	if err != nil {
		t.Fatal(err)
	}
	if err := backend.Files.Update(ctx, file, func(tx *sql.Tx) error {
		result, err := tx.ExecContext(ctx, `UPDATE history_events SET payload=x'00' WHERE event_id='past'`)
		if err == nil {
			if count, err := result.RowsAffected(); count != 1 || err != nil {
				t.Fatalf("changed %d obsolete sources: %v", count, err)
			}
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	queue, err := repo.CurrentQueueSources(ctx, "thread")
	if err != nil || len(queue.Pending) != 1 || queue.Pending[0].ID != "second" || len(queue.Restored) != 1 || queue.Restored[0].Added.ID != "again" || queue.Restored[0].Removed.ID != "restored" {
		t.Fatalf("queue %+v, %v", queue, err)
	}
}

func TestMemberSummarySkipsBlankSuffixAfterRestart(t *testing.T) {
	ctx := t.Context()
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "catalog.sqlite")
	repo, backend := openDiskMemberRepo(t, path, true)
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "thread"}); err != nil {
		t.Fatal(err)
	}
	for _, input := range []struct{ id, text string }{{"summary", "  first  "}, {"blank", strings.Repeat("\u3000", 5000)}, {"new", "second"}} {
		entry := Entry{ThreadID: "thread", Type: EntryUserMessage, Message: session.Message{Role: session.User, Content: input.text}}
		if _, err := repo.Append(ctx, entry, AppendOptions{ID: input.id}); err != nil {
			t.Fatal(err)
		}
	}
	if err := repo.MoveLeaf(ctx, "thread", "blank"); err != nil {
		t.Fatal(err)
	}
	file, err := backend.Catalog.Resolve(ctx, "thread")
	if err != nil {
		t.Fatal(err)
	}
	if err := backend.Files.Update(ctx, file, func(tx *sql.Tx) error {
		result, err := tx.ExecContext(ctx, `UPDATE history_events SET payload=x'00' WHERE event_id='blank'`)
		if err != nil {
			return err
		}
		if count, err := result.RowsAffected(); count != 1 || err != nil {
			t.Fatalf("changed %d blank messages: %v", count, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := backend.Close(); err != nil {
		t.Fatal(err)
	}
	repo, _ = openDiskMemberRepo(t, path, false)
	page, err := repo.ReadWindowProjection(ctx, ItemMembershipWindowOptions{ThreadID: "thread", SummaryOnly: true, Summary: true, Limit: 1}, func(PathMetadata, bool) []string { return nil })
	if err != nil || page.Summary == nil || page.Summary.Text != "first" {
		t.Fatalf("cold summary = %+v, %v", page.Summary, err)
	}
}

func TestMemberReadingTailSkipsUnrelatedReceiptSources(t *testing.T) {
	ctx := t.Context()
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	repo, backend := openDiskMemberRepo(t, filepath.Join(dir, "catalog.sqlite"), true)
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "thread"}); err != nil {
		t.Fatal(err)
	}
	for _, turn := range []string{"previous", "current"} {
		for _, status := range []TurnMarkerStatus{TurnStarted, TurnCompleted} {
			entry := Entry{ID: turn + string(status), TurnID: turn, RunID: turn, Type: EntryTurnMarker, TurnStatus: status}
			if _, err := repo.AppendRuntimeFacts(ctx, "thread", []Entry{entry}); err != nil {
				t.Fatal(err)
			}
		}
	}
	file, err := backend.Catalog.Resolve(ctx, "thread")
	if err != nil {
		t.Fatal(err)
	}
	if err := backend.Files.Update(ctx, file, func(tx *sql.Tx) error {
		result, err := tx.ExecContext(ctx, `UPDATE history_events SET payload=x'00' WHERE event_id=? AND recovery_group='parent'`, "previous"+string(TurnStarted))
		if err != nil {
			return err
		}
		if count, err := result.RowsAffected(); err != nil || count != 1 {
			t.Fatalf("changed %d previous receipt sources: %v", count, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	page, err := repo.ReadWindowProjection(ctx, ItemMembershipWindowOptions{ThreadID: "thread", ReadingTail: true, Limit: 40}, func(PathMetadata, bool) []string { return nil })
	if err != nil || page.ParentEvents == nil || page.ParentEvents.Events == nil || len(page.ParentEvents.Events) != 0 || page.ParentEvents.LeafID != "current"+string(TurnCompleted) {
		t.Fatalf("cold receipt window: %+v, %v", page.ParentEvents, err)
	}
}

func TestMemberWindowPendingControlsDoNotReplayClosedRequests(t *testing.T) {
	ctx := t.Context()
	path, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	repo, backend := openDiskMemberRepo(t, filepath.Join(path, "catalog.sqlite"), true)
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "thread"}); err != nil {
		t.Fatal(err)
	}
	for _, turn := range []string{"previous", "current"} {
		appendEntry := func(id string, value Entry) {
			t.Helper()
			value.ID, value.ThreadID, value.TurnID, value.RunID = id, "thread", turn, turn
			if _, err := repo.Append(ctx, value, AppendOptions{ID: id}); err != nil {
				t.Fatal(err)
			}
		}
		appendEntry(turn+"-start", Entry{Type: EntryTurnMarker, TurnStatus: TurnStarted})
		raw, _ := json.Marshal(map[string]string{"id": turn, "kind": "approval", "turn_id": turn, "run_id": turn})
		appendEntry("interaction-requested:"+turn, Entry{Type: EntryInteractionAsked, Payload: raw})
		if turn == "previous" {
			appendEntry("interaction-resolved:"+turn, Entry{Type: EntryInteractionDone, Payload: json.RawMessage(`{"accepted":true,"approved":true}`)})
			appendEntry(turn+"-end", Entry{Type: EntryTurnMarker, TurnStatus: TurnCompleted})
		}
	}
	file, err := backend.Catalog.Resolve(ctx, "thread")
	if err != nil {
		t.Fatal(err)
	}
	if err := backend.Files.Update(ctx, file, func(tx *sql.Tx) error {
		result, err := tx.ExecContext(ctx, `UPDATE history_events SET payload=x'00' WHERE event_id='interaction-requested:previous'`)
		if err != nil {
			return err
		}
		if count, err := result.RowsAffected(); count != 1 || err != nil {
			t.Fatal("damaged source count", count, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	page, err := repo.ReadWindowProjection(ctx, ItemMembershipWindowOptions{ThreadID: "thread", SummaryOnly: true, Limit: 1}, func(PathMetadata, bool) []string { return nil })
	if err != nil {
		t.Fatal("pending control read touched a resolved request:", err)
	}
	for _, source := range page.Entries {
		if source.Entry.ID == "interaction-requested:current" {
			return
		}
	}
	t.Fatal("current pending request missing")
}

func TestMemberDeepActivityReadsOnlySelectedSource(t *testing.T) {
	ctx := t.Context()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "catalog.sqlite")
	repo, backend := openDiskMemberRepo(t, path, true)
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "thread"}); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.AcceptTurn(ctx, AcceptTurnRequest{ThreadID: "thread", TurnID: "turn", RunID: "run", LogicalRequestID: "send", RequestFingerprint: "send", InputRequestFingerprint: "input", Input: session.Message{Role: session.User, Content: "inspect"}}); err != nil {
		t.Fatal(err)
	}
	const fragment = "世界🌸\n\"\\"
	text := strings.Repeat(fragment, 4000)
	rows := []tools.StructuredActivityRow{}
	for _, value := range []string{strings.Repeat("a", 60000), strings.Repeat("b", 60000), strings.Repeat("c", 60000), text, "selected"} {
		rows = append(rows, tools.StructuredActivityRow{Content: value, Format: tools.StructuredActivityRowFormatCode})
	}
	activity := &tools.ActivityPresentation{Label: "Inspect", Renderer: tools.ActivityRendererStructured, Payload: tools.StructuredActivityPayload{Inputs: rows}}
	activity.Chips = []tools.ActivityChip{{Kind: "assistance", Label: "Verification", Value: "verification"}}
	activity.TargetRefs = []tools.ActivityTargetRef{{Kind: "surface", Label: "Window", ResourceRef: "window-id"}}
	if err := activity.Validate(); err != nil {
		t.Fatal("invalid fixture", err)
	}
	entry := Entry{ThreadID: "thread", ID: "source", TurnID: "turn", RunID: "run", Type: EntryToolCall, Message: session.Message{Role: session.Assistant, ToolName: "inspect", ToolCallID: "call", ToolArgs: "{}", Activity: activity}}
	if _, err := repo.Append(ctx, entry, AppendOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := backend.Close(); err != nil {
		t.Fatal(err)
	}
	repo, backend = openDiskMemberRepo(t, path, false)
	file, err := backend.Catalog.Resolve(ctx, "thread")
	if err != nil {
		t.Fatal(err)
	}
	if err := backend.Files.Update(ctx, file, func(tx *sql.Tx) error {
		result, err := tx.ExecContext(ctx, `UPDATE content_blocks SET sha256=zeroblob(32) WHERE part=0 AND block_no=1 AND object_seq IN (SELECT seq FROM history_events WHERE scope_key='body:entry:tool_call:activity_json')`)
		if err == nil {
			count, err := result.RowsAffected()
			if err != nil || count != 1 {
				t.Fatal("test did not damage one source block", count, err)
			}
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	input := ItemActivityInput{ThreadID: "thread", ItemID: "tool:turn:call", Path: "/payload/inputs/3/content", Limit: 1}
	key := member.NodeKey{Kind: "item", ID: input.ItemID}
	generation, parents, err := repo.LocateReadingNode(ctx, input.ThreadID, key)
	if err != nil {
		t.Fatal(err)
	}
	var parent member.NodeKey
	if len(parents) != 0 {
		parent = parents[len(parents)-1]
	}
	titles, err := repo.ReadNodePage(ctx, ReadingPageOptions{ThreadID: input.ThreadID, Generation: generation, Parent: parent, Anchor: &key, Inclusive: true, Limit: 1}, func(PathMetadata, bool) []string { return nil })
	if err != nil || len(titles.Nodes) != 1 || titles.Nodes[0].NodeKey != key {
		t.Fatal("read tool title", err)
	}
	input.Reading = &member.NodeVersion{Parent: parent, Generation: generation, Revision: titles.Nodes[0].Revision}
	opening, err := repo.ReadNodePage(ctx, ReadingPageOptions{ThreadID: "thread", Before: true, Open: true, Limit: 1}, func(PathMetadata, bool) []string { return nil })
	if err != nil {
		t.Fatal("opening after hidden block damage", err)
	}
	query := ToolLinkQuery{Thread: "thread", Turn: "turn", Call: "call", Tools: []string{"inspect"}, TargetKind: "surface", Resource: "window-id", Generation: generation, Revision: opening.Header.Published.Revision}
	matches, latest, err := repo.PublishedToolLinks(ctx, query)
	if err != nil || len(matches) != 1 || latest < 1 || matches[0].Position != latest || matches[0].Item != input.ItemID {
		t.Fatal("tool lookup after hidden block damage", matches, latest, err)
	}
	var facets ToolLinkFacets
	if err := json.Unmarshal(matches[0].Facets, &facets); err != nil || len(facets.Chips) != 1 || facets.Chips[0].Value != "verification" || len(facets.Targets) != 1 || facets.Targets[0].Resource != "window-id" {
		t.Fatal("projected tool references", facets, err)
	}
	query.Run = "another-run"
	if matches, position, err := repo.PublishedToolLinks(ctx, query); err != nil || len(matches) != 0 || position != latest {
		t.Fatal("call lookup crossed a run or target lookup lost turn scope", matches, position, err)
	}
	query.Revision++
	if _, _, err := repo.PublishedToolLinks(ctx, query); !errors.Is(err, spi.ErrConflict) {
		t.Fatal("stale tool references", err)
	}
	window, err := repo.ReadWindowProjection(ctx, ItemMembershipWindowOptions{ThreadID: "thread", Limit: 1, ItemsOnly: true, ActivityFields: true}, func(PathMetadata, bool) []string { return nil })
	if err != nil || len(window.ActivitySummaries) != 1 {
		t.Fatalf("card summary read an unrelated body block: %v", err)
	}
	p, err := repo.ItemActivityStructure(ctx, input)
	if err != nil {
		t.Fatal("structure reads unrelated data", err)
	}
	field := p.Page.Field
	if field.Bytes != len(text) || field.SHA256 != StableHash(text) || field.EntryID != "source" {
		t.Fatalf("invalid source %+v", field)
	}
	offset := len(text) - len(fragment)*2
	fieldInput := ActivityFieldInput{Reading: input.Reading, ThreadID: "thread", EntryID: field.EntryID, Path: field.SourcePath, Offset: offset + 1, Limit: 32, AlignStart: true, SourceSHA256: field.SourceSHA256}
	chunk, err := repo.ReadItemActivityField(ctx, input.ItemID, fieldInput)
	if err != nil || chunk.Offset != offset || chunk.Text != text[offset:] {
		t.Fatalf("aligned suffix: offset=%d text=%q err=%v", chunk.Offset, chunk.Text, err)
	}
	valueInput := ItemActivityValueInput{Reading: input.Reading, ThreadID: "thread", ItemID: input.ItemID, Path: "/payload/inputs/4/content", MaximumBytes: 100, MaximumNodes: 4}
	value, err := repo.ReadItemActivityValue(ctx, valueInput)
	if err != nil || string(value.Value) != `"selected"` {
		t.Fatalf("sibling: %s, %v", value.Value, err)
	}
	input.Reading.Revision++
	if _, err := repo.ItemActivityStructure(ctx, input); !errors.Is(err, ErrEntryNotFound) {
		t.Fatal("stale structure", err)
	}
	if _, err := repo.ReadItemActivityValue(ctx, valueInput); !errors.Is(err, ErrEntryNotFound) {
		t.Fatal("stale value", err)
	}
	if _, err := repo.ReadItemActivityField(ctx, input.ItemID, fieldInput); !errors.Is(err, ErrEntryNotFound) {
		t.Fatal("stale field", err)
	}
	if _, err := repo.Entry(ctx, "thread", "source"); !errors.Is(err, member.ErrContentIntegrity) {
		t.Fatal("corrupt original passed full read", err)
	}
}

func TestMemberRepoContinuationIsolation(t *testing.T) {
	ctx := t.Context()
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "catalog.sqlite")
	repo, backend := openDiskMemberRepo(t, path, true)
	meta, _, err := repo.CreateThreadWithInitialEntry(ctx, ThreadMeta{ID: "source"}, Entry{ThreadID: "source", Type: EntryUserMessage, Message: session.Message{Role: session.User, Content: "input"}})
	if err != nil {
		t.Fatal(err)
	}
	state := ProviderStateRecord{ThreadID: "source", LeafEntryID: meta.LeafID, CompatibilityKey: "test", State: provider.State{Kind: "test", ID: "old", Attributes: map[string]string{"opaque": strings.Repeat("x", 90000)}}, CreatedByRunID: "run", CreatedByTurnID: "turn", UpdatedAt: time.Now().UTC()}
	for _, id := range []string{"old", "new"} {
		state.State.ID = id
		if err := repo.PutProviderState(ctx, state); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := repo.Fork(ctx, ForkOptions{SourceThreadID: "source", EntryID: meta.LeafID, NewThreadID: "fork"}); err != nil {
		t.Fatal(err)
	}
	if err := backend.Close(); err != nil {
		t.Fatal(err)
	}
	repo, backend = openDiskMemberRepo(t, path, false)
	saved, err := repo.ProviderState(ctx, "source")
	if err != nil || saved.State.ID != "new" || saved.State.Attributes["opaque"] != state.State.Attributes["opaque"] {
		t.Fatal("source continuation", err)
	}
	if _, err := repo.ProviderState(ctx, "fork"); !errors.Is(err, ErrProviderStateNotFound) {
		t.Fatal("fork continuation", err)
	}
	if err := repo.DeleteProviderState(ctx, "source"); err != nil {
		t.Fatal(err)
	}
	if err := backend.Close(); err != nil {
		t.Fatal(err)
	}
	repo, _ = openDiskMemberRepo(t, path, false)
	if _, err := repo.ProviderState(ctx, "source"); !errors.Is(err, ErrProviderStateNotFound) {
		t.Fatal("retired continuation", err)
	}
}

func TestMemberRepoFreshEffectFork(t *testing.T) {
	ctx := t.Context()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	repo, _ := openDiskMemberRepo(t, filepath.Join(root, "catalog.sqlite"), true)
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "thread"}); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.AcceptTurn(ctx, AcceptTurnRequest{ThreadID: "thread", TurnID: "turn", RunID: "run", LogicalRequestID: "send", RequestFingerprint: "send", InputRequestFingerprint: "input", Input: session.Message{Role: session.User, Content: "run"}}); err != nil {
		t.Fatal("accept", err)
	}
	inv := EffectInvocationIdentity{ThreadID: "thread", TurnID: "turn", RunID: "run", ToolCallID: "call", ToolName: "shell", ArgumentHash: StableHash("{}")}
	if _, err := repo.Append(ctx, Entry{ID: "call", Type: EntryToolCall, ThreadID: "thread", TurnID: "turn", RunID: "run", Message: session.Message{Role: session.Assistant, ToolCallID: "call", ToolName: "shell", ToolArgs: "{}"}}, AppendOptions{}); err != nil {
		t.Fatal("tool call", err)
	}
	prepared, err := repo.PrepareEffectAttempt(ctx, PrepareEffectAttemptRequest{Invocation: inv, RequestFingerprint: "effect"})
	if err != nil {
		t.Fatal("prepare", err)
	}
	dispatch := BeginEffectDispatchRequest{EffectAttemptID: prepared.Attempt.EffectAttemptID, RequestFingerprint: "effect", AuthorizationProofHash: "proof"}
	if _, err := repo.BeginEffectDispatch(ctx, dispatch); err != nil {
		t.Fatal("dispatch", err)
	}
	if _, err := repo.BeginEffectDispatch(ctx, dispatch); !errors.Is(err, ErrEffectOutcomeUnknown) {
		t.Fatal("repeated dispatch", err)
	}
	work := HostWork{ID: "work", ExecutorID: "owner", Invocation: inv, State: "bound", OutputStream: HostWorkOutputSourceID("thread", "work")}
	if _, err := repo.BindHostWork(ctx, work); err != nil {
		t.Fatal("bind", err)
	}
	if pending, err := repo.PendingHostWorks(ctx, "thread"); err != nil || len(pending) != 1 || pending[0].ID != work.ID {
		t.Fatal("pending binding", pending, err)
	}
	if _, err := repo.AppendHostWorkOutput(ctx, HostWorkOutputAppend{ThreadID: "thread", WorkID: "work", ExecutorID: "owner", Text: "prefix"}); err != nil {
		t.Fatal("output", err)
	}
	if _, err := repo.Fork(ctx, ForkOptions{SourceThreadID: "thread", NewThreadID: "fork"}); err != nil {
		t.Fatal("fork", err)
	}
	if pending, err := repo.PendingHostWorks(ctx, "fork"); err != nil || len(pending) != 0 {
		t.Fatal("inherited binding", pending, err)
	}
	checkStop := func(thread string, expected int) {
		t.Helper()
		sources, err := repo.HostWorkStopSources(ctx, thread)
		if err != nil || len(sources) != expected || expected == 1 && sources[0] != (HostWorkExecution{"turn", "run"}) {
			t.Fatalf("stop %s: %+v (%v)", thread, sources, err)
		}
	}
	checkStop("fork", 0)
	checkStop("thread", 1)
	if _, err := repo.SettleHostWork(ctx, HostWorkSettlement{ThreadID: "thread", ID: work.ID, ExecutorID: work.ExecutorID, State: "completed", Notice: "done", Notify: true}); err != nil {
		t.Fatal("settlement", err)
	}
	if pending, err := repo.PendingHostWorks(ctx, "thread"); err != nil || len(pending) != 0 {
		t.Fatal("settled binding", pending, err)
	}
	checkStop("thread", 1)
	if entry, err := repo.AdmitHostWork(ctx, "thread", "turn", "run"); err != nil || entry.ID == "" {
		t.Fatal("settlement admission", entry.ID, err)
	}
	checkStop("thread", 0)
	if entry, err := repo.AdmitHostWork(ctx, "thread", "turn", "run"); err != nil || entry.ID != "" {
		t.Fatal("repeated admission", entry.ID, err)
	}
	if _, err := repo.EffectAttempt(ctx, "fork", dispatch.EffectAttemptID); !errors.Is(err, ErrEffectAttemptNotFound) {
		t.Fatal("inherited effect", err)
	}
	if _, err := repo.AppendHostWorkOutput(ctx, HostWorkOutputAppend{ThreadID: "fork", WorkID: "work", ExecutorID: "owner", Text: "later", Offset: 6}); !errors.Is(err, ErrInvalidThreadAuthority) {
		t.Fatal("inherited work", err)
	}
	page, err := repo.ReadHostWorkOutputPage(ctx, HostWorkOutputRequest{ThreadID: "fork", WorkID: "work", MaxBytes: 16})
	if err != nil || page.Text != "prefix" || !page.Source.Sealed || page.Source.Reason != "interrupted" {
		t.Fatalf("frozen output=%q %v", page.Text, err)
	}
	req := canonicalEffectRequest(prepared.Attempt)
	req.FullOutput = &artifact.FullOutput{Text: strings.Repeat("result\n", 16000)}
	committed, err := repo.FinishEffectDispatch(ctx, req)
	if err != nil || committed.Artifact == nil {
		t.Fatal("commit new artifact", err)
	}
	replayed, err := repo.FinishEffectDispatch(ctx, req)
	if err != nil || !replayed.Replayed || replayed.Artifact == nil || replayed.Artifact.ID != committed.Artifact.ID {
		t.Fatal("replay artifact receipt", err)
	}
}

func TestMemberParentReceipts(t *testing.T) {
	ctx := t.Context()
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "store.sqlite")
	repo, backend := openDiskMemberRepo(t, path, true)
	for _, meta := range []ThreadMeta{{ID: "parent"}, {ID: "child", ParentThreadID: "parent", ParentTurnID: "turn-parent", TaskName: "child", TaskDescription: "work", AgentPath: "/child", HostProfileRef: "test"}} {
		if _, err := repo.CreateThread(ctx, meta); err != nil {
			t.Fatal("create", meta.ID, err)
		}
		if _, err := repo.AcceptTurn(ctx, AcceptTurnRequest{ThreadID: meta.ID, TurnID: "turn-" + meta.ID, RunID: "run-" + meta.ID, LogicalRequestID: "send", RequestFingerprint: "send", InputRequestFingerprint: "send", Input: session.Message{Role: session.User, Content: "work"}}); err != nil {
			t.Fatal("accept", meta.ID, err)
		}
	}
	for _, id := range []string{"first", "second"} {
		raw, _ := json.Marshal(map[string]string{"id": id, "kind": "approval", "turn_id": "turn-child", "run_id": "run-child"})
		if _, err := repo.AppendRuntimeFacts(ctx, "child", []Entry{{ID: "interaction-requested:" + id, ThreadID: "child", TurnID: "turn-child", RunID: "run-child", Type: EntryInteractionAsked, Payload: raw}}); err != nil {
			t.Fatal("request", err)
		}
	}
	page, err := repo.ParentEvents(ctx, ParentEventQuery{ThreadID: "parent", Limit: 1})
	if err != nil || len(page.Events) != 1 || page.Events[0].Resolved || page.Events[0].InteractionID != "first" || page.Events[0].ParentTurnID != "turn-parent" || page.NextAfterEventID == "" {
		t.Fatalf("first page %+v %v", page, err)
	}
	next, err := repo.ParentEvents(ctx, ParentEventQuery{ThreadID: "parent", LeafID: page.LeafID, AfterEventID: page.NextAfterEventID, Limit: 1})
	if err != nil || len(next.Events) != 1 || next.Events[0].InteractionID != "second" {
		t.Fatalf("next page %+v %v", next, err)
	}
	checkReading := func() {
		t.Helper()
		first, err := repo.ParentEvents(ctx, ParentEventQuery{ThreadID: "parent", Limit: 1})
		if err != nil {
			t.Fatal(err)
		}
		if err := repo.canonicalThreadView(ctx, "parent", func(tx spi.ReadTx, meta ThreadMeta) error {
			head, err := memberReceiptHead(tx, meta.LeafID, 1)
			if err != nil || !reflect.DeepEqual(head, first) {
				t.Fatalf("receipt head = %+v, %v; want %+v", head, err, first)
			}
			return nil
		}, nil); err != nil {
			t.Fatal(err)
		}
		canonical, err := repo.ParentEvents(ctx, ParentEventQuery{ThreadID: "parent", Limit: 40})
		if err != nil {
			t.Fatal(err)
		}
		input := ReadingPageOptions{ThreadID: "parent", Parent: member.NodeKey{Kind: "process", ID: "turn-parent"}, Limit: 1}
		matched := 0
		for {
			reading, err := repo.ReadNodePage(ctx, input, func(PathMetadata, bool) []string { return nil })
			if err != nil || len(reading.Nodes) != 1 {
				t.Fatalf("receipt page: %+v %v", reading, err)
			}
			node := reading.Nodes[0]
			if node.Kind == "receipt" {
				if matched >= len(canonical.Events) || node.Receipt == nil || *node.Receipt != canonical.Events[matched] || node.Turn != "turn-parent" || node.Run != "" {
					t.Fatalf("receipt %d: %+v; expected %+v", matched, node.Receipt, canonical.Events)
				}
				matched++
			}
			if !reading.HasMore {
				break
			}
			input.Anchor, input.Generation = &node.NodeKey, reading.Generation
		}
		if matched != len(canonical.Events) {
			t.Fatalf("%d receipts, want %d", matched, len(canonical.Events))
		}
	}
	checkReading()
	if _, err := repo.AppendRuntimeFacts(ctx, "child", []Entry{{ID: "interaction-resolved:first", ThreadID: "child", TurnID: "turn-child", RunID: "run-child", Type: EntryInteractionDone, Payload: json.RawMessage(`{"accepted":true,"approved":true}`)}}); err != nil {
		t.Fatal(err)
	}
	checkReading()
	if _, err := repo.AdmitParentEvents(ctx, "parent", "turn-parent", "run-parent"); err != nil {
		t.Fatal("admission", err)
	}
	if err := backend.Close(); err != nil {
		t.Fatal(err)
	}
	repo, _ = openDiskMemberRepo(t, path, false)
	checkReading()
	for _, thread := range []string{"parent", "child"} {
		if err := repo.prepareMemberQuery(ctx, thread, true); err != nil {
			t.Fatal(err)
		}
	}
	checkReading()
	page, err = repo.ParentEvents(ctx, ParentEventQuery{ThreadID: "parent", PendingOnly: true})
	if err != nil || len(page.Events) != 0 {
		t.Fatalf("admitted page %+v %v", page, err)
	}
	if err := repo.backend.Close(); err != nil {
		t.Fatal(err)
	}
	repo, backend = openMemberWithParentPolicy(t, path, false, false)
	hidden := member.NodeKey{Kind: "receipt", ID: next.Events[0].ID}
	parent := member.NodeKey{Kind: "process", ID: "turn-parent"}
	without, err := repo.ReadNodePage(ctx, ReadingPageOptions{ThreadID: "parent", Parent: parent, Limit: 1}, func(PathMetadata, bool) []string { return nil })
	if err != nil || without.HasMore || len(without.Nodes) != 0 {
		t.Fatalf("disabled receipt visibility: %+v %v", without, err)
	}
	if _, _, err := repo.LocateReadingNode(ctx, "parent", hidden); !errors.Is(err, spi.ErrNotFound) {
		t.Fatal("disabled receipt location", err)
	}
	if _, err := repo.ReadNodePage(ctx, ReadingPageOptions{ThreadID: "parent", Parent: parent, Limit: 1, Generation: without.Generation, Anchor: &hidden}, func(PathMetadata, bool) []string { return nil }); !errors.Is(err, spi.ErrConflict) {
		t.Fatal("disabled receipt cursor", err)
	}
	raw := json.RawMessage(`{"id":"offline","kind":"approval","turn_id":"turn-child","run_id":"run-child"}`)
	if _, err := repo.AppendRuntimeFacts(ctx, "child", []Entry{{ID: "interaction-requested:offline", ThreadID: "child", TurnID: "turn-child", RunID: "run-child", Type: EntryInteractionAsked, Payload: raw}}); err != nil {
		t.Fatal("disabled writer", err)
	}
	if err := backend.Close(); err != nil {
		t.Fatal(err)
	}
	repo, _ = openDiskMemberRepo(t, path, false)
	revision := func(id string) int64 {
		t.Helper()
		var rev int64
		err := repo.viewThreadRecords(ctx, id, func(tx spi.ReadTx) error { var err error; rev, err = member.From(tx).Revision(); return err })
		if err != nil {
			t.Fatal(err)
		}
		return rev
	}
	if err := repo.BootstrapParentEvents(ctx); err != nil {
		t.Fatal("recover", err)
	}
	checkReading()
	page, err = repo.ParentEvents(ctx, ParentEventQuery{ThreadID: "parent", PendingOnly: true})
	if err != nil || len(page.Events) != 1 || page.Events[0].Resolved || page.Events[0].InteractionID != "offline" {
		t.Fatalf("recovered %+v %v", page, err)
	}
	p, c := revision("parent"), revision("child")
	if err := repo.BootstrapParentEvents(ctx); err != nil || p != revision("parent") || c != revision("child") {
		t.Fatal("repeated recovery changed state", err)
	}
}
