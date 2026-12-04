package sessiontree

import (
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/threadsqlite/member"
	"github.com/floegence/floret/v7/observation"
	"github.com/floegence/floret/v7/storage/spi"
)

func TestMemberColdQueryContinuationMatchesPublishedState(t *testing.T) {
	repo, _ := newTestMemberRepo(t)
	ctx := t.Context()
	const thread = "cold-query-inputs"
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: thread}); err != nil {
		t.Fatal(err)
	}
	hosted, err := NewHostedToolEntry(observation.Event{Type: observation.EventTypeHostedToolCall, ThreadID: thread, TurnID: "turn", RunID: "run", ToolID: "hosted", ToolName: "search", ObservedAt: time.Now().UTC()})
	if err != nil {
		t.Fatal(err)
	}
	hosted.ID = "hosted-start"
	entries := []Entry{{ID: "start", Type: EntryTurnMarker, TurnStatus: TurnStarted, TurnID: "turn", RunID: "run"}, hosted}
	for index := range 260 {
		entries = append(entries, Entry{ID: fmt.Sprintf("observation-%d", index), Type: EntryCustom})
		entries = append(entries, Entry{ID: fmt.Sprintf("message-%d", index), Type: EntryAssistantMessage, TurnID: "turn", RunID: "run", Message: session.Message{Role: session.Assistant, Content: "text"}})
	}
	if _, err := repo.AppendRuntimeFacts(ctx, thread, entries); err != nil {
		t.Fatal(err)
	}
	published := repo.queryThreads[thread]
	repo.queryThreads = nil
	loaded, err := repo.loadQueryContinuation(ctx, thread)
	if err != nil || published == nil || !reflect.DeepEqual(loaded.state, published) {
		t.Fatalf("cold reconstruction differs from committed state: %v", err)
	}
	err = repo.viewThreadRecords(ctx, thread, func(tx spi.ReadTx) error {
		count := 0
		for next := int64(0); next < int64(len(entries)); {
			var err error
			next, err = member.From(tx).VisitQueryInputs(next, int64(len(entries)-1), func(event member.EntryEvent) error {
				if event.Kind == string(EntryCustom) && event.ID != hosted.ID {
					return fmt.Errorf("decoded unrelated source %s", event.ID)
				}
				count++
				return nil
			})
			if err != nil {
				return err
			}
		}
		if count != 262 {
			return fmt.Errorf("decoded %d query sources, want 262", count)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestMemberClosedTurnsRetainBoundedWriteContinuation(t *testing.T) {
	repo, _ := newTestMemberRepo(t)
	ctx := t.Context()
	const thread = "many-turns"
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: thread}); err != nil {
		t.Fatal(err)
	}
	var entries []Entry
	for index := range 905 {
		turn := fmt.Sprintf("turn-%06d", index)
		for _, status := range []TurnMarkerStatus{TurnStarted, TurnCompleted} {
			entries = append(entries, Entry{ID: turn + string(status), TurnID: turn, RunID: turn, Type: EntryTurnMarker, TurnStatus: status})
		}
	}
	if _, err := repo.AppendRuntimeFacts(ctx, thread, entries); err != nil {
		t.Fatal(err)
	}
	previous := repo.queryThreads[thread]
	if previous == nil || previous.lifecycle.Status != "completed" || previous.leaf != entries[len(entries)-1].ID {
		t.Fatal("committing 905 completed turns lost the write continuation")
	}
	loaded, err := repo.loadQueryContinuation(ctx, thread)
	if err != nil || loaded.state != previous {
		t.Fatalf("next mutation rebuilt the committed projection: %v", err)
	}
}

func TestMemberIndexedLifecycleFollowsSelectedBranch(t *testing.T) {
	repo, _ := newTestMemberRepo(t)
	ctx := t.Context()
	const thread = "branches"
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: thread}); err != nil {
		t.Fatal(err)
	}
	var path []Entry
	serial := 0
	appendMarker := func(turn string, status TurnMarkerStatus, want string) {
		t.Helper()
		serial++
		entry := Entry{ID: fmt.Sprint(serial), Type: EntryTurnMarker, TurnID: turn, RunID: turn, TurnStatus: status}
		if _, err := repo.AppendRuntimeFacts(ctx, thread, []Entry{entry}); err != nil {
			t.Fatal(err)
		}
		path = append(path, entry)
		expected := DeriveCanonicalLifecycle(path, true).summary()
		actual := repo.queryThreads[thread].lifecycle
		if actual.Status != want || actual.Status != expected.Status || actual.LatestTurnID != expected.LatestTurnID || actual.Recoverable != expected.Recoverable || len(actual.started)+len(actual.terminal)+len(actual.baseStarted)+len(actual.baseTerminal) != 0 {
			t.Fatalf("entry %s: got %+v, want %s (%+v)", entry.ID, actual, want, expected)
		}
		window, err := repo.ReadWindowProjection(ctx, ItemMembershipWindowOptions{ThreadID: thread, ReadingTail: true, Limit: 1}, func(PathMetadata, bool) []string { return nil })
		if err != nil || window.Lifecycle == nil || window.Lifecycle.Status != want || window.Lifecycle.TurnID != expected.LatestTurnID || window.Lifecycle.RunID != turn || len(window.Entries) != 0 {
			t.Fatalf("published lifecycle after %s: %+v, sources=%d, err=%v", entry.ID, window.Lifecycle, len(window.Entries), err)
		}
	}
	appendMarker("a", TurnStarted, "running")
	appendMarker("a", TurnWaiting, "waiting")
	previous := repo.queryThreads[thread]
	if _, err := repo.AppendRuntimeFacts(ctx, thread, []Entry{{ID: "duplicate", Type: EntryTurnMarker, TurnID: "a", RunID: "a", TurnStatus: TurnStarted}}); !errors.Is(err, ErrRequestConflict) || repo.queryThreads[thread] != previous {
		t.Fatalf("duplicate start changed committed state: %v", err)
	}
	appendMarker("b", TurnFailed, "failed")
	appendMarker("a", TurnSavePoint, "failed")
	if err := repo.MoveLeaf(ctx, thread, path[0].ID); err != nil {
		t.Fatal(err)
	}
	path = path[:1]
	appendMarker("branch-only", TurnFailed, "failed")
	repo.queryThreads = nil
	appendMarker("a", TurnSavePoint, "running")
	appendMarker("a", TurnCompleted, "completed")
}
