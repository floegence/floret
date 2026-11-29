package sessiontree

import (
	"errors"
	"fmt"
	"testing"
)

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
