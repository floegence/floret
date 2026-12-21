package sessiontree

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/threadsqlite/member"
)

func TestReadingPageWorkIndependentOfOutputFragments(t *testing.T) {
	ctx := t.Context()
	repo, _ := newTestMemberRepo(t)
	for _, count := range []int{1, 64} {
		thread := fmt.Sprintf("fragments-%d", count)
		if _, err := repo.CreateThread(ctx, ThreadMeta{ID: thread}); err != nil {
			t.Fatal(err)
		}
		for ordinal := range count {
			entry := Entry{ID: fmt.Sprint(ordinal), ThreadID: thread, TurnID: "turn", RunID: "run", Type: EntryAssistantMessage, Message: session.Message{Role: session.Assistant, Content: strings.Repeat("🌸", 2048/count), ContentSourceID: "answer"}}
			if _, err := repo.Append(ctx, entry, AppendOptions{ID: entry.ID}); err != nil {
				t.Fatal(err)
			}
		}
		page, err := repo.ReadNodePage(ctx, ReadingPageOptions{ThreadID: thread, Parent: member.NodeKey{Kind: "process", ID: "turn"}, Before: true, Limit: 1}, func(PathMetadata, bool) []string { return nil })
		if err != nil || len(page.Nodes) != 1 || page.Nodes[0].ID != "answer" || len(page.Entries) != 0 || page.Nodes[0].Text == nil || page.Nodes[0].Text.Bytes != 8192 {
			t.Fatalf("%d fragments, %d timeline sources decoded for one visible answer: %v", count, len(page.Entries), err)
		}
	}
}

func TestIndexedTextPinRetiresBetweenPageAndRange(t *testing.T) {
	ctx := t.Context()
	repo, _ := newTestMemberRepo(t)
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "thread"}); err != nil {
		t.Fatal(err)
	}
	parent := member.NodeKey{Kind: "process", ID: "turn"}
	appendText := func(id string) {
		t.Helper()
		entry := Entry{ID: id, ThreadID: "thread", TurnID: "turn", RunID: "run", Type: EntryAssistantMessage,
			Message: session.Message{Role: session.Assistant, Content: "response", ContentSourceID: "answer"}}
		if _, err := repo.Append(ctx, entry, AppendOptions{ID: id}); err != nil {
			t.Fatal(err)
		}
	}
	pin := func() member.NodeVersion {
		t.Helper()
		page, err := repo.ReadNodePage(ctx, ReadingPageOptions{ThreadID: "thread", Parent: parent, Limit: 1}, func(PathMetadata, bool) []string { return nil })
		if err != nil || len(page.Nodes) != 1 || page.Nodes[0].ID != "answer" {
			t.Fatal("missing process item", err)
		}
		return member.NodeVersion{Parent: parent, Generation: page.Generation, Revision: page.Nodes[0].Revision}
	}
	appendText("first")
	previous := pin()
	appendText("second")
	current := pin()
	if current.Generation != previous.Generation || current.Revision == previous.Revision {
		t.Fatal("expected a new revision of the same answer")
	}
	for _, before := range []bool{false, true} {
		if text, err := repo.ReadIndexedTextRange(ctx, "thread", "answer", previous, 0, 8, before); text != "" || !errors.Is(err, ErrEntryNotFound) {
			t.Fatalf("retired text pin returned %q with %v", text, err)
		}
	}
	if text, err := repo.ReadIndexedTextRange(ctx, "thread", "answer", current, 0, 8, false); err != nil || text != "response" {
		t.Fatal("fresh locator", text, err)
	}
}

func TestPinnedTextSeeksPastUnrelatedCorruptBlock(t *testing.T) {
	ctx := t.Context()
	repo, path := newTestMemberRepo(t)
	if _, err := repo.CreateThread(ctx, ThreadMeta{ID: "thread"}); err != nil {
		t.Fatal(err)
	}
	for ordinal := range 40 {
		entry := Entry{ID: fmt.Sprint(ordinal), ThreadID: "thread", TurnID: "turn", RunID: "run", Type: EntryAssistantMessage, Message: session.Message{Role: session.Assistant, Content: strings.Repeat("🌸", 256), ContentSourceID: "answer"}}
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
		_, err := tx.Exec(`UPDATE read_text_ranges SET checksum=zeroblob(32) WHERE item_id='answer' AND start_byte=0`)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	page, err := repo.ReadNodePage(ctx, ReadingPageOptions{ThreadID: "thread", Limit: 1}, func(PathMetadata, bool) []string { return nil })
	if err != nil || len(page.Nodes) != 1 {
		t.Fatal("root page read an off-screen block", err)
	}
	parent := page.Nodes[0].NodeKey
	page, err = repo.ReadNodePage(ctx, ReadingPageOptions{ThreadID: "thread", Parent: parent, Limit: 1}, func(PathMetadata, bool) []string { return nil })
	if err != nil || len(page.Nodes) != 1 || page.Nodes[0].ID != "answer" {
		t.Fatal("turn page read an off-screen block", err)
	}
	pin := member.NodeVersion{Parent: parent, Generation: page.Generation, Revision: page.Nodes[0].Revision}
	text, err := repo.ReadIndexedTextRange(ctx, "thread", "answer", pin, 40*1024-8, 7, false)
	if err != nil || text != "🌸" {
		t.Fatal("tail read", text, err)
	}
	if tail, err := repo.ReadIndexedTextRange(ctx, "thread", "answer", pin, 40*1024-7, 7, true); err != nil || tail != "🌸" {
		t.Fatal("reverse tail read", tail, err)
	}
	if _, err := repo.ReadIndexedTextRange(ctx, "thread", "answer", pin, 0, 8, false); err == nil || errors.Is(err, ErrEntryNotFound) {
		t.Fatalf("corrupt selected block accepted or treated as a retired locator: %v", err)
	}
}

func TestReadingQuestionAndSummarySkipLargeAttributes(t *testing.T) {
	ctx := t.Context()
	repo, path := newTestMemberRepo(t)
	_, _, err := repo.CreateThreadWithInitialEntry(ctx, ThreadMeta{ID: "thread"}, Entry{ID: "question", ThreadID: "thread", TurnID: "turn", RunID: "run", Type: EntryUserMessage, Message: session.Message{Role: session.User, Content: "short question", Context: []session.MessageContextItem{{Kind: "document", Title: "Reference", Text: strings.Repeat("large context ", 4096)}}}})
	if err != nil {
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
		res, err := tx.Exec(`UPDATE content_blocks SET sha256=zeroblob(32) WHERE object_seq IN (SELECT seq FROM history_events WHERE scope_key='body:entry:user_message:entry_data')`)
		if err != nil {
			return err
		}
		if count, _ := res.RowsAffected(); count < 1 {
			return fmt.Errorf("missing attribute body")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	fields := func(PathMetadata, bool) []string { return nil }
	input := ReadingPageOptions{ThreadID: "thread", Parent: member.NodeKey{Kind: "process", ID: "turn"}, Limit: 1}
	page, err := repo.ReadNodePage(ctx, input, fields)
	if err != nil || len(page.Nodes) != 1 || page.Nodes[0].Text == nil || page.Nodes[0].Text.Text != "short question" {
		t.Fatalf("question: %v", err)
	}
	window, err := repo.ReadWindowProjection(ctx, ItemMembershipWindowOptions{ThreadID: "thread", ReadingTail: true, Summary: true, Limit: 1}, fields)
	if err != nil || window.Summary == nil || window.Summary.Text != "short question" {
		t.Fatalf("summary: %v", err)
	}
	input.Details = true
	if _, err := repo.ReadNodePage(ctx, input, fields); err == nil {
		t.Fatal("damaged requested attributes were accepted")
	}
}
