package member

import (
	"database/sql"
	"fmt"
	"testing"

	"modernc.org/sqlite"
)

func cacheAccesses(t *testing.T, connection *sql.Conn) int {
	t.Helper()
	count := 0
	err := connection.Raw(func(raw any) error {
		for _, op := range []sqlite.DBStatusOp{sqlite.DBStatusCacheHit, sqlite.DBStatusCacheMiss} {
			value, _, err := raw.(sqlite.DBStatus).Status(op, true)
			if err != nil {
				return err
			}
			count += value
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return count
}

func TestBranchedAncestorReadBudget(t *testing.T) {
	file := newTestMember(t, "thread", 1)
	ctx := t.Context()
	const depth = 512
	if err := file.transaction(ctx, func(journal *Journal) error {
		parent := ""
		for level := 1; level <= depth; level++ {
			for branch := range 2 {
				name := fmt.Sprintf("node-%d-%d", level, branch)
				if _, err := journal.AppendEntry(EntryEvent{ID: name, Kind: "user_message", ParentID: parent, Number: int64(2*(level-1) + branch), Depth: int64(level), Payload: []byte(`{}`)}); err != nil {
					return err
				}
			}
			parent = fmt.Sprintf("node-%d-0", level)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	connection, err := file.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	tx, err := connection.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	journal, err := OpenJournal(ctx, tx, "thread", false)
	if err != nil {
		t.Fatal(err)
	}
	for _, target := range []int64{1, 2, 47, 255, 509, 511} {
		cacheAccesses(t, connection)
		entry, err := journal.Ancestor("node-512-1", target)
		pages := cacheAccesses(t, connection)
		t.Logf("depth %d: %d page accesses", target, pages)
		if err != nil || entry.ID != fmt.Sprintf("node-%d-0", target) || pages > 220 {
			t.Errorf("depth %d: id=%q pages=%d err=%v", target, entry.ID, pages, err)
		}
	}
}

func TestOutputSourceLookupSkipsOtherMessages(t *testing.T) {
	file := newTestMember(t, "thread", 2)
	ctx := t.Context()
	err := file.transaction(ctx, func(journal *Journal) error {
		_, err := journal.tx.ExecContext(ctx, `WITH RECURSIVE filler(n) AS (VALUES(0) UNION ALL SELECT n+1 FROM filler WHERE n<9999) INSERT INTO history_events(event_id,entry_no,path_depth,parent_no,commit_rev,kind,schema_ver,at_ns,content_source,reasoning_source,payload) SELECT 'event:'||n,n,n+1,nullif(n-1,-1),1,'assistant_message',1,0,CASE WHEN n IN (3,9999) THEN 'selected' ELSE 'other' END,CASE WHEN n IN (3,50) THEN 'selected' END,zeroblob(256) FROM filler`)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	connection, err := file.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	tx, err := connection.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	journal, err := OpenJournal(ctx, tx, "thread", false)
	if err != nil {
		t.Fatal(err)
	}
	check := func(name string, values []string, expected string, err error) {
		t.Helper()
		work := cacheAccesses(t, connection)
		t.Logf("%s: %d page accesses", name, work)
		if err != nil || fmt.Sprint(values) != expected || work > 120 {
			t.Errorf("%s: %v (%v), %d page accesses", name, values, err, work)
		}
	}
	cacheAccesses(t, connection)
	var values []string
	err = journal.Sources(SourceSelection{Output: "selected"}, 9999, func(event EntryEvent) (bool, error) { values = append(values, event.ID); return false, nil })
	check("projection", values, "[event:3 event:50 event:9999]", err)
	values = nil
	err = journal.VisitOutputSources("selected", 9998, func(id string) (bool, error) { values = append(values, id); return false, nil })
	check("membership", values, "[event:3 event:50]", err)
	values = nil
	entries, more, err := journal.SourcePage("selected", 3, 9999, 1)
	for _, event := range entries {
		values = append(values, event.ID)
	}
	check("body continuation", values, "[event:50]", err)
	if !more {
		t.Fatal("missing continuation")
	}
}

func TestQueryInputPageSkipsSparseGaps(t *testing.T) {
	file := newTestMember(t, "thread", 2)
	ctx := t.Context()
	err := file.transaction(ctx, func(journal *Journal) error {
		_, err := journal.tx.ExecContext(ctx, `WITH RECURSIVE filler(n) AS (VALUES(0) UNION ALL SELECT n+1 FROM filler WHERE n<60000) INSERT INTO history_events(event_id,entry_no,path_depth,parent_no,commit_rev,kind,schema_ver,at_ns,call_source,payload) SELECT 'event:'||n,n,n+1,nullif(n-1,-1),1,CASE n WHEN 45000 THEN 'steering_applied' ELSE 'custom' END,1,0,CASE WHEN n=16000 THEN 'hosted' END,zeroblob(64) FROM filler`)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	connection, err := file.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	tx, err := connection.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	journal, err := OpenJournal(ctx, tx, "thread", false)
	if err != nil {
		t.Fatal(err)
	}
	cacheAccesses(t, connection)
	var numbers []int64
	for next := int64(0); next <= 60000; {
		cursor, err := journal.VisitQueryInputs(next, 60000, func(event EntryEvent) error {
			numbers = append(numbers, event.Number)
			return nil
		})
		if err != nil || cursor <= next || cursor > 60001 {
			t.Fatalf("cursor after %d: %d, %v", next, cursor, err)
		}
		next = cursor
	}
	pages := cacheAccesses(t, connection)
	t.Logf("selected %v using %d page accesses", numbers, pages)
	if fmt.Sprint(numbers) != "[16000 45000]" || pages > 900 {
		t.Fail()
	}
}

func TestQueryInputPagesPreserveDenseCallSources(t *testing.T) {
	file := newTestMember(t, "thread", 2)
	err := file.transaction(t.Context(), func(journal *Journal) error {
		_, err := journal.tx.ExecContext(journal.ctx, `WITH RECURSIVE filler(n) AS (VALUES(0) UNION ALL SELECT n+1 FROM filler WHERE n<8500) INSERT INTO history_events(event_id,entry_no,path_depth,parent_no,commit_rev,kind,schema_ver,at_ns,call_source,payload) SELECT 'event:'||n,n,n+1,nullif(n-1,-1),1,'custom',1,0,CASE WHEN n<128 OR n=8290 THEN 'call' END,zeroblob(16) FROM filler`)
		if err != nil {
			return err
		}
		var received []int64
		for next := int64(127); next <= 8499; {
			cursor, err := journal.VisitQueryInputs(next, 8499, func(event EntryEvent) error {
				received = append(received, event.Number)
				return nil
			})
			if err != nil || cursor <= next || cursor > 8500 {
				return fmt.Errorf("cursor after %d: %d, %v", next, cursor, err)
			}
			next = cursor
		}
		if fmt.Sprint(received) != "[127 8290]" {
			return fmt.Errorf("unexpected sources %v", received)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestReadingPageHiddenWork(t *testing.T) {
	for _, hidden := range []int{1, 1000, 50000} {
		t.Run(fmt.Sprint(hidden), func(t *testing.T) {
			file := newTestMember(t, "thread", 2)
			ctx := t.Context()
			err := file.transaction(ctx, func(journal *Journal) error {
				for index, name := range []string{"question", "call", "answer"} {
					parent := ""
					if index > 0 {
						parent = []string{"question", "call"}[index-1]
					}
					role := []string{"user", "tool", "assistant"}[index]
					if _, err := journal.AppendEntry(EntryEvent{ID: name, Kind: role, ParentID: parent, Turn: "turn", Run: "run", Number: int64(index), Depth: int64(index + 1), Payload: []byte(`{}`)}); err != nil {
						return err
					}
					item := WindowItem{ID: name, First: name, Last: name, Role: role, Summary: []byte(`{}`)}
					if role == "tool" {
						item.Nesting = 2
					}
					if err := journal.PutWindow(item, true); err != nil {
						return err
					}
				}
				if hidden == 1 {
					return nil
				}
				_, err := journal.tx.ExecContext(ctx, `WITH RECURSIVE filler(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM filler WHERE n+1 < ?) INSERT INTO read_items(generation,view_kind,parent_key,item_id,position,first_seq,last_seq,source_rev,role,turn_id,run_id,at_ns,fold_flags,summary) SELECT 1,'node','span:call','extra:'||n,2+n,2,2,1,'tool','turn','run',0,0,zeroblob(256) FROM filler`, hidden)
				if err == nil {
					_, err = journal.tx.ExecContext(ctx, `INSERT INTO read_items(generation,view_kind,parent_key,item_id,position,first_seq,last_seq,source_rev,role,turn_id,run_id,at_ns,fold_flags,summary) SELECT generation,view_kind,'','hidden:'||item_id,position+?,first_seq,last_seq,source_rev,role,turn_id,run_id,at_ns,1,summary FROM read_items WHERE parent_key='span:call' AND item_id LIKE 'extra:%'`, hidden)
				}
				return err
			})
			if err != nil {
				t.Fatal(err)
			}
			connection, err := file.db.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer connection.Close()
			pages := func() int { return cacheAccesses(t, connection) }
			for _, receipts := range []bool{true, false} {
				for _, cache := range []string{"cold", "hot"} {
					if cache == "cold" {
						if _, err := connection.ExecContext(ctx, `PRAGMA shrink_memory`); err != nil {
							t.Fatal(err)
						}
					}
					pages()
					tx, err := connection.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
					if err != nil {
						t.Fatal(err)
					}
					journal, err := OpenJournal(ctx, tx, "thread", false)
					if err != nil {
						t.Fatal(err)
					}
					root, more, err := journal.NodePage(NodeKey{}, nil, false, true, 40, receipts)
					if err != nil || more || len(root) != 1 || root[0].NodeKey != (NodeKey{"process", "turn"}) {
						t.Fatalf("root: %v, %v", root, err)
					}
					sources, err := journal.PageSources(root)
					if err != nil || len(sources) != 0 {
						t.Fatal("page sources", sources, err)
					}
					if _, err := journal.TurnSummaries([]string{"turn"}); err != nil {
						t.Fatal(err)
					}
					if err := tx.Commit(); err != nil {
						t.Fatal(err)
					}
					work := pages()
					t.Logf("%s, receipts=%t: %d page accesses", cache, receipts, work)
					if work > 64 {
						t.Errorf("%s root read touches hidden range: %d pages", cache, work)
					}
					tx, err = connection.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
					if err != nil {
						t.Fatal(err)
					}
					journal, err = OpenJournal(ctx, tx, "thread", false)
					if err != nil {
						t.Fatal(err)
					}
					content, err := journal.CurrentTurnContent("turn", "run")
					if err != nil || content == nil || content.LatestAssistantItemID != "" || content.HasFinalText {
						t.Fatal(content, err)
					}
					if err := tx.Commit(); err != nil {
						t.Fatal(err)
					}
					if work := pages(); work > 32 {
						t.Fatalf("%s current turn text touches hidden range: %d pages", cache, work)
					}
				}
			}
			if hidden == 50000 {
				var count int
				if err := connection.QueryRowContext(ctx, `SELECT count(*) FROM read_items WHERE generation=1 AND view_kind='node' AND fold_flags=0 AND page_parent='process:turn'`).Scan(&count); err != nil || count != hidden+2 {
					t.Fatal(count, err)
				}
				work := pages()
				t.Logf("hidden COUNT negative control: %d page accesses", work)
				if work <= 64 {
					t.Fatal("hidden scan escaped the page budget")
				}
			}
		})
	}
}
