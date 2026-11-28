package member

import (
	"database/sql"
	"fmt"
	"testing"

	"modernc.org/sqlite"
)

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
				_, err := journal.tx.ExecContext(ctx, `WITH RECURSIVE filler(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM filler WHERE n+1 < ?) INSERT INTO read_items(generation,view_kind,parent_key,item_id,position,first_seq,last_seq,source_rev,role,turn_id,run_id,at_ns,fold_flags,summary) SELECT 1,'node','process:call','extra:'||n,2+n,2,2,1,'tool','turn','run',0,0,zeroblob(256) FROM filler`, hidden)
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
			pages := func() int {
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
				root, more, err := journal.NodePage(NodeKey{}, nil, false, true, 40, false)
				if err != nil || more || len(root) != 3 {
					t.Fatalf("root: %v, %v", root, err)
				}
				sources, err := journal.PageSources(root)
				if err != nil || len(sources) != 2 || sources[1].ID != "question" || sources[3].ID != "answer" {
					t.Fatal("page sources", sources, err)
				}
				if _, err := journal.TurnSummaries([]string{"turn"}); err != nil {
					t.Fatal(err)
				}
				if err := tx.Commit(); err != nil {
					t.Fatal(err)
				}
				work := pages()
				t.Logf("%s: %d page accesses", cache, work)
				if work > 64 {
					t.Errorf("%s root read touches hidden range: %d pages", cache, work)
				}
			}
			if hidden == 50000 {
				var count int
				if err := connection.QueryRowContext(ctx, `SELECT count(*) FROM read_items WHERE generation=1 AND view_kind='node' AND parent_key='process:call'`).Scan(&count); err != nil || count != hidden {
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
