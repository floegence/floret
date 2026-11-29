package member

import (
	"database/sql"
	"fmt"
	"testing"
)

func TestControlPageSeeksPastHiddenRows(t *testing.T) {
	for _, size := range []int{10, 10000} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			file := newTestMember(t, "thread", 2)
			ctx := t.Context()
			err := file.transaction(ctx, func(journal *Journal) error {
				_, err := journal.tx.ExecContext(ctx, `WITH RECURSIVE n(id) AS (VALUES(1) UNION ALL SELECT id+1 FROM n WHERE id<?) INSERT INTO history_events(seq,event_id,kind,schema_ver,at_ns,commit_rev,payload,entry_no,path_depth,parent_no) SELECT id,'event:'||id,'queue_added',1,0,1,x'7b7d',id-1,id,CASE WHEN id>1 THEN id-2 END FROM n`, size)
				if err != nil {
					return err
				}
				statements := []string{
					`INSERT INTO read_items(generation,view_kind,node_kind,item_id,position,first_seq,last_seq,source_rev,at_ns,fold_flags,summary) SELECT 1,'pending','pending',event_id,seq,seq,seq,1,0,0,x'7b7d' FROM history_events`,
					`INSERT INTO queue_sources(source_seq,queue_id,added,position) SELECT seq,event_id,1,seq FROM history_events`,
					`UPDATE read_items SET role=CASE WHEN first_seq=1 THEN 'input' ELSE 'approval' END WHERE view_kind='pending'`,
					`INSERT INTO read_tool_calls(item_id,turn_id,run_id,tool_name,call_id,position,facets) SELECT event_id,'turn','run','inspect',event_id,seq,x'7b7d' FROM history_events`,
					`INSERT INTO read_tool_targets(item_id,turn_id,tool_name,kind,resource,position) SELECT item_id,turn_id,tool_name,'target','resource',position FROM read_tool_calls`,
					`UPDATE floret_thread_header SET commit_rev=1,read_rev=1,read_version=1 WHERE singleton=1`,
				}
				for _, statement := range statements {
					if _, err := journal.tx.ExecContext(ctx, statement); err != nil {
						return err
					}
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			conn, err := file.db.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			tx, err := conn.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			journal, err := OpenJournal(ctx, tx, "thread", false)
			if err != nil {
				t.Fatal(err)
			}
			for _, set := range []string{"pending", "queued", "restored"} {
				cacheAccesses(t, conn)
				rows, more, err := journal.ControlPage(set, 1, 1, int64(size-2), 1)
				pages := cacheAccesses(t, conn)
				if err != nil || pages > 40 || (set == "restored" && (len(rows) != 0 || more)) || (set != "restored" && (len(rows) != 1 || !more || rows[0].Position != int64(size-1))) {
					t.Fatalf("%s rows=%+v more=%t pages=%d err=%v", set, rows, more, pages, err)
				}
				t.Logf("%s after %d: %d SQLite page accesses", set, size-2, pages)
			}
			cacheAccesses(t, conn)
			pending, err := journal.LatestPendingInput()
			if err != nil || pending.Position != 1 {
				t.Fatal(pending, err)
			}
			calls, err := journal.ToolCallLinks("turn", "run", "inspect", "event:1")
			if err != nil || len(calls) != 1 || calls[0].Position != 1 {
				t.Fatal(calls, err)
			}
			position, err := journal.LatestToolTarget("turn", "inspect", "target", "resource")
			pages := cacheAccesses(t, conn)
			if err != nil || position != int64(size) || pages > 48 {
				t.Fatal(position, pages, err)
			}
			t.Logf("pending input, cited call and latest target: %d SQLite page accesses", pages)
		})
	}
}
