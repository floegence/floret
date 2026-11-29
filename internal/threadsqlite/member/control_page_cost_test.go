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
		})
	}
}
