package member

import (
	"database/sql"
	"testing"
)

func TestQueryItemsPointLookupSkipsUnrelatedHistory(t *testing.T) {
	file := newTestMember(t, "thread", 2)
	ctx := t.Context()
	if err := file.transaction(ctx, func(journal *Journal) error {
		for _, statement := range []string{
			`WITH RECURSIVE source(id) AS (VALUES(1) UNION ALL SELECT id+1 FROM source WHERE id<10000)
			 INSERT INTO history_events(seq,event_id,kind,schema_ver,at_ns,commit_rev,payload,entry_no,path_depth,parent_no)
			 SELECT id,'event:'||id,'tool_call',1,0,1,x'7b7d',id-1,id,CASE WHEN id>1 THEN id-2 END FROM source`,
			`INSERT INTO read_items(generation,view_kind,item_id,position,first_seq,last_seq,source_rev,at_ns,fold_flags,summary)
			 SELECT 1,'tool',event_id,seq,seq,seq,1,0,0,x'7b7d' FROM history_events`,
		} {
			if _, err := journal.tx.ExecContext(ctx, statement); err != nil {
				return err
			}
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
	for _, id := range []string{"event:9999", "missing"} {
		cacheAccesses(t, connection)
		count := 0
		err := journal.QueryItems("tool", id, func(item ReadItem) error {
			if item.ID != id || item.Position != 9999 || item.First != id || item.Last != id {
				t.Fatalf("unexpected document: %+v", item)
			}
			count++
			return nil
		})
		pages := cacheAccesses(t, connection)
		if err != nil || pages > 40 || id == "missing" && count != 0 || id != "missing" && count != 1 {
			t.Fatalf("lookup %s: rows=%d pages=%d err=%v", id, count, pages, err)
		}
		t.Logf("lookup %s: %d SQLite page accesses", id, pages)
	}
}
