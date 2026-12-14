package member

import (
	"database/sql"
	"errors"

	"github.com/floegence/floret/v7/storage/spi"
)

const readingVersion = 2

func (journal *Journal) readingVersionReady() string {
	return `(CASE read_version WHEN 2 THEN 1 WHEN 1 THEN NOT EXISTS(SELECT 1 FROM ` + journal.database + `read_items WHERE generation=read_gen AND view_kind='node' AND node_kind='item' AND item_id GLOB 'hosted:*') ELSE 0 END)`
}

func (journal *Journal) QueryReady(leaf string) (bool, error) {
	var ready bool
	err := journal.tx.QueryRowContext(journal.ctx, `SELECT `+journal.readingVersionReady()+` AND read_rev>0 AND ((read_leaf_seq IS NULL AND ?='') OR EXISTS(SELECT 1 FROM `+journal.database+`history_events WHERE seq=read_leaf_seq AND event_id=? AND entry_no IS NOT NULL)) FROM `+journal.database+`floret_thread_header WHERE singleton=1`, leaf, leaf).Scan(&ready)
	return ready, err
}

func (journal *Journal) PublishReadLeaf(turn, status string) error {
	revision, err := journal.writeRevision()
	if err != nil {
		return err
	}
	result, err := journal.tx.ExecContext(journal.ctx, `UPDATE `+journal.database+`floret_thread_header SET read_version=?,read_leaf_seq=leaf_seq,read_rev=?,current_turn=nullif(?,''),current_status=? WHERE singleton=1 AND read_version IN (1,2)`, readingVersion, revision, turn, status)
	return oneNodeChanged(result, err)
}

func (journal *Journal) CurrentLifecycle() (turn, status string, facts []byte, err error) {
	err = journal.tx.QueryRowContext(journal.ctx, `SELECT coalesce(header.current_turn,''),header.current_status,control.facts FROM `+journal.database+`floret_thread_header header LEFT JOIN `+journal.database+`turn_control_sources control ON control.turn_id=header.current_turn WHERE header.singleton=1`).Scan(&turn, &status, &facts)
	return
}

func (journal *Journal) TurnControls(turn string) ([]byte, error) {
	var facts []byte
	err := journal.tx.QueryRowContext(journal.ctx, `SELECT facts FROM `+journal.database+`turn_control_sources WHERE turn_id=?`, turn).Scan(&facts)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return facts, err
}

func (journal *Journal) PutTurnControls(turn string, facts []byte) error {
	if journal.readOnly || turn == "" || len(facts) == 0 {
		return spi.ErrInvalidArgument
	}
	_, err := journal.tx.ExecContext(journal.ctx, `INSERT INTO `+journal.database+`turn_control_sources(turn_id,facts) VALUES(?,?) ON CONFLICT(turn_id) DO UPDATE SET facts=excluded.facts`, turn, facts)
	return err
}

func (journal *Journal) Revision() (int64, error) {
	var revision int64
	err := journal.tx.QueryRowContext(journal.ctx, `SELECT commit_rev FROM `+journal.database+`floret_thread_header WHERE singleton=1`).Scan(&revision)
	return revision, err
}

type SnapshotMark struct {
	File              string
	Revision, Entries int64
}

func (journal *Journal) SnapshotMark() (mark SnapshotMark, err error) {
	err = journal.tx.QueryRowContext(journal.ctx, `SELECT hex(file),commit_rev,(SELECT coalesce(max(entry_no),-1)+1 FROM `+journal.database+`history_events WHERE entry_no IS NOT NULL) FROM `+journal.database+`floret_thread_header WHERE singleton=1`).Scan(&mark.File, &mark.Revision, &mark.Entries)
	return mark, err
}

func (journal *Journal) VisitTurn(turn string, markersOnly bool, visit func(EntryEvent) error) error {
	if turn == "" {
		return nil
	}
	condition := ""
	if markersOnly {
		condition = ` AND kind IN ('turn_marker','turn_cancel_requested')`
	}
	rows, err := journal.tx.QueryContext(journal.ctx, `SELECT entry_no FROM `+journal.database+`history_events WHERE turn_id=? AND entry_no IS NOT NULL`+condition+` ORDER BY seq`, turn)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var number int64
		if err := rows.Scan(&number); err != nil {
			return err
		}
		event, err := journal.EntryNumber(number)
		if err != nil {
			return err
		}
		if err := visit(event); err != nil {
			return err
		}
	}
	return rows.Err()
}

func (journal *Journal) VisitCompletionGuards(turn string, visit func(EntryEvent) error) error {
	events := journal.database + "history_events"
	rows, err := journal.tx.QueryContext(journal.ctx, `SELECT entry_no FROM `+events+` WHERE turn_id=?1 AND (view_flags & 16)!=0
		UNION SELECT entry_no FROM `+events+` WHERE turn_id=?1 AND kind='effect_attempt' AND (work_head=1 OR state='unknown')
		UNION SELECT entry_no FROM `+events+` WHERE turn_id=?1 AND kind IN ('steering_requested','steering_applied','steering_cancelled') ORDER BY entry_no`, turn)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var number int64
		if err := rows.Scan(&number); err != nil {
			return err
		}
		event, err := journal.EntryNumber(number)
		if err != nil {
			return err
		}
		if err := visit(event); err != nil {
			return err
		}
	}
	return rows.Err()
}

type ReadItem struct {
	Kind, ID, First, Last, Turn, Run, Role, ToolName, ToolKind, Status string
	Position, At                                                       int64
	Completed, Elapsed                                                 *int64
	Summary                                                            []byte
}

func (journal *Journal) PutReadItem(item ReadItem) error {
	if journal.readOnly || item.ID == "" || item.First == "" || item.Last == "" || item.Kind != "message" && item.Kind != "tool" {
		return spi.ErrInvalidArgument
	}
	rev, err := journal.writeRevision()
	if err != nil {
		return err
	}
	events := journal.database + "history_events"
	result, err := journal.tx.ExecContext(journal.ctx, `INSERT INTO `+journal.database+`read_items(generation,view_kind,item_id,position,first_seq,last_seq,source_rev,turn_id,run_id,role,tool_name,tool_kind,status,at_ns,completed_ns,elapsed_ns,fold_flags,summary) SELECT h.read_gen,?,?,?,a.seq,b.seq,?,nullif(?,''),nullif(?,''),nullif(?,''),nullif(?,''),nullif(?,''),nullif(?,''),?,?,?,0,? FROM `+journal.database+`floret_thread_header h,`+events+` a,`+events+` b WHERE h.singleton=1 AND a.event_id=? AND b.event_id=? AND a.entry_no IS NOT NULL AND b.entry_no IS NOT NULL ON CONFLICT(generation,view_kind,node_kind,item_id) DO UPDATE SET last_seq=excluded.last_seq,source_rev=excluded.source_rev,status=excluded.status,completed_ns=excluded.completed_ns,elapsed_ns=excluded.elapsed_ns,summary=excluded.summary WHERE first_seq=excluded.first_seq AND position=excluded.position`, item.Kind, item.ID, item.Position, rev, item.Turn, item.Run, item.Role, item.ToolName, item.ToolKind, item.Status, item.At, item.Completed, item.Elapsed, item.Summary, item.First, item.Last)
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err != nil || count != 1 {
		return errors.Join(ErrContentIntegrity, err)
	}
	return nil
}

func (journal *Journal) RemoveQueryItems() error {
	if journal.readOnly {
		return spi.ErrInvalidArgument
	}
	_, err := journal.tx.ExecContext(journal.ctx, `DELETE FROM `+journal.database+`read_items WHERE generation=(SELECT read_gen FROM `+journal.database+`floret_thread_header WHERE singleton=1) AND view_kind IN ('message','tool')`)
	return err
}

func (journal *Journal) QueryItems(kind, id string, visit func(ReadItem) error) error {
	if kind != "message" && kind != "tool" || visit == nil {
		return spi.ErrInvalidArgument
	}
	filter := ""
	args := []any{kind}
	if id != "" {
		filter = ` AND i.node_kind='item' AND i.item_id=?`
		args = append(args, id)
	}
	events := journal.database + "history_events"
	rows, err := journal.tx.QueryContext(journal.ctx, `SELECT i.view_kind,i.item_id,i.position,a.event_id,b.event_id,coalesce(i.turn_id,''),coalesce(i.run_id,''),coalesce(i.role,''),coalesce(i.tool_name,''),coalesce(i.tool_kind,''),coalesce(i.status,''),i.at_ns,i.completed_ns,i.elapsed_ns,i.summary FROM `+journal.database+`read_items i JOIN `+journal.database+`floret_thread_header h ON h.singleton=1 AND h.read_gen=i.generation JOIN `+events+` a ON a.seq=i.first_seq JOIN `+events+` b ON b.seq=i.last_seq WHERE i.view_kind=?`+filter+` ORDER BY i.position`, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var item ReadItem
		var done, elapsed sql.NullInt64
		if err := rows.Scan(&item.Kind, &item.ID, &item.Position, &item.First, &item.Last, &item.Turn, &item.Run, &item.Role, &item.ToolName, &item.ToolKind, &item.Status, &item.At, &done, &elapsed, &item.Summary); err != nil {
			return err
		}
		if done.Valid {
			item.Completed = &done.Int64
		}
		if elapsed.Valid {
			item.Elapsed = &elapsed.Int64
		}
		if err := visit(item); err != nil {
			return err
		}
	}
	return rows.Err()
}
