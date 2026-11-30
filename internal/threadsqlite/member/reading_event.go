package member

import (
	"database/sql"
	"errors"

	"github.com/floegence/floret/v7/storage/spi"
)

func (journal *Journal) AdmitReadingReceipts(entry, first, last string) error {
	if journal.readOnly || entry == "" || first == "" || last == "" {
		return spi.ErrInvalidArgument
	}
	table := journal.database + "read_items"
	reading := ` FROM ` + table + ` WHERE ` + journal.nodeScope() + ` AND node_kind='receipt'`
	var start, end, seq int64
	err := journal.tx.QueryRowContext(journal.ctx, `SELECT (SELECT first_seq`+reading+` AND item_id=?),(SELECT first_seq`+reading+` AND item_id=?),seq FROM `+journal.database+`history_events WHERE event_id=?`, first, last, entry).Scan(&start, &end, &seq)
	if err != nil || start > end || end >= seq {
		return errors.Join(ErrContentIntegrity, err)
	}
	var claimed bool
	if err := journal.tx.QueryRowContext(journal.ctx, `SELECT EXISTS(SELECT 1`+reading+` AND first_seq BETWEEN ? AND ? AND status!='received')`, start, end).Scan(&claimed); err != nil || claimed {
		return errors.Join(ErrContentIntegrity, err)
	}
	revision, err := journal.writeRevision()
	if err != nil {
		return err
	}
	_, err = journal.tx.ExecContext(journal.ctx, `UPDATE `+table+` SET status='admitted',last_seq=?,source_rev=? WHERE `+journal.nodeScope()+` AND node_kind='receipt' AND first_seq BETWEEN ? AND ?`, seq, revision, start, end)
	return err
}

func (journal *Journal) OpenReadingInteraction(id, source, kind string) error {
	if journal.readOnly || id == "" || source == "" || kind != "approval" && kind != "input" {
		return spi.ErrInvalidArgument
	}
	revision, err := journal.writeRevision()
	if err != nil {
		return err
	}
	var inserted string
	err = journal.tx.QueryRowContext(journal.ctx, `INSERT INTO `+journal.database+`read_items(generation,view_kind,node_kind,item_id,position,first_seq,last_seq,source_rev,turn_id,role,at_ns,fold_flags,summary) SELECT read_gen,'pending','pending',?,entry.entry_no,entry.seq,entry.seq,?,entry.turn_id,?,entry.at_ns,0,x'7b7d' FROM `+journal.database+`floret_thread_header h,`+journal.database+`history_events entry WHERE h.singleton=1 AND entry.event_id=? AND entry.entry_no IS NOT NULL ON CONFLICT(generation,view_kind,node_kind,item_id) DO NOTHING RETURNING role`, id, revision, kind, source).Scan(&inserted)
	return journal.adjustPendingCount(1, inserted, err)
}

func (journal *Journal) CloseReadingInteraction(id string) error {
	if journal.readOnly || id == "" {
		return spi.ErrInvalidArgument
	}
	var removed string
	err := journal.tx.QueryRowContext(journal.ctx, `DELETE FROM `+journal.database+`read_items WHERE generation=(SELECT read_gen FROM `+journal.database+`floret_thread_header WHERE singleton=1) AND view_kind='pending' AND node_kind='pending' AND item_id=? RETURNING role`, id).Scan(&removed)
	return journal.adjustPendingCount(-1, removed, err)
}

func (journal *Journal) adjustPendingCount(direction int64, kind string, err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	var approvals int64
	if kind == "approval" {
		approvals = direction
	}
	result, err := journal.tx.ExecContext(journal.ctx, `UPDATE `+journal.database+`floret_thread_header SET pending_count=pending_count+?,approval_count=approval_count+? WHERE singleton=1`, direction, approvals)
	return oneNodeChanged(result, err)
}

func (journal *Journal) LatestPendingInput() (ControlSource, error) {
	var source ControlSource
	err := journal.tx.QueryRowContext(journal.ctx, `SELECT item.first_seq,item.item_id,event.event_id FROM `+journal.database+`read_items item JOIN `+journal.database+`history_events event ON event.seq=item.first_seq WHERE item.generation=(SELECT read_gen FROM `+journal.database+`floret_thread_header WHERE singleton=1) AND item.view_kind='pending' AND item.role='input' ORDER BY item.first_seq DESC LIMIT 1`).Scan(&source.Position, &source.ID, &source.Source)
	return source, err
}

func (journal *Journal) ReceiptPendingInteraction(turn, id string) (bool, error) {
	var pending bool
	err := journal.tx.QueryRowContext(journal.ctx, `SELECT EXISTS(SELECT 1 FROM `+journal.database+`read_items WHERE generation=(SELECT read_gen FROM `+journal.database+`floret_thread_header WHERE singleton=1) AND view_kind='pending' AND node_kind='pending' AND item_id=? AND turn_id=?)`, id, turn).Scan(&pending)
	return pending, err
}

func (journal *Journal) PendingInteractionSources() ([]string, error) {
	generation, err := journal.ReadingGeneration()
	if err != nil {
		return nil, err
	}
	rows, err := journal.tx.QueryContext(journal.ctx, `SELECT source.event_id FROM `+journal.database+`read_items item JOIN `+journal.database+`history_events source ON source.seq=item.first_seq WHERE item.generation=? AND item.view_kind='pending' AND item.parent_key='' ORDER BY item.first_seq,item.position,item.node_kind,item.item_id`, generation)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var sources []string
	for rows.Next() {
		var source string
		if err := rows.Scan(&source); err != nil {
			return nil, err
		}
		sources = append(sources, source)
	}
	return sources, rows.Err()
}

func (journal *Journal) ReceiptHead(limit int) ([]ReadingNode, string, error) {
	if limit < 1 || limit > 100 {
		return nil, "", spi.ErrInvalidArgument
	}
	generation, err := journal.ReadingGeneration()
	if err != nil {
		return nil, "", err
	}
	source := ` FROM ` + journal.database + `read_items WHERE generation=? AND view_kind='node' AND node_kind='receipt'`
	rows, err := journal.tx.QueryContext(journal.ctx, `SELECT item_id,coalesce(turn_id,''),status,summary`+source+` ORDER BY first_seq LIMIT ?`, generation, limit)
	if err != nil {
		return nil, "", err
	}
	defer rows.Close()
	var nodes []ReadingNode
	for rows.Next() {
		var node ReadingNode
		if err := rows.Scan(&node.ID, &node.Turn, &node.Status, &node.Summary); err != nil {
			return nil, "", err
		}
		nodes = append(nodes, node)
	}
	if err := rows.Err(); err != nil || len(nodes) == 0 {
		return nil, "", err
	}
	last := nodes[len(nodes)-1].ID
	if len(nodes) == limit {
		err = journal.tx.QueryRowContext(journal.ctx, `SELECT item_id`+source+` ORDER BY first_seq DESC LIMIT 1`, generation).Scan(&last)
	}
	return nodes, last, err
}

func (journal *Journal) LatestVisibleItem() (string, error) {
	var id string
	err := journal.tx.QueryRowContext(journal.ctx, `SELECT coalesce((SELECT item_id FROM `+journal.database+`read_items WHERE `+journal.windowScope()+` AND fold_flags=0 ORDER BY position DESC LIMIT 1),'')`).Scan(&id)
	return id, err
}

func (journal *Journal) CompactionAnchor(id, source string) (string, error) {
	var anchor string
	err := journal.tx.QueryRowContext(journal.ctx, `SELECT coalesce(anchor_item,'') FROM `+journal.database+`read_items WHERE `+journal.nodeScope()+` AND node_kind='compaction' AND item_id=? AND first_seq=(SELECT seq FROM `+journal.database+`history_events WHERE event_id=?)`, id, source).Scan(&anchor)
	return anchor, err
}

func (journal *Journal) PutReadingEvent(key NodeKey, entry, turn, run, status, anchor string, summary []byte) error {
	if journal.readOnly || !key.valid() || key.Kind != "compaction" && key.Kind != "receipt" || entry == "" {
		return spi.ErrInvalidArgument
	}
	revision, err := journal.writeRevision()
	if err != nil {
		return err
	}
	parent := ""
	var existing bool
	if key.Kind == "compaction" && turn != "" && run != "" {
		parent = "process:" + turn
		if err := journal.tx.QueryRowContext(journal.ctx, `SELECT EXISTS(SELECT 1 FROM `+journal.database+`read_items WHERE `+journal.nodeScope()+` AND node_kind=? AND item_id=?)`, key.Kind, key.ID).Scan(&existing); err != nil {
			return err
		}
	}
	var node nodeMember
	err = journal.tx.QueryRowContext(journal.ctx, `INSERT INTO `+journal.database+`read_items(generation,view_kind,node_kind,item_id,position,first_seq,last_seq,source_rev,turn_id,run_id,at_ns,status,fold_flags,anchor_item,summary,parent_key) SELECT read_gen,'node',?,?,entry.entry_no,entry.seq,entry.seq,?,nullif(?,''),nullif(?,''),entry.at_ns,?,0,nullif(?,''),?,? FROM `+journal.database+`floret_thread_header h,`+journal.database+`history_events entry WHERE h.singleton=1 AND entry.event_id=? AND entry.entry_no IS NOT NULL ON CONFLICT(generation,view_kind,node_kind,item_id) DO UPDATE SET last_seq=excluded.last_seq,source_rev=excluded.source_rev,summary=excluded.summary,status=excluded.status WHERE turn_id IS excluded.turn_id AND run_id IS excluded.run_id AND last_seq<=excluded.last_seq RETURNING position,first_seq,last_seq,at_ns`, key.Kind, key.ID, revision, turn, run, status, anchor, summary, parent, entry).Scan(&node.position, &node.first, &node.last, &node.at)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrContentIntegrity
	}
	if err != nil || parent == "" {
		return err
	}
	node.turn, node.run, node.nesting = turn, run, 1
	prior := node
	if !existing {
		prior = nodeMember{}
	}
	return journal.updateTurnOutline(prior, node)
}

func (journal *Journal) SettleCompactions(entry, turn, run, status string) error {
	if journal.readOnly || entry == "" || status != "cancelled" && status != "failed" {
		return spi.ErrInvalidArgument
	}
	revision, err := journal.writeRevision()
	if err != nil {
		return err
	}
	_, err = journal.tx.ExecContext(journal.ctx, `UPDATE `+journal.database+`read_items SET last_seq=(SELECT seq FROM `+journal.database+`history_events WHERE event_id=?),status=?,source_rev=? WHERE `+journal.nodeScope()+` AND node_kind='compaction' AND turn_id=? AND run_id=? AND status='running'`, entry, status, revision, turn, run)
	return err
}
