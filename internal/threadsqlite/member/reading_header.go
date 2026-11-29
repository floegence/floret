package member

import (
	"database/sql"
	"errors"
)

type ReadingHeader struct {
	Approvals                                int
	Revision, SummaryAt                      int64
	PendingCount, QueuedCount, RestoredCount int
	Turn, Status, Summary, ModelSource       string
	Controls, Context                        []byte
	Compaction                               *ReadingNode
}

func (journal *Journal) ReadingHeader() (ReadingHeader, error) {
	var header ReadingHeader
	var gen int64
	var ready, queueValid bool
	events := journal.database + "history_events"
	err := journal.tx.QueryRowContext(journal.ctx, `SELECT h.read_gen,h.read_rev,h.window_valid AND h.read_version=1 AND h.read_leaf_seq IS h.leaf_seq,h.queue_valid,h.pending_count,h.approval_count,h.queued_count,h.restored_count,coalesce(h.current_turn,''),h.current_status,t.facts,coalesce(h.summary_text,''),coalesce(s.at_ns,0),coalesce(m.event_id,''),h.reading_context FROM `+journal.database+`floret_thread_header h LEFT JOIN `+journal.database+`turn_control_sources t ON t.turn_id=h.current_turn LEFT JOIN `+events+` s ON s.seq=h.summary_seq LEFT JOIN `+events+` m ON m.seq=h.model_current_seq WHERE h.singleton=1`).Scan(&gen, &header.Revision, &ready, &queueValid, &header.PendingCount, &header.Approvals, &header.QueuedCount, &header.RestoredCount, &header.Turn, &header.Status, &header.Controls, &header.Summary, &header.SummaryAt, &header.ModelSource, &header.Context)
	if err != nil {
		return ReadingHeader{}, err
	}
	if !ready || !queueValid || header.Revision < 1 || header.Context == nil || (header.Turn == "") != (header.Controls == nil) {
		return ReadingHeader{}, ErrContentIntegrity
	}
	var node ReadingNode
	err = journal.tx.QueryRowContext(journal.ctx, `SELECT item_id,coalesce(turn_id,''),coalesce(run_id,''),status,source_rev,at_ns,summary FROM `+journal.database+`read_items WHERE generation=? AND view_kind='node' AND node_kind='compaction' AND status='running' ORDER BY last_seq DESC,item_id DESC LIMIT 1`, gen).Scan(&node.ID, &node.Turn, &node.Run, &node.Status, &node.Revision, &node.At, &node.Summary)
	if errors.Is(err, sql.ErrNoRows) {
		return header, nil
	}
	if err != nil {
		return ReadingHeader{}, err
	}
	node.Kind = "compaction"
	header.Compaction = &node
	return header, nil
}
