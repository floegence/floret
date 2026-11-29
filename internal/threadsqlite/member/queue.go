package member

import (
	"database/sql"
	"errors"

	"github.com/floegence/floret/v7/storage/spi"
)

func (journal *Journal) InvalidateQueue() error {
	if journal.readOnly {
		return spi.ErrInvalidArgument
	}
	_, err := journal.tx.ExecContext(journal.ctx, `UPDATE `+journal.database+`floret_thread_header SET queue_valid=0 WHERE singleton=1`)
	return err
}

func (journal *Journal) RecordQueueSource(source, queueID string, added, restored bool) error {
	if journal.readOnly || source == "" || added && restored {
		return spi.ErrInvalidArgument
	}
	table := journal.database + `queue_sources`
	var restore sql.NullInt64
	if restored {
		err := journal.tx.QueryRowContext(journal.ctx, `SELECT source_seq FROM `+table+` WHERE queue_id=? AND added=1 ORDER BY source_seq DESC LIMIT 1`, queueID).Scan(&restore)
		if errors.Is(err, sql.ErrNoRows) {
			return journal.InvalidateQueue()
		}
		if err != nil {
			return err
		}
	}
	var removed int64
	if !added {
		result, err := journal.tx.ExecContext(journal.ctx, `UPDATE `+table+` SET position=NULL WHERE queue_id=? AND position IS NOT NULL`, queueID)
		if err != nil {
			return err
		}
		removed, err = result.RowsAffected()
		if err != nil {
			return err
		}
	}
	var inserted int64
	err := journal.tx.QueryRowContext(journal.ctx, `INSERT INTO `+table+`(source_seq,queue_id,added,position,restored_from) SELECT seq,?,?,CASE WHEN ? AND NOT EXISTS(SELECT 1 FROM `+table+` WHERE queue_id=? AND position IS NOT NULL) THEN (SELECT coalesce(max(position),-1)+1 FROM `+table+` WHERE position IS NOT NULL) END,? FROM `+journal.database+`history_events WHERE event_id=? AND recovery_group='queue' RETURNING position IS NOT NULL`, queueID, added, added, queueID, restore, source).Scan(&inserted)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrContentIntegrity
	}
	if err != nil || inserted == removed && !restored {
		return err
	}
	result, err := journal.tx.ExecContext(journal.ctx, `UPDATE `+journal.database+`floret_thread_header SET queued_count=queued_count+?, restored_count=restored_count+? WHERE singleton=1`, inserted-removed, restored)
	return oneNodeChanged(result, err)
}

func (journal *Journal) ReorderQueue(ids []string) error {
	if journal.readOnly {
		return spi.ErrInvalidArgument
	}
	table := journal.database + `queue_sources`
	var count int
	if err := journal.tx.QueryRowContext(journal.ctx, `SELECT count(*) FROM `+table+` WHERE position IS NOT NULL`).Scan(&count); err != nil {
		return err
	}
	seen := make(map[string]bool, len(ids))
	position := int64(0)
	for _, id := range ids {
		if seen[id] {
			continue
		}
		seen[id] = true
		result, err := journal.tx.ExecContext(journal.ctx, `UPDATE `+table+` SET position=? WHERE queue_id=? AND position IS NOT NULL`, position, id)
		if err != nil {
			return err
		}
		updated, err := result.RowsAffected()
		if err != nil {
			return err
		}
		position += updated
	}
	if position != int64(count) {
		return journal.InvalidateQueue()
	}
	return nil
}

func (journal *Journal) VisitCurrentQueue(visit func(id, added, removed string) error) error {
	var valid bool
	if err := journal.tx.QueryRowContext(journal.ctx, `SELECT queue_valid FROM `+journal.database+`floret_thread_header WHERE singleton=1`).Scan(&valid); err != nil {
		return err
	}
	if !valid {
		return ErrContentIntegrity
	}
	table := journal.database + `queue_sources`
	events := journal.database + `history_events`
	queries := []string{
		`SELECT q.queue_id,(SELECT event_id FROM ` + events + ` WHERE seq=q.source_seq),'' FROM ` + table + ` q WHERE position IS NOT NULL ORDER BY position`,
		`SELECT q.queue_id,(SELECT event_id FROM ` + events + ` WHERE seq=q.restored_from),(SELECT event_id FROM ` + events + ` WHERE seq=q.source_seq) FROM ` + table + ` q WHERE restored_from IS NOT NULL ORDER BY source_seq`,
	}
	for _, query := range queries {
		rows, err := journal.tx.QueryContext(journal.ctx, query)
		if err != nil {
			return err
		}
		for rows.Next() {
			var id, added, removed string
			if err := rows.Scan(&id, &added, &removed); err != nil {
				return errors.Join(err, rows.Close())
			}
			if err := visit(id, added, removed); err != nil {
				return errors.Join(err, rows.Close())
			}
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			return err
		}
	}
	return nil
}
