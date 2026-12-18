package member

import (
	"encoding/json"

	"github.com/floegence/floret/v7/storage/spi"
)

func (journal *Journal) ContextSources() ([]byte, error) {
	var raw []byte
	err := journal.tx.QueryRowContext(journal.ctx, `SELECT context_sources FROM `+journal.database+`floret_thread_header WHERE singleton=1`).Scan(&raw)
	return raw, err
}

func (journal *Journal) ReadingContext() ([]byte, error) {
	var raw []byte
	err := journal.tx.QueryRowContext(journal.ctx, `SELECT reading_context FROM `+journal.database+`floret_thread_header WHERE singleton=1`).Scan(&raw)
	return raw, err
}

func (journal *Journal) StoreContextSources(raw, display []byte) error {
	if journal.readOnly || (raw == nil) != (display == nil) || raw != nil && (!json.Valid(raw) || !json.Valid(display)) {
		return spi.ErrInvalidArgument
	}
	result, err := journal.tx.ExecContext(journal.ctx, `UPDATE `+journal.database+`floret_thread_header SET context_sources=?,reading_context=? WHERE singleton=1`, raw, display)
	return oneNodeChanged(result, err)
}

func (journal *Journal) ClearContextLifecycle() error {
	if journal.readOnly {
		return spi.ErrInvalidArgument
	}
	_, err := journal.tx.ExecContext(journal.ctx, `DELETE FROM `+journal.database+`context_lifecycle_sources`)
	return err
}

func (journal *Journal) AddContextLifecycle(id, kind, turn, run string) error {
	if journal.readOnly || id == "" {
		return spi.ErrInvalidArgument
	}
	table := journal.database + "context_lifecycle_sources"
	_, err := journal.tx.ExecContext(journal.ctx, `INSERT INTO `+table+`(source_seq,kind,turn_id,run_id) SELECT (SELECT seq FROM `+journal.database+`history_events WHERE event_id=? AND entry_no IS NOT NULL),?,?,? WHERE ? != 'terminal' OR EXISTS(SELECT 1 FROM `+table+` WHERE kind='compaction' AND turn_id=? AND run_id=?)`, id, kind, turn, run, kind, turn, run)
	return err
}

func (journal *Journal) VisitContextLifecycle(visit func(EntryEvent) error) error {
	rows, err := journal.tx.QueryContext(journal.ctx, `SELECT (SELECT event_id FROM `+journal.database+`history_events WHERE seq=c.source_seq AND entry_no IS NOT NULL) FROM `+journal.database+`context_lifecycle_sources c ORDER BY source_seq`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return err
		}
		entry, err := journal.Entry(id)
		if err != nil {
			return err
		}
		if err := visit(entry); err != nil {
			return err
		}
	}
	return rows.Err()
}
