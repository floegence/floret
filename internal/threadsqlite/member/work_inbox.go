package member

import "github.com/floegence/floret/v7/storage/spi"

func (journal *Journal) ClearWorkInbox() error {
	if journal.readOnly {
		return spi.ErrInvalidArgument
	}
	_, err := journal.tx.ExecContext(journal.ctx, `DELETE FROM `+journal.database+`host_work_inbox`)
	return err
}

func (journal *Journal) StopCandidate() (bool, error) {
	var candidate bool
	err := journal.tx.QueryRowContext(journal.ctx, `SELECT current_status IN ('running','waiting') OR queued_count>0 OR EXISTS(SELECT 1 FROM `+journal.database+`host_work_inbox WHERE stoppable=1) FROM `+journal.database+`floret_thread_header WHERE singleton=1`).Scan(&candidate)
	return candidate, err
}

func (journal *Journal) workSequence() string {
	return `(SELECT seq FROM ` + journal.database + `history_events WHERE event_id=? AND kind='host_work' AND entry_no IS NOT NULL)`
}

func (journal *Journal) BindInboxWork(binding string, owned bool) error {
	if journal.readOnly || binding == "" {
		return spi.ErrInvalidArgument
	}
	query := `INSERT INTO ` + journal.database + `host_work_inbox(binding_seq,observed,owned,stoppable) SELECT seq,0,?,? FROM ` + journal.database + `history_events WHERE event_id=? AND kind='host_work' AND entry_no IS NOT NULL`
	return oneNodeChanged(journal.tx.ExecContext(journal.ctx, query, owned, owned, binding))
}

func (journal *Journal) SettleInboxWork(binding, settlement string, stoppable bool) error {
	if journal.readOnly || binding == "" || settlement == "" {
		return spi.ErrInvalidArgument
	}
	table := journal.database + `host_work_inbox`
	key := journal.workSequence()
	result, err := journal.tx.ExecContext(journal.ctx, `DELETE FROM `+table+` WHERE binding_seq=`+key+` AND observed=1`, binding)
	if err != nil {
		return err
	}
	removed, err := result.RowsAffected()
	if err != nil || removed == 1 {
		return err
	}
	return oneNodeChanged(journal.tx.ExecContext(journal.ctx, `UPDATE `+table+` SET settlement_seq=`+key+`,stoppable=? WHERE binding_seq=`+key+` AND settlement_seq IS NULL AND EXISTS(SELECT 1 FROM `+journal.database+`history_events WHERE event_id=? AND kind='host_work')`, settlement, stoppable, binding, settlement))
}

func (journal *Journal) ObserveInboxWork(binding string, admission bool) error {
	if journal.readOnly || binding == "" {
		return spi.ErrInvalidArgument
	}
	predicate := ` WHERE binding_seq=` + journal.workSequence()
	table := journal.database + `host_work_inbox`
	result, err := journal.tx.ExecContext(journal.ctx, `DELETE FROM `+table+predicate+` AND settlement_seq IS NOT NULL`, binding)
	if admission {
		return oneNodeChanged(result, err)
	}
	if err != nil {
		return err
	}
	_, err = journal.tx.ExecContext(journal.ctx, `UPDATE `+table+` SET observed=1,stoppable=0`+predicate, binding)
	return err
}

type WorkSelection int

const (
	PendingWork WorkSelection = iota
	StoppableWork
	ReadyWork
)

func (journal *Journal) VisitWorkInbox(selection WorkSelection, visit func(binding, settlement string) (bool, error)) error {
	var predicate string
	switch selection {
	case PendingWork:
		predicate = `owned=1 AND settlement_seq IS NULL`
	case StoppableWork:
		predicate = `stoppable=1`
	case ReadyWork:
		predicate = `settlement_seq IS NOT NULL`
	default:
		return spi.ErrInvalidArgument
	}
	events := journal.database + `history_events`
	query := `SELECT (SELECT event_id FROM ` + events + ` WHERE seq=binding_seq AND kind='host_work'),CASE WHEN settlement_seq IS NULL THEN '' ELSE (SELECT event_id FROM ` + events + ` WHERE seq=settlement_seq AND kind='host_work') END FROM ` + journal.database + `host_work_inbox WHERE ` + predicate + ` ORDER BY binding_seq`
	rows, err := journal.tx.QueryContext(journal.ctx, query)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var binding, settlement string
		if err := rows.Scan(&binding, &settlement); err != nil {
			return err
		}
		if done, err := visit(binding, settlement); done || err != nil {
			return err
		}
	}
	return rows.Err()
}
