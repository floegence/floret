package member

import (
	"database/sql"
	"errors"
	"github.com/floegence/floret/v7/storage/spi"
)

// WorkRecord holds locators only. A consumed result still has a durable
// settlement and can still be an edit barrier. Keep the earliest observation
// so cutting a suffix never erases an observation in the retained prefix.
type WorkRecord struct {
	Binding, Settlement, Observed, Carried string
	Owned, Stoppable, Blocked              bool
}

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
	return `(SELECT seq FROM ` + journal.database + `history_events WHERE event_id=? AND entry_no IS NOT NULL)`
}

func (journal *Journal) workSelect() string {
	events := journal.database + "history_events"
	return `SELECT b.event_id,coalesce(s.event_id,''),coalesce(o.event_id,''),coalesce(c.event_id,''),i.owned,i.stoppable,i.blocked FROM ` + journal.database + `host_work_inbox i JOIN ` + events + ` b ON b.seq=i.binding_seq LEFT JOIN ` + events + ` s ON s.seq=i.settlement_seq LEFT JOIN ` + events + ` o ON o.seq=i.observed_seq LEFT JOIN ` + events + ` c ON c.seq=i.carried_seq WHERE `
}
func (w *WorkRecord) scan(row interface{ Scan(...any) error }) error {
	return row.Scan(&w.Binding, &w.Settlement, &w.Observed, &w.Carried, &w.Owned, &w.Stoppable, &w.Blocked)
}
func (journal *Journal) Work(binding string) (WorkRecord, error) {
	var w WorkRecord
	err := w.scan(journal.tx.QueryRowContext(journal.ctx, journal.workSelect()+`binding_seq=`+journal.workSequence(), binding))
	if errors.Is(err, sql.ErrNoRows) {
		return WorkRecord{}, nil
	}
	return w, err
}

// ReplaceWork verifies the complete affected row including absence. An invalid
// or missing reference must not be silently converted to a NULL projection.
func (journal *Journal) ReplaceWork(binding string, w WorkRecord) error {
	if journal.readOnly || binding == "" || w.Binding != "" && w.Binding != binding {
		return spi.ErrInvalidArgument
	}
	table := journal.database + "host_work_inbox"
	key := journal.workSequence()
	var err error
	if w.Binding == "" {
		err = oneNodeChanged(journal.tx.ExecContext(journal.ctx, `DELETE FROM `+table+` WHERE binding_seq=`+key, binding))
	} else {
		err = oneNodeChanged(journal.tx.ExecContext(journal.ctx, `INSERT INTO `+table+`(binding_seq,settlement_seq,observed_seq,carried_seq,owned,stoppable,blocked) VALUES(`+key+`,`+key+`,`+key+`,`+key+`,?,?,?) ON CONFLICT(binding_seq) DO UPDATE SET settlement_seq=excluded.settlement_seq,observed_seq=excluded.observed_seq,carried_seq=excluded.carried_seq,owned=excluded.owned,stoppable=excluded.stoppable,blocked=excluded.blocked`, binding, w.Settlement, w.Observed, w.Carried, w.Owned, w.Stoppable, w.Blocked))
	}
	if err != nil {
		return err
	}
	got, err := journal.Work(binding)
	if err != nil || got != w {
		return errors.Join(ErrContentIntegrity, err)
	}
	return nil
}

// StageWorkLeaf couples publication to the verified work change. For a
// revision, old suffix subjects must be gone or retained as completed facts.
func (journal *Journal) StageWorkLeaf(leaf, cut string) error {
	if journal.readOnly {
		return spi.ErrInvalidArgument
	}
	if cut != "" {
		table := journal.database + "host_work_inbox"
		var invalid bool
		if err := journal.tx.QueryRowContext(journal.ctx, `WITH cut(n) AS (SELECT seq FROM `+journal.database+`history_events WHERE event_id=? AND kind='user_message')
    SELECT NOT EXISTS(SELECT 1 FROM cut) OR EXISTS(SELECT 1 FROM `+table+` WHERE binding_seq >= (SELECT n FROM cut)) OR EXISTS(SELECT 1 FROM `+table+` WHERE observed_seq >= (SELECT n FROM cut)) OR EXISTS(SELECT 1 FROM `+table+` WHERE settlement_seq >= (SELECT n FROM cut) AND (blocked=1 OR stoppable=1 OR carried_seq IS NULL))`, cut).Scan(&invalid); err != nil || invalid {
			return errors.Join(ErrContentIntegrity, err)
		}
	}
	return oneNodeChanged(journal.tx.ExecContext(journal.ctx, `UPDATE `+journal.database+`floret_thread_header SET work_leaf_seq=leaf_seq WHERE singleton=1 AND ((?='' AND leaf_seq IS NULL) OR leaf_seq=`+journal.workSequence()+`)`, leaf, leaf))
}

type WorkSelection int

const (
	PendingWork WorkSelection = iota
	StoppableWork
	ReadyWork
	EditBarrierWork
)

func (journal *Journal) VisitWorkInbox(selection WorkSelection, visit func(WorkRecord) (bool, error)) error {
	var predicate string
	switch selection {
	case PendingWork:
		predicate = `owned=1 AND settlement_seq IS NULL`
	case StoppableWork:
		predicate = `stoppable=1`
	case ReadyWork:
		predicate = `settlement_seq IS NOT NULL AND observed_seq IS NULL`
	case EditBarrierWork:
		predicate = `blocked=1`
	default:
		return spi.ErrInvalidArgument
	}
	rows, err := journal.tx.QueryContext(journal.ctx, journal.workSelect()+predicate+` ORDER BY binding_seq`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var w WorkRecord
		if err := w.scan(rows); err != nil {
			return err
		}
		if done, err := visit(w); done || err != nil {
			return err
		}
	}
	return rows.Err()
}

func (journal *Journal) StopWorkForTurn(turn string) error {
	if journal.readOnly || turn == "" {
		return spi.ErrInvalidArgument
	}
	_, err := journal.tx.ExecContext(journal.ctx, `UPDATE `+journal.database+`host_work_inbox SET stoppable=0 WHERE stoppable=1 AND binding_seq IN (SELECT seq FROM `+journal.database+`history_events WHERE turn_id=? AND kind='host_work')`, turn)
	return err
}
