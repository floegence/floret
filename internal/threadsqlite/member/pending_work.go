package member

import "github.com/floegence/floret/v7/storage/spi"

func (journal *Journal) ClearPendingHostWork() error {
	if journal.readOnly {
		return spi.ErrInvalidArgument
	}
	_, err := journal.tx.ExecContext(journal.ctx, `DELETE FROM `+journal.database+`pending_host_work`)
	return err
}

func (journal *Journal) SetPendingHostWork(binding string, pending bool) error {
	if journal.readOnly || binding == "" {
		return spi.ErrInvalidArgument
	}
	bindings := `SELECT seq FROM ` + journal.database + `history_events WHERE event_id=? AND kind='host_work' AND entry_no IS NOT NULL`
	query := `DELETE FROM ` + journal.database + `pending_host_work WHERE binding_seq=(` + bindings + `)`
	if pending {
		query = `INSERT INTO ` + journal.database + `pending_host_work(binding_seq) ` + bindings
	}
	result, err := journal.tx.ExecContext(journal.ctx, query, binding)
	return oneNodeChanged(result, err)
}

func (journal *Journal) PendingHostWorkBindings() ([]string, error) {
	rows, err := journal.tx.QueryContext(journal.ctx, `SELECT (SELECT event_id FROM `+journal.database+`history_events WHERE seq=p.binding_seq AND kind='host_work' AND entry_no IS NOT NULL) FROM `+journal.database+`pending_host_work p ORDER BY p.binding_seq`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}
