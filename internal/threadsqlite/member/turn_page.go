package member

import (
	"strings"

	"github.com/floegence/floret/v7/storage/spi"
)

func (journal *Journal) PutTurnSummary(turn, first, last string, summary []byte) error {
	if journal.readOnly || turn == "" || first == "" || last == "" {
		return spi.ErrInvalidArgument
	}
	revision, err := journal.writeRevision()
	if err != nil {
		return err
	}
	events := journal.database + "history_events"
	result, err := journal.tx.ExecContext(journal.ctx, `INSERT INTO `+journal.database+`read_items(generation,view_kind,item_id,position,first_seq,last_seq,source_rev,turn_id,at_ns,fold_flags,summary) SELECT h.read_gen,'turn',?,a.entry_no,a.seq,b.seq,?,a.turn_id,a.at_ns,0,? FROM `+journal.database+`floret_thread_header h,`+events+` a,`+events+` b WHERE h.singleton=1 AND a.event_id=? AND b.event_id=? AND a.turn_id=? AND b.turn_id=a.turn_id ON CONFLICT(generation,view_kind,node_kind,item_id) DO UPDATE SET last_seq=excluded.last_seq,source_rev=excluded.source_rev,summary=excluded.summary WHERE first_seq=excluded.first_seq`, turn, revision, summary, first, last, turn)
	return oneNodeChanged(result, err)
}

func (journal *Journal) TurnSummaries(turns []string) (map[string][]byte, error) {
	if len(turns) > 40 {
		return nil, spi.ErrInvalidArgument
	}
	if len(turns) == 0 {
		return nil, nil
	}
	args := make([]any, len(turns))
	for index, turn := range turns {
		args[index] = turn
	}
	rows, err := journal.tx.QueryContext(journal.ctx, `SELECT item_id,summary FROM `+journal.database+`read_items WHERE generation=(SELECT read_gen FROM `+journal.database+`floret_thread_header WHERE singleton=1) AND view_kind='turn' AND node_kind='item' AND item_id IN (`+strings.TrimSuffix(strings.Repeat("?,", len(args)), ",")+`)`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make(map[string][]byte, len(turns))
	for rows.Next() {
		var turn string
		var raw []byte
		if err := rows.Scan(&turn, &raw); err != nil {
			return nil, err
		}
		result[turn] = raw
	}
	return result, rows.Err()
}
