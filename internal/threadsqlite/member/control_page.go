package member

import (
	"errors"

	"github.com/floegence/floret/v7/storage/spi"
)

type ControlSource struct {
	Position int64
	ID       string
	Source   string
	Removed  string
}

func (journal *Journal) ControlPage(kind string, generation, revision, after int64, limit int) ([]ControlSource, bool, error) {
	if generation < 1 || revision < 1 || after < -1 || limit < 1 || limit > 40 {
		return nil, false, spi.ErrInvalidArgument
	}
	var currentGen, currentRev int64
	var ready bool
	err := journal.tx.QueryRowContext(journal.ctx, `SELECT read_gen,read_rev,window_valid AND queue_valid AND `+journal.readingVersionReady()+` AND read_leaf_seq IS leaf_seq FROM `+journal.database+`floret_thread_header WHERE singleton=1`).Scan(&currentGen, &currentRev, &ready)
	if err != nil || !ready {
		return nil, false, errors.Join(ErrContentIntegrity, err)
	}
	if currentGen != generation || currentRev != revision {
		return nil, false, spi.ErrConflict
	}
	events := journal.database + "history_events"
	queue := journal.database + "queue_sources"
	var query string
	var args []any
	switch kind {
	case "pending":
		query = `SELECT item.first_seq,item.item_id,source.event_id,'' FROM ` + journal.database + `read_items item JOIN ` + events + ` source ON source.seq=item.first_seq WHERE item.generation=? AND item.view_kind='pending' AND item.parent_key='' AND item.first_seq>? ORDER BY item.first_seq,item.position,item.node_kind,item.item_id LIMIT ?`
		args = append(args, generation)
	case "queued":
		query = `SELECT q.position,q.queue_id,source.event_id,'' FROM ` + queue + ` q JOIN ` + events + ` source ON source.seq=q.source_seq WHERE q.position>? ORDER BY q.position LIMIT ?`
	case "restored":
		query = `SELECT q.source_seq,q.queue_id,source.event_id,removed.event_id FROM ` + queue + ` q JOIN ` + events + ` source ON source.seq=q.restored_from JOIN ` + events + ` removed ON removed.seq=q.source_seq WHERE q.restored_from IS NOT NULL AND q.source_seq>? ORDER BY q.source_seq LIMIT ?`
	default:
		return nil, false, spi.ErrInvalidArgument
	}
	rows, err := journal.tx.QueryContext(journal.ctx, query, append(args, after, limit+1)...)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	var sources []ControlSource
	for rows.Next() {
		var source ControlSource
		if err := rows.Scan(&source.Position, &source.ID, &source.Source, &source.Removed); err != nil {
			return nil, false, err
		}
		if source.Position <= after || source.ID == "" {
			return nil, false, ErrContentIntegrity
		}
		if len(sources) == limit {
			return sources, true, nil
		}
		after = source.Position
		sources = append(sources, source)
	}
	return sources, false, rows.Err()
}
