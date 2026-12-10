package member

import (
	"errors"

	"github.com/floegence/floret/v7/storage/spi"
)

func (journal *Journal) BranchEdge(id string) (bool, error) {
	var edge bool
	err := journal.tx.QueryRowContext(journal.ctx, `SELECT parent_no IS NULL OR parent_no!=entry_no-1 FROM `+journal.database+`history_events WHERE event_id=? AND entry_no IS NOT NULL`, id).Scan(&edge)
	return edge, err
}

func (journal *Journal) GoalSources(id string) ([]byte, bool, error) {
	var raw []byte
	var exact bool
	table := journal.database + `goal_sources`
	err := journal.tx.QueryRowContext(journal.ctx, `SELECT point.sources,coalesce(point.source_seq=source.seq,0) FROM `+journal.database+`history_events source LEFT JOIN `+table+` point ON point.source_seq=(SELECT max(source_seq) FROM `+table+` WHERE source_seq<=source.seq) WHERE source.event_id=? AND source.entry_no IS NOT NULL`, id).Scan(&raw, &exact)
	return raw, exact, err
}

func (journal *Journal) PutGoalSources(id string, sources []byte) error {
	if journal.readOnly || len(sources) == 0 {
		return spi.ErrInvalidArgument
	}
	result, err := journal.tx.ExecContext(journal.ctx, `INSERT INTO `+journal.database+`goal_sources(source_seq,sources) SELECT seq,? FROM `+journal.database+`history_events WHERE event_id=? AND entry_no IS NOT NULL`, sources, id)
	return oneNodeChanged(result, err)
}

func (journal *Journal) VisitControlBoundaries(visit func(EntryEvent) error) error {
	table := journal.database + `history_events`
	rows, err := journal.tx.QueryContext(journal.ctx, `SELECT entry_no FROM `+table+` WHERE (view_flags & 1)!=0 UNION SELECT entry_no FROM `+table+` WHERE (view_flags & 2)!=0 UNION SELECT entry_no FROM `+table+` WHERE (view_flags & 16)!=0 UNION SELECT entry_no FROM `+table+` WHERE entry_no IS NOT NULL AND kind IN ('steering_requested','steering_applied','steering_cancelled') UNION SELECT entry_no FROM `+table+` WHERE entry_no IS NOT NULL AND (parent_no IS NULL OR parent_no!=entry_no-1) ORDER BY entry_no`)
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

func (journal *Journal) VisitControlBoundariesAfter(leaf, source string, visit func(EntryEvent) error) error {
	if leaf == "" || source == "" || visit == nil {
		return spi.ErrInvalidArgument
	}
	selected, err := journal.Entry(source)
	if err != nil {
		return err
	}
	if selected.Depth < 1 {
		return ErrContentIntegrity
	}
	ancestor, err := journal.Ancestor(leaf, selected.Depth)
	if err != nil || ancestor.ID != source {
		return errors.Join(ErrContentIntegrity, err)
	}
	leafEvent, err := journal.Entry(leaf)
	if err != nil {
		return err
	}
	if leafEvent.Number < selected.Number || leafEvent.Depth < selected.Depth {
		return ErrContentIntegrity
	}
	table := journal.database + `history_events`
	rows, err := journal.tx.QueryContext(journal.ctx, `SELECT entry_no FROM (
		SELECT entry_no FROM `+table+` WHERE entry_no>? AND entry_no<=? AND entry_no IS NOT NULL AND (view_flags & 1)!=0
		UNION SELECT entry_no FROM `+table+` WHERE entry_no>? AND entry_no<=? AND entry_no IS NOT NULL AND (view_flags & 2)!=0
		UNION SELECT entry_no FROM `+table+` WHERE entry_no>? AND entry_no<=? AND entry_no IS NOT NULL AND (view_flags & 16)!=0
		UNION SELECT entry_no FROM `+table+` WHERE entry_no>? AND entry_no<=? AND entry_no IS NOT NULL AND kind IN ('steering_requested','steering_applied','steering_cancelled')
		UNION SELECT entry_no FROM `+table+` WHERE entry_no>? AND entry_no<=? AND entry_no IS NOT NULL AND recovery_group='host_work'
	) ORDER BY entry_no`, selected.Number, leafEvent.Number, selected.Number, leafEvent.Number, selected.Number, leafEvent.Number, selected.Number, leafEvent.Number, selected.Number, leafEvent.Number)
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
		if event.Depth <= selected.Depth || event.Depth > leafEvent.Depth {
			continue
		}
		active, err := journal.Ancestor(leaf, event.Depth)
		if err != nil {
			return err
		}
		if active.ID == event.ID {
			if err := visit(event); err != nil {
				return err
			}
		}
	}
	return rows.Err()
}
