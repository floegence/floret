package member

import (
	"database/sql"
	"errors"
	"slices"
	"strings"

	"github.com/floegence/floret/v7/storage/spi"
)

type modelPathNode struct {
	sequence int64
	previous sql.NullInt64
	number   sql.NullInt64
	depth    int64
	parent   sql.NullInt64
	marker   sql.NullString
	model    bool
	kind     string
}

func (newer modelPathNode) permitsOlder(older modelPathNode) bool {
	if older.model {
		return true
	}
	return newer.model && newer.kind == "turn_marker" && newer.marker.Valid && newer.marker.String == "save_point" && newer.previous.Valid && newer.previous.Int64 == older.sequence && newer.parent.Valid && older.number.Valid && newer.parent.Int64 == older.number.Int64 && newer.depth == older.depth+1
}

func (journal *Journal) modelPathStart(leaf string) (modelPathNode, sql.NullInt64, error) {
	if leaf == "" {
		_, id, err := journal.Head()
		if err != nil || id == "" {
			return modelPathNode{}, sql.NullInt64{}, err
		}
		leaf = id
	}
	var node modelPathNode
	err := journal.tx.QueryRowContext(journal.ctx, `SELECT seq,model_prev_seq,entry_no,path_depth,model_input,kind,turn_marker,parent_no FROM `+journal.database+`history_events WHERE event_id=? AND entry_no IS NOT NULL`, leaf).Scan(&node.sequence, &node.previous, &node.number, &node.depth, &node.model, &node.kind, &node.marker, &node.parent)
	if err != nil {
		return modelPathNode{}, sql.NullInt64{}, err
	}
	next := node.previous
	if node.model {
		next = sql.NullInt64{Int64: node.sequence, Valid: true}
	}
	return node, next, nil
}

func (journal *Journal) VisitModelPath(leaf string, visit func(EntryEvent) error) error {
	if visit == nil {
		return spi.ErrInvalidArgument
	}
	numbers, _, err := journal.modelPathNumbers(leaf, "")
	if err != nil {
		return err
	}
	return journal.visitEntryNumbers(numbers, visit)
}

// VisitModelPathFromLatestCompaction starts at the latest compaction on the
// active model path. If the path has no compaction, it visits the complete
// model path and returns false.
func (journal *Journal) VisitModelPathFromLatestCompaction(leaf string, visit func(EntryEvent) error) (bool, error) {
	if visit == nil {
		return false, spi.ErrInvalidArgument
	}
	numbers, checkpoint, err := journal.modelPathNumbers(leaf, "compaction")
	if err != nil {
		return false, err
	}
	return checkpoint, journal.visitEntryNumbers(numbers, visit)
}

// VisitModelPathRange visits model inputs and retained save-point anchors from
// first through leaf. The first source must be a model input on the leaf's active ancestry.
func (journal *Journal) VisitModelPathRange(leaf, first string, visit func(EntryEvent) error) error {
	if leaf == "" || first == "" || visit == nil {
		return spi.ErrInvalidArgument
	}
	var startSequence, startDepth int64
	var modelInput bool
	if err := journal.tx.QueryRowContext(journal.ctx, `SELECT seq,path_depth,model_input FROM `+journal.database+`history_events WHERE event_id=? AND entry_no IS NOT NULL`, first).Scan(&startSequence, &startDepth, &modelInput); err != nil {
		return err
	}
	if !modelInput {
		return ErrContentIntegrity
	}
	ancestor, err := journal.Ancestor(leaf, startDepth)
	if err != nil || ancestor.ID != first {
		return errors.Join(ErrContentIntegrity, err)
	}
	newer, next, err := journal.modelPathStart(leaf)
	if err != nil {
		return err
	}
	var numbers []int64
	found := false
	for next.Valid && !found {
		events := journal.database + "history_events"
		rows, err := journal.tx.QueryContext(journal.ctx, `WITH RECURSIVE path(seq) AS (VALUES(?) UNION ALL SELECT e.model_prev_seq FROM `+events+` e JOIN path ON e.seq=path.seq WHERE e.seq!=? AND e.model_prev_seq IS NOT NULL LIMIT 128) SELECT path.seq,e.model_prev_seq,e.entry_no,e.path_depth,e.model_input,e.kind,e.turn_marker,e.parent_no FROM path LEFT JOIN `+events+` e ON e.seq=path.seq ORDER BY path.seq DESC`, next.Int64, startSequence)
		if err != nil {
			return err
		}
		before := len(numbers)
		for rows.Next() {
			var older modelPathNode
			if err := rows.Scan(&older.sequence, &older.previous, &older.number, &older.depth, &older.model, &older.kind, &older.marker, &older.parent); err != nil {
				return errors.Join(err, rows.Close())
			}
			if !next.Valid || older.sequence != next.Int64 || !older.number.Valid || !newer.permitsOlder(older) || older.previous.Valid && (older.previous.Int64 <= 0 || older.previous.Int64 >= older.sequence) {
				return errors.Join(ErrContentIntegrity, rows.Close())
			}
			numbers = append(numbers, older.number.Int64)
			found = older.sequence == startSequence
			if found {
				next.Valid = false
				break
			}
			next = older.previous
			newer = older
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			return err
		}
		if before == len(numbers) {
			return ErrContentIntegrity
		}
	}
	if !found {
		return ErrContentIntegrity
	}
	slices.Reverse(numbers)
	return journal.visitEntryNumbers(numbers, visit)
}

func (journal *Journal) LatestPathEntryOfKind(leaf, kind string) (EntryEvent, bool, error) {
	if leaf == "" || kind == "" {
		return EntryEvent{}, false, spi.ErrInvalidArgument
	}
	return journal.latestPathEntryOfKind(leaf, kind, "")
}

func (journal *Journal) LatestPathEntryOfKindInTurn(leaf, kind, turn string) (EntryEvent, bool, error) {
	if leaf == "" || kind == "" || turn == "" {
		return EntryEvent{}, false, spi.ErrInvalidArgument
	}
	return journal.latestPathEntryOfKind(leaf, kind, turn)
}

func (journal *Journal) latestPathEntryOfKind(leaf, kind, turn string) (EntryEvent, bool, error) {
	leafEvent, err := journal.Entry(leaf)
	if err != nil {
		return EntryEvent{}, false, err
	}
	lastNumber := leafEvent.Number
	for lastNumber >= 0 {
		var id string
		var number, depth, sequence int64
		query := `SELECT event_id,entry_no,path_depth,seq FROM ` + journal.database + `history_events INDEXED BY history_kind_entry WHERE kind=? AND entry_no<=? ORDER BY entry_no DESC LIMIT 1`
		args := []any{kind, lastNumber}
		if turn != "" {
			query = `SELECT event_id,entry_no,path_depth,seq FROM ` + journal.database + `history_events INDEXED BY history_kind_entry WHERE kind=? AND turn_id=? AND entry_no<=? ORDER BY entry_no DESC LIMIT 1`
			args = []any{kind, turn, lastNumber}
		}
		err := journal.tx.QueryRowContext(journal.ctx, query, args...).Scan(&id, &number, &depth, &sequence)
		if errors.Is(err, sql.ErrNoRows) {
			return EntryEvent{}, false, nil
		}
		if err != nil {
			return EntryEvent{}, false, err
		}
		if depth <= leafEvent.Depth {
			ancestor, err := journal.Ancestor(leaf, depth)
			if err != nil {
				return EntryEvent{}, false, err
			}
			if ancestor.ID == id {
				event, err := journal.EntrySequence(sequence)
				if err != nil || event.ID != id || event.Depth != depth || event.Kind != kind {
					return EntryEvent{}, false, errors.Join(ErrContentIntegrity, err)
				}
				return event, true, nil
			}
		}
		lastNumber = number - 1
	}
	return EntryEvent{}, false, nil
}

func (journal *Journal) modelPathNumbers(leaf, stopKind string) ([]int64, bool, error) {
	events := journal.database + "history_events"
	newer, next, err := journal.modelPathStart(leaf)
	if err != nil {
		return nil, false, err
	}
	var numbers []int64
	checkpoint := false
	for next.Valid && !checkpoint {
		query := `WITH RECURSIVE path(seq) AS (VALUES(?) UNION ALL SELECT e.model_prev_seq FROM ` + events + ` e JOIN path ON e.seq=path.seq WHERE e.model_prev_seq IS NOT NULL LIMIT 128) SELECT path.seq,e.model_prev_seq,e.entry_no,e.path_depth,e.model_input,e.kind,e.turn_marker,e.parent_no FROM path LEFT JOIN ` + events + ` e ON e.seq=path.seq ORDER BY path.seq DESC`
		if stopKind != "" {
			query = `WITH RECURSIVE path(seq) AS (VALUES(?) UNION ALL SELECT e.model_prev_seq FROM ` + events + ` e JOIN path ON e.seq=path.seq WHERE e.kind!=? AND e.model_prev_seq IS NOT NULL LIMIT 128) SELECT path.seq,e.model_prev_seq,e.entry_no,e.path_depth,e.model_input,e.kind,e.turn_marker,e.parent_no FROM path LEFT JOIN ` + events + ` e ON e.seq=path.seq ORDER BY path.seq DESC`
		}
		var rows *sql.Rows
		var err error
		if stopKind == "" {
			rows, err = journal.tx.QueryContext(journal.ctx, query, next.Int64)
		} else {
			rows, err = journal.tx.QueryContext(journal.ctx, query, next.Int64, stopKind)
		}
		if err != nil {
			return nil, false, err
		}
		before := len(numbers)
		for rows.Next() {
			var older modelPathNode
			if err := rows.Scan(&older.sequence, &older.previous, &older.number, &older.depth, &older.model, &older.kind, &older.marker, &older.parent); err != nil {
				return nil, false, errors.Join(err, rows.Close())
			}
			if !next.Valid || older.sequence != next.Int64 || !older.number.Valid || !newer.permitsOlder(older) || older.previous.Valid && (older.previous.Int64 <= 0 || older.previous.Int64 >= older.sequence) {
				return nil, false, errors.Join(ErrContentIntegrity, rows.Close())
			}
			numbers = append(numbers, older.number.Int64)
			checkpoint = stopKind != "" && older.kind == stopKind
			if checkpoint {
				next.Valid = false
				break
			}
			next = older.previous
			newer = older
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			return nil, false, err
		}
		if before == len(numbers) {
			return nil, false, ErrContentIntegrity
		}
	}
	slices.Reverse(numbers)
	return numbers, checkpoint, nil
}

func (journal *Journal) visitEntryNumbers(numbers []int64, visit func(EntryEvent) error) error {
	if len(numbers) == 0 {
		return nil
	}
	for batch := range slices.Chunk(numbers, 128) {
		args := make([]any, len(batch))
		for index, number := range batch {
			args[index] = number
		}
		query := journal.entrySelect() + "item.entry_no IN (" + strings.TrimSuffix(strings.Repeat("?,", len(args)), ",") + ") ORDER BY item.entry_no"
		rows, err := journal.tx.QueryContext(journal.ctx, query, args...)
		if err != nil {
			return err
		}
		count := 0
		for rows.Next() {
			event, err := journal.scanEntry(rows)
			if err != nil {
				return errors.Join(err, rows.Close())
			}
			if count >= len(batch) || event.Number != batch[count] {
				return errors.Join(ErrContentIntegrity, rows.Close())
			}
			if err := visit(event); err != nil {
				return errors.Join(err, rows.Close())
			}
			count++
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			return err
		}
		if count != len(batch) {
			return ErrContentIntegrity
		}
	}
	return nil
}

func (journal *Journal) VisitPathAfter(leaf string, after int64, visit func(EntryEvent) error) error {
	if leaf == "" || after < 0 || visit == nil {
		return spi.ErrInvalidArgument
	}
	events := journal.database + "history_events"
	var count int64
	if err := journal.tx.QueryRowContext(journal.ctx, `SELECT path_depth FROM `+events+` WHERE event_id=? AND entry_no IS NOT NULL`, leaf).Scan(&count); err != nil {
		return err
	}
	if after >= count {
		return nil
	}
	rows, err := journal.tx.QueryContext(journal.ctx, `WITH RECURSIVE path(number,parent,depth) AS (SELECT entry_no,parent_no,path_depth FROM `+events+` WHERE event_id=? AND entry_no IS NOT NULL UNION ALL SELECT p.entry_no,p.parent_no,p.path_depth FROM `+events+` p JOIN path ON path.parent=p.entry_no WHERE path.depth>? AND p.entry_no<path.number AND p.path_depth=path.depth-1) SELECT number FROM path ORDER BY depth`, leaf, after+1)
	if err != nil {
		return err
	}
	defer rows.Close()
	var lastID string
	depth := after
	// Read payloads in bounded pages, checking every parent and depth as
	// before. A separate SQL statement per entry dominates long paths.
	accept := func(entry EntryEvent) error {
		depth++
		if entry.Depth != depth || lastID != "" && entry.ParentID != lastID || depth == 1 && entry.ParentID != "" {
			return ErrContentIntegrity
		}
		lastID = entry.ID
		return visit(entry)
	}
	var batch [128]int64
	n := 0
	for rows.Next() {
		if err := rows.Scan(&batch[n]); err != nil {
			return err
		}
		n++
		if n == len(batch) {
			if err := journal.visitEntryNumbers(batch[:], accept); err != nil {
				return err
			}
			n = 0
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if err := journal.visitEntryNumbers(batch[:n], accept); err != nil {
		return err
	}
	if depth != count || lastID != leaf {
		return ErrContentIntegrity
	}
	return nil
}

func (journal *Journal) Ancestor(id string, depth int64) (EntryEvent, error) {
	events := journal.database + "history_events"
	if depth < 1 {
		return EntryEvent{}, spi.ErrInvalidArgument
	}
	var number, current int64
	if err := journal.tx.QueryRowContext(journal.ctx, `SELECT entry_no,path_depth FROM `+events+` WHERE event_id=? AND entry_no IS NOT NULL`, id).Scan(&number, &current); err != nil {
		return EntryEvent{}, err
	}
	for current >= depth && number >= current-1 {
		target := number - (current - depth)
		links, err := journal.branchLinks(branchPosition{number, current}, target)
		if err != nil {
			return EntryEvent{}, err
		}
		if len(links) == 0 {
			entry, err := journal.EntryNumber(target)
			if err != nil || entry.Depth != depth {
				return EntryEvent{}, errors.Join(ErrContentIntegrity, err)
			}
			return entry, nil
		}
		if links[0].depth < depth {
			return EntryEvent{}, ErrContentIntegrity
		}
		for _, link := range slices.Backward(links) {
			if link.depth >= depth {
				number, current = link.number, link.depth
				break
			}
		}
	}
	return EntryEvent{}, ErrContentIntegrity
}
