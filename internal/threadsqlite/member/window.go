package member

import (
	"database/sql"
	"errors"
	"fmt"
	"github.com/floegence/floret/v7/storage/spi"
	"strings"
)

type WindowItem struct {
	ID, First, Last, Turn, Run, Role, Tool, Status string
	Position, Depth                                int
	Nesting                                        int
	Hidden                                         bool
	Summary                                        []byte
}

func (journal *Journal) WindowValid() (bool, error) {
	var valid bool
	err := journal.tx.QueryRowContext(journal.ctx, `SELECT window_valid FROM `+journal.database+`floret_thread_header WHERE singleton=1`).Scan(&valid)
	return valid, err
}

func (journal *Journal) MarkWindow(valid bool) error {
	if journal.readOnly {
		return spi.ErrInvalidArgument
	}
	_, err := journal.tx.ExecContext(journal.ctx, `UPDATE `+journal.database+`floret_thread_header SET window_valid=? WHERE singleton=1`, valid)
	return err
}

// RewindReadPath removes derived reading/query rows for the edited turn and
// its indexed suffix. The input must be an active opening user message.
func (journal *Journal) RewindReadPath(leaf, input string) (int64, error) {
	if journal.readOnly || leaf == "" || input == "" {
		return 0, spi.ErrInvalidArgument
	}
	var inputDepth, inputSeq int64
	var inputTurn, inputKind string
	if err := journal.tx.QueryRowContext(journal.ctx, `SELECT path_depth,seq,coalesce(turn_id,''),kind FROM `+journal.database+`history_events WHERE event_id=? AND entry_no IS NOT NULL`, input).Scan(&inputDepth, &inputSeq, &inputTurn, &inputKind); err != nil {
		return 0, fmt.Errorf("locate rewind input: %w", errors.Join(ErrContentIntegrity, err))
	}
	if inputKind != "user_message" || inputTurn == "" {
		return 0, ErrContentIntegrity
	}
	ancestor, err := journal.Ancestor(leaf, inputDepth)
	if err != nil || ancestor.ID != input {
		return 0, fmt.Errorf("verify rewind input ancestry: %w", errors.Join(ErrContentIntegrity, err))
	}
	table := journal.database + `read_items`
	var sourcePosition, sourceQueryPosition int64
	if err := journal.tx.QueryRowContext(journal.ctx, `SELECT position FROM `+table+` WHERE generation=(SELECT read_gen FROM `+journal.database+`floret_thread_header WHERE singleton=1) AND view_kind='node' AND node_kind='item' AND item_id=? AND role='user' AND first_seq=? AND last_seq=? AND fold_flags=0 AND opens_turn=1`, input, inputSeq, inputSeq).Scan(&sourcePosition); err != nil {
		return 0, fmt.Errorf("locate rewind window input: %w", errors.Join(ErrContentIntegrity, err))
	}
	if err := journal.tx.QueryRowContext(journal.ctx, `SELECT position FROM `+table+` WHERE generation=(SELECT read_gen FROM `+journal.database+`floret_thread_header WHERE singleton=1) AND view_kind='message' AND node_kind='item' AND item_id=? AND role='user' AND turn_id=? AND first_seq=? AND last_seq=?`, input, inputTurn, inputSeq, inputSeq).Scan(&sourceQueryPosition); err != nil {
		return 0, fmt.Errorf("locate rewind query input: %w", errors.Join(ErrContentIntegrity, err))
	}
	order := sourceQueryPosition
	turns, err := journal.rewindTurns(leaf, inputTurn, inputSeq, inputDepth)
	if err != nil {
		return 0, err
	}
	for _, turn := range turns {
		if _, err := journal.tx.ExecContext(journal.ctx, `DELETE FROM `+journal.database+`turn_control_sources WHERE turn_id=?`, turn); err != nil {
			return 0, err
		}
		if err := journal.deleteReadItemDerived(`view_kind IN ('message','tool') AND turn_id=?`, turn); err != nil {
			return 0, err
		}
		if err := journal.deleteReadItemDerived(`view_kind='node' AND turn_id=?`, turn); err != nil {
			return 0, err
		}
		if err := journal.deleteReadItemDerived(`view_kind='turn' AND item_id=?`, turn); err != nil {
			return 0, err
		}
	}
	if err := journal.deleteReadItemDerived(`view_kind IN ('message','tool') AND node_kind='item' AND position>=?`, order); err != nil {
		return 0, err
	}
	if err := journal.deleteReadItemDerived(`view_kind='node' AND node_kind='item' AND position>=?`, sourcePosition); err != nil {
		return 0, err
	}
	if err := journal.deleteReadItemDerived(`view_kind='node' AND node_kind IN ('compaction','receipt') AND first_seq>=?`, inputSeq); err != nil {
		return 0, err
	}
	pending, approvals, err := journal.deletePendingAfter(inputSeq, turns)
	if err != nil {
		return 0, err
	}
	if pending > 0 {
		result, err := journal.tx.ExecContext(journal.ctx, `UPDATE `+journal.database+`floret_thread_header SET pending_count=pending_count-?,approval_count=approval_count-? WHERE singleton=1 AND pending_count>=? AND approval_count>=?`, pending, approvals, pending, approvals)
		if err := oneNodeChanged(result, err); err != nil {
			return 0, errors.Join(ErrContentIntegrity, err)
		}
	}
	if _, err := journal.tx.ExecContext(journal.ctx, `DELETE FROM `+journal.database+`context_lifecycle_sources WHERE source_seq>=?`, inputSeq); err != nil {
		return 0, err
	}
	if err := journal.StoreContextSources(nil, nil); err != nil {
		return 0, err
	}
	return order, nil
}

func (journal *Journal) rewindTurns(leaf, inputTurn string, inputSeq, inputDepth int64) ([]string, error) {
	table := journal.database + `read_items`
	events := journal.database + `history_events`
	var sourceStart, sourceTurn string
	var sourceDepth int64
	var sourceKind, sourceMarker string
	if err := journal.tx.QueryRowContext(journal.ctx, `SELECT event.event_id,event.path_depth,event.kind,event.turn_marker,event.turn_id FROM `+table+` item JOIN `+events+` event ON event.seq=item.first_seq WHERE item.generation=(SELECT read_gen FROM `+journal.database+`floret_thread_header WHERE singleton=1) AND item.view_kind='turn' AND item.node_kind='item' AND item.item_id=?`, inputTurn).Scan(&sourceStart, &sourceDepth, &sourceKind, &sourceMarker, &sourceTurn); err != nil {
		return nil, errors.Join(ErrContentIntegrity, err)
	}
	if sourceKind != "turn_marker" || sourceMarker != "started" || sourceTurn != inputTurn || sourceDepth >= inputDepth {
		return nil, ErrContentIntegrity
	}
	ancestor, err := journal.Ancestor(leaf, sourceDepth)
	if err != nil || ancestor.ID != sourceStart {
		return nil, errors.Join(ErrContentIntegrity, err)
	}
	rows, err := journal.tx.QueryContext(journal.ctx, `SELECT item.turn_id,item.first_seq,event.event_id,event.path_depth,event.kind,event.turn_id,event.turn_marker FROM `+table+` item JOIN `+events+` event ON event.seq=item.first_seq WHERE item.generation=(SELECT read_gen FROM `+journal.database+`floret_thread_header WHERE singleton=1) AND item.view_kind='turn' AND item.node_kind='item' AND item.parent_key='' AND item.first_seq>=? ORDER BY item.first_seq`, inputSeq)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	turns := []string{inputTurn}
	seen := map[string]bool{inputTurn: true}
	for rows.Next() {
		var turn, id, eventTurn, kind, marker string
		var firstSeq, depth int64
		if err := rows.Scan(&turn, &firstSeq, &id, &depth, &kind, &eventTurn, &marker); err != nil {
			return nil, err
		}
		if turn == "" || firstSeq < inputSeq || depth <= inputDepth || kind != "turn_marker" || marker != "started" || eventTurn != turn {
			return nil, ErrContentIntegrity
		}
		ancestor, err := journal.Ancestor(leaf, depth)
		if err != nil || ancestor.ID != id {
			return nil, errors.Join(ErrContentIntegrity, err)
		}
		if !seen[turn] {
			seen[turn] = true
			turns = append(turns, turn)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return turns, nil
}

func (journal *Journal) deleteReadItemDerived(predicate string, args ...any) error {
	if journal.readOnly {
		return spi.ErrInvalidArgument
	}
	table := journal.database + `read_items`
	items := `SELECT item_id FROM ` + table + ` WHERE generation=(SELECT read_gen FROM ` + journal.database + `floret_thread_header WHERE singleton=1) AND ` + predicate
	if _, err := journal.tx.ExecContext(journal.ctx, `DELETE FROM `+journal.database+`read_text_ranges WHERE item_id IN (`+items+`)`, args...); err != nil {
		return err
	}
	if _, err := journal.tx.ExecContext(journal.ctx, `DELETE FROM `+journal.database+`read_tool_calls WHERE item_id IN (`+items+`)`, args...); err != nil {
		return err
	}
	_, err := journal.tx.ExecContext(journal.ctx, `DELETE FROM `+table+` WHERE generation=(SELECT read_gen FROM `+journal.database+`floret_thread_header WHERE singleton=1) AND `+predicate, args...)
	return err
}

func (journal *Journal) deletePendingAfter(inputSeq int64, turns []string) (int64, int64, error) {
	table := journal.database + `read_items`
	var pending, approvals int64
	remove := func(predicate string, args ...any) error {
		rows, err := journal.tx.QueryContext(journal.ctx, `DELETE FROM `+table+` WHERE generation=(SELECT read_gen FROM `+journal.database+`floret_thread_header WHERE singleton=1) AND view_kind='pending' AND `+predicate+` RETURNING role`, args...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var role string
			if err := rows.Scan(&role); err != nil {
				return err
			}
			pending++
			if role == "approval" {
				approvals++
			}
		}
		return rows.Err()
	}
	for _, turn := range turns {
		if err := remove(`turn_id=?`, turn); err != nil {
			return 0, 0, err
		}
	}
	if err := remove(`parent_key='' AND turn_id IS NULL AND first_seq>=?`, inputSeq); err != nil {
		return 0, 0, err
	}
	return pending, approvals, nil
}

func (journal *Journal) ModelSources() ([]string, error) {
	events := journal.database + "history_events"
	var before, latest sql.NullString
	err := journal.tx.QueryRowContext(journal.ctx, `SELECT a.event_id,b.event_id FROM `+journal.database+`floret_thread_header h LEFT JOIN `+events+` a ON a.seq=h.model_preceding_seq LEFT JOIN `+events+` b ON b.seq=h.model_current_seq WHERE h.singleton=1`).Scan(&before, &latest)
	if err != nil {
		return nil, err
	}
	if before.Valid && !latest.Valid {
		return nil, ErrContentIntegrity
	}
	var ids []string
	for _, v := range []sql.NullString{before, latest} {
		if v.Valid {
			ids = append(ids, v.String)
		}
	}
	return ids, nil
}

func (journal *Journal) SetModelSources(ids []string) error {
	if journal.readOnly || len(ids) > 2 {
		return spi.ErrInvalidArgument
	}
	var refs [2]sql.NullInt64
	for i, id := range ids {
		if err := journal.tx.QueryRowContext(journal.ctx, `SELECT seq FROM `+journal.database+`history_events WHERE event_id=? AND entry_no IS NOT NULL`, id).Scan(&refs[2-len(ids)+i]); err != nil {
			return err
		}
	}
	_, err := journal.tx.ExecContext(journal.ctx, `UPDATE `+journal.database+`floret_thread_header SET model_preceding_seq=?,model_current_seq=? WHERE singleton=1`, refs[0], refs[1])
	return err
}

func (journal *Journal) AdvanceModelSource(id string) error {
	if journal.readOnly || id == "" {
		return spi.ErrInvalidArgument
	}
	result, err := journal.tx.ExecContext(journal.ctx, `UPDATE `+journal.database+`floret_thread_header AS h SET model_preceding_seq=h.model_current_seq,model_current_seq=e.seq FROM `+journal.database+`history_events AS e WHERE h.singleton=1 AND e.event_id=? AND e.entry_no IS NOT NULL`, id)
	return oneNodeChanged(result, err)
}

func (journal *Journal) windowScope() string {
	return journal.nodeScope() + ` AND node_kind='item'`
}

func (journal *Journal) nodeScope() string {
	return `generation=(SELECT read_gen FROM ` + journal.database + `floret_thread_header WHERE singleton=1) AND view_kind='node'`
}

func (journal *Journal) PutWindow(item WindowItem, create bool) error {
	if journal.readOnly || item.ID == "" || item.First == "" || item.Last == "" || item.Role == "" {
		return spi.ErrInvalidArgument
	}
	rev, err := journal.writeRevision()
	if err != nil {
		return err
	}
	events := journal.database + "history_events"
	table := journal.database + "read_items"
	var previous nodeMember
	if !create {
		previous, err = journal.nodeMember(`item_id=?`, item.ID)
		if err != nil {
			return errors.Join(ErrContentIntegrity, err)
		}
		if previous.role == "assistant" && previous.nesting == 1 {
			item.Nesting = 1
		}
	}
	var res sql.Result
	if create {
		res, err = journal.tx.ExecContext(journal.ctx, `INSERT INTO `+table+`(generation,view_kind,item_id,position,first_seq,last_seq,source_rev,turn_id,run_id,role,tool_name,status,at_ns,fold_flags,summary) SELECT h.read_gen,'node',?,(SELECT coalesce(max(position),-1)+1 FROM `+table+` WHERE `+journal.windowScope()+`),a.seq,b.seq,?,a.turn_id,a.run_id,?,nullif(?,''),nullif(?,''),a.at_ns,?,? FROM `+journal.database+`floret_thread_header h,`+events+` a,`+events+` b WHERE h.singleton=1 AND a.event_id=? AND b.event_id=? AND a.entry_no IS NOT NULL AND b.entry_no IS NOT NULL`, item.ID, rev, item.Role, item.Tool, item.Status, item.Hidden, item.Summary, item.First, item.Last)
	} else {
		res, err = journal.tx.ExecContext(journal.ctx, `UPDATE `+table+` SET last_seq=(SELECT seq FROM `+events+` WHERE event_id=? AND entry_no IS NOT NULL),source_rev=?,tool_name=nullif(?,''),status=nullif(?,''),fold_flags=?,summary=? WHERE `+journal.windowScope()+` AND item_id=? AND role=? AND first_seq=(SELECT seq FROM `+events+` WHERE event_id=?)`, item.Last, rev, item.Tool, item.Status, item.Hidden, item.Summary, item.ID, item.Role, item.First)
	}
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil || n != 1 {
		return errors.Join(ErrContentIntegrity, err)
	}
	if create && item.Role == "user" {
		_, err = journal.tx.ExecContext(journal.ctx, `UPDATE `+table+` AS candidate SET opens_turn=1 WHERE `+journal.windowScope()+` AND item_id=? AND EXISTS (
			SELECT 1 FROM `+events+` message JOIN `+events+` start ON start.entry_no=message.parent_no
			WHERE message.seq=first_seq AND message.kind='user_message' AND start.kind='turn_marker' AND start.turn_marker='started'
			AND start.turn_id=message.turn_id AND start.run_id=message.run_id)
			AND NOT EXISTS(SELECT 1 FROM `+table+` opening WHERE opening.generation=candidate.generation AND opening.turn_id=candidate.turn_id AND opening.opens_turn=1)`, item.ID)
		if err != nil {
			return err
		}
	}
	next, err := journal.nodeMember(`item_id=?`, item.ID)
	if err != nil {
		return err
	}
	return journal.placeMember(previous, next, item.Nesting, create)
}

func (journal *Journal) StartReadGeneration() error {
	if journal.readOnly {
		return spi.ErrInvalidArgument
	}
	if _, err := journal.tx.ExecContext(journal.ctx, `DELETE FROM `+journal.database+`read_tool_calls`); err != nil {
		return err
	}
	if _, err := journal.tx.ExecContext(journal.ctx, `DELETE FROM `+journal.database+`read_items`); err != nil {
		return err
	}
	if _, err := journal.tx.ExecContext(journal.ctx, `DELETE FROM `+journal.database+`turn_control_sources`); err != nil {
		return err
	}
	if _, err := journal.tx.ExecContext(journal.ctx, `DELETE FROM `+journal.database+`read_text_ranges`); err != nil {
		return err
	}
	result, err := journal.tx.ExecContext(journal.ctx, `UPDATE `+journal.database+`floret_thread_header SET read_gen=read_gen+1,read_rev=0,pending_count=0,approval_count=0,summary_seq=NULL,summary_text=NULL WHERE singleton=1`)
	return oneNodeChanged(result, err)
}

func (journal *Journal) WindowSlots() (int, int, error) {
	var slots, hidden int
	err := journal.tx.QueryRowContext(journal.ctx, `SELECT (SELECT coalesce(max(position),-1)+1 FROM `+journal.database+`read_items WHERE `+journal.windowScope()+`),(SELECT count(*) FROM `+journal.database+`read_items WHERE `+journal.windowScope()+` AND fold_flags=1)`).Scan(&slots, &hidden)
	return slots, hidden, err
}

func (journal *Journal) WindowPosition(id string) (int, error) {
	var pos int
	err := journal.tx.QueryRowContext(journal.ctx, `SELECT position FROM `+journal.database+`read_items WHERE `+journal.windowScope()+` AND item_id=? AND fold_flags=0`, id).Scan(&pos)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, spi.ErrNotFound
	}
	return pos, err
}

type WindowRangeFilter struct {
	Kinds                 []string
	Turn, Run             string
	Exclude               uint32
	Settled, Intermediate bool
	ResponseDepth         int64
	Anchor, Start, End    int
}

func (journal *Journal) WindowRange(filter WindowRangeFilter, visit func(role, status string, facts uint32, count int) error) (first, last int, err error) {
	if len(filter.Kinds) == 0 || filter.Anchor < filter.Start || filter.Anchor >= filter.End || visit == nil {
		return 0, 0, spi.ErrInvalidArgument
	}
	scope := journal.windowScope() + " AND fold_flags=0"
	table := journal.database + "read_items"
	events := journal.database + "history_events"
	facts := `coalesce(json_extract(CAST(summary AS TEXT),'$.facts'),0)`
	eligible := `coalesce(turn_id,'')=? AND coalesce(run_id,'')=? AND role IN (` + strings.TrimSuffix(strings.Repeat("?,", len(filter.Kinds)), ",") + `) AND (` + facts + ` & ?)=0`
	args := []any{filter.Turn, filter.Run}
	for _, kind := range filter.Kinds {
		args = append(args, kind)
	}
	args = append(args, filter.Exclude)
	if filter.Settled {
		eligible += ` AND (role!='tool' OR coalesce(status,'') IN ('success','error','declined','canceled','unknown'))`
	}
	if filter.Intermediate {
		eligible += ` AND (role!='assistant' OR (coalesce(json_extract(CAST(summary AS TEXT),'$.response'),0)=1 AND (SELECT path_depth FROM ` + events + ` WHERE seq=first_seq)<?))`
		args = append(args, filter.ResponseDepth)
	}
	bound := func(start, end int, op string, missing int) (int, error) {
		var v sql.NullInt64
		query := `SELECT ` + op + `(position) FROM ` + table + ` WHERE ` + scope + ` AND position>=? AND position<=? AND NOT (` + eligible + `)`
		err := journal.tx.QueryRowContext(journal.ctx, query, append([]any{start, end}, args...)...).Scan(&v)
		if !v.Valid {
			return missing, err
		}
		return int(v.Int64), err
	}
	before, err := bound(filter.Start, filter.Anchor, "max", filter.Start-1)
	if err != nil {
		return 0, 0, err
	}
	after, err := bound(filter.Anchor, filter.End-1, "min", filter.End)
	if err != nil {
		return 0, 0, err
	}
	if before == filter.Anchor || after == filter.Anchor {
		return 0, 0, spi.ErrNotFound
	}
	rows, err := journal.tx.QueryContext(journal.ctx, `SELECT role,coalesce(status,''),`+facts+`,count(*),min(position),max(position) FROM `+table+` WHERE `+scope+` AND position>? AND position<? GROUP BY 1,2,3`, before, after)
	if err != nil {
		return 0, 0, err
	}
	defer rows.Close()
	first, last = after, before
	for rows.Next() {
		var role, status string
		var mask uint32
		var count, lo, hi int
		if err := rows.Scan(&role, &status, &mask, &count, &lo, &hi); err != nil {
			return 0, 0, err
		}
		first, last = min(first, lo), max(last, hi)
		if err := visit(role, status, mask, count); err != nil {
			return 0, 0, err
		}
	}
	return first, last, rows.Err()
}

func (journal *Journal) HiddenBefore(slot int) (int, error) {
	var count int
	err := journal.tx.QueryRowContext(journal.ctx, `SELECT count(*) FROM `+journal.database+`read_items WHERE `+journal.windowScope()+` AND fold_flags=1 AND position<?`, slot).Scan(&count)
	return count, err
}

func (journal *Journal) WindowItems(first, limit int, visit func(WindowItem) error) error {
	return journal.scanWindowItems("position>=? ORDER BY position LIMIT ?", visit, first, limit)
}

func (journal *Journal) SelectedWindowItem(id string) (WindowItem, error) {
	var found WindowItem
	err := journal.scanWindowItems("i.item_id=?", func(row WindowItem) error { found = row; return nil }, id)
	if err == nil && found.ID == "" {
		return WindowItem{}, spi.ErrNotFound
	}
	return found, err
}

func (journal *Journal) scanWindowItems(filter string, visit func(WindowItem) error, args ...any) error {
	events := journal.database + "history_events"
	rows, err := journal.tx.QueryContext(journal.ctx, `SELECT i.item_id,i.position,a.event_id,b.event_id,a.path_depth,coalesce(a.turn_id,''),coalesce(a.run_id,''),i.role,coalesce(i.tool_name,''),coalesce(i.status,''),i.summary FROM `+journal.database+`read_items i JOIN `+events+` a ON a.seq=i.first_seq JOIN `+events+` b ON b.seq=i.last_seq WHERE `+journal.windowScope()+` AND fold_flags=0 AND `+filter, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var item WindowItem
		if err := rows.Scan(&item.ID, &item.Position, &item.First, &item.Last, &item.Depth, &item.Turn, &item.Run, &item.Role, &item.Tool, &item.Status, &item.Summary); err != nil {
			return err
		}
		if err := visit(item); err != nil {
			return err
		}
	}
	return rows.Err()
}
