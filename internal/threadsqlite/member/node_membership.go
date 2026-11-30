package member

import (
	"database/sql"
	"errors"
	"strings"
)

const StandaloneToolNesting = 3

type nodeMember struct {
	id, parent, turn, run, role, status string
	position, nesting                   int
	first, last, at                     int64
	hidden                              bool
}

func (node nodeMember) toolCounts() (tools, failed int) {
	if node.role == "tool" {
		tools = 1
		if node.status == "error" {
			failed = 1
		}
	}
	return tools, failed
}

func (journal *Journal) nodeMember(condition string, value any) (node nodeMember, err error) {
	err = journal.tx.QueryRowContext(journal.ctx, `SELECT item_id,parent_key,coalesce(turn_id,''),coalesce(run_id,''),role,coalesce(status,''),position,nesting,first_seq,last_seq,at_ns,fold_flags FROM `+journal.database+`read_items WHERE `+journal.windowScope()+` AND `+condition, value).Scan(&node.id, &node.parent, &node.turn, &node.run, &node.role, &node.status, &node.position, &node.nesting, &node.first, &node.last, &node.at, &node.hidden)
	return node, err
}

func (journal *Journal) container(key string) (parent string, first, last int, err error) {
	kind, id, ok := strings.Cut(key, ":")
	if !ok || (kind != "span" && kind != "sequence") || id == "" {
		return "", 0, 0, ErrContentIntegrity
	}
	err = journal.tx.QueryRowContext(journal.ctx, `SELECT parent_key,position,end_position FROM `+journal.database+`read_items WHERE `+journal.nodeScope()+` AND node_kind=? AND item_id=?`, kind, id).Scan(&parent, &first, &last)
	return parent, first, last, err
}

func (journal *Journal) processKey(parent string) (string, error) {
	if strings.HasPrefix(parent, "sequence:") {
		process, _, _, err := journal.container(parent)
		return process, err
	}
	return parent, nil
}

func (journal *Journal) setParent(node nodeMember, parent string) error {
	result, err := journal.tx.ExecContext(journal.ctx, `UPDATE `+journal.database+`read_items SET parent_key=?,nesting=? WHERE `+journal.windowScope()+` AND item_id=?`, parent, node.nesting, node.id)
	return oneNodeChanged(result, err)
}

func oneNodeChanged(result sql.Result, err error) error {
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err != nil || count != 1 {
		return errors.Join(ErrContentIntegrity, err)
	}
	return nil
}

func (journal *Journal) startContainer(kind, parent string, first nodeMember) (string, error) {
	tools, failed := first.toolCounts()
	result, err := journal.tx.ExecContext(journal.ctx, `INSERT INTO `+journal.database+`read_items(generation,view_kind,node_kind,parent_key,item_id,position,end_position,first_seq,last_seq,source_rev,turn_id,run_id,at_ns,fold_flags,tool_count,failure_count,summary) SELECT read_gen,'node',?,?,?,?,?,?,?,?,?,?,?,0,?,?,x'7b7d' FROM `+journal.database+`floret_thread_header WHERE singleton=1`, kind, parent, first.id, first.position, first.position, first.first, first.last, journal.revision, first.turn, first.run, first.at, tools, failed)
	return kind + ":" + first.id, oneNodeChanged(result, err)
}

func (journal *Journal) adjustContainer(key string, node nodeMember, tools, failed int) error {
	kind, id, _ := strings.Cut(key, ":")
	result, err := journal.tx.ExecContext(journal.ctx, `UPDATE `+journal.database+`read_items SET tool_count=tool_count+?,failure_count=failure_count+?,end_position=max(end_position,?),last_seq=max(last_seq,?),source_rev=? WHERE `+journal.nodeScope()+` AND node_kind=? AND item_id=?`, tools, failed, node.position, node.last, journal.revision, kind, id)
	return oneNodeChanged(result, err)
}

func (journal *Journal) appendNode(node nodeMember) error {
	if node.hidden {
		return journal.setParent(node, "reserved")
	}
	if node.nesting == 0 || node.nesting == StandaloneToolNesting {
		return journal.setParent(node, "")
	}
	prior, err := journal.nodeMember(`position=?`, node.position-1)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	start := prior.nesting == 0 || prior.nesting == StandaloneToolNesting || prior.turn != node.turn || prior.run != node.run || prior.hidden
	if !start && prior.first < node.first {
		err := journal.tx.QueryRowContext(journal.ctx, `SELECT EXISTS(SELECT 1 FROM `+journal.database+`read_items WHERE `+journal.nodeScope()+` AND node_kind IN ('compaction','receipt') AND first_seq>? AND first_seq<?)`, prior.first, node.first).Scan(&start)
		if err != nil {
			return err
		}
	}
	if start {
		parent, err := journal.startContainer("span", "segments", node)
		if err != nil {
			return err
		}
		return journal.setParent(node, parent)
	}
	process, err := journal.processKey(prior.parent)
	if err != nil {
		return err
	}
	tools, failed := node.toolCounts()
	if err := journal.adjustContainer(process, node, tools, failed); err != nil {
		return err
	}
	if (prior.nesting != 2 && prior.role != "thinking") || (node.nesting != 2 && node.role != "thinking") {
		return journal.setParent(node, process)
	}
	sequence := prior.parent
	if sequence == process {
		if prior.role == "thinking" && node.role == "thinking" {
			return journal.setParent(node, process)
		}
		first := prior
		for first.role == "thinking" && first.position > 0 {
			leading, err := journal.nodeMember(`position=?`, first.position-1)
			if err != nil {
				return err
			}
			if leading.parent != process || leading.role != "thinking" {
				break
			}
			first = leading
		}
		sequence, err = journal.startContainer("sequence", process, first)
		if err != nil {
			return err
		}
		result, err := journal.tx.ExecContext(journal.ctx, `UPDATE `+journal.database+`read_items SET parent_key=? WHERE `+journal.windowScope()+` AND parent_key=? AND position BETWEEN ? AND ?`, sequence, process, first.position, prior.position)
		if err != nil {
			return err
		}
		count, err := result.RowsAffected()
		if err != nil || count != int64(prior.position-first.position+1) {
			return errors.Join(ErrContentIntegrity, err)
		}
		if prior.position != first.position {
			if err := journal.adjustContainer(sequence, prior, 0, 0); err != nil {
				return err
			}
		}
	}
	if err := journal.adjustContainer(sequence, node, tools, failed); err != nil {
		return err
	}
	return journal.setParent(node, sequence)
}

func (journal *Journal) placeMember(prior, node nodeMember, nesting int, create bool) error {
	if node.turn == "" || node.run == "" || node.hidden {
		nesting = 0
	}
	node.nesting = nesting
	if err := journal.updateTurnOutline(prior, node); err != nil {
		return err
	}
	if create {
		return journal.appendNode(node)
	}
	if prior.nesting != nesting || node.hidden != prior.hidden {
		return journal.repartition(node)
	}
	if nesting == 0 || nesting == StandaloneToolNesting {
		return nil
	}
	_, before := prior.toolCounts()
	_, after := node.toolCounts()
	if err := journal.adjustContainer(node.parent, node, 0, after-before); err != nil {
		return err
	}
	if strings.HasPrefix(node.parent, "sequence:") {
		process, err := journal.processKey(node.parent)
		if err != nil {
			return err
		}
		return journal.adjustContainer(process, node, 0, after-before)
	}
	return nil
}

func (journal *Journal) repartition(node nodeMember) error {
	first, last := node.position, node.position
	for _, position := range []int{node.position - 1, node.position, node.position + 1} {
		neighbor, err := journal.nodeMember(`position=?`, position)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return err
		}
		if neighbor.parent == "" || neighbor.parent == "reserved" || neighbor.turn != node.turn || neighbor.run != node.run {
			continue
		}
		process, err := journal.processKey(neighbor.parent)
		if err != nil {
			return err
		}
		_, start, end, err := journal.container(process)
		if err != nil {
			return err
		}
		first, last = min(first, start), max(last, end)
	}
	if _, err := journal.tx.ExecContext(journal.ctx, `DELETE FROM `+journal.database+`read_items WHERE `+journal.nodeScope()+` AND node_kind IN ('span','sequence') AND position BETWEEN ? AND ?`, first, last); err != nil {
		return err
	}
	for position := first; position <= last; position++ {
		current, err := journal.nodeMember(`position=?`, position)
		if err != nil {
			return err
		}
		if position == node.position {
			current.nesting = node.nesting
		}
		if err := journal.appendNode(current); err != nil {
			return err
		}
	}
	return nil
}

func (journal *Journal) MarkPendingResponse(id string) error {
	if journal.readOnly {
		return ErrContentIntegrity
	}
	_, err := journal.tx.ExecContext(journal.ctx, `UPDATE `+journal.database+`read_items SET pending_response=1 WHERE `+journal.windowScope()+` AND item_id=? AND nesting=0 AND role='assistant'`, id)
	return err
}

func (journal *Journal) MarkFinalResponse(content, reasoning, turn, run string, depth int64, previous int) (int, error) {
	if journal.readOnly || content == "" || depth < 1 {
		return 0, ErrContentIntegrity
	}
	revision, err := journal.writeRevision()
	if err != nil {
		return 0, err
	}
	var position int
	query := `UPDATE ` + journal.database + `read_items SET final_depth=?,source_rev=? WHERE ` + journal.windowScope() + ` AND item_id=? AND role='assistant' AND turn_id=? AND run_id=? AND pending_response=1 AND nesting=0 AND position>=?`
	args := []any{depth, revision, content, turn, run, previous}
	if reasoning != "" {
		query += ` AND position>(SELECT position FROM ` + journal.database + `read_items WHERE ` + journal.windowScope() + ` AND item_id=? AND role='thinking')`
		args = append(args, reasoning)
	}
	err = journal.tx.QueryRowContext(journal.ctx, query+` RETURNING position`, args...).Scan(&position)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, ErrContentIntegrity
	}
	if err != nil {
		return 0, err
	}
	table := journal.database + "read_items"
	result, err := journal.tx.ExecContext(journal.ctx, `UPDATE `+table+` AS outline SET source_rev=?,fold_flags=NOT EXISTS(
		SELECT 1 FROM `+table+` child WHERE child.generation=outline.generation AND child.view_kind='node'
		AND child.page_parent='process:'||outline.item_id AND child.fold_flags=0)
		WHERE `+journal.nodeScope()+` AND node_kind='process' AND item_id=?`, revision, turn)
	return position, oneNodeChanged(result, err)
}

func (journal *Journal) ConfirmPendingResponses(turn, run string) error {
	if journal.readOnly {
		return ErrContentIntegrity
	}
	rows, err := journal.tx.QueryContext(journal.ctx, `SELECT item_id FROM `+journal.database+`read_items WHERE `+journal.windowScope()+` AND turn_id=? AND run_id=? AND pending_response=1 ORDER BY position`, turn, run)
	if err != nil {
		return err
	}
	var pending []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return err
		}
		pending = append(pending, id)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	if len(pending) == 0 {
		return nil
	}
	revision, err := journal.writeRevision()
	if err != nil {
		return err
	}
	for _, id := range pending {
		node, err := journal.nodeMember(`item_id=?`, id)
		if err != nil {
			return err
		}
		if node.parent != "" || node.nesting != 0 || node.hidden {
			return ErrContentIntegrity
		}
		prior := node
		node.nesting = 1
		if err := journal.updateTurnOutline(prior, node); err != nil {
			return err
		}
		next, err := journal.nodeMember(`position=?`, node.position+1)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if next.nesting > 0 && next.turn == node.turn && next.run == node.run {
			err = journal.repartition(node)
		} else {
			err = journal.appendNode(node)
		}
		if err != nil {
			return err
		}
		result, err := journal.tx.ExecContext(journal.ctx, `UPDATE `+journal.database+`read_items SET source_rev=?,pending_response=0 WHERE `+journal.windowScope()+` AND item_id=? AND pending_response=1`, revision, id)
		if err := oneNodeChanged(result, err); err != nil {
			return err
		}
	}
	return nil
}
