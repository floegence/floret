package member

import (
	"database/sql"
	"errors"
	"slices"
	"strings"

	"github.com/floegence/floret/v7/storage/spi"
)

type NodeKey struct {
	Kind string
	ID   string
}

type NodeVersion struct {
	Parent               NodeKey
	Generation, Revision int64
}

func (journal *Journal) VerifyNodeVersion(key NodeKey, version NodeVersion) error {
	if !key.valid() || version.Generation < 1 || version.Revision < 1 {
		return spi.ErrInvalidArgument
	}
	parent, err := version.Parent.parentKey()
	if err != nil {
		return err
	}
	generation, err := journal.ReadingGeneration()
	if err != nil {
		return err
	}
	if generation != version.Generation {
		return spi.ErrConflict
	}
	var revision int64
	err = journal.tx.QueryRowContext(journal.ctx, `SELECT source_rev FROM `+journal.database+`read_items WHERE generation=? AND view_kind='node' AND node_kind=? AND item_id=? AND page_parent=? AND fold_flags=0`, generation, key.Kind, key.ID, parent).Scan(&revision)
	if errors.Is(err, sql.ErrNoRows) || err == nil && revision != version.Revision {
		return spi.ErrNotFound
	}
	return err
}

func (key NodeKey) valid() bool {
	return key.ID != "" && (key.Kind == "item" || key.Kind == "process" || key.Kind == "sequence" || key.Kind == "compaction" || key.Kind == "receipt")
}

func (key NodeKey) parentKey() (string, error) {
	if key == (NodeKey{}) {
		return "", nil
	}
	if key.ID == "" || (key.Kind != "process" && key.Kind != "sequence") {
		return "", spi.ErrInvalidArgument
	}
	return key.Kind + ":" + key.ID, nil
}

type ReadingNode struct {
	NodeKey
	Position, FirstSeq, LastSeq, Revision, At int64
	FinalDepth                                int64
	Role, Turn, Run, Tool, Status             string
	ToolCount, FailureCount                   int
	Summary                                   []byte
	TextHead                                  []byte
}

func (journal *Journal) ReadingGeneration() (int64, error) {
	var generation int64
	var valid bool
	err := journal.tx.QueryRowContext(journal.ctx, `SELECT read_gen,window_valid AND `+journal.readingVersionReady()+` AND read_rev>0 AND read_leaf_seq IS leaf_seq FROM `+journal.database+`floret_thread_header WHERE singleton=1`).Scan(&generation, &valid)
	if err != nil {
		return 0, err
	}
	if !valid {
		return 0, ErrContentIntegrity
	}
	return generation, nil
}

func (journal *Journal) NodeAncestors(key NodeKey) ([]NodeKey, error) {
	if !key.valid() {
		return nil, spi.ErrInvalidArgument
	}
	var ancestors []NodeKey
	for {
		var parent string
		err := journal.tx.QueryRowContext(journal.ctx, `SELECT page_parent FROM `+journal.database+`read_items WHERE `+journal.nodeScope()+` AND node_kind=? AND item_id=? AND fold_flags=0`, key.Kind, key.ID).Scan(&parent)
		if errors.Is(err, sql.ErrNoRows) {
			if len(ancestors) == 0 {
				return nil, spi.ErrNotFound
			}
			return nil, ErrContentIntegrity
		}
		if err != nil {
			return nil, err
		}
		if parent == "" {
			slices.Reverse(ancestors)
			return ancestors, nil
		}
		kind, id, ok := strings.Cut(parent, ":")
		if !ok || id == "" || key.Kind == "process" || kind != "process" && (kind != "sequence" || key.Kind != "item") {
			return nil, ErrContentIntegrity
		}
		key = NodeKey{kind, id}
		ancestors = append(ancestors, key)
	}
}

func (journal *Journal) PageSources(nodes []ReadingNode) (map[int64]EntryEvent, error) {
	if len(nodes) > 40 {
		return nil, spi.ErrInvalidArgument
	}
	var positions []int64
	for _, node := range nodes {
		if node.Kind == "item" && node.Role != "tool" && node.TextHead == nil {
			positions = append(positions, node.FirstSeq)
		}
	}
	if len(positions) == 0 {
		return nil, nil
	}
	slices.Sort(positions)
	positions = slices.Compact(positions)
	args := make([]any, len(positions))
	for index, position := range positions {
		args[index] = position
	}
	rows, err := journal.tx.QueryContext(journal.ctx, `SELECT seq,event_id,kind,entry_no,path_depth,at_ns,coalesce(turn_id,''),coalesce(run_id,''),payload,schema_ver FROM `+journal.database+`history_events WHERE entry_no IS NOT NULL AND seq IN (`+strings.TrimSuffix(strings.Repeat("?,", len(args)), ",")+`)`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	entries := make(map[int64]EntryEvent, len(args))
	for rows.Next() {
		var seq int64
		var version int
		var event EntryEvent
		if err := rows.Scan(&seq, &event.ID, &event.Kind, &event.Number, &event.Depth, &event.At, &event.Turn, &event.Run, &event.Payload, &version); err != nil {
			return nil, err
		}
		if version != 1 {
			return nil, ErrContentIntegrity
		}
		entries[seq] = event
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(entries) != len(args) {
		return nil, ErrContentIntegrity
	}
	return entries, nil
}

func (journal *Journal) LastToolPreviewBoundary(parent NodeKey, receipts bool) (key NodeKey, err error) {
	parentID, err := parent.parentKey()
	if err != nil {
		return key, err
	}
	where := ` WHERE ` + journal.nodeScope() + ` AND page_parent=? AND fold_flags=0 AND (node_kind!='compaction' OR status IS NOT 'noop')`
	index := "read_visible_siblings"
	if !receipts {
		where += ` AND node_kind!='receipt'`
		index = "read_without_receipts"
	}
	err = journal.tx.QueryRowContext(journal.ctx, `SELECT node_kind,item_id FROM `+journal.database+`read_items INDEXED BY `+index+where+` ORDER BY first_seq DESC,position DESC,node_kind DESC,item_id DESC LIMIT 1`, parentID).Scan(&key.Kind, &key.ID)
	return key, err
}

func (journal *Journal) SequenceToolHeading(turn, run, id string) (group string, tool ReadingNode, err error) {
	var parent string
	err = journal.tx.QueryRowContext(journal.ctx, `SELECT page_parent,tool_name,status,summary FROM `+journal.database+`read_items WHERE `+journal.nodeScope()+` AND node_kind='item' AND item_id=? AND role='tool' AND turn_id=? AND run_id=? AND fold_flags=0`, id, turn, run).Scan(&parent, &tool.Tool, &tool.Status, &tool.Summary)
	if errors.Is(err, sql.ErrNoRows) {
		return "", tool, nil
	}
	if memberGroup, grouped := strings.CutPrefix(parent, "sequence:"); grouped {
		group = memberGroup
	}
	tool.NodeKey = NodeKey{Kind: "item", ID: id}
	return group, tool, err
}

type SequenceCall struct {
	Item               string
	Started, Completed int64
}

func (journal *Journal) CurrentSequenceCalls(turn, run string) ([]SequenceCall, error) {
	table := journal.database + "read_items"
	generation := `(SELECT read_gen FROM ` + journal.database + `floret_thread_header WHERE singleton=1)`
	query := `WITH calls AS (
		SELECT first_seq,at_ns,completed_ns,turn_id,run_id,tool_name,summary FROM ` + table + ` INDEXED BY read_completed WHERE generation=` + generation + ` AND view_kind='tool' AND completed_ns IS NULL AND turn_id=? AND run_id=?
		UNION ALL SELECT * FROM (SELECT first_seq,at_ns,completed_ns,turn_id,run_id,tool_name,summary FROM ` + table + ` INDEXED BY read_completed WHERE generation=` + generation + ` AND view_kind='tool' AND completed_ns IS NOT NULL ORDER BY completed_ns DESC LIMIT 1)
	) SELECT links.item_id,calls.at_ns,coalesce(calls.completed_ns,0) FROM calls JOIN ` + journal.database + `read_tool_calls links ON links.turn_id=calls.turn_id AND links.run_id=calls.run_id AND links.tool_name=calls.tool_name AND links.call_id=json_extract(CAST(calls.summary AS TEXT),'$.call') WHERE calls.turn_id=? AND calls.run_id=? ORDER BY calls.completed_ns IS NULL DESC,calls.first_seq DESC`
	rows, err := journal.tx.QueryContext(journal.ctx, query, turn, run, turn, run)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var calls []SequenceCall
	for rows.Next() {
		var call SequenceCall
		if err := rows.Scan(&call.Item, &call.Started, &call.Completed); err != nil {
			return nil, err
		}
		calls = append(calls, call)
	}
	return calls, rows.Err()
}

func (journal *Journal) NodePage(parent NodeKey, anchor *NodeKey, inclusive, before bool, limit int, receipts bool) ([]ReadingNode, bool, error) {
	if limit < 1 || limit > 40 || inclusive && anchor == nil {
		return nil, false, spi.ErrInvalidArgument
	}
	parentID, err := parent.parentKey()
	if err != nil {
		return nil, false, err
	}
	table := journal.database + "read_items"
	where := ` WHERE ` + journal.nodeScope()
	if parentID != "" {
		var valid bool
		err := journal.tx.QueryRowContext(journal.ctx, `SELECT EXISTS(SELECT 1 FROM `+table+where+` AND node_kind=? AND item_id=? AND fold_flags=0)`, parent.Kind, parent.ID).Scan(&valid)
		if err != nil {
			return nil, false, err
		}
		if !valid {
			return nil, false, spi.ErrNotFound
		}
	}
	where += ` AND page_parent=? AND fold_flags=0`
	index := `read_visible_siblings`
	if !receipts {
		where += ` AND node_kind!='receipt'`
		index = `read_without_receipts`
	}
	args := []any{parentID}
	order, comparison := `first_seq,position,node_kind,item_id`, `>`
	if before {
		order, comparison = `first_seq DESC,position DESC,node_kind DESC,item_id DESC`, `<`
	}
	if anchor != nil {
		if !anchor.valid() {
			return nil, false, spi.ErrInvalidArgument
		}
		var position, seq int64
		err := journal.tx.QueryRowContext(journal.ctx, `SELECT first_seq,position FROM `+table+where+` AND node_kind=? AND item_id=?`, parentID, anchor.Kind, anchor.ID).Scan(&seq, &position)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, false, spi.ErrConflict
		}
		if err != nil {
			return nil, false, err
		}
		if inclusive {
			comparison += `=`
		}
		where += ` AND (first_seq,position,node_kind,item_id)` + comparison + `(?,?,?,?)`
		args = append(args, seq, position, anchor.Kind, anchor.ID)
	}
	seek := ` FROM ` + table + ` INDEXED BY ` + index + where + ` ORDER BY ` + order + ` LIMIT ?`
	costs, err := journal.tx.QueryContext(journal.ctx, `SELECT page_cost`+seek, append(args, limit+1)...)
	if err != nil {
		return nil, false, err
	}
	const bodyBudget = 52 << 10
	count, used, more := 0, 0, false
	for costs.Next() {
		var cost int
		if err := costs.Scan(&cost); err != nil {
			return nil, false, errors.Join(err, costs.Close())
		}
		if count == limit || count > 0 && used+cost > bodyBudget {
			more = true
			break
		}
		used += cost
		count++
	}
	if err := errors.Join(costs.Err(), costs.Close()); err != nil || count == 0 {
		return nil, false, err
	}
	rows, err := journal.tx.QueryContext(journal.ctx, `SELECT node_kind,item_id,position,first_seq,last_seq,source_rev,at_ns,coalesce(role,''),coalesce(turn_id,''),coalesce(run_id,''),coalesce(tool_name,''),coalesce(status,''),tool_count,failure_count,coalesce(final_depth,0),summary,reading_text`+seek, append(args, count)...)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	nodes := make([]ReadingNode, 0, count)
	for rows.Next() {
		var node ReadingNode
		if err := rows.Scan(&node.Kind, &node.ID, &node.Position, &node.FirstSeq, &node.LastSeq, &node.Revision, &node.At, &node.Role, &node.Turn, &node.Run, &node.Tool, &node.Status, &node.ToolCount, &node.FailureCount, &node.FinalDepth, &node.Summary, &node.TextHead); err != nil {
			return nil, false, err
		}
		nodes = append(nodes, node)
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	if before {
		slices.Reverse(nodes)
	}
	return nodes, more, nil
}
