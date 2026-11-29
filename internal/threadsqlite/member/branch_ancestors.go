package member

import (
	"database/sql"
	"encoding/binary"
	"errors"
)

type branchPosition struct {
	number, depth int64
}

func (journal *Journal) branchLinks(position branchPosition, after int64) ([]branchPosition, error) {
	var edge branchPosition
	var parent sql.NullInt64
	var raw []byte
	err := journal.tx.QueryRowContext(journal.ctx, `SELECT e.entry_no,e.path_depth,e.parent_no,b.jumps FROM `+journal.database+`history_events e LEFT JOIN `+journal.database+`branch_ancestors b ON b.entry_no=e.entry_no WHERE e.entry_no IS NOT NULL AND (e.parent_no IS NULL OR e.parent_no != e.entry_no-1) AND e.entry_no>? AND e.entry_no<=? ORDER BY e.entry_no DESC LIMIT 1`, after, position.number).Scan(&edge.number, &edge.depth, &parent, &raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if edge.depth != position.depth-(position.number-edge.number) {
		return nil, ErrContentIntegrity
	}
	if !parent.Valid && edge.depth == 1 && raw == nil {
		return nil, nil
	}
	if !parent.Valid || len(raw) < 16 || len(raw) > 63*16 || len(raw)%16 != 0 {
		return nil, ErrContentIntegrity
	}
	links := make([]branchPosition, 0, len(raw)/16)
	previous := edge
	for len(raw) > 0 {
		link := branchPosition{int64(binary.BigEndian.Uint64(raw)), int64(binary.BigEndian.Uint64(raw[8:]))}
		if link.number < 0 || link.depth < 1 || link.number >= previous.number || link.depth >= previous.depth || len(links) == 0 && (link.number != parent.Int64 || link.depth != edge.depth-1) {
			return nil, ErrContentIntegrity
		}
		links = append(links, link)
		previous, raw = link, raw[16:]
	}
	return links, nil
}

func (journal *Journal) recordBranchLinks(number int64, parent branchPosition) error {
	position := parent
	var raw []byte
	for level := 0; ; level++ {
		raw = binary.BigEndian.AppendUint64(raw, uint64(position.number))
		raw = binary.BigEndian.AppendUint64(raw, uint64(position.depth))
		links, err := journal.branchLinks(position, -1)
		if err != nil {
			return err
		}
		if level >= len(links) {
			break
		}
		position = links[level]
	}
	_, err := journal.tx.ExecContext(journal.ctx, `INSERT INTO `+journal.database+`branch_ancestors(entry_no,jumps) VALUES(?,?)`, number, raw)
	return err
}
