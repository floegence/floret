package member

import (
	"database/sql"
	"errors"

	"github.com/floegence/floret/v7/storage/spi"
)

type ToolCallLink struct {
	Item, Turn, Run, Tool, Call string
	Position                    int64
	Facets                      []byte
}

type ToolTargetLink struct {
	Kind     string `json:"kind"`
	Resource string `json:"resource_ref"`
}

func (journal *Journal) PutToolLinks(call ToolCallLink, targets []ToolTargetLink) error {
	if journal.readOnly || call.Item == "" || call.Turn == "" || call.Run == "" || call.Tool == "" || call.Call == "" || call.Position < 1 || len(call.Facets) == 0 {
		return spi.ErrInvalidArgument
	}
	if _, err := journal.tx.ExecContext(journal.ctx, `INSERT INTO `+journal.database+`read_tool_calls(item_id,turn_id,run_id,tool_name,call_id,position,facets) VALUES(?,?,?,?,?,?,?) ON CONFLICT(item_id) DO UPDATE SET tool_name=excluded.tool_name,facets=excluded.facets`, call.Item, call.Turn, call.Run, call.Tool, call.Call, call.Position, call.Facets); err != nil {
		return err
	}
	if _, err := journal.tx.ExecContext(journal.ctx, `DELETE FROM `+journal.database+`read_tool_targets WHERE item_id=?`, call.Item); err != nil {
		return err
	}
	for _, target := range targets {
		if target.Resource == "" || target.Kind == "" {
			continue
		}
		if _, err := journal.tx.ExecContext(journal.ctx, `INSERT INTO `+journal.database+`read_tool_targets(item_id,turn_id,tool_name,kind,resource,position) VALUES(?,?,?,?,?,?) ON CONFLICT(item_id,kind,resource) DO NOTHING`, call.Item, call.Turn, call.Tool, target.Kind, target.Resource, call.Position); err != nil {
			return err
		}
	}
	return nil
}

func (journal *Journal) ToolCallLinks(turn, run, tool, call string) ([]ToolCallLink, error) {
	query := `SELECT item_id,run_id,position,facets FROM ` + journal.database + `read_tool_calls WHERE turn_id=? AND call_id=? AND tool_name=?`
	args := []any{turn, call, tool}
	if run != "" {
		query += ` AND run_id=?`
		args = append(args, run)
	}
	rows, err := journal.tx.QueryContext(journal.ctx, query+` LIMIT 2`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []ToolCallLink
	for rows.Next() {
		link := ToolCallLink{Turn: turn, Tool: tool, Call: call}
		if err := rows.Scan(&link.Item, &link.Run, &link.Position, &link.Facets); err != nil {
			return nil, err
		}
		result = append(result, link)
	}
	return result, rows.Err()
}

func (journal *Journal) LatestToolTarget(turn, tool, kind, resource string) (int64, error) {
	var position int64
	err := journal.tx.QueryRowContext(journal.ctx, `SELECT position FROM `+journal.database+`read_tool_targets WHERE turn_id=? AND kind=? AND resource=? AND tool_name=? ORDER BY position DESC LIMIT 1`, turn, kind, resource, tool).Scan(&position)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return position, err
}
