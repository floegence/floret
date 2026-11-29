//go:build floret_layout_cutover

package member

func (journal *Journal) StageBranchAncestors() error {
	rows, err := journal.tx.QueryContext(journal.ctx, `SELECT entry_no,parent_no,path_depth FROM `+journal.database+`history_events WHERE entry_no IS NOT NULL AND (parent_no IS NULL OR parent_no != entry_no-1) AND parent_no IS NOT NULL ORDER BY entry_no`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var number, parent, depth int64
		if err := rows.Scan(&number, &parent, &depth); err != nil {
			return err
		}
		if err := journal.recordBranchLinks(number, branchPosition{parent, depth - 1}); err != nil {
			return err
		}
	}
	return rows.Err()
}
