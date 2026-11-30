package member

func (node nodeMember) outlineCounts() (members, tools, failed int) {
	if node.turn == "" || node.run == "" || node.hidden {
		return 0, 0, 0
	}
	if node.nesting > 0 {
		members = 1
	}
	tools, failed = node.toolCounts()
	return members, tools, failed
}

func (journal *Journal) updateTurnOutline(prior, node nodeMember) error {
	oldMembers, oldTools, oldFailed := prior.outlineCounts()
	members, tools, failed := node.outlineCounts()
	if members == 0 && tools == 0 && oldMembers == 0 && oldTools == 0 {
		return nil
	}
	table := journal.database + "read_items"
	if _, err := journal.tx.ExecContext(journal.ctx, `INSERT INTO `+table+`
		(generation,view_kind,node_kind,item_id,position,end_position,first_seq,last_seq,source_rev,turn_id,run_id,at_ns,fold_flags,summary)
		SELECT read_gen,'node','process',?,?,?,?,?,?,?,?,?,1,x'7b7d' FROM `+journal.database+`floret_thread_header WHERE singleton=1
		ON CONFLICT(generation,view_kind,node_kind,item_id) DO NOTHING`, node.turn, node.position, node.position, node.first, node.last, journal.revision, node.turn, node.run, node.at); err != nil {
		return err
	}
	delta := members - oldMembers
	result, err := journal.tx.ExecContext(journal.ctx, `UPDATE `+table+` SET
		member_count=member_count+?,fold_flags=(member_count+?=0),tool_count=tool_count+?,failure_count=failure_count+?,
		at_ns=CASE WHEN first_seq>? THEN ? ELSE at_ns END,first_seq=min(first_seq,?),position=min(position,?),
		end_position=max(end_position,?),last_seq=max(last_seq,?),source_rev=?
		WHERE `+journal.nodeScope()+` AND node_kind='process' AND item_id=?`, delta, delta, tools-oldTools, failed-oldFailed, node.first, node.at, node.first, node.position, node.position, node.last, journal.revision, node.turn)
	return oneNodeChanged(result, err)
}
