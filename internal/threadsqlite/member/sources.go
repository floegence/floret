package member

import (
	"strconv"
	"strings"

	"github.com/floegence/floret/v7/storage/spi"
)

const (
	WindowTurn int64 = 1 << iota
	WindowGoal
	WindowContext
	WindowModel
	WindowInteraction
	WindowResponse
	WindowSummary
)

type SourceSelection struct {
	ControlKind, ControlKey string
	StartedOnly             bool
	Flag                    int64
	Turn, Run, Output, Call string
	Kinds                   []string
	Reverse                 bool
}

const queryInputKinds = `VALUES ('user_message'),('assistant_message'),('tool_call'),('tool_result'),('turn_marker'),('steering_applied')`

func (journal *Journal) VisitQueryInputs(first, last int64, visit func(EntryEvent) error) (int64, error) {
	if first < 0 || last < first || visit == nil {
		return 0, spi.ErrInvalidArgument
	}
	end := first + min(last-first, 4095)
	rows, err := journal.tx.QueryContext(journal.ctx, journal.entrySelect()+`item.entry_no BETWEEN ? AND ? AND (item.kind IN (`+queryInputKinds+`) OR (item.kind='custom' AND item.call_source IS NOT NULL)) ORDER BY item.entry_no LIMIT 128`, first, end)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	var count int
	for rows.Next() {
		event, err := journal.scanEntry(rows)
		if err != nil {
			return 0, err
		}
		if event.Depth != event.Number+1 {
			return 0, ErrContentIntegrity
		}
		if err := visit(event); err != nil {
			return 0, err
		}
		count++
		if count == 128 {
			return event.Number + 1, rows.Err()
		}
	}
	if err := rows.Err(); err != nil || end == last {
		return end + 1, err
	}
	events := journal.database + "history_events"
	var next int64
	err = journal.tx.QueryRowContext(journal.ctx, `WITH kinds(kind) AS (`+queryInputKinds+`),
		call_sources AS (SELECT entry_no FROM `+events+` INDEXED BY history_call_source WHERE call_source IS NOT NULL LIMIT 129),
		candidates(entry_no) AS (
			SELECT (SELECT item.entry_no FROM `+events+` item INDEXED BY history_kind_entry WHERE item.kind=kinds.kind AND item.entry_no BETWEEN ?1 AND ?2 ORDER BY item.entry_no LIMIT 1) FROM kinds
			UNION ALL
			SELECT CASE WHEN count(*)=129 THEN ?1 ELSE min(CASE WHEN entry_no BETWEEN ?1 AND ?2 THEN entry_no END) END FROM call_sources
		) SELECT coalesce(min(entry_no),?2+1) FROM candidates`, end+1, last).Scan(&next)
	return next, err
}

func (journal *Journal) Sources(input SourceSelection, through int, visit func(EntryEvent) (bool, error)) error {
	if through < 0 || visit == nil {
		return spi.ErrInvalidArgument
	}
	if input.ControlKind != "" {
		rows, err := journal.tx.QueryContext(journal.ctx, `SELECT entry_no FROM `+journal.database+`control_sources WHERE kind=? AND turn_id=? AND run_id=? AND source_key=? AND entry_no<=? ORDER BY entry_no`, input.ControlKind, input.Turn, input.Run, input.ControlKey, through)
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
			stop, err := visit(event)
			if err != nil || stop {
				return err
			}
		}
		return rows.Err()
	}
	where := []string{"item.entry_no<=?"}
	args := []any{through}
	if input.StartedOnly {
		where = append(where, `item.kind='turn_marker' AND item.turn_marker='started'`)
	}
	if input.Flag != 0 {
		switch input.Flag {
		case WindowTurn, WindowGoal, WindowContext, WindowModel, WindowInteraction, WindowResponse, WindowSummary:
		default:
			return spi.ErrInvalidArgument
		}
		where = append(where, "(item.view_flags & "+strconv.FormatInt(input.Flag, 10)+") != 0")
	}
	if input.Output != "" {
		where = append(where, "(item.content_source=? OR item.reasoning_source=?)")
		args = append(args, input.Output, input.Output)
	}
	if input.Call != "" {
		where = append(where, "item.call_source=?")
		args = append(args, input.Call)
	}
	if input.Turn != "" {
		where = append(where, "item.turn_id=?")
		args = append(args, input.Turn)
	}
	if input.Run != "" {
		where = append(where, "item.run_id=?")
		args = append(args, input.Run)
	}
	if len(input.Kinds) > 0 {
		where = append(where, "item.kind IN ("+strings.TrimSuffix(strings.Repeat("?,", len(input.Kinds)), ",")+")")
		for _, kind := range input.Kinds {
			args = append(args, kind)
		}
	}
	order := " ASC"
	if input.Reverse {
		order = " DESC"
	}
	rows, err := journal.tx.QueryContext(journal.ctx, journal.entrySelect()+strings.Join(where, " AND ")+" ORDER BY item.entry_no"+order, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		event, err := journal.scanEntry(rows)
		if err != nil {
			return err
		}
		stop, err := visit(event)
		if err != nil || stop {
			return err
		}
	}
	return rows.Err()
}

func (journal *Journal) AddControlSource(kind, turn, run, key string, number int64) error {
	if journal.readOnly {
		return spi.ErrInvalidArgument
	}
	_, err := journal.tx.ExecContext(journal.ctx, `INSERT INTO `+journal.database+`control_sources(kind,turn_id,run_id,source_key,entry_no) VALUES(?,?,?,?,?)`, kind, turn, run, key, number)
	return err
}
