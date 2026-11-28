package sessiontree

import (
	"sort"
	"strings"
	"time"

	"github.com/floegence/floret/v7/internal/controlstate"
)

type turnWaitInterval struct{ start, end time.Time }

type TurnWaits struct {
	pending   map[string]time.Time
	intervals []turnWaitInterval
}

func (waits *TurnWaits) Observe(entry Entry, at time.Time) {
	var key string
	switch entry.Type {
	case EntryInteractionAsked:
		key = strings.TrimPrefix(entry.ID, "interaction-requested:")
		if key == "" {
			key = entry.RequestKey
		}
	case EntryToolCall:
		if controlstate.Classify(entry.Message.ControlSignal) != controlstate.WaitingInput {
			return
		}
		key = entry.Message.ControlSignal.CallID
	case EntryToolResult:
		if entry.Message.ToolResult == nil || entry.Message.ToolResult.InputRequired == nil {
			return
		}
		key = ToolInputInteractionID(entry.ID)
	case EntryInteractionDone:
		key = strings.TrimPrefix(entry.ID, "interaction-resolved:")
		if key == "" {
			key = entry.RequestKey
		}
		if start, found := waits.pending[key]; found {
			waits.insert(turnWaitInterval{start, at})
			delete(waits.pending, key)
		}
		return
	default:
		return
	}
	if waits.pending == nil {
		waits.pending = map[string]time.Time{}
	}
	if _, found := waits.pending[key]; !found || entry.Type == EntryToolResult {
		waits.pending[key] = at
	}
}

func (waits *TurnWaits) insert(interval turnWaitInterval) {
	if !interval.end.After(interval.start) {
		return
	}
	first := sort.Search(len(waits.intervals), func(index int) bool { return !waits.intervals[index].end.Before(interval.start) })
	last := first
	for last < len(waits.intervals) && !waits.intervals[last].start.After(interval.end) {
		if waits.intervals[last].start.Before(interval.start) {
			interval.start = waits.intervals[last].start
		}
		if waits.intervals[last].end.After(interval.end) {
			interval.end = waits.intervals[last].end
		}
		last++
	}
	waits.intervals = append(waits.intervals, turnWaitInterval{})
	copy(waits.intervals[first+1:], waits.intervals[last:len(waits.intervals)-1])
	waits.intervals = waits.intervals[:len(waits.intervals)-(last-first)]
	waits.intervals[first] = interval
}

func (waits *TurnWaits) Duration(start, end time.Time) int64 {
	earliest := end
	for _, at := range waits.pending {
		if at.Before(earliest) {
			earliest = at
		}
	}
	if earliest.Before(start) {
		earliest = start
	}
	var duration time.Duration
	if earliest.Before(end) {
		duration = end.Sub(earliest)
	}
	for _, interval := range waits.intervals {
		left, right := interval.start, interval.end
		if left.Before(start) {
			left = start
		}
		if right.After(earliest) {
			right = earliest
		}
		if right.After(left) {
			duration += right.Sub(left)
		}
	}
	return min(max(0, end.Sub(start).Milliseconds()), duration.Milliseconds())
}
