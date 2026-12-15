package compaction

import (
	"github.com/floegence/floret/v7/internal/session"

	"testing"
)

func TestSummaryCutCannotStrandParallelToolOutputs(t *testing.T) {
	history := []session.Message{{Role: session.User, EntryID: "user", Content: "retained fact"}, {Role: session.Assistant, EntryID: "call-a", ToolCallID: "a", ToolName: "inspect", ToolArgs: "{}"}, {Role: session.Assistant, EntryID: "call-b", ToolCallID: "b", ToolName: "inspect", ToolArgs: "{}"}, {Role: session.Tool, EntryID: "out-a", ToolCallID: "a", Content: "left"}, {Role: session.Tool, EntryID: "out-b", ToolCallID: "b", Content: "right"}, {Role: session.User, EntryID: "correction", Content: "use the corrected value"}, {Role: session.Assistant, EntryID: "unseen", Content: "new response"}}
	for cut, want := range map[int]int{2: 1, 3: 1, 4: 1, 5: 5, 6: 6} {
		if got := repairToolBoundary(history, cut); got != want {
			t.Fatalf("cut %d moved to %d, want %d", cut, got, want)
		}
	}
}
