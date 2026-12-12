package compaction

import (
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/session/contextpolicy"
	"testing"
)

func TestWarmCutCannotStrandParallelToolOutputs(t *testing.T) {
	history := []session.Message{{Role: session.User, EntryID: "user", Content: "retained fact"}, {Role: session.Assistant, EntryID: "call-a", ToolCallID: "a", ToolName: "inspect", ToolArgs: "{}"}, {Role: session.Assistant, EntryID: "call-b", ToolCallID: "b", ToolName: "inspect", ToolArgs: "{}"}, {Role: session.Tool, EntryID: "out-a", ToolCallID: "a", Content: "left"}, {Role: session.Tool, EntryID: "out-b", ToolCallID: "b", Content: "right"}, {Role: session.User, EntryID: "correction", Content: "use the corrected value"}, {Role: session.Assistant, EntryID: "unseen", Content: "new response"}}
	policy := contextpolicy.Normalize(contextpolicy.Policy{ContextWindowTokens: 128000, ModelMaxOutputTokens: 64000})
	req := Request{History: history, Policy: policy, WarmPrefixMessages: 3, HeadInputBudget: 90000}
	cut, ok := fitWarmPrefix(req, history, nil, 6)
	if !ok || cut != 1 {
		t.Fatalf("illegal prefix: cut=%d adopted=%v", cut, ok)
	}
	req.WarmPrefixMessages = 5
	cut, ok = fitWarmPrefix(req, history, nil, 6)
	if !ok || cut != 5 {
		t.Fatalf("complete exchange lost: %d %v", cut, ok)
	}
	req.HeadInputBudget = 1
	cut, ok = fitWarmPrefix(req, history, nil, 6)
	if ok || cut != 6 {
		t.Fatal("no safe earlier cut must preserve original coverage for batching")
	}
}
