package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/sessiontree"
	"github.com/floegence/floret/v7/threadquery"
)

func TestPublishedControlPagesFollowOneAuthorizedPublication(t *testing.T) {
	ctx := t.Context()
	host := reopenDeferredMemberWithAcceptedTurn(t)
	service, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return nil, errors.ErrUnsupported }))
	if err != nil {
		t.Fatal(err)
	}
	scope := threadquery.Scope{Authority: "reader", ThreadIDs: []identity.ThreadID{"thread"}}
	reader := service.(ThreadReadingControlPageReader)
	for _, id := range []string{"first", "second"} {
		payload, err := json.Marshal(ThreadInteraction{ID: id, Kind: ThreadInteractionApproval, TurnID: "turn", RunID: "run"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := host.store.repo.Append(ctx, sessiontree.Entry{ThreadID: "thread", TurnID: "turn", RunID: "run", Type: sessiontree.EntryInteractionAsked, Payload: payload}, sessiontree.AppendOptions{ID: "interaction-requested:" + id}); err != nil {
			t.Fatal(err)
		}
	}
	appendQueue := func(id string, kind sessiontree.EntryType, value string, restored bool) {
		t.Helper()
		entry := sessiontree.Entry{ID: id, ThreadID: "thread", Type: kind, Payload: json.RawMessage(value)}
		if restored {
			entry.Metadata = map[string]string{"restored_from_backup": "true"}
		}
		if _, err := host.store.repo.(sessiontree.RuntimeJournalRepo).AppendRuntimeFacts(ctx, "thread", []sessiontree.Entry{entry}); err != nil {
			t.Fatal(err)
		}
	}
	appendQueue("add-a", sessiontree.EntryQueueAdded, `{"id":"a","input":{"text":"A"}}`, false)
	appendQueue("add-b", sessiontree.EntryQueueAdded, `{"id":"b","input":{"text":"B"}}`, false)
	appendQueue("add-c", sessiontree.EntryQueueAdded, `{"id":"c","input":{"text":"C"}}`, false)
	appendQueue("restore-a", sessiontree.EntryQueueDeleted, `"a"`, true)
	appendQueue("reorder", sessiontree.EntryQueueReordered, `["c","b"]`, false)
	opening, err := service.(ThreadReadingOpener).OpenThread(ctx, scope, "thread", 1)
	if err != nil || opening.Queued != 2 || opening.Restored != 1 || opening.Pending != 2 || opening.Attention.ApprovalCount != 2 || opening.Attention.InputCount != 0 {
		t.Fatal(opening, err)
	}
	usage := service.(ThreadReadingUsageReader)
	if _, err := usage.ReadPublishedUsage(ctx, scope, "thread", opening.Page.Generation, opening.Revision); err != nil {
		t.Fatal("published usage", err)
	}
	if _, err := usage.ReadPublishedUsage(ctx, threadquery.Scope{Authority: "reader", ThreadIDs: []identity.ThreadID{"other"}}, "thread", opening.Page.Generation, opening.Revision); err == nil {
		t.Fatal("usage disclosed outside authorized thread")
	}
	input := ThreadReadingControlPageInput{ThreadReadingControlVersion: ThreadReadingControlVersion{ThreadID: "thread", Set: ThreadReadingPending, Generation: opening.Page.Generation, Revision: opening.Revision}, Limit: 1}
	first, err := reader.ReadPublishedControlPage(ctx, scope, input)
	if err != nil || len(first.Interactions) != 1 || first.Interactions[0].ID != "first" || first.Next == nil {
		t.Fatal(first, err)
	}
	input.Cursor = first.Next
	second, err := reader.ReadPublishedControlPage(ctx, scope, input)
	if err != nil || len(second.Interactions) != 1 || second.Interactions[0].ID != "second" || second.Next != nil {
		t.Fatal(second, err)
	}
	other := scope
	other.Authority = "second reader"
	if _, err := reader.ReadPublishedControlPage(ctx, other, input); !errors.Is(err, threadquery.ErrCursorInvalid) {
		t.Fatal("foreign cursor", err)
	}
	input.Set = ThreadReadingQueued
	if _, err := reader.ReadPublishedControlPage(ctx, scope, input); !errors.Is(err, threadquery.ErrCursorInvalid) {
		t.Fatal("cross-set cursor", err)
	}
	input.Cursor = nil
	queue, err := reader.ReadPublishedControlPage(ctx, scope, input)
	if err != nil || len(queue.Queued) != 1 || queue.Queued[0].ID != "c" || queue.Next == nil {
		t.Fatal(queue, err)
	}
	input.Set = ThreadReadingRestored
	restored, err := reader.ReadPublishedControlPage(ctx, scope, input)
	if err != nil || len(restored.Restored) != 1 || restored.Restored[0].Input.Text != "A" || restored.Next != nil {
		t.Fatal(restored, err)
	}
	appendQueue("reorder-again", sessiontree.EntryQueueReordered, `["b","c"]`, false)
	if _, err := usage.ReadPublishedUsage(ctx, scope, "thread", opening.Page.Generation, opening.Revision); !errors.Is(err, threadquery.ErrCursorInvalid) {
		t.Fatal("stale usage", err)
	}
	input.Set, input.Cursor = ThreadReadingQueued, queue.Next
	if _, err := reader.ReadPublishedControlPage(ctx, scope, input); !errors.Is(err, threadquery.ErrCursorInvalid) {
		t.Fatal("continued after queue reordered", err)
	}
	if _, err := host.store.repo.Append(ctx, sessiontree.Entry{ThreadID: "thread", TurnID: "turn", RunID: "run", Type: sessiontree.EntryInteractionAsked, Payload: json.RawMessage(`{"id":"question","kind":"input","turn_id":"turn","run_id":"run"}`)}, sessiontree.AppendOptions{ID: "interaction-requested:question"}); err != nil {
		t.Fatal(err)
	}
	opening, err = service.(ThreadReadingOpener).OpenThread(ctx, scope, "thread", 1)
	if err != nil || opening.LatestInput == nil || opening.LatestInput.ID != "question" || opening.Attention.InputCount != 1 || opening.Attention.ApprovalCount != 2 {
		t.Fatal("latest input after approvals", opening.LatestInput, opening.Attention, err)
	}
}
