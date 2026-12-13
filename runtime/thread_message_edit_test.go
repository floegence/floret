package runtime

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/floegence/floret/v7/config"
	"github.com/floegence/floret/v7/florettest"
	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/session/contextpolicy"
	"github.com/floegence/floret/v7/internal/sessiontree"
	internalstorage "github.com/floegence/floret/v7/internal/storage"
	"github.com/floegence/floret/v7/internal/threadsqlite"
	"github.com/floegence/floret/v7/internal/threadsqlite/member"
	"github.com/floegence/floret/v7/provider"
	"github.com/floegence/floret/v7/storage"
	"github.com/floegence/floret/v7/threadquery"
)

type messageEditPathCountingRepo struct {
	*internalstorage.BackendKernel
	pathReads atomic.Int32
}

func (repo *messageEditPathCountingRepo) Path(ctx context.Context, threadID, leafID string) ([]sessiontree.Entry, error) {
	repo.pathReads.Add(1)
	return repo.BackendKernel.Path(ctx, threadID, leafID)
}

func TestMemberMessageEditLongHistoryUsesCheckpointAndBoundedReads(t *testing.T) {
	for _, warm := range []bool{false, true} {
		t.Run(map[bool]string{false: "cold", true: "warm"}[warm], func(t *testing.T) {
			gateway := florettest.NewScriptedGateway(provider.Identity{Provider: "test", Model: "scripted", StateCompatibilityKey: "message-edit:v1"}, provider.Capabilities{Reasoning: provider.ReasoningUnsupported}, florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "replacement answer"}, {Type: provider.EventDone, Reason: "stop"}}})
			agent, err := testAgent(gateway)
			if err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(t.TempDir(), "member.sqlite")
			open := func() (*Host, ThreadService) {
				t.Helper()
				host, err := Open(t.Context(), Options{Storage: storage.ThreadSQLite(path)})
				if err != nil {
					t.Fatal(err)
				}
				service, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
				if err != nil {
					t.Fatal(err)
				}
				return host, service
			}
			host, service := open()
			t.Cleanup(func() { _ = host.Shutdown(context.Background()) })
			created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create"})
			if err != nil {
				t.Fatal(err)
			}
			sourceID, discardedBodyID := seedMemberMessageEditHistory(t, host, created.ThreadID)
			backend := messageEditMemberBackend(t, host)
			var warmItems *ThreadItem
			var warmTurns *ThreadTurn
			if warm {
				runtimeService := service.(*threadRuntimeService)
				canonical, err := runtimeService.loadCanonicalThreadView(t.Context(), created.ThreadID)
				if err != nil {
					t.Fatal(err)
				}
				actor := runtimeService.runtime(created.ThreadID)
				if err := actor.apply(t.Context(), func() error { return actor.installCanonicalView(canonical) }); err != nil {
					t.Fatal(err)
				}
				view, err := service.View(t.Context(), created.ThreadID)
				if err != nil || len(view.Items) < 160 {
					t.Fatalf("warm history items=%d err=%v", len(view.Items), err)
				}
				if err := actor.apply(t.Context(), func() error {
					warmItems = &actor.state.view.Items[0]
					warmTurns = &actor.state.view.Turns[0]
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := host.Shutdown(t.Context()); err != nil {
					t.Fatal(err)
				}
				host, service = open()
				backend = messageEditMemberBackend(t, host)
			}
			corruptMemberEntryField(t, backend, created.ThreadID, discardedBodyID, "entry_data")
			counted := &messageEditPathCountingRepo{BackendKernel: host.store.repo.(*internalstorage.BackendKernel)}
			host.store.repo = counted
			editor := service.(ThreadMessageEditor)
			target, err := editor.LatestEditableMessage(t.Context(), created.ThreadID)
			if err != nil || target.ItemID != sourceID {
				t.Fatalf("latest editable source=%q err=%v", target.ItemID, err)
			}
			ack, err := editor.EditLastUserMessage(t.Context(), EditLastUserMessageInput{ThreadID: created.ThreadID, ItemID: target.ItemID, ExpectedInput: target.Input, Input: UserInput{Text: "EDITED_REPLACEMENT"}, RequestKey: "edit"})
			if err != nil {
				t.Fatalf("edit read checkpoint-discarded history body: %v", err)
			}
			actualStatus, metadata := waitForThreadTurnTerminal(t, host.store.repo, created.ThreadID, ack.TurnID, sessiontree.TurnCompleted)
			if actualStatus != sessiontree.TurnCompleted {
				actor := service.(*threadRuntimeService).runtime(created.ThreadID)
				var contextErr error
				var sourceWindow bool
				var editActive bool
				_ = actor.apply(t.Context(), func() error {
					contextErr, sourceWindow, editActive = actor.state.contextErr, actor.sourceWindow != nil, actor.state.messageEditActive
					return nil
				})
				t.Fatalf("edit turn status=%s metadata=%v paths=%d actor_context=%v source_window=%v edit_active=%v", actualStatus, metadata, counted.pathReads.Load(), contextErr, sourceWindow, editActive)
			}
			latest, err := editor.LatestEditableMessage(t.Context(), created.ThreadID)
			if err != nil || latest.RevisionRequestKey != "edit" {
				t.Fatalf("latest revision key=%q err=%v", latest.RevisionRequestKey, err)
			}
			if warmItems != nil {
				actor := service.(*threadRuntimeService).runtime(created.ThreadID)
				if err := actor.apply(t.Context(), func() error {
					if &actor.state.view.Items[0] != warmItems || &actor.state.view.Turns[0] != warmTurns {
						t.Error("completed edit copied preserved warm presentation history")
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			}
			if got := counted.pathReads.Load(); got != 0 {
				t.Fatalf("edit path performed %d full-history reads", got)
			}
			requests := gateway.Requests()
			if len(requests) != 1 {
				t.Fatalf("provider requests=%d, want one edit execution", len(requests))
			}
			var checkpoint, replacement, superseded bool
			for _, message := range requests[0].Messages {
				checkpoint = checkpoint || strings.Contains(message.Text, "CHECKPOINT_CONTEXT")
				replacement = replacement || strings.Contains(message.Text, "EDITED_REPLACEMENT")
				superseded = superseded || strings.Contains(message.Text, "OLD_EDITABLE_INPUT") || strings.Contains(message.Text, "OLD_EDITABLE_ANSWER")
			}
			if !checkpoint || !replacement || superseded {
				t.Fatalf("provider projection checkpoint=%v replacement=%v superseded=%v messages=%+v", checkpoint, replacement, superseded, requests[0].Messages)
			}
			scope := threadquery.Scope{Authority: "edit-regression", ThreadIDs: []identity.ThreadID{created.ThreadID}}
			query := service.(ThreadQueryReader)
			for _, test := range []struct {
				turn identity.TurnID
				want int
			}{{ack.TurnID, 2}, {target.TurnID, 0}} {
				page, err := query.Query(t.Context(), scope, threadquery.QueryInput{Object: threadquery.Messages, Filter: threadquery.Filter{TurnIDs: []identity.TurnID{test.turn}}, Limit: 10})
				if err != nil || page.Total != test.want || len(page.Records) != test.want {
					t.Fatalf("message query turn %q returned %d records, want %d: %v", test.turn, len(page.Records), test.want, err)
				}
			}
			toolPage, err := query.Query(t.Context(), scope, threadquery.QueryInput{Object: threadquery.ToolCalls, Filter: threadquery.Filter{TurnIDs: []identity.TurnID{target.TurnID}}, Limit: 10})
			if err != nil || toolPage.Total != 0 || len(toolPage.Records) != 0 {
				t.Fatalf("superseded tool query returned %d records: %v", len(toolPage.Records), err)
			}
			page, err := service.(ThreadItemPageReader).ItemPage(t.Context(), scope, ThreadItemPageInput{ThreadID: created.ThreadID, Direction: ThreadWindowBefore, Limit: 10})
			if err != nil {
				t.Fatal(err)
			}
			for _, item := range page.Items {
				if strings.Contains(item.Text, "OLD_EDITABLE_INPUT") || strings.Contains(item.Text, "OLD_EDITABLE_ANSWER") {
					t.Fatalf("superseded tail remained in presentation window: %+v", item)
				}
			}
			if _, found, err := editor.LookupMessageEdit(t.Context(), LookupMessageEditInput{ThreadID: created.ThreadID, RequestKey: "edit"}); err != nil || !found {
				t.Fatalf("message revision not queryable: found=%v err=%v", found, err)
			}
		})
	}
}

func TestMemberMessageEditRejectsCorruptSelectedInputWithoutDispatch(t *testing.T) {
	gateway := florettest.NewScriptedGateway(provider.Identity{Provider: "test", Model: "scripted", StateCompatibilityKey: "message-edit-source-integrity:v1"}, provider.Capabilities{Reasoning: provider.ReasoningUnsupported}, florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "must not run"}, {Type: provider.EventDone, Reason: "stop"}}})
	agent, err := testAgent(gateway)
	if err != nil {
		t.Fatal(err)
	}
	host, err := Open(t.Context(), Options{Storage: storage.ThreadSQLite(filepath.Join(t.TempDir(), "member.sqlite"))})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = host.Shutdown(context.Background()) })
	service, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
	if err != nil {
		t.Fatal(err)
	}
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create"})
	if err != nil {
		t.Fatal(err)
	}
	sourceID, _ := seedMemberMessageEditHistory(t, host, created.ThreadID)
	editor := service.(ThreadMessageEditor)
	target, err := editor.LatestEditableMessage(t.Context(), created.ThreadID)
	if err != nil || target.ItemID != sourceID {
		t.Fatalf("latest editable source=%q err=%v", target.ItemID, err)
	}
	backend := messageEditMemberBackend(t, host)
	corruptMemberEntryBody(t, backend, created.ThreadID, sourceID)
	counted := &messageEditPathCountingRepo{BackendKernel: host.store.repo.(*internalstorage.BackendKernel)}
	host.store.repo = counted
	if _, err := editor.EditLastUserMessage(t.Context(), EditLastUserMessageInput{ThreadID: created.ThreadID, ItemID: target.ItemID, ExpectedInput: target.Input, Input: UserInput{Text: "must not dispatch"}, RequestKey: "edit"}); !errors.Is(err, member.ErrContentIntegrity) {
		t.Fatalf("selected source body corruption was not rejected by edit: %v", err)
	}
	if _, err := counted.Entry(t.Context(), created.ThreadID.String(), "message-edit:edit"); !errors.Is(err, sessiontree.ErrEntryNotFound) {
		t.Fatalf("failed edit published a revision: %v", err)
	}
	if len(gateway.Requests()) != 0 || counted.pathReads.Load() != 0 {
		t.Fatalf("failed edit dispatched provider or read complete path: requests=%d paths=%d", len(gateway.Requests()), counted.pathReads.Load())
	}
}

func TestMemberMessageEditRejectsCorruptParentAnchorWithoutDispatch(t *testing.T) {
	gateway := florettest.NewScriptedGateway(provider.Identity{Provider: "test", Model: "scripted", StateCompatibilityKey: "message-edit-parent-integrity:v1"}, provider.Capabilities{Reasoning: provider.ReasoningUnsupported}, florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "must not run"}, {Type: provider.EventDone, Reason: "stop"}}})
	agent, err := testAgent(gateway)
	if err != nil {
		t.Fatal(err)
	}
	host, err := Open(t.Context(), Options{Storage: storage.ThreadSQLite(filepath.Join(t.TempDir(), "member.sqlite"))})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = host.Shutdown(context.Background()) })
	service, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
	if err != nil {
		t.Fatal(err)
	}
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create"})
	if err != nil {
		t.Fatal(err)
	}
	sourceID, _ := seedMemberMessageEditHistory(t, host, created.ThreadID)
	target, err := service.(ThreadMessageEditor).LatestEditableMessage(t.Context(), created.ThreadID)
	if err != nil || target.ItemID != sourceID {
		t.Fatalf("latest editable source=%q err=%v", target.ItemID, err)
	}
	source, err := host.store.repo.Entry(t.Context(), created.ThreadID.String(), sourceID)
	if err != nil {
		t.Fatal(err)
	}
	backend := messageEditMemberBackend(t, host)
	file, err := backend.Catalog.Resolve(t.Context(), created.ThreadID)
	if err != nil {
		t.Fatal(err)
	}
	if err := backend.Files.Update(t.Context(), file, func(tx *sql.Tx) error {
		result, err := tx.ExecContext(t.Context(), `UPDATE history_events SET payload=? WHERE event_id=?`, []byte("{}"), source.ParentID)
		if err != nil {
			return err
		}
		count, err := result.RowsAffected()
		if err != nil || count != 1 {
			return fmt.Errorf("corrupt parent anchor affected=%d err=%v", count, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	counted := &messageEditPathCountingRepo{BackendKernel: host.store.repo.(*internalstorage.BackendKernel)}
	host.store.repo = counted
	if _, err := service.(ThreadMessageEditor).EditLastUserMessage(t.Context(), EditLastUserMessageInput{ThreadID: created.ThreadID, ItemID: target.ItemID, ExpectedInput: target.Input, Input: UserInput{Text: "must not dispatch"}, RequestKey: "edit"}); err == nil {
		t.Fatal("accepted an edit with a corrupt parent anchor")
	}
	if _, err := counted.Entry(t.Context(), created.ThreadID.String(), "message-edit:edit"); !errors.Is(err, sessiontree.ErrEntryNotFound) {
		t.Fatalf("failed edit published a revision: %v", err)
	}
	if len(gateway.Requests()) != 0 || counted.pathReads.Load() != 0 {
		t.Fatalf("failed edit dispatched provider or read complete path: requests=%d paths=%d", len(gateway.Requests()), counted.pathReads.Load())
	}
}

func TestMemberMessageEditRevisionValidationRejectsCorruptSource(t *testing.T) {
	gateway := florettest.NewScriptedGateway(provider.Identity{Provider: "test", Model: "scripted", StateCompatibilityKey: "message-edit-revision-integrity:v1"}, provider.Capabilities{Reasoning: provider.ReasoningUnsupported}, florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "replacement answer"}, {Type: provider.EventDone, Reason: "stop"}}})
	agent, err := testAgent(gateway)
	if err != nil {
		t.Fatal(err)
	}
	host, err := Open(t.Context(), Options{Storage: storage.ThreadSQLite(filepath.Join(t.TempDir(), "member.sqlite"))})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = host.Shutdown(context.Background()) })
	service, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
	if err != nil {
		t.Fatal(err)
	}
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create"})
	if err != nil {
		t.Fatal(err)
	}
	sourceID, _ := seedMemberMessageEditHistory(t, host, created.ThreadID)
	counted := &messageEditPathCountingRepo{BackendKernel: host.store.repo.(*internalstorage.BackendKernel)}
	host.store.repo = counted
	editor := service.(ThreadMessageEditor)
	target, err := editor.LatestEditableMessage(t.Context(), created.ThreadID)
	if err != nil || target.ItemID != sourceID {
		t.Fatalf("latest editable source=%q err=%v", target.ItemID, err)
	}
	ack, err := editor.EditLastUserMessage(t.Context(), EditLastUserMessageInput{ThreadID: created.ThreadID, ItemID: target.ItemID, ExpectedInput: target.Input, Input: UserInput{Text: "replacement"}, RequestKey: "edit"})
	if err != nil {
		t.Fatal(err)
	}
	if status, _ := waitForThreadTurnTerminal(t, host.store.repo, created.ThreadID, ack.TurnID, sessiontree.TurnCompleted); status != sessiontree.TurnCompleted {
		t.Fatalf("edit turn status=%s", status)
	}
	waitThreadExecutionDone(t, service.(*threadRuntimeService), created.ThreadID)
	lookup := LookupMessageEditInput{ThreadID: created.ThreadID, RequestKey: "edit"}
	if _, found, err := editor.LookupMessageEdit(t.Context(), lookup); err != nil || !found {
		t.Fatalf("valid revision not found before corruption: found=%t err=%v", found, err)
	}
	corruptMemberEntryBody(t, messageEditMemberBackend(t, host), created.ThreadID, sourceID)
	if _, found, err := editor.LookupMessageEdit(t.Context(), lookup); err == nil || found {
		t.Fatalf("corrupt revision source was accepted: found=%t err=%v", found, err)
	}
	if got := len(gateway.Requests()); got != 1 || counted.pathReads.Load() != 0 {
		t.Fatalf("corrupt revision source replayed execution or read full path: requests=%d paths=%d", got, counted.pathReads.Load())
	}
}

func TestMemberMessageEditWindowObserverReceivesBoundedMutation(t *testing.T) {
	gateway := florettest.NewScriptedGateway(provider.Identity{Provider: "test", Model: "scripted", StateCompatibilityKey: "message-edit-window:v1"}, provider.Capabilities{Reasoning: provider.ReasoningUnsupported}, florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "replacement answer"}, {Type: provider.EventDone, Reason: "stop"}}})
	agent, err := testAgent(gateway)
	if err != nil {
		t.Fatal(err)
	}
	host, err := Open(t.Context(), Options{Storage: storage.ThreadSQLite(filepath.Join(t.TempDir(), "member.sqlite"))})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = host.Shutdown(context.Background()) })
	service, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return agent, nil }))
	if err != nil {
		t.Fatal(err)
	}
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create"})
	if err != nil {
		t.Fatal(err)
	}
	sourceID, discardedBodyID := seedMemberMessageEditHistory(t, host, created.ThreadID)
	backend := messageEditMemberBackend(t, host)
	corruptMemberEntryField(t, backend, created.ThreadID, discardedBodyID, "entry_data")
	counted := &messageEditPathCountingRepo{BackendKernel: host.store.repo.(*internalstorage.BackendKernel)}
	host.store.repo = counted
	scope := threadquery.Scope{Authority: "message-edit-window", ThreadIDs: []identity.ThreadID{created.ThreadID}}
	subscription, err := service.(ThreadWindowSource).SubscribeWindowUpdates(t.Context(), scope)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(subscription.Close)
	if err := subscription.SetWindow(t.Context(), scope, ThreadWindowInput{ThreadID: created.ThreadID, Direction: ThreadWindowBefore, Limit: 10, ActivityFields: true}); err != nil {
		t.Fatal(err)
	}
	baseline, err := subscription.Next(t.Context())
	if err != nil || baseline.Window == nil || len(baseline.Window.Value.Items) > 10 {
		t.Fatalf("window baseline=%+v err=%v", baseline.Window, err)
	}
	editor := service.(ThreadMessageEditor)
	target, err := editor.LatestEditableMessage(t.Context(), created.ThreadID)
	if err != nil || target.ItemID != sourceID {
		t.Fatalf("latest editable source=%q err=%v", target.ItemID, err)
	}
	ack, err := editor.EditLastUserMessage(t.Context(), EditLastUserMessageInput{ThreadID: created.ThreadID, ItemID: sourceID, ExpectedInput: target.Input, Input: UserInput{Text: "EDITED_REPLACEMENT"}, RequestKey: "window-edit"})
	if err != nil {
		t.Fatalf("edit with window observer: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for {
		update, err := subscription.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if update.TurnID != ack.TurnID {
			continue
		}
		if update.ItemOrder != nil || len(update.Items) > 10 || update.Turns != nil && len(update.Turns.Value) > 10 {
			t.Fatalf("edit expanded a bounded observer update: items=%d turns=%v order=%v", len(update.Items), update.Turns != nil, update.ItemOrder != nil)
		}
		if counted.pathReads.Load() != 0 {
			t.Fatalf("window edit performed %d complete path reads", counted.pathReads.Load())
		}
		break
	}
}

func messageEditMemberBackend(t *testing.T, host *Host) *threadsqlite.Backend {
	t.Helper()
	serialized, ok := host.backend.(*serializedBackend)
	if !ok {
		t.Fatalf("serialized backend type is %T", host.backend)
	}
	backend, ok := serialized.backend.(*threadsqlite.Backend)
	if !ok {
		t.Fatalf("member backend type is %T", serialized.backend)
	}
	return backend
}

func seedMemberMessageEditHistory(t *testing.T, host *Host, threadID identity.ThreadID) (string, string) {
	t.Helper()
	repo := host.store.repo
	policy, err := sessiontree.NewThreadContextPolicyEntry(threadID.String(), "history-turn", "history-run", "test", "scripted", contextpolicy.Policy{ContextWindowTokens: config.DefaultContextWindowTokens})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Append(t.Context(), policy, sessiontree.AppendOptions{ID: "history-policy", Root: true}); err != nil {
		t.Fatal(err)
	}
	const oldInputCount = 160
	var lastOld, discardedBodyID string
	for index := range oldInputCount {
		turn := fmt.Sprintf("old-turn-%03d", index)
		run := fmt.Sprintf("old-run-%03d", index)
		request := fmt.Sprintf("old-request-%03d", index)
		content := fmt.Sprintf("old history %03d ", index)
		var references []session.MessageReference
		if index == 1 {
			content = strings.Repeat("OLD_DISCARDED_BODY ", 4096)
			for referenceIndex := range 32 {
				references = append(references, session.MessageReference{
					ReferenceID: fmt.Sprintf("discarded-ref-%02d", referenceIndex),
					Kind:        session.MessageReferenceText,
					Label:       "discarded historical context",
					Text:        strings.Repeat("REFERENCE_DATA ", 320),
				})
			}
		}
		accepted, err := repo.(sessiontree.RuntimeTurnRepo).AcceptTurn(t.Context(), sessiontree.AcceptTurnRequest{
			ThreadID: threadID.String(), TurnID: turn, RunID: run, LogicalRequestID: request,
			RequestFingerprint: request, InputRequestFingerprint: request + "-input",
			Input: session.Message{Role: session.User, Content: content, References: references},
		})
		if err != nil {
			t.Fatal(err)
		}
		lastOld = accepted.UserMessage.ID
		if index == 1 {
			discardedBodyID = accepted.UserMessage.ID
		}
		if _, err := repo.(sessiontree.RuntimeTurnRepo).FinishTurn(t.Context(), sessiontree.FinishTurnRequest{
			ThreadID: threadID.String(), TurnID: turn, RunID: run, TerminalEntryID: turn + "-completed",
			OutcomeFingerprint: request + "-outcome", Status: sessiontree.TurnCompleted,
		}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := repo.Append(t.Context(), sessiontree.Entry{ID: "history-checkpoint", ThreadID: threadID.String(), Type: sessiontree.EntryCompaction, Summary: "CHECKPOINT_CONTEXT retained prehistory summary", CompactedThroughEntryID: lastOld}, sessiontree.AppendOptions{ID: "history-checkpoint"}); err != nil {
		t.Fatal(err)
	}
	accepted, err := repo.(sessiontree.RuntimeTurnRepo).AcceptTurn(t.Context(), sessiontree.AcceptTurnRequest{
		ThreadID: threadID.String(), TurnID: "editable-turn", RunID: "editable-run", LogicalRequestID: "original-input",
		RequestFingerprint: "original-request", InputRequestFingerprint: "original-input-fingerprint",
		Input: session.Message{Role: session.User, Content: "OLD_EDITABLE_INPUT" + strings.Repeat("SELECTED_SOURCE_BODY ", 4096)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Append(t.Context(), sessiontree.Entry{ID: "editable-answer", ThreadID: threadID.String(), TurnID: "editable-turn", RunID: "editable-run", Type: sessiontree.EntryAssistantMessage, Message: session.Message{Role: session.Assistant, Content: "OLD_EDITABLE_ANSWER"}}, sessiontree.AppendOptions{ID: "editable-answer"}); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Append(t.Context(), sessiontree.Entry{ID: "editable-tool-call", ThreadID: threadID.String(), TurnID: "editable-turn", RunID: "editable-run", Type: sessiontree.EntryToolCall, Message: session.Message{Role: session.Assistant, ToolCallID: "editable-tool", ToolName: "read_file", ToolArgs: `{"path":"old.txt"}`}}, sessiontree.AppendOptions{ID: "editable-tool-call"}); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Append(t.Context(), sessiontree.Entry{ID: "editable-tool-result", ThreadID: threadID.String(), TurnID: "editable-turn", RunID: "editable-run", Type: sessiontree.EntryToolResult, Message: session.Message{Role: session.Tool, ToolCallID: "editable-tool", ToolName: "read_file", Content: "OLD_EDITABLE_TOOL_RESULT", ToolResult: &session.ToolResultView{Status: "success"}}}, sessiontree.AppendOptions{ID: "editable-tool-result"}); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.(sessiontree.RuntimeTurnRepo).FinishTurn(t.Context(), sessiontree.FinishTurnRequest{ThreadID: threadID.String(), TurnID: "editable-turn", RunID: "editable-run", TerminalEntryID: "editable-completed", OutcomeFingerprint: "editable-outcome", Status: sessiontree.TurnCompleted}); err != nil {
		t.Fatal(err)
	}
	return accepted.UserMessage.ID, discardedBodyID
}

func corruptMemberEntryBody(t *testing.T, backend *threadsqlite.Backend, threadID identity.ThreadID, entryID string) {
	corruptMemberEntryField(t, backend, threadID, entryID, "content")
}

func corruptMemberEntryField(t *testing.T, backend *threadsqlite.Backend, threadID identity.ThreadID, entryID, field string) {
	t.Helper()
	file, err := backend.Catalog.Resolve(t.Context(), threadID)
	if err != nil {
		t.Fatal(err)
	}
	if err := backend.Files.Update(t.Context(), file, func(tx *sql.Tx) error {
		journal, err := member.OpenJournal(t.Context(), tx, threadID, false)
		if err != nil {
			return err
		}
		event, err := journal.Entry(entryID)
		if err != nil {
			return err
		}
		var payload struct {
			Inline *struct {
				Bodies map[string]member.BodyRef `json:"bodies,omitempty"`
			} `json:"inline,omitempty"`
			Content *member.BodyRef `json:"content,omitempty"`
		}
		if err := json.Unmarshal(event.Payload, &payload); err != nil {
			return fmt.Errorf("decode member body locator: %w", err)
		}
		var body member.BodyRef
		if field == "entry_data" {
			if payload.Content == nil {
				return errors.New("entry has no external entry_data body")
			}
			body = *payload.Content
		} else {
			var entryData struct {
				Bodies map[string]member.BodyRef `json:"bodies,omitempty"`
			}
			if payload.Inline != nil {
				entryData.Bodies = payload.Inline.Bodies
			} else if payload.Content != nil {
				var raw bytes.Buffer
				if err := journal.CopyBody("entry:"+event.Kind+":entry_data", *payload.Content, &raw); err != nil {
					return err
				}
				if err := json.Unmarshal(raw.Bytes(), &entryData); err != nil {
					return err
				}
			} else {
				return errors.New("entry has no member data locator")
			}
			var found bool
			body, found = entryData.Bodies[field]
			if !found {
				return fmt.Errorf("selected entry has no external %s body", field)
			}
		}
		if body.Object <= 0 {
			return fmt.Errorf("selected entry has no external %s body", field)
		}
		result, err := tx.ExecContext(t.Context(), `UPDATE content_blocks SET sha256=zeroblob(32) WHERE object_seq=? AND part=0`, body.Object)
		if err != nil {
			return err
		}
		count, err := result.RowsAffected()
		if err != nil || count == 0 {
			return fmt.Errorf("corrupt body block affected=%d: %w", count, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func waitForThreadTurnTerminal(t *testing.T, repo sessiontree.Repo, threadID identity.ThreadID, turnID identity.TurnID, status sessiontree.TurnMarkerStatus) (sessiontree.TurnMarkerStatus, map[string]string) {
	t.Helper()
	reader, ok := repo.(sessiontree.PathWindowReader)
	if !ok {
		t.Fatal("missing bounded path metadata reader")
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		page, err := reader.PathMetadataWindow(t.Context(), sessiontree.PathWindowOptions{ThreadID: threadID.String(), Direction: sessiontree.PathWindowBefore, Limit: 32})
		if err == nil {
			for _, source := range page.Entries {
				entry := source.Entry
				if entry.Type == sessiontree.EntryTurnMarker && entry.TurnID == turnID.String() {
					if entry.TurnStatus == status {
						return entry.TurnStatus, entry.Metadata
					}
					if entry.TurnStatus == sessiontree.TurnFailed || entry.TurnStatus == sessiontree.TurnAborted || entry.TurnStatus == sessiontree.TurnWaiting {
						return entry.TurnStatus, entry.Metadata
					}
				}
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("turn %s did not reach %s", turnID, status)
	return "", nil
}

func TestMessageEditTailInstallPreservesWarmHistoryInPlace(t *testing.T) {
	const itemCount = 10000
	thread := identity.ThreadID("thread")
	items := make([]ThreadItem, itemCount)
	turns := make([]ThreadTurn, itemCount+1)
	itemIndex := make(map[string]int, itemCount)
	for index := range itemCount {
		itemID := fmt.Sprintf("item-%d", index)
		turnID := identity.TurnID(fmt.Sprintf("turn-%d", index))
		items[index] = ThreadItem{ID: itemID, Ordinal: uint64(index + 1), CanonicalOrdinal: uint64(index + 1), Kind: ThreadItemAssistant, TurnID: turnID}
		turns[index] = ThreadTurn{TurnID: turnID}
		itemIndex[itemID] = index
	}
	items[itemCount-1] = ThreadItem{ID: "source", Ordinal: itemCount, CanonicalOrdinal: itemCount, Kind: ThreadItemUser, TurnID: "source-turn"}
	turns[itemCount-1] = ThreadTurn{TurnID: "source-turn"}
	turns[itemCount] = ThreadTurn{TurnID: "control-only-turn"}
	retainedInteraction := ThreadInteraction{ID: "retained-interaction", TurnID: "turn-0", Kind: ThreadInteractionInput}
	sourceInteraction := ThreadInteraction{ID: "source-interaction", TurnID: "source-turn", Kind: ThreadInteractionApproval}
	items[0].Interaction = &retainedInteraction
	items[itemCount-1].Interaction = &sourceInteraction
	itemIndex["source"] = itemCount - 1
	actor := &threadRuntimeState{
		threadID:     "thread",
		itemIndex:    itemIndex,
		indexedItems: itemCount,
		state:        threadRuntimeData{view: ThreadView{ThreadID: thread, ViewVersion: 1, Items: items, Turns: turns, Interactions: []ThreadInteraction{{ID: "source-interaction", TurnID: "source-turn"}}}},
	}
	actor.replaceInteractions([]ThreadInteraction{retainedInteraction, sourceInteraction})
	actor.itemIndex = nil
	actor.indexedItems = 0
	actor.ensureItemIndex()
	firstItem, firstTurn, indexSentinel := &actor.state.view.Items[0], &actor.state.view.Turns[0], actor.itemIndex["item-0"]
	firstInteraction := &actor.state.view.Interactions[0]
	applyMessageRevisionItems(actor, "user:edit", "source", "source-turn", itemCount, itemCount, "edit-turn", "edit-run", UserInput{Text: "replacement"}, time.Now().UTC())
	if &actor.state.view.Items[0] != firstItem || &actor.state.view.Turns[0] != firstTurn {
		t.Fatalf("edit admission copied preserved history: items=%p/%p turns=%p/%p", firstItem, &actor.state.view.Items[0], firstTurn, &actor.state.view.Turns[0])
	}
	actor.state.messageEditActive = true
	if len(actor.state.view.Interactions) != 1 || actor.state.view.Interactions[0].ID != retainedInteraction.ID {
		t.Fatalf("edit removed retained interactions or kept superseded ones: %+v", actor.state.view.Interactions)
	}
	canonical := canonicalThreadView{ThreadView: ThreadView{
		ThreadID:     thread,
		Activity:     ThreadActivityActive,
		Items:        []ThreadItem{{ID: "user:edit", Ordinal: itemCount, CanonicalOrdinal: itemCount + 1, Kind: ThreadItemUser, TurnID: "edit-turn", RunID: "edit-run", Text: "replacement"}},
		Turns:        []ThreadTurn{{TurnID: "edit-turn"}},
		Interactions: []ThreadInteraction{{ID: "edit-interaction", TurnID: "edit-turn", Kind: ThreadInteractionInput}},
	}}
	service := &threadRuntimeService{}
	if err := service.installSourceTail(actor, canonical, threadSourceProjection{}); err != nil {
		t.Fatal(err)
	}
	if len(actor.state.view.Items) != itemCount || actor.state.view.Items[itemCount-1].ID != "user:edit" || actor.state.view.Items[itemCount-1].Ordinal != itemCount || actor.state.view.Items[itemCount-1].CanonicalOrdinal != itemCount+1 {
		t.Fatalf("edited tail=%+v item count=%d", actor.state.view.Items[itemCount-1], len(actor.state.view.Items))
	}
	if len(actor.state.view.Turns) != itemCount || actor.state.view.Turns[itemCount-1].TurnID != "edit-turn" {
		t.Fatalf("edited turns=%d last=%+v", len(actor.state.view.Turns), actor.state.view.Turns[len(actor.state.view.Turns)-1])
	}
	if &actor.state.view.Items[0] != firstItem || &actor.state.view.Turns[0] != firstTurn {
		t.Fatalf("edit tail installation copied preserved warm history: items=%p/%p turns=%p/%p", firstItem, &actor.state.view.Items[0], firstTurn, &actor.state.view.Turns[0])
	}
	if actor.itemIndex == nil || actor.indexedItems != itemCount || actor.itemIndex["item-0"] != indexSentinel || actor.itemIndex["user:edit"] != itemCount-1 {
		t.Fatal("edit tail installation discarded the warm item index")
	}
	if &actor.state.view.Interactions[0] != firstInteraction || len(actor.state.view.Interactions) != 2 || actor.state.view.Interactions[0].ID != retainedInteraction.ID || actor.state.view.Interactions[1].ID != "edit-interaction" {
		t.Fatalf("edit tail installation lost retained interaction order: %+v", actor.state.view.Interactions)
	}
	if actor.interactionIndex[retainedInteraction.ID] != 0 || actor.interactionIndex["edit-interaction"] != 1 || actor.interactionTurnFirst["turn-0"] != retainedInteraction.ID || actor.interactionTurnFirst["edit-turn"] != "edit-interaction" {
		t.Fatalf("edit tail installation left stale interaction indexes: %+v %+v", actor.interactionIndex, actor.interactionTurnFirst)
	}
}

func TestMessageEditTailInstallUsesCanonicalOrdinalForColdActor(t *testing.T) {
	actor := &threadRuntimeState{threadID: "thread", state: threadRuntimeData{view: ThreadView{ViewVersion: 1}}}
	applyMessageRevisionItems(actor, "user:edit", "source", "source-turn", 8, 42, "edit-turn", "edit-run", UserInput{Text: "replacement"}, time.Now().UTC())
	actor.state.messageEditActive = true
	canonical := canonicalThreadView{ThreadView: ThreadView{ThreadID: "thread", Items: []ThreadItem{{ID: "user:edit", Ordinal: 42, CanonicalOrdinal: 9, Kind: ThreadItemUser, TurnID: "edit-turn", RunID: "edit-run"}}}}
	if err := (&threadRuntimeService{}).installSourceTail(actor, canonical, threadSourceProjection{}); err != nil {
		t.Fatal(err)
	}
	if len(actor.state.view.Items) != 1 || actor.state.view.Items[0].Ordinal != 42 || actor.state.view.Items[0].CanonicalOrdinal != 9 {
		t.Fatalf("cold actor installed incorrect source position: %+v", actor.state.view.Items)
	}
}

func TestMessageEditWarmTailMutationAvoidsHistoryReindexAndOrderSnapshot(t *testing.T) {
	const itemCount = 10000
	items := make([]ThreadItem, itemCount)
	turns := make([]ThreadTurn, itemCount)
	for index := range itemCount {
		turnID := identity.TurnID(fmt.Sprintf("turn-%d", index))
		items[index] = ThreadItem{ID: fmt.Sprintf("item-%d", index), TurnID: turnID, Ordinal: uint64(index + 1), CanonicalOrdinal: uint64(index + 1), Kind: ThreadItemAssistant, Text: "history"}
		turns[index] = ThreadTurn{TurnID: turnID}
	}
	cut := itemCount - 3
	items[cut] = ThreadItem{ID: "source", TurnID: "source-turn", Ordinal: uint64(cut + 1), CanonicalOrdinal: uint64(cut + 1), Kind: ThreadItemUser, Text: "old input"}
	items[cut+1] = ThreadItem{ID: "old-answer", TurnID: "source-turn", Ordinal: uint64(cut + 2), CanonicalOrdinal: uint64(cut + 2), Kind: ThreadItemAssistant, Text: "old answer"}
	items[cut+2] = ThreadItem{ID: "old-tool", TurnID: "source-turn", Ordinal: uint64(cut + 3), CanonicalOrdinal: uint64(cut + 3), Kind: ThreadItemTool}
	turns[cut] = ThreadTurn{TurnID: "source-turn"}
	actor := &threadRuntimeState{threadID: "thread", state: threadRuntimeData{view: ThreadView{ThreadID: "thread", ViewVersion: 1, Items: items, Turns: turns}}}
	actor.refreshSummaryPositions()
	actor.summaryPreviewIndex = cut + 1
	actor.mutations = threadMutations{}
	baseline := cloneThreadRuntimeView(actor.state.view)

	actor.state.messageEditActive = true
	applyMessageRevisionItems(actor, "user:edit", "source", "source-turn", int64(cut+1), uint64(cut+1), "edit-turn", "edit-run", UserInput{Text: "replacement"}, time.Now().UTC())
	actor.state.view.ViewVersion++
	actor.updateReadingDrafts()
	actor.refreshSummaryPositions()
	actor.refreshAttention()
	update := actor.takeUpdate(1)

	if update.ItemOrder != nil {
		t.Fatal("suffix replacement emitted a full item-order snapshot")
	}
	if actor.itemIndex != nil {
		t.Fatalf("edit update materialized an item index for retained history: indexed=%d entries=%d", actor.indexedItems, len(actor.itemIndex))
	}
	if actor.summaryIndexed || actor.summaryPreviewIndex != -1 || actor.hasCompleteSummaryPreview() {
		t.Fatal("edit synchronously rebuilt or exposed a stale full-history summary")
	}
	if len(update.Items) != 4 || update.Items[len(update.Items)-1].Item == nil || update.Items[len(update.Items)-1].Item.ID != "user:edit" {
		t.Fatalf("edit update did not carry bounded suffix mutations and replacement: %+v", update.Items)
	}
	observed := baseline
	applyObservedUpdate(t, &observed, update)
	if len(observed.Items) != cut+1 || observed.Items[len(observed.Items)-1].ID != "user:edit" || observed.Items[len(observed.Items)-1].Text != "replacement" {
		t.Fatalf("incremental edit reconstruction differs: count=%d tail=%+v", len(observed.Items), observed.Items[len(observed.Items)-1])
	}
}

func TestMessageEditAttemptOrderingOnlyReplacesTheNewTurnSuffix(t *testing.T) {
	items := []ThreadItem{
		{ID: "retained-a", Ordinal: 1, CanonicalOrdinal: 1, Kind: ThreadItemAssistant},
		{ID: "retained-b", Ordinal: 2, CanonicalOrdinal: 2, Kind: ThreadItemAssistant},
		{ID: "edited-input", Ordinal: 3, CanonicalOrdinal: 4, Kind: ThreadItemUser},
		{ID: "output-a", Ordinal: 4, Kind: ThreadItemAssistant},
		{ID: "output-b", Ordinal: 5, Kind: ThreadItemAssistant},
	}
	itemIndex := map[string]int{"retained-a": 0, "retained-b": 1, "edited-input": 2, "output-a": 3, "output-b": 4}
	actor := &threadRuntimeState{
		threadID:            "thread",
		itemIndex:           itemIndex,
		indexedItems:        len(items),
		messageEditItemBase: 2,
		state: threadRuntimeData{
			messageEditActive: true,
			attemptDraftIDs:   map[string]bool{"output-a": true, "output-b": true},
			view:              ThreadView{ThreadID: "thread", Items: items},
		},
	}
	actor.mutations = threadMutations{}
	firstRetained := &actor.state.view.Items[0]
	actor.orderAttemptOutput([]string{"output-b", "output-a"})
	if &actor.state.view.Items[0] != firstRetained || actor.state.view.Items[0].ID != "retained-a" || actor.state.view.Items[1].ID != "retained-b" {
		t.Fatal("edit output ordering moved retained history")
	}
	if actor.state.view.Items[3].ID != "output-b" || actor.state.view.Items[4].ID != "output-a" || actor.itemIndex["output-b"] != 3 || actor.itemIndex["output-a"] != 4 {
		t.Fatalf("edit output order or item index is stale: items=%+v index=%v", actor.state.view.Items, actor.itemIndex)
	}
	update := actor.takeUpdate(1)
	if update.ItemOrder != nil || len(update.Items) != 2 {
		t.Fatalf("edit output order was not a bounded suffix mutation: order=%v items=%+v", update.ItemOrder, update.Items)
	}
	for _, change := range update.Items {
		if change.Item == nil || change.Item.ID != change.ItemID {
			t.Fatalf("ordered draft did not include its updated item snapshot: %+v", change)
		}
	}
}

func TestMessageEditCompletedAndActive(t *testing.T) {
	for _, active := range []bool{false, true} {
		t.Run(map[bool]string{false: "completed", true: "active"}[active], func(t *testing.T) {
			gateway := newBlockingThreadGateway()
			host, service := testThreadService(t, gateway)
			thread, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create"})
			if err != nil {
				t.Fatal(err)
			}
			input := UserInput{Text: "original", Attachments: []MessageAttachment{{ResourceRef: "upload:retained", Name: "note.txt", MIMEType: "text/plain", SizeBytes: 12}}, References: []MessageReference{{ReferenceID: "ref", Kind: MessageReferenceText, Label: "note", Text: "retained"}}}
			_, err = service.Send(t.Context(), SendInput{ThreadID: thread.ThreadID, RequestKey: "original", Input: input})
			if err != nil {
				t.Fatal(err)
			}
			<-gateway.started
			if !active {
				close(gateway.release)
				waitThreadView(t, service, thread.ThreadID, func(v ThreadView) bool { return v.Activity == ThreadActivityIdle })
			}
			editor := service.(ThreadMessageEditor)
			target, err := editor.LatestEditableMessage(t.Context(), thread.ThreadID)
			if err != nil {
				t.Fatal(err)
			}
			replacement := target.Input
			replacement.Text = "replacement"
			command := EditLastUserMessageInput{ThreadID: thread.ThreadID, ItemID: target.ItemID, ExpectedInput: target.Input, Input: replacement, RequestKey: "edit", StopActive: active}
			ack, err := editor.EditLastUserMessage(t.Context(), command)
			if err != nil {
				t.Fatal(err)
			}
			if ack.TurnID == target.TurnID || ack.TurnID == "" {
				t.Fatalf("ack %+v", ack)
			}
			if active {
				close(gateway.release)
			}
			view := waitThreadView(t, service, thread.ThreadID, func(v ThreadView) bool { return v.Activity == ThreadActivityIdle })
			latest, err := editor.LatestEditableMessage(t.Context(), thread.ThreadID)
			if err != nil || latest.RevisionRequestKey != "edit" {
				t.Fatalf("latest revision key=%q err=%v", latest.RevisionRequestKey, err)
			}
			users := 0
			for _, item := range view.Items {
				if item.Kind == ThreadItemUser {
					users++
					if item.Text != "replacement" || !reflect.DeepEqual(item.Attachments, target.Input.Attachments) || !reflect.DeepEqual(item.References, target.Input.References) {
						t.Fatalf("user %+v", item)
					}
				}
			}
			if users != 1 {
				t.Fatalf("users %d: %+v", users, view.Items)
			}
			path, err := host.store.repo.Path(t.Context(), thread.ThreadID.String(), "")
			if err != nil {
				t.Fatal(err)
			}
			messages, err := sessiontree.BuildContextChecked(path, sessiontree.ContextOptions{})
			if err != nil {
				t.Fatal(err)
			}
			for _, message := range messages {
				if message.Content == "original" {
					t.Fatal("old input leaked into provider history")
				}
			}
			history, err := editor.ReadMessageEditHistory(t.Context(), LookupMessageEditInput{ThreadID: thread.ThreadID, RequestKey: "edit"})
			if err != nil {
				t.Fatal(err)
			}
			found := false
			for _, item := range history {
				if item.Kind == ThreadItemUser && item.Text == "original" {
					found = true
				}
			}
			if !found {
				t.Fatal("original history not readable")
			}
			before, _ := host.store.repo.Entries(t.Context(), thread.ThreadID.String())
			replay, err := editor.EditLastUserMessage(t.Context(), command)
			if err != nil || replay != ack {
				t.Fatalf("replay %+v %v", replay, err)
			}
			after, _ := host.store.repo.Entries(t.Context(), thread.ThreadID.String())
			if len(before) != len(after) {
				t.Fatal("replay wrote records")
			}
			command.Input.Text = "different"
			if _, err = editor.EditLastUserMessage(t.Context(), command); !errors.Is(err, ErrRequestConflict) {
				t.Fatalf("mismatched replay %v", err)
			}
			command.RequestKey = "stale"
			if _, err = editor.EditLastUserMessage(t.Context(), command); !errors.Is(err, ErrRequestConflict) {
				t.Fatalf("stale edit %v", err)
			}
			reopened, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return nil, errors.New("unexpected execution") }))
			if err != nil {
				t.Fatal(err)
			}
			command.Input = replacement
			command.RequestKey = "edit"
			got, err := reopened.(ThreadMessageEditor).EditLastUserMessage(t.Context(), command)
			if err != nil || got != ack {
				t.Fatalf("restart replay %+v %v", got, err)
			}
		})
	}
}

func TestMessageEditCompactionRetryAndUsage(t *testing.T) {
	gateway := florettest.NewScriptedGateway(provider.Identity{Provider: "test", Model: "compact", StateCompatibilityKey: "test:compact"}, provider.Capabilities{Reasoning: provider.ReasoningUnsupported}, compactionTestStep("first"), compactionTestStep("second"), compactionTestStep("third"), compactionTestStep("summary"), compactionTestStep("edited"), compactionTestStep("retry"))
	_, service := testThreadServiceWithAgent(t, compactionTestAgent(t, gateway))
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create"})
	if err != nil {
		t.Fatal(err)
	}
	seedCompactionHistory(t, service, created.ThreadID)
	compact, err := service.(ThreadContextCompactor).CompactContext(t.Context(), CompactContextInput{ThreadID: created.ThreadID, RequestKey: "compact"})
	if err != nil {
		t.Fatal(err)
	}
	prior := waitThreadView(t, service, created.ThreadID, func(v ThreadView) bool { return v.TurnID == compact.TurnID && v.Activity == ThreadActivityIdle })
	if prior.Failure != nil {
		t.Fatal(prior.Failure)
	}
	editor := service.(ThreadMessageEditor)
	target, err := editor.LatestEditableMessage(t.Context(), created.ThreadID)
	if err != nil {
		t.Fatal(err)
	}
	ack, err := editor.EditLastUserMessage(t.Context(), EditLastUserMessageInput{ThreadID: created.ThreadID, ItemID: target.ItemID, ExpectedInput: target.Input, Input: UserInput{Text: "replacement after compaction"}, RequestKey: "edit"})
	if err != nil {
		t.Fatal(err)
	}
	after := waitThreadView(t, service, created.ThreadID, func(v ThreadView) bool { return v.TurnID == ack.TurnID && v.Activity == ThreadActivityIdle })
	if after.Failure != nil {
		t.Fatal(after.Failure)
	}
	if after.Context.UsageTotals.InputTokens < prior.Context.UsageTotals.InputTokens {
		t.Fatalf("usage lost: before=%+v after=%+v", prior.Context.UsageTotals, after.Context.UsageTotals)
	}
	if _, err = service.Retry(t.Context(), RetryInput{ThreadID: created.ThreadID, SourceTurnID: ack.TurnID, RequestKey: "retry"}); err != nil {
		t.Fatal(err)
	}
	final := waitThreadView(t, service, created.ThreadID, func(v ThreadView) bool { return v.Activity == ThreadActivityIdle })
	if final.Failure != nil {
		t.Fatal(final.Failure)
	}
}

func TestMessageEditRetainsQueueDuringStop(t *testing.T) {
	gateway := newBlockingThreadGateway()
	_, service := testThreadService(t, gateway)
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, RequestKey: "original", Input: UserInput{Text: "original"}})
	if err != nil {
		t.Fatal(err)
	}
	<-gateway.started
	_, err = service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, RequestKey: "pending", Input: UserInput{Text: "pending"}})
	if err != nil {
		t.Fatal(err)
	}
	editor := service.(ThreadMessageEditor)
	target, err := editor.LatestEditableMessage(t.Context(), created.ThreadID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = editor.EditLastUserMessage(t.Context(), EditLastUserMessageInput{ThreadID: created.ThreadID, ItemID: target.ItemID, ExpectedInput: target.Input, Input: UserInput{Text: "replacement"}, RequestKey: "edit", StopActive: true}); err != nil {
		t.Fatal(err)
	}
	view, err := service.View(t.Context(), created.ThreadID)
	if err != nil {
		t.Fatal(err)
	}
	if len(view.Queue) != 1 || view.Queue[0].Input.Text != "pending" {
		t.Fatalf("queue %+v", view.Queue)
	}
	if _, err = service.Cancel(t.Context(), CancelInput{ThreadID: created.ThreadID, RequestKey: "cancel"}); err != nil {
		t.Fatal(err)
	}
}

func TestMessageEditAdmissionHonorsHostShutdownFence(t *testing.T) {
	gateway := newBlockingThreadGateway()
	host, service := testThreadService(t, gateway)
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, RequestKey: "old", Input: UserInput{Text: "old"}}); err != nil {
		t.Fatal(err)
	}
	<-gateway.started
	close(gateway.release)
	waitThreadView(t, service, created.ThreadID, func(v ThreadView) bool { return v.Activity == ThreadActivityIdle })
	editor := service.(ThreadMessageEditor)
	target, err := editor.LatestEditableMessage(t.Context(), created.ThreadID)
	if err != nil {
		t.Fatal(err)
	}
	before, err := host.store.repo.Entries(t.Context(), created.ThreadID.String())
	if err != nil {
		t.Fatal(err)
	}
	// Hold shutdown after its public fence, before storage/actor closure. A
	// transition already waiting for Stop must recheck at canonical admission.
	host.closeMu.Lock()
	host.closing = true
	host.closeMu.Unlock()
	defer func() { host.closeMu.Lock(); host.closing = false; host.closeMu.Unlock() }()
	runtime := service.(*threadRuntimeService)
	source, err := host.store.repo.Entry(t.Context(), created.ThreadID.String(), target.ItemID)
	if err != nil {
		t.Fatal(err)
	}
	_, err = runtime.admitMessageEdit(t.Context(), runtime.runtime(created.ThreadID), EditLastUserMessageInput{ThreadID: created.ThreadID, ItemID: target.ItemID, ExpectedInput: target.Input, Input: UserInput{Text: "new"}, RequestKey: "edit"}, target.TurnID, source.PathDepth, 1)
	if !errors.Is(err, ErrHostClosed) {
		t.Fatalf("shutdown admitted replacement: %v", err)
	}
	after, err := host.store.repo.Entries(t.Context(), created.ThreadID.String())
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(before, after) {
		t.Fatal("shutdown changed canonical history")
	}
}
