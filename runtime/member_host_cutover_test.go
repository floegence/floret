package runtime_test

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/threadsqlite"
	"github.com/floegence/floret/v7/runtime"
	"github.com/floegence/floret/v7/storage"
	"github.com/floegence/floret/v7/threadquery"
	"github.com/floegence/floret/v7/tools"
)

func TestPublicThreadSQLitePhysicalFence(t *testing.T) {
	ctx := t.Context()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "current.sqlite")
	host, err := runtime.Open(ctx, runtime.Options{Storage: storage.ThreadSQLite(path)})
	if err != nil {
		t.Fatal(err)
	}
	if err := host.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if old, err := threadsqlite.OpenCatalog(ctx, path); !errors.Is(err, threadsqlite.ErrFileFormat) {
		if old != nil {
			old.Close()
		}
		t.Fatalf("previous writer did not reject new format: %v", err)
	}
	path = filepath.Join(root, "previous.sqlite")
	old, err := threadsqlite.CreateCatalog(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}
	if host, err := runtime.Open(ctx, runtime.Options{Storage: storage.ThreadSQLite(path)}); !errors.Is(err, threadsqlite.ErrFileFormat) {
		if host != nil {
			host.Shutdown(ctx)
		}
		t.Fatalf("new writer did not reject previous format: %v", err)
	}
	old, err = threadsqlite.OpenCatalog(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestMemberHostReadingWindow(t *testing.T) {
	fixture := newOutputRuntimeFixtureWithStorage(t, true, tools.Result{Text: "running"}, storage.ThreadSQLite)
	thread := fixture.binding.ThreadID
	scope := threadquery.Scope{Authority: "reader", ThreadIDs: []identity.ThreadID{thread}}
	for _, stage := range []string{"warm", "reopened"} {
		if stage == "reopened" {
			if err := fixture.host.Shutdown(t.Context()); err != nil {
				t.Fatal(err)
			}
			fixture.reopen()
		}
		t.Run(stage, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			sub, err := fixture.service.(runtime.ThreadWindowSource).SubscribeWindowUpdates(ctx, scope)
			if err != nil {
				t.Fatal(err)
			}
			defer sub.Close()
			if err := sub.SetWindow(ctx, scope, runtime.ThreadWindowInput{ThreadID: thread, Limit: 1, RequestID: "tail", IncludeSummary: true, ActivityFields: true}); err != nil {
				t.Fatal("set tail window", err)
			}
			for {
				update, err := sub.Next(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if update.Window == nil || update.Window.Value == nil || update.Window.Value.RequestID != "tail" {
					continue
				}
				window := update.Window.Value
				if len(window.Items) != 1 || window.Items[0].Text != "Observed." || !window.HasBefore {
					t.Fatalf("invalid tail: %d items, before=%v", len(window.Items), window.HasBefore)
				}
				otherScope := threadquery.Scope{Authority: "other-reader", ThreadIDs: []identity.ThreadID{thread}}
				other, err := fixture.service.(runtime.ThreadWindowSource).SubscribeWindowUpdates(ctx, otherScope)
				if err != nil {
					t.Fatal(err)
				}
				defer other.Close()
				if err := other.SetWindow(ctx, otherScope, runtime.ThreadWindowInput{ThreadID: thread, Limit: 1, RequestID: "previous", AnchorID: window.Items[0].ID, Direction: runtime.ThreadWindowBefore, ActivityFields: true}); err != nil {
					t.Fatal("previous tool page", err)
				}
				for {
					event, err := other.Next(ctx)
					if err != nil {
						t.Fatal(err)
					}
					if event.Window == nil || event.Window.Value == nil || event.Window.Value.RequestID != "previous" {
						continue
					}
					previous := event.Window.Value
					if len(previous.Items) != 1 || previous.Items[0].Kind != runtime.ThreadItemTool || !previous.HasAfter || !previous.HasBefore || previous.Items[0].Ordinal+1 != window.Items[0].Ordinal {
						t.Fatalf("previous window: %+v", previous)
					}
					detail, err := fixture.service.(runtime.ThreadActivityStructureReader).ActivityStructure(ctx, otherScope, runtime.ThreadActivityStructureInput{ThreadID: thread, ItemID: previous.Items[0].ID, Limit: 8})
					if err != nil || len(detail.Children) == 0 {
						t.Fatal("tool details", err)
					}
					if detail.ThreadID != thread || detail.ItemID != previous.Items[0].ID {
						t.Fatal("unrelated tool detail")
					}
					break
				}
				return
			}
		})
	}
}

func TestMemberHostReadingPages(t *testing.T) {
	const description = "Inspect the reading index for this conversation"
	fixture := newOutputRuntimeFixtureWithStorage(t, true, tools.Result{Text: "running", Activity: &tools.ActivityPresentation{
		Label: "Inspect index", Description: description, Renderer: tools.ActivityRendererStructured,
		Payload: tools.StructuredActivityPayload{RowsProvided: true},
	}}, storage.ThreadSQLite)
	thread := fixture.binding.ThreadID
	scope := threadquery.Scope{Authority: "reader", ThreadIDs: []identity.ThreadID{thread}}
	reader := fixture.service.(runtime.ThreadReadingPageReader)
	input := runtime.ThreadReadingPageInput{ThreadID: thread, Direction: runtime.ThreadWindowBefore, Limit: 1}
	page, err := reader.ReadPage(t.Context(), scope, input)
	if err != nil || len(page.Nodes) != 1 || page.Next == nil || page.Nodes[0].Item == nil || !page.Nodes[0].Item.Final || page.Nodes[0].Item.Text != "Observed." {
		t.Fatalf("tail: %+v %v", page, err)
	}
	input.Generation, input.Cursor = page.Generation, page.Next
	page, err = reader.ReadPage(t.Context(), scope, input)
	if err != nil || len(page.Nodes) != 1 || page.Next == nil || page.Nodes[0].Key.Kind != runtime.ThreadReadingProcess || page.Nodes[0].ToolCount != 1 || page.Nodes[0].Item != nil {
		t.Fatalf("process: %+v %v", page, err)
	}
	turn := page.Turns[page.Nodes[0].TurnID]
	if turn == nil || turn.Outcome != runtime.TurnOutcomeCompleted || turn.StartedAt.IsZero() || turn.EndedAt.IsZero() || turn.RunID != page.Nodes[0].RunID || turn.WaitingMS+turn.WorkDurationMS != turn.ElapsedMS {
		t.Fatalf("terminal page facts: %+v", turn)
	}
	input.Cursor = page.Next
	other := threadquery.Scope{Authority: "different-reader", ThreadIDs: []identity.ThreadID{thread}}
	if _, err := reader.ReadPage(t.Context(), other, input); !errors.Is(err, threadquery.ErrCursorInvalid) {
		t.Fatal("cross-authority cursor", err)
	}
	if _, err := reader.ReadPage(t.Context(), threadquery.Scope{Authority: "reader"}, input); !errors.Is(err, threadquery.ErrRecordUnavailable) {
		t.Fatal("revocation", err)
	}
	wrong := input
	wrong.Parent = page.Nodes[0].Key
	if _, err := reader.ReadPage(t.Context(), scope, wrong); !errors.Is(err, threadquery.ErrCursorInvalid) {
		t.Fatal("cross-parent cursor", err)
	}
	input.Parent, input.Cursor = page.Nodes[0].Key, nil
	page, err = reader.ReadPage(t.Context(), scope, input)
	if err != nil || len(page.Nodes) != 1 || page.Next != nil || page.Nodes[0].Tool == nil || page.Nodes[0].Tool.Name == "" || page.Nodes[0].Item != nil {
		t.Fatalf("tool title: %+v %v", page, err)
	}
	raw, err := json.Marshal(page.Nodes[0].Tool)
	var heading struct{ Label, Description string }
	if err != nil || json.Unmarshal(raw, &heading) != nil || heading.Label != "Inspect index" || heading.Description != description {
		t.Fatalf("paged tool lost its recorded heading: %s", raw)
	}
	key := page.Nodes[0].Key
	version := &runtime.ThreadReadingVersion{Parent: page.Parent, Generation: page.Generation, Revision: page.Nodes[0].Revision}
	activity := runtime.ThreadActivityStructureInput{ThreadID: thread, ItemID: key.ID, Limit: 8, Reading: version}
	structure := fixture.service.(runtime.ThreadActivityStructureReader)
	children, err := structure.ActivityStructure(t.Context(), scope, activity)
	if err != nil || len(children.Children) == 0 || children.RunID != page.Nodes[0].RunID {
		t.Fatal("selected tool details", err)
	}
	if children.ToolCallID == "" || children.ToolCallID == key.ID {
		t.Fatal("missing canonical call owner", children.ToolCallID, key)
	}
	version.Revision++
	if _, err := structure.ActivityStructure(t.Context(), scope, activity); !errors.Is(err, threadquery.ErrRecordUnavailable) {
		t.Fatal("stale revision", err)
	}
	version.Generation++
	if _, err := structure.ActivityStructure(t.Context(), scope, activity); !errors.Is(err, threadquery.ErrCursorInvalid) {
		t.Fatal("replaced generation", err)
	}
	location, err := reader.LocateReadingNode(t.Context(), scope, thread, key)
	if err != nil || len(location.Ancestors) != 1 || location.Ancestors[0] != input.Parent {
		t.Fatal("locate", location, err)
	}
	input.Cursor, input.StartAt = nil, &key
	for _, direction := range []runtime.ThreadWindowDirection{runtime.ThreadWindowBefore, runtime.ThreadWindowAfter} {
		input.Direction = direction
		page, err = reader.ReadPage(t.Context(), scope, input)
		if err != nil || len(page.Nodes) != 1 || page.Nodes[0].Key != key {
			t.Fatal("inclusive anchor", direction, page, err)
		}
	}
}

func TestMemberHostReadingTail(t *testing.T) {
	fixture := newOutputRuntimeFixtureWithStorage(t, true, tools.Result{Text: "running"}, storage.ThreadSQLite)
	thread := fixture.binding.ThreadID
	scope := threadquery.Scope{Authority: "control", ThreadIDs: []identity.ThreadID{thread}}
	for _, stage := range []string{"warm", "cold"} {
		if stage == "cold" {
			if err := fixture.host.Shutdown(t.Context()); err != nil {
				t.Fatal(err)
			}
			fixture.reopen()
		}
		t.Run(stage, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			sub, err := fixture.service.(runtime.ThreadWindowSource).SubscribeWindowUpdates(ctx, scope)
			if err != nil {
				t.Fatal(err)
			}
			defer sub.Close()
			input := runtime.ThreadWindowInput{ThreadID: thread, ReadingTail: true, IncludeSummary: true, ActivityFields: true}
			if err := sub.SetWindow(ctx, threadquery.Scope{Authority: "control"}, input); !errors.Is(err, threadquery.ErrRecordUnavailable) {
				t.Fatalf("revocation: %v", err)
			}
			if err := sub.SetWindow(ctx, scope, input); err != nil {
				t.Fatal(err)
			}
			for {
				update, err := sub.Next(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if update.Window == nil {
					continue
				}
				window := update.Window.Value
				if window == nil || window.LeafID == "" || update.ReadingLeaf != window.LeafID || len(window.Items) != 0 || window.HasBefore || window.HasAfter || window.Summary == nil || update.Interactions == nil {
					t.Fatalf("invalid reading control baseline: %+v / %+v", window, update)
				}
				break
			}
		})
	}
}
