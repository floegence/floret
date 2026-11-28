package member

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/floegence/floret/v7/storage/spi"
)

func TestNodePagesFollowDirectMembership(t *testing.T) {
	file := newTestMember(t, "thread", 1)
	err := file.transaction(t.Context(), func(journal *Journal) error {
		items := []WindowItem{
			{ID: "question", Role: "user"},
			{ID: "first", Role: "tool", Nesting: 2, Status: "running"},
			{ID: "second", Role: "tool", Nesting: 2, Status: "success"},
			{ID: "third", Role: "tool", Nesting: 2, Status: "success"},
			{ID: "fourth", Role: "tool", Nesting: 2, Status: "success"},
			{ID: "document", Role: "assistant"},
			{ID: "pending", Role: "interaction", Hidden: true},
		}
		previous := ""
		for index := range items {
			item := &items[index]
			item.First, item.Last, item.Summary = item.ID, item.ID, []byte(`{}`)
			_, err := journal.AppendEntry(EntryEvent{ID: item.ID, Turn: "turn", Run: "execution", ParentID: previous, Depth: int64(index + 1), Number: int64(index), Kind: item.Role, Payload: []byte(`{}`)})
			if err != nil {
				return err
			}
			if err := journal.PutWindow(*item, true); err != nil {
				return err
			}
			previous = item.ID
		}
		root := NodeKey{}
		process, sequence := NodeKey{"process", "first"}, NodeKey{"sequence", "first"}
		check := func(parent NodeKey, anchor *NodeKey, before bool, limit int, wantMore bool, want ...NodeKey) []ReadingNode {
			t.Helper()
			rows, more, err := journal.NodePage(parent, anchor, false, before, limit, true)
			var keys []NodeKey
			for _, row := range rows {
				keys = append(keys, row.NodeKey)
			}
			if err != nil || more != wantMore || !slices.Equal(keys, want) {
				t.Fatalf("parent=%v before=%t: got %v more=%t err=%v; want %v more=%t", parent, before, keys, more, err, want, wantMore)
			}
			return rows
		}
		leaf := func(id string) NodeKey { return NodeKey{"item", id} }
		rows := check(root, nil, true, 40, false, leaf("question"), process, leaf("document"))
		if rows[1].ToolCount != 4 || rows[1].FailureCount != 0 {
			t.Fatal(rows[1])
		}
		check(root, &process, false, 1, false, leaf("document"))
		check(process, nil, false, 1, false, sequence)
		check(sequence, nil, true, 2, true, leaf("third"), leaf("fourth"))
		second, third := leaf("second"), leaf("third")
		ancestors, err := journal.NodeAncestors(second)
		if err != nil || !slices.Equal(ancestors, []NodeKey{process, sequence}) {
			t.Fatalf("ancestors: %v, %v", ancestors, err)
		}
		if _, err := journal.NodeAncestors(leaf("pending")); !errors.Is(err, spi.ErrNotFound) {
			t.Fatal("private reservation located", err)
		}
		check(sequence, &third, true, 2, false, leaf("first"), second)
		check(sequence, &second, false, 1, true, third)
		if _, _, err := journal.NodePage(root, &second, false, false, 1, true); !errors.Is(err, spi.ErrConflict) {
			t.Fatalf("foreign cursor: %v", err)
		}
		items[1].Status = "error"
		for range 2 {
			if err := journal.PutWindow(items[1], false); err != nil {
				return err
			}
		}
		rows = check(process, nil, false, 1, false, sequence)
		if rows[0].FailureCount != 1 || rows[0].ToolCount != 4 {
			t.Fatal(rows[0])
		}
		items[2].Nesting = 0
		if err := journal.PutWindow(items[2], false); err != nil {
			return err
		}
		later := NodeKey{"process", "third"}
		check(root, nil, true, 40, false, leaf("question"), process, second, later, leaf("document"))
		check(process, nil, false, 40, false, leaf("first"))
		check(later, nil, false, 40, false, NodeKey{"sequence", "third"})
		items[2].Nesting = 2
		if err := journal.PutWindow(items[2], false); err != nil {
			return err
		}
		check(root, nil, true, 40, false, leaf("question"), process, leaf("document"))
		if _, _, err := journal.NodePage(later, nil, false, false, 40, true); !errors.Is(err, spi.ErrNotFound) {
			t.Fatalf("removed process: %v", err)
		}
		items[6].Hidden = false
		if err := journal.PutWindow(items[6], false); err != nil {
			return err
		}
		check(root, nil, true, 40, false, leaf("question"), process, leaf("document"), leaf("pending"))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestReadingSequencePreservesThinkingBoundaries(t *testing.T) {
	file := newTestMember(t, "thread", 1)
	err := file.transaction(t.Context(), func(journal *Journal) error {
		prior := ""
		for index, role := range []string{"thinking", "thinking", "assistant", "thinking", "thinking", "tool", "thinking", "tool", "user", "thinking"} {
			id := fmt.Sprint(index)
			if _, err := journal.AppendEntry(EntryEvent{ID: id, Turn: "turn", Run: "run", ParentID: prior, Depth: int64(index + 1), Number: int64(index), Kind: role, Payload: []byte(`{}`)}); err != nil {
				return err
			}
			level := 1
			if role == "tool" {
				level = 2
			} else if role == "user" {
				level = 0
			}
			if err := journal.PutWindow(WindowItem{ID: id, First: id, Last: id, Role: role, Nesting: level, Summary: []byte(`{}`)}, true); err != nil {
				return err
			}
			prior = id
		}
		children, more, err := journal.NodePage(NodeKey{"process", "0"}, nil, false, false, 40, true)
		if err != nil || more || len(children) != 4 || children[0].Kind != "item" || children[1].Kind != "item" || children[2].ID != "2" || children[3].NodeKey != (NodeKey{"sequence", "3"}) || children[3].ToolCount != 2 {
			t.Fatalf("incorrect direct children: %+v, %v", children, err)
		}
		members, _, err := journal.NodePage(children[3].NodeKey, nil, false, false, 40, true)
		if err != nil || len(members) != 5 {
			t.Fatal("members", members, err)
		}
		for index, child := range members {
			if child.ID != fmt.Sprint(index+3) {
				t.Fatalf("member %d: %+v", index, child)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
