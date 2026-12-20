package member

import (
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
)

func TestMessageEditProjectionSelectorsUseReadItemIndexes(t *testing.T) {
	file := newTestMember(t, "thread", 1)
	if err := file.transaction(t.Context(), func(journal *Journal) error {
		cases := []struct {
			name  string
			query string
			index string
		}{
			{name: "source identity", query: `SELECT position FROM read_items WHERE generation=1 AND view_kind='message' AND node_kind='item' AND item_id='source'`, index: "SEARCH read_items"},
			{name: "query suffix", query: `SELECT item_id FROM read_items WHERE generation=1 AND view_kind='message' AND node_kind='item' AND position>=1`, index: "read_item_position"},
			{name: "query turn group", query: `SELECT item_id FROM read_items WHERE generation=1 AND view_kind IN ('message','tool') AND turn_id='turn'`, index: "read_turn"},
			{name: "node turn group", query: `SELECT item_id FROM read_items WHERE generation=1 AND view_kind='node' AND turn_id='turn'`, index: "read_turn"},
			{name: "later turns", query: `SELECT turn_id FROM read_items WHERE generation=1 AND view_kind='turn' AND parent_key='' AND first_seq>=1`, index: "PRIMARY KEY"},
			{name: "compaction and receipt suffix", query: `SELECT item_id FROM read_items WHERE generation=1 AND view_kind='node' AND node_kind IN ('compaction','receipt') AND first_seq>=1`, index: "read_event_boundary"},
			{name: "pending turn", query: `SELECT item_id FROM read_items WHERE generation=1 AND view_kind='pending' AND turn_id='turn'`, index: "read_turn"},
			{name: "pending suffix", query: `SELECT item_id FROM read_items WHERE generation=1 AND view_kind='pending' AND parent_key='' AND turn_id IS NULL AND first_seq>=1`, index: "PRIMARY KEY"},
		}
		for _, test := range cases {
			rows, err := journal.tx.QueryContext(journal.ctx, `EXPLAIN QUERY PLAN `+test.query)
			if err != nil {
				return err
			}
			var details []string
			for rows.Next() {
				var id, parent, unused int
				var detail string
				if err := rows.Scan(&id, &parent, &unused, &detail); err != nil {
					_ = rows.Close()
					return err
				}
				details = append(details, detail)
			}
			if err := errors.Join(rows.Err(), rows.Close()); err != nil {
				return err
			}
			plan := strings.Join(details, "\n")
			if strings.Contains(plan, "SCAN read_items") || !strings.Contains(plan, test.index) {
				return fmt.Errorf("%s selector is not indexed: %s", test.name, plan)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestMemberReadMemoEndsWithSnapshot(t *testing.T) {
	file := newTestMember(t, "thread", 1)
	if err := file.transaction(t.Context(), func(journal *Journal) error {
		if _, err := journal.AppendEntry(EntryEvent{ID: "root", Depth: 1, Kind: "user_message", Payload: []byte(`{}`)}); err != nil {
			return err
		}
		end := journal.RestrictToReads()
		if err := journal.Sources(SourceSelection{}, 0, func(event EntryEvent) (bool, error) {
			event.Payload[0] = 'x'
			return false, nil
		}); err != nil {
			return err
		}
		byID, err := journal.Entry("root")
		if err != nil || string(byID.Payload) != `{}` {
			t.Fatalf("scan result shared with memo: %q, %v", byID.Payload, err)
		}
		byID.Payload[0] = 'y'
		byNumber, err := journal.EntryNumber(0)
		if err != nil || string(byNumber.Payload) != `{}` {
			t.Fatalf("keyed result shared with memo: %q, %v", byNumber.Payload, err)
		}
		end()
		if _, err := journal.Entry("root"); !errors.Is(err, sql.ErrTxDone) {
			t.Fatalf("retained cached identity: %v", err)
		}
		if _, err := journal.EntryNumber(0); !errors.Is(err, sql.ErrTxDone) {
			t.Fatalf("retained cached ordinal: %v", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestBranchedAncestryUsesOnlyCanonicalParents(t *testing.T) {
	file := newTestMember(t, "thread", 1)
	err := file.transaction(t.Context(), func(journal *Journal) error {
		paths := [][]string{{"root"}, {"root", "left"}, {"root", "left", "left3"}, {"root", "right"}, {"root", "right", "right3"}, {"root", "left", "left3", "left4"}, {"new"}, {"new", "child"}, {"root", "right", "right3", "right4"}}
		for index, path := range paths {
			id := path[len(path)-1]
			parent := ""
			if len(path) > 1 {
				parent = path[len(path)-2]
			}
			if _, err := journal.AppendEntry(EntryEvent{ID: id, ParentID: parent, Depth: int64(len(path)), Number: int64(index), Kind: "user_message", Payload: []byte(`{}`)}); err != nil {
				return err
			}
		}
		for _, path := range paths {
			id := path[len(path)-1]
			for after := 0; after <= len(path)+1; after++ {
				var got []string
				if err := journal.VisitPathAfter(id, int64(after), func(event EntryEvent) error { got = append(got, event.ID); return nil }); err != nil {
					return err
				}
				if !slices.Equal(got, path[min(after, len(path)):]) {
					t.Fatalf("%s after %d: %v", id, after, got)
				}
				if after < len(path) {
					ancestor, err := journal.Ancestor(id, int64(after+1))
					if err != nil || ancestor.ID != path[after] {
						t.Fatalf("%s at %d: %v, %v", id, after+1, ancestor.ID, err)
					}
				}
			}
		}
		if _, err := journal.tx.Exec(`UPDATE history_events SET path_depth=4 WHERE event_id='right3'`); err != nil {
			return err
		}
		if err := journal.VisitPathAfter("right4", 0, func(EntryEvent) error { return nil }); !errors.Is(err, ErrContentIntegrity) {
			t.Fatalf("invalid depth: %v", err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestModelPathStartsAtLatestActiveCheckpointAndRangesRetainedTail(t *testing.T) {
	file := newTestMember(t, "thread", 1)
	err := file.transaction(t.Context(), func(journal *Journal) error {
		entries := []EntryEvent{
			{ID: "root", Depth: 1, Kind: "user_message", ModelInput: true, Turn: "turn-a", Payload: []byte(`{}`)},
			{ID: "old", ParentID: "root", Depth: 2, Kind: "assistant_message", ModelInput: true, Turn: "turn-a", Payload: []byte(`{}`)},
			{ID: "compact-left", ParentID: "old", Depth: 3, Kind: "compaction", ModelInput: true, Turn: "turn-a", Payload: []byte(`{}`)},
			{ID: "tail-left", ParentID: "compact-left", Depth: 4, Kind: "user_message", ModelInput: true, Turn: "turn-b", Payload: []byte(`{}`)},
		}
		for number, entry := range entries {
			entry.Number = int64(number)
			if _, err := journal.AppendEntry(entry); err != nil {
				return err
			}
		}
		parent := "tail-left"
		for index := range 260 {
			id := fmt.Sprintf("tail-%03d", index)
			extra := int64(0)
			if index > 132 {
				extra = 2
			}
			depth, number := int64(5+index)+extra, int64(len(entries)+index)+extra
			if _, err := journal.AppendEntry(EntryEvent{ID: id, ParentID: parent, Number: number, Depth: depth, Kind: "assistant_message", ModelInput: true, Turn: "turn-b", Payload: []byte(`{}`)}); err != nil {
				return err
			}
			parent = id
			if index == 132 {
				if _, err := journal.AppendEntry(EntryEvent{ID: "observation-anchor", ParentID: parent, Number: number + 1, Depth: depth + 1, Kind: "custom", Payload: []byte(`{}`)}); err != nil {
					return err
				}
				if _, err := journal.AppendEntry(EntryEvent{ID: "savepoint-anchor", ParentID: "observation-anchor", Number: number + 2, Depth: depth + 2, Kind: "turn_marker", Marker: "save_point", ModelInput: true, Payload: []byte(`{}`)}); err != nil {
					return err
				}
				parent = "savepoint-anchor"
			}
		}
		for index, entry := range []EntryEvent{
			{ID: "right", ParentID: "root", Depth: 2, Kind: "user_message", ModelInput: true, Turn: "turn-c", Payload: []byte(`{}`)},
			{ID: "leaf-right", ParentID: "right", Depth: 3, Kind: "assistant_message", ModelInput: true, Turn: "turn-c", Payload: []byte(`{}`)},
		} {
			entry.Number = int64(len(entries) + 262 + index)
			if _, err := journal.AppendEntry(entry); err != nil {
				return err
			}
		}
		var got []string
		collect := func(event EntryEvent) error {
			got = append(got, event.ID)
			return nil
		}
		if err := journal.VisitPathAfter(parent, 4, collect); err != nil || len(got) != 262 || got[0] != "tail-000" || got[261] != parent ||
			!slices.Equal(got[132:136], []string{"tail-132", "observation-anchor", "savepoint-anchor", "tail-133"}) {
			t.Fatalf("complete suffix length=%d, err=%v", len(got), err)
		}
		stop := errors.New("stop in second page")
		visited := 0
		err := journal.VisitPathAfter(parent, 4, func(event EntryEvent) error {
			visited++
			if event.ID == "observation-anchor" {
				return stop
			}
			return nil
		})
		if !errors.Is(err, stop) || visited != 134 {
			t.Fatalf("stopped after %d events, err=%v", visited, err)
		}
		got = nil
		if err := journal.VisitPathAfter("leaf-right", 0, collect); err != nil || !slices.Equal(got, []string{"root", "right", "leaf-right"}) {
			t.Fatalf("sibling path=%v, err=%v", got, err)
		}
		got = nil
		found, err := journal.VisitModelPathFromLatestCompaction(parent, func(event EntryEvent) error {
			got = append(got, event.ID)
			return nil
		})
		anchor := slices.Index(got, "savepoint-anchor")
		if err != nil || !found || len(got) != 264 || got[0] != "compact-left" || got[1] != "tail-left" || got[len(got)-1] != parent || anchor < 1 || got[anchor-1] != "observation-anchor" || got[anchor+1] != "tail-133" {
			t.Fatalf("checkpointed path=%v, found=%t, err=%v", got, found, err)
		}
		got = nil
		if err := journal.VisitModelPathRange(parent, "old", func(event EntryEvent) error {
			got = append(got, event.ID)
			return nil
		}); err != nil || len(got) != 265 || got[0] != "old" || got[len(got)-1] != parent || slices.Index(got, "observation-anchor") < 0 || slices.Index(got, "savepoint-anchor") < 0 {
			t.Fatalf("retained range length=%d, err=%v", len(got), err)
		}
		got = nil
		found, err = journal.VisitModelPathFromLatestCompaction("leaf-right", func(event EntryEvent) error {
			got = append(got, event.ID)
			return nil
		})
		if err != nil || found || !slices.Equal(got, []string{"root", "right", "leaf-right"}) {
			t.Fatalf("other branch path=%v, found=%t, err=%v", got, found, err)
		}
		latest, found, err := journal.LatestPathEntryOfKindInTurn(parent, "user_message", "turn-b")
		if err != nil || !found || latest.ID != "tail-left" {
			t.Fatalf("turn-scoped source=%+v, found=%t, err=%v", latest, found, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestModelPathRetainsOnlyCanonicalSavePointParent(t *testing.T) {
	file := newTestMember(t, "thread", 2)
	err := file.transaction(t.Context(), func(journal *Journal) error {
		entries := []EntryEvent{
			{ID: "input", Depth: 1, Number: 0, Kind: "user_message", ModelInput: true, Payload: []byte(`{}`)},
			{ID: "observation", ParentID: "input", Depth: 2, Number: 1, Kind: "custom", Payload: []byte(`{}`)},
			{ID: "save-point", ParentID: "observation", Depth: 3, Number: 2, Kind: "turn_marker", Marker: "save_point", ModelInput: true, Payload: []byte(`{}`)},
			{ID: "retry", ParentID: "save-point", Depth: 4, Number: 3, Kind: "turn_marker", Marker: "started", ModelInput: true, Payload: []byte(`{}`)},
		}
		for _, entry := range entries {
			if _, err := journal.AppendEntry(entry); err != nil {
				return err
			}
		}
		var previous, parent int64
		if err := journal.tx.QueryRowContext(journal.ctx, `SELECT save_point.model_prev_seq,parent.seq FROM history_events save_point JOIN history_events parent ON parent.entry_no=save_point.parent_no WHERE save_point.event_id='save-point' AND parent.event_id='observation'`).Scan(&previous, &parent); err != nil || previous != parent {
			t.Fatalf("save point predecessor=%d parent=%d err=%v", previous, parent, err)
		}
		var got []string
		if err := journal.VisitModelPath("retry", func(event EntryEvent) error {
			got = append(got, event.ID)
			return nil
		}); err != nil {
			return err
		}
		if !slices.Equal(got, []string{"input", "observation", "save-point", "retry"}) {
			t.Fatalf("retry path=%v", got)
		}
		got = nil
		found, err := journal.VisitModelPathFromLatestCompaction("retry", func(event EntryEvent) error {
			got = append(got, event.ID)
			return nil
		})
		if err != nil || found || !slices.Equal(got, []string{"input", "observation", "save-point", "retry"}) {
			t.Fatalf("uncompacted retry path=%v found=%t err=%v", got, found, err)
		}
		got = nil
		if err := journal.VisitModelPathRange("retry", "input", func(event EntryEvent) error {
			got = append(got, event.ID)
			return nil
		}); err != nil || !slices.Equal(got, []string{"input", "observation", "save-point", "retry"}) {
			t.Fatalf("retry range=%v err=%v", got, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestModelPathRejectsUnanchoredNonModelParent(t *testing.T) {
	file := newTestMember(t, "thread", 3)
	err := file.transaction(t.Context(), func(journal *Journal) error {
		for _, entry := range []EntryEvent{
			{ID: "input", Depth: 1, Number: 0, Kind: "user_message", ModelInput: true, Payload: []byte(`{}`)},
			{ID: "observation", ParentID: "input", Depth: 2, Number: 1, Kind: "custom", Payload: []byte(`{}`)},
			{ID: "next-input", ParentID: "observation", Depth: 3, Number: 2, Kind: "user_message", ModelInput: true, Payload: []byte(`{}`)},
		} {
			if _, err := journal.AppendEntry(entry); err != nil {
				return err
			}
		}
		if _, err := journal.tx.ExecContext(journal.ctx, `UPDATE history_events SET model_prev_seq=(SELECT seq FROM history_events WHERE event_id='observation') WHERE event_id='next-input'`); err != nil {
			return err
		}
		returnErr := journal.VisitModelPath("next-input", func(EntryEvent) error { return nil })
		if !errors.Is(returnErr, ErrContentIntegrity) {
			t.Fatalf("unanchored path error=%v", returnErr)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestCompactionAnchorUsesVisibilityAtObservation(t *testing.T) {
	file := newTestMember(t, "thread", 1)
	if err := file.transaction(t.Context(), func(journal *Journal) error {
		ids := []string{"question", "reserve", "compact", "reveal", "settle"}
		parent := ""
		for ordinal, id := range ids {
			_, err := journal.AppendEntry(EntryEvent{ID: id, ParentID: parent, Number: int64(ordinal), Depth: int64(ordinal + 1), Kind: "user_message", Payload: []byte(`{}`)})
			if err != nil {
				return err
			}
			parent = id
		}
		input := WindowItem{ID: "input", First: "reserve", Last: "reserve", Role: "interaction", Hidden: true, Summary: []byte(`{}`)}
		for _, item := range []WindowItem{{ID: "question", First: "question", Last: "question", Role: "tool", Summary: []byte(`{}`)}, input} {
			if err := journal.PutWindow(item, true); err != nil {
				return err
			}
		}
		key := NodeKey{Kind: "compaction", ID: "compact"}
		update := func(source, expected string) error {
			anchor, err := journal.LatestVisibleItem()
			if err != nil || anchor != expected {
				t.Fatalf("%s: latest visible %q (%v)", source, anchor, err)
			}
			return journal.PutReadingEvent(key, source, "turn", "run", "running", anchor, []byte(`{}`))
		}
		if err := update("compact", "question"); err != nil {
			return err
		}
		input.Hidden, input.Last = false, "reveal"
		if err := journal.PutWindow(input, false); err != nil {
			return err
		}
		if err := update("settle", "input"); err != nil {
			return err
		}
		got, err := journal.CompactionAnchor(key.ID, "compact")
		if err != nil || got != "question" {
			t.Fatalf("first observation anchor %q (%v)", got, err)
		}
		if _, err := journal.CompactionAnchor(key.ID, "settle"); err == nil {
			t.Fatal("accepted a later source as the observation boundary")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
