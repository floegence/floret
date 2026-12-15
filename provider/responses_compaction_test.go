package provider

import (
	"bytes"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
)

func TestResponsesHistoryCompactionRanges(t *testing.T) {
	opts := ResponsesHistoryOptions{Kind: "fake", ID: "test"}
	var state *State
	items := func(xs ...string) []json.RawMessage {
		out := make([]json.RawMessage, len(xs))
		for i, x := range xs {
			out[i] = json.RawMessage(x)
		}
		return out
	}
	canonical := items(`{"role":"user","content":"old"}`)
	prepare := func() *ResponsesHistory {
		h, e := PrepareResponsesHistory(opts, canonical, state)
		if e != nil {
			t.Fatal(e)
		}
		return h
	}
	commit := func(v, o []json.RawMessage) {
		var e error
		state, e = prepare().Commit("resp", v, o)
		if e != nil {
			t.Fatal(e)
		}
		canonical = append(canonical, v...)
	}
	commit(items(`{"type":"function_call","call_id":"a","name":"inspect","arguments":"{}"}`), items(`{"type":"web_search_call","id":"old-receipt"}`, `{"type":"function_call","call_id":"a","name":"inspect","arguments":"{}"}`))
	canonical = append(canonical, items(`{"type":"function_call_output","call_id":"a","output":"ok"}`)...)
	ref := prepare().Input()
	commit(items(`{"role":"assistant","content":"new1"}`, `{"role":"assistant","content":"new2"}`), items(`{"type":"message","role":"assistant","content":"new1"}`, `{"type":"web_search_call","id":"new-receipt"}`, `{"type":"message","role":"assistant","content":"new2"}`))
	full := prepare().Input()
	directive := items(`{"role":"user","content":"summarize"}`)[0]
	current := append(cloneResponsesItems(canonical[:3]), directive)
	compact, err := opts.PrepareCompaction(current, nil, nil, state)
	if err != nil || !reflect.DeepEqual(compact.Input(), append(cloneResponsesItems(ref), json.RawMessage(`{"content":"summarize","role":"user"}`))) {
		t.Fatalf("wrong model input %s: %v", compact.Input(), err)
	}
	if id, _ := compact.Continuation(); id != "" {
		t.Fatal("summary continued native state")
	}
	if _, err = compact.Commit("resp", nil, ref); err == nil {
		t.Fatal("summary changed native state")
	}

	for _, tc := range []struct {
		from, through int
		want          []json.RawMessage
	}{{0, 3, ref}, {3, 5, full[len(ref):]}, {0, 5, full}} {
		got, err := opts.compactionInput(canonical[:tc.from], canonical[tc.from:tc.through], state, false)
		if err != nil || !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("range [%d,%d): %v, %s", tc.from, tc.through, err, got)
		}
		got[0][0] = 'X'
		if !reflect.DeepEqual(prepare().Input(), full) {
			t.Fatal("mutable input")
		}
	}
	for _, tc := range []struct {
		from, through int
		fragmented    bool
	}{{0, 4, false}, {4, 5, false}, {0, 3, true}, {3, 5, true}} {
		if _, err := opts.compactionInput(canonical[:tc.from], canonical[tc.from:tc.through], state, tc.fragmented); err == nil {
			t.Fatal("accepted partial or lost native record", tc)
		}
	}
	altered := cloneResponsesItems(canonical[:3])
	altered[0] = json.RawMessage(`{"role":"user","content":"changed prefix"}`)
	_, err = opts.compactionInput(nil, altered, state, false)
	var conflict *ResponsesHistoryError
	if !errors.As(err, &conflict) || conflict.Code != "prefix_mismatch" {
		t.Fatalf("compaction silently discarded a bound native receipt: %v", err)
	}
	ordinary, err := PrepareResponsesHistory(opts, altered, state)
	if err != nil || len(ordinary.Input()) != len(altered) {
		t.Fatalf("ordinary request did not prune the stale suffix: %v", err)
	}
	altered[0] = canonical[0]
	altered[1] = json.RawMessage(`{"role":"assistant","content":"wrong"}`)
	if _, err := opts.compactionInput(nil, altered, state, false); err == nil {
		t.Fatal("accepted changed visible record")
	}
	if raw, _ := json.Marshal(ref); bytes.Contains(raw, []byte("new-receipt")) || !bytes.Contains(raw, []byte("old-receipt")) {
		t.Fatal("receipt crossed cut")
	}
	commit(nil, items(`{"type":"web_search_call","id":"no-visible-anchor"}`))
	if _, err := opts.compactionInput(nil, canonical, state, false); err == nil {
		t.Fatal("accepted unanchored native output")
	}
}
