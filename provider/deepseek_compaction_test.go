package provider_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/floegence/floret/v7/provider"
	"github.com/floegence/floret/v7/tools"
)

func TestDeepSeekCompactionReplaysNativeRangeAndDefinitions(t *testing.T) {
	type payload struct {
		Input  []json.RawMessage
		Tools  json.RawMessage
		Choice string `json:"tool_choice"`
	}
	received := make(chan payload, 8)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var p payload
		if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
			t.Error(err)
			return
		}
		received <- p
		w.Header().Set("Content-Type", "text/event-stream")
		if bytes.Contains(p.Input[len(p.Input)-1], []byte("directive")) {
			fmt.Fprint(w, `data: {"type":"response.completed","response":{"id":"summary","status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"summary"}]}]}}`+"\n\n")
			return
		}
		fmt.Fprint(w, `data: {"type":"response.completed","response":{"id":"resp","status":"completed","output":[{"type":"reasoning","id":"rs","content":[{"type":"reasoning_text","text":"consider"}]},{"type":"web_search_call","id":"ws","status":"completed","opaque_results":"receipt"},{"type":"message","id":"native","role":"assistant","content":[{"type":"output_text","text":"answer"}]}]}}`+"\n\n")
	}))
	defer server.Close()
	gw, err := provider.NewDeepSeek(provider.DeepSeekOptions{Model: "deepseek-v4-pro", BaseURL: server.URL, APIKey: "fixture", StateCompatibilityKey: "fixture"})
	if err != nil {
		t.Fatal(err)
	}
	user := func(s string) provider.Message { return provider.Message{Role: provider.RoleUser, Text: s} }
	req := provider.Request{RunID: "r", PromptScopeID: "s", Messages: []provider.Message{{Role: provider.RoleSystem, Text: "system"}, user("fact")}, Tools: []tools.ToolDefinition{{Name: "read", Description: "Read", InputSchema: map[string]any{"type": "object"}}}, HostedTools: []provider.HostedToolDefinition{{Type: "web_search", Name: "web_search"}}}
	send := func() payload {
		for _, e := range collectDeepSeek(t, gw, req) {
			if e.Err != nil {
				t.Fatal(e.Err)
			}
			if e.ResponseState != nil {
				req.PreviousState = e.ResponseState
			}
		}
		return <-received
	}
	send()
	answer := provider.Message{Role: provider.RoleAssistant, Text: "answer", Reasoning: "consider"}
	req.Messages = append(req.Messages, answer, user("retained tail"))
	writer := gw.(provider.CompactionPreparer)
	if _, err := writer.PrepareCompaction(t.Context(), req, nil, nil); !errors.Is(err, provider.ErrCompactionHostedToolsConflict) {
		t.Fatal("prepared a summary with active hosted search")
	}
	req.HostedTools = nil
	normal := send()
	req.ReusePolicy = &provider.RequestReusePolicy{ProviderStateAllowed: true}
	summarize := func(consumed []provider.Message) payload {
		frozen, err := writer.PrepareCompaction(t.Context(), req, consumed, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer frozen.Close()
		stream, err := frozen.Stream(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		for event := range stream {
			if event.Err != nil || event.ResponseState != nil {
				t.Fatalf("unexpected summary state or failure: %v", event.Err)
			}
		}
		p := <-received
		if normal.Choice != "auto" || p.Choice != normal.Choice || !bytes.Equal(normal.Tools, p.Tools) || bytes.Contains(p.Tools, []byte("web_search")) {
			t.Fatal("changed tool catalog or choice")
		}
		return p
	}
	req.Messages[3] = user("summary directive")
	first := summarize(nil)
	if len(first.Input) != 6 || !reflect.DeepEqual(first.Input[:5], normal.Input[:5]) || !bytes.Contains(first.Input[5], []byte("summary directive")) {
		t.Fatal("native prefix differs or includes the tail")
	}
	if _, err := writer.PrepareCompaction(t.Context(), req, nil, []provider.Message{user("fact"), answer}); err == nil {
		t.Fatal("fragment would discard native search receipt")
	}
	req.PreviousState.ReusePolicy = provider.StateReuseExactSurface
	if old := summarize(nil); !reflect.DeepEqual(old.Input, first.Input) {
		t.Fatal("old stateless history did not replay")
	}
	req.Messages[1] = user("checkpoint")
	later := summarize([]provider.Message{user("fact")})
	if len(later.Input) != 6 || !reflect.DeepEqual(later.Input[2:5], normal.Input[2:5]) {
		t.Fatal("later batch lost native output")
	}
	if _, err := writer.PrepareCompaction(t.Context(), req, []provider.Message{user("changed")}, nil); err == nil {
		t.Fatal("accepted changed consumed input")
	}
	req.Messages = []provider.Message{req.Messages[0], user("fact"), user("directive")}
	if short := summarize(nil); len(short.Input) != 3 {
		t.Fatal("native items after cut leaked into short summary")
	}
}
