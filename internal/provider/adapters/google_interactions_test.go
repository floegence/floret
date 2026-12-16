package adapters

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/floegence/floret/v7/internal/engine"
	"github.com/floegence/floret/v7/internal/provider"
	"github.com/floegence/floret/v7/internal/provider/catalog"
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/tools"
)

func TestGoogleInteractionsStatelessToolRoundTrip(t *testing.T) {
	var requests []map[string]json.RawMessage
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1beta/interactions" {
			t.Errorf("path = %q", r.URL.Path)
		}
		if r.Header.Get("x-goog-api-key") != "google-test-key" {
			t.Errorf("x-goog-api-key = %q", r.Header.Get("x-goog-api-key"))
		}
		if r.Header.Get("Authorization") != "" {
			t.Errorf("unexpected Authorization header %q", r.Header.Get("Authorization"))
		}
		var body map[string]json.RawMessage
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		requests = append(requests, body)
		if len(requests) == 1 {
			writeGoogleInteractionSSE(t, w,
				map[string]any{"event_type": "interaction.created", "interaction": map[string]any{"id": "interaction-1"}},
				map[string]any{"event_type": "step.start", "index": 0, "step": map[string]any{"type": "thought"}},
				map[string]any{"event_type": "step.delta", "index": 0, "delta": map[string]any{"type": "thought_summary", "content": map[string]any{"type": "text", "text": "I will look up the weather."}}},
				map[string]any{"event_type": "step.delta", "index": 0, "delta": map[string]any{"type": "thought_signature", "signature": "signed-thought-1"}},
				map[string]any{"event_type": "step.stop", "index": 0},
				map[string]any{"event_type": "step.start", "index": 1, "step": map[string]any{"type": "model_output"}},
				map[string]any{"event_type": "step.delta", "index": 1, "delta": map[string]any{"type": "text", "text": "Checking now."}},
				map[string]any{"event_type": "step.stop", "index": 1},
				map[string]any{"event_type": "step.start", "index": 2, "step": map[string]any{"type": "function_call", "id": "lookup-call-1", "name": "lookup"}},
				map[string]any{"event_type": "step.delta", "index": 2, "delta": map[string]any{"type": "arguments_delta", "arguments": `{"query":"weather"}`}},
				map[string]any{"event_type": "step.stop", "index": 2},
				map[string]any{"event_type": "interaction.status_update", "interaction": map[string]any{"status": "requires_action"}},
				map[string]any{"event_type": "interaction.completed", "interaction": map[string]any{"id": "interaction-1", "status": "requires_action", "usage": map[string]any{"total_input_tokens": 11, "total_output_tokens": 7, "total_tokens": 18}}},
			)
			return
		}
		var second struct {
			Input []json.RawMessage `json:"input"`
		}
		if err := json.Unmarshal(mustRawJSON(t, body), &second); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var sawSignedThought, sawCall, sawResult bool
		for _, raw := range second.Input {
			var step map[string]json.RawMessage
			if err := json.Unmarshal(raw, &step); err != nil {
				t.Error(err)
				continue
			}
			var kind string
			_ = json.Unmarshal(step["type"], &kind)
			switch kind {
			case "thought":
				var thought struct {
					Signature string `json:"signature"`
				}
				_ = json.Unmarshal(raw, &thought)
				sawSignedThought = thought.Signature == "signed-thought-1"
			case "function_call":
				var call googleFunctionCallStep
				_ = decodeGoogleJSON(raw, &call)
				sawCall = call.ID == "lookup-call-1" && call.Name == "lookup" && call.Arguments["query"] == "weather"
			case "function_result":
				var result googleFunctionResultStep
				_ = json.Unmarshal(raw, &result)
				sawResult = result.CallID == "lookup-call-1" && result.Name == "lookup"
			}
		}
		if !sawSignedThought || !sawCall || !sawResult {
			t.Errorf("stateless replay missing original thought/call/result: signed=%v call=%v result=%v input=%s", sawSignedThought, sawCall, sawResult, mustRawJSON(t, body))
		}
		writeGoogleInteractionSSE(t, w,
			map[string]any{"event_type": "interaction.created", "interaction": map[string]any{"id": "interaction-2"}},
			map[string]any{"event_type": "step.start", "index": 0, "step": map[string]any{"type": "model_output"}},
			map[string]any{"event_type": "step.delta", "index": 0, "delta": map[string]any{"type": "text", "text": "The weather is clear."}},
			map[string]any{"event_type": "step.stop", "index": 0},
			map[string]any{"event_type": "interaction.completed", "interaction": map[string]any{"id": "interaction-2", "status": "completed"}},
		)
	}))
	defer server.Close()

	model, ok := catalog.FindModel(catalog.ProviderGoogle, "gemini-3.8-flash")
	if !ok {
		t.Fatal("missing Gemini model")
	}
	tool := tools.Define[struct {
		Query string `json:"query"`
	}](
		tools.Definition{
			Name:        "lookup",
			Description: "Look up a short factual answer.",
			InputSchema: tools.StrictObject(map[string]any{"query": tools.String("Search query.")}, []string{"query"}),
			ReadOnly:    true,
		},
		nil,
		nil,
		func(_ context.Context, invocation tools.Invocation[struct {
			Query string `json:"query"`
		}]) (tools.Result, error) {
			if invocation.CallID != "lookup-call-1" || invocation.Args.Query != "weather" {
				t.Errorf("tool invocation = %#v", invocation)
			}
			return tools.Result{Text: "clear"}, nil
		},
	)
	registry := tools.NewRegistry()
	mustRegisterAdapterTestTool(t, registry, tool)
	providerAdapter := GoogleInteractionsProvider{
		Endpoint: server.URL + "/v1beta/interactions", APIKey: "google-test-key", Model: model.ID,
		CostModel: model, HTTPClient: server.Client(),
	}
	result := runAdapterEngine(t, providerAdapter, registry, engine.Options{RunID: "google-interactions-run"}, "Use the lookup tool when needed.", "What is the weather?")
	if result.Status != engine.Completed || !strings.Contains(result.Output, "Checking now.") || !strings.Contains(result.Output, "The weather is clear.") {
		t.Fatalf("engine result = %#v", result)
	}
	if len(requests) != 2 {
		t.Fatalf("request count = %d, want first turn plus tool follow-up", len(requests))
	}
	for index, body := range requests {
		var store, stream bool
		var generation map[string]json.RawMessage
		if err := json.Unmarshal(body["store"], &store); err != nil || store {
			t.Fatalf("request %d store = %s, want false", index+1, body["store"])
		}
		if err := json.Unmarshal(body["stream"], &stream); err != nil || !stream {
			t.Fatalf("request %d stream = %s, want true", index+1, body["stream"])
		}
		if err := json.Unmarshal(body["generation_config"], &generation); err != nil {
			t.Fatalf("request %d generation_config: %v", index+1, err)
		}
		var cacheControl googleRequestCacheControl
		if err := json.Unmarshal(body["cache_control"], &cacheControl); err != nil || cacheControl.Mode != "off" {
			t.Fatalf("request %d cache_control = %s", index+1, body["cache_control"])
		}
		for _, field := range []string{"temperature", "top_p"} {
			if _, exists := generation[field]; exists {
				t.Fatalf("request %d includes unsupported generation field %q: %s", index+1, field, body["generation_config"])
			}
		}
		var streamArguments bool
		if err := json.Unmarshal(generation["stream_function_call_arguments"], &streamArguments); err != nil || !streamArguments {
			t.Fatalf("request %d stream_function_call_arguments = %s", index+1, generation["stream_function_call_arguments"])
		}
	}
}

func TestGoogleInteractionsRejectsMissingFunctionIdentity(t *testing.T) {
	output := googleStreamOutput{steps: map[int]*googleStepStream{}}
	err := startGoogleStep(0, json.RawMessage(`{"type":"function_call","name":"lookup"}`), &output, func(provider.StreamEvent) bool { return true })
	if err == nil || !strings.Contains(err.Error(), "omitted ID or name") {
		t.Fatalf("error = %v", err)
	}
}

func TestGoogleInteractionsModelReasoningUsesNativeThinkingLevel(t *testing.T) {
	for _, test := range []struct {
		model string
		level provider.ReasoningLevel
	}{
		{model: "gemini-3.8-flash", level: provider.ReasoningLevelLow},
		{model: "gemini-4-hydrogen", level: provider.ReasoningLevelMedium},
		{model: "gemini-4-carbon", level: provider.ReasoningLevelHigh},
		{model: "gemini-4-neon", level: provider.ReasoningLevelXHigh},
	} {
		t.Run(test.model, func(t *testing.T) {
			model, ok := catalog.FindModel(catalog.ProviderGoogle, test.model)
			if !ok {
				t.Fatal("missing Google catalog model")
			}
			p := GoogleInteractionsProvider{Endpoint: "https://example.invalid/v1beta/interactions", APIKey: "key", Model: model.ID, CostModel: model}
			prepared, err := p.PrepareRequest(context.Background(), provider.Request{
				Messages:  []session.Message{{Role: session.User, Content: "hello"}},
				Reasoning: provider.ReasoningSelection{Level: test.level},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer prepared.Close()
			request := prepared.(*googlePrepared)
			var body struct {
				GenerationConfig struct {
					ThinkingLevel string `json:"thinking_level"`
				} `json:"generation_config"`
			}
			if err := json.Unmarshal(request.body, &body); err != nil {
				t.Fatal(err)
			}
			if body.GenerationConfig.ThinkingLevel != string(test.level) {
				t.Fatalf("thinking_level = %q, want %q", body.GenerationConfig.ThinkingLevel, test.level)
			}
		})
	}
}

func TestGoogleInteractionsPreservesGemini25FlashLiteDefaultOff(t *testing.T) {
	model, ok := catalog.FindModel(catalog.ProviderGoogle, "gemini-2.5-flash-lite")
	if !ok {
		t.Fatal("missing Google 2.5 Flash-Lite model")
	}
	if model.Reasoning.Kind != provider.ReasoningKindEffort || model.Reasoning.DefaultLevel != provider.ReasoningLevelOff || !model.Reasoning.DisableSupported {
		t.Fatalf("native reasoning capability = %#v", model.Reasoning)
	}
	p := GoogleInteractionsProvider{Endpoint: "https://example.invalid/v1beta/interactions", APIKey: "key", Model: model.ID, CostModel: model}
	for _, test := range []struct {
		name     string
		level    provider.ReasoningLevel
		wantWire string
	}{
		{name: "default off", level: provider.ReasoningLevelOff},
		{name: "low", level: provider.ReasoningLevelLow, wantWire: "low"},
	} {
		t.Run(test.name, func(t *testing.T) {
			prepared, err := p.PrepareRequest(context.Background(), provider.Request{
				Messages:  []session.Message{{Role: session.User, Content: "hello"}},
				Reasoning: provider.ReasoningSelection{Level: test.level},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer prepared.Close()
			var body struct {
				GenerationConfig struct {
					ThinkingLevel string `json:"thinking_level"`
				} `json:"generation_config"`
			}
			if err := json.Unmarshal(prepared.(*googlePrepared).body, &body); err != nil {
				t.Fatal(err)
			}
			if body.GenerationConfig.ThinkingLevel != test.wantWire {
				t.Fatalf("thinking_level = %q, want %q", body.GenerationConfig.ThinkingLevel, test.wantWire)
			}
		})
	}
	for _, selection := range []provider.ReasoningSelection{
		{BudgetTokens: 1024},
		{Level: provider.ReasoningLevelXHigh},
	} {
		if _, err := p.PrepareRequest(context.Background(), provider.Request{
			Messages: []session.Message{{Role: session.User, Content: "hello"}}, Reasoning: selection,
		}); err == nil {
			t.Fatalf("accepted unsupported reasoning selection %+v", selection)
		}
	}
}

func TestGoogleInteractionsResolvesOnlyAuthorizedAttachments(t *testing.T) {
	model, _ := catalog.FindModel(catalog.ProviderGoogle, "gemini-3.8-flash")
	attachment := session.MessageAttachment{ResourceRef: "secret-resource-ref", MIMEType: "image/png", Name: "chart.png", SizeBytes: 2}
	called := 0
	p := GoogleInteractionsProvider{
		Endpoint: "https://example.invalid/v1beta/interactions", APIKey: "key", Model: model.ID, CostModel: model,
		ResolveAttachment: func(_ context.Context, got session.MessageAttachment) (GoogleInteractionAttachment, error) {
			called++
			if got.ResourceRef != attachment.ResourceRef || got.Name != attachment.Name {
				t.Fatalf("resolver received descriptor = %#v", got)
			}
			return GoogleInteractionAttachment{Kind: "image", MIMEType: "image/png", Data: []byte{1, 2}}, nil
		},
	}
	prepared, err := p.PrepareRequest(context.Background(), provider.Request{
		Messages: []session.Message{{Role: session.User, Content: "describe", Attachments: []session.MessageAttachment{attachment}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer prepared.Close()
	if called != 1 {
		t.Fatalf("resolver calls = %d, want 1", called)
	}
	body := string(prepared.(*googlePrepared).body)
	if !strings.Contains(body, `"type":"image"`) || !strings.Contains(body, `"data":"AQI="`) || strings.Contains(body, attachment.ResourceRef) {
		t.Fatalf("authorized media was not rendered safely: %s", body)
	}

	withoutResolver := p
	withoutResolver.ResolveAttachment = nil
	if _, err := withoutResolver.PrepareRequest(context.Background(), provider.Request{
		Messages: []session.Message{{Role: session.User, Content: "describe", Attachments: []session.MessageAttachment{attachment}}},
	}); err == nil {
		t.Fatal("attachment without an authorized resolver was accepted")
	}

	denied := p
	denied.ResolveAttachment = func(context.Context, session.MessageAttachment) (GoogleInteractionAttachment, error) {
		return GoogleInteractionAttachment{}, errors.New("authorization denied")
	}
	if _, err := denied.PrepareRequest(context.Background(), provider.Request{
		Messages: []session.Message{{Role: session.User, Content: "describe", Attachments: []session.MessageAttachment{attachment}}},
	}); err == nil || !strings.Contains(err.Error(), "authorization denied") {
		t.Fatalf("denied attachment error = %v", err)
	}
}

func TestGoogleInteractionsDocumentMIMETypesMatchNativeAPI(t *testing.T) {
	for _, mimeType := range []string{"application/pdf", "text/csv", "application/vnd.openxmlformats-officedocument.wordprocessingml.document"} {
		if !supportedGoogleDocumentMIMEType(mimeType) {
			t.Errorf("supported Google document MIME %q rejected", mimeType)
		}
	}
	for _, mimeType := range []string{"application/json", "text/plain", "application/yaml", "application/zip"} {
		if supportedGoogleDocumentMIMEType(mimeType) {
			t.Errorf("unsupported Google document MIME %q accepted", mimeType)
		}
	}
	for _, mimeType := range []string{"application/json", "text/plain", "application/yaml"} {
		content, err := googleAttachmentContent(GoogleInteractionAttachment{Kind: "document", MIMEType: mimeType, Data: []byte("authorized text")})
		if err != nil || content.Type != "text" || content.Text != "authorized text" {
			t.Errorf("text document %q = %#v, %v", mimeType, content, err)
		}
	}
	if _, err := googleAttachmentContent(GoogleInteractionAttachment{Kind: "document", MIMEType: "application/json", URI: "https://example.test/data.json"}); err == nil {
		t.Fatal("text-like URI bypassed UTF-8 attachment resolution")
	}
}

func TestGoogleInteractionsCompleteInitialFunctionArgumentsInStream(t *testing.T) {
	var events []provider.StreamEvent
	output := googleStreamOutput{steps: map[int]*googleStepStream{}}
	if err := startGoogleStep(0, json.RawMessage(`{"type":"function_call","id":"call-1","name":"lookup","arguments":{"rank":1.0}}`), &output, func(event provider.StreamEvent) bool {
		events = append(events, event)
		return true
	}); err != nil {
		t.Fatal(err)
	}
	if len(events) != 2 || events[0].Type != provider.ToolCallStart || events[1].Type != provider.ToolCallDelta || events[1].Text != `{"rank":1.0}` {
		t.Fatalf("initial call stream events = %#v", events)
	}
	if err := applyGoogleStepDelta(0, json.RawMessage(`{"type":"arguments_delta","arguments":"{}"}`), &output, func(event provider.StreamEvent) bool {
		events = append(events, event)
		return true
	}); err == nil {
		t.Fatal("accepted argument deltas after complete initial arguments")
	}
}

func TestGoogleInteractionsNormalizesGoogleUsageWithoutDoubleCountingThoughts(t *testing.T) {
	outputTokens, thoughtTokens := int64(23), int64(49)
	usage := normalizeGoogleUsage(&googleUsage{OutputTokens: &outputTokens, ThoughtTokens: &thoughtTokens}, catalog.Model{})
	if usage.OutputTokens != 23 || usage.ReasoningTokens != 49 || usage.OutputIncludesReasoning {
		t.Fatalf("Google usage = %#v", usage)
	}
}

func TestGoogleInteractionsRetainsThoughtOnlyNativeHistory(t *testing.T) {
	input, err := googleMarshalSteps(googleUserInputStep{Type: "user_input", Content: []googleInteractionContent{{Type: "text", Text: "hello"}}})
	if err != nil {
		t.Fatal(err)
	}
	history := googleNativeHistory{Steps: input}
	output, err := googleMarshalSteps(googleThoughtStep{Type: "thought", Signature: "signed-only-thought"})
	if err != nil {
		t.Fatal(err)
	}
	model, _ := catalog.FindModel(catalog.ProviderGoogle, "gemini-3.8-flash")
	adapter := GoogleInteractionsProvider{Endpoint: "https://example.invalid/v1beta/interactions", APIKey: "key", Model: model.ID, CostModel: model}
	stateIdentity := googleInteractionsHash(struct {
		Endpoint, Model, StateIdentity, APIKey string
	}{adapter.Endpoint, adapter.Model, "", adapter.APIKey})
	state, err := commitGoogleHistory(history, stateIdentity, output)
	if err != nil || state == nil {
		t.Fatalf("thought-only state = %#v, error = %v", state, err)
	}
	records, err := decodeGoogleHistory(state, stateIdentity)
	if err != nil || len(records) != 1 {
		t.Fatalf("thought-only records = %#v, error = %v", records, err)
	}
	prepared, err := adapter.PrepareRequest(context.Background(), provider.Request{
		Messages: []session.Message{
			{Role: session.User, Content: "hello"},
			{Role: session.Assistant, Reasoning: "private thought"},
		},
		PreviousState: state,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer prepared.Close()
	var body googleInteractionsRequest
	if err := json.Unmarshal(prepared.(*googlePrepared).body, &body); err != nil {
		t.Fatal(err)
	}
	var gotThought googleThoughtStep
	found := false
	for _, raw := range body.Input {
		var head struct {
			Type string `json:"type"`
		}
		_ = json.Unmarshal(raw, &head)
		if head.Type == "thought" {
			if err := decodeGoogleJSON(raw, &gotThought); err != nil {
				t.Fatal(err)
			}
			found = true
		}
	}
	if !found || gotThought.Signature != "signed-only-thought" {
		t.Fatalf("native thought history was not replayed: found=%v thought=%+v", found, gotThought)
	}
	summary := provider.Request{Compaction: true, PreviousState: state,
		Tools:              []tools.ToolDefinition{{Name: "read", InputSchema: map[string]any{"type": "object"}}},
		CompactionConsumed: []session.Message{{Role: session.User, Content: "hello"}},
		Messages:           []session.Message{{Role: session.User, Content: "checkpoint"}, {Role: session.Assistant, Reasoning: "private thought"}, {Role: session.User, Content: "directive"}},
	}
	frozen, err := adapter.PrepareRequest(t.Context(), summary)
	if err != nil {
		t.Fatal(err)
	}
	defer frozen.Close()
	wire := frozen.(*googlePrepared)
	var compact googleInteractionsRequest
	if err := json.Unmarshal(wire.body, &compact); err != nil {
		t.Fatal(err)
	}
	if wire.stateAllowed || len(compact.Tools) != 1 || compact.GenerationConfig.ToolChoice != body.GenerationConfig.ToolChoice || len(compact.Input) != 3 || !strings.Contains(string(compact.Input[0]), "checkpoint") || string(compact.Input[1]) != string(body.Input[1]) {
		t.Fatal("Google summary lost declarations, signed step or execution boundary")
	}
	summary.Messages[1] = session.Message{Role: session.Assistant, Content: "drift"}
	if _, err := adapter.PrepareRequest(t.Context(), summary); err == nil {
		t.Fatal("changed native output accepted")
	}

}

func TestGoogleInteractionsStatusUpdateUsesNativeTopLevelStatus(t *testing.T) {
	var output []provider.StreamEvent
	result, _, err := readGoogleInteractionsSSE(strings.NewReader(strings.Join([]string{
		`data: {"event_type":"interaction.status_update","interaction_id":"interaction-1","status":"requires_action"}`,
		"",
	}, "\n\n")), func(event provider.StreamEvent) bool {
		output = append(output, event)
		return true
	})
	if !errors.Is(err, provider.ErrStreamMissingTerminal) {
		t.Fatalf("terminal error = %v, want missing terminal", err)
	}
	if result.Status != "requires_action" || len(output) != 0 {
		t.Fatalf("status = %q, emitted events = %#v", result.Status, output)
	}
}

func TestGoogleInteractionsRejectsUnstoppedStreamSteps(t *testing.T) {
	var output []provider.StreamEvent
	_, _, err := readGoogleInteractionsSSE(strings.NewReader(strings.Join([]string{
		`data: {"event_type":"step.start","index":0,"step":{"type":"model_output"}}`,
		`data: {"event_type":"step.delta","index":0,"delta":{"type":"text","text":"partial"}}`,
		`data: {"event_type":"interaction.completed","interaction":{"id":"interaction-1","status":"completed","steps":[{"type":"model_output","content":[{"type":"text","text":"partial"}]}]}}`,
		"",
	}, "\n\n")), func(event provider.StreamEvent) bool {
		output = append(output, event)
		return true
	})
	if err == nil || !strings.Contains(err.Error(), "unfinished output step") {
		t.Fatalf("stream error = %v, want unfinished step", err)
	}
	if len(output) == 0 || output[len(output)-1].Type != provider.Delta {
		t.Fatalf("streamed output events = %#v", output)
	}
}

func writeGoogleInteractionSSE(t *testing.T, w http.ResponseWriter, events ...any) {
	t.Helper()
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
	for _, event := range events {
		value, err := json.Marshal(event)
		if err != nil {
			t.Error(err)
			return
		}
		if _, err := fmt.Fprintf(w, "data: %s\n\n", value); err != nil {
			t.Error(err)
			return
		}
	}
}

func mustRawJSON(t *testing.T, value any) []byte {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
