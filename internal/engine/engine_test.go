package engine_test

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/engine"
	"github.com/floegence/floret/v7/internal/event"
	"github.com/floegence/floret/v7/internal/provider"
	"github.com/floegence/floret/v7/internal/provider/cache"
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/session/artifact"
	"github.com/floegence/floret/v7/internal/session/compaction"
	"github.com/floegence/floret/v7/internal/session/contextpolicy"
	"github.com/floegence/floret/v7/internal/testing/harness"
	"github.com/floegence/floret/v7/internal/testing/tooltest"
	"github.com/floegence/floret/v7/observation"
	"github.com/floegence/floret/v7/tools"
)

func TestRunDirectAnswerCompletesThroughNaturalStop(t *testing.T) {
	rec := &event.Recorder{}
	p := harness.NewScriptedProvider(
		harness.Step(harness.Text("I checked it."), harness.Done()),
	)
	e := newTestEngine(p, rec)

	got := e.Run(context.Background(), "do the thing")

	if got.Status != engine.Completed || got.Output != "I checked it." {
		t.Fatalf("status = %s, want completed: %v", got.Status, got.Err)
	}
	if got.CompletionReason != engine.CompletionReasonNaturalStop || got.FinishReason != provider.FinishStop {
		t.Fatalf("completion metadata = %#v", got)
	}
	messages, err := e.Store.Transcript("run")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(messages, func(msg session.Message) bool {
		return msg.Role == session.Assistant && msg.Content == "I checked it."
	}) {
		t.Fatalf("assistant final text was not persisted: %#v", messages)
	}
	if !slices.ContainsFunc(rec.Events, func(ev event.Event) bool {
		return ev.Type == event.ProviderFinish && ev.FinishReason == string(provider.FinishStop) && ev.RawFinishReason == "stop"
	}) {
		t.Fatalf("provider finish event missing: %#v", rec.Events)
	}
	assertEventOrder(t, rec.Events, event.StepStart, event.ProviderRequest, event.ProviderDelta, event.ProviderFinish, event.StepEnd, event.RunEnd)
}

func TestNewRequiresProvider(t *testing.T) {
	if _, err := engine.New(engine.Config{}); err == nil || !strings.Contains(err.Error(), "provider is required") {
		t.Fatalf("New without provider error = %v", err)
	}
}

func TestRunFailureOriginIsExplicit(t *testing.T) {
	t.Run("provider", func(t *testing.T) {
		providerErr := errors.New("provider unavailable")
		p := harness.NewScriptedProvider()
		p.Errs[1] = providerErr
		e := newTestEngine(p, &event.Recorder{})

		got := e.Run(context.Background(), "work")

		if got.Status != engine.Failed || got.FailureOrigin != engine.FailureOriginProvider || !errors.Is(got.Err, providerErr) {
			t.Fatalf("result = %#v, want provider failure", got)
		}
	})

	t.Run("storage", func(t *testing.T) {
		storeErr := errors.New("transcript unavailable")
		e := newTestEngine(harness.NewScriptedProvider(), &event.Recorder{})
		e.Store = transcriptErrorStore{err: storeErr}

		got := e.Run(context.Background(), "work")

		if got.Status != engine.Failed || got.FailureOrigin != engine.FailureOriginStorage || !errors.Is(got.Err, storeErr) {
			t.Fatalf("result = %#v, want storage failure", got)
		}
	})

	t.Run("contract", func(t *testing.T) {
		contractErr := errors.New("invalid tool surface")
		e := newTestEngine(harness.NewScriptedProvider(), &event.Recorder{})
		e.Options.ToolSurfaceProvider = func(context.Context, engine.ToolSurfaceRequest) (engine.ToolSurface, error) {
			return engine.ToolSurface{}, contractErr
		}

		got := e.Run(context.Background(), "work")

		if got.Status != engine.Failed || got.FailureOrigin != engine.FailureOriginContract || !errors.Is(got.Err, contractErr) {
			t.Fatalf("result = %#v, want contract failure", got)
		}
	})
}

func TestHostCallbackCancellationReturnsCancelled(t *testing.T) {
	t.Run("initial tool surface", func(t *testing.T) {
		e := newTestEngine(harness.NewScriptedProvider(), &event.Recorder{})
		e.Options.ToolSurfaceProvider = func(context.Context, engine.ToolSurfaceRequest) (engine.ToolSurface, error) {
			return engine.ToolSurface{}, context.Canceled
		}
		got := e.Run(context.Background(), "work")
		if got.Status != engine.Cancelled || got.FailureOrigin != engine.FailureOriginCancelled || !errors.Is(got.Err, context.Canceled) {
			t.Fatalf("result = %#v, want cancelled", got)
		}
	})

	t.Run("refreshed tool surface", func(t *testing.T) {
		calls := 0
		e := newTestEngine(harness.NewScriptedProvider(), &event.Recorder{})
		e.Options.ToolSurfaceProvider = func(context.Context, engine.ToolSurfaceRequest) (engine.ToolSurface, error) {
			calls++
			if calls == 1 {
				return engine.ToolSurface{}, nil
			}
			return engine.ToolSurface{}, context.Canceled
		}
		got := e.Run(context.Background(), "work")
		if got.Status != engine.Cancelled || got.FailureOrigin != engine.FailureOriginCancelled || !errors.Is(got.Err, context.Canceled) {
			t.Fatalf("result = %#v, want cancelled", got)
		}
	})

	t.Run("stop hook", func(t *testing.T) {
		e := newTestEngine(harness.NewScriptedProvider(harness.Step(harness.Text("done"), harness.Done())), &event.Recorder{})
		e.StopHook = func(context.Context, engine.StopHookContext) (engine.StopHookResult, error) {
			return engine.StopHookResult{}, context.Canceled
		}
		got := e.Run(context.Background(), "work")
		if got.Status != engine.Cancelled || got.FailureOrigin != engine.FailureOriginCancelled || !errors.Is(got.Err, context.Canceled) {
			t.Fatalf("result = %#v, want cancelled", got)
		}
	})
}

func TestOptionsReturnsDeepCopyWithoutProviderToolDefinitions(t *testing.T) {
	eng, err := engine.New(engine.Config{
		Provider: harness.NewScriptedProvider(harness.Step(harness.Text("ok"), harness.Done())),
		Options: engine.Options{
			RunID: "run",
			HostedToolDefinitions: []provider.HostedToolDefinition{{
				Name:       "web_search",
				Type:       "web_search",
				Parameters: map[string]any{"nested": map[string]any{"value": "original"}},
			}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	first := eng.Options()
	first.HostedToolDefinitions[0].Parameters["nested"].(map[string]any)["value"] = "mutated"
	second := eng.Options()
	if got := second.HostedToolDefinitions[0].Parameters["nested"].(map[string]any)["value"]; got != "original" {
		t.Fatalf("Options did not deep copy hosted tool params: %#v", second.HostedToolDefinitions)
	}
}

func TestNaturalStopHookCanRequestAuditableContinuation(t *testing.T) {
	rec := &event.Recorder{}
	p := harness.NewScriptedProvider(
		harness.Step(harness.Text("draft "), harness.Done()),
		harness.Step(harness.Text("final"), harness.Done()),
	)
	e := newTestEngine(p, rec)
	hookCalls := 0
	e.StopHook = func(_ context.Context, ctx engine.StopHookContext) (engine.StopHookResult, error) {
		hookCalls++
		if hookCalls == 1 {
			if ctx.LastAssistant.Content != "draft " || ctx.FinishReason != provider.FinishStop {
				t.Fatalf("hook context = %#v", ctx)
			}
			return engine.StopHookResult{Continue: true, Prompt: "Verify the remaining work.", Reason: "verify"}, nil
		}
		return engine.StopHookResult{}, nil
	}

	got := e.Run(context.Background(), "do the thing")

	if got.Status != engine.Completed || got.Output != "draft final" || got.CompletionReason != engine.CompletionReasonNaturalStop {
		t.Fatalf("result = %#v", got)
	}
	if hookCalls != 2 {
		t.Fatalf("hook calls = %d, want 2", hookCalls)
	}
	if len(p.Requests) != 2 {
		t.Fatalf("requests = %d, want 2", len(p.Requests))
	}
	if !slices.ContainsFunc(p.Requests[1].Messages, func(msg session.Message) bool {
		return msg.Role == session.User && msg.Content == "Verify the remaining work."
	}) {
		t.Fatalf("continuation prompt missing from second provider request: %#v", p.Requests[1].Messages)
	}
	if !slices.ContainsFunc(rec.Events, func(ev event.Event) bool {
		return ev.Type == event.StepEnd && ev.ContinuationReason == string(engine.ContinueHook) && ev.Message == "verify"
	}) {
		t.Fatalf("hook continuation decision missing: %#v", rec.Events)
	}
}

func TestNaturalStopHookContinuationLimitPreventsLoops(t *testing.T) {
	p := harness.NewScriptedProvider(
		harness.Step(harness.Text("again "), harness.Done()),
		harness.Step(harness.Text("again"), harness.Done()),
	)
	e := newTestEngine(p, &event.Recorder{})
	e.Options.MaxStopHookContinuations = 1
	e.StopHook = func(context.Context, engine.StopHookContext) (engine.StopHookResult, error) {
		return engine.StopHookResult{Continue: true, Prompt: "continue"}, nil
	}

	got := e.Run(context.Background(), "loop")

	if got.Status != engine.Failed || !errors.Is(got.Err, engine.ErrStopHookLoop) {
		t.Fatalf("result = %#v, want stop hook loop failure", got)
	}
}

func TestProviderErrorFinishFailsWithFinishMetadata(t *testing.T) {
	p := harness.NewScriptedProvider(harness.Step(harness.Text("bad"), harness.DoneReason("error")))
	e := newTestEngine(p, &event.Recorder{})

	got := e.Run(context.Background(), "work")

	if got.Status != engine.Failed || !errors.Is(got.Err, engine.ErrProviderFinishError) || got.FinishReason != provider.FinishError || got.Output != "" {
		t.Fatalf("result = %#v, want provider finish error before committing text", got)
	}
}

func TestProviderCancelledFinishReturnsCancelled(t *testing.T) {
	p := harness.NewScriptedProvider(harness.Step(harness.DoneReason("cancelled")))
	e := newTestEngine(p, &event.Recorder{})

	got := e.Run(context.Background(), "work")

	if got.Status != engine.Cancelled || !errors.Is(got.Err, context.Canceled) || got.FinishReason != provider.FinishCancelled {
		t.Fatalf("result = %#v, want cancelled finish", got)
	}
}

func TestFailedTerminalRetainsBillingWithoutMeasurement(t *testing.T) {
	for _, reason := range []string{"error", "content_filter", "cancelled"} {
		t.Run(reason, func(t *testing.T) {
			p := harness.NewScriptedProvider(harness.Step(provider.StreamEvent{Type: provider.UsageEvent, Usage: provider.Usage{InputTokensReported: true, InputTokenScope: "request_input", InputTokens: 100, OutputTokens: 20, Source: provider.UsageNative}}, harness.DoneReason(reason)))
			e := newTestEngine(p, &event.Recorder{})
			result := e.Run(t.Context(), "work")
			if result.Status == engine.Completed {
				t.Fatalf("unexpected success: %+v", result)
			}
			responses, err := e.Prompt.ProviderResponses(t.Context(), "run")
			if err != nil {
				t.Fatal(err)
			}
			if len(responses) != 1 || responses[0].InputTokens != 100 || responses[0].OutputTokens != 20 || responses[0].PressureAnchor.InputMeasurementQualified || responses[0].MeasurementCommitted {
				t.Fatalf("lost billing or retained draft measurement: %+v", responses)
			}
		})
	}
}

func TestEmptyDoneRetriesThenCompletes(t *testing.T) {
	rec := &event.Recorder{}
	p := harness.NewScriptedProvider(
		harness.Step(harness.DoneReason("unknown")),
		harness.Step(harness.Text("ok"), harness.Done()),
	)
	e := newTestEngine(p, rec)

	got := e.Run(context.Background(), "work")

	if got.Status != engine.Completed || got.Output != "ok" {
		t.Fatalf("result = %#v", got)
	}
	if !hasEvent(rec.Events, event.ProviderRetry) {
		t.Fatalf("empty done did not trigger provider retry: %#v", rec.Events)
	}
}

func TestRunTurnUsesCallerSuppliedHistoryWithoutAppendingUserText(t *testing.T) {
	p := harness.NewScriptedProvider(harness.Step(harness.Text("ok"), harness.Done()))
	e := newTestEngine(p, &event.Recorder{})
	originalStore := session.NewMemoryStore()
	if err := originalStore.AppendTranscript("run", session.Message{Role: session.User, Content: "existing"}); err != nil {
		t.Fatal(err)
	}
	e.Store = originalStore
	e.Options.RunID = "original-run"
	e.Options.ThreadID = "original-session"
	result := e.RunTurn(context.Background(), engine.RunInput{
		RunID:    "turn",
		ThreadID: "thread",
		TraceID:  "turn",
		History: []session.Message{
			{Role: session.User, Content: "caller-owned user"},
			{Role: session.Assistant, Content: "previous"},
		},
	})
	if result.Status != engine.Completed {
		t.Fatalf("result = %#v", result)
	}
	if len(p.Requests) != 1 {
		t.Fatalf("requests = %d", len(p.Requests))
	}
	if got := p.Requests[0].Messages; len(got) != 3 || got[1].Content != "caller-owned user" || got[2].Content != "previous" {
		t.Fatalf("RunTurn should use supplied history exactly after system prompt: %#v", got)
	}
	if countUserMessages(result.Messages, "caller-owned user") != 1 {
		t.Fatalf("RunTurn duplicated caller-owned user message: %#v", result.Messages)
	}
	if e.Store != originalStore {
		t.Fatalf("RunTurn did not restore original store")
	}
	if e.Options.RunID != "original-run" || e.Options.ThreadID != "original-session" {
		t.Fatalf("RunTurn did not restore options: %#v", e.Options)
	}
	originalMessages, err := originalStore.Transcript("run")
	if err != nil {
		t.Fatal(err)
	}
	if len(originalMessages) != 1 || originalMessages[0].Content != "existing" {
		t.Fatalf("RunTurn polluted original store: %#v", originalMessages)
	}
}

func TestSupplementalContextIsEphemeralProviderOverlay(t *testing.T) {
	const sentinel = "SUPPLEMENTAL-SECRET-7f8b"
	rec := &event.Recorder{}
	p := harness.NewScriptedProvider(harness.Step(harness.Text("done"), harness.Done()))
	promptStore := cache.NewMemoryStore()
	e := newTestEngine(p, rec)
	e.Prompt = promptStore
	result := e.RunTurn(context.Background(), engine.RunInput{
		RunID: "run-supplemental", ThreadID: "thread", TurnID: "turn", PromptScopeID: "thread",
		History: []session.Message{{
			Role: session.User, EntryID: "user-reference-only",
			References: []session.MessageReference{{ReferenceID: "context:0", Kind: session.MessageReferenceText, Label: "quote", Text: "public display"}},
		}},
		SupplementalContext: []engine.TurnSupplementalContextItem{{Kind: "linked_context", Text: sentinel}},
	})
	if result.Status != engine.Completed || result.Err != nil {
		t.Fatalf("result=%#v", result)
	}
	if len(p.Requests) != 1 {
		t.Fatalf("provider requests=%d, want 1", len(p.Requests))
	}
	visible := 0
	for _, message := range p.Requests[0].Messages {
		if strings.Contains(message.Content, sentinel) {
			visible++
			if message.EntryID != "" || len(message.References) != 0 || len(message.Attachments) != 0 {
				t.Fatalf("ephemeral provider message has durable identity: %#v", message)
			}
		}
	}
	if visible != 1 {
		t.Fatalf("provider saw supplemental %d times in %#v", visible, p.Requests[0].Messages)
	}
	assertJSONExcludesString(t, "raw plan", p.Requests[0].RawPlan, sentinel)
	segments, err := promptStore.Segments(context.Background(), p.Requests[0].PromptScopeID, p.Requests[0].Provider, p.Requests[0].Model)
	if err != nil {
		t.Fatal(err)
	}
	assertJSONExcludesString(t, "prompt segments", segments, sentinel)
	requests, err := promptStore.ProviderRequests(context.Background(), "thread")
	if err != nil {
		t.Fatal(err)
	}
	responses, err := promptStore.ProviderResponses(context.Background(), "thread")
	if err != nil {
		t.Fatal(err)
	}
	if len(requests) != 1 || !requests[0].HasEphemeralOverlay || len(responses) != 0 {
		t.Fatalf("supplemental checkpoint=%#v responses=%#v, want one redacted request and no response", requests, responses)
	}
	if requests[0].ProviderPayloadHash != "" || requests[0].PreviousResponseID != "" || requests[0].RequestEstimate != (contextpolicy.RequestEstimate{}) || requests[0].ProjectedPressure != (contextpolicy.ContextPressure{}) || requests[0].RequestShape != (cache.RequestShapeHashes{}) {
		t.Fatalf("supplemental checkpoint retained overlay-derived metadata: %#v", requests[0])
	}
	requestEvent := firstEvent(rec.Snapshot(), event.ProviderRequest)
	requestMetadata, ok := requestEvent.Metadata.(map[string]any)
	if !ok || requestMetadata["has_ephemeral_overlay"] != true {
		t.Fatalf("supplemental request event metadata=%#v", requestEvent.Metadata)
	}
	for _, key := range []string{"request_estimate", "context_pressure", "prefix_tokens", "message_tokens", "tool_definition_tokens", "estimated_input_tokens", "projected_input_tokens", "request_safe_limit"} {
		if _, ok := requestMetadata[key]; ok {
			t.Fatalf("supplemental request event retained %q: %#v", key, requestEvent.Metadata)
		}
	}
	assertJSONExcludesString(t, "result messages", result.Messages, sentinel)
	assertJSONExcludesString(t, "events", rec.Snapshot(), sentinel)
}

func TestSupplementalContextFencesProviderContinuationState(t *testing.T) {
	previous := &provider.State{Kind: "responses", ID: "state-before"}
	secret := &provider.State{Kind: "responses", ID: "state-from-supplemental"}
	p := harness.NewScriptedProvider(harness.Step(
		harness.Text("done"),
		provider.StreamEvent{Type: provider.Done, Reason: "stop", ResponseState: secret},
	))
	e := newTestEngine(p, &event.Recorder{})
	result := e.RunTurn(context.Background(), engine.RunInput{
		RunID: "run-state-fence", ThreadID: "thread", TurnID: "turn", PromptScopeID: "thread",
		PreviousProviderState: previous,
		History:               []session.Message{{Role: session.User, Content: "inspect", EntryID: "user-turn"}},
		SupplementalContext:   []engine.TurnSupplementalContextItem{{Kind: "linked_context", Text: "private context"}},
	})
	if result.Status != engine.Completed || result.Err != nil {
		t.Fatalf("result=%#v", result)
	}
	if len(p.Requests) != 1 || p.Requests[0].PreviousState != nil {
		t.Fatalf("supplemental request reused provider state: %#v", p.Requests)
	}
	if result.ProviderState != nil || result.ProviderStateFresh {
		t.Fatalf("supplemental result exposed continuation state: state=%#v fresh=%t", result.ProviderState, result.ProviderStateFresh)
	}
}

func TestSupplementalContextRejectsCachePolicyReenabledByNormalizer(t *testing.T) {
	p := &hashingProvider{
		ScriptedProvider: harness.NewScriptedProvider(harness.Step(harness.Text("must not run"), harness.Done())),
		cache: cache.CachePolicy{
			Enabled:            true,
			Retention:          cache.RetentionInMemory,
			PreferContinuation: true,
		},
	}
	e := newTestEngine(p, &event.Recorder{})
	result := e.RunTurn(context.Background(), engine.RunInput{
		RunID: "run-cache-fence", ThreadID: "thread", TurnID: "turn", PromptScopeID: "thread",
		History:             []session.Message{{Role: session.User, Content: "inspect", EntryID: "user-turn"}},
		SupplementalContext: []engine.TurnSupplementalContextItem{{Kind: "linked_context", Text: "private context"}},
	})
	if result.Status != engine.Failed || result.Err == nil || !strings.Contains(result.Err.Error(), "supplemental context cache fence") {
		t.Fatalf("result=%#v, want cache fence failure", result)
	}
	if len(p.Requests) != 0 {
		t.Fatalf("provider received fenced request: %#v", p.Requests)
	}
}

func assertJSONExcludesString(t *testing.T, name string, value any, forbidden string) {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("marshal %s: %v", name, err)
	}
	if strings.Contains(string(raw), forbidden) {
		t.Fatalf("%s contains %q: %s", name, forbidden, raw)
	}
}

func TestRunTurnConcurrentSameEngineIsolatesTurnState(t *testing.T) {
	p := newBarrierProvider(2)
	e := newTestEngine(p, &event.Recorder{})
	e.Options.RunID = "base-run"
	e.Options.ThreadID = "base-session"

	var wg sync.WaitGroup
	results := make([]engine.Result, 2)
	inputs := []engine.RunInput{
		{RunID: "turn-a", ThreadID: "thread-a", TraceID: "turn-a", History: []session.Message{{Role: session.User, Content: "alpha"}}},
		{RunID: "turn-b", ThreadID: "thread-b", TraceID: "turn-b", History: []session.Message{{Role: session.User, Content: "beta"}}},
	}
	for i := range inputs {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx] = e.RunTurn(context.Background(), inputs[idx])
		}(i)
	}
	wg.Wait()

	for i, result := range results {
		if result.Status != engine.Completed || result.Output == "" {
			t.Fatalf("result %d = %#v", i, result)
		}
		if e.Options.RunID != "base-run" || e.Options.ThreadID != "base-session" {
			t.Fatalf("RunTurn mutated receiver options: %#v", e.Options)
		}
	}
	requests := p.Requests()
	if len(requests) != 2 {
		t.Fatalf("requests = %d, want 2", len(requests))
	}
	seen := map[string]provider.Request{}
	for _, req := range requests {
		seen[req.RunID] = req
	}
	for _, input := range inputs {
		req, ok := seen[input.RunID]
		if !ok {
			t.Fatalf("missing request for run %s: %#v", input.RunID, requests)
		}
		if req.RunID != input.RunID {
			t.Fatalf("request scope = %#v, want run %s", req, input.RunID)
		}
		if req.PromptScopeID != input.ThreadID {
			t.Fatalf("request %s prompt scope = %q, want %q", input.RunID, req.PromptScopeID, input.ThreadID)
		}
		if !slices.ContainsFunc(req.Messages, func(msg session.Message) bool {
			return msg.Role == session.User && msg.Content == input.History[0].Content
		}) {
			t.Fatalf("request %s missing its own history: %#v", input.RunID, req.Messages)
		}
		other := "alpha"
		if input.History[0].Content == "alpha" {
			other = "beta"
		}
		if slices.ContainsFunc(req.Messages, func(msg session.Message) bool { return msg.Content == other }) {
			t.Fatalf("request %s leaked other session history: %#v", input.RunID, req.Messages)
		}
	}
}

func TestRunToolLoopFeedsResultIntoNextProviderRequest(t *testing.T) {
	rec := &event.Recorder{}
	p := harness.NewScriptedProvider(
		[]provider.StreamEvent{
			{Type: provider.ToolCalls, ToolCalls: []provider.ToolCall{{ID: "read-1", Name: "read", Args: `{"value":"README.md"}`}}},
			{Type: provider.Done},
		},
		[]provider.StreamEvent{
			{Type: provider.Delta, Text: "saw file"},
			{Type: provider.Done, Reason: "stop"},
		},
	)
	reg := tools.NewRegistry()
	mustRegister(t, reg, stringTool("read", "Read", true, tools.PermissionSpec{}, func(context.Context, string) (string, error) {
		return "file contents", nil
	}))
	e := newTestEngine(p, rec)
	e.Tools = reg

	got := e.Run(context.Background(), "inspect")

	if got.Status != engine.Completed || got.Output != "saw file" || got.CompletionReason != engine.CompletionReasonNaturalStop {
		t.Fatalf("result = %#v", got)
	}
	if len(p.Requests) != 2 {
		t.Fatalf("requests = %d, want 2", len(p.Requests))
	}
	if p.Requests[1].RawPlan.NewSegments == 0 || p.Requests[1].RawPlan.ReusedSegments == 0 {
		t.Fatalf("second provider request did not expose reused and new raw segments: %#v", p.Requests[1].RawPlan)
	}
	second := p.Requests[1].Messages
	if !slices.ContainsFunc(second, func(m session.Message) bool {
		return m.Role == session.Assistant && m.ToolCallID == "read-1" && m.ToolName == "read"
	}) {
		t.Fatalf("second provider request did not include assistant tool call message: %#v", second)
	}
	if !slices.ContainsFunc(second, func(m session.Message) bool {
		return m.Role == session.Tool && m.ToolCallID == "read-1" && m.Content == "file contents"
	}) {
		t.Fatalf("second provider request did not include bound tool result: %#v", second)
	}
	assertEventOrder(t, rec.Events, event.StepStart, event.ProviderRequest, event.ToolCall, event.ToolDispatchStarted, event.ToolResult, event.StepEnd, event.StepStart, event.ProviderRequest, event.RunEnd)
}

func TestPendingToolResultFeedsProviderVisiblePendingMessage(t *testing.T) {
	rec := &event.Recorder{}
	p := harness.NewScriptedProvider(
		harness.Step(harness.Tool("exec-1", "terminal_exec", `{"value":"npm test"}`), harness.DoneReason("tool_calls")),
		harness.Step(harness.Text("continuing"), harness.Done()),
	)
	reg := tools.NewRegistry()
	mustRegister(t, reg, tools.Define[stringArgs](
		tools.Definition{
			Name:        "terminal_exec",
			InputSchema: tools.StrictObject(map[string]any{"value": tools.String("value")}, []string{"value"}),
			Permission:  tools.PermissionSpec{Mode: tools.PermissionAllow},
		},
		nil,
		nil,
		func(context.Context, tools.Invocation[stringArgs]) (tools.Result, error) {
			return tools.Result{Pending: &tools.PendingToolResult{
				Handle:      "terminal:job:123",
				State:       tools.PendingToolResultRunning,
				Summary:     "Command is running",
				Instruction: "Do not poll. Continue only with non-overlapping work.",
			}}, nil
		},
	))
	e := newTestEngine(p, rec)
	e.Tools = reg

	got := e.Run(context.Background(), "run tests")

	if got.Status != engine.Completed || got.Output != "continuing" {
		t.Fatalf("result = %#v", got)
	}
	if len(p.Requests) != 2 {
		t.Fatalf("requests = %d, want 2", len(p.Requests))
	}
	if !slices.ContainsFunc(p.Requests[1].Messages, func(msg session.Message) bool {
		return msg.Role == session.Tool &&
			msg.ToolCallID == "exec-1" &&
			msg.ToolName == "terminal_exec" &&
			strings.Contains(msg.Content, "<pending_tool_result>") &&
			strings.Contains(msg.Content, "<handle>terminal:job:123</handle>")
	}) {
		t.Fatalf("second provider request missing pending tool result: %#v", p.Requests[1].Messages)
	}
	if !slices.ContainsFunc(rec.Events, func(ev event.Event) bool {
		values, _ := ev.Metadata.(map[string]any)
		return ev.Type == event.ToolResult &&
			ev.ToolID == "exec-1" &&
			values["pending_tool_result"] == true &&
			values["pending_handle"] == "terminal:job:123"
	}) {
		t.Fatalf("pending tool result event missing: %#v", rec.Events)
	}
	if !slices.ContainsFunc(got.Messages, func(msg session.Message) bool {
		return msg.Role == session.Tool &&
			msg.ToolCallID == "exec-1" &&
			msg.ToolResult != nil &&
			msg.ToolResult.Status == string(observation.ActivityStatusRunning)
	}) {
		t.Fatalf("pending tool result status was not persisted: %#v", got.Messages)
	}
}

func TestPendingToolResultBypassesTruncationProjection(t *testing.T) {
	rec := &event.Recorder{}
	p := harness.NewScriptedProvider(
		harness.Step(harness.Tool("exec-1", "terminal_exec", `{"value":"npm test"}`), harness.DoneReason("tool_calls")),
		harness.Step(harness.Text("done"), harness.Done()),
	)
	reg := tools.NewRegistry()
	mustRegister(t, reg, tools.Define[stringArgs](
		tools.Definition{
			Name:        "terminal_exec",
			InputSchema: tools.StrictObject(map[string]any{"value": tools.String("value")}, []string{"value"}),
			Permission:  tools.PermissionSpec{Mode: tools.PermissionAllow},
			OutputPolicy: tools.OutputPolicy{
				VisibleMaxBytes: 8,
				Strategy:        tools.OutputHead,
				PreserveFull:    true,
			},
		},
		nil,
		nil,
		func(context.Context, tools.Invocation[stringArgs]) (tools.Result, error) {
			return tools.Result{Pending: &tools.PendingToolResult{
				Handle:      "terminal:job:123",
				State:       tools.PendingToolResultRunning,
				Summary:     "Command is running",
				Instruction: "Do not poll.",
				Metadata:    map[string]string{"workflow": "background"},
			}, Text: "this text should not be projected"}, nil
		},
	))
	e := newTestEngine(p, rec)
	e.Tools = reg

	got := e.Run(context.Background(), "run tests")

	if got.Status != engine.Completed || got.Output != "done" {
		t.Fatalf("result = %#v", got)
	}
	if len(p.Requests) != 2 {
		t.Fatalf("requests = %d, want 2", len(p.Requests))
	}
	second := p.Requests[1].Messages
	if !slices.ContainsFunc(second, func(msg session.Message) bool {
		return msg.Role == session.Tool &&
			msg.ToolCallID == "exec-1" &&
			msg.ToolName == "terminal_exec" &&
			msg.Content == "<pending_tool_result>\n<summary>Command is running</summary>\n<instruction>Do not poll.</instruction>\n<handle>terminal:job:123</handle>\n</pending_tool_result>"
	}) {
		t.Fatalf("pending tool result should bypass truncation: %#v", second)
	}
	if !slices.ContainsFunc(rec.Events, func(ev event.Event) bool {
		values, _ := ev.Metadata.(map[string]any)
		return ev.Type == event.ToolResult &&
			values["pending_tool_result"] == true &&
			values["strategy"] == nil &&
			values["visible_bytes"] == nil
	}) {
		t.Fatalf("pending tool result event should not carry projection metadata: %#v", rec.Events)
	}
}

func TestRunMultipleToolCallsFeedAllResultsIntoNextProviderRequest(t *testing.T) {
	rec := &event.Recorder{}
	p := harness.NewScriptedProvider(
		harness.Step(
			harness.Text("checking "),
			provider.StreamEvent{Type: provider.ToolCalls, ToolCalls: []provider.ToolCall{
				{ID: "search-1", Name: "search", Args: `{"value":"weather"}`},
				{ID: "read-1", Name: "read", Args: `{"value":"forecast.md"}`},
			}},
			harness.DoneReason("tool_calls"),
		),
		harness.Step(harness.Text("done"), harness.Done()),
	)
	reg := tools.NewRegistry()
	mustRegister(t, reg, stringTool("search", "Search", true, tools.PermissionSpec{}, func(context.Context, string) (string, error) {
		return "search result", nil
	}))
	mustRegister(t, reg, stringTool("read", "Read", true, tools.PermissionSpec{}, func(context.Context, string) (string, error) {
		return "read result", nil
	}))
	e := newTestEngine(p, rec)
	e.Tools = reg

	got := e.Run(context.Background(), "inspect")

	if got.Status != engine.Completed || got.Output != "checking done" {
		t.Fatalf("result = %#v", got)
	}
	if len(p.Requests) != 2 {
		t.Fatalf("requests = %d, want 2", len(p.Requests))
	}
	second := p.Requests[1].Messages
	want := []session.Message{
		{Role: session.Assistant, ToolCallID: "search-1", ToolName: "search"},
		{Role: session.Assistant, ToolCallID: "read-1", ToolName: "read"},
		{Role: session.Tool, ToolCallID: "search-1", ToolName: "search"},
		{Role: session.Tool, ToolCallID: "read-1", ToolName: "read"},
	}
	for _, item := range want {
		if !slices.ContainsFunc(second, func(m session.Message) bool {
			return m.Role == item.Role && m.ToolCallID == item.ToolCallID && m.ToolName == item.ToolName
		}) {
			t.Fatalf("second provider request missing %#v in %#v", item, second)
		}
	}
	assertEventOrder(t, rec.Events, event.StepStart, event.ProviderRequest, event.ProviderDelta, event.ToolCall, event.ToolCall, event.ToolResult, event.ToolResult, event.StepEnd, event.StepStart, event.ProviderRequest, event.RunEnd)
}

func TestPromptCacheFreezesToolsetWhenRegistryChanges(t *testing.T) {
	p := harness.NewScriptedProvider(
		harness.Step(harness.Tool("read-1", "read", `{"value":"README.md"}`), harness.DoneReason("tool_calls")),
		harness.Step(harness.Text("ok"), harness.Done()),
	)
	reg := tools.NewRegistry()
	mustRegister(t, reg, stringTool("read", "Read original", false, tools.PermissionSpec{}, func(context.Context, string) (string, error) {
		if err := reg.Register(stringTool("write", "Added later", false, tools.PermissionSpec{}, func(context.Context, string) (string, error) {
			return "write", nil
		})); err != nil {
			t.Fatalf("register during run: %v", err)
		}
		return "content", nil
	}))
	e := newTestEngine(p, &event.Recorder{})
	e.Tools = reg

	got := e.Run(context.Background(), "inspect")

	if got.Status != engine.Completed {
		t.Fatalf("result = %#v", got)
	}
	if len(p.Requests) != 2 {
		t.Fatalf("requests = %d", len(p.Requests))
	}
	for _, req := range p.Requests {
		if !slices.ContainsFunc(req.Tools, func(tool tools.ToolDefinition) bool {
			return tool.Name == "read" && tool.Description == "Read original"
		}) {
			t.Fatalf("request toolset changed after registry mutation: %#v", req.Tools)
		}
	}
	if p.Requests[0].RawPlan.ToolsetID != p.Requests[1].RawPlan.ToolsetID || p.Requests[1].RawPlan.ToolsetEpoch != 1 {
		t.Fatalf("toolset snapshot was not reused: first=%#v second=%#v", p.Requests[0].RawPlan, p.Requests[1].RawPlan)
	}
}

func TestDynamicToolSurfaceIsFrozenForTheTurn(t *testing.T) {
	rec := &event.Recorder{}
	p := harness.NewScriptedProvider(
		harness.Step(harness.Tool("read-1", "read", `{"value":"README.md"}`), harness.DoneReason("tool_calls")),
		harness.Step(harness.Text("done"), harness.Done()),
	)
	readOnly := tools.NewRegistry()
	mustRegister(t, readOnly, stringTool("read", "Read", true, tools.PermissionSpec{Mode: tools.PermissionAllow}, func(context.Context, string) (string, error) {
		return "content", nil
	}))
	writeEnabled := tools.NewRegistry()
	mustRegister(t, writeEnabled, stringTool("read", "Read", true, tools.PermissionSpec{Mode: tools.PermissionAllow}, func(context.Context, string) (string, error) {
		return "content", nil
	}))
	mustRegister(t, writeEnabled, stringTool("write", "Write", false, tools.PermissionSpec{Mode: tools.PermissionAllow}, func(context.Context, string) (string, error) {
		return "written", nil
	}))
	e := newTestEngine(p, rec)
	e.Compactor = engine.LocalCompactionManager{Generator: boundedSummaryFixture{}}
	e.Options.HostedToolDefinitions = []provider.HostedToolDefinition{{
		Name: "default_search",
		Type: "web_search",
	}}
	e.Options.ToolSurfaceProvider = func(_ context.Context, req engine.ToolSurfaceRequest) (engine.ToolSurface, error) {
		if req.Step >= 2 && req.Phase == "provider_request" {
			return engine.ToolSurface{
				Tools: writeEnabled,
				HostedToolDefinitions: []provider.HostedToolDefinition{{
					Name: "hosted_search",
					Type: "web_search",
				}},
				SystemPrompt: "write tools are available",
				Epoch:        "write",
				Reason:       "test_switch",
			}, nil
		}
		return engine.ToolSurface{
			Tools:                 readOnly,
			HostedToolDefinitions: []provider.HostedToolDefinition{},
			SystemPrompt:          "read only tools are available",
			Epoch:                 "read",
			Reason:                "test_switch",
		}, nil
	}

	got := e.Run(context.Background(), "inspect")

	if got.Status != engine.Completed || got.Output != "done" || got.Metrics.Compactions != 0 {
		t.Fatalf("result = %#v, want frozen surface without compaction", got)
	}
	if len(p.Requests) != 2 {
		t.Fatalf("requests = %d, want 2", len(p.Requests))
	}
	if names := providerToolNames(p.Requests[0].Tools); !slices.Contains(names, "read") || slices.Contains(names, "write") {
		t.Fatalf("first request tools = %v, want read without write", names)
	}
	if len(p.Requests[0].HostedTools) != 0 {
		t.Fatalf("first request hosted tools = %#v, want none", p.Requests[0].HostedTools)
	}
	if names := providerToolNames(p.Requests[1].Tools); !slices.Contains(names, "read") || slices.Contains(names, "write") {
		t.Fatalf("second request tools = %v, want frozen read-only surface", names)
	}
	if len(p.Requests[1].HostedTools) != 0 {
		t.Fatalf("second request hosted tools = %#v, want frozen empty surface", p.Requests[1].HostedTools)
	}
	if first := p.Requests[0].Messages[0].Content; first != "read only tools are available" {
		t.Fatalf("first system prompt = %q", first)
	}
	if second := p.Requests[1].Messages[0].Content; second != "read only tools are available" {
		t.Fatalf("second system prompt = %q", second)
	}
	if p.Requests[1].RawPlan.CompactionGeneration != p.Requests[0].RawPlan.CompactionGeneration || p.Requests[1].TurnSurface.Hash != p.Requests[0].TurnSurface.Hash {
		t.Fatalf("turn surface was not frozen: first=%#v second=%#v", p.Requests[0].TurnSurface, p.Requests[1].TurnSurface)
	}
}

func TestDynamicToolSurfaceRefreshesProviderEnvelopeWhenEnabled(t *testing.T) {
	rec := &event.Recorder{}
	p := harness.NewScriptedProvider(
		harness.Step(harness.Tool("read-1", "read", `{"value":"README.md"}`), harness.DoneReason("tool_calls")),
		harness.Step(harness.Text("done"), harness.Done()),
	)
	readOnly := tools.NewRegistry()
	mustRegister(t, readOnly, stringTool("read", "Read", true, tools.PermissionSpec{Mode: tools.PermissionAllow}, func(context.Context, string) (string, error) {
		return "content", nil
	}))
	writeEnabled := tools.NewRegistry()
	mustRegister(t, writeEnabled, stringTool("read", "Read", true, tools.PermissionSpec{Mode: tools.PermissionAllow}, func(context.Context, string) (string, error) {
		return "content", nil
	}))
	mustRegister(t, writeEnabled, stringTool("write", "Write", false, tools.PermissionSpec{Mode: tools.PermissionAllow}, func(context.Context, string) (string, error) {
		return "written", nil
	}))
	e := newTestEngine(p, rec)
	e.Compactor = engine.LocalCompactionManager{Generator: boundedSummaryFixture{}}
	e.Options.HostedToolDefinitions = []provider.HostedToolDefinition{{
		Name: "default_search",
		Type: "web_search",
	}}
	e.Options.ToolSurfaceProvider = func(_ context.Context, req engine.ToolSurfaceRequest) (engine.ToolSurface, error) {
		if req.Step >= 2 && req.Phase == "provider_request" {
			return engine.ToolSurface{
				RefreshProviderSurface: true,
				Tools:                  writeEnabled,
				HostedToolDefinitions: []provider.HostedToolDefinition{{
					Name: "hosted_search",
					Type: "web_search",
				}},
				SystemPrompt: "write tools are available",
				Epoch:        "write",
				Reason:       "test_switch",
			}, nil
		}
		return engine.ToolSurface{
			RefreshProviderSurface: true,
			Tools:                  readOnly,
			HostedToolDefinitions:  []provider.HostedToolDefinition{},
			SystemPrompt:           "read only tools are available",
			Epoch:                  "read",
			Reason:                 "test_switch",
		}, nil
	}

	got := e.Run(context.Background(), "inspect")

	if got.Status != engine.Completed || got.Output != "done" || got.Metrics.Compactions != 0 {
		t.Fatalf("result = %#v, want frozen surface without compaction", got)
	}
	if len(p.Requests) != 2 {
		t.Fatalf("requests = %d, want 2", len(p.Requests))
	}
	if names := providerToolNames(p.Requests[0].Tools); !slices.Contains(names, "read") || slices.Contains(names, "write") {
		t.Fatalf("first request tools = %v, want read without write", names)
	}
	if len(p.Requests[0].HostedTools) != 0 {
		t.Fatalf("first request hosted tools = %#v, want none", p.Requests[0].HostedTools)
	}
	if names := providerToolNames(p.Requests[1].Tools); !slices.Contains(names, "read") || !slices.Contains(names, "write") {
		t.Fatalf("second request tools = %v, want refreshed write surface", names)
	}
	if len(p.Requests[1].HostedTools) != 1 {
		t.Fatalf("second request hosted tools = %#v, want refreshed hosted surface", p.Requests[1].HostedTools)
	}
	if first := p.Requests[0].Messages[0].Content; first != "read only tools are available" {
		t.Fatalf("first system prompt = %q", first)
	}
	if second := p.Requests[1].Messages[0].Content; second != "write tools are available" {
		t.Fatalf("second system prompt = %q", second)
	}
	if p.Requests[1].RawPlan.CompactionGeneration != p.Requests[0].RawPlan.CompactionGeneration || p.Requests[1].TurnSurface.Hash == p.Requests[0].TurnSurface.Hash {
		t.Fatalf("provider surface did not refresh: first=%#v second=%#v", p.Requests[0].TurnSurface, p.Requests[1].TurnSurface)
	}

	if p.Requests[0].RawPlan.RenderLineageKey == p.Requests[1].RawPlan.RenderLineageKey || p.Requests[1].PreviousState != nil || p.Requests[1].RawPlan.PreviousResponseID != "" {
		t.Fatal("changed provider surface reused its previous continuation")
	}
	if len(p.Requests[1].Messages) <= len(p.Requests[0].Messages) {
		t.Fatal("surface refresh lost canonical tool history")
	}
}

func TestDynamicToolSurfaceReceivesDetachedInitialCheckpoint(t *testing.T) {
	p := harness.NewScriptedProvider(
		harness.Step(harness.Tool("read-1", "read", `{"value":"first"}`), harness.DoneReason("tool_calls")),
		harness.Step(harness.Tool("read-2", "read", `{"value":"second"}`), harness.DoneReason("tool_calls")),
		harness.Step(harness.Text("done"), harness.Done()),
	)
	registry := tools.NewRegistry()
	mustRegister(t, registry, stringTool("read", "Read", true, tools.PermissionSpec{Mode: tools.PermissionAllow}, func(context.Context, string) (string, error) {
		return "content", nil
	}))
	e := newTestEngine(p, &event.Recorder{})
	observed := 0
	checkInitial := func(initial *engine.ProviderToolSurface) {
		t.Helper()
		if initial == nil || initial.SystemPrompt != "initial prompt" || len(initial.ToolDefinitions) != 2 || initial.ToolDefinitions[0].Name != "read" || initial.ToolDefinitions[0].InputSchema["type"] != "object" || len(initial.HostedToolDefinitions) != 1 || initial.HostedToolDefinitions[0].Options["search_context_size"] != "low" {
			t.Fatalf("initial checkpoint changed: %+v", initial)
		}
		initial.SystemPrompt = "mutated"
		initial.ToolDefinitions[0].InputSchema["type"] = "string"
		initial.HostedToolDefinitions[0].Options["search_context_size"] = "high"
		observed++
	}
	e.Options.ToolSurfaceProvider = func(_ context.Context, req engine.ToolSurfaceRequest) (engine.ToolSurface, error) {
		prompt := "initial prompt"
		if req.Phase == "init" || (req.Step == 1 && req.Phase == "provider_request") {
			if req.InitialProviderSurface != nil {
				t.Fatal("surface exists before the first provider checkpoint")
			}
		} else {
			checkInitial(req.InitialProviderSurface)
			prompt = "refreshed prompt"
		}
		return engine.ToolSurface{
			RefreshProviderSurface: true, Tools: registry, SystemPrompt: prompt,
			HostedToolDefinitions: []provider.HostedToolDefinition{{Name: "search", Type: "web_search", Options: map[string]any{"search_context_size": "low"}}},
		}, nil
	}
	if result := e.Run(t.Context(), "inspect"); result.Status != engine.Completed || observed < 4 {
		t.Fatalf("result=%+v observations=%d", result, observed)
	}
	if p.Requests[1].Messages[0].Content != "refreshed prompt" || p.Requests[2].Messages[0].Content != "refreshed prompt" {
		t.Fatal("provider surface was not refreshed")
	}
	// A fresh engine reads the same first checkpoint without a host-side mirror.
	restarted := newTestEngine(harness.NewScriptedProvider(), &event.Recorder{})
	restarted.Prompt = e.Prompt
	stop := errors.New("checkpoint inspected")
	restarted.Options.ToolSurfaceProvider = func(_ context.Context, req engine.ToolSurfaceRequest) (engine.ToolSurface, error) {
		checkInitial(req.InitialProviderSurface)
		return engine.ToolSurface{}, stop
	}
	if result := restarted.Run(t.Context(), "resume"); !errors.Is(result.Err, stop) {
		t.Fatalf("restart result=%+v", result)
	}
}

func TestDynamicToolSurfaceRefreshesBeforeDispatch(t *testing.T) {
	p := harness.NewScriptedProvider(
		harness.Step(harness.Tool("write-1", "write", `{"value":"danger"}`), harness.DoneReason("tool_calls")),
		harness.Step(harness.Text("done"), harness.Done()),
	)
	writeEnabled := tools.NewRegistry()
	writeRan := false
	mustRegister(t, writeEnabled, stringTool("write", "Write", false, tools.PermissionSpec{Mode: tools.PermissionAllow}, func(context.Context, string) (string, error) {
		writeRan = true
		return "written", nil
	}))
	readOnly := tools.NewRegistry()
	e := newTestEngine(p, &event.Recorder{})
	e.Options.ToolSurfaceProvider = func(_ context.Context, req engine.ToolSurfaceRequest) (engine.ToolSurface, error) {
		if req.Phase == "tool_dispatch" {
			return engine.ToolSurface{Tools: readOnly, Epoch: "read", Reason: "downgrade"}, nil
		}
		return engine.ToolSurface{Tools: writeEnabled, Epoch: "write", Reason: "initial"}, nil
	}

	got := e.Run(context.Background(), "inspect")

	if got.Status != engine.Completed || got.Output != "done" {
		t.Fatalf("result = %#v", got)
	}
	if writeRan {
		t.Fatalf("stale write tool should not run after dispatch-time surface refresh")
	}
	messages, err := e.Store.Transcript("run")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(messages, func(msg session.Message) bool {
		return msg.Role == session.Tool && msg.ToolName == "write" && strings.Contains(msg.Content, `tool "write" is unavailable in the current version`)
	}) {
		t.Fatalf("stale tool call should be rejected in transcript: %#v", messages)
	}
}

func TestPromptCacheActivatesNewToolsetWithoutCompaction(t *testing.T) {
	store := session.NewMemoryStore()
	promptStore := cache.NewMemoryStore()
	reg := tools.NewRegistry()
	mustRegister(t, reg, stringTool("read", "Read", false, tools.PermissionSpec{}, func(context.Context, string) (string, error) {
		return "content", nil
	}))
	firstProvider := harness.NewScriptedProvider(harness.Step(harness.Text("first"), harness.Done()))
	first := newTestEngine(firstProvider, &event.Recorder{})
	first.Store = store
	first.Prompt = promptStore
	first.Tools = reg
	first.Options.RunID = "turn-1"
	first.Options.ThreadID = "thread"
	firstResult := first.Run(context.Background(), "first")
	if firstResult.Status != engine.Completed {
		t.Fatalf("first = %#v", firstResult)
	}
	mustRegister(t, reg, stringTool("write", "Write", false, tools.PermissionSpec{}, func(context.Context, string) (string, error) {
		return "written", nil
	}))
	secondProvider := harness.NewScriptedProvider(harness.Step(harness.Text("second"), harness.Done()))
	second := newTestEngine(secondProvider, &event.Recorder{})
	second.Store = store
	second.Prompt = promptStore
	second.Tools = reg
	second.Compactor = engine.LocalCompactionManager{Generator: boundedSummaryFixture{}}
	second.Options.RunID = "turn-2"
	second.Options.ThreadID = "thread"
	if err := store.AppendTranscript("turn-2", firstResult.Messages...); err != nil {
		t.Fatal(err)
	}
	if got := second.Run(context.Background(), "second"); got.Status != engine.Completed || got.Metrics.Compactions != 0 {
		t.Fatalf("second = %#v, want new render lineage without compaction", got)
	}
	if len(secondProvider.Requests) != 1 {
		t.Fatalf("second provider requests = %d, want 1", len(secondProvider.Requests))
	}
	if firstProvider.Requests[0].RawPlan.ToolsetEpoch != 1 || secondProvider.Requests[0].RawPlan.ToolsetEpoch != 2 || secondProvider.Requests[0].RawPlan.CompactionGeneration != firstProvider.Requests[0].RawPlan.CompactionGeneration || secondProvider.Requests[0].RawPlan.RenderLineageKey == firstProvider.Requests[0].RawPlan.RenderLineageKey {
		t.Fatalf("toolset activation did not establish a new render lineage: first=%#v second=%#v", firstProvider.Requests[0].RawPlan, secondProvider.Requests[0].RawPlan)
	}
	if !slices.ContainsFunc(secondProvider.Requests[0].Tools, func(tool tools.ToolDefinition) bool { return tool.Name == "read" }) ||
		!slices.ContainsFunc(secondProvider.Requests[0].Tools, func(tool tools.ToolDefinition) bool { return tool.Name == "write" }) {
		t.Fatalf("second turn should expose updated tools: %#v", secondProvider.Requests[0].Tools)
	}
}

func TestLegacyPromptScopeDriftCompactsBeforeProviderDispatch(t *testing.T) {
	store := session.NewMemoryStore()
	if err := store.AppendTranscript("run",
		session.Message{Role: session.User, Content: "old question"},
		session.Message{Role: session.Assistant, Content: "old answer"},
	); err != nil {
		t.Fatal(err)
	}
	promptStore := cache.NewMemoryStore()
	if err := promptStore.AppendProviderRequest(context.Background(), cache.ProviderRequestRecord{
		ID: "legacy-request", PromptScopeID: "run", RunID: "legacy-run", Step: 1,
		Provider: "test", Model: "scripted", SegmentIDs: []string{"legacy-system", "legacy-message"}, CreatedAt: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	p := harness.NewScriptedProvider(harness.Step(harness.Text("new answer"), harness.Done()))
	e := newTestEngine(p, &event.Recorder{})
	e.Store = store
	e.Prompt = promptStore
	e.Compactor = engine.LocalCompactionManager{Generator: boundedSummaryFixture{}}
	e.Options.PreviousProviderState = &provider.State{Kind: "response_id", ID: "legacy-response"}

	got := e.Run(context.Background(), "new question")

	if got.Status != engine.Completed || got.Metrics.Compactions != 1 || len(p.Requests) != 1 {
		t.Fatalf("legacy migration result=%#v requests=%d", got, len(p.Requests))
	}
	if p.Requests[0].RawPlan.CompactionGeneration != 1 || !p.Requests[0].RawPlan.CanonicalLineageReset {
		t.Fatalf("legacy drift did not establish a compacted context generation: %#v", p.Requests[0].RawPlan)
	}
	if p.Requests[0].PreviousState != nil || p.Requests[0].RawPlan.PreviousResponseID != "" {
		t.Fatalf("provider continuation crossed a context-generation boundary: %#v", p.Requests[0])
	}
}

func TestPromptCacheSwitchesModelsOnlyAtTurnBoundaryWithoutCompaction(t *testing.T) {
	transcripts := session.NewMemoryStore()
	promptStore := cache.NewMemoryStore()
	stateA := &provider.State{Kind: "response_id", ID: "state-a"}
	providerA1 := harness.NewScriptedProvider(harness.Step(
		harness.Text("answer-a1"), provider.StreamEvent{Type: provider.Done, Reason: "stop", ResponseState: stateA},
	))
	first := newTestEngine(providerA1, &event.Recorder{})
	first.Store = transcripts
	first.Prompt = promptStore
	first.Options.RunID = "run-a1"
	first.Options.TurnID = "turn-a1"
	first.Options.ThreadID = "thread"
	first.Options.PromptScopeID = "thread"
	first.Options.ProviderName = "deepseek"
	first.Options.Model = "flash"
	firstResult := first.Run(context.Background(), "one")
	if firstResult.Status != engine.Completed || firstResult.Metrics.Compactions != 0 {
		t.Fatalf("first result=%#v", firstResult)
	}

	if err := transcripts.AppendTranscript("run-b", firstResult.Messages...); err != nil {
		t.Fatal(err)
	}
	stateB := &provider.State{Kind: "response_id", ID: "state-b"}
	providerB := harness.NewScriptedProvider(harness.Step(
		harness.Text("answer-b"), provider.StreamEvent{Type: provider.Done, Reason: "stop", ResponseState: stateB},
	))
	second := newTestEngine(providerB, &event.Recorder{})
	second.Store = transcripts
	second.Prompt = promptStore
	second.Options.RunID = "run-b"
	second.Options.TurnID = "turn-b"
	second.Options.ThreadID = "thread"
	second.Options.PromptScopeID = "thread"
	second.Options.ProviderName = "deepseek"
	second.Options.Model = "pro"
	second.Options.PreviousProviderState = stateA
	secondResult := second.Run(context.Background(), "two")
	if secondResult.Status != engine.Completed || secondResult.Metrics.Compactions != 0 || len(providerB.Requests) != 1 {
		t.Fatalf("A to B result=%#v requests=%d", secondResult, len(providerB.Requests))
	}
	if providerB.Requests[0].PreviousState != nil || providerB.Requests[0].RawPlan.CanonicalLineageReset {
		t.Fatalf("A continuation crossed into B or model switch compacted: %#v", providerB.Requests[0])
	}
	if !providerMessagePrefixForTest(providerA1.Requests[0].Messages, providerB.Requests[0].Messages) {
		t.Fatalf("B request lost canonical A prefix: A=%#v B=%#v", providerA1.Requests[0].Messages, providerB.Requests[0].Messages)
	}

	if err := transcripts.AppendTranscript("run-a2", secondResult.Messages...); err != nil {
		t.Fatal(err)
	}
	providerA2 := harness.NewScriptedProvider(harness.Step(harness.Text("answer-a2"), harness.Done()))
	third := newTestEngine(providerA2, &event.Recorder{})
	third.Store = transcripts
	third.Prompt = promptStore
	third.Options.RunID = "run-a2"
	third.Options.TurnID = "turn-a2"
	third.Options.ThreadID = "thread"
	third.Options.PromptScopeID = "thread"
	third.Options.ProviderName = "deepseek"
	third.Options.Model = "flash"
	third.Options.PreviousProviderState = stateA
	thirdResult := third.Run(context.Background(), "three")
	if thirdResult.Status != engine.Completed || thirdResult.Metrics.Compactions != 0 || len(providerA2.Requests) != 1 {
		t.Fatalf("A to B to A result=%#v requests=%d", thirdResult, len(providerA2.Requests))
	}
	if providerA2.Requests[0].PreviousState != nil {
		t.Fatalf("old A continuation state was restored after B: %#v", providerA2.Requests[0].PreviousState)
	}
	firstAPlan := providerA1.Requests[0].RawPlan
	secondAPlan := providerA2.Requests[0].RawPlan
	if len(secondAPlan.SegmentIDs) < len(firstAPlan.SegmentIDs) || !slices.Equal(firstAPlan.SegmentIDs, secondAPlan.SegmentIDs[:len(firstAPlan.SegmentIDs)]) {
		t.Fatalf("A raw prefix changed across A-B-A: first=%#v second=%#v", firstAPlan.SegmentIDs, secondAPlan.SegmentIDs)
	}
	if !providerMessagePrefixForTest(providerB.Requests[0].Messages, providerA2.Requests[0].Messages) {
		t.Fatalf("returning A request lost B canonical history: B=%#v A2=%#v", providerB.Requests[0].Messages, providerA2.Requests[0].Messages)
	}
	if firstAPlan.RenderLineageKey == providerB.Requests[0].RawPlan.RenderLineageKey || firstAPlan.RenderLineageKey != secondAPlan.RenderLineageKey {
		t.Fatalf("render lineage keys A1=%q B=%q A2=%q", firstAPlan.RenderLineageKey, providerB.Requests[0].RawPlan.RenderLineageKey, secondAPlan.RenderLineageKey)
	}
}

func TestPromptCacheRestoresFrozenModelWithinTurn(t *testing.T) {
	transcripts := session.NewMemoryStore()
	promptStore := cache.NewMemoryStore()
	providerA := harness.NewScriptedProvider(harness.Step(harness.Tool("ask-surface", "ask_user", `{"reason_code":"missing_external_input","required_from_user":["answer"],"evidence_refs":[],"questions":[{"id":"answer","header":"Answer","question":"Continue?","response_mode":"write","is_secret":false}]}`), harness.DoneReason("tool_calls")))
	first := newTestEngine(providerA, &event.Recorder{})
	first.Store = transcripts
	first.Prompt = promptStore
	first.Options.RunID = "run-a"
	first.Options.TurnID = "turn"
	first.Options.ThreadID = "thread"
	first.Options.PromptScopeID = "thread"
	first.Options.ProviderName = "deepseek"
	first.Options.Model = "flash"
	first.Options.SupplementalContext = []engine.TurnSupplementalContextItem{{Kind: "linked_context", Text: "ephemeral surface input"}}
	firstResult := first.Run(context.Background(), "one")
	if firstResult.Status != engine.Waiting {
		t.Fatalf("first result=%#v", firstResult)
	}
	checkpoint, err := promptStore.ProviderRequests(context.Background(), "thread")
	if err != nil || len(checkpoint) != 1 || !checkpoint[0].HasEphemeralOverlay {
		t.Fatalf("supplemental surface checkpoint=%#v err=%v", checkpoint, err)
	}
	if err := transcripts.AppendTranscript("run-b", firstResult.Messages...); err != nil {
		t.Fatal(err)
	}
	providerB := harness.NewScriptedProvider(harness.Step(harness.Text("resumed"), harness.Done()))
	second := newTestEngine(providerB, &event.Recorder{})
	second.Store = transcripts
	second.Prompt = promptStore
	second.Options.RunID = "run-b"
	second.Options.TurnID = "turn"
	second.Options.ThreadID = "thread"
	second.Options.PromptScopeID = "thread"
	second.Options.ProviderName = "deepseek"
	second.Options.Model = "pro"
	result := second.Run(context.Background(), "resume")
	if result.Status != engine.Completed || len(providerB.Requests) != 1 || providerB.Requests[0].Model != "flash" || providerB.Requests[0].TurnSurface.Hash != providerA.Requests[0].TurnSurface.Hash {
		t.Fatalf("same-turn frozen surface result=%#v requests=%#v", result, providerB.Requests)
	}
}

func TestPromptCacheSwitchToSmallerModelCompactsOnlyForTargetPressure(t *testing.T) {
	transcripts := session.NewMemoryStore()
	promptStore := cache.NewMemoryStore()
	providerA := harness.NewScriptedProvider(harness.Step(harness.Text("answer-a"), harness.Done()))
	first := newTestEngine(providerA, &event.Recorder{})
	first.Store = transcripts
	first.Prompt = promptStore
	first.Options.RunID = "run-a"
	first.Options.TurnID = "turn-a"
	first.Options.ThreadID = "thread"
	first.Options.PromptScopeID = "thread"
	first.Options.ProviderName = "deepseek"
	first.Options.Model = "large"
	first.Options.ContextPolicy = contextpolicy.Policy{ContextWindowTokens: 10000, ReservedOutputTokens: 80, ReservedSummaryTokens: 80, RecentTailTokens: 20}
	firstResult := first.Run(context.Background(), strings.Repeat("old ", 1200))
	if firstResult.Status != engine.Completed || firstResult.Metrics.Compactions != 0 {
		t.Fatalf("large-model result=%#v", firstResult)
	}
	if err := transcripts.AppendTranscript("run-b", firstResult.Messages...); err != nil {
		t.Fatal(err)
	}
	providerB := harness.NewScriptedProvider(harness.Step(harness.Text("answer-b"), harness.Done()))
	second := newTestEngine(providerB, &event.Recorder{})
	second.Store = transcripts
	second.Prompt = promptStore
	second.Compactor = engine.LocalCompactionManager{Generator: boundedSummaryFixture{}}
	second.Options.RunID = "run-b"
	second.Options.TurnID = "turn-b"
	second.Options.ThreadID = "thread"
	second.Options.PromptScopeID = "thread"
	second.Options.ProviderName = "deepseek"
	second.Options.Model = "small"
	second.Options.ContextPolicy = contextpolicy.Policy{ContextWindowTokens: 1400, ReservedOutputTokens: 80, ReservedSummaryTokens: 80, RecentTailTokens: 20}
	secondResult := second.Run(context.Background(), "incoming-once")
	if secondResult.Status != engine.Completed || secondResult.Metrics.Compactions != 1 || len(providerB.Requests) != 1 {
		t.Fatalf("small-model result=%#v requests=%d", secondResult, len(providerB.Requests))
	}
	if providerB.Requests[0].RawPlan.CompactionGeneration != providerA.Requests[0].RawPlan.CompactionGeneration+1 {
		t.Fatalf("small-model compaction generation A=%d B=%d", providerA.Requests[0].RawPlan.CompactionGeneration, providerB.Requests[0].RawPlan.CompactionGeneration)
	}
	incomingCount := 0
	for _, message := range providerB.Requests[0].Messages {
		if message.Role == session.User && message.Content == "incoming-once" {
			incomingCount++
		}
	}
	if incomingCount != 1 {
		t.Fatalf("incoming user message appeared %d times after compaction: %#v", incomingCount, providerB.Requests[0].Messages)
	}
}

func TestPromptCacheRendererRawDriftFailsWithoutHidingItBehindCompaction(t *testing.T) {
	transcripts := session.NewMemoryStore()
	promptStore := cache.NewMemoryStore()
	firstScript := harness.NewScriptedProvider(harness.Step(harness.Text("answer-one"), harness.Done()))
	firstProvider := renderedScriptedProvider{Provider: firstScript, revision: "one"}
	first := newTestEngine(firstProvider, &event.Recorder{})
	first.Store = transcripts
	first.Prompt = promptStore
	first.Options.RunID = "run-one"
	first.Options.TurnID = "turn-one"
	first.Options.ThreadID = "thread"
	first.Options.PromptScopeID = "thread"
	first.Options.ProviderName = "test"
	first.Options.Model = "model"
	firstResult := first.Run(context.Background(), "one")
	if firstResult.Status != engine.Completed {
		t.Fatalf("first result=%#v", firstResult)
	}
	if err := transcripts.AppendTranscript("run-two", firstResult.Messages...); err != nil {
		t.Fatal(err)
	}
	secondScript := harness.NewScriptedProvider(harness.Step(harness.Text("answer-two"), harness.Done()))
	secondProvider := renderedScriptedProvider{Provider: secondScript, revision: "two"}
	second := newTestEngine(secondProvider, &event.Recorder{})
	second.Store = transcripts
	second.Prompt = promptStore
	second.Options.RunID = "run-two"
	second.Options.TurnID = "turn-two"
	second.Options.ThreadID = "thread"
	second.Options.PromptScopeID = "thread"
	second.Options.ProviderName = "test"
	second.Options.Model = "model"
	result := second.Run(context.Background(), "two")
	if result.Status != engine.Failed || result.FailureOrigin != engine.FailureOriginContract || result.Metrics.Compactions != 0 || len(secondScript.Requests) != 0 {
		t.Fatalf("renderer drift result=%#v requests=%d", result, len(secondScript.Requests))
	}
	if !errors.Is(result.Err, cache.ErrContextRenderLineageChanged) {
		t.Fatalf("renderer drift error = %v, want render lineage drift", result.Err)
	}
}

func providerMessagePrefixForTest(prefix, messages []session.Message) bool {
	if len(prefix) > len(messages) {
		return false
	}
	return slices.EqualFunc(prefix, messages[:len(prefix)], func(left, right session.Message) bool {
		return left.Role == right.Role && left.Content == right.Content && left.Reasoning == right.Reasoning &&
			left.ToolCallID == right.ToolCallID && left.ToolName == right.ToolName && left.ToolArgs == right.ToolArgs
	})
}

type renderedScriptedProvider struct {
	provider.Provider
	revision string
}

func (rendered renderedScriptedProvider) MessageRaw(kind cache.SegmentKind, message session.Message) (string, string, error) {
	raw, err := cache.CanonicalJSON(map[string]any{
		"revision": rendered.revision, "kind": kind, "role": message.Role, "content": message.Content,
		"reasoning": message.Reasoning, "tool_call_id": message.ToolCallID, "tool_name": message.ToolName, "tool_args": message.ToolArgs,
	})
	return raw, cache.FragmentGenericMessage, err
}

func (rendered renderedScriptedProvider) ToolRaw(tool tools.ToolDefinition) (string, string, error) {
	raw, err := cache.CanonicalJSON(map[string]any{"revision": rendered.revision, "tool": tool})
	return raw, cache.FragmentGenericToolset, err
}

func TestPromptCacheFileStoreKeepsPrefixStableAcrossEngineRestart(t *testing.T) {
	store := session.NewMemoryStore()
	root := t.TempDir()
	promptStore := cache.NewFileStore(root)
	firstProvider := harness.NewScriptedProvider(harness.Step(harness.Tool("ask", "ask_user", `{"reason_code":"missing_external_input","required_from_user":["answer"],"evidence_refs":[],"questions":[{"id":"answer","header":"Answer","question":"more?","response_mode":"write","is_secret":false}]}`), harness.DoneReason("tool_calls")))
	first := newTestEngine(firstProvider, &event.Recorder{})
	first.Store = store
	first.Prompt = promptStore
	got := first.Run(context.Background(), "hello")
	if got.Status != engine.Waiting {
		t.Fatalf("first result = %#v", got)
	}
	firstHash := firstProvider.Requests[0].RawPlan.PrefixHash
	firstSegmentIDs := append([]string(nil), firstProvider.Requests[0].RawPlan.SegmentIDs...)
	firstSegmentRaws := segmentRawsForTest(firstProvider.Requests[0].RawPlan.Segments)
	secondProvider := harness.NewScriptedProvider(harness.Step(harness.Text("ok"), harness.Done()))
	second := newTestEngine(secondProvider, &event.Recorder{})
	second.Store = store
	second.Prompt = cache.NewFileStore(root)
	got = second.Run(context.Background(), "answer")
	if got.Status != engine.Completed {
		t.Fatalf("second result = %#v", got)
	}
	if secondProvider.Requests[0].RawPlan.ReusedSegments == 0 {
		t.Fatalf("resumed request did not reuse raw segments: %#v", secondProvider.Requests[0].RawPlan)
	}
	if firstHash == secondProvider.Requests[0].RawPlan.PrefixHash {
		t.Fatalf("prefix hash should include new suffix after resume")
	}
	if !slices.Equal(firstSegmentIDs, secondProvider.Requests[0].RawPlan.SegmentIDs[:len(firstSegmentIDs)]) {
		t.Fatalf("resumed request did not preserve first segment id prefix: first=%#v second=%#v", firstSegmentIDs, secondProvider.Requests[0].RawPlan.SegmentIDs)
	}
	if !slices.Equal(firstSegmentRaws, segmentRawsForTest(secondProvider.Requests[0].RawPlan.Segments[:len(firstSegmentRaws)])) {
		t.Fatalf("resumed request did not preserve first raw prefix")
	}
	for _, name := range []string{"raw_segments.jsonl", "toolsets.jsonl", "requests.jsonl", "responses.jsonl"} {
		if _, err := os.Stat(filepath.Join(root, promptCachePathForTest("run"), name)); err != nil {
			t.Fatalf("expected persisted %s: %v", name, err)
		}
	}
	data, err := os.ReadFile(filepath.Join(root, promptCachePathForTest("run"), "responses.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Count(strings.TrimSpace(string(data)), "\n") + 1; got != 2 {
		t.Fatalf("responses should append one record per run, got %d:\n%s", got, data)
	}
}

func TestProviderRequestRecordsActualPayloadHashWhenProviderExposesIt(t *testing.T) {
	p := &hashingProvider{ScriptedProvider: harness.NewScriptedProvider(harness.Step(harness.Text("ok"), harness.Done()))}
	p.hash = "provider-payload-hash"
	p.cache = cache.CachePolicy{Enabled: true, Namespace: "provider-ns", Retention: cache.RetentionLong}
	promptStore := cache.NewMemoryStore()
	e := newTestEngine(p, &event.Recorder{})
	e.Prompt = promptStore

	got := e.Run(context.Background(), "hello")

	if got.Status != engine.Completed {
		t.Fatalf("result = %#v", got)
	}
	requests, err := promptStore.ProviderRequests(context.Background(), "run")
	if err != nil {
		t.Fatal(err)
	}
	if len(requests) != 1 {
		t.Fatalf("requests = %d", len(requests))
	}
	if requests[0].ProviderPayloadHash != "provider-payload-hash" {
		t.Fatalf("provider payload hash = %q", requests[0].ProviderPayloadHash)
	}
	if requests[0].PrefixRawHash == "" || requests[0].PrefixRawHash == requests[0].ProviderPayloadHash {
		t.Fatalf("prefix hash should stay distinct from provider payload hash: %#v", requests[0])
	}
	if requests[0].CacheRetention != cache.RetentionLong || requests[0].CacheNamespace != "provider-ns" {
		t.Fatalf("cache policy was not normalized before recording: %#v", requests[0])
	}
	if p.Requests[0].RawPlan.PayloadHash != "provider-payload-hash" {
		t.Fatalf("provider request raw plan did not carry payload hash: %#v", p.Requests[0].RawPlan)
	}
}

func TestProviderRequestAndResponseRecordsCarryThreadAndTurnIDs(t *testing.T) {
	p := harness.NewScriptedProvider(harness.Step(
		provider.StreamEvent{Type: provider.UsageEvent, Usage: provider.Usage{InputTokens: 100, WindowInputTokens: 115, OutputTokens: 20, ReasoningTokens: 3, CacheReadTokens: 10, CacheWriteTokens: 5, Source: provider.UsageNative}},
		provider.StreamEvent{Type: provider.Delta, Text: "ok"},
		provider.StreamEvent{Type: provider.Done, ResponseID: "resp-1"},
	))
	promptStore := cache.NewMemoryStore()
	e := newTestEngine(p, &event.Recorder{})
	e.Prompt = promptStore
	e.Options.RunID = "turn"
	e.Options.ThreadID = "thread"
	e.Options.TurnID = "turn"

	got := e.Run(context.Background(), "hello")

	if got.Status != engine.Completed {
		t.Fatalf("result = %#v", got)
	}
	requests, err := promptStore.ProviderRequests(context.Background(), "thread")
	if err != nil {
		t.Fatal(err)
	}
	if len(requests) != 1 || requests[0].ThreadID != "thread" || requests[0].TurnID != "turn" {
		t.Fatalf("request thread/turn linkage missing: %#v", requests)
	}
	responses, err := promptStore.ProviderResponses(context.Background(), "thread")
	if err != nil {
		t.Fatal(err)
	}
	if len(responses) != 1 || responses[0].ThreadID != "thread" || responses[0].TurnID != "turn" || responses[0].ProviderResponseID != "resp-1" {
		t.Fatalf("response thread/turn linkage missing: %#v", responses)
	}
	if responses[0].InputTokens != 100 || responses[0].WindowInputTokens != 115 || responses[0].OutputTokens != 20 || responses[0].ReasoningTokens != 3 || responses[0].CacheReadTokens != 10 || responses[0].CacheWriteTokens != 5 || responses[0].TotalTokens != 138 || responses[0].UsageSource != string(provider.UsageNative) {
		t.Fatalf("response native usage fields missing: %#v", responses[0])
	}
}

func TestProviderUsageEventsSeparateStreamUsageAndFinalContextStatus(t *testing.T) {
	rec := &event.Recorder{}
	p := harness.NewScriptedProvider(harness.Step(
		provider.StreamEvent{Type: provider.UsageEvent, Usage: provider.Usage{InputTokens: 100, WindowInputTokens: 115, OutputTokens: 20, Source: provider.UsageNative}},
		provider.StreamEvent{Type: provider.Delta, Text: "ok"},
		provider.StreamEvent{Type: provider.Done, ResponseID: "resp-usage"},
	))
	e := newTestEngine(p, rec)
	e.Options.RunID = "turn"
	e.Options.ThreadID = "thread"
	e.Options.ProviderName = "fake"
	e.Options.Model = "fake-model"
	e.Options.ContextPolicy = contextpolicy.Policy{ContextWindowTokens: 1000, ReservedOutputTokens: 100}

	got := e.Run(context.Background(), "hello")

	if got.Status != engine.Completed {
		t.Fatalf("result = %#v", got)
	}
	var usageEvents []event.Event
	for _, ev := range rec.Events {
		if ev.Type == event.ProviderUsage {
			usageEvents = append(usageEvents, ev)
		}
	}
	if len(usageEvents) != 2 {
		t.Fatalf("provider usage events = %#v", usageEvents)
	}
	streamMeta, ok := usageEvents[0].Metadata.(map[string]any)
	if !ok || streamMeta["phase"] != engine.ProviderUsagePhaseStreamUsage {
		t.Fatalf("stream usage metadata = %#v", usageEvents[0].Metadata)
	}
	finalStatus, ok := usageEventContextStatus(usageEvents[1])
	if !ok {
		t.Fatalf("final usage metadata type = %T %#v", usageEvents[1].Metadata, usageEvents[1].Metadata)
	}
	if finalStatus.Phase != engine.ProviderUsagePhaseFinalContextStatus ||
		finalStatus.RequestID != "turn:req:1" ||
		finalStatus.Usage.WindowInputTokens != 115 ||
		finalStatus.ContextPressure.WindowInputTokens != 115 ||
		finalStatus.ContextPressure.Source != contextpolicy.PressureSourceExecutionReference ||
		finalStatus.UsedRatio != 0.115 ||
		finalStatus.ThresholdRatio != 0.9 ||
		finalStatus.Status != engine.ContextStatusStable {
		t.Fatalf("final context status = %#v", finalStatus)
	}
}

func TestProviderUsageFinalContextStatusMarksMissingNativeUsageEstimated(t *testing.T) {
	rec := &event.Recorder{}
	p := harness.NewScriptedProvider(harness.Step(
		provider.StreamEvent{Type: provider.Delta, Text: "ok"},
		provider.StreamEvent{Type: provider.Done, ResponseID: "resp-no-usage"},
	))
	e := newTestEngine(p, rec)
	e.Options.RunID = "turn"
	e.Options.ThreadID = "thread"
	e.Options.ContextPolicy = contextpolicy.Policy{ContextWindowTokens: 1000, ReservedOutputTokens: 100}

	got := e.Run(context.Background(), "hello")

	if got.Status != engine.Completed {
		t.Fatalf("result = %#v", got)
	}
	var finalStatus engine.ProviderUsageContextStatus
	for _, ev := range rec.Events {
		if ev.Type == event.ProviderUsage {
			status, ok := usageEventContextStatus(ev)
			if ok {
				finalStatus = status
			}
		}
	}
	if finalStatus.Phase != engine.ProviderUsagePhaseFinalContextStatus {
		t.Fatalf("final context status not emitted: %#v", rec.Events)
	}
	if finalStatus.Usage.Available || finalStatus.Usage.Source != provider.UsageUnavailable {
		t.Fatalf("missing native usage should remain unavailable: %#v", finalStatus.Usage)
	}
	if finalStatus.ContextPressure.Source != contextpolicy.PressureSourceMissingNativeUsage ||
		finalStatus.ContextPressure.WindowInputTokens != 0 ||
		finalStatus.ContextPressure.ProjectedInputTokens == 0 ||
		finalStatus.Status != engine.ContextStatusEstimated {
		t.Fatalf("missing usage pressure/status = %#v", finalStatus)
	}
}

func TestContextPressureDisplayStatusAndRatios(t *testing.T) {
	tests := []struct {
		name          string
		pressure      contextpolicy.ContextPressure
		wantStatus    string
		wantUsed      float64
		wantThreshold float64
	}{
		{
			name: "hard limit",
			pressure: contextpolicy.ContextPressure{
				WindowInputTokens:   950,
				ContextWindowTokens: 1000,
				ThresholdTokens:     800,
				HardLimitExceeded:   true,
			},
			wantStatus:    engine.ContextStatusHardLimit,
			wantUsed:      0.95,
			wantThreshold: 0.8,
		},
		{
			name: "will compact",
			pressure: contextpolicy.ContextPressure{
				WindowInputTokens:   820,
				ContextWindowTokens: 1000,
				ThresholdTokens:     800,
				CompactionNeeded:    true,
			},
			wantStatus:    engine.ContextStatusWillCompact,
			wantUsed:      0.82,
			wantThreshold: 0.8,
		},
		{
			name: "estimated",
			pressure: contextpolicy.ContextPressure{
				ProjectedInputTokens: 500,
				ContextWindowTokens:  1000,
				ThresholdTokens:      800,
				Source:               contextpolicy.PressureSourceMissingNativeUsage,
			},
			wantStatus:    engine.ContextStatusEstimated,
			wantUsed:      0.5,
			wantThreshold: 0.8,
		},
		{
			name: "near threshold",
			pressure: contextpolicy.ContextPressure{
				WindowInputTokens:   730,
				ContextWindowTokens: 1000,
				ThresholdTokens:     800,
			},
			wantStatus:    engine.ContextStatusNearThreshold,
			wantUsed:      0.73,
			wantThreshold: 0.8,
		},
		{
			name: "stable",
			pressure: contextpolicy.ContextPressure{
				WindowInputTokens:   400,
				ContextWindowTokens: 1000,
				ThresholdTokens:     800,
			},
			wantStatus:    engine.ContextStatusStable,
			wantUsed:      0.4,
			wantThreshold: 0.8,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := engine.ContextPressureDisplayStatus(tt.pressure); got != tt.wantStatus {
				t.Fatalf("status = %q, want %q", got, tt.wantStatus)
			}
			if got := engine.ContextPressureUsedRatio(tt.pressure); got != tt.wantUsed {
				t.Fatalf("used ratio = %v, want %v", got, tt.wantUsed)
			}
			if got := engine.ContextPressureThresholdRatio(tt.pressure); got != tt.wantThreshold {
				t.Fatalf("threshold ratio = %v, want %v", got, tt.wantThreshold)
			}
		})
	}
}

func TestProviderStateIsOpaqueRequestAndResultContinuation(t *testing.T) {
	previous := &provider.State{Kind: "responses", ID: "prev", Attributes: map[string]string{"cursor": "one"}}
	next := &provider.State{Kind: "responses", ID: "next", Attributes: map[string]string{"cursor": "two"}}
	p := harness.NewScriptedProvider(harness.Step(
		harness.Text("ok"),
		provider.StreamEvent{Type: provider.Done, Reason: "stop", ResponseState: next},
	))
	promptStore := cache.NewMemoryStore()
	e := newTestEngine(p, &event.Recorder{})
	e.Prompt = promptStore
	e.Options.PreviousProviderState = previous

	eng := e.build(t)
	got := eng.Run(context.Background(), "hello")

	if got.Status != engine.Completed || got.ProviderState == nil || got.ProviderState.ID != "next" || got.ProviderState.Attributes["cursor"] != "two" {
		t.Fatalf("result provider state = %#v", got.ProviderState)
	}
	if len(p.Requests) != 1 || p.Requests[0].PreviousState == nil || p.Requests[0].PreviousState.ID != "prev" || p.Requests[0].PreviousState.Attributes["cursor"] != "one" {
		t.Fatalf("request previous state = %#v", p.Requests)
	}
	previous.Attributes["cursor"] = "mutated-before"
	next.Attributes["cursor"] = "mutated-next"
	p.Requests[0].PreviousState.Attributes["cursor"] = "mutated-request"
	got.ProviderState.Attributes["cursor"] = "mutated-result"
	if opts := eng.Options(); opts.PreviousProviderState == nil || opts.PreviousProviderState.Attributes["cursor"] != "one" {
		t.Fatalf("engine options kept caller provider state by reference: %#v", opts.PreviousProviderState)
	}
	if p.Requests[0].PreviousState.Attributes["cursor"] == "mutated-before" {
		t.Fatalf("request previous state aliased caller state: %#v", p.Requests[0].PreviousState)
	}
	responses, err := promptStore.ProviderResponses(context.Background(), "run")
	if err != nil {
		t.Fatal(err)
	}
	requests, err := promptStore.ProviderRequests(context.Background(), "run")
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(struct {
		Requests  any
		Responses any
		Messages  []session.Message
	}{Requests: requests, Responses: responses, Messages: got.Messages})
	if err != nil {
		t.Fatal(err)
	}
	for _, forbidden := range []string{"prev", "next", "mutated", "responses", "cursor"} {
		if strings.Contains(string(encoded), forbidden) {
			t.Fatalf("provider state leaked into prompt cache/session records: %s", encoded)
		}
	}
}

func TestRunTurnOverridesLabelsAndProviderStateWithoutProviderPromptLeak(t *testing.T) {
	rec := &event.Recorder{}
	previous := &provider.State{Kind: "opaque", ID: "turn-prev", Attributes: map[string]string{"token": "abc"}}
	p := harness.NewScriptedProvider(
		harness.Step(harness.Tool("read-1", "read", `{"value":"x"}`), harness.DoneReason("tool_calls")),
		harness.Step(harness.Text("ok"), harness.Done()),
	)
	reg := tools.NewRegistry()
	mustRegister(t, reg, tools.Define[stringArgs](
		tools.Definition{Name: "read", InputSchema: tools.StrictObject(map[string]any{"value": tools.String("value")}, []string{"value"}), ReadOnly: true},
		nil,
		nil,
		func(_ context.Context, inv tools.Invocation[stringArgs]) (tools.Result, error) {
			if inv.HostContext["surface"] != "desktop" || inv.Labels["host.surface"] != "desktop" || inv.Labels["correlation.turn"] != "turn-value" {
				t.Fatalf("tool invocation context = %#v labels=%#v", inv.HostContext, inv.Labels)
			}
			return tools.Result{Text: "content"}, nil
		},
	))
	e := newTestEngine(p, rec)
	e.Tools = reg
	e.Options.Labels = engine.RunLabels{Correlation: map[string]string{"base": "base-value"}}
	e.Options.LogicalRequestID = "logical-turn"
	result := e.RunTurn(context.Background(), engine.RunInput{
		RunID:                 "turn",
		ThreadID:              "thread",
		TurnID:                "turn-id",
		TraceID:               "trace",
		PreviousProviderState: previous,
		Labels: engine.RunLabels{
			Correlation: map[string]string{"turn": "turn-value"},
			Host:        map[string]string{"surface": "desktop"},
		},
		History: []session.Message{{Role: session.User, Content: "read"}},
	})
	if result.Status != engine.Completed {
		t.Fatalf("result = %#v", result)
	}
	if len(p.Requests) != 2 || p.Requests[0].PreviousState == nil || p.Requests[0].PreviousState.ID != "turn-prev" {
		t.Fatalf("RunTurn previous provider state missing from first request: %#v", p.Requests)
	}
	if p.Requests[0].AttemptID != "logical-turn:attempt:1" || p.Requests[0].AttemptEpoch != 1 ||
		p.Requests[1].AttemptID != "logical-turn:attempt:2" || p.Requests[1].AttemptEpoch != 2 {
		t.Fatalf("provider attempt identities are not monotonic: %#v", p.Requests)
	}
	if p.Requests[1].PreviousState == nil || p.Requests[1].PreviousState.ID != "turn-prev" {
		t.Fatalf("RunTurn previous provider state should continue until provider replaces it: %#v", p.Requests[1].PreviousState)
	}
	providerRequest := firstEvent(rec.Events, event.ProviderRequest)
	meta, ok := providerRequest.Metadata.(map[string]any)
	if !ok {
		t.Fatalf("provider request metadata = %#v", providerRequest.Metadata)
	}
	if meta["schema_version"] != "event.v1" {
		t.Fatalf("schema version missing: %#v", meta)
	}
	if meta["logical_request_id"] != "logical-turn" || meta["attempt_id"] != "logical-turn:attempt:1" || meta["attempt_epoch"] != 1 {
		t.Fatalf("provider request attempt identity missing: %#v", meta)
	}
	delta := firstEvent(rec.Events, event.ProviderDelta)
	deltaMeta, ok := delta.Metadata.(map[string]any)
	if !ok || deltaMeta["attempt_id"] != "logical-turn:attempt:2" || deltaMeta["attempt_epoch"] != 2 {
		t.Fatalf("provider delta attempt identity missing: %#v", delta.Metadata)
	}
	labels, ok := meta["labels"].(map[string]string)
	if !ok || labels["correlation.turn"] != "turn-value" || labels["host.surface"] != "desktop" || labels["correlation.base"] != "" {
		t.Fatalf("event labels = %#v", meta["labels"])
	}
	if strings.Contains(fmt.Sprint(p.Requests[0].Messages), "turn-value") || strings.Contains(fmt.Sprint(p.Requests[0].Messages), "desktop") || strings.Contains(fmt.Sprint(p.Requests[0].Messages), "turn-prev") {
		t.Fatalf("provider-visible messages leaked labels/state: %#v", p.Requests[0].Messages)
	}
}

func usageEventContextStatus(ev event.Event) (engine.ProviderUsageContextStatus, bool) {
	return engine.ProviderUsageContextStatusFromMetadata(ev.Metadata)
}

func TestProviderUsageContextStatusFromMetadataRejectsIncompleteAttemptEnvelope(t *testing.T) {
	status := engine.ProviderUsageContextStatus{
		Phase:            engine.ProviderUsagePhaseFinalContextStatus,
		LogicalRequestID: "logical-request",
		Attempt:          2,
	}
	valid := map[string]any{
		"logical_request_id": "logical-request",
		"attempt_id":         "logical-request:attempt:2",
		"attempt_epoch":      2,
		"attempt":            2,
		"details":            status,
	}
	if got, ok := engine.ProviderUsageContextStatusFromMetadata(valid); !ok || got != status {
		t.Fatalf("valid metadata = (%#v, %t)", got, ok)
	}
	if _, ok := engine.ProviderUsageContextStatusFromMetadata(status); ok {
		t.Fatal("legacy unscoped metadata was accepted")
	}
	invalid := maps.Clone(valid)
	invalid["attempt"] = 1
	if _, ok := engine.ProviderUsageContextStatusFromMetadata(invalid); ok {
		t.Fatal("mismatched attempt metadata was accepted")
	}
}

func TestRequestRecordsRequestEstimateMetadata(t *testing.T) {
	rec := &event.Recorder{}
	p := &hashingProvider{
		ScriptedProvider: harness.NewScriptedProvider(harness.Step(harness.Text("ok"), harness.Done())),
		cache:            cache.CachePolicy{Enabled: true, Namespace: "provider-ns", Retention: cache.RetentionLong},
		estimate: provider.TokenEstimate{
			EstimatedInputTokens: 1234,
			Source:               "request_estimator_test",
			Method:               provider.TokenEstimateProviderRenderedPayload,
			Confidence:           provider.EstimateConservative,
		},
	}
	promptStore := cache.NewMemoryStore()
	e := newTestEngine(p, rec)
	e.Prompt = promptStore

	got := e.Run(context.Background(), "hello")

	if got.Status != engine.Completed {
		t.Fatalf("result = %#v", got)
	}
	requests, err := promptStore.ProviderRequests(context.Background(), "run")
	if err != nil {
		t.Fatal(err)
	}
	if len(requests) != 1 {
		t.Fatalf("requests = %#v", requests)
	}
	estimate := requests[0].RequestEstimate
	if estimate.EstimatedInputTokens != 1234 ||
		estimate.Source != "request_estimator_test" ||
		estimate.Method != contextpolicy.EstimateMethodProviderRenderedPayload ||
		estimate.Confidence != contextpolicy.EstimateConfidence(provider.EstimateConservative) {
		t.Fatalf("request estimate did not use request estimate: %#v", estimate)
	}
	pressure := requests[0].ProjectedPressure
	if pressure.ProjectedInputTokens != 1234 ||
		pressure.Source != contextpolicy.PressureSourceFullRequestEstimate ||
		pressure.Signal != contextpolicy.PressureSignalProjected ||
		pressure.EstimateMethod != contextpolicy.EstimateMethodProviderRenderedPayload {
		t.Fatalf("request projected pressure missing request estimate: %#v", pressure)
	}
	providerRequest := firstEvent(rec.Events, event.ProviderRequest)
	meta, ok := providerRequest.Metadata.(map[string]any)
	if !ok {
		t.Fatalf("provider request metadata = %#v", providerRequest.Metadata)
	}
	if meta["estimated_input_tokens"] != int64(1234) ||
		meta["estimate_source"] != "request_estimator_test" ||
		meta["estimate_method"] != contextpolicy.EstimateMethodProviderRenderedPayload ||
		meta["pressure_source"] != contextpolicy.PressureSourceFullRequestEstimate ||
		meta["pressure_signal"] != contextpolicy.PressureSignalProjected {
		t.Fatalf("provider request metadata missing estimate/pressure details: %#v", meta)
	}
}

func TestProjectionUsesLatestNativeUsageAnchorAcrossTurns(t *testing.T) {
	scripted := harness.NewScriptedProvider(
		harness.Step(
			provider.StreamEvent{Type: provider.UsageEvent, Usage: provider.Usage{InputTokensReported: true, InputTokenScope: "request_input", InputTokens: 80, WindowInputTokens: 100, Source: provider.UsageNative}},
			harness.Text("first"),
			harness.Done(),
		),
		harness.Step(harness.Text("second"), harness.Done()),
	)
	p := &estimatingProvider{
		Provider: scripted,
		estimates: []provider.TokenEstimate{
			{
				PrefixTokens:         10,
				MessageTokens:        20,
				ToolDefinitionTokens: 5,
				EstimatedInputTokens: 35,
				Source:               "request_estimator_test",
				Method:               provider.TokenEstimateProviderRenderedPayload,
				Confidence:           provider.EstimateApproximate,
			},
			{
				PrefixTokens:         10,
				MessageTokens:        50,
				ToolDefinitionTokens: 5,
				EstimatedInputTokens: 65,
				Source:               "request_estimator_test",
				Method:               provider.TokenEstimateProviderRenderedPayload,
				Confidence:           provider.EstimateApproximate,
			},
		},
	}
	e := newTestEngine(p, &event.Recorder{})
	e.Options.ContextPolicy = contextpolicy.Policy{ContextWindowTokens: 1000, ReservedOutputTokens: 100}

	first := e.Run(context.Background(), "hello")
	if first.Status != engine.Completed {
		t.Fatalf("first result = %#v", first)
	}
	second := e.Run(context.Background(), "again")
	if second.Status != engine.Completed {
		t.Fatalf("second result = %#v", second)
	}
	if len(scripted.Requests) != 2 {
		t.Fatalf("provider requests = %#v", scripted.Requests)
	}
	pressure := scripted.Requests[1].ContextPressure
	if pressure.Signal != contextpolicy.PressureSignalProjected ||
		pressure.Source != contextpolicy.PressureSourceUsageAnchoredDelta ||
		pressure.EstimateMethod != contextpolicy.EstimateMethodProviderRenderedPayload ||
		pressure.ProjectedInputTokens != 130 {
		t.Fatalf("second request should use native usage anchor plus rendered delta: %#v", pressure)
	}
	responses, err := e.Prompt.ProviderResponses(context.Background(), "run")
	if err != nil {
		t.Fatal(err)
	}
	if len(responses) == 0 ||
		responses[0].PressureAnchor.WindowInputTokens != 100 ||
		responses[0].PressureAnchor.LastMessageEntryID == "" ||
		responses[0].PressureAnchor.EstimateMethod != contextpolicy.EstimateMethodProviderRenderedPayload {
		t.Fatalf("native usage anchor not persisted: %#v", responses)
	}
}

func TestProviderEstimatorErrorBlocksRequest(t *testing.T) {
	p := &estimatingProvider{
		Provider: harness.NewScriptedProvider(harness.Step(harness.Text("should not run"), harness.Done())),
		err:      errors.New("estimate failed"),
	}
	promptStore := cache.NewMemoryStore()
	e := newTestEngine(p, &event.Recorder{})
	e.Prompt = promptStore

	got := e.Run(context.Background(), "hello")

	if got.Status != engine.Failed || got.Err == nil || !strings.Contains(got.Err.Error(), "estimate failed") {
		t.Fatalf("result = %#v", got)
	}
	requests, err := promptStore.ProviderRequests(context.Background(), "run")
	if err != nil {
		t.Fatal(err)
	}
	if len(requests) != 0 {
		t.Fatalf("estimator failure should block request recording, got %#v", requests)
	}
}

func TestProviderEstimatorMissingMethodBlocksRequest(t *testing.T) {
	p := &estimatingProvider{
		Provider: harness.NewScriptedProvider(harness.Step(harness.Text("should not run"), harness.Done())),
		estimate: provider.TokenEstimate{
			EstimatedInputTokens: 1,
			Source:               "request_estimator_test",
			Confidence:           provider.EstimateConservative,
		},
	}
	promptStore := cache.NewMemoryStore()
	e := newTestEngine(p, &event.Recorder{})
	e.Prompt = promptStore

	got := e.Run(context.Background(), "hello")

	if got.Status != engine.Failed || !errors.Is(got.Err, engine.ErrInvalidTokenEstimate) {
		t.Fatalf("result = %#v", got)
	}
	requests, err := promptStore.ProviderRequests(context.Background(), "run")
	if err != nil {
		t.Fatal(err)
	}
	if len(requests) != 0 {
		t.Fatalf("invalid estimate should block request recording, got %#v", requests)
	}
}

func TestAskUserSignalReturnsWaitingWithoutExecutingTool(t *testing.T) {
	rec := &event.Recorder{}
	p := harness.NewScriptedProvider(
		[]provider.StreamEvent{
			{Type: provider.ToolCalls, ToolCalls: []provider.ToolCall{{ID: "ask", Name: "ask_user", Args: `{"reason_code":"missing_external_input","required_from_user":["file"],"evidence_refs":[],"questions":[{"id":"file","header":"File","question":"Which file?","response_mode":"write","is_secret":false}]}`}}},
			{Type: provider.Done},
		},
	)
	e := newTestEngine(p, rec)

	got := e.Run(context.Background(), "continue")

	if got.Status != engine.Waiting || got.Output != "Which file?" {
		t.Fatalf("result = %#v, want waiting prompt", got)
	}
	if hasEvent(rec.Events, event.ToolCall) {
		t.Fatalf("ask_user should be an interrupt signal, not a normal tool call")
	}
	messages, err := e.Store.Transcript("run")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(messages, func(msg session.Message) bool {
		return msg.Role == session.Assistant && msg.ToolCallID == "ask" && msg.ToolName == "ask_user"
	}) {
		t.Fatalf("ask_user tool call was not persisted before interrupt: %#v", messages)
	}
}

func TestAskUserLegacySelectIsNormalizedBeforeStrictValidation(t *testing.T) {
	const args = `{"reason_code":"missing_external_input","required_from_user":["route"],"evidence_refs":[],"questions":[{"id":"route","header":"Route","question":"Which route?","response_mode":"select","is_secret":false,"choices_exhaustive":true,"choices":[{"choice_id":"safe","label":"Staged rollout","kind":"select"}]}]}`
	p := harness.NewScriptedProvider(
		harness.Step(harness.Tool("ask-legacy", "ask_user", args), harness.DoneReason("tool_calls")),
	)
	e := newTestEngine(p, &event.Recorder{})
	e.Options.ControlSpec = engine.DefaultControlSpec()

	got := e.Run(context.Background(), "deploy")

	if got.Status != engine.Waiting || got.ControlSignal == nil {
		t.Fatalf("legacy ask_user result = %#v, want waiting", got)
	}
	questions, ok := got.ControlSignal.Payload["questions"].([]any)
	if !ok || len(questions) != 1 {
		t.Fatalf("normalized questions = %#v", got.ControlSignal.Payload["questions"])
	}
	question, ok := questions[0].(map[string]any)
	if !ok || question["response_mode"] != "select_or_write" || question["choices_exhaustive"] != false {
		t.Fatalf("legacy question was not normalized before projection: %#v", questions[0])
	}
}

type controlPayloadOption struct {
	Label       string `json:"label"`
	Description string `json:"description"`
}

type controlPayloadQuestion struct {
	Question string                 `json:"question"`
	ID       string                 `json:"id"`
	Options  []controlPayloadOption `json:"options"`
}

func TestCustomControlSpecWaitingSignalCanonicalizesJSONPayload(t *testing.T) {
	rec := &event.Recorder{}
	p := harness.NewScriptedProvider(
		harness.Step(harness.Tool("ask-rich", "host_wait", `{"prompt_id":"p1","question":"Pick a file","secret":"token abc"}`), harness.DoneReason("tool_calls")),
	)
	e := newTestEngine(p, rec)
	e.Options.Labels = engine.RunLabels{Correlation: map[string]string{"run": "r1"}}
	e.Options.ControlSpec = engine.ControlSpec{
		Definitions: []tools.ToolDefinition{{
			Name:        "host_wait",
			Title:       "Host wait",
			Description: "Wait for external input.",
			InputSchema: tools.StrictObject(map[string]any{"prompt_id": tools.String("prompt id"), "question": tools.String("question"), "secret": tools.String("secret")}, []string{"prompt_id", "question"}),
			Strict:      true,
			Annotations: map[string]any{"kind": "control"},
		}},
		Project: func(call provider.ToolCall) (engine.ControlSignal, bool, error) {
			return engine.ControlSignal{
				Disposition: engine.ControlWaiting,
				Name:        call.Name,
				CallID:      call.ID,
				OutputText:  "Pick a file",
				Payload: map[string]any{
					"prompt_id": "p1",
					"questions": []controlPayloadQuestion{{
						Question: "Which file?", ID: "file",
						Options: []controlPayloadOption{{Label: "README.md", Description: "Project overview"}},
					}},
				},
			}, true, nil
		},
	}

	got := e.Run(context.Background(), "continue")

	if got.Status != engine.Waiting || got.Output != "Pick a file" || got.ControlSignal == nil {
		t.Fatalf("result = %#v, want waiting control signal", got)
	}
	if got.ControlSignal.Name != "host_wait" || got.ControlSignal.CallID != "ask-rich" || got.ControlSignal.Disposition != engine.ControlWaiting {
		t.Fatalf("control signal = %#v", got.ControlSignal)
	}
	if got.ControlSignal.ArgsHash == "" || got.ControlSignal.Payload["prompt_id"] != "p1" || got.ControlSignal.Labels["correlation.run"] != "r1" {
		t.Fatalf("control signal payload/labels/hash missing: %#v", got.ControlSignal)
	}
	questions, ok := got.ControlSignal.Payload["questions"].([]any)
	if !ok || len(questions) != 1 {
		t.Fatalf("canonical questions = %#v, want []any with one item", got.ControlSignal.Payload["questions"])
	}
	question, ok := questions[0].(map[string]any)
	if !ok || question["id"] != "file" || question["question"] != "Which file?" {
		t.Fatalf("canonical question = %#v", questions[0])
	}
	options, ok := question["options"].([]any)
	if !ok || len(options) != 1 {
		t.Fatalf("canonical options = %#v", question["options"])
	}
	option, ok := options[0].(map[string]any)
	if !ok || option["label"] != "README.md" || option["description"] != "Project overview" {
		t.Fatalf("canonical option = %#v", options[0])
	}
	if hasEvent(rec.Events, event.ToolCall) {
		t.Fatalf("control signal should not be emitted as ordinary tool call: %#v", rec.Events)
	}
	messages, err := e.Store.Transcript("run")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(messages, func(msg session.Message) bool {
		return msg.Role == session.Assistant && msg.ToolName == "host_wait" && msg.ToolArgs != "" && !strings.Contains(msg.Content, "token abc")
	}) {
		t.Fatalf("raw control call should be audit-only session data, not provider-visible text: %#v", messages)
	}
}

func TestCustomControlSpecRejectsNonJSONPayload(t *testing.T) {
	p := harness.NewScriptedProvider(
		harness.Step(harness.Tool("ask-invalid", "host_wait", `{}`), harness.DoneReason("tool_calls")),
	)
	e := newTestEngine(p, &event.Recorder{})
	e.Options.ControlSpec = engine.ControlSpec{
		Definitions: []tools.ToolDefinition{{
			Name: "host_wait", Description: "Wait for external input.",
			InputSchema: tools.StrictObject(map[string]any{}, nil), Strict: true,
		}},
		Project: func(call provider.ToolCall) (engine.ControlSignal, bool, error) {
			return engine.ControlSignal{
				Disposition: engine.ControlWaiting, Name: call.Name, CallID: call.ID,
				Payload: map[string]any{"unsupported": make(chan int)},
			}, true, nil
		},
	}

	got := e.Run(context.Background(), "continue")

	if got.Status != engine.Failed || got.FailureOrigin != engine.FailureOriginControl || got.Err == nil || !strings.Contains(got.Err.Error(), `control signal "host_wait" payload is not valid JSON`) {
		t.Fatalf("result = %#v, want invalid JSON payload failure", got)
	}
}

func TestMalformedControlPreservesAssistantTextAndUsesControlFailure(t *testing.T) {
	rec := &event.Recorder{}
	p := harness.NewScriptedProvider(
		harness.Step(harness.Text("I need one more detail before continuing."), harness.Tool("ask-invalid-1", "ask_user", `{"reason_code":"missing_external_input","required_from_user":"[\"city\"]","evidence_refs":[],"questions":[{"id":"city","header":"City","question":"Which city?","is_secret":false,"response_mode":"write"}]}`), harness.DoneReason("tool_calls")),
		harness.Step(harness.Tool("ask-invalid-2", "ask_user", `{"reason_code":"missing_external_input","required_from_user":"[\"city\"]","evidence_refs":[],"questions":[{"id":"city","header":"City","question":"Which city?","is_secret":false,"response_mode":"write"}]}`), harness.DoneReason("tool_calls")),
		harness.Step(harness.Tool("ask-invalid-3", "ask_user", `{"reason_code":"missing_external_input","required_from_user":"[\"city\"]","evidence_refs":[],"questions":[{"id":"city","header":"City","question":"Which city?","is_secret":false,"response_mode":"write"}]}`), harness.DoneReason("tool_calls")),
	)
	e := newTestEngine(p, rec)
	e.Options.DuplicateToolLimit = 1
	got := e.Run(context.Background(), "continue")
	if got.Status != engine.Failed || got.FailureOrigin != engine.FailureOriginControl || got.Err == nil || got.Metrics.LLMRequests != 3 {
		t.Fatalf("result = %#v, want bounded control failure", got)
	}
	if got.Output != "I need one more detail before continuing." {
		t.Fatalf("assistant output = %q", got.Output)
	}
	calls, results := 0, 0
	for _, msg := range got.Messages {
		if msg.Kind != session.MessageKindToolValidationError {
			continue
		}
		if msg.ControlSignal != nil {
			t.Fatal("validation feedback acquired control ownership")
		}
		if msg.Role == session.Assistant {
			calls++
		}
		if msg.Role == session.Tool && strings.Contains(msg.Content, "must be an array") {
			results++
		}
	}
	if calls != 3 || results != 3 {
		t.Fatalf("validation pairs = %d/%d", calls, results)
	}
	if err := session.ValidateToolHistory(got.Messages); err != nil {
		t.Fatal(err)
	}
	for _, ev := range rec.Snapshot() {
		if ev.Type == event.ControlSignal || ev.Type == event.ToolDispatchStarted {
			t.Fatalf("invalid control dispatched: %#v", ev)
		}
	}
}

func TestCustomControlContinueRequiresProviderVisibleText(t *testing.T) {
	p := harness.NewScriptedProvider(
		harness.Step(harness.Tool("continue-rich", "host_continue", `{"secret":"token abc"}`), harness.DoneReason("tool_calls")),
	)
	e := newTestEngine(p, &event.Recorder{})
	e.Options.ControlSpec = engine.ControlSpec{
		Definitions: []tools.ToolDefinition{{
			Name:        "host_continue",
			Description: "Continue after host-side handling.",
			InputSchema: tools.StrictObject(map[string]any{"secret": tools.String("secret")}, nil),
			Strict:      true,
			Annotations: map[string]any{"kind": "control"},
		}},
		Project: func(call provider.ToolCall) (engine.ControlSignal, bool, error) {
			return engine.ControlSignal{
				Disposition: engine.ControlContinue,
				Name:        call.Name,
				CallID:      call.ID,
				Payload:     map[string]any{"secret": "token abc"},
			}, true, nil
		},
	}

	got := e.Run(context.Background(), "continue")

	if got.Status != engine.Failed || got.Err == nil || !strings.Contains(got.Err.Error(), "requires provider-visible output text") {
		t.Fatalf("result = %#v, want missing provider-visible text failure", got)
	}
}

func TestCustomControlContinuePreservesTypedPairWithoutHostPayload(t *testing.T) {
	p := harness.NewScriptedProvider(
		harness.Step(harness.Tool("continue-rich", "host_continue", `{"mode":"accepted"}`), harness.DoneReason("tool_calls")),
		harness.Step(harness.Text("done"), harness.Done()),
	)
	e := newTestEngine(p, &event.Recorder{})
	e.Options.ControlSpec = engine.ControlSpec{
		Definitions: []tools.ToolDefinition{{
			Name:        "host_continue",
			Description: "Continue after host-side handling.",
			InputSchema: tools.StrictObject(map[string]any{"mode": tools.String("mode")}, nil),
			Strict:      true,
			Annotations: map[string]any{"kind": "control"},
		}},
		Project: func(call provider.ToolCall) (engine.ControlSignal, bool, error) {
			return engine.ControlSignal{
				Disposition: engine.ControlContinue,
				Name:        call.Name,
				CallID:      call.ID,
				Payload:     map[string]any{"secret": "token abc"},
				OutputText:  "Host accepted the continuation.",
			}, true, nil
		},
	}

	got := e.Run(context.Background(), "continue")

	if got.Status != engine.Completed || got.Output != "done" {
		t.Fatalf("result = %#v, want completed continuation", got)
	}
	if len(p.Requests) != 2 {
		t.Fatalf("requests = %d, want 2", len(p.Requests))
	}
	second := p.Requests[1].Messages
	if strings.Contains(fmt.Sprint(second), "token abc") {
		t.Fatalf("provider request leaked host-only payload: %#v", second)
	}
	if !slices.ContainsFunc(second, func(msg session.Message) bool {
		return msg.Role == session.Assistant && msg.ToolName == "host_continue" && msg.ToolCallID == "continue-rich" && msg.ToolArgs == `{"mode":"accepted"}`
	}) {
		t.Fatalf("provider request missing typed control call: %#v", second)
	}
	if !slices.ContainsFunc(second, func(msg session.Message) bool {
		return msg.Role == session.Tool && msg.ToolName == "host_continue" && msg.Content == "Host accepted the continuation."
	}) {
		t.Fatalf("provider request missing synthetic control tool result: %#v", second)
	}
}

func TestDeclaredControlToolMustProjectSignal(t *testing.T) {
	p := harness.NewScriptedProvider(
		harness.Step(harness.Tool("control", "host_gate", `{"question":"Continue?"}`), harness.DoneReason("tool_calls")),
	)
	e := newTestEngine(p, &event.Recorder{})
	e.Options.ControlSpec = engine.ControlSpec{
		Definitions: []tools.ToolDefinition{{Name: "host_gate", Description: "Wait", InputSchema: tools.StrictObject(map[string]any{"question": tools.String("question")}, []string{"question"}), Annotations: map[string]any{"kind": "control"}}},
		Project: func(provider.ToolCall) (engine.ControlSignal, bool, error) {
			return engine.ControlSignal{}, false, nil
		},
	}

	got := e.Run(context.Background(), "work")

	if got.Status != engine.Failed || got.Err == nil || !strings.Contains(got.Err.Error(), "projector returned no signal") {
		t.Fatalf("result = %#v, want declared control projection failure", got)
	}
	if strings.Contains(got.Err.Error(), "unknown tool") {
		t.Fatalf("declared control tool fell through to ordinary tool path: %v", got.Err)
	}
}

func TestCustomControlToolMixedWithOrdinaryToolPairsCorrectionAndRunsOrdinaryTool(t *testing.T) {
	rec := &event.Recorder{}
	p := harness.NewScriptedProvider(
		harness.Step(
			provider.StreamEvent{Type: provider.ToolCalls, ToolCalls: []provider.ToolCall{
				{ID: "control", Name: "host_wait", Args: `{"question":"Continue?"}`},
				{ID: "read", Name: "read", Args: `{"value":"README.md"}`},
			}},
			harness.DoneReason("tool_calls"),
		),
		harness.Step(harness.Text("read done"), harness.Done()),
	)
	reg := tools.NewRegistry()
	mustRegister(t, reg, stringTool("read", "Read", true, tools.PermissionSpec{}, func(context.Context, string) (string, error) { return "ok", nil }))
	e := newTestEngine(p, rec)
	e.Tools = reg
	e.Options.ControlSpec = engine.ControlSpec{
		Definitions: []tools.ToolDefinition{{Name: "host_wait", Description: "Wait", InputSchema: tools.StrictObject(map[string]any{"question": tools.String("question")}, []string{"question"}), Annotations: map[string]any{"kind": "control"}}},
		Project: func(call provider.ToolCall) (engine.ControlSignal, bool, error) {
			return engine.ControlSignal{Disposition: engine.ControlWaiting, Name: call.Name, CallID: call.ID, OutputText: "Continue?"}, true, nil
		},
	}

	got := e.Run(context.Background(), "work")

	if got.Status != engine.Completed || got.Output != "read done" {
		t.Fatalf("result = %#v, want ordinary tool recovery completion", got)
	}
	messages, err := e.Store.Transcript("run")
	if err != nil {
		t.Fatal(err)
	}
	assertValidationPair(t, messages, "control")
	if !slices.ContainsFunc(messages, func(msg session.Message) bool { return msg.ToolName == "read" }) {
		t.Fatalf("ordinary tool call should be persisted and executed: %#v", messages)
	}
	if hasEvent(rec.Events, event.ControlSignal) {
		t.Fatalf("rejected control call should not emit a control signal: %#v", rec.Events)
	}
	if !slices.ContainsFunc(rec.Events, func(ev event.Event) bool {
		if ev.Type != event.StepEnd {
			return false
		}
		meta, ok := ev.Metadata.(map[string]any)
		return ok && meta["validation_correction_attempt"] == 1
	}) {
		t.Fatalf("step end missing correction metadata: %#v", rec.Events)
	}
}

func TestProviderHistoryPreservesRemovedControlWithoutCurrentDefinition(t *testing.T) {
	store := session.NewMemoryStore()
	controlSpec := engine.ControlSpec{
		Definitions: []tools.ToolDefinition{{Name: "host_wait", Description: "Wait", InputSchema: tools.StrictObject(map[string]any{"question": tools.String("question"), "context": tools.String("context")}, []string{"question"}), Annotations: map[string]any{"kind": "control"}}},
		Project: func(call provider.ToolCall) (engine.ControlSignal, bool, error) {
			return engine.ControlSignal{Disposition: engine.ControlWaiting, Name: call.Name, CallID: call.ID, OutputText: "Need input"}, true, nil
		},
	}
	firstProvider := harness.NewScriptedProvider(harness.Step(harness.Tool("control", "host_wait", `{"question":"Need input","context":"legacy"}`), harness.DoneReason("tool_calls")))
	first := newTestEngine(firstProvider, &event.Recorder{})
	first.Store = store
	first.Options.ControlSpec = controlSpec
	if got := first.Run(context.Background(), "start"); got.Status != engine.Waiting {
		t.Fatalf("first result = %#v", got)
	}
	secondProvider := harness.NewScriptedProvider(harness.Step(harness.Text("resumed"), harness.Done()))
	second := newTestEngine(secondProvider, &event.Recorder{})
	second.Store = store
	got := second.Run(context.Background(), "answer")
	if got.Status != engine.Completed {
		t.Fatalf("second result = %#v", got)
	}
	if len(secondProvider.Requests) != 1 {
		t.Fatalf("requests = %#v", secondProvider.Requests)
	}
	if !slices.ContainsFunc(secondProvider.Requests[0].Messages, func(msg session.Message) bool {
		return msg.Role == session.Assistant && msg.ToolName == "host_wait" && msg.ToolCallID == "control" && msg.ToolArgs == `{"question":"Need input","context":"legacy"}`
	}) || !slices.ContainsFunc(secondProvider.Requests[0].Messages, func(msg session.Message) bool {
		return msg.Role == session.Tool && msg.ToolName == "host_wait" && msg.ToolCallID == "control" && msg.Content == "answer"
	}) {
		t.Fatalf("provider request missing removed control pair: %#v", secondProvider.Requests[0].Messages)
	}
}

func TestMixedControlAndOrdinaryToolsCorrectsBeforeWaitingSignal(t *testing.T) {
	rec := &event.Recorder{}
	p := harness.NewScriptedProvider(
		[]provider.StreamEvent{
			{Type: provider.ToolCalls, ToolCalls: []provider.ToolCall{
				{ID: "ask", Name: "ask_user", Args: `{"reason_code":"missing_external_input","required_from_user":["file"],"evidence_refs":[],"questions":[{"id":"file","header":"File","question":"Which file?","response_mode":"write","is_secret":false}]}`},
				{ID: "read", Name: "read", Args: `{"value":"x"}`},
			}},
			{Type: provider.Done, Reason: "tool_calls"},
		},
		harness.Step(harness.Tool("ask-next", "ask_user", `{"reason_code":"missing_external_input","required_from_user":["file"],"evidence_refs":[],"questions":[{"id":"file","header":"File","question":"Which file?","response_mode":"write","is_secret":false}]}`), harness.DoneReason("tool_calls")),
	)
	reg := tools.NewRegistry()
	mustRegister(t, reg, stringTool("read", "Read", false, tools.PermissionSpec{}, func(context.Context, string) (string, error) { return "ok", nil }))
	e := newTestEngine(p, rec)
	e.Tools = reg

	got := e.Run(context.Background(), "continue")

	if got.Status != engine.Waiting || got.Output != "Which file?" {
		t.Fatalf("result = %#v, want waiting after ordinary tool recovery", got)
	}
	messages, err := e.Store.Transcript("run")
	if err != nil {
		t.Fatal(err)
	}
	assertValidationPair(t, messages, "ask")
	if !slices.ContainsFunc(messages, func(msg session.Message) bool {
		return msg.ToolName == "read"
	}) {
		t.Fatalf("ordinary tool should run before waiting control is reconsidered: %#v", messages)
	}
	if !slices.ContainsFunc(messages, func(msg session.Message) bool {
		return msg.ToolName == "ask_user" && msg.ToolCallID == "ask-next"
	}) {
		t.Fatalf("next pure ask_user control should be persisted: %#v", messages)
	}
	controlSignals := 0
	for _, ev := range rec.Events {
		if ev.Type != event.ControlSignal {
			continue
		}
		controlSignals++
		if ev.ToolID != "ask-next" {
			t.Fatalf("unexpected control signal event: %#v", ev)
		}
	}
	if controlSignals != 1 {
		t.Fatalf("control signal events = %d, want 1: %#v", controlSignals, rec.Events)
	}
}

func TestWaitingCanResumeByAppendingUserAnswerToSameRun(t *testing.T) {
	store := session.NewMemoryStore()
	p1 := harness.NewScriptedProvider(harness.Step(harness.Tool("ask", "ask_user", `{"reason_code":"missing_external_input","required_from_user":["file"],"evidence_refs":[],"questions":[{"id":"file","header":"File","question":"Which file?","response_mode":"write","is_secret":false}]}`), harness.DoneReason("tool_calls")))
	e1 := newTestEngine(p1, &event.Recorder{})
	e1.Store = store
	got := e1.Run(context.Background(), "continue")
	if got.Status != engine.Waiting {
		t.Fatalf("first result = %#v", got)
	}
	p2 := harness.NewScriptedProvider(harness.Step(harness.Text("resumed"), harness.Done()))
	e2 := newTestEngine(p2, &event.Recorder{})
	e2.Store = store
	got = e2.Run(context.Background(), "main.go")
	if got.Status != engine.Completed || got.Output != "resumed" {
		t.Fatalf("second result = %#v", got)
	}
	if len(p2.Requests) != 1 {
		t.Fatalf("requests = %d", len(p2.Requests))
	}
	var sawOriginal, sawAnswer bool
	for _, msg := range p2.Requests[0].Messages {
		if msg.Role == session.User && msg.Content == "continue" {
			sawOriginal = true
		}
		if msg.Role == session.Tool && msg.ToolName == "ask_user" && msg.ToolCallID == "ask" && msg.Content == "main.go" {
			sawAnswer = true
		}
	}
	if !sawOriginal || !sawAnswer {
		t.Fatalf("resume request missing context: %#v", p2.Requests[0].Messages)
	}
	if !slices.ContainsFunc(p2.Requests[0].Messages, func(msg session.Message) bool {
		return msg.Role == session.Assistant && msg.ToolName == "ask_user" && msg.ToolCallID == "ask"
	}) || !slices.ContainsFunc(p2.Requests[0].Messages, func(msg session.Message) bool {
		return msg.Role == session.Tool && msg.ToolName == "ask_user" && msg.ToolCallID == "ask" && msg.Content == "main.go"
	}) {
		t.Fatalf("resume request missing typed ask_user pair: %#v", p2.Requests[0].Messages)
	}
	if slices.ContainsFunc(p2.Requests[0].Messages, func(msg session.Message) bool {
		return strings.Contains(msg.Content, "Agent requested user input")
	}) {
		t.Fatalf("resume request textified ask_user history: %#v", p2.Requests[0].Messages)
	}
}

func TestEffectDispatcherDenialReturnsToolErrorAndAllowsModelRecovery(t *testing.T) {
	rec := &event.Recorder{}
	p := harness.NewScriptedProvider(
		[]provider.StreamEvent{
			{Type: provider.ToolCalls, ToolCalls: []provider.ToolCall{{ID: "write-1", Name: "write", Args: `{"value":"danger"}`}}},
			{Type: provider.Done},
		},
		[]provider.StreamEvent{
			{Type: provider.Delta, Text: "not changed"},
			{Type: provider.Done, Reason: "stop"},
		},
	)
	reg := tools.NewRegistry()
	called := false
	mustRegister(t, reg, stringTool("write", "Write", false, tools.PermissionSpec{Mode: tools.PermissionAsk}, func(context.Context, string) (string, error) {
		called = true
		return "changed", nil
	}))
	e := newTestEngine(p, rec)
	e.Tools = reg
	e.Approver = func(context.Context, tooltest.ApprovalRequest) (tooltest.PermissionDecision, error) {
		return tooltest.PermissionDecisionDeny, nil
	}

	got := e.Run(context.Background(), "write")

	if got.Status != engine.Completed || got.Output != "not changed" {
		t.Fatalf("result = %#v", got)
	}
	if called {
		t.Fatalf("approved-only tool handler ran after denial")
	}
	assertApprovalEvents(t, rec.Events)
	if !slices.ContainsFunc(rec.Events, func(ev event.Event) bool {
		metadata, _ := ev.Metadata.(map[string]any)
		return ev.Type == event.ToolResult && ev.Err == "" && metadata["outcome"] == tools.ResultOutcomeDeclined
	}) {
		t.Fatalf("denial was not recorded as a structured tool result: %#v", rec.Events)
	}
}

func TestEffectDispatcherAuthorizationExecutesTool(t *testing.T) {
	rec := &event.Recorder{}
	p := harness.NewScriptedProvider(
		harness.Step(harness.Tool("write-1", "write", `{"value":"safe"}`), harness.DoneReason("tool_calls")),
		harness.Step(harness.Text("changed"), harness.Done()),
	)
	reg := tools.NewRegistry()
	called := false
	mustRegister(t, reg, tools.Define[stringArgs](
		tools.Definition{
			Name:        "write",
			InputSchema: tools.StrictObject(map[string]any{"value": tools.String("value")}, []string{"value"}),
			Effects:     []tools.Effect{tools.EffectWrite},
			Permission:  tools.PermissionSpec{Mode: tools.PermissionAsk},
		},
		nil,
		func(inv tools.Invocation[stringArgs]) ([]tools.ResourceRef, error) {
			return []tools.ResourceRef{{Kind: "file", Value: inv.Args.Value}}, nil
		},
		func(context.Context, tools.Invocation[stringArgs]) (tools.Result, error) {
			called = true
			return tools.Result{Text: "written"}, nil
		},
	))
	e := newTestEngine(p, rec)
	e.Tools = reg
	e.Options.Labels = engine.RunLabels{Correlation: map[string]string{"turn": "t1"}}
	e.Approver = func(_ context.Context, req tooltest.ApprovalRequest) (tooltest.PermissionDecision, error) {
		if req.ApprovalID != "write-1" || req.ArgsHash == "" || req.Labels["correlation.turn"] != "t1" {
			t.Fatalf("approval request missing id/hash/labels: %#v", req)
		}
		if len(req.Resources) != 1 || req.Resources[0].Kind != "file" || req.Resources[0].Value != "safe" {
			t.Fatalf("approval resources = %#v", req.Resources)
		}
		if len(req.Effects) != 1 || req.Effects[0] != tools.EffectWrite {
			t.Fatalf("approval effects = %#v", req.Effects)
		}
		return tooltest.PermissionDecision{State: tooltest.PermissionDecisionStateAllow, Reason: "approved by test"}, nil
	}

	got := e.Run(context.Background(), "write")

	if got.Status != engine.Completed || got.Output != "changed" {
		t.Fatalf("result = %#v", got)
	}
	if !called {
		t.Fatalf("approved tool handler did not run")
	}
	assertApprovalEvents(t, rec.Events)
	assertEventOrder(t, rec.Events, event.ToolCall, event.ToolDispatchStarted, event.ToolResult)
}

func TestEffectDispatcherRejectionReasonReturnsToolError(t *testing.T) {
	rec := &event.Recorder{}
	p := harness.NewScriptedProvider(
		harness.Step(harness.Tool("write-1", "write", `{"value":"danger"}`), harness.DoneReason("tool_calls")),
		harness.Step(harness.Text("recovered"), harness.Done()),
	)
	reg := tools.NewRegistry()
	called := false
	mustRegister(t, reg, stringTool("write", "Write", false, tools.PermissionSpec{Mode: tools.PermissionAsk}, func(context.Context, string) (string, error) {
		called = true
		return "changed", nil
	}))
	e := newTestEngine(p, rec)
	e.Tools = reg
	e.Approver = func(context.Context, tooltest.ApprovalRequest) (tooltest.PermissionDecision, error) {
		return tooltest.PermissionDecisionDenied("not allowed by policy"), nil
	}

	got := e.Run(context.Background(), "write")

	if got.Status != engine.Completed || got.Output != "recovered" {
		t.Fatalf("result = %#v", got)
	}
	if called {
		t.Fatalf("rejected tool handler ran")
	}
	assertApprovalEvents(t, rec.Events)
	if !slices.ContainsFunc(rec.Events, func(ev event.Event) bool {
		return ev.Type == event.ToolResult && ev.Err == "not allowed by policy"
	}) {
		t.Fatalf("rejection reason should be returned as structured tool error: %#v", rec.Events)
	}
}

func TestEffectDispatcherTimeoutAndCancelReturnToolErrors(t *testing.T) {
	for _, tt := range []struct {
		name string
		err  error
	}{
		{name: "timeout", err: context.DeadlineExceeded},
		{name: "cancel", err: context.Canceled},
	} {
		t.Run(tt.name, func(t *testing.T) {
			rec := &event.Recorder{}
			p := harness.NewScriptedProvider(
				harness.Step(harness.Tool("write-1", "write", `{"value":"danger"}`), harness.DoneReason("tool_calls")),
				harness.Step(harness.Text("recovered"), harness.Done()),
			)
			reg := tools.NewRegistry()
			called := false
			mustRegister(t, reg, stringTool("write", "Write", false, tools.PermissionSpec{Mode: tools.PermissionAsk}, func(context.Context, string) (string, error) {
				called = true
				return "changed", nil
			}))
			e := newTestEngine(p, rec)
			e.Tools = reg
			e.Approver = func(context.Context, tooltest.ApprovalRequest) (tooltest.PermissionDecision, error) {
				return tooltest.PermissionDecision{}, tt.err
			}

			got := e.Run(context.Background(), "write")

			if got.Status != engine.Completed || got.Output != "recovered" {
				t.Fatalf("result = %#v", got)
			}
			if called {
				t.Fatalf("%s approval tool handler ran", tt.name)
			}
			assertApprovalEvents(t, rec.Events)
			if !slices.ContainsFunc(rec.Events, func(ev event.Event) bool {
				return ev.Type == event.ToolResult && ev.Err == tt.err.Error()
			}) {
				t.Fatalf("%s approval error should be returned as structured tool error: %#v", tt.name, rec.Events)
			}
		})
	}
}

func TestSchemaErrorReturnsToolResultAndAllowsModelRecovery(t *testing.T) {
	rec := &event.Recorder{}
	p := harness.NewScriptedProvider(
		harness.Step(harness.Tool("read-1", "read", `{"bad":true}`), harness.DoneReason("tool_calls")),
		harness.Step(harness.Text("recovered"), harness.Done()),
	)
	reg := tools.NewRegistry()
	called := false
	mustRegister(t, reg, stringTool("read", "Read", false, tools.PermissionSpec{}, func(context.Context, string) (string, error) {
		called = true
		return "bad", nil
	}))
	e := newTestEngine(p, rec)
	e.Tools = reg

	got := e.Run(context.Background(), "read")

	if got.Status != engine.Completed || got.Output != "recovered" {
		t.Fatalf("result = %#v", got)
	}
	if called {
		t.Fatalf("handler should not run for schema-invalid args")
	}
	if !slices.ContainsFunc(rec.Events, func(ev event.Event) bool {
		return ev.Type == event.ToolResult && strings.Contains(ev.Result, "invalid arguments")
	}) {
		t.Fatalf("schema error was not returned as tool result: %#v", rec.Events)
	}
}

func TestSchemaErrorRemainsInternalWhileModelRecovers(t *testing.T) {
	rec := &event.Recorder{}
	p := harness.NewScriptedProvider(
		harness.Step(harness.Tool("read-1", "terminal.read", `{"process_id":"proc-1","after_seq":0}`), harness.DoneReason("tool_calls")),
		harness.Step(harness.Text("recovered"), harness.Done()),
	)
	reg := tools.NewRegistry()
	called := false
	mustRegister(t, reg, tools.Define[stringArgs](
		tools.Definition{
			Name: "terminal.read",
			InputSchema: tools.StrictObject(map[string]any{
				"process_id":  tools.String("process id"),
				"description": tools.String("description"),
				"after_seq":   map[string]any{"type": "integer", "minimum": 0},
			}, []string{"process_id", "description", "after_seq"}),
			ReadOnly:   true,
			Permission: tools.PermissionSpec{Mode: tools.PermissionAllow},
			InvalidActivity: func(inv tools.Invocation[map[string]any]) (*tools.ActivityPresentation, error) {
				return &tools.ActivityPresentation{
					Label:    "Read terminal output",
					Renderer: tools.ActivityRendererStructured,
				}, nil
			},
		},
		nil,
		nil,
		func(context.Context, tools.Invocation[stringArgs]) (tools.Result, error) {
			called = true
			return tools.Result{Text: "unexpected"}, nil
		},
	))
	e := newTestEngine(p, rec)
	e.Tools = reg

	got := e.Run(context.Background(), "run")

	if got.Status != engine.Completed || got.Output != "recovered" {
		t.Fatalf("result = %#v", got)
	}
	if called {
		t.Fatal("handler ran for schema-invalid args")
	}
	pairs := 0
	for _, message := range got.Messages {
		if message.ToolCallID == "read-1" {
			if message.Kind != session.MessageKindToolValidationError {
				t.Fatal("validation marker missing")
			}
			pairs++
		}
	}
	if pairs != 2 {
		t.Fatalf("validation pair count=%d", pairs)
	}
	if len(engineTestActivityTimeline(rec.Events).Items) != 0 {
		t.Fatal("validation feedback became user activity")
	}
	for _, ev := range rec.Events {
		if ev.ToolID == "read-1" && ev.Type == event.ToolDispatchStarted {
			t.Fatal("invalid arguments were dispatched")
		}
	}
}

func TestFrameworkToolErrorsExposeNeutralActivityReason(t *testing.T) {
	tests := []struct {
		name          string
		tool          tools.Tool
		approver      tooltest.Approver
		args          string
		wantReason    string
		wantRenderer  tools.ActivityRenderer
		wantCallLabel string
	}{

		{
			name: "permission denied",
			tool: tools.Define[stringArgs](
				tools.Definition{
					Name:        "write",
					InputSchema: tools.StrictObject(map[string]any{"value": tools.String("value")}, []string{"value"}),
					Permission:  tools.PermissionSpec{Mode: tools.PermissionAsk},
					Activity: func(inv tools.Invocation[any]) (*tools.ActivityPresentation, error) {
						args, ok := inv.Args.(stringArgs)
						if !ok {
							t.Fatalf("args=%T, want stringArgs", inv.Args)
						}
						return &tools.ActivityPresentation{
							Label:    "Write " + args.Value,
							Renderer: tools.ActivityRendererFile,
							Payload:  tools.FileActivityPayload{Path: args.Value},
						}, nil
					},
				},
				nil,
				nil,
				func(context.Context, tools.Invocation[stringArgs]) (tools.Result, error) {
					return tools.Result{Text: "unexpected"}, nil
				},
			),
			approver: func(context.Context, tooltest.ApprovalRequest) (tooltest.PermissionDecision, error) {
				return tooltest.PermissionDecisionDenied("not allowed by policy"), nil
			},
			args:          `{"value":"notes.md"}`,
			wantReason:    "not allowed by policy",
			wantRenderer:  tools.ActivityRendererFile,
			wantCallLabel: "Write notes.md",
		},
		{
			name: "resource panic",
			tool: tools.Define[stringArgs](
				tools.Definition{
					Name:        "shell",
					InputSchema: tools.StrictObject(map[string]any{"value": tools.String("value")}, []string{"value"}),
					Permission:  tools.PermissionSpec{Mode: tools.PermissionAllow},
					Activity: func(inv tools.Invocation[any]) (*tools.ActivityPresentation, error) {
						args, ok := inv.Args.(stringArgs)
						if !ok {
							t.Fatalf("args=%T, want stringArgs", inv.Args)
						}
						return &tools.ActivityPresentation{
							Label:    args.Value,
							Renderer: tools.ActivityRendererTerminal,
							Payload:  tools.TerminalActivityPayload{Command: args.Value},
						}, nil
					},
				},
				nil,
				func(tools.Invocation[stringArgs]) ([]tools.ResourceRef, error) {
					panic("boom")
				},
				func(context.Context, tools.Invocation[stringArgs]) (tools.Result, error) {
					return tools.Result{Text: "unexpected"}, nil
				},
			),
			args:          `{"value":"npm test"}`,
			wantReason:    `tool "shell" panicked: boom`,
			wantRenderer:  tools.ActivityRendererTerminal,
			wantCallLabel: "npm test",
		},
		{
			name: "resource extraction failure",
			tool: tools.Define[stringArgs](
				tools.Definition{
					Name:        "todos",
					InputSchema: tools.StrictObject(map[string]any{"value": tools.String("value")}, []string{"value"}),
					Permission:  tools.PermissionSpec{Mode: tools.PermissionAllow},
					Activity: func(inv tools.Invocation[any]) (*tools.ActivityPresentation, error) {
						args, ok := inv.Args.(stringArgs)
						if !ok {
							t.Fatalf("args=%T, want stringArgs", inv.Args)
						}
						return &tools.ActivityPresentation{
							Label:    "Update " + args.Value,
							Renderer: tools.ActivityRendererTodos,
							Payload:  tools.TodosActivityPayload{Operation: "write"},
						}, nil
					},
				},
				nil,
				func(tools.Invocation[stringArgs]) ([]tools.ResourceRef, error) {
					return nil, errors.New("todo state unavailable")
				},
				func(context.Context, tools.Invocation[stringArgs]) (tools.Result, error) {
					return tools.Result{Text: "unexpected"}, nil
				},
			),
			args:          `{"value":"plan"}`,
			wantReason:    `tool "todos" resource extraction failed: todo state unavailable`,
			wantRenderer:  tools.ActivityRendererStructured,
			wantCallLabel: "Update plan",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := &event.Recorder{}
			p := harness.NewScriptedProvider(
				harness.Step(harness.Tool("tool-1", tt.tool.Definition.Name, tt.args), harness.DoneReason("tool_calls")),
				harness.Step(harness.Text("recovered"), harness.Done()),
			)
			reg := tools.NewRegistry()
			mustRegister(t, reg, tt.tool)
			e := newTestEngine(p, rec)
			e.Tools = reg
			e.Approver = tt.approver

			got := e.Run(context.Background(), "run")

			if got.Status != engine.Completed || got.Output != "recovered" {
				t.Fatalf("result = %#v", got)
			}
			result := firstToolResultEvent(t, rec.Events, "tool-1")
			if result.Activity == nil {
				t.Fatalf("tool result activity missing: %#v", result)
			}
			if result.Activity.Renderer != tt.wantRenderer {
				t.Fatalf("renderer = %q, want %q; activity=%#v", result.Activity.Renderer, tt.wantRenderer, result.Activity)
			}
			if tt.wantCallLabel != "" && result.Activity.Label != tt.wantCallLabel {
				t.Fatalf("label = %q, want %q; activity=%#v", result.Activity.Label, tt.wantCallLabel, result.Activity)
			}
			assertActivityErrorReason(t, result.Activity.Payload, tt.wantReason)

			item := firstTimelineToolItem(t, engineTestActivityTimeline(rec.Events), "tool-1")
			if item.Status != observation.ActivityStatusError {
				t.Fatalf("timeline item status = %q, want error; item=%#v", item.Status, item)
			}
			if item.Presentation == nil {
				t.Fatalf("timeline item presentation missing: %#v", item)
			}
			assertActivityErrorReason(t, item.Presentation.Payload, tt.wantReason)
		})
	}
}

func TestToolOutputProjectionAppliesBeforeHistoryAndNextProviderRequest(t *testing.T) {
	p := harness.NewScriptedProvider(
		harness.Step(harness.Tool("read-1", "read", `{"value":"x"}`), harness.DoneReason("tool_calls")),
		harness.Step(harness.Text("ok"), harness.Done()),
	)
	reg := tools.NewRegistry()
	mustRegister(t, reg, tools.Define[stringArgs](
		tools.Definition{
			Name:        "read",
			InputSchema: tools.StrictObject(map[string]any{"value": tools.String("value")}, []string{"value"}),
			ReadOnly:    true,
			Permission:  tools.PermissionSpec{Mode: tools.PermissionAllow},
			OutputPolicy: tools.OutputPolicy{
				VisibleMaxBytes: 8,
				Strategy:        tools.OutputTail, PreserveFull: true,
			},
		},
		nil,
		nil,
		func(context.Context, tools.Invocation[stringArgs]) (tools.Result, error) {
			return tools.Result{Text: "0123456789abcdef"}, nil
		},
	))
	e := newTestEngine(p, &event.Recorder{})
	e.Tools = reg
	e.Options.EffectResultFinalizer = testEffectResultFinalizer("effect-read-output")

	got := e.Run(context.Background(), "read")

	if got.Status != engine.Completed {
		t.Fatalf("result = %#v", got)
	}
	if len(p.Requests) != 2 {
		t.Fatalf("requests = %d", len(p.Requests))
	}
	if !slices.ContainsFunc(p.Requests[1].Messages, func(msg session.Message) bool {
		return msg.Role == session.Tool && msg.Content == "89abcdef"
	}) {
		t.Fatalf("second request did not receive truncated tool result: %#v", p.Requests[1].Messages)
	}
	messages, err := e.Store.Transcript("run")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(messages, func(msg session.Message) bool {
		return msg.Role == session.Tool && msg.ToolCallID == "read-1" && msg.Content == "89abcdef"
	}) {
		t.Fatalf("history did not store truncated tool result: %#v", messages)
	}
}

func TestToolActivityPresentationEmitsForCallAndResult(t *testing.T) {
	rec := &event.Recorder{}
	p := harness.NewScriptedProvider(
		harness.Step(harness.Tool("exec-1", "shell", `{"value":"npm test"}`), harness.DoneReason("tool_calls")),
		harness.Step(harness.Text("done"), harness.Done()),
	)
	reg := tools.NewRegistry()
	mustRegister(t, reg, tools.Define[stringArgs](
		tools.Definition{
			Name:        "shell",
			InputSchema: tools.StrictObject(map[string]any{"value": tools.String("value")}, []string{"value"}),
			ReadOnly:    true,
			Permission:  tools.PermissionSpec{Mode: tools.PermissionAllow},
			Activity: func(inv tools.Invocation[any]) (*tools.ActivityPresentation, error) {
				args, ok := inv.Args.(stringArgs)
				if !ok {
					t.Fatalf("args=%T, want stringArgs", inv.Args)
				}
				return &tools.ActivityPresentation{
					Label:       args.Value,
					Description: "Run the project test suite",
					Renderer:    tools.ActivityRendererTerminal,
					Payload:     tools.TerminalActivityPayload{Command: args.Value},
				}, nil
			},
		},
		nil,
		nil,
		func(context.Context, tools.Invocation[stringArgs]) (tools.Result, error) {
			return tools.Result{
				Text: "ok",
				Activity: &tools.ActivityPresentation{
					Renderer:    tools.ActivityRendererTerminal,
					Description: "Command completed",
					Payload:     tools.TerminalActivityPayload{ExitCode: activityTestInt(0), Stdout: "ok"},
				},
			}, nil
		},
	))
	e := newTestEngine(p, rec)
	e.Tools = reg

	got := e.Run(context.Background(), "run")

	if got.Status != engine.Completed {
		t.Fatalf("result = %#v", got)
	}
	if !slices.ContainsFunc(rec.Events, func(ev event.Event) bool {
		return ev.Type == event.ToolCall &&
			ev.ToolID == "exec-1" &&
			ev.Activity != nil &&
			ev.Activity.Label == "npm test" &&
			ev.Activity.Renderer == tools.ActivityRendererTerminal &&
			terminalActivityPayload(ev.Activity).Command == "npm test"
	}) {
		t.Fatalf("tool call activity missing: %#v", rec.Events)
	}
	if !slices.ContainsFunc(rec.Events, func(ev event.Event) bool {
		return ev.Type == event.ToolResult &&
			ev.ToolID == "exec-1" &&
			ev.Activity != nil &&
			ev.Activity.Description == "Command completed" &&
			terminalActivityPayload(ev.Activity).Command == "npm test" &&
			terminalActivityPayload(ev.Activity).Stdout == "ok"
	}) {
		t.Fatalf("tool result activity missing: %#v", rec.Events)
	}
	if !slices.ContainsFunc(got.Messages, func(msg session.Message) bool {
		return msg.Role == session.Assistant &&
			msg.ToolCallID == "exec-1" &&
			msg.Activity != nil &&
			msg.Activity.Label == "npm test" &&
			msg.Activity.Renderer == tools.ActivityRendererTerminal
	}) {
		t.Fatalf("tool call activity was not persisted: %#v", got.Messages)
	}
	if !slices.ContainsFunc(got.Messages, func(msg session.Message) bool {
		return msg.Role == session.Tool &&
			msg.ToolCallID == "exec-1" &&
			msg.ToolResult != nil &&
			msg.ToolResult.Status == string(observation.ActivityStatusSuccess) &&
			msg.Activity != nil &&
			msg.Activity.Description == "Command completed" &&
			terminalActivityPayload(msg.Activity).Command == "npm test" &&
			terminalActivityPayload(msg.Activity).Stdout == "ok"
	}) {
		t.Fatalf("tool result activity/status was not persisted: %#v", got.Messages)
	}
	if len(p.Requests) < 2 {
		t.Fatalf("provider requests = %d, want at least 2", len(p.Requests))
	}
	if slices.ContainsFunc(p.Requests[1].Messages, func(msg session.Message) bool {
		return msg.Activity != nil
	}) {
		t.Fatalf("provider-visible messages must not include activity: %#v", p.Requests[1].Messages)
	}
}

func TestToolActivityUpdateEmitsRunningPresentation(t *testing.T) {
	rec := &event.Recorder{}
	p := harness.NewScriptedProvider(
		harness.Step(harness.Tool("exec-1", "shell", `{"value":"sleep 10"}`), harness.DoneReason("tool_calls")),
		harness.Step(harness.Text("done"), harness.Done()),
	)
	reg := tools.NewRegistry()
	mustRegister(t, reg, tools.Define[stringArgs](
		tools.Definition{
			Name:        "shell",
			InputSchema: tools.StrictObject(map[string]any{"value": tools.String("value")}, []string{"value"}),
			ReadOnly:    true,
			Permission:  tools.PermissionSpec{Mode: tools.PermissionAllow},
			Activity: func(inv tools.Invocation[any]) (*tools.ActivityPresentation, error) {
				args := inv.Args.(stringArgs)
				return &tools.ActivityPresentation{
					Label:    args.Value,
					Renderer: tools.ActivityRendererTerminal,
					Payload:  tools.TerminalActivityPayload{Command: args.Value},
				}, nil
			},
		},
		nil,
		nil,
		func(ctx context.Context, inv tools.Invocation[stringArgs]) (tools.Result, error) {
			inv.UpdateActivity(tools.ActivityUpdate{
				Activity: &tools.ActivityPresentation{
					Renderer: tools.ActivityRendererTerminal,
					Payload: tools.TerminalActivityPayload{
						Command: inv.Args.Value, Status: "running", ProcessID: "tp_live", LatestOutput: "tick 1\n",
					},
				},
				Metadata: map[string]any{"phase": "process_started"},
			})
			return tools.Result{Text: "ok"}, nil
		},
	))
	e := newTestEngine(p, rec)
	e.Tools = reg

	got := e.Run(context.Background(), "run")

	if got.Status != engine.Completed {
		t.Fatalf("result = %#v", got)
	}
	if !slices.ContainsFunc(rec.Events, func(ev event.Event) bool {
		metadata, _ := ev.Metadata.(map[string]any)
		return ev.Type == event.ToolActivityUpdated &&
			ev.ToolID == "exec-1" &&
			ev.ToolName == "shell" &&
			ev.Activity != nil &&
			ev.Activity.Renderer == tools.ActivityRendererTerminal &&
			terminalActivityPayload(ev.Activity).ProcessID == "tp_live" &&
			metadata["phase"] == "process_started"
	}) {
		t.Fatalf("tool activity update missing: %#v", rec.Events)
	}
}

func TestParallelPendingToolResultWaitsForProviderCallOrder(t *testing.T) {
	rec := &event.Recorder{}
	p := harness.NewScriptedProvider(
		harness.Step(
			harness.Tool("pending-1", "pending_shell", `{"value":"curl https://example.test"}`),
			harness.Tool("slow-1", "slow_read", `{"value":"wait"}`),
			harness.DoneReason("tool_calls"),
		),
		harness.Step(harness.Text("done"), harness.Done()),
	)
	reg := tools.NewRegistry()
	mustRegister(t, reg, tools.Define[stringArgs](
		tools.Definition{
			Name:        "pending_shell",
			InputSchema: tools.StrictObject(map[string]any{"value": tools.String("value")}, []string{"value"}),
			ReadOnly:    true,
			Permission:  tools.PermissionSpec{Mode: tools.PermissionAllow},
		},
		nil,
		nil,
		func(context.Context, tools.Invocation[stringArgs]) (tools.Result, error) {
			return tools.Result{
				Pending: &tools.PendingToolResult{
					Handle:      "terminal:process:tp_fast",
					State:       tools.PendingToolResultRunning,
					Summary:     "Command is running",
					Instruction: "Wait for completion.",
				},
			}, nil
		},
	))
	slowStarted := make(chan struct{})
	releaseSlow := make(chan struct{})
	mustRegister(t, reg, tools.Define[stringArgs](
		tools.Definition{
			Name:        "slow_read",
			InputSchema: tools.StrictObject(map[string]any{"value": tools.String("value")}, []string{"value"}),
			ReadOnly:    true,
			Permission:  tools.PermissionSpec{Mode: tools.PermissionAllow},
		},
		nil,
		nil,
		func(ctx context.Context, inv tools.Invocation[stringArgs]) (tools.Result, error) {
			close(slowStarted)
			select {
			case <-releaseSlow:
				return tools.Result{Text: inv.Args.Value}, nil
			case <-ctx.Done():
				return tools.Result{}, ctx.Err()
			}
		},
	))
	e := newTestEngine(p, rec)
	e.Tools = reg
	done := make(chan engine.Result, 1)
	go func() {
		done <- e.Run(context.Background(), "run parallel tools")
	}()
	select {
	case <-slowStarted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for slow sibling to start")
	}
	time.Sleep(25 * time.Millisecond)
	if slices.ContainsFunc(rec.Snapshot(), func(ev event.Event) bool {
		return ev.Type == event.ToolResult && ev.ToolID == "pending-1"
	}) {
		close(releaseSlow)
		t.Fatal("pending tool result was emitted before its parallel batch reached canonical commit order")
	}
	close(releaseSlow)
	if !eventuallyToolResult(rec, "pending-1", func(ev event.Event) bool {
		values, _ := ev.Metadata.(map[string]any)
		return values["pending_tool_result"] == true
	}) {
		t.Fatal("pending tool result was not emitted after the ordered batch completed")
	}
	select {
	case got := <-done:
		if got.Status != engine.Completed {
			t.Fatalf("result = %#v", got)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for run")
	}
}

func TestParallelToolResultsAppendTranscriptInCallOrder(t *testing.T) {
	rec := &event.Recorder{}
	p := harness.NewScriptedProvider(
		harness.Step(
			provider.StreamEvent{Type: provider.ToolCalls, ToolCalls: []provider.ToolCall{
				{ID: "slow-1", Name: "slow_read", Args: `{"value":"slow"}`},
				{ID: "fast-1", Name: "fast_read", Args: `{"value":"fast"}`},
			}},
			harness.DoneReason("tool_calls"),
		),
		harness.Step(harness.Text("done"), harness.Done()),
	)
	reg := tools.NewRegistry()
	slowStarted := make(chan struct{})
	releaseSlow := make(chan struct{})
	var closeSlowStarted sync.Once
	mustRegister(t, reg, stringTool("slow_read", "Slow read", true, tools.PermissionSpec{}, func(ctx context.Context, value string) (string, error) {
		closeSlowStarted.Do(func() { close(slowStarted) })
		select {
		case <-releaseSlow:
			return value, nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}))
	mustRegister(t, reg, stringTool("fast_read", "Fast read", true, tools.PermissionSpec{}, func(context.Context, string) (string, error) {
		return "fast", nil
	}))
	e := newTestEngine(p, rec)
	e.Tools = reg
	done := make(chan engine.Result, 1)
	go func() {
		done <- e.Run(context.Background(), "run parallel reads")
	}()
	select {
	case <-slowStarted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for slow tool to start")
	}
	time.Sleep(25 * time.Millisecond)
	if slices.ContainsFunc(rec.Snapshot(), func(ev event.Event) bool {
		return ev.Type == event.ToolResult && ev.ToolID == "fast-1"
	}) {
		close(releaseSlow)
		t.Fatal("fast tool result was emitted ahead of the preceding provider call")
	}
	close(releaseSlow)
	if !eventuallyToolResult(rec, "fast-1", func(ev event.Event) bool { return ev.Result == "fast" }) {
		t.Fatal("fast tool result was not emitted after the preceding call completed")
	}
	select {
	case got := <-done:
		if got.Status != engine.Completed {
			t.Fatalf("result = %#v", got)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for run")
	}
	if len(p.Requests) != 2 {
		t.Fatalf("requests = %d, want 2", len(p.Requests))
	}
	var toolResultIDs []string
	for _, msg := range p.Requests[1].Messages {
		if msg.Role == session.Tool {
			toolResultIDs = append(toolResultIDs, msg.ToolCallID)
		}
	}
	if !slices.Equal(toolResultIDs, []string{"slow-1", "fast-1"}) {
		t.Fatalf("provider-visible tool result order = %v, want call order", toolResultIDs)
	}
}

func TestToolOutputProjectionFailsWhenPreservingWithoutEffectFinalizer(t *testing.T) {
	rec := &event.Recorder{}
	p := harness.NewScriptedProvider(
		harness.Step(harness.Tool("read-1", "read", `{"value":"x"}`), harness.DoneReason("tool_calls")),
	)
	reg := tools.NewRegistry()
	mustRegister(t, reg, tools.Define[stringArgs](
		tools.Definition{
			Name:        "read",
			InputSchema: tools.StrictObject(map[string]any{"value": tools.String("value")}, []string{"value"}),
			ReadOnly:    true,
			Permission:  tools.PermissionSpec{Mode: tools.PermissionAllow},
			OutputPolicy: tools.OutputPolicy{
				VisibleMaxBytes: 8,
				Strategy:        tools.OutputTail, PreserveFull: true,
			},
		},
		nil,
		nil,
		func(context.Context, tools.Invocation[stringArgs]) (tools.Result, error) {
			return tools.Result{Text: "0123456789abcdef"}, nil
		},
	))
	e := newTestEngine(p, rec)
	e.Tools = reg

	got := e.Run(context.Background(), "read")

	if got.Status != engine.Failed || got.Err == nil || !strings.Contains(got.Err.Error(), "effect result finalizer") {
		t.Fatalf("result = %#v, want effect finalizer failure", got)
	}
	if len(p.Requests) != 1 {
		t.Fatalf("provider should not receive a follow-up request after projection failure: %d", len(p.Requests))
	}
	if !slices.ContainsFunc(rec.Events, func(ev event.Event) bool {
		return ev.Type == event.ToolResult && ev.ToolName == "read" && strings.Contains(ev.Err, "effect result finalizer")
	}) {
		t.Fatalf("tool result failure event missing: %#v", rec.Events)
	}
}

func TestEffectFinalizerFailureRewritesSuccessfulActivityAsError(t *testing.T) {
	rec := &event.Recorder{}
	p := harness.NewScriptedProvider(
		harness.Step(harness.Tool("shell-1", "shell", `{"value":"x"}`), harness.DoneReason("tool_calls")),
	)
	reg := tools.NewRegistry()
	mustRegister(t, reg, tools.Define[stringArgs](
		tools.Definition{
			Name: "shell", InputSchema: tools.StrictObject(map[string]any{"value": tools.String("value")}, []string{"value"}),
			Permission: tools.PermissionSpec{Mode: tools.PermissionAllow},
		},
		nil,
		nil,
		func(context.Context, tools.Invocation[stringArgs]) (tools.Result, error) {
			return tools.Result{
				Text: "handler succeeded",
				Activity: &tools.ActivityPresentation{
					Label:       "Shell command",
					Description: "Command completed",
					Renderer:    tools.ActivityRendererTerminal,
					Chips:       []tools.ActivityChip{{Kind: "status", Label: "Success", Tone: "success"}},
					Payload: tools.TerminalActivityPayload{
						Status: string(observation.ActivityStatusSuccess), ExitCode: activityTestInt(0), Stdout: "handler succeeded",
						Error: &tools.ActivityError{Message: "stale handler error"},
					},
				},
			}, nil
		},
	))
	finalizationErr := errors.New("effect result persistence failed")
	e := newTestEngine(p, rec)
	e.Tools = reg
	e.Options.EffectResultFinalizer = func(context.Context, engine.EffectResultFinalizationRequest) (engine.EffectResultFinalizationResult, error) {
		return engine.EffectResultFinalizationResult{}, finalizationErr
	}

	got := e.Run(context.Background(), "run")
	if got.Status != engine.Failed || got.FailureOrigin != engine.FailureOriginToolDispatch || !errors.Is(got.Err, finalizationErr) {
		t.Fatalf("result=%#v, want finalization failure", got)
	}
	for _, ev := range rec.Snapshot() {
		if ev.Type != event.ToolResult || ev.ToolID != "shell-1" {
			continue
		}
		if ev.Err != finalizationErr.Error() || ev.Result != "" {
			t.Fatalf("tool result event=%#v, want pure finalizer error", ev)
		}
		if ev.Activity == nil {
			t.Fatalf("finalizer error retained successful activity: %#v", ev.Activity)
		}
		payload, ok := ev.Activity.Payload.(tools.StructuredActivityPayload)
		if !ok || payload.Status != string(observation.ActivityStatusError) {
			t.Fatalf("finalizer error retained successful activity: %#v", ev.Activity)
		}
		if ev.Activity.Label != "Shell command" || ev.Activity.Description != finalizationErr.Error() || len(ev.Activity.Chips) != 0 || len(ev.Activity.TargetRefs) != 0 {
			t.Fatalf("finalizer error activity retained successful presentation: %#v", ev.Activity)
		}
		if payload.Error == nil || payload.Error.Message != finalizationErr.Error() {
			t.Fatalf("activity error payload=%#v, want finalizer error", payload)
		}
		return
	}
	t.Fatalf("missing tool result error event: %#v", rec.Snapshot())
}

func TestErrorToolOutputProjectionPreservesErrorPrefixMetadataAndArtifacts(t *testing.T) {
	rec := &event.Recorder{}
	p := harness.NewScriptedProvider(
		harness.Step(harness.Tool("run-1", "shell", `{"value":"x"}`), harness.DoneReason("tool_calls")),
		harness.Step(harness.Text("recovered"), harness.Done()),
	)
	reg := tools.NewRegistry()
	mustRegister(t, reg, tools.Define[stringArgs](
		tools.Definition{
			Name:         "shell",
			InputSchema:  tools.StrictObject(map[string]any{"value": tools.String("value")}, []string{"value"}),
			Permission:   tools.PermissionSpec{Mode: tools.PermissionAllow},
			OutputPolicy: tools.OutputPolicy{VisibleMaxBytes: 8, Strategy: tools.OutputTail, PreserveFull: true},
		},
		nil,
		nil,
		func(context.Context, tools.Invocation[stringArgs]) (tools.Result, error) {
			return tools.Result{
				Text:     "0123456789abcdef",
				Metadata: map[string]any{"exit_code": 7},
				IsError:  true,
			}, nil
		},
	))
	e := newTestEngine(p, rec)
	e.Tools = reg
	e.Options.EffectResultFinalizer = testEffectResultFinalizer("effect-error-output")

	got := e.Run(context.Background(), "run")

	if got.Status != engine.Completed || got.Output != "recovered" {
		t.Fatalf("result = %#v", got)
	}
	messages, err := e.Store.Transcript("run")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(messages, func(msg session.Message) bool {
		return msg.Role == session.Tool && msg.ToolCallID == "run-1" && msg.Content == "ERROR: 89abcdef"
	}) {
		t.Fatalf("history missing prefixed truncated error result: %#v", messages)
	}
	if !slices.ContainsFunc(rec.Events, func(ev event.Event) bool {
		if ev.Type != event.ToolCall || ev.ToolKind != "local" || ev.ToolName != "shell" {
			return false
		}
		return true
	}) {
		t.Fatalf("tool call event missing local kind: %#v", rec.Events)
	}
	if !slices.ContainsFunc(rec.Events, func(ev event.Event) bool {
		if ev.Type != event.ToolResult || ev.ToolKind != "local" || ev.ToolName != "shell" || ev.Result != "ERROR: 89abcdef" || ev.Err != "89abcdef" || len(ev.Artifacts) != 1 {
			return false
		}
		meta, ok := ev.Metadata.(map[string]any)
		return ok && meta["exit_code"] == 7 && meta["truncated"] == true
	}) {
		t.Fatalf("tool result event missing error metadata/artifact: %#v", rec.Events)
	}
}

func TestHostedToolsAreSentToProviderButNeverEnterLocalRunBatch(t *testing.T) {
	p := harness.NewScriptedProvider(harness.Step(harness.Text("searched"), harness.Done()))
	reg := tools.NewRegistry()
	called := false
	mustRegister(t, reg, tools.Define[stringArgs](
		tools.Definition{Name: "local_read", InputSchema: tools.StrictObject(map[string]any{"value": tools.String("value")}, []string{"value"}), ReadOnly: true},
		nil,
		nil,
		func(context.Context, tools.Invocation[stringArgs]) (tools.Result, error) {
			called = true
			return tools.Result{Text: "bad"}, nil
		},
	))
	e := newTestEngine(p, &event.Recorder{})
	e.Tools = reg
	e.Options.HostedToolDefinitions = []provider.HostedToolDefinition{{Name: "web_search", Type: "web_search"}}

	got := e.Run(context.Background(), "search")

	if got.Status != engine.Completed || got.Output != "searched" {
		t.Fatalf("result = %#v", got)
	}
	if called {
		t.Fatalf("hosted-only provider response should not execute local tools")
	}
	if len(p.Requests) != 1 || len(p.Requests[0].HostedTools) != 1 || p.Requests[0].HostedTools[0].Name != "web_search" {
		t.Fatalf("hosted tools missing from request: %#v", p.Requests)
	}
	messages, err := e.Store.Transcript("run")
	if err != nil {
		t.Fatal(err)
	}
	if slices.ContainsFunc(messages, func(msg session.Message) bool {
		return msg.Role == session.Tool
	}) {
		t.Fatalf("hosted tool should not create local tool result: %#v", messages)
	}
}

func TestProviderRequestRejectsLocalHostedToolNameConflict(t *testing.T) {
	p := harness.NewScriptedProvider(harness.Step(harness.Text("unused"), harness.Done()))
	reg := tools.NewRegistry()
	mustRegister(t, reg, tools.Define[stringArgs](
		tools.Definition{Name: "web_search", InputSchema: tools.StrictObject(map[string]any{"query": tools.String("query")}, []string{"query"}), ReadOnly: true},
		nil,
		nil,
		func(context.Context, tools.Invocation[stringArgs]) (tools.Result, error) {
			return tools.Result{Text: "bad"}, nil
		},
	))
	e := newTestEngine(p, &event.Recorder{})
	e.Tools = reg
	e.Options.HostedToolDefinitions = []provider.HostedToolDefinition{{Name: "web_search", Type: "web_search"}}

	got := e.Run(context.Background(), "search")

	if got.Status != engine.Failed || got.Err == nil || !strings.Contains(got.Err.Error(), "both a local tool and a provider-hosted tool") {
		t.Fatalf("result = %#v", got)
	}
	if len(p.Requests) != 0 {
		t.Fatalf("conflicting request should not reach provider: %#v", p.Requests)
	}
}

func TestEngineExposesOnlyRegistryVisibleLocalTools(t *testing.T) {
	p := harness.NewScriptedProvider(
		harness.Step(harness.Tool("hidden-1", "hidden", `{"value":"x"}`), harness.DoneReason("tool_calls")),
		harness.Step(harness.Text("recovered"), harness.Done()),
	)
	reg := tools.NewRegistry()
	hiddenCalled := false
	mustRegister(t, reg, stringTool("visible", "Visible", true, tools.PermissionSpec{}, func(context.Context, string) (string, error) {
		return "visible", nil
	}))
	mustRegister(t, reg, stringTool("needs_approval", "Needs approval", false, tools.PermissionSpec{Mode: tools.PermissionAsk}, func(context.Context, string) (string, error) {
		return "ask", nil
	}))
	mustRegister(t, reg, stringTool("hidden", "Hidden", false, tools.PermissionSpec{Mode: tools.PermissionDeny}, func(context.Context, string) (string, error) {
		hiddenCalled = true
		return "hidden", nil
	}))
	e := newTestEngine(p, &event.Recorder{})
	e.Tools = reg

	got := e.Run(context.Background(), "work")

	if got.Status != engine.Completed || got.Output != "recovered" {
		t.Fatalf("result = %#v", got)
	}
	if hiddenCalled {
		t.Fatalf("deny tool handler should not run")
	}
	if len(p.Requests) < 1 {
		t.Fatalf("provider was not called")
	}
	if !hasProviderTool(p.Requests[0].Tools, "visible") || !hasProviderTool(p.Requests[0].Tools, "needs_approval") || hasProviderTool(p.Requests[0].Tools, "hidden") {
		t.Fatalf("provider-visible toolset = %#v", p.Requests[0].Tools)
	}
}

func TestEngineRejectsInvalidHostedToolDefinitions(t *testing.T) {
	cases := []struct {
		name   string
		hosted []provider.HostedToolDefinition
		want   string
	}{
		{name: "empty name", hosted: []provider.HostedToolDefinition{{Type: "web_search"}}, want: "name is required"},
		{name: "empty type", hosted: []provider.HostedToolDefinition{{Name: "web_search"}}, want: "type is required"},
		{name: "reserved", hosted: []provider.HostedToolDefinition{{Name: "ask_user", Type: "control"}}, want: "reserved"},
		{name: "duplicate", hosted: []provider.HostedToolDefinition{{Name: "web_search", Type: "web_search"}, {Name: "web_search", Type: "other"}}, want: "duplicate hosted tool name"},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			p := harness.NewScriptedProvider(harness.Step(harness.Text("unused"), harness.Done()))
			e := newTestEngine(p, &event.Recorder{})
			e.Options.HostedToolDefinitions = tt.hosted
			got := e.Run(context.Background(), "work")
			if got.Status != engine.Failed || got.Err == nil || !strings.Contains(got.Err.Error(), tt.want) {
				t.Fatalf("result = %#v, want %q", got, tt.want)
			}
			if len(p.Requests) != 0 {
				t.Fatalf("invalid hosted tools should not reach provider: %#v", p.Requests)
			}
		})
	}
}

func TestProviderHostedToolEventMustMatchRequestedHostedTool(t *testing.T) {
	p := harness.NewScriptedProvider(harness.Step(
		provider.StreamEvent{Type: provider.HostedToolCall, ToolCall: provider.ToolCall{ID: "hosted-1", Name: "other_search", Args: `{"query":"x"}`}},
		harness.Done(),
	))
	e := newTestEngine(p, &event.Recorder{})
	e.Options.HostedToolDefinitions = []provider.HostedToolDefinition{{Name: "web_search", Type: "web_search"}}
	got := e.Run(context.Background(), "search")
	if got.Status != engine.Failed || got.Err == nil || !strings.Contains(got.Err.Error(), "unrequested hosted tool") {
		t.Fatalf("result = %#v", got)
	}
}

func TestUnknownProviderEventFailsClearly(t *testing.T) {
	p := harness.NewScriptedProvider(harness.Step(provider.StreamEvent{Type: "mystery"}))
	e := newTestEngine(p, &event.Recorder{})
	got := e.Run(context.Background(), "work")
	if got.Status != engine.Failed || got.Err == nil || !strings.Contains(got.Err.Error(), "unknown provider event type") {
		t.Fatalf("result = %#v", got)
	}
}

func TestProviderStreamMissingTerminalFails(t *testing.T) {
	e := newTestEngine(missingTerminalProvider{}, &event.Recorder{})
	got := e.Run(context.Background(), "work")
	if got.Status != engine.Failed || !errors.Is(got.Err, provider.ErrStreamMissingTerminal) {
		t.Fatalf("result = %#v, want missing terminal failure", got)
	}
}

func TestProviderStreamEventAfterTerminalFails(t *testing.T) {
	e := newTestEngine(eventAfterTerminalProvider{}, &event.Recorder{})
	got := e.Run(context.Background(), "work")
	if got.Status != engine.Failed || got.Err == nil || !strings.Contains(got.Err.Error(), "after terminal") {
		t.Fatalf("result = %#v, want post-terminal event failure", got)
	}
}

func TestToolBatchRunsConcurrentlyAndKeepsResultOrder(t *testing.T) {
	reg := tools.NewRegistry()
	started := make(chan string, 3)
	release := make(chan struct{})
	for _, name := range []string{"first", "second", "third"} {
		mustRegister(t, reg, stringTool(name, name, false, tools.PermissionSpec{}, func(_ context.Context, arg string) (string, error) {
			started <- arg
			<-release
			return arg, nil
		}))
	}
	done := make(chan []tools.Result, 1)
	go func() {
		done <- tooltest.RunBatch(context.Background(), reg, []tools.ToolCall{
			{ID: "a", Name: "first", Args: `{"value":"a"}`},
			{ID: "b", Name: "second", Args: `{"value":"b"}`},
			{ID: "c", Name: "third", Args: `{"value":"c"}`},
		}, nil)
	}()
	seen := map[string]bool{}
	for range 3 {
		select {
		case value := <-started:
			seen[value] = true
		case <-time.After(time.Second):
			t.Fatalf("tool batch did not start concurrently: %v", seen)
		}
	}
	close(release)
	results := <-done
	if len(results) != 3 || results[0].CallID != "a" || results[1].CallID != "b" || results[2].CallID != "c" {
		t.Fatalf("results are not in call order: %#v", results)
	}
}

func TestSingleToolRunUsesSingleItemBatchMetadata(t *testing.T) {
	reg := tools.NewRegistry()
	mustRegister(t, reg, tools.Define[stringArgs](
		tools.Definition{
			Name:        "approve_one",
			InputSchema: tools.StrictObject(map[string]any{"value": tools.String("value")}, []string{"value"}),
			Effects:     []tools.Effect{tools.EffectShell},
			Permission:  tools.PermissionSpec{Mode: tools.PermissionAsk},
		},
		nil,
		nil,
		func(_ context.Context, inv tools.Invocation[stringArgs]) (tools.Result, error) {
			return tools.Result{Text: inv.Args.Value}, nil
		},
	))
	var approval tooltest.ApprovalRequest
	result := tooltest.Run(context.Background(), reg, tools.ToolCall{ID: "a", Name: "approve_one", Args: `{"value":"a"}`}, func(_ context.Context, req tooltest.ApprovalRequest) (tooltest.PermissionDecision, error) {
		approval = req
		return tooltest.PermissionDecisionAllow, nil
	})
	if result.IsError || approval.BatchIndex != 0 || approval.BatchSize != 1 {
		t.Fatalf("result=%#v approval=%#v", result, approval)
	}
}

func TestProviderEmptyOutputRetriesThenCompletes(t *testing.T) {
	rec := &event.Recorder{}
	p := harness.NewScriptedProvider(
		[]provider.StreamEvent{{Type: provider.Empty}},
		harness.Step(harness.Text("ok"), harness.Done()),
	)
	e := newTestEngine(p, rec)

	got := e.Run(context.Background(), "work")

	if got.Status != engine.Completed || got.Output != "ok" {
		t.Fatalf("result = %#v", got)
	}
	if !hasEvent(rec.Events, event.ProviderRetry) {
		t.Fatalf("empty provider output did not produce retry event")
	}
}

func TestRunAggregatesUsageMetricsAndEmitsProviderUsage(t *testing.T) {
	rec := &event.Recorder{}
	p := harness.NewScriptedProvider(
		harness.Step(
			harness.Usage(provider.Usage{InputTokens: 100, OutputTokens: 20, CostUSD: 0.12, Source: provider.UsageNative}),
			harness.Text("ok"),
			harness.Done(),
		),
	)
	e := newTestEngine(p, rec)
	e.Options.ProviderName = "fake"
	e.Options.Model = "fake-model"

	got := e.Run(context.Background(), "work")

	if got.Status != engine.Completed {
		t.Fatalf("result = %#v", got)
	}
	if got.Metrics.LLMRequests != 1 || got.Metrics.Usage.InputTokens != 100 || got.Metrics.Usage.OutputTokens != 20 || got.Metrics.Usage.CostUSD != 0.12 {
		t.Fatalf("metrics = %#v", got.Metrics)
	}
	if !hasEvent(rec.Snapshot(), event.ProviderUsage) {
		t.Fatalf("provider usage event missing: %#v", rec.Snapshot())
	}
	runEnd := rec.Snapshot()[len(rec.Snapshot())-1]
	runMetrics, ok := runEnd.Metrics.(engine.RunMetrics)
	if !ok || runMetrics.Usage.InputTokens != 100 || runMetrics.LLMRequests != 1 {
		t.Fatalf("run end metrics missing: %#v", runEnd.Metrics)
	}
}

func TestRunAggregatesUsageAcrossMultipleSteps(t *testing.T) {
	p := harness.NewScriptedProvider(
		harness.Step(
			harness.Usage(provider.Usage{InputTokens: 10, OutputTokens: 1, Source: provider.UsageNative}),
			harness.Tool("missing-1", "missing", "{}"),
			harness.DoneReason("tool_calls"),
		),
		harness.Step(
			harness.Usage(provider.Usage{InputTokens: 20, OutputTokens: 2, Source: provider.UsageEstimated}),
			harness.Text("ok"),
			harness.Done(),
		),
	)
	e := newTestEngine(p, &event.Recorder{})
	got := e.Run(context.Background(), "work")
	if got.Status != engine.Completed {
		t.Fatalf("result = %#v", got)
	}
	if got.Metrics.Usage.InputTokens != 30 || got.Metrics.Usage.OutputTokens != 3 || got.Metrics.Usage.TotalTokens != 33 || got.Metrics.Usage.Source != provider.UsageMixed {
		t.Fatalf("usage = %#v", got.Metrics.Usage)
	}
	if got.Metrics.LLMRequests != 2 || got.Metrics.ToolCalls != 1 {
		t.Fatalf("metrics = %#v", got.Metrics)
	}
}

func TestRunStopsOnTokenCostAndToolBudgets(t *testing.T) {
	t.Run("input budget exact limit ignores output volume", func(t *testing.T) {
		p := harness.NewScriptedProvider(harness.Step(harness.Usage(provider.Usage{InputTokens: 100, OutputTokens: 200}), harness.Text("ok"), harness.Done()))
		e := newTestEngine(p, &event.Recorder{})
		e.Options.MaxInputTokens = 100
		got := e.Run(context.Background(), "work")
		if got.Status != engine.Completed || got.Err != nil {
			t.Fatalf("result = %#v", got)
		}
	})
	t.Run("input budget takes precedence over total budget", func(t *testing.T) {
		rec := &event.Recorder{}
		p := harness.NewScriptedProvider(harness.Step(harness.Usage(provider.Usage{InputTokens: 101}), harness.Text("ok"), harness.Done()))
		e := newTestEngine(p, rec)
		e.Options.MaxInputTokens = 100
		e.Options.MaxTotalTokens = 100
		got := e.Run(context.Background(), "work")
		if got.Status != engine.Failed || got.Err == nil || got.Err.Error() != "input token budget exceeded" {
			t.Fatalf("result = %#v", got)
		}
		for _, ev := range rec.Snapshot() {
			if ev.Type != event.BudgetExceeded {
				continue
			}
			budget, ok := ev.Metrics.(engine.BudgetMetrics)
			if !ok || budget.Type != "input_tokens" || budget.Used != 101 || budget.Limit != 100 {
				t.Fatalf("budget payload = %#v", ev.Metrics)
			}
			return
		}
		t.Fatal("input token budget event missing")
	})
	t.Run("input budget accumulates across provider steps", func(t *testing.T) {
		p := harness.NewScriptedProvider(
			harness.Step(
				harness.Usage(provider.Usage{InputTokens: 60, OutputTokens: 1}),
				harness.Tool("missing-1", "missing", "{}"),
				harness.DoneReason("tool_calls"),
			),
			harness.Step(harness.Usage(provider.Usage{InputTokens: 41, OutputTokens: 1}), harness.Text("ok"), harness.Done()),
		)
		e := newTestEngine(p, &event.Recorder{})
		e.Options.MaxInputTokens = 100
		got := e.Run(context.Background(), "work")
		if got.Status != engine.Failed || got.Err == nil || got.Err.Error() != "input token budget exceeded" {
			t.Fatalf("result = %#v", got)
		}
		if got.Metrics.Usage.InputTokens != 101 || got.Metrics.LLMRequests != 2 {
			t.Fatalf("metrics = %#v", got.Metrics)
		}
	})
	t.Run("token budget", func(t *testing.T) {
		rec := &event.Recorder{}
		p := harness.NewScriptedProvider(harness.Step(harness.Usage(provider.Usage{InputTokens: 101}), harness.Text("ok"), harness.Done()))
		e := newTestEngine(p, rec)
		e.Options.MaxTotalTokens = 100
		got := e.Run(context.Background(), "work")
		if got.Status != engine.Failed || got.Err == nil || got.Err.Error() != "token budget exceeded" {
			t.Fatalf("result = %#v", got)
		}
		if !hasEvent(rec.Snapshot(), event.BudgetExceeded) {
			t.Fatalf("budget event missing")
		}
		for _, ev := range rec.Snapshot() {
			if ev.Type == event.BudgetExceeded {
				budget, ok := ev.Metrics.(engine.BudgetMetrics)
				if !ok || budget.Type != "tokens" || budget.Used != 101 || budget.Limit != 100 {
					t.Fatalf("budget payload = %#v", ev.Metrics)
				}
			}
		}
	})
	t.Run("cost budget", func(t *testing.T) {
		p := harness.NewScriptedProvider(harness.Step(harness.Usage(provider.Usage{CostUSD: 2, TotalTokens: 1}), harness.Text("ok"), harness.Done()))
		e := newTestEngine(p, &event.Recorder{})
		e.Options.MaxCostUSD = 1
		got := e.Run(context.Background(), "work")
		if got.Status != engine.Failed || got.Err == nil || got.Err.Error() != "cost budget exceeded" {
			t.Fatalf("result = %#v", got)
		}
	})
	t.Run("tool budget", func(t *testing.T) {
		p := harness.NewScriptedProvider(harness.Step(
			provider.StreamEvent{Type: provider.ToolCalls, ToolCalls: []provider.ToolCall{
				{ID: "a", Name: "missing", Args: `{"value":"a"}`},
				{ID: "b", Name: "missing", Args: `{"value":"b"}`},
			}},
			harness.DoneReason("tool_calls"),
		))
		e := newTestEngine(p, &event.Recorder{})
		e.Options.MaxToolCalls = 1
		got := e.Run(context.Background(), "work")
		if got.Status != engine.Failed || got.Err == nil || got.Err.Error() != "tool call budget exceeded" {
			t.Fatalf("result = %#v", got)
		}
	})
}

func TestProviderContextOverflowCompactsAndRetries(t *testing.T) {
	rec := &event.Recorder{}
	p := harness.NewScriptedProvider(
		nil,
		[]provider.StreamEvent{
			{Type: provider.Delta, Text: "after compact"},
			{Type: provider.Done, Reason: "stop"},
		},
	)
	p.Errs[1] = provider.ErrContextOverflow
	store := session.NewMemoryStore()
	if err := store.AppendTranscript("run", session.Message{Role: session.User, Content: "older"}, session.Message{Role: session.User, Content: "newer"}); err != nil {
		t.Fatal(err)
	}
	e := newTestEngine(p, rec)
	e.Store = store
	e.Compactor = engine.LocalCompactionManager{Generator: boundedSummaryFixture{}}
	if _, err := buildProviderRequestForTest(context.Background(), e, 0, []session.Message{
		{Role: session.User, Content: "older"},
		{Role: session.User, Content: "newer"},
	}); err != nil {
		t.Fatal(err)
	}

	got := e.Run(context.Background(), "")

	if got.Status != engine.Completed || got.Output != "after compact" {
		t.Fatalf("result = %#v", got)
	}
	if !hasEvent(rec.Events, event.ContextCompact) {
		t.Fatalf("context overflow did not compact")
	}
	compactions := eventsOfType(rec.Events, event.ContextCompact)
	if len(compactions) != 2 {
		t.Fatalf("context compaction should emit start and complete events: %#v", compactions)
	}
	startMeta, ok := compactions[0].Metadata.(map[string]any)
	if !ok {
		t.Fatalf("context compact start metadata = %#v", compactions[0].Metadata)
	}
	completeMeta, ok := compactions[1].Metadata.(map[string]any)
	if !ok {
		t.Fatalf("context compact complete metadata = %#v", compactions[1].Metadata)
	}
	decision, ok := startMeta["decision"].(*observation.CompactionDecision)
	if !ok || decision.Before == nil || decision.Pressure.Signal != "provider_overflow" {
		t.Fatalf("overflow evidence=%+v", decision)
	}
	if startMeta["operation_id"] == "" || startMeta["operation_id"] != completeMeta["operation_id"] {
		t.Fatalf("context compact operation id should link start and complete: start=%#v complete=%#v", startMeta, completeMeta)
	}
	if completeMeta["phase"] != engine.ContextCompactPhaseComplete ||
		completeMeta["trigger"] != compaction.TriggerOverflow ||
		completeMeta["reason"] != compaction.ReasonProviderOverflow ||
		completeMeta["compaction_generation"] != 1 ||
		completeMeta["compaction_window_id"] == "" {
		t.Fatalf("context compact complete metadata missing live window fields: %#v", completeMeta)
	}
	if got.Metrics.Compactions != 1 {
		t.Fatalf("compactions = %d, want 1", got.Metrics.Compactions)
	}
	if len(p.Requests) != 2 {
		t.Fatalf("provider requests = %d, want failed request plus compacted retry", len(p.Requests))
	}
	retryMessages := p.Requests[1].Messages
	activeStart := firstNonSystemMessageIndex(retryMessages)
	if activeStart < 0 || len(retryMessages[activeStart:]) < 2 || retryMessages[activeStart].Kind != session.MessageKindCompactionSummary {
		t.Fatalf("retry request should start with checkpoint followed by retained tail: %#v", retryMessages)
	}
	if got := countMessagesByKind(retryMessages, session.MessageKindCompactionSummary); got != 1 {
		t.Fatalf("retry request checkpoint count = %d, want 1: %#v", got, retryMessages)
	}
	checkpoint := retryMessages[activeStart]
	if strings.Count(checkpoint.Content, "<compaction_summary") != 1 {
		t.Fatalf("retry checkpoint should contain one summary envelope: %q", checkpoint.Content)
	}
	if len(retryMessages[activeStart:]) != 2 || retryMessages[activeStart+1].Content != "newer" {
		t.Fatalf("retry active projection should be checkpoint plus retained tail: %#v", retryMessages[activeStart:])
	}
	if got := countMessagesWithExactContent(retryMessages, "newer"); got != 1 {
		t.Fatalf("retained tail user count = %d, want 1: %#v", got, retryMessages)
	}
	segments, err := e.Prompt.Segments(context.Background(), "run", "", "")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(segments, func(seg cache.Segment) bool {
		return seg.Kind == cache.SegmentCompaction
	}) {
		t.Fatalf("compaction raw segment missing: %#v", segments)
	}
	for _, want := range []string{"older", "newer"} {
		if !slices.ContainsFunc(segments, func(seg cache.Segment) bool {
			return seg.Kind == cache.SegmentUserMessage && seg.Message.Content == want
		}) {
			t.Fatalf("raw segment %q should remain append-only after compaction: %#v", want, segments)
		}
	}
}

func TestProviderRequestKeepsUnsetMaxOutputTokens(t *testing.T) {
	e := newTestEngine(harness.NewScriptedProvider(), &event.Recorder{})
	e.Options.ContextPolicy = contextpolicy.Policy{
		ContextWindowTokens:  8192,
		MaxOutputTokens:      0,
		ReservedOutputTokens: 1024,
	}
	req, err := buildProviderRequestForTest(context.Background(), e, 0, []session.Message{{Role: session.User, Content: "hello"}})
	if err != nil {
		t.Fatal(err)
	}
	if req.MaxOutputTokens != 0 || req.ContextPolicy.MaxOutputTokens != 0 {
		t.Fatalf("max output should remain unset: max=%d policy=%#v", req.MaxOutputTokens, req.ContextPolicy)
	}
}

func TestPreRequestThresholdCompactsWithAppendOnlyStore(t *testing.T) {
	rec := &event.Recorder{}
	p := harness.NewScriptedProvider(harness.Step(harness.Text("ok"), harness.Done()))
	store := session.NewMemoryStore()
	if err := store.AppendTranscript("run",
		session.Message{Role: session.User, Content: strings.Repeat("old ", 1200)},
		session.Message{Role: session.User, Content: "new"},
	); err != nil {
		t.Fatal(err)
	}
	e := newTestEngine(p, rec)
	e.Store = store
	e.Compactor = engine.LocalCompactionManager{Generator: boundedSummaryFixture{}}
	e.Options.ContextPolicy = contextpolicy.Policy{ContextWindowTokens: 1400, ReservedOutputTokens: 80, ReservedSummaryTokens: 80, RecentTailTokens: 20}

	got := e.Run(context.Background(), "")

	if got.Status != engine.Completed {
		t.Fatalf("result status=%s origin=%s err=%v", got.Status, got.FailureOrigin, got.Err)
	}
	if got.Metrics.Compactions != 1 || len(p.Requests) != 1 {
		t.Fatalf("pre-request compaction not reflected in metrics/request count: result=%#v requests=%d", got, len(p.Requests))
	}
	if !slices.ContainsFunc(p.Requests[0].Messages, func(message session.Message) bool {
		return message.Role == session.User && message.Kind == session.MessageKindCompactionSummary
	}) {
		t.Fatalf("provider request did not use compacted active projection: %#v", p.Requests[0].Messages)
	}
	prepare := firstEvent(rec.Events, event.ContextCompact)
	if prepare.Metrics == nil {
		t.Fatalf("context compact prepare event missing usage metrics: %#v", rec.Events)
	}
	usage, ok := prepare.Metrics.(contextpolicy.Usage)
	if !ok {
		t.Fatalf("context compact prepare metrics = %T, want contextpolicy.Usage", prepare.Metrics)
	}
	if usage.OutputHeadroom == 0 || usage.AutoCompactRatio != contextpolicy.DefaultAutoCompactRatioPercent {
		t.Fatalf("context compact usage missing budget fields: %#v", usage)
	}
}

func TestManualCompactBelowThresholdNoopsWithoutCheckpoint(t *testing.T) {
	rec := &event.Recorder{}
	e := newTestEngine(harness.NewScriptedProvider(), rec)
	e.Compactor = engine.LocalCompactionManager{Generator: boundedSummaryFixture{}}
	policy := contextpolicy.Normalize(e.Options.ContextPolicy)
	history := []session.Message{
		{Role: session.User, Content: "first request " + strings.Repeat("alpha ", 500), EntryID: "u1"},
		{Role: session.Assistant, Content: "first answer " + strings.Repeat("bravo ", 500), EntryID: "a1"},
		{Role: session.User, Content: "second request " + strings.Repeat("charlie ", 500), EntryID: "u2"},
		{Role: session.Assistant, Content: "second answer " + strings.Repeat("delta ", 500), EntryID: "a2"},
		{Role: session.User, Content: "third request " + strings.Repeat("echo ", 500), EntryID: "u3"},
		{Role: session.Assistant, Content: "third answer " + strings.Repeat("foxtrot ", 500), EntryID: "a3"},
	}
	usage := contextpolicy.EstimateMessageContext(e.SystemPrompt, history, policy)
	if usage.InputTokens >= contextpolicy.Threshold(policy) {
		t.Fatalf("test history should stay below automatic threshold: usage=%#v threshold=%d", usage, contextpolicy.Threshold(policy))
	}

	got := e.build(t).CompactContext(context.Background(), engine.RunInput{
		RunID:   "manual-below-threshold",
		History: history,
	}, engine.ManualCompactionRequest{RequestID: "manual-below-threshold", Source: "unit_test"})

	if got.Status != engine.Completed || got.Err != nil || got.Metrics.Compactions != 0 {
		t.Fatalf("manual compact below threshold = %#v", got)
	}
	if got.Compaction.TokensBefore != 0 || got.Compaction.TokensAfterEstimate != 0 {
		t.Fatalf("manual noop should not return checkpoint metrics: %#v", got.Compaction)
	}
	if countMessagesByKind(got.Messages, session.MessageKindCompactionSummary) != 0 {
		t.Fatalf("manual noop should not expose a checkpoint: %#v", got.Messages)
	}
	compactions := eventsOfType(rec.Events, event.ContextCompact)
	if len(compactions) != 2 {
		t.Fatalf("manual noop should emit start and noop events: %#v", compactions)
	}
	noopMeta, ok := compactions[1].Metadata.(map[string]any)
	if !ok ||
		noopMeta["phase"] != engine.ContextCompactPhaseNoop ||
		noopMeta["trigger"] != compaction.TriggerManual ||
		noopMeta["reason"] != "context_too_small" ||
		noopMeta["request_id"] != "manual-below-threshold" ||
		noopMeta["source"] != "unit_test" {
		t.Fatalf("manual compact noop metadata = %#v", noopMeta)
	}
}

func TestManualCompactWithInsufficientSavingsNoopsWithoutCheckpoint(t *testing.T) {
	rec := &event.Recorder{}
	e := newTestEngine(harness.NewScriptedProvider(), rec)
	e.Compactor = engine.LocalCompactionManager{Generator: bloatedSummaryGenerator{tokens: 2400}}
	e.Options.ContextPolicy = contextpolicy.Policy{
		ContextWindowTokens:          256000,
		ReservedOutputTokens:         64000,
		ReservedSummaryTokens:        2400,
		RecentTailTokens:             20,
		RecentUserTokens:             20,
		CompactedContextTargetTokens: 100,
	}
	history := []session.Message{
		{Role: session.User, Content: "first request " + strings.Repeat("alpha ", 300), EntryID: "u1"},
		{Role: session.Assistant, Content: "first answer " + strings.Repeat("bravo ", 300), EntryID: "a1"},
		{Role: session.User, Content: "second request " + strings.Repeat("charlie ", 300), EntryID: "u2"},
		{Role: session.Assistant, Content: "second answer " + strings.Repeat("delta ", 300), EntryID: "a2"},
	}
	policy := contextpolicy.Normalize(e.Options.ContextPolicy)
	usage := contextpolicy.EstimateMessageContext(e.SystemPrompt, history, policy)
	if usage.InputTokens <= policy.CompactedContextTargetTokens {
		t.Fatalf("test history should be eligible for manual compaction: usage=%#v target=%d", usage, policy.CompactedContextTargetTokens)
	}

	got := e.build(t).CompactContext(context.Background(), engine.RunInput{
		RunID:   "manual-insufficient-savings",
		History: history,
	}, engine.ManualCompactionRequest{RequestID: "manual-insufficient-savings", Source: "unit_test"})

	if got.Status != engine.Completed || got.Err != nil || got.Metrics.Compactions != 0 {
		t.Fatalf("manual compact with insufficient savings = %#v", got)
	}
	if got.Compaction.TokensBefore != 0 || got.Compaction.TokensAfterEstimate != 0 {
		t.Fatalf("manual noop should not return checkpoint metrics: %#v", got.Compaction)
	}
	if countMessagesByKind(got.Messages, session.MessageKindCompactionSummary) != 0 {
		t.Fatalf("manual noop should not expose a checkpoint: %#v", got.Messages)
	}
	compactions := eventsOfType(rec.Events, event.ContextCompact)
	if len(compactions) != 2 {
		t.Fatalf("manual noop should emit start and noop events: %#v", compactions)
	}
	noopMeta, ok := compactions[1].Metadata.(map[string]any)
	if !ok ||
		noopMeta["phase"] != engine.ContextCompactPhaseNoop ||
		noopMeta["trigger"] != compaction.TriggerManual ||
		noopMeta["reason"] != "insufficient_savings" ||
		noopMeta["request_id"] != "manual-insufficient-savings" ||
		noopMeta["source"] != "unit_test" {
		t.Fatalf("manual compact noop metadata = %#v", noopMeta)
	}
}

func TestRequestEstimateTriggersPreRequestCompaction(t *testing.T) {
	rec := &event.Recorder{}
	p := &estimatingProvider{
		Provider: harness.NewScriptedProvider(harness.Step(harness.Text("ok"), harness.Done())),
		estimates: []provider.TokenEstimate{
			{EstimatedInputTokens: 1000, Source: "request_estimator_test", Method: provider.TokenEstimateProviderRenderedPayload, Confidence: provider.EstimateConservative},
			{EstimatedInputTokens: 10, Source: "request_estimator_test", Method: provider.TokenEstimateProviderRenderedPayload, Confidence: provider.EstimateConservative},
		},
	}
	store := session.NewMemoryStore()
	if err := store.AppendTranscript("run",
		session.Message{Role: session.User, Content: "old request", EntryID: "u1"},
		session.Message{Role: session.Assistant, Content: "old answer", EntryID: "a1"},
		session.Message{Role: session.User, Content: "new", EntryID: "u2"},
	); err != nil {
		t.Fatal(err)
	}
	e := newTestEngine(p, rec)
	e.Store = store
	e.Compactor = engine.LocalCompactionManager{Generator: boundedSummaryFixture{}}
	e.Options.ContextPolicy = contextpolicy.Policy{ContextWindowTokens: 1000, ReservedOutputTokens: 100, ReservedSummaryTokens: 80, RecentTailTokens: 20, RecentUserTokens: 20}

	got := e.Run(context.Background(), "")

	if got.Status != engine.Completed {
		t.Fatalf("result = %#v", got)
	}
	if got.Metrics.Compactions != 1 {
		t.Fatalf("request-estimate compaction not reflected in metrics: result=%#v", got)
	}
	if len(p.Provider.(*harness.ScriptedProvider).Requests) != 1 {
		t.Fatalf("provider should only receive compacted retry request: %#v", p.Provider.(*harness.ScriptedProvider).Requests)
	}
	prepare := firstEvent(rec.Events, event.ContextCompact)
	meta, ok := prepare.Metadata.(map[string]any)
	if !ok {
		t.Fatalf("context compact metadata = %#v", prepare.Metadata)
	}
	decision, ok := meta["decision"].(*observation.CompactionDecision)
	if !ok || decision.Before == nil || decision.Before.Estimate.EstimatedInputTokens != 1000 || decision.Before.Estimate.Source != "request_estimator_test" || decision.Before.PayloadFingerprint == "" || decision.After != nil {
		t.Fatalf("unsent trigger candidate evidence: %#v", meta["decision"])
	}
	complete := eventsOfType(rec.Events, event.ContextCompact)
	final := complete[len(complete)-1].Metadata.(map[string]any)["decision"].(*observation.CompactionDecision)
	if !reflect.DeepEqual(final.Before, decision.Before) || final.After == nil || final.After.Estimate.EstimatedInputTokens != 10 || final.After.Pressure.HardLimitExceeded {
		t.Fatalf("decision changed or replacement missing: %#v", final)
	}
	if decision.After != nil {
		t.Fatal("terminal event mutated earlier start evidence")
	}
	responses, err := e.Prompt.ProviderResponses(context.Background(), "run")
	if err != nil || len(responses) != 1 {
		t.Fatalf("terminal attempts=%d, err=%v", len(responses), err)
	}
	link := responses[0].AttemptEvidence
	if link == nil || link.OperationID == "" || link.OperationID != meta["operation_id"] || link.Role != "generation" {
		t.Fatalf("missing explicit operation link on dispatched replacement: %+v, operation=%v", link, meta["operation_id"])
	}
	before, ok := meta["before_pressure"].(contextpolicy.ContextPressure)
	if !ok ||
		before.ProjectedInputTokens != 1000 ||
		before.Source != contextpolicy.PressureSourceFullRequestEstimate ||
		before.Signal != contextpolicy.PressureSignalProjected ||
		before.EstimateMethod != contextpolicy.EstimateMethodProviderRenderedPayload {
		t.Fatalf("request estimate should drive pre-request pressure: %#v", prepare.Metadata)
	}
}

func TestCompactionConvergesBeforeEmittingComplete(t *testing.T) {
	rec := &event.Recorder{}
	scripted := harness.NewScriptedProvider(harness.Step(harness.Text("ok"), harness.Done()))
	p := &estimatingProvider{
		Provider: scripted,
		estimates: []provider.TokenEstimate{
			{PrefixTokens: 100, MessageTokens: 900, ToolDefinitionTokens: 100, EstimatedInputTokens: 1100, Source: "request_estimator_test", Method: provider.TokenEstimateProviderRenderedPayload, Confidence: provider.EstimateConservative},
			{PrefixTokens: 100, MessageTokens: 780, ToolDefinitionTokens: 100, EstimatedInputTokens: 980, Source: "request_estimator_test", Method: provider.TokenEstimateProviderRenderedPayload, Confidence: provider.EstimateConservative},
			{PrefixTokens: 100, MessageTokens: 200, ToolDefinitionTokens: 100, EstimatedInputTokens: 400, Source: "request_estimator_test", Method: provider.TokenEstimateProviderRenderedPayload, Confidence: provider.EstimateConservative},
		},
	}
	store := session.NewMemoryStore()
	if err := store.AppendTranscript("run",
		session.Message{Role: session.User, Content: "older " + strings.Repeat("x ", 300), EntryID: "u1"},
		session.Message{Role: session.Assistant, Content: "answer " + strings.Repeat("y ", 100), EntryID: "a1"},
		session.Message{Role: session.User, Content: "new", EntryID: "u2"},
	); err != nil {
		t.Fatal(err)
	}
	compactor := &countingLocalCompactor{manager: engine.LocalCompactionManager{Generator: boundedSummaryFixture{}}}
	e := newTestEngine(p, rec)
	e.Store = store
	e.Compactor = compactor
	e.Options.ContextPolicy = contextpolicy.Policy{ContextWindowTokens: 1000, ReservedOutputTokens: 100, ReservedSummaryTokens: 80, RecentTailTokens: 80, RecentUserTokens: 60}

	got := e.Run(context.Background(), "")

	if got.Status != engine.Completed || got.Output != "ok" {
		t.Fatalf("result = %#v err=%v", got, got.Err)
	}
	if got.Metrics.Compactions != 1 || compactor.calls != 2 {
		t.Fatalf("compactions=%d compactor calls=%d, want one logical compaction with two convergence attempts", got.Metrics.Compactions, compactor.calls)
	}
	if len(scripted.Requests) != 1 {
		t.Fatalf("provider should receive only validated compacted request: %#v", scripted.Requests)
	}
	compactions := eventsOfType(rec.Events, event.ContextCompact)
	if len(compactions) != 2 {
		t.Fatalf("context compaction should emit only start and complete: %#v", compactions)
	}
	completeMeta, ok := compactions[1].Metadata.(map[string]any)
	if !ok {
		t.Fatalf("complete metadata = %#v", compactions[1].Metadata)
	}
	pressure, ok := completeMeta["validated_context_pressure"].(contextpolicy.ContextPressure)
	if !ok || pressure.HardLimitExceeded || pressure.ProjectedInputTokens != 400 {
		t.Fatalf("complete must carry validated in-budget request pressure: %#v", completeMeta)
	}
	debugEvents := eventsOfType(rec.Events, event.ContextCompactDebug)
	if len(debugEvents) == 0 {
		t.Fatalf("missing compaction debug events: %#v", rec.Events)
	}
	if debugMeta, ok := debugEvents[0].Metadata.(map[string]any); !ok || debugMeta["stage"] != "begin" || debugMeta["status"] != "running" {
		t.Fatalf("begin debug metadata = %#v", debugEvents[0].Metadata)
	}
	if !slices.ContainsFunc(debugEvents, func(ev event.Event) bool {
		meta, _ := ev.Metadata.(map[string]any)
		return meta["stage"] == "request_validation" && meta["status"] == "retrying"
	}) {
		t.Fatalf("missing retrying request-validation debug event: %#v", debugEvents)
	}
	if !slices.ContainsFunc(debugEvents, func(ev event.Event) bool {
		meta, _ := ev.Metadata.(map[string]any)
		return meta["stage"] == "install_complete" &&
			meta["status"] == "ok" &&
			meta["next_action"] == engine.ContextCompactDebugNextActionProviderRequest
	}) {
		t.Fatalf("missing install completion debug event: %#v", debugEvents)
	}
	assertEventOrder(t, rec.Events, event.ContextCompact, event.ContextCompact, event.ProviderRequest, event.ProviderDelta, event.ProviderFinish, event.RunEnd)
}

func TestCompactionFailureDoesNotEmitCompleteWhenFixedRequestOverBudget(t *testing.T) {
	rec := &event.Recorder{}
	p := &estimatingProvider{
		Provider: harness.NewScriptedProvider(harness.Step(harness.Text("never sent"), harness.Done())),
		estimates: []provider.TokenEstimate{
			{PrefixTokens: 100, MessageTokens: 1000, ToolDefinitionTokens: 200, EstimatedInputTokens: 1300, Source: "request_estimator_test", Method: provider.TokenEstimateProviderRenderedPayload, Confidence: provider.EstimateConservative},
			{PrefixTokens: 800, MessageTokens: 10, ToolDefinitionTokens: 200, EstimatedInputTokens: 1010, Source: "request_estimator_test", Method: provider.TokenEstimateProviderRenderedPayload, Confidence: provider.EstimateConservative},
		},
	}
	store := session.NewMemoryStore()
	if err := store.AppendTranscript("run",
		session.Message{Role: session.User, Content: "old", EntryID: "u1"},
		session.Message{Role: session.User, Content: "new", EntryID: "u2"},
	); err != nil {
		t.Fatal(err)
	}
	e := newTestEngine(p, rec)
	e.Store = store
	e.Compactor = engine.LocalCompactionManager{Generator: boundedSummaryFixture{}}
	e.Options.ContextPolicy = contextpolicy.Policy{ContextWindowTokens: 1000, ReservedOutputTokens: 100, ReservedSummaryTokens: 80, RecentTailTokens: 20, RecentUserTokens: 20}

	got := e.Run(context.Background(), "")

	if got.Status != engine.Failed || !errors.Is(got.Err, engine.ErrFixedContextOverBudget) {
		t.Fatalf("result = %#v, want fixed overhead failure", got)
	}
	if len(p.Provider.(*harness.ScriptedProvider).Requests) != 0 {
		t.Fatalf("provider should not receive unvalidated request after failed compaction: %#v", p.Provider.(*harness.ScriptedProvider).Requests)
	}
	compactions := eventsOfType(rec.Events, event.ContextCompact)
	if len(compactions) != 2 {
		t.Fatalf("failed compaction should emit start and failed only: %#v", compactions)
	}
	failedMeta, ok := compactions[1].Metadata.(map[string]any)
	if !ok || failedMeta["phase"] != engine.ContextCompactPhaseFailed || compactions[1].Result != "" {
		t.Fatalf("failed compaction event = %#v meta=%#v", compactions[1], failedMeta)
	}
	debugEvents := eventsOfType(rec.Events, event.ContextCompactDebug)
	if !slices.ContainsFunc(debugEvents, func(ev event.Event) bool {
		meta, _ := ev.Metadata.(map[string]any)
		return meta["stage"] == "request_validation" && meta["status"] == "failed"
	}) {
		t.Fatalf("failed compaction should emit failed validation debug event: %#v", debugEvents)
	}
	if slices.ContainsFunc(compactions, func(ev event.Event) bool {
		meta, _ := ev.Metadata.(map[string]any)
		return meta["phase"] == engine.ContextCompactPhaseComplete
	}) {
		t.Fatalf("failed compaction must not emit complete: %#v", compactions)
	}
}

func TestPostResponsePressureCompactsNextRequestAndContinues(t *testing.T) {
	rec := &event.Recorder{}
	scripted := harness.NewScriptedProvider(
		harness.Step(
			harness.Usage(provider.Usage{InputTokensReported: true, InputTokenScope: "request_input", InputTokens: 950, WindowInputTokens: 950, OutputTokens: 10, Source: provider.UsageNative, Available: true}),
			harness.Tool("read-1", "read", `{"value":"large"}`),
			harness.DoneReason("tool_calls"),
		),
		harness.Step(harness.Text("done"), harness.Done()),
	)
	p := &estimatingProvider{
		Provider: scripted,
		estimates: []provider.TokenEstimate{
			{PrefixTokens: 40, MessageTokens: 120, ToolDefinitionTokens: 20, EstimatedInputTokens: 180, Source: "request_estimator_test", Method: provider.TokenEstimateProviderRenderedPayload, Confidence: provider.EstimateConservative},
			{PrefixTokens: 40, MessageTokens: 1000, ToolDefinitionTokens: 20, EstimatedInputTokens: 1060, Source: "request_estimator_test", Method: provider.TokenEstimateProviderRenderedPayload, Confidence: provider.EstimateConservative},
			{PrefixTokens: 40, MessageTokens: 220, ToolDefinitionTokens: 20, EstimatedInputTokens: 280, Source: "request_estimator_test", Method: provider.TokenEstimateProviderRenderedPayload, Confidence: provider.EstimateConservative},
		},
	}
	e := newTestEngine(p, rec)
	e.Compactor = engine.LocalCompactionManager{Generator: boundedSummaryFixture{}}
	e.Options.ContextPolicy = contextpolicy.Policy{ContextWindowTokens: 1000, ReservedOutputTokens: 100, ReservedSummaryTokens: 80, RecentTailTokens: 60, RecentUserTokens: 40}
	mustRegister(t, e.Tools, stringTool("read", "read large output", true, tools.PermissionSpec{Mode: tools.PermissionAllow}, func(context.Context, string) (string, error) {
		return strings.Repeat("large output ", 300), nil
	}))

	got := e.Run(context.Background(), "read it")

	if got.Status != engine.Completed || got.Output != "done" {
		t.Fatalf("result = %#v", got)
	}
	if got.Metrics.Compactions != 1 || len(scripted.Requests) != 2 {
		t.Fatalf("run should compact before second provider request and continue: result=%#v requests=%d", got, len(scripted.Requests))
	}
	compactions := eventsOfType(rec.Events, event.ContextCompact)
	if len(compactions) != 2 {
		t.Fatalf("context compaction should emit start and complete: %#v", compactions)
	}
	completeMeta, ok := compactions[1].Metadata.(map[string]any)
	if !ok || completeMeta["trigger"] != compaction.TriggerPreRequest || completeMeta["reason"] != compaction.ReasonThreshold {
		t.Fatalf("post-response compaction metadata = %#v", completeMeta)
	}
	if got.ContinuationReason != "" {
		t.Fatalf("compaction should not be a terminal continuation reason: %#v", got)
	}
	assertEventOrder(t, rec.Events, event.ProviderUsage, event.ToolResult, event.StepEnd, event.ContextCompact, event.ContextCompact, event.ProviderRequest, event.RunEnd)
}

func TestOverflowRetryCompactionConvergesBeforeRetry(t *testing.T) {
	rec := &event.Recorder{}
	scripted := harness.NewScriptedProvider(
		nil,
		harness.Step(harness.Text("after retry"), harness.Done()),
	)
	scripted.Errs[1] = provider.ErrContextOverflow
	p := &estimatingProvider{
		Provider: scripted,
		estimates: []provider.TokenEstimate{
			{PrefixTokens: 80, MessageTokens: 120, ToolDefinitionTokens: 40, EstimatedInputTokens: 240, Source: "request_estimator_test", Method: provider.TokenEstimateProviderRenderedPayload, Confidence: provider.EstimateConservative},
			{PrefixTokens: 80, MessageTokens: 900, ToolDefinitionTokens: 40, EstimatedInputTokens: 1020, Source: "request_estimator_test", Method: provider.TokenEstimateProviderRenderedPayload, Confidence: provider.EstimateConservative},
			{PrefixTokens: 80, MessageTokens: 200, ToolDefinitionTokens: 40, EstimatedInputTokens: 320, Source: "request_estimator_test", Method: provider.TokenEstimateProviderRenderedPayload, Confidence: provider.EstimateConservative},
		},
	}
	store := session.NewMemoryStore()
	if err := store.AppendTranscript("run",
		session.Message{Role: session.User, Content: "older " + strings.Repeat("x ", 300), EntryID: "u1"},
		session.Message{Role: session.User, Content: "newer", EntryID: "u2"},
	); err != nil {
		t.Fatal(err)
	}
	compactor := &countingLocalCompactor{manager: engine.LocalCompactionManager{Generator: boundedSummaryFixture{}}}
	e := newTestEngine(p, rec)
	e.Store = store
	e.Compactor = compactor
	e.Options.ContextPolicy = contextpolicy.Policy{ContextWindowTokens: 1000, ReservedOutputTokens: 100, ReservedSummaryTokens: 80, RecentTailTokens: 80, RecentUserTokens: 40}

	got := e.Run(context.Background(), "")

	if got.Status != engine.Completed || got.Output != "after retry" {
		t.Fatalf("result = %#v err=%v", got, got.Err)
	}
	if got.Metrics.Compactions != 1 || compactor.calls != 2 || len(scripted.Requests) != 2 {
		t.Fatalf("overflow retry should converge inside one logical compaction: result=%#v calls=%d requests=%d", got, compactor.calls, len(scripted.Requests))
	}
	compactions := eventsOfType(rec.Events, event.ContextCompact)
	if len(compactions) != 2 {
		t.Fatalf("context compaction should emit start and complete: %#v", compactions)
	}
	completeMeta, ok := compactions[1].Metadata.(map[string]any)
	if !ok || completeMeta["trigger"] != compaction.TriggerOverflow || completeMeta["reason"] != compaction.ReasonProviderOverflow {
		t.Fatalf("overflow compaction metadata = %#v", completeMeta)
	}
	assertEventOrder(t, rec.Events, event.ProviderRequest, event.ContextCompact, event.ContextCompact, event.ProviderRequest, event.RunEnd)
}

func TestCompactionPolicyUsesMessageContextPrefixBudget(t *testing.T) {
	p := &estimatingProvider{
		Provider: harness.NewScriptedProvider(harness.Step(harness.Text("ok"), harness.Done())),
		estimate: provider.TokenEstimate{
			PrefixTokens:         100,
			MessageTokens:        900,
			ToolDefinitionTokens: 200,
			EstimatedInputTokens: 1200,
			Source:               "request_estimator_test",
			Method:               provider.TokenEstimateProviderRenderedPayload,
			Confidence:           provider.EstimateConservative,
		},
	}
	store := session.NewMemoryStore()
	if err := store.AppendTranscript("run", session.Message{Role: session.User, Content: "old", EntryID: "u1"}); err != nil {
		t.Fatal(err)
	}
	compactor := &policyRecordingCompactor{}
	rec := &event.Recorder{}
	e := newTestEngine(p, rec)
	e.Store = store
	e.Compactor = compactor
	e.Options.ContextPolicy = contextpolicy.Policy{ContextWindowTokens: 1000, ReservedOutputTokens: 100, ReservedSummaryTokens: 80, RecentTailTokens: 20}

	got := e.Run(context.Background(), "")

	messageContext := contextpolicy.EstimateMessageContext(e.SystemPrompt, []session.Message{{Role: session.User, Content: "old", EntryID: "u1"}}, e.Options.ContextPolicy)
	wantWindow := e.Options.ContextPolicy.ContextWindowTokens - messageContext.PrefixTokens
	if got.Status != engine.Failed || compactor.policy.ContextWindowTokens != wantWindow {
		t.Fatalf("compaction policy should stay message-context scoped: result=%#v policy=%#v", got, compactor.policy)
	}
	compactions := eventsOfType(rec.Events, event.ContextCompact)
	if len(compactions) != 2 {
		t.Fatalf("failed compaction should emit start and failed events: %#v", compactions)
	}
	startMeta, ok := compactions[0].Metadata.(map[string]any)
	if !ok {
		t.Fatalf("start compaction metadata = %#v", compactions[0].Metadata)
	}
	failedMeta, ok := compactions[1].Metadata.(map[string]any)
	if !ok {
		t.Fatalf("failed compaction metadata = %#v", compactions[1].Metadata)
	}
	if startMeta["operation_id"] == "" || startMeta["operation_id"] != failedMeta["operation_id"] {
		t.Fatalf("failed compaction operation id should link start and failed: start=%#v failed=%#v", startMeta, failedMeta)
	}
	if failedMeta["phase"] != engine.ContextCompactPhaseFailed ||
		compactions[1].Err != "stop after recording policy" ||
		compactions[1].Result != "" {
		t.Fatalf("failed compaction terminal event = %#v meta=%#v", compactions[1], failedMeta)
	}
}

func TestGenericRequestEstimateIncludesToolsForProvidersWithoutEstimator(t *testing.T) {
	rec := &event.Recorder{}
	p := harness.NewScriptedProvider(harness.Step(harness.Text("ok"), harness.Done()))
	promptStore := cache.NewMemoryStore()
	e := newTestEngine(p, rec)
	e.Prompt = promptStore
	if err := e.Tools.Register(tools.Define[struct{}](
		tools.Definition{
			Name:        "large_tool",
			Description: strings.Repeat("Large schema tool. ", 20),
			Permission:  tools.PermissionSpec{Mode: tools.PermissionAllow},
			InputSchema: map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"value": map[string]any{"type": "string", "description": strings.Repeat("Detailed value. ", 20)},
				},
			},
		},
		nil,
		nil,
		func(context.Context, tools.Invocation[struct{}]) (tools.Result, error) {
			return tools.Result{Text: "ok"}, nil
		},
	)); err != nil {
		t.Fatal(err)
	}

	got := e.Run(context.Background(), "hello")

	if got.Status != engine.Completed {
		t.Fatalf("result = %#v", got)
	}
	requests, err := promptStore.ProviderRequests(context.Background(), "run")
	if err != nil {
		t.Fatal(err)
	}
	if len(requests) != 1 {
		t.Fatalf("requests = %#v", requests)
	}
	messageOnly := contextpolicy.EstimateMessageContext("", []session.Message{{Role: session.User, Content: "hello"}}, e.Options.ContextPolicy)
	estimate := requests[0].RequestEstimate
	if estimate.EstimatedInputTokens <= messageOnly.InputTokens || estimate.Source != "rendered_proxy_bpe_content_v5" {
		t.Fatalf("generic request estimate should include rendered tools: estimate=%#v messageOnly=%#v", estimate, messageOnly)
	}
}

func TestPreRequestThresholdUsesMaxOutputHeadroom(t *testing.T) {
	rec := &event.Recorder{}
	p := harness.NewScriptedProvider(harness.Step(harness.Text("ok"), harness.Done()))
	store := session.NewMemoryStore()
	if err := store.AppendTranscript("run",
		session.Message{Role: session.User, Content: strings.Repeat("old ", 620000)},
		session.Message{Role: session.User, Content: "new"},
	); err != nil {
		t.Fatal(err)
	}
	e := newTestEngine(p, rec)
	e.Store = store
	e.Compactor = engine.LocalCompactionManager{Generator: boundedSummaryFixture{}}
	e.Options.ContextPolicy = contextpolicy.Policy{
		ContextWindowTokens:   1000000,
		MaxOutputTokens:       384000,
		ReservedOutputTokens:  4096,
		ReservedSummaryTokens: 20000,
		RecentTailTokens:      12000,
	}

	got := e.Run(context.Background(), "")

	if got.Status != engine.Completed {
		t.Fatalf("result = %#v", got)
	}
	if got.Metrics.Compactions != 1 {
		t.Fatalf("compactions = %d, want 1", got.Metrics.Compactions)
	}
	prepare := firstEvent(rec.Events, event.ContextCompact)
	usage, ok := prepare.Metrics.(contextpolicy.Usage)
	if !ok {
		t.Fatalf("context compact metrics = %T, want contextpolicy.Usage", prepare.Metrics)
	}
	if usage.ThresholdTokens != 616000 || usage.OutputHeadroom != 384000 || usage.MaxOutputTokens != 384000 {
		t.Fatalf("compaction should use max output headroom: %#v", usage)
	}
}

func TestPreRequestThresholdRequiresExplicitCompactor(t *testing.T) {
	rec := &event.Recorder{}
	p := harness.NewScriptedProvider(harness.Step(harness.Text("ok"), harness.Done()))
	store := session.NewMemoryStore()
	if err := store.AppendTranscript("run",
		session.Message{Role: session.User, Content: strings.Repeat("old ", 1200)},
		session.Message{Role: session.User, Content: "new"},
	); err != nil {
		t.Fatal(err)
	}
	e := newTestEngine(p, rec)
	e.Store = store
	e.Options.ContextPolicy = contextpolicy.Policy{ContextWindowTokens: 900, ReservedOutputTokens: 80, ReservedSummaryTokens: 80, RecentTailTokens: 20}

	got := e.Run(context.Background(), "")

	if got.Status != engine.Failed || got.Err == nil || got.Err.Error() != "compaction manager is required when context exceeds policy" {
		t.Fatalf("result = %#v, want explicit compactor error", got)
	}
	if len(p.Requests) != 0 {
		t.Fatalf("provider should not receive request after missing compactor: %#v", p.Requests)
	}
	compactions := eventsOfType(rec.Events, event.ContextCompact)
	if len(compactions) != 2 {
		t.Fatalf("missing compaction lifecycle events: %#v", rec.Events)
	}
	startMeta, _ := compactions[0].Metadata.(map[string]any)
	failedMeta, _ := compactions[1].Metadata.(map[string]any)
	if startMeta["phase"] != engine.ContextCompactPhaseStart ||
		failedMeta["phase"] != engine.ContextCompactPhaseFailed ||
		startMeta["operation_id"] == "" ||
		startMeta["operation_id"] != failedMeta["operation_id"] {
		t.Fatalf("preflight compaction lifecycle = start %#v failed %#v", startMeta, failedMeta)
	}
	debugEvents := eventsOfType(rec.Events, event.ContextCompactDebug)
	if len(debugEvents) != 2 {
		t.Fatalf("preflight failure should emit begin and terminal debug events: %#v", debugEvents)
	}
	if meta, _ := debugEvents[0].Metadata.(map[string]any); meta["stage"] != engine.ContextCompactDebugStageBegin || meta["status"] != engine.ContextCompactDebugStatusRunning {
		t.Fatalf("begin debug metadata = %#v", debugEvents[0].Metadata)
	}
	if debugEvents[0].TurnID != "" || debugEvents[1].TurnID != "" {
		t.Fatalf("standalone debug events must not infer turn ids: %q, %q", debugEvents[0].TurnID, debugEvents[1].TurnID)
	}
	if meta, _ := debugEvents[1].Metadata.(map[string]any); meta["stage"] != engine.ContextCompactDebugStagePreflight ||
		meta["status"] != engine.ContextCompactDebugStatusFailed ||
		meta["operation_id"] != startMeta["operation_id"] {
		t.Fatalf("preflight failed debug metadata = %#v", debugEvents[1].Metadata)
	}
}

func TestLocalCompactionManagerRequiresExplicitGenerator(t *testing.T) {
	_, _, err := engine.LocalCompactionManager{}.Compact(context.Background(), engine.CompactionRequest{
		History: []session.Message{
			{Role: session.User, Content: "old", EntryID: "u1"},
			{Role: session.User, Content: "new", EntryID: "u2"},
		},
		Policy: contextpolicy.Policy{ContextWindowTokens: 900, ReservedOutputTokens: 80, ReservedSummaryTokens: 80, RecentTailTokens: 20},
	})
	if err == nil || err.Error() != "local compaction manager requires summary generator" {
		t.Fatalf("err = %v, want explicit generator error", err)
	}
}

type transcriptErrorStore struct {
	err error
}

func (s transcriptErrorStore) AppendTranscript(string, ...session.Message) error {
	return s.err
}

func (s transcriptErrorStore) Transcript(string) ([]session.Message, error) {
	return nil, s.err
}

func TestTruncatedProviderOutputContinuesWithoutFullCompactWhenInputPressureIsLow(t *testing.T) {
	rec := &event.Recorder{}
	p := harness.NewScriptedProvider(
		[]provider.StreamEvent{harness.Text("partial "), {Type: provider.Truncated}},
		[]provider.StreamEvent{
			{Type: provider.Delta, Text: "retried"},
			{Type: provider.Done, Reason: "stop"},
		},
	)
	e := newTestEngine(p, rec)
	e.Compactor = engine.LocalCompactionManager{Generator: boundedSummaryFixture{}}
	e.Options.ContextPolicy = contextpolicy.Policy{ContextWindowTokens: 8000, ReservedOutputTokens: 8, ReservedSummaryTokens: 8, RecentTailTokens: 8}

	got := e.Run(context.Background(), "work")

	if got.Status != engine.Completed || got.Output != "partial retried" {
		t.Fatalf("result = %#v", got)
	}
	if hasEvent(rec.Events, event.ContextCompact) {
		t.Fatalf("low-pressure truncation should not full compact: %#v", rec.Events)
	}
	messages, err := e.Store.Transcript("run")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(messages, func(msg session.Message) bool {
		return msg.Role == session.Assistant && msg.Content == "partial "
	}) {
		t.Fatalf("partial assistant text was not persisted before continuation: %#v", messages)
	}
}

func TestTruncatedProviderOutputFailsAfterContinuationLimit(t *testing.T) {
	p := harness.NewScriptedProvider(
		[]provider.StreamEvent{{Type: provider.Truncated, Reason: "length"}},
		[]provider.StreamEvent{{Type: provider.Truncated, Reason: "length"}},
	)
	e := newTestEngine(p, &event.Recorder{})
	e.Options.MaxLengthContinuations = 1

	got := e.Run(context.Background(), "work")

	if got.Status != engine.Failed || !errors.Is(got.Err, engine.ErrProviderTruncated) || got.FinishReason != provider.FinishLength {
		t.Fatalf("result = %#v, want truncation failure", got)
	}
}

func TestContentFilterFinishFailsWithoutNaturalCompletion(t *testing.T) {
	p := harness.NewScriptedProvider(harness.Step(harness.Text("blocked"), harness.DoneReason("content_filter")))
	e := newTestEngine(p, &event.Recorder{})

	got := e.Run(context.Background(), "work")

	if got.Status != engine.Failed || !errors.Is(got.Err, engine.ErrContentFiltered) || got.Output != "" {
		t.Fatalf("result = %#v, want content-filter failure before assistant text is committed", got)
	}
}

func TestUnknownFinishWithTextIsInferredNaturalStop(t *testing.T) {
	rec := &event.Recorder{}
	p := harness.NewScriptedProvider(harness.Step(harness.Text("final"), harness.DoneReason("strange-provider-value")))
	e := newTestEngine(p, rec)

	got := e.Run(context.Background(), "work")

	if got.Status != engine.Completed || got.Output != "final" || got.FinishReason != provider.FinishStop || !got.FinishInferred {
		t.Fatalf("result = %#v, want inferred natural stop", got)
	}
	if !slices.ContainsFunc(rec.Events, func(ev event.Event) bool {
		return ev.Type == event.StepEnd && ev.CompletionReason == string(engine.CompletionReasonNaturalStop) && ev.FinishInferred
	}) {
		t.Fatalf("step end inference metadata missing: %#v", rec.Events)
	}
}

func TestLoopGuardsDuplicateToolsAndCancellation(t *testing.T) {
	t.Run("duplicate tools", func(t *testing.T) {
		p := harness.NewScriptedProvider(
			[]provider.StreamEvent{
				{Type: provider.ToolCalls, ToolCalls: []provider.ToolCall{{ID: "x1", Name: "missing", Args: `{"value":"same"}`}}},
				{Type: provider.Done, Reason: "tool_calls"},
			},
			[]provider.StreamEvent{
				{Type: provider.ToolCalls, ToolCalls: []provider.ToolCall{{ID: "x2", Name: "missing", Args: `{"value":"same"}`}}},
				{Type: provider.Done, Reason: "tool_calls"},
			},
			harness.Step(harness.Tool("x3", "missing", "{\"value\":\"same\"}"), harness.DoneReason("tool_calls")),
		)
		e := newTestEngine(p, &event.Recorder{})
		e.Options.DuplicateToolLimit = 1
		got := e.Run(context.Background(), "loop")
		if !errors.Is(got.Err, engine.ErrDuplicateTools) {
			t.Fatalf("err = %v, want duplicate tools", got.Err)
		}
	})
	t.Run("polling progress resets duplicate guard", func(t *testing.T) {
		p := harness.NewScriptedProvider(
			[]provider.StreamEvent{
				{Type: provider.ToolCalls, ToolCalls: []provider.ToolCall{{ID: "poll-1", Name: "poll", Args: `{"value":"same","description":"Check the build output"}`}}},
				{Type: provider.Done, Reason: "tool_calls"},
			},
			[]provider.StreamEvent{
				{Type: provider.ToolCalls, ToolCalls: []provider.ToolCall{{ID: "poll-2", Name: "poll", Args: `{"value":"same","description":"Check the latest build output again"}`}}},
				{Type: provider.Done, Reason: "tool_calls"},
			},
			[]provider.StreamEvent{
				{Type: provider.ToolCalls, ToolCalls: []provider.ToolCall{{ID: "poll-3", Name: "poll", Args: `{"value":"same","description":"Take another look at the build output"}`}}},
				{Type: provider.Done, Reason: "tool_calls"},
			},
			[]provider.StreamEvent{
				{Type: provider.Delta, Text: "done"},
				{Type: provider.Done, Reason: "stop"},
			},
		)
		e := newTestEngine(p, &event.Recorder{})
		e.Options.DuplicateToolLimit = 1
		polls := 0
		mustRegister(t, e.Tools, tools.Define[stringArgs](
			tools.Definition{
				Name:        "poll",
				InputSchema: tools.StrictObject(map[string]any{"value": tools.String("value"), "description": tools.String("description")}, []string{"value", "description"}),
				Permission:  tools.PermissionSpec{Mode: tools.PermissionAllow},
				Annotations: map[string]any{
					tools.AnnotationRepeatPolicy:                   tools.RepeatPolicyPolling,
					tools.AnnotationRepeatIdentityIgnoredArguments: []string{"description"},
				},
			},
			nil,
			nil,
			func(context.Context, tools.Invocation[stringArgs]) (tools.Result, error) {
				polls++
				return tools.Result{
					Text:     fmt.Sprintf("poll %d", polls),
					Metadata: map[string]any{tools.ResultMetadataProgressToken: fmt.Sprintf("seq:%d", polls)},
				}, nil
			},
		))

		got := e.Run(context.Background(), "loop")
		if got.Status != engine.Completed || got.Output != "done" || polls != 3 {
			t.Fatalf("result = %#v polls=%d, want completed after progress polling", got, polls)
		}
	})
	t.Run("polling without progress still fails", func(t *testing.T) {
		p := harness.NewScriptedProvider(
			[]provider.StreamEvent{
				{Type: provider.ToolCalls, ToolCalls: []provider.ToolCall{{ID: "poll-1", Name: "poll", Args: `{"value":"same","description":"Check the build output"}`}}},
				{Type: provider.Done, Reason: "tool_calls"},
			},
			[]provider.StreamEvent{
				{Type: provider.ToolCalls, ToolCalls: []provider.ToolCall{{ID: "poll-2", Name: "poll", Args: `{"value":"same","description":"Check the build output"}`}}},
				{Type: provider.Done, Reason: "tool_calls"},
			},
			[]provider.StreamEvent{
				{Type: provider.ToolCalls, ToolCalls: []provider.ToolCall{{ID: "poll-3", Name: "poll", Args: `{"value":"same","description":"Check the build output"}`}}},
				{Type: provider.Done, Reason: "tool_calls"},
			},
			harness.Step(harness.Tool("poll-4", "poll", "{\"value\":\"same\",\"description\":\"Check the build output\"}"), harness.DoneReason("tool_calls")),
		)
		e := newTestEngine(p, &event.Recorder{})
		e.Options.DuplicateToolLimit = 1
		mustRegister(t, e.Tools, tools.Define[stringArgs](
			tools.Definition{
				Name:        "poll",
				InputSchema: tools.StrictObject(map[string]any{"value": tools.String("value"), "description": tools.String("description")}, []string{"value", "description"}),
				Permission:  tools.PermissionSpec{Mode: tools.PermissionAllow},
				Annotations: map[string]any{
					tools.AnnotationRepeatPolicy:                   tools.RepeatPolicyPolling,
					tools.AnnotationRepeatIdentityIgnoredArguments: []string{"description"},
				},
			},
			nil,
			nil,
			func(context.Context, tools.Invocation[stringArgs]) (tools.Result, error) {
				return tools.Result{
					Text:     "same",
					Metadata: map[string]any{tools.ResultMetadataProgressToken: "seq:same"},
				}, nil
			},
		))

		got := e.Run(context.Background(), "loop")
		if !errors.Is(got.Err, engine.ErrDuplicateTools) {
			t.Fatalf("err = %v, want duplicate tools", got.Err)
		}
	})
	t.Run("duplicate call ids", func(t *testing.T) {
		p := harness.NewScriptedProvider(
			[]provider.StreamEvent{{Type: provider.ToolCalls, ToolCalls: []provider.ToolCall{
				{ID: "same", Name: "missing", Args: `{"value":"a"}`},
				{ID: "same", Name: "missing", Args: `{"value":"b"}`},
			}}},
		)
		e := newTestEngine(p, &event.Recorder{})
		got := e.Run(context.Background(), "loop")
		if !errors.Is(got.Err, engine.ErrDuplicateToolCallID) {
			t.Fatalf("err = %v, want duplicate tool call id", got.Err)
		}
	})
	t.Run("invalid tool call contracts", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			call provider.ToolCall
			want string
		}{
			{name: "missing id", call: provider.ToolCall{Name: "read", Args: `{}`}, want: "id is required"},
			{name: "missing name", call: provider.ToolCall{ID: "call-1", Args: `{}`}, want: "name is required"},
			{name: "missing args", call: provider.ToolCall{ID: "call-1", Name: "read"}, want: "args are required"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				p := harness.NewScriptedProvider([]provider.StreamEvent{{Type: provider.ToolCalls, ToolCalls: []provider.ToolCall{tc.call}}})
				e := newTestEngine(p, &event.Recorder{})
				got := e.Run(context.Background(), "run")
				if got.Status != engine.Failed || got.Err == nil || !strings.Contains(got.Err.Error(), tc.want) {
					t.Fatalf("result = %#v, want %q", got, tc.want)
				}
			})
		}
	})
	t.Run("cancel", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		p := harness.NewScriptedProvider()
		e := newTestEngine(p, &event.Recorder{})
		got := e.Run(ctx, "stop")
		if got.Status != engine.Cancelled {
			t.Fatalf("status = %s, want cancelled", got.Status)
		}
	})
}

func TestWallTimeCancelsSlowStream(t *testing.T) {
	p := blockingProvider{}
	e := newTestEngine(p, &event.Recorder{})
	e.Options.WallTime = 10 * time.Millisecond

	got := e.Run(context.Background(), "slow")

	if got.Status != engine.Cancelled || !errors.Is(got.Err, context.DeadlineExceeded) {
		t.Fatalf("result = %#v, want deadline failure", got)
	}
}

func TestContextCancelDuringProviderStreamReturnsCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	p := &cancelAfterFirstDeltaProvider{cancel: cancel}
	e := newTestEngine(p, &event.Recorder{})

	got := e.Run(ctx, "slow")

	if got.Status != engine.Cancelled || !errors.Is(got.Err, context.Canceled) {
		t.Fatalf("result = %#v, want stream cancellation", got)
	}
}

type blockingProvider struct{}

func (blockingProvider) Stream(context.Context, provider.Request) (<-chan provider.StreamEvent, error) {
	return make(chan provider.StreamEvent), nil
}

type missingTerminalProvider struct{}

func (missingTerminalProvider) Stream(context.Context, provider.Request) (<-chan provider.StreamEvent, error) {
	ch := make(chan provider.StreamEvent, 1)
	ch <- provider.StreamEvent{Type: provider.Delta, Text: "partial"}
	close(ch)
	return ch, nil
}

type eventAfterTerminalProvider struct{}

func (eventAfterTerminalProvider) Stream(context.Context, provider.Request) (<-chan provider.StreamEvent, error) {
	ch := make(chan provider.StreamEvent, 2)
	ch <- provider.StreamEvent{Type: provider.Done, Reason: "stop"}
	ch <- provider.StreamEvent{Type: provider.Delta, Text: "late"}
	close(ch)
	return ch, nil
}

type barrierProvider struct {
	mu       sync.Mutex
	want     int
	arrived  int
	released chan struct{}
	requests []provider.Request
}

func newBarrierProvider(want int) *barrierProvider {
	return &barrierProvider{want: want, released: make(chan struct{})}
}

func (p *barrierProvider) Stream(ctx context.Context, req provider.Request) (<-chan provider.StreamEvent, error) {
	p.mu.Lock()
	p.requests = append(p.requests, req)
	p.arrived++
	if p.arrived == p.want {
		close(p.released)
	}
	p.mu.Unlock()

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-p.released:
	}
	ch := make(chan provider.StreamEvent, 2)
	ch <- provider.StreamEvent{Type: provider.Delta, Text: "ok " + req.RunID}
	ch <- provider.StreamEvent{Type: provider.Done, Reason: "stop"}
	close(ch)
	return ch, nil
}

func (p *barrierProvider) Requests() []provider.Request {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]provider.Request(nil), p.requests...)
}

type cancelAfterFirstDeltaProvider struct {
	cancel context.CancelFunc
}

func (p *cancelAfterFirstDeltaProvider) Stream(context.Context, provider.Request) (<-chan provider.StreamEvent, error) {
	ch := make(chan provider.StreamEvent, 1)
	ch <- provider.StreamEvent{Type: provider.Delta, Text: "partial"}
	p.cancel()
	return ch, nil
}

type hashingProvider struct {
	*harness.ScriptedProvider
	hash     string
	cache    cache.CachePolicy
	estimate provider.TokenEstimate
}

func (p *hashingProvider) NormalizeCachePolicy(cache.CachePolicy) (cache.CachePolicy, error) {
	return p.cache, nil
}

func (p *hashingProvider) PayloadHash(req provider.Request) (string, error) {
	raw := fmt.Sprintf("%s:%s:%s:%s", req.RunID, req.Cache.Namespace, req.Cache.Retention, req.RawPlan.PrefixHash)
	sum := sha256.Sum256([]byte(raw))
	if p.hash != "" {
		return p.hash, nil
	}
	return hex.EncodeToString(sum[:]), nil
}

func (p *hashingProvider) EstimateTokens(context.Context, provider.Request) (provider.TokenEstimate, error) {
	if p.estimate.Source != "" || p.estimate.EstimatedInputTokens > 0 {
		return p.estimate, nil
	}
	return provider.TokenEstimate{
		EstimatedInputTokens: 1,
		Source:               "hashing_provider",
		Method:               provider.TokenEstimateProviderRenderedPayload,
		Confidence:           provider.EstimateExact,
	}, nil
}

type estimatingProvider struct {
	provider.Provider
	estimate  provider.TokenEstimate
	estimates []provider.TokenEstimate
	err       error
}

func (p *estimatingProvider) EstimateTokens(context.Context, provider.Request) (provider.TokenEstimate, error) {
	if p.err != nil {
		return provider.TokenEstimate{}, p.err
	}
	if len(p.estimates) > 0 {
		next := p.estimates[0]
		p.estimates = p.estimates[1:]
		return next, nil
	}
	return p.estimate, nil
}

type policyRecordingCompactor struct {
	policy contextpolicy.Policy
}

func (c *policyRecordingCompactor) Compact(_ context.Context, req engine.CompactionRequest) (compaction.Result, []session.Message, error) {
	c.policy = req.Policy
	return compaction.Result{}, nil, errors.New("stop after recording policy")
}

type countingLocalCompactor struct {
	manager engine.CompactionManager
	calls   int
}

func (c *countingLocalCompactor) Compact(ctx context.Context, req engine.CompactionRequest) (compaction.Result, []session.Message, error) {
	c.calls++
	return c.manager.Compact(ctx, req)
}

type testEngine struct {
	Provider     provider.Provider
	Store        session.TranscriptStore
	Prompt       cache.Store
	SystemPrompt string
	Tools        *tools.Registry
	Sink         event.Sink
	Approver     tooltest.Approver
	StopHook     engine.StopHook
	Compactor    engine.CompactionManager
	Options      engine.Options
}

func testEffectResultFinalizer(effectAttemptID string) engine.EffectResultFinalizer {
	return func(_ context.Context, req engine.EffectResultFinalizationRequest) (engine.EffectResultFinalizationResult, error) {
		message := session.CloneMessage(req.Message)
		if req.FullOutput != nil {
			ref, err := artifact.RefForEffect(effectAttemptID, message.ToolName, *req.FullOutput)
			if err != nil {
				return engine.EffectResultFinalizationResult{}, err
			}
			if message.ToolResult == nil || message.ToolResult.FullOutput != nil {
				return engine.EffectResultFinalizationResult{}, errors.New("invalid planned tool result")
			}
			message.ToolResult.FullOutput = &ref
		}
		return engine.EffectResultFinalizationResult{Handled: true, Message: message}, nil
	}
}

func newTestEngine(p provider.Provider, rec *event.Recorder) *testEngine {
	return &testEngine{
		Provider:     p,
		Store:        session.NewMemoryStore(),
		Prompt:       cache.NewMemoryStore(),
		SystemPrompt: "You are a test assistant.",
		Tools:        tools.NewRegistry(),
		Sink:         rec,
		Options: engine.Options{
			RunID:                   "run",
			MaxEmptyProviderRetries: 1,
			NoProgressLimit:         2,
			DuplicateToolLimit:      3,
		},
	}
}

func (e *testEngine) build(t *testing.T) *engine.Engine {
	t.Helper()
	opts := e.Options
	if opts.EffectDispatcher == nil {
		opts.EffectDispatcher = tooltest.Dispatcher(e.Approver)
	}
	eng, err := engine.New(engine.Config{
		Provider:     e.Provider,
		Store:        e.Store,
		Prompt:       e.Prompt,
		SystemPrompt: e.SystemPrompt,
		Tools:        e.Tools,
		Sink:         e.Sink,
		StopHook:     e.StopHook,
		Compactor:    e.Compactor,
		Options:      opts,
	})
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}
	return eng
}

func (e *testEngine) tryBuild() (*engine.Engine, error) {
	opts := e.Options
	if opts.EffectDispatcher == nil {
		opts.EffectDispatcher = tooltest.Dispatcher(e.Approver)
	}
	return engine.New(engine.Config{
		Provider:     e.Provider,
		Store:        e.Store,
		Prompt:       e.Prompt,
		SystemPrompt: e.SystemPrompt,
		Tools:        e.Tools,
		Sink:         e.Sink,
		StopHook:     e.StopHook,
		Compactor:    e.Compactor,
		Options:      opts,
	})
}

func (e *testEngine) Run(ctx context.Context, userText string) engine.Result {
	eng, err := e.tryBuild()
	if err != nil {
		return engine.Result{Status: engine.Failed, Err: err}
	}
	return eng.Run(ctx, userText)
}

func (e *testEngine) RunTurn(ctx context.Context, input engine.RunInput) engine.Result {
	eng, err := e.tryBuild()
	if err != nil {
		return engine.Result{Status: engine.Failed, Err: err}
	}
	return eng.RunTurn(ctx, input)
}

func promptCachePathForTest(value string) string {
	return "id_" + base64.RawURLEncoding.EncodeToString([]byte(value))
}

func buildProviderRequestForTest(ctx context.Context, e *testEngine, step int, history []session.Message) (provider.Request, error) {
	if e.Prompt == nil {
		e.Prompt = cache.NewMemoryStore()
	}
	if e.Tools == nil {
		e.Tools = tools.NewRegistry()
	}
	opts := e.Options
	if opts.RunID == "" {
		opts.RunID = "run"
	}
	if opts.TurnID == "" {
		opts.TurnID = opts.RunID
	}
	if opts.PromptScopeID == "" {
		if opts.ThreadID != "" {
			opts.PromptScopeID = opts.ThreadID
		} else {
			opts.PromptScopeID = opts.RunID
		}
	}
	if opts.TraceID == "" {
		opts.TraceID = opts.RunID
	}
	if opts.CacheNamespace == "" {
		opts.CacheNamespace = cache.DefaultNamespace(opts.PromptScopeID, opts.ProviderName, opts.Model)
	}
	toolset, _, err := cache.EnsureToolset(ctx, e.Prompt, opts.PromptScopeID, opts.RunID, opts.ThreadID, opts.TurnID, opts.ProviderName, opts.Model, nil, nil, time.Now())
	if err != nil {
		return provider.Request{}, err
	}
	plan, messages, err := cache.BuildPlan(ctx, e.Prompt, cache.BuildInput{
		PromptScopeID:  opts.PromptScopeID,
		RunID:          opts.RunID,
		ThreadID:       opts.ThreadID,
		TurnID:         opts.TurnID,
		Provider:       opts.ProviderName,
		Model:          opts.Model,
		AdapterVersion: cache.Version,
		CacheNamespace: opts.CacheNamespace,
		History:        history,
		Toolset:        toolset,
		Now:            time.Now(),
	})
	if err != nil {
		return provider.Request{}, err
	}
	return provider.Request{RunID: opts.RunID, ThreadID: opts.ThreadID, TurnID: opts.TurnID, PromptScopeID: opts.PromptScopeID, TraceID: opts.TraceID, Step: step, Provider: opts.ProviderName, Model: opts.Model, Messages: messages, RawPlan: plan}, nil
}

func mustRegister(t *testing.T, reg *tools.Registry, tool tools.Tool) {
	t.Helper()
	if err := reg.Register(tool); err != nil {
		t.Fatalf("register %s: %v", tool.Definition.Name, err)
	}
}

func providerToolNames(defs []tools.ToolDefinition) []string {
	out := make([]string, 0, len(defs))
	for _, def := range defs {
		if name := strings.TrimSpace(def.Name); name != "" {
			out = append(out, name)
		}
	}
	sort.Strings(out)
	return out
}

type stringArgs struct {
	Value string `json:"value"`
}

func stringTool(name, description string, readOnly bool, permission tools.PermissionSpec, handler func(context.Context, string) (string, error)) tools.Tool {
	if permission.Mode == "" {
		permission.Mode = tools.PermissionAllow
	}
	return tools.Define[stringArgs](
		tools.Definition{
			Name:        name,
			Description: description,
			InputSchema: tools.StrictObject(map[string]any{
				"value": tools.String("test value"),
			}, []string{"value"}),
			ReadOnly:   readOnly,
			Permission: permission,
		},
		nil,
		nil,
		func(ctx context.Context, inv tools.Invocation[stringArgs]) (tools.Result, error) {
			text, err := handler(ctx, inv.Args.Value)
			if err != nil {
				return tools.Result{}, err
			}
			return tools.Result{Text: text}, nil
		},
	)
}

func assertEventOrder(t *testing.T, events []event.Event, want ...event.Type) {
	t.Helper()
	var got []event.Type
	for _, ev := range events {
		got = append(got, ev.Type)
	}
	pos := 0
	for _, typ := range got {
		if pos < len(want) && typ == want[pos] {
			pos++
		}
	}
	if pos != len(want) {
		t.Fatalf("events = %v, want subsequence %v", got, want)
	}
}

func eventuallyToolResult(rec *event.Recorder, toolID string, match func(event.Event) bool) bool {
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		for _, ev := range rec.Snapshot() {
			if ev.Type == event.ToolResult && ev.ToolID == toolID && (match == nil || match(ev)) {
				return true
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	return false
}

func hasEvent(events []event.Event, typ event.Type) bool {
	return slices.ContainsFunc(events, func(ev event.Event) bool { return ev.Type == typ })
}

func assertApprovalEvents(t *testing.T, events []event.Event, want ...event.Type) {
	t.Helper()
	var got []event.Type
	for _, ev := range events {
		switch ev.Type {
		case event.ToolApprovalRequested, event.ToolApprovalApproved, event.ToolApprovalRejected, event.ToolApprovalTimedOut, event.ToolApprovalCanceled:
			got = append(got, ev.Type)
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("approval events = %v, want %v; all events = %#v", got, want, events)
	}
}

func firstEvent(events []event.Event, typ event.Type) event.Event {
	for _, ev := range events {
		if ev.Type == typ {
			return ev
		}
	}
	return event.Event{}
}

func firstToolResultEvent(t *testing.T, events []event.Event, toolID string) event.Event {
	t.Helper()
	for _, ev := range events {
		if ev.Type == event.ToolResult && ev.ToolID == toolID {
			return ev
		}
	}
	t.Fatalf("tool result %q not found in %#v", toolID, events)
	return event.Event{}
}

func engineTestActivityTimeline(events []event.Event) observation.ActivityTimeline {
	observed := make([]observation.Event, 0, len(events))
	for _, ev := range events {
		sanitized := event.Sanitize(ev)
		observed = append(observed, observation.Event{
			Type:       sanitized.Type,
			TraceID:    identity.TraceID(sanitized.TraceID),
			RunID:      identity.RunID(sanitized.RunID),
			ThreadID:   identity.ThreadID(sanitized.ThreadID),
			TurnID:     identity.TurnID(sanitized.TurnID),
			Step:       sanitized.Step,
			ToolID:     sanitized.ToolID,
			ToolName:   sanitized.ToolName,
			ToolKind:   sanitized.ToolKind,
			ArgsHash:   sanitized.ArgsHash,
			DurationMS: sanitized.Duration,
			Activity:   observation.CloneActivityPresentation(sanitized.Activity),
			Metadata:   engineTestObservationMetadata(sanitized.Metadata),
			ObservedAt: sanitized.Timestamp,
		})
	}
	return observation.BuildActivityTimeline(observation.ActivityRunMeta{RunID: "run"}, observed, time.Now().UnixMilli())
}

func engineTestObservationMetadata(value any) map[string]any {
	switch v := value.(type) {
	case map[string]any:
		return v
	case map[string]string:
		out := make(map[string]any, len(v))
		for key, item := range v {
			out[key] = item
		}
		return out
	default:
		return nil
	}
}

func firstTimelineToolItem(t *testing.T, timeline observation.ActivityTimeline, toolID string) observation.ActivityItem {
	t.Helper()
	for _, item := range timeline.Items {
		if item.ToolID == toolID {
			return item
		}
	}
	t.Fatalf("timeline item %q not found in %#v", toolID, timeline)
	return observation.ActivityItem{}
}

func assertActivityErrorReason(t *testing.T, payload tools.ActivityPayload, want string) {
	t.Helper()
	var status string
	var activityError *tools.ActivityError
	switch typed := payload.(type) {
	case tools.StructuredActivityPayload:
		status, activityError = typed.Status, typed.Error
	case tools.TerminalActivityPayload:
		status, activityError = typed.Status, typed.Error
	case tools.FileActivityPayload:
		status, activityError = typed.Status, typed.Error
	case tools.PatchActivityPayload:
		status, activityError = typed.Status, typed.Error
	case tools.WebSearchActivityPayload:
		status, activityError = typed.Status, typed.Error
	default:
		t.Fatalf("activity error payload has unsupported type %T: %#v", payload, payload)
	}
	if status != string(observation.ActivityStatusError) || activityError == nil || !strings.Contains(activityError.Message, want) {
		t.Fatalf("activity error payload = %#v, want error containing %q", payload, want)
	}
}

func terminalActivityPayload(activity *tools.ActivityPresentation) tools.TerminalActivityPayload {
	if activity == nil {
		return tools.TerminalActivityPayload{}
	}
	payload, _ := activity.Payload.(tools.TerminalActivityPayload)
	return payload
}

func activityTestInt(value int) *int { return &value }

func eventsOfType(events []event.Event, typ event.Type) []event.Event {
	var out []event.Event
	for _, ev := range events {
		if ev.Type == typ {
			out = append(out, ev)
		}
	}
	return out
}

func hasProviderTool(defs []tools.ToolDefinition, name string) bool {
	return slices.ContainsFunc(defs, func(def tools.ToolDefinition) bool {
		return def.Name == name
	})
}

func countUserMessages(messages []session.Message, content string) int {
	count := 0
	for _, msg := range messages {
		if msg.Role == session.User && msg.Content == content {
			count++
		}
	}
	return count
}

func countMessagesByKind(messages []session.Message, kind session.MessageKind) int {
	count := 0
	for _, msg := range messages {
		if msg.Kind == kind {
			count++
		}
	}
	return count
}

func countMessagesWithExactContent(messages []session.Message, content string) int {
	count := 0
	for _, msg := range messages {
		if msg.Content == content {
			count++
		}
	}
	return count
}

type bloatedSummaryGenerator struct {
	tokens int64
}

func (g bloatedSummaryGenerator) GenerateSummary(context.Context, compaction.Preparation) (string, error) {
	return strings.Repeat("s", int(g.tokens*3)), nil
}

func firstNonSystemMessageIndex(messages []session.Message) int {
	for i, msg := range messages {
		if msg.Role != session.System {
			return i
		}
	}
	return -1
}

func sameSet(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for _, item := range a {
		if !slices.Contains(b, item) {
			return false
		}
	}
	return true
}

func segmentRawsForTest(segments []cache.Segment) []string {
	out := make([]string, len(segments))
	for i, segment := range segments {
		out[i] = segment.Raw
	}
	return out
}

func assertValidationPair(t *testing.T, messages []session.Message, callID string) {
	t.Helper()
	var pair []session.Message
	for _, message := range messages {
		if message.ToolCallID == callID {
			pair = append(pair, message)
		}
	}
	if len(pair) != 2 || pair[0].Role != session.Assistant || pair[1].Role != session.Tool || pair[0].Kind != session.MessageKindToolValidationError || pair[1].Kind != session.MessageKindToolValidationError || !strings.Contains(pair[1].Content, "separately") {
		t.Fatalf("incomplete correction pair: %#v", pair)
	}
}

func TestMixedControlCorrectionIsBounded(t *testing.T) {
	var steps [][]provider.StreamEvent
	for i := 0; i < 3; i++ {
		steps = append(steps, harness.Step(provider.StreamEvent{Type: provider.ToolCalls, ToolCalls: []provider.ToolCall{
			{ID: fmt.Sprintf("read-%d", i), Name: "read", Args: `{"value":"x"}`},
			{ID: fmt.Sprintf("ask-%d", i), Name: "ask_user", Args: `{}`},
		}}, harness.DoneReason("tool_calls")))
	}
	p := harness.NewScriptedProvider(steps...)
	rec := &event.Recorder{}
	e := newTestEngine(p, rec)
	reg := tools.NewRegistry()
	executions := 0
	mustRegister(t, reg, stringTool("read", "Read", true, tools.PermissionSpec{}, func(context.Context, string) (string, error) { executions++; return "ok", nil }))
	e.Tools = reg
	result := e.Run(context.Background(), "inspect")
	if result.Status != engine.Failed || result.Err == nil || !strings.Contains(result.Err.Error(), "correction exhausted") || len(p.Requests) != 3 || executions != 3 || hasEvent(rec.Events, event.ControlSignal) {
		t.Fatalf("result=%+v requests=%d executions=%d", result, len(p.Requests), executions)
	}
	messages, err := e.Store.Transcript("run")
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		assertValidationPair(t, messages, fmt.Sprintf("ask-%d", i))
	}
}

type boundedSummaryFixture struct{}

func (boundedSummaryFixture) GenerateSummary(_ context.Context, prep compaction.Preparation) (string, error) {
	return strings.Repeat("s", int(min(prep.Request.Policy.ReservedSummaryTokens, 200)*3)), nil
}
