package runtime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"image"
	"image/png"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"runtime/pprof"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/floegence/floret/v7/config"
	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/provider"
	"github.com/floegence/floret/v7/threadquery"
	"github.com/floegence/floret/v7/tools"
)

func TestDeepSeekHTTPOverflowCompactsAndContinuesSameThread(t *testing.T) {
	var requests atomic.Int32
	var lastSize atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
			return
		}
		lastSize.Store(r.ContentLength)
		if requests.Add(1) == 2 {
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			fmt.Fprint(w, `{"error":{"code":"request_too_large","message":"Request body is too large"}}`)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: "+`{"type":"response.completed","response":{"id":"response","status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"Task progress preserved. Continue the requested work."}]}]}}`+"\n\n")
	}))
	defer server.Close()
	gateway, err := provider.NewDeepSeek(provider.DeepSeekOptions{Model: "deepseek-v4-pro", BaseURL: server.URL, APIKey: "test", StateCompatibilityKey: "overflow:test"})
	if err != nil {
		t.Fatal(err)
	}
	agent, err := NewAgent(config.AgentConfig{Profile: config.AgentProfile{ID: "overflow", Name: "Overflow"}, SystemPrompt: "Complete the task.", Context: config.ContextPolicy{
		ContextWindowTokens: 128000, RecentTailTokens: 100, RecentUserTokens: 100,
	}}, gateway)
	if err != nil {
		t.Fatal(err)
	}
	_, service := testThreadServiceWithAgent(t, agent)
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create"})
	if err != nil {
		t.Fatal(err)
	}
	first, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, RequestKey: "first", Input: UserInput{Text: strings.Repeat("Historical work. ", 400)}})
	if err != nil {
		t.Fatal(err)
	}
	view := waitThreadView(t, service, created.ThreadID, func(v ThreadView) bool { return v.Activity == ThreadActivityIdle && v.LastOutcome != nil })
	if view.Failure != nil {
		t.Fatal(view.Failure)
	}
	if _, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, RequestKey: "second", Input: UserInput{Text: "Continue after the previous work."}}); err != nil {
		t.Fatal(err)
	}
	view = waitThreadView(t, service, created.ThreadID, func(v ThreadView) bool {
		return v.Activity == ThreadActivityIdle && v.LastOutcome != nil && v.TurnID != first.TurnID
	})
	if view.Failure != nil {
		t.Fatalf("overflow did not recover: %+v", view.Failure)
	}
	if requests.Load() < 3 {
		t.Fatal("provider did not continue after overflow")
	}
	snapshot, err := service.(ThreadContextReader).Context(t.Context(), created.ThreadID)
	if err != nil || len(snapshot.Compactions) != 1 {
		t.Fatalf("compactions: %d, %v", len(snapshot.Compactions), err)
	}
	scope := threadquery.Scope{Authority: "owner", ThreadIDs: []identity.ThreadID{created.ThreadID}}
	page, err := service.(ThreadCompactionAttemptReader).CompactionAttempts(t.Context(), scope, CompactionAttemptQuery{ThreadID: created.ThreadID, OperationID: snapshot.Compactions[0].OperationID})
	if err != nil || len(page.Attempts) < 2 {
		t.Fatalf("attempts: %+v %v", page, err)
	}
	result := page.Attempts[0]
	if result.Role != "generation" || result.Outcome != "success" || result.Usage.Available || len(result.Sends) != 1 || lastSize.Load() <= 0 || result.Sends[0] != (ProviderDispatch{Transport: provider.TransportHTTPSSE, Mode: "full", PayloadBytes: lastSize.Load()}) {
		t.Fatalf("dispatch: %+v, received %d", result, lastSize.Load())
	}
	if len(view.Items) < 4 {
		t.Fatal("compaction erased the visible conversation")
	}
}

func TestDeepSeekImageHistoryOverflowRecoversWithoutReplayingTools(t *testing.T) {
	for _, initialHistory := range []string{"", strings.Repeat("Earlier observed application state. ", 1500)} {
		name := "short_history"
		if initialHistory != "" {
			name = "large_earlier_observation"
		}
		t.Run(name, func(t *testing.T) { testDeepSeekImageHistoryOverflow(t, initialHistory, false, false) })
	}
	t.Run("mixed_frame_transport_bytes", func(t *testing.T) {
		testDeepSeekImageHistoryOverflow(t, strings.Repeat("Earlier observed application state. ", 1500), true, false)
	})
}

func TestTypedMediaCapacityRecoversWithoutReplayingTools(t *testing.T) {
	testDeepSeekImageHistoryOverflow(t, "", false, true)
}

type capacityTestGateway struct {
	provider.Gateway
	rejected *atomic.Int32
}

func (g capacityTestGateway) Prepare(ctx context.Context, req provider.Request) (provider.PreparedRequest, error) {
	if err := g.checkImages(req, 3); err != nil {
		return nil, err
	}
	return g.Gateway.(provider.RequestPreparer).Prepare(ctx, req)
}

func (g capacityTestGateway) PrepareCompaction(ctx context.Context, req provider.Request, consumed, fragmented []provider.Message) (provider.PreparedRequest, error) {
	if err := g.checkImages(req, 1); err != nil {
		return nil, err
	}
	return g.Gateway.(provider.CompactionPreparer).PrepareCompaction(ctx, req, consumed, fragmented)
}

func (g capacityTestGateway) checkImages(req provider.Request, limit int) error {
	count := 0
	for _, m := range req.Messages {
		count += len(m.Attachments)
		if m.ToolResult != nil {
			count += len(m.ToolResult.Attachments)
		}
	}
	if count > limit {
		g.rejected.Add(1)
		return &provider.MediaLimitError{Kind: "count", Actual: int64(count), Limit: int64(limit)}
	}
	return nil
}

func testDeepSeekImageHistoryOverflow(t *testing.T, initialHistory string, transportBudget, typedMedia bool) {
	var requests, calls, overflows, effects, recoveries atomic.Int32
	var latestCall string
	var awaitingRecovery bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		// Use explicit wire tags; the tool output can also be a plain string.
		var raw struct {
			Input  []map[string]json.RawMessage `json:"input"`
			Tools  []any                        `json:"tools"`
			Choice string                       `json:"tool_choice"`
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		if err := json.Unmarshal(body, &raw); err != nil {
			t.Error(err)
			return
		}
		images, lastOutput := 0, ""
		for _, item := range raw.Input {
			var kind, callID string
			_ = json.Unmarshal(item["type"], &kind)
			_ = json.Unmarshal(item["call_id"], &callID)
			if kind != "function_call_output" {
				continue
			}
			var parts []map[string]any
			_ = json.Unmarshal(item["output"], &parts)
			for _, part := range parts {
				if part["type"] == "input_image" {
					images++
				}
			}
			lastOutput = callID
		}
		exceeded := images > 3
		if transportBudget {
			exceeded = len(body) > 900000
		}
		summary := len(raw.Input) > 0 && bytes.Contains(raw.Input[len(raw.Input)-1]["content"], []byte("Summarize only the preceding conversation"))
		if len(raw.Tools) == 0 || raw.Choice != "auto" {
			t.Error("missing tool declarations or choice")
		}
		if !summary && exceeded {
			overflows.Add(1)
			awaitingRecovery = true
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			fmt.Fprint(w, `{"error":{"code":"request_too_large","message":"Image history exceeds fixture transport budget"}}`)
			return
		}
		if awaitingRecovery && !summary {
			if images == 0 || lastOutput != latestCall {
				t.Errorf("recovery lost latest tool image: count=%d call=%s want=%s", images, lastOutput, latestCall)
			}
			recoveries.Add(1)
			awaitingRecovery = false
		}
		text := "Capture progress preserved."
		if summary {
			text = "# Context Compaction Summary\nschema: floret.compaction.summary.v1\n## Completed Work\n" + text
		}
		var output any = []any{map[string]any{"type": "message", "role": "assistant", "content": []any{map[string]string{"type": "output_text", "text": text}}}}
		if !summary && calls.Load() < 10 {
			latestCall = fmt.Sprintf("capture-%d", calls.Add(1))
			output = []any{map[string]string{"type": "function_call", "id": latestCall, "call_id": latestCall, "name": "capture", "arguments": fmt.Sprintf(`{"frame":%d}`, calls.Load())}}
		}
		event, _ := json.Marshal(map[string]any{"type": "response.completed", "response": map[string]any{"id": "response", "status": "completed", "output": output}})
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintf(w, "data: %s\n\n", event)
	}))
	defer server.Close()
	var pngBody bytes.Buffer
	if err := png.Encode(&pngBody, image.NewRGBA(image.Rect(0, 0, 2, 2))); err != nil {
		t.Fatal(err)
	}
	imageBytes := pngBody.Bytes()
	hash := fmt.Sprintf("%x", sha256.Sum256(imageBytes))
	images := map[string][]byte{"frame://" + hash: imageBytes}
	large := image.NewNRGBA(image.Rect(0, 0, 256, 256))
	random := rand.New(rand.NewPCG(1, 2))
	for i := 0; i < len(large.Pix); i += 4 {
		large.Pix[i], large.Pix[i+1], large.Pix[i+2], large.Pix[i+3] = byte(random.Uint32()), byte(random.Uint32()), byte(random.Uint32()), 255
	}
	var largePNG bytes.Buffer
	if err := png.Encode(&largePNG, large); err != nil {
		t.Fatal(err)
	}
	largeHash := fmt.Sprintf("%x", sha256.Sum256(largePNG.Bytes()))
	images["frame://"+largeHash] = largePNG.Bytes()
	gateway, err := provider.NewDeepSeek(provider.DeepSeekOptions{Model: "deepseek-v4-flash-vision-exp", BaseURL: server.URL, APIKey: "test", StateCompatibilityKey: "images:overflow", ResolveAttachment: func(_ context.Context, attachment provider.Attachment) ([]byte, error) {
		return images[attachment.ResourceRef], nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	var capacityRejections atomic.Int32
	if typedMedia {
		gateway = capacityTestGateway{Gateway: gateway, rejected: &capacityRejections}
	}
	capture := tools.Define[map[string]any](tools.Definition{Name: "capture", InputSchema: tools.StrictObject(map[string]any{"frame": map[string]any{"type": "integer"}}, []string{"frame"}), ReadOnly: true, Permission: tools.PermissionSpec{Mode: tools.PermissionAllow}}, nil, nil, func(context.Context, tools.Invocation[map[string]any]) (tools.Result, error) {
		index := effects.Add(1)
		text := "captured"
		if index == 1 {
			text += initialHistory
		}
		frameHash, frameBytes := hash, imageBytes
		if transportBudget && index > 3 {
			frameHash, frameBytes = largeHash, largePNG.Bytes()
		}
		return tools.Result{Text: text, Attachments: []tools.ArtifactRef{{ID: "frame://" + frameHash, Kind: "image", MIME: "image/png", SHA256: frameHash, SizeBytes: int64(len(frameBytes))}}}, nil
	})
	agent, err := NewAgent(config.AgentConfig{Profile: config.AgentProfile{ID: "images", Name: "Images"}, SystemPrompt: "Capture ten times.", Context: config.ContextPolicy{ContextWindowTokens: 128000}}, gateway, WithAgentTools(capture), WithAgentEffectAuthorization(EffectAuthorizationGateFunc(func(ctx context.Context, request EffectAuthorizationRequest, effect AuthorizedEffect) (EffectDispatchResult, error) {
		return effect(ctx, EffectAuthorizationProof{EffectAttemptID: request.EffectAttemptID, RequestFingerprint: request.RequestFingerprint, ThreadID: request.ThreadID, TurnID: request.TurnID, RunID: request.RunID, ToolCallID: request.ToolCallID, PolicyRevision: "test", AuditReference: "test", AuditHash: "test", AuthorizedAt: time.Now().UTC()})
	})))
	if err != nil {
		t.Fatal(err)
	}
	_, service := testThreadServiceWithAgent(t, agent)
	created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create"})
	if err != nil {
		t.Fatal(err)
	}
	sub, err := service.Subscribe(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	if _, err := service.Send(t.Context(), SendInput{ThreadID: created.ThreadID, RequestKey: "send", Input: UserInput{Text: "Capture ten times."}}); err != nil {
		t.Fatal(err)
	}
	// This bounds the complete ten-tool recovery scenario, including request
	// estimation and compaction under the race detector, not individual requests.
	waitStarted := time.Now()
	waitCtx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	var view ThreadView
	for {
		next, err := sub.Next(waitCtx)
		if err != nil {
			t.Logf("image history recovery wait failed after %s: requests=%d calls=%d effects=%d overflows=%d recoveries=%d last_thread=%q last_turn=%q activity=%q outcome=%+v failure=%+v", time.Since(waitStarted), requests.Load(), calls.Load(), effects.Load(), overflows.Load(), recoveries.Load(), view.ThreadID, view.TurnID, view.Activity, view.LastOutcome, view.Failure)
			var stacks bytes.Buffer
			if stackErr := pprof.Lookup("goroutine").WriteTo(&stacks, 2); stackErr != nil {
				t.Logf("capture goroutine stacks: %v", stackErr)
			}
			t.Fatalf("wait for image history recovery: %v\ngoroutine stacks before cleanup:\n%s", err, stacks.String())
		}
		if next.ThreadID != created.ThreadID {
			continue
		}
		view = next
		if view.Activity == ThreadActivityIdle && view.LastOutcome != nil {
			break
		}
	}
	if view.Failure != nil {
		t.Fatalf("image history recovery failed: %+v", view.Failure)
	}
	if effects.Load() != 10 || calls.Load() != 10 || !typedMedia && (overflows.Load() == 0 || recoveries.Load() != overflows.Load()) || typedMedia && capacityRejections.Load() == 0 {
		t.Fatalf("calls=%d effects=%d overflows=%d recoveries=%d", calls.Load(), effects.Load(), overflows.Load(), recoveries.Load())
	}
}
