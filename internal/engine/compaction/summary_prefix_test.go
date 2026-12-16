package compaction

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/floegence/floret/v7/internal/provider"
	"github.com/floegence/floret/v7/internal/requestmeasure"
	"github.com/floegence/floret/v7/internal/session"
	sessioncompaction "github.com/floegence/floret/v7/internal/session/compaction"
	"github.com/floegence/floret/v7/internal/session/contextpolicy"
)

type summaryWireFixture struct {
	count  func(provider.Request) (int64, bool)
	stream func(provider.Request) (<-chan provider.StreamEvent, error)
	input  int64
	tool   bool
	sent   []provider.Request
	frozen []*summaryWireHandle
}
type summaryWireHandle struct {
	owner  *summaryWireFixture
	req    provider.Request
	body   []byte
	closed bool
}

func (w *summaryWireFixture) Stream(context.Context, provider.Request) (<-chan provider.StreamEvent, error) {
	panic("unprepared summary")
}
func (w *summaryWireFixture) PrepareRequest(_ context.Context, req provider.Request) (provider.PreparedRequest, error) {
	body, err := json.Marshal(map[string]any{"model": req.Model, "input": req.Messages})
	if err != nil {
		return nil, err
	}
	handle := &summaryWireHandle{owner: w, req: req, body: body}
	w.frozen = append(w.frozen, handle)
	return handle, nil
}
func (h *summaryWireHandle) InputMeasurementPrefix() requestmeasure.Prefix {
	proof, _ := requestmeasure.RenderedPrefix(h.body, "openai_responses", "fixture:account", "input")
	return proof
}
func (h *summaryWireHandle) MeasurementSuffix(prefix requestmeasure.Prefix) ([]byte, bool) {
	return requestmeasure.RenderedSuffix(h.body, "openai_responses", "fixture:account", prefix)
}
func (h *summaryWireHandle) Close() error { h.closed = true; return nil }
func (h *summaryWireHandle) PayloadFingerprint() string {
	return h.InputMeasurementPrefix().Fingerprint
}
func (h *summaryWireHandle) TokenEstimate() provider.TokenEstimate {
	return provider.TokenEstimate{EstimatedInputTokens: 100}
}
func (h *summaryWireHandle) CountPreparedInput(context.Context) (int64, bool) {
	if h.owner.count != nil {
		return h.owner.count(h.req)
	}
	if h.req.Cache.Enabled {
		return h.owner.input, true
	}
	return 200, true
}
func (h *summaryWireHandle) Stream(context.Context) (<-chan provider.StreamEvent, error) {
	if h.closed {
		return nil, errors.New("streamed a closed request")
	}
	h.owner.sent = append(h.owner.sent, h.req)
	if h.owner.stream != nil {
		return h.owner.stream(h.req)
	}
	events := make(chan provider.StreamEvent, 4)
	events <- provider.StreamEvent{Type: provider.Delta, Text: "synthetic fact"}
	if h.req.Cache.Enabled && h.owner.tool {
		events <- provider.StreamEvent{Type: provider.ToolCallStart}
	}
	events <- provider.StreamEvent{Type: provider.UsageEvent, Usage: provider.Usage{Source: provider.UsageNative, InputTokens: 200, OutputTokens: 5, CacheReadTokens: 120}}
	events <- provider.StreamEvent{Type: provider.Done}
	close(events)
	return events, nil
}

func TestFrozenSummaryUsesFullWindowAndGuaranteedOutput(t *testing.T) {
	for _, tc := range []struct {
		name  string
		input int64
		tool  bool
		want  string
		sent  int
	}{{"exact_boundary", 106720, false, "canonical", 1}, {"one_over", 106721, false, "", 0}, {"tool_after_text", 106720, true, "", 1}} {
		t.Run(tc.name, func(t *testing.T) {
			wire := &summaryWireFixture{input: tc.input, tool: tc.tool}
			policy := contextpolicy.Policy{ContextWindowTokens: 110000, ModelMaxOutputTokens: 64000, ReservedSummaryTokens: 20000}
			head := []session.Message{{Role: session.System, Content: "original system"}, {Role: session.User, Content: "old head"}}
			g := ProviderSummaryGenerator{Provider: wire, Model: "fixture", Policy: policy, RouteWindow: 128000, Base: provider.Request{Messages: head[:1]}}
			g.Base.Cache.Enabled = true
			prep := sessioncompaction.Preparation{PrefixMessageCount: 1, CompactedHead: head[1:], RetainedTail: []session.Message{{Role: session.User, Content: "never send tail"}}}
			text, details, err := g.GenerateSummaryWithDetails(t.Context(), prep)
			if tc.want == "" {
				if err == nil || text != "" || len(wire.sent) != tc.sent || details.Batches != 0 {
					t.Fatalf("unexpected fallback: err=%v sent=%d", err, len(wire.sent))
				}
			} else if err != nil || text != "synthetic fact" || details.RequestShape != tc.want || len(wire.sent) != tc.sent || details.NativeCacheReadTokens != 120 || details.Batches != 1 {
				t.Fatalf("text=%q details=%+v sent=%d err=%v", text, details, len(wire.sent), err)
			}
			for _, req := range wire.sent {
				if req.MaxOutputTokens != 20000 || !req.DisableProviderState || req.PreviousState != nil {
					t.Fatal("invalid summary state or cap")
				}
				for _, msg := range req.Messages {
					if strings.Contains(msg.Content, "never send tail") {
						t.Fatal("leaked retained tail")
					}
				}
			}
			if tc.input > 106720 && len(wire.sent) > 0 {
				t.Fatal("dispatched the oversized original")
			}
			for _, f := range wire.frozen {
				if !f.closed {
					t.Fatal("leaked prepared request")
				}
			}
		})
	}
}

func TestServerSummaryRequiresCapacityEvidence(t *testing.T) {
	for _, maxOutput := range []int64{0, 10000} {
		wire := &serverImageSummaryProvider{}
		policy := contextpolicy.Policy{ContextWindowTokens: 5000, ModelMaxOutputTokens: maxOutput, ReservedSummaryTokens: 100}
		g := ProviderSummaryGenerator{Provider: wire, Policy: policy}
		text, _, err := g.GenerateSummaryWithDetails(t.Context(), sessioncompaction.Preparation{CompactedHead: []session.Message{{Role: session.User, Content: "fact"}}})
		if err == nil || text != "" || wire.streams != 0 {
			t.Fatalf("dispatched without server capacity: %d %q %v", maxOutput, text, err)
		}
	}
}

func TestSummaryFullProbePreservesLowDensityHistory(t *testing.T) {
	for _, warm := range []bool{true, false} {
		wire := &summaryWireFixture{input: 96472}
		history := make([]session.Message, 362)
		for i := range history {
			history[i] = session.Message{Role: session.User, Content: strings.Repeat("internationalization ", 128)}
		}
		old := sessioncompaction.BuildCheckpointMessage("prior correction", nil, history)
		history[0] = old
		prep := sessioncompaction.Preparation{Request: sessioncompaction.Request{History: append(history, session.Message{Role: session.User, Content: "retained tail"}), PreviousSummary: "prior correction"}, PrefixMessageCount: len(history)}
		g := ProviderSummaryGenerator{Provider: wire, Policy: contextpolicy.Policy{ContextWindowTokens: 295040, ReservedSummaryTokens: 20000}}
		g.Base.Cache.Enabled = warm
		_, details, err := g.GenerateSummaryWithDetails(t.Context(), prep)
		if err != nil || details.Batches != 1 || len(wire.frozen) != 1 || len(wire.sent) != 1 || !wire.frozen[0].closed {
			t.Fatalf("warm=%v details=%+v err=%v", warm, details, err)
		}
		got := wire.sent[0].Messages
		if len(got) != len(history)+1 || !reflect.DeepEqual(got[:len(history)], history) || !strings.Contains(got[len(history)].Content, "1,024–2,048") {
			t.Fatal("history, checkpoint or writer directive changed")
		}
	}
}

func TestSummaryProgressTracksOutputAndCacheEvidence(t *testing.T) {
	for _, reported := range []bool{true, false} {
		var phases []string
		wire := summaryProviderFunc(func(context.Context, provider.Request) (<-chan provider.StreamEvent, error) {
			events := make(chan provider.StreamEvent, 5)
			events <- provider.StreamEvent{Type: provider.Reasoning, Text: "thinking"}
			events <- provider.StreamEvent{Type: provider.Delta, Text: "first"}
			events <- provider.StreamEvent{Type: provider.Delta, Text: " second"}
			events <- provider.StreamEvent{Type: provider.UsageEvent, Usage: provider.Usage{Source: provider.UsageNative, InputTokens: 50, CacheReadTokensReported: reported}}
			events <- provider.StreamEvent{Type: provider.Done, Usage: provider.Usage{Source: provider.UsageNative, InputTokens: 50, OutputTokens: 2}}
			close(events)
			return events, nil
		})
		policy := contextpolicy.Policy{ContextWindowTokens: 20000, ReservedSummaryTokens: 200, RecentTailTokens: 4}
		g := ProviderSummaryGenerator{Provider: wire, Policy: policy, Progress: func(phase string, batch, attempt int, facts map[string]any) {
			if batch != 1 || attempt != 1 {
				t.Fatal("wrong identity")
			}
			switch phase {
			case "measured":
				if facts["summary_count_source"] != "generic_estimate" || facts["summary_tool_execution_allowed"] != false {
					t.Fatalf("invalid preflight facts: %+v", facts)
				}
			case "stream_finished":
				tokens, hasTokens := facts["summary_cache_read_tokens"]
				if facts["summary_cache_read_reported"] != reported || hasTokens != reported || hasTokens && tokens != int64(0) || facts["summary_last_text_ms"] == nil || facts["summary_stream_failed"] != false {
					t.Fatalf("invalid per-attempt facts: %+v", facts)
				}
			}
			phases = append(phases, phase)
		}}
		prep, err := sessioncompaction.Prepare(t.Context(), sessioncompaction.Request{Policy: policy, Now: time.Now(), History: []session.Message{{Role: session.User, Content: strings.Repeat("old ", 500), EntryID: "old"}, {Role: session.User, Content: "new", EntryID: "new"}}}, g)
		if err != nil || !reflect.DeepEqual(phases, []string{"preparing", "measured", "requesting", "waiting", "generating", "stream_finished"}) {
			t.Fatalf("%v: %v", phases, err)
		}
		if n, present := prep.Result.Details["summary_native_cache_read_tokens"]; present != reported || present && n != "0" {
			t.Fatal("lost cache report presence")
		}
	}
}

func TestSummaryToolEventsArePermanentEvenAfterText(t *testing.T) {
	for _, event := range []provider.StreamEvent{
		{Type: provider.ToolCallStart},
		{Type: provider.ToolCallDelta},
		{Type: provider.ToolCallEnd},
		{Type: provider.ToolCalls},
		{Type: provider.HostedToolCall},
		{Type: provider.HostedToolResult},
		{Type: provider.Done, Reason: "stop", ToolCalls: []provider.ToolCall{{ID: "call"}}},
		{Type: provider.Truncated, Reason: "tool_calls"},
	} {
		t.Run(string(event.Type), func(t *testing.T) {
			sends := 0
			wire := summaryProviderFunc(func(context.Context, provider.Request) (<-chan provider.StreamEvent, error) {
				sends++
				out := make(chan provider.StreamEvent, 3)
				out <- provider.StreamEvent{Type: provider.Delta, Text: "partial"}
				out <- event
				out <- provider.StreamEvent{Type: provider.Done}
				close(out)
				return out, nil
			})
			g := ProviderSummaryGenerator{Provider: wire, Policy: contextpolicy.Policy{ContextWindowTokens: 128000}}
			prep := sessioncompaction.Preparation{CompactedHead: []session.Message{{Role: session.User, Content: "old fact"}}}
			text, details, err := g.GenerateSummaryWithDetails(t.Context(), prep)
			if sends != 1 || !errors.Is(err, errSummaryTool) || text != "" || details.Batches != 0 {
				t.Fatalf("sends=%d text=%q details=%+v err=%v", sends, text, details, err)
			}
		})
	}
}
