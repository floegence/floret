package compaction

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/floegence/floret/v7/internal/provider"
	"github.com/floegence/floret/v7/internal/requestmeasure"
	"github.com/floegence/floret/v7/internal/session"
	sessioncompaction "github.com/floegence/floret/v7/internal/session/compaction"
	"github.com/floegence/floret/v7/internal/session/contextpolicy"
)

type summaryWireFixture struct {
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
	}{{"exact_boundary", 106720, false, "shared_prefix", 1}, {"one_over", 106721, false, "isolated", 1}, {"tool_after_text", 106720, true, "isolated", 2}} {
		t.Run(tc.name, func(t *testing.T) {
			wire := &summaryWireFixture{input: tc.input, tool: tc.tool}
			policy := contextpolicy.Policy{ContextWindowTokens: 110000, ModelMaxOutputTokens: 64000, ReservedSummaryTokens: 20000}
			head := []session.Message{{Role: session.System, Content: "original system"}, {Role: session.User, Content: "old head"}}
			g := ProviderSummaryGenerator{Provider: wire, Model: "fixture", Policy: policy, RouteWindow: 128000, Prefix: func(ctx context.Context, count int, req provider.Request) (provider.Request, requestmeasure.Prefix, string, error) {
				if count != 1 {
					t.Fatal("wrong cut")
				}
				instruction := req.Messages[0]
				req.Messages = head
				req.Cache.Enabled = true
				handle, _ := wire.PrepareRequest(ctx, req)
				proof := handle.(requestmeasure.Prepared).InputMeasurementPrefix()
				handle.Close()
				req.Messages = append(session.CloneMessages(head), instruction)
				return req, proof, "", nil
			}}
			prep := sessioncompaction.Preparation{PrefixMessageCount: 1, CompactedHead: head[1:], RetainedTail: []session.Message{{Role: session.User, Content: "never send tail"}}}
			text, details, err := g.GenerateSummaryWithDetails(t.Context(), prep)
			if err != nil || text != "synthetic fact" || details.RequestShape != tc.want || len(wire.sent) != tc.sent || details.NativeCacheReadTokens != 120 || details.Batches != 1 {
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
			if tc.input > 106720 && wire.sent[0].Cache.Enabled {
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
