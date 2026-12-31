package compaction

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/floegence/floret/v7/internal/provider"
	"github.com/floegence/floret/v7/internal/session"
	sessioncompaction "github.com/floegence/floret/v7/internal/session/compaction"
	"github.com/floegence/floret/v7/internal/session/contextpolicy"
)

type clientSummaryWire struct{ summaryWireFixture }

func (*clientSummaryWire) OutputTokenControl() string { return "client" }

func fittedGenerator(w *clientSummaryWire) ProviderSummaryGenerator {
	return ProviderSummaryGenerator{Provider: w, ProviderName: "test", Model: "model", Policy: contextpolicy.Policy{ContextWindowTokens: 250000, ModelMaxOutputTokens: 64000, ReservedSummaryTokens: 20000},
		Base: provider.Request{Model: "model", Reasoning: provider.ReasoningSelection{Level: provider.ReasoningLevelHigh}}}
}

type stableToolWriter struct{ clientSummaryWire }

func (*stableToolWriter) SupportsCompactionPreparation() bool { return true }

func TestSummaryCapacityCannotDropTools(t *testing.T) {
	wire := &stableToolWriter{}
	wire.count = func(req provider.Request) (int64, bool) {
		if len(req.HostedTools) != 1 {
			t.Fatal("capacity retry removed hosted tools")
		}
		return 260000, true
	}
	g := fittedGenerator(&wire.clientSummaryWire)
	g.Provider = wire
	g.Base.HostedTools = []provider.HostedToolDefinition{{Type: "web_search", Name: "web_search"}}
	if _, err := g.GenerateSummary(t.Context(), sessioncompaction.Preparation{CompactedHead: []session.Message{{Role: session.User, Content: "fact"}}}); err == nil || len(wire.sent) != 0 {
		t.Fatal("over-capacity request dispatched")
	}
}

func TestAdaptiveSummaryFrozenBoundaries(t *testing.T) {
	for _, tc := range []struct {
		input, want int64
		probes      int
	}{
		{227500, 20000, 1}, {227501, 8192, 2}, {239308, 8192, 2}, {239309, 4096, 3}, {243404, 4096, 3},
	} {
		t.Run(fmt.Sprint(tc.input), func(t *testing.T) {
			wire := &clientSummaryWire{}
			wire.count = func(req provider.Request) (int64, bool) {
				prompt := req.Messages[len(req.Messages)-1].Content
				if !strings.Contains(prompt, fmt.Sprintf("%d estimated tokens", req.MaxOutputTokens)) || strings.Contains(prompt, "retry after") {
					t.Fatal("writer saw a stale limit")
				}
				return tc.input, true
			}
			g := fittedGenerator(wire)
			history := []session.Message{{Role: session.User, Content: "corrected goal"}, {Role: session.Assistant, Content: "tail fact"}}
			_, d, err := g.GenerateSummaryWithDetails(t.Context(), sessioncompaction.Preparation{CompactedHead: history})
			if err != nil || len(wire.sent) != 1 || len(wire.frozen) != tc.probes || !reflect.DeepEqual(wire.sent[0].Messages[:2], history) || d.Batches != 1 || d.Attempts != 1 || d.OutputCap != tc.want || d.OutputReserve != tc.want || d.RequestBudgetTokens != tc.input+tc.want {
				t.Fatalf("details=%+v sent=%d err=%v", d, len(wire.sent), err)
			}
			if wire.sent[0].Reasoning.Level != provider.ReasoningLevelHigh || g.Base.Reasoning.Level != provider.ReasoningLevelHigh {
				t.Fatal("wrong reasoning surface")
			}
			for _, f := range wire.frozen {
				if !f.closed {
					t.Fatal("probe leaked")
				}
			}
		})
	}
}

func TestFittedTruncationRestoresFullOutputWithoutAdvancing(t *testing.T) {
	wire := &clientSummaryWire{}
	wire.count = func(req provider.Request) (int64, bool) {
		if req.Messages[0].Content == "alpha" && len(req.Messages) == 3 {
			return 243000, true
		}
		return 121500, true
	}
	wire.stream = func(req provider.Request) (<-chan provider.StreamEvent, error) {
		if req.MaxOutputTokens == 4096 {
			ch := make(chan provider.StreamEvent, 2)
			ch <- provider.StreamEvent{Type: provider.Delta, Text: "discard fragment"}
			ch <- provider.StreamEvent{Type: provider.Truncated, Reason: "length"}
			close(ch)
			return ch, nil
		}
		return summaryEvents("complete"), nil
	}
	history := []session.Message{{Role: session.User, Content: "alpha"}, {Role: session.User, Content: "beta"}}
	text, d, err := fittedGenerator(wire).GenerateSummaryWithDetails(t.Context(), sessioncompaction.Preparation{CompactedHead: history})
	if err != nil || text != "complete" || d.Attempts != 3 || d.Batches != 2 || !d.ProviderTruncated || d.RetryCapTokens != 20000 || len(wire.sent) != 3 {
		t.Fatalf("text=%s details=%+v err=%v", text, d, err)
	}
	for i, req := range wire.sent[1:] {
		if req.MaxOutputTokens != 20000 || req.Messages[len(req.Messages)-2].Content != history[i].Content || strings.Contains(req.Messages[0].Content, "discard fragment") {
			t.Fatal("invalid recovery")
		}
	}
}

func TestFittedSummaryRejectsRouteAndReasoningOverflow(t *testing.T) {
	for _, route := range []int64{0, 240000} {
		wire := &clientSummaryWire{}
		wire.count = func(provider.Request) (int64, bool) { return 243001, true }
		g := fittedGenerator(wire)
		g.InputLimit = route
		if route == 0 {
			g.Base.Reasoning.BudgetTokens = 4096
		}
		if text, err := g.GenerateSummary(t.Context(), sessioncompaction.Preparation{CompactedHead: []session.Message{{Role: session.User, Content: "fact"}}}); err == nil || text != "" || len(wire.sent) != 0 {
			t.Fatal("unsafe output fit")
		}
	}
}

func TestSummaryMeasurementRequiresExactFrozenPrefix(t *testing.T) {
	wire := &clientSummaryWire{}
	wire.count = func(provider.Request) (int64, bool) { return 0, false }
	g := fittedGenerator(wire)
	req := provider.Request{Model: g.Model, Provider: g.ProviderName, PromptScopeID: "scope", Messages: []session.Message{{Role: session.User, Content: "fact"}}}
	frozen, err := wire.PrepareRequest(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	base := Measurement{Provider: g.ProviderName, Model: g.Model, Scope: req.PromptScopeID, Tokens: 70, Prefix: wire.frozen[0].InputMeasurementPrefix()}
	frozen.Close()
	req.Messages = append(req.Messages, session.Message{Role: session.User, Content: "write"})
	for _, change := range []string{"match", "scope", "route", "input", "image", "exact"} {
		m := base
		r := req
		r.Messages = session.CloneMessages(req.Messages)
		switch change {
		case "scope":
			m.Scope = "other"
		case "route":
			m.Prefix.ExecutionIdentity = "other"
		case "input":
			r.Messages[0].Content = "edited"
		case "image":
			r.Messages[0].Attachments = []session.MessageAttachment{{MIMEType: "image/png"}}
		case "exact":
			wire.count = func(provider.Request) (int64, bool) { return 33, true }
		}
		g.Measurements = []Measurement{m}
		f, input, err := g.PrepareSummaryRequest(t.Context(), r)
		if err != nil {
			t.Fatal(err)
		}
		f.Close()
		switch change {
		case "match":
			if input.Tokens <= 70 || input.Source != "native_prefix_suffix_estimate" {
				t.Fatalf("bad suffix: %+v", input)
			}
		case "exact":
			if input.Tokens != 33 || input.Source != "prepared_count" {
				t.Fatal("ignored exact count")
			}
		default:
			if input.Source != "prepared_estimate" {
				t.Fatalf("ineligible reuse: %s", change)
			}
		}
	}
}

func TestBackgroundCandidateExactMatchAndCancellation(t *testing.T) {
	for _, change := range []string{"match", "edited", "scope", "cancelled"} {
		t.Run(change, func(t *testing.T) {
			wire := &clientSummaryWire{}
			g := fittedGenerator(wire)
			prep := sessioncompaction.Preparation{Request: sessioncompaction.Request{Details: map[string]string{"prompt_scope_id": "scope"}}, CompactedHead: []session.Message{{Role: session.User, Content: "old fact"}}}
			req := g.BatchRequest(prep, "", prep.CompactedHead, g.Policy, 20000)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if change == "cancelled" {
				wire.stream = func(provider.Request) (<-chan provider.StreamEvent, error) {
					return make(chan provider.StreamEvent), nil
				}
			}
			c := g.StartCandidate(ctx, req)
			if c == nil {
				t.Fatal("candidate missing")
			}
			if change == "cancelled" {
				cancel()
			}
			<-c.done
			wire.stream = nil
			if change == "edited" {
				prep.CompactedHead[0].Content = "changed"
			}
			if change == "scope" {
				prep.Request.Details["prompt_scope_id"] = "other"
			}
			g.Candidate = c
			before := len(wire.sent)
			text, d, err := g.GenerateSummaryWithDetails(t.Context(), prep)
			facts := c.Finish()
			if err != nil || text != "synthetic fact" || d.Batches != 1 || d.Attempts != 1 || facts["summary_candidate_used"] != (change == "match") || (before == len(wire.sent)) != (change == "match") {
				t.Fatalf("candidate=%+v d=%+v err=%v", facts, d, err)
			}
			for _, f := range wire.frozen {
				if !f.closed {
					t.Fatal("unreleased candidate")
				}
			}
		})
	}
}

func TestSplitSummaryRejectsOrdinaryRepliesBeforeAdvancing(t *testing.T) {
	const checkpoint = "# Context Compaction Summary\nschema: floret.compaction.summary.v1\n## Goals\nKeep the original fact."
	for _, stop := range []bool{false, true} {
		wire := &stableToolWriter{}
		wire.count = func(req provider.Request) (int64, bool) {
			if len(req.Messages) == 3 && req.Messages[0].Content == "alpha" {
				return 260000, true
			}
			return 500, true
		}
		wire.stream = func(req provider.Request) (<-chan provider.StreamEvent, error) {
			if len(wire.sent) == 1 || stop {
				return summaryEvents("short ordinary reply"), nil
			}
			return summaryEvents(checkpoint), nil
		}
		g := fittedGenerator(&wire.clientSummaryWire)
		g.Provider = wire
		g.Base.HostedTools = []provider.HostedToolDefinition{{Type: "web_search", Name: "web_search"}}
		history := []session.Message{{Role: session.User, Content: "alpha"}, {Role: session.User, Content: "beta"}}
		final, d, err := g.GenerateSummaryWithDetails(t.Context(), sessioncompaction.Preparation{CompactedHead: history})
		if stop {
			if err == nil || final != "" || d.Attempts != 2 || d.Batches != 0 {
				t.Fatalf("invalid checkpoint installed: %+v %v", d, err)
			}
		} else if err != nil || final != checkpoint || d.Batches != 2 || d.Attempts != 3 || !strings.Contains(wire.sent[2].Messages[0].Content, "original fact") {
			t.Fatalf("lost first batch: %+v %v", d, err)
		}
		if d.RetryReason != "invalid_checkpoint" || !reflect.DeepEqual(wire.sent[0].Messages[:1], wire.sent[1].Messages[:1]) || !reflect.DeepEqual(wire.sent[1].HostedTools, g.Base.HostedTools) || wire.sent[0].Messages[1].Content == wire.sent[1].Messages[1].Content {
			t.Fatal("wrong corrective retry surface")
		}
	}
}

func TestSummaryCannotDiscardExplicitReasoningBudget(t *testing.T) {
	wire := &clientSummaryWire{}
	g := fittedGenerator(wire)
	g.Base.Reasoning = provider.ReasoningSelection{BudgetTokens: g.Policy.ReservedSummaryTokens}
	_, err := g.GenerateSummary(t.Context(), sessioncompaction.Preparation{CompactedHead: []session.Message{{Role: session.User, Content: "fact"}}})
	if err == nil || len(wire.frozen) > 0 || len(wire.sent) > 0 {
		t.Fatal("invalid reasoning budget reached preparation")
	}
}

func TestSummaryExecutionReferenceOnlyTightensApproximateBudget(t *testing.T) {
	for _, mode := range []string{"match", "lower", "changed", "exact", "hosted"} {
		t.Run(mode, func(t *testing.T) {
			wire := &stableToolWriter{}
			wire.count = func(provider.Request) (int64, bool) { return 33, mode == "exact" }
			g := fittedGenerator(&wire.clientSummaryWire)
			g.Provider = wire
			g.Policy.ContextWindowTokens = 295040
			head := []session.Message{{Role: session.User, Content: "earlier input"}}
			f, err := wire.PrepareRequest(t.Context(), provider.Request{Model: g.Model, Messages: head})
			if err != nil {
				t.Fatal(err)
			}
			ref := Measurement{Prefix: wire.frozen[0].InputMeasurementPrefix(), Tokens: 274093, Scope: "scope", Provider: g.ProviderName, Model: g.Model, ExecutionReference: true}
			f.Close()
			switch mode {
			case "lower":
				ref.Tokens = 1
			case "changed":
				head[0].Content = "changed"
			case "hosted":
				g.Base.HostedTools = []provider.HostedToolDefinition{{Name: "search"}}
			}
			g.Measurements = []Measurement{ref}
			if mode == "lower" {
				req := provider.Request{Model: g.Model, Provider: g.ProviderName, PromptScopeID: "scope", Messages: head}
				frozen, input, err := g.PrepareSummaryRequest(t.Context(), req)
				if err != nil {
					t.Fatal(err)
				}
				frozen.Close()
				if input.Tokens != 100 || input.Source != "prepared_estimate" {
					t.Fatal(input)
				}
				return
			}
			_, details, err := g.GenerateSummaryWithDetails(t.Context(), sessioncompaction.Preparation{Request: sessioncompaction.Request{Details: map[string]string{"prompt_scope_id": "scope"}}, CompactedHead: head})
			want := int64(20000)
			if mode == "match" {
				want = 8192
			}
			if err != nil || len(wire.sent) != 1 || wire.sent[0].MaxOutputTokens != want || details.OutputCap != want {
				t.Fatalf("unsafe summary fit: %+v err=%v", details, err)
			}
		})
	}
}
