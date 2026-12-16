package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/floegence/floret/v7/florettest"
	"github.com/floegence/floret/v7/provider"
	"github.com/floegence/floret/v7/storage"
)

type sampleSourceGateway struct {
	automaticTitleGateway
	observed chan provider.Request
}

func (g *sampleSourceGateway) Stream(ctx context.Context, req provider.Request) (<-chan provider.Event, error) {
	if req.LogicalRequestID != "thread_title" {
		g.observed <- req
	}
	return g.automaticTitleGateway.Stream(ctx, req)
}

type sampleGateway struct {
	source provider.Request
	automaticTitleGateway
	requests chan provider.Request
	events   chan provider.Event
}

func (g *sampleGateway) Stream(ctx context.Context, req provider.Request) (<-chan provider.Event, error) {
	select {
	case g.requests <- req:
		return g.events, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func sampleFixture(t *testing.T, source storage.Source) (ThreadService, ThreadSampleInput, *Agent, *sampleGateway) {
	t.Helper()
	ctx := t.Context()
	host, err := Open(ctx, Options{Storage: source})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := host.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	business := &sampleSourceGateway{observed: make(chan provider.Request, 2)}
	main, err := testAgent(business)
	if err != nil {
		t.Fatal(err)
	}
	service, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return main, nil }))
	if err != nil {
		t.Fatal(err)
	}
	thread, err := service.Create(ctx, CreateThreadInput{RequestKey: "create"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = service.Send(ctx, SendInput{ThreadID: thread.ThreadID, RequestKey: "first", Input: UserInput{Text: "draft a message", ModelContextSnapshot: &ModelContextSnapshot{Sections: []ModelContextSection{{Key: "example", Title: "Example", Text: "frozen fact"}}}}})
	if err != nil {
		t.Fatal(err)
	}
	view := waitThreadView(t, service, thread.ThreadID, func(v ThreadView) bool { return v.Activity == ThreadActivityIdle && v.LastOutcome != nil })
	if view.Failure != nil {
		t.Fatal(view.Failure)
	}
	g := &sampleGateway{source: <-business.observed, requests: make(chan provider.Request, 2), events: make(chan provider.Event, 8)}
	agent, err := testAgent(g)
	if err != nil {
		t.Fatal(err)
	}
	return service, ThreadSampleInput{ThreadID: view.ThreadID, ExpectedTurnID: view.TurnID, ExpectedRunID: view.RunID, Instruction: "one suggestion", MaxOutputTokens: 128}, agent, g
}

func TestThreadSampleIsolated(t *testing.T) {
	for name, source := range map[string]storage.Source{"indexed": storage.ThreadMemory(), "memory": storage.Memory()} {
		t.Run(name, func(t *testing.T) {
			svc, input, agent, g := sampleFixture(t, source)
			ctx := t.Context()
			before, err := svc.View(ctx, input.ThreadID)
			if err != nil {
				t.Fatal(err)
			}
			g.events <- provider.Event{Type: provider.EventReasoning, Text: "private"}
			g.events <- provider.Event{Type: provider.EventDelta, Text: "refine the draft"}
			g.events <- provider.Event{Type: provider.EventUsage, Usage: provider.Usage{InputTokens: 91, CacheReadTokens: 32, OutputTokens: 7, Available: true}}
			g.events <- provider.Event{Type: provider.EventDone, Reason: "stop"}
			got, err := svc.(ThreadSampler).Sample(ctx, agent, input)
			if err != nil || got.SourceTurnID != input.ExpectedTurnID || got.SourceRunID != input.ExpectedRunID || got.Text != "refine the draft" || got.Usage.OutputTokens != 7 || got.Usage.CacheReadTokens != 32 {
				t.Fatalf("result %+v: %v", got, err)
			}
			req := <-g.requests
			if req.RunID == input.ExpectedRunID || req.AttemptID == "" || req.ThreadID != input.ThreadID || len(req.Tools)+len(req.HostedTools) != 0 || req.PreviousState != nil || req.ReusePolicy == nil || req.ReusePolicy.ProviderStateAllowed || req.MaxOutputTokens != 128 {
				t.Fatalf("request %+v", req)
			}
			var all strings.Builder
			for _, m := range req.Messages {
				all.WriteString(m.Text)
			}
			if !strings.Contains(all.String(), "frozen fact") || !strings.Contains(all.String(), "draft a message") || !strings.HasSuffix(all.String(), "assistant responseone suggestion") {
				t.Fatal(all.String())
			}
			after, err := svc.View(ctx, input.ThreadID)
			if err != nil || !reflect.DeepEqual(before, after) {
				t.Fatalf("sampling changed the source: %v", err)
			}
			wrong := input
			wrong.ExpectedRunID = "different"
			if _, err := svc.(ThreadSampler).Sample(ctx, agent, wrong); !errors.Is(err, ErrStaleAuthority) || len(g.requests) != 0 {
				t.Fatalf("accepted stale source: %v", err)
			}
		})
	}
}

func TestThreadSampleRejectsPartialOutput(t *testing.T) {
	for _, event := range []provider.Event{
		{Type: provider.EventToolCalls, ToolCalls: []provider.ToolCall{{ID: "call", Name: "do_work", Args: "{}"}}},
		{Type: provider.EventTruncated},
		{Type: provider.EventDone, Reason: "length"},
		{Type: provider.EventError, Err: errors.New("failed")},
		{Type: provider.EventDelta, Text: strings.Repeat("a", 65537)},
		{Type: provider.EventReasoning},
	} {
		t.Run(string(event.Type), func(t *testing.T) {
			svc, input, agent, g := sampleFixture(t, storage.ThreadMemory())
			g.events <- provider.Event{Type: provider.EventDelta, Text: "partial"}
			g.events <- event
			close(g.events)
			if result, err := svc.(ThreadSampler).Sample(t.Context(), agent, input); err == nil || result.Text != "" || len(g.requests) != 1 {
				t.Fatalf("result %+v: %v", result, err)
			}
		})
	}
}

func TestThreadSampleCancellationAndConcurrentSend(t *testing.T) {
	for _, mode := range []string{"cancel", "send"} {
		t.Run(mode, func(t *testing.T) {
			svc, input, agent, g := sampleFixture(t, storage.ThreadMemory())
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			done := make(chan error, 1)
			go func() { _, err := svc.(ThreadSampler).Sample(ctx, agent, input); done <- err }()
			select {
			case <-g.requests:
			case err := <-done:
				t.Fatal(err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if mode == "cancel" {
				cancel()
				if err := <-done; !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
				return
			}
			_, err := svc.Send(ctx, SendInput{ThreadID: input.ThreadID, RequestKey: "second", Input: UserInput{Text: "something else"}})
			if err != nil {
				t.Fatal(err)
			}
			waitThreadView(t, svc, input.ThreadID, func(v ThreadView) bool { return v.TurnID != input.ExpectedTurnID && v.Activity == ThreadActivityIdle })
			g.events <- provider.Event{Type: provider.EventDelta, Text: "obsolete"}
			g.events <- provider.Event{Type: provider.EventDone, Reason: "stop"}
			if err := <-done; !errors.Is(err, ErrStaleAuthority) {
				t.Fatalf("stale result: %v", err)
			}
		})
	}
}

// Only this explicit capability can receive historical declarations.
type prefixSampleGateway struct {
	*sampleGateway
	prefix bool
	route  string
}

func (g *prefixSampleGateway) Identity() provider.Identity {
	id := g.sampleGateway.Identity()
	id.StateCompatibilityKey += g.route
	return id
}

func (g *prefixSampleGateway) StreamThreadSample(ctx context.Context, req provider.Request) (<-chan provider.Event, error) {
	g.prefix = true
	return g.sampleGateway.Stream(ctx, req)
}

func TestThreadSampleSourcePrefix(t *testing.T) {
	for _, route := range []string{"", "-other"} {
		svc, input, agent, base := sampleFixture(t, storage.ThreadMemory())
		g := &prefixSampleGateway{sampleGateway: base, route: route}
		agent.gateway = g
		agent.configuration.SystemPrompt = "isolated"
		g.events <- provider.Event{Type: provider.EventDelta, Text: "ok"}
		g.events <- provider.Event{Type: provider.EventDone, Reason: "stop"}
		if _, err := svc.(ThreadSampler).Sample(t.Context(), agent, input); err != nil {
			t.Fatal(err)
		}
		req := <-g.requests
		if route != "" {
			if g.prefix || len(req.Tools) > 0 || req.Messages[0].Text != "isolated" {
				t.Fatal("crossed route boundary")
			}
			continue
		}
		src := base.source
		mainTools, err := json.Marshal(src.Tools)
		if err != nil {
			t.Fatal(err)
		}
		sampleTools, err := json.Marshal(req.Tools)
		if err != nil {
			t.Fatal(err)
		}
		if !g.prefix || len(req.Messages) != len(src.Messages)+2 || !reflect.DeepEqual(req.Messages[:len(src.Messages)], src.Messages) || req.Messages[len(req.Messages)-1].Text != input.Instruction {
			t.Fatal("messages did not extend the last source request")
		}
		if !bytes.Equal(mainTools, sampleTools) || len(req.Tools) == 0 || req.Reasoning != src.Reasoning || req.ReusePolicy.PromptCacheNamespace != src.ReusePolicy.PromptCacheNamespace || !req.ReusePolicy.PromptCacheEnabled {
			t.Fatal("changed source declarations, reasoning or cache policy")
		}
		if req.ReusePolicy.PreferContinuation || req.ReusePolicy.ProviderStateAllowed || req.PreviousState != nil || req.RunID == src.RunID || req.MaxOutputTokens != 128 {
			t.Fatal("sample lost isolation")
		}
	}
}

func TestThreadSampleReplaysOnlyCanonicalNativeHistory(t *testing.T) {
	ctx := t.Context()
	for _, policy := range []provider.StateReusePolicy{provider.StateReuseCanonicalHistory, provider.StateReuseExactSurface} {
		step := nativeHistoryStep("source", false)
		step.Events[1].ResponseState.ReusePolicy = policy
		g := &prefixSampleGateway{sampleGateway: &sampleGateway{requests: make(chan provider.Request, 1), events: make(chan provider.Event, 2)}}
		main := florettest.NewScriptedGateway(g.Identity(), g.Capabilities(), step, nativeHistoryStep("next", false))
		host, err := Open(ctx, Options{Storage: storage.ThreadMemory()})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = host.Shutdown(context.Background()) })
		svc, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) { return testAgent(main) }))
		if err != nil {
			t.Fatal(err)
		}
		thread, err := svc.Create(ctx, CreateThreadInput{RequestKey: "create"})
		if err != nil {
			t.Fatal(err)
		}
		view := sendNativeTurn(t, svc, thread.ThreadID, "first")
		agent, err := testAgent(g)
		if err != nil {
			t.Fatal(err)
		}
		g.events <- provider.Event{Type: provider.EventDelta, Text: "transient"}
		g.events <- provider.Event{Type: provider.EventDone, Reason: "stop", ResponseState: &provider.State{Kind: "native", ID: "discard"}}
		if _, err := svc.(ThreadSampler).Sample(ctx, agent, ThreadSampleInput{ThreadID: view.ThreadID, ExpectedTurnID: view.TurnID, ExpectedRunID: view.RunID, Instruction: "one suggestion", MaxOutputTokens: 128}); err != nil {
			t.Fatal(err)
		}
		req := <-g.requests
		want := policy == provider.StateReuseCanonicalHistory
		if !g.prefix || req.ReusePolicy.PreferContinuation || req.ReusePolicy.ProviderStateAllowed != want || (req.PreviousState != nil) != want || want && req.PreviousState.ID != "source" {
			t.Fatalf("wrong native replay policy %q: %+v", policy, req.ReusePolicy)
		}
		sendNativeTurn(t, svc, thread.ThreadID, "next")
		if next := main.Requests()[1]; next.PreviousState == nil || next.PreviousState.ID != "source" {
			t.Fatal("sampling replaced the ordinary continuation")
		}
	}
}
