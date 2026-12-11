package runtime

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/floegence/floret/v7/florettest"
	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/provider"
	"github.com/floegence/floret/v7/threadquery"
	"github.com/floegence/floret/v7/tools"
)

func TestPublishedSequenceFollowsExecutingTool(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	started, releaseTool, releaseProvider := make(chan struct{}, 2), make(chan struct{}), make(chan struct{})
	finishTool, finishProvider := sync.OnceFunc(func() { close(releaseTool) }), sync.OnceFunc(func() { close(releaseProvider) })
	defer finishTool()
	defer finishProvider()
	call := func(id string) florettest.Step {
		return florettest.Step{Events: []provider.Event{{Type: provider.EventToolCalls, ToolCalls: []provider.ToolCall{{ID: id, Name: "inspect", Args: `{"description":"` + id + `"}`}}}, {Type: provider.EventDone, Reason: "tool_calls"}}}
	}
	parallel := call("second")
	parallel.Events[0].ToolCalls = append(parallel.Events[0].ToolCalls, call("third").Events[0].ToolCalls[0])
	gateway := florettest.NewScriptedGateway(provider.Identity{Provider: "test", Model: "scripted", StateCompatibilityKey: "test:scripted:v1"}, provider.Capabilities{Reasoning: provider.ReasoningUnsupported}, call("first"), parallel, florettest.Step{BlockUntil: releaseProvider, Events: []provider.Event{{Type: provider.EventDelta, Text: "Finished."}, {Type: provider.EventDone, Reason: "stop"}}})
	tool := tools.Define[map[string]string](tools.Definition{Name: "inspect", ReadOnly: true, InputSchema: tools.StrictObject(map[string]any{"description": tools.String("description")}, []string{"description"}), Activity: func(inv tools.Invocation[any]) (*tools.ActivityPresentation, error) {
		return &tools.ActivityPresentation{Label: "Inspect", Description: inv.Args.(map[string]string)["description"], Renderer: tools.ActivityRendererStructured, Payload: tools.StructuredActivityPayload{Operation: "inspect"}}, nil
	}}, nil, nil, func(ctx context.Context, inv tools.Invocation[map[string]string]) (tools.Result, error) {
		if inv.Args["description"] != "first" {
			started <- struct{}{}
			select {
			case <-releaseTool:
			case <-ctx.Done():
				return tools.Result{}, ctx.Err()
			}
		}
		return tools.Result{Text: "inspected"}, nil
	})
	host := reopenDeferredMemberWithAcceptedTurn(t)
	service, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) {
		return testAgent(gateway, WithAgentTools(tool), WithAgentEffectAuthorization(EffectAuthorizationGateFunc(func(ctx context.Context, request EffectAuthorizationRequest, effect AuthorizedEffect) (EffectDispatchResult, error) {
			return effect(ctx, EffectAuthorizationProof{EffectAttemptID: request.EffectAttemptID, RequestFingerprint: request.RequestFingerprint, ThreadID: request.ThreadID, TurnID: request.TurnID, RunID: request.RunID, ToolCallID: request.ToolCallID, PolicyRevision: "test", AuditReference: "test-audit", AuditHash: "test-hash", AuthorizedAt: time.Now().UTC()})
		})))
	}))
	if err != nil {
		t.Fatal(err)
	}
	if err := host.Activate(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-ctx.Done():
		view, _ := service.View(t.Context(), "thread")
		t.Fatalf("second tool did not start: %+v", view.Failure)
	}
	scope := threadquery.Scope{Authority: "reader", ThreadIDs: []identity.ThreadID{"thread"}}
	opening, stream, err := service.(ThreadReadingObserver).ObserveReading(ctx, scope, "thread", 4)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("concurrent tool did not start")
	}
	var pageLeaf string
	read := func() *ThreadReadingToolPreview {
		t.Helper()
		page, err := service.(ThreadReadingPageReader).ReadPage(ctx, scope, ThreadReadingPageInput{ThreadID: "thread", Parent: ThreadReadingKey{ThreadReadingProcess, "turn"}, Generation: opening.Committed.Page.Generation, Limit: 40, Direction: ThreadWindowBefore})
		if err != nil {
			t.Fatal(err)
		}
		pageLeaf = page.LeafID
		for _, node := range page.Nodes {
			if node.Key.Kind == ThreadReadingSequence {
				if node.SequencePreview != nil && node.SequencePreview.Status == "running" {
					active := map[string]bool{}
					for _, preview := range node.SequencePreviews {
						active[preview.Description] = preview.Status == "running"
					}
					if len(active) != 2 || !active["second"] || !active["third"] {
						t.Fatalf("concurrent previews: %+v", node.SequencePreviews)
					}
				}
				return node.SequencePreview
			}
		}
		t.Fatalf("missing sequence: %+v", page.Nodes)
		return nil
	}
	if preview := read(); preview == nil || preview.Status != "running" {
		t.Fatalf("running heading: %+v", preview)
	}
	finishTool()
	if err := gateway.WaitForRequests(ctx, 3); err != nil {
		t.Fatal(err)
	}
	if preview := read(); preview == nil || preview.Description == "first" || preview.Status != "success" {
		t.Fatalf("recent heading: %+v", preview)
	}
	for leaf := opening.Committed.Page.LeafID; leaf != pageLeaf; {
		update, err := stream.Next(ctx)
		if err != nil {
			t.Fatalf("settled tool page %s not observed after %s: %v", pageLeaf, leaf, err)
		}
		leaf = update.ReadingLeaf
	}
	finishProvider()
	waitThreadView(t, service, "thread", func(view ThreadView) bool { return view.Activity == ThreadActivityIdle })
	if preview := read(); preview != nil {
		t.Fatalf("settled sequence: %+v", preview)
	}
}
