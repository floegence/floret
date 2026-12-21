package cache

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/session/contextpolicy"
)

func TestLargeGatewayPlanPreservesFullLedgerAndRejectsDrift(t *testing.T) {
	ctx := t.Context()
	history := make([]session.Message, 4097)
	for i := range history {
		history[i] = session.Message{Role: session.User, Content: "long <utterance>"}
	}
	history[111].Attachments = []session.MessageAttachment{{ResourceRef: "image", Name: "image"}}
	history[4000].Content = "must remain"
	projected, _, err := session.ProjectProviderHistory(history, "")
	if err != nil {
		t.Fatal(err)
	}
	in := BuildInput{RunID: "run", ThreadID: "t", PromptScopeID: "t", TurnID: "turn", Provider: "gateway", Model: "m", Now: time.Now(), History: projected, SystemPrompt: "system"}
	normal := NewPreparedStore(nil)
	want, expected, err := BuildPlan(ctx, normal, in)
	if err != nil {
		t.Fatal(err)
	}
	if want.PrefixHash != HashStrings(segmentRaws(want.Segments)...) {
		t.Fatal("prefix hash changed")
	}
	for _, change := range []string{"", "source", "content"} {
		staged := NewPreparedStore(nil)
		plan, messages, err := staged.PreviewGatewayPlan(ctx, in)
		if err != nil {
			t.Fatal(err)
		}
		if len(plan.Segments) != 0 || len(staged.segments) != 0 || staged.pending == nil || staged.pending.input.History != nil || messages != nil || !reflect.DeepEqual(staged.TakeGatewayMessages(slices.Clone(projected)), expected) {
			t.Fatal("preview retained duplicate history or changed input")
		}
		if err := staged.AppendProviderRequest(ctx, ProviderRequestRecord{}); err == nil {
			t.Fatal("preview published before admission")
		}
		if change == "source" {
			history[4000].ParentEntryID = "other"
		}
		if change == "content" {
			history[4000].Content = "drift"
		}
		messages, err = staged.Materialize(ctx, &plan, history)
		history[4000].ParentEntryID = ""
		if change != "" {
			if err == nil {
				t.Fatal("accepted changed history")
			}
			continue
		}
		if err != nil || !reflect.DeepEqual(messages, expected) || !reflect.DeepEqual(want, plan) || !reflect.DeepEqual(normal.segments, staged.segments) {
			t.Fatalf("gateway ledger differs from direct rendering: %v", err)
		}
	}
}

func TestToolImageSurvivesRequestSnapshotAndReplay(t *testing.T) {
	ref := "host-frame://session/frame"
	message := session.Message{Role: session.Tool, Content: "captured", ToolCallID: "call", ToolName: "capture",
		ToolResult: &session.ToolResultView{Attachments: []session.MessageAttachment{{ResourceRef: ref, Name: "screen.png", MIMEType: "image/png", SizeBytes: 100}}}}
	segment, err := newMessageSegment(BuildInput{}, SegmentToolResult, message, 1)
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(segment)
	if err != nil {
		t.Fatal(err)
	}
	var replay Segment
	if err := json.Unmarshal(body, &replay); err != nil {
		t.Fatal(err)
	}
	got := Messages(RawPlan{Segments: []Segment{replay}})
	if len(got) != 1 || got[0].ToolResult == nil || len(got[0].ToolResult.Attachments) != 1 || got[0].ToolResult.Attachments[0].ResourceRef != ref {
		t.Fatalf("tool image lost in cached model request: %+v", got)
	}
	message.ToolResult.Attachments[0].ResourceRef = "changed"
	if got[0].ToolResult.Attachments[0].ResourceRef != ref {
		t.Fatal("snapshot shares mutable attachments")
	}
	changed, err := newMessageSegment(BuildInput{}, SegmentToolResult, message, 1)
	if err != nil {
		t.Fatal(err)
	}
	if changed.Fingerprint == segment.Fingerprint {
		t.Fatal("attachment change did not change request fingerprint")
	}
}

func TestMediaProjectionMigratesV9OnceWithoutRewritingCanonicalHistory(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	history := []session.Message{{Role: session.User, Content: "capture", EntryID: "user"}}
	old := lineagePlan("test", "vision", "ns", "system", "image-omitted")
	if err := ValidateCanonicalLineage(ctx, store, "thread", &old, "system", nil, nil, nil, history, nil); err != nil {
		t.Fatal(err)
	}
	old.ContextProjectionRevision = contextProjectionV9
	if _, err := RecordRequest(ctx, store, PromptScopeRef{PromptScopeID: "thread", RunID: "old", ThreadID: "thread", TurnID: "old"}, 1, "test", "vision", CachePolicy{}, old); err != nil {
		t.Fatal(err)
	}
	next := lineagePlan("test", "vision", "ns", "system", "image-preserved")
	if err := ValidateCanonicalLineage(ctx, store, "thread", &next, "system", nil, nil, nil, history, nil); err != nil {
		t.Fatal(err)
	}
	if !next.CanonicalLineageReset || next.CanonicalHistoryPrefixHash != old.CanonicalHistoryPrefixHash {
		t.Fatal("media projection migration changed canonical history or failed to reset render lineage")
	}
	if _, err := RecordRequest(ctx, store, PromptScopeRef{PromptScopeID: "thread", RunID: "new", ThreadID: "thread", TurnID: "new"}, 1, "test", "vision", CachePolicy{}, next); err != nil {
		t.Fatal(err)
	}
	drift := lineagePlan("test", "vision", "ns", "system", "unexpected-rewrite")
	if err := ValidateCanonicalLineage(ctx, store, "thread", &drift, "system", nil, nil, nil, history, nil); !errors.Is(err, ErrContextRenderLineageChanged) {
		t.Fatalf("post-migration drift was not rejected: %v", err)
	}
}

func TestValidateCanonicalLineageAllowsOnlyAppendWithinGeneration(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	envelopeTools := []ToolDefinition{{Name: "read", Description: "Read"}}
	firstHistory := []session.Message{
		{Role: session.User, Content: "inspect", EntryID: "user"},
		{Role: session.Assistant, Content: "checking", Reasoning: "reasoning-1", EntryID: "assistant"},
		{Role: session.Assistant, Content: "tool_call", ToolCallID: "call-1", ToolName: "read", ToolArgs: `{"path":"README.md"}`, EntryID: "call"},
		{Role: session.Tool, Content: "contents", ToolCallID: "call-1", ToolName: "read", EntryID: "result", ToolResult: &session.ToolResultView{Status: "success"}},
	}
	first := lineagePlan("test", "model", "ns", "tool", "system", "user", "assistant", "call", "result")
	if err := ValidateCanonicalLineage(ctx, store, "thread", &first, "stable system", envelopeTools, nil, map[string]any{"model": "test"}, firstHistory, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := RecordRequest(ctx, store, PromptScopeRef{PromptScopeID: "thread", RunID: "run-1", ThreadID: "thread", TurnID: "turn-1"}, 1, "test", "model", CachePolicy{}, first); err != nil {
		t.Fatal(err)
	}

	appended := append(append([]session.Message(nil), firstHistory...), session.Message{Role: session.Assistant, Content: "done", Reasoning: "reasoning-2"})
	next := lineagePlan("test", "model", "ns", "tool", "system", "user", "assistant", "call", "result", "done")
	if err := ValidateCanonicalLineage(ctx, store, "thread", &next, "stable system", envelopeTools, nil, map[string]any{"model": "test"}, appended, nil); err != nil {
		t.Fatalf("append-only suffix rejected: %v", err)
	}
	if next.CanonicalMessageCount != len(appended) || next.CanonicalPrefixHash == first.CanonicalPrefixHash {
		t.Fatalf("canonical lineage did not advance: first=%#v next=%#v", first, next)
	}

	mutated := append([]session.Message(nil), appended...)
	mutated[1].Reasoning = "rewritten reasoning"
	mutatedPlan := lineagePlan("test", "model", "ns", "tool", "system", "user-mutated")
	if err := ValidateCanonicalLineage(ctx, store, "thread", &mutatedPlan, "stable system", envelopeTools, nil, map[string]any{"model": "test"}, mutated, nil); !errors.Is(err, ErrContextPrefixDrift) {
		t.Fatalf("mutated prefix error = %v, want ErrContextPrefixDrift", err)
	}
	rewrittenEnvelope := lineagePlan("test", "model", "ns", "tool", "new-system")
	if err := ValidateCanonicalLineage(ctx, store, "thread", &rewrittenEnvelope, "rewritten system", envelopeTools, nil, map[string]any{"model": "test"}, appended, nil); err != nil {
		t.Fatalf("rewritten envelope should create a new render lineage: %v", err)
	}
	if rewrittenEnvelope.RenderLineageKey == first.RenderLineageKey {
		t.Fatal("rewritten envelope reused the previous render lineage")
	}
	newModel := lineagePlan("test", "other", "other-ns", "other-tool", "other-system", "other-user")
	if err := ValidateCanonicalLineage(ctx, store, "thread", &newModel, "stable system", envelopeTools, nil, map[string]any{"model": "other"}, appended, nil); err != nil {
		t.Fatalf("new model render lineage rejected: %v", err)
	}
}

func TestValidateCanonicalLineageUsesTypedFactsInsteadOfJournalEntryIDs(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	firstHistory := []session.Message{
		{Role: session.User, Content: "inspect", EntryID: "run:entry:user"},
		{Role: session.Assistant, Content: "tool_call", ToolCallID: "call-1", ToolName: "retired_tool", ToolArgs: `{"value":"one"}`, EntryID: "run:entry:call"},
		{Role: session.Tool, Content: `ERROR: tool "retired_tool" is unavailable in the current version`, ToolCallID: "call-1", ToolName: "retired_tool", EntryID: "run:entry:result", ToolResult: &session.ToolResultView{Status: "error"}},
	}
	first := lineagePlan("test", "model", "ns", "system", "user", "call", "result")
	if err := ValidateCanonicalLineage(ctx, store, "thread", &first, "system", nil, nil, nil, firstHistory, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := RecordRequest(ctx, store, PromptScopeRef{PromptScopeID: "thread", RunID: "run-1", ThreadID: "thread", TurnID: "turn-1"}, 1, "test", "model", CachePolicy{}, first); err != nil {
		t.Fatal(err)
	}

	rebuilt := session.CloneMessages(firstHistory)
	for index := range rebuilt {
		rebuilt[index].ParentEntryID = "journal-parent"
		rebuilt[index].EntryID = "journal-entry-" + string(rune('a'+index))
	}
	rebuilt = append(rebuilt, session.Message{Role: session.Assistant, Content: "done", EntryID: "journal-assistant"})
	next := lineagePlan("test", "model", "ns", "system", "user", "call", "result", "assistant")
	if err := ValidateCanonicalLineage(ctx, store, "thread", &next, "system", nil, nil, nil, rebuilt, nil); err != nil {
		t.Fatalf("canonical journal reconstruction changed typed history: %v", err)
	}
}

func TestValidateCanonicalLineageKeepsIndependentModelRenderPrefixes(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	firstHistory := []session.Message{{Role: session.User, Content: "one"}, {Role: session.Assistant, Content: "a-one"}}
	firstA := lineagePlan("deepseek", "flash", "flash-ns", "flash-tools", "flash-system", "flash-one", "flash-a-one")
	if err := ValidateCanonicalLineage(ctx, store, "thread", &firstA, "system", nil, nil, map[string]any{"model": "flash"}, firstHistory, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := RecordRequest(ctx, store, PromptScopeRef{PromptScopeID: "thread", RunID: "run-a1", ThreadID: "thread", TurnID: "turn-a1"}, 1, "deepseek", "flash", CachePolicy{Namespace: "flash-ns"}, firstA); err != nil {
		t.Fatal(err)
	}

	secondHistory := append(append([]session.Message(nil), firstHistory...), session.Message{Role: session.User, Content: "two"}, session.Message{Role: session.Assistant, Content: "a-two"})
	firstB := lineagePlan("deepseek", "pro", "pro-ns", "pro-tools", "pro-system", "pro-one", "pro-a-one", "pro-two", "pro-a-two")
	if err := ValidateCanonicalLineage(ctx, store, "thread", &firstB, "system", nil, nil, map[string]any{"model": "pro"}, secondHistory, nil); err != nil {
		t.Fatalf("A to B switch rejected: %v", err)
	}
	if firstB.CanonicalLineageReset {
		t.Fatal("model switch unexpectedly reset canonical lineage")
	}
	if _, err := RecordRequest(ctx, store, PromptScopeRef{PromptScopeID: "thread", RunID: "run-b", ThreadID: "thread", TurnID: "turn-b"}, 1, "deepseek", "pro", CachePolicy{Namespace: "pro-ns"}, firstB); err != nil {
		t.Fatal(err)
	}

	thirdHistory := append(append([]session.Message(nil), secondHistory...), session.Message{Role: session.User, Content: "three"})
	secondA := lineagePlan("deepseek", "flash", "flash-ns", "flash-tools", "flash-system", "flash-one", "flash-a-one", "flash-two", "flash-a-two", "flash-three")
	if err := ValidateCanonicalLineage(ctx, store, "thread", &secondA, "system", nil, nil, map[string]any{"model": "flash"}, thirdHistory, nil); err != nil {
		t.Fatalf("A to B to A switch rejected: %v", err)
	}
	if !slices.Equal(firstA.SegmentIDs, secondA.SegmentIDs[:len(firstA.SegmentIDs)]) {
		t.Fatalf("returning A render prefix changed: first=%#v second=%#v", firstA.SegmentIDs, secondA.SegmentIDs)
	}

	driftedA := lineagePlan("deepseek", "flash", "flash-ns", "flash-tools-changed", "flash-system", "flash-one")
	if err := ValidateCanonicalLineage(ctx, store, "thread", &driftedA, "system", nil, nil, map[string]any{"model": "flash"}, thirdHistory, nil); !errors.Is(err, ErrContextRenderLineageChanged) {
		t.Fatalf("render prefix drift error = %v, want ErrContextRenderLineageChanged", err)
	}
}

func TestValidateTurnModelFreezesProviderAndModelWithinTurn(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	if err := store.AppendProviderRequest(ctx, ProviderRequestRecord{
		ID: "request", PromptScopeID: "thread", RunID: "run", TurnID: "turn", Provider: "deepseek", Model: "flash",
	}); err != nil {
		t.Fatal(err)
	}
	if err := ValidateTurnModel(ctx, store, "thread", "turn", "deepseek", "flash"); err != nil {
		t.Fatalf("same turn model rejected: %v", err)
	}
	if err := ValidateTurnModel(ctx, store, "thread", "turn", "deepseek", "pro"); !errors.Is(err, ErrTurnModelDrift) {
		t.Fatalf("same turn model drift error = %v, want ErrTurnModelDrift", err)
	}
	if err := ValidateTurnModel(ctx, store, "thread", "next-turn", "deepseek", "pro"); err != nil {
		t.Fatalf("new turn model switch rejected: %v", err)
	}
}

func TestResolveTurnSurfaceFreezesCompleteSurfaceAndStoreDetachesCopies(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	first := TurnSurfaceSnapshot{
		Provider: "deepseek", Model: "flash", ReasoningLevel: "medium", ReasoningBudgetTokens: 1024,
		SystemPrompt: "system-v1", Tools: []ToolDefinition{{Name: "read", InputSchema: map[string]any{"type": "object"}}},
		HostedTools:    []HostedToolDefinition{{Name: "search", Type: "web", Options: map[string]any{"region": "global"}}},
		ContextPolicy:  contextpolicy.Policy{ContextWindowTokens: 128000, MaxOutputTokens: 8192},
		AdapterVersion: Version, CacheNamespace: "flash-cache", StateCompatibilityKey: "deepseek:flash:v1",
	}
	frozen, found, err := ResolveTurnSurface(ctx, store, "thread", "turn", first, false)
	if err != nil || found || frozen.Hash == "" {
		t.Fatalf("first surface = %#v found=%v err=%v", frozen, found, err)
	}
	if err := store.AppendProviderRequest(ctx, ProviderRequestRecord{
		ID: "request", PromptScopeID: "thread", RunID: "run", TurnID: "turn", Provider: frozen.Provider, Model: frozen.Model, TurnSurface: frozen,
	}); err != nil {
		t.Fatal(err)
	}

	changed := first
	changed.Model = "pro"
	changed.SystemPrompt = "system-v2"
	changed.Tools = []ToolDefinition{{Name: "write"}}
	restored, found, err := ResolveTurnSurface(ctx, store, "thread", "turn", changed, false)
	if err != nil || !found || restored.Hash != frozen.Hash || restored.Model != "flash" || restored.SystemPrompt != "system-v1" || len(restored.Tools) != 1 || restored.Tools[0].Name != "read" {
		t.Fatalf("restored surface = %#v found=%v err=%v", restored, found, err)
	}

	requests, err := store.ProviderRequests(ctx, "thread")
	if err != nil {
		t.Fatal(err)
	}
	requests[0].SegmentIDs = append(requests[0].SegmentIDs, "mutated")
	requests[0].TurnSurface.Tools[0].Name = "mutated"
	requests[0].TurnSurface.HostedTools[0].Options["region"] = "mutated"
	again, err := store.ProviderRequests(ctx, "thread")
	if err != nil {
		t.Fatal(err)
	}
	if len(again[0].SegmentIDs) != 0 || again[0].TurnSurface.Tools[0].Name != "read" || again[0].TurnSurface.HostedTools[0].Options["region"] != "global" {
		t.Fatalf("stored execution surface was mutated through a read: %#v", again[0])
	}

	next, found, err := ResolveTurnSurface(ctx, store, "thread", "next-turn", changed, false)
	if err != nil || found || next.Model != "pro" || next.SystemPrompt != "system-v2" || next.Hash == frozen.Hash {
		t.Fatalf("next turn surface = %#v found=%v err=%v", next, found, err)
	}
}

func TestValidateCanonicalLineageRequiresCommittedCompactionForNewGeneration(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	history := []session.Message{{Role: session.User, Content: "first"}}
	first := lineagePlan("test", "model", "ns", "system", "first")
	if err := ValidateCanonicalLineage(ctx, store, "thread", &first, "system", nil, nil, nil, history, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := RecordRequest(ctx, store, PromptScopeRef{PromptScopeID: "thread", RunID: "run-1", ThreadID: "thread", TurnID: "turn-1"}, 1, "test", "model", CachePolicy{}, first); err != nil {
		t.Fatal(err)
	}
	invalid := lineagePlan("test", "model", "ns", "system", "first")
	invalid.CompactionGeneration = 1
	if err := ValidateCanonicalLineage(ctx, store, "thread", &invalid, "new system", nil, nil, nil, history, nil); !errors.Is(err, ErrContextPrefixDrift) {
		t.Fatalf("uncommitted generation error = %v, want ErrContextPrefixDrift", err)
	}
	valid := lineagePlan("test", "model", "ns", "system", "summary")
	valid.CompactionGeneration = 1
	valid.CompactionWindowID = "window-1"
	valid.CompactionEntryID = "compaction-1"
	if err := ValidateCanonicalLineage(ctx, store, "thread", &valid, "new system", nil, nil, nil, []session.Message{{Role: session.System, Kind: session.MessageKindCompactionSummary, Content: "summary"}}, nil); err != nil {
		t.Fatalf("committed compaction generation rejected: %v", err)
	}
	if !valid.CanonicalLineageReset {
		t.Fatal("new compaction generation did not fence provider continuation state")
	}
}

func TestValidateCanonicalLineageMigratesLegacyProjection(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	if err := store.AppendProviderRequest(ctx, ProviderRequestRecord{
		ID: "legacy", PromptScopeID: "thread", RunID: "run-legacy", Step: 1,
		Provider: "test", Model: "model", SegmentIDs: []string{"system-old", "message-old"}, CreatedAt: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	exact := lineagePlan("test", "model", "ns", "system-old", "message-old", "message-new")
	if err := ValidateCanonicalLineage(ctx, store, "thread", &exact, "system", nil, nil, nil, []session.Message{{Role: session.User, Content: "hello"}}, nil); !errors.Is(err, ErrContextLineageMigrationNeeded) {
		t.Fatalf("legacy drift error = %v, want migration", err)
	}
}

func TestValidateCanonicalLineageResetsExactV2ProjectionWithoutCompaction(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	legacyHistory := []session.Message{
		{Role: session.User, Content: "hello"},
		{Role: session.User, Content: "Continue working."},
	}
	if err := store.AppendProviderRequest(ctx, ProviderRequestRecord{
		ID: "v3", PromptScopeID: "thread", RunID: "run-v3", Step: 1,
		Provider: "test", Model: "model", SegmentIDs: []string{"system-v3", "message-1", "message-control"},
		CanonicalMessageCount:      len(legacyHistory),
		CanonicalHistoryPrefixHash: HashStrings(canonicalMessageHash(legacyHistory[0]), canonicalMessageHash(legacyHistory[1])),
		ContextProjectionRevision:  contextProjectionV2,
		CreatedAt:                  time.Now(),
	}); err != nil {
		t.Fatal(err)
	}

	currentHistory := legacyHistory[:1]
	first := lineagePlan("test", "model", "ns", "system-v4", "message-1")
	if err := ValidateCanonicalLineage(ctx, store, "thread", &first, "system", nil, nil, nil, currentHistory, nil); err != nil {
		t.Fatalf("exact v2 to v4 projection reset failed: %v", err)
	}
	if !first.CanonicalLineageReset || first.CompactionGeneration != 0 {
		t.Fatalf("projection reset=%v generation=%d", first.CanonicalLineageReset, first.CompactionGeneration)
	}
	if _, err := RecordRequest(ctx, store, PromptScopeRef{
		PromptScopeID: "thread", RunID: "run-v4", ThreadID: "thread", TurnID: "turn-v4",
	}, 1, "test", "model", CachePolicy{}, first); err != nil {
		t.Fatal(err)
	}

	appendedHistory := append(append([]session.Message(nil), currentHistory...), session.Message{Role: session.User, Content: "next"})
	second := lineagePlan("test", "model", "ns", "system-v4", "message-1", "message-2")
	if err := ValidateCanonicalLineage(ctx, store, "thread", &second, "system", nil, nil, nil, appendedHistory, nil); err != nil {
		t.Fatalf("append after projection reset failed: %v", err)
	}
	if second.CanonicalLineageReset {
		t.Fatal("current projection reset more than once")
	}
}

func TestValidateCanonicalLineageResetsExactV3ProjectionWithoutCompaction(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	if err := store.AppendProviderRequest(ctx, ProviderRequestRecord{
		ID: "v3", PromptScopeID: "thread", RunID: "run-v3", Step: 1,
		Provider: "test", Model: "model", ContextProjectionRevision: contextProjectionV3, CreatedAt: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	plan := lineagePlan("test", "model", "ns", "system", "message")
	if err := ValidateCanonicalLineage(ctx, store, "thread", &plan, "system", nil, nil, nil, []session.Message{{Role: session.User, Content: "hello"}}, nil); err != nil {
		t.Fatalf("exact v3 to v4 projection reset failed: %v", err)
	}
	if !plan.CanonicalLineageReset || plan.CompactionGeneration != 0 {
		t.Fatalf("projection reset=%v generation=%d", plan.CanonicalLineageReset, plan.CompactionGeneration)
	}
}

func TestValidateCanonicalLineageResetsExactV4ProjectionWithoutCompaction(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	if err := store.AppendProviderRequest(ctx, ProviderRequestRecord{
		ID: "v4", PromptScopeID: "thread", RunID: "run-v4", Step: 1,
		Provider: "test", Model: "model", ContextProjectionRevision: contextProjectionV4, CreatedAt: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	plan := lineagePlan("test", "model", "ns", "system", "message")
	if err := ValidateCanonicalLineage(ctx, store, "thread", &plan, "system", nil, nil, nil, []session.Message{{Role: session.User, Content: "hello", EntryID: "user"}}, nil); err != nil {
		t.Fatalf("exact v4 to v6 projection reset failed: %v", err)
	}
	if !plan.CanonicalLineageReset || plan.CompactionGeneration != 0 {
		t.Fatalf("projection reset=%v generation=%d", plan.CanonicalLineageReset, plan.CompactionGeneration)
	}
}

func TestValidateCanonicalLineageResetsExactV5ProjectionWithoutCompaction(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	if err := store.AppendProviderRequest(ctx, ProviderRequestRecord{
		ID: "v5", PromptScopeID: "thread", RunID: "run-v5", Step: 1,
		Provider: "test", Model: "model", ContextProjectionRevision: contextProjectionV5, CreatedAt: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	plan := lineagePlan("test", "model", "ns", "system", "message")
	if err := ValidateCanonicalLineage(ctx, store, "thread", &plan, "system", nil, nil, nil, []session.Message{{Role: session.User, Content: "hello", EntryID: "journal-user"}}, nil); err != nil {
		t.Fatalf("exact v5 to v6 projection reset failed: %v", err)
	}
	if !plan.CanonicalLineageReset || plan.CompactionGeneration != 0 {
		t.Fatalf("projection reset=%v generation=%d", plan.CanonicalLineageReset, plan.CompactionGeneration)
	}
}

func TestValidateCanonicalLineageResetsExactV6ProjectionWithoutCompaction(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	if err := store.AppendProviderRequest(ctx, ProviderRequestRecord{
		ID: "v6", PromptScopeID: "thread", RunID: "run-v6", Step: 1,
		Provider: "test", Model: "model", ContextProjectionRevision: contextProjectionV6, CreatedAt: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	plan := lineagePlan("test", "model", "ns", "system", "message")
	if err := ValidateCanonicalLineage(ctx, store, "thread", &plan, "system", nil, nil, nil, []session.Message{{Role: session.User, Content: "hello", EntryID: "journal-user"}}, nil); err != nil {
		t.Fatalf("exact v6 to v7 projection reset failed: %v", err)
	}
	if !plan.CanonicalLineageReset || plan.CompactionGeneration != 0 {
		t.Fatalf("projection reset=%v generation=%d", plan.CanonicalLineageReset, plan.CompactionGeneration)
	}
}

func TestValidateCanonicalLineageRejectsUnknownProjectionChange(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	if err := store.AppendProviderRequest(ctx, ProviderRequestRecord{
		ID: "unknown", PromptScopeID: "thread", RunID: "run-unknown", Step: 1,
		Provider: "test", Model: "model", ContextProjectionRevision: "provider-context.unknown", CreatedAt: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	plan := lineagePlan("test", "model", "ns", "system", "message")
	err := ValidateCanonicalLineage(ctx, store, "thread", &plan, "system", nil, nil, nil, []session.Message{{Role: session.User, Content: "hello"}}, nil)
	if !errors.Is(err, ErrContextPrefixDrift) {
		t.Fatalf("unknown projection error=%v, want ErrContextPrefixDrift", err)
	}
}

func lineagePlan(providerName, model, namespace string, segmentIDs ...string) RawPlan {
	return RawPlan{
		Version: Version, CacheNamespace: namespace, SegmentIDs: append([]string(nil), segmentIDs...),
		ContextProjectionRevision: ContextProjectionRevision,
		RenderLineageKey:          renderLineageKey(providerName, model, Version, namespace),
	}
}

func TestBuildPlanReusesPersistedSegmentsAcrossStores(t *testing.T) {
	root := t.TempDir()
	store := NewFileStore(root)
	now := time.Date(2026, 6, 2, 1, 2, 3, 0, time.UTC)
	toolset, newToolset, err := EnsureToolset(context.Background(), store, "thread", "run", "thread", "run", "openai", "model", []ToolDefinition{{Name: "read", Description: "Read"}}, nil, now)
	if err != nil {
		t.Fatal(err)
	}
	if !newToolset {
		t.Fatalf("first toolset should be new")
	}
	input := BuildInput{
		PromptScopeID:  "thread",
		RunID:          "run",
		ThreadID:       "thread",
		TurnID:         "run",
		Provider:       "openai",
		Model:          "model",
		SystemPrompt:   "system",
		History:        []session.Message{{Role: session.User, Content: "hello"}},
		Toolset:        toolset,
		CacheNamespace: "ns",
		Now:            now,
	}
	first, _, err := BuildPlan(context.Background(), store, input)
	if err != nil {
		t.Fatal(err)
	}
	secondStore := NewFileStore(root)
	second, _, err := BuildPlan(context.Background(), secondStore, input)
	if err != nil {
		t.Fatal(err)
	}
	if first.PrefixHash != second.PrefixHash || first.PayloadHash != second.PayloadHash {
		t.Fatalf("hashes changed across store reload: first=%#v second=%#v", first, second)
	}
	if second.NewSegments != 0 || second.ReusedSegments != len(second.Segments) {
		t.Fatalf("second plan did not reuse all segments: %#v", second)
	}
	if first.NewSegments != 2 || first.ReusedSegments != 1 {
		t.Fatalf("first plan should create message segments and reference persisted toolset: %#v", first)
	}
}

func TestBuildPlanAppendsNewSystemSegmentWhenPromptChanges(t *testing.T) {
	store := NewMemoryStore()
	now := time.Date(2026, 6, 2, 1, 2, 3, 0, time.UTC)
	toolset, _, err := EnsureToolset(context.Background(), store, "thread", "run", "thread", "run", "openai", "model", nil, nil, now)
	if err != nil {
		t.Fatal(err)
	}
	input := BuildInput{
		PromptScopeID: "thread",
		RunID:         "run",
		ThreadID:      "thread",
		TurnID:        "run",
		Provider:      "openai",
		Model:         "model",
		SystemPrompt:  "system v1",
		History:       []session.Message{{Role: session.User, Content: "hello"}},
		Toolset:       toolset,
		Now:           now,
	}
	first, _, err := BuildPlan(context.Background(), store, input)
	if err != nil {
		t.Fatal(err)
	}
	input.SystemPrompt = "system v2"
	second, messages, err := BuildPlan(context.Background(), store, input)
	if err != nil {
		t.Fatal(err)
	}
	if first.PrefixHash == second.PrefixHash {
		t.Fatalf("prefix hash did not change after system prompt changed")
	}
	if second.NewSegments != 1 {
		t.Fatalf("changed system prompt should append exactly one new segment: %#v", second)
	}
	if len(messages) == 0 || messages[0].Role != session.System || messages[0].Content != "system v2" {
		t.Fatalf("request messages did not use new system prompt: %#v", messages)
	}
	segments, err := store.Segments(context.Background(), "thread", "openai", "model")
	if err != nil {
		t.Fatal(err)
	}
	var sawV1, sawV2 bool
	for _, seg := range segments {
		if seg.Kind != SegmentSystem {
			continue
		}
		if seg.Message.Content == "system v1" {
			sawV1 = true
		}
		if seg.Message.Content == "system v2" {
			sawV2 = true
		}
	}
	if !sawV1 || !sawV2 {
		t.Fatalf("system prompt changes should append, not rewrite: %#v", segments)
	}
}

func TestRecordRequestStoresEngineInjectedRequestEstimateAndPressure(t *testing.T) {
	store := NewMemoryStore()
	now := time.Date(2026, 6, 2, 1, 2, 3, 0, time.UTC)
	toolset, _, err := EnsureToolset(context.Background(), store, "thread", "run", "thread", "run", "openai", "model", nil, nil, now)
	if err != nil {
		t.Fatal(err)
	}
	plan, _, err := BuildPlan(context.Background(), store, BuildInput{
		PromptScopeID: "thread",
		RunID:         "run",
		ThreadID:      "thread",
		TurnID:        "run",
		Provider:      "openai",
		Model:         "model",
		Toolset:       toolset,
		History:       []session.Message{{Role: session.User, Content: "hello"}},
		Now:           now,
	})
	if err != nil {
		t.Fatal(err)
	}
	if plan.RequestEstimate != (contextpolicy.RequestEstimate{}) {
		t.Fatalf("build plan should not estimate provider request tokens: %#v", plan.RequestEstimate)
	}
	if plan.ProjectedPressure != (contextpolicy.ContextPressure{}) {
		t.Fatalf("build plan should not derive projected pressure: %#v", plan.ProjectedPressure)
	}
	policy := contextpolicy.Policy{
		ContextWindowTokens:   1000000,
		MaxOutputTokens:       384000,
		ReservedOutputTokens:  4096,
		ReservedSummaryTokens: 20000,
	}
	plan.RequestEstimate = contextpolicy.RequestEstimate{
		EstimatedInputTokens: 1234,
		Source:               "request_estimator_test",
		Method:               contextpolicy.EstimateMethodProviderRenderedPayload,
		Confidence:           contextpolicy.EstimateConservative,
	}.Normalized(policy)
	plan.ProjectedPressure = contextpolicy.PressureFromProjectedRequest(plan.RequestEstimate, contextpolicy.RequestDeltaEstimate{}, policy)
	if _, err := RecordRequest(context.Background(), store, PromptScopeRef{PromptScopeID: "thread", RunID: "run", ThreadID: "thread", TurnID: "run"}, 1, "openai", "model", CachePolicy{}, plan); err != nil {
		t.Fatal(err)
	}
	requests, err := store.ProviderRequests(context.Background(), "thread")
	if err != nil {
		t.Fatal(err)
	}
	if len(requests) != 1 {
		t.Fatalf("provider requests = %d, want 1", len(requests))
	}
	if requests[0].RequestEstimate.EstimatedInputTokens != 1234 ||
		requests[0].RequestEstimate.Source != "request_estimator_test" ||
		requests[0].RequestEstimate.Method != contextpolicy.EstimateMethodProviderRenderedPayload {
		t.Fatalf("stored request estimate missing request estimate data: %#v", requests[0].RequestEstimate)
	}
	if requests[0].ProjectedPressure.ProjectedInputTokens != 1234 ||
		requests[0].ProjectedPressure.OutputHeadroomTokens != 384000 ||
		requests[0].ProjectedPressure.RequestSafeLimit != 616000 ||
		requests[0].ProjectedPressure.Source != contextpolicy.PressureSourceFullRequestEstimate ||
		requests[0].ProjectedPressure.EstimateMethod != contextpolicy.EstimateMethodProviderRenderedPayload {
		t.Fatalf("stored projected pressure missing budget fields: %#v", requests[0].ProjectedPressure)
	}
}

func TestLatestPressureAnchorAcrossMemoryAndFileStores(t *testing.T) {
	ctx := context.Background()
	type anchorStore interface {
		AppendProviderResponse(context.Context, ProviderResponseRecord) error
		LatestPressureAnchor(context.Context, string, string, string) (PressureAnchorState, bool, error)
	}
	for _, tc := range []struct {
		name  string
		store anchorStore
	}{
		{name: "memory", store: NewMemoryStore()},
		{name: "file", store: NewFileStore(t.TempDir())},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Date(2026, 6, 2, 1, 2, 3, 0, time.UTC)
			old := PressureAnchorState{
				PromptScopeID:      "thread",
				ThreadID:           "thread",
				Provider:           "openai",
				Model:              "model",
				RequestID:          "turn-1:req:1",
				LastMessageEntryID: "entry-1",
				WindowInputTokens:  100,
				EstimateSource:     "request_estimator_test",
				EstimateMethod:     contextpolicy.EstimateMethodProviderRenderedPayload,
				Confidence:         contextpolicy.EstimateConservative,
				CreatedAt:          now,
			}
			newer := old
			newer.RequestID = "turn-2:req:1"
			newer.LastMessageEntryID = "entry-2"
			newer.WindowInputTokens = 200
			newer.CreatedAt = now.Add(time.Minute)
			other := newer
			other.PromptScopeID = "other-thread"
			other.ThreadID = "other-thread"
			other.WindowInputTokens = 999
			other.CreatedAt = now.Add(2 * time.Minute)

			for _, resp := range []ProviderResponseRecord{
				{RequestID: "turn-1:req:1", PromptScopeID: "thread", RunID: "turn-1", ThreadID: "thread", TurnID: "turn-1", PressureAnchor: old},
				{RequestID: "turn-other:req:1", PromptScopeID: "other-thread", RunID: "turn-other", ThreadID: "other-thread", TurnID: "turn-other", PressureAnchor: other},
				{RequestID: "turn-2:req:1", PromptScopeID: "thread", RunID: "turn-2", ThreadID: "thread", TurnID: "turn-2", PressureAnchor: newer},
			} {
				if err := tc.store.AppendProviderResponse(ctx, resp); err != nil {
					t.Fatal(err)
				}
			}

			got, ok, err := tc.store.LatestPressureAnchor(ctx, "thread", "openai", "model")
			if err != nil {
				t.Fatal(err)
			}
			if !ok ||
				got.RequestID != "turn-2:req:1" ||
				got.WindowInputTokens != 200 ||
				got.LastMessageEntryID != "entry-2" ||
				got.EstimateSource != "request_estimator_test" ||
				got.EstimateMethod != contextpolicy.EstimateMethodProviderRenderedPayload {
				t.Fatalf("latest anchor = %#v ok=%v", got, ok)
			}
			if _, ok, err := tc.store.LatestPressureAnchor(ctx, "thread", "anthropic", "model"); err != nil || ok {
				t.Fatalf("mismatched provider anchor ok=%v err=%v", ok, err)
			}
		})
	}
}

func TestBuildPlanReusesSegmentsAcrossTurnsInSameThread(t *testing.T) {
	store := NewMemoryStore()
	now := time.Date(2026, 6, 2, 1, 2, 3, 0, time.UTC)
	toolset, _, err := EnsureToolset(context.Background(), store, "thread", "turn-1", "thread", "turn-1", "openai", "model", nil, nil, now)
	if err != nil {
		t.Fatal(err)
	}
	first, _, err := BuildPlan(context.Background(), store, BuildInput{
		PromptScopeID: "thread",
		RunID:         "turn-1",
		ThreadID:      "thread",
		TurnID:        "turn-1",
		Provider:      "openai",
		Model:         "model",
		History:       []session.Message{{Role: session.User, Content: "hello"}},
		Toolset:       toolset,
		Now:           now,
	})
	if err != nil {
		t.Fatal(err)
	}
	second, _, err := BuildPlan(context.Background(), store, BuildInput{
		PromptScopeID: "thread",
		RunID:         "turn-2",
		ThreadID:      "thread",
		TurnID:        "turn-2",
		Provider:      "openai",
		Model:         "model",
		History: []session.Message{
			{Role: session.User, Content: "hello"},
			{Role: session.Assistant, Content: "hi"},
		},
		Toolset: toolset,
		Now:     now,
	})
	if err != nil {
		t.Fatal(err)
	}
	if second.ReusedSegments < len(first.Segments) {
		t.Fatalf("second turn should reuse same thread ledger segments: first=%#v second=%#v", first, second)
	}
	if first.Segments[len(first.Segments)-1].PromptScopeID != "thread" ||
		first.Segments[len(first.Segments)-1].CreatedByRunID != "turn-1" ||
		first.Segments[len(first.Segments)-1].CreatedByTurnID != "turn-1" {
		t.Fatalf("message segment should be stored under stable prompt scope with creation identity: %#v", first.Segments)
	}
}

func TestFileStoreKeepsExactRawPrefixAcrossTurnsInSameThread(t *testing.T) {
	ctx := context.Background()
	store := NewFileStore(t.TempDir())
	now := time.Date(2026, 6, 2, 1, 2, 3, 0, time.UTC)
	toolset, _, err := EnsureToolset(ctx, store, "thread", "turn-1", "thread", "turn-1", "openai", "model", []ToolDefinition{{Name: "read"}}, nil, now)
	if err != nil {
		t.Fatal(err)
	}
	first, _, err := BuildPlan(ctx, store, BuildInput{
		PromptScopeID: "thread",
		RunID:         "turn-1",
		ThreadID:      "thread",
		TurnID:        "turn-1",
		Provider:      "openai",
		Model:         "model",
		History:       []session.Message{{Role: session.User, Content: "hello"}},
		Toolset:       toolset,
		Now:           now,
	})
	if err != nil {
		t.Fatal(err)
	}
	reloaded := NewFileStore(store.root)
	active, ok, err := reloaded.ActiveToolset(ctx, "thread", "openai", "model")
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatalf("active toolset missing after reload")
	}
	second, _, err := BuildPlan(ctx, reloaded, BuildInput{
		PromptScopeID: "thread",
		RunID:         "turn-2",
		ThreadID:      "thread",
		TurnID:        "turn-2",
		Provider:      "openai",
		Model:         "model",
		History: []session.Message{
			{Role: session.User, Content: "hello"},
			{Role: session.Assistant, Content: "hi"},
		},
		Toolset: active,
		Now:     now,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !equalStrings(first.SegmentIDs, second.SegmentIDs[:len(first.SegmentIDs)]) {
		t.Fatalf("segment id prefix changed: first=%#v second=%#v", first.SegmentIDs, second.SegmentIDs)
	}
	if !equalStrings(segmentRaws(first.Segments), segmentRaws(second.Segments[:len(first.Segments)])) {
		t.Fatalf("raw string prefix changed")
	}
	if second.NewSegments != 1 {
		t.Fatalf("second turn should append only new suffix: %#v", second)
	}
}

func TestPromptCacheDeletePromptScopesAcrossMemoryAndFileStores(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name  string
		store interface {
			Store
			Deleter
		}
	}{
		{name: "memory", store: NewMemoryStore()},
		{name: "file", store: NewFileStore(t.TempDir())},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Date(2026, 6, 4, 12, 30, 0, 0, time.UTC)
			if err := tc.store.AppendSegment(ctx, Segment{ID: "seg-1", PromptScopeID: "scope-1", CreatedByRunID: "run-1", CreatedByTurnID: "turn-1", ThreadID: "thread-1", Provider: "openai", Model: "model", Kind: SegmentSystem, Raw: "system", CreatedAt: now}); err != nil {
				t.Fatal(err)
			}
			if err := tc.store.AppendToolset(ctx, ToolsetSnapshot{ID: "toolset-1", PromptScopeID: "scope-1", CreatedByRunID: "run-1", CreatedByTurnID: "turn-1", ThreadID: "thread-1", Provider: "openai", Model: "model", Epoch: 1, CreatedAt: now}); err != nil {
				t.Fatal(err)
			}
			if err := tc.store.AppendProviderRequest(ctx, ProviderRequestRecord{ID: "run-1:req:1", PromptScopeID: "scope-1", RunID: "run-1", ThreadID: "thread-1", TurnID: "turn-1", Provider: "openai", Model: "model", CreatedAt: now}); err != nil {
				t.Fatal(err)
			}
			if err := tc.store.AppendProviderResponse(ctx, ProviderResponseRecord{RequestID: "run-1:req:1", PromptScopeID: "scope-1", RunID: "run-1", ThreadID: "thread-1", TurnID: "turn-1", ProviderResponseID: "resp-1", CreatedAt: now}); err != nil {
				t.Fatal(err)
			}
			if err := tc.store.AppendSegment(ctx, Segment{ID: "seg-2", PromptScopeID: "scope-2", CreatedByRunID: "run-2", CreatedByTurnID: "turn-2", ThreadID: "thread-2", Provider: "openai", Model: "model", Kind: SegmentUserMessage, Raw: "user", CreatedAt: now}); err != nil {
				t.Fatal(err)
			}
			if err := tc.store.DeletePromptScopes(ctx, "scope-1"); err != nil {
				t.Fatal(err)
			}
			if segments, err := tc.store.Segments(ctx, "scope-1", "openai", "model"); err != nil || len(segments) != 0 {
				t.Fatalf("deleted segments = %#v err=%v", segments, err)
			}
			if _, ok, err := tc.store.ActiveToolset(ctx, "scope-1", "openai", "model"); err != nil || ok {
				t.Fatalf("deleted toolset ok=%v err=%v", ok, err)
			}
			if requests, err := tc.store.ProviderRequests(ctx, "scope-1"); err != nil || len(requests) != 0 {
				t.Fatalf("deleted requests = %#v err=%v", requests, err)
			}
			if responses, err := tc.store.ProviderResponses(ctx, "scope-1"); err != nil || len(responses) != 0 {
				t.Fatalf("deleted responses = %#v err=%v", responses, err)
			}
			if segments, err := tc.store.Segments(ctx, "scope-2", "openai", "model"); err != nil || len(segments) != 1 {
				t.Fatalf("kept prompt scope segments = %#v err=%v", segments, err)
			}
		})
	}
}

func TestBuildPlanReusedRawSegmentCarriesCurrentEntryRef(t *testing.T) {
	store := NewMemoryStore()
	now := time.Date(2026, 6, 2, 1, 2, 3, 0, time.UTC)
	toolset, _, err := EnsureToolset(context.Background(), store, "thread", "turn-1", "thread", "turn-1", "openai", "model", nil, nil, now)
	if err != nil {
		t.Fatal(err)
	}
	first, _, err := BuildPlan(context.Background(), store, BuildInput{
		PromptScopeID: "thread",
		RunID:         "turn-1",
		ThreadID:      "thread",
		TurnID:        "turn-1",
		Provider:      "openai",
		Model:         "model",
		History:       []session.Message{{Role: session.User, Content: "same", EntryID: "entry-a", ParentEntryID: "parent-a"}},
		Toolset:       toolset,
		Now:           now,
	})
	if err != nil {
		t.Fatal(err)
	}
	second, _, err := BuildPlan(context.Background(), store, BuildInput{
		PromptScopeID: "thread",
		RunID:         "turn-2",
		ThreadID:      "thread",
		TurnID:        "turn-2",
		Provider:      "openai",
		Model:         "model",
		History:       []session.Message{{Role: session.User, Content: "same", EntryID: "entry-b", ParentEntryID: "parent-b"}},
		Toolset:       toolset,
		Now:           now,
	})
	if err != nil {
		t.Fatal(err)
	}
	firstUser := first.Segments[len(first.Segments)-1]
	secondUser := second.Segments[len(second.Segments)-1]
	if firstUser.ID != secondUser.ID || firstUser.Raw != secondUser.Raw {
		t.Fatalf("raw segment should be reused for identical provider payload: first=%#v second=%#v", firstUser, secondUser)
	}
	if secondUser.EntryID != "entry-b" || secondUser.ParentEntryID != "parent-b" {
		t.Fatalf("reused segment in current plan should carry current entry ref: %#v", secondUser)
	}
	stored, err := store.Segments(context.Background(), "thread", "openai", "model")
	if err != nil {
		t.Fatal(err)
	}
	if stored[len(stored)-1].EntryID != "entry-a" {
		t.Fatalf("stored immutable segment should not be rewritten: %#v", stored)
	}
}

func TestToolsetSnapshotFreezesInitialDefinitions(t *testing.T) {
	store := NewMemoryStore()
	first, _, err := EnsureToolset(context.Background(), store, "thread", "run", "thread", "run", "openai", "model", []ToolDefinition{
		{Name: "z", Description: "last"},
		{Name: "a", Description: "first"},
	}, nil, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	second, newToolset, err := EnsureToolset(context.Background(), store, "thread", "run", "thread", "run", "openai", "model", []ToolDefinition{
		{Name: "a", Description: "changed"},
		{Name: "new", Description: "new"},
	}, nil, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	if newToolset {
		t.Fatalf("second ensure should reuse active toolset")
	}
	if first.Fingerprint != second.Fingerprint || len(second.Tools) != 2 || second.Tools[0].Name != "a" || second.Tools[0].Description != "first" {
		t.Fatalf("toolset was not frozen: first=%#v second=%#v", first, second)
	}
	third, err := ActivateToolset(context.Background(), store, "thread", "run", "thread", "run", "openai", "model", []ToolDefinition{{Name: "new"}}, nil, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	if third.Epoch != 2 || third.Fingerprint == first.Fingerprint {
		t.Fatalf("explicit activation did not create a new epoch: %#v", third)
	}
}

func TestCanonicalSegmentHashIgnoresToolRegistrationOrder(t *testing.T) {
	a := NormalizeTools([]ToolDefinition{{Name: "z"}, {Name: "a"}})
	b := NormalizeTools([]ToolDefinition{{Name: "a"}, {Name: "z"}})
	rawA, err := CanonicalJSON(map[string]any{"tools": a})
	if err != nil {
		t.Fatal(err)
	}
	rawB, err := CanonicalJSON(map[string]any{"tools": b})
	if err != nil {
		t.Fatal(err)
	}
	if rawA != rawB || StableHash(rawA) != StableHash(rawB) {
		t.Fatalf("canonical tool raw/hash differs:\n%s\n%s", rawA, rawB)
	}
}

func TestEnsureToolsetRejectsInvalidToolDefinitions(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	cases := []struct {
		name   string
		tools  []ToolDefinition
		hosted []HostedToolDefinition
		want   string
	}{
		{name: "empty local name", tools: []ToolDefinition{{Name: ""}}, want: "name is required"},
		{name: "duplicate local", tools: []ToolDefinition{{Name: "read"}, {Name: " read "}}, want: "duplicate tool name"},
		{name: "reserved local", tools: []ToolDefinition{{Name: "ask_user"}}, want: "reserved"},
		{name: "empty hosted name", hosted: []HostedToolDefinition{{Type: "web_search"}}, want: "name is required"},
		{name: "empty hosted type", hosted: []HostedToolDefinition{{Name: "web_search"}}, want: "type is required"},
		{name: "duplicate hosted name", hosted: []HostedToolDefinition{{Name: "web_search", Type: "web_search"}, {Name: "web_search", Type: "search"}}, want: "duplicate hosted tool name"},
		{name: "local hosted conflict", tools: []ToolDefinition{{Name: "web_search"}}, hosted: []HostedToolDefinition{{Name: "web_search", Type: "web_search"}}, want: "both a local tool and a provider-hosted tool"},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			promptScopeID := "thread-" + strings.ReplaceAll(tt.name, " ", "-")
			runID := "run-" + strings.ReplaceAll(tt.name, " ", "-")
			_, _, err := EnsureToolset(ctx, store, promptScopeID, runID, promptScopeID, runID, "openai", "model", tt.tools, tt.hosted, time.Time{})
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("err = %v, want %q", err, tt.want)
			}
		})
	}
}

func TestNormalizeToolsCheckedAllowsEngineControlDefinitionsOnlyWhenMarked(t *testing.T) {
	_, err := NormalizeToolsChecked([]ToolDefinition{{Name: "ask_user"}}, ToolsetOptions{AllowControlTools: true})
	if err == nil || !strings.Contains(err.Error(), "reserved") {
		t.Fatalf("plain reserved control should fail: %v", err)
	}
	defs, err := NormalizeToolsChecked([]ToolDefinition{{Name: "ask_user", Annotations: map[string]any{"kind": "control"}}}, ToolsetOptions{AllowControlTools: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(defs) != 1 || defs[0].Name != "ask_user" {
		t.Fatalf("defs = %#v", defs)
	}
}

func TestConcurrentBuildPlanRecordRequestAcrossSessionsIsIsolated(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	run := func(runID, threadID, toolName, content string) {
		defer wg.Done()
		toolset, _, err := EnsureCurrentToolset(ctx, store, threadID, runID, threadID, runID, "openai", "model", []ToolDefinition{{Name: toolName}}, nil, time.Time{})
		if err != nil {
			errs <- err
			return
		}
		plan, _, err := BuildPlan(ctx, store, BuildInput{
			PromptScopeID: threadID,
			RunID:         runID,
			ThreadID:      threadID,
			TurnID:        runID,
			Provider:      "openai",
			Model:         "model",
			Toolset:       toolset,
			History:       []session.Message{{Role: session.User, Content: content}},
		})
		if err != nil {
			errs <- err
			return
		}
		if _, err := RecordRequest(ctx, store, PromptScopeRef{PromptScopeID: threadID, RunID: runID, ThreadID: threadID, TurnID: runID}, 1, "openai", "model", CachePolicy{}, plan); err != nil {
			errs <- err
			return
		}
	}
	wg.Add(2)
	go run("turn-a", "thread-a", "read_a", "message a")
	go run("turn-b", "thread-b", "read_b", "message b")
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, item := range []struct {
		runID    string
		threadID string
		toolName string
		content  string
	}{
		{"turn-a", "thread-a", "read_a", "message a"},
		{"turn-b", "thread-b", "read_b", "message b"},
	} {
		requests, err := store.ProviderRequests(ctx, item.threadID)
		if err != nil {
			t.Fatal(err)
		}
		if len(requests) != 1 || requests[0].ThreadID != item.threadID {
			t.Fatalf("%s requests = %#v", item.runID, requests)
		}
		segments, err := store.Segments(ctx, item.threadID, "openai", "model")
		if err != nil {
			t.Fatal(err)
		}
		var sawTool, sawMessage bool
		for _, seg := range segments {
			if strings.Contains(seg.Raw, item.toolName) {
				sawTool = true
			}
			if seg.Message.Content == item.content {
				sawMessage = true
			}
			if strings.Contains(seg.Raw, "read_a") && item.toolName != "read_a" || strings.Contains(seg.Raw, "read_b") && item.toolName != "read_b" {
				t.Fatalf("%s saw cross-session tool segment: %#v", item.threadID, seg)
			}
			if seg.Message.Content == "message a" && item.content != "message a" || seg.Message.Content == "message b" && item.content != "message b" {
				t.Fatalf("%s saw cross-session message segment: %#v", item.threadID, seg)
			}
		}
		if !sawTool || !sawMessage {
			t.Fatalf("%s missing own tool/message segments: %#v", item.threadID, segments)
		}
	}
	if _, _, err := EnsureCurrentToolset(ctx, store, "thread-c", "turn-c", "thread-c", "turn-c", "openai", "model", []ToolDefinition{{Name: "x"}, {Name: "x"}}, nil, time.Time{}); err == nil || !strings.Contains(err.Error(), "duplicate") {
		t.Fatalf("duplicate check regressed: %v", err)
	}
}

func TestHostedToolsAffectToolsetAndPayloadHash(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	now := time.Date(2026, 6, 2, 1, 2, 3, 0, time.UTC)
	tools := []ToolDefinition{{Name: "read"}}
	hostedA := []HostedToolDefinition{{Name: "web_search", Type: "web_search", Options: map[string]any{"limit": 3}}}
	hostedB := []HostedToolDefinition{{Name: "web_search", Type: "web_search", Options: map[string]any{"limit": 5}}}

	toolsetA, _, err := EnsureCurrentToolset(ctx, store, "thread", "turn-a", "thread", "turn-a", "openai", "model", tools, hostedA, now)
	if err != nil {
		t.Fatal(err)
	}
	planA, _, err := BuildPlan(ctx, store, BuildInput{PromptScopeID: "thread", RunID: "turn-a", ThreadID: "thread", TurnID: "turn-a", Provider: "openai", Model: "model", Toolset: toolsetA, HostedTools: hostedA, History: []session.Message{{Role: session.User, Content: "search"}}})
	if err != nil {
		t.Fatal(err)
	}
	toolsetB, changed, err := EnsureCurrentToolset(ctx, store, "thread", "turn-b", "thread", "turn-b", "openai", "model", tools, hostedB, now)
	if err != nil {
		t.Fatal(err)
	}
	if !changed || toolsetA.Fingerprint == toolsetB.Fingerprint {
		t.Fatalf("hosted tool change should rotate toolset: a=%#v b=%#v changed=%v", toolsetA, toolsetB, changed)
	}
	planB, _, err := BuildPlan(ctx, store, BuildInput{PromptScopeID: "thread", RunID: "turn-b", ThreadID: "thread", TurnID: "turn-b", Provider: "openai", Model: "model", Toolset: toolsetB, HostedTools: hostedB, History: []session.Message{{Role: session.User, Content: "search"}}})
	if err != nil {
		t.Fatal(err)
	}
	if planA.HostedToolsetHash == "" || planA.HostedToolsetHash == planB.HostedToolsetHash {
		t.Fatalf("hosted hash should differ: a=%#v b=%#v", planA, planB)
	}
	if planA.PayloadHash == planA.PrefixHash || planA.PayloadHash == planB.PayloadHash {
		t.Fatalf("payload hash should include hosted hash: a=%#v b=%#v", planA, planB)
	}
}

func TestCompactionSegmentKindAndWindowComeFromStructuredMessageKind(t *testing.T) {
	store := NewMemoryStore()
	toolset, _, err := EnsureToolset(context.Background(), store, "thread", "run", "thread", "run", "openai", "model", nil, nil, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	plan, _, err := BuildPlan(context.Background(), store, BuildInput{
		PromptScopeID: "thread",
		RunID:         "run",
		ThreadID:      "thread",
		TurnID:        "run",
		Provider:      "openai",
		Model:         "model",
		Toolset:       toolset,
		History: []session.Message{
			{Role: session.User, Content: "summary without magic words", Kind: session.MessageKindCompactionSummary, CompactionID: "c1", CompactionGeneration: 3, CompactionWindowID: "w3"},
			{Role: session.User, Content: "continue"},
			{Role: session.System, Content: "This content says compacted but is ordinary system context."},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if plan.CompactionGeneration != 3 || plan.CompactionWindowID != "w3" || plan.CompactionEntryID != "c1" {
		t.Fatalf("plan compaction window missing: %#v", plan)
	}
	var structured, heuristic bool
	for _, seg := range plan.Segments {
		if seg.Kind == SegmentCompaction && seg.Message.Content == "summary without magic words" && seg.CompactionWindowID == "w3" {
			structured = true
		}
		if seg.Kind == SegmentCompaction && strings.Contains(seg.Message.Content, "compacted but is ordinary") {
			heuristic = true
		}
	}
	if !structured || heuristic {
		t.Fatalf("compaction kind should be structured only: %#v", plan.Segments)
	}
}

func TestActiveCompactionWindowUsesLatestStructuredSummary(t *testing.T) {
	store := NewMemoryStore()
	toolset, _, err := EnsureToolset(context.Background(), store, "thread", "run", "thread", "run", "openai", "model", nil, nil, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	plan, _, err := BuildPlan(context.Background(), store, BuildInput{
		PromptScopeID: "thread",
		RunID:         "run",
		ThreadID:      "thread",
		TurnID:        "run",
		Provider:      "openai",
		Model:         "model",
		Toolset:       toolset,
		History: []session.Message{
			{Role: session.Assistant, Content: "old summary", Kind: session.MessageKindCompactionSummary, CompactionID: "c1", CompactionGeneration: 1, CompactionWindowID: "w1"},
			{Role: session.User, Content: "middle"},
			{Role: session.User, Content: "new summary", Kind: session.MessageKindCompactionSummary, CompactionID: "c2", CompactionGeneration: 2, CompactionWindowID: "w2"},
			{Role: session.User, Content: "continue"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if plan.CompactionGeneration != 2 || plan.CompactionWindowID != "w2" || plan.CompactionEntryID != "c2" {
		t.Fatalf("plan should use latest compaction window: %#v", plan)
	}
}

func TestActiveCompactionWindowUsesUserCheckpointSummary(t *testing.T) {
	store := NewMemoryStore()
	toolset, _, err := EnsureToolset(context.Background(), store, "thread", "run", "thread", "run", "openai", "model", nil, nil, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	plan, _, err := BuildPlan(context.Background(), store, BuildInput{
		PromptScopeID: "thread",
		RunID:         "run",
		ThreadID:      "thread",
		TurnID:        "run",
		Provider:      "openai",
		Model:         "model",
		Toolset:       toolset,
		History: []session.Message{
			{Role: session.User, Content: "checkpoint summary", Kind: session.MessageKindCompactionSummary, CompactionID: "c1", CompactionGeneration: 4, CompactionWindowID: "w4"},
			{Role: session.User, Content: "tail user"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if plan.CompactionGeneration != 4 || plan.CompactionWindowID != "w4" || plan.CompactionEntryID != "c1" {
		t.Fatalf("plan should find compaction window from user checkpoint: %#v", plan)
	}
}

func TestReusedCompactionSegmentRefreshesWindowMetadata(t *testing.T) {
	store := NewMemoryStore()
	now := time.Date(2026, 6, 2, 1, 2, 3, 0, time.UTC)
	toolset, _, err := EnsureToolset(context.Background(), store, "thread", "run", "thread", "run", "openai", "model", nil, nil, now)
	if err != nil {
		t.Fatal(err)
	}
	input := BuildInput{
		PromptScopeID: "thread",
		RunID:         "run",
		ThreadID:      "thread",
		TurnID:        "run",
		Provider:      "openai",
		Model:         "model",
		Toolset:       toolset,
		History: []session.Message{
			{Role: session.User, Content: "summary", Kind: session.MessageKindCompactionSummary, CompactionID: "c1", CompactionGeneration: 1, CompactionWindowID: "w1"},
		},
	}
	first, _, err := BuildPlan(context.Background(), store, input)
	if err != nil {
		t.Fatal(err)
	}
	input.History = []session.Message{
		{Role: session.User, Content: "summary", Kind: session.MessageKindCompactionSummary, CompactionID: "c2", CompactionGeneration: 2, CompactionWindowID: "w2"},
	}
	second, _, err := BuildPlan(context.Background(), store, input)
	if err != nil {
		t.Fatal(err)
	}
	if first.Segments[len(first.Segments)-1].CompactionWindowID != "w1" {
		t.Fatalf("first plan window = %#v", first.Segments[len(first.Segments)-1])
	}
	if second.Segments[len(second.Segments)-1].CompactionWindowID != "w2" || second.Segments[len(second.Segments)-1].CompactionGeneration != 2 {
		t.Fatalf("reused segment metadata should refresh to latest window: %#v", second.Segments[len(second.Segments)-1])
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestRefreshTurnSurfacePreservesConfigurationAndHistoricalCheckpoints(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	initial := TurnSurfaceSnapshot{Provider: "original", Model: "model", ReasoningLevel: "medium", ReasoningBudgetTokens: 1024, SystemPrompt: "read only", Tools: []ToolDefinition{{Name: "read"}}, AdapterVersion: Version, StateCompatibilityKey: "original:model", CacheNamespace: "original"}
	first, _, err := ResolveTurnSurface(ctx, store, "thread", "turn", initial, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.AppendProviderRequest(ctx, ProviderRequestRecord{ID: "first", PromptScopeID: "thread", TurnID: "turn", TurnSurface: first}); err != nil {
		t.Fatal(err)
	}
	changed := initial
	changed.Provider, changed.Model, changed.ReasoningLevel, changed.CacheNamespace = "different", "different", "high", "different"
	changed.SystemPrompt, changed.Tools = "write enabled", []ToolDefinition{{Name: "write"}}
	for attempt := 0; attempt < 2; attempt++ {
		got, frozen, err := ResolveTurnSurface(ctx, store, "thread", "turn", changed, true)
		if err != nil || !frozen {
			t.Fatalf("resolve: %v %v", frozen, err)
		}
		if got.Provider != first.Provider || got.Model != first.Model || got.ReasoningLevel != first.ReasoningLevel || got.CacheNamespace != first.CacheNamespace || got.StateCompatibilityKey != first.StateCompatibilityKey {
			t.Fatalf("changed Turn configuration: %+v", got)
		}
		if got.SystemPrompt != changed.SystemPrompt || got.Tools[0].Name != "write" || got.Hash == first.Hash {
			t.Fatalf("stale tools: %+v", got)
		}
		if attempt == 0 {
			if err := store.AppendProviderRequest(ctx, ProviderRequestRecord{ID: "second", PromptScopeID: "thread", TurnID: "turn", TurnSurface: got}); err != nil {
				t.Fatal(err)
			}
		}
	}
	restored, _, err := ResolveTurnSurface(ctx, store, "thread", "turn", changed, false)
	if err != nil || restored.Hash != first.Hash {
		t.Fatalf("default surface drifted: %+v %v", restored, err)
	}
	requests, err := store.ProviderRequests(ctx, "thread")
	if err != nil || len(requests) != 2 || requests[0].TurnSurface.Hash != first.Hash {
		t.Fatalf("historical checkpoint changed: %+v %v", requests, err)
	}
}

func TestCanonicalProjectionV10UpgradePreservesRecordedFacts(t *testing.T) {
	store := NewMemoryStore()
	history := []session.Message{{Role: session.User, EntryID: "canonical-user", Content: "continue"}}
	old := lineagePlan("test", "model", "ns", "old-render")
	old.ContextProjectionRevision = contextProjectionV10
	if err := ValidateCanonicalLineage(t.Context(), store, "thread", &old, "system", nil, nil, nil, history, nil); err != nil {
		t.Fatal(err)
	}
	recorded, err := RecordRequest(t.Context(), store, PromptScopeRef{PromptScopeID: "thread", RunID: "old"}, 1, "test", "model", CachePolicy{}, old)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.AppendProviderResponse(t.Context(), ProviderResponseRecord{RequestID: recorded.ID, PromptScopeID: "thread", ProviderResponseID: "native-old", InputTokens: 1234, OutputTokens: 19, UsageAvailable: true}); err != nil {
		t.Fatal(err)
	}
	beforeRequests, _ := store.ProviderRequests(t.Context(), "thread")
	beforeResponses, _ := store.ProviderResponses(t.Context(), "thread")
	before, err := json.Marshal([]any{beforeRequests, beforeResponses})
	if err != nil {
		t.Fatal(err)
	}
	next := lineagePlan("test", "model", "ns", "canonical-render")
	if err := ValidateCanonicalLineage(t.Context(), store, "thread", &next, "system", nil, nil, nil, history, nil); err != nil {
		t.Fatal(err)
	}
	if !next.CanonicalLineageReset || next.ContextProjectionRevision != ContextProjectionRevision {
		t.Fatal("v10 did not explicitly reset lineage")
	}
	if _, err := RecordRequest(t.Context(), store, PromptScopeRef{PromptScopeID: "thread", RunID: "new"}, 1, "test", "model", CachePolicy{}, next); err != nil {
		t.Fatal(err)
	}
	afterRequests, _ := store.ProviderRequests(t.Context(), "thread")
	afterResponses, _ := store.ProviderResponses(t.Context(), "thread")
	after, err := json.Marshal([]any{afterRequests[:len(beforeRequests)], afterResponses})
	if err != nil {
		t.Fatal(err)
	}
	if string(before) != string(after) {
		t.Fatal("projection upgrade rewrote recorded requests, responses or usage")
	}
	drift := lineagePlan("test", "model", "ns", "unexpected")
	if err := ValidateCanonicalLineage(t.Context(), store, "thread", &drift, "system", nil, nil, nil, history, nil); !errors.Is(err, ErrContextRenderLineageChanged) {
		t.Fatalf("post-upgrade drift accepted: %v", err)
	}
}
func TestCanonicalProjectionV11UpgradePreservesRecordedFacts(t *testing.T) {
	store := NewMemoryStore()
	history := []session.Message{{Role: session.User, EntryID: "canonical-user", Content: "continue"}}
	old := lineagePlan("test", "model", "ns", "old-render")
	old.ContextProjectionRevision = contextProjectionV11
	if err := ValidateCanonicalLineage(t.Context(), store, "thread", &old, "system", nil, nil, nil, history, nil); err != nil {
		t.Fatal(err)
	}
	recorded, err := RecordRequest(t.Context(), store, PromptScopeRef{PromptScopeID: "thread", RunID: "old"}, 1, "test", "model", CachePolicy{}, old)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.AppendProviderResponse(t.Context(), ProviderResponseRecord{RequestID: recorded.ID, PromptScopeID: "thread", ProviderResponseID: "native-old", InputTokens: 1234, OutputTokens: 19, UsageAvailable: true}); err != nil {
		t.Fatal(err)
	}
	beforeRequests, _ := store.ProviderRequests(t.Context(), "thread")
	beforeResponses, _ := store.ProviderResponses(t.Context(), "thread")
	before, err := json.Marshal([]any{beforeRequests, beforeResponses})
	if err != nil {
		t.Fatal(err)
	}
	next := lineagePlan("test", "model", "ns", "canonical-render")
	if err := ValidateCanonicalLineage(t.Context(), store, "thread", &next, "system", nil, nil, nil, history, nil); err != nil {
		t.Fatal(err)
	}
	if next.CanonicalLineageReset || next.ContextProjectionRevision != ContextProjectionRevision {
		t.Fatal("unchanged v11 history lost its canonical lineage")
	}
	if _, err := RecordRequest(t.Context(), store, PromptScopeRef{PromptScopeID: "thread", RunID: "new"}, 1, "test", "model", CachePolicy{}, next); err != nil {
		t.Fatal(err)
	}
	afterRequests, _ := store.ProviderRequests(t.Context(), "thread")
	afterResponses, _ := store.ProviderResponses(t.Context(), "thread")
	after, err := json.Marshal([]any{afterRequests[:len(beforeRequests)], afterResponses})
	if err != nil {
		t.Fatal(err)
	}
	if string(before) != string(after) {
		t.Fatal("projection upgrade rewrote recorded requests, responses or usage")
	}
	drift := lineagePlan("test", "model", "ns", "unexpected")
	if err := ValidateCanonicalLineage(t.Context(), store, "thread", &drift, "system", nil, nil, nil, history, nil); !errors.Is(err, ErrContextRenderLineageChanged) {
		t.Fatalf("post-upgrade drift accepted: %v", err)
	}
}

func TestSampleSurfaceRequiresExactDispatch(t *testing.T) {
	ctx := t.Context()
	ref := PromptScopeRef{ThreadID: "t", PromptScopeID: "t", RunID: "r", TurnID: "turn"}
	history := []session.Message{{Role: session.User, Kind: session.MessageKindCompactionSummary, Content: "summary", CompactionGeneration: 1}, {Role: session.Assistant, Content: "answer"}}
	surface, err := normalizeTurnSurface(TurnSurfaceSnapshot{Provider: "p", Model: "m", StateCompatibilityKey: "route", AdapterVersion: Version, CacheNamespace: "scope", SystemPrompt: "latest", ReasoningLevel: "low", Tools: []ToolDefinition{{Name: "read"}}})
	if err != nil {
		t.Fatal(err)
	}
	record := ProviderRequestRecord{ThreadID: "t", PromptScopeID: "t", TurnID: "turn", RunID: "r", Provider: "p", Model: "m", TurnSurface: surface, CacheNamespace: "scope", ContextProjectionRevision: ContextProjectionRevision, CanonicalMessageCount: 1, CanonicalHistoryPrefixHash: HashStrings(canonicalMessageHash(history[0]))}
	for name, change := range map[string]func(*ProviderRequestRecord){
		"match":     func(*ProviderRequestRecord) {},
		"turn":      func(r *ProviderRequestRecord) { r.TurnID = "other" },
		"run":       func(r *ProviderRequestRecord) { r.RunID = "other" },
		"ephemeral": func(r *ProviderRequestRecord) { r.HasEphemeralOverlay = true },
		"disabled":  func(r *ProviderRequestRecord) { r.CacheRetention = RetentionNone },
		"model":     func(r *ProviderRequestRecord) { r.Model = "other" },
		"history":   func(r *ProviderRequestRecord) { r.CanonicalHistoryPrefixHash = "other" },
		"corrupt":   func(r *ProviderRequestRecord) { r.TurnSurface.SystemPrompt = "changed" },
	} {
		t.Run(name, func(t *testing.T) {
			store := NewMemoryStore()
			if err := store.AppendProviderRequest(ctx, record); err != nil {
				t.Fatal(err)
			}
			last := record
			change(&last)
			if err := store.AppendProviderRequest(ctx, last); err != nil {
				t.Fatal(err)
			}
			got, ok, err := SampleSurface(ctx, store, ref, "p", "m", "route", history)
			if name == "corrupt" {
				if !errors.Is(err, ErrTurnSurfaceDrift) {
					t.Fatalf("expected drift, got %v", err)
				}
				return
			}
			if err != nil || ok != (name == "match") || ok && (got.SystemPrompt != "latest" || got.ReasoningLevel != "low") {
				t.Fatalf("matched=%v err=%v", ok, err)
			}
		})
	}
}

func TestCanonicalLayoutMatchesPublishedMaps(t *testing.T) {
	message := session.Message{Role: session.Assistant, Content: "<test> & 山", ToolCallID: "call", ToolName: "file", ToolArgs: `{"p":1}`, Reasoning: "r", Attachments: []session.MessageAttachment{{ResourceRef: "ref"}}, CompactionID: "a", CompactionWindowID: "b", CompactionGeneration: 7}
	want := StableHash(mustCanonical(map[string]any{
		"role":                  message.Role,
		"content":               message.Content,
		"attachments":           message.Attachments,
		"references":            message.References,
		"reasoning":             message.Reasoning,
		"tool_call_id":          message.ToolCallID,
		"tool_name":             message.ToolName,
		"tool_args":             message.ToolArgs,
		"tool_result":           message.ToolResult,
		"kind":                  message.Kind,
		"compaction_id":         message.CompactionID,
		"compaction_generation": message.CompactionGeneration,
		"compaction_window_id":  message.CompactionWindowID,
	}))
	if canonicalMessageHash(message) != want {
		t.Fatal("changed canonical lineage")
	}
	kind := kindForMessage(message)
	seg, err := newMessageSegment(BuildInput{}, kind, message, 1)
	if err != nil {
		t.Fatal(err)
	}
	snap := seg.Message
	raw := mustCanonical(map[string]any{
		"kind":         kind,
		"role":         snap.Role,
		"content":      snap.Content,
		"attachments":  snap.Attachments,
		"reasoning":    snap.Reasoning,
		"tool_call_id": snap.ToolCallID,
		"tool_name":    snap.ToolName,
		"tool_args":    snap.ToolArgs,
		"message_kind": snap.Kind,
	})
	if seg.Raw != raw || seg.Fingerprint != StableHash(raw) {
		t.Fatal("changed segment encoding")
	}
}
