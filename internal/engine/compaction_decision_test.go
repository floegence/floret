package engine

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/floegence/floret/v7/internal/event"
	"github.com/floegence/floret/v7/internal/provider"
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/session/compaction"
	"github.com/floegence/floret/v7/internal/session/contextpolicy"
	"github.com/floegence/floret/v7/observation"
)

type decisionFailingCompactor struct{ err error }

func (c decisionFailingCompactor) Compact(context.Context, CompactionRequest) (compaction.Result, []session.Message, error) {
	return compaction.Result{}, nil, c.err
}

func TestCompactionFailureAndCancellationKeepTriggerEvidence(t *testing.T) {
	for _, cause := range []error{errors.New("summary unavailable"), context.Canceled} {
		t.Run(cause.Error(), func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if errors.Is(cause, context.Canceled) {
				cancel()
			}
			rec := &event.Recorder{}
			e := &Engine{sink: rec, compactor: decisionFailingCompactor{cause}}
			policy := contextpolicy.Policy{ContextWindowTokens: 1000, ReservedOutputTokens: 100}
			request := provider.Request{Provider: "test", Model: "model", ContextPolicy: policy, RequestEstimate: contextpolicy.RequestEstimate{EstimatedInputTokens: 1000, Source: "fixture", Method: contextpolicy.EstimateMethodProviderRenderedPayload}}
			request.RawPlan.PayloadHash = "frozen"
			request.ContextPressure = contextpolicy.PressureFromProjectedRequest(request.RequestEstimate, contextpolicy.RequestDeltaEstimate{}, policy)
			candidate := compactionRequestSnapshot(request, nil)
			_, _, _, err := e.runCompaction(ctx, Options{RunID: "run", ThreadID: "thread", TurnID: "turn", Model: "model", ContextPolicy: policy}, 1, []session.Message{{Role: session.User, Content: "old"}, {Role: session.Assistant, Content: "answer"}, {Role: session.User, Content: "new"}}, NewContextPressureTracker("scope"), 1, false, compaction.TriggerPreRequest, compaction.ReasonThreshold, contextpolicy.Usage{InputTokens: 1000}, nil, request.ContextPressure, ManualCompactionRequest{}, candidate, ContextCompactDebugNextActionProviderRequest)
			if !errors.Is(err, cause) {
				t.Fatalf("err=%v", err)
			}
			var terminal map[string]any
			for _, ev := range rec.Events {
				if ev.Type == event.ContextCompact {
					terminal = ev.Metadata.(map[string]any)
				}
			}
			d, ok := terminal["decision"].(*observation.CompactionDecision)
			if !ok || d.Before == nil || d.Before.PayloadFingerprint != "frozen" || d.After != nil {
				t.Fatalf("lost evidence=%+v", terminal)
			}
			want := "failed"
			if errors.Is(cause, context.Canceled) {
				want = "cancelled"
			}
			if terminal["phase"] != want {
				t.Fatalf("terminal=%+v", terminal)
			}
		})
	}
}

func TestCompactionTimeoutIsFailureForEveryTrigger(t *testing.T) {
	now := time.Now()
	timeout := &provider.RequestTimeoutError{Details: provider.RequestTimeoutDetails{Stage: "output_idle", StartedAt: now, TimedOutAt: now}}
	for _, trigger := range []compaction.Trigger{compaction.TriggerManual, compaction.TriggerPreRequest, compaction.TriggerOverflow} {
		t.Run(string(trigger), func(t *testing.T) {
			rec := &event.Recorder{}
			e := &Engine{sink: rec, compactor: decisionFailingCompactor{withFailureOrigin(timeout, FailureOriginProvider)}}
			policy := contextpolicy.Policy{ContextWindowTokens: 1000, ReservedOutputTokens: 100, CompactedContextTargetTokens: 100}
			_, _, _, err := e.runCompaction(t.Context(), Options{RunID: "run", ThreadID: "thread", TurnID: "turn", ContextPolicy: policy}, 1,
				[]session.Message{{Role: session.User, Content: "old"}, {Role: session.Assistant, Content: "answer"}, {Role: session.User, Content: "new"}},
				NewContextPressureTracker("scope"), 1, false, trigger, compaction.ReasonThreshold, contextpolicy.Usage{InputTokens: 1000}, nil,
				contextpolicy.ContextPressure{}, ManualCompactionRequest{}, nil, ContextCompactDebugNextActionFailTurn)
			if !errors.Is(err, timeout) {
				t.Fatalf("lost timeout: %v", err)
			}
			terminal := ""
			for _, ev := range rec.Events {
				if ev.Type == event.ContextCompact {
					terminal, _ = ev.Metadata.(map[string]any)["phase"].(string)
				}
				if ev.Type == event.ContextCompactDebug && ev.Metadata.(map[string]any)["status"] == "cancelled" {
					t.Fatal("timeout debug classified as cancelled")
				}
			}
			if terminal != "failed" {
				t.Fatalf("terminal=%s, want failed", terminal)
			}
		})
	}
}

func TestHostedConflictReportsFailureAtBothPressureLevels(t *testing.T) {
	for _, hard := range []bool{false, true} {
		cause := provider.ErrCompactionHostedToolsConflict
		rec := &event.Recorder{}
		e := &Engine{sink: rec, compactor: decisionFailingCompactor{cause}}
		policy := contextpolicy.Policy{ContextWindowTokens: 1000, ReservedOutputTokens: 100}
		opts := Options{RunID: "run", ThreadID: "thread", TurnID: "turn", Model: "model", ContextPolicy: policy}
		history := []session.Message{{Role: session.User, Content: "old"}, {Role: session.Assistant, Content: "answer"}, {Role: session.User, Content: "new"}}
		pressure := contextpolicy.ContextPressure{CompactionNeeded: true, HardLimitExceeded: hard}
		_, _, _, err := e.runCompaction(t.Context(), opts, 1, history, NewContextPressureTracker("scope"), 1, false, compaction.TriggerPreRequest, compaction.ReasonThreshold, contextpolicy.Usage{InputTokens: 900}, nil, pressure, ManualCompactionRequest{}, compactionRequestSnapshot(provider.Request{ContextPolicy: policy}, nil), ContextCompactDebugNextActionProviderRequest)
		failures := 0
		for _, ev := range rec.Events {
			if ev.Type == event.ContextCompact && ev.Metadata.(map[string]any)["phase"] == "failed" && ev.Err == cause.Error() {
				failures++
			}
		}
		if !errors.Is(err, cause) || errors.Is(err, ErrCompactionNoop) || failures != 1 {
			t.Fatalf("hard=%t conflict=%v", hard, err)
		}
	}
}

func TestHostedConflictDefersOnlySameOptionalSurface(t *testing.T) {
	wire := &headroomProvider{count: 117000, measured: 117000}
	rec := &event.Recorder{}
	opts := Options{Model: "fixture", ProviderName: "fixture", RunID: "run", ThreadID: "thread", TurnID: "turn", ContextPolicy: contextpolicy.Policy{ContextWindowTokens: 128000, ModelMaxOutputTokens: 64000}, HostedToolDefinitions: []provider.HostedToolDefinition{{Name: "web_search", Type: "web_search"}}}
	e, err := New(Config{Provider: wire, Options: opts})
	if err != nil {
		t.Fatal(err)
	}
	e.sink = rec
	e.compactor = decisionFailingCompactor{provider.ErrCompactionHostedToolsConflict}
	tracker := NewContextPressureTracker(e.options.PromptScopeID)
	history := []session.Message{{Role: session.User, EntryID: "old", Content: "old"}, {Role: session.Assistant, EntryID: "answer", Content: "answer"}, {Role: session.User, EntryID: "new", Content: "new"}}
	for step := 1; step <= 2; step++ {
		history[2].Content += " continued"
		req, _, installed, err := e.prepareOrdinaryRequest(t.Context(), e.options, step, history, tracker, nil, nil)
		if err != nil || installed || !req.ContextPressure.CompactionNeeded || req.ContextPressure.HardLimitExceeded || len(req.HostedTools) != 1 || tracker.hostedConflict == "" {
			t.Fatalf("step %d: pressure=%+v, failure=%v conflict=%q", step, req.ContextPressure, err, tracker.hostedConflict)
		}
		changed := req
		changed.RawPlan.HostedToolsetHash = "different"
		if hostedConflictIdentity(changed) == tracker.hostedConflict {
			t.Fatal("new declaration retained a conflict")
		}
		if err := closePreparedRequest(req); err != nil {
			t.Fatal(err)
		}
	}
	failures := 0
	for _, ev := range rec.Events {
		if ev.Type == event.ContextCompact && ev.Metadata.(map[string]any)["phase"] == "failed" {
			failures++
		}
	}
	if failures != 1 {
		t.Fatalf("reported %d conflicts", failures)
	}
	wire.count, wire.measured = 128000, 128000
	if _, _, _, err = e.prepareOrdinaryRequest(t.Context(), e.options, 3, history, tracker, nil, nil); !errors.Is(err, provider.ErrCompactionHostedToolsConflict) {
		t.Fatalf("hard limit bypassed: %v", err)
	}
}
