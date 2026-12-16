package runtime

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/floegence/floret/v7/florettest"
	"github.com/floegence/floret/v7/observation"
	"github.com/floegence/floret/v7/provider"
)

type compactGateway struct {
	*outputBudgetGateway
	summaries chan provider.Request
}

func (g *compactGateway) PrepareCompaction(ctx context.Context, req provider.Request, consumed, fragmented []provider.Message) (provider.PreparedRequest, error) {
	g.summaries <- req
	return g.Prepare(ctx, req)
}

func TestHostedCompactionUsesExplicitPreparer(t *testing.T) {
	for _, enabled := range []bool{true, false} {
		t.Run(map[bool]string{true: "declared", false: "legacy"}[enabled], func(t *testing.T) {
			seed := compactionTestStep("confirmed")
			seed.Events[1].ResponseState.ReusePolicy = provider.StateReuseCanonicalHistory
			scripted := florettest.NewScriptedGateway(provider.Identity{Provider: "test", Model: "compact", StateCompatibilityKey: "test:compact"}, provider.Capabilities{Reasoning: provider.ReasoningUnsupported}, seed, seed, seed, compactionTestStep("Preserve CERULEAN-739 and /work/first."))
			wire := &compactGateway{outputBudgetGateway: &outputBudgetGateway{ScriptedGateway: scripted, tokens: 1200}, summaries: make(chan provider.Request, 8)}
			var gateway provider.Gateway = wire
			if !enabled {
				gateway = wire.outputBudgetGateway
			}
			recorder := &calibrationRecorder{}
			agent := compactionTestAgent(t, gateway, WithAgentEventSink(recorder), WithAgentHostedTools(provider.HostedToolDefinition{Name: "web_search", Type: "web_search"}))
			_, service := testThreadServiceWithAgent(t, agent)
			created, err := service.Create(t.Context(), CreateThreadInput{RequestKey: "create"})
			if err != nil {
				t.Fatal(err)
			}
			seedCompactionHistory(t, service, created.ThreadID)
			admission, err := service.(ThreadContextCompactor).CompactContext(t.Context(), CompactContextInput{ThreadID: created.ThreadID, RequestKey: "compact"})
			if err != nil {
				t.Fatal(err)
			}
			done := waitThreadView(t, service, created.ThreadID, func(v ThreadView) bool {
				return v.TurnID == admission.TurnID && v.Activity == ThreadActivityIdle && v.LastOutcome != nil
			})
			requests := scripted.Requests()
			if done.Failure != nil || len(requests) != 4 {
				t.Fatalf("requests=%d failure=%+v", len(requests), done.Failure)
			}
			ordinary, summary := requests[2], requests[3]
			recorder.mu.Lock()
			events := append([]Event(nil), recorder.events...)
			recorder.mu.Unlock()
			measured, finished := 0, 0
			for _, ev := range events {
				if ev.CompactionDebug == nil || ev.CompactionDebug.Stage != observation.CompactionDebugStageSummaryProgress {
					continue
				}
				if ev.CompactionDebug.SummaryBatch != 1 || ev.CompactionDebug.SummaryAttempt != 1 {
					t.Fatal("summary event attributed to another batch")
				}
				switch ev.CompactionDebug.SummaryPhase {
				case "measured":
					measured++
					if ev.Metadata["summary_count_source"] != "prepared_estimate" || ev.Metadata["summary_input_tokens"] != int64(1200) || ev.Metadata["summary_offered_hosted_tools"] != len(summary.HostedTools) || ev.Metadata["summary_tool_execution_allowed"] != false {
						t.Fatalf("invalid preparation evidence: %+v", ev.Metadata)
					}
				case "stream_finished":
					finished++
					if ev.Metadata["summary_cache_read_reported"] != false || ev.Metadata["summary_first_text_ms"] == nil || ev.Metadata["summary_last_text_ms"] == nil || ev.Metadata["summary_stream_ms"] == nil {
						t.Fatalf("invalid stream evidence: %+v", ev.Metadata)
					}
				}
			}
			if measured != 1 || finished != 1 {
				t.Fatalf("measured %d, finished %d", measured, finished)
			}
			if summary.ReusePolicy == nil || summary.ReusePolicy.PreferContinuation || len(ordinary.HostedTools) != 1 || len(summary.Messages) < 3 || !strings.Contains(summary.Messages[len(summary.Messages)-1].Text, "Summarize only") {
				t.Fatalf("invalid summary: tools %d, messages %d", len(summary.HostedTools), len(summary.Messages))
			}
			if enabled {
				if len(wire.summaries) != 1 || !reflect.DeepEqual(summary.HostedTools, ordinary.HostedTools) || !reflect.DeepEqual(summary.Tools, ordinary.Tools) || summary.PreviousState == nil {
					t.Fatalf("summary lost frozen surface: prepared=%d hosted=%d local=%d previous=%v", len(wire.summaries), len(summary.HostedTools), len(summary.Tools), summary.PreviousState != nil)
				}
			} else if len(summary.HostedTools)+len(summary.Tools) != 0 || summary.PreviousState != nil {
				t.Fatal("legacy preparer received executable declarations or native state")
			}
			if summary.PromptScopeID != ordinary.PromptScopeID || !reflect.DeepEqual(ordinary.Messages[:2], summary.Messages[:2]) {
				t.Fatal("ordinary and summary prefix diverged")
			}
		})
	}
}

func TestBackgroundCompactionRequiresExplicitOptIn(t *testing.T) {
	wire := florettest.NewScriptedGateway(provider.Identity{Provider: "test", Model: "compact", StateCompatibilityKey: "test:compact"}, provider.Capabilities{Reasoning: provider.ReasoningUnsupported})
	if compactionTestAgent(t, wire).backgroundCompaction || !compactionTestAgent(t, wire, WithAgentBackgroundCompaction()).backgroundCompaction {
		t.Fatal("background compaction must be explicitly enabled")
	}
}

func TestCompactionProgressRejectsLateAttempts(t *testing.T) {
	now := time.Now()
	current := &ThreadRunProgress{
		Phase: ThreadRunPhasePreparing,
		Compaction: &CompactionProgress{
			OperationID: "active", Batch: 2, Attempt: 4, Generation: 1,
			Phase: "waiting", StartedAt: now, UpdatedAt: now,
		},
	}
	debug := &observation.CompactionDebugEvent{
		OperationID: "active", Stage: observation.CompactionDebugStageSummaryProgress,
		CompactionConvergenceAttempt: 1, SummaryPhase: "generating", SummaryBatch: 2, SummaryAttempt: 4,
	}
	event := Event{CompactionDebug: debug, Timestamp: now.Add(time.Second), Metadata: map[string]any{"summary_first_text_ms": int64(720)}}
	next, changed := compactionRunProgress(current, event)
	if !changed || next.Compaction.FirstTextMS != 720 || next.Compaction.Phase != "generating" || current.Compaction.Phase != "waiting" || next.Compaction.StartedAt != now {
		t.Fatal("lost or mutated active progress")
	}
	for _, change := range []func(*Event){
		func(ev *Event) { ev.CompactionDebug.SummaryAttempt-- },
		func(ev *Event) { ev.CompactionDebug.SummaryBatch-- },
		func(ev *Event) { ev.CompactionDebug.SummaryPhase = "unknown" },
		func(ev *Event) { ev.CompactionDebug.SummaryPhase = "waiting" },
		func(ev *Event) { ev.Timestamp = now.Add(-time.Second) },
		func(ev *Event) { ev.CompactionDebug.OperationID = "old" },
	} {
		late := event
		copy := *debug
		late.CompactionDebug = &copy
		change(&late)
		if _, changed := compactionRunProgress(next, late); changed {
			t.Fatal("accepted stale progress")
		}
	}
	debug.SummaryPhase = "retrying"
	event.Metadata = map[string]any{"summary_retry_reason": "stream_interrupted"}
	if next, changed = compactionRunProgress(next, event); !changed || next.Compaction.Retries != 1 || next.Compaction.RetryReason != "stream_interrupted" {
		t.Fatal("missing current retry diagnostics")
	}
	debug.SummaryPhase, debug.SummaryAttempt = "requesting", 5
	if next, changed = compactionRunProgress(next, event); !changed || next.Compaction.FirstTextMS != 0 || next.Compaction.Retries != 1 || next.Compaction.Phase != "requesting" {
		t.Fatal("rejected a new attempt")
	}
	debug.Stage = observation.CompactionDebugStageRequestRebuildStart
	if next, changed = compactionRunProgress(next, event); !changed || next.Compaction.Phase != "validating" {
		t.Fatal("missed validation")
	}
	debug.Stage = observation.CompactionDebugStageSummaryProgress
	debug.CompactionConvergenceAttempt, debug.SummaryBatch, debug.SummaryAttempt = 2, 1, 1
	if next, changed = compactionRunProgress(next, event); !changed || next.Compaction.Generation != 2 {
		t.Fatal("rejected a new convergence attempt")
	}
	debug.Stage = observation.CompactionDebugStageInstallStart
	if next, changed = compactionRunProgress(next, event); !changed || next.Compaction.Phase != "installing" {
		t.Fatal("missed installation")
	}
	debug.Stage = observation.CompactionDebugStageRequestRebuildStart
	if _, changed = compactionRunProgress(next, event); changed {
		t.Fatal("accepted late validation during installation")
	}
}
