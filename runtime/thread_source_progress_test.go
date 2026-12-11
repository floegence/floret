package runtime

import (
	"fmt"
	"testing"

	"github.com/floegence/floret/v7/internal/sessiontree"
)

func TestSourceTailRunProgressBelongsToActiveExecution(t *testing.T) {
	for _, editing := range []bool{false, true} {
		for _, test := range []struct {
			name   string
			change func(*ThreadView)
			want   ThreadRunPhase
		}{
			{"same execution", func(*ThreadView) {}, ThreadRunPhaseFinalizing},
			{"next turn", func(view *ThreadView) { view.TurnID = "next-turn" }, ThreadRunPhasePreparing},
			{"next run", func(view *ThreadView) { view.RunID = "next-run" }, ThreadRunPhasePreparing},
			{"completed", func(view *ThreadView) {
				view.Activity, view.LastOutcome = ThreadActivityIdle, new(TurnOutcomeCompleted)
			}, ""},
			{"cancelled", func(view *ThreadView) {
				view.Activity, view.LastOutcome = ThreadActivityIdle, new(TurnOutcomeCancelled)
			}, ""},
			{"failed", func(view *ThreadView) { view.Activity, view.LastOutcome = ThreadActivityIdle, new(TurnOutcomeFailed) }, ""},
		} {
			t.Run(fmt.Sprintf("%s/editing=%t", test.name, editing), func(t *testing.T) {
				actor := &threadRuntimeState{threadID: "thread-progress"}
				view := ThreadView{ThreadID: "thread-progress", TurnID: "turn-one", RunID: "run-one", Activity: ThreadActivityActive}
				actor.state.view, actor.state.messageEditActive = view, editing
				actor.state.view.RunProgress = &ThreadRunProgress{Phase: ThreadRunPhaseFinalizing}
				test.change(&view)
				if err := (&threadRuntimeService{}).installSourceTail(actor, canonicalThreadView{ThreadView: view}, threadSourceProjection{}); err != nil {
					t.Fatal(err)
				}
				summary := actor.threadSummary(sessiontree.ThreadMeta{ID: actor.threadID})
				facts := actor.runtimeFactsUpdate(actor.state.view.ViewVersion).Facts
				for _, progress := range []*ThreadRunProgress{actor.state.view.RunProgress, summary.RunProgress, facts.RunProgress} {
					var phase ThreadRunPhase
					if progress != nil {
						phase = progress.Phase
					}
					if phase != test.want {
						t.Fatalf("progress = %q, want %q", phase, test.want)
					}
				}
			})
		}
	}
}
