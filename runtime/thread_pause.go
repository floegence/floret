package runtime

import (
	"context"
	"time"

	"github.com/floegence/floret/v7/internal/agentharness"
)

// ThreadPauseController is an optional, process-local capability. A pause
// interrupts the current fragment and keeps its turn active without supplying
// user input. The caller must release it or cancel the turn.
type ThreadPauseController interface {
	Pause(context.Context, ThreadExecutionTarget) (*ThreadPause, error)
}

// ThreadPause belongs to one admitted turn. Independent holders compose.
// It must not be copied or persisted.
type ThreadPause struct{ actor *threadRuntimeState }

type turnPauses struct {
	holders map[*ThreadPause]struct{}
	wake    chan struct{}
	// Refresh survives even an immediate Resume before the fragment drains.
	refresh bool
}

func (s *threadRuntimeService) Pause(ctx context.Context, target ThreadExecutionTarget) (*ThreadPause, error) {
	if target.ThreadID == "" || target.TurnID == "" || target.RunID == "" {
		return nil, ErrRequestConflict
	}
	a := s.runtime(target.ThreadID)
	h := &ThreadPause{actor: a}
	err := a.apply(ctx, func() error {
		v := &a.state.view
		if v.Activity != ThreadActivityActive || v.Cancellation != nil || a.state.turnID != target.TurnID || a.state.runID != target.RunID || a.state.executionSealed || v.TurnKind == TurnKindContextCompaction || a.state.messageEditKey != "" {
			return ErrRequestConflict
		}
		p := &a.state.pauses
		if len(p.holders) == 0 {
			p.holders = make(map[*ThreadPause]struct{})
			p.wake = make(chan struct{})
			if a.state.cancel != nil && a.state.fragmentCancel != nil {
				p.refresh = true
				a.state.fragmentCancel(&agentharness.GracefulCancellation{Deadline: time.Now().Add(gracefulCancellationLimit)})
			}
		}
		p.holders[h] = struct{}{}
		v.PauseCount = len(p.holders)
		v.Pausing = p.refresh
		v.RunProgress = nil
		v.ViewVersion++
		return nil
	})
	if err != nil {
		return nil, err
	}
	return h, nil
}

// Resume releases this pause once. It returns false for retired or previously
// released handles. Other holds, user questions and cancellation still apply.
func (h *ThreadPause) Resume() bool {
	if h == nil || h.actor == nil {
		return false
	}
	a := h.actor
	return a.apply(context.Background(), func() error {
		p := &a.state.pauses
		if _, ok := p.holders[h]; !ok || a.state.view.Activity != ThreadActivityActive || a.state.view.Cancellation != nil {
			return ErrRequestConflict
		}
		delete(p.holders, h)
		v := &a.state.view
		v.PauseCount = len(p.holders)
		v.ViewVersion++
		if len(p.holders) == 0 {
			close(p.wake)
			p.wake = nil
			v.Pausing = false
			a.normalizeRunProgress()
		}
		return nil
	}) == nil
}
func (a *threadRuntimeState) clearPauses() {
	if a.state.pauses.wake != nil {
		close(a.state.pauses.wake)
	}
	a.state.pauses = turnPauses{}
	a.state.view.Pausing = false
	a.state.view.PauseCount = 0
}
