package runtime

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/floegence/floret/v7/internal/engine"
	"github.com/floegence/floret/v7/internal/session"
)

type TurnHooks struct {
	BeforeTurn         func(context.Context, ThreadExecutionTarget) (string, error)
	BeforeTurnComplete func(context.Context, TurnCompletionCheck) (string, error)
	AfterTurn          func(context.Context, ThreadExecutionTarget, TurnOutcome) error
}

type TurnCompletionCheck struct {
	Target               ThreadExecutionTarget
	LastAssistantMessage string
	Continuations        int
}

func WithAgentTurnHooks(hooks TurnHooks) AgentOption {
	return AgentOption{category: "turn_hooks", apply: func(builder *agentBuilder) error {
		if hooks.BeforeTurn == nil && hooks.BeforeTurnComplete == nil && hooks.AfterTurn == nil {
			return errors.New("at least one turn hook is required")
		}
		builder.agent.turnHooks = &hooks
		return nil
	}}
}

type activeTurnHooks struct {
	hooks         TurnHooks
	running       sync.Mutex
	continuations int
	note          *session.ModelContextSection
}

func invokeTurnHook(ctx context.Context, call func() (string, error)) (text string, err error) {
	defer func() {
		if recover() != nil {
			text, err = "", errors.New("turn hook panicked")
		}
	}()
	if err = ctx.Err(); err != nil {
		return "", err
	}
	text, err = call()
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	if err != nil {
		return "", err
	}
	if !utf8.ValidString(text) || strings.ContainsRune(text, 0) || len(text) > 16384 {
		return "", errors.New("invalid turn hook feedback")
	}
	return strings.TrimSpace(text), nil
}

func (actor *threadRuntimeState) startTurnHooks(ctx context.Context, target ThreadExecutionTarget) error {
	actor.mu.Lock()
	hooks := actor.state.turnHooks
	current := actor.state.turnID == target.TurnID && actor.state.runID == target.RunID && actor.state.view.Activity == ThreadActivityActive && actor.state.view.Cancellation == nil
	actor.mu.Unlock()
	if !current {
		return context.Canceled
	}
	if hooks == nil || hooks.hooks.BeforeTurn == nil {
		return nil
	}
	hooks.running.Lock()
	defer hooks.running.Unlock()
	text, err := invokeTurnHook(ctx, func() (string, error) { return hooks.hooks.BeforeTurn(ctx, target) })
	if err != nil {
		return fmt.Errorf("before turn: %w", err)
	}
	if text != "" {
		hooks.note = &session.ModelContextSection{Key: engine.TurnHookContextKey, Title: "Preparation for turn " + target.TurnID.String(), Text: text}
	}
	return nil
}

func (hooks *activeTurnHooks) review(ctx context.Context, target ThreadExecutionTarget, last string) (bool, error) {
	if hooks == nil || hooks.hooks.BeforeTurnComplete == nil {
		return false, nil
	}
	hooks.running.Lock()
	defer hooks.running.Unlock()
	check := TurnCompletionCheck{Target: target, LastAssistantMessage: last, Continuations: hooks.continuations}
	text, err := invokeTurnHook(ctx, func() (string, error) { return hooks.hooks.BeforeTurnComplete(ctx, check) })
	if err != nil {
		return false, fmt.Errorf("before turn completion: %w", err)
	}
	if text == "" {
		return false, nil
	}
	if hooks.continuations >= 2 {
		return false, engine.ErrStopHookLoop
	}
	hooks.continuations++
	hooks.note = &session.ModelContextSection{Key: engine.TurnHookContextKey, Title: fmt.Sprintf("Completion check %d for turn %s requires further work", hooks.continuations, target.TurnID), Text: text}
	return true, nil
}

func (hooks *activeTurnHooks) finish(target ThreadExecutionTarget, outcome TurnOutcome) {
	if hooks.hooks.AfterTurn == nil {
		return
	}
	hooks.running.Lock()
	defer hooks.running.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := invokeTurnHook(ctx, func() (string, error) { return "", hooks.hooks.AfterTurn(ctx, target, outcome) })
	if err != nil {
		slog.Warn("Floret after-turn hook failed", "thread_id", target.ThreadID, "turn_id", target.TurnID, "run_id", target.RunID, "outcome", outcome, "timeout", errors.Is(err, context.DeadlineExceeded))
	}
}
