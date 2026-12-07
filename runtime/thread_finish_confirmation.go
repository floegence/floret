package runtime

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/sessiontree"
)

type ThreadFinishConfirmer interface {
	ConfirmTurnFinish(context.Context, identity.ThreadID, identity.TurnID, identity.RunID) error
}

const ThreadRunPhaseAwaitingConfirmation ThreadRunPhase = "awaiting_confirmation"

func (service *threadRuntimeService) exposePendingConfirmation(actor *threadRuntimeState, turnID identity.TurnID, runID identity.RunID) {
	_ = actor.apply(context.Background(), func() error {
		if actor.state.view.Activity == ThreadActivityActive && actor.state.turnID == turnID && actor.state.runID == runID {
			if actor.state.cancelOwner == "run:"+runID.String() {
				actor.state.cancel = nil
				actor.state.cancelOwner = ""
			}
			actor.state.view.RunProgress = &ThreadRunProgress{Phase: ThreadRunPhaseAwaitingConfirmation}
			actor.state.view.ViewVersion++
		}
		return nil
	})
}

func (service *threadRuntimeService) confirmPersistedCompletion(ctx context.Context, threadID identity.ThreadID, turnID identity.TurnID, runID identity.RunID) (bool, error) {
	found, err := service.confirmTurnIntent(ctx, threadID, turnID, runID)
	if found && (errors.Is(err, context.Canceled) || errors.Is(err, sessiontree.ErrEffectOutcomeUnknown)) {
		reader, ok := service.host.store.repo.(sessiontree.CanonicalTurnReadRepo)
		if !ok {
			service.host.store.reportBackgroundError(ErrUnsupportedStoreCapability)
			return true, ErrUnsupportedStoreCapability
		}
		selected, readErr := reader.ReadCanonicalTurn(ctx, threadID.String(), turnID.String())
		if readErr != nil {
			service.host.store.reportBackgroundError(readErr)
			return true, readErr
		}
		var entries []sessiontree.Entry
		for _, item := range selected.Turn.Entries {
			if item.Entry.RunID == runID.String() {
				entries = append(entries, item.Entry)
			}
		}
		if turnHasCancelRequest(entries, turnID) {
			service.finishUnloadedCancellation(service.runtime(threadID), threadID, turnID, runID)
			return true, nil
		}
		if service.failRecoveredUnknownEffectTurn(ctx, threadID, turnID, runID, entries) {
			return true, nil
		}
	}
	if err != nil {
		service.host.store.reportBackgroundError(err)
	}
	return found, err
}

func (service *threadRuntimeService) ConfirmTurnFinish(ctx context.Context, threadID identity.ThreadID, turnID identity.TurnID, runID identity.RunID) error {
	if ctx == nil {
		return errors.New("turn finish confirmation requires a context")
	}
	if err := service.host.requireExecution(); err != nil {
		return err
	}
	if _, err := service.ensureThread(ctx, threadID); err != nil {
		return err
	}
	actor := service.runtime(threadID)
	var pending bool
	if err := actor.apply(ctx, func() error {
		view := &actor.state.view
		pending = view.Activity == ThreadActivityActive && view.TurnID == turnID && view.RunID == runID && view.RunProgress != nil && view.RunProgress.Phase == ThreadRunPhaseAwaitingConfirmation
		return nil
	}); err != nil {
		return err
	}
	found, err := service.confirmTurnIntent(ctx, threadID, turnID, runID)
	if err != nil {
		return runtimeHostError(err)
	}
	if !found {
		if !pending {
			return ErrStaleAuthority
		}
		confirmCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		failure := errors.Join(sessiontree.ErrTerminalPersistence, errors.New("completion intent was not persisted"))
		return runtimeHostError(service.persistUnloadedFailure(confirmCtx, actor, threadID, turnID, runID, TurnResult{}, failure))
	}
	return nil
}

func (service *threadRuntimeService) confirmTurnIntent(ctx context.Context, threadID identity.ThreadID, turnID identity.TurnID, runID identity.RunID) (bool, error) {
	if _, err := identity.ParseThreadID(threadID.String()); err != nil {
		return false, err
	}
	if _, err := identity.ParseTurnID(turnID.String()); err != nil {
		return false, err
	}
	if _, err := identity.ParseRunID(runID.String()); err != nil {
		return false, err
	}
	callerCtx := ctx
	ctx, cancel := context.WithTimeout(callerCtx, 5*time.Second)
	defer cancel()
	store := service.host.store.repo
	request, found, err := sessiontree.ReadCompletedTurnIntent(ctx, store, threadID.String(), turnID.String(), runID.String())
	if err != nil || !found {
		return false, err
	}
	_, committed, readErr := sessiontree.ReadCompletedTurnReceipt(ctx, store, request)
	if committed {
		service.finishSend(service.runtime(threadID), turnID, runID, TurnResult{ThreadID: threadID, TurnID: turnID, RunID: runID, Status: TurnStatusCompleted}, nil)
		return true, nil
	}
	if readErr != nil {
		if sessiontree.IsStorageDeadline(readErr) {
			service.exposePendingConfirmation(service.runtime(threadID), turnID, runID)
		}
		return true, readErr
	}
	repo, ok := store.(sessiontree.RuntimeTurnRepo)
	if !ok {
		return true, ErrUnsupportedStoreCapability
	}
	result, err := repo.FinishTurn(ctx, request)
	if err != nil {
		readCtx, stop := context.WithTimeout(callerCtx, 5*time.Second)
		_, committed, receiptErr := sessiontree.ReadCompletedTurnReceipt(readCtx, store, request)
		stop()
		if committed {
			slog.WarnContext(callerCtx, "floret confirmed committed turn after storage error", "thread_id", threadID, "turn_id", turnID, "run_id", runID, "error", err)
			service.finishSend(service.runtime(threadID), turnID, runID, TurnResult{ThreadID: threadID, TurnID: turnID, RunID: runID, Status: TurnStatusCompleted}, nil)
			return true, nil
		}
		err = errors.Join(err, receiptErr)
		if sessiontree.IsStorageDeadline(err) {
			service.exposePendingConfirmation(service.runtime(threadID), turnID, runID)
		}
		return true, err
	}
	if result.Terminal.RequestFingerprint != request.OutcomeFingerprint || result.Terminal.TurnStatus != sessiontree.TurnCompleted {
		return true, ErrAuthorityCorrupt
	}
	service.finishSend(service.runtime(threadID), turnID, runID, TurnResult{ThreadID: threadID, TurnID: turnID, RunID: runID, Status: TurnStatusCompleted}, nil)
	return true, nil
}
