package agentharness

import (
	"errors"
	"fmt"
	"strings"
	"syscall"

	"github.com/floegence/floret/v7/internal/engine"
	"github.com/floegence/floret/v7/internal/provider/cache"
	"github.com/floegence/floret/v7/internal/sessiontree"
)

func validateTurnTerminalOutcome(threadID, turnID, runID string, outcome *sessiontree.TurnTerminalOutcome) error {
	if outcome == nil {
		return errors.New("turn terminal outcome is required")
	}
	terminal := outcome.Terminal
	if terminal.Type != sessiontree.EntryTurnMarker || terminal.ThreadID != threadID || terminal.TurnID != turnID ||
		terminal.RunID != runID {
		return errors.New("turn terminal identity is invalid")
	}
	failureCode := strings.TrimSpace(terminal.Metadata[sessiontree.TurnFailureCodeMetadataKey])
	failureMessage := ""
	if outcome.Failure != nil {
		failure := *outcome.Failure
		if failure.Type != sessiontree.EntryRunFailure || failure.ThreadID != threadID || failure.TurnID != turnID || failure.RunID != runID ||
			strings.TrimSpace(failure.Error) == "" || terminal.ParentID != failure.ID {
			return errors.New("turn failure entry is invalid")
		}
		failureMessage = strings.TrimSpace(failure.Error)
	}
	switch terminal.TurnStatus {
	case sessiontree.TurnCompleted, sessiontree.TurnWaiting:
		if outcome.Failure != nil || failureCode != "" {
			return errors.New("successful or waiting turn must not include a failure")
		}
	case sessiontree.TurnFailed:
		if failureMessage == "" || !sessiontree.ValidTurnFailureCode(failureCode) ||
			failureCode == sessiontree.TurnFailureCancelled || failureCode == sessiontree.TurnFailureInterrupted {
			return errors.New("failed turn requires a matching failure entry and code")
		}
	case sessiontree.TurnAborted:
		// Runtime CancelTurn records an explicit cancellation terminal without
		// a failure entry. A harness error terminal carries the paired failure.
		if failureCode != sessiontree.TurnFailureCancelled && failureCode != sessiontree.TurnFailureInterrupted {
			return errors.New("aborted turn requires a cancelled or interrupted code")
		}
	default:
		return fmt.Errorf("invalid terminal turn status %q", terminal.TurnStatus)
	}
	return nil
}

func turnFailureCode(status engine.Status, err error, origin engine.FailureOrigin) (string, error) {
	if err == nil {
		return "", nil
	}
	if errors.Is(err, sessiontree.ErrEffectOutcomeUnknown) {
		return sessiontree.TurnFailureEffectOutcomeUnknown, nil
	}
	if status == engine.Cancelled {
		return sessiontree.TurnFailureCancelled, nil
	}
	if errors.Is(err, engine.ErrModelContextUnavailable) {
		return sessiontree.TurnFailureModelContextUnavailable, nil
	}
	if errors.Is(err, cache.ErrContextPrefixDrift) {
		return sessiontree.TurnFailureContextPrefixDrift, nil
	}
	switch {
	case errors.Is(err, engine.ErrInvalidContextBudget):
		return sessiontree.TurnFailureContextBudgetInvalid, nil
	case errors.Is(err, engine.ErrFixedContextOverBudget):
		return sessiontree.TurnFailureContextFixedOverhead, nil
	case errors.Is(err, engine.ErrCompactedRequestOverBudget):
		return sessiontree.TurnFailureContextCompactionLimit, nil
	}
	if errors.Is(err, ErrAuthorizationUnavailable) {
		return sessiontree.TurnFailureAuthorizationUnavailable, nil
	}
	if errors.Is(err, ErrAuthorizationContract) || errors.Is(err, ErrInvalidAuthorizationProof) || errors.Is(err, ErrEffectDispatchConsumed) {
		return sessiontree.TurnFailureAuthorizationContract, nil
	}
	var committed *CommittedEffectError
	if errors.As(err, &committed) {
		return sessiontree.TurnFailureToolDispatch, nil
	}
	switch origin {
	case engine.FailureOriginCancelled:
		return "", errors.New("cancelled failure origin requires cancelled status")
	case engine.FailureOriginProvider:
		return sessiontree.TurnFailureProvider, nil
	case engine.FailureOriginToolDispatch:
		return sessiontree.TurnFailureToolDispatch, nil
	case engine.FailureOriginControl:
		return sessiontree.TurnFailureControlError, nil
	case engine.FailureOriginStorage:
		switch {
		case errors.Is(err, syscall.ENOSPC), errors.Is(err, syscall.EDQUOT):
			return sessiontree.TurnFailureStorageFull, nil
		case errors.Is(err, syscall.EACCES), errors.Is(err, syscall.EPERM):
			return sessiontree.TurnFailureStoragePermission, nil
		case errors.Is(err, sessiontree.ErrWorkProjection):
			return sessiontree.TurnFailureWorkProjection, nil
		case errors.Is(err, sessiontree.ErrAuthorityCorrupt) && !errors.Is(err, sessiontree.ErrFinalResponseOwnership):
			return sessiontree.TurnFailureAuthorityCorrupt, nil
		case errors.Is(err, sessiontree.ErrRequestConflict):
			return sessiontree.TurnFailureSourceConflict, nil
		}
		return sessiontree.TurnFailureStorage, nil
	case engine.FailureOriginContract:
		return sessiontree.TurnFailureEngineContract, nil
	case engine.FailureOriginNone:
		return "", errors.New("failure origin is required")
	default:
		return "", fmt.Errorf("invalid failure origin %q", origin)
	}
}
