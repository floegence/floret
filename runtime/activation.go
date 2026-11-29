package runtime

import (
	"context"
	"errors"

	"github.com/floegence/floret/v7/identity"
)

// ErrExecutionDeferred means a maintenance Host has not been activated.
var ErrExecutionDeferred = errors.New("runtime execution is deferred")

func (host *Host) requireExecution() error {
	if host == nil {
		return ErrHostClosed
	}
	if err := host.available(); err != nil {
		return err
	}
	host.executionMu.RLock()
	defer host.executionMu.RUnlock()
	if host.executionDeferred {
		return ErrExecutionDeferred
	}
	return nil
}

// SuspendExecution prevents new provider and tool executions while allowing
// already dispatched host work to commit its observed result before Shutdown.
// Existing executions retain their ordinary cancellation and settlement paths.
func (host *Host) SuspendExecution(ctx context.Context) error {
	if ctx == nil {
		return errors.New("suspension context is required")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := host.available(); err != nil {
		return err
	}
	host.maintenanceMu.Lock()
	defer host.maintenanceMu.Unlock()
	host.executionMu.Lock()
	host.executionDeferred = true
	host.executionMu.Unlock()
	host.threadRuntimeMu.Lock()
	service := host.threadRuntime
	host.threadRuntimeMu.Unlock()
	if service != nil {
		service.stopMemberRecovery()
	}
	return nil
}

// Activate enables execution after the host application has finished preparing
// all of its stores and current authorization. It is idempotent. Member stores
// schedule recovery from their published active-thread inventory.
func (host *Host) Activate(ctx context.Context) error {
	if ctx == nil {
		return errors.New("activation context is required")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if host == nil {
		return ErrHostClosed
	}
	host.maintenanceMu.Lock()
	defer host.maintenanceMu.Unlock()
	host.closeMu.Lock()
	if host.closing || host.closed {
		host.closeMu.Unlock()
		return ErrHostClosed
	}
	if err := ctx.Err(); err != nil {
		host.closeMu.Unlock()
		return err
	}
	host.executionMu.Lock()
	wasDeferred := host.executionDeferred
	host.executionDeferred = false
	host.executionMu.Unlock()
	host.closeMu.Unlock()
	host.threadRuntimeMu.Lock()
	service := host.threadRuntime
	ready := service != nil && service.factory != nil
	host.threadRuntimeMu.Unlock()
	if !ready {
		return nil
	}
	if service.memberRecoveryOwner() != nil {
		service.startMemberRecovery()
		return nil
	}
	if !wasDeferred {
		return nil
	}
	service.runtimesMu.Lock()
	actors := make([]*threadRuntimeState, 0, len(service.runtimes))
	for _, actor := range service.runtimes {
		actors = append(actors, actor)
	}
	service.runtimesMu.Unlock()
	for _, actor := range actors {
		actor.mu.Lock()
		start := !actor.closed && actor.state.view.Activity == ThreadActivityActive && !actor.state.hydrationStarted
		if start {
			actor.state.hydrationStarted = true
		}
		actor.mu.Unlock()
		if start {
			go service.recoverHydratedThread(identity.ThreadID(actor.threadID))
		}
	}
	return nil
}
