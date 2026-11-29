package runtime

import (
	"context"
	"errors"

	"github.com/floegence/floret/v7/identity"
)

type memberRecoveryInventory interface {
	SupportsReadingPages() bool
	MemberRecoveryThreads(context.Context, string, int) ([]identity.ThreadID, bool, error)
}

func (service *threadRuntimeService) memberRecoveryOwner() memberRecoveryInventory {
	owner, ok := service.host.store.repo.(memberRecoveryInventory)
	if !ok || !owner.SupportsReadingPages() {
		return nil
	}
	return owner
}

func (service *threadRuntimeService) startMemberRecovery() {
	owner := service.memberRecoveryOwner()
	if owner == nil {
		return
	}
	service.host.executionMu.RLock()
	defer service.host.executionMu.RUnlock()
	if service.host.executionDeferred {
		return
	}
	service.recoveryScanMu.Lock()
	defer service.recoveryScanMu.Unlock()
	if service.recoveryScanCancel != nil {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	service.recoveryScanCancel, service.recoveryScanDone = cancel, done
	go func() {
		retry := false
		defer func() {
			service.recoveryScanMu.Lock()
			if retry && service.recoveryScanDone == done {
				service.recoveryScanCancel, service.recoveryScanDone = nil, nil
			}
			close(done)
			service.recoveryScanMu.Unlock()
			cancel()
		}()
		after := ""
		for ctx.Err() == nil {
			threads, more, err := owner.MemberRecoveryThreads(ctx, after, 64)
			if err != nil {
				if ctx.Err() == nil {
					retry = true
					service.host.store.reportBackgroundError(err)
				}
				return
			}
			for _, id := range threads {
				if ctx.Err() != nil || service.host.requireExecution() != nil {
					return
				}
				actor := service.runtime(id)
				err := service.prepareThreadView(ctx, id, actor)
				active := false
				if err == nil {
					err = actor.apply(ctx, func() error {
						active = !actor.closed && actor.state.view.Activity == ThreadActivityActive
						return nil
					})
				}
				if active {
					service.recoverHydratedThreadContext(ctx, id)
				}
				if err != nil && ctx.Err() == nil && !errors.Is(err, ErrThreadDeleted) && !errors.Is(err, ErrHostClosed) {
					retry = true
					service.reportActivePreparationError(id, err)
				}
				after = id.String()
			}
			if !more {
				return
			}
		}
	}()
}

func (service *threadRuntimeService) stopMemberRecovery() {
	service.recoveryScanMu.Lock()
	cancel, done := service.recoveryScanCancel, service.recoveryScanDone
	service.recoveryScanMu.Unlock()
	if cancel == nil {
		return
	}
	cancel()
	<-done
	service.recoveryScanMu.Lock()
	if service.recoveryScanDone == done {
		service.recoveryScanCancel, service.recoveryScanDone = nil, nil
	}
	service.recoveryScanMu.Unlock()
}
