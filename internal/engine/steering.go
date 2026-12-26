package engine

import (
	"context"
	"github.com/floegence/floret/v7/internal/session"
)

// SteeringControl belongs to the thread actor. Begin installs one interruptible
// execution fragment and returns refreshed canonical history only after steering
// was applied. Finish atomically seals completion or asks the Engine to continue.
type SteeringControl struct {
	ReviewPending    func(context.Context) (bool, error)
	ReviewCompletion func(context.Context, string) (bool, error)
	HookContext      func() (*session.ModelContextSection, bool)
	CanContinue      func(error) bool
	Begin            func(context.Context, func() error) (context.Context, []session.Message, error)
	Finish           func(ctx context.Context, waitingForInput bool) (bool, error)
}

func (control *SteeringControl) review(ctx context.Context, last string) (bool, error) {
	if control.ReviewPending != nil {
		if again, err := control.ReviewPending(ctx); err != nil || again {
			return again, withFailureOrigin(err, FailureOriginStorage)
		}
	}
	if control.ReviewCompletion == nil {
		return false, nil
	}
	return control.ReviewCompletion(ctx, last)
}
