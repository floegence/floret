package runtime

import (
	"context"
	"errors"

	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/sessiontree"
	"github.com/floegence/floret/v7/storage/spi"
	"github.com/floegence/floret/v7/threadquery"
)

type ThreadReadingControlReader interface {
	ReadPublishedGoal(context.Context, threadquery.Scope, identity.ThreadID, int64, ThreadReadingGoal) (*ThreadGoal, error)
	ReadPublishedModelContext(context.Context, threadquery.Scope, identity.ThreadID, int64, string) (*ThreadModelContext, error)
}

type ThreadReadingUsageReader interface {
	ReadPublishedUsage(context.Context, threadquery.Scope, identity.ThreadID, int64, int64) (ThreadContextSnapshot, error)
}

func (service *threadRuntimeService) ReadPublishedUsage(ctx context.Context, scope threadquery.Scope, thread identity.ThreadID, generation, revision int64) (ThreadContextSnapshot, error) {
	if err := service.authorizeBodyRead(ctx, scope, thread); err != nil {
		return ThreadContextSnapshot{}, err
	}
	if generation <= 0 || revision <= 0 {
		return ThreadContextSnapshot{}, threadquery.ErrInvalidQuery
	}
	reader, ok := service.host.store.repo.(interface {
		ReadPublishedUsage(context.Context, string, int64, int64) (sessiontree.ThreadContextSnapshot, error)
	})
	if !ok {
		return ThreadContextSnapshot{}, ErrUnsupportedStoreCapability
	}
	snapshot, err := reader.ReadPublishedUsage(ctx, thread.String(), generation, revision)
	if err != nil {
		return ThreadContextSnapshot{}, readingControlError(err)
	}
	return runtimeCanonicalContext(snapshot, nil, nil, nil), nil
}

func readingControlError(err error) error {
	switch {
	case errors.Is(err, spi.ErrConflict):
		return threadquery.ErrCursorInvalid
	case errors.Is(err, spi.ErrInvalidArgument):
		return threadquery.ErrInvalidQuery
	default:
		return activityReadError(err)
	}
}

func (service *threadRuntimeService) ReadPublishedGoal(ctx context.Context, scope threadquery.Scope, thread identity.ThreadID, generation int64, expected ThreadReadingGoal) (*ThreadGoal, error) {
	if err := service.authorizeBodyRead(ctx, scope, thread); err != nil {
		return nil, err
	}
	reader, ok := service.host.store.repo.(interface {
		ReadPublishedGoal(context.Context, string, int64, sessiontree.ReadingGoal) (session.GoalState, error)
	})
	if !ok {
		return nil, ErrUnsupportedStoreCapability
	}
	goal, err := reader.ReadPublishedGoal(ctx, thread.String(), generation, sessiontree.ReadingGoal(expected))
	if err != nil {
		return nil, readingControlError(err)
	}
	return publicThreadGoal(goal), nil
}

func (service *threadRuntimeService) ReadPublishedModelContext(ctx context.Context, scope threadquery.Scope, thread identity.ThreadID, generation int64, entry string) (*ThreadModelContext, error) {
	if err := service.authorizeBodyRead(ctx, scope, thread); err != nil {
		return nil, err
	}
	reader, ok := service.host.store.repo.(interface {
		ReadPublishedModelSources(context.Context, string, int64, string) (sessiontree.ModelContextSources, error)
	})
	if !ok {
		return nil, ErrUnsupportedStoreCapability
	}
	sources, err := reader.ReadPublishedModelSources(ctx, thread.String(), generation, entry)
	if err != nil {
		return nil, readingControlError(err)
	}
	return service.modelContextFromHistory(ctx, thread, sources.Entries, sources.Messages)
}
