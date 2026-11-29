package runtime

import (
	"context"
	"errors"

	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/sessiontree"
)

// ThreadScopedSummaryReader reads an exact visible member of an authorized list scope.
// Missing, retired and out-of-scope targets all return ErrThreadNotFound.
type ThreadScopedSummaryReader interface {
	ScopedSummary(context.Context, ThreadScope, identity.ThreadID) (ThreadSummary, error)
}

func (service *threadRuntimeService) ScopedSummary(ctx context.Context, scope ThreadScope, id identity.ThreadID) (ThreadSummary, error) {
	if ctx == nil {
		return ThreadSummary{}, errors.New("thread summary requires a context")
	}
	if err := ctx.Err(); err != nil {
		return ThreadSummary{}, err
	}
	if _, err := identity.ParseThreadID(id.String()); err != nil {
		return ThreadSummary{}, err
	}
	if err := service.host.available(); err != nil {
		return ThreadSummary{}, err
	}
	var parent string
	if scope.ParentID != nil {
		parent = scope.ParentID.String()
	}
	var meta sessiontree.ThreadMeta
	var err error
	repo := service.host.store.repo
	if reader, ok := repo.(interface {
		ListedMember(context.Context, string, string) (sessiontree.ThreadMeta, error)
	}); ok {
		meta, err = reader.ListedMember(ctx, parent, id.String())
	} else {
		meta, err = repo.Thread(ctx, id.String())
	}
	if err != nil {
		err = runtimeHostError(err)
		if errors.Is(err, ErrThreadDeleted) {
			err = ErrThreadNotFound
		}
		return ThreadSummary{}, err
	}
	if meta.ID != id.String() {
		return ThreadSummary{}, ErrAuthorityCorrupt
	}
	if meta.Archived || meta.ParentThreadID != parent {
		return ThreadSummary{}, ErrThreadNotFound
	}
	summary, err := service.listedSummary(ctx, meta)
	if errors.Is(err, ErrThreadDeleted) {
		return ThreadSummary{}, ErrThreadNotFound
	}
	if err == nil && (summary.ID != id || summary.ParentThreadID.String() != parent) {
		return ThreadSummary{}, ErrAuthorityCorrupt
	}
	return summary, err
}
