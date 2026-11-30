package runtime

import (
	"context"

	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/sessiontree"
	"github.com/floegence/floret/v7/threadquery"
)

type ThreadReadingChildrenReader interface {
	ReadPublishedChildren(context.Context, threadquery.Scope, identity.ThreadID, *ThreadReadingChildCursor, int) (ThreadReadingChildrenPage, error)
}

type ThreadReadingChildCountReader interface {
	ReadPublishedChildCount(context.Context, threadquery.Scope, identity.ThreadID) (uint64, error)
}

func (service *threadRuntimeService) ReadPublishedChildCount(ctx context.Context, scope threadquery.Scope, parent identity.ThreadID) (uint64, error) {
	if err := service.authorizeBodyRead(ctx, scope, parent); err != nil {
		return 0, err
	}
	reader, ok := service.host.store.repo.(interface {
		PublishedChildCount(context.Context, string) (uint64, error)
	})
	if !ok {
		return 0, ErrUnsupportedStoreCapability
	}
	count, err := reader.PublishedChildCount(ctx, parent.String())
	return count, readingControlError(err)
}

type ThreadReadingChildCursor struct {
	Parent identity.ThreadID `json:"parent"`
	After  identity.ThreadID `json:"after"`
	Scope  string            `json:"scope"`
}

type ThreadReadingChildrenPage struct {
	Children []ThreadSummary           `json:"children"`
	Next     *ThreadReadingChildCursor `json:"next,omitempty"`
}

func (service *threadRuntimeService) ReadPublishedChildren(ctx context.Context, scope threadquery.Scope, parent identity.ThreadID, cursor *ThreadReadingChildCursor, limit int) (ThreadReadingChildrenPage, error) {
	var page ThreadReadingChildrenPage
	if err := service.authorizeBodyRead(ctx, scope, parent); err != nil {
		return page, err
	}
	if limit < 1 || limit > 40 {
		return page, threadquery.ErrInvalidQuery
	}
	digest := sessiontree.QueryScopeDigest(scope)
	var after identity.ThreadID
	if cursor != nil {
		if _, err := identity.ParseThreadID(cursor.After.String()); err != nil || cursor.Parent != parent || cursor.Scope != digest {
			return page, threadquery.ErrCursorInvalid
		}
		after = cursor.After
	}
	reader, ok := service.host.store.repo.(interface {
		PublishedChildren(context.Context, string, string, int) ([]identity.ThreadID, bool, error)
	})
	if !ok {
		return page, ErrUnsupportedStoreCapability
	}
	children, more, err := reader.PublishedChildren(ctx, parent.String(), after.String(), limit)
	if err != nil {
		return page, readingControlError(err)
	}
	for _, child := range children {
		summary, err := service.Summary(ctx, child)
		if err != nil {
			return ThreadReadingChildrenPage{}, err
		}
		if summary.ParentThreadID != parent {
			return ThreadReadingChildrenPage{}, threadquery.ErrCursorInvalid
		}
		page.Children = append(page.Children, summary)
	}
	if more {
		page.Next = &ThreadReadingChildCursor{Parent: parent, After: children[len(children)-1], Scope: digest}
	}
	return page, nil
}
