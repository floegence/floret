package runtime

import (
	"context"
	"errors"

	"github.com/floegence/floret/v7/internal/sessiontree"
	"github.com/floegence/floret/v7/threadquery"
)

// ThreadTurnRequestReader identifies the original command for an exact turn
// start on the active path. Hosts must authorize each read. A request key
// grants no access and never starts or replays work.
type ThreadTurnRequestReader interface {
	ReadTurnRequest(context.Context, threadquery.Scope, ThreadExecutionTarget) (RequestKey, error)
}

var _ ThreadTurnRequestReader = (*threadRuntimeService)(nil)

func (s *threadRuntimeService) ReadTurnRequest(ctx context.Context, scope threadquery.Scope, target ThreadExecutionTarget) (RequestKey, error) {
	if err := s.authorizeBodyRead(ctx, scope, target.ThreadID); err != nil {
		return "", err
	}
	if target.TurnID == "" || target.RunID == "" {
		return "", threadquery.ErrInvalidQuery
	}
	reader, ok := s.host.store.repo.(sessiontree.CanonicalTurnReadRepo)
	if !ok {
		return "", ErrUnsupportedStoreCapability
	}
	read, err := reader.ReadCanonicalTurn(ctx, target.ThreadID.String(), target.TurnID.String())
	if errors.Is(err, sessiontree.ErrCanonicalTurnNotFound) {
		return "", threadquery.ErrRecordUnavailable
	}
	if err != nil {
		return "", runtimeHostError(err)
	}
	// The canonical turn reader validates the unique opening marker and ancestry.
	// A later run of the same turn did not admit this command.
	if len(read.Turn.Entries) == 0 {
		return "", ErrAuthorityCorrupt
	}
	start := read.Turn.Entries[0].Entry
	if start.ThreadID != target.ThreadID.String() || start.TurnID != target.TurnID.String() || start.RunID != target.RunID.String() || start.RequestKey == "" {
		return "", threadquery.ErrRecordUnavailable
	}
	return RequestKey(start.RequestKey), nil
}
