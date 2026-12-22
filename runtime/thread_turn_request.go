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
	turn, err := s.readAdmittedTurn(ctx, scope, target)
	if err != nil {
		return "", err
	}
	return RequestKey(turn.Entries[0].Entry.RequestKey), nil
}

func (s *threadRuntimeService) readAdmittedTurn(ctx context.Context, scope threadquery.Scope, target ThreadExecutionTarget) (sessiontree.CanonicalTurn, error) {
	if err := s.authorizeBodyRead(ctx, scope, target.ThreadID); err != nil {
		return sessiontree.CanonicalTurn{}, err
	}
	if target.TurnID == "" || target.RunID == "" {
		return sessiontree.CanonicalTurn{}, threadquery.ErrInvalidQuery
	}
	reader, ok := s.host.store.repo.(sessiontree.CanonicalTurnReadRepo)
	if !ok {
		return sessiontree.CanonicalTurn{}, ErrUnsupportedStoreCapability
	}
	read, err := reader.ReadCanonicalTurn(ctx, target.ThreadID.String(), target.TurnID.String())
	if errors.Is(err, sessiontree.ErrCanonicalTurnNotFound) {
		return sessiontree.CanonicalTurn{}, threadquery.ErrRecordUnavailable
	}
	if err != nil {
		return sessiontree.CanonicalTurn{}, runtimeHostError(err)
	}
	// The canonical turn reader validates the unique opening marker and ancestry.
	// A later run of the same turn did not admit this command.
	if len(read.Turn.Entries) == 0 {
		return sessiontree.CanonicalTurn{}, ErrAuthorityCorrupt
	}
	start := read.Turn.Entries[0].Entry
	if start.ThreadID != target.ThreadID.String() || start.TurnID != target.TurnID.String() || start.RunID != target.RunID.String() || start.RequestKey == "" {
		return sessiontree.CanonicalTurn{}, threadquery.ErrRecordUnavailable
	}
	return read.Turn, nil
}
