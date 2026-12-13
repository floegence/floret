package cache

import "context"

func FirstTurnRequest(ctx context.Context, store Store, scope, turn string) (ProviderRequestRecord, bool, error) {
	if reader, ok := store.(interface {
		FirstTurnRequest(context.Context, string, string) (ProviderRequestRecord, bool, error)
	}); ok {
		return reader.FirstTurnRequest(ctx, scope, turn)
	}
	requests, err := store.ProviderRequests(ctx, scope)
	if err != nil {
		return ProviderRequestRecord{}, false, err
	}
	for _, request := range requests {
		if request.TurnID == turn {
			return request, true, nil
		}
	}
	return ProviderRequestRecord{}, false, nil
}

func RecoveredAttemptEpoch(ctx context.Context, store Store, thread, turn, run, logical string) (int, error) {
	if reader, ok := store.(interface {
		RecoveredAttemptEpoch(context.Context, string, string, string, string) (int, error)
	}); ok {
		return reader.RecoveredAttemptEpoch(ctx, thread, turn, run, logical)
	}
	requests, err := store.ProviderRequests(ctx, thread)
	if err != nil {
		return 0, err
	}
	highest := 0
	for _, request := range requests {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if request.PromptScopeID == thread && request.ThreadID == thread && request.TurnID == turn && request.RunID == run && request.LogicalRequestID == logical {
			highest = max(highest, request.AttemptEpoch)
		}
	}
	return highest, nil
}

// LatestRequestReader is an optional internal fast path for current context
// attribution. It returns the last append, preserving transport-attempt order.
type LatestRequestReader interface {
	LatestProviderRequest(context.Context, string) (ProviderRequestRecord, bool, error)
}

func (s *MemoryStore) LatestProviderRequest(ctx context.Context, scope string) (ProviderRequestRecord, bool, error) {
	if err := ctx.Err(); err != nil {
		return ProviderRequestRecord{}, false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if index, found := s.latestRequests[scope]; found {
		return cloneProviderRequestRecord(s.requests[index]), true, nil
	}
	return ProviderRequestRecord{}, false, nil
}

// appendRequest runs under the memory store mutex; the index borrows the
// existing immutable record rather than retaining another request copy.
func (s *MemoryStore) appendRequest(request ProviderRequestRecord) {
	if s.latestRequests == nil {
		s.latestRequests = map[string]int{}
	}
	if s.contextRequests == nil {
		s.contextRequests = map[contextRequestIdentity]int{}
	}
	s.contextRequests[contextRequestIdentity{request.PromptScopeID, request.ThreadID, request.ModelContextEntryID}] = len(s.requests)
	s.latestRequests[request.PromptScopeID] = len(s.requests)
	s.requests = append(s.requests, cloneProviderRequestRecord(request))
}

func (s *PreparedStore) LatestProviderRequest(ctx context.Context, scope string) (ProviderRequestRecord, bool, error) {
	return LatestProviderRequest(ctx, s.base, scope)
}
func LatestProviderRequest(ctx context.Context, store Store, scope string) (ProviderRequestRecord, bool, error) {
	if reader, ok := store.(LatestRequestReader); ok {
		return reader.LatestProviderRequest(ctx, scope)
	}
	requests, err := store.ProviderRequests(ctx, scope)
	if err != nil || len(requests) == 0 {
		return ProviderRequestRecord{}, false, err
	}
	return requests[len(requests)-1], true, nil
}

func (store *MemoryStore) LatestProviderResponse(ctx context.Context, scope string) (ProviderResponseRecord, bool, error) {
	if err := ctx.Err(); err != nil {
		return ProviderResponseRecord{}, false, err
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	for index := len(store.responses) - 1; index >= 0; index-- {
		if store.responses[index].PromptScopeID == scope {
			return cloneProviderResponseRecord(store.responses[index]), true, nil
		}
	}
	return ProviderResponseRecord{}, false, nil
}

func (store *executionStore) LatestProviderResponse(ctx context.Context, scope string) (ProviderResponseRecord, bool, error) {
	return latestProviderResponse(ctx, store.Store, scope)
}

func (store *PreparedStore) LatestProviderResponse(ctx context.Context, scope string) (ProviderResponseRecord, bool, error) {
	return latestProviderResponse(ctx, store.base, scope)
}

func latestProviderResponse(ctx context.Context, store Store, scope string) (ProviderResponseRecord, bool, error) {
	if reader, ok := store.(interface {
		LatestProviderResponse(context.Context, string) (ProviderResponseRecord, bool, error)
	}); ok {
		return reader.LatestProviderResponse(ctx, scope)
	}
	responses, err := store.ProviderResponses(ctx, scope)
	if err != nil || len(responses) == 0 {
		return ProviderResponseRecord{}, false, err
	}
	return responses[len(responses)-1], true, nil
}

func LatestCommittedRequest(ctx context.Context, store Store, scope string) (ProviderRequestRecord, bool, error) {
	request, found, err := LatestProviderRequest(ctx, store, scope)
	if err != nil || !found || request.HasEphemeralOverlay || request.AttemptID == "" || request.AttemptEpoch <= 0 {
		return ProviderRequestRecord{}, false, err
	}
	response, found, err := latestProviderResponse(ctx, store, scope)
	if err != nil || !found || !response.MeasurementCommitted || response.PromptScopeID != scope || request.PromptScopeID != scope ||
		response.RequestID != request.ID || response.AttemptID != request.AttemptID || response.AttemptEpoch != request.AttemptEpoch ||
		response.RunID != request.RunID || response.ThreadID != request.ThreadID || response.TurnID != request.TurnID {
		return ProviderRequestRecord{}, false, err
	}
	return request, true, nil
}
