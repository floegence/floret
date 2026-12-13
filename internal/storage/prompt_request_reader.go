package storage

import (
	"context"
	"errors"
	"github.com/floegence/floret/v7/internal/provider/cache"
	"github.com/floegence/floret/v7/internal/sessiontree"
	"github.com/floegence/floret/v7/storage/spi"
)

func (kernel *BackendKernel) LatestProviderRequest(ctx context.Context, scope string) (cache.ProviderRequestRecord, bool, error) {
	return latestPromptRecord(ctx, kernel, scope, promptRequest, func(record cache.ProviderRequestRecord) string { return record.PromptScopeID })
}

func (kernel *BackendKernel) LatestProviderResponse(ctx context.Context, scope string) (cache.ProviderResponseRecord, bool, error) {
	return latestPromptRecord(ctx, kernel, scope, promptResponse, func(record cache.ProviderResponseRecord) string { return record.PromptScopeID })
}

func latestPromptRecord[Record any](ctx context.Context, kernel *BackendKernel, scope string, category int, owner func(Record) string) (Record, bool, error) {
	var result Record
	if err := ctx.Err(); err != nil {
		return result, false, err
	}
	kernel.promptMu.Lock()
	defer kernel.promptMu.Unlock()
	pending := kernel.pending[scope]
	for index := len(pending) - 1; index >= 0; index-- {
		if pending[index].Category == category {
			if err := decodePromptJSON(pending[index].Value, &result); err != nil {
				return result, false, err
			}
			if owner(result) != scope {
				return result, false, sessiontree.ErrAuthorityCorrupt
			}
			return result, true, nil
		}
	}
	found := false
	err := kernel.viewPrompt(ctx, scope, func(tx spi.ReadTx) error {
		counters, err := readPromptCounters(tx, scope)
		if err != nil {
			return err
		}
		ordinal := counters.Counts[category]
		if ordinal == 0 {
			return nil
		}
		result, err = readPromptOrdinal[Record](tx, scope, category, ordinal)
		if err != nil {
			return err
		}
		if owner(result) != scope {
			return sessiontree.ErrAuthorityCorrupt
		}
		found = true
		return nil
	})
	if errors.Is(err, spi.ErrNotFound) {
		err = errors.Join(sessiontree.ErrAuthorityCorrupt, err)
	}
	return result, found, err
}
