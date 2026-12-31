package storage

import (
	"context"

	"github.com/floegence/floret/v7/internal/provider/cache"
	"github.com/floegence/floret/v7/internal/sessiontree"
	"github.com/floegence/floret/v7/storage/spi"
)

// CompactionResponses visits a bounded page of response metadata, never
// request bodies or segments. Ordinals include queued observations so that a
// checkpoint between calls does not move a continuation.
func (kernel *BackendKernel) CompactionResponses(ctx context.Context, thread, operation, request string, through uint64, limit int) ([]cache.ProviderResponseRecord, uint64, error) {
	var rows []cache.ProviderResponseRecord
	var next uint64
	err := kernel.withPromptLookup(ctx, thread, nil, func(tx spi.ReadTx, counters promptScopeCounters) error {
		persisted := counters.Counts[promptResponse]
		pending := kernel.pendingResponses[thread]
		next = persisted + uint64(len(pending))
		if through != 0 {
			next = min(next, through)
		}
		for scanned := 0; next > 0 && scanned < 128 && len(rows) < limit; scanned++ {
			if err := ctx.Err(); err != nil {
				return err
			}
			var row cache.ProviderResponseRecord
			var err error
			if next > persisted {
				err = decodePromptJSON(kernel.pending[thread][pending[next-persisted-1]].Value, &row)
			} else {
				row, err = readPromptOrdinal[cache.ProviderResponseRecord](tx, thread, promptResponse, next)
			}
			if err != nil {
				return err
			}
			next--
			if row.PromptScopeID != thread {
				return sessiontree.ErrAuthorityCorrupt
			}
			if row.ThreadID == thread && row.AttemptEvidence != nil && (operation == "" || row.AttemptEvidence.OperationID == operation) &&
				(request == "" || row.RequestID == request) {
				rows = append(rows, row)
			}
		}
		return nil
	})
	return rows, next, err
}
