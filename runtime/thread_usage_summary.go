package runtime

import (
	"context"
	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/sessiontree"
	"github.com/floegence/floret/v7/observation"
	"github.com/floegence/floret/v7/threadquery"
)

// ThreadUsageReader reads up to 128 host-authorized thread summaries. Missing
// and unavailable threads are omitted. Each thread has its own snapshot time.
type ThreadUsageReader interface {
	ReadThreadUsage(context.Context, threadquery.Scope) (map[identity.ThreadID]ThreadUsageSummary, error)
}

// ThreadUsageSummary contains no transcript, provider state or request payload.
type ThreadUsageSummary struct {
	Totals    *ThreadTokenUsageTotals
	Coverage  observation.UsageCoverage
	Confirmed *ThreadReadingUsage
	Estimate  *ThreadReadingUsage
}

func (service *threadRuntimeService) ReadThreadUsage(ctx context.Context, scope threadquery.Scope) (map[identity.ThreadID]ThreadUsageSummary, error) {
	if err := service.host.available(); err != nil {
		return nil, err
	}
	if ctx == nil || len(scope.ThreadIDs) > 128 {
		return nil, threadquery.ErrInvalidQuery
	}
	ids, err := sessiontree.ValidateQueryScope(scope)
	if err != nil {
		return nil, err
	}
	reader, ok := service.host.store.repo.(interface {
		ReadUsageSummary(context.Context, string) (sessiontree.ReadingContext, error)
	})
	if !ok {
		return nil, ErrUnsupportedStoreCapability
	}
	result := make(map[identity.ThreadID]ThreadUsageSummary, len(ids))
	for id := range ids {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		s, err := reader.ReadUsageSummary(ctx, id)
		if err != nil {
			continue
		}
		out := ThreadUsageSummary{Totals: threadTokenUsageTotals(s.Totals), Confirmed: (*ThreadReadingUsage)(s.Confirmed), Estimate: (*ThreadReadingUsage)(s.Estimate)}
		if s.Totals != nil {
			out.Coverage = s.Totals.Coverage
		}
		result[identity.ThreadID(id)] = out
	}
	return result, ctx.Err()
}
