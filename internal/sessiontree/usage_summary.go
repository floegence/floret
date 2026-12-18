package sessiontree

import (
	"context"
	"github.com/floegence/floret/v7/internal/threadsqlite/member"
	"github.com/floegence/floret/v7/observation"
	"github.com/floegence/floret/v7/storage/spi"
	"math/bits"
	"time"
)

func (totals *ThreadTokenUsageTotals) observeFinal(status observation.ContextStatus) {
	u := status.Usage.Normalized()
	totals.Add(u)
	c := &totals.Coverage
	if c.Samples == 0 {
		c.Provider, c.Model = status.Provider, status.Model
	} else if c.Provider != status.Provider || c.Model != status.Model {
		c.MixedModels = true
	}
	c.Samples++
	native := u.Available && u.Source == "native"
	if native && !u.OutputIncludesReasoning && u.ReasoningTokens > 0 {
		c.SeparateReasoningTokens += u.ReasoningTokens
	}
	if !native || (!u.OutputTokensReported && u.OutputTokens == 0) {
		c.MissingOutput = true
	}
	input := u.InputTokens + u.CacheReadTokens + u.CacheWriteTokens
	if !native || !u.InputTokensReported || input < 0 || u.InputTokens < 0 || u.CacheReadTokens < 0 || u.CacheWriteTokens < 0 {
		c.MissingInput, c.MissingWindow, c.MissingCache = true, true, true
		return
	}
	if u.InputTokenScope != "request_input" {
		if u.InputTokenScope == "provider_execution" {
			c.ExecutionInput += input
		} else {
			c.MissingInput = true
		}
		c.MissingWindow = true
		return
	}
	c.RequestInput += input
	if u.CacheReadTokensReported || u.CacheReadTokens > 0 {
		c.CacheCoveredInput += input
		c.CacheHits += u.CacheReadTokens
	} else {
		c.MissingCache = true
	}
	window := status.ContextPressure.ContextWindowTokens
	if window <= 0 || u.WindowInputTokens < 0 {
		c.MissingWindow = true
		return
	}
	// Compare exact ratios, including large windows and ties.
	hi, lo := bits.Mul64(uint64(u.WindowInputTokens), uint64(c.Peak.WindowTokens))
	ph, pl := bits.Mul64(uint64(c.Peak.InputTokens), uint64(window))
	if c.Peak.WindowTokens == 0 || hi > ph || hi == ph && lo > pl {
		c.Peak = observation.UsagePeak{InputTokens: u.WindowInputTokens, WindowTokens: window, Model: status.Model, Provider: status.Provider, ObservedAt: status.ObservedAt}
	}
}

// ReadUsageSummary reads only the published scalar header on member stores.
func (repo *BackendRepo) ReadUsageSummary(ctx context.Context, thread string) (ReadingContext, error) {
	var result ReadingContext
	err := repo.canonicalThreadView(ctx, thread, func(tx spi.ReadTx, meta ThreadMeta) error {
		if journal := member.From(tx); journal != nil {
			raw, err := journal.ReadingContext()
			if err != nil {
				return err
			}
			if raw == nil {
				return spi.ErrNotFound
			}
			return decodeCanonicalBodyJSON(raw, &result)
		}
		projection, err := readStoredContextProjection(ctx, newProjectionSourceTx(tx), meta)
		if err != nil {
			return err
		}
		snapshot, err := projection.Snapshot(time.Time{})
		result = readingContext(snapshot)
		return err
	}, func(memory *MemoryRepo) error {
		var err error
		result, err = memory.ReadUsageSummary(ctx, thread)
		return err
	})
	return result, err
}
func (repo *MemoryRepo) ReadUsageSummary(ctx context.Context, thread string) (ReadingContext, error) {
	s, err := repo.ReadThreadContextProjection(ctx, thread, "")
	return readingContext(s), err
}
