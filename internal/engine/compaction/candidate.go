package compaction

import (
	"context"
	"time"

	"github.com/floegence/floret/v7/internal/provider"
	"github.com/floegence/floret/v7/internal/provider/cache"
	"github.com/floegence/floret/v7/internal/providerretry"
	"github.com/floegence/floret/v7/internal/requestmeasure"
	sessioncompaction "github.com/floegence/floret/v7/internal/session/compaction"
)

// Candidate belongs to a single run. Only the worker writes the result, and
// only the foreground reader can consume it after joining the worker.
type Candidate struct {
	response            *cache.ProviderResponseRecord
	cancel              context.CancelFunc
	done                chan struct{}
	started             time.Time
	elapsed, overlap    time.Duration
	prefix              requestmeasure.Prefix
	fingerprint         string
	scope, model, route string
	cap                 int64
	text                string
	details             sessioncompaction.SummaryGenerationDetails
	used                bool
}

const candidateLifetime = 2 * time.Minute

// StartCandidate never splits or retries speculative work. All provider input
// has been frozen by the owning run before concurrency begins.
func (g ProviderSummaryGenerator) StartCandidate(ctx context.Context, req provider.Request) *Candidate {
	ctx, cancel := context.WithTimeout(ctx, candidateLifetime)
	frozen, input, err := g.PrepareSummaryRequest(ctx, req)
	if err != nil {
		cancel()
		return nil
	}
	prepared, ok := frozen.(requestmeasure.Prepared)
	if !ok || !g.fits(input.Tokens, req.ContextPolicy, req.MaxOutputTokens) || frozen.PayloadFingerprint() == "" {
		if frozen != nil {
			_ = frozen.Close()
		}
		cancel()
		return nil
	}
	prefix := prepared.InputMeasurementPrefix()
	if !prefix.Valid() || prefix.Boundary != "input" {
		_ = frozen.Close()
		cancel()
		return nil
	}
	c := &Candidate{started: time.Now(), cancel: cancel, done: make(chan struct{}), prefix: prefix,
		fingerprint: frozen.PayloadFingerprint(), scope: req.PromptScopeID, model: req.Model, route: req.Provider, cap: req.MaxOutputTokens}
	g.RetryPolicy = providerretry.Policy{Disabled: true}
	g.Progress = nil
	// The operation is not known until the foreground adopts this result.
	g.RecordResponse = func(_ context.Context, r cache.ProviderResponseRecord) error { c.response = &r; return nil }
	go func() {
		defer close(c.done)
		defer cancel()
		text, err := g.generateBatch(ctx, req, frozen, input.Tokens, true, &c.details)
		c.elapsed = time.Since(c.started)
		if err == nil && ctx.Err() == nil {
			c.text = text
		}
	}()
	return c
}

func (c *Candidate) take(ctx context.Context, req provider.Request, frozen provider.PreparedRequest, details *sessioncompaction.SummaryGenerationDetails) (string, bool) {
	prepared, ok := frozen.(requestmeasure.Prepared)
	if !ok || c.used || c.scope != req.PromptScopeID || c.route != req.Provider || c.model != req.Model || c.cap != req.MaxOutputTokens ||
		c.fingerprint != frozen.PayloadFingerprint() || c.prefix != prepared.InputMeasurementPrefix() || time.Since(c.started) >= candidateLifetime {
		c.cancel()
		return "", false
	}
	overlap := time.Since(c.started)
	select {
	case <-ctx.Done():
		c.cancel()
		return "", false
	case <-c.done:
	}
	if c.text == "" || ctx.Err() != nil {
		return "", false
	}
	c.used = true
	c.overlap = min(overlap, c.elapsed)
	c.details.OutputControl, c.details.RouteWindow, c.details.RequestShape = details.OutputControl, details.RouteWindow, details.RequestShape
	*details = c.details
	return c.text, true
}

func (c *Candidate) Finish() map[string]any {
	c.cancel()
	<-c.done
	return map[string]any{
		"summary_phase": "background_finished", "summary_candidate_used": c.used,
		"summary_candidate_complete": c.text != "", "summary_candidate_ms": c.elapsed.Milliseconds(),
		"summary_overlap_ms": c.overlap.Milliseconds(), "summary_native_input_tokens": c.details.NativeInputTokens,
		"summary_native_output_tokens": c.details.NativeOutputTokens, "summary_cache_read_tokens": c.details.NativeCacheReadTokens,
	}
}
