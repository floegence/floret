package provider

import (
	"context"

	"github.com/floegence/floret/v7/internal/providertransport"
)

// ReportDispatch records a final serialized application payload handed to a
// transport in Stream's context. Call once per send (including fallbacks), not
// at preparation. incremental means a continuation sent only a delta. Neither
// delivery nor transport-internal retries are inferred. No body is retained.
func ReportDispatch(ctx context.Context, transport TransportKind, incremental bool, payloadBytes int64) {
	providertransport.Report(ctx, transport, incremental, payloadBytes)
}

// WithDispatchRelay forwards ReportDispatch metadata synchronously on a remote
// executor that cannot share the caller's Stream context. It leaves an existing
// capture or relay intact. Use one context per attempt; the callback must be
// safe for concurrent sends and must not report back into the same context.
func WithDispatchRelay(ctx context.Context, relay func(TransportKind, bool, int64)) context.Context {
	return providertransport.WithRelay(ctx, relay)
}
