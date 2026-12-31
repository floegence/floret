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
