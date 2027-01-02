package providertransport

import (
	"context"
	"slices"
	"sync"
)

// Dispatch is an application send, not proof of peer receipt or wire size.
type Dispatch struct {
	Transport    Kind   `json:"transport"`
	Mode         string `json:"mode"`
	PayloadBytes int64  `json:"payload_bytes"`
}

type captureKey struct{}
type Capture struct {
	relay   func(Kind, bool, int64)
	mu      sync.Mutex
	sends   []Dispatch
	omitted int
}

func WithCapture(ctx context.Context) (context.Context, *Capture) {
	c := new(Capture)
	return context.WithValue(ctx, captureKey{}, c), c
}
func WithRelay(ctx context.Context, relay func(Kind, bool, int64)) context.Context {
	if relay == nil || ctx.Value(captureKey{}) != nil {
		return ctx
	}
	return context.WithValue(ctx, captureKey{}, &Capture{relay: relay})
}

func Report(ctx context.Context, transport Kind, incremental bool, size int64) {
	c, _ := ctx.Value(captureKey{}).(*Capture)
	if c == nil || !transport.Valid() || size < 0 {
		return
	}
	if c.relay != nil {
		c.relay(transport, incremental, size)
		return
	}
	mode := "full"
	if incremental {
		mode = "incremental"
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.sends) >= 16 {
		c.omitted++
		return
	}
	c.sends = append(c.sends, Dispatch{transport, mode, size})
}
func (c *Capture) Snapshot() ([]Dispatch, int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.sends), c.omitted
}
