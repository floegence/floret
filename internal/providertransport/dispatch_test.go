package providertransport

import "testing"

func TestDispatchBoundAndIsolation(t *testing.T) {
	ctx, first := WithCapture(t.Context())
	nested, second := WithCapture(ctx)
	Report(ctx, Kind("private"), false, 1)
	Report(ctx, HTTP, false, -1)
	Report(nested, WebSocket, true, 0)
	for n := range 18 {
		Report(ctx, HTTPSSE, false, int64(n+1))
	}
	sends, omitted := first.Snapshot()
	if len(sends) != 16 || omitted != 2 || sends[15].PayloadBytes != 16 {
		t.Fatalf("%+v omitted=%d", sends, omitted)
	}
	sends, omitted = second.Snapshot()
	if len(sends) != 1 || omitted != 0 || sends[0].Mode != "incremental" || sends[0].PayloadBytes != 0 {
		t.Fatalf("%+v omitted=%d", sends, omitted)
	}
}

func TestDispatchRelayHasOneOwner(t *testing.T) {
	var sizes []int64
	relay := func(k Kind, delta bool, n int64) {
		if k != WebSocket || !delta {
			t.Fatalf("unexpected relay %q %v", k, delta)
		}
		sizes = append(sizes, n)
	}
	remote := WithRelay(t.Context(), relay)
	Report(remote, Kind("invalid"), true, 1)
	Report(remote, WebSocket, true, -1)
	Report(WithRelay(remote, func(Kind, bool, int64) { t.Fatal("replaced relay") }), WebSocket, true, 17)
	local, c := WithCapture(remote)
	Report(WithRelay(local, relay), HTTP, false, 20)
	sends, omitted := c.Snapshot()
	if len(sizes) != 1 || sizes[0] != 17 || len(sends) != 1 || sends[0].PayloadBytes != 20 || omitted != 0 {
		t.Fatalf("relay=%v local=%v omitted=%d", sizes, sends, omitted)
	}
}
