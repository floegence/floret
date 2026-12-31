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
