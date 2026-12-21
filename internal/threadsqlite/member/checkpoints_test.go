package member

import (
	"bytes"
	"errors"
	"testing"
)

func TestReplaceContinuationWithoutDeletingHistory(t *testing.T) {
	file := newTestMember(t, "checkpoint", 1)
	ctx := t.Context()
	// Every deleted history event probes all inbound foreign keys, including
	// reading rows for unrelated turns. Reject even one such probe on replace.
	if _, err := file.db.Exec("CREATE TRIGGER no_delete BEFORE DELETE ON history_events BEGIN SELECT RAISE(ABORT,'deleted a history event'); END"); err != nil {
		t.Fatal(err)
	}
	var last []byte
	check := func(expected []byte) {
		t.Helper()
		if err := file.transaction(ctx, func(j *Journal) error {
			got, found, err := j.Continuation()
			if err != nil || found != (expected != nil) || !bytes.Equal(got, expected) {
				t.Fatalf("read %d bytes, want %d, found=%v err=%v", len(got), len(expected), found, err)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	for i, n := range []int{5, 16384, 16385, BlockBytes * 3, 23, BlockBytes + 1} {
		next := append(append([]byte{34}, bytes.Repeat([]byte{'x'}, n-2)...), 34)
		store := func(j *Journal) error { return j.StoreContinuation(int64(i+1), next) }
		abort := errors.New("rollback")
		if err := file.transaction(ctx, func(j *Journal) error {
			if err := store(j); err != nil {
				return err
			}
			return abort
		}); !errors.Is(err, abort) {
			t.Fatal(err)
		}
		check(last)
		if err := file.transaction(ctx, store); err != nil {
			t.Fatal(err)
		}
		check(next)
		last = next
		var events int
		if err := file.db.QueryRow("SELECT count(*) FROM history_events").Scan(&events); err != nil || events > 3 {
			t.Fatalf("%d events: %v", events, err)
		}
	}
	if _, err := file.db.Exec("DROP TRIGGER no_delete"); err != nil {
		t.Fatal(err)
	}
	if err := file.transaction(ctx, (*Journal).ClearContinuation); err != nil {
		t.Fatal(err)
	}
	check(nil)
	var retained int
	if err := file.db.QueryRow("SELECT (SELECT count(*) FROM history_events)+(SELECT count(*) FROM content_blocks)").Scan(&retained); err != nil || retained != 0 {
		t.Fatalf("%d retained rows: %v", retained, err)
	}
}

func TestReplaceContinuationRejectsDamagedBoundary(t *testing.T) {
	file := newTestMember(t, "checkpoint", 1)
	raw := append(append([]byte{34}, bytes.Repeat([]byte{'x'}, BlockBytes)...), 34)
	if err := file.transaction(t.Context(), func(j *Journal) error { return j.StoreContinuation(1, raw) }); err != nil {
		t.Fatal(err)
	}
	if _, err := file.db.Exec("UPDATE history_events SET payload=CAST('{}' AS BLOB) WHERE kind='output_boundary'"); err != nil {
		t.Fatal(err)
	}
	if err := file.transaction(t.Context(), func(j *Journal) error { return j.StoreContinuation(2, []byte("{}")) }); !errors.Is(err, ErrContentIntegrity) {
		t.Fatalf("damaged boundary: %v", err)
	}
}
