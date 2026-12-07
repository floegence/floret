package sessiontree

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/floegence/floret/v7/storage/spi"
)

func TestFinishDeadlineRequiresOnlyDeadlineCauses(t *testing.T) {
	deadline := context.DeadlineExceeded
	for _, err := range []error{deadline, fmt.Errorf("commit: %w", deadline), errors.Join(deadline, nil), fmt.Errorf("finish: %w", errors.Join(deadline, errors.Join(deadline)))} {
		if !IsStorageDeadline(err) {
			t.Fatalf("deadline not recognized: %v", err)
		}
	}
	for _, err := range []error{nil, context.Canceled, errors.Join(deadline, ErrAuthorityCorrupt), errors.Join(ErrStaleAuthority, deadline), fmt.Errorf("cleanup: %w", errors.Join(context.Canceled, deadline)), errors.New(deadline.Error())} {
		if IsStorageDeadline(err) {
			t.Fatalf("unexpected deadline classification: %v", err)
		}
	}
}

func TestMemberCanonicalReadPreservesIndependentErrorAtCancellation(t *testing.T) {
	repo, _ := newTestMemberRepo(t)
	if _, err := repo.CreateThread(t.Context(), ThreadMeta{ID: "thread"}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	independent := errors.New("independent storage failure")
	err := repo.canonicalThreadView(ctx, "thread", func(spi.ReadTx, ThreadMeta) error {
		cancel()
		return errors.Join(context.Canceled, independent)
	}, nil)
	if !errors.Is(err, context.Canceled) || !errors.Is(err, independent) {
		t.Fatalf("lost canonical read cause: %v", err)
	}
}

func TestTerminalPersistenceDeadlineRequiresPersistenceAndOnlyDeadlines(t *testing.T) {
	wrapped := errors.Join(ErrTerminalPersistence, fmt.Errorf("attach: %w", errors.Join(context.DeadlineExceeded)))
	if !IsTerminalPersistenceDeadline(wrapped) {
		t.Fatal("lost terminal persistence timeout")
	}
	for _, err := range []error{ErrTerminalPersistence, context.DeadlineExceeded, errors.Join(wrapped, ErrAuthorityCorrupt), errors.Join(wrapped, context.Canceled)} {
		if IsTerminalPersistenceDeadline(err) {
			t.Fatalf("unexpected confirmation for %v", err)
		}
	}
}
