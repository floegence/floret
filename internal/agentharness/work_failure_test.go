package agentharness

import (
	"errors"
	"fmt"
	"syscall"
	"testing"

	"github.com/floegence/floret/v7/internal/engine"
	"github.com/floegence/floret/v7/internal/sessiontree"
)

func TestWorkFailureClassificationDoesNotGuessFromText(t *testing.T) {
	for _, tc := range []struct {
		cause error
		code  string
	}{
		{errors.New("disk full: permission denied"), sessiontree.TurnFailureStorage},
		{syscall.ENOSPC, sessiontree.TurnFailureStorageFull},
		{syscall.EACCES, sessiontree.TurnFailureStoragePermission},
		{sessiontree.ErrWorkProjection, sessiontree.TurnFailureWorkProjection},
		{sessiontree.ErrRequestConflict, sessiontree.TurnFailureSourceConflict},
		{sessiontree.ErrAuthorityCorrupt, sessiontree.TurnFailureAuthorityCorrupt},
		{errors.Join(sessiontree.ErrWorkProjection, sessiontree.ErrEffectOutcomeUnknown), sessiontree.TurnFailureEffectOutcomeUnknown},
	} {
		got, err := turnFailureCode(engine.Failed, fmt.Errorf("prepare: %w", tc.cause), engine.FailureOriginStorage)
		if err != nil || got != tc.code || !sessiontree.ValidTurnFailureCode(got) {
			t.Fatalf("%v: code=%s err=%v", tc.cause, got, err)
		}
	}
}
