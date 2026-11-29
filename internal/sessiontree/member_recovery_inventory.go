package sessiontree

import (
	"context"
	"errors"

	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/storagebridge"
	"github.com/floegence/floret/v7/storage/spi"
)

const memberRecoveryNamespace = "floret.sessiontree.execution-inventory.v1"

func recoveryTurn(lifecycle CanonicalLifecycle) string {
	if lifecycle.Status == "running" || lifecycle.Status == "waiting" {
		return lifecycle.LatestTurnID
	}
	return ""
}

func publishMemberRecovery(tx spi.WriteTx, thread string, lifecycle CanonicalLifecycle, previous *CanonicalLifecycle) error {
	catalog := storagebridge.CatalogWriter(tx)
	key := []byte(thread)
	turn := recoveryTurn(lifecycle)
	if turn == "" && (lifecycle.Status == "running" || lifecycle.Status == "waiting") {
		return ErrAuthorityCorrupt
	}
	if previous != nil && turn == recoveryTurn(*previous) {
		return nil
	}
	if turn == "" {
		return deleteCanonicalOptionalRecord(catalog, memberRecoveryNamespace, key)
	}
	return catalog.Put(memberRecoveryNamespace, key, []byte(turn))
}

func (repo *BackendRepo) MemberRecoveryThreads(ctx context.Context, after string, limit int) ([]identity.ThreadID, bool, error) {
	if ctx == nil || limit < 1 || limit > 128 {
		return nil, false, spi.ErrInvalidArgument
	}
	if repo.waitForReady != nil {
		if err := repo.waitForReady(ctx); err != nil {
			return nil, false, err
		}
	}
	if delegate := repo.delegate.Load(); delegate != nil {
		return delegate.MemberRecoveryThreads(ctx, after, limit)
	}
	if !repo.SupportsReadingPages() {
		return nil, false, ErrUnsupportedStoreCapability
	}
	var ids []identity.ThreadID
	var more bool
	err := repo.backend.View(ctx, func(tx spi.ReadTx) error {
		request := spi.ScanRequest{Namespace: memberRecoveryNamespace, Limit: limit}
		if after != "" {
			request.After = []byte(after)
		}
		page, err := tx.Scan(request)
		if err != nil {
			return err
		}
		for _, row := range page.Records {
			id, err := identity.ParseThreadID(string(row.Key))
			if err != nil {
				return errors.Join(ErrAuthorityCorrupt, err)
			}
			if _, err := identity.ParseTurnID(string(row.Value)); err != nil {
				return errors.Join(ErrAuthorityCorrupt, err)
			}
			ids = append(ids, id)
		}
		more = page.HasMore
		if more && len(ids) == 0 {
			return ErrAuthorityCorrupt
		}
		return nil
	})
	return ids, more, err
}
