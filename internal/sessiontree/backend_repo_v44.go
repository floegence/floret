package sessiontree

import (
	"context"
	"errors"

	"github.com/floegence/floret/v7/storage/spi"
)

const backendDomainV44Version = 44

// Schema 44 fences immutable message revisions that carry a validated frozen
// context snapshot. Existing records and canonical bytes remain unchanged.
func migrateBackendDomainV43ToV44(ctx context.Context, tx spi.WriteTx, source backendDomainManifest) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if source.Version != backendDomainV43Version {
		return ErrAuthorityCorrupt
	}
	if err := advanceUnchangedDomainRecords(ctx, tx, source, backendDomainV43Version, backendDomainV44Version); err != nil {
		return err
	}
	verified, err := readV32Manifest(tx)
	if err != nil || verified.Version != backendDomainV44Version || verified.Sequence != source.Sequence || verified.SourceVersion != source.SourceVersion {
		return errors.Join(ErrAuthorityCorrupt, err)
	}
	return ctx.Err()
}

func ValidateThreadCatalogBaselineVersion(tx spi.ReadTx, version int) error {
	manifest, err := readV32Manifest(tx)
	if err != nil || manifest.SourceVersion != 0 || manifest.Version != version {
		return errors.Join(ErrAuthorityCorrupt, err)
	}
	membership, err := readChildMembershipState(tx)
	if err != nil || membership.Phase != "ready" {
		return errors.Join(ErrAuthorityCorrupt, err)
	}
	return nil
}
