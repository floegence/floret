package sessiontree

import (
	"context"
	"errors"

	"github.com/floegence/floret/v7/storage/spi"
)

const backendDomainV45Version = 45

// Schema 45 allows explicit usage reporting flags and frozen coverage and peak
// measurements. Historical records remain unchanged, with unknown coverage.
func migrateBackendDomainV44ToV45(ctx context.Context, tx spi.WriteTx, source backendDomainManifest) error {
	return migrateUsageManifest(ctx, tx, source, backendDomainV44Version, backendDomainV45Version)
}

const backendDomainV46Version = 46

// Schema 46 preserves separate reasoning counts in new frozen summaries.
func migrateBackendDomainV45ToV46(ctx context.Context, tx spi.WriteTx, source backendDomainManifest) error {
	return migrateUsageManifest(ctx, tx, source, backendDomainV45Version, backendDomainV46Version)
}

func migrateUsageManifest(ctx context.Context, tx spi.WriteTx, source backendDomainManifest, from, to int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if source.Version != from {
		return ErrAuthorityCorrupt
	}
	if err := advanceUnchangedDomainRecords(ctx, tx, source, from, to); err != nil {
		return err
	}
	verified, err := readV32Manifest(tx)
	if err != nil || verified.Version != to || verified.Sequence != source.Sequence || verified.SourceVersion != source.SourceVersion {
		return errors.Join(ErrAuthorityCorrupt, err)
	}
	return ctx.Err()
}
