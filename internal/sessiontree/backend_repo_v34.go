package sessiontree

import (
	"context"
	"errors"
	"github.com/floegence/floret/v7/storage/spi"
	"reflect"
)

const backendDomainV34Version = 34

// Schema 34 adds typed image-count and image-byte compaction evidence.
// Existing records and their v32 storage envelopes are unchanged. The manifest
// envelope alone fences older writers; the contiguous edge is one atomic write.
func migrateBackendDomainV33ToV34(ctx context.Context, tx spi.WriteTx, source backendDomainManifest) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	actual, err := readV32Manifest(tx)
	if err != nil {
		return err
	}
	if actual.Version != backendDomainV33Version || !reflect.DeepEqual(source, actual) {
		return ErrAuthorityCorrupt
	}
	actual.Version = backendDomainV34Version
	if err := putBackendDomainRecordContext(ctx, tx, backendDomainV32Format, backendDomainKey(backendDomainRecordManifest), backendDomainRecordManifest, "", "", 0, actual); err != nil {
		return err
	}
	verified, err := readV32Manifest(tx)
	if err != nil || verified.Version != backendDomainV34Version {
		return errors.Join(ErrAuthorityCorrupt, err)
	}
	return ctx.Err()
}

// Upgrade each released manifest edge inside the owning storage transaction.
func migrateCurrentManifest(ctx context.Context, tx spi.WriteTx, source backendDomainManifest) error {
	actual, err := readV32Manifest(tx)
	if err != nil || !reflect.DeepEqual(actual, source) {
		return errors.Join(ErrAuthorityCorrupt, err)
	}
	if source.Version == backendDomainV32Version {
		if err := migrateBackendDomainV32ToV33(ctx, tx, source); err != nil {
			return err
		}
		var err error
		source, err = readV32Manifest(tx)
		if err != nil {
			return err
		}
	}
	if source.Version == backendDomainV33Version {
		if err := migrateBackendDomainV33ToV34(ctx, tx, source); err != nil {
			return err
		}
		var err error
		source, err = readV32Manifest(tx)
		if err != nil {
			return err
		}
	}
	if source.Version == backendDomainV34Version {
		if err := migrateBackendDomainV34ToV35(ctx, tx, source); err != nil {
			return err
		}
		var err error
		source, err = readV32Manifest(tx)
		if err != nil {
			return err
		}
	}
	if source.Version == backendDomainV35Version {
		if err := migrateBackendDomainV35ToV36(ctx, tx, source); err != nil {
			return err
		}
		var err error
		source, err = readV32Manifest(tx)
		if err != nil {
			return err
		}
	}
	if source.Version == backendDomainV36Version {
		if err := migrateBackendDomainV36ToV37(ctx, tx, source); err != nil {
			return err
		}
		var err error
		source, err = readV32Manifest(tx)
		if err != nil {
			return err
		}
	}
	if source.Version == backendDomainV37Version {
		if err := migrateBackendDomainV37ToV38(ctx, tx, source); err != nil {
			return err
		}
		var err error
		source, err = readV32Manifest(tx)
		if err != nil {
			return err
		}
	}
	if source.Version == backendDomainV38Version {
		if err := migrateBackendDomainV38ToV39(ctx, tx, source); err != nil {
			return err
		}
		var err error
		source, err = readV32Manifest(tx)
		if err != nil {
			return err
		}
	}
	if source.Version == backendDomainV39Version {
		if err := advanceUnchangedDomainRecords(ctx, tx, source, backendDomainV39Version, backendDomainV40Version); err != nil {
			return err
		}
		var err error
		source, err = readV32Manifest(tx)
		if err != nil {
			return err
		}
	}
	if source.Version == backendDomainV40Version {
		if err := advanceUnchangedDomainRecords(ctx, tx, source, backendDomainV40Version, backendDomainV41Version); err != nil {
			return err
		}
		var err error
		source, err = readV32Manifest(tx)
		if err != nil {
			return err
		}
	}
	if source.Version == backendDomainV41Version {
		if err := advanceUnchangedDomainRecords(ctx, tx, source, backendDomainV41Version, backendDomainV42Version); err != nil {
			return err
		}
		var err error
		source, err = readV32Manifest(tx)
		if err != nil {
			return err
		}
	}
	if source.Version == backendDomainV42Version {
		if err := migrateBackendDomainV42ToV43(ctx, tx, source); err != nil {
			return err
		}
		source, err = readV32Manifest(tx)
		if err != nil {
			return err
		}
	}
	if source.Version == backendDomainV43Version {
		if err := migrateBackendDomainV43ToV44(ctx, tx, source); err != nil {
			return err
		}
		source, err = readV32Manifest(tx)
		if err != nil {
			return err
		}
	}
	if source.Version == backendDomainV44Version {
		if err := migrateBackendDomainV44ToV45(ctx, tx, source); err != nil {
			return err
		}
		source, err = readV32Manifest(tx)
		if err != nil {
			return err
		}
	}
	if source.Version == backendDomainV45Version {
		return migrateBackendDomainV45ToV46(ctx, tx, source)
	}
	if source.Version != backendDomainV46Version {
		return ErrAuthorityCorrupt
	}
	return ctx.Err()
}
