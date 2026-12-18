//go:build floret_layout_cutover

package runtime

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/floegence/floret/v7/internal/storagebridge"
	publicstorage "github.com/floegence/floret/v7/storage"
	"github.com/floegence/floret/v7/storage/spi"
)

func TestOfflineSourceDomainVersionTracksLogicalFence(t *testing.T) {
	for _, test := range []struct {
		name        string
		version     string
		fingerprint string
		want        int
	}{
		{name: "logical19", version: legacyV19LogicalSchemaVersion, fingerprint: legacyV19LogicalSchemaFingerprint, want: 42},
		{name: "logical20", version: legacyV20LogicalSchemaVersion, fingerprint: legacyV20LogicalSchemaFingerprint, want: 43},
		{name: "logical21", version: legacyV21LogicalSchemaVersion, fingerprint: legacyV21LogicalSchemaFingerprint, want: 44},
		{name: "logical22", version: legacyV22LogicalSchemaVersion, fingerprint: legacyV22LogicalSchemaFingerprint, want: 45},
		{name: "logical23", version: logicalSchemaVersion, fingerprint: logicalSchemaFingerprint, want: 46},
	} {
		t.Run(test.name, func(t *testing.T) {
			backend, err := storagebridge.Open(t.Context(), storagebridge.Source(publicstorage.Memory()))
			if err != nil {
				t.Fatal(err)
			}
			defer backend.Close()
			marker, err := json.Marshal(logicalSchemaEnvelope{Version: test.version, Fingerprint: test.fingerprint})
			if err != nil {
				t.Fatal(err)
			}
			if err := backend.Update(t.Context(), func(tx spi.WriteTx) error {
				return tx.Put(logicalSchemaNamespace, []byte(logicalSchemaKey), marker)
			}); err != nil {
				t.Fatal(err)
			}
			if err := backend.View(t.Context(), func(tx spi.ReadTx) error {
				got, err := OfflineSourceDomainVersion(tx)
				if err != nil || got != test.want {
					t.Fatalf("domain version=%d err=%v, want %d", got, err, test.want)
				}
				checkErr := CheckOfflineLayoutLogicalSchema(tx)
				if test.version == logicalSchemaVersion {
					if checkErr != nil {
						t.Fatalf("current logical fence rejected: %v", checkErr)
					}
				} else if !errors.Is(checkErr, spi.ErrMigrationRequired) {
					t.Fatalf("legacy logical fence error=%v", checkErr)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}
