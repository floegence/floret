package runtime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/sessiontree"
	"github.com/floegence/floret/v7/internal/storagebridge"
	"github.com/floegence/floret/v7/internal/storagecodec"
	publicstorage "github.com/floegence/floret/v7/storage"
	"github.com/floegence/floret/v7/storage/spi"
)

const releasedV11Fingerprint = "sha256:8c7b5edf140b2950900551ebf83cc70475a970109feba1c9148a6384691cf75a"

func logicalFenceFixture(t *testing.T, currentDomain bool) string {
	t.Helper()
	file := filepath.Join(t.TempDir(), "history.sqlite")
	if !currentDomain {
		raw, err := os.ReadFile("../internal/sessiontree/testdata/tool-names-v7.107.9/input.sqlite")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, raw, 0600); err != nil {
			t.Fatal(err)
		}
		return file
	}
	host, err := Open(t.Context(), Options{Storage: publicstorage.SQLite(file), DeferExecution: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := host.startup.wait(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := host.store.repo.CreateThread(t.Context(), sessiontree.ThreadMeta{ID: "retained", CreatedAt: time.Now().UTC()}); err != nil {
		t.Fatal(err)
	}
	if _, err := host.store.repo.Append(t.Context(), sessiontree.Entry{ID: "retained-entry", ThreadID: "retained", Type: sessiontree.EntryUserMessage, Message: session.Message{Role: session.User, Content: "preserve canonical fact"}}, sessiontree.AppendOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := host.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", file)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	old, _ := json.Marshal(logicalSchemaEnvelope{Version: "11", Fingerprint: releasedV11Fingerprint})
	if _, err := db.Exec("UPDATE floret_backend_records SET value=? WHERE namespace=? AND key=?", old, logicalSchemaNamespace, []byte(logicalSchemaKey)); err != nil {
		t.Fatal(err)
	}
	return file
}

func logicalFenceDigest(t *testing.T, file string, includeLogical bool) [32]byte {
	return logicalFenceDigestFiltered(t, file, includeLogical, true)
}

func logicalFenceDigestFiltered(t *testing.T, file string, includeLogical, includeDomainManifest bool) [32]byte {
	t.Helper()
	db, err := sql.Open("sqlite", file)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.Query("SELECT namespace,key,value FROM floret_backend_records ORDER BY namespace,key")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	hash := sha256.New()
	for rows.Next() {
		var namespace string
		var key, value []byte
		if err := rows.Scan(&namespace, &key, &value); err != nil {
			t.Fatal(err)
		}
		if !includeLogical && namespace == logicalSchemaNamespace && bytes.Equal(key, []byte(logicalSchemaKey)) {
			continue
		}
		if !includeDomainManifest && namespace == "floret.domain.sessiontree.v17" && bytes.Equal(key, storagecodec.Tuple(storagecodec.TupleString("manifest"))) {
			continue
		}
		fmt.Fprintf(hash, "%d:%s%d:", len(namespace), namespace, len(key))
		hash.Write(key)
		fmt.Fprintf(hash, "%d:", len(value))
		hash.Write(value)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	var digest [32]byte
	copy(digest[:], hash.Sum(nil))
	return digest
}

func logicalFenceDomainManifestVersion(t *testing.T, tx spi.ReadTx) int {
	t.Helper()
	encoded, err := tx.Get("floret.domain.sessiontree.v17", storagecodec.Tuple(storagecodec.TupleString("manifest")))
	if err != nil {
		t.Fatal(err)
	}
	payload, err := storagecodec.DecodeEnvelope(encoded, "sessiontree-v46-manifest")
	if err != nil {
		t.Fatal(err)
	}
	var record struct {
		Version int             `json:"version"`
		Kind    string          `json:"kind"`
		Value   json.RawMessage `json:"value"`
	}
	if err := json.Unmarshal(payload, &record); err != nil || record.Version != 32 || record.Kind != "manifest" {
		t.Fatalf("domain manifest record=%+v err=%v", record, err)
	}
	var manifest struct {
		Version int `json:"version"`
	}
	if err := json.Unmarshal(record.Value, &manifest); err != nil {
		t.Fatal(err)
	}
	return manifest.Version
}

func downgradeCurrentFence(t *testing.T, file string, version int) {
	t.Helper()
	db, err := sql.Open("sqlite", file)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var encoded []byte
	manifestKey := storagecodec.Tuple(storagecodec.TupleString("manifest"))
	if err := db.QueryRow("SELECT value FROM floret_backend_records WHERE namespace=? AND key=?", "floret.domain.sessiontree.v17", manifestKey).Scan(&encoded); err != nil {
		t.Fatal(err)
	}
	payload, err := storagecodec.DecodeEnvelope(encoded, "sessiontree-v46-manifest")
	if err != nil {
		t.Fatal(err)
	}
	var record struct {
		Version int             `json:"version"`
		Kind    string          `json:"kind"`
		Value   json.RawMessage `json:"value"`
	}
	if err := json.Unmarshal(payload, &record); err != nil {
		t.Fatal(err)
	}
	var manifest struct {
		MigrationTime   int64  `json:"migration_time,omitempty"`
		Version         int    `json:"version"`
		Sequence        int64  `json:"sequence"`
		SourceVersion   int    `json:"source_version,omitempty"`
		MigrationPhase  string `json:"migration_phase,omitempty"`
		MigrationCursor []byte `json:"migration_cursor,omitempty"`
		MigrationRoots  int64  `json:"migration_roots,omitempty"`
	}
	if err := json.Unmarshal(record.Value, &manifest); err != nil || record.Version != 32 || record.Kind != "manifest" || manifest.Version != 46 {
		t.Fatalf("unexpected current manifest record %+v %+v: %v", record, manifest, err)
	}
	manifest.Version = version + 23
	record.Value, err = json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	payload, err = json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err = storagecodec.EncodeEnvelope(fmt.Sprintf("sessiontree-v%d-manifest", manifest.Version), payload)
	if err != nil {
		t.Fatal(err)
	}
	marker := logicalSchemaEnvelope{Version: legacyV20LogicalSchemaVersion, Fingerprint: legacyV20LogicalSchemaFingerprint}
	if version == 21 {
		marker = logicalSchemaEnvelope{Version: legacyV21LogicalSchemaVersion, Fingerprint: legacyV21LogicalSchemaFingerprint}
	}
	if version == 22 {
		marker = logicalSchemaEnvelope{Version: legacyV22LogicalSchemaVersion, Fingerprint: legacyV22LogicalSchemaFingerprint}
	}
	if version == 23 {
		marker = logicalSchemaEnvelope{Version: legacyV23LogicalSchemaVersion, Fingerprint: legacyV23LogicalSchemaFingerprint}
	}
	logical, err := json.Marshal(marker)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec("UPDATE floret_backend_records SET value=? WHERE namespace=? AND key=?", encoded, "floret.domain.sessiontree.v17", manifestKey); err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}
	if _, err := tx.Exec("UPDATE floret_backend_records SET value=? WHERE namespace=? AND key=?", logical, logicalSchemaNamespace, []byte(logicalSchemaKey)); err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

func TestLogicalV11FencePreservesCurrentRecordsAndBoundedRestart(t *testing.T) {
	file := logicalFenceFixture(t, true)
	before := logicalFenceDigest(t, file, false)
	for round := range 2 {
		counts := &startupScanCounts{}
		host, err := Open(t.Context(), Options{Storage: publicstorage.NewSource(startupCountingSource{source: publicstorage.SQLite(file), counts: counts}), DeferExecution: true})
		if err != nil {
			t.Fatal(err)
		}
		if err := host.startup.wait(t.Context()); err != nil {
			t.Fatal(err)
		}
		var envelope logicalSchemaEnvelope
		if err := host.backend.View(t.Context(), func(tx spi.ReadTx) error {
			raw, err := tx.Get(logicalSchemaNamespace, []byte(logicalSchemaKey))
			if err != nil {
				return err
			}
			return json.Unmarshal(raw, &envelope)
		}); err != nil {
			t.Fatal(err)
		}
		if envelope.Version != logicalSchemaVersion || envelope.Fingerprint == releasedV11Fingerprint {
			t.Fatalf("logical fence missing: %+v", envelope)
		}
		if counts.valueBytesRead() > 32<<10 || counts.recordsRead() > 80 {
			t.Fatalf("unbounded round %d startup: records=%d bytes=%d", round, counts.recordsRead(), counts.valueBytesRead())
		}
		if err := host.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
		if got := logicalFenceDigest(t, file, false); got != before {
			t.Fatalf("canonical records changed on logical-only upgrade/restart %d", round)
		}
	}
}

func TestLogicalV11ReleasedDomainMigratesAndRestarts(t *testing.T) {
	file := logicalFenceFixture(t, false)
	for round := range 2 {
		host, err := Open(t.Context(), Options{Storage: publicstorage.SQLite(file), DeferExecution: true})
		if err != nil {
			t.Fatal(err)
		}
		if err := host.startup.wait(t.Context()); err != nil {
			t.Fatal(err)
		}
		state, err := inspectLogicalSchema(t.Context(), host.backend)
		if err != nil || state != logicalSchemaCurrent {
			t.Fatalf("round %d schema: %s %v", round, state, err)
		}
		if err := host.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
}

func TestLogicalV20DomainUpgradeAndFencePreserveRecords(t *testing.T) {
	testDomainUpgradeAndFencePreserveRecords(t, 20)
}
func TestLogicalV21DomainUpgradeAndFencePreserveRecords(t *testing.T) {
	testDomainUpgradeAndFencePreserveRecords(t, 21)
}
func TestLogicalV22DomainUpgradeAndFencePreserveRecords(t *testing.T) {
	testDomainUpgradeAndFencePreserveRecords(t, 22)
}
func TestLogicalV23DomainUpgradeAndFencePreserveRecords(t *testing.T) {
	testDomainUpgradeAndFencePreserveRecords(t, 23)
}
func testDomainUpgradeAndFencePreserveRecords(t *testing.T, version int) {
	file := logicalFenceFixture(t, true)
	downgradeCurrentFence(t, file, version)
	canonicalBefore := logicalFenceDigestFiltered(t, file, false, false)
	var upgradedBefore [32]byte
	for round := range 2 {
		counts := &startupScanCounts{}
		host, err := Open(t.Context(), Options{Storage: publicstorage.NewSource(startupCountingSource{source: publicstorage.SQLite(file), counts: counts}), DeferExecution: true})
		if err != nil {
			t.Fatal(err)
		}
		if err := host.startup.wait(t.Context()); err != nil {
			t.Fatal(err)
		}
		state, err := inspectLogicalSchema(t.Context(), host.backend)
		if err != nil || state != logicalSchemaCurrent {
			t.Fatalf("round %d logical schema: %s %v", round, state, err)
		}
		if err := host.backend.View(t.Context(), func(tx spi.ReadTx) error {
			if got := logicalFenceDomainManifestVersion(t, tx); got != 46 {
				t.Fatalf("round %d domain schema=%d, want 46", round, got)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if got, err := host.store.repo.Entry(t.Context(), "retained", "retained-entry"); err != nil || got.Message.Content != "preserve canonical fact" {
			t.Fatalf("round %d canonical fact=%+v err=%v", round, got, err)
		}
		if counts.recordsRead() > 80 || counts.valueBytesRead() > 32<<10 {
			t.Fatalf("round %d unbounded migration read: records=%d bytes=%d", round, counts.recordsRead(), counts.valueBytesRead())
		}
		if err := host.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
		if got := logicalFenceDigestFiltered(t, file, false, false); got != canonicalBefore {
			t.Fatalf("round %d migration rewrote canonical records", round)
		}
		if round == 0 {
			upgradedBefore = logicalFenceDigest(t, file, true)
		} else if got := logicalFenceDigest(t, file, true); got != upgradedBefore {
			t.Fatal("current restart rewrote upgraded records")
		}
	}
}

func TestLogicalV20RequiresExactReleasedFingerprint(t *testing.T) {
	testReleasedLogicalFingerprint(t, legacyV20LogicalSchemaVersion, legacyV20LogicalSchemaFingerprint)
}

func TestLogicalV20DomainUpgradeAndFenceRollBackTogether(t *testing.T) {
	testDomainUpgradeAndFenceRollBackTogether(t, 20)
}
func TestLogicalV21DomainUpgradeAndFenceRollBackTogether(t *testing.T) {
	testDomainUpgradeAndFenceRollBackTogether(t, 21)
}
func TestLogicalV22DomainUpgradeAndFenceRollBackTogether(t *testing.T) {
	testDomainUpgradeAndFenceRollBackTogether(t, 22)
}
func TestLogicalV23DomainUpgradeAndFenceRollBackTogether(t *testing.T) {
	testDomainUpgradeAndFenceRollBackTogether(t, 23)
}
func testDomainUpgradeAndFenceRollBackTogether(t *testing.T, version int) {
	for _, failure := range []string{"write", "cancel", "panic", "fingerprint", "future-domain"} {
		t.Run(failure, func(t *testing.T) {
			file := logicalFenceFixture(t, true)
			downgradeCurrentFence(t, file, version)
			backend, err := storagebridge.Open(t.Context(), storagebridge.Source(publicstorage.SQLite(file)))
			if err != nil {
				t.Fatal(err)
			}
			defer backend.Close()
			if failure == "fingerprint" || failure == "future-domain" {
				if err := backend.Update(t.Context(), func(tx spi.WriteTx) error {
					if failure == "fingerprint" {
						marker, err := json.Marshal(logicalSchemaEnvelope{Version: strconv.Itoa(version), Fingerprint: "drift"})
						if err != nil {
							return err
						}
						return tx.Put(logicalSchemaNamespace, []byte(logicalSchemaKey), marker)
					}
					future, err := storagecodec.EncodeEnvelope("sessiontree-v999-record", []byte(`{"version":999,"kind":"manifest","value":{"version":999,"sequence":0}}`))
					if err != nil {
						return err
					}
					return tx.Put("floret.domain.sessiontree.v17", storagecodec.Tuple(storagecodec.TupleString("manifest")), future)
				}); err != nil {
					t.Fatal(err)
				}
			}
			before := logicalFenceDigest(t, file, true)
			injected := errors.New("v20 logical fence publication rejected")
			var owned spi.Backend = backend
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			switch failure {
			case "write":
				owned = startupFailingBackend{Backend: backend, err: injected}
			case "cancel":
				owned = logicalFenceCancelBackend{Backend: backend, cancel: cancel}
			case "panic":
				owned = startupPanickingBackend{Backend: backend}
			case "fingerprint", "future-domain":
				owned = logicalFenceNoCloseBackend{Backend: backend}
			}
			var host *Host
			var openErr error
			panicked := false
			func() {
				defer func() {
					if recover() != nil {
						panicked = true
					}
				}()
				host, openErr = Open(ctx, Options{Storage: publicstorage.NewSource(startupBackendSource{backend: owned}), DeferExecution: true})
			}()
			if host != nil {
				defer host.Shutdown(context.Background())
				t.Fatal("failed v20 upgrade returned a Host")
			}
			switch failure {
			case "panic":
				if !panicked {
					t.Fatal("migration panic not propagated")
				}
			case "write":
				if !errors.Is(openErr, injected) {
					t.Fatalf("migration failure=%v", openErr)
				}
			case "cancel":
				if !errors.Is(openErr, context.Canceled) {
					t.Fatalf("migration failure=%v", openErr)
				}
			case "fingerprint":
				if !errors.Is(openErr, ErrUnsupportedSchema) {
					t.Fatalf("migration failure=%v", openErr)
				}
			case "future-domain":
				if openErr == nil {
					t.Fatal("future domain accepted")
				}
			}
			if got := logicalFenceDigest(t, file, true); got != before {
				t.Fatal("failed v20 upgrade changed source records")
			}
		})
	}
}

func TestLogicalV11DomainUpgradeAndFenceRollBackTogether(t *testing.T) {
	for _, failure := range []string{"write", "cancel", "panic", "fingerprint", "future-domain"} {
		t.Run(failure, func(t *testing.T) {
			file := logicalFenceFixture(t, false)
			backend, err := storagebridge.Open(t.Context(), storagebridge.Source(publicstorage.SQLite(file)))
			if err != nil {
				t.Fatal(err)
			}
			defer backend.Close()
			if failure == "fingerprint" || failure == "future-domain" {
				err := backend.Update(t.Context(), func(tx spi.WriteTx) error {
					if failure == "fingerprint" {
						raw, _ := json.Marshal(logicalSchemaEnvelope{Version: "11", Fingerprint: "drift"})
						return tx.Put(logicalSchemaNamespace, []byte(logicalSchemaKey), raw)
					}
					raw, err := storagecodec.EncodeEnvelope("sessiontree-v999-record", []byte(`{"version":999,"kind":"manifest","value":{"version":999,"sequence":0}}`))
					if err != nil {
						return err
					}
					return tx.Put("floret.domain.sessiontree.v17", storagecodec.Tuple(storagecodec.TupleString("manifest")), raw)
				})
				if err != nil {
					t.Fatal(err)
				}
			}
			before := logicalFenceDigest(t, file, true)
			injected := errors.New("logical fence publication rejected")
			var owned spi.Backend = startupFailingBackend{Backend: backend, err: injected}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			switch failure {
			case "panic":
				owned = startupPanickingBackend{Backend: backend}
			case "cancel":
				owned = logicalFenceCancelBackend{Backend: backend, cancel: cancel}
			case "fingerprint", "future-domain":
				owned = logicalFenceNoCloseBackend{Backend: backend}
			}
			var host *Host
			panicked := false
			func() {
				defer func() {
					if recover() != nil {
						panicked = true
					}
				}()
				host, err = Open(ctx, Options{Storage: publicstorage.NewSource(startupBackendSource{backend: owned}), DeferExecution: true})
			}()
			if host != nil {
				defer host.Shutdown(context.Background())
				t.Fatal("failed upgrade returned a host")
			}
			switch failure {
			case "panic":
				if !panicked {
					t.Fatal("panic not propagated")
				}
			case "write":
				if !errors.Is(err, injected) {
					t.Fatalf("failure=%v", err)
				}
			case "cancel":
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("failure=%v", err)
				}
			case "fingerprint":
				if !errors.Is(err, ErrUnsupportedSchema) {
					t.Fatalf("failure=%v", err)
				}
			case "future-domain":
				if err == nil {
					t.Fatal("future domain accepted")
				}
			}
			if got := logicalFenceDigest(t, file, true); got != before {
				t.Fatal("failed upgrade changed source records")
			}
		})
	}
}

type logicalFenceNoCloseBackend struct{ spi.Backend }

func (logicalFenceNoCloseBackend) Close() error { return nil }

type logicalFenceCancelBackend struct {
	spi.Backend
	cancel context.CancelFunc
}

func (logicalFenceCancelBackend) Close() error { return nil }
func (b logicalFenceCancelBackend) Update(ctx context.Context, mutate func(spi.WriteTx) error) error {
	return b.Backend.Update(ctx, func(tx spi.WriteTx) error {
		if err := mutate(tx); err != nil {
			return err
		}
		b.cancel()
		return ctx.Err()
	})
}

func TestLogicalFenceRejectsFutureVersionsWithoutReclassifyingReservedMigration(t *testing.T) {
	current, err := strconv.Atoi(logicalSchemaVersion)
	if err != nil {
		t.Fatal(err)
	}
	for _, version := range []string{strconv.Itoa(current + 1), "16", "999"} {
		t.Run(version, func(t *testing.T) {
			backend, err := storagebridge.Open(t.Context(), storagebridge.Source(publicstorage.Memory()))
			if err != nil {
				t.Fatal(err)
			}
			defer backend.Close()
			raw, _ := json.Marshal(logicalSchemaEnvelope{Version: version, Fingerprint: "unrecognized"})
			if err := backend.Update(t.Context(), func(tx spi.WriteTx) error { return tx.Put(logicalSchemaNamespace, []byte(logicalSchemaKey), raw) }); err != nil {
				t.Fatal(err)
			}
			_, err = inspectLogicalSchema(t.Context(), backend)
			if version == "16" {
				if !errors.Is(err, ErrMigrationRequired) || errors.Is(err, ErrStoreTooNew) {
					t.Fatalf("reserved migration classification: %v", err)
				}
			} else if !errors.Is(err, ErrStoreTooNew) || !errors.Is(err, ErrUnsupportedSchema) {
				t.Fatalf("future classification: %v", err)
			}
			if err := backend.View(t.Context(), func(tx spi.ReadTx) error {
				got, err := tx.Get(logicalSchemaNamespace, []byte(logicalSchemaKey))
				if err != nil {
					return err
				}
				if !bytes.Equal(got, raw) {
					t.Fatal("inspection mutated marker")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestLogicalV12MigrationPreservesRecords(t *testing.T) {
	file := logicalFenceFixture(t, true)
	db, err := sql.Open("sqlite", file)
	if err != nil {
		t.Fatal(err)
	}
	old, _ := json.Marshal(logicalSchemaEnvelope{Version: legacyV12LogicalSchemaVersion, Fingerprint: legacyV12LogicalSchemaFingerprint})
	if _, err = db.Exec("UPDATE floret_backend_records SET value=? WHERE namespace=? AND key=?", old, logicalSchemaNamespace, []byte(logicalSchemaKey)); err != nil {
		t.Fatal(err)
	}
	db.Close()
	before := logicalFenceDigest(t, file, false)
	host, err := Open(t.Context(), Options{Storage: publicstorage.SQLite(file), DeferExecution: true})
	if err != nil {
		t.Fatal(err)
	}
	if err = host.startup.wait(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err = host.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if logicalFenceDigest(t, file, false) != before {
		t.Fatal("v12 upgrade changed canonical records")
	}
}

func TestLogicalV13RequiresExactReleasedFingerprint(t *testing.T) {
	testReleasedLogicalFingerprint(t, "13", "sha256:7a09e39546c644327528d0058a4c4197fe3255252b5f82c4acc347b1e07108d1")
}

func TestLogicalV18RequiresExactReleasedFingerprint(t *testing.T) {
	testReleasedLogicalFingerprint(t, "18", "sha256:ce00957914f56291e2124364ddd0f5038a2e4303d0f0f8627bddcaa329db5861")
}

func testReleasedLogicalFingerprint(t *testing.T, version, released string) {
	t.Helper()
	for _, fingerprint := range []string{released, "drift", "sha256:71250f7c85f923bb962da4549e2f4f19654b0bdb4b39ea480c8bbba3b8fa2518"} {
		t.Run(fingerprint, func(t *testing.T) {
			file := logicalFenceFixture(t, true)
			db, err := sql.Open("sqlite", file)
			if err != nil {
				t.Fatal(err)
			}
			old, _ := json.Marshal(logicalSchemaEnvelope{Version: version, Fingerprint: fingerprint})
			_, err = db.Exec("UPDATE floret_backend_records SET value=? WHERE namespace=? AND key=?", old, logicalSchemaNamespace, []byte(logicalSchemaKey))
			if closeErr := db.Close(); closeErr != nil {
				t.Fatal(closeErr)
			}
			if err != nil {
				t.Fatal(err)
			}
			beforeAll, beforeDomain := logicalFenceDigest(t, file, true), logicalFenceDigest(t, file, false)
			for range 2 {
				host, err := Open(t.Context(), Options{Storage: publicstorage.SQLite(file), DeferExecution: true})
				if fingerprint != released {
					if host != nil || !errors.Is(err, ErrUnsupportedSchema) || errors.Is(err, ErrStoreTooNew) {
						t.Fatalf("invalid v%s fingerprint admitted or misclassified: %v", version, err)
					}
					if logicalFenceDigest(t, file, true) != beforeAll {
						t.Fatal("rejected source mutated")
					}
					continue
				}
				if err != nil {
					t.Fatal(err)
				}
				if err := host.startup.wait(t.Context()); err != nil {
					t.Fatal(err)
				}
				if state, err := inspectLogicalSchema(t.Context(), host.backend); err != nil || state != logicalSchemaCurrent {
					t.Fatalf("logical fence not published: %s %v", state, err)
				}
				if err := host.Shutdown(t.Context()); err != nil {
					t.Fatal(err)
				}
				if logicalFenceDigest(t, file, false) != beforeDomain {
					t.Fatalf("v%s upgrade/restart changed canonical records", version)
				}
			}
		})
	}
}

func TestLogicalV21RequiresExactReleasedFingerprint(t *testing.T) {
	testReleasedLogicalFingerprint(t, legacyV21LogicalSchemaVersion, legacyV21LogicalSchemaFingerprint)
}
func TestLogicalV22RequiresExactReleasedFingerprint(t *testing.T) {
	testReleasedLogicalFingerprint(t, legacyV22LogicalSchemaVersion, legacyV22LogicalSchemaFingerprint)
}
func TestLogicalV23RequiresExactReleasedFingerprint(t *testing.T) {
	testReleasedLogicalFingerprint(t, legacyV23LogicalSchemaVersion, legacyV23LogicalSchemaFingerprint)
}
