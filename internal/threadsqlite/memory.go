package threadsqlite

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"math"
	"sync"
	"time"

	"github.com/floegence/floret/v7/storage/spi"
	"golang.org/x/sync/semaphore"
)

type memoryMembers struct {
	mu     sync.Mutex
	owners map[FileID]*sql.DB
	store  FileID
}

func memoryAddress(store FileID, name string) string {
	return "file:/floret-" + hex.EncodeToString(store[:]) + "-" + name + "?vfs=memdb&_pragma=foreign_keys(ON)&_pragma=trusted_schema(OFF)&_pragma=temp_store(MEMORY)&_pragma=synchronous(FULL)"
}

func OpenMemoryMembers(ctx context.Context) (*Backend, error) {
	if ctx == nil {
		return nil, spi.ErrInvalidArgument
	}
	var store FileID
	if _, err := rand.Read(store[:]); err != nil {
		return nil, err
	}
	address := memoryAddress(store, "catalog")
	db, err := sql.Open("sqlite", address)
	if err != nil {
		return nil, err
	}
	owner, err := db.Conn(ctx)
	if err != nil {
		return nil, errors.Join(err, db.Close())
	}
	catalog := &Catalog{db: db, owner: owner, path: address, volatile: true, Store: store, gate: make(chan struct{}, 1), snapshots: semaphore.NewWeighted(math.MaxInt64)}
	err = initializeCatalogMode(ctx, owner, store, memberCatalogVersion, "memory", []string{metadataSchema, recordsSchema, routesSchema, decisionsSchema, stagingSchema})
	if err != nil {
		return nil, errors.Join(err, catalog.Close())
	}
	files := &Files{store: store, format: memberFileFormat(), volatile: &memoryMembers{owners: make(map[FileID]*sql.DB), store: store}, peerReads: make(chan struct{}, 1)}
	files.pool, err = newFilePool(16, 4, time.Minute, files.open)
	if err != nil {
		return nil, errors.Join(err, catalog.Close())
	}
	return &Backend{ThreadViews: ThreadViews{Catalog: catalog, Files: files}}, nil
}

func (files *Files) journalMode() string {
	if files.volatile != nil {
		return "memory"
	}
	return "delete"
}

func (members *memoryMembers) address(file FileID) (string, error) {
	members.mu.Lock()
	defer members.mu.Unlock()
	if members.owners[file] == nil {
		return "", ErrFileIdentity
	}
	return memoryAddress(members.store, hex.EncodeToString(file[:])), nil
}

func (files *Files) createMemoryMember(ctx context.Context, ref Reference) (*sql.DB, error) {
	members := files.volatile
	members.mu.Lock()
	defer members.mu.Unlock()
	if members.owners[ref.File] != nil {
		return nil, spi.ErrConflict
	}
	address := memoryAddress(files.store, hex.EncodeToString(ref.File[:]))
	owner, err := sql.Open("sqlite", address)
	if err != nil {
		return nil, err
	}
	owner.SetMaxOpenConns(1)
	if err := files.initialize(ctx, owner, ref); err != nil {
		return nil, errors.Join(err, owner.Close())
	}
	db, err := sql.Open("sqlite", address)
	if err != nil {
		return nil, errors.Join(err, owner.Close())
	}
	db.SetMaxOpenConns(1)
	members.owners[ref.File] = owner
	return db, nil
}

func (members *memoryMembers) remove(file FileID) error {
	members.mu.Lock()
	defer members.mu.Unlock()
	if owner := members.owners[file]; owner != nil {
		delete(members.owners, file)
		return owner.Close()
	}
	return nil
}

func (members *memoryMembers) close() error {
	members.mu.Lock()
	defer members.mu.Unlock()
	var result error
	for file, owner := range members.owners {
		result = errors.Join(result, owner.Close())
		delete(members.owners, file)
	}
	return result
}
