package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"time"

	"github.com/floegence/floret/v7/internal/threadsqlite"
	"github.com/floegence/floret/v7/storage/spi"
)

type threadSQLiteSource struct{ path string }

type memoryThreads struct{}

// ThreadMemory keeps the indexed thread catalog and member journals in RAM for the lifetime of each opened backend.
func ThreadMemory() Source { return NewSource(memoryThreads{}) }

func (memoryThreads) Open(ctx context.Context) (spi.Backend, error) {
	backend, err := threadsqlite.OpenMemoryMembers(ctx)
	if err != nil {
		return nil, err
	}
	return backend, nil
}

// ThreadSQLite opens a local environment with one SQLite history per thread.
// The absolute path names its fixed version fence. Its sibling .d directory
// belongs to the same store. Neither part is a standalone environment backup.
func ThreadSQLite(path string) Source { return NewSource(threadSQLiteSource{path}) }

func (source threadSQLiteSource) Open(ctx context.Context) (spi.Backend, error) {
	path := source.path
	if ctx == nil || !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return nil, spi.ErrInvalidArgument
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	open := threadsqlite.OpenMemberCatalog
	if _, err := os.Lstat(path); errors.Is(err, os.ErrNotExist) {
		if _, err := os.Lstat(path + ".d"); !errors.Is(err, os.ErrNotExist) {
			return nil, errors.Join(threadsqlite.ErrFileIdentity, err)
		}
		open = threadsqlite.CreateMemberCatalog
	} else if err != nil {
		return nil, err
	}
	catalog, err := open(ctx, path)
	if err != nil {
		return nil, err
	}
	files, err := threadsqlite.NewMemberFiles(path+".d", catalog.Store, 16, 4, time.Minute)
	if err != nil {
		return nil, errors.Join(err, catalog.Close())
	}
	return &threadsqlite.Backend{ThreadViews: threadsqlite.ThreadViews{Catalog: catalog, Files: files}}, nil
}
