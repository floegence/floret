package runtime

import (
	"context"
	"testing"
	"time"

	"github.com/floegence/floret/v7/internal/storagebridge"
	"github.com/floegence/floret/v7/storage/spi"
)

type memberReadProbe struct{ spi.Backend }

func (memberReadProbe) UsesMemberJournals() bool { return true }
func (memberReadProbe) ViewThreadRecords(_ context.Context, _ storagebridge.ThreadRead, read func(spi.ReadTx) error) error {
	return read(nil)
}

func TestMemberHostAdmitsIndependentReadTransactions(t *testing.T) {
	backend := &serializedBackend{backend: memberReadProbe{}}
	entered, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- backend.ViewThreadRecords(t.Context(), storagebridge.ThreadRead{Thread: "export"}, func(spi.ReadTx) error { close(entered); <-release; return nil })
	}()
	<-entered
	defer func() {
		close(release)
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := backend.ViewThreadRecords(ctx, storagebridge.ThreadRead{Thread: "reading"}, func(spi.ReadTx) error { return nil }); err != nil {
		t.Fatal(err)
	}
}
