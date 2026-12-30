package sessiontree

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/floegence/floret/v7/internal/session/artifact"
	"github.com/floegence/floret/v7/storage/spi"
)

func TestOutputSnapshotRejectsConflictingCompleteness(t *testing.T) {
	valid := OutputSnapshot{SHA256: artifact.TextSHA256(""), Complete: true}
	if !validOutputSnapshot(valid) {
		t.Fatal("valid empty snapshot rejected")
	}
	for _, mutate := range []func(*OutputSnapshot){
		func(s *OutputSnapshot) { s.Complete = false },
		func(s *OutputSnapshot) { s.Reason = "interrupted" },
		func(s *OutputSnapshot) { s.ObservedBytes = 1 },
		func(s *OutputSnapshot) { s.SHA256 = strings.Repeat("z", 64) },
		func(s *OutputSnapshot) { s.Complete = false; s.Reason = "invented" },
	} {
		value := valid
		mutate(&value)
		if validOutputSnapshot(value) {
			t.Fatalf("invalid snapshot accepted: %+v", value)
		}
	}
}

func TestHostWorkStreamForkPinsPrefixAndReleasesReferences(t *testing.T) {
	backend, repo, attempt := canonicalSettlementFixture(t, true)
	work := HostWork{ID: "stream", ExecutorID: "executor", Invocation: attempt.Invocation, State: "bound", OutputStream: HostWorkOutputSourceID("thread", "stream")}
	if _, err := repo.BindHostWork(t.Context(), work); err != nil {
		t.Fatal(err)
	}
	in := HostWorkOutputAppend{ThreadID: "thread", WorkID: work.ID, ExecutorID: work.ExecutorID, Text: "first 世界\n"}
	source, err := repo.AppendHostWorkOutput(t.Context(), in)
	if err != nil {
		t.Fatal(err)
	}
	before := cloneMigrationRecords(backend.records)
	if _, err := repo.AppendHostWorkOutput(t.Context(), in); !errors.Is(err, ErrRequestConflict) {
		t.Fatal("stale watermark appended", err)
	}
	if !reflect.DeepEqual(before, backend.records) {
		t.Fatal("conflict mutated capture")
	}
	if _, err := repo.FinishEffectDispatch(t.Context(), canonicalEffectRequest(attempt)); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Fork(t.Context(), ForkOptions{SourceThreadID: "thread", NewThreadID: "fork", Now: time.Now()}); err != nil {
		t.Fatal(err)
	}
	in.Offset = source.ObservedBytes
	in.Text = "last 🌸\n"
	source, err = repo.AppendHostWorkOutput(t.Context(), in)
	if err != nil {
		t.Fatal(err)
	}
	req := HostWorkOutputRequest{ThreadID: "fork", WorkID: work.ID, MaxBytes: 8000}
	page, err := repo.ReadHostWorkOutputPage(t.Context(), req)
	if err != nil || page.Text != "first 世界\n" || !page.Source.Sealed || page.Source.Reason != "interrupted" {
		t.Fatalf("fork watermark changed: %+v %v", page, err)
	}
	in.ThreadID = "fork"
	in.Offset = source.ObservedBytes
	if _, err := repo.AppendHostWorkOutput(t.Context(), in); !errors.Is(err, ErrInvalidThreadAuthority) {
		t.Fatalf("fork appended: %v", err)
	}
	if _, err := repo.SettleHostWork(t.Context(), HostWorkSettlement{ThreadID: "thread", ID: work.ID, ExecutorID: work.ExecutorID, State: "completed", Notice: "completed"}); err != nil {
		t.Fatal(err)
	}
	req.ThreadID = "thread"
	chunks, err := repo.ReadHostWorkOutputChunks(t.Context(), req, 0)
	if err != nil || len(chunks.Chunks) != 2 || !chunks.Source.Sealed || chunks.Source.Reason != "" {
		t.Fatalf("complete chunks: %+v %v", chunks, err)
	}
	req.MaxBytes = len("first 世界\n")
	first, err := repo.ReadHostWorkOutputChunks(t.Context(), req, 0)
	if err != nil || !first.HasMore || len(first.Chunks) != 1 || first.Chunks[0].Seq != 1 {
		t.Fatalf("first contiguous chunk: %+v %v", first, err)
	}
	last, err := repo.ReadHostWorkOutputChunks(t.Context(), req, 1)
	if err != nil || last.HasMore || len(last.Chunks) != 1 || last.Chunks[0].Seq != 2 || last.Chunks[0].Text != "last 🌸\n" {
		t.Fatalf("last contiguous chunk: %+v %v", last, err)
	}
	req.MaxBytes = 8000
	if _, err := repo.Fork(t.Context(), ForkOptions{SourceThreadID: "thread", NewThreadID: "inherited", Now: time.Now()}); err != nil {
		t.Fatal(err)
	}
	copied := work.Invocation
	copied.ThreadID = "inherited"
	origin := WorkOrigin{TurnID: copied.TurnID, RunID: copied.RunID, ToolCallID: copied.ToolCallID, EffectAttemptID: effectAttemptID(copied)}
	if _, _, err := repo.ReadSettledWorkOutput(t.Context(), HostWorkOutputRequest{ThreadID: "inherited", WorkID: work.ID, MaxBytes: 8000}, 0, origin); !errors.Is(err, ErrInvalidThreadAuthority) {
		t.Fatal("accepted inherited binding", err)
	}
	if _, err := repo.DeleteRootTree(t.Context(), "inherited"); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.DeleteRootTree(t.Context(), "thread"); err != nil {
		t.Fatal(err)
	}
	req.ThreadID = "fork"
	if retained, err := repo.ReadHostWorkOutputPage(t.Context(), req); err != nil || retained.Text != "first 世界\n" {
		t.Fatalf("source deletion lost fork: %+v %v", retained, err)
	}
	if err := backend.View(t.Context(), func(tx spi.ReadTx) error {
		retained, err := readOutputSource(tx, source.ID)
		if err != nil {
			return err
		}
		if retained.References != 1 {
			t.Fatal("fork reference not retained")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.DeleteRootTree(t.Context(), "fork"); err != nil {
		t.Fatal(err)
	}
	if err := backend.View(t.Context(), func(tx spi.ReadTx) error {
		_, err := readOutputSource(tx, source.ID)
		if !errors.Is(err, spi.ErrNotFound) {
			t.Fatal("source survived last release", err)
		}
		used, err := outputStoreUsage(tx)
		if used != 0 {
			t.Fatal("quota not released")
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

func TestHostWorkStreamAppendRollbackAndCorruptPage(t *testing.T) {
	backend, repo, attempt := canonicalSettlementFixture(t, true)
	work := HostWork{ID: "stream", ExecutorID: "executor", Invocation: attempt.Invocation, State: "bound", OutputStream: HostWorkOutputSourceID("thread", "stream")}
	if _, err := repo.BindHostWork(t.Context(), work); err != nil {
		t.Fatal(err)
	}
	before := cloneMigrationRecords(backend.records)
	failure := errors.New("disk failure")
	repo.backend = &domainCommitBoundaryBackend{Backend: backend, afterCallback: func() error { return failure }}
	in := HostWorkOutputAppend{ThreadID: "thread", WorkID: work.ID, ExecutorID: work.ExecutorID, Text: "preserved"}
	if _, err := repo.AppendHostWorkOutput(t.Context(), in); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(before, backend.records) {
		t.Fatal("watermark advanced before commit")
	}
	repo.backend = backend
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := repo.AppendHostWorkOutput(ctx, in); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := repo.AppendHostWorkOutput(t.Context(), in); err != nil {
		t.Fatal(err)
	}
	origin := WorkOrigin{TurnID: work.Invocation.TurnID, RunID: work.Invocation.RunID, ToolCallID: work.Invocation.ToolCallID, EffectAttemptID: attempt.EffectAttemptID}
	req := HostWorkOutputRequest{ThreadID: "thread", WorkID: work.ID, MaxBytes: 8000}
	if _, _, err := repo.ReadSettledWorkOutput(t.Context(), req, 0, origin); err == nil {
		t.Fatal("read unsettled work")
	}
	if _, err := repo.SettleHostWork(t.Context(), HostWorkSettlement{ID: work.ID, ThreadID: "thread", ExecutorID: work.ExecutorID, State: "unknown", OutputUnavailable: true, Notice: "unknown"}); err != nil {
		t.Fatal(err)
	}
	if w, p, err := repo.ReadSettledWorkOutput(t.Context(), req, 0, origin); err != nil || w.State != "unknown" || !p.Source.Sealed || p.Source.Reason != "interrupted" {
		t.Fatal(w, p, err)
	}
	if err := backend.Update(t.Context(), func(tx spi.WriteTx) error {
		return putOutputRecord(tx, outputChunkKey(work.OutputStream, 1), OutputSourceChunk{Seq: 1, Text: "corrupted", SHA256: strings.Repeat("0", 64)})
	}); err != nil {
		t.Fatal(err)
	}
	if _, p, err := repo.ReadSettledWorkOutput(t.Context(), req, 0, origin); !errors.Is(err, ErrAuthorityCorrupt) || len(p.Chunks) != 0 {
		t.Fatal("returned damaged evidence", p, err)
	}
	if _, err := repo.ReadHostWorkOutputPage(t.Context(), HostWorkOutputRequest{ThreadID: "thread", WorkID: work.ID, MaxBytes: 8000}); !errors.Is(err, ErrAuthorityCorrupt) {
		t.Fatal("corruption presented as EOF", err)
	}
}

func TestSmallArchivedOutputUsesSourceQuota(t *testing.T) {
	backend, repo, attempt := canonicalSettlementFixture(t, true)
	if err := backend.Update(t.Context(), func(tx spi.WriteTx) error { return putOutputRecord(tx, outputUsageKey(), outputStoreMaxBytes) }); err != nil {
		t.Fatal(err)
	}
	req := canonicalEffectRequest(attempt)
	req.FullOutput = &artifact.FullOutput{Text: "small retained source"}
	got, err := repo.FinishEffectDispatch(t.Context(), req)
	if err != nil || got.Artifact != nil || got.Result.Message.ToolResult.OutputUnavailable != "storage_limit" || got.Attempt.State != EffectAttemptCompleted {
		t.Fatalf("small artifact bypassed quota: %+v %v", got, err)
	}
}

func TestArtifactQuotaFailurePreservesConfirmedEffect(t *testing.T) {
	backend, repo, attempt := canonicalSettlementFixture(t, true)
	if err := backend.Update(t.Context(), func(tx spi.WriteTx) error { return putOutputRecord(tx, outputUsageKey(), outputStoreMaxBytes) }); err != nil {
		t.Fatal(err)
	}
	req := canonicalEffectRequest(attempt)
	req.FullOutput = &artifact.FullOutput{Text: strings.Repeat("x", 100000)}
	got, err := repo.FinishEffectDispatch(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	if got.Artifact != nil || got.Result.Message.ToolResult.OutputUnavailable != "storage_limit" || got.Attempt.State != EffectAttemptCompleted {
		t.Fatalf("output loss changed execution: %+v", got)
	}
	replay, err := repo.FinishEffectDispatch(t.Context(), req)
	if err != nil || !replay.Replayed {
		t.Fatalf("result replay: %+v %v", replay, err)
	}
	if err := backend.View(t.Context(), func(tx spi.ReadTx) error {
		_, err := readOutputSource(tx, outputSourceID("thread", "unused"))
		if !errors.Is(err, spi.ErrNotFound) {
			t.Fatal(err)
		}
		used, err := outputStoreUsage(tx)
		if used != outputStoreMaxBytes {
			t.Fatal("partial retention committed")
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
}
