package sessiontree

import (
	"database/sql"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/threadsqlite/member"
)

func BenchmarkMemberExecutionByJournalDepth(b *testing.B) {
	ctx := b.Context()
	db, err := sql.Open("sqlite", filepath.Join(b.TempDir(), "scale.sqlite")+"?_pragma=foreign_keys(ON)")
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		b.Fatal(err)
	}
	defer tx.Rollback()
	const thread = "scale"
	if err := member.Initialize(ctx, tx, [16]byte{1}, [16]byte{2}, thread); err != nil {
		b.Fatal(err)
	}
	journal, err := member.OpenJournal(ctx, tx, thread, false)
	if err != nil {
		b.Fatal(err)
	}
	created := time.Unix(1, 0).UTC()
	var ordinal int64
	appendSource := func(entry Entry) {
		b.Helper()
		entry.CreatedAt, entry.ThreadID = created, thread
		if _, err := appendMemberEntry(journal, ordinal, PrepareEntry(entry)); err != nil {
			b.Fatal(err)
		}
		ordinal++
	}
	var pathDepth int64 = 1
	appendSource(Entry{ID: "seed", PathDepth: pathDepth, Type: EntryUserMessage, Message: session.Message{Role: session.User, Content: "earlier user"}})
	parent := "seed"
	body := strings.Repeat("x", 1_751_430)
	var leaves []string
	for depth := int64(1); depth <= 500_000; depth++ {
		id := "fact-" + strconv.FormatInt(depth, 10)
		pathDepth++
		appendSource(Entry{ID: id, ParentID: parent, PathDepth: pathDepth, Type: EntryAssistantMessage, Message: session.Message{Role: session.Assistant, Content: "x"}})
		parent = id
		if depth != 50_000 && depth != 500_000 {
			continue
		}
		if depth == 50_000 {
			checkpoint, tail := "cut-"+id, "tail-"+id
			pathDepth++
			appendSource(Entry{ID: tail, ParentID: id, PathDepth: pathDepth, Type: EntryUserMessage, Message: session.Message{Role: session.User, Content: body}})
			parent = tail
			pathDepth++
			appendSource(Entry{ID: checkpoint, ParentID: tail, PathDepth: pathDepth, Type: EntryCompaction, Summary: "summary", CompactedThroughEntryID: id, FirstKeptEntryID: tail})
			parent, leaves = checkpoint, append(leaves, checkpoint)
			continue
		}
		tail := "tail-after-500000"
		pathDepth++
		appendSource(Entry{ID: tail, ParentID: id, PathDepth: pathDepth, Type: EntryUserMessage, Message: session.Message{Role: session.User, Content: body}})
		parent = tail
		pathDepth++
		checkpoint := "cut-" + id
		appendSource(Entry{ID: checkpoint, ParentID: tail, PathDepth: pathDepth, Type: EntryCompaction, Summary: "summary", CompactedThroughEntryID: id, FirstKeptEntryID: tail})
		leaves = append(leaves, checkpoint)
	}
	if err := tx.Commit(); err != nil {
		b.Fatal(err)
	}
	b.Run("paired", func(b *testing.B) {
		readTx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
		if err != nil {
			b.Fatal(err)
		}
		defer readTx.Rollback()
		reader, err := member.OpenJournal(ctx, readTx, thread, false)
		if err != nil {
			b.Fatal(err)
		}
		defer reader.RestrictToReads()()
		var samples [2][]time.Duration
		for iteration := range b.N {
			for step := range leaves {
				index := (iteration + step) % len(leaves)
				var path ExecutionPath
				started := time.Now()
				err := path.readMemberHistory(reader, leaves[index])
				samples[index] = append(samples[index], time.Since(started))
				if err != nil || path.Sources != 3 || len(path.Messages) != 2 || path.Messages[0].Kind != session.MessageKindCompactionSummary || path.Messages[1].Content != body {
					b.Fatalf("sources=%d messages=%d err=%v", path.Sources, len(path.Messages), err)
				}
			}
		}
		reportHistoryPercentiles(b, samples[0], "50k")
		reportHistoryPercentiles(b, samples[1], "500k")
	})
}

func reportHistoryPercentiles(b *testing.B, samples []time.Duration, scope string) {
	slices.Sort(samples)
	b.ReportMetric(float64(samples[(len(samples)*50+99)/100-1].Microseconds())/1000, scope+"_p50_ms")
	b.ReportMetric(float64(samples[(len(samples)*95+99)/100-1].Microseconds())/1000, scope+"_p95_ms")
}

func BenchmarkExecutionHistoryCopy(b *testing.B) {
	filename := os.Getenv("FLORET_BENCH_MEMBER_COPY")
	if filename == "" {
		b.Skip("requires a consistent isolated SQLite member copy")
	}
	absolute, err := filepath.Abs(filename)
	if err != nil {
		b.Fatal(err)
	}
	location := url.URL{Scheme: "file", Path: absolute, RawQuery: "mode=ro&immutable=1"}
	db, err := sql.Open("sqlite", location.String())
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	ctx := b.Context()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		b.Fatal(err)
	}
	defer tx.Rollback()
	var thread identity.ThreadID
	if err := tx.QueryRowContext(ctx, "SELECT thread FROM floret_thread_header WHERE singleton=1").Scan(&thread); err != nil {
		b.Fatal(err)
	}
	journal, err := member.OpenJournal(ctx, tx, thread, false)
	if err != nil {
		b.Fatal(err)
	}
	defer journal.RestrictToReads()()
	leaf := os.Getenv("FLORET_BENCH_LEAF")
	if leaf == "" {
		_, leaf, err = journal.Head()
		if err != nil {
			b.Fatal(err)
		}
	}
	start := time.Now()
	var complete []Entry
	if err := journal.VisitPathAfter(leaf, 0, func(source member.EntryEvent) error {
		entry, err := materializeMemberEntry(journal, source)
		if err == nil {
			complete = append(complete, entry)
		}
		return err
	}); err != nil {
		b.Fatal(err)
	}
	want, err := BuildContextChecked(complete, ContextOptions{})
	if err != nil {
		b.Fatal(err)
	}
	fullElapsed, fullCount := time.Since(start), len(complete)
	complete = nil
	var projected ExecutionPath
	samples := make([]time.Duration, 0, b.N)
	b.ResetTimer()
	for range b.N {
		start = time.Now()
		projected = ExecutionPath{}
		err = projected.readMemberHistory(journal, leaf)
		samples = append(samples, time.Since(start))
		if err != nil || !reflect.DeepEqual(want, projected.Messages) {
			b.Fatalf("history differs or read failed: %v", err)
		}
	}
	b.ReportMetric(float64(fullElapsed.Microseconds())/1000, "full_ms")
	reportHistoryPercentiles(b, samples, "project")
	b.ReportMetric(float64(fullCount), "full_entries")
	b.ReportMetric(float64(projected.Sources), "model_entries")
	b.ReportMetric(float64(len(want)), "messages")
}
