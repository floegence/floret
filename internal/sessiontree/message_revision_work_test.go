package sessiontree

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/session/artifact"
	"github.com/floegence/floret/v7/internal/threadsqlite/member"
	"github.com/floegence/floret/v7/storage/spi"
	"github.com/floegence/floret/v7/tools"
)

func TestMessageRevisionWorkProjection(t *testing.T) {
	for _, scenario := range []string{"drop-binding/rollback", "prior-consumed/rollback", "prior-settled-late/rollback", "prior-consumed/rebuild-first", "prior-settled-late/rebuild-first", "prior-consumed/move", "prior-stopped/move", "prior-observed-in-suffix/move", "drop-binding", "prior-consumed", "prior-settled-late", "prior-observed-in-suffix", "prior-observed-in-prefix", "recheck-revision", "earlier-pending", "prior-unknown-admitted", "reject-skipped-projection", "prior-observed-before-settlement"} {
		t.Run(scenario, func(t *testing.T) {
			mode, operation, _ := strings.Cut(scenario, "/")
			ctx := t.Context()
			repo, catalog := newTestMemberRepo(t)
			const th = "thread"
			check := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			_, err := repo.CreateThread(ctx, ThreadMeta{ID: th})
			check(err)
			send := func(turn, run string, source Entry) Entry {
				t.Helper()
				a, e := repo.AcceptTurn(ctx, AcceptTurnRequest{ThreadID: th, TurnID: turn, RunID: run, LogicalRequestID: turn, RequestFingerprint: turn, InputRequestFingerprint: turn + "-in", Input: session.Message{Role: session.User, Content: turn}, EditSourceEntryID: source.ID, EditExpectedInput: source.Message})
				check(e)
				return a.UserMessage
			}
			done := func(turn, run string) {
				t.Helper()
				_, e := repo.Append(ctx, Entry{ThreadID: th, TurnID: turn, RunID: run, Type: EntryTurnMarker, TurnStatus: TurnCompleted}, AppendOptions{})
				check(e)
			}
			source := send("turn", "run", Entry{})
			call := Entry{ID: "call", ThreadID: th, TurnID: "turn", RunID: "run", Type: EntryToolCall, Message: session.Message{Role: session.Assistant, ToolCallID: "call", ToolName: "shell", ToolArgs: "{}"}}
			_, err = repo.AppendRuntimeFacts(ctx, th, []Entry{call})
			check(err)
			inv := EffectInvocationIdentity{ThreadID: th, TurnID: "turn", RunID: "run", ToolCallID: "call", ToolName: "shell", ArgumentHash: StableHash("{}")}
			prepared, err := repo.PrepareEffectAttempt(ctx, PrepareEffectAttemptRequest{Invocation: inv, RequestFingerprint: "effect"})
			check(err)
			_, err = repo.BeginEffectDispatch(ctx, BeginEffectDispatchRequest{EffectAttemptID: prepared.Attempt.EffectAttemptID, RequestFingerprint: "effect", AuthorizationProofHash: "proof"})
			check(err)
			_, err = repo.BindHostWork(ctx, HostWork{ID: "work", State: "bound", ExecutorID: "executor", Invocation: inv})
			check(err)
			settle := func() {
				t.Helper()
				state := "completed"
				if strings.HasPrefix(mode, "prior-unknown") {
					state = "unknown"
				}
				req := HostWorkSettlement{ThreadID: th, ID: "work", ExecutorID: "executor", State: state, Notice: "result", Notify: state == "completed", OutputUnavailable: state == "unknown"}
				if mode == "prior-settled-late" {
					req.Activity = &tools.ActivityPresentation{Renderer: tools.ActivityRendererStructured, Payload: tools.StructuredActivityPayload{Status: "success", Summary: "finished"}}
					req.Output = &artifact.FullOutput{Text: "durable output"}
				}
				_, e := repo.SettleHostWork(ctx, req)
				check(e)
			}
			finish := canonicalEffectRequest(prepared.Attempt)
			if mode == "prior-observed-in-prefix" || mode == "prior-observed-before-settlement" {
				if mode == "prior-observed-in-prefix" {
					settle()
				}
				finish.Result.Message.ToolResult.ObservedHostWork = "work"
			}
			_, err = repo.FinishEffectDispatch(ctx, finish)
			check(err)
			done("turn", "run")
			if mode != "prior-settled-late" && mode != "prior-observed-in-prefix" && mode != "earlier-pending" {
				settle()
			}
			settledLeaf, e := repo.Thread(ctx, th)
			check(e)
			if mode == "prior-stopped" {
				check(repo.StopHostWork(ctx, th, HostWorkStop{TurnID: "turn", Runs: []string{"run"}, SnapshotKey: "stop"}))
			}
			var old Entry
			if mode != "drop-binding" && mode != "reject-skipped-projection" {
				source = send("second", "second-run", Entry{})
				if mode == "prior-consumed" || mode == "prior-unknown-admitted" {
					old, err = repo.AdmitHostWork(ctx, th, "second", "second-run")
					check(err)
					if old.ID == "" {
						t.Fatal("missing notice")
					}
				}
				if mode == "prior-observed-in-suffix" {
					c := call
					c.ID = "read"
					c.TurnID = "second"
					c.RunID = "second-run"
					c.Message.ToolCallID = "read"
					c.Message.ToolName = "read"
					res := Entry{ID: "read-result", Type: EntryToolResult, ThreadID: th, TurnID: "second", RunID: "second-run", Message: session.Message{Role: session.Tool, ToolName: "read", ToolCallID: "read", Content: "result", ToolResult: &session.ToolResultView{Status: "success", ObservedHostWork: "work"}}}
					_, err = repo.AppendRuntimeFacts(ctx, th, []Entry{c, res})
					check(err)
				}
				done("second", "second-run")
			}
			if mode == "prior-settled-late" {
				settle()
			}
			if operation == "move" {
				before, e := repo.Thread(ctx, th)
				check(e)
				_, e = repo.Path(ctx, th, settledLeaf.LeafID)
				check(e)
				check(repo.MoveLeaf(ctx, th, before.LeafID))
				moved := repo.MoveLeaf(ctx, th, settledLeaf.LeafID)
				after, e := repo.Thread(ctx, th)
				check(e)
				key, wake, e := repo.HostWorkContinuationKey(ctx, th)
				check(e)
				stops, e := repo.HostWorkStopSources(ctx, th)
				check(e)
				if !errors.Is(moved, ErrRequestConflict) || before.LeafID != after.LeafID || key != "" || wake || len(stops) != 0 {
					t.Fatalf("consumed work restored by writable move: move=%v wake=%v key=%q stops=%v", moved, wake, key, stops)
				}
				return
			}
			if mode == "reject-skipped-projection" {
				before, e := repo.Thread(ctx, th)
				check(e)
				e = repo.updateThreadRecords(ctx, th, func(tx spi.WriteTx) error {
					// A stale work binding in the removed suffix must prevent publication.
					return member.From(tx).StageWorkLeaf(before.LeafID, source.ID)
				})
				if !errors.Is(e, member.ErrContentIntegrity) {
					t.Fatalf("stale binding accepted: %v", e)
				}
				after, e := repo.Thread(ctx, th)
				check(e)
				if after.LeafID != before.LeafID {
					t.Fatal("partial publish")
				}
				return
			}
			if mode == "earlier-pending" || mode == "prior-unknown-admitted" {
				_, re := repo.ReadMessageRevisionReadiness(ctx, th)
				p, e := repo.Path(ctx, th, "")
				check(e)
				req := AcceptTurnRequest{ThreadID: th, TurnID: "edit", RunID: "edit-run", LogicalRequestID: "edit", RequestFingerprint: "edit", InputRequestFingerprint: "edit-in", Input: session.Message{Role: session.User, Content: "edit"}, EditSourceEntryID: source.ID, EditExpectedInput: source.Message}
				_, ce := prepareMessageRevision(p, req, source.CreatedAt)
				_, ae := repo.AcceptTurn(ctx, req)
				want := ErrActiveTurn
				if mode == "prior-unknown-admitted" {
					want = ErrEffectOutcomeUnknown
				}
				if !errors.Is(re, want) || !errors.Is(ae, want) || !errors.Is(ce, want) {
					t.Fatalf("want %v, readiness=%v admission=%v full-path=%v", want, re, ae, ce)
				}
				return
			}
			if operation == "rollback" {
				before, e := repo.Thread(ctx, th)
				check(e)
				injected := errors.New("reject staged revision before commit")
				req := AcceptTurnRequest{ThreadID: th, TurnID: "edit", RunID: "edit-run", LogicalRequestID: "edit", RequestFingerprint: "edit", InputRequestFingerprint: "edit-in", Input: session.Message{Role: session.User, Content: "edit"}, EditSourceEntryID: source.ID, EditExpectedInput: source.Message}
				e = repo.canonicalJournalUpdateConfigured(ctx, th, func(m *canonicalJournalMutation) error { return m.acceptTurn(req, &AcceptTurnResult{}) }, nil, func(spi.WriteTx) error { return injected }, true)
				if !errors.Is(e, injected) {
					t.Fatalf("expected late failure, got %v", e)
				}
				check(repo.backend.(interface{ Close() error }).Close())
				repo, _ = openDiskMemberRepo(t, catalog, false)
				after, e := repo.Thread(ctx, th)
				check(e)
				_, found, e := repo.FindTurnRequest(ctx, th, "edit")
				check(e)
				works, e := repo.HostWorks(ctx, th)
				check(e)
				if before.LeafID != after.LeafID || found || len(works) != 1 || works[0].State != "completed" {
					t.Fatal("partial revision survived reopen")
				}
			}
			edited := send("edit", "edit-run", source)
			if operation == "rebuild-first" {
				meta, e := repo.Thread(ctx, th)
				check(e)
				check(repo.updateThreadRecords(ctx, th, func(tx spi.WriteTx) error { _, err := rebuildCanonicalQuery(ctx, tx, meta); return err }))
			}
			if mode == "recheck-revision" {
				rev, e := repo.Entry(ctx, th, "message-edit:edit")
				check(e)
				_, e = repo.ValidateMessageRevision(ctx, th, rev)
				check(e)
				call.ID = "second-call"
				call.TurnID = "edit"
				call.RunID = "edit-run"
				call.Message.ToolCallID = "second-call"
				inv.TurnID = call.TurnID
				inv.RunID = call.RunID
				inv.ToolCallID = call.Message.ToolCallID
				_, e = repo.AppendRuntimeFacts(ctx, th, []Entry{call})
				check(e)
				another, e := repo.PrepareEffectAttempt(ctx, PrepareEffectAttemptRequest{Invocation: inv, RequestFingerprint: "other"})
				check(e)
				_, e = repo.BeginEffectDispatch(ctx, BeginEffectDispatchRequest{EffectAttemptID: another.Attempt.EffectAttemptID, RequestFingerprint: "other", AuthorizationProofHash: "another-proof"})
				check(e)
				_, e = repo.BindHostWork(ctx, HostWork{ID: "new-work", State: "bound", ExecutorID: "executor", Invocation: inv})
				check(e)
				_, whileActive := repo.ValidateMessageRevision(ctx, th, rev)
				_, e = repo.SettleHostWork(ctx, HostWorkSettlement{ThreadID: th, ID: "new-work", ExecutorID: "executor", State: "completed", Notice: "new result"})
				check(e)
				_, after := repo.ValidateMessageRevision(ctx, th, rev)
				t.Logf("same immutable revision validation before=new-work-absent-ok during=%v after=%v", whileActive, after)
				if whileActive != nil || after != nil {
					t.Fatalf("unexpected result")
				}
				return
			}
			for pass := 0; pass < 2; pass++ {
				inventory, err := repo.HostWorks(ctx, th)
				check(err)
				if mode == "drop-binding" {
					if len(inventory) != 0 {
						t.Fatal(inventory)
					}
				} else if len(inventory) != 1 || inventory[0].State != "completed" {
					t.Fatalf("lost settlement: %+v", inventory)
				}
				pending, err := repo.PendingHostWorks(ctx, th)
				check(err)
				if len(pending) != 0 {
					t.Fatal(pending)
				}
				stops, err := repo.HostWorkStopSources(ctx, th)
				check(err)
				if len(stops) != 0 {
					t.Fatal(stops)
				}
				n, err := repo.AdmitHostWork(ctx, th, "edit", "edit-run")
				check(err)
				if pass == 0 && mode != "drop-binding" && mode != "prior-observed-in-prefix" && mode != "prior-observed-before-settlement" {
					if n.ID == "" || n.ID == old.ID || n.Message.Content != "result\n\n" {
						t.Fatalf("wrong re-admission %+v", n)
					}
				} else if n.ID != "" {
					t.Fatalf("unexpected notice %+v", n)
				}
				meta, err := repo.Thread(ctx, th)
				check(err)
				check(repo.updateThreadRecords(ctx, th, func(tx spi.WriteTx) error { _, err := rebuildCanonicalQuery(ctx, tx, meta); return err }))
			}
			if mode == "prior-settled-late" {
				done("edit", "edit-run")
				send("again", "again-run", edited)
				n, e := repo.AdmitHostWork(ctx, th, "again", "again-run")
				check(e)
				if n.Message.Content != "result\n\n" {
					t.Fatal(n)
				}
				done("again", "again-run")
				_, e = repo.ReadItemActivitySummary(ctx, th, "tool:turn:call")
				check(e)
				_, e = repo.Fork(ctx, ForkOptions{SourceThreadID: th, NewThreadID: "child", Now: time.Now()})
				check(e)
				works, e := repo.HostWorks(ctx, "child")
				check(e)
				if len(works) != 1 || !works[0].Inherited || works[0].State != "completed" || works[0].Output == nil {
					t.Fatalf("fork lost result: %+v", works)
				}
				out, e := repo.ReadArtifact(ctx, ArtifactReadRequest{ThreadID: "child", ArtifactID: works[0].Output.ID})
				check(e)
				if out.Text != "durable output" {
					t.Fatal("fork lost durable output")
				}
			}
		})
	}
}

func TestRevisionNoticeBudgetAndIdentity(t *testing.T) {
	for _, total := range []int{8191, 8192, 8193} {
		t.Run(fmt.Sprint(total), func(t *testing.T) {
			works := make([]HostWork, 8)
			for i := range works {
				n := 1024
				if i == 7 {
					n += total - 8192
				}
				works[i] = HostWork{ID: fmt.Sprint(i), State: "completed", Notice: "界" + strings.Repeat("x", n-5)}
			}
			e, err := hostWorkAdmissionForWorks(works, nil, "thread", "turn", "one")
			want := total
			if total > 8192 {
				want = 7168
			}
			if err != nil || len(e.Message.Content) != want {
				t.Fatalf("bytes=%d err=%v", len(e.Message.Content), err)
			}
			next, _ := hostWorkAdmissionForWorks(works, nil, "thread", "turn", "two")
			if next.ID == e.ID || next.Message.Content != e.Message.Content {
				t.Fatal("receiver identity lost")
			}
			seen := map[string]bool{}
			for i := 0; i < 7; i++ {
				seen[fmt.Sprint(i)] = true
			}
			if total <= 8192 {
				seen["7"] = true
			}
			rest, _ := hostWorkAdmissionForWorks(works, seen, "thread", "turn", "one")
			if len(rest.Message.Content)+want != total {
				t.Fatal("lost remainder")
			}
		})
	}
}

// A stop can belong to a retained execution but be recorded after the next
// user input. Editing that input must not grant the old execution a wake.
func TestMessageRevisionRetainsEarlierWorkCancellation(t *testing.T) {
	for _, storage := range []string{"memory", "member"} {
		t.Run(storage, func(t *testing.T) {
			ctx := t.Context()
			const th = "thread"
			check := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			var repo lateHostWorkRepo = NewMemoryRepo()
			rebuild := func() {}
			if storage == "member" {
				disk, catalog := newTestMemberRepo(t)
				repo = disk
				rebuild = func() {
					meta, err := disk.Thread(ctx, th)
					check(err)
					check(disk.updateThreadRecords(ctx, th, func(tx spi.WriteTx) error { _, err := rebuildCanonicalQuery(ctx, tx, meta); return err }))
					check(disk.backend.(interface{ Close() error }).Close())
					disk, _ = openDiskMemberRepo(t, catalog, false)
					repo = disk
				}
			}
			_, err := repo.CreateThread(ctx, ThreadMeta{ID: th})
			check(err)
			send := func(turn string, source Entry) Entry {
				t.Helper()
				a, err := repo.AcceptTurn(ctx, AcceptTurnRequest{ThreadID: th, TurnID: turn, RunID: turn + "-run", LogicalRequestID: turn, RequestFingerprint: turn, InputRequestFingerprint: turn + "-in", Input: session.Message{Role: session.User, Content: turn}, EditSourceEntryID: source.ID, EditExpectedInput: source.Message})
				check(err)
				return a.UserMessage
			}
			appendEntry := func(e Entry) { t.Helper(); _, err := repo.Append(ctx, e, AppendOptions{}); check(err) }
			done := func(turn string) {
				t.Helper()
				appendEntry(Entry{ThreadID: th, TurnID: turn, RunID: turn + "-run", Type: EntryTurnMarker, TurnStatus: TurnCompleted})
			}
			send("first", Entry{})
			appendEntry(Entry{ID: "call", ThreadID: th, TurnID: "first", RunID: "first-run", Type: EntryToolCall, Message: session.Message{Role: session.Assistant, ToolCallID: "call", ToolName: "shell", ToolArgs: "{}"}})
			inv := EffectInvocationIdentity{ThreadID: th, TurnID: "first", RunID: "first-run", ToolCallID: "call", ToolName: "shell", ArgumentHash: StableHash("{}")}
			prepared, err := repo.PrepareEffectAttempt(ctx, PrepareEffectAttemptRequest{Invocation: inv, RequestFingerprint: "effect"})
			check(err)
			_, err = repo.BeginEffectDispatch(ctx, BeginEffectDispatchRequest{EffectAttemptID: prepared.Attempt.EffectAttemptID, RequestFingerprint: "effect", AuthorizationProofHash: "proof"})
			check(err)
			_, err = repo.BindHostWork(ctx, HostWork{ID: "work", State: "bound", ExecutorID: "executor", Invocation: inv})
			check(err)
			finish := canonicalEffectRequest(prepared.Attempt)
			finish.Result.TurnID, finish.Result.RunID = inv.TurnID, inv.RunID
			_, err = repo.FinishEffectDispatch(ctx, finish)
			check(err)
			done("first")
			_, err = repo.SettleHostWork(ctx, HostWorkSettlement{ThreadID: th, ID: "work", ExecutorID: "executor", State: "completed", Notice: "result", Notify: true})
			check(err)
			original, err := repo.Thread(ctx, th)
			check(err)
			source := send("second", Entry{})
			done("second")
			check(repo.StopHostWork(ctx, th, HostWorkStop{TurnID: "first", Runs: []string{"first-run"}, SnapshotKey: "stop"}))
			assertStopped := func() {
				t.Helper()
				path, err := repo.Path(ctx, th, "")
				check(err)
				full, err := hostWorkSources(path, true)
				check(err)
				stops, err := repo.HostWorkStopSources(ctx, th)
				check(err)
				key, wake, err := HostWorkContinuation(path)
				check(err)
				k2, w2, err := repo.HostWorkContinuationKey(ctx, th)
				check(err)
				if len(full)+len(stops) > 0 || wake || w2 || key != "" || k2 != "" {
					t.Fatalf("stopped work restored: full=%v index=%v key=%q wake=%v index_key=%q index_wake=%v", full, stops, key, wake, k2, w2)
				}
			}
			assertStopped()
			for _, turn := range []string{"edit", "again"} {
				source = send(turn, source)
				done(turn)
				assertStopped()
				rebuild()
				assertStopped()
				historical, err := repo.Path(ctx, th, original.LeafID)
				check(err)
				if _, wake, err := HostWorkContinuation(historical); err != nil || !wake {
					t.Fatalf("earlier view lost original work: %v", err)
				}
				if err := repo.MoveLeaf(ctx, th, original.LeafID); !errors.Is(err, ErrRequestConflict) {
					t.Fatalf("writable move before cancellation: %v", err)
				}
				assertStopped()
			}
		})
	}
}
