package runtime

import (
	"errors"
	"github.com/floegence/floret/v7/identity"
	"testing"
)

func streamingFact(thread identity.ThreadID, version uint64) ThreadUpdate {
	return ThreadUpdate{ThreadID: thread, TurnID: "turn", RunID: "run", BaseVersion: version - 1, ViewVersion: version,
		Facts: ThreadRuntimeFacts{Activity: ThreadActivityActive, RunProgress: &ThreadRunProgress{Phase: ThreadRunPhaseStreaming, Request: &ProviderRequestProgress{LogicalRequestID: "request", AttemptID: "first", EstimatedOutputTokens: int64(version)}}}}
}

func TestThreadFactsBoundStreamingBacklog(t *testing.T) {
	service, actor, _, full := nativeUpdatesFixture(t)
	full.Close()
	sub, err := service.SubscribeFacts(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	threads := []identity.ThreadID{"main", "side"}
	for version := uint64(1); version <= 384; version++ {
		for _, thread := range threads {
			service.deliverUpdateLocked(actor, streamingFact(thread, version))
		}
	}
	for _, thread := range threads {
		update := nextUpdate(t, sub)
		if update.ThreadID != thread || update.BaseVersion != 0 || update.ViewVersion != 384 || update.Facts.RunProgress.Request.EstimatedOutputTokens != 384 {
			t.Fatalf("streaming range lost: %+v", update)
		}
	}
	if len(sub.updates) != 0 || sub.queuedBytes != 0 {
		t.Fatal("retained merged bytes")
	}
}

func TestReadingKeepsProgressBoundedAcrossToolArguments(t *testing.T) {
	service, actor, _, full := nativeUpdatesFixture(t)
	full.Close()
	sub, err := service.subscribeUpdates(t.Context(), map[string]bool{})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	if err := sub.acceptReading(t.Context(), "main", ThreadReadingObservation{}, nil); err != nil {
		t.Fatal(err)
	}
	for version := uint64(1); version <= 384; version++ {
		update := streamingFact("main", version)
		update.canonicalLeaf = "same"
		update.ToolCallPreviews = &ThreadComponent[[]ThreadToolCallPreview]{}
		if version == 100 {
			update.Queue = &ThreadComponent[[]QueuedInput]{}
		}
		if version >= 200 {
			update.canonicalLeaf = "next"
		}
		service.deliverUpdateLocked(actor, update)
	}
	var base uint64
	for _, version := range []uint64{99, 100, 199, 384} {
		got := nextUpdate(t, sub)
		if got.BaseVersion != base || got.ViewVersion != version || got.ReadingChanged != (version == 100) || got.Facts.RunProgress.Request.EstimatedOutputTokens != int64(version) {
			t.Fatalf("progress crossed boundary at %d: %+v", version, got)
		}
		base = version
	}
	if len(sub.updates) != 0 || sub.queuedBytes != 0 {
		t.Fatal("unreleased reading bytes")
	}
}

func TestThreadFactsPreserveBoundaries(t *testing.T) {
	service, actor, _, full := nativeUpdatesFixture(t)
	full.Close()
	sub, err := service.SubscribeFacts(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	for version, change := range []func(*ThreadUpdate){
		func(update *ThreadUpdate) {},
		func(update *ThreadUpdate) { update.Facts.QueueCount++ },
		func(update *ThreadUpdate) { update.Facts.Attention.ApprovalCount++ },
		func(update *ThreadUpdate) { update.Facts.RunProgress.Request.AttemptID = "second" },
		func(update *ThreadUpdate) { update.RunID = "other" },
		func(update *ThreadUpdate) { update.TurnID = "another" },
		func(update *ThreadUpdate) { update.Facts = ThreadRuntimeFacts{Activity: ThreadActivityIdle} },
	} {
		update := streamingFact("main", uint64(version+1))
		change(&update)
		service.deliverUpdateLocked(actor, update)
	}
	for version := uint64(1); version <= 7; version++ {
		if got := nextUpdate(t, sub); got.ViewVersion != version || got.BaseVersion != version-1 {
			t.Fatal("missing boundary", version, got)
		}
	}
	for index := 0; index <= threadUpdateQueueCount; index++ {
		update := streamingFact("main", uint64(index+8))
		update.Facts.QueueCount = index
		service.deliverUpdateLocked(actor, update)
	}
	if _, err := sub.Next(t.Context()); !errors.Is(err, ErrThreadUpdateOverflow) {
		t.Fatal("lost overflow signal", err)
	}
}
