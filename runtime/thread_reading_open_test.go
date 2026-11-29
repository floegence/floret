package runtime

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/sessiontree"
	"github.com/floegence/floret/v7/threadquery"
)

func TestOpenThreadPairsPublishedHeadWithRootPage(t *testing.T) {
	ctx := t.Context()
	host := reopenDeferredMemberWithAcceptedTurn(t)
	service, err := host.ThreadService(AgentFactoryFunc(func(context.Context, AgentRequest) (*Agent, error) {
		t.Error("reading dispatched execution")
		return nil, errors.ErrUnsupported
	}))
	if err != nil {
		t.Fatal(err)
	}
	reader := service.(ThreadReadingOpener)
	scope := threadquery.Scope{Authority: "reading", ThreadIDs: []identity.ThreadID{"thread"}}
	if _, err := reader.OpenThread(ctx, scope, "private", 1); !errors.Is(err, threadquery.ErrRecordUnavailable) {
		t.Fatal("unscoped opening", err)
	}
	opening, err := reader.OpenThread(ctx, scope, "thread", 1)
	if err != nil || opening.Revision < 1 || opening.TurnID != "turn" || opening.Activity != ThreadActivityActive || opening.Page.LeafID == "" || opening.Preview != "continue work" {
		t.Fatalf("invalid accepted opening: %+v, %v", opening, err)
	}
	started := make(chan struct{})
	written := make(chan error, 1)
	go func() {
		<-started
		for index := range 40 {
			id := fmt.Sprintf("input-%02d", index)
			_, err := host.store.repo.Append(ctx, sessiontree.Entry{ThreadID: "thread", Type: sessiontree.EntryUserMessage, TurnID: "turn", RunID: "run", Message: session.Message{Role: session.User, Content: id}}, sessiontree.AppendOptions{ID: id})
			if err != nil {
				written <- err
				return
			}
		}
		written <- nil
	}()
	close(started)
	for index := range 60 {
		opening, err = reader.OpenThread(ctx, scope, "thread", 1)
		if err != nil || len(opening.Page.Nodes) != 1 || opening.Page.Nodes[0].Item == nil || opening.Page.Nodes[0].Item.Text != opening.Preview || opening.Page.Nodes[0].Revision > opening.Revision {
			t.Errorf("mixed opening at %d: %+v, %v", index, opening, err)
			break
		}
	}
	if err := <-written; err != nil {
		t.Fatal(err)
	}
	opening, err = reader.OpenThread(ctx, scope, "thread", 1)
	if err != nil || opening.Preview != "input-39" || opening.Page.Next == nil {
		t.Fatal("latest publication", opening.Preview, err)
	}
}
