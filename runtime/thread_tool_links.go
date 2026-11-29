package runtime

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/sessiontree"
	"github.com/floegence/floret/v7/internal/threadsqlite/member"
	"github.com/floegence/floret/v7/threadquery"
)

type ThreadReadingToolLinkReader interface {
	ReadPublishedToolLinks(context.Context, threadquery.Scope, ThreadReadingToolLinkInput) (ThreadReadingToolLinks, error)
}

type ThreadReadingToolLinkInput struct {
	ThreadID                        identity.ThreadID
	TurnID                          identity.TurnID
	RunID                           identity.RunID
	Generation, Revision            int64
	ToolNames                       []string
	CallID, TargetKind, ResourceRef string
}

type ThreadReadingToolLinks struct {
	Matches             []ThreadReadingToolLink
	LatestTargetOrdinal uint64
}

type ThreadReadingToolLink struct {
	ItemID, CallID, ToolName string
	TurnID                   identity.TurnID
	RunID                    identity.RunID
	CanonicalOrdinal         uint64
	Chips                    []ThreadReadingToolChip
	Targets                  []ThreadReadingToolTarget
}

type ThreadReadingToolChip struct{ Kind, Value string }

type ThreadReadingToolTarget struct{ Kind, ResourceRef string }

func (service *threadRuntimeService) ReadPublishedToolLinks(ctx context.Context, scope threadquery.Scope, input ThreadReadingToolLinkInput) (ThreadReadingToolLinks, error) {
	var result ThreadReadingToolLinks
	if err := service.authorizeBodyRead(ctx, scope, input.ThreadID); err != nil {
		return result, err
	}
	if input.TurnID == "" || input.Generation < 1 || input.Revision < 1 || len(input.ToolNames) == 0 || len(input.ToolNames) > 64 || (input.TargetKind == "") != (input.ResourceRef == "") || input.CallID == "" && input.ResourceRef == "" {
		return result, threadquery.ErrInvalidQuery
	}
	seen := map[string]bool{}
	for _, tool := range input.ToolNames {
		if tool == "" || seen[tool] {
			return result, threadquery.ErrInvalidQuery
		}
		seen[tool] = true
	}
	reader, ok := service.host.store.repo.(interface {
		PublishedToolLinks(context.Context, sessiontree.ToolLinkQuery) ([]member.ToolCallLink, int64, error)
	})
	if !ok {
		return result, ErrUnsupportedStoreCapability
	}
	matches, latest, err := reader.PublishedToolLinks(ctx, sessiontree.ToolLinkQuery{Thread: input.ThreadID.String(), Turn: input.TurnID.String(), Run: input.RunID.String(), Generation: input.Generation, Revision: input.Revision, Tools: input.ToolNames, Call: input.CallID, TargetKind: input.TargetKind, Resource: input.ResourceRef})
	if err != nil {
		return result, readingControlError(err)
	}
	result.LatestTargetOrdinal = uint64(latest)
	for _, match := range matches {
		var facets sessiontree.ToolLinkFacets
		if err := json.Unmarshal(match.Facets, &facets); err != nil {
			return ThreadReadingToolLinks{}, errors.Join(ErrAuthorityCorrupt, err)
		}
		link := ThreadReadingToolLink{ItemID: match.Item, CallID: match.Call, ToolName: match.Tool, TurnID: identity.TurnID(match.Turn), RunID: identity.RunID(match.Run), CanonicalOrdinal: uint64(match.Position)}
		for _, chip := range facets.Chips {
			link.Chips = append(link.Chips, ThreadReadingToolChip{Kind: chip.Kind, Value: chip.Value})
		}
		for _, target := range facets.Targets {
			link.Targets = append(link.Targets, ThreadReadingToolTarget{Kind: target.Kind, ResourceRef: target.Resource})
		}
		result.Matches = append(result.Matches, link)
	}
	return result, nil
}
