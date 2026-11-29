package sessiontree

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/floegence/floret/v7/internal/threadsqlite/member"
	"github.com/floegence/floret/v7/storage/spi"
)

type ToolLinkFacet struct {
	Kind  string `json:"kind"`
	Value string `json:"value,omitempty"`
}

type ToolLinkFacets struct {
	Chips   []ToolLinkFacet         `json:"chips,omitempty"`
	Targets []member.ToolTargetLink `json:"targets,omitempty"`
}

func publishMemberToolLinks(ctx context.Context, tx spi.WriteTx, meta ThreadMeta, item ItemMember, fields map[string]activitySourceLocation) error {
	if len(fields) == 0 {
		return nil
	}
	var facets ToolLinkFacets
	for path, dst := range map[string]any{"/chips": &facets.Chips, "/target_refs": &facets.Targets} {
		loc, found := fields[path]
		if !found {
			continue
		}
		raw := loc.literal
		if raw == nil {
			node, err := activityLocationNode(tx, loc)
			if err != nil {
				return err
			}
			raw, err = activitySourceBytes(ctx, tx, loc, node.Offset, node.EncodedBytes)
			if err != nil {
				return err
			}
		}
		if err := json.Unmarshal(raw, dst); err != nil {
			return errors.Join(ErrAuthorityCorrupt, err)
		}
	}
	first, err := memberSourceEntry(ctx, tx, meta, item.SourceID)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(facets)
	if err != nil {
		return err
	}
	return member.From(tx).PutToolLinks(member.ToolCallLink{Item: item.ID, Turn: item.TurnID, Run: item.RunID, Tool: item.ToolName, Call: first.Message.ToolCallID, Position: int64(item.CanonicalOrdinal), Facets: raw}, facets.Targets)
}

type ToolLinkQuery struct {
	Thread, Turn, Run, Call, TargetKind, Resource string
	Tools                                         []string
	Generation, Revision                          int64
}

func (repo *BackendRepo) PublishedToolLinks(ctx context.Context, input ToolLinkQuery) ([]member.ToolCallLink, int64, error) {
	var calls []member.ToolCallLink
	var latest int64
	err := repo.publishedGeneration(ctx, input.Thread, input.Generation, func(tx spi.ReadTx, _ ThreadMeta) error {
		journal := member.From(tx)
		header, err := journal.ReadingHeader()
		if err != nil {
			return err
		}
		if header.Revision != input.Revision {
			return spi.ErrConflict
		}
		for _, tool := range input.Tools {
			if input.Call != "" && len(calls) < 2 {
				matches, err := journal.ToolCallLinks(input.Turn, input.Run, tool, input.Call)
				if err != nil {
					return err
				}
				calls = append(calls, matches[:min(len(matches), 2-len(calls))]...)
			}
			if input.Resource != "" {
				position, err := journal.LatestToolTarget(input.Turn, tool, input.TargetKind, input.Resource)
				if err != nil {
					return err
				}
				latest = max(latest, position)
			}
		}
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	return calls, latest, nil
}
