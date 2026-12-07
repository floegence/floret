package sessiontree

import (
	"cmp"
	"context"
	"errors"
	"slices"

	"github.com/floegence/floret/v7/internal/storagecodec"
	"github.com/floegence/floret/v7/internal/threadsqlite/member"
	"github.com/floegence/floret/v7/storage/spi"
)

func attachReadingToolPreviews(ctx context.Context, tx spi.ReadTx, meta ThreadMeta, input ReadingPageOptions, page *ReadingPage, receipts bool) error {
	if input.Parent.Kind != "process" {
		return nil
	}
	turn, exists := page.Turns[input.Parent.ID]
	if !exists || !turn.Ended.IsZero() {
		return nil
	}
	groups := make(map[member.NodeKey]*ReadingPageNode)
	for index := range page.Nodes {
		node := &page.Nodes[index]
		if node.Kind == "sequence" && node.Turn == input.Parent.ID && node.Run == turn.Run {
			groups[node.NodeKey] = node
		}
	}
	if len(groups) == 0 {
		return nil
	}
	journal := member.From(tx)
	hints := slices.Clone(input.ToolPreviews)
	indexed, err := journal.CurrentSequenceCalls(input.Parent.ID, turn.Run)
	if err != nil {
		return err
	}
	known := make(map[string]bool, len(hints))
	for _, hint := range hints {
		known[hint.ID] = true
	}
	for index, call := range indexed {
		if !known[call.Item] {
			hints = append(hints, ReadingToolHint{ID: call.Item, Run: turn.Run, Running: call.Completed == 0, At: call.Started / 1e6, EndedMS: call.Completed / 1e6, Position: len(indexed) - index})
		}
	}
	slices.SortFunc(hints, func(left, right ReadingToolHint) int {
		if left.Running != right.Running {
			if left.Running {
				return -1
			}
			return 1
		}
		return cmp.Or(cmp.Compare(right.At, left.At), cmp.Compare(right.Position, left.Position))
	})
	for _, hint := range hints {
		if hint.Run != turn.Run {
			continue
		}
		id, heading, err := journal.SequenceToolHeading(input.Parent.ID, turn.Run, hint.ID)
		if err != nil {
			return err
		}
		group := groups[member.NodeKey{Kind: "sequence", ID: id}]
		if group == nil || !hint.Running && len(group.SequencePreviews) > 0 {
			continue
		}
		if !hint.Running {
			last, err := journal.LastVisibleSibling(input.Parent, receipts)
			if err != nil {
				return err
			}
			if last != group.NodeKey {
				continue
			}
		}
		if hint.Running != (heading.Status == "running") {
			continue
		}
		preview := ReadingToolPreview{Member: heading, StartedMS: hint.At, EndedMS: hint.EndedMS}
		if err := storagecodec.DecodeJSON(heading.Summary, &preview.Detail); err != nil {
			return errors.Join(ErrAuthorityCorrupt, err)
		}
		if err := attachReadingToolHeading(ctx, tx, meta, heading.ID, &preview.Detail); err != nil {
			return err
		}
		group.SequencePreviews = append(group.SequencePreviews, preview)
	}
	return nil
}
