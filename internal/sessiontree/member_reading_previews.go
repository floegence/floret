package sessiontree

import (
	"context"
	"errors"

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
	indexed, err := journal.CurrentSequenceCalls(input.Parent.ID, turn.Run)
	if err != nil {
		return err
	}
	timings := make(map[string]ReadingToolHint, len(input.ToolPreviews))
	for _, hint := range input.ToolPreviews {
		if hint.Run == turn.Run {
			timings[hint.ID] = hint
		}
	}
	for _, call := range indexed {
		id, heading, err := journal.SequenceToolHeading(input.Parent.ID, turn.Run, call.Item)
		if err != nil {
			return err
		}
		group := groups[member.NodeKey{Kind: "sequence", ID: id}]
		running := heading.Status == "running"
		if group == nil || !running && len(group.SequencePreviews) > 0 {
			continue
		}
		if !running {
			last, err := journal.LastToolPreviewBoundary(input.Parent, receipts)
			if err != nil {
				return err
			}
			if last != group.NodeKey {
				continue
			}
		}
		preview := ReadingToolPreview{Member: heading, StartedMS: call.Started / 1e6, EndedMS: call.Completed / 1e6}
		if timing, ok := timings[call.Item]; ok {
			if timing.At > 0 {
				preview.StartedMS = timing.At
			}
			if !running && timing.EndedMS > 0 {
				preview.EndedMS = timing.EndedMS
			}
		}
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
