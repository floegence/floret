package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"

	"github.com/floegence/floret/v7/config"
	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/sessionlifecycle"
	"github.com/floegence/floret/v7/internal/sessiontree"
	"github.com/floegence/floret/v7/internal/threadsqlite/member"
	"github.com/floegence/floret/v7/observation"
	publicprovider "github.com/floegence/floret/v7/provider"
	"github.com/floegence/floret/v7/storage/spi"
	"github.com/floegence/floret/v7/threadquery"
)

type ThreadReadingKind string

const (
	ThreadReadingItem       ThreadReadingKind = "item"
	ThreadReadingProcess    ThreadReadingKind = "process"
	ThreadReadingSequence   ThreadReadingKind = "sequence"
	ThreadReadingCompaction ThreadReadingKind = "compaction"
	ThreadReadingReceipt    ThreadReadingKind = "receipt"
)

type ThreadReadingKey struct {
	Kind ThreadReadingKind `json:"kind"`
	ID   string            `json:"id"`
}

// ThreadReadingVersion binds an explicit detail read to one committed sibling.
// Ordinary appends may advance the leaf without changing this version.
type ThreadReadingVersion struct {
	Parent     ThreadReadingKey `json:"parent"`
	Generation int64            `json:"generation"`
	Revision   int64            `json:"revision"`
}

func (version *ThreadReadingVersion) memberVersion() *member.NodeVersion {
	if version == nil {
		return nil
	}
	return &member.NodeVersion{Parent: member.NodeKey{Kind: string(version.Parent.Kind), ID: version.Parent.ID}, Generation: version.Generation, Revision: version.Revision}
}

type ThreadReadingCursor struct {
	ThreadID   identity.ThreadID `json:"thread_id"`
	Generation int64             `json:"generation"`
	Parent     ThreadReadingKey  `json:"parent"`
	Anchor     ThreadReadingKey  `json:"anchor"`
	Scope      string            `json:"scope"`
}

type ThreadReadingPageInput struct {
	ThreadID   identity.ThreadID     `json:"thread_id"`
	Parent     ThreadReadingKey      `json:"parent"`
	Generation int64                 `json:"generation,omitempty"`
	Direction  ThreadWindowDirection `json:"direction"`
	Cursor     *ThreadReadingCursor  `json:"cursor,omitempty"`
	StartAt    *ThreadReadingKey     `json:"start_at,omitempty"`
	Limit      int                   `json:"limit"`
}

type ThreadReadingWebSearch struct {
	Query       string `json:"query,omitempty"`
	QueryCount  int    `json:"query_count,omitempty"`
	Pattern     string `json:"pattern,omitempty"`
	SourceCount *int   `json:"source_count,omitempty"`
}

type ThreadReadingTool struct {
	WebSearch   *ThreadReadingWebSearch     `json:"web_search,omitempty"`
	Edit        *ThreadReadingEdit          `json:"edit,omitempty"`
	TargetURL   string                      `json:"target_url,omitempty"`
	Goal        *ThreadReadingGoalOperation `json:"goal,omitempty"`
	Operation   string                      `json:"operation,omitempty"`
	Label       string                      `json:"label,omitempty"`
	Description string                      `json:"description,omitempty"`
	Name        string                      `json:"name"`
	Builtin     string                      `json:"builtin,omitempty"`
	Status      string                      `json:"status,omitempty"`
	Facts       ThreadItemRangeFact         `json:"facts,omitempty"`
	Renderer    string                      `json:"renderer,omitempty"`
	Action      string                      `json:"action,omitempty"`
}

type ThreadReadingToolPreview struct {
	ThreadReadingTool
	ItemID          string `json:"item_id"`
	StartedAtUnixMS int64  `json:"started_at_unix_ms,omitempty"`
	EndedAtUnixMS   int64  `json:"ended_at_unix_ms,omitempty"`
}

type ThreadReadingNode struct {
	SequencePreviews []ThreadReadingToolPreview    `json:"sequence_previews,omitempty"`
	SequencePreview  *ThreadReadingToolPreview     `json:"sequence_preview,omitempty"`
	Receipt          *ParentEvent                  `json:"receipt,omitempty"`
	Compaction       *ThreadReadingCompactionFacts `json:"compaction,omitempty"`
	Key              ThreadReadingKey              `json:"key"`
	TurnID           identity.TurnID               `json:"turn_id,omitempty"`
	RunID            identity.RunID                `json:"run_id,omitempty"`
	Revision         int64                         `json:"revision"`
	CreatedAt        time.Time                     `json:"created_at"`
	ToolCount        int                           `json:"tool_count,omitempty"`
	FailureCount     int                           `json:"failure_count,omitempty"`
	Tool             *ThreadReadingTool            `json:"tool,omitempty"`
	Item             *ThreadReadingMessage         `json:"item,omitempty"`
}

type ThreadReadingCompactionFacts struct {
	ProviderInput            *observation.CompactionProviderInput `json:"provider_input,omitempty"`
	CalibrationInvalidReason string                               `json:"calibration_invalid_reason,omitempty"`
	Step                     int                                  `json:"step,omitempty"`
	Phase                    string                               `json:"phase"`
	Status                   string                               `json:"status"`
	TokensBefore             int64                                `json:"tokens_before,omitempty"`
	TokensAfterEstimate      int64                                `json:"tokens_after_estimate,omitempty"`
	Trigger                  string                               `json:"trigger,omitempty"`
	Reason                   string                               `json:"reason,omitempty"`
	Pressure                 *config.ContextPressure              `json:"pressure,omitempty"`
	AfterPressure            *config.ContextPressure              `json:"after_pressure,omitempty"`
	Capacity                 *observation.CompactionCapacity      `json:"capacity,omitempty"`
}

type ThreadReadingMessage struct {
	SourceToolItemID string `json:"source_tool_item_id,omitempty"`
	Final            bool   `json:"final,omitempty"`
	ThreadReadingMessageDetails
	Deferred         *ThreadReadingDetailsRef `json:"deferred,omitempty"`
	Kind             ThreadItemKind           `json:"kind"`
	CanonicalOrdinal uint64                   `json:"canonical_ordinal"`
	Text             string                   `json:"text,omitempty"`
	Body             *ThreadItemBody          `json:"body,omitempty"`
	OutputStartedAt  *time.Time               `json:"output_started_at,omitempty"`
	OutputEndedAt    *time.Time               `json:"output_ended_at,omitempty"`
}

type ThreadReadingMessageDetails struct {
	TurnID      identity.TurnID         `json:"turn_id,omitempty"`
	Goal        *ThreadGoalChange       `json:"goal,omitempty"`
	Steering    *ThreadSteering         `json:"steering,omitempty"`
	Sources     []publicprovider.Source `json:"sources,omitempty"`
	Attachments []MessageAttachment     `json:"attachments,omitempty"`
	References  []MessageReference      `json:"references,omitempty"`
	Context     []MessageContextItem    `json:"context,omitempty"`
	Interaction *ThreadInteraction      `json:"interaction,omitempty"`
}

type ThreadReadingDetailsRef struct {
	SHA256      string `json:"sha256"`
	Sources     int    `json:"sources,omitempty"`
	Attachments int    `json:"attachments,omitempty"`
	References  int    `json:"references,omitempty"`
	Context     int    `json:"context,omitempty"`
	Interaction bool   `json:"interaction,omitempty"`
	Goal        bool   `json:"goal,omitempty"`
	Steering    bool   `json:"steering,omitempty"`
}

type ThreadReadingDetailsInput struct {
	ThreadID   identity.ThreadID `json:"thread_id"`
	Parent     ThreadReadingKey  `json:"parent"`
	ItemID     string            `json:"item_id"`
	Generation int64             `json:"generation"`
	Revision   int64             `json:"revision"`
	SHA256     string            `json:"sha256"`
}

func readingDetailsRef(value ThreadReadingMessageDetails) (*ThreadReadingDetailsRef, error) {
	if len(value.Sources)+len(value.Attachments)+len(value.References)+len(value.Context) == 0 && value.Interaction == nil && value.Goal == nil && value.Steering == nil {
		return nil, nil
	}
	raw, err := json.Marshal(value)
	if err != nil || len(raw) <= 4096 {
		return nil, err
	}
	sum := sha256.Sum256(raw)
	return &ThreadReadingDetailsRef{SHA256: hex.EncodeToString(sum[:]), Sources: len(value.Sources), Attachments: len(value.Attachments), References: len(value.References), Context: len(value.Context), Interaction: value.Interaction != nil, Goal: value.Goal != nil, Steering: value.Steering != nil}, nil
}

type ThreadReadingTurn struct {
	// RetrySourceTurnID links only an explicit retry to its direct source on this path.
	RetrySourceTurnID     identity.TurnID `json:"retry_source_turn_id,omitempty"`
	RunID                 identity.RunID  `json:"run_id"`
	Kind                  TurnKind        `json:"kind,omitempty"`
	StartedAt             time.Time       `json:"started_at"`
	EndedAt               time.Time       `json:"ended_at,omitzero"`
	Outcome               TurnOutcome     `json:"outcome,omitempty"`
	HasFailure            bool            `json:"has_failure,omitempty"`
	CancellationSource    string          `json:"cancellation_source,omitempty"`
	WaitingMS             int64           `json:"waiting_ms"`
	ElapsedMS             int64           `json:"elapsed_ms"`
	WorkDurationMS        int64           `json:"work_duration_ms"`
	FinalBoundaryComplete bool            `json:"final_boundary_complete,omitempty"`
}

type ThreadReadingGoalOperation sessiontree.ReadingGoalOperation

type ThreadReadingEdit sessiontree.ReadingEdit

func readingTurn(facts sessiontree.ReadingTurn) (*ThreadReadingTurn, error) {
	turn := &ThreadReadingTurn{RetrySourceTurnID: identity.TurnID(facts.RetrySourceTurnID), RunID: identity.RunID(facts.Run), Kind: TurnKind(facts.Kind), StartedAt: facts.Started, EndedAt: facts.Ended, WaitingMS: facts.WaitingMS, FinalBoundaryComplete: facts.BoundaryDepth > 0}
	switch facts.Status {
	case sessionlifecycle.StatusCompleted:
		turn.Outcome = TurnOutcomeCompleted
	case sessionlifecycle.StatusFailed:
		turn.Outcome = TurnOutcomeFailed
	case sessionlifecycle.StatusCancelled:
		turn.Outcome = TurnOutcomeCancelled
		turn.CancellationSource = facts.CancellationSource
	case sessionlifecycle.StatusInterrupted:
		turn.Outcome = TurnOutcomeInterrupted
	case sessionlifecycle.StatusRunning, sessionlifecycle.StatusWaiting:
	default:
		return nil, ErrAuthorityCorrupt
	}
	if turn.StartedAt.IsZero() || turn.EndedAt.IsZero() != (turn.Outcome == "") {
		return nil, ErrAuthorityCorrupt
	}
	if !turn.EndedAt.IsZero() {
		turn.ElapsedMS = max(0, turn.EndedAt.Sub(turn.StartedAt).Milliseconds())
	}
	if turn.WaitingMS < 0 || turn.WaitingMS > turn.ElapsedMS {
		return nil, ErrAuthorityCorrupt
	}
	turn.WorkDurationMS = turn.ElapsedMS - turn.WaitingMS
	turn.HasFailure = facts.Diagnostic && (turn.Outcome == TurnOutcomeInterrupted || turn.Outcome == TurnOutcomeFailed)
	return turn, nil
}

type ThreadReadingPage struct {
	scope      string
	before     bool
	ThreadID   identity.ThreadID                      `json:"thread_id"`
	LeafID     string                                 `json:"leaf_id"`
	Generation int64                                  `json:"generation"`
	Parent     ThreadReadingKey                       `json:"parent"`
	Nodes      []ThreadReadingNode                    `json:"nodes"`
	Turns      map[identity.TurnID]*ThreadReadingTurn `json:"turns,omitempty"`
	Next       *ThreadReadingCursor                   `json:"next,omitempty"`
}

// Retain returns the nearest count siblings in this read's direction. A host
// can enforce its own projection budget without querying or signing another page.
func (page ThreadReadingPage) Retain(count int) (ThreadReadingPage, error) {
	if count < 0 || count > len(page.Nodes) || count == 0 && len(page.Nodes) > 0 {
		return ThreadReadingPage{}, threadquery.ErrInvalidQuery
	}
	if count == len(page.Nodes) {
		return page, nil
	}
	if page.scope == "" {
		return ThreadReadingPage{}, threadquery.ErrCursorInvalid
	}
	var edge ThreadReadingKey
	if page.before {
		page.Nodes = page.Nodes[len(page.Nodes)-count:]
		edge = page.Nodes[0].Key
	} else {
		page.Nodes = page.Nodes[:count:count]
		edge = page.Nodes[count-1].Key
	}
	turns := make(map[identity.TurnID]*ThreadReadingTurn)
	for _, node := range page.Nodes {
		if facts := page.Turns[node.TurnID]; facts != nil {
			turns[node.TurnID] = facts
		}
	}
	page.Turns = turns
	page.Next = &ThreadReadingCursor{ThreadID: page.ThreadID, Generation: page.Generation, Parent: page.Parent, Anchor: edge, Scope: page.scope}
	return page, nil
}

type ThreadReadingPageReader interface {
	ReadPage(context.Context, threadquery.Scope, ThreadReadingPageInput) (ThreadReadingPage, error)
	ReadMessageDetails(context.Context, threadquery.Scope, ThreadReadingDetailsInput) (ThreadReadingMessageDetails, error)
	LocateReadingNode(context.Context, threadquery.Scope, identity.ThreadID, ThreadReadingKey) (ThreadReadingLocation, error)
}

type ThreadReadingLocation struct {
	ThreadID   identity.ThreadID  `json:"thread_id"`
	Generation int64              `json:"generation"`
	Key        ThreadReadingKey   `json:"key"`
	Ancestors  []ThreadReadingKey `json:"ancestors"`
}

func (service *threadRuntimeService) LocateReadingNode(ctx context.Context, scope threadquery.Scope, thread identity.ThreadID, key ThreadReadingKey) (ThreadReadingLocation, error) {
	if err := service.authorizeBodyRead(ctx, scope, thread); err != nil {
		return ThreadReadingLocation{}, err
	}
	reader, ok := service.host.store.repo.(sessiontree.ReadingPageReader)
	if !ok {
		return ThreadReadingLocation{}, ErrUnsupportedStoreCapability
	}
	generation, ancestors, err := reader.LocateReadingNode(ctx, thread.String(), member.NodeKey{Kind: string(key.Kind), ID: key.ID})
	if errors.Is(err, spi.ErrNotFound) {
		return ThreadReadingLocation{}, threadquery.ErrRecordUnavailable
	}
	if err != nil {
		return ThreadReadingLocation{}, activityReadError(err)
	}
	location := ThreadReadingLocation{ThreadID: thread, Generation: generation, Key: key, Ancestors: make([]ThreadReadingKey, len(ancestors))}
	for index, parent := range ancestors {
		location.Ancestors[index] = ThreadReadingKey{ThreadReadingKind(parent.Kind), parent.ID}
	}
	return location, nil
}

func (service *threadRuntimeService) ReadPage(ctx context.Context, scope threadquery.Scope, input ThreadReadingPageInput) (ThreadReadingPage, error) {
	return service.readPage(ctx, scope, input, nil)
}

func (service *threadRuntimeService) ReadMessageDetails(ctx context.Context, scope threadquery.Scope, input ThreadReadingDetailsInput) (ThreadReadingMessageDetails, error) {
	var result ThreadReadingMessageDetails
	if input.ItemID == "" || input.Generation < 1 || input.Revision < 1 || len(input.SHA256) != sha256.Size*2 {
		return result, threadquery.ErrInvalidQuery
	}
	key := ThreadReadingKey{Kind: ThreadReadingItem, ID: input.ItemID}
	page, err := service.readPage(ctx, scope, ThreadReadingPageInput{ThreadID: input.ThreadID, Parent: input.Parent, Generation: input.Generation, StartAt: &key, Direction: ThreadWindowAfter, Limit: 1}, &input)
	if err != nil {
		return result, err
	}
	if len(page.Nodes) != 1 || page.Nodes[0].Item == nil || page.Nodes[0].Key != key || page.Nodes[0].Revision != input.Revision {
		return result, threadquery.ErrRecordUnavailable
	}
	result = page.Nodes[0].Item.ThreadReadingMessageDetails
	result.TurnID = page.Nodes[0].TurnID
	return result, nil
}

func (service *threadRuntimeService) readingSource(ctx context.Context, scope threadquery.Scope, input ThreadReadingPageInput, details bool) (sessiontree.ReadingPage, string, error) {
	return service.readingSourceSnapshot(ctx, scope, input, details, false)
}

func (service *threadRuntimeService) readingSourceSnapshot(ctx context.Context, scope threadquery.Scope, input ThreadReadingPageInput, details, opening bool) (sessiontree.ReadingPage, string, error) {
	return service.readingSourceForResident(ctx, scope, input, details, opening, false, nil)
}

func (service *threadRuntimeService) readingSourceForResident(ctx context.Context, scope threadquery.Scope, input ThreadReadingPageInput, details, opening, controls bool, resident *sessiontree.ReadingResident) (sessiontree.ReadingPage, string, error) {
	if err := service.authorizeBodyRead(ctx, scope, input.ThreadID); err != nil {
		return sessiontree.ReadingPage{}, "", err
	}
	reader, ok := service.host.store.repo.(sessiontree.ReadingPageReader)
	if !ok {
		return sessiontree.ReadingPage{}, "", ErrUnsupportedStoreCapability
	}
	if input.Direction != ThreadWindowBefore && input.Direction != ThreadWindowAfter || input.Parent != (ThreadReadingKey{}) && input.Generation <= 0 {
		return sessiontree.ReadingPage{}, "", threadquery.ErrInvalidQuery
	}
	options := sessiontree.ReadingPageOptions{ThreadID: input.ThreadID.String(), Parent: member.NodeKey{Kind: string(input.Parent.Kind), ID: input.Parent.ID}, Generation: input.Generation, Before: input.Direction == ThreadWindowBefore, Limit: input.Limit}
	digest := sessiontree.QueryScopeDigest(scope)
	options.Details = details
	options.Open = opening
	options.Resident = resident
	options.Controls = controls
	if input.Parent.Kind == ThreadReadingProcess {
		options.ToolPreviews = service.readingToolPreviews(input.ThreadID, input.Parent.ID)
	}
	if service.host.enableParentEvents {
		digest += ":receipts"
	}
	if key := input.StartAt; key != nil {
		if input.Cursor != nil || input.Generation <= 0 {
			return sessiontree.ReadingPage{}, "", threadquery.ErrInvalidQuery
		}
		options.Inclusive, options.Anchor = true, &member.NodeKey{Kind: string(key.Kind), ID: key.ID}
	}
	if cursor := input.Cursor; cursor != nil {
		if cursor.Scope != digest || cursor.ThreadID != input.ThreadID || cursor.Parent != input.Parent || cursor.Generation <= 0 || input.Generation != 0 && cursor.Generation != input.Generation {
			return sessiontree.ReadingPage{}, "", threadquery.ErrCursorInvalid
		}
		options.Generation, options.Anchor = cursor.Generation, &member.NodeKey{Kind: string(cursor.Anchor.Kind), ID: cursor.Anchor.ID}
	}
	source, err := reader.ReadNodePage(ctx, options, func(source sessiontree.PathMetadata, control bool) []string {
		return coldProjectionFields(source, false, control)
	})
	if errors.Is(err, spi.ErrConflict) {
		return sessiontree.ReadingPage{}, "", threadquery.ErrCursorInvalid
	}
	if errors.Is(err, spi.ErrNotFound) {
		return sessiontree.ReadingPage{}, "", threadquery.ErrRecordUnavailable
	}
	if err != nil {
		return sessiontree.ReadingPage{}, "", activityReadError(err)
	}
	return source, digest, nil
}

func readingItems(ctx context.Context, source sessiontree.ReadingPage) (*threadItemProjection, error) {
	items := newThreadItemProjection()
	items.deferActivity = true
	for _, entry := range source.Entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if entry.GoalBefore != nil {
			items.goal.State = *entry.GoalBefore
		}
		items.ordinal = uint64(entry.Entry.PathDepth - 1)
		if err := items.append([]sessiontree.Entry{entry.Entry}, nil); err != nil {
			return nil, err
		}
	}
	return items, nil
}

func committedReadingItem(items *threadItemProjection, row sessiontree.ReadingPageNode, leaf string) (ThreadItem, error) {
	if text := row.Text; text != nil {
		return ThreadItem{ID: row.ID, Kind: ThreadItemKind(row.Role), TurnID: identity.TurnID(row.Turn), RunID: identity.RunID(row.Run), CanonicalOrdinal: uint64(row.Depth), Text: text.Text, indexedText: true, textOmitted: len(text.Text) < text.Bytes, textBytes: text.Bytes, OutputStartedAt: text.Started, OutputEndedAt: text.Ended, Sources: runtimeSourceRefs(text.Sources), Attachments: runtimeMessageAttachments(text.User.Attachments), References: runtimeMessageReferences(text.User.References), Context: runtimeMessageContext(text.User.Context)}, nil
	}
	index, found := items.presentationIndex[row.ID]
	if !found || items.hiddenItems[index] {
		return ThreadItem{}, ErrAuthorityCorrupt
	}
	item := items.items[index]
	if item.CanonicalOrdinal != uint64(row.Depth) || item.Kind != ThreadItemKind(row.Role) || item.TurnID.String() != row.Turn || item.RunID.String() != row.Run {
		return ThreadItem{}, ErrAuthorityCorrupt
	}
	if item.textOmitted {
		item.textLeafID = leaf
	}
	return item, nil
}

func (service *threadRuntimeService) readPage(ctx context.Context, scope threadquery.Scope, input ThreadReadingPageInput, details *ThreadReadingDetailsInput) (ThreadReadingPage, error) {
	source, digest, err := service.readingSource(ctx, scope, input, details != nil)
	if err != nil {
		return ThreadReadingPage{}, err
	}
	return projectReadingPage(ctx, input, details, source, digest)
}

func projectReadingPage(ctx context.Context, input ThreadReadingPageInput, details *ThreadReadingDetailsInput, source sessiontree.ReadingPage, digest string) (ThreadReadingPage, error) {
	items, err := readingItems(ctx, source)
	if err != nil {
		return ThreadReadingPage{}, err
	}
	result := ThreadReadingPage{ThreadID: input.ThreadID, LeafID: source.LeafID, Generation: source.Generation, Parent: input.Parent, Nodes: make([]ThreadReadingNode, 0, len(source.Nodes))}
	result.Turns = make(map[identity.TurnID]*ThreadReadingTurn, len(source.Turns))
	for id, facts := range source.Turns {
		value, err := readingTurn(facts)
		if err != nil {
			return ThreadReadingPage{}, err
		}
		result.Turns[identity.TurnID(id)] = value
	}
	for _, row := range source.Nodes {
		node := ThreadReadingNode{Key: ThreadReadingKey{ThreadReadingKind(row.Kind), row.ID}, TurnID: identity.TurnID(row.Turn), RunID: identity.RunID(row.Run), Revision: row.Revision, CreatedAt: time.Unix(0, row.At).UTC(), ToolCount: row.ToolCount, FailureCount: row.FailureCount}
		if row.Kind == "process" && result.Turns[node.TurnID] != nil {
			node.RunID = result.Turns[node.TurnID].RunID
		}
		if row.Compaction != nil {
			value := ThreadReadingCompactionFacts(*row.Compaction)
			node.Compaction = &value
		}
		if row.Receipt != nil {
			value := publicParentEvent(*row.Receipt, false)
			node.Receipt = &value
		}
		for _, preview := range row.SequencePreviews {
			tool := readingToolFacts(sessiontree.ReadingPageNode{ReadingNode: preview.Member, Detail: preview.Detail})
			node.SequencePreviews = append(node.SequencePreviews, ThreadReadingToolPreview{ThreadReadingTool: *tool, ItemID: preview.Member.ID, StartedAtUnixMS: preview.StartedMS, EndedAtUnixMS: preview.EndedMS})
		}
		if len(node.SequencePreviews) > 0 {
			node.SequencePreview = &node.SequencePreviews[0]
		}
		if row.Kind == "item" {
			if row.Role == "tool" {
				node.Tool = readingToolFacts(row)
			} else {
				value, err := committedReadingItem(items, row, source.LeafID)
				if err != nil {
					return ThreadReadingPage{}, err
				}
				limit := 4096
				if len(value.Text) > limit {
					limit = 0
				}
				value = boundedWindowItem(value, limit)
				attributes := ThreadReadingMessageDetails{Goal: value.Goal, Steering: value.Steering, Sources: value.Sources, Attachments: value.Attachments, References: value.References, Context: value.Context, Interaction: value.Interaction}
				ref, err := readingDetailsRef(attributes)
				if err != nil {
					return ThreadReadingPage{}, err
				}
				if text := row.Text; text != nil && text.DetailsHash != "" {
					if details != nil && (ref == nil || ref.SHA256 != text.DetailsHash) {
						return ThreadReadingPage{}, ErrAuthorityCorrupt
					}
					ref = &ThreadReadingDetailsRef{SHA256: text.DetailsHash, Sources: text.SourceCount, Attachments: text.Attachments, References: text.References, Context: text.Context}
				}
				if details != nil {
					if ref == nil || ref.SHA256 != details.SHA256 {
						return ThreadReadingPage{}, threadquery.ErrRecordUnavailable
					}
				} else if ref != nil {
					attributes = ThreadReadingMessageDetails{Steering: value.Steering}
				}
				node.Item = &ThreadReadingMessage{Kind: value.Kind, CanonicalOrdinal: value.CanonicalOrdinal, Text: value.Text, Body: value.Body, OutputStartedAt: value.OutputStartedAt, OutputEndedAt: value.OutputEndedAt, ThreadReadingMessageDetails: attributes, Deferred: ref}
				node.Item.Final = row.FinalDepth > 0 && row.FinalDepth == source.Turns[row.Turn].BoundaryDepth
				if value.Goal != nil && value.Goal.SourceToolCallID != "" && value.Goal.Operation == "set" {
					node.Item.SourceToolItemID = row.SourceToolItemID
				}
			}
		}
		result.Nodes = append(result.Nodes, node)
	}
	if details != nil {
		return result, nil
	}
	return boundReadingPage(result, digest, input.Direction == ThreadWindowBefore, source.HasMore)
}

func boundReadingPage(page ThreadReadingPage, scope string, before, more bool) (ThreadReadingPage, error) {
	page.scope, page.before = scope, before
	nodes, turns := page.Nodes, page.Turns
	page.Turns = nil
	page.Nodes, page.Next = []ThreadReadingNode{}, nil
	envelope, err := json.Marshal(page)
	if err != nil {
		return ThreadReadingPage{}, err
	}
	used := len(envelope)
	seen := map[identity.TurnID]bool{}
	if used > 64<<10 {
		return ThreadReadingPage{}, threadquery.ErrSnapshotLimit
	}
	for count := 1; count <= len(nodes); count++ {
		index := count - 1
		if before {
			index = len(nodes) - count
		}
		turnID := nodes[index].TurnID
		if facts := turns[turnID]; facts != nil && !seen[turnID] {
			entry, err := json.Marshal(map[identity.TurnID]*ThreadReadingTurn{turnID: facts})
			if err != nil {
				return ThreadReadingPage{}, err
			}
			if len(seen) == 0 {
				used += len(`,"turns":`) + len(entry)
			} else {
				used += len(entry) - 1
			}
			seen[turnID] = true
		}
		raw, err := json.Marshal(nodes[index])
		if err != nil {
			return ThreadReadingPage{}, err
		}
		used += len(raw)
		if count > 1 {
			used++
		}
		if used > 64<<10 {
			break
		}
		var next *ThreadReadingCursor
		if more || count < len(nodes) {
			next = &ThreadReadingCursor{ThreadID: page.ThreadID, Generation: page.Generation, Parent: page.Parent, Anchor: nodes[index].Key, Scope: scope}
			encoded, err := json.Marshal(next)
			if err != nil {
				return ThreadReadingPage{}, err
			}
			if used+len(`,"next":`)+len(encoded) > 64<<10 {
				continue
			}
		}
		page.Next = next
		if before {
			page.Nodes = nodes[index:]
		} else {
			page.Nodes = nodes[:count]
		}
	}
	if len(nodes) > 0 && len(page.Nodes) == 0 {
		return ThreadReadingPage{}, threadquery.ErrSnapshotLimit
	}
	page.Turns = make(map[identity.TurnID]*ThreadReadingTurn)
	for _, node := range page.Nodes {
		if turn := turns[node.TurnID]; turn != nil {
			page.Turns[node.TurnID] = turn
		}
	}
	return page, nil
}
