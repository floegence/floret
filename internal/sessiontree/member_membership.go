package sessiontree

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/storagecodec"
	"github.com/floegence/floret/v7/internal/threadsqlite/member"
	"github.com/floegence/floret/v7/storage/spi"
	"net/url"
	"slices"
	"strings"
	"time"
)

type memberWindowDetail struct {
	WebSearch   *ReadingWebSearch     `json:"web_search,omitempty"`
	Edit        *ReadingEdit          `json:"edit,omitempty"`
	TargetURL   string                `json:"target_url,omitempty"`
	Goal        *ReadingGoalOperation `json:"goal,omitempty"`
	Label       string                `json:"label,omitempty"`
	Description string                `json:"description,omitempty"`
	Renderer    string                `json:"renderer,omitempty"`
	Action      string                `json:"action,omitempty"`
	Operation   string                `json:"operation,omitempty"`
	Hash        string                `json:"hash"`
	Builtin     session.BuiltinTool   `json:"builtin,omitempty"`
	Facts       ItemRangeFacts        `json:"facts,omitempty"`
	Response    bool                  `json:"response,omitempty"`
	Final       bool                  `json:"final,omitempty"`
	Activity    *contextSourceRef     `json:"activity,omitempty"`
	Interaction *contextSourceRef     `json:"interaction,omitempty"`
}

func storeWindowMember(ctx context.Context, tx spi.WriteTx, meta ThreadMeta, item ItemMember, hash, last string, create, intermediate bool) error {
	journal := member.From(tx)
	var activity ActivityFacts
	var goal *ReadingGoalOperation
	var label, description, operation, targetURL string
	if item.Kind == "tool" {
		isGoal := session.IsGoalTool(session.Message{ToolName: item.ToolName, BuiltinTool: item.BuiltinTool})
		if item.ActivityStatus == "" {
			item.RangeFacts |= ItemRangeUnknownActivity
		} else {
			frozen := meta
			frozen.LeafID = last
			fields, _, err := memberActivitySelection(ctx, tx, frozen, item)
			if err != nil {
				return err
			}
			activity = activityFactsFromFields(fields)
			if isGoal {
				goal, err = readingGoalOperation(ctx, tx, fields)
				if err != nil {
					return err
				}
			}
			operation = fields["/payload/operation"].fact.Value
			if err := readActivityHeading(ctx, tx, fields, &label, &description); err != nil {
				return err
			}
			if activity.Renderer == "web_fetch" {
				targetURL, err = readingFetchTarget(ctx, tx, fields)
				if err != nil {
					return err
				}
			}
			if err := publishMemberToolLinks(ctx, tx, meta, item, fields); err != nil {
				return err
			}
			item.RangeFacts = activityRangeFacts(activity, item.ActivityStatus) | item.RangeFacts&(ItemRangeApproval|ItemRangeInput)
			if isGoal {
				item.RangeFacts |= ItemRangeUnknownActivity
			}
		}
	}
	detail := memberWindowDetail{Hash: hash, Builtin: item.BuiltinTool, Facts: item.RangeFacts, Response: item.AssistantResponse, Final: item.HostWorkFinal, Renderer: activity.Renderer, Action: activity.Action, Operation: operation, Label: label, Description: description, TargetURL: targetURL, Goal: goal}
	if item.ActivitySource.ID != "" {
		detail.Activity = &item.ActivitySource
	}
	if item.InteractionSource.ID != "" {
		detail.Interaction = &item.InteractionSource
	}
	raw, err := json.Marshal(detail)
	if err != nil {
		return err
	}
	nesting := 0
	if item.Kind == "thinking" || intermediate {
		nesting = 1
	} else if item.Kind == "tool" && item.RangeFacts & ^ItemRangeErrorPayload == 0 {
		nesting = 2
	} else if item.Kind == "tool" && (item.ActivityStatus == "canceled" || item.ActivityStatus == "declined") && item.RangeFacts & ^(ItemRangeErrorPayload|ItemRangeErrorWithoutFailure|ItemRangeCanceled|ItemRangeDeclined) == 0 {
		nesting = member.StandaloneToolNesting
	}
	if err := journal.PutWindow(member.WindowItem{ID: item.ID, First: item.SourceID, Last: last, Role: item.Kind, Tool: item.ToolName, Status: item.ActivityStatus, Hidden: item.Hidden, Nesting: nesting, Summary: raw}, create); err != nil {
		return err
	}
	if create && item.Kind == "user" {
		return storeReadingUser(journal, item.SourceID)
	}
	return nil
}

func readingFetchTarget(ctx context.Context, tx spi.ReadTx, fields map[string]activitySourceLocation) (string, error) {
	location, found := fields["/payload/url"]
	if !found {
		return "", nil
	}
	field, err := describeActivityNode(ctx, tx, location, "/payload/url")
	if err != nil || field.Kind != "string" || field.Bytes > 8192 {
		return "", err
	}
	raw, err := readActivitySummaryText(ctx, tx, location, field)
	if err != nil {
		return "", err
	}
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Hostname() == "" || parsed.User != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return "", nil
	}
	target := parsed.Scheme + "://" + parsed.Host
	if len(target) > 512 {
		return "", nil
	}
	if path := parsed.EscapedPath(); len(target)+len(path) <= 512 {
		target += path
	}
	return target, nil
}

func rebuildMemberWindow(ctx context.Context, tx spi.WriteTx, meta ThreadMeta) error {
	journal := member.From(tx)
	if err := rebuildMemberPendingWork(ctx, tx, meta); err != nil {
		return err
	}
	if err := rebuildMemberContextControls(ctx, tx, meta); err != nil {
		return err
	}
	if err := refreshMemberModelSources(journal, meta.LeafID, nil); err != nil {
		return err
	}
	if err := journal.StartReadGeneration(); err != nil {
		return err
	}
	var membership ItemMembership
	hashes := map[string]string{}
	last := map[string]string{}
	type execution struct{ turn, run string }
	pending := map[execution]map[string]bool{}
	intermediate := map[string]bool{}
	type accumulatedTurn struct {
		value    ReadingTurn
		waits    TurnWaits
		last     string
		terminal string
	}
	turns := map[string]*accumulatedTurn{}
	controls := map[string]memberTurnControls{}
	texts := map[string]*readingTextHead{}
	receiptOwner := ""
	summarySource := ""
	if err := visitCanonicalPathMetadata(ctx, tx, meta.ID, meta.LeafID, func(entry Entry) error {
		if turnControlCandidate(entry) {
			value := controls[entry.TurnID]
			if err := value.observe(journal, entry); err != nil {
				return err
			}
			controls[entry.TurnID] = value
		}
		if summarySourceCandidate(entry) {
			visible, err := responseHasText(journal, entry)
			if err != nil {
				return err
			}
			if visible {
				summarySource = entry.ID
			}
		}
		if isParentReceiptTurnStart(entry) {
			receiptOwner = entry.TurnID
		}
		if err := storeReadingReceipt(journal, entry, receiptOwner); err != nil {
			return err
		}
		if err := observeReadingCompaction(journal, entry, func() (string, error) {
			for index := len(membership.Members) - 1; index >= 0; index-- {
				if item := membership.Members[index]; !item.Hidden {
					return item.ID, nil
				}
			}
			return "", nil
		}); err != nil {
			return err
		}
		state := turns[entry.TurnID]
		if state == nil && entry.Type == EntryTurnMarker && entry.TurnStatus == TurnStarted {
			state = &accumulatedTurn{}
			turns[entry.TurnID] = state
		}
		if state != nil {
			if windowTurnSource(entry) {
				at, err := EntryOccurrenceTime(entry)
				if err != nil {
					return err
				}
				state.waits.Observe(entry, at)
			}
			before := state.value
			if err := state.value.observe(journal, entry, func(start, end time.Time) (int64, error) { return state.waits.Duration(start, end), nil }); err != nil {
				return err
			}
			if before != state.value {
				state.last = entry.ID
			}
			if entry.Type == EntryTurnMarker && state.value.BoundaryDepth == entry.PathDepth {
				state.terminal = entry.ID
			}
		}
		if entry.Type == EntryMessageRevision {
			if err := loadRevisionWork(ctx, tx, &entry); err != nil {
				return err
			}
			for _, source := range entry.revisionWork {
				if source.Type != EntryHostWork {
					continue
				}
				work, err := decodeHostWork(source)
				if err != nil {
					return err
				}
				if work.State == "bound" {
					continue
				}
				row, err := journal.Work(hostWorkEntryID(work.ID, false))
				if err != nil {
					return err
				}
				if row.Settlement != source.ID {
					continue
				}
				step, err := membership.observeWorkResult(source)
				if err != nil {
					return err
				}
				if step.Main != nil {
					last[step.Main.Member.ID] = source.ID
				}
			}
		}
		step, err := membership.Observe(entry, uint64(entry.PathDepth))
		if err != nil {
			return err
		}
		if content := step.Content; content != nil {
			head := texts[content.Member.ID]
			if head == nil {
				head = &readingTextHead{}
				texts[content.Member.ID] = head
			}
			if err := head.append(journal, entry); err != nil {
				return err
			}
		}
		for _, c := range []*ItemContribution{step.Reasoning, step.Content, step.Main, step.Input} {
			if c != nil {
				last[c.Member.ID] = entry.ID
				if c.New {
					hashes[c.Member.SourceID] = entry.RawHash
				}
			}
		}
		for _, c := range step.Revealed {
			last[c.ID] = entry.ID
		}
		key := execution{entry.TurnID, entry.RunID}
		if c := step.Content; c != nil && state != nil && state.value.Segmented && !intermediate[c.Member.ID] {
			eligible, err := responseHasText(journal, entry)
			if err != nil {
				return err
			}
			if eligible {
				if pending[key] == nil {
					pending[key] = map[string]bool{}
				}
				pending[key][c.Member.ID] = true
			}
		}
		if windowResponseBoundary(entry) {
			for id := range pending[key] {
				intermediate[id] = true
			}
			delete(pending, key)
		}
		return nil
	}); err != nil {
		if errors.Is(err, errItemMembershipSource) {
			return journal.MarkWindow(false)
		}
		return err
	}
	if summarySource != "" {
		if err := publishMemberSummary(journal, summarySource); err != nil {
			return err
		}
	}
	for turn, value := range controls {
		if err := value.store(journal, turn); err != nil {
			return err
		}
	}
	for _, item := range membership.Members {
		if err := storeWindowMember(ctx, tx, meta, item, hashes[item.SourceID], last[item.ID], true, intermediate[item.ID]); err != nil {
			return err
		}
		if head := texts[item.ID]; head != nil {
			if err := head.store(journal, item.ID); err != nil {
				return err
			}
		}
		if pending[execution{item.TurnID, item.RunID}][item.ID] {
			if err := journal.MarkPendingResponse(item.ID); err != nil {
				return err
			}
		}
	}
	for turn, state := range turns {
		if state.value.BoundaryDepth > 0 {
			terminal, err := memberSourceEntry(ctx, tx, meta, state.terminal)
			if err != nil {
				return err
			}
			if err := markFinalReadingResponses(ctx, tx, meta, terminal); err != nil {
				return err
			}
		}
		if err := persistReadingTurn(journal, turn, state.last, state.value); err != nil {
			return err
		}
	}
	for id, source := range membership.PendingSources {
		if err := journal.OpenReadingInteraction(id, source, membership.interactions[id].id); err != nil {
			return err
		}
	}
	return journal.MarkWindow(true)
}

func appendMemberWindow(ctx context.Context, tx spi.WriteTx, meta ThreadMeta, entry Entry, checkpoint verifiedCheckpoint) error {
	journal := member.From(tx)
	if err := appendMemberTurnControls(journal, entry); err != nil {
		return fmt.Errorf("turn controls: %w", err)
	}
	if summarySourceCandidate(entry) {
		visible, err := responseHasText(journal, entry)
		if err != nil {
			return err
		}
		if visible {
			if err := publishMemberSummary(journal, entry.ID); err != nil {
				return err
			}
		}
	}
	if err := appendMemberPendingWork(ctx, tx, meta, entry); err != nil {
		return fmt.Errorf("pending work: %w", err)
	}
	if err := appendMemberContextControls(ctx, tx, meta, entry); err != nil {
		return fmt.Errorf("context controls: %w", err)
	}
	if checkpoint != nil {
		if err := checkpoint.publishModelSources(journal, entry); err != nil {
			return fmt.Errorf("checkpoint model sources: %w", err)
		}
	} else if err := refreshMemberModelSources(journal, meta.LeafID, &entry); err != nil {
		return fmt.Errorf("model sources: %w", err)
	}
	valid, err := journal.WindowValid()
	if err != nil || !valid {
		return fmt.Errorf("window valid: %w", err)
	}
	if err := appendReadingReceipt(ctx, tx, meta, entry); err != nil {
		return fmt.Errorf("reading receipt: %w", err)
	}
	if err := observeReadingCompaction(journal, entry, journal.LatestVisibleItem); err != nil {
		return fmt.Errorf("reading compaction: %w", err)
	}
	turn, err := updateReadingTurn(ctx, tx, meta, entry)
	if err != nil {
		return fmt.Errorf("reading turn: %w", err)
	}
	if entry.Type == EntryTurnMarker && turn.BoundaryDepth > 0 && turn.BoundaryDepth == entry.PathDepth {
		if err := markFinalReadingResponses(ctx, tx, meta, entry); err != nil {
			return err
		}
	}
	if windowResponseBoundary(entry) {
		if err := journal.ConfirmPendingResponses(entry.TurnID, entry.RunID); err != nil {
			return err
		}
	}
	if !projectionCandidate(entry) && entry.Type != EntryInteractionDone && entry.Type != EntrySteeringApplied && entry.Type != EntrySteeringCancelled && !(entry.Type == EntryTurnMarker && entry.TurnStatus == TurnWaiting) {
		return nil
	}
	if entry.Type == EntryAssistantMessage && entry.Message.Kind != "control_signal" {
		var membership ItemMembership
		step, err := membership.Observe(entry, uint64(entry.PathDepth))
		if err != nil {
			return err
		}
		hashes := map[string]string{entry.ID: entry.RawHash}
		for _, contribution := range []*ItemContribution{step.Reasoning, step.Content} {
			if contribution == nil {
				continue
			}
			row, err := journal.SelectedWindowItem(contribution.Member.ID)
			if errors.Is(err, spi.ErrNotFound) {
				continue
			}
			if err != nil || row.Role != contribution.Member.Kind || row.Run != entry.RunID || row.Turn != entry.TurnID {
				return errors.Join(ErrAuthorityCorrupt, err)
			}
			var detail memberWindowDetail
			if err := storagecodec.DecodeJSON(row.Summary, &detail); err != nil {
				return err
			}
			contribution.New, contribution.Member.SourceID = false, row.First
			hashes[row.First] = detail.Hash
		}
		return applyMemberWindowStep(ctx, tx, meta, entry, step, hashes, turn)
	}
	leaf, err := readEntryLocator(tx, meta.ID, entry.ID)
	if err != nil {
		return err
	}
	sources, err := projectionSourceClosureMode(ctx, []string{entry.ID}, func(id string) (Entry, error) { return memberSourceEntry(ctx, tx, meta, id) }, func(group projectionSourceGroup, visit func(Entry) error) error {
		return visitMemberGroup(ctx, tx, meta, leaf, group, visit)
	}, true)
	if err != nil {
		return fmt.Errorf("source closure: %w", err)
	}
	var p ItemMembership
	var step ItemMembershipStep
	hashes := map[string]string{}
	selectFields := projectionBodyFields(sources, func(source PathMetadata, control bool) []string {
		var result []string
		for _, f := range source.Bodies {
			if f.Field == "control_output" || control && source.Entry.Type == EntryToolResult && f.Field == "content" {
				result = append(result, f.Field)
			}
		}
		return result
	})
	for _, source := range sources {
		value := source.Entry
		value.bodyFields = map[string]canonicalBodyRef{}
		selected := selectFields(source)
		for _, field := range source.Bodies {
			value.bodyFields[field.Field] = canonicalBodyRef{SHA256: field.SHA256, Bytes: field.Bytes}
			if slices.Contains(selected, field.Field) {
				text, err := readMemberProjectionField(journal, value.ID, field)
				if err != nil {
					return fmt.Errorf("source %s field %s: %w", value.ID, field.Field, err)
				}
				if err := restoreCanonicalField(&value, field.Field, text); err != nil {
					return err
				}
			}
		}
		hashes[value.ID] = value.RawHash
		observed, err := p.Observe(value, uint64(value.PathDepth))
		if err != nil {
			if errors.Is(err, errItemMembershipSource) {
				return journal.MarkWindow(false)
			}
			return err
		}
		if value.ID == entry.ID {
			step = observed
		}
	}
	return applyMemberWindowStep(ctx, tx, meta, entry, step, hashes, turn)
}

func applyMemberWindowStep(ctx context.Context, tx spi.WriteTx, meta ThreadMeta, entry Entry, step ItemMembershipStep, hashes map[string]string, turn ReadingTurn) error {
	journal := member.From(tx)
	for _, item := range step.Revealed {
		if err := storeWindowMember(ctx, tx, meta, item, hashes[item.SourceID], entry.ID, false, false); err != nil {
			return err
		}
	}
	for id, source := range step.Pending {
		if err := journal.OpenReadingInteraction(id, source, step.pendingKinds[id]); err != nil {
			return err
		}
	}
	if step.Resolved != "" {
		if err := journal.CloseReadingInteraction(step.Resolved); err != nil {
			return err
		}
	}
	for _, c := range []*ItemContribution{step.Reasoning, step.Content, step.Main, step.Input} {
		if c == nil {
			continue
		}
		if err := storeWindowMember(ctx, tx, meta, c.Member, hashes[c.Member.SourceID], entry.ID, c.New, false); err != nil {
			return err
		}
	}
	if content := step.Content; content != nil {
		if err := updateReadingText(journal, entry, content.New); err != nil {
			return err
		}
	}
	if step.Content != nil && turn.Segmented {
		hasText, err := responseHasText(journal, entry)
		if err != nil || !hasText {
			return err
		}
		return journal.MarkPendingResponse(step.Content.Member.ID)
	}
	return nil
}

func responseHasText(journal *member.Journal, entry Entry) (bool, error) {
	if entry.Message.Content != "" {
		return strings.TrimSpace(entry.Message.Content) != "", nil
	}
	if entry.bodyFields["content"].Bytes == 0 {
		return false, nil
	}
	event, err := journal.Entry(entry.ID)
	if err != nil {
		return false, err
	}
	data, err := readMemberEntryData(journal, event)
	if err != nil {
		return false, err
	}
	if data.Bodies["content"].End > 0 {
		return data.Text["content"].NonSpace, nil
	}
	return strings.TrimSpace(data.Facts.Message.Content) != "", nil
}

func restoreWindowMember(ctx context.Context, tx spi.ReadTx, meta ThreadMeta, item member.WindowItem) (ItemMember, error) {
	var detail memberWindowDetail
	if err := storagecodec.DecodeJSON(item.Summary, &detail); err != nil {
		return ItemMember{}, errors.Join(ErrAuthorityCorrupt, err)
	}
	source, err := memberSourceEntry(ctx, tx, meta, item.First)
	if err != nil || source.RawHash != detail.Hash || item.Depth != int(source.PathDepth) || source.TurnID != item.Turn || source.RunID != item.Run {
		return ItemMember{}, errors.Join(ErrAuthorityCorrupt, err)
	}
	result := ItemMember{ID: item.ID, SourceID: item.First, Kind: item.Role, TurnID: item.Turn, RunID: item.Run, Slot: item.Position, CanonicalOrdinal: uint64(item.Depth), ToolName: item.Tool, BuiltinTool: detail.Builtin, RangeFacts: detail.Facts, ActivityStatus: item.Status, AssistantResponse: detail.Response, HostWorkFinal: detail.Final}
	if detail.Activity != nil {
		result.ActivitySource = *detail.Activity
	}
	if detail.Interaction != nil {
		result.InteractionSource = *detail.Interaction
	}
	return result, nil
}

func readMemberWindowPage(ctx context.Context, tx spi.ReadTx, meta ThreadMeta, input ItemMembershipWindowOptions) (ItemMembershipWindow, error) {
	journal := member.From(tx)
	if ok, err := journal.WindowValid(); err != nil || !ok {
		return ItemMembershipWindow{}, errors.Join(ErrAuthorityCorrupt, err)
	}
	slots, hidden, err := journal.WindowSlots()
	if err != nil {
		return ItemMembershipWindow{}, err
	}
	count := slots - hidden
	result := ItemMembershipWindow{LeafID: meta.LeafID, Members: []ItemMember{}, Ordinals: []uint64{}}
	pos := func(id string) (int, int, error) {
		slot, err := journal.WindowPosition(id)
		if errors.Is(err, spi.ErrNotFound) {
			return 0, 0, ErrEntryNotFound
		}
		if err != nil {
			return 0, 0, err
		}
		skipped := 0
		if hidden > 0 {
			skipped, err = journal.HiddenBefore(slot)
		}
		return slot, slot - skipped, err
	}
	load := func(slot, rank, total int) error {
		n := 0
		err := journal.WindowItems(slot, total, func(row member.WindowItem) error {
			item, err := restoreWindowMember(ctx, tx, meta, row)
			if err != nil {
				return err
			}
			result.Members = append(result.Members, item)
			result.Ordinals = append(result.Ordinals, uint64(rank+n+1))
			n++
			return nil
		})
		if err == nil && n != total {
			return ErrAuthorityCorrupt
		}
		return err
	}
	if input.ItemIDs != nil {
		if len(input.ItemIDs) < 1 || len(input.ItemIDs) > 256 {
			return result, spi.ErrInvalidArgument
		}
		type point struct{ slot, rank int }
		var points []point
		seen := map[string]bool{}
		for _, id := range input.ItemIDs {
			if id == "" || seen[id] {
				return result, spi.ErrInvalidArgument
			}
			seen[id] = true
			slot, rank, err := pos(id)
			if input.OmitMissing && errors.Is(err, ErrEntryNotFound) {
				continue
			}
			if err != nil {
				return result, err
			}
			points = append(points, point{slot, rank})
		}
		slices.SortFunc(points, func(a, b point) int { return a.slot - b.slot })
		for _, p := range points {
			if err := load(p.slot, p.rank, 1); err != nil {
				return result, err
			}
		}
		if len(points) > 0 {
			result.HasBefore = points[0].rank > 0
			result.HasAfter = points[len(points)-1].rank < count-1
		}
		return result, nil
	}
	anchor := count
	if input.AnchorID != "" {
		_, anchor, err = pos(input.AnchorID)
		if err != nil {
			return result, err
		}
	}
	first, last, err := membershipWindowBounds(count, anchor, input)
	if err != nil {
		return result, err
	}
	result.HasBefore, result.HasAfter = first > 0, last < count
	if first == last {
		return result, nil
	}
	slot := first
	if hidden > 0 {
		lo, hi := first, first+hidden
		for lo < hi {
			mid := lo + (hi-lo)/2
			n, err := journal.HiddenBefore(mid + 1)
			if err != nil {
				return result, err
			}
			if mid-n >= first {
				hi = mid
			} else {
				lo = mid + 1
			}
		}
		slot = lo
	}
	if err := load(slot, first, last-first); err != nil {
		return result, err
	}
	if input.Direction == PathWindowAround {
		result.ResolvedAnchorID = result.Members[anchor+input.AnchorOffset-first].ID
	}
	return result, nil
}
