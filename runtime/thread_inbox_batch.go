package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"time"

	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/sessiontree"
)

// InboxBatchPolicy is optional on AgentFactory. The host must authorize both
// inputs for the same actor, scope and configuration. False ends the prefix.
// Called outside the actor lock, before the promoted head's first model step.
// Opting in also bounds overtaking: after applying a step with a waiting queue,
// further PostInbox calls return ErrThreadBusy until the queue drains or the
// next run starts.
type InboxBatchPolicy interface {
	AllowInboxJoin(context.Context, AgentRequest, QueuedInput) bool
}

// ThreadInputPlacementReader looks up actual input by immutable request ID. A
// queued or withdrawn request has no placement. Position orders applications
// within one path. BatchID groups a single admission or step application.
type ThreadInputPlacementReader interface {
	LookupInputPlacement(context.Context, LookupSendInput) (InputPlacement, bool, error)
}

// InputPlacement identifies the admitted message or applied step input.
type InputPlacement struct {
	Target   ThreadExecutionTarget
	BatchID  string
	Position int64
	Input    UserInput
}

const inboxBatchKey = "inbox_batch"

func (s *threadRuntimeService) LookupInputPlacement(ctx context.Context, in LookupSendInput) (InputPlacement, bool, error) {
	var out InputPlacement
	key, err := cleanRequestKey(in.RequestKey)
	if err != nil {
		return out, false, err
	}
	if _, err = s.ensureThread(ctx, in.ThreadID); err != nil {
		return out, false, err
	}
	read := func(id string) (sessiontree.Entry, error) {
		return s.host.store.repo.Entry(ctx, in.ThreadID.String(), id)
	}
	message, err := read("user:" + key)
	applied := message
	if errors.Is(err, sessiontree.ErrEntryNotFound) {
		applied, err = read("steer-resolved:steer:" + key)
		if errors.Is(err, sessiontree.ErrEntryNotFound) || err == nil && applied.Type == sessiontree.EntrySteeringCancelled {
			return out, false, nil
		}
		if err != nil {
			return out, false, runtimeHostError(err)
		}
		if applied.Type != sessiontree.EntrySteeringApplied {
			return out, false, ErrAuthorityCorrupt
		}
		message, err = read("steer:" + key)
	}
	if err != nil {
		return out, false, runtimeHostError(err)
	}
	if message.RequestKey != key || message.TurnID != applied.TurnID || applied.RunID == "" {
		return out, false, ErrAuthorityCorrupt
	}
	batch := applied.Metadata[inboxBatchKey]
	if batch == "" {
		batch = message.ID
	}
	return InputPlacement{Target: ThreadExecutionTarget{in.ThreadID, identity.TurnID(applied.TurnID), identity.RunID(applied.RunID)}, BatchID: batch, Position: applied.PathDepth, Input: turnInputFromSessionMessage(message.Message)}, true, nil
}

func (s *threadRuntimeService) authorizeInboxPrefix(ctx context.Context, a *threadRuntimeState, opening AgentRequest) error {
	policy, ok := s.factory.(InboxBatchPolicy)
	if !ok {
		return nil
	}
	var candidates []QueuedInput
	if err := a.apply(ctx, func() error {
		if a.state.turnID == opening.TurnID && len(a.state.inboxPrefix) > 0 {
			candidates = cloneThreadRuntimeFields(ThreadView{Queue: a.state.inboxPrefix}).Queue
		}
		return nil
	}); err != nil || len(candidates) == 0 {
		return err
	}
	raw, err := json.Marshal(opening.Input)
	if err != nil {
		return err
	}
	size := len(raw)
	n := 0
	for _, q := range candidates {
		if len(q.SupplementalContext) > 0 || !reflect.DeepEqual(q.Input.ModelContextSnapshot, opening.Input.ModelContextSnapshot) {
			break
		}
		origin, err := s.queuedUserMessageOrigin(ctx, opening.ThreadID, q.ID)
		if err != nil {
			return err
		}
		if origin != "" {
			break
		}
		input := q.Input
		input.ModelContextSnapshot = nil
		b, err := json.Marshal(input)
		if err != nil {
			return err
		}
		size += len(b)
		if size > 32768 || !policy.AllowInboxJoin(ctx, opening, q) {
			break
		}
		n++
	}
	return a.apply(ctx, func() error {
		if a.state.turnID != opening.TurnID || len(a.state.inboxPrefix) != len(candidates) {
			return ErrThreadBusy
		}
		a.state.inboxPrefix = a.state.inboxPrefix[:n]
		return nil
	})
}

// Commit consumption and application together. Edits, deletion, cancellation
// and reordering can win until this point. They invalidate the affected suffix.
func (s *threadRuntimeService) applyInboxPrefix(ctx context.Context, a *threadRuntimeState) error {
	v := &a.state.view
	if v.Attention.InputCount+v.Attention.ApprovalCount > 0 {
		return ErrThreadBusy
	}
	var facts []sessiontree.Entry
	var items []ThreadItem
	for i, q := range a.state.inboxPrefix {
		if i >= len(v.Queue) || !reflect.DeepEqual(v.Queue[i], q) {
			break
		}
		input := q.Input
		input.ModelContextSnapshot = nil
		fingerprint, err := stableUserInputFingerprint(input, "")
		if err != nil {
			return err
		}
		key := q.RequestKey
		id := "steer:" + key
		now := time.Now().UTC()
		payload, _ := json.Marshal(q.ID)
		resolution, _ := json.Marshal(sessiontree.SteeringResolution{SteeringID: id})
		message := session.Message{
			Role: session.User, Content: input.Text, Attachments: sessionMessageAttachments(input.Attachments),
			References: sessionMessageReferences(input.References), Context: sessionMessageContext(input.Context),
		}
		facts = append(facts, sessiontree.Entry{
			ID: "steer-queue:" + key, Type: sessiontree.EntryQueueDeleted, RequestKey: key,
			RequestFingerprint: fingerprint, Payload: payload,
		}, sessiontree.Entry{
			ID: id, Type: sessiontree.EntrySteeringRequested, ThreadID: a.threadID,
			TurnID: a.state.turnID.String(), RunID: a.state.runID.String(), RequestKey: key,
			RequestFingerprint: fingerprint, Metadata: map[string]string{inboxMetadata: "1"}, CreatedAt: now, Message: message,
		}, sessiontree.Entry{
			ID: "steer-resolved:" + id, Type: sessiontree.EntrySteeringApplied, ThreadID: a.threadID,
			TurnID: a.state.turnID.String(), RunID: a.state.runID.String(), Payload: resolution,
			Metadata: map[string]string{inboxBatchKey: "user:" + a.state.logicalRequestID.String()},
		})
		items = append(items, ThreadItem{
			ID: id, TurnID: a.state.turnID, RunID: a.state.runID, Kind: ThreadItemSteering, Text: input.Text,
			CreatedAt: now, Attachments: cloneMessageAttachments(input.Attachments), References: slices.Clone(input.References),
			Context: slices.Clone(input.Context), Steering: &ThreadSteering{Status: ThreadSteeringApplied},
		})
	}
	if len(items) > 0 {
		if err := s.appendRuntimeFactsError(ctx, v.ThreadID, facts); err != nil {
			return err
		}
		v.Queue = slices.Delete(v.Queue, 0, len(items))
		a.markComponents(threadQueueChanged)
		for _, item := range items {
			v.Items = appendThreadItem(v.Items, item)
			a.markItem(item.ID, ThreadItemAdded)
		}
		v.ViewVersion++
	}
	a.state.inboxPrefix = nil
	return nil
}
