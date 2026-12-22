package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"slices"

	"github.com/floegence/floret/v7/identity"

	"github.com/floegence/floret/v7/internal/sessiontree"
)

// ThreadInboxService appends user input to an exact live execution without
// interrupting the current step. The host must authorize the target. Stale,
// sealed or suspended executions return ErrThreadBusy, never start another turn.
// LookupSteer and ThreadItemSteering expose the original input and settlement.
// Withdrawal only wins before application. Application means context inclusion,
// not successful inference or completion of any requested effect.
type ThreadInboxService interface {
	LookupInbox(context.Context, LookupSteerInput) (InboxReceipt, bool, error)
	PostInbox(context.Context, ThreadExecutionTarget, RequestKey, UserInput) (ThreadCommandAck, error)
	WithdrawInbox(context.Context, ThreadExecutionTarget, RequestKey) error
}

// InboxReceipt identifies the posting execution and current application status.
type InboxReceipt struct {
	Target ThreadExecutionTarget `json:"target"`
	Status ThreadSteeringStatus  `json:"status"`
}

func (s *threadRuntimeService) LookupInbox(ctx context.Context, in LookupSteerInput) (InboxReceipt, bool, error) {
	var receipt InboxReceipt
	key, err := cleanRequestKey(in.RequestKey)
	if err != nil {
		return receipt, false, err
	}
	if _, err = s.ensureThread(ctx, in.ThreadID); err != nil {
		return receipt, false, err
	}
	e, err := s.host.store.repo.Entry(ctx, in.ThreadID.String(), "steer:"+key)
	if errors.Is(err, sessiontree.ErrEntryNotFound) {
		return receipt, false, nil
	}
	if err != nil {
		return receipt, false, runtimeHostError(err)
	}
	if e.Type != sessiontree.EntrySteeringRequested || e.Metadata[inboxMetadata] != "1" {
		return receipt, false, nil
	}
	receipt.Target = ThreadExecutionTarget{in.ThreadID, identity.TurnID(e.TurnID), identity.RunID(e.RunID)}
	receipt.Status = ThreadSteeringPending
	resolution, err := s.host.store.repo.Entry(ctx, in.ThreadID.String(), "steer-resolved:"+e.ID)
	if errors.Is(err, sessiontree.ErrEntryNotFound) {
		return receipt, true, nil
	}
	if err != nil {
		return receipt, false, runtimeHostError(err)
	}
	switch resolution.Type {
	case sessiontree.EntrySteeringApplied:
		receipt.Status = ThreadSteeringApplied
	case sessiontree.EntrySteeringCancelled:
		receipt.Status = ThreadSteeringCancelled
	default:
		return receipt, false, ErrAuthorityCorrupt
	}
	return receipt, true, nil
}

const inboxMetadata = "step_inbox"

func (s *threadRuntimeService) PostInbox(ctx context.Context, target ThreadExecutionTarget, key RequestKey, input UserInput) (ThreadCommandAck, error) {
	if target.ThreadID == "" || target.TurnID == "" || target.RunID == "" {
		return ThreadCommandAck{}, ErrRequestConflict
	}
	v, err := s.steer(ctx, SteerInput{ThreadID: target.ThreadID, RequestKey: key, Input: input}, nil, threadAckResult, &target)
	ack, err := commandAck(v, key, err)
	if err == nil {
		ack.TurnID, ack.RunID = target.TurnID, target.RunID
	}
	return ack, err
}

func (s *threadRuntimeService) WithdrawInbox(ctx context.Context, t ThreadExecutionTarget, key RequestKey) error {
	if err := s.host.requireExecution(); err != nil {
		return err
	}
	k, err := cleanRequestKey(key)
	if err != nil {
		return err
	}
	if _, err = s.ensureThread(ctx, t.ThreadID); err != nil {
		return err
	}
	a := s.runtime(t.ThreadID)
	if err = s.prepareAdmission(ctx, t.ThreadID, a, threadFullResult); err != nil {
		return err
	}
	return a.apply(ctx, func() error {
		id := "steer:" + k
		e, err := s.host.store.repo.Entry(ctx, t.ThreadID.String(), id)
		if err != nil {
			return runtimeHostError(err)
		}
		if e.Type != sessiontree.EntrySteeringRequested || e.Metadata[inboxMetadata] != "1" || e.TurnID != t.TurnID.String() || e.RunID != t.RunID.String() {
			return ErrRequestConflict
		}
		index := slices.Index(a.state.steering, id)
		if index < 0 || a.state.turnID != t.TurnID || a.state.runID != t.RunID {
			return ErrRequestConflict
		}
		payload, _ := json.Marshal(sessiontree.SteeringResolution{SteeringID: id, Reason: "stopped"})
		if err = s.appendRuntimeFactsError(ctx, t.ThreadID, []sessiontree.Entry{{ID: "steer-resolved:" + id, Type: sessiontree.EntrySteeringCancelled, ThreadID: a.threadID, TurnID: e.TurnID, RunID: e.RunID, Payload: payload}}); err != nil {
			return err
		}
		a.state.steering = slices.Delete(a.state.steering, index, index+1)
		for i := range a.state.view.Items {
			item := &a.state.view.Items[i]
			if item.ID == id {
				item.Steering = &ThreadSteering{Status: ThreadSteeringCancelled, Reason: "stopped"}
				a.markItem(id, ThreadItemReplaced)
				break
			}
		}
		a.state.view.ViewVersion++
		return nil
	})
}

// Only explicit steering can displace an interaction. Read the durable marker
// so recovery and live admission follow exactly the same rule.
func (s *threadRuntimeService) interrupts(ctx context.Context, a *threadRuntimeState) (bool, error) {
	for _, id := range a.state.steering {
		e, err := s.host.store.repo.Entry(ctx, a.threadID, id)
		if err != nil {
			return false, runtimeHostError(err)
		}
		if e.Metadata[inboxMetadata] != "1" {
			return true, nil
		}
	}
	return false, nil
}

func (s *threadRuntimeService) stepInputs(ctx context.Context, a *threadRuntimeState) ([]string, error) {
	pending := a.state.steering
	size := 0
	for i, id := range pending {
		e, err := s.host.store.repo.Entry(ctx, a.threadID, id)
		if err != nil {
			return nil, runtimeHostError(err)
		}
		if e.Metadata[inboxMetadata] != "1" {
			return pending, nil
		}
		raw, err := json.Marshal(e.Message)
		if err != nil {
			return nil, err
		}
		size += len(raw)
		if i > 0 && (i >= 32 || size > 32768) {
			return pending[:i], nil
		}
	}
	return pending, nil
}
