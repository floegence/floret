package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/agentharness"
	"github.com/floegence/floret/v7/internal/engine"
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/sessiontree"
)

// ThreadSteeringController is an optional capability of Host.ThreadService.
// Steering interrupts provider work and pending authorization; dispatched tools
// settle under turn and host cancellation before continuation, preserving the task and
// confirmed tool results. Accepted input is durable before this method returns.
type ThreadSteeringController interface {
	Steer(context.Context, SteerInput) (ThreadView, error)
	SteerQueued(context.Context, SteerQueuedInput) (ThreadView, error)
}

type SteerInput struct {
	// ParentExecution fences delegated steering, including the idle-to-active path.
	ParentExecution *ThreadExecutionTarget `json:"parent_execution,omitempty"`
	ThreadID        identity.ThreadID      `json:"thread_id"`
	Input           UserInput              `json:"input"`
	RequestKey      RequestKey             `json:"request_key"`
}

// SteerQueuedInput atomically consumes the exact pending input. An edited,
// removed, or already consumed item returns ErrRequestConflict.
type SteerQueuedInput struct {
	ThreadID      identity.ThreadID `json:"thread_id"`
	QueueItemID   string            `json:"queue_item_id"`
	ExpectedInput UserInput         `json:"expected_input"`
	RequestKey    RequestKey        `json:"request_key"`
}

type ThreadSteeringStatus string

const (
	ThreadSteeringPending   ThreadSteeringStatus = "pending"
	ThreadSteeringApplied   ThreadSteeringStatus = "applied"
	ThreadSteeringCancelled ThreadSteeringStatus = "cancelled"
)

type ThreadSteering struct {
	Status ThreadSteeringStatus `json:"status"`
	// Reason classifies cancelled input: stopped, effect_outcome_unknown, task_ended, or fork.
	Reason string `json:"reason,omitempty"`
}

var _ ThreadSteeringController = (*threadRuntimeService)(nil)

func (service *threadRuntimeService) Steer(ctx context.Context, in SteerInput) (ThreadView, error) {
	view, err := service.steer(ctx, in, nil, threadFullResult, nil)
	return service.completeViewResult(ctx, view, err)
}

func (service *threadRuntimeService) SteerQueued(ctx context.Context, in SteerQueuedInput) (ThreadView, error) {
	if strings.TrimSpace(in.QueueItemID) == "" {
		return ThreadView{}, ErrRequestConflict
	}
	view, err := service.steer(ctx, SteerInput{ThreadID: in.ThreadID, Input: in.ExpectedInput, RequestKey: in.RequestKey}, &in, threadFullResult, nil)
	return service.completeViewResult(ctx, view, err)
}

func (service *threadRuntimeService) steer(ctx context.Context, in SteerInput, queued *SteerQueuedInput, mode threadResultMode, inbox *ThreadExecutionTarget) (ThreadView, error) {
	if err := service.host.requireExecution(); err != nil {
		return ThreadView{}, err
	}
	key, err := cleanRequestKey(in.RequestKey)
	if err != nil {
		return ThreadView{}, err
	}
	input, err := normalizeTurnInput(in.Input)
	if err != nil {
		return ThreadView{}, err
	}
	guard, err := service.childAdmission(ctx, in.ParentExecution, in.ThreadID)
	if err != nil {
		return ThreadView{}, err
	}
	if guard != nil {
		guard.userMessageOrigin = sessiontree.SubAgentUserMessageOriginInput
	}
	if _, err := service.ensureThread(ctx, in.ThreadID); err != nil {
		return ThreadView{}, err
	}
	messageOrigin := userMessageOriginFromGuard(guard)
	if messageOrigin == "" && queued != nil {
		messageOrigin, err = service.queuedUserMessageOrigin(ctx, in.ThreadID, queued.QueueItemID)
		if err != nil {
			return ThreadView{}, err
		}
	}
	actor := service.runtime(in.ThreadID)
	if err := service.prepareAdmission(ctx, in.ThreadID, actor, mode); err != nil {
		return ThreadView{}, err
	}
	fingerprint, err := stableUserInputFingerprint(input, messageOrigin)
	if queued != nil {
		fingerprint, err = stableFingerprint(*queued)
	}
	if err != nil {
		return ThreadView{}, err
	}
	for {
		var idle, replay, suspended, prepareActive bool
		var wait <-chan struct{}
		var current ThreadView
		err = guard.apply(ctx, actor, func() error {
			if actor.state.messageEditKey != "" {
				return ErrThreadBusy
			}
			entry, readErr := service.host.store.repo.Entry(ctx, in.ThreadID.String(), "steer:"+key)
			if readErr == nil {
				if entry.Type != sessiontree.EntrySteeringRequested || entry.RequestFingerprint != fingerprint || inbox != nil && (entry.Metadata[inboxMetadata] != "1" || entry.TurnID != inbox.TurnID.String() || entry.RunID != inbox.RunID.String()) {
					return ErrRequestConflict
				}
				replay = true
				current = threadResult(actor.state.view, mode)
				return nil
			}
			if !errors.Is(readErr, sessiontree.ErrEntryNotFound) {
				return runtimeHostError(readErr)
			}
			if queued != nil {
				promotion, readErr := service.host.store.repo.Entry(ctx, in.ThreadID.String(), "queue-promoted:"+queued.QueueItemID)
				if readErr == nil {
					if promotion.RequestKey != key || promotion.RequestFingerprint != fingerprint {
						return ErrRequestConflict
					}
					replay = true
					current = threadResult(actor.state.view, mode)
					return nil
				}
				if !errors.Is(readErr, sessiontree.ErrEntryNotFound) {
					return readErr
				}
			}
			if existing, ok, readErr := service.lookupSendEntry(ctx, in.ThreadID, key); readErr != nil {
				return readErr
			} else if ok && queued == nil {
				if inbox != nil || existing.RequestFingerprint != fingerprint {
					return ErrRequestConflict
				}
				replay = true
				current = threadResult(actor.state.view, mode)
				return nil
			}
			// Once a batch has passed a waiting queue, let the promoted head run.
			if inbox != nil && actor.state.yieldToQueue && len(actor.state.view.Queue) > 0 {
				return ErrThreadBusy
			}
			if inbox != nil && (actor.state.view.Activity != ThreadActivityActive || actor.state.turnID != inbox.TurnID || actor.state.runID != inbox.RunID || actor.state.cancel == nil || actor.state.executionSealed || actor.state.view.Attention.InputCount+actor.state.view.Attention.ApprovalCount > 0) {
				return ErrThreadBusy
			}
			if actor.state.view.Cancellation != nil && actor.state.view.Activity == ThreadActivityActive {
				return ErrThreadBusy
			}
			if actor.state.view.TurnKind == TurnKindContextCompaction && actor.state.view.Activity == ThreadActivityActive {
				return ErrThreadBusy
			}
			if actor.state.executionSealed && actor.state.view.Activity == ThreadActivityActive {
				wait = actor.state.executionDone
				return nil
			}
			idle = actor.state.view.Activity != ThreadActivityActive
			if idle {
				return nil
			}
			if actor.sourceWindow != nil {
				prepareActive = true
				return nil
			}
			entries := []sessiontree.Entry{}
			queueIndex := -1
			if queued != nil {
				for i, item := range actor.state.view.Queue {
					if item.ID == queued.QueueItemID {
						expected, _ := stableFingerprint(queued.ExpectedInput)
						actual, _ := stableFingerprint(item.Input)
						if expected != actual || len(item.SupplementalContext) != 0 {
							return ErrRequestConflict
						}
						queueIndex = i
						break
					}
				}
				if queueIndex < 0 {
					return ErrRequestConflict
				}
				payload, _ := json.Marshal(queued.QueueItemID)
				entries = append(entries, sessiontree.Entry{ID: "steer-queue:" + key, Type: sessiontree.EntryQueueDeleted, ThreadID: in.ThreadID.String(), RequestKey: key, RequestFingerprint: fingerprint, Payload: payload})
			}
			now := time.Now().UTC()
			request := sessiontree.Entry{ID: "steer:" + key, Type: sessiontree.EntrySteeringRequested, ThreadID: in.ThreadID.String(), TurnID: actor.state.turnID.String(), RunID: actor.state.runID.String(), RequestKey: key, RequestFingerprint: fingerprint, CreatedAt: now,
				Metadata: subAgentUserMessageMetadata(messageOrigin),
				Message:  session.Message{Role: session.User, Content: input.Text, Attachments: sessionMessageAttachments(input.Attachments), References: sessionMessageReferences(input.References), Context: sessionMessageContext(input.Context), ModelContextSnapshot: sessionModelContext(input.ModelContextSnapshot)}}
			if inbox != nil {
				request.Metadata = map[string]string{inboxMetadata: "1"}
			}
			entries = append(entries, request)
			if err := service.appendRuntimeFactsError(ctx, in.ThreadID, entries); err != nil {
				return err
			}
			if queueIndex >= 0 {
				actor.state.view.Queue = slices.Delete(actor.state.view.Queue, queueIndex, queueIndex+1)
				actor.markComponents(threadQueueChanged)
			}
			actor.state.steering = append(actor.state.steering, request.ID)
			actor.state.view.Items = appendThreadItem(actor.state.view.Items, ThreadItem{ID: request.ID, TurnID: actor.state.turnID, RunID: actor.state.runID, Kind: ThreadItemSteering, Text: input.Text, CreatedAt: now, Attachments: cloneMessageAttachments(input.Attachments), References: slices.Clone(input.References), Context: slices.Clone(input.Context), Steering: &ThreadSteering{Status: ThreadSteeringPending}})
			actor.markItem(request.ID, ThreadItemAdded)
			actor.state.view.ViewVersion++
			if inbox == nil && actor.state.fragmentCancel != nil {
				actor.state.fragmentCancel(&agentharness.GracefulCancellation{Deadline: time.Now().Add(gracefulCancellationLimit)})
			}
			suspended = actor.state.cancel == nil
			current = threadResult(actor.state.view, mode)
			return nil
		})
		if err != nil {
			return ThreadView{}, err
		}
		if replay {
			return current, nil
		}
		if prepareActive {
			if err := service.prepareThreadView(ctx, in.ThreadID, actor); err != nil {
				return ThreadView{}, err
			}
			continue
		}
		if wait != nil {
			select {
			case <-ctx.Done():
				return ThreadView{}, ctx.Err()
			case <-wait:
			}
			latest := service.currentResult(actor, mode)
			if latest.Cancellation != nil {
				return ThreadView{}, ErrRequestConflict
			}
			continue
		}
		if idle {
			if queued != nil {
				current, err = service.startAcceptedResult(ctx, actor, in.ThreadID, input, nil, key, queued.QueueItemID, key, mode, nil, guard, queued)
			} else {
				current, err = service.startAcceptedResult(ctx, actor, in.ThreadID, input, nil, key, "", "", mode, nil, guard)
			}
			if errors.Is(err, ErrThreadBusy) {
				continue
			}
			if err != nil {
				return ThreadView{}, err
			}
		}
		if suspended {
			go service.continueCanonicalInput(actor, in.ThreadID, ThreadInteraction{ID: "steer:" + key, TurnID: current.TurnID, RunID: current.RunID}, InteractionResolution{}, nil, true)
		}
		return current, nil
	}
}

func (service *threadRuntimeService) steeringControl(actor *threadRuntimeState, agent *Agent) *engine.SteeringControl {
	var reviewedThrough uint64
	review := agent.inboxReview
	reviewed := false
	var turnID identity.TurnID
	var runID identity.RunID
	_ = actor.apply(context.Background(), func() error { turnID, runID = actor.state.turnID, actor.state.runID; return nil })
	reviewWork := func(ctx context.Context) (bool, error) {
		if !reviewed && review != nil {
			reviewed = true
			again, err := review(ctx, ThreadExecutionTarget{identity.ThreadID(actor.threadID), turnID, runID})
			if err != nil || again {
				return again, err
			}
		}
		if agent.parentEventReview != nil {
			target := ThreadExecutionTarget{identity.ThreadID(actor.threadID), turnID, runID}
			again, err := agent.parentEventReview(ctx, target)
			if err != nil {
				return false, err
			}
			if again {
				page, err := service.ListParentEvents(ctx, ListParentEventsInput{ThreadID: target.ThreadID, PendingOnly: true, Limit: 1})
				if err != nil {
					return false, err
				}
				// Admission happens in the next ordinary step. A host cannot
				// spin on a repeated notification or unconsumed receipt.
				if len(page.Events) == 0 || page.Events[0].CanonicalOrdinal <= reviewedThrough {
					return false, ErrRequestConflict
				}
				reviewedThrough = page.Events[0].CanonicalOrdinal
				return true, nil
			}
		}
		return false, nil
	}
	var hooks *activeTurnHooks
	control := &engine.SteeringControl{
		CanContinue: func(err error) bool {
			return !errors.Is(err, ErrEffectOutcomeUnknown) && !errors.Is(err, sessiontree.ErrEffectOutcomeUnknown)
		},
		Begin: func(ctx context.Context, prepare func() error) (context.Context, []session.Message, error) {
			var fragment context.Context
			var history []session.Message
			valid := func() error {
				if actor.state.turnID != turnID || actor.state.runID != runID || actor.state.view.Activity != ThreadActivityActive || actor.state.view.Cancellation != nil {
					return context.Canceled
				}
				return nil
			}
			install := func() {
				if actor.state.fragmentCancel != nil {
					actor.state.fragmentCancel(context.Canceled)
				}
				fragment, actor.state.fragmentCancel = context.WithCancelCause(ctx)
				hooks = actor.state.turnHooks
			}
			// A quick release still has to retire the previous fragment. Sleep
			// outside the actor and check all holds again on every wake.
			prepared := false
			for {
				var wake <-chan struct{}
				needPrepare := false
				err := actor.apply(ctx, func() error {
					if actor.state.messageEditKey != "" {
						return ErrThreadBusy
					}
					if err := valid(); err != nil {
						return err
					}
					p := &actor.state.pauses
					pending := p.refresh || len(actor.state.steering) > 0 || len(actor.state.inboxPrefix) > 0
					if pending && !prepared {
						needPrepare = true
						return nil
					}
					if p.refresh {
						if err := service.resolveSteeringInteractions(ctx, actor); err != nil {
							return err
						}
						actor.state.view.Pausing = false
						actor.state.view.ViewVersion++
						actor.state.fragmentCancel = nil
						p.refresh = false
					}
					if len(p.holders) > 0 {
						wake = p.wake
						return nil
					}
					if len(actor.state.inboxPrefix) > 0 {
						if err := service.applyInboxPrefix(ctx, actor); err != nil {
							return err
						}
					} else if len(actor.state.steering) > 0 {
						reviewed = false
						if err := service.applySteering(ctx, actor, runID); err != nil {
							return err
						}
					}
					if prepared {
						meta, err := service.host.store.repo.Thread(ctx, actor.threadID)
						if err != nil {
							return err
						}
						path, err := service.host.store.repo.Path(ctx, actor.threadID, meta.LeafID)
						if err != nil {
							return err
						}
						history, err = sessiontree.BuildContextChecked(path, sessiontree.ContextOptions{})
						if err != nil {
							return err
						}
					}
					install()
					return nil
				})
				if err != nil {
					return nil, nil, err
				}
				if needPrepare {
					// Projection settlement emits observations outside the actor lock.
					if prepare != nil {
						if err := prepare(); err != nil {
							return nil, nil, err
						}
					}
					prepared = true
					continue
				}
				if wake == nil {
					return fragment, history, nil
				}
				select {
				case <-ctx.Done():
					return nil, nil, ctx.Err()
				case <-wake:
				}
			}
		},
		Finish: func(ctx context.Context, waiting bool) (bool, error) {
			sealed := false
			err := actor.apply(ctx, func() error {
				if actor.state.messageEditKey != "" {
					return ErrThreadBusy
				}
				if actor.state.runID != runID {
					// A retired execution cannot change its successor's owner.
					sealed = true
					return nil
				}
				if actor.state.view.Cancellation != nil {
					return context.Canceled
				}
				pending := len(actor.state.steering) > 0
				if pending && waiting {
					var err error
					pending, err = service.interrupts(ctx, actor)
					if err != nil {
						return err
					}
				}
				if pending || !waiting && (actor.state.pauses.refresh || len(actor.state.pauses.holders) > 0) {
					return nil
				}
				actor.state.executionSealed = true
				sealed = true
				return nil
			})
			return sealed, err
		},
	}
	control.HookContext = func() (*session.ModelContextSection, bool) {
		if hooks == nil {
			return nil, false
		}
		return hooks.note, true
	}
	control.ReviewPending = reviewWork
	control.ReviewCompletion = func(ctx context.Context, last string) (bool, error) {
		if hooks == nil {
			return false, nil
		}
		actor.mu.Lock()
		pending := actor.state.turnID != turnID || actor.state.runID != runID || actor.state.view.Cancellation != nil || len(actor.state.steering) > 0 || actor.state.pauses.refresh || len(actor.state.pauses.holders) > 0
		actor.mu.Unlock()
		if pending {
			return true, nil
		}
		return hooks.review(ctx, ThreadExecutionTarget{identity.ThreadID(actor.threadID), turnID, runID}, last)
	}
	return control
}

func (service *threadRuntimeService) resolveSteeringInteractions(ctx context.Context, actor *threadRuntimeState) error {
	var facts []sessiontree.Entry
	resolution := InteractionResolution{Accepted: false, Outcome: "cancelled"}
	payload, _ := json.Marshal(resolution)
	for _, interaction := range actor.state.view.Interactions {
		if interaction.Resolved || interaction.TurnID != actor.state.turnID {
			continue
		}
		facts = append(facts, sessiontree.Entry{ID: "interaction-resolved:" + interaction.ID, Type: sessiontree.EntryInteractionDone, ThreadID: actor.threadID, TurnID: interaction.TurnID.String(), RunID: interaction.RunID.String(), Payload: payload})
	}
	if len(facts) > 0 {
		if err := service.appendRuntimeFactsError(ctx, identity.ThreadID(actor.threadID), facts); err != nil {
			return err
		}
	}
	for _, interaction := range actor.state.view.Interactions {
		if !interaction.Resolved && interaction.TurnID == actor.state.turnID {
			actor.resolveInteraction(interaction.ID, resolution)
			delete(actor.state.pendingInteractions, interaction.ID)
		}
	}
	return nil
}

func (service *threadRuntimeService) applySteering(ctx context.Context, actor *threadRuntimeState, runID identity.RunID) error {
	batch, err := service.stepInputs(ctx, actor)
	if err != nil {
		return err
	}
	if actor.state.view.Attention.InputCount+actor.state.view.Attention.ApprovalCount > 0 {
		interrupt, err := service.interrupts(ctx, actor)
		if err != nil {
			return err
		}
		if !interrupt {
			return ErrThreadBusy
		}
	}
	if err := service.resolveSteeringInteractions(ctx, actor); err != nil {
		return err
	}
	var facts []sessiontree.Entry
	for _, id := range batch {
		payload, _ := json.Marshal(sessiontree.SteeringResolution{SteeringID: id})
		facts = append(facts, sessiontree.Entry{ID: "steer-resolved:" + id, Type: sessiontree.EntrySteeringApplied, Metadata: map[string]string{inboxBatchKey: batch[0]}, ThreadID: actor.threadID, TurnID: actor.state.turnID.String(), RunID: runID.String(), Payload: payload})
	}
	if err := service.appendRuntimeFactsError(ctx, identity.ThreadID(actor.threadID), facts); err != nil {
		return err
	}
	for i := range actor.state.view.Items {
		item := &actor.state.view.Items[i]
		if slices.Contains(batch, item.ID) {
			item.Steering = &ThreadSteering{Status: ThreadSteeringApplied}
			actor.markItem(item.ID, ThreadItemReplaced)
		}
	}
	if _, ok := service.factory.(InboxBatchPolicy); ok && len(actor.state.view.Queue) > 0 {
		actor.state.yieldToQueue = true
	}
	actor.state.steering = actor.state.steering[len(batch):]
	actor.state.view.ViewVersion++
	return nil
}

// threadSteeringProjection advances only affected pending requests. Historical
// reads and incremental item presentation use the same chronological reducer.
type threadSteeringProjection struct {
	states   map[string]ThreadSteering
	pending  map[string]map[string]bool
	terminal map[string]bool
}

func (projection *threadSteeringProjection) observe(entry sessiontree.Entry) ([]string, error) {
	if projection.states == nil {
		projection.states = map[string]ThreadSteering{}
		projection.pending = map[string]map[string]bool{}
		projection.terminal = map[string]bool{}
	}
	switch entry.Type {
	case sessiontree.EntrySteeringRequested:
		state := ThreadSteering{Status: ThreadSteeringPending}
		if projection.terminal[entry.TurnID] {
			state = ThreadSteering{Status: ThreadSteeringCancelled, Reason: "task_ended"}
		} else {
			if projection.pending[entry.TurnID] == nil {
				projection.pending[entry.TurnID] = map[string]bool{}
			}
			projection.pending[entry.TurnID][entry.ID] = true
		}
		projection.states[entry.ID] = state
		return []string{entry.ID}, nil
	case sessiontree.EntrySteeringApplied, sessiontree.EntrySteeringCancelled:
		resolution, err := sessiontree.DecodeSteeringResolution(entry)
		if err != nil {
			return nil, err
		}
		status := ThreadSteeringApplied
		if entry.Type == sessiontree.EntrySteeringCancelled {
			status = ThreadSteeringCancelled
		}
		projection.states[resolution.SteeringID] = ThreadSteering{Status: status, Reason: resolution.Reason}
		delete(projection.pending[entry.TurnID], resolution.SteeringID)
		return []string{resolution.SteeringID}, nil
	case sessiontree.EntryTurnMarker:
		if entry.TurnStatus == sessiontree.TurnCompleted || entry.TurnStatus == sessiontree.TurnFailed || entry.TurnStatus == sessiontree.TurnAborted {
			projection.terminal[entry.TurnID] = true
			changed := make([]string, 0, len(projection.pending[entry.TurnID]))
			for id := range projection.pending[entry.TurnID] {
				projection.states[id] = ThreadSteering{Status: ThreadSteeringCancelled, Reason: "task_ended"}
				changed = append(changed, id)
			}
			delete(projection.pending, entry.TurnID)
			return changed, nil
		}
	}
	return nil, nil
}

func steeringProjection(entries []sessiontree.Entry) (map[string]ThreadSteering, error) {
	projection := threadSteeringProjection{}
	for _, entry := range entries {
		if _, err := projection.observe(entry); err != nil {
			return nil, err
		}
	}
	if projection.states == nil {
		return map[string]ThreadSteering{}, nil
	}
	return projection.states, nil
}
