---
type: Adoption Workflow
title: Recover an Interrupted Turn
description: Recover one exact Floret turn after restart without replaying a domain side effect.
resource: /runtime/thread_runtime.go
tags: [workflow, adoption, recovery, authority]
timestamp: 2026-08-18T00:00:00Z
---

# Goal

Resume or reconcile an interrupted turn after process loss without fabricating
identity, following the wrong user, or replaying an irreversible effect.

# Steps

For a settled conversation, present explicit `ThreadResumer.Resume` only when
`ThreadRuntimeFacts.CanResume` permits the displayed execution. Bind the click to
its exact Thread/Turn/Run. This appends a new typed turn from current history,
not a user message or a replay from a retry checkpoint.

Retain the acknowledged turn identity immediately. If the host missed that
binding, `ThreadTurnRequestReader.ReadTurnRequest` accepts a fresh query scope
and the exact opening Thread/Turn/Run. Match the result to the original host
request and recheck authority before an explicit retry. See the [reader](../../runtime/thread_turn_request.go).

Use the optional [turn result reader](../../runtime/thread_turn_result.go) with
that opening execution and fresh scope to observe a specific turn after follow-ups
or restart. Its RunID identifies the latest execution of that turn. Only a
confirmed final boundary supplies final item identities and a bounded preview.
An absent outcome means the turn has not settled. Unavailable identity or scope
returns no result. A reply is never proof of a host effect. This additive API
keeps ThreadService unchanged and requires no new persistent state.

For factories opting into InboxBatchPolicy, only a promoted queue head can
share its first step with an authorized prefix. The host checks each original
sender and execution scope outside the thread lock. A changed prefix, origin,
supplement or model context ends sharing. At most 32 entries including the
head fit within the 32 KiB budget, with a large head progressing alone.
After an active inbox step passes a queued input, further posts wait for
the next run or an empty queue. This bounds overtaking under constant load.
Read ThreadInputPlacementReader.LookupInputPlacement by original request key
to order applied inputs on the path. A joined request retains its own content
and a redirected send disposition. Its batch is not a cancellation target.

WithAgentInboxReview can request one additional model step per applied batch.
WithAgentParentEventReview lets an active parent wait for delegated results
before each natural finish. Return true only for new pending parent events.
Each additional decision requires an advancing canonical receipt. A stale
request fails with ErrRequestConflict. Waiting interactions and idle parents
are unaffected. The observer must respect cancellation and cannot grant access.
The callback runs outside the actor, never on a waiting interaction. A new
step reads the current host context without submitting synthetic input.

Read ThreadInboxService.LookupInbox with the scoped original request key
before retrying a post. Posts reuse the durable steering request and its
resolution. PostInbox targets only the authorized active execution and leaves
provider calls and pending interactions alone. Each step applies up to 32
ordinary posts within 32 KiB of serialized messages, always allowing the
first. WithdrawInbox races application under the same thread owner. An applied
input entered context and may still belong to an unsuccessful turn.

1. Open the Host with the same durable storage source.
2. Hydrate the exact thread through `ThreadService.View`; Floret validates the
   canonical turn markers and current leaf.
3. Let the runtime recover only the admitted input, attachment references, and
   retry source recorded in the journal. It must not use the thread creator as
   the acting host user or rebuild a provider transcript.
4. Treat waiting approval or input as a pending interaction and surface it
   through the normal view; resolve it with `Respond` using a stable request key.
   After process loss, approval does not resurrect an executor. Floret atomically
   cancels a prepared effect and pairs its original tool call with a factual
   not-executed result before provider continuation. A new call needs current
   authorization; renamed tools never inherit an old call's approval. Concurrent
   hydration and response recovery share one in-process owner and cannot replace
   a live executor.
5. If a dispatched effect outcome is unknown, Floret fails the turn during
   live execution or startup. Show the typed failure and never replay the tool.
6. If the journal already contains a cancel request without its terminal,
   complete the same canonical cancellation transaction during hydration. Do
   not create a second cancel fact or redispatch the old effect.
7. A completed-turn intent identifies the exact terminal request, not merely the model's output. Recovery confirms the same request against the current cancellation, effect and Goal guards before any redispatch. Repeated timeouts expose `awaiting_confirmation`; `ThreadFinishConfirmer.ConfirmTurnFinish` accepts only the authorized thread, turn and run. Confirming never edits a prior failure or treats an old save point as a successful turn.

   File-per-thread and single-file SQLite use the same confirmation rules. A wrapped or joined deadline qualifies when all underlying causes are storage deadlines. A mixed cleanup or integrity failure retains its classification. An exact committed receipt can establish completion even when returning the transaction result failed. Member journals read response ownership for the current run and select interaction, effect, steering and Goal sources for settlement.

   If both the intent write and its readback time out, the running Host exposes pending confirmation for that execution. Explicit confirmation reads the intent again. When storage confirms its absence, the Host settles the pending run with a storage failure. A conflicting identity or unreadable intent cannot establish absence.

# Verify

Test restart hydration, attachment identity, waiting interactions, unknown
effects, cancellation, and write failure. The [runtime API](../api/runtime.md)
defines the host-facing contracts.

# Boundary

[Turn hooks](../../runtime/turn_hooks.go) follow the active Turn across input
waits. Preparation runs once before task inference. Goal, inbox and receipt
reviews precede completion checks. A check may supply two corrections via
managed model context. The terminal owner detaches the observer before
calling it outside the lock. A recovered execution never repeats these
process-local callbacks. Explicit Retry admits fresh work.

Floret owns turn admission, execution identity, canonical terminal state,
effect attempt identity, and durable thread facts. The host owns endpoint
authorization, external resource resolution, and product audit; it must not
infer lifecycle state from those records or rewrite the Floret journal.

Graceful cancellation bounds in-process effect-finalization waiters by one
five-second deadline, even when the engine
has already stopped consuming tool results. Uncertain dispatched effects retain
the existing terminal classification; shutdown must not wait for an abandoned
finalization callback. See [effect dispatch](../../internal/agentharness/effect_dispatch.go).

A user stop selects the current Turn and binds its latest Run under the same
runtime lock that commits cancellation. A concurrent Ask User response may
advance the Run within that Turn, but cannot invalidate the user's stop.
Execution-context cancellation retains the exact Run fence, so a late context
callback cannot cancel a later continuation.

A resolved input waits for the prior execution to finish its durable pause before
claiming its continuation. ThreadRuntime appends the continuation save point and
installs its in-memory Run under one actor lock. AgentHarness consumes that
admission without appending another marker. Stop during finalization therefore
still targets the prior owner; Stop during preparation targets an already
canonical successor. The same cancellation transaction closes both cases.

Exact published v7.107.9 synthetic databases qualify approved and denied
approvals, unchanged and renamed tools, pending input, retained call/result
pairs, and zero replayed effects through ordinary and blank-module adoption
tests. Settlement failure rolls back; a repeated restart does not append again.
