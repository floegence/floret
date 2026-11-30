---
type: Decision
title: Canonical Thread Goals
description: One journal-owned objective and same-context natural-stop reflection.
tags: [runtime, goals, context, recovery]
---

# Summary

Floret owns one optional current Goal per thread. Enable model maintenance and
natural-stop reflection with runtime.WithAgentGoals. User management uses the
optional runtime.ThreadGoalController returned by Host.ThreadService. Neither
management operation starts execution or interrupts an in-flight request.
The canonical journal is the sole durable authority; products only authorize,
map and present it. Goals have no dependency on todos.

Model set/delete timeline facts expose `source_tool_call_id` within their thread, turn and run when the journal records the invocation. User changes and committed completion do not claim a source invocation. This presentation metadata does not enter model history.

A published model set also carries `source_tool_item_id` when the indexed invocation is unique in that execution. Readers can associate the two headings across reading pages and defer goal text until inspection.

The Harness installs Goal once per execution, using the same decision for tool
composition, dispatch, paired-result handling, context admission, reflection and
the terminal guard. Explicit Goal continuation installs this behavior even when
the Agent does not enable Goals for ordinary Turns. Pure compaction does not.
The tool declares a write to canonical thread state, with no external resources.
Its handler is added to an independent sealed registry at each tool-surface
boundary; a conflicting host handler or explicit definition fails rather than
replacing the canonical tool. A host tool name or annotation grants no internal
authority. Dispatch and result handling are bound to the installed Thread, Turn
and Run, while ordinary tools retain host effect authorization and finalization.
Goal mutations and reviews retain their journal writer; paired results retain
the Engine's canonical message commit path. There is no additional durable owner,
public ownership flag or schema migration.

Natural stop retains only the checked review ID. The terminal transaction reads
Goal sources for its own active branch and revalidates any claimed review against
the current version and work boundary. An absent Goal does not require loading
historical messages or rebuilding model context. A timed-out completed-turn
submission can reconcile the identical terminal request once, without running
the provider or dispatching tools. A save point alone does not establish success.

# Contract

SetGoal and DeleteGoal carry a stable request key and expected Goal version.
A mutation or review replay preserves its single committed fact; a stale version returns Conflict
and the current Goal without changing it. Text is retained exactly, with no
Goal-specific length ceiling or truncation. Prompts ask for clear, concise,
understandable desired results. Multi-stage work with verification normally uses
a Goal; direct answers and brief read-only checks normally do not. An existing
unfinished Goal remains in force across those checks. User and model mutations share the same journal
writer and increment the same version.

User deletion suppresses automatic recreation for the same task. An answer,
approval, retry, restart or compaction is not a new task. The model can update
user-created Goals while preserving unfinished requirements. Only a genuinely
new ordinary user task can justify new_task after a deletion.

The model-facing Goal schema describes each operation-dependent field at its
property: set needs text, delete needs a reason, and review needs outcome and
evidence. The flat object retains provider portability. A pure typed decoder
checks these requirements before presentation, resources or effect authorization;
rejected inputs receive bounded model correction without a Goal mutation or
public tool Activity. The canonical owner retains version, execution and
pending-work checks as ordinary operation semantics. Stable Goal instructions identify
`Goal runtime fact` as engine state, not a new user request or authorization.
The existing typed facts, chronological user-role provider projection and
stored text are unchanged. A changed tool description is still a changed
provider surface: exact-surface continuation is invalidated on a new Turn,
while canonical history and confirmed tool exchanges remain intact.

Goal updates append typed runtime facts at the next logical model request,
including subsequent requests in the same Turn. Stable instructions and tool
definitions remain unchanged. The existing prepared-request retry owner retains
its frozen snapshot and provider continuation. Canonical regeneration admits typed Goal facts after the exact retry source without accepting ordinary conversation suffixes. Compaction retains exact Goal
facts beside the summary; it never asks a summary model to reconstruct them.
Cache reuse depends on the provider and actual usage, not a promised percentage.

# Natural stop and recovery

Explicit user submission uses the optional ThreadGoalSubmitter. One journal
transaction writes the Goal and, only when no canonical Turn is active, accepts
the submitted user text as a normal Turn. Active execution, questions and
approvals receive only the Goal change. The existing actor installs the admitted
run with its canonical item prefix, including the Goal fact before the user input,
and the existing execution path prepares it. Later edits and deletion remain
immediately visible. The actor installs user mutations and their canonical view
in one serialized operation. Stable item IDs reconcile persisted facts with
uncommitted live text; only presentation ordinals are reassigned, preserving
canonical Path positions and rejecting missing or reordered durable identities. Products do not inspect state
and call Send afterward. SetGoal and DeleteGoal retain their save-only contract.

The Goal entry's existing request key and fingerprint deduplicate both outcomes.
An exact replay retains its original admission decision after completion, Stop
or restart; it cannot wake a thread that was only updated. A stale Goal version
changes nothing. Persistence failure rolls back both changes. Preparation or
provider failure uses the normal recoverable Turn failure while retaining the
saved Goal. A fresh explicit submission may start again. No new journal shape,
receipt, queue owner or domain schema is introduced.

The executing model uses the existing stop hook and continuation path. A typed
internal reflection asks it to compare the Goal, user constraints and existing
results, finish necessary work, ask for needed decisions, or honestly report an
external blocker. It should reuse existing evidence and perform only necessary
missing checks. This is not an independent reviewer or a second model session.

The runtime-owned goal tool supports set, delete and review. Set never marks
completion. Review supplies completed, continue or blocked with brief evidence,
bound to the Goal version, Turn, Run and latest work boundary. Pending work tools
must finish first. Later work, steering, interaction resolution or a Goal change
invalidates the review. A valid completed review becomes completed only in the
same atomic journal commit as successful Turn completion. Deleting an obsolete
Goal is not a replacement for reflection.

At most two forced continuations are admitted per Turn, including recovered
attempts; editing the Goal does not reset this count. Exhaustion is a recoverable
execution failure, retaining the Goal for explicit retry/continue or deletion.
Stop cancels execution and reflection while retaining the objective. Deletion
cancels later checks without stopping ongoing work. There is no background wake
or infinite execution loop. A last-moment Goal edit cannot produce stale success;
if it races the terminal commit the Turn fails recoverably.

Ordinary Fork copies the Goal at the selected path position and then evolves
independently. A delegated mission resets inherited Goal content so the child
maintains its own task. Domain schema 22 -> 23 preserves existing canonical
entries and every earlier migration; old writers reject the new envelope.

Product authorization persists under the public GoalSubmissionRequestKey before
SubmitGoal. The factory receives that same ordinary execution identity; products
must not derive private hashes or duplicate admission decisions.

# Explicit compaction continuation

ContinueGoal on CompactContextInput is an additive public API decision. Omission
or false preserves the published pure-compaction contract. True authorizes one
idle-only admission that selects goal_continuation from an active canonical Goal,
otherwise context_compaction. The journal stores requested intent, effective kind
and fingerprint atomically; exact replay cannot reevaluate Goal or wake work.

One execution first performs required compaction or explicit noop, then enters the
existing Engine loop. Installation does not commit its terminal. Preparation
errors, bounded reflection exhaustion and provider errors settle recoverably with
the Goal retained. Questions, approvals, Stop, Retry and restart use existing
owners. Canonical preparation facts and confirmed tools prevent repeated work;
Unknown effects reject compaction-driven Goal continuation until a new explicit user input acknowledges the recovery boundary; inspection-and-continue remains available without automatic replay.
Goal context admission is the first business-request boundary. A deletion before
it prevents work; later deletion keeps the established review-only cancellation
semantics. Edits and stale-review protection retain the existing journal owner.

Schema 28 -> 29 preserves historical pure compaction and every migration edge.
Hosts authorize, pass intent and display canonical state. They never send a second
message after completion, reconnect or initialization. See
[behavioral coverage](../../runtime/thread_goal_compaction_test.go) and
[migration coverage](../../internal/sessiontree/backend_domain_v29_migration_test.go).

# Goal activity presentation

Structured activity optionally carries a detached GoalActivity: operation, version,
original objective, confirmed mutation flag and recorded review outcome/evidence.
It is display data, not lifecycle authority. A completed review never replaces the
atomic completed Goal fact. Live tools and history share one projection; historical
reads recover only the matching invocation and canonical review at its position,
without rewriting entries or borrowing later Goal text. Matching uses the
invocation span so fork entry re-keying preserves confirmed review evidence. Unknown or rejected
reviews never inherit requested outcomes. Text has no artificial preview limit;
observation redaction still applies. Existing structured renderers remain valid.

# Evidence

- Public opt-in and controls: ../../runtime/agent.go, ../../runtime/thread_goals.go
- Canonical mutations, review boundaries and terminal guard: ../../internal/sessiontree/goals.go
- Tool entry and execution installation: ../../internal/agentharness/goal_tool.go
- Same-context admission and reflection: ../../internal/agentharness/goals.go
- Exact compacted facts: ../../internal/session/compaction/compaction.go
- Behavioral and migration coverage: ../../runtime/thread_goals_test.go,
  ../../runtime/thread_goal_ownership_test.go,
  ../../internal/agentharness/goal_tool_test.go,
  ../../runtime/thread_goal_submit_test.go,
  ../../internal/sessiontree/goals_test.go,
  ../../internal/sessiontree/backend_domain_v23_migration_test.go

User Goal changes may precede the first Turn. Public current and history omit absent execution identities; they never invent a run to render a control fact. Executable items retain their populated identities.

## Mutation before presentation hydration

User Goal mutations initialize the existing actor through its acknowledgment
read before canonical installation. Creating with `CreateAck`, then setting a
Goal without first reading a view, preserves ThreadID and the idle lifecycle.
The same rule covers deletion as the first operation after restart. Mutating a
Goal never relies on a host presentation read for actor initialization.
