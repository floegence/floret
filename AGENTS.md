# Floret Repository Guide

This file is the repository-level operating guide for `floret/`.

## Tool Design

- Tools stay general-purpose; results are clear and factual — observed facts, confirmed effects, explicit uncertainty.
- The LLM decides task-specific handling inside runtime-enforced permissions and safety limits. No hardcoded task decisions, no accumulating special-case rules.
- Recovery must not blindly replay uncertain effects, silently substitute targets, or widen the requested scope without authorization. Never infer retry safety from error wording alone.
- Human interaction only at a real authorization boundary, for user-only input, or on explicit instruction.
- Verify at the final model-visible and user-visible boundary.

## Git Workflow

Goals:

- keep development, release, and open-source hygiene consistent and auditable;
- never develop directly on `main`;
- preserve every intentional commit;
- keep local `main` and `origin/main` aligned whenever `main` is pushed;
- keep repository workflow rules in `AGENTS.md`.

### Main Rules

- Never develop directly on `main`.
- Every change must be done in a dedicated worktree plus feature branch whenever the repository has an initial commit.
- For an unborn repository, create the initial implementation on a dedicated orphan feature branch first, then integrate it into `main` only after review.
- `main` is only for `pull --ff-only` and final integration.
- Do not leave uncommitted changes in the `main` worktree.
- Do not create backup branches unless the user explicitly asks for one.
- Do not leave task-owned worktrees in detached HEAD state as a substitute for cleanup. Keep work on a named feature branch, resolve cleanup blockers, and remove the merged task worktree and branch.
- If local `main` is pushed, push the full current local `main` tip together with all of its latest commits.
- Do not partial-push `main`, and do not update `origin/main` through another branch while newer local `main` commits remain unpublished.
- One feature equals one dedicated worktree plus one local private branch.
- Keep feature branches private until they are merged into `main`.
- Do not introduce or rely on `go.work` or `go.work.sum` in this repository, sibling repositories, or their shared parent directory.
- Do not wire local sibling repositories into manifests, lockfiles, imports, or build/test configuration.
- Default sync strategy for a feature branch: `git rebase origin/main`.
- Do not merge `origin/main` into a feature branch in the normal flow.
- Preserve intentional commit history when integrating:
  - use `git merge --ff-only "$BR"` on `main` once the feature branch history is ready;
  - if the feature branch history is too noisy, clean it inside the feature branch before integration instead of hiding it behind `--squash`.
- Resolve conflicts only inside the feature worktree, never on `main`.
- Do not merge feature branches into each other.
- Conflict resolution must preserve the semantic intent of all involved branches, not just produce text that compiles.
- Before resolving merge or rebase conflicts, review the substantive commits on each side for new features, bug fixes, behavior changes, tests, and user-facing workflows.
- Do not drop, overwrite, or silently weaken current or historical functionality unless the user explicitly approves that product decision.
- If two branches introduce incompatible behavior, surface the product or architecture tradeoff instead of choosing one side silently.
- After resolving conflicts, run focused checks for the affected behavior in addition to the repository quality gate.
- If a feature branch has already been pushed and someone depends on it, switch to a conservative coordination flow instead of freely rewriting history.

Recommended setup after the first commit exists:

```bash
git fetch origin
git switch main
git pull --ff-only

BR=codex/<topic>
WT=../floret-<topic>
git worktree add -b "$BR" "$WT" origin/main
```

### Feature Sync

Inside the feature worktree:

```bash
git status
# The worktree must be clean before rebasing.

git fetch origin
git rebase origin/main
```

If conflicts happen:

```bash
git add <resolved-files>
git rebase --continue
```

If you are unsure:

```bash
git rebase --abort
```

After every rebase:

```bash
git diff origin/main...HEAD
```

Then rerun the relevant local quality gate from this file.

### Integration Back To Main

Once the feature branch is ready:

```bash
git switch main
git fetch origin
git pull --ff-only

# If local main is already ahead of origin/main, publish the full local main tip first.
# Do not keep older local main commits unpublished while only pushing the new feature result.
# git push origin main

git merge --ff-only "$BR"
git push origin main
```

Cleanup:

```bash
git worktree remove "$WT"
git branch -d "$BR"
```

If the feature branch was pushed:

```bash
git push origin --delete "$BR"
```

Additional rules:

- Remote `main` should always move directly to the latest local `main` tip whenever `main` is pushed.
- Do not discard, collapse, or silently rewrite meaningful feature commits during integration.
- If a conflict happens on `main`, abort and go back to the feature worktree.
- Do not create safety or backup branches for routine rebases. If extra safety is needed, ask the user before creating one.
- Recommended Git configuration:

```bash
git config --global rerere.enabled true
git config --global merge.conflictstyle zdiff3
```

### Commit Messages

Use Conventional Commit style for every commit:

```text
<type>(<scope>): <summary>
```

Rules:

- Use a lowercase type. Prefer `feat`, `fix`, `docs`, `test`, `refactor`, `chore`, `build`, or `ci`.
- Always include a concise lowercase scope that names the affected area, for example `runtime`, `provider`, `tools`, `session`, `storage`, `docs`, or `repo`.
- Keep the summary in imperative mood, start it lowercase, and omit a trailing period.
- Use English for commit messages.
- Examples:
  - `feat(runtime): add streaming event contracts`
  - `fix(provider): disable reasoning for title summaries`
  - `docs(repo): document commit message format`

### v7 Semantic Versioning

- `v7.16.2` is the public API compatibility baseline. Its exact published
  contracts, and compatible additions released afterward, are protected within
  v7. Earlier releases are outside the source/API compatibility promise; do not
  add aliases, substitute shapes, or exceptions to restore their old APIs.
- From `v7.16.2` onward, do not delete or rename exported symbols, narrow previously
  accepted valid inputs, change established JSON field names or values, or
  change documented `errors.Is` / `errors.As` classifications.
- Deprecations must remain available for at least one complete minor release
  series. Removal is allowed only in the next major version.
- Compatible additions still require an explicit public API decision, focused
  tests, the generated API baseline update, README and OKF review, and a
  changelog entry. Do not treat a green compatibility tool as design approval.
- Security emergency changes must document their compatibility and migration
  impact explicitly. Do not preserve or replace unsafe behavior through a
  silent fallback, substitute path, or unsupported transitional shape.
- Run the v7 `go/types` baseline test and published-release adoption gate for
  every public API change. `scripts/check_v7_api_compatibility.sh` compares the
  exact published `v7.16.2` module with `HEAD`; absence of a local tag must not
  skip that comparison. Review additions since the baseline as protected API
  too; passing the fixed-baseline check does not authorize removing them.
- This API baseline reset does not reset the permanent domain-schema migration
  lineage or authorize losing existing conversation data.

### Domain Schema Migration Contract

- The Floret backend session-tree domain schema is a permanent migration
  lineage. Version 46 is the current schema. The exact version 2 to version 3
  SubAgent admission migration, version 3 to version 4 transactional root
  inventory migration, version 4 to version 5 typed runtime migration, version
  5 to version 6 segmented-record migration, version 6 to version 7 exact
  run-identity and unknown-effect terminal migration, and version 7 to version
  8 Engine-continuation classification migration, and version 8 to version 9
  canonical thread-context identity migration, and version 9 to version 10
  durable model-context migration, and version 10 to version 11 explicit
  cancellation and confirmed tool-result migration, and version 11 to version 12
  completed-tool input interaction migration, version 12 to version 13
  typed context-only turn migration, and version 13 to version 14 canonical
  run-identity migration, and version 14 to version 15 thread-reference
  migration, version 15 to version 16 typed steering migration, and version
  16 to version 17 managed model-context snapshot migration, and version 17 to
  version 18 request-fitted output budget migration, and version 18 to
  version 19 canonical parent event migration, and version 19 to version 20
  completed-error input interaction migration, and version 20 to version 21
  returned effect uncertainty migration, and version 21 to version 22
  request-bound token accounting migration, and version 22 to version 23
  canonical Goal migration, and version 23 to version 24
  visible-character attribution and measurement-scope migration, and version 24 to
  version 25 canonical output-source migration, and version 25 to version 26
  compaction decision evidence migration, and version 26 to version 27
  canonical compaction boundary migration, and version 27 to version 28
  request-bound measurement boundary migration, and version 28 to version 29
  explicit Goal continuation migration, and version 29 to version 30
  canonical body-block migration, and version 30 to version 31
  structured activity-body migration, and version 31 to version 32
  canonical per-thread preparation migration, and version 32 to version 33
  capacity-evidence manifest migration, and version 33 to version 34
  image-capacity evidence manifest migration, and version 34 to version 35
  canonical host-work facts and completion admission migration, and version 35 to
  version 36 tool-only pending Activity membership migration, and version 36 to
  version 37 built-in semantic identity migration, and version 37 to version 38
  immutable message revision migration, and version 38 to version 39
  segmented tool-output retention migration, and version 39 to version 40
  completed-turn confirmation migration, and version 40 to version 41 explicit
  resume migration, version 41 to version 42 reference-history migration, and
  version 42 to version 43 child-membership migration, and version 43 to
  version 44 frozen message-revision context migration, and version 44 to version 45
  usage evidence migration, and version 45 to version 46 separate reasoning
  migration are required
  automatic edges. Version 14 makes
  explicit marker `Entry.RunID` authoritative. Its migration may use only a
  validated canonical marker identity or an unambiguous same-path ancestor;
  observation metadata and custom observation entries never advance execution
  identity. Conflicting, missing, or ambiguous source authority fails closed.
  Future changes
  must append every contiguous `n -> n+1` edge; they must not reset the lineage,
  raise the minimum version, or remove an already released migration.
- `runtime.Open` and `NewBackendRepo` own Floret domain migration automatically.
  `runtime.Open` may return a Host while migration and final verification run in
  a Host-owned worker. No canonical operation may observe unpublished or
  partially migrated state; readiness waits must honor caller cancellation, and
  Host shutdown must wait for the active storage transaction to settle.
  Each source publishes a validated thread dependency closure atomically; bounded
  staging commits never expose partial journals. Monolithic v2-v5 sources require
  a resumable source scan before their thread authorities can be located. This
  scan belongs to the migration worker, never the synchronous Open path. Only
  v2-v5 stores may defer new-thread admission until this identity scan completes;
  v6+ stores and current stores must admit new threads immediately. Source
  records remain authoritative until publication and are removed only after
  complete inventory verification. Already published threads remain usable if
  another thread fails. A failure in shared source authority must retain that
  source and block every dependent publication without guessing or dropping data.
- Fresh stores initialize directly at the current domain schema. Existing
  current stores open without rewriting canonical bytes. Supported older state
  migrates exactly once, and repeated startup is idempotent.
- Normal current-store startup checks existing thread readiness anchors before
  historical preparation. It must not revalidate complete prepared histories or
  rewrite matching query manifests on each restart. Missing/stale metadata,
  migration publication, explicit inspection, and requested source reads retain
  their integrity checks. Parent-event recovery remains independent of query
  readiness and validates source authority before publishing missing receipts.
  A ready status is not a complete integrity-audit result.
- Every migration must validate the exact source authority used to derive new
  state and validate the complete current invariant before publication. Unknown,
  ambiguous, drifted, corrupt, or future state fails closed without publishing
  or deleting its source. Durable staging is private, restartable migration work;
  its existence never authorizes runtime reads or execution.
- Tests for each edge must cover fresh and current state, every supported
  source shape, preservation of durable records, restart idempotency, write
  failure, cancellation, panic rollback, schema drift, and future versions.
- This automatic domain migration is distinct from the public explicit
  v2.2/SQLite-v16 to v3 backend conversion. Normal startup must not inspect,
  convert, dual-read, or mutate that external legacy physical schema.
- Floret migrates only Floret-owned state through its own storage kernel. Hosts
  and downstream products must treat the backend records as opaque and must
  not reconstruct, patch, or migrate Floret domain records themselves.
- SQLite physical formats 1 -> 2 -> 3 -> 4 -> 5 use transactional metadata/layout
  changes only and must not copy or clear canonical records. Logical storage
  7 -> 8 -> 9 -> 10 -> 11 -> 12 -> 13 -> 14 -> 15 -> 17 -> 18 -> 19 -> 20 -> 21 -> 22 -> 23 migrates through Host-owned transactions and the permanent
  session-tree lineage; version 16 retains its explicit migration classification. A logical format marker identifies the migration owner;
  it does not assert that every historical thread is already prepared. An
  incompatible domain envelope must advance this logical fence so released older
  runtimes return `ErrStoreTooNew` before decoding domain authority. Prompt
  history uses append-ordered scope/category records; the global v1 snapshot
  reader belongs exclusively to migration. Do not reintroduce whole-cache
  snapshots, runtime dual reads, or checkpoint writes for unrelated scopes.

### Historical Conversation Release Gate

- A Flower/Floret upgrade must preserve every supported historical conversation.
  Readability, canonical identity, complete tool exchanges, explicit continuation,
  restart, Retry and Fork are release requirements, not best-effort recovery.
- Keep immutable synthetic fixtures generated by exact published writers, with
  producer source, version, commit and checksums. Never commit real user data.
- Enable tracked hooks with `git config core.hooksPath .githooks`. Local
  pre-push qualifies each distinct outgoing main/release commit. Only local
  adoption gates run the released-writer continuation matrix; GitHub CI must
  not run it indirectly. Pin model-visible prefixes to published readers;
  never refresh a historical baseline from the code under test.
- Run ordinary historical migration regressions and the blank-module candidate
  adoption gate before integration. Candidate and published adoption gates must
  open copied released-writer databases, continue historical threads through
  public APIs, verify retained facts and repeat after restart. These checks must
  not depend on opt-in environment variables.
- For a data incident, also qualify an isolated consistent database copy with
  fake providers. Verify every checkpoint, related branches and source hashes.
  Production qualification is startup, migration and read-only inspection only;
  continuing the user's task always requires an explicit user command.
- Preserve every released migration and append a transactional edge for repairs.
  Ambiguous authority fails without mutation. Do not add host-owned repair,
  runtime guesses, automatic tool replay or destructive cache resets.

### Conflict Resolution Principles

- Resolve conflicts only in the feature worktree.
- During `git rebase origin/main`, do not use `--ours` and `--theirs` blindly:
  - `--ours` usually means the rebasing target (`origin/main`);
  - `--theirs` usually means the replayed feature commit.
- Start from the latest `main` structure and then re-apply the real feature intent on top of it.
- For renames, file moves, formatting changes, or import reshuffles:
  - keep the latest `main` layout first;
  - then restore the feature logic in the new location.
- For generated files, snapshots, and lockfiles:
  - prefer regeneration over manual conflict stitching.
- For shared contracts, schemas, and cross-package payload fields:
  - align semantics manually instead of blindly taking one side.
- For behavior conflicts that are not obvious from conflict markers, inspect the relevant commit history and tests so that fixes and existing behavior are not regressed.
- If you are not confident about the resolution, abort the rebase and reassess.

## Engineering Principles

- Floret is a reusable interactive AI agent engine, not a graph workflow or multi-agent orchestration framework.
- Keep the engine prompt-first, event-observable, deterministic under fake providers, and easy to test without real model calls.
- Prefer small contracts over framework-style extension layers.
- Keep provider, context, tool runtime, session storage, and host UI concerns separated.
- Important intent and policy decisions must be observable through events or testable state.

## Refactoring Simplicity Principle

- Do not optimize for the smallest patch when a local fix would preserve
  duplicated ownership, confusing control flow, or parallel lifecycle paths.
- Prefer a coherent refactor that leaves fewer concepts, one obvious execution
  path, and sharper ownership boundaries, even when it deletes or replaces a
  larger amount of code.
- Introduce an abstraction only when it removes more branching, state, or
  duplication than it adds. A facade around two active implementations is not
  simplification.
- Prefer deleting or merging obsolete receipts, projections, ledgers,
  capabilities, recovery identities, caches, and compatibility paths over
  wrapping them in another coordinator.
- Floret is a single-process engine. Prefer bounded in-memory state for active
  execution, streaming drafts, subscribers, pending interactions, attempt
  tokens, and short-lived deduplication. Persist only facts that must survive a
  restart or affect future agent context.
- Do not apply distributed-system coordination patterns to in-process state.
  WAL barriers, leases, authority handoffs, generation graphs, durable replay,
  and recovery proofs require a concrete failure invariant that cannot be
  satisfied by one owner, stable identifiers, a uniqueness constraint, or a
  current-state snapshot.

## First-Principles And Occam Review

- Start every diagnosis and design from observable behavior, source contracts,
  and reproducible evidence. Separate facts, assumptions, and decisions before
  editing; a plausible narrative is not a substitute for a traced call path or
  failing behavior test.
- Reduce the problem to its necessary inputs, invariants, single owner, and
  user-visible outcome. Implement the smallest complete model that satisfies
  those invariants; reject speculative recovery, compatibility, and extension
  requirements.
- Prefer one authoritative state, one ownership boundary, and one obvious
  execution path over parallel projections, fallback implementations,
  compatibility layers, or multiple independently advancing revisions.
- Active runtime state belongs to one in-process owner. Canonical storage is the
  only durable fact source. Live updates are observation, not a second durable
  lifecycle or replay protocol.
- Provider calls may be repeated at failure boundaries when stable identities
  and canonical uniqueness prevent duplicate user-visible results. Do not
  delay normal execution merely to guarantee exactly-once provider dispatch.
- Tool side effects are different from provider calls: persist the minimum
  intent required before an irreversible effect, never replay an uncertain
  effect automatically, and do not generalize that safety barrier into the
  rest of the runtime.
- Compatibility exists only for an identified consumer. Every compatibility
  path must name that consumer, its removal condition, and its removal release;
  otherwise remove it instead of maintaining a silent fallback.
- When evidence contradicts an assumption, update the model and tests first.
  Do not hide uncertainty behind retries, polling, broader persistence, or a
  second state machine.
- Every architecture review must answer: what is the simplest explanation
  supported by evidence, who is the single owner, which state must truly be
  durable, and which proposed code can be deleted? A design that cannot answer
  these questions is not ready to implement.

## OKF Project Knowledge Bundle

- `okf/` is this repository's OKF v0.1 project knowledge bundle. It is maintained
  for humans and agents that need to understand Floret quickly.
- `okf/` is documentation only. It is not a runtime feature, public Go API, host
  integration surface, storage contract, provider capability, or tool protocol.
- When a change affects important architecture, public API, execution identity,
  maintainer workflow, or durable design decisions, evaluate whether `okf/` must
  be updated in the same change.
- OKF content must follow the repository language policy: English is the default
  for committed project documentation.
- Every non-reserved `.md` file under `okf/` is an OKF concept document and must
  include YAML frontmatter with a non-empty `type` field.
- `index.md` and `log.md` are OKF reserved filenames. Directory `index.md` files
  provide progressive disclosure; `log.md` records knowledge-bundle updates.
- Only the root `okf/index.md` may declare `okf_version: "0.1"` frontmatter.
  Other `index.md` files must not use frontmatter.
- OKF documents must stay agent-readable, link-rich, and diffable. Prefer concise
  explanations with links to source files over copied source or generated API
  dumps.
- OKF documents may explain internal implementation concepts for contributors,
  but must not teach downstream applications to import or depend on `internal/*`.
- Changes that touch `okf/` must pass the OKF conformance tests and the repository
  quality gate.

## Host Integration Boundary

Floret is the reusable agent engine. It owns provider loop execution, tool
dispatch, permission/resource/approval lifecycle, runtime observation, core
control signal contracts, and opaque model state lifecycle.

Floret must not import or encode downstream product concerns such as UI blocks,
timeline reducers, Desktop or Env App adapters, durable product thread stores,
session grants, filesystem scope policy, target routing, approval UI, provider
credentials, provider profile persistence, or product-specific modes.

Downstream hosts must integrate through Floret public packages such as
`config`, `runtime`, `tools`, and `observation`; they must not depend on Floret
`internal/*`. New host-facing boundary capabilities must be exposed as general
public API with tests and documentation.

Floret's durable journal, public turn pages and projections, pending approval
snapshot, and typed Agent todo state are the single source of truth for admitted
user/assistant conversation, turn/run order and lifecycle, control signals,
approvals, todos, tool invocation identity, result, error, and host-owned
pending-work settlement. Downstream hosts may retain product authorization,
security audit, routing, unadmitted commands, and transport diagnostics, but
must not persist a second queryable Agent lifecycle or rebuild it from audit
records.

Canonical user messages contain product-neutral ordered references to text,
files, directories, terminals, processes, and threads, and admitted `MessageContextItem`
snapshots. Submitted reference kind, label, text, and truncation status belong
to model history; `ResourceRef` stays opaque and never becomes model content or
authorization evidence. `UserInput.Context` holds durable, non-secret runtime
facts effective from that message onward. Changes append a new snapshot rather
than rewriting earlier inputs. Floret validates, fingerprints, and atomically
admits these facts and uses one projection for execution, continuation, retry,
fork, and compaction. Hosts must not persist a second admitted mapping.

`ThreadQueryReader` is the optional read-only canonical query boundary. Hosts
supply freshly authorized scope for every query, page, read, and aggregate.
Thread references never grant access. Search covers only current active-path
public messages and persisted tool facts, excluding reasoning, secrets, provider
state, correction records, and queued inputs. Derived metadata belongs to the
canonical owner, is rebuildable from canonical sources, and updates in the same transaction. Full-text indexes, token terms,
inverted postings and startup/background text-index builds are prohibited.
SQLite persists only source locators and metadata, never a second transcript
or lifecycle. Explicit text matching reads authorized canonical content on
demand. Bounded frozen pagination snapshots remain in memory and are invalid after restart.

`ModelContextSnapshot` is the complete managed runtime fact collection. Nil
means no update; an empty collection clears managed facts. Admission copies,
validates and sorts unique keys. Dynamic `ToolSurface` supplies snapshots at
logical provider preparation boundaries. Floret appends changed full snapshots
and derives user-role change messages through one chronological projection.
Managed facts are not user requests, title inputs, retry anchors or authorization.
Hosts do not deduplicate, persist or reconstruct these facts. Compaction retains
an exact snapshot at the cut and applies tail updates in order; transport retries
replay frozen requests. Required collection failures settle with
`model_context_unavailable`. Schema 17 uses a new envelope in the existing
physical namespace so older writers reject upgraded stores.

`SupplementalContext` is an explicit ephemeral contract for secrets and other
material that must not survive the current provider turn. Ordinary references
and runtime facts must not use it. It must not become durable history, provider
continuation state, or a source for rebuilding canonical references.

The provider preparation boundary freezes the complete rendered canonical
history, including references and admitted context. Compaction must read the
complete eligible projection without fixed message previews or silent transcript
truncation. One budgeted generator owns ordered batching and lossless UTF-8
fragments; intermediate candidates stay in memory and install only after full
input coverage and final validation. Incomplete or over-budget summaries fail
without installing a partial checkpoint. Compaction, canonical retry,
projection upgrades, and execution-configuration changes have explicit observable
boundaries. Presentation filtering must never remove canonical model messages.
Schema-invalid model tool arguments receive paired validation feedback with at
most two regeneration opportunities. They cannot authorize, dispatch, or acquire
control ownership; projector, storage, and effect failures do not enter this path.

General capabilities may move into Floret only when they are product-neutral
agent-engine contracts. Product policy and UI semantics stay in the host. If a
future design intentionally changes this boundary, update the relevant
repository rules, public API documentation, tests, and release notes before a
downstream host consumes the change.

## Concept Vocabulary and Identity Rules

Floret concepts are intentionally small and strict. Use these names exactly; do not
invent near-synonyms when a concept below already fits.

### Runtime Actors

- `Agent` is the configured assistant persona plus capabilities exposed to a run or
  thread. It is not a process, provider client, or durable conversation.
- `Engine` is the lower-level single-run executor. It owns provider loop control,
  tool invocation, compaction decisions, prompt-cache requests, and event emission.
- `AgentHarness` is the durable host-facing conversation layer. It owns threads,
  turn lifecycle, retries, forks, titles, and the projection of a thread path into
  one engine execution.
- `SubAgent` is a parent-managed durable child thread exposed through the runtime
  host facade. It is not a graph workflow node, swarm participant, or host-owned
  pending tool process.
- `TestingHarness` means deterministic scripted providers and test helpers. It must
  stay outside production control flow.

### Execution Identity

- `ThreadID` identifies a durable conversation journal. It is the identity used by
  `agentharness`, `sessiontree`, and host UIs that persist conversation state.
  Child threads also use `ThreadID` as their durable identity; agent paths and
  task names are references, not storage ownership.
- `TurnID` identifies one user-facing turn in a thread. A turn has lifecycle state
  such as idle, running, waiting, completed, failed, interrupted, or cancelled.
- `RunID` identifies one engine/provider execution. A standalone engine run uses a
  `RunID` without a durable `ThreadID`; a normal harness turn usually sets
  `RunID == TurnID`, but code must never rely on that equality.
- `PromptScopeID` identifies the reuse boundary for prompt-cache segments, toolset
  snapshots, provider request ledgers, and provider response ledgers. Durable threads
  normally use `PromptScopeID == ThreadID`; standalone runs use `PromptScopeID == RunID`.
- `TraceID` correlates events across a logical execution trace. It is for observation,
  not storage ownership.
- `LogicalRequestID` may identify a user-visible request spanning retries or transport
  attempts. It must not replace `RunID`, `TurnID`, or `TraceID`.
- `SessionID` and `session_id` are not core execution identities. They are allowed
  only inside host/test UI API and view-state types where the product resource is an
  "agent session"; code crossing into engine, provider, cache, observation, storage,
  or tools must convert that value to `ThreadID` and/or `PromptScopeID`.

### Conversation Storage

- `Entry` is one immutable journal entry in a `sessiontree.Repo`.
- `Journal` is the ordered set of entries for a thread.
- `Path` is the active branch projection from root to leaf.
- `Leaf` is the current active entry pointer for a thread.
- `Fork` creates a new thread or branch from an existing entry.
- Provider-visible message projection is Floret internal context assembly state.
  Hosts must not build, persist, or replay it as a public runtime contract.
- `TranscriptStore` stores engine-level transcript messages for isolated runs. It
  must not pretend to be durable thread storage.

### Tools, Permissions, and Effects

- `ToolDefinition` is the provider-visible local tool schema.
- `HostedToolDefinition` is a provider-native capability and must not be dispatched
  by the local tool runtime.
- `ToolInvocation` is one validated local tool execution.
- `ToolResult` is the structured outcome returned to the provider and observation
  layers.
- `Permission`, `Approval`, `Effect`, and `ResourceRef` describe whether a tool may
  run, who approved it, what side effects it can cause, and which files, commands,
  URLs, or other resources it touches.
- `ControlSignal` is engine-owned loop control such as completion or user input. It
  is not a normal host command and must remain observable.

### Messages, Context, and Prompt Cache

- User, assistant, system, tool-call, tool-result, compaction-summary, and control
  messages are distinct categories. Do not encode these distinctions only in free
  text.
- `ContextPolicy` is configuration. `Usage` is message-context budget state.
  `RequestEstimate` is provider-request size estimation. `ContextPressure` is the
  decision signal derived from native usage, estimates, or provider overflow.
- Prompt-cache rows and JSON must use `prompt_scope_id` / `PromptScopeID`, not
  `run_id` as the reuse boundary. Segment authorship may record
  `CreatedByRunID` and `CreatedByTurnID`, but those fields do not define reuse.
- Provider raw plans are provider-specific rendered fragments. If raw fragments are
  missing, malformed, or for the wrong adapter, fail explicitly instead of rebuilding
  them from higher-level request data.
- `MessageContextItem` is an admitted, durable host snapshot of Kind, Title,
  and Text, effective from its canonical user message.
- `MessageReference` is an ordered, durable, user-visible fact on a canonical
  user message. Its `ResourceRef` is opaque to Floret and is never authorization
  evidence. `SupplementalContext` is validated ephemeral input for the current
  provider turn only; the two contracts must not be derived from each other
  after admission.

### Events, Observation, Artifacts, and Storage

- `Event` is the engine/harness event stream. Important decisions, policy boundaries,
  retries, compactions, approvals, provider requests, and tool outcomes must be
  observable through events or testable state.
- `Observation` is a sanitized host/test projection of events, context, prompt-cache
  records, and session-tree entries.
- `Artifact` is durable tool or run output. Artifact ownership must use explicit
  `ThreadID`, `TurnID`, `RunID`, and `TraceID` fields where applicable.
- `internal/storage` defines the shared domain kernel. Public physical storage
  implements `storage.Backend`, and runtime ownership starts at `runtime.Open`. Storage APIs must name the domain object they delete or load,
  such as thread data, prompt scopes, metadata, or transcripts.

### Profiles and Capabilities

- `ProviderProfile` is the host/test UI provider configuration.
- `AgentProfile` is persona metadata plus the base system prompt.
- `PromptIdentity` is the hashable identity of the resolved prompt source.
- `Capability` describes what the host/provider can expose. Skills and MCP servers
  are capability sources, not core engine identities.

### Visibility and Go Naming

- Export a type, method, or field only when it is part of a package contract.
  Package-local helper concepts stay unexported.
- Cross-package data structures must carry explicit identity fields; they must not
  infer `ThreadID`, `TurnID`, `RunID`, or `PromptScopeID` from each other.
- Do not use vague names such as `session`, `context`, `request`, `state`, or `id`
  for package contracts when the narrower concept is known. Prefer names such as
  `ThreadID`, `TurnID`, `PromptScopeID`, `ProviderRequest`, `ContextPressure`, or
  `TranscriptStore`.
- Project code must not keep unsupported contract parsing, transitional shape paths, silent substitutes, or comments explaining removed shapes. Floret has not launched; when a shape is wrong, reject it or delete it completely.

## IMPORTANT Design Constraints

- `IMPORTANT:` comments mark product, security, or interaction invariants that must stay rare, intentional, and backed by code or tests where practical.
- If a change would remove, bypass, weaken, or contradict an `IMPORTANT:` comment, discuss the design impact with the user and receive explicit confirmation before implementing that change.
- Do not work around an `IMPORTANT:` constraint with hidden substitute behavior, alternate entry points, or silent unsupported-contract paths.
- When adding a new `IMPORTANT:` comment, keep it concise, explain the invariant rather than the implementation detail, and add focused test coverage or another enforceable guard whenever possible.

## Language Policy

- English is the default language for maintained repository content.
- Use English for source identifiers, comments, tests, scripts, docs, and commit/PR-facing text.
- Non-English text is allowed only for explicit localization or language-sensitive fixtures.

## Communication Clarity

- Problem-analysis conclusions and solution designs must use concise, plain, and clear language.

## Quality Gate

`go.mod` is the Go toolchain version authority. Build, test, CI, and release
checks must use its patch version; maintained build instructions must match.

Run before integration:

```bash
go test ./...
```

Changes that add or update `okf/` content must also satisfy the repository OKF
conformance tests, which are part of `go test ./...`.
