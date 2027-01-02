# Floret OKF Update Log

- 2027-01-02: Document [remote dispatch ownership](api/runtime.md#compaction-attempt-history).

- 2026-12-31: Define [compaction attempt history](api/runtime.md#compaction-attempt-history) and its [logical fence](api/storage.md).

- 2026-12-31: Describe [summary headroom](api/runtime.md#visual-compaction-and-media-locators) with verified execution inputs.

- 2026-12-31: Specify [object updates and replay](decisions/managed-model-context.md).

- 2026-12-30: Specify [settled work history](architecture/host-work.md#historical-output) across edits.

- 2026-12-28: Document [public positions across attempts](architecture/host-work.md) after restart.

- 2026-12-28: Clarify [bounded settlement and pending answers](architecture/host-work.md).

- 2026-12-21: Document [turn request lookup](workflows/recover-interrupted-turn.md) after an interrupted host binding.

- 2026-12-20: Describe [dense history preparation and verification](workflows/history-performance.md#dense-histories-before-the-first-checkpoint).

- 2026-12-20: Document [live drafts and request attempts](api/runtime.md) across automatic compaction and thread view expansion.

- 2026-12-20: Clarify [tool preview boundaries](api/storage.md) for no-op compactions.

- 2026-12-18: Specify [draft removal and joined reading publication](api/storage.md).

- 2026-12-17: Specify [separate reasoning](api/runtime.md) and the [domain 46 upgrade](api/storage.md).

- 2026-12-17: Document [usage coverage](api/runtime.md) and its [storage fence](api/storage.md).

- 2026-12-17: Clarify [hosted search during compression](api/runtime.md#visual-compaction-and-media-locators) and optional failure handling.

- 2026-12-16: Bound [progress-only reading updates](api/thread-updates.md#scoped-item-windows) within a single reading interest and leaf.

- 2026-12-16: Define [summary prefix preservation and hosted-tool conflicts](api/runtime.md#visual-compaction-and-media-locators).

- 2026-12-16: Define [bounded streaming progress in facts subscriptions](api/thread-updates.md#scoped-item-windows).

- 2026-12-15: Document [read-only thread sampling with a verified request prefix](api/runtime.md#thread-sampling).

- 2026-12-15: Document [native assistant boundaries for summary cuts](api/runtime.md#visual-compaction-and-media-locators).

- 2026-12-15: Document [summary fitting, opt-in background work and progress metrics](api/runtime.md#visual-compaction-and-media-locators).

- 2026-12-15: Document the [interaction boundary for trailing runtime facts](api/runtime.md#visual-compaction-and-media-locators).

- 2026-12-15: Document [shared Retry history selection and projection v15](api/runtime.md#failed-turn-retry-and-queued-interactions).

- 2026-12-15: Require [structured checkpoints](api/runtime.md#visual-compaction-and-media-locators) before advancing a split writer.
- 2026-12-15: Record [summary declaration stability and read-only native replay](api/runtime.md#visual-compaction-and-media-locators).
- 2026-12-15: Document the single [compaction generator](api/runtime.md#visual-compaction-and-media-locators), native history ranges, per-attempt measurements and live operation progress.

- 2026-12-15: Update [DeepSeek Flash](api/provider.md) and the [nine-provider catalog review](../scripts/model-catalog/README.md).

- 2026-12-14: Describe the read-only [thread sampling contract](api/runtime.md#thread-sampling) and its source checks.

- 2026-12-13: Document bounded Activity restoration for complete [thread views](api/runtime.md#views-and-subscriptions).

- 2026-12-13: Clarify independent summary pressure, committed attempt evidence,
  ordered visual sources and incomplete terminal rejection in [runtime](api/runtime.md).

- 2026-12-13: Document advertised `persistent` effort and forward-compatible
  [OpenAI inventory parsing](api/provider.md#compatible-gateway-inventories).

- 2026-12-11: Document verified wire prefixes, isolated fallback, and separate
  output reserves for the summary and the post-installation request.

- 2026-12-10: Preserve parent-agent source for SubAgent messages while retaining
  ordinary user roles and canonical text; project non-authorizing attribution
  through queue promotion, Retry, Fork and compaction.

- 2026-12-09: Document the canonical non-model parent retained at Retry save
  points and its exact path-reader validation; no data migration is required.

- 2026-12-09: Route Google Gemini through native Interactions with stateless
  signed-history replay, local function-call binding, and model-native reasoning
  controls; see [provider](api/provider.md).

- 2026-12-08: Bound ordinary checkpointed continuation to the validated
  checkpoint, retained tail and exact context references; preserve full-path
  Retry selection without new SQLite schema or transcript state.

- 2026-12-07: Document steering status on reading pages and steering during retry preparation.

- 2026-12-06: Document web search headings on reading pages and sequence previews.

- 2026-12-06: Document request pressure and capacity evidence on historical compaction nodes.

- 2026-11-30: Document member first dispatch, receipt identity and selection of canonical tool output.

- 2026-11-27: Document bounded bidirectional reads of canonical item ranges and exceptions.

- 2026-11-24: Document target-scoped wait notifications and committed parent-event observation.

- 2026-11-20: Document execution-scoped reuse of immutable prompt segments.

- 2026-11-19: Document transcript-free scheduling reads for active and cold threads.

- 2026-11-19: Document bounded live effect-result reconciliation without tool replay.

- 2026-11-16: Separate steering from dispatched-effect cancellation. Retain turn
  and host restrictions, withdraw pending authorization and expose an optional
  yield signal for observations of independently managed work.

- 2026-11-10: Refresh reviewed provider inventories, document Gemini 4 foreground
  limits and Responses/subscription boundaries, and qualify GLM thinking controls
  through published public gateways.

- 2026-11-10: Retain canonically admitted host-work completion after a retry
  checkpoint, including restart, without replaying confirmed effects.

- 2026-11-09: Finalize source window budgets before publication and install the
  same membership for items, turns, locators and subsequent deltas.

- 2026-11-09: Expose per-turn canonical failure facts for historical diagnostics
  without changing journal storage or adding host-owned persistence.

- 2026-11-09: Preserve native provider history across the v11 to v12 projection
  upgrade when the canonical prefix matches; invalidate changed prefixes and
  exact-surface continuation at the final provider request boundary.

- 2026-11-09: Bind optional Stop preconditions to exact executions and project
  terminal interruption facts into model context; preserve historical checkpoint
  boundaries, canonical records, and unchanged host presentation.
- 2026-11-09: Specify additive large-output APIs, pre-preview source ownership,
  stream watermarks, bounded literal search, retention failures and Fork lifetime;
  advance the permanent domain edge to 39 and logical fence to 14.

- 2026-11-09: Define optional autonomous input policy at the Agent boundary;
  retain historical questions and independent authorization controls.

- 2026-11-08: Fence schema 37 with logical storage 12; preserve exact logical 11
  migration, bounded restart and atomic rollback. Release gates qualify old
  reader rejection without canonical mutation.

- 2026-11-08: Close known-undispatched calls during approval recovery without
  replaying effects; qualify released v7.107.9 histories and atomic rollback.

- 2026-11-08: Compact the model-facing ask-user contract while preserving
  released v7 argument admission, frozen definitions and pending interactions.
  Qualify compact restart and answers in blank release consumers.

- 2026-11-06: Route malformed model arguments through the Engine-owned bounded
  correction episode; retain exact DeepSeek history, confirmed effects and
  canonical questions across restart, Retry and Fork.

- 2026-11-06: Validate conditional Goal inputs before execution and classify
  typed decoder rejection through bounded model correction without exposing
  invalid calls as Activity or reclassifying projector and business failures.

- 2026-11-05: Clarify that standalone web fetch reads a known URL independently
  of host search configuration, without changing execution or public contracts.

- 2026-11-05: Document canonical ask-user field guidance and Goal operation
  requirements; distinguish runtime state from user instructions without changing
  historical facts, accepted inputs or provider roles.

- Repair pending Activity membership through schema 36 and the existing bounded
  preparation owner; qualify exact v7.107.4 historical cold reads and continuation.

- 2026-11-05: Validate exact DeepSeek history boundaries within Runtime-grouped
  messages and qualify a released-writer incident fixture through adoption.

- 2026-11-05: Preserve exact saved DeepSeek assistant boundaries across Retry;
  retain native reasoning and confirmed tool exchanges without resetting state.

- 2026-11-03: Document linear current-turn ancestry and same-read validated
  source reuse in [storage](api/storage.md).

- 2026-11-03: Complete the public unknown Activity outcome contract, attention
  and range semantics; qualify executor-restart projections without source rewrites.

- 2026-11-03: Document the additive v7.101 original provider failure evidence
  contract, authorized host presentation and unchanged retry/storage ownership.

- 2026-11-02: Document bounded provider preparation source lookups, transactional
  coverage and first-use costs in [storage](api/storage.md).

- 2026-10-30: Document Anthropic native Messages ownership, bounded caching,
  signed history and request-bound usage in [provider](api/provider.md).

- 2026-10-29: Clarify confirmed terminal Responses snapshot preservation for
  length continuation; see [provider history](api/provider.md).
- 2026-10-29: Add explicit model-image transformation with bounded decoding,
  source geometry and animation preservation; see [provider](api/provider.md).

- 2026-10-28: Add bounded atomic range navigation and protected identity selection;
  see [thread updates](api/thread-updates.md).

- 2026-10-27: Bind the Goal tool and lifecycle through one Harness execution
  installation, declare canonical state writes, and preserve host tool authority;
  see [thread Goals](decisions/thread-goals.md).

- 2026-10-26: Settle admitted cancellation before stopping shared history
  preparation during shutdown; qualify concurrent queue admission and repeated
  shutdown under the race detector in [thread updates](api/thread-updates.md).

- 2026-10-26: Separate bounded SendAck admission from complete execution
  preparation, preserve Stop and legacy full-view publication, and document
  bounded cold query snapshots in [thread updates](api/thread-updates.md).

- 2026-10-26: Document bounded single-mutation title values in Activity
  summaries, using existing canonical locations without detail preparation;
  see [runtime](api/runtime.md).

- 2026-10-25: Retain canonical Goal disposition in field-only summaries while
  deferring text and review evidence; see [thread updates](api/thread-updates.md).

- 2026-10-25: Document canonical defaults in empty activity body locators and
  their ordered merge in [runtime](api/runtime.md).

- 2026-10-25: Preserve selected-window priority for current bounded sidebar
  summaries through the existing foreground owner; see [thread updates](api/thread-updates.md).

- 2026-10-25: Document transactional parent-recovery source coverage and
  child-history startup regression budgets in
  [history performance](workflows/history-performance.md).

- 2026-10-25: Document automatic one-time browsing preparation, separate display
  readiness and exact lifecycle summary sources in [runtime](api/runtime.md).

- 2026-10-24: Separate accepted display navigation from complete recovery;
  document canonical parent receipt source paging and its qualification limits
  in [history performance](workflows/history-performance.md).

- 2026-10-24: Add explicit baseline summaries to avoid duplicated host reads
  and preserve read watermark ownership; see [thread updates](api/thread-updates.md).

- 2026-10-24: Document optional source-bound activity text extents, original
  source preservation and older-metadata absence in [thread updates](api/thread-updates.md).

- 2026-10-24: Qualify Moonshot Kimi K3.1 Pro/Highspeed, capability-selected
  output budgets and reasoning/tool replay before downstream release adoption.
  See [provider support](api/provider.md#moonshot-kimi-k31-catalog).

- Qualify bounded actor-resident activity field sources and private incremental
  catch-up for growing history preparation; document remaining product gates in
  [thread updates](api/thread-updates.md).

- 2026-10-23: Document source-backed window initialization, shared private index
  preparation and atomic promotion to the existing complete actor. Preserve
  explicit first-upgrade and product acceptance limits in
  [thread updates](api/thread-updates.md#shared-cold-preparation).

- 2026-10-23: Persist Engine-owned output receipt intervals and expose optional
  item timestamps across live views, history, restart and Fork. See
  [output sources](decisions/output-sources.md#output-timing).
- 2026-10-23: Batch exact SQLite body records within existing page budgets and
  prioritize selected-thread preparation over sidebar scans on the prepared
  repository. Preserve cancellation and source validation; see
  [cold preparation](api/thread-updates.md#shared-cold-preparation).

- 2026-10-23: Separate current-store readiness from full history inspection;
  reuse existing readiness anchors while retaining migration, repair, recovery
  and requested-source checks. Record deterministic access budgets in
  [history performance](workflows/history-performance.md#current-schema-startup-residency).
- 2026-10-23: Document shared cold preparation, exact request attribution and
  remaining first-window scaling in [thread updates](api/thread-updates.md#shared-cold-preparation).
- 2026-10-23: Read ordinary tool bodies only when selected by checked context;
  preserve control-result equality and Goal semantics in cold history hydration.

- 2026-10-23: Partition the ordinary runtime race suite into two complete,
  disjoint jobs without extending timeouts or dropping tests. See
  [quality gate](workflows/quality-gate.md).

- 2026-10-23: Document bounded media-retention reads, concurrent-change rejection,
  and exact contiguous path windows in [storage](api/storage.md#bounded-canonical-maintenance-reads).

- 2026-10-22: Align pending terminal-event waits with exact actor result readiness;
  retain passive receipt admission and subscription-owned waiting. See
  [runtime observation](api/runtime.md#bounded-thread-observation-and-failure-reasons).

- 2026-10-22: Resolve cancellation requests through canonical control locators
  during runtime settlement and diagnostics, preserving bounded deadlines and
  original request provenance. See [history performance](workflows/history-performance.md#turn-terminal-settlement).

- 2026-10-22: Split focused race qualification into independent CI suites while
  preserving every package and test. See [quality gate](workflows/quality-gate.md).

- 2026-10-22: Connect monolithic v2–v5 migration to bounded source scans,
  resumable identity directories and independent canonical publication. Document
  the initial admission wait, exact released repair semantics and source cleanup
  checks in [storage](api/storage.md#resumable-canonical-preparation).

- 2026-10-22: Add migration-only source locators for v5 recovery journals and
  historical root inventories. Preserve released patch ordering and intermediate
  validation, source fingerprints and checkpoint rollback; the monolithic
  production boundary remains documented in [storage](api/storage.md#domain-migration).

- 2026-10-22: Bound resident query continuations and move cold reconstruction
  outside mutation transactions, with source revalidation and fixed metadata
  windows. See [canonical queries](api/thread-query.md).

- 2026-10-22: Document schema 32 per-thread preparation for segmented v6–v31
  sources, complete source-inventory verification before cleanup, and bounded
  query metadata verification. Record the remaining monolithic startup gate in
  [storage](api/storage.md#domain-migration) and [runtime](api/runtime.md#storage-startup).

- 2026-10-22: Remove full-text indexing completely. Physical 5/logical 10 retire derived terms transactionally; metadata browsing reads only page bodies. See [canonical queries](api/thread-query.md) and [storage](api/storage.md).

- 2026-10-22: Bound repeated request-history reads to execution-owned turn facts
  and exact latest-request lookups. Preserve all drift and checkpoint semantics;
  see [history performance](workflows/history-performance.md#provider-request-preparation).

- 2026-10-21: Settle ordinary turns from ordered current-turn records and retain
  complete-path validation for Goal-guarded completion. Record exact-read
  regressions and remaining limits in
  [history performance](workflows/history-performance.md#turn-terminal-settlement).

- 2026-10-21: Add thread-scoped canonical media inventory so hosts can retain
  media incrementally without a cross-thread descriptor snapshot. See
  [runtime media inventory](api/runtime.md#thread-service).

- 2026-10-21: Return the Host while storage migration and final verification
  run in its owned worker; expose migration status and cancellable readiness
  waits while preserving global publication for current released formats. See
  [runtime startup](api/runtime.md#storage-startup) and
  [storage](api/storage.md#domain-migration).

- 2026-10-21: Add a canonical SQLite dense-tool fixture writer with exact item,
  journal and database hashes; verify restart and public continuation. See
  [history performance](workflows/history-performance.md#canonical-dense-tool-qualification-fixtures).

- 2026-10-21: Resolve full-text item associations independently of window preview
  size through the optional [item body reader](api/thread-updates.md#canonical-body-reads-and-search),
  preserving fresh authorization, restart and live-source ownership.

- 2026-10-21: Preserve Goal mutation identity before first presentation hydration, including Ack creation and restart. See [Goals](decisions/thread-goals.md#mutation-before-presentation-hydration).

- 2026-10-21: Bound ordinary live text growth coalescing to 25ms while keeping
  immediate semantic boundaries and the existing byte limit. See [native thread
  updates](api/thread-updates.md#publication-and-compatibility).

- 2026-10-20: Share exact canonical entry locators across lifecycle admission,
  replay and settlement; record SQLite scaling diagnostics and explicit remaining
  limits in [history performance](workflows/history-performance.md#exact-admission-and-terminal-locators).

- 2026-10-20: Resolve confirmed tool results through exact indexed canonical sources, validating active-path identity without full historical projection. See [runtime contracts](api/runtime.md).

- 2026-10-20: Separate raw control-output body extents from trimmed display text, preserve whitespace-only access and evict reconstructible transformed bodies. See [native updates](api/thread-updates.md#active-output-residency).

- 2026-10-20: Keep merged query appends proportional to new source bytes through fixed canonical boundaries and optional atomic term insertion. Append SQLite physical 3 -> 4 with rollback and historical opaque-record preservation; retire runtime FTS replacement. See [canonical queries](api/thread-query.md) and [storage](api/storage.md).

- 2026-10-20: Stream canonical search-index rebuild sources through the shared term collector, preserving exact public fields and excluding private reasoning without complete-source cache residency. See [history diagnostics](workflows/history-performance.md#streaming-query-rebuild-sources).

- 2026-10-20: Validate current-schema bodies one entry at a time, retain canonical locators before domain checks, and share metadata-only query correspondence. Preserve exact citation-range validation during index construction; record allocation diagnostics and remaining startup limits in [history performance](workflows/history-performance.md#current-schema-startup-residency).

- 2026-10-20: Document [cold summary source reads](workflows/history-performance.md#cold-summary-source-reads), frozen independent semantic regressions and remaining metadata/residency limits.

- 2026-10-20: Share Engine-owned active output with bounded display readers,
  budget draft bytes and spill private temporary blocks. Preserve path redaction,
  accepted prefixes, graceful stop and exact SQLite restart hashes; document
  remaining complete commit and actor metadata limits in
  [native thread updates](api/thread-updates.md#active-output-residency).

- 2026-10-20: Read terminal canonical intervals outside the actor lock, share
  lifecycle precedence and reconcile observed overlays by stable item identity.
  Qualify SQLite exact output, stale intervals, readable active state and
  affected-item terminal presence; retain explicit remaining residency limits.

- 2026-10-20: Document accepted canonical text eviction and exact complete/window reconstruction, including legacy snapshot freezing and remaining metadata/initialization limits.

## 2026-10-20 — Incremental canonical actor installation

- Share chronological turn/context/lifecycle reducers and exact appended intervals under the existing actor. Preserve canonical interaction ordering, public snapshot isolation and failed-read recovery. Document kernel scaling and the remaining full-residency/window limits in [native updates](api/thread-updates.md#incremental-canonical-installation).

## 2026-10-20 — Canonical metadata windows

- Share [body-free storage reads](api/storage.md) across sequential pages and bidirectional stable-anchor windows. Frozen leaves survive append and reject path changes without body hydration or long database transactions.

## 2026-10-20 — Explicit Goal continuation after compaction

- Define optional compaction intent, one canonical admission and the existing execution/review/recovery owner. Append schema 28 -> 29 while retaining historical pure compaction. See [Goals](decisions/thread-goals.md), [runtime](api/runtime.md) and [storage](api/storage.md).

- 2026-10-20: Clarify compaction timeout cancellation authority, Provider failure diagnostics and restart-safe explicit recovery.

## 2026-10-20 — History hot-path foundations

- Document [command acknowledgments and queue bounds](api/thread-updates.md) under the existing actor and idempotency owner.
- Document [exact index reads and canonical ancestry locators](api/storage.md#exact-derived-document-reads), retaining custom backend compatibility and unchanged durable schema.
- Keep full bounded-history storage, window observation and downstream qualification explicitly outstanding.

## 2026-10-20 — Tool argument correction episodes

- Scope [argument correction](api/tools.md#argument-correction-episodes) to consecutive invalid batches, preserving committed siblings and existing effect boundaries.
- Add the safe [canonical failure reason](api/runtime.md#bounded-thread-observation-and-failure-reasons) for live and exact released historical failures without schema changes.
- Qualify immutable v7.69.1 failures through public Retry, Send, Fork and restart in ordinary tests and blank-module adoption gates.

## 2026-10-19 — Question interaction scope

- Unify frozen-request pressure around qualified native prefixes and Floret-estimated suffixes; remove post-response triggering and append schema 27 -> 28 without rewriting historical facts.

- Narrow [Ask User guidance](api/runtime.md) to required execution input and requested guided questions; preserve natural discussion without changing control schemas or waiting and cancellation behavior.

## 2026-10-19 — Concise Goal and argument correction guidance

- Clarify [Goal scope](decisions/thread-goals.md) without changing lifecycle, schemas or public API. Validation feedback states non-execution and model correction ownership within the existing bounded Engine path.

## 2026-10-19 — Canonical compaction and historical release gate

- Make journal commit results authoritative in [runtime layers](architecture/runtime-layers.md); remove observation-driven duplicate persistence and runtime boundary guessing.
- Append transactional [schema 26 -> 27](api/storage.md#canonical-compaction-boundary-migration), preserve historical facts, and require released-writer continuation checks in candidate and published adoption gates.

## 2026-10-19 — Continuation cancellation ownership

- Drain the waiting execution before admitting its successor and publish the continuation only after its canonical marker commits. See [interruption recovery](workflows/recover-interrupted-turn.md).

## 2026-10-19 — Opaque reasoning budget correction

- Separate encrypted transport diagnostics from input-token pressure while retaining unknown/media bounds, partial attribution, and bounded overflow recovery. See [provider accounting](api/provider.md#opaque-reasoning-budget-correction).

## 2026-10-19 — Canonical output sources

- Unify Engine-owned response sources, transactional canonical takeover and schema 24 -> 25 migration. See [output sources](decisions/output-sources.md).

## 2026-10-18 — Activity navigation and diagnostic boundaries

- Preserve canonical and host-facing navigation targets consistently across file, structured, and patch Activity while redacting all target paths in diagnostic traces. See [tools](api/tools.md#per-resource-activity-targets) and [observation](api/observation.md#boundary). Existing history and schema 24 remain unchanged.

## 2026-10-18 — Child status and result boundaries

- Distinguish metadata-only status Activity from full result inspection and clarify selective report reading in [parent events](api/runtime.md#passive-parent-events), preserving canonical delivery and schema 24.

## 2026-10-18 — Goal activity presentation

- Publish detached Goal invocation display facts and recover historical review evidence without changing journal authority or completion semantics.


## 2026-10-18 — Streaming Goal mutation visibility

- Document actor-serialized Goal view installation and stable-ID reconciliation of canonical facts with live text, preserving journal authority and stale-snapshot rejection.

## 2026-10-18 — Shared provider transport classification

- Document ordinary EOF recovery and the public classifier in [Provider contracts](api/provider.md) and [recovery ownership](decisions/provider-retry.md). No durable schema changes.


## 2026-10-18 — Parent event turn ownership

- Document canonical read-derived parent turn ownership in the [runtime contract](api/runtime.md#passive-parent-events), including late delivery, compaction and inherited paths without durable changes.

## 2026-10-18 — Completed-error input and independent archival

- Document [completed-error input and independent output archival](api/tools.md), with the permanent [19 -> 20 migration](api/storage.md#completed-error-input-migration).

## 2026-10-18 — Empty parent event snapshots

- Document array-preserving public parent event snapshots, including empty pages, without changing durable schema or event admission.

## 2026-10-17 — Tool-argument stall recovery

- Document the exact stream-error classification in [Provider recovery](decisions/provider-retry.md), preserving one bounded Engine owner, confirmed tools and original diagnostics without new durable state.

## 2026-10-17 — Visual compaction and stable media locators

- Document [native-image summary batching and locators](api/runtime.md#visual-compaction-and-media-locators), [canonical attachment discovery](api/thread-query.md#canonical-attachment-discovery), frozen retry/refit and unchanged schema 19.

- Document opt-in [passive parent events](api/runtime.md#passive-parent-events), canonical admission, bounded event reads and the permanent [18 -> 19 migration](api/storage.md).
- Bound automatic summary and title output by the opted-in model capability, retaining one upstream owner for auxiliary generation controls.
- Document [request-fitted output budgets](api/config.md), immutable refitting and the permanent [17 -> 18 migration](api/storage.md).

## 2026-10-15 — Request source attribution

- Add optional disjoint tool and managed-section details to [context estimates](api/config.md), preserving native totals, historical records and schema 17.

## 2026-10-15 — Used context composition

- Document request-scoped [composition estimates](api/config.md), native-total authority, prepared media subsets and canonical observation without changing schema 17.

## 2026-10-15 — Physical request deadlines

- Document [one semantic-progress clock](decisions/provider-retry.md), compatible typed timeout diagnostics, canonical restart readback and [host waiting feedback](decisions/provider-output-progress.md). Preserve schema 17 and execution cancellation authority.

## 2026-10-15 — Terminal failure authority

- Clarify [Provider recovery outcome ownership](decisions/provider-retry.md): request-local deadlines remain Provider failures, execution cancellation is explicit, and finalization retains both failure diagnostics without changing schema 17.

## 2026-10-15 — Hosted request authority

- Bind [hosted event validation](api/provider.md) to the exact frozen request; retain provider failure boundaries and local unknown-tool feedback without a schema or public API change.

## 2026-10-15 — Managed model context

- Document [canonical live snapshots](decisions/managed-model-context.md), exact cut baselines, authorized reads, safe failures and permanent schema 16 -> 17 migration.

## 2026-10-15 — Startup search-index construction

- Document [inspection validation and runtime indexing](api/thread-query.md): read-only inspection omits disposable text postings, while formal startup builds the complete index without changing canonical storage or migration lineage.

## 2026-10-15 — Received output and argument previews

- Document [memory-only request feedback](decisions/provider-output-progress.md), bounded tool-authored argument previews, actual-result replacement and unchanged canonical storage.

## 2026-10-15 — Provider recovery

- Document [shared model retry ownership](decisions/provider-retry.md), typed advice, frozen request replay, draft retirement and live progress without changing schema 16.

## 2026-10-15 — Waiting execution settlement

- Early answers may claim the next Run while the previous waiting execution drains. The old execution settles normally; graceful Stop respects the same actor completion boundary before cancelling a still-waiting Turn.

## 2026-10-15 — Effective request reuse

- Document the [Engine-owned reuse policy](api/provider.md), supplemental isolation,
  and canonical queue admission/state continuity without changing schema 16.

## 2026-10-15 — Complete immediate steering input

- Canonical steering requests retain validated attachments, references and runtime context; application facts expand the original complete input for fork, retry and provider context.

## 2026-10-14 — Completed provider context

- Document optional [native-history reuse](api/provider.md), atomic completed
  output/state commits, Stop/restart preservation and permanent invalidation
  fences without changing schema 15 or parsing adapter-private bytes.

## 2026-10-14 — Complete queued-input editing

- Extend the optional queue controller with a complete input precondition and
  replacement. One canonical owner commits existing queue facts atomically;
  preserve text-only callers, queue identity, original sends and schema 15.


## 2026-10-14

- Document [canonical local-tool execution timing](api/runtime.md): dispatch/result
  boundaries survive terminal refresh, History, restart and forks without
  including admission waits or borrowing a referenced child thread's lifecycle.

- Add [thread references and canonical index queries](api/thread-query.md), host scope ownership, frozen pagination and full-content read limits. Append schema 14 -> 15 without resetting the permanent migration lineage.

## 2026-10-12

- Refresh the nine-provider offline model catalog, add Claude Haiku 5.5, and
  correct Sonnet 4.5 context capacity. [Catalog maintenance](../scripts/model-catalog/README.md)
  preserves host selection ownership and reproducible source provenance.

- Document the [canonical run-identity migration](api/storage.md#domain-migration):
  schema v14 validates explicit marker identities, repairs only unambiguous
  historical markers, preserves custom observations, and fails closed on
  metadata conflicts or missing ancestry.

## 2026-10-11

- Add [canonical media retention](api/runtime.md#thread-service), including archived and inactive journal history and an explicit idle maintenance boundary. Hosts retain byte-store ownership; typed image tools and schema 13 remain unchanged.

- Document [scoped session-tree mutations](api/storage.md#runtime-storage-behavior): stage and validate affected records, install after backend commit, and retain complete startup and migration verification without changing schema 13.

## 2026-10-10

- Align the [quality gate](workflows/quality-gate.md) to Go 1.27.2 across module, CI, local checks, and downstream adoption. Resolve the previous standard-library vulnerability findings and require named task worktrees until cleanup completes.
- Document complete compaction input, one bounded ordered summary loop, lossless fragments, and validation before atomic installation.

## 2026-10-09

* Document [incremental prompt history and atomic physical upgrades](api/storage.md#runtime-storage-behavior), bounded dispatch writes, and reusable read-only inspection pages. Logical storage advances to 8; session-tree schema stays 13.

* Add independent typed [thread compaction](api/runtime.md#thread-service), shared
  atomic installation, canonical divider anchors, and the byte-preserving
  [v12 -> v13 migration](api/storage.md#domain-migration).


## 2026-10-05: Task interruption and recovery

* Document checkpoint-preserving retries, queued question recovery after restart, and opt-in subtree stop admission in the [runtime contract](api/runtime.md). Existing schema v12 facts remain authoritative.

## 2026-10-04: Context budget failures

* Document typed [budget failures](api/runtime.md#context-budget-failures), pre-compaction guards, and explicit recovery without a schema change.

## 2026-10-03: Queued message controls

* Add optional [queue controls](api/runtime.md#queued-message-controls) for atomic text edits and graceful stop-and-send while retaining the base ThreadService and schema v12.

## 2026-10-03: Current provider catalog and DeepSeek Flash

* Refresh the pinned catalog and qualify DeepSeek V4.1 Flash, official aliases, images, reasoning efforts, and unchanged opaque replay through the existing [provider boundary](api/provider.md).
* Disable default DeepSeek search because the official service ignores built-in tools; retain published explicit wire compatibility. No public Go shape or domain schema changes.

## 2026-09-21: Live title language qualification

* Real DeepSeek Vision calls reproduced Chinese titles for English requests despite the language instruction. A length-only comparison produced English after raising the limit from 16 to 48 characters.
* Prioritize request language, allow readable phrases, and retain an opt-in [live qualification](../runtime/thread_title_live_test.go). Public API and domain schema remain unchanged.

## 2026-09-21: Automatic title language

* Require the [automatic title prompt](api/runtime.md#title-snapshots) to preserve the user's request language, including English, independently of host context.
* Preserve the public API, title lifecycle, length limit and schema v12.

## 2026-09-20: Initial provider surface for selective live policy

* Expose a detached first-checkpoint surface through the public dynamic callback, including after restart, so hosts can retain unrelated capabilities without tracking another durable snapshot.
* Keep runtime authorization independent, stored requests immutable and schema v12 unchanged.

## 2026-09-20: Explicit live provider surfaces

* Add an opt-in tool-surface field for refreshing system text and tool definitions within a Turn while fixing model and reasoning configuration.
* Preserve the default frozen surface, historical checkpoints, canonical history and effect approvals. Reuse existing render-lineage invalidation and schema v12.

## 2026-09-18: Public API compatibility starts at v7.16.2

* Establish the exact published v7.16.2 API and later compatible additions as the supported compatibility window; earlier release comparisons remain historical evidence only.
* Remove the local-tag absence bypass from the published API gate. Keep the current API snapshot and permanent conversation-schema migration lineage.

## 2026-09-18: Complete mixed-call history

* Replace discarded mixed controls with paired bounded correction and preserve ordinary effect execution and batch identity.
* Keep live correction projection identical to final persistence and resume native provider state from the exact waiting run. No public API or schema change.

## 2026-09-18: Canonical Ask User ownership

* Use the committed control call as the pending-input authority; remove the asynchronous duplicate request write.
* Preserve answers across historical duplicate ordering, cancellation, continuation, restart and summary projection without changing schema v12.

## 2026-09-18: Model-aware request estimation

* Add offline rendered-request counting with explicit model/format identity, verified OpenAI vocabularies, multilingual proxy estimates, and separate media budgets.
* Preserve canonical calibration and schema v12; hosts consume one public counter instead of maintaining provider-specific estimators.

## 2026-09-17: Structured tool inputs and results

* Document optional independent inputs, explicit empty results, code syntax and
  truncation metadata in the public Activity contract.
* Keep historical fields valid and schema v12 unchanged; verify live views,
  subscriptions, journal history and restart against the same canonical facts.
* The API baseline, published v7.13.0 comparison, full tests, vet, focused race
  checks and candidate adoption pass. The v7.0.0 comparison retains only the
  previously documented `provider.ToolResult` comparability failure.

## 2026-09-15: Ask User presentation contract

* Add optional rich runtime input metadata in v7.13.0 while preserving every v7
  option string and answer value. The existing validated control signal remains
  the single durable source; domain schema v12 and old records are unchanged.
* Verify provider-to-subscription projection, current reads, workspace summaries,
  restart, history, original response values, and caller mutation isolation.
* The generated baseline and comparison with published v7.12.2 pass. The v7.0.0
  comparison still reports only the previously recorded `provider.ToolResult`
  comparability change; this release neither changes that type nor claims the
  historical compatibility check passed.

## 2026-09-15: Overflow retention for image-heavy histories

* Use the latest complete interaction for overflow recovery, preserving tool
  batches and protected user anchors without changing normal compaction budgets.
* Cover long preceding observations and mixed-size image transport rejection;
  retain latest images unchanged and execute each original effect once.

## 2026-09-15: Provider overflow recovery boundary

* Preserve public overflow classification at the internal engine boundary for
  both direct and streamed errors, activating existing bounded compaction.
* Keep HTTP 413 status and safe diagnostics alongside the existing overflow
  sentinel. Verify continuous image tool history recovers without resizing
  images, changing threads, or repeating tool effects. No public API or storage
  schema changes are introduced.

## 2026-09-15: Completed-tool input waits

* Add non-secret tool-requested input through the existing canonical interaction
  and actor continuation path. Settle the whole batch and require every answer;
  preserve partial answers across restart and never replay the source tool.
* Install waiting presentation at run settlement, so a discarded asynchronous
  refresh cannot hide a durable input interaction. Append domain v11 to v12.
* API comparison against published v7.11.2 shows no new incompatibility. The
  original v7.0.0 checker still reports the already-published loss of comparability
  in `provider.ToolResult` after image attachments were added. This result is not
  waived or reported as passing; removing the published slice field would itself
  break current consumers and is outside this additive input contract.

## 2026-09-14: DeepSeek visual request budget

* Count rendered image parts using the documented visual token bound instead
  of base64 transport bytes. Cover tool output, restart replay, and literal
  text without changing prepared payloads or public contracts.

## 2026-09-14: Historical media context replay

* Advance provider projection to v9 so old requests that omitted tool images
  rebuild once from canonical descriptors; preserve subsequent drift checks.

## 2026-09-14: Host media references across runtime boundaries

* Add opaque Activity target resource references, independently of navigable
  URLs, and preserve tool-result image descriptors through model request cache
  snapshots. Verify event sanitization, replay, and attachment fingerprints.

## 2026-09-13: Structured DeepSeek transport errors

* Preserve bounded, sanitized DeepSeek HTTP status, error code, and message
  through `provider.ProviderHTTPError`; retain the existing context-overflow
  classification for hosts.

## 2026-09-10: Atomic terminal presentation

* Keep execution active until canonical terminal items and lifecycle can be
  installed together. Direct reads and input admission share the same actor
  boundary as live publication; see [runtime views](api/runtime.md#views-and-subscriptions).

## 2026-09-10: Graceful user Stop

* Add opt-in bounded cancellation with one runtime owner, canonical stop
  provenance, and confirmed canceled tool results. Reuse effect finalization and
  preserve unknown-effect protection, output, queue input, and exact identities.
  Append schema v10 to v11 without rewriting old facts. See
  [runtime Stop](api/runtime.md), [tool outcomes](api/tools.md), and
  [recovery](workflows/recover-interrupted-turn.md).

## 2026-09-10: Immediate tool presentation

* Apply validated Activity snapshots in the thread actor before tool dispatch,
  retaining command facts and progress across canonical refresh races. Keep
  argument streaming separate from execution and preserve journal authority
  at terminal settlement. See [runtime views](api/runtime.md#views-and-subscriptions).

## 2026-09-09: Submitted input ownership

* Copy input slices at the synchronous `Send` boundary before fingerprinting,
  admission, and asynchronous Agent preparation. Verify caller mutation cannot
  change admitted work with a deterministic regression and race detection.

## 2026-09-09: Model image capability and DeepSeek transport

* Add an optional host attachment resolver to DeepSeek. Per-model metadata gates image input; prepared payloads own bytes and opaque replay retains references and digests. See [provider contract](api/provider.md).

## 2026-09-09: Durable model context and argument correction

* **Context**: Canonical references and admitted runtime snapshots now enter the
  same execution and compaction projection. Locators and explicit ephemeral
  secrets remain isolated. Projection v8 and canonical retries have explicit
  prefix boundaries.
* **Control**: Invalid model arguments produce durable paired feedback, with two
  regeneration opportunities; UI filtering does not change model history.
* **Storage**: Append v9 to v10 without rewriting existing canonical bytes.
  See [runtime](api/runtime.md) and [storage](api/storage.md).


## 2026-09-09: Generated model metadata

* Replace hand-written native model lists with an offline models.dev snapshot
  and reviewed reasoning wire mappings. Host preferences and online discovery
  remain outside Floret. See [provider ownership](api/provider.md).

## 2026-09-08: Canonical title ordering

* **Public runtime**: Expose existing title generation with title text and status
  so hosts can reject stale snapshots without using runtime or activity versions.
  See [title snapshots](api/runtime.md#title-snapshots). No storage migration.


## 2026-09-08
* **Web operation facts**: Preserve search/open/find targets, result availability,
  and snippets through canonical Activity; hosts render one shared public shape.
* **Fork continuation**: Engine-authored internal call messages now preserve
  complete reasoning in live persistence; hosted assistant fragment boundaries
  match execution history. New source and nested fork histories survive
  restart and continuation without duplicate tool calls or prefix drift.
* **Fork titles**: Copying user history now installs an independent canonical
  fallback title atomically, including nested forks and attachment-only input.
* **Native search activity**: Persist safe provider-hosted call/result facts in
  the canonical journal, preserving failed outcomes and restart presentation
  without local tool dispatch or model-history tool messages.
* **Go toolchain**: Align module builds and all CI jobs to Go 1.27.1.

## 2026-09-06
* **Complete interaction transitions**: Active thread views and summaries now
  publish `run_progress` and unresolved approval/input state as one coherent
  transition. Local interaction waiters are reserved before durable admission
  and claimed atomically on response, so a locally waiting approval cannot
  trigger duplicate provider recovery.

## 2026-09-04
* **Failed control recovery**: Invalid Ask User projections now terminate
  without pending input. Runtime views and provider history classify historical
  `waiting + control_error` facts as failures, ignore only their matching late
  interactions, and pair each failed call with one safe error result.

## 2026-09-02
* **Resumed-Run migration**: The v8 -> v9 context migration now follows Run
  identity on canonical entries across interaction resumes within one Turn,
  while continuing to reject payload and fork-lineage drift atomically.
* **Schema v9 fork-context repair**: Context entries now own Thread, Turn, and
  Run identity without duplicating it in JSON payloads. The atomic v8 -> v9
  migration repairs only canonical fork copies whose payload Thread is a
  verified ancestor, and rejects all other drift without mutation.
* **Immutable Agent run labels**: `runtime.WithAgentRunLabels` snapshots
  correlation and opaque host context, and one provider-host boundary applies
  it to fresh and resumed execution without persisting a second authority.

## 2026-09-01
* **Context policy usage boundary**: A new Turn policy clears the previous
  Turn's latest usage sample before a provider or model switch is projected,
  while canonical whole-thread token totals remain cumulative.
* **Typed-fact lineage identity**: Provider-context v6 excludes journal entry
  and parent identities from canonical conversation hashes. Active tool-loop
  facts and their later journal reconstruction now compare identically, so an
  unavailable historical tool remains valid in subsequent Turns without
  restoring its definition.
* **Typed provider tool history**: Provider-context v5 preserves durable
  ordinary and control tool pairs. Ask User resolutions become matching tool
  results, removed definitions stay absent from the current surface, and
  malformed orphan resolutions fail closed.
* **Ephemeral request checkpoint**: Every provider dispatch now checkpoints the
  canonical lineage and frozen Turn surface. Supplemental requests record only
  the presence of an overlay and omit overlay-derived hashes, continuation, and
  request measurements.
* **Observable bounded startup**: `runtime.Open` now reports only migration and
  verification phases, selects one exact domain source, reuses SQLite mutation
  statements, and avoids a second persistent decode for unchanged v8 stores.
  Startup writes still receive final persisted verification in the same
  transaction.
* **Projection migration boundary**: Threads carrying the exact v6.1.1 or
  v7.0.0 provider-context revision start one new render lineage after schema v8
  repairs an Engine continuation message. The repaired canonical history is
  sent in full without compaction or provider continuation state.
* **V7 Turn surface lifecycle**: Floret now freezes provider, model, reasoning,
  system prompt, tools, adapter, context policy, and continuation compatibility
  at the first provider checkpoint of each Turn. New Turns use the current
  surface without rewriting canonical history or forcing compaction.
* **Single completion rule**: Terminal provider natural stop completes a Turn.
  Ordinary tools continue and `ask_user` waits; the retired structured
  completion protocol and its public policy surface are removed.
* **Historical tool independence**: Durable tool call, result, Activity, and
  control facts no longer depend on the current registry. Missing current tools
  render neutrally, and new unavailable calls return a safe ordinary result.
* **Schema v8 continuation repair**: The exact Engine continuation message
  paired with a `context_continue` save point becomes a control signal through
  the atomic v7 -> v8 migration, restoring canonical user identity.

## 2026-08-31
* **Turn-bound model switching**: Canonical messages now remain append-only
  across providers and models while each provider/model render lineage keeps
  its own exact raw prefix. New Turns may switch without automatic compaction;
  same-Turn drift and cross-model continuation state fail closed.
* **Canonical interaction answers**: Public Ask User answers now enter provider
  history exactly once and remain visible in later Turns. Secret values stay
  ephemeral and only a redacted marker is durable.
* **Pre-dispatch prompt checkpoint**: Ordinary provider requests atomically
  persist their segments, toolsets, and lineage before dispatch. Failed or
  cancelled checkpoints leave both durable and in-memory prompt state intact.
* **Append-only context lineage**: Provider requests now verify one stable
  envelope and exact historical prefix per compaction generation. Model output,
  tool/control facts, and interaction results only append; capability changes
  use an audited compaction generation and prefix drift fails closed.
* **Retired completion experiment**: v6 briefly required a structured control
  completion after natural stop. v7 removes that protocol and its runtime/API
  paths completely.
* **Atomic Run activation**: All new provider Runs reset attempt/live ownership
  through one actor transition. Ask User continuation publishes `preparing`
  immediately and exact Run-attempt fencing preserves live reasoning and text.

## 2026-08-30
* **Forked effect migration**: The v6 -> v7 migration now recognizes verified
  terminal Effect Attempt records copied from a fork ancestor and removes them
  as obsolete source-thread authority. New forks copy conversation history but
  never execution authority, using the same journal reconnection logic as the
  migration.
* **V6 unknown-effect terminal**: Floret now uses semantic import path `/v6`.
  Domain schema v7 permanently fills historical run identity, removes effect
  retry authority, and fails active unknown-effect turns before Host startup.
  Live unknown outcomes use the same atomic terminal path, and current views
  expose only typed failures and ordered items without error or draft mirrors.

## 2026-08-29
* **Typed active-run progress**: `ThreadView` and `ThreadSummary` expose the
  exact `RunID` plus one actor-owned transient phase. Hosts no longer need to
  equate turn and run identity or infer provider progress from rendered items.
* **Segmented session-tree authority**: Domain schema v6 replaces monolithic
  checkpoints, JSON diff frames, and full-path root inventory persistence with
  affected thread, entry, artifact, and compact index records. Startup atomically
  replays and removes v5 authority; current runtime has no legacy dual-read path.
* **Typed SubAgent operation Activity**: Management calls now preserve their
  exact action, ordered child targets, and bounded outcome counts separately
  from the durable single-child fact renderer.

## 2026-08-28
* **Live canonical thread usage totals**: Each successfully committed final
  provider-usage event now carries cumulative thread totals from the same
  canonical fold used by `ThreadContextReader`. Rejected attempts, stream usage,
  cancellation, and failed writes cannot advance the live value.
* **Typed file mutation Activity**: File and Patch payloads now preserve
  bounded read detail, per-file line counts, unified diffs, and truncation
  through live projection, canonical storage, and restart recovery.
* **Web Fetch static host iconography**: Web Fetch no longer discovers,
  requests, or emits page icons. Activity remains limited to response metadata
  and a bounded preview; hosts own static tool icons.

## 2026-08-27
* **Readable Web Fetch Activity**: Web Fetch payloads now survive event
  sanitization and canonical restart projection. They carry one bounded content
  preview and optional SSRF-safe passive site icon while complete content stays
  in the tool result and artifact.
* **Attempt-scoped provider usage projection**: Final provider usage now passes
  through one strict attempt-envelope decoder before live context and canonical
  thread totals consume it, restoring cache totals without accepting incomplete
  attempt identity.
* **Shared secure web fetch**: Added the public `tools/webfetch` tool as the
  single owner of GET-only public-text retrieval, SSRF validation, bounded
  decoding, HTML conversion, canonical result fields, and typed Activity
  metadata. Hosts retain visibility, product permission, and UI.
* **Visible truncation notice**: `OutputPolicy.TruncationNotice` now uses the
  single output projection path to mark bounded visible truncation while the
  complete result continues through canonical artifact admission.
* **Projected tool-batch contract**: Tool validation now produces one dense
  public batch plan shared by call, dispatch, activity, and result events.
  Provider-only schema corrections no longer leave canonical projection
  waiting for hidden calls, while genuinely incomplete batches still fail
  closed as engine-contract failures.
* **Typed current failure**: `ThreadView` and `ThreadSummary` now expose the
  canonical terminal failure code and message. The v5 `Error` field remains a
  deprecated text mirror for wire compatibility.
* **Canonical thread token totals**: `ThreadContextReader` now exposes
  conversation-wide disjoint input, output, cache-read, and cache-write totals
  folded from final provider-usage entries without adding another ledger.
* **Legacy UTF-8 projection convergence**: Runtime startup now repairs the
  exact tool-result Raw representation written before UTF-8 normalization,
  after validating its original hash and matching root inventory. The repair
  checkpoints atomically; unrelated authority differences still fail closed.
* **Runtime startup errors**: Internal session-tree authority failures now keep
  the public `runtime.ErrAuthorityCorrupt` classification across `runtime.Open`.

## 2026-08-26
* **Canonical Effect result convergence**: The committed Effect result entry is
  now the only durable result message. Projection retains strict identity,
  integrity, and artifact checks without comparing an event-derived duplicate.
* **UTF-8 tool-result boundary**: Tool-result and typed Activity text are
  normalized before projection and persistence, preventing serialization from
  changing canonical result bytes after an Effect commits.

## 2026-08-25
* **Bounded recovery storage**: Terminal turns now checkpoint canonical domain
  and prompt state while clearing folded recovery frames. Long active turns
  checkpoint after bounded frame or byte thresholds without weakening crash
  recovery.
* **SQLite space maintenance**: Fresh stores use incremental auto-vacuum, and
  hosts can reclaim an idle legacy store through one validated pre-open API.
* **Bounded thread listing**: Root thread summaries now come from one inventory
  snapshot and include the minimal lifecycle, queue, input, error, and preview
  fields needed by host lists without hydrating every full current view.

## 2026-08-24
* **Terminal publication barrier**: Terminal current views are published only
  after canonical journal projection. A completed turn without visible output
  now becomes an explicit failure instead of a blank user-only transcript.

## 2026-08-23
* **V5 module boundary**: Floret now uses semantic import path `/v5`; the
  generated API baseline and blank-module adoption gates freeze the current
  typed runtime and structured Activity contracts for v5 consumers.
* **Cumulative tool presentation**: Tool results now merge with the matching
  call presentation before persistence and canonical projection, so status and
  output cannot erase safe descriptions, commands, or other invocation display
  facts.
* **Authoritative Stop terminal**: User Stop now commits interaction and tool
  settlement, effect fencing, and the aborted turn in one canonical
  transaction. Unknown effects remain observable but cannot be retried after
  cancellation, and restart completes an older recorded cancellation without
  redispatching work.
* **Structured activity rows**: Structured tool activities may carry bounded,
  ordered host-sanitized text, Markdown, or code rows. Floret preserves them
  through cloning, lifecycle merges, persistence, and terminal settlement
  without adding product tool semantics or arbitrary JSON payloads.

## 2026-08-22
* **Turn-scoped supplemental send context**: Typed thread sends now validate and
  carry host-provided supplemental context through immediate and queued provider
  execution without adding a second canonical message or durable provider
  history record.
* **Single cancel result boundary**: Runtime cancellation remains idempotent and
  returns the authoritative current view so hosts do not need a racy follow-up
  read to render a stop result.

## 2026-08-22
* **Canonical terminal thread presentation**: Terminal current views now settle
  from canonical ordered items. The run-level `TurnResult.Output` remains an
  aggregate result and is no longer appended as a second assistant segment;
  equal text with different stable IDs remains valid and distinct.
  Canonical refreshes also reject snapshots read before a newer view version.

## 2026-08-16
* **Ordered terminal settlement**: Resolved input interactions now update one
  stable segment, input continuation claims its waiting run once, and terminal
  views discard live schema-correction tools absent from canonical activity.
* **Ordered thread presentation**: Typed current views now expose stable
  user/thinking/assistant/tool/interaction segment IDs and ordinals. Live text
  and tool lifecycle changes update in place, while canonical reload derives
  the same order without a durable presentation ledger or host-side sorting.
* **Canonical thread context read**: The typed runtime service now implements a
  narrow `ThreadContextReader` that derives context and merged compaction
  lifecycle from the canonical journal, including after restart.

## 2026-08-15
* **Dynamic tool surface inheritance**: Runtime adapters now preserve `nil`
  local and hosted definition lists so the engine can inherit registry or
  configured defaults, while explicit empty slices continue to clear provider
  definitions.
* **Fallback title authority**: The first accepted canonical user message now
  installs a durable fallback title in the same transaction. Automatic title
  pending/failure preserves it, provider success replaces it, host rename wins,
  and startup repairs historical empty titles before projection.
* **Internal schema correction**: Schema-invalid local calls and their ordered
  validation results remain in provider correction history but no longer emit
  public tool activity or create canonical timeline rows. Validation still
  prevents permission, effect, and handler dispatch.

## 2026-08-12
* **Control failure contract**: Malformed control-signal projection now keeps
  assistant output, control tool identity, and expected disposition while
  publishing a typed `control_error` turn failure and terminal control activity
  for host presentation and restart recovery.

## 2026-08-11
* **Monotonic approval observation**: Live turn projection now rejects late or
  conflicting canonical ordinals, preserves verified control-signal
  disposition, and publishes rejection observations after the durable receipt
  through runtime-owned background work. Approval HTTP callers no longer wait
  for provider continuation or observation sinks.

## 2026-08-11
* **Approval projection merge closure**: Repeated activity segments now merge
  approval lifecycle fields by canonical progression instead of boolean union.
  Large rejection batches clear approval attention from every declined item,
  while generic pending duplicates cannot regress a requested item from its
  blocking `waiting` state.

## 2026-08-11
* **Declined activity projection closure**: Structured user-declined tool
  results now settle the matching requested approval as quiet `declined` even
  when a live projection receives the result before its approval-resolution
  detail. The sanitized `tool_result_status` contract accepts `declined`, and
  canonical projection validation no longer sees `success` with a requested
  approval state.

## 2026-08-10
* **Tool rejection batch settlement**: Approval decisions target exact visible
  call identities, allowing reverse and concurrent same-batch decisions. User
  rejection is projected as a quiet `declined` result and waits for all ordered
  provider result slots before continuation.

## 2026-08-10
* **Canonical admission identity projection**: Receipt-first admissions persist
  the product-neutral `logical_request_id` on the started marker and expose it
  on `ThreadTurnSnapshot` through exact reads, pages, bootstrap, replay, and
  restart. Retry turns inherit the source logical lifecycle identity; legacy
  markers without the metadata remain compatible.

## 2026-08-09
* **Memory actor recovery journal**: Runtime mutations now flow through
  per-thread in-process mailboxes while provider I/O and approval waits remain
  outside them. The storage kernel retains compact checksummed semantic journal
  frames between checkpoints, replays them at startup, rejects corrupt middle
  frames, and tolerates only a torn final frame. Attempt fencing now happens
  before subscriber buffering; effect intent and approval rejection remain
  exactly-once durable barriers across restart.

## 2026-08-08
* **Provider attempt fencing**: Provider dispatches now carry one stable logical
  request identity and a monotonic per-run attempt epoch. The in-memory turn
  projection activates the newest attempt, drops late older stream events, and
  fails closed on identity conflicts before live publication or canonical
  assistant commit.

## 2026-08-05
* **Incremental live turn projection**: Committed runtime events now include a
  strict ordinal-bound projection delta while retaining the compatible full
  projection. The recorder keeps a bounded open event suffix, delta apply
  fails closed on identity or ordering drift, and reconnect still reloads the
  authoritative projection. Domain schema v4 is unchanged.
* **Question answer presentation**: Question activity may now carry optional
  host-authored, presentation-safe answer summaries. Secret answers require a
  value-free redacted marker, and the display payload remains separate from
  input admission and canonical user messages.
* **Approval rejection continuation**: A canonical user rejection now returns a
  failed tool result without entering the authorization gate or handler, then
  lets the provider complete the turn naturally. Only dispatcher paths that
  enter the handler require effect-result finalization; authority and storage
  failures remain fail-closed.

## 2026-08-04
* **Renewed approval cancellation authority**: Canceling a turn while its
  effect waits for approval now settles the approval batch with the current
  renewable lease proof, leaving the canonical turn canceled and admission
  replayable after any number of normal heartbeat renewals.
* **Durable approval presentation**: Effect dispatch and host authorization
  requests now carry a detached tool-authored presentation into canonical
  approval entries. SubAgent and turn detail reads keep exact renderer payloads
  after restart, while earlier v3 journals recover them from the matching
  durable tool call. Presentation remains excluded from approval identity and
  schema v4 is unchanged.
* **Host-wide live projection ownership**: The harness and execution event
  paths now share one live turn projection recorder for a Host. Tool-authored
  presentation observed on the execution path remains available when approval
  detail commits on the harness path, while exact thread, turn, run, and tool
  identity prevents cross-turn presentation reuse.
* **Production approval detail continuity**: Live projection now keeps the
  exact tool-authored presentation when a committed approval detail includes
  both a generic message activity and a generic timeline item. Exact tool
  identity remains required, and approval-only history keeps its neutral
  fallback.
* **Live approval presentation continuity**: Host-facing live turn projection
  now retains the tool presentation already observed for the run while approval
  request and resolution detail commits arrive before dispatch. The durable
  journal remains unchanged, and approval-only history keeps its neutral
  fallback.
* **Approval presentation continuity**: Durable turn projection now applies
  approval request and resolution details without replacing an existing
  tool-authored activity label, renderer, or payload. Approval-only history
  retains its neutral fallback, and later dispatch or result presentation still
  updates the same tool item.
* **Bootstrap execution continuity**: The one-snapshot thread bootstrap path
  now uses the same process-local execution registry as ordinary canonical
  reads. Active admission and execution leases remain running in every read
  model, while restart still projects unfinished durable authority as a
  recoverable interruption.
* **Admission projection continuity**: Turn admission now records a
  process-local handoff before the durable commit and replaces it atomically
  with the active execution lease. Concurrent inventory reads remain running
  during that handoff without weakening restart, expiry, or lease-drift
  interruption checks.
* **Running lease projection continuity**: Canonical thread reads now accept a
  durable heartbeat renewal as the monotonic successor of the process-local
  execution proof. Inventory reads cannot transiently project a live turn as
  interrupted between the durable renewal commit and registry update, while
  expired, replaced, restarted, and claimed authority remains fail closed.
* **Validated domain read cache**: Complete-domain reads still open an exact
  backend snapshot and compare its full durable envelope. Byte-identical state
  reuses the last strictly decoded domain, while changed, corrupt, drifted, or
  future state follows the existing fail-closed validation path. Transactional
  mutations remain independently decoded, and schema v4 is unchanged.

## 2026-08-03
* **Batch interrupted-turn discovery**: Added the read-only
  `Threads.ListInterruptedTurnRecoveryCandidates` contract. Floret scans active
  turn leases from one canonical v4 domain snapshot and returns deterministic
  root/parent-child identities; hosts still bind exact recovery proofs and the
  schema lineage remains unchanged.
* **Complete engine failure classification**: Every failed engine result now
  has an explicit origin. Specific provider, tool-dispatch, storage, and
  cancellation origins retain precedence, while remaining internal validation
  failures are classified as engine contract failures before AgentHarness
  persists the terminal outcome.
* **Bootstrap tombstone classification**: The single-snapshot bootstrap path
  preserves `ErrThreadDeleted` for a retained tombstone and reserves
  `ErrThreadNotFound` for an identity absent from both live and deleted state.
* **Single-snapshot thread bootstrap**: `ThreadReader.Bootstrap` now projects
  its complete read model from one canonical backend snapshot and revision.
  Memory and SQLite avoid repeated full-domain decoding while preserving the
  public contract, error classification, and gap-free subscription handoff.
* **Invalid tool activity presentation**: Host tool definitions can now derive
  presentation-only metadata from parseable schema-invalid JSON. The original
  validation error still fails closed before permission and dispatch, while
  canonical activity keeps safe labels such as the attempted terminal command.
* **Terminal lease settlement**: Turn finalization and stale-renewal
  classification now share a narrow fence from durable commit through local
  lease cleanup. Slow approved effects no longer commit a completed turn and
  then surface a stale-authority error from a concurrent final heartbeat,
  while blocked renewal I/O and detached thread-title work remain independent.
* **Batch latest-turn projection**: `Threads.ListThreads` now returns each
  optional latest turn from the same validated v4 inventory path as its root
  snapshot and revision. Hosts can build navigation lists without reopening
  and decoding every canonical thread domain; empty threads omit the field and
  the durable schema remains v4.
* **Indexed inventory migration**: Session-tree domain schema v4 adds a strict
  root-thread inventory record committed atomically with the complete domain.
  Startup migrates v3 automatically, verifies current index/domain agreement,
  and lets list reads avoid decoding unrelated artifacts and provider state.
  Explicit v2.2 physical conversion emits and validates the same complete v4
  record set and includes the inventory in its target semantic commitment,
  while previously issued `/1` plans remain applicable and replayable across
  the automatic v4 upgrade.
* **Bounded inventory projection**: `Threads.ListThreads` now derives a complete
  page of exact root snapshots and revisions from one canonical domain read.
  Inventory refresh no longer multiplies full session-tree decoding per item or
  starves concurrent approval mutations behind repeated read fences.
* **Interrupted approval timeline closure**: Terminal tool errors now close a
  requested approval as `timed_out` when no later run marker exists, while an
  aborted marker takes precedence with `canceled`. Stop/dispatch races no
  longer make historical Floret projections unreadable.
* **Canceled interrupted batch closure**: A canceled terminal tool result in an
  interrupted batch now closes its requested approval as `canceled` even when
  the batch has no later run-end marker. This keeps startup inventory and
  recovery discovery readable without changing the session-tree schema.
* **Automatic domain migration**: The v3 backend session-tree schema now has a
  permanent contiguous lineage. Startup atomically migrates exact v2 state to
  v3, reconstructs missing SubAgent admission authority from canonical source
  facts, preserves active leases, uses read-only terminal proofs, and fails
  closed without mutation for drift, ambiguity, corruption, or future state.

## 2026-08-02
* **Renewable approval dispatch authority**: Approved effect callbacks now
  inherit the active turn's renewable lease binding, so host authorization that
  crosses a heartbeat uses the current proof without weakening owner,
  generation, or authority-lineage validation.
* **Interrupted approval compatibility**: Canonical projection now settles a
  requested approval from failed or aborted terminal authority when older
  recovery history contains a terminal tool result without the corresponding
  approval-resolution detail event. The journal and schema remain unchanged.
* **Cancelable backend serialization**: Waiting for the shared backend
  transaction fence now respects the operation context, keeping approval,
  cancellation, and shutdown latency bounded behind active transactions.
* **Approval execution concurrency**: Long-running provider turns no longer
  retain the host-wide mutation lock while waiting for canonical approval.
  Same-thread execution remains serialized, and one backend transaction fence
  coordinates session-tree, prompt, and logical-request ledger writes.

## 2026-08-01
* **Partial live projection status**: Host-facing committed-event recorders now
  report `running` when their local mid-turn window starts after the durable
  turn-start marker, keeping every emitted live projection valid until a
  terminal marker is observed.
* **Least-authority host SDK**: Added native read, lifecycle, turn execution,
  compaction, and SubAgent capability views issued from an exact bound Thread.
  Added an atomic bootstrap read model that connects directly to pull
  subscriptions at one revision.
* **Durable admission plans**: Floret now persists canonical execution intent at
  admission. Restart execution consumes only the admission receipt and
  ephemeral `ExecutionContext`; supplemental context is excluded from durable
  request fingerprints and lifecycle state.
* **Projection and todo authority**: Canonical projection reads carry
  authoritative revision/provenance, offline derivation has a distinct validated
  type, and the storage kernel owns the 40-item/single-in-progress todo rules.
* **Adoption quality**: Added a production OpenAI-compatible SQLite example,
  documented-symbol validation, deterministic `florettest.NewIDSource`, and
  blank-module bootstrap/restart/provider-constructor coverage.
* **Receipt-first turn admission**: Added `TurnExecutor.AdmitTurn` and
  `TurnExecutor.ExecuteAdmission` so hosts can persist product coordination
  after Floret admits the canonical user message and before provider execution.
  The admission receipt is the durable handoff; Floret remains the sole source
  of admitted conversation and turn lifecycle facts, and no command-bearing
  execution compatibility API is exposed.

## 2026-07-30
* **v3 host adoption completion**: Added bound root-thread and direct-child
  canonical reads, replayable title mutation, exact-target pending-tool
  recovery, and exact-proof interrupted-turn recovery required by downstream
  production adoption without restoring v2 capability handles.
* **v3 capability completion**: Added exact-thread standalone compaction,
  immutable Agent manual-compaction polling, and parent-bound SubAgent wait and
  durable close operations without restoring v2 handles or unbound requests.
* **v3 public boundary**: Replaced the v2 capability-handle graph with bound
  Host, Threads, Thread, Turns, and SubAgents surfaces, Floret-allocated
  lifecycle identities, exact-revision reads, and pull subscriptions with
  explicit Gap recovery.
* **Bound SubAgent reads**: Added direct-child detail and pending-tool reads on
  `Child`, plus turn and artifact reads for one validated descendant on
  `DescendantReader`, without caller-supplied target identities after binding.
* **SubAgent execution**: Made committed v3 spawn, message, interrupt, and
  request replay activate and continuously drain durable child input while
  preserving execution-free read operations.
* **Single source of truth**: Documented Floret ownership of admitted Agent
  lifecycle and the prohibition on host-side shadow stores and projections.
* **Storage and migration**: Separated opaque ordinary-host Sources from the
  advanced storage SPI and documented the explicit v2.2-to-v3 representability
  and migration contract.
* **Release governance**: Moved compatibility and blank-module adoption gates
  to the `/v3` module and the manually designed v3 API baseline.

## 2026-07-29
* **Runtime observation API**: Exported `runtime.ToolCallStream` so downstream
  event sinks can construct and test provider-neutral tool-call stream facts.

## 2026-07-29
* **v2.1 public API**: Completed the identity-bound canonical read, approval,
  todo, pending-work, artifact, retry, and SubAgent handle surfaces required by
  downstream hosts while keeping bound root identities out of requests.

## 2026-07-29
* **Public API**: Established `/v2` packages for config, provider, runtime,
  storage, tools, observation, and test-only florettest; deleted the v1
  bootstrap/binder/factory and generator surface without aliases.
* **Runtime**: Added a composition-root-only Host, immutable Agent, and exact
  identity-bound handles for conversation, SubAgent, inventory, and recovery
  authority.
* **Provider**: Unified every model call on `provider.Gateway`; deterministic
  fake behavior now exists only in `florettest.ScriptedGateway`.
* **Storage**: Unified memory and SQLite on the Backend domain kernel and added
  the third-party conformance suite.
* **Migration**: Added an explicit exact schema-v16 to v2 transaction with
  replay identity, authority/count/hash verification, metadata rejection, and
  failure/cancellation/panic rollback tests. Normal startup never migrates.
* **Release**: Replaced v1 compatibility and generated-host gates with a v2 API
  baseline plus blank-module candidate and published adoption checks.

## 2026-07-29
* **v1 public contract**: Removed runtime reasoning and lifecycle-reason
  aliases, made thread title status/source fields typed without changing JSON,
  and preserved schema-v16 plus v3-v15 migration semantics.
* **Provider Host construction**: Replaced public option struct literals with
  opaque Turn, compaction, and SubAgent constructor values plus family-scoped
  options. Factories revalidate config and current authority.
* **Boundary validation**: Added self-contained validation for Agent todo,
  SubAgent, detail-page, activity, and Store maintenance root DTOs and mapped
  corrupt production results to stable typed error families.
* **API governance**: Added the generated `go/types` v1 surface baseline,
  fixed-version `apidiff`, SemVer rules, and packaged generated-host adoption
  coverage.
* **Adoption**: Updated all five scaffold profiles, public examples, localized
  README snippets, and package/OKF guidance for the v1 constructor surface.

## 2026-07-26
* **Exact canonical turn reads**: Added root-bound and parent-scoped
  `ReadThreadTurn` over active-path admission authority, consistent Memory and
  SQLite behavior, public read DTO validation, and downstream adoption gates.
* **Typed message provenance**: Added canonical `ThreadUserMessageOrigin` to
  public turn snapshots, atomically classified SubAgent mission, follow-up, and
  pending-completion admissions, recovered pre-marker origins from exact durable
  input authority across immutable full-path fork lineage, and removed internal
  input authority metadata from public detail events.
* **Breaking read boundary**: Replaced public entry-shaped turn cursors with
  versioned opaque thread/mode-bound tokens and reduced public retry source to
  `TurnID`; exact entry anchors remain validated inside the journal authority.
* **Canonical discovery**: Added a composition-only paginated root-thread
  inventory over validated `ThreadSummary` values and added parent-bound typed
  turn pages for direct and deep SubAgent descendants.
* **Detail boundary**: Removed compaction window, generation, entry-anchor, and
  raw summary internals from public detail events while retaining sanitized
  lifecycle facts. Canonical `UserEntryID` remains an opaque presentation anchor.
* **Public read validation**: Added finite thread-title status and source
  vocabulary plus public thread snapshot and summary validation. Unknown or
  contradictory values fail an explicit host-boundary contract.

## 2026-07-25
* **Store startup**: Made compatible migration identity lazy and Floret-derived,
  added typed inspecting/migrating/verifying/opening progress, explicit optional
  completed-phase facts, and one bounded stale/busy re-inspection so ordinary
  hosts do not rebuild the maintenance state machine.
* **SDK adoption**: Added safe SQLite startup, shared request validation,
  sealed turn-execution presets, and versioned host-owned composition profiles
  with deterministic fake-provider smoke tests and immutable candidate module
  adoption checks.
* **Recovery boundary**: Added complete typed canonical pending settlement
  target reads for root and directly parent-bound SubAgent capabilities.
  Production recovery now traverses the full descendant tree and reconciles
  these targets before readiness instead of rebuilding authority from paginated
  presentation events.
* **Progressive disclosure**: Moved the README starter to generated local
  create/read/run interfaces while retaining the existing narrow runtime
  capability APIs as the complete advanced surface.

## 2026-07-24
* **Published adoption**: Added one post-release gate that resolves an exact tag
  from a blank downstream module, verifies module and checksum identity, and
  runs public durable-host, gateway, approval, recovery, and Store maintenance
  smoke coverage without workspace or local replacement wiring.
* **Storage open**: Replaced context-free implicit-migration SQLite open with an
  inspection-bound, context-aware request. Missing/empty creation now requires
  no user table, index, view, or trigger inside the retained open transaction;
  current open requires the exact reader identity, matching lease, valid
  contract, and valid authority graph. All open failures are typed maintenance
  outcomes and explicit apply is the only public migration path.
* **Attachments**: Added bounded optional host-attested text statistics to
  canonical message attachments, deep-copying them through admission, journal,
  cache, retry, fork, SubAgent, and public projections while keeping attachment
  bytes and content truth host-owned. New admission and Append paths enforce
  strict limits while stored schema-v16 journals and exact replay retain their
  historical compatibility boundary.
* **Model gateway**: Added an optional prepared-request contract for gateways
  that expand attachment content. Complete rendered estimates now participate
  in pre-request pressure and input limits, stable fingerprints use the existing
  payload-hash ledger, and every linear in-memory handle is consumed or closed
  across compaction, gate/storage failures, cancellation, overflow, and Store
  shutdown paths, including standalone manual compaction. Descriptor-only
  attachment requests now use a complete serialized-request UTF-8-byte
  conservative upper bound for projected pressure with additive anchor-safe
  components, without labeling it an exact token count; attachment-free
  estimates are unchanged.
* **Adoption**: Added task-focused guides for composition-root capability
  issuance, host-owned model gateways, effect approval, SQLite Store
  maintenance, exact interrupted-turn recovery, and durable projection
  rendering, with runnable examples and `florettest` as the shortest paths.
* **Storage**: Documented public SQLite lease-policy options, zero-write
  inspection and verification, explicit plan/apply migration, typed
  state/reason/progress outcomes, and continuous supported v3-v15 migration with
  quiescent-authority rejection for ambiguous v3-v13 data. Legacy artifacts
  migrate only with an exact canonical result binding and no obsolete product
  URL; otherwise the source Store rolls back unchanged. Inspection and
  verification now use byte-stable private DB-plus-sidecar snapshots, recover
  stable live or crash-left WAL and rollback-journal facts only inside the copy
  without touching source DB/WAL/SHM files, type source drift during capture as
  busy, and keep apply's final verification inside the committing maintenance
  transaction.
* **Boundary**: Clarified that Floret owns product-neutral Agent lifecycle and
  Store maintenance facts while hosts own transport, concrete effects, policy,
  operator authorization, and polished localized UI presentation.
* **Observation**: Declared `runtime.Event` and `observation.Event` transient and
  lossy rather than persistent replay contracts; durable UI recovery reloads
  Floret public snapshots and projections.
* **Quality**: Expanded the documented gate to cover tests, vet, focused race
  detection, public examples and conformance helpers, vulnerability scanning,
  and `GOWORK=off` dependency isolation.
* **Lifecycle**: Removed the obsolete single-thread delete primitive from the
  general internal repository contract and its Memory, File, and SQLite
  implementations. Canonical deletion now exists only as root-tree authority
  on Memory and SQLite, with tombstone replay and fail-closed missing-root
  semantics; the file-backed test journal exposes no deletion capability.

## 2026-07-22
* **Effects**: Made the host authorization callback context-aware, propagated
  the selected execution scope to local handlers, and bounded it by canonical
  turn cancellation without reclassifying pre-dispatch cancellation as an
  authorization failure.
* **Lifecycle**: Defined an exact valid terminal `RunTurn` result, or an exact
  canonical terminal read after an incomplete return, as the active-authority
  release barrier before pending-work recovery settlement.
* **Reads**: Exposed canonical approval-queue reads through the bound
  `ThreadReadHost` capability so reconnect/bootstrap projections can reload
  root and descendant pending approvals without an active turn host or a
  second host-owned queue.
* **Fix**: Canonicalized projected control-signal payloads into standard JSON
  value trees before transcript and journal persistence, preserving nested
  named struct and slice payloads across Memory and SQLite reads while rejecting
  non-JSON values before they can create corrupt authority state.

## 2026-07-20
* **Authority**: Added exact durable turn admission/replay and canonical turn
  entry indexes with before/since cursors, retry-source identity, typed terminal
  failures, and fail-closed interrupted recovery precedence.
* **Messages**: Added ordered canonical user-message references for text, file,
  directory, terminal, and process display facts while keeping validated
  `SupplementalContext` current-turn-only and out of cache, ledgers,
  compaction, continuation state, and later provider history.
* **Approvals**: Made the aggregate root and descendant approval queue durable,
  with one decisionable current item, exact decision replay, atomic
  approval/effect/proof settlement, and deterministic promotion.
* **Titles**: Started durable automatic-title generation immediately after
  first user admission, concurrently with the main turn, with generation/token
  CAS, manual-title precedence, and Store-owned cancellation/join/recovery.
* **Effects**: Gave each ordered batch result a fresh finalization window,
  continued later sibling finalizers after earlier errors, and converged every
  post-dispatch persistence failure to a known terminal outcome or `unknown`
  without handler replay.
* **Storage**: Upgraded the authority schema to v16 with exact v14/v15
  migrations, canonical path-depth indexing, raw-entry integrity checks, and
  bounded turn-page reads across Memory, File, and SQLite backends. V15 failures
  with no durable origin migrate to `legacy_unclassified` instead of using
  error-text heuristics or rejecting otherwise valid predecessor data.
* **API**: Made committed runtime events require their durable detail, validated
  canonical user admission identity and payload, and proved Memory and SQLite
  turn pages are synchronously readable before provider lifecycle begins.
* **Boundary**: Amended the frozen interrupted-turn recovery object graph so the
  composition root delivers a factory bound to one exact root or parent-child
  turn owner and generation. Recovery retries may refresh only that target's
  heartbeat proof and cannot follow replacement or future-turn authority.
* **Storage**: Added atomic interrupted-turn resolution validation across the
  current authority snapshot, admission proof, finish ledger, and terminal
  entry; recovery takeover now rejects missing or drifted admission authority
  before generation, effect, or journal mutation.
* **Storage**: Made SQLite writer admission context-cancellable and keyed by the
  canonical physical path while keeping readers outside the writer queue;
  uncoordinated cross-process writer conflicts now fail immediately without
  busy-timeout polling or retry.
* **Boundary**: Moved Test UI provider and local session metadata to a separate
  WAL sidecar and removed runtime-database metadata import. The Test UI never
  reads, maps, repairs, or repopulates host records from Floret-owned storage.

## 2026-07-19
* **Boundary**: Bound each Test UI session to its exact turn and SubAgent
  factories instead of retaining the composition-root binder bundle; an active
  session can no longer mint authority for another canonical thread.
* **API**: Allowed parent-bound SubAgent reads to be rebound for open, closing,
  or closed parents and made detail reads cover any validated descendant while
  keeping mutation operations restricted to direct children.
* **Storage**: Bound fork-mode SubAgent publication and replay to the exact
  parent source, child ownership metadata, pinned source leaf, destination
  metadata, and artifact closure in one atomic transition.
* **Storage**: Made new fork-mode SubAgent publication compare its pinned source
  leaf with the parent's current leaf inside the same Memory lock or SQLite
  transaction, reject unknown fork positions, and keep exact replay read-only
  after the parent advances.
* **Boundary**: Made Test UI runtime rebuild construct its exact turn and
  SubAgent authorities before tool registration, skill discovery, MCP startup,
  capability events, or provider construction; failed later setup closes any
  newly started MCP manager.
* **Storage**: Made Memory deletion reject every active lease purpose, including
  mutation leases, without changing the thread, lease, journal, or prepared
  compaction authority.
* **Effects**: Made the registry distinguish pre-dispatch tool errors from
  results that crossed effect authority. Authorized results now require an
  exact one-shot finalizer, and caller cancellation after dispatch begins
  cannot bypass atomic effect-result persistence.
* **Documentation**: Corrected restart guidance: `ResumeThread` is a read-only
  attachment to canonical state, while interrupted-turn recovery requires an
  exact lease-proof-bound `InterruptedTurnRecoveryHost`.
* **Storage**: Made artifact reads validate the complete live/tombstoned
  ancestry shape and exact composite record ownership. Cycles, broken ancestry,
  malformed bound parents, and map-key/record drift now return authority
  corruption instead of being hidden as a missing SubAgent or artifact.
* **Boundary**: Made Test UI canonical journal, context, SubAgent, and ID
  sequence reads fail closed. Running-session inspection no longer retains an
  older snapshot or restarts identifier allocation when Floret authority is
  unavailable.
* **Boundary**: Removed host URL assumptions and generic pre-journal writes from
  Floret-owned full tool output. `FinishEffectDispatch` now admits immutable
  payload plus its canonical result reference atomically, while exact root and
  parent-descendant read capabilities return content without a global resolver.
* **Storage**: Bound root fork v5 and SubAgent fork-copy publication to the exact
  on-path artifact reference/payload closure, with atomic same-ID destination
  copies, strict replay validation, and rollback on drift or collision.
* **Boundary**: Migrated the Test UI to public runtime capabilities for
  canonical create/read/title/turn/SubAgent/delete work. Persisted snapshots no
  longer hold raw repos or rebuild provider-request internals, and host artifact
  URLs resolve through exact bound read authority.
* **Storage**: Moved interrupted-turn run, terminal status, failure, and outcome
  derivation into the Memory critical section and SQLite immediate transaction.
  Recovery replay now revalidates the complete expired lease proof and exact
  parent authority against the canonical terminal ledger.
* **Boundary**: Removed the orphan public `tools` approval callback types after
  `EffectAuthorizationGate` became the sole host authorization boundary; test
  approval helpers now remain internal-only.
* **Boundary**: Removed production `AgentHarness` root creation and narrowed its
  repository to `JournalRepo`; only the exact create coordinator can publish a
  missing canonical root.
* **Boundary**: Made provider-free capability construction context-aware and
  fail before returning a handle when root/parent identity is missing, deleted,
  closed, or has the wrong root/child shape. Delete alone accepts its exact
  tombstoned root for replay.
* **Storage**: Made terminal turn outcome, provider continuation replacement or
  clearing, and exact lease release one `FinishTurn` transition. Incompatible
  continuation is no longer deleted as a construction-time cleanup side effect.
* **Storage**: Made root-tree deletion retain host-owned generic metadata and
  retain the authority ledgers needed to reject deleted identity/request reuse;
  removed alternate tree-delete entry points.
* **Storage**: Froze SQLite authority schema v14 with only exact empty v13
  migration, persisted lease-policy equality, typed non-destructive schema
  errors, and explicit File-backend rejection where semantic mutation atomicity
  is unavailable.
* **API**: Added typed `AuthorityBusyError`, `RequestConflictError`, and Store
  maintenance facts so hosts can branch without importing internals or parsing
  text.
* **Lifecycle**: Added Store lifetime fencing: close rejects new work, cancels
  active execution, waits for terminal finalization, and makes every retained
  binder, factory, handle, and create capability return `ErrStoreClosed`.
* **Boundary**: Required provider-backed host construction to validate its bound
  canonical root or parent before skill discovery, event emission, tool
  registration, or other provider initialization effects.
* **Boundary**: Added public runtime sentinels for active thread mutation,
  missing retry targets, pending-tool target state and settlement conflicts, and
  closed SubAgent writes. Downstream hosts can classify every branchable
  capability failure with `errors.Is` without importing internal packages.
* **Documentation**: Clarified that one-time bootstrap prevents a reusable
  cross-family issuer; responsibility-specific binders remain composition-root
  issuers for their single capability family.
* **Breaking**: Replaced reusable `NewHostBootstrap` with one-time
  `ConfigureHostCapabilities`. The Store rejects reconfiguration and value
  copies, all bootstrap copies share one sealed state, and failed or panicked
  configuration attempts leave every leaked binder inactive.
* **Boundary**: Added responsibility-specific binders for create, read, title,
  fork, delete, turn execution, compaction, SubAgent lifecycle/read/maintenance,
  and pending recovery. A retained binder cannot mint another capability family.
* **Breaking**: Removed thread authority from provider host options. Provider
  binders fix one root or parent before returning a configurable factory; root
  and SubAgent recovery use separate binder methods with no invalid mixed shape.
* **Boundary**: Fixed the host authority contract as an actor/capability matrix
  plus create, admit, settle, fork, delete, and recover transition ownership.
  Binders remain at the composition root; services and runs receive only an
  exact authority-bound factory or handle.

## 2026-07-19
* **Breaking**: Replaced the reusable `HostRuntime` constructor token with a
  composition-root-only `HostBootstrap`. Provider, SubAgent read/maintenance,
  and recovery settlement options no longer carry a root authority; exact
  factories issue only their corresponding bound capability.
* **Storage**: Separated ordinary fork lineage from SubAgent ownership.
  `ForkedFromThreadID` now records lineage while `ParentThreadID` is reserved
  for parent-owned child threads, whose ownership metadata is written in the
  same Memory lock or SQLite transaction as the fork destination.
* **Migration**: Added strict SQLite schema v12-to-v13 authority migration.
  Persisted replayable fork plans repair known operation boundaries; ambiguous
  parent metadata rolls back and rejects open instead of being guessed. The
  migration rewrites fork plans to the v2 atomic `destination_meta` contract and
  removes obsolete turn/run mapping rows from persisted fork results.
* **Breaking**: Removed the broad public `Host`, `NewHost`, and `HostOptions`
  surface. Provider-backed work now uses thread-bound `TurnExecutionHost`,
  thread-bound `ThreadCompactionHost`, and parent-bound `SubAgentHost`
  capabilities with tailored options.
* **Boundary**: Made explicit request identities fail when they do not match a
  provider capability's bound thread or parent, so long-lived runs and
  coordinators cannot operate on arbitrary canonical journals.
* **Boundary**: Made `PendingToolSettlementHost` the only public pending
  settlement surface. Active turn and SubAgent owners derive a settlement
  handle that shares their harness and fails rather than falling back after the
  owner becomes inactive; restart coordinators construct a handle
  bound to exactly one thread or parent. Bulk SubAgent maintenance is likewise
  bound to one canonical parent.
* **Boundary**: Serialized root create, ordinary fork, SubAgent spawn, and root
  tree delete through one Store-level authority mutation gate. Delete keeps the
  gate across parent validation, descendant discovery, and durable deletion so
  concurrent spawn cannot leave an orphan child.
* **Storage**: Changed SQLite thread-tree deletion to accept only a root identity
  and derive the validated current descendant set inside the immediate
  transaction. Multiple Store instances or processes cannot create a child in
  the runtime snapshot gap, and every v13 open rejects missing or cyclic parent
  authority.
* **Storage**: Made Memory fork publication all-or-nothing and FileRepo fork
  persistence publish through one atomic directory rename. Malformed todo state,
  incomplete fork data, and cyclic parent authority now fail closed.
* **Test**: Added exact method-set, options-surface, authority mismatch, and
  whole-package source guards for the narrowed public runtime API.
* **Breaking**: Removed public fork source/destination turn and run identity
  mappings. `ForkThreadResult` now exposes only the operation identity and
  canonical destination thread summary; hosts read destination turns through
  the canonical thread read APIs.
* **Breaking**: Removed the duplicate `ListSubAgentDetailEvents` request/result
  contract. `ReadSubAgentDetail` is now the single parent-scoped paginated
  SubAgent detail API and continues to return unified `ThreadDetailEvent` rows.
* **Boundary**: Added architecture guards so fork identity maps and duplicate
  SubAgent detail page contracts cannot return to the public runtime surface.

## 2026-07-18
* **Breaking**: Removed the broad provider-free `ThreadMaintenanceHost` facade.
  `Host` no longer exposes top-level thread creation, title, fork, delete, or
  bulk child-close operations. These transitions now use the single-purpose
  `ThreadCreateHost`, `ThreadTitleHost`, `ThreadForkHost`, `ThreadDeleteHost`,
  and `SubAgentMaintenanceHost` capabilities; canonical reads use
  `ThreadReadHost`, and provider-free pending settlement uses the dedicated
  `PendingToolSettlementHost`.
* **Boundary**: Replaced `HostOptions.Store` and raw Store capability options
  with opaque `HostRuntime`/`ThreadCapabilityOptions.Runtime`. Bootstrap owns
  Store construction and lifetime; long-lived coordinators receive only the
  narrow handle for their lifecycle transition.
* **Test**: Added exact public method-set checks for `HostRuntime`, `Host`, and
  every narrow capability so removed lifecycle aliases cannot return silently.

## 2026-07-18
* **Fix**: Made every parent-scoped SubAgent operation fail with canonical
  thread-not-found when the parent journal is missing, even if orphaned child
  metadata remains in storage.
* **Breaking**: Removed the duplicate public `Host.StartThread` creation path.
  `CreateThread` is now the only public operation that can create a missing
  canonical journal, keeping creation capability explicit for downstream hosts.
* **Breaking**: Renamed the idempotent public thread creation contract from
  `EnsureThread` to `CreateThread`. Missing journals are created only through
  that explicit API; runtime, maintenance, and downstream host read paths must
  surface `ErrThreadNotFound` instead of treating creation as recovery.
* **Breaking**: Replaced string `RunTurnRequest.Input` with structured
  `TurnInput`, added canonical opaque message attachments through journal,
  prompt cache, model gateway, detail, turn, fork, and reopen projections, and
  rejected attachments when no host resolver is available.
* **Feature**: Added same-active-path `ReadThreadOverview` and canonical,
  idempotent `SetThreadTitle` with public title lifecycle events.
* **Breaking**: Unified root and child detail rows on `ThreadDetailEvent` and
  removed the public duplicate SubAgent detail DTO family and `subagent_id`
  identity alias.
* **Fix**: Added a strict transactional SQLite v11-to-v12 migration for the
  published v0.10 store shape, creating Floret-owned Agent todo state without
  rewriting journal or provider data; unknown versions and fingerprints remain
  rejected.
* **Feature**: Added bounded active-path paging and `ReadLatestThreadTurn` so
  hosts can read the latest admitted turn without replaying or caching the full
  journal.
* **Fix**: Required canonical user entries to carry the exact turn identity and
  removed predecessor-message substitution from turn projection.

## 2026-07-17
* **Fix**: Kept marker-only turns out of public turn pages unless their canonical
  user entry is committed, while preserving the full journal through ordinal.
* **Breaking**: Removed the transcript shortcut from `ThreadSnapshot` and added
  provider-backed and provider-free `ListThreadTurns`/`ReadThread` contracts for
  canonical ordinal history, run identity, failure, projection, and verified
  control payloads.
* **Feature**: Added typed Agent todo state with CAS updates, canonical tool
  authorship, Memory/SQLite persistence, fork identity rewriting, deletion, and
  reopen behavior.
* **Fix**: Removed branch-scanning interrupted recovery and leaf rewind. Resume
  now handles only the active lease turn or one unfinished active-path turn,
  rejects multiple unfinished turns, and never writes tool results for control
  signals.
* **Fix**: Made projection and provider-state persistence precede terminal
  markers so persistence failures remain unfinished and can be recovered
  without fabricating a terminal result.
* **Breaking**: Required caller-owned `runtime.Store`, removed facade `Close`
  methods and hidden memory Store creation, and reset SQLite to one canonical
  schema with explicit metadata and fingerprint validation.
* **Breaking**: Replaced flat gateway messages with typed roles, grouped ordered
  tool calls, typed tool results, strict JSON/adjacency validation, and required
  `ModelGatewayIdentity.StateCompatibilityKey`.
* **Boundary**: Moved opaque provider continuation persistence fully into
  Floret Store with journal-leaf and compatibility-key matching, restart-safe
  loading, fork isolation, thread-tree deletion, and failed-finalization
  semantics for persistence errors.
* **Feature**: Added canonical `ReadThreadContext` on provider-backed and
  maintenance facades, shared the snapshot type with subagent detail, and made
  malformed or identity-conflicting context journal data fail explicitly.
* **Breaking**: Made turn, compaction, committed-detail, and context identities
  explicit; removed `TurnID = RunID`, compaction metadata aliases, and inferred
  compaction generation/window fields.
* **Update**: Required manual compaction request/source identity, generated
  canonical automatic request IDs with `Source=engine`, and made compact-only
  results carry one validated terminal compaction event without provider state.

## 2026-07-16
* **Breaking**: Replaced the flat pending-tool settlement identity fields with
  `PendingToolSettlementTarget` and made settlement results validate and echo
  the complete target identity.
* **Boundary**: Declared the Floret journal and public projections as the sole
  queryable tool lifecycle source while allowing downstream product audit and
  diagnostics that do not duplicate tool state.
* **Fix**: Allowed a provider-backed Host to settle pending tool activity through
  its already-active thread without re-entering turn admission, while keeping
  maintenance hosts isolated by the existing turn lease.
* **Feature**: Added validated polling identity exclusions for presentation-only
  tool arguments so changing user-facing activity copy cannot bypass the
  no-progress duplicate-call guard.
* **Breaking**: Renamed turn projection availability from `ProjectionStatus` to
  `ProjectionAvailability` and removed the old Go and JSON contract names.
* **Fix**: Made live turn projections explicitly `running` until a terminal turn
  marker is durable and added Floret-owned projection validation.
* **Fix**: Kept private harness lifecycle events off the public runtime event
  sink and made runtime event validation cover nested stream, activity, and
  projection contracts.

## 2026-07-15
* **Breaking**: Made thread titles host-owned by default and added the explicit
  `ThreadTitleModeProvider` opt-in for Floret provider title requests.
* **Breaking**: Added typed normalized finish, completion, and continuation
  reasons plus raw finish and inference fields to public runtime and observation
  events, removing metadata as a lifecycle-reason contract.
* **Fix**: Added durable monotonic `ThroughOrdinal` versioning to every hosted
  turn projection and clarified that `ProjectedAt` is not an ordering key.
* **Breaking**: Replaced public string event/context/compaction states with
  finite typed contracts and explicit validation.
* **Breaking**: Separated turn execution errors from explicit projection
  availability and removed the projection-failure sentinel error.
* **Breaking**: Required `ForkOperationID` for public thread forks and added
  replayable operation results with explicit request, destination, and missing
  target conflicts.
* **Update**: Added dedicated memory and SQLite fork-operation storage, durable
  target markers, immutable parent/terminal-child plans, and
  restart-safe exact result replay.
* **Breaking**: Replaced the broad public `Host` and `ThreadMaintenanceHost`
  interfaces with concrete facade types and constructors returning pointers, so
  downstream packages own local minimal capability interfaces.

## 2026-07-14
* **Breaking**: Removed tool-declared parallel-safety scheduling. Ordinary calls
  in one model batch now execute concurrently, while provider-visible results
  remain in original call order.
* **Update**: Added product-neutral batch index and batch size metadata to tool
  approval requests and pending approval snapshots for stable host presentation.

## 2026-07-13
* **Update**: Documented cumulative run-level `MaxInputTokens` independently
  from cumulative total-token and per-request output limits.
* **Fix**: Documented one-operation thread-tree deletion and SQLite transaction
  rollback across journals, leases, metadata, artifacts, prompt scopes, and
  provider ledgers.
* **Update**: Documented `RebuildActivitySummary` as the shared public reducer
  for item-derived counts, status, severity, approval, attention, duration, and
  settled run-level terminal preservation.

## 2026-07-10
* **Update**: Documented `RunTurnRequest.SupplementalContext` as host-provided
  current-turn context that is rendered into provider requests without changing
  user input, durable thread history, permissions, approvals, working directory,
  or opaque provider state.

## 2026-07-07
* **Update**: Documented active turn lease reconciliation as part of Floret's
  interrupted-turn durable ledger recovery invariant, so terminal or recoverable
  turns cannot continue to block later `RunTurn` admission.

## 2026-07-06
* **Fix**: Aligned SQLite-backed thread forks with the runtime fork contract by
  rewriting forked turn/run metadata so reopened `ReadTurnProjection` calls
  resolve the destination execution identities returned by `ForkThread`.
* **Update**: Documented `runtime.ForkThread` as the public durable thread fork
  contract that rewrites destination execution identities and keeps host
  products from cloning Floret storage or shadowing display projections.
* **Update**: Documented interrupted-turn restart recovery as an AgentHarness
  durable ledger responsibility that restores provider-safe active history
  without requiring hosts to inspect or edit Floret storage.

## 2026-07-05
* **Update**: Documented `tool_result_batch` save points as durable turn
  activity segment boundaries while keeping repeated facts for one tool
  invocation merged into the original activity item.

## 2026-07-01
* **Update**: Clarified that `ThreadMaintenanceHost.ListSubAgents` is the
  canonical provider-free reload source for parent-scoped child-thread lists
  after host restart, while subagent activity timelines continue to expose only
  product-neutral child identity facts.
* **Update**: Documented subagent detail context snapshots as neutral
  model-bound facts whose context window comes from resolved model capability
  and policy, not parent/child thread identity or fork mode.
* **Update**: Documented canonical top-level subagent detail activity timelines
  rebuilt from retained child journal events so stale running row snapshots do
  not represent current tool state.
* **Update**: Documented neutral subagent task descriptions as durable runtime
  metadata while keeping product UI routing and presentation outside Floret.
* **Update**: Documented neutral pre-dispatch local tool error activity payloads
  so framework-layer failures still expose sanitized failure reasons in activity
  timelines without adding downstream UI policy to Floret.
* **Update**: Documented idempotent, out-of-order pending tool settlement and
  polling progress metadata for duplicate-call guard handling.
* **Update**: Documented `runtime.Event.Projection` as the live hosted-turn
  display projection emitted on committed thread-entry events, with aggregate
  `ActivityTimeline` retained only for lifecycle observation.
* **Update**: Extended `ThreadMaintenanceHost` with provider-free subagent list,
  activity timeline, detail, and detail-event read APIs so host UI reload/detail
  paths do not need provider-backed runtime hosts.
* **Update**: Renamed the provider-free maintenance facade to
  `NewThreadMaintenanceHost`/`ThreadMaintenanceHost`, documented that it is an
  independent non-provider host implementation with an explicit required store,
  and clarified that gateway-backed hosts use `ModelGatewayIdentity` instead of
  provider transport fields in runtime config.

## 2026-06-30
* **Update**: Documented the provider-free public facade for thread maintenance
  summary, turn projection read-back, pending tool
  settlement, child close, and thread-tree deletion paths.
* **Update**: Documented `ReadTurnProjection`, `ErrTurnNotFound`, and
  `ErrRunNotFound` for durable hosted-turn projection reloads that require
  explicit `ThreadID`, `TurnID`, and `RunID`.
* **Update**: Clarified that parallel tool observations may arrive by completion
  order while provider-visible tool result transcript messages are appended in
  original tool-call order.
* **Update**: Documented `tool_activity_updated` and
  `Invocation.UpdateActivity` as product-neutral running activity presentation
  updates that merge into the original tool item without completing it.
* **Update**: Clarified that activity renderer payloads are host-supplied public
  display data that Floret validates and preserves without defining downstream
  UI layout or product field priority.
* **Update**: Clarified that approved tool activity may remain pending before
  dispatch starts, and that `requires_approval` is lifecycle history rather than
  an active decision-needed flag.
* **Update**: Clarified that caller cancellation during runtime projection or
  turn finalization remains a cancelled terminal fact, preserving canceled
  activity settlement after a host stops a run.
* **Update**: Documented queued local tool calls and
  `tool_dispatch_started` as separate lifecycle facts, so pending batched
  siblings remain pending until permission, approval, and dispatch gates pass.
* **Update**: Documented runtime turn-result projections as canonical
  current-turn display projections built from raw-capable journal facts, while
  default detail reads remain preview-only inspection surfaces.

## 2026-06-29
* **Update**: Documented failed/cancelled terminal turn projection as the
  cross-segment unavailable-state settlement source and `SettlePendingTool` as
  the public host-owned pending-work settlement API.
* **Update**: Documented concurrent tool result observation before slower
  sibling completion while preserving provider-safe durable save points.
* **Update**: Documented tool approval activity as a lifecycle state on the tool
  item itself, preventing duplicate tool and approval rows for one invocation.
* **Update**: Documented live `runtime.Event.ActivityTimeline`, event-time tool
  detail projection, and duration-consistent activity validation for tool
  lifecycle rows.
* **Update**: Documented `SettlePendingTool` as the detail-only counterpart to
  `CompletePendingTool`, including the rule that host-owned pending outcomes
  update the original tool activity without adding provider-visible context.
* **Update**: Documented terminal activity settlement for cancelled and failed
  turns, including the rule that hosts consume Floret terminal projections
  instead of synthesizing final tool state.
* **Update**: Documented public runtime not-found sentinels for host facade
  integrations so downstream products can use `errors.Is` without parsing error
  strings or importing internal packages.

## 2026-06-28
* **Update**: Documented `ThreadTurnProjection` as the Floret-owned display
  projection for hosted turns, including control-signal segments and the rule
  that hosts must not synthesize main-thread activity timelines.
* **Update**: Documented Floret-owned row activity timelines and structured tool
  result status for thread and subagent detail APIs, so hosts do not rebuild
  activity from raw content or audit tables.
* **Update**: Documented product-neutral pending approval snapshots as the
  current-state companion to approval detail events, while keeping approval UI
  and product policy in downstream hosts.
* **Update**: Documented parent stop versus thread delete lifecycle boundaries
  for subagents, including public `CloseSubAgents`, cascading
  `DeleteThread`, and engine-owned subagent fork mode.
* **Update**: Documented transcript-free thread summary recovery and
  parent-scoped subagent activity timelines for host UI integration.
* **Update**: Documented that provider continuation recovery preserves the
  Floret ordered transcript by committing live assistant prefixes and
  backfilling only uncommitted suffixes.
* **Update**: Documented ordered hosted thread detail events and committed
  thread-entry observations as Floret's public durable execution transcript
  read model for downstream hosts.

## 2026-06-26
* **Update**: Documented `runtime.ToolSurfaceProvider` as the product-neutral
  dynamic tool surface hook for refreshing tools, hosted tools, prompts, and
  host context at provider-loop safe points.
* **Update**: Documented the hosted context lifecycle boundary and removed the
  old projected transcript integration path from public runtime guidance.
* **Update**: Documented terminal control-signal output normalization from
  signal payloads or same-step assistant text.
* **Update**: Documented Floret-owned manual compaction admission and terminal
  `noop` observations for contexts that are too small, lack a safe cut point,
  or would not shrink enough to justify checkpoint creation.

## 2026-06-25
* **Update**: Documented public manual compaction operation identity, cancelled
  lifecycle observations, poll-stage diagnostics, and the Test UI context
  compaction scenario check.
* **Update**: Documented public compaction debug observations for safe
  diagnostics across generation, projected request rebuild, validation, and
  installation stages.
* **Update**: Documented projected manual context compaction, including active
  safe-point polling, idle compaction-only checkpoint results, and observation
  request correlation.

## 2026-06-24
* **Update**: Documented compacted context targets and the requirement that a
  complete compaction event follows full provider request validation.
* **Update**: Documented that durable compaction entries are committed only
  after the compacted provider request has passed validation.
* **Update**: Documented parent-scoped subagent detail APIs, bounded wait
  semantics, child run timeout behavior, and close-as-stop lifecycle rules.

## 2026-06-23
* **Update**: Documented provider-neutral reasoning selection in the public
  config and runtime APIs.
* **Update**: Added provider workflow guidance for model-level reasoning
  capabilities, official provenance, dynamic metadata, and adapter validation.

## 2026-06-20
* **Creation**: Added the initial OKF v0.1 project knowledge bundle.
* **Update**: Documented OKF maintenance rules in the repository guide.

## 2026-06-23
* **Update**: Documented parent-managed durable child threads in the runtime API,
  runtime layers, and execution identity concepts.

## 2026-09-08

- Document the additive DeepSeek Responses gateway, stateless opaque replay, native search, and the Redeven consumption boundary.

* **Terminal Activity facts**: Extend the public typed payload with operation,
  safe input-byte metadata, output cursor snapshots, public execution location,
  and timeout facts. Hosts own semantic labels and credential suppression;
  Floret owns validation, sanitization, cumulative projection, and history.

## 2026-09-18

Document canonical context calibration, committed measurement/estimate snapshots, and official DeepSeek tokenizer provenance and uncertainty.

Record the tokenizer dependency idle-clock fix and input-free error boundary in v7.15.1.

- 2026-10-14: Document canonical assistant citation ownership, Unicode ranges,
  late annotation segmentation and the additive v7.32 host projection.

- 2026-10-14: Document conditional complete-input queue deletion and exact replay for host draft take-back.

- Add actor-owned immediate steering and the contiguous schema 15 -> 16 migration, preserving historical canonical facts.

- 2026-10-15: Document optional per-row and per-mutation Activity resource targets and host-owned current access checks.

- 2026-10-15: Document detached canonical Ask User reason, required-input and evidence metadata across all public input views; preserve schema 17 and tool-origin input.
- 2026-10-15: Clarify URL-only Web Search source validation and canonical result preservation without synthesized titles.

- 2026-10-15: Document canonical assistant-item Fork anchors in [runtime](api/runtime.md#answer-fork-anchors).

- 2026-10-16: Document v7.47 prepared content distribution, typed attribution, display quality and fixed qualification evidence in [Provider](api/provider.md).

- 2026-10-16: Preserve canonical transient context attribution across prompt-cache plan reuse; cached wire snapshots remain transport facts, not provenance owners.

- 2026-10-16: Document optional bounded thread waits, one batch repeat guard, and canonical failure reasons without schema changes.

## 2026-10-17

- Document canonical-owned transactional persistent search indexes, bounded runtime snapshots, optional physical index SPI and counted startup work.

## 2026-10-18 — Returned effect uncertainty

- Document explicit returned uncertainty and the permanent 20 -> 21 migration;
  preserve unsettled execution termination and post-result retry safety.

- 2026-10-18: Document request-bound context accounting and permanent schema 22 -> 22.
- Keep retry continuation after the latest uncertain result even when its following batch savepoint was not committed; Stop retains cancellation authority.


- 2026-10-18: Distinguish parent-event page query scope from immutable event recipient identity across forks; preserve schema 22 and passive delivery.

## 2026-10-18: Canonical thread Goals

Document optional Goal management, same-context reflection, request-bound updates, independent Todo behavior and the permanent schema 22 -> 23 edge.

- 2026-10-18: Document frozen visible-character attribution, explicit input measurement qualification and permanent schema 23 -> 24.

## 2026-10-18 — Canonical presentation order and intermediate responses

- Added query-Path source ordinals for items and parent events and confirmed intermediate response references; removed timestamp ordering and successful-final-only guidance. Forks preserve every copied occurrence timestamp without new storage records or migration. See [runtime API](api/runtime.md).

- 2026-10-19: Document shared websearch clients, explicit DeepSeek Fetch, reviewed Flash 1017/Pro search capabilities and canonical binding recovery.

- 2026-10-19: Correct native DeepSeek Search count limits and retain Brave model-visible descriptions.

## 2026-10-19 — Current context snapshots

- Documented actor-owned complete context snapshots, active lifecycle publication,
  canonical compaction order and explicit read recovery in [Runtime](api/runtime.md).

- 2026-10-19: Publish admitted managed context in the same current view as its user message before Agent preparation, including queued-input promotion.
- 2026-10-19: Document canonical compaction decision evidence, missing-history semantics, terminal recovery, and the byte-preserving domain 25 -> 26 edge.

- 2026-10-19: Document required-first tool schema rendering, exact frozen payloads and the rendering-only lineage upgrade without canonical history migration.

- 2026-10-20: Document optional non-semantic provider transport progress and fresh retry measurement boundaries.

- 2026-10-20: Document post-deletion actor release after joined execution/effects and committed tombstones; preserve late-event fencing and failure recovery without retaining deleted actors in the runtime registry.
- 2026-10-20: Document canonical control locators and the limited scope of fixed-history SQLite provider-commit measurements in [history performance](workflows/history-performance.md).
- 2026-10-20: Record page-streamed startup validation, segmented Unicode term generation and linear shared-content projection, with differential regressions and explicit remaining residency/window limits in [history performance](workflows/history-performance.md).

- 2026-10-20: Document permanent domain 29 -> 30 canonical body blocks, transactional sharing/deletion, byte-exact reconstruction and fail-closed startup validation in [Storage](api/storage.md).

- 2026-10-20: Document canonical journal body eviction, bounded verified source caching and detached hydration; preserve canonical terminal replay across early cancellation and concurrent tool settlement.

- 2026-10-20: Document optional authorized canonical body reads, bounded wire chunks, immutable hashes and restart-stable source identity.

- 2026-10-20: Document bounded canonical body search, exact UTF-8 continuation and per-page authorization.

## 2026-10-20 — Incremental presentation substrate

- Share chronological item reducers, preserve an original mixed-history digest,
  and qualify every chunk boundary. Document retained-projection limitations in
  [thread updates](api/thread-updates.md#chronological-presentation-reducer).
- Add [body-free metadata pages](api/storage.md#body-free-canonical-metadata-pages)
  on the canonical ancestry kernel; no second transcript or public window claim.

- 2026-10-20: Document scoped item windows, exact shared-version baselines, pending control access and serialized observation queue ownership; retain explicit actor-residency and production-qualification limitations.

- 2026-10-20: Document contiguous domain 30 -> 31 activity body extraction and completed-tool residency in [Storage](api/storage.md) and [Runtime](api/runtime.md).

- 2026-10-20: Record actor-first list/summary reads, mutation-owned preview locators and the remaining cold canonical summary boundary in [Runtime](api/runtime.md).

- 2026-10-20: Document page-released cold presentation and shared body-free queue
  recovery in [thread updates](api/thread-updates.md) and [storage](api/storage.md);
  retain explicit metadata-residency and context-validation limits.

- 2026-10-20: Document optional frozen live-body search sharing canonical search boundaries and fresh scope authorization.

- 2026-10-20: Remove duplicate source-membership arrays from retained runtime items; preserve complete adapters and qualify merged-item append allocations.

- 2026-10-20: Qualify scoped display baselines, frozen canonical manifests, complete body hashes, authorization revocation and restart through the blank-module adoption gate.

- 2026-10-20: Document optional facts-only observation through the existing actor publisher for host resource cleanup without presentation hydration.

- 2026-10-23: Document model-only image preparation, independent wire-byte limits, and complete-exchange overflow recovery.

- 2026-10-24: Document canonical current queue source membership and its bounded read contract.

- Document exact-size cold window preparation, detached body hydration, frozen
  prefix progress and effective ordinary invocation sources, including remaining
  live-publication and rich-source bounds requiring qualification.

- 2026-10-24: Document bounded explicit-window request correlation on the existing observation channel without new storage or version ownership.

- 2026-10-24: Document atomic selected activity values, bounded display attributes,
  and activity-local refresh identity. Product performance qualification remains
  separate from runtime contract validation.

- Preserve prepared membership when only a window preview locator is missing;
  verify atomic failure rollback and eligibility without claiming first-open latency.

- Extend parent receipt pages with optional backward/latest selection and retain
  canonical ordering and fixed-range semantics. Add public and branch parity
  tests. Separate display preparation capacity from complete recovery, and test
  append conflicts, promotion, cancellation and shutdown ownership.

- 2026-10-24: Document additive canonical-position receipt seeks on the existing
  parent-event service. Preserve ordinary event-relative navigation and test
  empty intervals, branches, restart, and bounded metadata access.

- 2026-10-25: Add bounded item presentation ranges and configurable window
  previews. Defer large activity detail locators until explicit access, remove
  optional display work from startup, and suppress identical SQLite updates.

- 2026-10-28: Document temporary DeepSeek file references, independent byte-capacity evidence, bounded preparation renewal, and schema 33 manifest fencing.

- 2026-10-29: Document native Responses history ownership and explicit continuation selection.

- 2026-10-29: Document aggregate image capacity recovery, complete ordered summary batching, protected current inputs, and schema 34 observation fencing.

- 2026-11-02: document canonical host-work completion, shutdown and unknown-effect recovery.

- 2026-11-03: document bounded digest-only reuse of exact plain-text token counts
  during repeated provider preparation, preserving complete attribution.

- 2026-11-03: Clarify authorized Activity source fidelity and explicit row
  transformations separately from restricted diagnostic path projections.

- 2026-11-08: Document configurable built-in names and byte-preserving schema 37 semantics.

- 2026-11-09: document canonical reads across earlier-turn host-work settlement and restart qualification.

- Add immutable message revision contracts, schema 38 and logical format 13.

- 2026-11-16: Document optional steering acknowledgment and original-input lookup; retain canonical ownership and request-bound replay identity.

- 2026-12-09: Limit complete execution-history fallback to the current started Retry, retaining compaction bounds after historical retries.

- 2026-12-10: Bound member-backed EditLastUserMessage admission, projection rewind and actor suffix updates; qualify cold/warm checkpoint execution, corruption rejection, window observation and retry-output index integrity.
- 2026-12-10: Fence frozen message-revision context with domain 44 and logical 21; preserve v20 stores through an atomic manifest and logical-marker upgrade.
