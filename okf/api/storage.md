---
type: Public API
title: Storage Package
description: Opaque storage Sources, physical SPI contracts, and durable domain migration.
resource: /storage
tags: [api, storage, backend, migration]
timestamp: 2026-08-18T00:00:00Z
---

# Storage

On process pages, the authorized read transaction determines `ThreadReadingNode.SequencePreviews` membership, order and status. Resident timing can refine timestamps for the same occurrence but cannot remove a settled heading. The trailing active sequence can show its latest completion between calls. No-op compactions remain on the page but do not displace this preview. A running compaction or subsequent prose still supersedes it. `SequencePreview` exposes the newest heading. Edit headings include the first display name, recorded totals and first available hunk line. Historical folded sequences read their stored counts. Tool details remain demand-driven.

`storage.Source` is an opaque runtime storage configuration.
Ordinary hosts cannot transact through it or use it as a lifecycle query path.
Floret owns tuple-key encoding, envelopes, indexes, and all domain
interpretation. Implementations of `storage/spi` remain physical backends and
must not be decoded into a second Agent model by hosts.

`storage.ThreadMemory()` supplies volatile indexed threads. The catalog and members live in SQLite's memory VFS. A window owns one Host and releases its catalog and members at shutdown. Reading, subscription, control lookup and fork use the member protocol.

`storage.ThreadSQLite` selects an independent-history environment at an absolute
path in an existing directory. Its fixed file fences incompatible writers; the
matching `.d` directory contains the catalog and private thread databases. One
Host reads thread files through a bounded handle pool. Catalog and existing
thread writes use one rollback-journal transaction. A fork publishes a newly
prepared history at the canonical anchor, not a copy of the live source file.
Neither a fence alone nor an active SQLite main file is an environment backup.
Physical format 17 uses format-12 thread databases. The reading revision and [host work](../architecture/host-work.md) must certify the same leaf before publication. The offline operator accepts format 16 via `prepare-revisions` and rebuilds the ledger from journal facts. The runtime accepts only the new format. The root page presents the opening user message, one process for the turn's intermediate work, and each confirmed final response in journal order. A completed direct exchange with no intermediate work has only the question and answer. The process owns follow-ups, compactions, receipts, interactions and tool sequences across attempts. A record with no turn owner stays at the root. Writers maintain membership, tool counts and bounded display facts. A web fetch heading carries the requested origin and path. Query parameters and redirect details belong to the selected tool. The matching run owns its recorded stop source. For a visible current turn, `ThreadReadingOpening.TurnContent` locates the run's latest non-whitespace assistant text and reports whether any such text has a confirmed final boundary. Opening resolves both facts through indexes maintained with the text, even when the root page ends beyond the turn. The offline operator rebuilds these projections from canonical facts and verifies the converted membership before installation. A committed header reference
locates the latest nonblank preview source on the selected path. Queue source
positions retain journal-wide pending order across active branch changes. A
restoration binds its exact deletion to the latest addition for that input.
Current display windows select bounded receipt metadata in publication order.
Visible sibling pages seek a partial index for the authorized receipt mode.
Control requests and resolutions carry indexed turn, run and group identity.
Goal mutations and branch edges retain the inherited canonical source locations.
Each Goal point carries the effective version and status into the opening header.
At a discontinuity in journal order the writer records ancestor positions one,
two, four and successively twice as many branch crossings away. Depth lookup
seeks the nearest discontinuity and takes the longest applicable jump.
Contiguous appends require no additional row.
Reading tails require a published head and report a missing publication to the caller.
`ThreadReadingOpener.OpenThread` selects the latest root page and display header
in one member read transaction. Its revision is the read publication revision,
in the domain of the thread file. The snapshot includes a scalar usage sample,
counts of queued, restored and pending inputs, and the newest running compaction.
`ThreadReadingControlReader` resolves the Goal or managed model snapshot selected by
that opening. Each read checks the thread scope and branch generation. A Goal also
matches its effective version, status and source. The model reader compares the
current source ID before loading the current and preceding snapshots used for its
change list. Stale selections return a cursor conflict.
`ThreadReadingControlPageReader` pages pending interactions, queued inputs and
restored inputs at that opening's generation and publication revision. Queue
reads follow the current delivery order. A cursor belongs to its authorized
thread and control set. A changed publication requires a fresh opening.
The header contains separate approval and input counts. Cold summaries seek
the newest pending input through a partial index. Tool-call identities and
merged chip and resource references support point reads at a generation and
revision. A second index seeks the last observation of a named target in a turn.
The catalog maintains child membership and a subtree directory of potential
stop targets when members change. Opening reads a child count and one candidate.
Explicit child pages and stop commands resolve the selected members separately.
`ThreadReadingChildCountReader` reads the same stored count for an authorized
parent independently of its timeline and child summaries.
`ObserveReading` registers a single-thread subscription at the opening's live
watermark. Cold registration allocates a subscription. A resident execution
includes its runtime facts at the same watermark as its draft interval and
publishes the positions of uncommitted items as it applies mutations. Opening
freezes those drafts at its actor version. Updates carry draft changes, the
committed leaf and a flag for changes to pending controls. The opening includes
current lifecycle facts, the effective goal, scalar usage and up to four entries
from each nonempty control set, all from the root page transaction. A resident
reader can join an already committed descendant of its execution's leaf using
indexed ancestry and draft membership. When committed order changes, the
subscriber receives the updated bounded draft interval. Both full and bounded
projections carry the committed leaf depth from their read transaction so a
later publication can advance beyond a joined opening even if it skips the
opening leaf. Reading-tail removals carry `draft_disposition`: `published`
for transfer to committed membership, `withdrawn` for removal without transfer.
This applies to individual changes and reordered intervals. A removal conveys
no body or new read authority. Control invalidation is independent.
For indexed committed prose, `ReadItemText` with `Before` and a reading pin
seeks the interval ending at `OffsetBytes`. Each response starts on a UTF-8
boundary and returns its exact starting byte even when the JSON budget shortens
the interval. The next reverse request uses that start as its exclusive end.
Missing control publication is an error. Archived compactions and model sections
have explicit detail readers.
The active history determines
the model-visible context. Execution attempts, retained content blocks and
rebuildable read metadata have distinct ownership. Directory writes wait for
read snapshots before starting a write transaction; the member pool bounds
descriptors independently of how many clients watch a thread. The fork reads
one source snapshot, carries no execution or provider-resume authority, and owns
its selected content independently of subsequent source appends or deletion.
The reading index clusters immediate siblings together. The node page reads
only the requested parent and its visible canonical message sources. Query
entities and turn facts remain separate row types; the index does not store a
message body or a client's disclosure state. Use `ThreadReadingVersion` on text
and activity detail reads to select the committed parent, generation and node
revision. Pinned reads do not hydrate a historical actor window and reject
lost membership instead of reading a live replacement. Message details carry
the owning turn from the same snapshot; locators do not grant attachment access.
Current policy and usage retain canonical source references and numeric totals.
Context lifecycle sources select compactions, their terminal markers and
unresolved-run observations. The host work inbox references the original binding
and settlement. Recovery selects outstanding owned bindings, stop selects eligible
unobserved work on uncancelled turns, and notice admission selects settlements
in binding order. Observing a settled result removes its inbox entry. Both projections advance in the canonical transaction and rebuild
from the selected path after a leaf change. The fixed fence rejects prior
formats. Convert formats 6 through 9 with the offline operator. Do not
start a host between installation steps. Back up the complete stopped layout,
verify file identities and content, and retain the original until acceptance.
The logical schema is 24 and the domain schema is 46. Monolithic formats are
not runtime inputs of this constructor.

## Domain migration

Floret's session-tree domain schema is a permanent v2 -> v3 -> v4 -> v5 -> v6
-> v7 -> v8 -> v9 -> v10 -> v11 -> v12 -> v13 -> v14 -> v15 -> v16 -> v17 -> v18 -> v19 -> v20 -> v21 -> v22 -> v23 -> v24 -> v25 -> v26
-> v27 -> v28 -> v29 -> v30 -> v31 -> v32 -> v33 -> v34 -> v35 -> v36 -> v37 -> v38 -> v39 -> v40 -> v41 -> v42 -> v43 -> v44 -> v45 lineage. Version 45 is current. The v2 -> v3 edge reconstructs the exact
SubAgent admission authority, v3 -> v4 validates and establishes the root
inventory projection, and v4 -> v5 moves lifecycle identity onto canonical
entries and metadata. The v5 -> v6 edge replays any pending recovery frames,
validates the complete authority, and splits the monolithic checkpoint into
thread, entry, artifact, and compact index records. The v6 -> v7 edge fills
exact historical run identity, deletes effect-retry authority, and atomically
fails active turns whose dispatched effect outcome is unknown. It also removes
Effect Attempt entries copied by the released v6 fork implementation only when
the complete fork ancestry, turn, run, request, and terminal state prove that
they are historical source-thread authority. Active, unrelated, or conflicting
records still fail closed. Every edge validates its source authority and the
final current invariant. The v7 -> v8 edge identifies only an Engine-generated
continuation message immediately paired with its exact `context_continue` save
point and classifies it as a control signal. Malformed or ambiguous pairs fail
closed without changing the store. The v8 -> v9 edge removes duplicate
Thread, Turn, and Run identity from context payloads and makes each canonical
entry authoritative. Within one Turn, a post-interaction Run advances from the
latest canonical entry carrying `RunID`; it does not reuse the initial Run.
The migration repairs the released fork mismatch only with exact fork ancestry
and copied-entry evidence. The v10 -> v11 edge preserves existing bytes while
admitting explicit stop provenance and confirmed canceled effect results. Old
records without a stop source stay unchanged. A canceled effect with a result
must refer to the matching canonical canceled tool result and exact execution.
The v11 -> v12 edge preserves historical bytes and admits validated input requests
only on completed tool-result entries with exact execution identity. Older schema
validators reject this new contract. Input interactions and responses reuse the
canonical journal; no host-owned lifecycle table is introduced.

The v12 -> v13 edge preserves existing canonical bytes and admits typed
context-only turns without a user message. Historical `/compact` conversations
remain ordinary turns. A validated compaction installs its summary, lifecycle,
estimate, and independent-turn completion in one domain transaction; the same
installer serves automatic compaction while its ordinary turn remains active.

The v13 -> v14 edge makes explicit `Entry.RunID` on canonical lifecycle markers
the only runtime execution identity. Historical markers missing that field are
repaired only from a validated marker identity or an unambiguous ancestor path
for the same turn. Conflicting metadata, missing ancestry, invalid identities,
and redacted observation values fail closed. Custom observation entries retain
their original content and never advance execution identity. The migration
preserves entry IDs, ordering, timestamps, Raw/RawHash, final-output
references, provider state, and all earlier migration edges; it writes the v14
records within atomic thread-closure publication. Source retirement waits
for complete inventory verification.

The v14 -> v15 edge adds typed thread references and the optional referenced
ThreadID. It validates exact v14 authority, preserves all canonical bytes,
request fingerprints and execution identities, and applies the transform inside
the validated thread closure before atomic publication. v14 rejects new thread-reference shapes, including queued
input; current v15 opens without rewriting records. Derived query metadata stores only canonical source locators and record attributes,
maintained in the same canonical transaction. Migration and explicit preparation
verify their source correspondence. Full-text indexes and term postings are prohibited; frozen
pagination snapshots never persist.

`runtime.Open` returns a Host after bounded source preparation and logical
schema inspection. Domain migration and final invariant verification run in a
Host-owned worker. Migration writes and schema publication remain transactional;
write failure, cancellation, panic, schema drift, corrupt state, and future
versions roll back or fail closed with prior canonical records intact.
Segmented v6–v31 sources prepare thread dependency closures through the permanent
migration chain. Bounded staging yields between transactions; publication of a
complete validated closure is atomic. Foreground requests preempt background
preparation, and usable threads remain available after an unrelated failure.
Source cleanup follows complete root inventory and record verification. Monolithic v2–v5 sources first scan immutable bytes and reserve historical
identities in bounded, resumable transactions. New-thread admission waits for
that identity boundary; the Host and status remain available. Each historical
thread then uses the same independent publication path. A current store opens without rewriting its
canonical records. During v5 migration, the exact
adoption repair accepts a
tool-result Raw value only when its stored hash is valid and replacing JSON's
legacy `\\ufffd` escape produces the exact current projection. Floret validates
the correspondingly repaired legacy root inventory before writing v6 atomically.
Other representation or authority differences remain corrupt. Repeating
startup is idempotent.

This automatic Floret-owned migration is distinct from the explicit legacy
physical conversion package. Normal startup must not inspect, convert,
dual-read, or mutate that external schema. Downstream hosts treat backend
records as opaque.

## Runtime storage behavior

The backend kernel coordinates session-tree, prompt-cache, artifact, and todo
facts under the runtime owner. In-process active execution, drafts,
subscribers, and short-lived deduplication are not durable projections. Facts
that survive restart are committed as affected canonical records; a failed
transaction never replaces the validated in-memory authority.

Terminal turn settlement writes its affected session-tree records and prompt
additions in one transaction. Ordinary mutations do not encode unrelated threads,
diff whole JSON documents, or rewrite full active paths. The v5 recovery journal
exists only in the v5 -> v6 migration reader and is deleted after migration.

Canonical turn reads walk backward from the last validated active member rather
than testing every entry from the leaf. Off-path members never advance that
descendant. Within one frozen read, the current/latest turn shares validated
source work but returns independent values; located entries materialize their
exact bodies once. Branch membership, source integrity and cancellation remain
checked, and no cross-transaction cache or extended finalization deadline is used.

Ordinary session-tree writes stage only changed keys and affected journal indexes.
They validate new canonical entries and their exact thread, turn, and artifact
dependencies, rather than cloning or revalidating unrelated history. The repository
lock isolates staging, the working maps are restored before the backend callback
returns, and successful backend commit installs the staged values once. Failure,
cancellation, and panic preserve both prior memory and durable records. Migration
and explicit verification retain complete domain validation; schema 15
adds thread references while preserving existing canonical history bytes.

Immediately before an ordinary provider dispatch, the backend kernel commits
the current raw segments, toolsets, immutable Turn surface, and request lineage
in one prompt checkpoint. The in-memory prompt authority advances only after
that transaction succeeds. Restart can therefore restore the exact execution
surface and render prefix even when no terminal turn was written; write failure
or cancellation leaves both memory and storage unchanged.

Logical storage version 8 uses `floret.domain.prompt.v2`: an explicit schema
marker, small per-scope counters, and records keyed by prompt scope, category,
and append ordinal. Segments, toolsets, request attempts, and responses retain
their complete values and ordering. A repeated RequestID is a separate attempt,
not an overwrite. The kernel reads the requested scope and overlays only its
uncommitted facts; successful dispatch and turn boundaries clear those pending
facts after commit. Shutdown flushes remaining additions. The legacy global
snapshot decoder lives only in [startup migration](../../internal/storage/prompt_migration.go).

SQLite physical format 5 removes all full-text storage. The transactional
4 -> 5 edge drops search documents and postings while preserving opaque
canonical records byte-for-byte. Earlier 2 -> 3 and 3 -> 4 edges remain solely
as migration steps; no terms are constructed during them. The logical 9 -> 10
upgrade and physical retirement commit during bounded owner setup. The Host
worker removes legacy KV terms and prepares metadata in bounded transactions;
canonical thread publication includes final invariant verification. Failure,
cancellation and panic roll back the active transaction and retain resumable
source authority until complete verification.

The canonical owner uses one metadata-only KV implementation for every backend.
No message-body duplication, token inventory or native search capability is
retained. Published optional SPI indexing types are deprecated for v7 source
compatibility and are never invoked. Explicit authorized text queries match
canonical sources on demand. Metadata browsing reads bodies only for its page.

SQLite physical format 2 supports either a rowid or `WITHOUT ROWID` records
table with the same unique `(namespace, key)` primary key; metadata retains its
original layout. Format 1 advances its physical version marker without copying
opaque records. No extra database or recovery log is introduced. Unknown,
mixed, future, and drifted formats fail closed. Current startup does not rewrite history, and
compaction continues to change only effective model context.

## SQLite space maintenance

Fresh SQLite stores select `auto_vacuum=INCREMENTAL` before creating tables.
`MaintainSQLite` is the only public physical space-reclamation boundary. A host
may call it for an idle file before `runtime.Open`, with explicit file-size,
reclaimable-byte, reclaim-ratio, and retained-free-space thresholds.

Maintenance validates the exact Floret physical schema and SQLite integrity.
An older `auto_vacuum=NONE` file is converted with SQLite's native `VACUUM` only
when sufficient temporary disk space is available. An incremental store uses
`incremental_vacuum`. A database owned by an open Floret runtime, a busy file,
insufficient disk space, or an expired maintenance context is safely skipped
and reported through `SQLiteMaintenanceResult`; corruption and schema drift
remain errors. No record is decoded, copied, or replaced by the host.

## Coordinated maintenance

`runtime.InspectSQLite` opens an existing file read-only and evaluates the same
logical and domain migration code in a transaction-local memory overlay. It
creates no Host, never dispatches providers or tools, and reports whether a
migration would be needed. Migration startup validates canonical state and
source-locator metadata before publication. Current-store startup checks durable
readiness anchors and prepares missing or stale metadata transactionally; it does
not repeat the full inspection audit for already prepared histories. Neither
path builds a full-text index. Optional counted startup work reports real thread
totals. Missing files are reported without
creating them. `ErrStoreTooNew`
retains `ErrUnsupportedSchema` classification for newer logical formats.
Physical checks report `storage.ErrUnsupportedSQLiteFormat`,
`storage.ErrSQLiteTooNew`, and `storage.ErrSQLiteIntegrity`. Driver and operating
system errors retain their original identities, including temporary lock errors.

Physical format conversion contributes to `MigrationRequired`. A transaction-local
inspection overlay merges and sorts each modified namespace once; writes invalidate
that namespace, and subsequent pages reuse the merged records. Phase order stays
`migrating`, then `verifying`; fresh and current stores report only `verifying`.

`storage.BackupSQLite` exclusively creates a destination containing committed
SQLite state, including WAL records. It rejects a live Host, existing destination,
and cancelled context. The caller owns writer exclusion across the complete
multi-store snapshot. Floret never opens another owner's database.
Read-only maintenance removes only sidecars absent before its connection opened;
existing WAL and shared-memory files remain owned by their original writer.

`runtime.Options.DeferExecution` and `Host.Activate` provide one process-local
activation boundary for coordinated startup. Before activation, `View` and
`ImportPendingInputs` can hydrate and migrate without recovery dispatch. Explicit
execution commands return `ErrExecutionDeferred`. Closing an unactivated Host
never activates it. Default Hosts preserve immediate execution behavior.

Member stores publish active-thread membership in the same transaction as the
reading leaf. Registering the execution factory and enabling execution starts
a paged traversal of this catalog. Recovery checks the selected canonical run,
pending interactions and uncertain effects before dispatch. Fork publication
uses the destination's own lifecycle. Closing or suspending the Host stops its
inventory worker. Reading-window subscriptions can operate without a factory.

`Host.PrepareRestore` requires deferred execution and is applied to a staged
snapshot. It settles unfinished turns using canonical cancellation and resolves
outstanding interactions. Queue deletion records retain the original queue input
as the read-only `ThreadView.RestoredInputs` projection. Canonical records mark
restore cancellation with `restored_from_backup=true`; those turns return
`ErrRestoredTurn` on retry. Existing unknown-effect turns retain their non-retryable
classification. No alternate Agent ledger or replacement lifecycle is introduced.
Preparation is idempotent; interrupted multi-thread preparation is retried before
the host application publishes the restored storage set.

Evidence: `runtime/storage_maintenance_test.go`, `runtime/storage_inspection.go`,
`runtime/storage_restore.go`, and `storage/sqlite_snapshot.go`.

The v9 -> v10 edge accepts optional durable user-context snapshots and typed tool
validation feedback. It validates exact v9 source authority, preserves raw
journal payloads and request records, and commits the new namespace and complete
current invariant atomically. Current v10 opens without rewriting bytes; failures,
cancellation, panic, mixed formats, and future versions leave the store unchanged.

Schema 16 appends the automatic 15 -> 16 edge for typed steering request and resolution facts. Historical input and queued facts remain unchanged; pending input is not model history until its application fact.

Schema 16 -> 17 adds managed snapshots and exact compaction baselines. Historical
facts remain byte-identical; prose and queues are not inferred. The current
envelope upgrades in the existing namespace, ensuring older programs fail closed.
See [managed context](../decisions/managed-model-context.md).

The 17 -> 18 edge upgrades the domain envelope atomically for request-fitted
output budgets. Existing canonical entries retain their exact facts; historical
model capabilities and request limits are never inferred.

The 18 -> 19 edge admits typed parent-event receipt and admission entries in the
same journal and envelope namespace. It preserves historical canonical bytes
and every released edge, rejects older writers, and never backfills historical
terminal events. Startup opt-in bootstraps only unresolved direct-child
interactions once. Source facts and receipts commit in one existing domain
transaction. Admission freezes bounded text and a closed event range after tool
pairs; coverage is derived from the journal, including retry, fork and compaction.
There is no durable inbox or separate consumption table. See
[runtime parent events](runtime.md#passive-parent-events).

# Completed-error input migration

Domain schema 20 appends 19 -> 20 in the existing namespace with a new envelope.
Historical schemas still require success for tool-requested input; current writes
accept completed success or error results. Exact v19 validation precedes migration,
which preserves canonical facts and verifies v20 in the startup transaction. Older
writers reject the envelope. All older migration edges remain automatic.

## Returned uncertainty migration

Schema 21 appends 20 -> 21 in the same physical namespace with a new envelope.
It retains every historical edge and canonical fact. Returned uncertainty is an
error ToolResult with explicit effect_outcome; the EffectAttempt remains failed.
No new recovery ledger is created. Older writers reject this envelope. Startup
validates source and current invariants atomically and current restart is read-only.

## Frozen edit context

Logical 23 -> 24 admits optional compaction attempt and dispatch metadata on
existing prompt response records. The exact prior fingerprint is required.
Domain 46 is unchanged. No response is rewritten to infer historical links;
older strict readers must reject the advanced fence before reading new fields.

Domain schema 46 appends 45 -> 46 with logical 22 -> 23 for separate reasoning
counts in new summaries. The transactional manifest update preserves earlier
snapshot bytes. Version 3 context source metadata can reconstruct the original
reasoning inclusion flag from its source.

Domain schema 45 appends 44 -> 45 together with logical 21 -> 22. Only the
manifest and logical fence advance. New final observations preserve reporting
flags and new scalar projections and frozen revisions can retain coverage and
peak measurements. Earlier totals without evidence retain unknown coverage.

Domain schema 44 appends 43 -> 44 without rewriting canonical records. Immutable
message revisions carry a validated frozen context projection so later edits do
not reconstruct discarded historical context. Logical schema 21 fences the new
revision payload from older writers; exact logical v20 stores upgrade the domain
manifest and logical fence atomically. Both migrations preserve all other
canonical bytes, reject fingerprint or source drift, and leave failed upgrades
unchanged.

## Request-bound accounting

Domain schema 24 appends the atomic 23 -> 24 edge and preserves canonical facts.
`TokenEstimate.Characters` / `RequestEstimate.Characters` provide decoded Unicode
code points from the existing prepared-input collector.
[Context reconciliation](../../observation/context_accounting.go) validates the
same-request native input overview and independent visible character distribution.
Character totals and details add exactly; ciphertext, media budgets and protocol
framing never become characters. Historical missing characters stay unavailable.

The additive v7.60 API decision retains published token contracts and deprecates
legacy display breakdown/remainder fields without changing their semantics.
Adapters explicitly supply input presence and scope; only qualified request input
with complete visible coverage calibrates Engine pressure. Older anchors expire
without changing stored bytes. Existing estimate and bounded overflow recovery
remain the sole execution path. No host scanner, durable ledger or online send-time
counting is introduced.

## Canonical output-source migration

Domain schema 25 appends the atomic 24 -> 25 edge. Minimal content/reasoning
source references remain on the original assistant/tool entries. Existing public
item IDs, text, tool facts, execution identity, timestamps and final-response
entry references remain intact. Released implicit adjacency/shared reasoning is
decoded only during migration. Hidden validation-response reasoning receives an
entry-scoped identity without inventing provider request IDs. Mixed batches use
canonical parent relationships, never observation logs or insertion-adjacent
branches. A new envelope rejects old writers in the existing physical namespace.
Current startup is byte-stable; all earlier migration edges remain mandatory.

## Compaction decision evidence migration

Domain schema 26 appends the atomic 25 -> 26 edge. Historical journal payloads
remain unchanged and absent frozen request evidence remains unavailable. The new
envelope rejects older writers; current startup remains byte-stable. Optional
compaction decision facts belong to the canonical lifecycle, never a second
request ledger or host-owned migration.


## Canonical compaction boundary migration

Domain schema 27 appends the atomic 26 -> 27 edge without changing earlier edges.
It validates all checkpoints, including inactive branches and nested Fork copies,
in ancestor order. Canonical message references, unique same-path stored aliases,
and exact released Go JSON/hash identities are the only accepted authority.
Historical counts corroborate identity; they never select a boundary. Fork
reconstruction verifies every copied fact against the released writer before
rewriting a reference. Missing or ambiguous authority fails without mutation.

Only proven boundary references and their Raw/hash representations change. All
other durable facts and unavailable historical decision evidence remain intact.
Migration and current validation precede atomic thread-closure publication;
read-only inspection runs the same parser in its disposable overlay. Repeated
current startup does not rewrite canonical bytes. Runtime accepts canonical
references only and never guesses a replacement tool exchange.

Release adoption gates must continue immutable, checksummed synthetic
released-writer conversations and their Forks through public APIs after restart.
See the [release requirement](../../AGENTS.md#historical-conversation-release-gate).

### Request measurement boundary migration

Domain schema 28 appends the atomic 27 -> 28 edge. It validates schema 27
authority and changes the writer envelope without rewriting canonical messages,
compactions, native usage or absent evidence. Existing input anchors are
revalidated; response-end calibration requires new attempt-bound protocol proof.
Current-schema restart is byte-stable, and old writers reject the new envelope.

### Explicit Goal continuation migration

Domain schema 29 appends the atomic 28 -> 29 edge. Shared current validation
admits a typed Goal continuation with durable requested intent and no user entry;
historical validators retain their released pure-compaction constraints. Migration
preserves every canonical fact and earlier edge, changes the writer envelope in
the existing namespace, and rejects older writers. Invalid source, future schema,
write failure, cancellation and panic roll back the active publication transaction
and preserve retained source records for restart.
Current restart is byte-stable. See [Goal execution](../decisions/thread-goals.md).

## Exact source-locator reads

The canonical metadata store reads one exact key within one thread scope.
Missing keys and scope mismatches return `ErrNotFound`; other failures remain
explicit. All built-in and custom physical backends use the same opaque KV
path. Deprecated optional index interfaces are not consulted.

Query projection continuations retain source locators and lifecycle metadata,
not historical bodies. Transactions update changed metadata and install the
continuation only after commit. Metadata-only query snapshots freeze source
boundaries and load bodies only for the selected page or explicit read. Path
paging follows derived ancestor locators without materializing a complete path.
Canonical integrity verification and explicit large-content reads still have
costs proportional to their inputs; removal of text indexes is not a claim of
constant-time startup or a universal history memory bound.

## Canonical body blocks

The permanent [29 -> 30 migration](../../internal/sessiontree/backend_repo_v30.go)
separates large string fields from entry headers into immutable 16 KiB byte
blocks. [Body records](../../internal/sessiontree/body_records.go) retain SHA-256,
length and same-transaction reference counts. Equal fields and Fork copies share
one body. Removing an owner releases its reference; the final owner deletes all
blocks. The canonical entry raw hash remains unchanged and full reconstruction
must match it. Startup checks every reference, block key, length and hash and
rejects orphans, unsupported fields and corrupt data without mutation.

Body range reads touch only intersecting blocks and return whole UTF-8 runes.
Explicit complete materialization streams and hashes all blocks. These are
internal storage mechanics, not a host authorization or presentation API.
After validation, decoded journals retain body locators instead of the extracted
strings. Requested complete entries hydrate in the caller's backend snapshot
and remain detached from retained journal headers. A process-wide 128 MiB LRU
caches immutable, hash-verified source bytes; oversized bodies bypass it.
Actor residency, other payload fields, actual heap/RSS and complete Flower
interaction budgets still require separate qualification.

## Bounded canonical body access

The optional public runtime.ThreadBodyReader delegates to canonical block
storage, checking a freshly reconstructed threadquery.Scope and current active
path on every read. Entry/field locators and optional SHA-256 are identities,
never authority. Source chunks preserve UTF-8 and CRLF and stay within 16 KiB;
encoded responses remain below 64 KiB. Full-field hashes allow consumers to
verify streaming copy or export after restart. No complete entry or source-cache
population is needed for a chunk. Hosts must separately authorize private tool
arguments and reasoning, as for ThreadQueryReader. This capability is one part
of long-history delivery; it does not qualify bounded presentation or product UI.

# Body-free canonical metadata pages

The internal PathMetadataReader shares PathPage's validated ancestry/cursor
kernel and returns source field hashes and lengths without reading body blocks.
Its Entry is deliberately incomplete: extracted fields and Raw are absent and
must never be used as provider context. The capability is internal substrate,
not a public display window or a 512 KiB presentation guarantee. Metadata may
still contain large structured Activity fields. Tests use a backend that rejects
body reads and verify detached ownership, active-path cursor rejection,
cancellation and restart. See [implementation](../../internal/sessiontree/path_metadata.go)
and [tests](../../internal/sessiontree/path_metadata_test.go).

PathMetadataWindow extends that kernel with chronological before/after/around
selection in at most 256 entries. It uses ancestry lookup to find the selected
interval without walking from the root or slicing a complete Path. A frozen
leaf remains valid during append-only growth, but is rejected if no longer on
the active path. Around selection reuses the same field detachment path. No
cursor registry or long-lived backend transaction is retained. Exact wall-time
and wire facts survive restart; Go monotonic-clock metadata is not durable.

Internal JournalMetadataReader pages immutable physical inventory in at most
256 body-free records, including inactive branches. An exclusive frozen ordinal
boundary survives append and active-leaf movement without holding a database
transaction. Queue and restored-input hydration consume this one inventory;
consumed input payloads are released and explicit restore markers resolve the
latest immutable addition. This inventory is never provider context or a second
transcript. See [inventory regressions](../../internal/sessiontree/journal_metadata_test.go).

The subsequent [30 -> 31 edge](../../internal/sessiontree/backend_repo_v31.go)
extracts typed activity JSON into the same body-block inventory. Both source
and target invariants commit atomically; failed writes, cancellation, panic,
corruption and future formats preserve the original bytes. Current restart does
not rewrite canonical records. [Activity regression](../../internal/sessiontree/activity_body_test.go)
checks exact canonical state, chunk hashes, sharing deletion and rollback.

The optional storage/spi.BoundedRecordReader contract supplies exact record
lengths and byte ranges to the historical snapshot importer. Built-in Memory
and SQLite implement it. Third-party backends remain source-compatible through
Get when they do not implement the capability. Once implemented, range-read
errors fail closed instead of silently selecting an unbounded read.

## Resumable canonical preparation

Domain 32 owns canonical entry locators and immutable body references directly.
Segmented historical sources remain in their original namespace while bounded
staging commits create unpublished records. A source manifest identifies the
exact permanent migration edge and freezes timestamps for synthesized facts.
Publication validates the complete dependency closure and rechecks mutable
metadata in the committing transaction. Only then can runtime operations read
the new journal. Cleanup validates every retained record and the complete root
inventory before removing the source. New and already published threads do not
wait for unrelated history or inherit an unrelated migration failure.

Schema 36 appends the explicit 35-to-36 writer fence for pending Activity
membership. Released indexes without `activity_pending_version` are unprepared;
only tool members contribute to pending Activity counts. The existing bounded
window preparation owner validates canonical sources, stages derived metadata,
and publishes its readiness anchor last. No journal or body is rewritten, no
host repair is permitted, and current ready indexes are not rebuilt on restart.
The [released-writer regression](../../runtime/historical_pending_activity_test.go)
qualifies cold windows, summaries, continuation, Retry and Fork. Write failures,
cancellation and panic leave canonical sources unchanged and resume through the
same preparation owner.

Current-store background preparation checks the existing thread metadata,
journal count, leaf locator and matching query manifest before doing historical
work. Matching anchors establish readiness, not full historical integrity or a
new verification cache entry. Missing/stale query metadata and retained failures
still take the complete validated preparation path. Parent-event recovery
remains independent: it scans child metadata and validates the source closure
before appending missing receipts. No additional durable readiness ledger is
needed. Requested immutable reads and explicit inspection keep their validation.

Query preparation stores source metadata only. Both cleanup and verification
release the backend between pages; a missing manifest hides partial metadata.
Concurrent canonical changes invalidate the candidate before publication. No
text terms, postings, or durable query snapshots are introduced.

Logical storage 15 fences the schema 40 manifest from older runtimes. Schema 39 to 40 preserves immutable history and admits original completed-turn intents without inventing them for historical save points. Exact
logical 11, 12, 13 and 14 stores remain supported; domain admission and logical publication
commit atomically. A future incompatible domain envelope must advance the
logical fence so old runtimes return `ErrStoreTooNew` before decoding it. The
release adoption gates run exact v7.107.9, v7.109.0 and v7.110.0 readers against a current writer and
assert that rejection preserves all canonical records. Host readiness is an
in-process observation of the canonical owner, not another durable lifecycle.
Schema 38 to 39 admits segmented tool text and streaming capture references
without rewriting historical inline artifacts. [Tool output retention](../architecture/tool-output-retention.md)
defines its budgets, integrity, Fork and deletion ownership.
Monolithic v2–v5 sources use the production worker in
[backend_snapshot_prepare.go](../../internal/sessiontree/backend_snapshot_prepare.go).
Parser checkpoints and the metadata-only identity directory resume after restart.
The directory reserves ThreadIDs and origin request keys, including tombstones;
new-thread admission waits until it is complete. Only canonical publication makes
historical journals readable. No source locator is a runtime read authority.

Identity conversion reads root intents once per inventory, and directory writes
are bounded by count and bytes. Completed pages are checked against immutable
source metadata before resuming. Final verification rejects missing, extra or
changed directory records before deleting source bytes. Released recovery frame
checksums, intermediate authority, UTF-8 repair and fallback-title repair retain
their exact semantics. Locator and journal cleanup are separate bounded batches;
the final snapshot removal and source-version reset commit together.

## Bounded canonical maintenance reads

Provider preparation uses disposable source ordinals for the first Turn surface,
first model and conflicting model, latest matching toolset, pressure response,
and matching request/attempt. The source append and contiguous lookup coverage
commit together. Readers decode and validate the exact referenced canonical
records; the Engine retains measurement validation. One execution memoizes its
Turn facts and advances them only after successful request publication.

Released stores without these locators prepare on first demand, at most 16
records or 256 KiB per transaction (one indivisible record may exceed the byte
target). The owner releases its mutex between pages. Failed writes, cancellation
and panic publish neither partial coverage nor canonical changes; restart
resumes the covered prefix. Current prepared stores avoid historical scans.
This trades small metadata writes and one-time preparation for bounded steady
reads. A point read validates its sources, not every unrelated historical record;
explicit inspection keeps its full integrity boundary. Browsing windows do not
depend on these execution lookups. See [regressions](../../internal/storage/prompt_lookup_test.go).

Current-schema media retention scans immutable journals in bounded
transactions, including archived threads, inactive paths, queued attachments,
and turn markers. It streams canonical body and entry checksum verification,
retains only media facts, and does not hold the repository
mutex for a whole-store scan. A final transaction verifies thread metadata,
journal counts and root membership before accepting the inventory. Concurrent
mutation returns a conflict; unpublished migration sources prevent global
retention. Interrupted reads retain their context cancellation classification.

Contiguous active-path windows read exactly the requested ordinal interval,
verify keys, depths and parent links, and retain the locator walker for branched
paths. This changes neither canonical bytes nor the permanent migration lineage.
See [bounded media regressions](../../internal/sessiontree/media_inventory_bounded_test.go)
and [path equivalence](../../internal/sessiontree/backend_linear_page_test.go).
