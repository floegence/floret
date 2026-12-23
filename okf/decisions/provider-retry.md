---
type: decision
---

# Provider request recovery

The Engine owns temporary model failure recovery through one bounded in-memory
retry loop, also used by compaction batches and automatic titles. Hosts classify
protocol facts and render [runtime progress](../api/runtime.md); they must disable
SDK retries and must not simulate recovery with canonical manual Retry.

Each logical request keeps its Step, ThreadID, TurnID, RunID, PromptScopeID and
LogicalRequestID. Physical attempts have new AttemptID/Epoch values, admission,
request observations and resource cleanup. Backoff holds no admission slot or
storage transaction. Confirmed local tools are outside this retry boundary.

Defaults allow four extra attempts (at most three timeout retries), jittered
2/4/8/10-second delays and a five-minute window beginning at the first failure.
An absolute server deadline is never shortened. Server waits over one minute,
authentication, billing, contract, unknown-effect and unclassified errors end
recovery. Parent cancellation and deadlines interrupt requests and waits.

The exact `server_is_overloaded` code on a failed HTTP 200 stream uses the
existing transient retry budget. Confirmed tools stay outside the retry loop.
The exact protocol code `basispoints_tool_arguments_stalled` is a stream
interruption even when transported with HTTP 200. It enters this existing loop;
the Engine never infers retry permission from whitespace, error prose or a code
prefix. Permanent HTTP statuses and explicit server prohibitions still win.
Incomplete streamed arguments cannot dispatch a local tool. The host retains
the sanitized original error for diagnostics and historical failure readback.

The Engine status owns the execution outcome. A Provider request timeout or
recovery-window deadline remains a Provider failure while its execution context
is active, even when the error chain matches a context sentinel. The Harness
maps that typed outcome once; runtime presentation and cancellation diagnostics
must not reclassify it from the error text or chain. Before Engine execution,
preparation cancellation requires the actual execution context to be canceled.
Persistence settlement uses its own bounded context and reports storage failure
without replacing it with user cancellation. Unknown effects remain terminal
failures, and a committed terminal always retains authority.

Failed streaming drafts are retired immediately when recovery is scheduled.
The canonical projection and current view reject late events from that attempt;
committed conversation and confirmed tools remain. Exhaustion retains only the
last incomplete attempt under the failed turn. Retry counters and deadlines are
live memory, never a durable retry queue or separate lifecycle.

[Provider contracts](../api/provider.md) carry typed advice and optional frozen
prepared-request replay. Hosted tools require explicit ReplaySafe permission.
Schema 17 and its complete migration lineage are unchanged.

One [physical request owner](/internal/providerattempt/attempt.go) bounds opening
and reading for ordinary, compaction and title requests. The public Agent policy
uses first-output, output-idle, hosted-tool and absolute deadlines. Semantic
progress alone renews the idle deadline; duplicate lifecycle events, empty
fragments and usage never renew it. Hosted completion restores the ordinary idle
phase. Timers and transport resources close at the attempt boundary, including
synchronous opening failures.

Typed timeout details are optional canonical terminal annotations for Provider
failures, retained through restart. They do not control lifecycle. Recovery-window
exhaustion preserves the originating failure evidence, while independent contract
and storage errors retain priority. Actual execution cancellation remains the
only Stop authority. Compaction generation, validation, installation diagnostics
and its enclosing execution use that same context-based cancellation decision.
A timeout exhausted inside an active execution remains a failed compaction and
retains its typed terminal annotation after restart; another explicit compaction
can use the unchanged canonical history. No persistent retry queue or new schema
is introduced.

The additive v7.58 API decision exposes `provider.RetryAdviceForError`
for Redeven transport boundaries. It shares Engine classification, recognizes
ordinary and wrapped EOF, and preserves the outermost explicit advice including
empty advice, Forbidden and absolute NotBefore. It never schedules retries;
non-provider failures retain their permanent origin override. No schema changes.

The additive v7.73 API decision exposes optional typed transport observations
through provider streams, Engine events and ThreadRunProgress. The Engine binds
request identities. Observations are non-semantic and process-local; retry waits
retain the switch hint, stale attempts and auxiliary runs cannot replace primary
progress, and terminal settlement clears it. Gateways retain transport policy.
Retry preparation refreshes the measurement prefix from its new prepared handle
without changing frozen input or estimates. Mismatched native evidence cannot
qualify an exact pressure anchor. No durable schema or recovery queue is added.
