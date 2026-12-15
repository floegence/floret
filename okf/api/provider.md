---
type: Public API
title: Provider Package
description: The complete model transport boundary used by every Floret Agent.
resource: /provider
tags: [api, provider, gateway]
timestamp: 2026-07-29T00:00:00Z
---

# Provider

`provider.Gateway` is the only model execution path. It exposes explicit
`Identity`, `Capabilities`, and `Stream(Request)`. The package owns provider
messages, tool calls/results, stream events, usage, sources, opaque state, and
prepared-request contracts.

## Reasoning replay

`Capabilities.ReasoningHistory` is an additive v7.25 API decision for the
Redeven Ollama adapter. `ReasoningHistoryCurrentUser` omits assistant reasoning
before the latest canonical user message from the detached transport projection.
Historical visible answers and complete tool pairs remain present. Tool loops,
reasoning-only output truncation, and retry after that input retain their
reasoning. Ephemeral supplemental answers and compaction summaries do not create
new user boundaries. Pure reasoning messages made empty by this projection are
omitted. The canonical journal, forked history, and prior checkpoints keep the
original reasoning; no schema change or provider-output retry is introduced.

The zero policy and `ReasoningHistoryAll` preserve existing behavior. Unknown
policies fail capability validation. Gateways that require old reasoning keep
the default. Hosts changing policy must reflect it in their state compatibility
identity. Prepared requests estimate and dispatch the same projected payload;
descriptor gateways use the same projection for generic estimates. This prevents
expired tool-availability assumptions in old thinking from anchoring a fresh
request without discarding user-visible facts or disabling current reasoning.

Evidence: [projection and estimation](../../runtime/model_gateway_provider.go),
[boundary tests](../../runtime/reasoning_history_test.go), and
[tool, fork, and restart tests](../../runtime/thread_tool_history_test.go).

Official OpenAI-compatible, DeepSeek Responses, Anthropic Messages, and Google
Interactions adapters implement the same Gateway interface. Credentials, base
URLs, and transport clients belong to adapter construction in the host, never to
`config.AgentConfig` or durable state.

`provider.NewGoogleInteractions` is the native Google Gemini transport. It uses
`POST /v1beta/interactions`, `x-goog-api-key`, `store: false`, and request
`cache_control: {mode: "off"}`. Signed thought steps and native function-call
records are kept in Floret's opaque provider state; Google-side interaction IDs
are not used for continuation. Local function calls retain their native call ID
through `function_result.call_id`, while provider-hosted tools fail explicitly
instead of entering the local runtime. The adapter translates model reasoning
levels to `generation_config.thinking_level` and rejects unsupported budgets or
levels. Attachments are resolved through the host authorization callback only
during preparation. Prompt-cache hints are disabled, and server-only sampling
controls that the Interactions API does not document are not exposed.

The provider identity and native state compatibility key fence endpoint, model,
and account changes. No fallback to OpenAI-compatible Chat Completions occurs.
See the [official Interactions API](https://ai.google.dev/api/interactions) and
[thinking controls](https://ai.google.dev/gemini-api/docs/thinking).

A gateway declaring expanded attachment payloads must also implement
`provider.RequestPreparer`. Missing, malformed, or adapter-incompatible
prepared fragments fail explicitly; runtime never reconstructs a second
provider request.

Tests use `florettest.ScriptedGateway`. Production has no fake response field or
provider-name selection branch.

Provider request context has two invariants. The canonical message lineage is
provider-neutral and append-only for one prompt scope and compaction generation.
Rendered system, tool, and message segments use an independent lineage keyed by
provider, model, adapter revision, and cache namespace. Switching models on a
new Turn keeps the complete canonical path without treating the new envelope as
drift. Switching back reuses that model's earlier raw prefix and renders the
intervening canonical messages as a suffix.

`provider.Request.ReusePolicy` is an additive public API decision for Redeven's
OpenAI transport. The Engine alone decides cache enablement/namespace, native
state permission, and continuation preference. Direct, prepared and JSON paths
preserve it; gateways cannot broaden it. Nil retains existing external-caller
defaults. Supplemental context forbids application reuse and native-state
retention. Canonical queue acceptance, replay and reads resolve the same validated
admission base. Queue-only mutations advance only an exactly matching native
state anchor; no ancestor search, durable schema change or checkpoint rewrite
is introduced.

`provider.State.ReusePolicy` defaults to exact provider-surface reuse. An adapter
may opt into `StateReuseCanonicalHistory` only when it verifies the canonical
prefix before replaying its opaque native history. Tool and permission changes
then preserve that history while changing the actual cache prefix as necessary.
Unknown policies fail explicitly; Floret never parses adapter-private state.

Completed provider state and canonical assistant/tool-call output commit in one
journal transaction before dispatch or the next request. Normal and failed
terminal settlement, immediate/graceful Stop, and restart reanchor the last
committed state without changing its source Run/Turn. A late response cannot
write after Stop. Installed compaction clears state atomically; terminal results
cannot reinstall an older state. Schema 15 and historical record bytes remain
unchanged because the policy is an optional additive field.

Opaque provider state, response IDs, and native continuation metadata never
cross a provider/model or account identity change. Canonical lineage resets,
supplemental secret input and unknown tool effects remain invalidation fences. A smaller target model triggers normal
pre-request compaction only when its own context policy reports pressure.

`provider.NewDeepSeek` owns the stateless DeepSeek Responses transport. The
2026-12-15 review supports `deepseek-flash` (V4.1 Flash 1214, text/image) and
`deepseek-v4-pro` (text only), with `off`/`low`/`high`/`max` reasoning and a
`high` default. Context/output ceilings are 1,048,576/393,216 tokens. Official
legacy Flash aliases retain their exact selected identity and now share Flash
image/reasoning capabilities. Existing Redeven conversations are the identified
consumer; no alias removal is scheduled within v7. Any future removal requires
both supplier retirement and a major-version migration decision.

Floret routes Pro through hosted `web_search` and Flash through the independent Search API. The public
`DeepSeekModelCapabilities` query owns exact-model support. Previously published
explicit hosted-tool input and opaque search-item replay remain valid throughout v7. Hosted observations never dispatch local tools. Canonical-prefix hashes
bind opaque provider input/output items to the projected history. Current
system instructions are rendered from the current request. Exact saved prefix
signatures seal existing assistant boundaries before adjacent fragments merge.
Runtime may group adjacent assistant records into one message; exact saved
signatures identify their internal boundaries without changing the public
projection or discarding native history. Matching is bounded and cancellable.
Retry can follow retained standalone reasoning with a new tool call without
changing earlier signatures or dropping native history. The released v7.107.2
fixture qualifies restart, Fork and confirmed effects in both adoption gates.
Invalid state,
unsupported items, malformed streams, and missing terminal responses fail
explicitly. Runtime clears provider state at its existing lineage boundaries. Turns with
SupplementalContext neither reuse nor persist provider state, preserving the
existing ephemeral-context fence; their next request uses canonical history.

`DeepSeekOptions` is an additive v7 API decision for the identified Redeven
consumer: it supplies the model, endpoint, credentials, HTTP client, state key,
and immutable sampling/output-format controls. The optional
`ResolveAttachment(context.Context, provider.Attachment) ([]byte, error)` field
is an additive v7.9 decision for Redeven's prepared image transport. Model
metadata gates image input independently of provider identity. Resolution stays
under host authorization and runs before estimation; prepared streaming never
resolves again. Opaque replay stores descriptor/digest pairs and verifies
freshly resolved bytes without persisting image payloads. It shares the existing Gateway,
RequestPreparer, Event, and State contracts. No new lifecycle or storage schema
is introduced. The explicit Chat constructor remains available throughout v7.

DeepSeek preparation estimates the exact rendered Responses body with a
conservative offline official V4 tokenizer count plus 10% text headroom and a documented upper bound of 1024
tokens for each image. Image transport URLs are not text tokens. This applies
equally to user images, tool-result images, and resolved history replay; tool
schemas, arguments, and literal data-URL text retain their text cost. Estimation
does not alter the frozen body, fingerprint, or image bytes. Hosts must use the
same prepared request for budget admission and streaming, not estimate an
intermediate host DTO. See the [vision budget contract](https://api-docs.deepseek.com/guides/vision/)
and [budget regression tests](../../provider/deepseek_budget_test.go).

Non-successful DeepSeek HTTP responses are returned as `provider.ProviderHTTPError`
with status, provider code, and a bounded sanitized message. Context-overflow
responses continue to use `provider.ErrContextOverflow`; hosts must use the
typed error for actionable provider diagnostics and must not expose credentials
or raw request bodies.

HTTP 413 preserves both the typed transport status and the established overflow
classification. The runtime translates public overflow errors at its engine
boundary for direct and streamed failures. The existing bounded compaction path
then prepares a new request from canonical context; it does not replay completed
tools, resize images, or change the thread. Image-history regression coverage
requires the newest tool image after compaction and exactly one execution per
original tool call. On a provider overflow, retention uses the latest complete
interaction instead of the ordinary text-token tail window, which cannot bound
image transport bytes. Matching tool calls/results and the latest batch stay
together; supplemental user anchors remain protected. Earlier exchanges enter
the canonical summary, while the journal and host image resources stay intact.
The decision is recorded as `retained_tail_strategy=latest_interaction`. Coverage
includes long earlier observations and mixed-size images rejected by actual
serialized body length, not only short histories or image counts. A protected
anchor or an oversized latest interaction may still prevent recovery; a failed
compaction or repeated overflow remains a failure.

See [the implementation](../../provider/deepseek.go),
[wire tests](../../provider/deepseek_test.go),
[runtime restart test](../../runtime/deepseek_test.go), and
[image overflow recovery tests](../../runtime/deepseek_overflow_test.go), and
[DeepSeek's compatibility contract](https://api-docs.deepseek.com/guides/responses_api/).

Static hosted tools are frozen with `runtime.WithAgentHostedTools`; it is
mutually exclusive with the per-step dynamic tool surface option. Engine
admission and provider requests consume that same immutable Agent surface.
Hosted stream events are authorized only by the exact frozen request's hosted
tool definitions, including restored checkpoints. Unrequested hosted events
fail as provider errors; they never become local tool calls or automatic tool
substitutions.

Web-search observations retain the operation, target URL, query, and find
pattern through sparse completion events. `HostedToolResult.ResultsProvided`
records whether a structured result list was supplied, including an empty list.
The canonical `tools.WebSearchActivityPayload` carries these public facts and
source snippets. Status-only merges preserve facts; an explicit empty result
list clears earlier results. Hosts localize presentation and open safe links;
they must not decode opaque state or infer per-call results from answer citations.

Internal model metadata is generated from a pinned models.dev snapshot with
explicit official protocol corrections. It supplies token limits, cost estimates,
and reasoning capabilities; it does not own user selection or credentials.
The [maintenance workflow](../../scripts/model-catalog/README.md) regenerates
offline and keeps live OpenRouter/Ollama discovery in the host. No v7 public
catalog API or domain schema is added.

Native pressure calibration validates the existing request record's canonical
history prefix, model, prompt scope, execution envelope, rendering revision,
compaction lineage, and estimator identity. It uses the complete estimate delta,
including overhead, independently of transient message IDs. Missing evidence,
changed history, ephemeral input, and negative deltas invalidate calibration.
For an ordinary request crossing the threshold only on a full estimate,
`provider.PreparedInputCounter` may verify complete frozen input at the selected
provider. The bounded check cannot generate output, replace native usage or
change the estimate used for later deltas. Missing evidence preserves pressure.
The tokenizer source and estimation limitations are documented in the
[regeneration guide](../../scripts/deepseek-tokenizer/README.md).

## Model-aware estimation

`provider.EstimateRenderedRequest` accepts a `RenderedRequest` with explicit provider,
model and `RequestFormat`. It counts frozen model input, excludes protocol controls,
and uses official OpenAI vocabularies only for verified model mappings. Unknown
models use an identified multilingual BPE proxy. Actual images are budgeted separately
from transport bytes; opaque files remain conservative. No resource resolution or
network preflight occurs. Custom opaque transports use `RequestFormatJSON` and the
generic estimate method, without claiming final server rendering. Native usage and
canonical-prefix calibration remain the pressure authority. See the
[estimator source and limits](../../scripts/openai-tokenizer/README.md) and
[public implementation](../../provider/request_estimate.go).

Repeated plain-text token counts reuse a bounded in-process cache per vocabulary
(8,192 SHA-256 digests and exact integer counts). It retains no request text,
never caches errors, and does not change tokenization or attribution. Full
`CountParts` attribution still tokenizes the complete ordered spans. Cache
eviction affects only preparation cost; counts and pressure rules are unchanged.

# Ollama Thinking Metadata

`ParseOllamaReasoningCapability` reads the `thinking` object from `/api/show`
without model-name inference. Boolean pairs expose On/Off, true-only is fixed
on, false-only is unsupported, and named efforts expose only exactly declared
standard levels. Unknown names stay provider-managed; they are never mapped to
an unrelated effort. Missing metadata does not imply toggle support. Malformed
metadata is an error. The server default is not persisted as explicit intent.

`OllamaReasoningEffort` validates the selection before producing the compatible
API field. Default is omitted, Off maps to `none`, boolean On uses the documented
`medium` compatibility alias, and named efforts remain exact. It rejects budget
requests and unsupported efforts instead of relying on server fallback.

## Canonical assistant citations

The additive v7.32 decision serves Redeven Flower: `provider.Source.StartIndex`
and `EndIndex` are optional end-exclusive Unicode code-point positions. Gateways
report positions in complete response text, including leading/trailing whitespace.
The Engine collects annotations; the harness commits assistant fragments after
response completion so late annotations do not require journal mutation. Hosted
activity continues through the existing live actor projection while its canonical
observations retain their original ordering.

`runtime.ThreadItem.Sources` is the detached canonical projection. Invalid URLs
are discarded; invalid or cross-fragment ranges become unlocated sources. The
optional message field preserves historical raw/hash bytes and schema 15. No host
collector, second citation store or provider-state rewrite is required. See the
[range owner](../../internal/citation/source.go) and
[restart/fork tests](../../runtime/thread_citations_test.go).

## Temporary failures

`RetryAdvice`, `RetryAdviser`, `WithRetryAdvice` and `HTTPRetryAdvice` carry
structured error classes and response-time server deadlines while preserving
errors.Is/errors.As causes. Unknown errors stay terminal. Gateways disable SDK
retries; the [Engine recovery owner](../decisions/provider-retry.md) applies one
budget across HTTP and stream failures. `PreparedRequestReplay.PrepareRetry`
returns a fresh single-use handle from retained immutable rendering, including
after the previous handle closes. It must never reread mutable attachments.
`HostedToolDefinition.ReplaySafe` defaults false and requires verified safe
repetition of provider-native capabilities.

## Request deadline diagnostics

`provider.RequestTimeoutError` exposes `RequestTimeoutDetails` and matches
`ErrRequestTimeout` plus `context.DeadlineExceeded`. The runtime authors stage,
chronological timestamps and logical/physical attempt identity; provider text is
never parsed into this contract. Hosts configure the Agent's
`ProviderRequestTimeoutPolicy`, pass cancellation into transport opening and
reading, and leave automatic recovery to Floret.


## Prepared content distribution

The additive v7.47 API decision serves Redeven Flower. `TokenEstimate.Breakdown`
is produced by the same frozen-request extraction and vocabulary count as the safety
budget. `Message.Attribution` carries optional typed model-context/compaction source
spans; renderers map them to `RenderedRequest.Attribution` JSON Pointer paths.
These fields are observation metadata, excluded from model payloads. UTF-8 spans
partition decoded text; token ownership uses the first byte and never retokenizes
sources. Missing sources remain unattributed. Invalid optional maps suppress only
that distribution and emit the bounded `attribution_mismatch` diagnostic.

`ContextBreakdown.Tokenizer` identifies the actual vocabulary, independently of the
wire protocol and configured provider instance identity. `Quality=token_estimate`
allows approximate token amounts only with complete known text coverage;
`relative_weight` and the empty historical quality allow shares only, including
accessible labels and tooltips. `FramingTokens` is protocol markup, not native-usage
reconciliation. Display shares use the content-weight total, never scaled native
usage. Safety margins/media bounds remain in budgets. No new durable store or
lifecycle is introduced; the existing request identity, history and source-version
calibration invalidation continue to apply.

See [qualification evidence](../../scripts/context-qualification/REPORT.md) and
[unified counter](../../internal/requestestimate/content.go).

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

The additive v7.58 API decision exposes `provider.RetryAdviceForError`
for Redeven transport boundaries. It shares Engine classification, recognizes
ordinary and wrapped EOF, and preserves the outermost explicit advice including
empty advice, Forbidden and absolute NotBefore. It never schedules retries;
non-provider failures retain their permanent origin override. No schema changes.


## Opaque reasoning budget correction

Rendered estimate v5 removes ciphertext byte lengths from token pressure while
retaining the v4 breakdown contract. OpenAI encrypted reasoning and Anthropic
redacted thinking remain replayable, diagnostics retain `OpaqueBytes`, and
attribution stays partial. This is unknown hidden input, not a measured zero.
Unknown content keeps its separate conservative bound; typed media, visible
reasoning, framing and safety margins retain their existing budgets.

The estimate source change expires older calibration anchors without rewriting
history. Provider-execution usage alone does not prove exact window occupancy.
The existing Engine threshold solver and bounded provider-overflow compaction
remain the sole pressure and recovery path. No schema or public shape changes.

## Ordered output parts

The additive output-source API exposes optional `Event.OutputPart` with native
`ItemID`, `OutputIndex` and `ContentIndex`. Item IDs and positions must stay stable
within one stream, indices must be nonnegative, and a part cannot change channel.
Gateways that omit the descriptor remain supported. The Engine alone normalizes
fragments and assigns source identities from exact Run/attempt/part identity.
DeepSeek forwards its SSE item positions and terminal suffixes to the same part.
Adapter bridges copy the descriptor without generating identities or sorting.

The Engine passes its ordered collection to the Harness provider-context commit.
Shared reasoning is a separate canonical fragment, never copied onto every call.
Call-specific reasoning retains its own source. Chat Completions combines adjacent
canonical assistant fragments only at its protocol rendering boundary.
See [the output-source decision](../decisions/output-sources.md).

## Tool schema rendering order

Local tool input schemas render root properties in their existing `required` array
order, followed by remaining properties alphabetically. `tools.InputPropertyOrder`
is the single ordering rule; it does not mutate schemas or constrain model argument
order. `StrictObject` retains its existing alphabetically sorted required array.
Hosts that need a declaration order can supply that array directly.

Custom transports call `provider.OrderToolSchemas` after their final protocol encoding,
before estimation, fingerprinting and request freezing. It covers Chat Completions,
Responses (including namespace functions), Anthropic Messages and generic model-input
JSON. Hosted tools, nested schemas, historical messages and argument strings retain
their content. Invalid ordering declarations fail explicitly. Official adapters use
the same renderer for final requests and raw tool segments. Network retries preserve
frozen bytes; output-budget refits retain tool declarations.

The internal tool-schema rendering revision advances render lineage through the
existing provider-surface boundary. It stops old exact-envelope continuation reuse
without changing provider identity, canonical history, valid native history, cache
namespaces or domain schema 29. Historical rendered facts remain immutable.

### Native measured prefixes

The Engine evaluates each complete frozen next request once. Projected input is
qualified native input (or native input plus normalized output at a committed
response boundary) plus an estimate of only the subsequent frozen protocol input.
For any gateway, a single native input count can instead establish an approximate historical reference. Without a frozen prefix the Engine adds the change in comparable full request estimates; without comparable history it uses the complete estimate. Explicit zero is valid; output-only, unknown input, aggregate and failed samples are not input references.
The automatic threshold stays min(90% of the window, request safe limit); output
reservation semantics and the bounded overflow recovery are unchanged.

Gateways may implement provider.PreparedRequestMeasurement and attach
provider.RequestMeasurement to native Usage. Evidence binds the exact attempt,
account/execution identity, full frozen input and successful terminal response.
The provider.RenderedMeasurementPrefix and RenderedMeasurementSuffix helpers hash
ordered protocol items and the fixed input surface without retaining content.
Suffix estimation uses Floret's estimator; adapters do not calculate pressure.
Neither method may read attachments, refresh context, authorize tools or count
through the network. Output refits and retries preserve the frozen input.

Official DeepSeek stateless Responses binds transparent input to the endpoint,
credential, model and actual attempt. Only a complete response with consistent
native totals qualifies; hosted execution and opaque input provide no such
proof. The input count includes cached tokens once. Later output is estimated
only when replayed in the new suffix, not added from the billing total.

InputTokenScope retains its protocol meaning: provider_execution alone never proves exact input coverage. Missing attribution does not discard the input count.
`provider.ExecutionInputBoundary` explicitly identifies a single comparable
terminal execution, not complete-input proof. Bind its frozen input, attempt and
response ID; do not issue it for truncation, hidden continuation, aggregate or
hosted execution. The Engine keeps the native observation and projects from it
with approximate confidence only across a matching frozen prefix. A committed
response-end match budgets replayed native output once, including reasoning.
Without a matching native output boundary, new opaque items keep the projection approximate; their ciphertext length is not a token estimate. The known history and estimated visible suffix still count. Model, account/connection, tool/system surface, estimator, canonical
history and compaction lineage must match. Native cache buckets are counted once;
OutputTokensReported distinguishes explicit zero, and OutputIncludesReasoning
prevents duplicate output counting. Aggregated or failed attempts cannot establish
a response boundary. Input plus output is a conservative projection, not measured
current occupancy, because some generated tokens may not be replayed.

Automatic pressure is evaluated only after context collection and freezing.
Responses update measurements without scheduling a second compaction path.
Manual and overflow compaction retain the same bounded generate/validate/install
lifecycle. A safe soft-threshold no-op permits sending and is suppressed only for
the same frozen input and budget; hard-limit failures never dispatch. Successful
installation clears old measurement and continuation. Existing decision evidence
retains selected boundary and invalidation reason without a second ledger.

Domain schema 27 -> 28 fences these semantics. It validates canonical authority
without rewriting historical messages, usage, summaries or missing evidence.
Historical input anchors remain eligible under their original transparent-input
contract; new response boundaries require new evidence. Invalid calibration falls
back to estimation and cannot prevent historical thread opening.

Optional TransportObservation events describe protocol progress and a machine-code
reason or next transport. They do not represent model output or retry permission.
PreparedRequestReplay keeps immutable input while a fresh measurement prefix may
bind a changed transport; Engine retries use the new handle's prefix.

## Model image and byte preparation

The additive model-image API decision serves every Redeven image input through
`PrepareModelImage`, `ModelImageOptions` and `ModelImage`. It adds explicit
longest-side resizing, JPEG recompression, bounded PNG/JPEG/GIF/WebP decoding,
EXIF orientation and alpha preservation without changing `PrepareImage`.
Animations remain byte-identical within bounds; oversized animations fail
explicitly. Source dimensions, orientation, identity and model dimensions let
the host maintain truthful coordinate mapping. Hosts own defaults, authorization
and capability checks. Transform originals once per prepared request; reuse
frozen bytes for transport retries. No storage or domain schema is added.


The additive v7.82 API decision serves Redeven's screenshot adapter through
`PrepareImage`, `ImagePreparationOptions`, `PreparedImage`,
`CheckRequestBytes` and `RequestByteLimitError`. Hosts authorize and resolve
original bytes first, then opt into transient encoding before token estimation
and request freezing. PNG/JPEG decoding is bounded by source bytes and pixel
count. JPEG quality zero preserves bytes; opaque PNGs may use a smaller standard
Go JPEG (4:2:0) candidate. Transparency, dimensions and originals are preserved.
No resize, guessed coordinate mapping, persistent derivative cache, or schema
migration is introduced. Explicit original reads stay a host policy decision.

Exact UTF-8 JSON bytes, including base64 and framing, have an independent host
limit. Zero disables it; negatives fail. DeepSeek applies its optional
`MaxRequestBytes` at render, output refit and dispatch. The typed error carries
only actual/limit counts and unwraps to the existing overflow sentinel.
Preparation rejection invokes the same bounded compaction path as transport
rejection. Summary batching weights source media by base64 size, permits one
atomic image for actual preparation to assess, halves failed batches, and stops
if the cursor cannot shrink. No image is skipped or replayed as a tool action.
The final complete call/result is never split to manufacture a cut point.
On overflow, a final complete visual exchange can be summarized in full through
ordered batches; protected supplemental anchors remain unmodified.

Evidence: [image preparation](../../provider/image_preparation.go),
[exact request limits](../../provider/request_bytes.go),
[summary coverage](../../internal/engine/compaction/media_budget_test.go), and
[minimal exchange regression](../../internal/session/compaction/minimal_exchange_test.go).

## Moonshot Kimi K3.1 catalog

The 2026-10-24 review adds `kimi-k3.1-pro` and `kimi-k3.1-pro-highspeed` through
`NewOpenAICompatible` with the explicit `moonshot` provider identity. The reviewed
K3 reasoning wire shape selects `max_completion_tokens`; Off, medium and manual
thinking budgets are rejected. Hosts supply low/high/max capability declarations,
with max as the default. Canonical reasoning and complete tool exchanges replay
through the existing public message boundary. The catalog records text/image
modalities and 1,048,576-token context/output ceilings; descriptor-only public
adapters do not resolve images themselves. Hosted search is not added.

Provider-scoped snapshot provenance leaves unrelated inventories and review dates
unchanged. Upstream transport and catalog qualification precede downstream adoption
of the published module; host credentials, subscriptions and model choices remain
host-owned. See [catalog maintenance](../../scripts/model-catalog/README.md),
[public gateway regression](../../provider/moonshot_test.go) and
[the official guide](https://platform.kimi.com/docs/guide/kimi-k3-1-pro-quickstart).

## Temporary image references and independent byte capacity

The identified Redeven consumer opts into the additive `DeepSeekImageFiles`
owner through `DeepSeekOptions.ImageFiles`. Endpoint and credential identity
scope a bounded, expiring memory cache. A new preparation resolves authorized
original bytes even on a cache hit; opaque history retains source descriptors
and hashes, never temporary file IDs. Explicit retention prevents permanent
uploads. Every image occurrence remains in order and contributes visual tokens.
The default nil owner preserves existing inline behavior and accepted inputs.

Exact file media limits are validated before upload. Quota, invalid media and
upload cancellation are not token overflow. Explicit `file_not_found` and
`file_expired` response codes invalidate only rejected file IDs and expose
`RequestPreparationError`; Engine permits one new preparation before failing.
Frozen transport replay remains byte-identical and never resolves attachments.

`CompactionCapacity` is the public product-neutral decision evidence: host byte
limits carry exact counts and a preparation stage; HTTP 413 carries a response
stage and no fabricated counts. Existing overflow error classifications remain
available. Schema 33 fences old writers with a new manifest envelope without
rewriting existing v32 records. Current-store inspection and bounded runtime startup share the metadata-only
32 to 33 edge; released historical inspection helpers retain their source format.

Evidence: [file transport tests](../../provider/deepseek_files_test.go),
[engine capacity regression](../../internal/engine/capacity_regression_test.go),
[metadata migration](../../internal/sessiontree/backend_repo_v33_test.go).

## Native Responses history ownership

Prefix verification consumes normalized items in order. Published split-assistant bindings and current canonical bindings each retain their exact JSON-array fingerprint. The transient hash state belongs to one preparation; it is neither persisted nor reused across requests.

The additive ResponsesOutput and ResponsesOutputError API moves completed-item
reconciliation from Redeven into Floret. Add validates repeated done events
strictly; Complete retains completed reasoning ciphertext, filling absent, null
or empty ciphertext from a matching terminal item. Different nonempty ciphertext
is not a semantic conflict. This chooses an opaque source, not plaintext
equivalence. Changed non-opaque fields, missing identity, incomplete
snapshots and output over 8 MiB fail. Omitted snapshots retain ordered done
events. Defensive copies and nonmutating completion preserve stream evidence.
Errors expose known field names only; unknown names collapse to other. Redeven
maps these facts into its existing durable failure details. See
[reconciliation tests](../../provider/responses_output_test.go).

Completed hosted search records also remain authoritative when only valid
search action.sources differ in the terminal snapshot. Source additions,
reordering, removal and omission never rewrite the done record. Matching IDs,
completed status, operation fields and all other fields remain strict; unknown
source shapes cannot use this exception. Equal native items retain their existing
admission contract. The source contract accepts URL records with optional string
titles; malformed changed lists fail. This preserves one record for native
history and host Activity, without executing tools or merging observations.

ResponsesOutput.CompleteWithDiagnostics is an additive API; Complete delegates
to it without changing its signature. ResponsesOutputError.Detail carries the
same bounded facts for rejected differences: allowlisted nested paths, item type,
index, comparison boundary and optional source counts. Accepted source changes
report the selected done authority. No provider values or unknown field names
enter diagnostics. terminal_snapshot names the comparison boundary, not a claim
that the provider reported success; terminal status remains adapter-owned.

Reference review for hosted search: pi 9ee7586a95f5e653ae279c3b8f20938faf3639a1
provides done-event lifecycle/reasoning precedent but no matching hosted search
slot in its generic Responses parser. OpenCode
67139d6827af3a337c80472c33f9cb7c6c2ce500 preserves hosted output_item.done as the
native tool result and history record; terminal handling does not merge sources.
Floret retains stricter operation conflict checks. Source selection does not
change message annotations: answer citations remain independently preserved.

Reference review on 2026-11-02: pi commit 3cec8e2b66fa explicitly tests preserving
output_item.done ciphertext and terminal backfill when it is absent (packages/ai/
test/azure-openai-responses-reasoning-replay.test.ts). OpenCode commit ef6dd07aab80
retains completed reasoning metadata; its terminal recovery handles unfinished
tools/compaction, not replacing completed reasoning (packages/ai/src/protocols/
open-responses.ts). These sources support completed-item precedence, not global
JSON equality or an assumption of deterministic encrypted bytes. Floret additionally
keeps strict non-opaque conflicts and raw-byte/state limits required by its hosts.


The additive ResponsesHistoryOptions, PrepareResponsesHistory and immutable
ResponsesHistory API own native Responses history for Redeven's API-key and
ChatGPT adapters. Adapters map SDK items and canonical visible projections;
Floret validates records and owns the opaque native_output state envelope.
This API decision does not change the session-tree schema or rewrite history.

Input returns complete history for preparation and estimation. Continuation
returns a validated response ID with only its subsequent canonical input, used
only when endpoint support and Engine policy permit. No network retry or tool
execution occurs. Commit accepts confirmed terminal output, including exact
snapshots from length truncation, published atomically with its visible
projection. Adapters validate terminal evidence; interrupted or failed streams
never commit. Engine finish disposition decides canonical publication.
Supplemental input forbids retained state; model and
account isolation remain Gateway/Engine boundaries.

The published ChatGPT state format remains readable throughout v7. Changed
canonical prefixes prune stale suffixes; visible-output drift under a matching
prefix fails closed. Unknown items or record fields, overlapping records and
history beyond 8 MiB fail explicitly. Search, encrypted reasoning and function
output retain original fields. See [implementation](../../provider/responses_history.go)
and [boundary tests](../../provider/responses_history_test.go).

## Aggregate image capacity recovery

Redeven is the identified consumer of the additive optional
MediaLimitError.RequestCapacityLimit method and CompactionCapacity image-count
fields. Valid count and total_bytes failures expose image_count and image_bytes;
per-image failures remain independent and terminal. Existing errors.Is/errors.As
contracts remain unchanged. Engine preparation, response recovery and summary
batching share the same classifier. No token usage is fabricated.

Recovery uses existing protected cuts and validates the complete replacement
before installation. Older user images enter the summary exactly once rather
than being reintroduced by the recent-user budget; the current user and complete
tool boundaries remain protected. Summary overflow shrinks the same unconsumed
batch, and indivisible failures terminate. Original canonical records survive.
Schema 33 to 34 appends a metadata-only fence for the new observation fields.

Evidence: [capacity recovery](../../internal/engine/capacity_regression_test.go),
[ordered batching](../../internal/engine/compaction/media_budget_test.go),
[protected inputs](../../internal/session/compaction/minimal_exchange_test.go),
[migration rollback](../../internal/sessiontree/backend_repo_v34_test.go).

## Anthropic native Messages transport

Floret owns Anthropic request preparation, SSE decoding, explicit prompt-cache
breakpoints, native output history, and request-bound usage. Redeven is the
identified consumer of the additive AnthropicOptions attachment resolver,
request-byte limit, temperature and top-p fields. AnthropicAttachment represents
one authorized image, document or textual manifest; resolvers run once per
logical preparation. Replay and output refitting retain frozen input. The final
wire bytes own estimation and fingerprints; request-byte errors preserve the
public RequestByteLimitError and ErrContextOverflow classifications.

Effective RequestReusePolicy enables five-minute ephemeral markers on the last
local tool, system block and legal message tail. One prior input breakpoint is
retained only when native state proves it was submitted with caching enabled.
At most four markers are emitted. Cache disable removes markers independently
of native-history permission; supplemental secrets disable both. Neither model
names nor endpoint brands select special handling.

Completed native blocks, including signatures, redacted thinking and citations,
are bound to canonical prefix/output fingerprints in the existing opaque State.
The adapter owns no storage. AgentHarness commits state and canonical output
atomically; restart retains committed native history. Fork, retry and compaction
keep their existing isolation boundaries; a fork retains canonical facts and
clears source continuation state.
Malformed state fails even beyond a pruned suffix. Adjacent assistant length
continuations retain their original ordered native blocks. Legacy unsigned
reasoning remains in canonical history but is not sent as fabricated thinking or
visible answer text. Existing published histories require no schema rewrite.

Messages usage retains cache partitions and explicit zero values. Complete
input evidence requires a terminal response, response identity, all input/cache
fields, and no hosted execution or signed/encrypted input that the service may
transform. Thinking output cannot certify a response-end anchor. Unqualified
usage remains billing evidence; context budgeting uses its existing conservative
estimate path. Failed streams retain reported usage without publishing state or
measurement. Protocol retries remain Engine-owned.

Evidence: [public wire tests](../../provider/anthropic_protocol_test.go),
[native history and bridge tests](../../internal/provider/adapters/anthropic_history_test.go),
and [runtime restart/fork/length test](../../runtime/anthropic_history_test.go).

## Responses assistant binding

ResponsesHistory.CommitAssistant is the authoritative binding path for runtime
Responses adapters. It binds the complete emitted assistant text followed by
ordered canonical function calls, matching runtimeModelMessages grouping. Hosts
pass text and SDK-mapped calls, not presentation-fragment message lists. The
native output remains unchanged, including phases, encrypted reasoning, searches
and call identity. Commit remains supported for exact caller-owned projections.

Redeven v7.92.2–v7.98.0-era writers are the identified consumer of the published
split-assistant binding reader. PrepareResponsesHistory accepts regrouping only
at the exact saved prefix: adjacent plain assistant strings may concatenate with
identical role/type shape and unchanged following calls. Native message bytes
may prove spacing removed by those writers' per-fragment trimming; content/order
changes, phases, unknown fields, arrays and tool changes remain strict. Proven
old coordinates rebase into the prepared result; saved input state is immutable.
The next successful Commit publishes the corrected coordinates atomically with
canonical output. This reader remains throughout v7; removal requires a
future-major migration of every affected native-output record. No conversation
reset, heuristic search, additional transport retry or tool execution occurs.

ResponsesHistoryError is an additive public API for safe preparation/commit
failures. It supplies a fixed reason code, optional zero-based record/canonical
positions, item counts and known field names, never text or native values. Hosts
must distinguish pre-network local history failures from transport rejection.
The API preserves existing error meaning and does not grant retry advice.

## Original failure evidence

The additive v7.101 API decision exposes `FailureDetails`, `WithFailureDetails`,
and `FailureDetailsForError` for downstream hosts including Redeven. The provider
adapter owns received error evidence; hosts own authorized display and a
separate sanitized logging/presentation projection. Preserve complete error
messages, hidden wrapped cause texts, status, identifiers and failed HTTP/SSE
bytes. JSON base64 retains binary bodies. Partial reads retain received bytes
and explicitly mark incompleteness. No request headers or prompts are collected.
Evidence is untrusted literal data, never instructions or retry policy. The
wrapper preserves `errors.Is`/`errors.As` and explicit retry advice.

The versioned error envelope survives existing canonical failure storage without
a schema change. Historical errors without original evidence remain readable;
missing evidence is not fabricated. Strict decoding rejects malformed envelopes.
DeepSeek failed/error events retain their returned reason; local decode,
validation and missing-terminal failures retain their actual cause. Existing
HTTP overflow and stream retry classification remain authoritative. Tests cover
large, multiline and binary evidence, partial reads, typed causes, retry advice,
and persisted failure after restart.

## Compatible gateway inventories

`provider.ParseOpenAIModelMetadata` parses one inventory object without network
access, model-family inference, routing or selection. ID-only objects remain
valid. Zero limits and nil facts are unknown. `context_window`/`context_length`
must agree; `max_input_tokens` stays independent. Explicit input modalities,
`tool_call`/`supported_parameters` and effort declarations are validated before
publication. A reasoning boolean alone never invents controls.
Inventory parsing compares the recognized efforts in both declaration formats.
Unknown names are omitted, not mapped to a different effort. A nonempty list of
only unknown names still declares effort support with no selectable levels, so
hosts can distinguish it from missing metadata. Malformed, duplicate and
contradictory declarations remain errors. `config.ReasoningLevelUltra` and
`config.ReasoningLevelPersistent` require explicit model support. The generic
OpenAI chat transport sends the declared selection unchanged. Hosts own endpoint
discovery, reviewed-default merging, user overrides, and display of unknown capabilities.
