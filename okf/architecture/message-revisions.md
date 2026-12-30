---
type: architecture
---

# Message Revisions

The optional `runtime.ThreadMessageEditor` owns editing the latest ordinary
user input. Hosts own editor UI, resource authorization and execution grants;
they must not compose Cancel, MoveLeaf and Send or mutate Floret records.

One actor holds a bounded edit transition. Opening/canceling an editor is a host
operation. Submitting with StopActive first settles the exact active turn, then
rechecks source identity and full expected input. Admission writes a
`message_revision` boundary, fresh turn marker and replacement user atomically.
The revision branches before the original turn marker. Historical records remain
unchanged; the previous leaf supports read-only version inspection.

Goal and usage totals are validated snapshots at the revision boundary. Todo
and queue keep their existing canonical owners. Provider context, display,
queries, Retry and Fork consume the selected branch. A canonical revision ID
permits exactly one prompt lineage reset while preserving old request audit.
Superseded compaction and provider state are not reused. Unknown effects block
reexecution; editing never undoes external effects or cancels independent work.

[Host work](host-work.md) uses the same branch boundary. A revision cannot
publish a reading window while the work ledger still points at the old leaf.
Read-only historical projections keep their own time boundary. Moving the
writable leaf cannot reinstate a settled binding or add stop or wake rights.
Check each work ID against the outgoing path and retain relevant cancellation
facts even when several bindings share one execution. If a later input is
edited past a stop for an earlier execution, its revision anchors the stop on
the new path. Stop and wake readers use the same proof. Reading a historical
leaf before the stop still shows the original eligibility.

The member-backed edit path keeps the same storage owner while bounding its
work to the selected source, control barriers after that source, compacted
context sources and discarded presentation/query suffix. It validates the
selected user body and its exact turn-start parent before atomically publishing
the immutable revision and replacement input. The edit branch rewinds derived
membership from that indexed source position; it does not rebuild query or
window projections by traversing historical bodies. Older adapters without the
member indexes retain their established complete-path contract.

The runtime retains the existing actor prefix and replaces only the edited
suffix. Provider preparation uses the normal checkpoint plus retained-tail
projection. Window observers receive bounded suffix changes rather than a full
item-order snapshot. Full-view subscribers keep their existing complete snapshot
contract. See the [edit history performance qualification](../workflows/history-performance.md#message-edit-mutation).

LookupMessageEdit resolves a committed request before host resource preparation.
A disconnected caller can query the same key. Stop and admission are distinct:
an admission failure can leave the old turn stopped. A crash before admission
never auto-submits a draft. Existing runtime recovery owns admitted turns.

Sources: [public contract](../../runtime/thread_message_edit.go),
[revision contract](../../internal/sessiontree/message_revision.go),
[member admission](../../internal/sessiontree/member_message_revision.go),
[runtime qualification](../../runtime/thread_message_edit_test.go).

An open child owned by the discarded turn prevents editing until its own lifecycle closes. Editing never cancels or detaches that child. Goal deletion suppression follows the replacement input, including across Fork. Revision source identity, branch boundary, Goal and usage facts are validated against the immutable previous path.
