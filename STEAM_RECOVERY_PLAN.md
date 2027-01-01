# Steam financial recovery implementation plan

2026-12-31 · Based on [the handoff](STEAM_RECOVERY_HANDOFF.md) at `57e5807`

The first milestone is a tested decision for every poll. A destination at 80 with complete
pending batches from 80 to 90 should allow collection from 90. Remove a required fragment
and the same poll should start at 80 and require coverage through 90. Use the existing
financial ingestion batch for both paths.

## 1. Prove the decision with local evidence

Start with table-driven tests in [the Steam adapter](crates/meridian-platform/src/steam/adapter.rs)
and [store database tests](crates/meridian-store/src/database_tests/). Introduce the handoff's
internal `FinancialIngestionPlan` and a read-only Steam store query for coverage. Keep the
existing poll behavior until the durable hold and replacement can ship together.

| Observation | Expected decision |
| --- | --- |
| Verified destination equals or leads local progress | Continue at the destination. Reconcile obsolete pending work before dispatch. |
| Destination 80, local 90, complete 80 → 85 → 90 | Continue at 90. Dispatch starts at 80. |
| Missing batch or fragment, or destination inside a batch | Recollect from the destination through at least 90. |
| Prior acknowledgement 100, restored destination 80, local 110 | Recollect from 80 through 110 even with retained acknowledged payloads. |
| Confirmed absence | Use zero as the starting position. Check existing coverage and treat prior acknowledgement as a regression. |
| Unavailable | Use established safe progress. Resume a persisted repair from its saved start. Retry later if the start is unknown. |
| Invalid response or incompatible scope | Fail before discovery. |

Check unresolved reconciliation first. Compute the required end from the highest applicable
local, acknowledged, outstanding and previously required progress. Keep an unknown checkpoint
distinct from verified absence. Test full unsigned precision and compare parsed values in Rust.
The [local query](crates/meridian-store/src/ingest/steam/queries.rs) selects the latest successful
collection by insertion order. A watermark row alone proves no delivery coverage.

Use real V1 envelopes from the existing writer. Validate successful closed source batches,
registration, scope, UUIDs, unique message identities, matching ranges, complete sequences
and complete application-date fragments. Reject ambiguous chains and mixed dispositions.
Include an advance with zero operations. Distinguish a missing payload from a database read
failure, which must abort the poll.

In [financial ingestion tests](crates/meridian-platform/tests/financial_ingestion.rs),
`poll_uses_the_greatest_committed_watermark_without_advancing_it` seeds progress through 10
without messages. Split it into a missing-coverage case starting at 8 and a complete-chain
case starting at 10. Preserve the checks for open batches, offline reopen and destination
lead. Update regression tests to assert durable repair and stale-reply protection.

## 2. Persist the decision and fence competing polls

Before enabling repair, agree on a stable scope comprising studio, Steam partner, financial
dataset, view-grant setting and sorted resolved AppIDs. Bind it to the destination checkpoint
and each batch, including empty advances. Keep Agent identity for message provenance.
Require an explicit scope binding even when no sales rows exist. A selection change needs
its own coverage or backfill. See [backfill #15](https://github.com/fallcreekforge/meridian-agent/issues/15)
and [AppID discovery #17](https://github.com/fallcreekforge/meridian-agent/issues/17).

Extend the [declarative schema](crates/meridian-store/schema.sql) and seeds under the
[pre-release schema policy](crates/meridian-store/README.md#schema-development). Store the
latest verified position, highest acknowledgement, active repair start and target, reason,
and repair identity separately. Preserve pending, acknowledged and superseded dispositions
and links to replacement batches. Keep collection outcomes and delivery history independent
of payload retention.

Proposed ownership rule. Use the financial batch ID as a fencing token. Snapshot the active
identity before the destination request. Under the write lock, reject stale replies and
persist the hold before contacting Steam. Only one batch owns the repair. A failed owner
releases its claim while retaining the hold. On restart, reclaim an interrupted batch only
after establishing exclusive ownership of the database for recovery. A second process
opening SQLite alone is insufficient proof. Resolve this with [interrupted batches #14](https://github.com/fallcreekforge/meridian-agent/issues/14).
Test repeated regressions, delayed replies, simultaneous claims and crash recovery.

## 3. Activate repair in the existing poll

Use the selected start for changed-date discovery. Reuse complete per-date pagination,
flattening and V1 packing. Validate the returned end against the repair target before
replacing data. An end equal to the old local watermark can require a new batch. An
unchanged ordinary poll queues nothing. Keep network calls outside transactions.

Under the final write lock, recheck scope, local progress, destination evidence, coverage
and repair ownership. Reject a stale collector even when its end is higher. In one commit,
replace collected dates, record progress, enqueue fresh IDs, supersede overlapping pending
work, record the reason, close the batch and release the hold. Preserve prior acknowledgements.
On failure, roll back the replacement and retain the hold and original messages.

Exercise exact-target and beyond-target repairs, short responses, empty advances, verified
clears, failed packing, restart between hold and commit, and a competing collector.
Update the [current-state diagram](ARCHITECTURE.md#current-state) and the Steam collection
contract alongside the runtime change.

## 4. Verify delivery independently

Agree on public responses for receipt, complete application, retry and checkpoint conflict.
Review [the trust boundary](SECURITY.md) before protocol changes. Use an injected destination
to test the Agent side. Dispatch only the next complete eligible batch from the verified
checkpoint. Retry original bytes and IDs. Receipt alone leaves the batch pending. Record
application and advance delivery progress atomically. A checkpoint alone cannot identify
which competing batch applied. Require batch-specific confirmation for acknowledgement.

The receiver must deduplicate retries and atomically apply a complete batch conditional
on its starting checkpoint. Test an old send winning during repair, a lost application
response, partial receipt and a disconnected suffix. Refresh and replan on conflict.
Demonstrate that collection advances during ordinary backlog and destination downtime.

## Release evidence

[Valve's financial API](https://partner.steamgames.com/doc/webapi/IPartnerFinancialsService)
describes full-date rereads for deletions. Confirm with Valve or a controlled partner
fixture that discovery from an older checkpoint includes a date whose final sale vanished.
Until verified, limit recovery claims to dates Steam returns. Omission leaves destination
data intact. Never infer a clear from missing SQLite rows.

Run the handoff's three focused suites after each relevant change. Run `just db-schema-check`
for schema changes. Before merge-ready handoff run `just fmt`, `just lint`, `just test`
and `just ci` for the cross-crate contract changes. Report live Steam and receiver
verification separately from local fixtures. Defer consolidation, cleanup policy and
[bounded memory #18](https://github.com/fallcreekforge/meridian-agent/issues/18).
