# Steam financial ingestion and destination recovery

Design handoff · 2026-12-31 · Base `main` at `6c1b660` ([PR #16](https://github.com/fallcreekforge/meridian-agent/pull/16))

## Agreed direction

Start with an ingestion plan inside the existing financial workflow. Keep collection and dispatch independent. **Ordinary delivery lag and destination downtime must not stall safe collection.** Repair a gap by recollecting from Steam. Don't wait for the destination to catch up before discovering new changes when the pending sequence is complete.

Steam supplies corrected financial data. SQLite records what this Agent collected and queued. Only the destination can confirm what it applied for a given scope. The Agent is replaceable. Losing its database must never roll back the destination.

The open-source Agent speaks one public protocol to the separately implemented ingestion API, whether hosted or self-hosted. Keep receiver implementation out of this repository. The product synchronizes the latest corrected financial state. It does not promise to reproduce every intermediate revision observed by an Agent.

## First implementation slice

Start with table-driven tests for plan selection in [Steam orchestration](crates/meridian-platform/src/steam/adapter.rs) and coverage checks in [the Steam store](crates/meridian-store/src/ingest/steam/). Keep SQL and transaction details in the store. The proposed internal type follows.

```rust
enum FinancialIngestionPlan {
    Continue { from: u64 },
    Recollect { from: u64, required_through: u64 },
}
```

Both variants use financial ingestion and its batch. Keep the reason for repair in operational history. No separate recovery worker or batch type is needed for this design. An invalid observation or insufficient evidence to start can fail before choosing a plan.

Let D be a fresh verified destination checkpoint and L the local collection checkpoint for the same scope. Check for unresolved reconciliation before taking the ordinary paths.

| Evidence | Decision |
| --- | --- |
| D equals L, or D leads L | Continue from D. Reconcile obsolete queued work before dispatch. A fresh Agent can start at D. |
| D = 80, L = 90, complete pending 80 → 85 → 90 | Continue from 90. Dispatch existing batches in order while collecting 90 → 100. |
| D = 80, L = 90, missing first batch, missing fragment, or D falls inside a batch | Recollect from 80 through at least 90. Hold disconnected work. A new 80 → 100 batch can replace the overlap. |
| Previously acknowledged 100, verified restore to 80, L = 110 | Recollect from 80 through at least 110, even if older acknowledged payloads remain. Preserve prior acknowledgements as history. |
| Destination unavailable | Continue from established safe progress when no unresolved gap prevents it. Preserve any repair requirement across outages and restarts. Without a safe starting point, retry later. |
| Confirmed absence | Start at zero on a fresh installation. After prior acknowledgement, treat absence as a regression. With existing local work, check coverage from zero. |
| Invalid or unverifiable response | Fail safely. Never infer zero from a failed request. |

Use the highest progress that must be covered, including prior acknowledged progress and outstanding local work, as the repair target. Never retire work if Steam returns less than that target. A repair reaching exactly the old local watermark can still require fresh envelopes.

## Collection and delivery invariants

- Follow [Valve's financial API](https://partner.steamgames.com/doc/webapi/IPartnerFinancialsService). The partner watermark selects changed dates. Restart each date's independent cursor at zero and follow `max_id` until it repeats the requested cursor. The partner watermark does not pin a historical sales snapshot.
- Preserve the [V1 envelope contract](crates/meridian-store/README.md#steam-financial-envelopes). Replace each complete selected application-date, clear a verified empty one, and assemble every fragment before replacement. Omission has no effect. Never infer a clear from missing historical SQLite rows. Keep full unsigned watermark precision and the 1 MiB limit. Unchanged discovery queues nothing. An advance with no changed dates queues one envelope with no operations.
- Verify contiguous eligible batches starting exactly at D, successful source batches, registration and scope, UUIDs, message identities, ranges, sequence counts and fragment completeness. Never send a disconnected suffix. Retry immutable envelopes with their original IDs. Recollection creates a new batch and new IDs.
- Persist a known gap and prevent unsafe dispatch before starting repair. Keep network calls outside SQLite transactions. Revalidate the plan under the final write lock. Atomically replace sales, record progress, enqueue the complete replacement, supersede overlapping work and close the ingestion batch. Failure preserves previous messages. A late collector loses even when its ending watermark is higher.
- Distinguish envelope receipt from complete batch application. The receiver must deduplicate retries and atomically apply a complete batch only when its starting watermark matches the committed checkpoint. If an in-flight old batch wins, refresh the checkpoint and replan. Local locking cannot enforce this remote condition.
- Proposed durable dispositions are `pending`, `acknowledged` and `superseded`. Retain pending payloads until confirmed application or durable replacement. Preserve collection outcomes and lightweight delivery history, including supersession links, independently of payload cleanup. Replacing sales dates destroys older rows. Counts cannot reconstruct prior envelopes.

## Baseline and remaining decisions

At `6c1b660`, discovery uses the greater of local progress and the highest verified acknowledgement. A lower or explicitly absent response after acknowledgement blocks collection until the prior value is reconfirmed. Automatic repair is unimplemented. Preserve the delayed-reply protection from `regression_batch_process_id`. Only a request that observed that specific block may resolve it. A boolean alone loses repeated regressions.

[SQLite](crates/meridian-store/schema.sql) has a singleton destination checkpoint. Only [pending](crates/meridian-store/seeds.sql) is seeded. The destination is injected in tests and production dispatch is unavailable. Resolve these questions before relying on end-to-end delivery.

1. How will the protocol bind checkpoints to a stable studio, partner, dataset and application scope across Agent replacement or selection changes? Reject incompatible coverage. See [application backfill #15](https://github.com/fallcreekforge/meridian-agent/issues/15) and [AppID discovery #17](https://github.com/fallcreekforge/meridian-agent/issues/17).
2. How will SQLite distinguish the latest verified position, prior coverage target and active repair identity? Specify a single claimant, crash recovery, stale replies and release of the dispatch hold. See [interrupted batches #14](https://github.com/fallcreekforge/meridian-agent/issues/14).
3. Define public receipt, application, retry and checkpoint-conflict responses. Confirm historical discovery covers deletions, including the last sale disappearing from a date, before promising arbitrary rebuilds.

Defer opportunistic consolidation, payload cleanup policy and [bounded memory #18](https://github.com/fallcreekforge/meridian-agent/issues/18). Read [SECURITY.md](SECURITY.md) and crate instructions before changing contracts. Update the [current-state diagram](ARCHITECTURE.md) with runtime changes.

## Verification

Preserve [financial ingestion tests](crates/meridian-platform/tests/financial_ingestion.rs) for offline reopen, repeated regressions, delayed replies and concurrent collectors. Add the table cases, partial acknowledgement, missing middle fragment, failed replacement, restart during repair, and an in-flight send that advances D. Verify no partial replacement or disconnected dispatch.

Focused baseline on the base commit passed 34 tests using the pinned environment. No live Steam or receiver requests were exercised.

```nu
nix develop .#default
cargo test --locked -p meridian-platform --lib steam::
cargo test --locked -p meridian-store --lib database_tests::envelopes
cargo test --locked -p meridian-platform --test financial_ingestion
```

Follow [AGENTS.md](AGENTS.md) for merge-ready checks.
