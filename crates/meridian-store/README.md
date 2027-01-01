# meridian-store

Provides Meridian Agent's local SQLite persistence with SQLx. This crate owns database access,
schema migrations, transactions, persisted records, query projections, and the transactional
outbox consumed by local orchestration. It also declares the platform-neutral identifiers,
supported-platform values, and versioned envelope types shared by
persistence, platform adapters, and local orchestration. These types live in
`meridian-store::types` and are re-exported from the crate root. See
[Architecture: Current state](../../ARCHITECTURE.md#current-state) for shared-type placement
and implementation status.

`Ingest` defines how a platform queues a batch of messages. `SteamIngest` extends it with
partner checkpoints, destination acknowledgements, pending coverage, supersession and
complete sales date replacement.
`SqliteSteamIngest` implements both traits. Platform adapters share a `BatchProcessHandler`
for batch lifecycle operations. The public
`meridian_store::Outbox::begin_write` method starts a SQLite `BEGIN IMMEDIATE` transaction
for batch operations, ad-hoc SQL, and `Ingest::enqueue_messages`. The caller commits or
rolls back the transaction as a unit. See the [`Outbox` implementation](src/lib.rs).

`BatchProcessHandler::open_batch_process` returns a `BatchProcessIdentity`. Use `id` for local
foreign keys and batch closure. The `uuid` field identifies the execution across systems.
SQLite stores it in `mer_batch_process.batch_process_uuid` as a unique 16-byte UUIDv4.
Each outbox message receives a separate `MessageId` that stays stable across delivery attempts.

Platform adapters start write transactions through `ProducerContext::begin_write` or
`SenderContext::begin_write`. Both methods delegate to `Outbox::begin_write`. SQLite operations
and atomic source-data, checkpoint, and outbox updates belong in this crate.

For the installation's Steam partner, `steam_destination_highwatermark` stores the latest
verified position and the highest acknowledgement independently of local collection.
The checkpoint stores the same ordered AppIDs as the financial batches. Validate the
selection on every checkpoint read and write, including polls with no changed dates.
Compare decimal watermark text as unsigned 64-bit values.

`regression_batch_process_id` identifies the latest repair observation and determines the
`requires_reconciliation` flag. Persist the claim and `required_through` before recollection.
The collector holds an exclusive OS lock on `<database>.steam-repair.lock` through finalization.
Leave this empty file in place so concurrent processes share the lock. Dropping the guard
or exiting the process releases ownership. A competing poll can record a changed destination
position, which invalidates the previous claim. Recheck the claim under the final write lock.
A failed repair preserves the hold and pending messages.

Only successful financial batches in `steam_partner_highwatermark` establish local progress.
Each queued batch records its ordered AppIDs, including advances with no operations.
`SteamIngest::pending_coverage` checks the range chain and complete V1 envelopes for that
selection. Delivery states are independent of collection outcomes. Superseded messages
retain their source batch and link to the replacement when recollection supersedes them.
An acknowledgement requires confirmation of batch application.

`SteamIngest::replace_sales_date` takes a complete Pacific date from one Steam partner and
records its row count in `steam_collected_date`. The count belongs to the batch and survives
later replacements. A zero count in a successful batch distinguishes a collected empty date
from an uncollected date. Both sales and collection history reference the batch independently.
Roll back the entire transaction on failure.

Sales use `YYYY-MM-DD` for the local date. The store associates microtransactions with
`appid` and packages (including key activations) with `primary_appid`. It creates missing
application records by Steam AppID and fills missing names without overwriting existing names.
Every replacement covers all applications for the date, independent of the outbound selection.

`Outbox::register_agent` binds a database to the studio and agent IDs supplied by enrollment.
Repeating the same binding succeeds. A different studio or agent uses a fresh database.

## Steam financial envelopes

`SqliteSteamIngest::enqueue_messages` accepts the open financial batch identity and the set of
configured names. Each name must match exactly one local Steam AppID. Missing, ambiguous or
empty selections fail the transaction. Verify each partner date's sales count against
`steam_collected_date` before projecting the selected games. The outbound allowlist includes
flattened financial fields and typed discounts. Local database keys, key request notes,
credentials and raw platform responses stay out of the envelope.

The V1 Steam payload repeats the requested `previous_highwatermark` and returned `highwatermark`
as unsigned 64-bit integers. Preserve their full precision. Applications are ordered by Steam
AppID, dates by Pacific calendar day and records by their collected order. An omitted
application or date has no effect. A watermark advance with no changed dates carries an
empty application list.

| Operation | Effect for one application and date |
| --- | --- |
| `replace` | Replace the full set with the supplied nonempty records. |
| `clear` | Remove the full set after a completed collection returned no records for this application. |
| `replace_fragment` | Concatenate nonempty record lists in `fragment_number` order and replace the full set once. |

Each compact UTF-8 JSON envelope is limited to 1 MiB before compression, including metadata.
Packing reserves the maximum decimal widths of sequence and count fields. Whole dates move to
a fresh envelope when needed. Only an oversized application-date is split, at record boundaries,
with one fragment per envelope. A single record that cannot fit fails the batch.

Delivery attempts reuse the persisted envelope and its `message_id`. Within the registered
studio and agent, stage the entire `batch_id` before applying any operation. Require contiguous
one-based `sequence` values through `envelope_count` across the batch and one-based
`fragment_number` values through `fragment_count` within each fragmented application-date.
Deduplicate retries and reject conflicting parts, counts, operations or watermark ranges.
Apply the complete batch and advance the checkpoint atomically only when the destination's
checkpoint matches the previous watermark. A replay of an applied batch has no effect.

Concrete store implementations keep domain-specific reads, writes, and row projections in
their `queries.rs` module alongside `mod.rs`. The ingestion handle uses those projections
to build the versioned envelope. Shared persistence operations own their SQL, including
the insert that stores a serialized envelope as a pending message.

## Schema development

Edit [`schema.sql`](schema.sql) as the declarative schema. Before the first supported database
release, leave [`migrations/`](migrations/) empty and use disposable development databases.

Run `just db-schema-check` to load the declarative schema into an in-memory SQLite database with
foreign keys enabled and reject SQL errors or foreign-key violations. An optional schema file
argument supports checking another SQL file. This check does not create or modify a database file;
constraint behavior for collected records requires data-level tests.

From the repository root inside the development shell, use `.local/meridian.db` as the
development database. Git ignores `.local/`, including SQLite journal and WAL files.

```nu
just db-init
just db-inspect
just db-diff
just db-apply
```

Each command accepts an optional database file path, such as `just db-diff /tmp/example.db`.
Relative paths are resolved from the repository root. Custom locations are outside the `.local/`
ignore rule. The development database location is separate from the agent's configured runtime path.

`db-init` creates the parent directory and initializes the database from `schema.sql` in a
transaction; it refuses to overwrite an existing database. `db-diff` prints the SQL needed to match
`schema.sql`. `db-apply` previews changes and asks for confirmation before applying them. Both use
an in-memory scratch database to evaluate the schema.
These helpers operate on a development database and do not generate versioned migration files.
Use a separate, existing empty SQLite file to exercise runtime initialization.

`Outbox::open` initializes an empty database from `schema.sql` and records its checksum in
`_sqlx_migrations`. It also runs [`seeds.sql`](seeds.sql), which inserts missing lookup rows by
stable name and preserves existing IDs. The schema, checksum, and seeds commit in one
transaction after a foreign-key integrity check. The runtime pool enforces foreign keys.
Use a fresh database path when a build rejects an incompatible or unrecognized schema.

Run `just db-schema-bootstrap-check` to validate the declarative schema and check that the
migrations directory contains only its Git placeholder. The PR workflow runs the same check
when the Actions repository variable `DATABASE_MIGRATION_REPLAY` is unset or `false`.

## Supported database releases

For the first supported release, run `just db-migration initial_schema` to generate a baseline
and checksum in `migrations/` from an empty database. Verify it with `just db-migrations-check`,
bundle that baseline in the release build, and set the Actions repository variable
`DATABASE_MIGRATION_REPLAY` to `true`. The PR workflow then verifies replay against the PR base
commit. Released clients apply bundled migrations in version order. Subsequent migrations are
forward-only and non-destructive.

Use these commands to generate and check a migration after the baseline lands on main.

```nu
just db-migration create_games
just db-migrations-check
```

Generation fetches `origin/main` and requires it to be an ancestor of the branch. Update the
branch with main before generating a migration. The generator reconstructs main's migration
history in an isolated SQLite database, verifies it against main's schema, and generates one SQL
migration to the working tree's schema. It applies that migration to the isolated database and
verifies the result before writing the migration and checksum file. It never uses `.local/meridian.db`.

A PR may add at most one SQL migration. Existing merged migrations cannot be edited, deleted, or
reordered. The checksum file is excluded from the SQL file count. Code-only changes require no
migration; a schema change must be reproducible by replaying the PR migrations from its base.
Preserve hand-written SQL before removing an unmerged migration and regenerating it.
Views and triggers require explicit migration SQL; their stored definitions must match
`schema.sql` exactly. The replay check compares these definitions directly in SQLite.

Run `just db-migrations-check <base-revision>` to verify migration policy and replay against a
specific base locally.

Repository-wide end-to-end tests and synthetic fixture scripts belong in the top-level
[`tests/`](../../tests/README.md) directory.

Database tests in [`src/database_tests/`](src/database_tests/mod.rs) exercise the `Outbox`
connection pool with isolated temporary files. They initialize the schema and add synthetic
tables from [`tests/fixtures/database.sql`](tests/fixtures/database.sql), then verify literal file
paths, committed data after reopening, foreign-key enforcement, rollback, and open failures.
Separate fixtures verify schema checksum validation, rejection of incompatible databases,
atomic failure, and preservation of referencing rows during migration table rebuilds.
These tests cover connection, migration, and transaction behavior. Domain ingestion and dispatch
tests belong alongside their database operations.

Express reusable database operations with parameterized SQL and Rust transaction methods.
SQLite does not provide a `CREATE PROCEDURE` statement.
