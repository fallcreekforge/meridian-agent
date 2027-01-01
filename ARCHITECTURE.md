# Architecture

Meridian Agent is the public, customer-controlled half of Meridian. Proprietary Meridian Cloud
code remains outside this repository.

## Diagram maintenance

The current-state diagram describes merged code. Any PR that changes components, dependencies, or
runtime data flow must update it. The target-state diagram changes only when the intended
architecture changes.

## Current state

Arrows below are normal workspace dependencies.

```text
meridian-cli ──────────────► meridian-platform
       ├───────────────────► meridian-credential-store
       ├───────────────────► meridian-sync (SyncEngine)
       └───────────────────► meridian-utils

meridian-sync ─────────────► meridian-credential-store
       ├───────────────────► meridian-platform
       └───────────────────► meridian-store (Outbox)

meridian-platform ─────────► meridian-credential-store
       └───────────────────► meridian-store (shared types, store handles, and SQLite connection)

meridian-credential-store ─► meridian-utils

meridian-utils              (shared utilities; typed JSON file loading)

meridian-store              (SQLite persistence; temporary home of shared types)
```

The CLI and file credential backend use `meridian-utils::config_file` for JSON extension checks,
buffered reads, and deserialization. Callers own their schemas. The loader discards deserializer
messages so invalid secret values cannot appear in errors.

Configuration lookup uses per-user defaults, with an explicit path taking precedence.
The CLI routes diagnostic events through a process-wide `tracing` subscriber to stderr.

```text
--config supplied ────────► explicit configuration file
Linux default ───────────► $XDG_CONFIG_HOME/meridian/config.json
                           (fallback: $HOME/.config/meridian/config.json)
Windows default ─────────► %LOCALAPPDATA%\Meridian\config.json

databasePath supplied ───► absolute path or path relative to configuration directory
Linux database default ──► $XDG_STATE_HOME/meridian/meridian.db
                           (fallback: $HOME/.local/state/meridian/meridian.db)
Windows database default ► %LOCALAPPDATA%\Meridian\meridian.db

CLI diagnostics ─────────► tracing subscriber ──► stderr
status report ───────────► stdout
```

The non-secret configuration lists games by name with explicit platforms per game.
The CLI's `status` command validates configuration and credential loading and reports the
resolved database path without opening the database, constructing a runtime, or contacting platforms.
`agent` groups configured game names by platform in a `HashMap<Platform, HashSet<String>>`.
It passes the map, file credential store, resolved database path, and producer and sender
factories to `SyncEngine::open`. The engine opens the outbox through
`Outbox::open_or_create`, which creates the file if needed and checks its permissions on Unix.
After the outbox opens, the engine invokes the producer factory followed by the sender factory.
Ctrl+C requests shutdown, as does SIGTERM on Unix. Name-to-ID resolution and collection
filtering remain planned.

`SyncEngine` passes the map's keys to the producer factory as a `HashSet<Platform>`.
`meridian-platform::create_sources` constructs one producer per platform or rejects the
entire selection if any platform is unavailable. An empty set produces an empty list.
The engine pairs producers with their names by platform and rejects missing, duplicate,
or unexpected platforms before creating the sender.
Steam is the only platform variant and returns `ProducerError::CollectionUnavailable(Platform::Steam)`.

`SyncEngine` supervises a recurring task for each producer and one sender task. Producer tasks
start polling independently and notify the sender after each completed poll. The sender flushes
on startup, flushes again when notified, and retries delivery errors after a delay. A shutdown
signal stops recurring work and gives in-flight calls up to five seconds to finish. An
unexpected worker exit limits the remaining wait to one second. The engine cancels workers
that are still running at the deadline.

`ProducerContext` borrows the worker's set of exact application names for each poll.
It carries credentials and lets the producer check out a connection for ad-hoc
SQL or begin a write transaction from the engine's outbox. The engine passes the context at
the start of each poll. The context encapsulates the outbox reference. `SteamSource` owns an
injected `SteamClient`, `SteamDestination`, `Box<dyn SteamIngest>`, and `BatchProcessHandler`.
`SteamIngest` extends `Ingest` with partner checkpoints, destination acknowledgements,
pending coverage, supersession and sales date replacement. `SqliteSteamIngest` implements both traits. Batch operations, ad-hoc
SQL and `Ingest::enqueue_messages` can share the caller's transaction. Opening a batch
returns a `BatchProcessIdentity` with the local integer primary key and a UUIDv4 stored
as 16 bytes in the same row. Local foreign keys use the integer.
Each outbox message has its own delivery ID. Closing requires an open status and a missing end time.

`SteamSource::poll` delegates to `financial_ingestion`, which opens and commits its own
financial batch before collection and closes it in a separate transaction.
`SteamWebApiClient` implements `GetChangedDatesForPartner` and `GetDetailedSales`. The Steam-specific destination
contract supplies the acknowledged watermark. The adapter releases its local connection before
making network requests. A failed batch links a sanitized error code and message in the same
transaction as the end time.

The source distinguishes the latest verified destination position, the highest acknowledgement
and local collection progress. A verified absence starts at zero. A complete chain of pending
batches lets discovery continue at local progress while the destination lags. A gap or a
regression selects recollection from the verified position through at least the highest
required progress. The store takes a nonblocking exclusive lock on a file beside the database.
The source commits the repair target and claiming financial batch ID before contacting Steam.
A competing poll with the same evidence leaves that claim intact. A changed destination
position invalidates work based on the old start. Cancellation or process exit releases the
file lock so a retry can claim the durable repair. A delayed destination reply cannot
resolve a repair recorded after its batch opened.

During a destination outage, the source uses saved evidence, including any outstanding
repair. Without a saved destination position, it needs local progress to start. Invalid
observations fail the poll. The injected destination is responsible for verifying the partner
and selection. The store binds the destination checkpoint to sorted AppIDs even on a
no-change poll. If a fresh installation needs sales data to resolve the selection, the first
batch binds its checkpoint atomically with its envelopes. An unresolved selection cannot
establish a reusable checkpoint.

When the watermark advances, `collect_changed_dates` uses `buffer_unordered` to run up to
four date collectors per financial batch. Each completion frees a slot for another date.
The first error drops the remaining futures. No collection tasks outlive the poll.

`collect_detailed_sales` starts each date at zero, follows the returned cursor sequentially,
and includes the page that repeats the requested cursor. It accumulates rows and nine lookup
maps per date in memory. A decreasing cursor, a row from another date, a repeated aggregate
key or conflicting values for one lookup key fail the batch. Once pagination completes,
`DetailedSales::flatten` combines the rows and lookup values into a `SteamSalesDate`.
Missing application attribution fails the batch. The adapter retains all dates in memory
until collection completes.

After discovery advances, `finalize_financial_data` rejects a stale collection before replacing
any dates, even if the collection ends at a higher watermark. It writes partner sales dates in calendar
order and stores the requested and returned watermarks. It queues the selected applications'
financial operations and closes the batch successfully in that same transaction. A repair
also supersedes overlapping pending messages and clears the hold in that transaction. A failure
rolls back these writes before the source records the failed batch. A verified empty date
produces explicit clears. An advancing checkpoint with an explicit empty date list produces
one envelope with no operations. An unchanged checkpoint queues nothing.

The destination has a test implementation only. Runtime enrollment, Steam source construction
and dispatch remain unavailable. Collection and envelope planning retain batch data in memory.

```text
agent ──► load FileCredentialStore and group game names by platform
   └──► SyncEngine::open (database path, credential store, names by platform, worker factories)
          ├──► Outbox::open_or_create (prepare file and initialize or verify schema)
          ├──► create_sources (unique platforms from the name map)
          │      ├──► empty producer list (empty selection)
          │      └──► reject selection (Steam unavailable)
          ├──► pair each producer with its platform's application names
          └──► sender factory (meridian_cloud::create_sender) after successful source creation

SyncEngine
  ├──► shutdown signal ──► stop recurring work ──► cancel workers still running at deadline
  ├──► one task per producer, owning its configured names
  │      └──► Producer::poll(ProducerContext)
  │                  ├──► ProducerContext::application_names → borrowed set for this platform
  │                  ├──► ProducerContext::connection → Outbox::connection
  │                  ├──► ProducerContext::begin_write → Outbox::begin_write
  │                  └──► notify sender on completion
  └──► one sender task
         └──► Sender::flush(SenderContext) on startup, notification, or retry
                     └──► SenderContext::begin_write → Outbox::begin_write

SteamSource::poll (injected source)
  └──► financial_ingestion
         ├──► BatchProcessHandler → open financial batch → check scope and snapshot destination → commit
         ├──► SteamDestination → request verified progress
         ├──► discovery_checkpoint → short write transaction
         │      ├──► dyn SteamIngest → check saved observation and pending coverage
         │      ├──► Continue → use verified progress or complete local coverage
         │      └──► Recollect → try exclusive repair file lock
         │             ├──► busy → record any changed position and retry later
         │             └──► acquired → commit claim and target → start at verified position
         ├──► collect_financial_data
         │      ├──► SteamClient → GetChangedDatesForPartner
         │      ├──► repair below target → fail with hold intact
         │      └──► advanced → collect_changed_dates → up to 4 concurrent dates
         │             └──► collect_detailed_sales → SteamClient → GetDetailedSales
         │                    └──► check aggregate keys and merge lookups until max_id = highwatermark_id
         │                           └──► flatten → SteamSalesDate
         ├──► finalize_financial_data → one transaction
         │      ├──► unchanged, no dates → close successful_no_change → commit
         │      └──► advanced
         │             ├──► recheck progress, coverage and repair claim under the write lock
         │             ├──► replace_sales_date → record count and replace partner sales for each date
         │             ├──► insert_watermark → discovery range
         │             ├──► enqueue_messages → resolve AppIDs and bind any deferred checkpoint
         │             │      └──► group by AppID and date → sequence envelopes → pending outbox rows
         │             ├──► repair → supersede overlapping messages → clear hold
         │             └──► BatchProcessHandler → close successful → commit
         └──► collection or finalization error → roll back pending writes
                └──► close failed with linked error → commit
```

`MeridianSender` is the customer-side `Sender` adapter for Meridian Cloud. It owns an injected
`Dispatch` handle and a `MeridianClient` marker. For each flush, the engine supplies a
`SenderContext` with the Meridian Cloud credential and a `begin_write()` method backed by
the engine's outbox. The context encapsulates the outbox reference. `Dispatch` is independent
of the pool. `MeridianSender::flush` returns a dispatch-unavailable error.
The Cloud sender factory supplies a placeholder implementation of the client marker.
The local store binds a database to one studio and agent through `Outbox::register_agent`.
`SqliteSteamIngest::enqueue_messages` requires a registered agent and resolves each exact
configured name to one local Steam AppID. The V1 payload carries financial replacements,
replacement fragments and explicit clears scoped to each application and date.
See the [store contract](crates/meridian-store/README.md#steam-financial-envelopes)
for the size limit, sequencing and delivery rules.

```text
SenderContext ──► MeridianSender::flush
   ├──► Meridian Cloud credential
   └──► SenderContext::begin_write → Outbox::begin_write

MeridianSender ──► Dispatch handle + MeridianClient marker
```

`Outbox::open` treats its argument as an existing filesystem path, preserving filename
characters rather than interpreting them as URL syntax. Pooled connections enforce foreign keys.
Before creating the pool, `Outbox::open` initializes an empty file from the embedded `schema.sql`
and `seeds.sql`. The schema, its SQLx checksum, and seed rows commit in one transaction after a
foreign-key integrity check. Reopening requires a matching schema record. The seed script inserts
missing lookup rows and preserves existing IDs. An incompatible database is left intact and
the operator is directed to use a fresh path.
The outbox exposes connection checkout and write transactions to the runtime. Batch operations
borrow a transaction from the caller. The Steam ingestion and dispatch handles are independent
of the pool.

```text
existing filesystem Path ──► dedicated schema initialization connection
                                         │
embedded schema.sql ──────► transaction: initialize empty database or verify recorded checksum
                                         │
embedded seeds.sql ─────────► insert missing lookup rows
                                         │
                              check foreign keys and commit
                                         │
                              close initialization connection
                                         │
                                         ▼
                              Outbox pool (foreign keys enabled)
                               ├──► Outbox::register_agent → mer_agent_registration
                               ├──► Outbox::connection → pooled SQLite connection
                               └──► Outbox::begin_write → caller-owned transaction
                                                           used by batch operations, ad-hoc SQL,
                                                           and Ingest::enqueue_messages
```

Before the first supported database release, the PR check loads the declarative schema into an
isolated SQLite database and requires the migrations directory to be empty. The repository
variable `DATABASE_MIGRATION_REPLAY` selects migration replay when set to `true`. Synthetic
fixtures exercise baseline generation and replay independently of the application's schema.

Shared types live in `meridian-store::types` and are re-exported from the crate root.
`meridian-platform` also re-exports `Platform` for callers selecting platforms, including the CLI.
The [shared type inventory](MERIDIAN_TYPES.md) tracks the definitions and import sites for the
independently versioned public `meridian-types` package shared with Meridian Cloud.

TODO: Define and test recovery when an application rollback follows a successful database
migration, including schema compatibility checks and restoration from a compatible backup.
Automatic reversal of committed migrations is unsupported.

## Target state

```text
meridian CLI
  ├── agent (primary background runtime)
  └── operator and development commands
                         │
                         ▼
                 local orchestration
                         │
CredentialStore ──► typed platform adapter
                           (Steam and others; owns an injected ingestion handle)
                         │
                         ▼
                collect / normalize / validate
                         │
                         ▼
              local SQLite transaction
       source data + watermarks + transactional outbox
                         │
                         ▼
                    outbox delivery
                         │
                         ▼
              public versioned sync protocol
              (studio, agent, and message IDs)

════════════════════════ TRUST BOUNDARY ════════════════════════

                            Meridian Cloud
```

The shared-type dependency is separate from both product repositories:

```text
Meridian Agent ───────────► meridian-types ◄────────── Meridian Cloud
```

The resident `agent` mode is the primary runtime; the other commands support setup, operation, and
development. Command invocation semantics are not an architectural constraint.

The local core remains platform-neutral and depends on the credential and platform
contracts. The engine uses the outbox directly and provides database access on demand through the
producer context. Platform adapters use platform-specific traits that extend `Ingest` and a
shared batch lifecycle handler. A database phase uses one checkout, and related writes share a
transaction. Adapters release the connection before making network calls. The store owns the SQL
for ingestion, batch lifecycle, and dispatch operations. The sender opens separate transactions
through `SenderContext` to claim pending messages across platforms and to acknowledge deliveries
or record retries. `Dispatch` and related batch operations borrow the caller's transaction.
The sender releases the database connection before making the cloud request.
Within the workspace, `meridian-store::types` declares the shared identifiers, supported-platform
values, and versioned envelope types, and the crate root re-exports them for platform and local
crates. The [shared types inventory](MERIDIAN_TYPES.md) lists the re-exported contracts.
Shared contracts are distinct from persistence-specific types.

Types are shared by meaning rather than by field similarity:

| Type | Meaning and owner |
| --- | --- |
| `GameConfig` | CLI configuration: a title name and its selected platforms, before ID resolution. |
| `PlatformGame` | Shared discovery record: a resolved platform game ID and name; the producer supplies platform context. |
| `GameV1` | Shared V1 outbound allowlist: platform, resolved ID, and name. Separate from discovery records. |
| `Platform` | One shared enum used by configuration, producers, and protocol records. |
| `StudioId`, `PlatformGameId` | Distinct shared string identifiers; studio and game identities are not interchangeable. |
| `AgentId` | UUID identifying a registered agent across restarts. |
| `MessageId` | UUID identifying a persisted envelope across delivery attempts. |
| `SecretString` | The credential crate re-exports the `secrecy` type; secret file fields and client arguments use that same type. |

Platform adapters and local orchestration import persistence handles from `meridian-store`.
Both JSON file loaders return the same
`meridian-utils::config_file::JsonFileError`; the credential crate re-exports it under that name
so callers can handle load failures without importing the utility crate. Credential lookup itself
returns a borrowed secret rather than an owned value or a file error.

An independently versioned public `meridian-types` package sits outside both `meridian-agent`
and `meridian-cloud`. Both products consume it directly; database rows, query projections, and
other persistence-specific types belong in `meridian-store`.

The Steam financial ingestion transaction replaces every recalculated date,
advances its durable watermark, and records the entire outbound sequence in the outbox atomically.
Outbox delivery can then retry independently without recollecting or losing acknowledged source
state. The public protocol explicitly limits what may cross the trust boundary. Platform
credentials have no representation in the store's outbox or in that protocol.

Delivery retries reuse the message UUID stored in the envelope. Meridian Cloud binds the agent
UUID to the authenticated studio and scopes message deduplication to that studio.

Schema changes use a declarative development workflow. The first supported release establishes
the migration baseline. Release artifacts apply bundled migrations in version order. Migrations
after the baseline are forward-only and non-destructive so upgrading preserves local state.
