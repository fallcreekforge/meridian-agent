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
       ├───────────────────► meridian-store (Outbox)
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
`agent` creates the configured database file if needed and checks its permissions on Unix before
opening the outbox. It creates producers from the configured platforms and starts `SyncEngine`
with the loaded credentials and a sender.
Ctrl+C requests shutdown, as does SIGTERM on Unix. Name-to-ID resolution and collection
filtering remain planned.

`meridian-platform::create_sources` returns a typed unavailable error for a Steam selection.
An empty platform selection produces an empty list.

`SyncEngine` supervises a recurring task for each producer and one sender task. Producer tasks
start polling independently and notify the sender after each completed poll. The sender flushes
on startup, flushes again when notified, and retries delivery errors after a delay. A shutdown
signal stops recurring work and gives in-flight calls up to five seconds to finish. An
unexpected worker exit limits the remaining wait to one second. The engine cancels workers
that are still running at the deadline.

`ProducerContext` carries credentials and lets the producer check out a connection for ad-hoc
SQL or begin a write transaction from the engine's outbox. The engine passes the context at
the start of each poll. `SteamSource` owns an injected `SteamClient`, `SteamIngest`, and
`BatchProcessHandler`. Batch operations, ad-hoc SQL, and `SteamIngest::enqueue_message` can share
the caller's transaction. Closing requires an open status and a missing end time.
`SteamClient` is a marker contract.
`SteamSource::poll` returns the typed unavailable error. Writes for collected data and dispatch
database operations remain planned.
The Steam API reference describes upstream contracts and collection design requirements;
the client does not implement those requests or collection behavior.

```text
agent ──► credentials + prepare database ──► open Outbox
   ├──► configured platforms + Outbox ──► create_sources
   │                                         ├──► empty producer list (empty selection)
   │                                         └──► collection unavailable (Steam)
   └──► SyncEngine (producers + MeridianSender)

SyncEngine
  ├──► shutdown signal ──► stop recurring work ──► cancel workers still running at deadline
  ├──► one task per producer
  │      └──► Producer::poll(ProducerContext)
  │                  ├──► on demand: Outbox::connection or Outbox::begin_write
  │                  └──► notify sender on completion
  └──► one sender task
         └──► Sender::flush(SenderContext) on startup, notification, or retry
                     └──► on demand: Outbox::begin_write
```

`MeridianSender` is the customer-side `Sender` adapter for Meridian Cloud. It owns an injected
`Dispatch` handle and a `MeridianClient` marker. The engine supplies `SenderContext` for each
flush, with the Meridian Cloud credential and on-demand write transactions from the shared
outbox. `Dispatch` is independent of the pool. `MeridianSender::flush` returns a
dispatch-unavailable error.
The CLI supplies a placeholder implementation of the client marker.
The local store binds a database to one studio and agent through `Outbox::register_agent`.
`SteamIngest::enqueue_message` queries the Steam games represented in the batch's sales rows
and projects their IDs and names into the V1 envelope. It includes the registered studio and
agent IDs and a new message UUID, then inserts the pending outbox row in the caller's
transaction. Cloud enrollment and runtime ingestion calls to enqueue remain planned.
The V1 envelope carries game metadata. The financial payload contract remains open.

```text
SenderContext ──► MeridianSender::flush
   ├──► Meridian Cloud credential
   └──► Outbox::begin_write on demand

MeridianSender ──► Dispatch handle + MeridianClient marker
```

The database opener treats its argument as an existing filesystem path, preserving filename
characters rather than interpreting them as URL syntax. Pooled connections enforce foreign keys.
Before creating the pool, `Outbox::open` applies embedded SQL migrations on a dedicated connection,
then inserts missing lookup rows from `seeds.sql`. The seed script preserves existing lookup IDs.
Pending migrations, seed rows, and SQLx history commit together after a foreign-key integrity check.
Populated databases without SQLx migration history are rejected.
The outbox exposes connection checkout and write transactions to the runtime. Batch operations
borrow a transaction from the caller. The Steam ingestion and dispatch handles are independent
of the pool.

```text
existing filesystem Path ──► dedicated migration connection (foreign keys disabled)
                                         │
embedded migrations ──────► transaction: apply SQL + record SQLx history
                                         │
embedded seeds.sql ─────────► insert missing lookup rows
                                         │
                              check foreign keys and commit
                                         │
                              close migration connection
                                         │
                                         ▼
                              Outbox pool (foreign keys enabled)
                               ├──► Outbox::register_agent → mer_agent_registration
                               ├──► Outbox::connection → pooled SQLite connection
                               └──► Outbox::begin_write → caller-owned transaction
                                                           used by batch operations, ad-hoc SQL,
                                                           and SteamIngest::enqueue_message
```

Development migration generation and PR checks use an isolated database:

```text
origin/main migration history ──► isolated SQLite baseline
                                         │
branch schema.sql ──► generate SQL delta ──┤
                                         ▼
                              replay delta and compare schema
                                         │
                                         ▼
                         migrations/<version>_<name>.sql + checksum
```

PR checks compare against the PR base commit, permit at most one new SQL migration, preserve
merged migration files, and verify that replay produces the declared schema. The developer's
database is independent of migration generation and verification.

Shared types live in `meridian-store::types` and are re-exported from the crate root. This is a
temporary dependency-layer placement; extraction to an independently versioned public
`meridian-types` package shared with Meridian Cloud is planned. Persistence-specific types
belong in the store.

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
producer context. Platform adapters use concrete ingestion handles for their collected data and a
shared batch lifecycle handler. A database phase uses one checkout, and related writes share a
transaction. Adapters release the connection before making network calls. The store owns the SQL
for ingestion, batch lifecycle, and dispatch operations. The sender opens separate transactions
through `SenderContext` to claim pending messages across platforms and to acknowledge deliveries
or record retries. `Dispatch` and related batch operations borrow the caller's transaction.
The sender releases the database connection before making the cloud request.
Within the workspace, `meridian-store::types` declares the shared identifiers, supported-platform
values, and versioned envelope types, and the crate root re-exports them for platform and local
crates. The shared re-exported surface is `StudioId`, `AgentId`, `MessageId`,
`PlatformGameId`, `Platform`, `PlatformGame`, `ProtocolVersion`, `GameV1`, and `SyncEnvelopeV1`.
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

Shared types are defined once in `meridian-store`. The platform crate re-exports the discovery
types and the store handles used by its public API. Both JSON file loaders return the same
`meridian-utils::config_file::JsonFileError`; the credential crate re-exports it under that name
so callers can handle load failures without importing the utility crate. Credential lookup itself
returns a borrowed secret rather than an owned value or a file error.

An independently versioned public `meridian-types` package sits outside both `meridian-agent`
and `meridian-cloud`. Both products consume it directly; database rows, query projections, and
other persistence-specific types belong in `meridian-store`.

The intended Steam financial ingestion transaction replaces every recalculated date,
advances its durable watermark, and records the outbound protocol message in the outbox atomically.
Outbox delivery can then retry independently without recollecting or losing acknowledged source
state. The public protocol explicitly limits what may cross the trust boundary. Platform
credentials have no representation in the store's outbox or in that protocol.

Delivery retries reuse the message UUID stored in the envelope. Meridian Cloud binds the agent
UUID to the authenticated studio and scopes message deduplication to that studio.

Schema changes use a declarative development workflow. Release artifacts apply bundled migrations
in version order. Post-release migrations are forward-only and
non-destructive so upgrading cannot invalidate existing local state.
