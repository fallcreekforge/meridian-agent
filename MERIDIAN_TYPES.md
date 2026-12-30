# Shared types inventory

`meridian-types` is the target Rust package for contracts shared by Meridian Agent and Meridian
Cloud. These definitions and import sites are the scope of the extraction.

| Types | Definition in Meridian Agent | Contract |
| --- | --- | --- |
| `StudioId`, `AgentId`, `MessageId` | [identifiers.rs](crates/meridian-store/src/types/identifiers.rs) | Studio identity, persistent agent identity, and message identity reused on delivery retries. |
| `PlatformGameId` | [identifiers.rs](crates/meridian-store/src/types/identifiers.rs) | A game's identifier on an external platform. |
| `Platform` | [platform.rs](crates/meridian-store/src/types/platform.rs) | A supported platform value used in configuration, collection, and protocol payloads. |
| `PlatformGame` | [game.rs](crates/meridian-store/src/types/game.rs) | A resolved game identifier and name from platform discovery. |
| `ProtocolVersion`, `GameV1`, `SyncEnvelopeV1`, `PayloadV1` | [protocol.rs](crates/meridian-store/src/types/protocol.rs) | Version tag, outbound game metadata, sequenced batch envelope and typed payload. |
| `SteamFinancialsV1`, `ApplicationFinancialsV1`, `DailyFinancialsV1` | [protocol.rs](crates/meridian-store/src/types/protocol.rs) | Checkpoint range and financial changes grouped by application and date. |
| `FinancialOperationV1`, `FinancialRecordV1`, `DiscountV1` | [protocol.rs](crates/meridian-store/src/types/protocol.rs) | Explicit replacements, fragments and clears with allowlisted records and discount details. |

Move the serialization tests with the envelope definitions. Preserve the version tag, field names,
identifier encodings, and rejection of unknown fields. Apply the trust-boundary rules to additions
to the outbound payload. [SECURITY.md](SECURITY.md)

## Import sites

- The store's type module and crate root expose the shared definitions. [Type module](crates/meridian-store/src/types/mod.rs) · [Store API](crates/meridian-store/src/lib.rs)
- The platform API exposes `Platform` for source selection and uses it in its producer contract.
  The CLI uses that type in its game configuration. [Platform API](crates/meridian-platform/src/lib.rs) · [CLI configuration](crates/meridian-cli/src/config/schema.rs)
- The store uses the identifiers in agent registration and builds outbound envelopes in the Steam
  ingestion handle. [Registration](crates/meridian-store/src/registration.rs) · [Steam ingestion](crates/meridian-store/src/ingest/steam/adapter.rs)
- The sync engine's test producers use `Platform` to implement the producer contract. [Engine tests](crates/meridian-sync/src/lib.rs)

The CLI owns configuration records such as `GameConfig`. The store owns `AgentRegistration`,
SQLite connections and transactions, persistence handles, and row projections. The credential
store owns credential keys and secret handling.
