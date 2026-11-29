# meridian-platform

Defines the common contract between platform integrations and local orchestration.

Platform support is explicit, typed, and limited to capabilities required by local orchestration.
Adapters consume the foundation types owned by `meridian-store`, keep credentials inside
studio-controlled infrastructure, and isolate concrete API behavior in platform-specific
submodules.

Pass selected platforms and an open outbox to `create_sources`. It returns a typed error
for a selection whose collection is unavailable. `SteamSource` receives a typed client,
a concrete `SteamIngest` handle, and a shared `BatchProcessHandler`.
Local orchestration supplies a `ProducerContext` to each `Producer::poll`. The context provides
credentials and on-demand SQLite access. Use `connection()` for a standalone ad-hoc phase and
`begin_write()` to share one transaction across related operations. The adapter coordinates
collection and ingestion and ends each database phase before awaiting network I/O. Reusable
ingestion operations and transaction setup belong in `meridian-store`.

`MeridianSender` implements the `Sender` contract for delivery to Meridian Cloud. It receives
a dispatch handle and a Meridian client at construction. The caller supplies the Meridian Cloud
credential and on-demand write transactions through `SenderContext` for each flush. End each
write transaction before awaiting a network request. Implementation status is documented in
[Architecture: Current state](../../ARCHITECTURE.md#current-state).
The upstream API reference, Valve's response examples, and synthetic edge cases are in
[`steam/README.md`](src/steam/README.md).

`Platform`, `PlatformGame`, `PlatformGameId`, `SteamIngest`, `BatchProcessHandler`,
`BatchProcessError`, and `Dispatch` are re-exported from `meridian-store` for callers of this
crate's public API.
