# meridian-platform

Defines the common contract between platform integrations and local orchestration.

Platform support is explicit, typed, and limited to capabilities required by local orchestration.
Adapters consume the foundation types owned by `meridian-store`, keep credentials inside
studio-controlled infrastructure, and isolate concrete API behavior in platform-specific
submodules.

Pass a `HashSet<Platform>` to `create_sources`. It returns one producer per selected
platform in unspecified order. If any platform is unavailable, the factory returns
`ProducerError::CollectionUnavailable` with that platform and discards the selection.

`SteamSource` receives a typed client,
a `SteamDestination` for acknowledged financial progress, a `Box<dyn SteamIngest>` for
local persistence, and a shared `BatchProcessHandler`. The source accepts `SqliteSteamIngest`
or a test implementation of the same traits.
Local orchestration supplies a `ProducerContext` to each `Producer::poll`. Its `application_names`
field borrows the distinct names configured for the producer's platform, preserving spelling
and case. The context also provides credentials and on-demand SQLite access.
Use `connection()` for a standalone ad-hoc phase and
`begin_write()` to share one transaction across related operations. The adapter coordinates
collection and ingestion and ends each database phase before awaiting network I/O. Reusable
ingestion operations and transaction setup belong in `meridian-store`.

`meridian_cloud::create_sender` assembles the Meridian Cloud sender for the agent runtime.
`MeridianSender` implements the `Sender` contract and accepts a Meridian client and a dispatch
handle at construction. The caller supplies the Meridian Cloud credential and on-demand write
transactions through `SenderContext` for each flush. End each write transaction before awaiting
a network request. Implementation status is documented in
[Architecture: Current state](../../ARCHITECTURE.md#current-state).
The upstream API reference, Valve's response examples, and synthetic edge cases are in
[`steam/README.md`](src/steam/README.md).

Import orchestration contracts and `Platform` from the crate root. Concrete adapters and clients
are exposed through `steam` and `meridian_cloud`. Import persistence handles from `meridian_store`.

Each concrete implementation exposes its API through `mod.rs`. Its worker and factory live in
`adapter.rs`, and its client contract and implementation live in `client.rs`. Define errors
alongside the adapter or client that owns them and re-export public errors through `mod.rs`.
