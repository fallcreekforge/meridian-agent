# meridian-sync

Owns reusable customer-side synchronization orchestration.

`SyncEngine::open` takes a database path, credential store, application names grouped by platform,
and factories for the producers and sender. It opens the outbox and passes the selected platforms
to the producer factory. Each platform must have exactly one producer. The engine matches producers
to their application names by platform before invoking the sender factory.

`SyncEngine` runs each producer and the sender in separate supervised tasks. A producer polls
immediately and waits for the configured interval after each poll. Its `ProducerContext` borrows
the worker's set of application names, provides local credential access, and lets the producer
request a pooled connection or a write transaction.
Completed polls wake the sender, including when a poll returns an error.

The sender flushes on startup and after producer notifications. Its `SenderContext` supplies the
Meridian Cloud credential and lets the sender start a write transaction from the shared outbox.
Failed flushes retry after the configured delay. The default producer interval is 60 seconds and
the default delivery retry delay is 5 seconds. Call `run_until` with a shutdown future to stop
the loops and give in-flight operations up to five seconds to finish. The engine cancels
remaining workers at the deadline and returns `ShutdownTimedOut`. An unexpected worker exit
limits the remaining wait to one second and returns `WorkerFailed`.

Platform adapters own collection and delivery coordination. The store owns persistence
operations and transactions. See [Architecture: Current state](../../ARCHITECTURE.md#current-state)
for implementation status.
