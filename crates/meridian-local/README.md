# meridian-local

Owns reusable customer-side synchronization orchestration.

`SyncEngine` runs each producer and the sender in separate supervised tasks. A producer polls
immediately and waits for the configured interval after each poll. Its `ProducerContext` carries
local credential access and a pooled connection when it requests ad-hoc SQL. Completed polls
wake the sender after the connection is released, including when a poll returns an error.

The sender flushes on startup and after producer notifications. Failed flushes retry after the
configured delay. The default producer interval is 60 seconds and the default delivery retry
delay is 5 seconds. Call `run_until` with a shutdown future to stop the loops and let in-flight
operations finish. After an unexpected worker exit, the engine grants remaining workers one
second to finish and cancels any that are still running.

Platform adapters own collection and delivery coordination. The store owns persistence
operations and transactions. See [Architecture: Current state](../../ARCHITECTURE.md#current-state)
for implementation status.
