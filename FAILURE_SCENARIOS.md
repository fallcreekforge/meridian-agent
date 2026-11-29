# Meridian Agent failure scenarios

Use these scenarios when developing or testing changes to Meridian Agent. For each failure,
check what an operator sees, what stays saved, and where the agent picks up after a restart.
The checkpoint records the last fully saved collection progress. The outbox holds messages
in SQLite until Meridian Cloud confirms delivery.

## Startup and storage

- **Configuration is invalid or a service rejects a credential.** Tell the operator which
  setting or service needs attention. Keep secrets out of errors, logs, and monitoring output.
- **The database is locked, the agent lacks write access, or the disk is full.** Roll back the
  failed transaction and report the storage error. Keep saved progress and queued messages intact.
- **A database upgrade fails.** Check that the schema, data, and migration history roll back
  together. If the upgrade committed and the binary has to be rolled back, check that the
  older binary supports the upgraded schema or restore a compatible backup.

## Steam collection

- **A request fails or a response is incomplete.** If a request times out, Steam rejects it, or
  a sales page is missing or invalid, keep the checkpoint unchanged. Retry from that checkpoint.
- **Steam corrects an earlier sales date.** Replace the affected sales data for the entire date,
  including rows Steam removed. Commit the sales changes, checkpoint, and outbox messages together.
- **A configured game name matches more than one Steam app.** Report the ambiguity before
  collecting data for that game.

## Cloud delivery

- **Cloud is temporarily unavailable or rejects a message.** Keep undelivered messages in
  SQLite. Retry temporary failures and report rejections that need operator attention.
- **Cloud accepts a message but the agent loses the response or exits before recording delivery.**
  Reuse the stored message ID on retry so Cloud can apply the message only once.

## Shutdown and monitoring

- **The agent stops or crashes during collection or delivery.** For a requested stop, give
  active work until the shutdown deadline to finish. On restart, use the saved checkpoint and
  retry undelivered outbox messages.
- **The CLI loses its connection to an agent.** Report the connection failure and label any
  displayed health or progress information with its last update time.

When testing an interruption, use synthetic data and reopen the same test database after the
failure. Compare the saved state before and after the restart. See the [architecture](ARCHITECTURE.md)
for runtime behavior and [security rules](SECURITY.md) for handling credentials and local data.
