//! SQLx-backed persistence and shared contracts for Meridian Agent.

#[cfg(unix)]
use std::os::unix::fs::{
   OpenOptionsExt as _,
   PermissionsExt as _,
};
use std::{
   fs,
   io,
   path::Path,
};

use sqlx::{
   Sqlite,
   SqlitePool,
   Transaction,
   migrate::{
      MigrateError,
      Migrator,
   },
   pool::PoolConnection,
   sqlite::{
      SqliteConnectOptions,
      SqlitePoolOptions,
   },
};
use thiserror::Error;

mod batches;
mod dispatch;
mod ingest;
mod migrations;
mod registration;
pub mod types;

#[cfg(test)] mod database_tests;

pub use batches::{
   BatchOutcome,
   BatchProcessError,
   BatchProcessHandler,
   BatchProcessIdentity,
   BatchProcessType,
};
pub use dispatch::Dispatch;
pub use ingest::{
   Ingest,
   steam::{
      SqliteSteamIngest,
      SteamDestinationCheckpoint,
      SteamDiscount,
      SteamIngest,
      SteamPendingCoverage,
      SteamRepair,
      SteamRepairGuard,
      SteamSale,
      SteamSalesDate,
   },
};
pub use registration::AgentRegistration;
pub use types::{
   AgentId,
   ApplicationFinancialsV1,
   DailyFinancialsV1,
   DiscountV1,
   FinancialOperationV1,
   FinancialRecordV1,
   GameV1,
   MessageId,
   PayloadV1,
   Platform,
   PlatformGame,
   PlatformGameId,
   ProtocolVersion,
   SteamFinancialsV1,
   StudioId,
   SyncEnvelopeV1,
};

/// A SQLite connection checked out from the outbox pool.
pub type PooledSqliteConnection = PoolConnection<Sqlite>;

/// A SQLite transaction shared by related store operations.
pub type SqliteTransaction<'connection> = Transaction<'connection, Sqlite>;

/// Owns the SQLite connection pool for local persistence.
pub struct Outbox {
   pool: SqlitePool,
}

impl Outbox {
   /// Opens an existing SQLite file and initializes its schema if it is empty.
   ///
   /// Populated databases must have a schema record that matches this build.
   pub async fn open(path: impl AsRef<Path>) -> Result<Self, OutboxError> {
      match Self::open_with_migrator(path.as_ref(), &migrations::BOOTSTRAP, migrations::SEEDS).await
      {
         Err(OutboxError::Migration(
            MigrateError::VersionMissing(_) | MigrateError::VersionMismatch(_),
         )) => Err(OutboxError::IncompatibleDevelopmentSchema),
         result => result,
      }
   }

   /// Creates the database file if needed and opens the outbox.
   ///
   /// On Unix, the database file must deny access to group and others.
   pub async fn open_or_create(path: impl AsRef<Path>) -> Result<Self, OutboxError> {
      let path = path.as_ref();
      prepare_database(path).map_err(OutboxError::PrepareDatabase)?;
      Self::open(path).await
   }

   /// Loads the enrollment identity bound to the database, if any.
   pub async fn agent_registration(&self) -> Result<Option<AgentRegistration>, OutboxError> {
      AgentRegistration::load(&self.pool).await
   }

   /// Binds the database to a studio and agent. Repeating the same binding
   /// succeeds, and changing either ID requires a fresh database.
   pub async fn register_agent(&self, registration: &AgentRegistration) -> Result<(), OutboxError> {
      let mut transaction = self.begin_write().await?;
      registration.bind(&mut transaction).await?;
      transaction.commit().await?;
      Ok(())
   }

   /// Checks out a connection for ad-hoc SQL.
   ///
   /// Dropping the connection returns it to the pool.
   pub async fn connection(&self) -> Result<PooledSqliteConnection, OutboxError> {
      Ok(self.pool.acquire().await?)
   }

   /// Starts an immediate write transaction on one pooled connection.
   ///
   /// Commit or roll back after the related database operations finish.
   pub async fn begin_write(&self) -> Result<SqliteTransaction<'_>, OutboxError> {
      Ok(self.pool.begin_with("BEGIN IMMEDIATE").await?)
   }

   /// Persists a serialized protocol envelope in the caller's transaction.
   pub(crate) async fn insert_pending_message(
      transaction: &mut SqliteTransaction<'_>,
      source_batch_process_id: i64,
      payload: &str,
   ) -> Result<(), sqlx::Error> {
      sqlx::query(
         "INSERT INTO mer_outbox_message (source_batch_process_id, payload, delivery_state_id)
          VALUES (?1, ?2, (
             SELECT delivery_state_id FROM mer_delivery_state
             WHERE name = 'pending' ORDER BY delivery_state_id LIMIT 1
          ))",
      )
      .bind(source_batch_process_id)
      .bind(payload)
      .execute(&mut **transaction)
      .await?;
      Ok(())
   }

   async fn open_with_migrator(
      path: &Path,
      migrator: &Migrator,
      seeds: &'static str,
   ) -> Result<Self, OutboxError> {
      migrations::apply(path, migrator, seeds).await?;
      let options = SqliteConnectOptions::new()
         .filename(path)
         .foreign_keys(true);
      let pool = SqlitePoolOptions::new().connect_with(options).await?;

      Ok(Self { pool })
   }
}

fn prepare_database(path: &Path) -> io::Result<()> {
   if let Some(parent) = path.parent() {
      fs::create_dir_all(parent)?;
   }
   let mut options = fs::File::options();
   options.write(true).create(true).truncate(false);
   #[cfg(unix)]
   {
      let database = options.mode(0o600).open(path)?;
      if database.metadata()?.permissions().mode() & 0o077 != 0 {
         return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "database permissions must deny access to group and others (use chmod 600)",
         ));
      }
   }
   #[cfg(not(unix))]
   options.open(path)?;
   Ok(())
}

#[derive(Debug, Error)]
pub enum OutboxError {
   #[error("Database file preparation failed: {0}")]
   PrepareDatabase(#[source] io::Error),
   #[error("This database is bound to a different studio or agent. Use a fresh database.")]
   RegistrationConflict,
   #[error("Register this database to a studio and agent before queueing messages.")]
   AgentNotRegistered,
   #[error("Each configured game must resolve to exactly one Steam application.")]
   UnresolvedSteamApplication,
   #[error("The Steam sales rows do not match the collected dates.")]
   IncompleteSteamCollection,
   #[error("The batch cannot be represented within the sync envelope limits.")]
   EnvelopeTooLarge,
   #[error("The database contains an invalid registered agent ID.")]
   InvalidRegisteredAgentId(#[source] uuid::Error),
   #[error("Could not lock the Steam financial repair.")]
   SteamRepairLock(#[source] io::Error),
   #[error("The Steam application selection differs from the saved financial scope.")]
   SteamScopeMismatch,
   #[error("The stored Steam partner watermark is invalid.")]
   InvalidSteamWatermark,
   #[error("Steam sales data cannot be stored for this application or date.")]
   InvalidSteamSale,
   #[error("Could not encode Steam discount components.")]
   SteamDiscountEncoding(#[source] serde_json::Error),
   #[error("Could not encode the sync envelope.")]
   EnvelopeEncoding(#[from] serde_json::Error),
   #[error(transparent)]
   Sqlx(#[from] sqlx::Error),
   #[error(transparent)]
   Migration(#[from] MigrateError),
   #[error("The database has no recorded schema. Use a fresh database path.")]
   UnversionedDatabase,
   #[error("The database schema differs from this build. Use a fresh database path.")]
   IncompatibleDevelopmentSchema,
   #[error("Migration would leave foreign-key violations; the migration batch was rolled back.")]
   ForeignKeyViolation,
   #[error("Migration {0} disables transactions; SQLite startup migrations must be transactional.")]
   NonTransactionalMigration(i64),
}
