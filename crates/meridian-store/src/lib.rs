//! SQLx-backed SQLite persistence and shared persisted contracts for Meridian
//! Client.

use std::path::Path;

use sqlx::{
   Sqlite,
   SqlitePool,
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
pub mod dispatch;
pub mod ingest;
mod migrations;
pub mod types;

#[cfg(test)] mod database_tests;

pub use batches::{
   BatchProcessError,
   BatchProcessHandler,
};
pub use dispatch::Dispatch;
pub use ingest::steam::Ingestion as SteamIngest;
pub use sqlx::SqliteConnection;
pub use types::{
   GameV1,
   Platform,
   PlatformGame,
   PlatformGameId,
   ProtocolVersion,
   StudioId,
   SyncEnvelopeV1,
};

/// Owns the SQLite connection pool for local persistence.
pub struct Outbox {
   pool: SqlitePool,
}

impl Outbox {
   /// Opens an existing SQLite database, applies pending bundled migrations,
   /// and seeds required lookup rows.
   pub async fn open(path: impl AsRef<Path>) -> Result<Self, OutboxError> {
      Self::open_with_migrator(path.as_ref(), &migrations::BUNDLED, migrations::SEEDS).await
   }

   /// Creates a batch lifecycle handler backed by this outbox's pool.
   #[must_use]
   pub fn batch_process_handler(&self) -> BatchProcessHandler {
      BatchProcessHandler::new(self.pool.clone())
   }

   /// Creates a Steam ingestion handler backed by this outbox's pool.
   #[must_use]
   pub fn steam_ingestion_handler(&self) -> SteamIngest {
      SteamIngest::new(self.pool.clone())
   }

   /// Creates a dispatch handler for the supplied platforms.
   #[must_use]
   pub fn dispatch_handler(&self, platforms: &[Platform]) -> Box<dyn Dispatch> {
      Box::new(dispatch::CombinedDispatcher::new(
         self.pool.clone(),
         platforms,
      ))
   }

   /// Checks out a pooled connection for the engine to inject into a producer
   /// that needs ad-hoc SQL queries.
   ///
   /// Dropping the connection returns it to the pool.
   pub async fn connection(&self) -> Result<PoolConnection<Sqlite>, OutboxError> {
      Ok(self.pool.acquire().await?)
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

#[derive(Debug, Error)]
pub enum OutboxError {
   #[error(transparent)]
   Sqlx(#[from] sqlx::Error),
   #[error(transparent)]
   Migration(#[from] MigrateError),
   #[error(
      "Database has schema without SQLx migration history; use an empty database or restore a \
       versioned backup."
   )]
   UnversionedDatabase,
   #[error("Migration would leave foreign-key violations; the migration batch was rolled back.")]
   ForeignKeyViolation,
   #[error("Migration {0} disables transactions; SQLite startup migrations must be transactional.")]
   NonTransactionalMigration(i64),
}
