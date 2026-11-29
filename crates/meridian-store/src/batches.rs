use sqlx::{
   Sqlite,
   SqliteConnection,
   SqlitePool,
   Transaction,
};
use thiserror::Error;

use crate::Platform;

#[derive(Debug, Error)]
pub enum BatchProcessError {
   #[error(transparent)]
   Sqlx(#[from] sqlx::Error),
   #[error("Batch process {0} is missing or has no open run.")]
   BatchNotOpen(i64),
}

/// Persists the lifecycle of batches across platforms.
pub struct BatchProcessHandler {
   pool: SqlitePool,
}

impl BatchProcessHandler {
   pub(crate) fn new(pool: SqlitePool) -> Self {
      Self { pool }
   }

   /// Records the start of a batch for a platform and returns its database ID.
   /// The batch and its lookup records commit together.
   pub async fn open_batch_process(
      &self,
      platform: Platform,
      process_type: &str,
   ) -> Result<i64, BatchProcessError> {
      let mut transaction = self.pool.begin_with("BEGIN IMMEDIATE").await?;
      let batch_process_id = open_in_transaction(&mut transaction, platform, process_type).await?;
      transaction.commit().await?;
      Ok(batch_process_id)
   }

   /// Records the end time and closed status of an open batch together.
   ///
   /// Returns [`BatchProcessError::BatchNotOpen`] when the ID identifies no
   /// open batch.
   pub async fn close_batch_process(&self, batch_process_id: i64) -> Result<(), BatchProcessError> {
      let mut transaction = self.pool.begin_with("BEGIN IMMEDIATE").await?;
      let result = close_in_transaction(&mut transaction, batch_process_id).await;
      if matches!(result, Err(BatchProcessError::BatchNotOpen(_))) {
         transaction.rollback().await?;
         return result;
      }
      result?;
      transaction.commit().await?;
      Ok(())
   }
}

/// Opens a batch as part of the caller's transaction.
/// The caller rolls back on error.
pub(crate) async fn open_in_transaction(
   transaction: &mut Transaction<'_, Sqlite>,
   platform: Platform,
   process_type: &str,
) -> Result<i64, BatchProcessError> {
   let platform_name = match platform {
      Platform::Steam => "steam",
   };
   // The lookup inserts rely on SQLite serializing writers because names have
   // no unique constraints.
   sqlx::query(
      "INSERT INTO mer_platform (name)
       SELECT ?1 WHERE NOT EXISTS (SELECT 1 FROM mer_platform WHERE name = ?1)",
   )
   .bind(platform_name)
   .execute(&mut **transaction)
   .await?;
   sqlx::query(
      "INSERT INTO mer_batch_process_type (name)
       SELECT ?1 WHERE NOT EXISTS (SELECT 1 FROM mer_batch_process_type WHERE name = ?1)",
   )
   .bind(process_type)
   .execute(&mut **transaction)
   .await?;
   let status_id = batch_status(transaction, "open").await?;
   sqlx::query_scalar(
      "INSERT INTO mer_batch_process
          (process_start, batch_process_type_id, batch_process_status_id, platform_id)
       VALUES (
          CURRENT_TIMESTAMP,
          (SELECT MIN(batch_process_type_id) FROM mer_batch_process_type WHERE name = ?1),
          ?2,
          (SELECT MIN(platform_id) FROM mer_platform WHERE name = ?3)
       )
       RETURNING batch_process_id",
   )
   .bind(process_type)
   .bind(status_id)
   .bind(platform_name)
   .fetch_one(&mut **transaction)
   .await
   .map_err(BatchProcessError::from)
}

/// Closes a batch as part of the caller's transaction.
/// The caller rolls back on error.
pub(crate) async fn close_in_transaction(
   transaction: &mut Transaction<'_, Sqlite>,
   batch_process_id: i64,
) -> Result<(), BatchProcessError> {
   let status_id = batch_status(transaction, "closed").await?;
   let result = sqlx::query(
      "UPDATE mer_batch_process
       SET process_end = CURRENT_TIMESTAMP, batch_process_status_id = ?1
       WHERE batch_process_id = ?2 AND process_start IS NOT NULL AND process_end IS NULL",
   )
   .bind(status_id)
   .bind(batch_process_id)
   .execute(&mut **transaction)
   .await?;
   if result.rows_affected() == 0 {
      return Err(BatchProcessError::BatchNotOpen(batch_process_id));
   }
   Ok(())
}

async fn batch_status(connection: &mut SqliteConnection, name: &str) -> Result<i64, sqlx::Error> {
   sqlx::query(
      "INSERT INTO mer_batch_process_status (name)
       SELECT ?1 WHERE NOT EXISTS (SELECT 1 FROM mer_batch_process_status WHERE name = ?1)",
   )
   .bind(name)
   .execute(&mut *connection)
   .await?;
   sqlx::query_scalar(
      "SELECT batch_process_status_id FROM mer_batch_process_status
       WHERE name = ?1 ORDER BY batch_process_status_id LIMIT 1",
   )
   .bind(name)
   .fetch_one(connection)
   .await
}
