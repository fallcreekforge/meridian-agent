use sqlx::SqliteConnection;
use thiserror::Error;

use crate::{
   Platform,
   SqliteTransaction,
};

#[derive(Debug, Error)]
pub enum BatchProcessError {
   #[error(transparent)]
   Sqlx(#[from] sqlx::Error),
   #[error("The batch process type is missing from the lookup table.")]
   UnknownProcessType,
   #[error("Batch process {0} is missing or has no open run.")]
   BatchNotOpen(i64),
}

/// Persists the lifecycle of batches across platforms.
pub struct BatchProcessHandler;

impl BatchProcessHandler {
   /// Records the start of a batch for a platform and returns its database ID.
   /// The process type must exist in the lookup table. The caller commits or
   /// rolls back the transaction.
   pub async fn open_batch_process(
      &self,
      transaction: &mut SqliteTransaction<'_>,
      platform: Platform,
      process_type: &str,
   ) -> Result<i64, BatchProcessError> {
      let platform_name = match platform {
         Platform::Steam => "steam",
      };
      let platform_id: i64 =
         sqlx::query_scalar("SELECT platform_id FROM mer_platform WHERE name = ?1")
            .bind(platform_name)
            .fetch_one(&mut **transaction)
            .await?;
      let status_id = batch_status(transaction, "open").await?;
      sqlx::query_scalar(
         "INSERT INTO mer_batch_process
             (process_start, batch_process_type_id, batch_process_status_id, platform_id)
          SELECT CURRENT_TIMESTAMP, batch_process_type_id, ?2, ?3
          FROM mer_batch_process_type WHERE name = ?1
          RETURNING batch_process_id",
      )
      .bind(process_type)
      .bind(status_id)
      .bind(platform_id)
      .fetch_optional(&mut **transaction)
      .await?
      .ok_or(BatchProcessError::UnknownProcessType)
   }

   /// Records the end time and closed status of an open batch together.
   ///
   /// Returns [`BatchProcessError::BatchNotOpen`] when the ID identifies no
   /// open batch. The caller commits or rolls back the transaction.
   pub async fn close_batch_process(
      &self,
      transaction: &mut SqliteTransaction<'_>,
      batch_process_id: i64,
   ) -> Result<(), BatchProcessError> {
      let status_id = batch_status(transaction, "closed").await?;
      let result = sqlx::query(
         "UPDATE mer_batch_process
          SET process_end = CURRENT_TIMESTAMP, batch_process_status_id = ?1
          WHERE batch_process_id = ?2 AND process_end IS NULL
            AND batch_process_status_id = (
               SELECT batch_process_status_id FROM mer_batch_process_status WHERE name = 'open'
            )",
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
}

async fn batch_status(connection: &mut SqliteConnection, name: &str) -> Result<i64, sqlx::Error> {
   sqlx::query_scalar(
      "SELECT batch_process_status_id FROM mer_batch_process_status WHERE name = ?1",
   )
   .bind(name)
   .fetch_one(connection)
   .await
}
