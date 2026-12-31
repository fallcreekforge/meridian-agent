use sqlx::SqliteConnection;
use thiserror::Error;
use uuid::Uuid;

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

/// Identifies a batch execution independently of its individual messages.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BatchProcessIdentity {
   /// Local SQLite key for joins and foreign keys.
   pub id:   i64,
   /// Stable correlation ID for this execution.
   pub uuid: Uuid,
}

#[derive(Clone, Copy, Debug)]
pub enum BatchProcessType {
   FinancialIngestion,
   WishlistIngestion,
   Dispatch,
}

/// A terminal transition. Failure details must be safe to persist.
#[derive(Clone, Copy, Debug)]
pub enum BatchOutcome<'a> {
   Successful,
   SuccessfulNoChange,
   Failed {
      code:    &'static str,
      message: &'a str,
   },
}

/// Persists the lifecycle of batches across platforms.
pub struct BatchProcessHandler;

impl BatchProcessHandler {
   /// Records the batch start and returns its local ID and generated UUID.
   /// The process type must exist in the lookup table. The caller commits or
   /// rolls back the transaction.
   pub async fn open_batch_process(
      &self,
      transaction: &mut SqliteTransaction<'_>,
      platform: Platform,
      process_type: BatchProcessType,
   ) -> Result<BatchProcessIdentity, BatchProcessError> {
      let process_type = match process_type {
         BatchProcessType::FinancialIngestion => "financial_ingestion",
         BatchProcessType::WishlistIngestion => "wishlist_ingestion",
         BatchProcessType::Dispatch => "dispatch",
      };
      let platform_name = match platform {
         Platform::Steam => "steam",
      };
      let platform_id: i64 =
         sqlx::query_scalar("SELECT platform_id FROM mer_platform WHERE name = ?1")
            .bind(platform_name)
            .fetch_one(&mut **transaction)
            .await?;
      let status_id = batch_status(transaction, "open").await?;
      let uuid = Uuid::new_v4();
      let id = sqlx::query_scalar(
         "INSERT INTO mer_batch_process
             (process_start, batch_process_type_id, batch_process_status_id,
              platform_id, batch_process_uuid)
          SELECT CURRENT_TIMESTAMP, batch_process_type_id, ?2, ?3, ?4
          FROM mer_batch_process_type WHERE name = ?1
          RETURNING batch_process_id",
      )
      .bind(process_type)
      .bind(status_id)
      .bind(platform_id)
      .bind(uuid.as_bytes().as_slice())
      .fetch_optional(&mut **transaction)
      .await?
      .ok_or(BatchProcessError::UnknownProcessType)?;
      Ok(BatchProcessIdentity { id, uuid })
   }

   /// Ends an open batch and links any failure in the caller's transaction.
   ///
   /// Returns [`BatchProcessError::BatchNotOpen`] when the ID identifies no
   /// open batch. Roll back the transaction on any error.
   pub async fn close_batch_process(
      &self,
      transaction: &mut SqliteTransaction<'_>,
      batch_process_id: i64,
      outcome: BatchOutcome<'_>,
   ) -> Result<(), BatchProcessError> {
      let status = match outcome {
         BatchOutcome::Successful => "successful",
         BatchOutcome::SuccessfulNoChange => "successful_no_change",
         BatchOutcome::Failed { .. } => "failed",
      };
      let status_id = batch_status(transaction, status).await?;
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
      if let BatchOutcome::Failed { code, message } = outcome {
         let error_id: i64 = sqlx::query_scalar(
            "INSERT INTO mer_error (error_code, message) VALUES (?1, ?2) RETURNING error_id",
         )
         .bind(code)
         .bind(message)
         .fetch_one(&mut **transaction)
         .await?;
         sqlx::query(
            "INSERT INTO mer_batch_process_error
                (batch_process_id, error_id, created_date, batch_process_error_status_id)
             SELECT ?1, ?2, CURRENT_TIMESTAMP, batch_process_error_status_id
             FROM mer_batch_process_error_status WHERE name = 'open' LIMIT 1
             RETURNING batch_process_error_id",
         )
         .bind(batch_process_id)
         .bind(error_id)
         .fetch_one(&mut **transaction)
         .await?;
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
