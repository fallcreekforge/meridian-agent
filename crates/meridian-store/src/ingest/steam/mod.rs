use async_trait::async_trait;

use super::Ingest;
use crate::{
   OutboxError,
   SqliteTransaction,
};

mod adapter;
mod envelopes;
mod queries;
mod sales;

pub use adapter::SqliteSteamIngest;
pub use sales::{
   SteamDiscount,
   SteamSale,
   SteamSalesDate,
};

/// Highest verified acknowledgement and the batch that reported the latest
/// unresolved lower or missing checkpoint.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SteamDestinationCheckpoint {
   pub acknowledged:        u64,
   pub regression_batch_id: Option<i64>,
}

/// Persistence operations specific to Steam collection.
#[async_trait]
pub trait SteamIngest: Ingest {
   /// Reads the last finalized checkpoint for this installation's Steam
   /// partner.
   async fn committed_watermark(
      &self,
      connection: &mut sqlx::SqliteConnection,
   ) -> Result<Option<u64>, OutboxError>;

   /// Read destination progress under the same lock used to update it.
   async fn destination_checkpoint(
      &self,
      transaction: &mut SqliteTransaction<'_>,
   ) -> Result<Option<SteamDestinationCheckpoint>, OutboxError>;

   async fn save_destination_checkpoint(
      &self,
      transaction: &mut SqliteTransaction<'_>,
      checkpoint: SteamDestinationCheckpoint,
   ) -> Result<(), OutboxError>;

   /// Store the discovery range alongside the complete collection.
   async fn insert_watermark(
      &self,
      transaction: &mut SqliteTransaction<'_>,
      batch_process_id: i64,
      previous: u64,
      next: u64,
   ) -> Result<(), OutboxError>;

   /// Replace the complete partner date and record its count, including zero.
   /// Roll back the caller's transaction if any date or finalization step
   /// fails.
   async fn replace_sales_date(
      &self,
      transaction: &mut SqliteTransaction<'_>,
      batch_process_id: i64,
      sales: &SteamSalesDate,
   ) -> Result<(), OutboxError>;
}
