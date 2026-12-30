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

/// Persistence operations specific to Steam collection.
#[async_trait]
pub trait SteamIngest: Ingest {
   /// Reads the last finalized checkpoint for this installation's Steam
   /// partner.
   async fn committed_watermark(
      &self,
      connection: &mut sqlx::SqliteConnection,
   ) -> Result<Option<u64>, OutboxError>;

   /// Return the highest verified destination checkpoint, recording a newer
   /// observation under the writer lock. Pass `None` to read without updating.
   async fn observe_destination_watermark(
      &self,
      transaction: &mut SqliteTransaction<'_>,
      verified: Option<u64>,
   ) -> Result<Option<u64>, OutboxError>;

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
