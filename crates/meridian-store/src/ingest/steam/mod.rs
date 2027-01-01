use std::{
   collections::HashSet,
   fs::File,
};

use async_trait::async_trait;

use super::Ingest;
use crate::{
   OutboxError,
   SqliteTransaction,
};

mod adapter;
mod coverage;
mod envelopes;
mod queries;
mod sales;

pub use adapter::SqliteSteamIngest;
pub use sales::{
   SteamDiscount,
   SteamSale,
   SteamSalesDate,
};

/// Latest verified position, historical acknowledgement and any outstanding
/// repair.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SteamDestinationCheckpoint {
   pub verified:     u64,
   pub acknowledged: u64,
   pub repair:       Option<SteamRepair>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SteamRepair {
   pub batch_id:         i64,
   pub required_through: u64,
}

/// Exclusive ownership lasts until the collection completes or is cancelled.
pub struct SteamRepairGuard {
   _lock: File,
}

/// Highest local progress and whether pending batches cover it from the
/// destination.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SteamPendingCoverage {
   pub through:  u64,
   pub complete: bool,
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
      application_names: &HashSet<String>,
   ) -> Result<Option<SteamDestinationCheckpoint>, OutboxError>;

   async fn save_destination_checkpoint(
      &self,
      transaction: &mut SqliteTransaction<'_>,
      checkpoint: SteamDestinationCheckpoint,
      application_names: &HashSet<String>,
   ) -> Result<(), OutboxError>;

   /// Acquire repair ownership without waiting for an existing collector.
   async fn try_claim_repair(
      &self,
      transaction: &mut SqliteTransaction<'_>,
   ) -> Result<Option<SteamRepairGuard>, OutboxError>;

   /// Verify the pending chain for this selection, including empty advances.
   async fn pending_coverage(
      &self,
      transaction: &mut SqliteTransaction<'_>,
      from: u64,
      application_names: &HashSet<String>,
   ) -> Result<SteamPendingCoverage, OutboxError>;

   /// Retire obsolete pending messages, linking them to a replacement when
   /// repairing.
   async fn supersede_pending(
      &self,
      transaction: &mut SqliteTransaction<'_>,
      through: u64,
      replacement: Option<i64>,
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
