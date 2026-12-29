use async_trait::async_trait;

use super::Ingest;
use crate::OutboxError;

mod adapter;
mod queries;

pub use adapter::SqliteSteamIngest;

/// Persistence operations specific to Steam collection.
#[async_trait]
pub trait SteamIngest: Ingest {
   /// Reads the last finalized checkpoint for this installation's Steam
   /// partner.
   async fn committed_watermark(
      &self,
      connection: &mut sqlx::SqliteConnection,
   ) -> Result<Option<u64>, OutboxError>;
}
