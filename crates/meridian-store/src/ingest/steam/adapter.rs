use std::collections::HashSet;

use async_trait::async_trait;

use super::{
   SteamDestinationCheckpoint,
   SteamIngest,
   SteamSalesDate,
   envelopes::EnvelopeBatch,
   queries,
};
use crate::{
   AgentRegistration,
   BatchProcessIdentity,
   Ingest,
   MessageId,
   Outbox,
   OutboxError,
   SqliteTransaction,
};

/// SQLite ingestion handle for data collected from Steam.
pub struct SqliteSteamIngest;

#[async_trait]
impl SteamIngest for SqliteSteamIngest {
   async fn committed_watermark(
      &self,
      connection: &mut sqlx::SqliteConnection,
   ) -> Result<Option<u64>, OutboxError> {
      queries::committed_watermark(connection)
         .await?
         .map(|value| {
            value
               .parse()
               .map_err(|_| OutboxError::InvalidSteamWatermark)
         })
         .transpose()
   }

   async fn destination_checkpoint(
      &self,
      transaction: &mut SqliteTransaction<'_>,
   ) -> Result<Option<SteamDestinationCheckpoint>, OutboxError> {
      queries::destination_checkpoint(transaction).await
   }

   async fn save_destination_checkpoint(
      &self,
      transaction: &mut SqliteTransaction<'_>,
      checkpoint: SteamDestinationCheckpoint,
   ) -> Result<(), OutboxError> {
      queries::save_destination_checkpoint(transaction, checkpoint).await
   }

   async fn insert_watermark(
      &self,
      transaction: &mut SqliteTransaction<'_>,
      batch_process_id: i64,
      previous: u64,
      next: u64,
   ) -> Result<(), OutboxError> {
      queries::insert_watermark(transaction, batch_process_id, previous, next).await
   }

   async fn replace_sales_date(
      &self,
      transaction: &mut SqliteTransaction<'_>,
      batch_process_id: i64,
      sales: &SteamSalesDate,
   ) -> Result<(), OutboxError> {
      queries::replace_sales_date(transaction, batch_process_id, sales).await
   }
}

#[async_trait]
impl Ingest for SqliteSteamIngest {
   async fn enqueue_messages(
      &self,
      transaction: &mut SqliteTransaction<'_>,
      batch: BatchProcessIdentity,
      application_names: &HashSet<String>,
   ) -> Result<Vec<MessageId>, OutboxError> {
      let registration = AgentRegistration::load(&mut **transaction)
         .await?
         .ok_or(OutboxError::AgentNotRegistered)?;
      let (previous, next) = queries::batch_range(transaction, batch).await?;
      let games = queries::configured_games(transaction, application_names).await?;
      let dates = queries::collected_dates(transaction, batch.id).await?;
      let mut envelopes = EnvelopeBatch::new(registration, batch.uuid, previous, next)?;
      for (local_id, game) in games {
         let mut sales = queries::sales_by_date(transaction, batch.id, local_id).await?;
         for date in &dates {
            let records = sales.remove(date).unwrap_or_default();
            envelopes.push(&game, date, records)?;
         }
      }

      let mut ids = Vec::new();
      for envelope in envelopes.finish()? {
         let (id, payload) = envelope?;
         Outbox::insert_pending_message(transaction, batch.id, &payload).await?;
         ids.push(id);
      }
      Ok(ids)
   }
}
