use async_trait::async_trait;
use uuid::Uuid;

use super::{
   SteamIngest,
   SteamSalesDate,
   queries,
};
use crate::{
   AgentRegistration,
   GameV1,
   Ingest,
   MessageId,
   Outbox,
   OutboxError,
   Platform,
   PlatformGameId,
   SqliteTransaction,
   SyncEnvelopeV1,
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
   /// Queues a pending sync envelope for the Steam games in the batch's sales
   /// rows.
   async fn enqueue_message(
      &self,
      transaction: &mut SqliteTransaction<'_>,
      source_batch_process_id: i64,
   ) -> Result<MessageId, OutboxError> {
      let applications = queries::games_for_batch(transaction, source_batch_process_id).await?;
      let games = applications
         .into_iter()
         .map(|(application_id, app_id, name)| {
            let (Some(app_id), Some(name)) = (app_id, name) else {
               return Err(OutboxError::MissingGameMetadata(application_id));
            };
            Ok(GameV1 {
               platform: Platform::Steam,
               platform_game_id: PlatformGameId::new(app_id.to_string()),
               name,
            })
         })
         .collect::<Result<_, _>>()?;
      let registration = AgentRegistration::load(&mut **transaction)
         .await?
         .ok_or(OutboxError::AgentNotRegistered)?;
      let message_id = MessageId::from(Uuid::new_v4());
      let envelope = SyncEnvelopeV1::new(
         registration.studio_id,
         registration.agent_id,
         message_id,
         games,
      );
      let payload = serde_json::to_string(&envelope)?;

      Outbox::insert_pending_message(transaction, source_batch_process_id, &payload).await?;
      Ok(message_id)
   }
}
