use async_trait::async_trait;

use crate::{
   MessageId,
   OutboxError,
   SqliteTransaction,
};

pub(super) mod steam;

/// Outbound work shared by platform ingestion implementations.
#[async_trait]
pub trait Ingest: Send + Sync {
   /// Queue the batch's message and return its stable delivery ID.
   /// The caller commits or rolls back with the related ingestion writes.
   async fn enqueue_message(
      &self,
      transaction: &mut SqliteTransaction<'_>,
      source_batch_process_id: i64,
   ) -> Result<MessageId, OutboxError>;
}
