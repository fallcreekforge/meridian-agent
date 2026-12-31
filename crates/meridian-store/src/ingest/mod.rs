use std::collections::HashSet;

use async_trait::async_trait;

use crate::{
   BatchProcessIdentity,
   MessageId,
   OutboxError,
   SqliteTransaction,
};

pub(super) mod steam;

/// Outbound work shared by platform ingestion implementations.
#[async_trait]
pub trait Ingest: Send + Sync {
   /// Queue the batch's messages and return their delivery IDs in sequence.
   /// The caller commits or rolls back with the related ingestion writes.
   async fn enqueue_messages(
      &self,
      transaction: &mut SqliteTransaction<'_>,
      batch: BatchProcessIdentity,
      application_names: &HashSet<String>,
   ) -> Result<Vec<MessageId>, OutboxError>;
}
